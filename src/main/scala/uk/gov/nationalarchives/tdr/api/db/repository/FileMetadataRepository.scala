package uk.gov.nationalarchives.tdr.api.db.repository

import org.postgresql.util.PSQLException
import org.slf4j.LoggerFactory
import slick.jdbc.H2Profile.ProfileAction
import slick.jdbc.{JdbcBackend, RowsPerStatement, SQLActionBuilder, SetParameter}
import slick.jdbc.PostgresProfile.api._
import uk.gov.nationalarchives.Tables.{Filemetadata, _}
import uk.gov.nationalarchives.tdr.api.service.FileMetadataPropertyName.{closureType, fileSize}
import uk.gov.nationalarchives.tdr.api.service.FileMetadataService.AddFileMetadataInput
import uk.gov.nationalarchives.tdr.api.utils.RetryUtils._

import java.sql.{Timestamp, Types}
import java.util.UUID
import scala.concurrent.duration.DurationInt
import scala.concurrent.{ExecutionContext, Future}

class FileMetadataRepository(db: JdbcBackend#Database)(implicit val executionContext: ExecutionContext) {

  private val logger = LoggerFactory.getLogger(getClass)
  private val DEADLOCK_SQL_STATE = "40P01" // PostgreSQL deadlock detected SQL state code https://www.postgresql.org/docs/current/errcodes-appendix.html

  private val insertFileMetadataColumnsPerRow = 4
  private val insertFileMetadataQuery = Filemetadata.map(t => (t.fileid, t.value, t.userid, t.propertyname)) returning Filemetadata
    .map(r => (r.metadataid, r.datetime)) into ((fileMetadata, dbGeneratedValues) =>
    FilemetadataRow(dbGeneratedValues._1, fileMetadata._1, fileMetadata._2, dbGeneratedValues._2, fileMetadata._3, fileMetadata._4)
  )

  def getSumOfFileSizes(consignmentIds: Seq[UUID]): Future[Map[UUID, Long]] = {
    val query = Filemetadata
      .join(File)
      .on(_.fileid === _.fileid)
      .filter(_._2.consignmentid inSetBind consignmentIds)
      .filter(_._1.propertyname === fileSize)
      .groupBy(_._2.consignmentid)
      .map { case (consignmentId, rows) => (consignmentId, rows.map(_._1.value.asColumnOf[Long]).sum.getOrElse(0L)) }
    db.run(query.result).map(_.toMap)
  }

  def addFileMetadata(rows: Seq[AddFileMetadataInput]): Future[Seq[FilemetadataRow]] = {
    val inserts = BatchInsert.chunked(rows.map(i => (i.fileId, i.value, i.userId, i.filePropertyName)), insertFileMetadataColumnsPerRow) { batch =>
      insertFileMetadataQuery.insertAll(batch, RowsPerStatement.All)
    }
    db.run(DBIO.sequence(inserts).map(_.flatten).transactionally)
  }

  /** Adds or updates file metadata entries with multi-layer deadlock prevention. NOT PERFORMANT FOR LARGE BATCHES - use for small to medium sized batches only. The caller in draft
    * metadata persistence lambda batches input to max size of 1000 (Would be simpler to just use that limit here, but keeping it flexible for potential future use cases)
    *
    *   1. Optimistic bulk operation with retry mechanism for transient deadlocks
    *   2. Advisory lock fallback for persistent deadlocks (per-file locking)
    *   3. Ultimate sequential fallback for extreme scenarios (row-by-row processing)
    *
    * @param rows
    *   Sequence of file metadata inputs to insert or update. Empty values trigger deletion. Duplicate (fileId, propertyName) combinations are deduplicated automatically.
    * @return
    *   Future containing sequence of FilemetadataRow objects representing the final state after all operations complete. Deleted entries are not included in the result.
    *
    * @note
    *   Uses PostgreSQL ON CONFLICT for atomic upsert operations
    * @note
    *   Implements exponential backoff retry (3 attempts, 50ms base delay)
    * @note
    *   Advisory locks prevent concurrent modifications to the same file
    * @note
    *   Sequential fallback guarantees completion even under extreme deadlock conditions
    */
  def addOrUpdateFileMetadata(rows: Seq[AddFileMetadataInput]): Future[Seq[FilemetadataRow]] = {
    if (rows.isEmpty) {
      Future.successful(Seq.empty)
    } else {
      val deduped = dedupe(rows)
      val bulkUpdateAction = bulkUpsertAction(deduped).transactionally

      val isDeadlock: Throwable => Boolean = {
        case e: PSQLException if e.getSQLState == DEADLOCK_SQL_STATE =>
          logger.warn(s"DEADLOCK DETECTED: ${e.getMessage}")
          true
        case e: PSQLException if e.getMessage != null && e.getMessage.toLowerCase.contains("deadlock") =>
          logger.warn(s"DEADLOCK DETECTED (by message): ${e.getMessage}")
          true
        case e =>
          logger.info(s"NON-DEADLOCK EXCEPTION: ${e.getClass.getSimpleName}: ${e.getMessage}")
          false
      }
      retry(
        db.run(bulkUpdateAction),
        retries = 3,
        delay = 50.millis,
        isRetryable = isDeadlock
      ).recoverWith { case e: Throwable =>
        e match {
          case psql: PSQLException
              if psql.getSQLState == DEADLOCK_SQL_STATE ||
                (psql.getMessage != null && psql.getMessage.toLowerCase.contains("deadlock")) =>
            executeAdvisoryLockFallback(deduped)
          case psql: PSQLException if psql.getMessage != null && psql.getMessage.toLowerCase.contains("deadlock") =>
            executeAdvisoryLockFallback(deduped)
          case _ =>
            Future.failed(e)
        }
      }
    }
  }

  private def dedupe(rows: Seq[AddFileMetadataInput]): Seq[AddFileMetadataInput] =
    rows.foldLeft(Map.empty[(UUID, String), AddFileMetadataInput]) { (acc, r) => acc + ((r.fileId -> r.filePropertyName) -> r) }.values.toSeq

  implicit val getResult: slick.jdbc.GetResult[FilemetadataRow] =
    slick.jdbc.GetResult(r =>
      FilemetadataRow(
        r.nextObject().asInstanceOf[UUID],
        r.nextObject().asInstanceOf[UUID],
        r.nextString(),
        r.nextTimestamp(),
        r.nextObject().asInstanceOf[UUID],
        r.nextString()
      )
    )

  private def bulkUpsertAction(rows: Seq[AddFileMetadataInput]): DBIO[Seq[FilemetadataRow]] = {
    val (toDelete, toUpsert) = rows.partition(_.value.isEmpty)

    for {
      _ <-
        if (toDelete.nonEmpty) {
          // Create individual delete actions for each row
          val deleteActions = toDelete.map(row =>
            Filemetadata
              .filter(_.fileid === row.fileId)
              .filter(_.propertyname === row.filePropertyName)
              .delete
          )
          DBIO.sequence(deleteActions).map(_.sum)
        } else DBIO.successful(0)

      inserted <-
        if (toUpsert.nonEmpty) {
          upsertQuery(toUpsert).as[FilemetadataRow]
        } else DBIO.successful(Seq.empty)
    } yield inserted
  }

  // Values are bound as four array parameters (avoiding the 65,535 bind parameter limit) to prevent SQL injection
  private def upsertQuery(rows: Seq[AddFileMetadataInput]): SQLActionBuilder = {
    val query =
      """INSERT INTO "FileMetadata" ("FileId", "Value", "UserId", "PropertyName")
        |SELECT * FROM unnest(CAST(? AS uuid[]), CAST(? AS text[]), CAST(? AS uuid[]), CAST(? AS text[]))
        |ON CONFLICT ("FileId", "PropertyName") DO UPDATE SET
        |  "Value" = EXCLUDED."Value",
        |  "UserId" = EXCLUDED."UserId",
        |  "Datetime" = CURRENT_TIMESTAMP
        |RETURNING "MetadataId", "FileId", "Value", "Datetime", "UserId", "PropertyName";
        |""".stripMargin

    val setParameters = SetParameter[Unit] { (_, pp) =>
      pp.setObject(rows.map(_.fileId.toString).toArray, Types.ARRAY)
      pp.setObject(rows.map(_.value).toArray, Types.ARRAY)
      pp.setObject(rows.map(_.userId.toString).toArray, Types.ARRAY)
      pp.setObject(rows.map(_.filePropertyName).toArray, Types.ARRAY)
    }
    SQLActionBuilder(query, setParameters)
  }

  private def executeAdvisoryLockFallback(batch: Seq[AddFileMetadataInput]): Future[Seq[FilemetadataRow]] = {
    val uniqueFileIds = batch.map(_.fileId).toSet
    logger.info(s"ADVISORY LOCK FALLBACK: Processing ${uniqueFileIds.size} files with proper advisory locks")

    // Process each file with its own advisory lock, sequentially to avoid lock conflicts
    val sequentialResults = uniqueFileIds.toList.foldLeft(Future.successful(Seq.empty[FilemetadataRow])) { (accFuture, fileId) =>
      accFuture.flatMap { acc =>
        val fileRows = batch.filter(_.fileId == fileId)
        val fileAction = withAdvisoryLock(fileId) {
          DBIO.sequence(fileRows.map(singleRowUpsertAction)).map(_.flatten)
        }.transactionally

        db.run(fileAction)
          .map { fileResults =>
            acc ++ fileResults
          }
          .recover { case e =>
            e match {
              case psql: PSQLException
                  if psql.getSQLState == DEADLOCK_SQL_STATE ||
                    (psql.getMessage != null && psql.getMessage.toLowerCase.contains("deadlock")) =>
                val rowResults = fileRows.foldLeft(acc) { (rowAcc, row) =>
                  val singleRowAction = singleRowUpsertAction(row).transactionally
                  try {
                    val future = db.run(singleRowAction)
                    val result = scala.concurrent.Await.result(future, 30.seconds)
                    rowAcc ++ result.toSeq
                  } catch {
                    case e: Exception =>
                      logger.warn(s"Failed to upsert row for FileId: ${row.fileId}, PropertyName: ${row.filePropertyName} due to: ${e.getMessage}")
                      rowAcc // Continue with other rows even if one fails
                  }
                }
                rowResults
              case _ =>
                throw e // Re-throw non-deadlock errors
            }
          }
      }
    }

    sequentialResults
  }

  // Single-row upsert action for the advisory lock fallback - much safer from deadlocks
  private def singleRowUpsertAction(row: AddFileMetadataInput): DBIO[Option[FilemetadataRow]] = {
    if (row.value.isEmpty) {
      // Delete single row using Slick DSL instead of raw SQL
      val deleteAction = Filemetadata
        .filter(_.fileid === row.fileId)
        .filter(_.propertyname === row.filePropertyName)
        .delete
      deleteAction.map(_ => None)
    } else {
      upsertQuery(Seq(row)).as[FilemetadataRow].map(_.headOption)
    }
  }

  private def withAdvisoryLock[R](fileId: UUID)(action: DBIO[R]): DBIO[R] = {
    val lockId = Math.abs(fileId.hashCode().toLong)
    for {
      _ <- pgAdvisoryXactLock(lockId)
      result <- action
    } yield result
  }

  // PostgreSQL advisory lock helper methods
  private def pgAdvisoryXactLock(lockId: Long): DBIO[Unit] = sql"SELECT pg_advisory_xact_lock($lockId)".as[Unit].head

  def getFileMetadataByProperty(fileIds: List[UUID], propertyName: String*): Future[Seq[FilemetadataRow]] = {
    val query = Filemetadata
      .filter(_.fileid inSet fileIds)
      .filter(_.propertyname inSet propertyName.toSet)
    db.run(query.result)
  }

  def getFileMetadata(consignmentId: Option[UUID], selectedFileIds: Option[Set[UUID]] = None, propertyNames: Option[Set[String]] = None): Future[Seq[FilemetadataRow]] = {
    val query = Filemetadata
      .join(File)
      .on(_.fileid === _.fileid)
      .filterOpt(consignmentId)(_._2.consignmentid === _)
      .filterOpt(propertyNames)(_._1.propertyname inSetBind _)
      .filterOpt(selectedFileIds)(_._2.fileid inSetBind _)
      .map(_._1)
    db.run(query.result)
  }

  def updateFileMetadataProperties(selectedFileIds: Set[UUID], updatesByPropertyName: Map[String, FileMetadataUpdate]): Future[Seq[Int]] = {
    val dbUpdate: Seq[ProfileAction[Int, NoStream, Effect.Write]] = updatesByPropertyName.map { case (propertyName, update) =>
      Filemetadata
        .filter(fm => fm.fileid inSetBind selectedFileIds)
        .filter(fm => fm.propertyname === propertyName)
        .map(fm => (fm.value, fm.userid, fm.datetime))
        .update((update.value, update.userId, update.dateTime))
    }.toSeq

    db.run(DBIO.sequence(dbUpdate).transactionally)
  }

  def totalClosedRecords(consignmentId: UUID): Future[Int] = {
    totalRecordsByClosureType(consignmentId, "closed")
  }

  def totalRetainedRecords(consignmentId: UUID): Future[Int] = {
    totalRecordsByClosureType(consignmentId, "retained for security")
  }

  private def totalRecordsByClosureType(consignmentId: UUID, closureValue: String): Future[Int] = {
    val query = Filemetadata
      .join(File)
      .on(_.fileid === _.fileid)
      .filter(_._2.consignmentid === consignmentId)
      .filter(_._1.propertyname === closureType)
      .filter(_._1.value.toLowerCase === closureValue.toLowerCase)
      .length
    db.run(query.result)
  }

  def deleteFileMetadata(fileId: UUID, propertyNames: Set[String]): Future[Int] = {
    val query = Filemetadata
      .filter(_.fileid === fileId)
      .filter(_.propertyname inSetBind propertyNames)
      .delete

    db.run(query)
  }

}

case class FileMetadataUpdate(metadataIds: Seq[UUID], filePropertyName: String, value: String, dateTime: Timestamp, userId: UUID)
