package uk.gov.nationalarchives.tdr.api.db.repository

import slick.jdbc.JdbcBackend
import slick.jdbc.PostgresProfile.api._
import slick.lifted.ColumnOrdered
import uk.gov.nationalarchives.Tables.{Body, BodyRow, Consignment, ConsignmentRow, Consignmentstatus, ConsignmentstatusRow, File, Filemetadata, Series, SeriesRow}
import uk.gov.nationalarchives.tdr.api.graphql.fields.ConsignmentFields
import uk.gov.nationalarchives.tdr.api.graphql.fields.ConsignmentFields.{
  Ascending,
  ConsignmentFilters,
  ConsignmentOrderBy,
  ConsignmentReference,
  CreatedAtTimestamp,
  Descending,
  StartUploadInput,
  UpdateClientSideDraftMetadataFileNameInput,
  UpdateMetadataSchemaLibraryVersionInput
}
import uk.gov.nationalarchives.tdr.api.model.file.NodeType
import uk.gov.nationalarchives.tdr.api.service.FileMetadataPropertyName.fileSize
import uk.gov.nationalarchives.tdr.api.service.{TimeSource, UpdateConsignmentBodyInput, UpdateConsignmentSeriesInput}
import uk.gov.nationalarchives.tdr.api.utils.TimeUtils.ZonedDateTimeUtils
import uk.gov.nationalarchives.tdr.api.model.consignment.ConsignmentType.standard
import uk.gov.nationalarchives.tdr.common.utils.statuses.StatusTypes.{
  ClientChecksType,
  MetadataReviewType,
  ServerAntivirusType,
  ServerChecksumType,
  ServerFFIDType,
  ServerRedactionType
}
import uk.gov.nationalarchives.tdr.common.utils.statuses.StatusValues.{CompletedWithIssuesValue, InProgressValue}

import java.sql.Timestamp
import java.util.UUID
import scala.concurrent.{ExecutionContext, Future}

class ConsignmentRepository(db: JdbcBackend#Database, timeSource: TimeSource) {

  private val uploadCheckTypes = Set(ServerChecksumType.id, ServerFFIDType.id, ServerAntivirusType.id, ServerRedactionType.id, ClientChecksType.id)

  private val insertQuery = Consignment returning Consignment.map(_.consignmentid) into
    ((consignment, consignmentid) => consignment.copy(consignmentid = consignmentid))

  def addConsignment(consignmentRow: ConsignmentRow): Future[ConsignmentRow] = {
    db.run(insertQuery += consignmentRow)
  }

  def updateExportData(exportDataInput: ConsignmentFields.UpdateExportDataInput)(implicit executionContext: ExecutionContext): Future[Int] = {
    // Temporarily generate timestamp until value passed in by clients
    val exportDatetime = exportDataInput.exportDatetime match {
      case Some(zdt) => zdt.toTimestamp
      case None      => Timestamp.from(timeSource.now)
    }
    val consignmentId = exportDataInput.consignmentId

    val totalFiles = File
      .filter(f => f.consignmentid === consignmentId && f.filetype === NodeType.fileTypeIdentifier)
      .length
      .result
    val totalFileSize = Filemetadata
      .join(File)
      .on(_.fileid === _.fileid)
      .filter { case (fm, f) => f.consignmentid === consignmentId && fm.propertyname === fileSize }
      .map { case (fm, _) => fm.value.asColumnOf[Long] }
      .sum
      .result

    val update = for {
      fileCount <- totalFiles
      fileSizeSum <- totalFileSize
      updated <- Consignment
        .filter(_.consignmentid === consignmentId)
        .map(c => (c.exportlocation, c.exportdatetime, c.exportversion, c.totalfiles, c.totalfilesize))
        .update(
          (Option(exportDataInput.exportLocation), Some(exportDatetime), Option(exportDataInput.exportVersion), Some(fileCount), Some(fileSizeSum.getOrElse(0L)))
        )
    } yield updated
    db.run(update.transactionally)
  }

  def updateTransferInitiated(consignmentId: UUID, userId: UUID, timestamp: Timestamp): Future[Int] = {
    val update = Consignment
      .filter(_.consignmentid === consignmentId)
      .map(c => (c.transferinitiateddatetime, c.transferinitiatedby))
      .update((Option(timestamp), Some(userId)))
    db.run(update)
  }

  def getNextConsignmentSequence(implicit executionContext: ExecutionContext): Future[Long] = {
    val query = sql"select nextval('consignment_sequence_id')".as[Long]
    db.run(query)
      .map(result => {
        if (result.size == 1) {
          result.head
        } else {
          throw new IllegalStateException(s"Expected single consignment sequence value but got: ${result.size} values instead.")
        }
      })
  }

  def getConsignment(consignmentId: UUID): Future[Seq[ConsignmentRow]] = {
    val query = Consignment.filter(_.consignmentid === consignmentId)
    db.run(query.result)
  }

  def getConsignmentsForMetadataReview: Future[Seq[ConsignmentRow]] = {
    val query = Consignment
      .join(Consignmentstatus)
      .on(_.consignmentid === _.consignmentid)
      .filter(_._2.statustype === MetadataReviewType.id)
      .filter(_._2.value === InProgressValue.value)
      .map(_._1)
    db.run(query.result)
  }

  def getConsignmentsWithMetadataReviewStatus: Future[Seq[ConsignmentRow]] = {
    val query = Consignment
      .join(Consignmentstatus)
      .on(_.consignmentid === _.consignmentid)
      .filter(_._2.statustype === MetadataReviewType.id)
      .map(_._1)
    db.run(query.result)
  }

  def getConsignmentFileCheckFailures(consignmentId: Option[UUID]): Future[Seq[ConsignmentRow]] = {
    val query = Consignment
      .filter(_.consignmenttype === standard)
      .filterOpt(consignmentId)(_.consignmentid === _)
      .filter(consignment =>
        Consignmentstatus
          .filter(_.consignmentid === consignment.consignmentid)
          .filter(_.statustype.inSet(uploadCheckTypes))
          .filter(_.value === CompletedWithIssuesValue.value)
          .exists
      )
    db.run(query.result)
  }

  def getConsignmentForTnaAccess(consignmentId: UUID): Future[Seq[ConsignmentRow]] = {
    val query = Consignment
      .join(Consignmentstatus)
      .on(_.consignmentid === _.consignmentid)
      .filter(_._1.consignmentid === consignmentId)
      .filter { case (_, status) =>
        (status.statustype === MetadataReviewType.id) ||
        (status.statustype.inSet(uploadCheckTypes) && status.value === CompletedWithIssuesValue.value)
      }
      .map(_._1)
      .distinct
    db.run(query.result)
  }

  def getConsignments(
      limit: Int,
      after: Option[String],
      currentPage: Option[Int] = None,
      consignmentFilters: Option[ConsignmentFilters] = None,
      orderBy: ConsignmentOrderBy
  ): Future[Seq[ConsignmentRow]] = {
    val offset = currentPage.map(_ * limit).getOrElse(0)
    val (sortFn, cursorFilterFn) = getOrderingFunctions(orderBy)
    val query = Consignment
      .filterOpt(consignmentFilters.flatMap(_.userId))(_.userid === _)
      .filterOpt(consignmentFilters.flatMap(_.consignmentType))(_.consignmenttype === _)
      .sortBy(sortFn)
      .filterOpt(after)(cursorFilterFn)
      .drop(offset)
      .take(limit)
    db.run(query.result)
  }

  def getOrderingFunctions(orderBy: ConsignmentOrderBy): (Consignment => ColumnOrdered[_], (Consignment, String) => Rep[Boolean]) = {
    orderBy match {
      case ConsignmentOrderBy(ConsignmentReference, Ascending) =>
        (_.consignmentreference.asc.nullsFirst, (c, cursor) => c.consignmentreference > cursor)
      case ConsignmentOrderBy(ConsignmentReference, Descending) =>
        (_.consignmentreference.desc.nullsFirst, (c, cursor) => c.consignmentreference < cursor)
      case ConsignmentOrderBy(CreatedAtTimestamp, Ascending) =>
        (_.datetime.asc.nullsFirst, (c, cursor) => c.datetime > Timestamp.valueOf(cursor))
      case ConsignmentOrderBy(CreatedAtTimestamp, Descending) =>
        (_.datetime.desc.nullsFirst, (c, cursor) => c.datetime < Timestamp.valueOf(cursor))
    }
  }

  def getTotalConsignments(consignmentFilters: Option[ConsignmentFilters]): Future[Int] = {
    val query = Consignment
      .filterOpt(consignmentFilters.flatMap(_.userId))(_.userid === _)
      .filterOpt(consignmentFilters.flatMap(_.consignmentType))(_.consignmenttype === _)
      .length
    db.run(query.result)
  }

  def getSeriesOfConsignment(consignmentId: UUID)(implicit executionContext: ExecutionContext): Future[Seq[SeriesRow]] = {
    val query = Consignment
      .join(Series)
      .on(_.seriesid === _.seriesid)
      .filter(_._1.consignmentid === consignmentId)
      .map(rows => rows._2)
    db.run(query.result)
  }

  def updateConsignment(consignmentId: UUID, updateSeriesInput: UpdateConsignmentSeriesInput, updateBodyInput: UpdateConsignmentBodyInput): Future[Int] = {
    val update = Consignment
      .filter(_.consignmentid === consignmentId)
      .map(t => (t.seriesid, t.seriesname, t.bodyid, t.transferringbodyname, t.transferringbodytdrcode))
      .update(
        Some(updateSeriesInput.seriesId),
        updateSeriesInput.seriesName,
        Some(updateBodyInput.bodyId),
        Some(updateBodyInput.bodyName),
        Some(updateBodyInput.bodyTdrCode)
      )
    db.run(update)
  }

  def getTransferringBodyOfConsignment(consignmentId: UUID)(implicit executionContext: ExecutionContext): Future[Seq[BodyRow]] = {
    val query = Consignment
      .join(Body)
      .on(_.bodyid === _.bodyid)
      .filter(_._1.consignmentid === consignmentId)
      .map(rows => rows._2)

    db.run(query.result)
  }

  def consignmentHasFiles(consignmentId: UUID): Future[Boolean] = {
    val query = File.filter(_.consignmentid === consignmentId).exists
    db.run(query.result)
  }

  def addUploadDetails(uploadInput: StartUploadInput, consignmentStatusRows: List[ConsignmentstatusRow])(implicit executionContext: ExecutionContext): Future[String] = {
    val updateAction =
      Consignment
        .filter(_.consignmentid === uploadInput.consignmentId)
        .map(c => (c.parentfolder, c.includetoplevelfolder))
        .update((Option(uploadInput.parentFolder), Option(uploadInput.includeTopLevelFolder)))
    val consignmentStatusAction = Consignmentstatus ++= consignmentStatusRows
    val allActions = DBIO.seq(updateAction, consignmentStatusAction).transactionally
    db.run(allActions).map(_ => uploadInput.parentFolder)
  }

  def getParentFolder(consignmentId: UUID)(implicit executionContext: ExecutionContext): Future[Option[String]] = {
    val query = Consignment.filter(_.consignmentid === consignmentId).map(_.parentfolder)
    db.run(query.result).map(_.headOption.flatten)
  }

  def updateMetadataSchemaLibraryVersion(updateMetadataSchemaLibraryVersionInput: UpdateMetadataSchemaLibraryVersionInput): Future[Int] = {
    val update = Consignment
      .filter(_.consignmentid === updateMetadataSchemaLibraryVersionInput.consignmentId)
      .map(_.metadataschemalibraryversion)
      .update(Some(updateMetadataSchemaLibraryVersionInput.metadataSchemaLibraryVersion))
    db.run(update)
  }

  def updateClientSideDraftMetadataFileName(input: UpdateClientSideDraftMetadataFileNameInput): Future[Int] = {
    val update = Consignment
      .filter(_.consignmentid === input.consignmentId)
      .map(_.clientsidedraftmetadatafilename)
      .update(Some(input.clientSideDraftMetadataFileName))
    db.run(update)
  }

  def updateParentFolder(consignmentId: UUID, parentFolder: String): Future[Int] = {
    val update = Consignment
      .filter(_.consignmentid === consignmentId)
      .map(_.parentfolder)
      .update(Some(parentFolder))
    db.run(update)
  }
}
