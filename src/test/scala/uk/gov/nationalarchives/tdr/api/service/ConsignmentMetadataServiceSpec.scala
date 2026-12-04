package uk.gov.nationalarchives.tdr.api.service

import org.mockito.ArgumentMatchers.any
import org.mockito.{ArgumentCaptor, MockitoSugar}
import org.scalatest.concurrent.ScalaFutures
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import org.scalatest.time.{Millis, Seconds, Span}
import uk.gov.nationalarchives.Tables.ConsignmentmetadataRow
import uk.gov.nationalarchives.tdr.api.db.repository.ConsignmentMetadataRepository
import uk.gov.nationalarchives.tdr.api.graphql.fields.ConsignmentFields.{ConsignmentMetadata, ConsignmentMetadataFilter}
import uk.gov.nationalarchives.tdr.api.graphql.fields.ConsignmentMetadataFields.{AddOrUpdateConsignmentMetadata, AddOrUpdateConsignmentMetadataInput}
import uk.gov.nationalarchives.tdr.api.graphql.fields.FileMetadataFields.{AddOrUpdateBulkFileMetadataInput, AddOrUpdateMetadata}
import uk.gov.nationalarchives.tdr.api.utils.{FixedTimeSource, FixedUUIDSource}

import java.sql.Timestamp
import java.util.UUID
import scala.concurrent.{ExecutionContext, Future}

class ConsignmentMetadataServiceSpec extends AnyFlatSpec with MockitoSugar with Matchers with ScalaFutures {

  implicit override val patienceConfig: PatienceConfig =
    PatienceConfig(timeout = Span(1, Seconds), interval = Span(50, Millis))

  implicit val executionContext: ExecutionContext = ExecutionContext.Implicits.global

  val fixedUuidSource = new FixedUUIDSource()
  val fixedTimeSource: FixedTimeSource.type = FixedTimeSource
  val consignmentMetadataRepositoryMock: ConsignmentMetadataRepository = mock[ConsignmentMetadataRepository]
  val fileServiceMock: FileService = mock[FileService]
  val fileMetadataServiceMock: FileMetadataService = mock[FileMetadataService]

  "addTransferAgreementPrivateBeta" should "add the correct metadata given correct arguments and set TA status to InProgress" in {
    val consignmentId = UUID.randomUUID()
    val userId = UUID.randomUUID()
    val dateTime = Timestamp.from(FixedTimeSource.now)

    def row(name: String, value: String): ConsignmentmetadataRow =
      ConsignmentmetadataRow(UUID.randomUUID(), consignmentId, name, value, dateTime, userId)

    when(consignmentMetadataRepositoryMock.deleteConsignmentMetadata(consignmentId, Set("JudgmentType", "PublicRecordsConfirmed"))).thenReturn(Future.successful(2))
    when(consignmentMetadataRepositoryMock.addConsignmentMetadata(any[Seq[ConsignmentmetadataRow]])).thenReturn(
      Future.successful(
        Seq(
          row("JudgmentType", "Judgment"),
          row("PublicRecordsConfirmed", "true")
        )
      )
    )

    val addOrUpdateConsignmentMetadataInput = AddOrUpdateConsignmentMetadataInput(
      consignmentId,
      Seq(
        AddOrUpdateConsignmentMetadata("JudgmentType", "Judgment"),
        AddOrUpdateConsignmentMetadata("PublicRecordsConfirmed", "true")
      )
    )
    val service = new ConsignmentMetadataService(consignmentMetadataRepositoryMock, fileServiceMock, fileMetadataServiceMock, fixedUuidSource, fixedTimeSource)
    val result = service
      .addOrUpdateConsignmentMetadata(addOrUpdateConsignmentMetadataInput, userId)
      .futureValue

    result.size shouldBe 2
  }

  "addOrUpdateConsignmentMetadata" should "add LegalStatus consignment metadata and file metadata when files are present" in {
    val consignmentId = UUID.randomUUID()
    val userId = UUID.randomUUID()
    val dateTime = Timestamp.from(FixedTimeSource.now)

    def row(name: String, value: String): ConsignmentmetadataRow =
      ConsignmentmetadataRow(UUID.randomUUID(), consignmentId, name, value, dateTime, userId)

    val bulkFileMetadataInput: ArgumentCaptor[AddOrUpdateBulkFileMetadataInput] = ArgumentCaptor.forClass(classOf[AddOrUpdateBulkFileMetadataInput])

    when(consignmentMetadataRepositoryMock.deleteConsignmentMetadata(consignmentId, Set("LegalStatus"))).thenReturn(Future.successful(2))
    when(consignmentMetadataRepositoryMock.addConsignmentMetadata(any[Seq[ConsignmentmetadataRow]])).thenReturn(Future.successful(Seq(row("LegalStatus", "Public Record(S)"))))
    when(fileServiceMock.getFileIds(consignmentId)).thenReturn(Future.successful(Seq(UUID.randomUUID(), UUID.randomUUID())))
    when(fileMetadataServiceMock.addOrUpdateBulkFileMetadata(bulkFileMetadataInput.capture(), any())).thenReturn(Future.successful(List.empty))

    val addOrUpdateConsignmentMetadataInput = AddOrUpdateConsignmentMetadataInput(
      consignmentId,
      Seq(AddOrUpdateConsignmentMetadata("LegalStatus", "Public Record(S)"))
    )
    val service = new ConsignmentMetadataService(consignmentMetadataRepositoryMock, fileServiceMock, fileMetadataServiceMock, fixedUuidSource, fixedTimeSource)
    val result = service
      .addOrUpdateConsignmentMetadata(addOrUpdateConsignmentMetadataInput, userId)
      .futureValue

    result.size shouldBe 1
    bulkFileMetadataInput.getValue.consignmentId shouldBe consignmentId
    bulkFileMetadataInput.getValue.fileMetadata should have size 2
    bulkFileMetadataInput.getValue.fileMetadata.foreach { fileMetadata =>
      fileMetadata.metadata should be(Seq(AddOrUpdateMetadata("LegalStatus", "Public Record(S)")))
    }
  }

  "addOrUpdateConsignmentMetadata" should "add LegalStatus consignment metadata, but not add file metadata when files are not present" in {

    val consignmentId = UUID.randomUUID()
    val userId = UUID.randomUUID()
    val dateTime = Timestamp.from(FixedTimeSource.now)

    def row(name: String, value: String): ConsignmentmetadataRow =
      ConsignmentmetadataRow(UUID.randomUUID(), consignmentId, name, value, dateTime, userId)

    val bulkFileMetadataInput: ArgumentCaptor[AddOrUpdateBulkFileMetadataInput] = ArgumentCaptor.forClass(classOf[AddOrUpdateBulkFileMetadataInput])

    when(consignmentMetadataRepositoryMock.deleteConsignmentMetadata(consignmentId, Set("LegalStatus"))).thenReturn(Future.successful(2))
    when(consignmentMetadataRepositoryMock.addConsignmentMetadata(any[Seq[ConsignmentmetadataRow]])).thenReturn(Future.successful(Seq(row("LegalStatus", "Public Record(S)"))))
    when(fileServiceMock.getFileIds(consignmentId)).thenReturn(Future.successful(Seq()))
    when(fileMetadataServiceMock.addOrUpdateBulkFileMetadata(bulkFileMetadataInput.capture(), any())).thenReturn(Future.successful(List.empty))

    val addOrUpdateConsignmentMetadataInput = AddOrUpdateConsignmentMetadataInput(
      consignmentId,
      Seq(AddOrUpdateConsignmentMetadata("LegalStatus", "Public Record(S)"))
    )
    val service = new ConsignmentMetadataService(consignmentMetadataRepositoryMock, fileServiceMock, fileMetadataServiceMock, fixedUuidSource, fixedTimeSource)
    val result = service
      .addOrUpdateConsignmentMetadata(addOrUpdateConsignmentMetadataInput, userId)
      .futureValue

    result.size shouldBe 1
    bulkFileMetadataInput.getValue.consignmentId shouldBe consignmentId
    bulkFileMetadataInput.getValue.fileMetadata should have size 0
  }

  "getConsignmentMetadata" should "return metadata grouped by consignment with filter" in {
    val consignmentIdOne = UUID.randomUUID()
    val consignmentIdTwo = UUID.randomUUID()
    val filter = Some(ConsignmentMetadataFilter(List("Property1")))
    val createdAt = Timestamp.valueOf("2024-06-01 12:00:00")
    val rows = Seq(
      ConsignmentmetadataRow(UUID.randomUUID(), consignmentIdOne, "Property1", "Value1", createdAt, UUID.randomUUID()),
      ConsignmentmetadataRow(UUID.randomUUID(), consignmentIdTwo, "Property1", "Value2", createdAt, UUID.randomUUID())
    )
    when(consignmentMetadataRepositoryMock.getConsignmentMetadataForConsignments(Seq(consignmentIdOne, consignmentIdTwo), filter)).thenReturn(Future.successful(rows))

    val service = new ConsignmentMetadataService(consignmentMetadataRepositoryMock, fileServiceMock, fileMetadataServiceMock, null, null)
    val result = service.getConsignmentMetadata(Seq(consignmentIdOne, consignmentIdTwo), filter).futureValue

    result should equal(
      Map(
        consignmentIdOne -> List(ConsignmentMetadata("Property1", "Value1")),
        consignmentIdTwo -> List(ConsignmentMetadata("Property1", "Value2"))
      )
    )
  }

  "getConsignmentMetadata" should "return an empty map if no metadata exists" in {
    val consignmentId = UUID.randomUUID()
    when(consignmentMetadataRepositoryMock.getConsignmentMetadataForConsignments(Seq(consignmentId), None)).thenReturn(Future.successful(Seq.empty))

    val service = new ConsignmentMetadataService(consignmentMetadataRepositoryMock, fileServiceMock, fileMetadataServiceMock, null, null)
    val result = service.getConsignmentMetadata(Seq(consignmentId), None).futureValue

    result shouldBe empty
  }
}
