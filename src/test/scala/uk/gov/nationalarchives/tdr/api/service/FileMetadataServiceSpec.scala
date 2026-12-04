package uk.gov.nationalarchives.tdr.api.service

import org.mockito.ArgumentMatchers._
import org.mockito.{ArgumentCaptor, MockitoSugar}
import org.scalatest.concurrent.ScalaFutures
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import org.scalatest.prop.TableDrivenPropertyChecks
import uk.gov.nationalarchives.Tables.FilemetadataRow
import uk.gov.nationalarchives.tdr.api.db.repository.FileMetadataRepository
import uk.gov.nationalarchives.tdr.api.graphql.fields.FileMetadataFields
import uk.gov.nationalarchives.tdr.api.graphql.fields.FileMetadataFields.{SHA256ServerSideChecksum, _}
import uk.gov.nationalarchives.tdr.api.service.FileMetadataService._
import uk.gov.nationalarchives.tdr.api.utils.{FixedTimeSource, FixedUUIDSource}

import java.sql.Timestamp
import java.time.Instant
import java.util.UUID
import scala.concurrent.{ExecutionContext, Future}

class FileMetadataServiceSpec extends AnyFlatSpec with MockitoSugar with Matchers with ScalaFutures with TableDrivenPropertyChecks {
  implicit val executionContext: ExecutionContext = ExecutionContext.Implicits.global

  "addFileMetadata" should "call the metadata repository with the correct row arguments" in {
    val fixedFileUuid = UUID.fromString("07a3a4bd-0281-4a6d-a4c1-8fa3239e1313")
    val fixedUserId = UUID.fromString("61b49923-daf7-4140-98f1-58ba6cbed61f")
    val metadataRepositoryMock = mock[FileMetadataRepository]
    val mockMetadataResponse = Future.successful(
      FilemetadataRow(UUID.randomUUID(), fixedFileUuid, "value", Timestamp.from(FixedTimeSource.now), fixedUserId, SHA256ServerSideChecksum) :: Nil
    )
    val fixedUUIDSource = new FixedUUIDSource()
    fixedUUIDSource.reset

    val addChecksumCaptor: ArgumentCaptor[List[AddFileMetadataInput]] = ArgumentCaptor.forClass(classOf[List[AddFileMetadataInput]])
    val getFileMetadataFileCaptor: ArgumentCaptor[List[UUID]] = ArgumentCaptor.forClass(classOf[List[UUID]])
    val getFileMetadataPropertyNameCaptor: ArgumentCaptor[String] = ArgumentCaptor.forClass(classOf[String])
    val mockFileMetadataResponse =
      Seq(FilemetadataRow(UUID.randomUUID(), fixedFileUuid, "value", Timestamp.from(FixedTimeSource.now), fixedUserId, "SHA256ServerSideChecksum"))

    when(metadataRepositoryMock.addFileMetadata(addChecksumCaptor.capture()))
      .thenReturn(mockMetadataResponse)
    when(metadataRepositoryMock.getFileMetadataByProperty(getFileMetadataFileCaptor.capture(), getFileMetadataPropertyNameCaptor.capture()))
      .thenReturn(Future(mockFileMetadataResponse))

    val service = new FileMetadataService(metadataRepositoryMock)
    service.addFileMetadata(createInput(SHA256ServerSideChecksum, fixedFileUuid, "value"), fixedUserId).futureValue

    val row = addChecksumCaptor.getValue.head
    row.filePropertyName should equal(SHA256ServerSideChecksum)
    row.fileId should equal(fixedFileUuid)
    row.userId should equal(fixedUserId)
  }

  def createInput(propertyName: String, fileId: UUID, value: String): AddFileMetadataWithFileIdInput = {
    AddFileMetadataWithFileIdInput(AddFileMetadataWithFileIdInputValues(propertyName, fileId, value) :: Nil)
  }

  "addFileMetadata" should "return the correct data for a single update" in {
    val fixedFileUuid = UUID.fromString("07a3a4bd-0281-4a6d-a4c1-8fa3239e1313")
    val fixedUserId = UUID.fromString("61b49923-daf7-4140-98f1-58ba6cbed61f")
    val value = "value"
    val metadataRepositoryMock = mock[FileMetadataRepository]
    val mockMetadataResponse = Future.successful(
      FilemetadataRow(UUID.randomUUID(), fixedFileUuid, "value", Timestamp.from(FixedTimeSource.now), fixedUserId, SHA256ServerSideChecksum) :: Nil
    )
    val propertyName = SHA256ServerSideChecksum
    val timestamp = Timestamp.from(FixedTimeSource.now)
    val mockClientChecksumRow = FilemetadataRow(UUID.randomUUID(), fixedFileUuid, "ChecksumMatch", timestamp, fixedUserId, "SHA256ClientSideChecksum")
    val mockClientChecksumResponse = Future(Seq(mockClientChecksumRow))

    when(metadataRepositoryMock.addFileMetadata(any[List[AddFileMetadataInput]])).thenReturn(mockMetadataResponse)
    when(metadataRepositoryMock.getFileMetadataByProperty(fixedFileUuid :: Nil, "SHA256ClientSideChecksum")).thenReturn(mockClientChecksumResponse)

    val service = new FileMetadataService(metadataRepositoryMock)
    val result: FileMetadataWithFileId =
      service.addFileMetadata(createInput(propertyName, fixedFileUuid, "value"), fixedUserId).futureValue.head

    result.fileId should equal(fixedFileUuid)
    result.filePropertyName should equal(propertyName)
    result.value should equal(value)
  }

  "addOrUpdateBulkFileMetadata" should "upsert metadata rows with non-empty values without deleting" in {
    val testSetUp = new AddOrUpdateBulkMetadataTestSetUp()

    testSetUp.stubRepoResponses()

    val service = new FileMetadataService(testSetUp.metadataRepositoryMock)

    val addOrUpdateBulkFileMetadata = testSetUp.inputFileIds.map(fileId =>
      AddOrUpdateFileMetadata(fileId, List(AddOrUpdateMetadata("propertyName1", "newValue1"), AddOrUpdateMetadata("propertyName2", "newValue2")))
    )

    val input = AddOrUpdateBulkFileMetadataInput(testSetUp.consignmentId, addOrUpdateBulkFileMetadata)

    service.addOrUpdateBulkFileMetadata(input, testSetUp.userId).futureValue

    // Should not call delete since all values are non-empty
    verify(testSetUp.metadataRepositoryMock, times(0)).deleteFileMetadata(any[UUID], any[Set[String]])
    // Should call addOrUpdateFileMetadata once with all the non-empty values
    verify(testSetUp.metadataRepositoryMock, times(1)).addOrUpdateFileMetadata(any[Seq[AddFileMetadataInput]])

    val addOrUpdateFileMetadataArgument: Seq[AddFileMetadataInput] = testSetUp.addOrUpdateFileMetadataCaptor.getValue

    val expectedUpdatedPropertyNames: Set[String] = Set("propertyName1", "propertyName2")
    val expectedUpdatedPropertyValues: Set[String] = Set("newValue1", "newValue2")

    addOrUpdateFileMetadataArgument.size should equal(6)
    val addedFileIds = addOrUpdateFileMetadataArgument.map(_.fileId).toSet
    addedFileIds should equal(testSetUp.inputFileIds.toSet)

    val addedPropertyValues = addOrUpdateFileMetadataArgument.map(_.value).toSet
    addedPropertyValues.size should equal(2)
    addedPropertyValues should equal(expectedUpdatedPropertyValues)

    val addedProperties = addOrUpdateFileMetadataArgument.map(_.filePropertyName).toSet
    addedProperties.size should equal(2)
    addedProperties should equal(expectedUpdatedPropertyNames)
  }

  "addOrUpdateBulkFileMetadata" should "not update properties, and throw an error if input contains a protected property" in {
    val testSetUp = new AddOrUpdateBulkMetadataTestSetUp()

    testSetUp.stubRepoResponses()

    val service = new FileMetadataService(testSetUp.metadataRepositoryMock)

    val addOrUpdateBulkFileMetadata = testSetUp.inputFileIds.map(fileId =>
      AddOrUpdateFileMetadata(
        fileId,
        List(
          AddOrUpdateMetadata("propertyName1", "newValue1"),
          AddOrUpdateMetadata("SHA256ServerSideChecksum", "newValue2"),
          AddOrUpdateMetadata("propertyName3", "")
        )
      )
    )

    val input = AddOrUpdateBulkFileMetadataInput(testSetUp.consignmentId, addOrUpdateBulkFileMetadata)

    val thrownException = intercept[Exception] {
      service.addOrUpdateBulkFileMetadata(input, testSetUp.userId).futureValue
    }

    verify(testSetUp.metadataRepositoryMock, times(0)).deleteFileMetadata(any[UUID], any[Set[String]])
    verify(testSetUp.metadataRepositoryMock, times(0)).addOrUpdateFileMetadata(any[Seq[AddFileMetadataInput]])

    thrownException.getMessage should include("Protected metadata property found: SHA256ServerSideChecksum")
  }

  "addOrUpdateBulkFileMetadata" should "delete properties with empty values and upsert properties with non-empty values" in {
    val testSetUp = new AddOrUpdateBulkMetadataTestSetUp()

    testSetUp.stubRepoResponses()

    val service = new FileMetadataService(testSetUp.metadataRepositoryMock)

    val addOrUpdateBulkFileMetadata =
      testSetUp.inputFileIds.map(fileId => AddOrUpdateFileMetadata(fileId, List(AddOrUpdateMetadata("propertyName1", "newValue1"), AddOrUpdateMetadata("propertyName2", ""))))

    val input = AddOrUpdateBulkFileMetadataInput(testSetUp.consignmentId, addOrUpdateBulkFileMetadata)

    service.addOrUpdateBulkFileMetadata(input, testSetUp.userId).futureValue
    verify(testSetUp.metadataRepositoryMock, times(3)).deleteFileMetadata(any[UUID], any[Set[String]])
    verify(testSetUp.metadataRepositoryMock, times(1)).addOrUpdateFileMetadata(any[Seq[AddFileMetadataInput]])

    val deleteFileMetadataPropertiesArg: Set[String] = testSetUp.deletePropertyNamesCaptor.getValue
    val addOrUpdateFileMetadataArgument: Seq[AddFileMetadataInput] = testSetUp.addOrUpdateFileMetadataCaptor.getValue

    val expectedDeletedPropertyNames: Set[String] = Set("propertyName2")

    deleteFileMetadataPropertiesArg.size should equal(1)
    deleteFileMetadataPropertiesArg should equal(expectedDeletedPropertyNames)

    addOrUpdateFileMetadataArgument.size should equal(3)
    val addedFileIds = addOrUpdateFileMetadataArgument.map(_.fileId).toSet
    addedFileIds should equal(testSetUp.inputFileIds.toSet)

    val addedPropertyValues = addOrUpdateFileMetadataArgument.map(_.value).toSet
    addedPropertyValues.size should equal(1)
    addedPropertyValues should equal(Set("newValue1"))

    val addedProperties = addOrUpdateFileMetadataArgument.map(_.filePropertyName).toSet
    addedProperties.size should equal(1)
    addedProperties should equal(Set("propertyName1"))
  }

  "getFileMetadata" should "call the repository with the correct arguments" in {
    val fileMetadataRepositoryMock = mock[FileMetadataRepository]
    val consignmentIdCaptor: ArgumentCaptor[Option[UUID]] = ArgumentCaptor.forClass(classOf[Option[UUID]])
    val selectedFileIdsCaptor: ArgumentCaptor[Option[Set[UUID]]] = ArgumentCaptor.forClass(classOf[Option[Set[UUID]]])
    val consignmentId = UUID.randomUUID()
    val mockResponse = Future(Seq())
    when(fileMetadataRepositoryMock.getFileMetadata(any[Option[UUID]], any[Option[Set[UUID]]], any[Option[Set[String]]])).thenReturn(mockResponse)

    val service =
      new FileMetadataService(fileMetadataRepositoryMock)

    service.getFileMetadata(Some(consignmentId)).futureValue

    // Verify mock interaction and capture arguments before asserting them
    verify(fileMetadataRepositoryMock).getFileMetadata(
      consignmentIdCaptor.capture(),
      selectedFileIdsCaptor.capture(),
      any[Option[Set[String]]]
    )

    consignmentIdCaptor.getValue should equal(Some(consignmentId))
    selectedFileIdsCaptor.getValue should equal(None)
  }

  "getFileMetadata" should "return multiple map entries for multiple files" in {
    val fileMetadataRepositoryMock = mock[FileMetadataRepository]
    val consignmentId = UUID.randomUUID()
    val fileIdOne = UUID.randomUUID()
    val fileIdTwo = UUID.randomUUID()
    val fileTwoAssetId = UUID.randomUUID()
    val closureStartDate = Timestamp.from(Instant.parse("2020-01-01T09:00:00Z"))
    val foiExemptionAsserted = Timestamp.from(Instant.parse("2020-01-01T09:00:00Z"))
    val mockResponse = Future(
      Seq(
        FilemetadataRow(UUID.randomUUID(), fileIdOne, "1", Timestamp.from(FixedTimeSource.now), UUID.randomUUID(), "ClientSideFileSize"),
        FilemetadataRow(UUID.randomUUID(), fileIdTwo, "valueTwo", Timestamp.from(FixedTimeSource.now), UUID.randomUUID(), "FoiExemptionCode"),
        FilemetadataRow(UUID.randomUUID(), fileIdTwo, closureStartDate.toString, Timestamp.from(FixedTimeSource.now), UUID.randomUUID(), "ClosureStartDate"),
        FilemetadataRow(UUID.randomUUID(), fileIdTwo, foiExemptionAsserted.toString, Timestamp.from(FixedTimeSource.now), UUID.randomUUID(), "FoiExemptionAsserted"),
        FilemetadataRow(UUID.randomUUID(), fileIdTwo, "true", Timestamp.from(FixedTimeSource.now), UUID.randomUUID(), "TitleClosed"),
        FilemetadataRow(UUID.randomUUID(), fileIdTwo, "true", Timestamp.from(FixedTimeSource.now), UUID.randomUUID(), "DescriptionClosed"),
        FilemetadataRow(UUID.randomUUID(), fileIdTwo, "1", Timestamp.from(FixedTimeSource.now), UUID.randomUUID(), "ClosurePeriod"),
        FilemetadataRow(UUID.randomUUID(), fileIdTwo, fileTwoAssetId.toString, Timestamp.from(FixedTimeSource.now), UUID.randomUUID(), "AssetId")
      )
    )

    when(fileMetadataRepositoryMock.getFileMetadata(Some(any[UUID]), any[Option[Set[UUID]]], any[Option[Set[String]]])).thenReturn(mockResponse)

    val service =
      new FileMetadataService(fileMetadataRepositoryMock)
    val response = service.getFileMetadata(Some(consignmentId)).futureValue

    response.size should equal(2)
    response.contains(fileIdOne) should equal(true)
    response.contains(fileIdTwo) should equal(true)
    response(fileIdOne).clientSideFileSize.get should equal(1)
    response(fileIdTwo).foiExemptionCode.get should equal("valueTwo")
    response(fileIdTwo).closureStartDate.get should equal(closureStartDate.toLocalDateTime)
    response(fileIdTwo).closurePeriod.get should equal("1")
    response(fileIdTwo).titleClosed.get should equal(true)
    response(fileIdTwo).descriptionClosed.get should equal(true)
    response(fileIdTwo).foiExemptionAsserted.get should equal(foiExemptionAsserted.toLocalDateTime)
    response(fileIdTwo).assetId.get should equal(fileTwoAssetId)
  }

  "getSumOfFileSizes" should "return the sum of the file sizes" in {
    val fileMetadataRepository = mock[FileMetadataRepository]
    val consignmentId = UUID.randomUUID()
    when(fileMetadataRepository.getSumOfFileSizes(any[Seq[UUID]])).thenReturn(Future(Map(consignmentId -> 1L)))

    val service = new FileMetadataService(fileMetadataRepository)
    val result = service.getSumOfFileSizes(Seq(consignmentId)).futureValue

    result should equal(Map(consignmentId -> 1L))
    verify(fileMetadataRepository, times(1)).getSumOfFileSizes(Seq(consignmentId))
  }

  "addDefaultCitableRefPrefix" should "add the citable reference prefix metadata with the series name for each file" in {
    val metadataRepositoryMock = mock[FileMetadataRepository]
    val userId = UUID.randomUUID()
    val fileId1 = UUID.randomUUID()
    val fileId2 = UUID.randomUUID()
    val seriesName = "MOCK1"
    val timestamp = Timestamp.from(FixedTimeSource.now)
    val addFileMetadataCaptor: ArgumentCaptor[Seq[AddFileMetadataInput]] = ArgumentCaptor.forClass(classOf[Seq[AddFileMetadataInput]])
    val expectedRows = Seq(
      FilemetadataRow(UUID.randomUUID(), fileId1, seriesName, timestamp, userId, FileMetadataPropertyName.citableRefPrefix),
      FilemetadataRow(UUID.randomUUID(), fileId2, seriesName, timestamp, userId, FileMetadataPropertyName.citableRefPrefix)
    )
    when(metadataRepositoryMock.addFileMetadata(addFileMetadataCaptor.capture())).thenReturn(Future.successful(expectedRows))

    val service = new FileMetadataService(metadataRepositoryMock)
    val result = service.addDefaultCitableRefPrefix(Seq(fileId1, fileId2), seriesName, userId).futureValue

    result should equal(expectedRows)
    addFileMetadataCaptor.getValue should equal(
      Seq(
        AddFileMetadataInput(fileId1, seriesName, userId, FileMetadataPropertyName.citableRefPrefix),
        AddFileMetadataInput(fileId2, seriesName, userId, FileMetadataPropertyName.citableRefPrefix)
      )
    )
  }

  "addDefaultCitableRefPrefix" should "call the repository with no rows when there are no file ids" in {
    val metadataRepositoryMock = mock[FileMetadataRepository]
    val addFileMetadataCaptor: ArgumentCaptor[Seq[AddFileMetadataInput]] = ArgumentCaptor.forClass(classOf[Seq[AddFileMetadataInput]])
    when(metadataRepositoryMock.addFileMetadata(addFileMetadataCaptor.capture())).thenReturn(Future.successful(Seq.empty))

    val service = new FileMetadataService(metadataRepositoryMock)
    val result = service.addDefaultCitableRefPrefix(Seq.empty, "MOCK1", UUID.randomUUID()).futureValue

    result shouldBe empty
    addFileMetadataCaptor.getValue shouldBe empty
  }

  "addDefaultCitableRefPrefix" should "return a failed future if the repository call fails" in {
    val metadataRepositoryMock = mock[FileMetadataRepository]
    when(metadataRepositoryMock.addFileMetadata(any[Seq[AddFileMetadataInput]])).thenReturn(Future.failed(new Exception("Database error")))

    val service = new FileMetadataService(metadataRepositoryMock)
    val exception = service.addDefaultCitableRefPrefix(Seq(UUID.randomUUID()), "MOCK1", UUID.randomUUID()).failed.futureValue

    exception.getMessage should equal("Database error")
  }

  "file metadata property names" should "have the correct values" in {
    FileMetadataFields.SHA256ServerSideChecksum should equal("SHA256ServerSideChecksum")
  }

  private class AddOrUpdateBulkMetadataTestSetUp() {
    val userId: UUID = UUID.randomUUID()
    val consignmentId: UUID = UUID.randomUUID()
    val fileId1: UUID = UUID.randomUUID()
    val fileId2: UUID = UUID.randomUUID()
    val fileId3: UUID = UUID.randomUUID()

    val inputFileIds: Seq[UUID] = Seq(fileId1, fileId2, fileId3)

    val fixedUUIDSource = new FixedUUIDSource()
    fixedUUIDSource.reset

    val metadataRepositoryMock: FileMetadataRepository = mock[FileMetadataRepository]

    val deletePropertyNamesCaptor: ArgumentCaptor[Set[String]] = ArgumentCaptor.forClass(classOf[Set[String]])
    val addOrUpdateFileMetadataCaptor: ArgumentCaptor[Seq[AddFileMetadataInput]] = ArgumentCaptor.forClass(classOf[Seq[AddFileMetadataInput]])
    val deleteFileMetadataIdsArgCaptor: ArgumentCaptor[UUID] = ArgumentCaptor.forClass(classOf[UUID])

    def stubRepoResponses(
        deleteFileMetadataResponse: Int = 0,
        addOrUpdateFileMetadataResponse: Seq[FilemetadataRow] = Seq()
    ): Unit = {

      when(metadataRepositoryMock.deleteFileMetadata(deleteFileMetadataIdsArgCaptor.capture(), deletePropertyNamesCaptor.capture()))
        .thenReturn(Future(deleteFileMetadataResponse))
      when(metadataRepositoryMock.addOrUpdateFileMetadata(addOrUpdateFileMetadataCaptor.capture()))
        .thenReturn(Future(addOrUpdateFileMetadataResponse))
    }
  }
}
