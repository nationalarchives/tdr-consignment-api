package uk.gov.nationalarchives.tdr.api.routes

import org.apache.pekko.http.scaladsl.model.headers.OAuth2BearerToken
import cats.implicits.catsSyntaxOptionId
import com.dimafeng.testcontainers.PostgreSQLContainer
import io.circe.generic.extras.Configuration
import io.circe.generic.extras.auto._
import org.scalatest.matchers.should.Matchers
import uk.gov.nationalarchives.tdr.api.graphql.fields.ConsignmentFields.{ConsignmentMetadata, MetadataReviewLog}
import uk.gov.nationalarchives.tdr.api.graphql.fields.FileMetadataFields.SHA256ServerSideChecksum
import uk.gov.nationalarchives.tdr.api.model.file.NodeType
import uk.gov.nationalarchives.tdr.api.service.FileMetadataService._
import uk.gov.nationalarchives.tdr.api.service.ReferenceGeneratorService.Reference
import uk.gov.nationalarchives.tdr.common.utils.statuses.MetadataReviewLogAction.{Approval, Submission}
import uk.gov.nationalarchives.tdr.common.utils.statuses.StatusTypes.{MetadataReviewType, UploadType}
import uk.gov.nationalarchives.tdr.common.utils.statuses.StatusValues.{CompletedValue, CompletedWithIssuesValue, FailedValue, InProgressValue}
import uk.gov.nationalarchives.tdr.api.utils.TestAuthUtils._
import uk.gov.nationalarchives.tdr.api.utils.TestContainerUtils._
import uk.gov.nationalarchives.tdr.api.utils.TestUtils._
import uk.gov.nationalarchives.tdr.api.utils._

import java.sql.Timestamp
import java.time.{Instant, LocalDateTime, ZonedDateTime}
import java.util.UUID

class ConsignmentRouteSpec extends TestContainerUtils with Matchers with TestRequest {
  override def afterContainersStart(containers: containerDef.Container): Unit = super.afterContainersStart(containers)

  private val addConsignmentJsonFilePrefix: String = "json/addconsignment_"
  private val getConsignmentJsonFilePrefix: String = "json/getconsignment_"
  private val consignmentsJsonFilePrefix: String = "json/consignments_"
  private val startUploadJsonFilePrefix: String = "json/startupload_"
  private val updateConsignmentSeriesIdJsonFilePrefix: String = "json/updateconsignmentseriesid_"
  private val updateConsignmentMetadataSchemaLibraryVersionPrefix: String = "json/updateconsignmentmetadataschemalibraryversion_"
  private val updateClientSideDraftMetadataFileNamePrefix: String = "json/updateconsignment_draft_metadata_filename_"
  private val getConsignmentForMetadataReviewJsonFilePrefix: String = "json/getconsignmentsformetadatareview_"
  private val getConsignmentReviewDetailsJsonFilePrefix: String = "json/getconsignmentreviewdetails_"
  private val getConsignmentFileCheckFailuresJsonFilePrefix: String = "json/getconsignmentfilecheckfailures_"
  private val updateParentFolderJsonFilePrefix: String = "json/updateparentfolder_"

  val defaultConsignmentId: UUID = UUID.fromString("b130e097-2edc-4e67-a7e9-5364a09ae9cb")
  val parentUUID: Option[UUID] = UUID.fromString("7b19b272-d4d1-4d77-bf25-511dc6489d12").some
  val fileOneId = "e7ba59c9-5b8b-4029-9f27-2d03957463ad"
  val fileTwoId = "42910a85-85c3-40c3-888f-32f697bfadb6"
  val fileThreeId = "9757f402-ee1a-43a2-ae2a-81a9ea9729b9"
  val defaultBodyCode = "default-transferring-body-code"

  implicit val customConfig: Configuration = Configuration.default.withDefaults

  case class GraphqlQueryData(data: Option[GetConsignment], errors: List[GraphqlError] = Nil)

  // TODO: Remove LegacyMetadataReviewDetailsResponse, ConsignmentsForMetadataReview and ConsignmentsForMetadataReviewData
  //  when the deprecated getConsignmentsForMetadataReview query is removed from ConsignmentFields
  case class LegacyMetadataReviewDetailsResponse(
      consignmentReference: String,
      reviewStatus: Option[String] = None,
      transferringBodyName: Option[String] = None,
      seriesName: Option[String] = None
  )

  case class MetadataReviewDetailsResponse(
      consignmentId: UUID,
      consignmentReference: String,
      reviewStatus: Option[String] = None,
      transferringBodyName: Option[String] = None,
      seriesName: Option[String] = None,
      lastUpdated: Option[ZonedDateTime] = None
  )

  case class ConsignmentsForMetadataReview(getConsignmentsForMetadataReview: List[LegacyMetadataReviewDetailsResponse])

  case class ConsignmentsForMetadataReviewData(data: Option[ConsignmentsForMetadataReview], errors: List[GraphqlError] = Nil)

  case class MetadataReviewDetailsResult(getConsignmentReviewDetails: List[MetadataReviewDetailsResponse])

  case class MetadataReviewDetailsResultData(data: Option[MetadataReviewDetailsResult], errors: List[GraphqlError] = Nil)

  case class UploadFailureResponse(
      consignmentid: UUID,
      consignmentReference: String,
      consignmentType: String,
      seriesName: Option[String],
      transferringBodyName: Option[String],
      consignmentStatuses: List[ConsignmentStatus]
  )

  case class UploadFailuresResult(getConsignmentFileCheckFailures: List[UploadFailureResponse])

  case class UploadFailuresResultData(data: Option[UploadFailuresResult], errors: List[GraphqlError] = Nil)

  case class GraphqlConsignmentsQueryData(data: Option[ConsignmentConnections], errors: List[GraphqlError] = Nil)

  case class GraphqlMutationData(data: Option[AddConsignment], errors: List[GraphqlError] = Nil)

  case class GraphqlMutationStartUpload(data: Option[StartUpload], errors: List[GraphqlError] = Nil)

  case class GraphqlMutationExportData(data: Option[UpdateExportData])

  case class GraphqlMutationTransferInitiated(data: Option[UpdateTransferInitiated])

  case class GraphqlMutationUpdateSeriesIdOfConsignment(data: Option[UpdateSeriesIdOfConsignment], errors: List[GraphqlError] = Nil)

  case class GraphqlMutationUpdateMetadataSchemaLibraryVersion(data: Option[UpdateMetadataSchemaLibraryVersion], errors: List[GraphqlError] = Nil)

  case class GraphqlMutationUpdateDraftMetadataFileName(data: Option[UpdateDraftMetadataFileName], errors: List[GraphqlError] = Nil)

  case class GraphqlMutationUpdateParentFolder(data: Option[UpdateParentFolder], errors: List[GraphqlError] = Nil)

  case class Consignment(
      consignmentid: Option[UUID] = None,
      userid: Option[UUID] = None,
      seriesid: Option[UUID] = None,
      createdDatetime: Option[ZonedDateTime] = None,
      transferInitiatedDatetime: Option[ZonedDateTime] = None,
      exportDatetime: Option[ZonedDateTime] = None,
      totalClosedRecords: Option[Int],
      totalRetainedRecords: Option[Int],
      totalFiles: Option[Int],
      totalFileSize: Option[Long] = None,
      fileChecks: Option[FileChecks],
      parentFolder: Option[String],
      files: Option[List[File]],
      paginatedFiles: Option[FileConnections],
      consignmentType: Option[String],
      bodyId: Option[UUID] = None,
      consignmentStatuses: List[ConsignmentStatus] = Nil,
      includeTopLevelFolder: Option[Boolean] = None,
      seriesName: Option[String],
      transferringBodyName: Option[String],
      transferringBodyTdrCode: Option[String],
      metadataSchemaLibraryVersion: Option[String] = None,
      clientSideDraftMetadataFileName: Option[String] = None,
      consignmentMetadata: List[ConsignmentMetadata] = Nil,
      metadataReviewLogs: List[MetadataReviewLog] = Nil
  )

  case class ConsignmentStatus(
      consignmentStatusId: Option[UUID],
      consignmentId: UUID,
      statusType: String,
      value: String,
      createdDatetime: ZonedDateTime,
      modifiedDatetime: Option[ZonedDateTime]
  )

  case class PageInfo(startCursor: Option[String] = None, endCursor: Option[String] = None, hasNextPage: Boolean, hasPreviousPage: Boolean)

  case class ConsignmentEdge(node: Consignment, cursor: Option[String] = None)
  case class FileEdge(node: File, cursor: String)

  case class Consignments(pageInfo: PageInfo, edges: List[ConsignmentEdge], totalPages: Option[Int] = None)

  case class ConsignmentConnections(consignments: Consignments)
  case class FileConnections(pageInfo: PageInfo, edges: List[FileEdge])

  case class FileChecks(antivirusProgress: Option[AntivirusProgress], checksumProgress: Option[ChecksumProgress], ffidProgress: Option[FfidProgress])

  case class AntivirusProgress(filesProcessed: Option[Int])

  case class ChecksumProgress(filesProcessed: Option[Int])

  case class FfidProgress(filesProcessed: Option[Int])

  case class Series(seriesid: Option[UUID], bodyid: Option[UUID], name: Option[String] = None, code: Option[String] = None, description: Option[String] = None)

  case class TransferringBody(name: Option[String], tdrCode: Option[String])

  case class GetConsignment(getConsignment: Option[Consignment])

  case class AddConsignment(addConsignment: Consignment)

  case class UpdateExportData(updateExportData: Int)

  case class UpdateTransferInitiated(updateTransferInitiated: Int)

  case class UpdateSeriesIdOfConsignment(updateConsignmentSeriesId: Option[Int])

  case class UpdateMetadataSchemaLibraryVersion(updateConsignmentMetadataSchemaLibraryVersion: Int)

  case class UpdateDraftMetadataFileName(updateClientSideDraftMetadataFileName: Int)

  case class FileStatus(fileId: UUID, statusType: String, statusValue: String)

  case class UpdateParentFolder(updateParentFolder: Int)

  case class File(
      fileId: UUID,
      uploadMatchId: Option[String],
      fileType: Option[String],
      fileName: Option[String],
      fileReference: Option[Reference],
      parentId: Option[UUID],
      parentReference: Option[Reference],
      metadata: FileMetadataValues = FileMetadataValues(None, None, None, None, None, None, None, None, None),
      fileStatus: Option[String],
      ffidMetadata: Option[FFIDMetadataValues],
      originalFilePath: Option[String],
      fileStatuses: List[FileStatus] = Nil
  )

  case class FFIDMetadataMatches(extension: Option[String] = None, identificationBasis: String, puid: Option[String])

  case class FileMetadataValues(
      sha256ClientSideChecksum: Option[String],
      clientSideOriginalFilePath: Option[String],
      clientSideLastModifiedDate: Option[LocalDateTime],
      clientSideFileSize: Option[Long],
      rightsCopyright: Option[String],
      legalStatus: Option[String],
      heldBy: Option[String],
      language: Option[String],
      foiExemptionCode: Option[String]
  )

  case class FFIDMetadataValues(
      software: String,
      softwareVersion: String,
      binarySignatureFileVersion: String,
      containerSignatureFileVersion: String,
      method: String,
      matches: List[FFIDMetadataMatches],
      datetime: Long
  )

  case class StartUpload(startUpload: String)

  val runTestQuery: (String, OAuth2BearerToken) => GraphqlQueryData = runTestRequest[GraphqlQueryData](getConsignmentJsonFilePrefix)
  val runConsignmentsTestQuery: (String, OAuth2BearerToken) => GraphqlConsignmentsQueryData = runTestRequest[GraphqlConsignmentsQueryData](consignmentsJsonFilePrefix)
  val runTestMutation: (String, OAuth2BearerToken) => GraphqlMutationData = runTestRequest[GraphqlMutationData](addConsignmentJsonFilePrefix)
  val runTestStartUploadMutation: (String, OAuth2BearerToken) => GraphqlMutationStartUpload =
    runTestRequest[GraphqlMutationStartUpload](startUploadJsonFilePrefix)
  val runUpdateConsignmentSeriesIdMutation: (String, OAuth2BearerToken) => GraphqlMutationUpdateSeriesIdOfConsignment =
    runTestRequest[GraphqlMutationUpdateSeriesIdOfConsignment](updateConsignmentSeriesIdJsonFilePrefix)
  // TODO: Remove when the deprecated getConsignmentsForMetadataReview query is removed from ConsignmentFields
  val runGetConsignmentsForMetadataReview: (String, OAuth2BearerToken) => ConsignmentsForMetadataReviewData =
    runTestRequest[ConsignmentsForMetadataReviewData](getConsignmentForMetadataReviewJsonFilePrefix)
  val runUpdateConsignmentMetadataSchemaLibraryVersionMutation: (String, OAuth2BearerToken) => GraphqlMutationUpdateMetadataSchemaLibraryVersion =
    runTestRequest[GraphqlMutationUpdateMetadataSchemaLibraryVersion](updateConsignmentMetadataSchemaLibraryVersionPrefix)
  val runUpdateClientSideDraftMetadataFileNameMutation: (String, OAuth2BearerToken) => GraphqlMutationUpdateDraftMetadataFileName =
    runTestRequest[GraphqlMutationUpdateDraftMetadataFileName](updateClientSideDraftMetadataFileNamePrefix)
  val runUpdateUpdateParentFolderMutation: (String, OAuth2BearerToken) => GraphqlMutationUpdateParentFolder =
    runTestRequest[GraphqlMutationUpdateParentFolder](updateParentFolderJsonFilePrefix)
  val expectedQueryResponse: String => GraphqlQueryData = getDataFromFile[GraphqlQueryData](getConsignmentJsonFilePrefix)
  val expectedConsignmentsQueryResponse: String => GraphqlConsignmentsQueryData = getDataFromFile[GraphqlConsignmentsQueryData](consignmentsJsonFilePrefix)
  val expectedMutationResponse: String => GraphqlMutationData = getDataFromFile[GraphqlMutationData](addConsignmentJsonFilePrefix)
  val expectedUpdateConsignmentSeriesIdMutationResponse: String => GraphqlMutationUpdateSeriesIdOfConsignment =
    getDataFromFile[GraphqlMutationUpdateSeriesIdOfConsignment](updateConsignmentSeriesIdJsonFilePrefix)
  val expectedUpdateConsignmentMetadataSchemaLibraryVersionResponse: String => GraphqlMutationUpdateMetadataSchemaLibraryVersion =
    getDataFromFile[GraphqlMutationUpdateMetadataSchemaLibraryVersion](updateConsignmentMetadataSchemaLibraryVersionPrefix)
  val expectedUpdateClientSideDraftMetadataFileNameResponse: String => GraphqlMutationUpdateDraftMetadataFileName =
    getDataFromFile[GraphqlMutationUpdateDraftMetadataFileName](updateClientSideDraftMetadataFileNamePrefix)
  // TODO: Remove when the deprecated getConsignmentsForMetadataReview query is removed from ConsignmentFields
  val expectedGetConsignmentForMetadataResponse: String => ConsignmentsForMetadataReviewData =
    getDataFromFile[ConsignmentsForMetadataReviewData](getConsignmentForMetadataReviewJsonFilePrefix)
  val runGetConsignmentReviewDetails: (String, OAuth2BearerToken) => MetadataReviewDetailsResultData =
    runTestRequest[MetadataReviewDetailsResultData](getConsignmentReviewDetailsJsonFilePrefix)
  val expectedGetConsignmentReviewDetailsResponse: String => MetadataReviewDetailsResultData =
    getDataFromFile[MetadataReviewDetailsResultData](getConsignmentReviewDetailsJsonFilePrefix)
  val expectedUpdateParentFolderResponse: String => GraphqlMutationUpdateParentFolder =
    getDataFromFile[GraphqlMutationUpdateParentFolder](updateParentFolderJsonFilePrefix)

  "addConsignment" should "create a consignment of type 'standard' when standard consignment type provided" in withContainers { case container: PostgreSQLContainer =>
    val utils = TestUtils(container.database)
    val expectedResponse: GraphqlMutationData = expectedMutationResponse("data_all")
    val response: GraphqlMutationData = runTestMutation("mutation_alldata", validUserToken(body = defaultBodyCode))
    response.data.get.addConsignment should equal(expectedResponse.data.get.addConsignment)

    checkConsignmentExists(response.data.get.addConsignment.consignmentid.get, utils)
  }

  "addConsignment" should "create a consignment of type 'judgment' when judgment consignment type provided and the user is a judgment user" in withContainers {
    case container: PostgreSQLContainer =>
      val utils = TestUtils(container.database)
      val expectedResponse: GraphqlMutationData = expectedMutationResponse("data_judgment_consignment_type")
      val response: GraphqlMutationData = runTestMutation("mutation_judgment_consignment_type", validJudgmentUserToken(body = defaultBodyCode))
      response.data.get.addConsignment should equal(expectedResponse.data.get.addConsignment)

      checkConsignmentExists(response.data.get.addConsignment.consignmentid.get, utils)
  }

  "addConsignment" should "throw an error if an invalid consignment type is provided" in withContainers { case _: PostgreSQLContainer =>
    val expectedResponse: GraphqlMutationData = expectedMutationResponse("data_invalid_consignment_type")
    val response: GraphqlMutationData = runTestMutation("mutation_invalid_consignment_type", validUserToken(body = defaultBodyCode))
    response.errors.head.message should equal(expectedResponse.errors.head.message)
  }

  "addConsignment" should "link a new consignment to the creating user" in withContainers { case _: PostgreSQLContainer =>
    val expectedResponse: GraphqlMutationData = expectedMutationResponse("data_all")
    val response: GraphqlMutationData = runTestMutation("mutation_alldata", validUserToken(body = defaultBodyCode))
    response.data.get.addConsignment should equal(expectedResponse.data.get.addConsignment)

    response.data.get.addConsignment.userid should contain(userId)
  }

  "getConsignment" should "return all requested fields" in withContainers { case container: PostgreSQLContainer =>
    val utils = TestUtils(container.database)
    utils.createConsignment(defaultConsignmentId, userId, fixedSeriesId, "TEST-TDR-2021-MTB")

    val extensionMatch = "txt"
    val identificationBasisMatch = "TEST DATA identification"
    val puidMatch = "TEST DATA puid"
    val consignmentProperties = List("JudgmentType", "PublicRecordsConfirmed")
    consignmentProperties.foreach(utils.addConsignmentProperty)
    utils.addConsignmentMetadata(UUID.randomUUID(), defaultConsignmentId, "JudgmentType", "press_summary")
    utils.addConsignmentMetadata(UUID.randomUUID(), defaultConsignmentId, "PublicRecordsConfirmed", "true")

    List(SHA256ServerSideChecksum, "ClosurePeriod", "FoiExemptionAsserted", "ClosureStartDate", "FoiExemptionCode").foreach(utils.addFileProperty)

    utils.createFile(UUID.fromString(fileOneId), defaultConsignmentId, fileName = "fileOneName", parentId = parentUUID, fileRef = Some("REF1"), uploadMatchId = Some("1"))
    utils.createFile(UUID.fromString(fileTwoId), defaultConsignmentId, fileName = "fileTwoName", parentId = parentUUID, fileRef = Some("REF2"), uploadMatchId = Some("2"))
    utils.createFile(
      UUID.fromString(fileThreeId),
      defaultConsignmentId,
      fileName = "fileThreeName",
      parentId = parentUUID,
      fileRef = Some("REF3"),
      parentRef = Some("REF1"),
      uploadMatchId = Some("3")
    )

    utils.createFileStatusValues(UUID.randomUUID(), UUID.fromString(fileOneId), "FFID", "Success")
    utils.createFileStatusValues(UUID.randomUUID(), UUID.fromString(fileTwoId), "FFID", "Success")
    utils.createFileStatusValues(UUID.randomUUID(), UUID.fromString(fileThreeId), "FFID", "Success")

    utils.createFileStatusValues(UUID.randomUUID(), UUID.fromString(fileOneId), "ChecksumMatch", FailedValue.value)
    utils.createFileStatusValues(UUID.randomUUID(), UUID.fromString(fileTwoId), "ChecksumMatch", "Success")

    utils.createFileStatusValues(UUID.randomUUID(), UUID.fromString(fileTwoId), "Antivirus", FailedValue.value)

    utils.addAntivirusMetadata(fileOneId)

    utils.addFileMetadata("06209e0d-95d0-4f13-8933-e5b9d00eb435", fileOneId, SHA256ServerSideChecksum)
    utils.addFileMetadata("c4759aae-dc68-45ec-aee1-5a562c7b42cc", fileTwoId, SHA256ServerSideChecksum)
    utils.addFileMetadata(UUID.randomUUID().toString, fileOneId, "FoiExemptionCode", "FoiExemptionCode value")
    utils.addFileMetadata(UUID.randomUUID().toString, fileTwoId, "FoiExemptionCode", "FoiExemptionCode value")
    utils.addFileMetadata(UUID.randomUUID().toString, fileThreeId, "FoiExemptionCode", "FoiExemptionCode value")
    (clientSideProperties ++ defaultMetadataProperties).foreach(propertyName => {
      utils.addFileProperty(propertyName)
      val value = propertyName match {
        case "ClientSideFileLastModifiedDate" => "2021-03-11 12:30:30.592853"
        case "ClientSideFileSize"             => "2"
        case "TitleClosed"                    => "false"
        case "DescriptionClosed"              => "false"
        case _                                => s"$propertyName value"
      }
      utils.addFileMetadata(UUID.randomUUID().toString, fileOneId, propertyName, value)
      utils.addFileMetadata(UUID.randomUUID().toString, fileTwoId, propertyName, value)
      utils.addFileMetadata(UUID.randomUUID().toString, fileThreeId, propertyName, value)
    })
    utils.addFileMetadata(UUID.randomUUID().toString, fileThreeId, "ClosureStartDate", "2021-04-11 12:30:30.592853")
    utils.addFileMetadata(UUID.randomUUID().toString, fileThreeId, "FoiExemptionAsserted", "2021-03-12 12:30:30.592853")
    utils.addFileMetadata(UUID.randomUUID().toString, fileThreeId, "ClosurePeriod", "1")

    val fileOneFfidMetadataId = utils.addFFIDMetadata(fileOneId)
    utils.addFFIDMetadataMatches(fileOneFfidMetadataId.toString, extensionMatch, identificationBasisMatch, puidMatch)

    val fileTwoFfidMetadataId = utils.addFFIDMetadata(fileTwoId)
    utils.addFFIDMetadataMatches(fileTwoFfidMetadataId.toString, extensionMatch, identificationBasisMatch, puidMatch)

    val fileThreeFfidMetadataId = utils.addFFIDMetadata(fileThreeId)
    utils.addFFIDMetadataMatches(fileThreeFfidMetadataId.toString, extensionMatch, identificationBasisMatch, puidMatch)

    utils.addParentFolderName(defaultConsignmentId, "ALL CONSIGNMENT DATA PARENT FOLDER")
    utils.addTopLevelFolder(defaultConsignmentId, includeTopLevelFolder = true)

    utils.createConsignmentStatus(defaultConsignmentId, UploadType.id, CompletedValue.value, statusId = UUID.fromString("21f3a11d-05f4-4565-b668-8586644fd441"))

    val expectedResponse: GraphqlQueryData = expectedQueryResponse("data_all")
    val response: GraphqlQueryData = runTestQuery("query_alldata", validUserToken(body = defaultBodyCode))

    response should equal(expectedResponse)
  }

  "getConsignment" should "return the file metadata" in withContainers { case container: PostgreSQLContainer =>
    val utils = TestUtils(container.database)
    val consignmentId = UUID.fromString("c31b3d3e-1931-421b-a829-e2ef4cd8930c")
    val fileId = UUID.fromString("3ce8ef99-a999-4bae-8425-325a67f2d3da")

    val extensionMatch = "txt"
    val identificationBasisMatch = "TEST DATA identification"
    val puidMatch = "TEST DATA puid"

    utils.createConsignment(consignmentId, userId, fixedSeriesId)
    utils.createFile(fileId, consignmentId)

    generateMetadataPropertiesForFile(fileId, utils, addProperty = true)

    val fileOneFfidMetadataId = utils.addFFIDMetadata(fileId.toString)
    utils.addFFIDMetadataMatches(fileOneFfidMetadataId.toString, extensionMatch, identificationBasisMatch, puidMatch)

    val response: GraphqlQueryData = runTestQuery("query_filemetadata", validUserToken())
    val expectedResponse: GraphqlQueryData = expectedQueryResponse("data_file_metadata")
    response should equal(expectedResponse)
  }

  "getConsignment" should "return consignment metadata for the specified property names" in withContainers { case container: PostgreSQLContainer =>
    val utils = TestUtils(container.database)
    val consignmentId = UUID.fromString("c31b3d3e-1931-421b-a829-e2ef4cd8930c")
    val fileId = UUID.fromString("3ce8ef99-a999-4bae-8425-325a67f2d3da")

    val extensionMatch = "txt"
    val identificationBasisMatch = "TEST DATA identification"
    val puidMatch = "TEST DATA puid"

    utils.createConsignment(consignmentId, userId, fixedSeriesId)
    utils.createFile(fileId, consignmentId)
    val consignmentProperties = List("JudgmentType", "PublicRecordsConfirmed")
    consignmentProperties.foreach(utils.addConsignmentProperty)
    utils.addConsignmentMetadata(UUID.randomUUID(), consignmentId, "JudgmentType", "press_summary")
    utils.addConsignmentMetadata(UUID.randomUUID(), consignmentId, "PublicRecordsConfirmed", "true")

    generateMetadataPropertiesForFile(fileId, utils, addProperty = true)

    val fileOneFfidMetadataId = utils.addFFIDMetadata(fileId.toString)
    utils.addFFIDMetadataMatches(fileOneFfidMetadataId.toString, extensionMatch, identificationBasisMatch, puidMatch)

    val response: GraphqlQueryData = runTestQuery("query_consignment_metadata", validUserToken())
    val expectedResponse: GraphqlQueryData = expectedQueryResponse("data_consignment_metadata")
    response should equal(expectedResponse)
  }

  "getConsignment" should "return metadata review logs as a nested field" in withContainers { case container: PostgreSQLContainer =>
    val utils = TestUtils(container.database)
    val consignmentId = UUID.fromString("6e3b76c4-1745-4467-8ac5-b4dd736e1b3e")
    val logId = UUID.fromString("a1b2c3d4-e5f6-7890-abcd-ef1234567890")
    utils.createConsignment(consignmentId, userId)
    utils.addMetadataReviewLog(logId, consignmentId, userId, Approval.value)

    val response: GraphqlQueryData = runTestQuery("query_metadata_review_logs", validUserToken())
    val expectedResponse: GraphqlQueryData = expectedQueryResponse("data_metadata_review_logs")
    response.data should equal(expectedResponse.data)
  }

  "getConsignment" should "return empty ffid metadata if the ffid metadata is missing" in withContainers { case container: PostgreSQLContainer =>
    val utils = TestUtils(container.database)
    val consignmentId = UUID.fromString("c31b3d3e-1931-421b-a829-e2ef4cd8930c")
    val fileId = UUID.fromString("3ce8ef99-a999-4bae-8425-325a67f2d3da")

    utils.createConsignment(consignmentId, userId, fixedSeriesId)
    utils.createFile(fileId, consignmentId)
    generateMetadataPropertiesForFile(fileId, utils, addProperty = true)

    val response: GraphqlQueryData = runTestQuery("query_filemetadata", validUserToken())

    response.data.get.getConsignment.get.files.get.head.ffidMetadata.isEmpty should be(true)
  }

  "getConsignment" should "return multiple droid matches" in withContainers { case container: PostgreSQLContainer =>
    val utils = TestUtils(container.database)
    val consignmentId = UUID.fromString("c31b3d3e-1931-421b-a829-e2ef4cd8930c")
    val fileId = UUID.fromString("3ce8ef99-a999-4bae-8425-325a67f2d3da")

    utils.createConsignment(consignmentId, userId, fixedSeriesId)
    utils.createFile(fileId, consignmentId)
    generateMetadataPropertiesForFile(fileId, utils, addProperty = true)

    val fileOneFfidMetadataId = utils.addFFIDMetadata(fileId.toString)
    utils.addFFIDMetadataMatches(fileOneFfidMetadataId.toString, "ext1", "identification1", "puid1")
    utils.addFFIDMetadataMatches(fileOneFfidMetadataId.toString, "ext2", "identification2", "puid2")

    val response: GraphqlQueryData = runTestQuery("query_filemetadata", validUserToken())

    val expectedResponse: GraphqlQueryData = expectedQueryResponse("data_file_metadata_multiple_matches")

    response should equal(expectedResponse)
  }

  "getConsignment" should "return the expected data" in withContainers { case container: PostgreSQLContainer =>
    val utils = TestUtils(container.database)
    val consignmentId = UUID.fromString("6e3b76c4-1745-4467-8ac5-b4dd736e1b3e")
    utils.createConsignment(consignmentId, userId)

    val expectedResponse: GraphqlQueryData = expectedQueryResponse("data_some")
    val response: GraphqlQueryData = runTestQuery("query_somedata", validUserToken())
    response.data should equal(expectedResponse.data)
  }

  "getConsignment" should "return the stored totals rather than calculating them when they are set" in withContainers { case container: PostgreSQLContainer =>
    val utils = TestUtils(container.database)
    val consignmentId = UUID.fromString("6e3b76c4-1745-4467-8ac5-b4dd736e1b3e")
    val fileId = UUID.randomUUID()
    utils.createConsignment(consignmentId, userId)
    utils.createFile(fileId, consignmentId)
    utils.addFileProperty("ClientSideFileSize")
    utils.addFileMetadata(UUID.randomUUID().toString, fileId.toString, "ClientSideFileSize", "1")
    utils.setConsignmentTotals(consignmentId, totalFiles = 5, totalFileSize = 1234L)

    val expectedResponse: GraphqlQueryData = expectedQueryResponse("data_stored_totals")
    val response: GraphqlQueryData = runTestQuery("query_totals", validUserToken())
    response.data should equal(expectedResponse.data)
  }

  "getConsignment" should "calculate the totals when they are not stored" in withContainers { case container: PostgreSQLContainer =>
    val utils = TestUtils(container.database)
    val consignmentId = UUID.fromString("6e3b76c4-1745-4467-8ac5-b4dd736e1b3e")
    val fileId = UUID.randomUUID()
    utils.createConsignment(consignmentId, userId)
    utils.createFile(fileId, consignmentId)
    utils.addFileProperty("ClientSideFileSize")
    utils.addFileMetadata(UUID.randomUUID().toString, fileId.toString, "ClientSideFileSize", "1")

    val expectedResponse: GraphqlQueryData = expectedQueryResponse("data_calculated_totals")
    val response: GraphqlQueryData = runTestQuery("query_totals", validUserToken())
    response.data should equal(expectedResponse.data)
  }

  "getConsignment" should "allow a user with export access to return data" in withContainers { case container: PostgreSQLContainer =>
    val utils = TestUtils(container.database)
    val exportAccessToken = validBackendChecksToken("export")
    val consignmentId = UUID.fromString("6e3b76c4-1745-4467-8ac5-b4dd736e1b3e")
    utils.createConsignment(consignmentId, userId)

    val expectedResponse: GraphqlQueryData = expectedQueryResponse("data_some")
    val response: GraphqlQueryData = runTestQuery("query_somedata", exportAccessToken)
    response.data should equal(expectedResponse.data)
  }

  "getConsignment" should "allow a user with notify export details access to return data" in withContainers { case container: PostgreSQLContainer =>
    val utils = TestUtils(container.database)
    val notifyExportDetailsToken = validNotifyExportDetailsToken("notify_export_details")
    val consignmentId = UUID.fromString("6e3b76c4-1745-4467-8ac5-b4dd736e1b3e")
    utils.createConsignment(consignmentId, userId)

    val expectedResponse: GraphqlQueryData = expectedQueryResponse("data_some")
    val response: GraphqlQueryData = runTestQuery("query_somedata", notifyExportDetailsToken)
    response.data should equal(expectedResponse.data)
  }

  "getConsignment" should "allow a user of type TNAUser access to return data" in withContainers { case container: PostgreSQLContainer =>
    val utils = TestUtils(container.database)
    val consignmentId = UUID.fromString("6e3b76c4-1745-4467-8ac5-b4dd736e1b3e")
    val tnaUserId = UUID.fromString("c59cd886-6b12-4288-bf64-80c59f6a566a")
    val statusType = MetadataReviewType.id
    val statusValue = InProgressValue.value

    utils.createConsignment(consignmentId, userId)
    utils.createConsignmentStatus(consignmentId, statusType, statusValue)

    val expectedResponse: GraphqlQueryData = expectedQueryResponse("data_some")
    val response: GraphqlQueryData = runTestQuery("query_somedata", validTNAUserToken(userId = tnaUserId))
    response.data should equal(expectedResponse.data)
  }

  "getConsignment" should "allow TNA users to view standard consignments with file checks completed with issues" in withContainers { case container: PostgreSQLContainer =>
    val utils = TestUtils(container.database)
    val consignmentId = UUID.fromString("6e3b76c4-1745-4467-8ac5-b4dd736e1b3e")
    val tnaUserId = UUID.fromString("c59cd886-6b12-4288-bf64-80c59f6a566a")
    utils.createConsignment(consignmentId, userId)
    utils.createConsignmentStatus(consignmentId, "ServerChecksum", CompletedWithIssuesValue.value)

    val expectedResponse: GraphqlQueryData = expectedQueryResponse("data_some")
    val response: GraphqlQueryData = runTestQuery("query_somedata", validTNAUserToken(userId = tnaUserId))

    response.data should equal(expectedResponse.data)
  }

  "getConsignment" should "not allow a user to get a consignment that they did not create" in withContainers { case container: PostgreSQLContainer =>
    val utils = TestUtils(container.database)
    val consignmentId = UUID.fromString("f1dbc692-e56c-4d76-be94-d8d3d79bd38a")
    val otherUserId = "73abd1dc-294d-4068-b60d-c1cd4782d08d"
    utils.createConsignment(consignmentId, UUID.fromString(otherUserId))

    val response: GraphqlQueryData = runTestQuery("query_somedata", validUserToken())

    response.errors should have size 1
    response.errors.head.extensions.get.code should equal("NOT_AUTHORISED")
  }

  "getConsignment" should "return an error if a user queries without a consignment id argument" in withContainers { case _: PostgreSQLContainer =>
    val expectedResponse: GraphqlQueryData = expectedQueryResponse("data_error_no_consignmentid")
    val response: GraphqlQueryData = runTestQuery("query_no_consignmentid", validUserToken())
    response.errors.head.message should equal(expectedResponse.errors.head.message)
  }

  "getConsignment" should "return files and directories in the files list" in withContainers { case container: PostgreSQLContainer =>
    val utils = TestUtils(container.database)
    val consignmentId = UUID.fromString("e72d94d5-ae79-4a05-bee9-86d9dea2bcc9")
    utils.createConsignment(consignmentId, userId)
    utils.addFileProperty(SHA256ServerSideChecksum)
    defaultMetadataProperties.foreach(utils.addFileProperty)
    clientSideProperties.foreach(utils.addFileProperty)
    val topDirectory = UUID.fromString("ce0a51a5-a224-474f-b3a4-df75effd5b34")
    val subDirectory = UUID.fromString("2753ceca-4df3-436b-8891-78ad38e2e8c5")
    val fileId = UUID.fromString("6420152a-aaf2-4401-a309-f67ae35f5702")

    utils.createFile(topDirectory, consignmentId, NodeType.directoryTypeIdentifier, "directory", fileRef = Some("REF1"))
    utils.createFile(subDirectory, consignmentId, NodeType.directoryTypeIdentifier, "subDirectory", parentId = subDirectory.some, fileRef = Some("REF2"), parentRef = Some("REF1"))

    addDefaultMetaData(utils, topDirectory, addProperty = false)
    utils.addFileMetadata(UUID.randomUUID.toString, topDirectory.toString, "ClientSideOriginalFilepath", "directory")

    addDefaultMetaData(utils, subDirectory, addProperty = false)
    utils.addFileMetadata(UUID.randomUUID.toString, subDirectory.toString, "ClientSideOriginalFilepath", "directory")

    setUpFileAndStandardMetadata(consignmentId, fileId, utils, subDirectory.some, fileRef = Some("REF3"))

    val expectedResponse: GraphqlQueryData = expectedQueryResponse("data_files_and_directories")
    val response: GraphqlQueryData = runTestQuery("query_file_data", validUserToken())
    response.data should equal(expectedResponse.data)
  }

  "getConsignment" should "return all the file edges after the cursor up to the limit value" in withContainers { case container: PostgreSQLContainer =>
    val utils = TestUtils(container.database)
    setUpStandardConsignmentAndFiles(utils)

    val expectedResponse: GraphqlQueryData = expectedQueryResponse("data_paginated_files_cursor")
    val response: GraphqlQueryData = runTestQuery("query_paginated_files_cursor", validUserToken(body = defaultBodyCode))

    response should equal(expectedResponse)
  }

  "getConsignment" should "return all the file edges up to the limit where no cursor provided" in withContainers { case container: PostgreSQLContainer =>
    val utils = TestUtils(container.database)
    setUpStandardConsignmentAndFiles(utils)

    val expectedResponse: GraphqlQueryData = expectedQueryResponse("data_paginated_files_no_cursor")
    val response: GraphqlQueryData = runTestQuery("query_paginated_files_no_cursor", validUserToken(body = defaultBodyCode))

    response should equal(expectedResponse)
  }

  "getConsignment" should "return no file edges where limit set to 0" in withContainers { case container: PostgreSQLContainer =>
    val utils = TestUtils(container.database)
    setUpStandardConsignmentAndFiles(utils)

    val expectedResponse: GraphqlQueryData = expectedQueryResponse("data_paginated_files_limit_0")
    val response: GraphqlQueryData = runTestQuery("query_paginated_files_limit_0", validUserToken(body = defaultBodyCode))

    response should equal(expectedResponse)
  }

  "getConsignment" should "return all the file edges where non-existent cursor value provided, and filedId is greater than the cursor value" in withContainers {
    case container: PostgreSQLContainer =>
      val utils = TestUtils(container.database)
      setUpStandardConsignmentAndFiles(utils)

      val expectedResponse: GraphqlQueryData = expectedQueryResponse("data_paginated_files_non-existent_cursor")
      val response: GraphqlQueryData = runTestQuery("query_paginated_files_non-existent_cursor", validUserToken(body = defaultBodyCode))

      response should equal(expectedResponse)
  }

  "getConsignment" should
    "return all the file edges after the cursor to the maximum limit where the requested limit is greater than the maximum" in withContainers {
      case container: PostgreSQLContainer =>
        val utils = TestUtils(container.database)
        setUpStandardConsignmentAndFiles(utils)

        val expectedResponse: GraphqlQueryData = expectedQueryResponse("data_paginated_files_limit_greater_max")
        val response: GraphqlQueryData = runTestQuery("query_paginated_files_limit_greater_max", validUserToken(body = defaultBodyCode))

        response should equal(expectedResponse)
    }

  "getConsignment" should "return an error where no 'paginationInput' argument provided" in withContainers { case container: PostgreSQLContainer =>
    val utils = TestUtils(container.database)
    setUpStandardConsignmentAndFiles(utils)

    val expectedResponse: GraphqlQueryData = expectedQueryResponse("data_paginated_files_no_input")
    val response: GraphqlQueryData = runTestQuery("query_paginated_files_no_input", validUserToken(body = defaultBodyCode))

    response should equal(expectedResponse)
  }

  "getConsignment" should "return all the file edges in file name alphabetical order, up to the limit where no offset provided" in withContainers {
    case container: PostgreSQLContainer =>
      val utils = TestUtils(container.database)
      setUpStandardConsignmentAndFiles(utils)

      val expectedResponse: GraphqlQueryData = expectedQueryResponse("data_paginated_files_no_offset")
      val response: GraphqlQueryData = runTestQuery("query_paginated_files_no_offset", validUserToken(body = defaultBodyCode))

      response should equal(expectedResponse)
  }

  "getConsignment" should "return all the file edges in file name alphabetical order, using offset up to the limit value" in withContainers { case container: PostgreSQLContainer =>
    val utils = TestUtils(container.database)
    setUpStandardConsignmentAndFiles(utils)

    val expectedResponse: GraphqlQueryData = expectedQueryResponse("data_paginated_files_offset")
    val response: GraphqlQueryData = runTestQuery("query_paginated_files_offset", validUserToken(body = defaultBodyCode))

    response should equal(expectedResponse)
  }

  "getConsignment" should "return no file edges where offset provided is beyond number of files" in withContainers { case container: PostgreSQLContainer =>
    val utils = TestUtils(container.database)
    setUpStandardConsignmentAndFiles(utils)

    val expectedResponse: GraphqlQueryData = expectedQueryResponse("data_paginated_files_offset_max")
    val response: GraphqlQueryData = runTestQuery("query_paginated_files_offset_max", validUserToken(body = defaultBodyCode))

    response should equal(expectedResponse)
  }

  "getConsignment" should "return file edges in folder name alphabetical order, up to the limit where a folder Filter is provided" in withContainers {
    case container: PostgreSQLContainer =>
      val utils = TestUtils(container.database)
      setUpStandardConsignmentAndFiles(utils)

      val expectedResponse: GraphqlQueryData = expectedQueryResponse("data_paginated_files_folder_filter")
      val response: GraphqlQueryData = runTestQuery("query_paginated_files_folder_filter", validUserToken(body = defaultBodyCode))

      response should equal(expectedResponse)
  }

  "getConsignment" should "return file edges in file name alphabetical order, up to the limit where a file Filter is provided" in withContainers {
    case container: PostgreSQLContainer =>
      val utils = TestUtils(container.database)
      setUpStandardConsignmentAndFiles(utils)

      val expectedResponse: GraphqlQueryData = expectedQueryResponse("data_paginated_files_file_filter")
      val response: GraphqlQueryData = runTestQuery("query_paginated_files_file_filter", validUserToken(body = defaultBodyCode))

      response should equal(expectedResponse)
  }

  "getConsignment" should "return file edges in file name alphabetical order, up to the limit where a parentId Filter is provided" in withContainers {
    case container: PostgreSQLContainer =>
      val utils = TestUtils(container.database)
      setUpStandardConsignmentAndFiles(utils)

      val expectedResponse: GraphqlQueryData = expectedQueryResponse("data_paginated_files_parentid_filter")
      val response: GraphqlQueryData = runTestQuery("query_paginated_files_parentid_filter", validUserToken(body = defaultBodyCode))

      response should equal(expectedResponse)
  }

  "getConsignment" should "return the original file ID when the file is a redacted one" in withContainers { case container: PostgreSQLContainer =>
    val utils = TestUtils(container.database)
    val consignmentId = UUID.fromString("e72d94d5-ae79-4a05-bee9-86d9dea2bcc9")
    utils.createConsignment(consignmentId, userId)
    utils.addFileProperty(SHA256ServerSideChecksum)
    defaultMetadataProperties.foreach(utils.addFileProperty)
    clientSideProperties.foreach(utils.addFileProperty)
    utils.addFileProperty("OriginalFilepath")
    val originalFilePath = "/an/original/file/path"
    val topDirectory = UUID.fromString("ce0a51a5-a224-474f-b3a4-df75effd5b34")
    val redactedFileId = UUID.randomUUID()
    createDirectoryAndMetadata(consignmentId, topDirectory, utils, "directory", fileRef = Some("REF1"))

    utils.createFile(redactedFileId, consignmentId, fileName = "original_R.txt", parentId = topDirectory.some, fileRef = Some("REF2"))
    utils.addFileMetadata(UUID.randomUUID.toString, redactedFileId.toString, "OriginalFilepath", originalFilePath)

    val response: GraphqlQueryData = runTestQuery("query_redacted_original", validUserToken())
    val originalFile = for {
      data <- response.data
      consignment <- data.getConsignment
      files <- consignment.files
      file <- files.find(_.fileId == redactedFileId)
      originalFile <- file.originalFilePath
    } yield originalFile
    originalFile.contains(originalFilePath) should be(true)
  }

  "updateExportData" should "update the export data correctly" in withContainers { case container: PostgreSQLContainer =>
    val utils = TestUtils(container.database)
    utils.createConsignment(new FixedUUIDSource().uuid, userId)
    val consignmentId = UUID.fromString("6e3b76c4-1745-4467-8ac5-b4dd736e1b3e")
    val prefix = "json/updateexportdata_"
    val expectedResponse = getDataFromFile[GraphqlMutationExportData](prefix)("data_all")
    val token = validBackendChecksToken("export")
    val response: GraphqlMutationExportData = runTestRequest[GraphqlMutationExportData](prefix)("mutation_all", token)
    response.data should equal(expectedResponse.data)
    val exportLocationField = getConsignmentField(consignmentId, "ExportLocation", utils)
    val exportDatetimeField = getConsignmentField(consignmentId, "ExportDatetime", utils)
    val exportVersionField = getConsignmentField(consignmentId, "ExportVersion", utils)

    exportLocationField should equal("6e3b76c4-1745-4467-8ac5-b4dd736e1b3e.tar.gz")
    exportDatetimeField should equal("2020-01-01 09:00:00+00")
    exportVersionField should equal("0.0.0")
  }

  "updateTransferInitiated" should "update the transfer initiated date correctly" in withContainers { case container: PostgreSQLContainer =>
    val utils = TestUtils(container.database)
    utils.createConsignment(new FixedUUIDSource().uuid, userId)
    val prefix = "json/updatetransferinitiated_"
    val expectedResponse = getDataFromFile[GraphqlMutationTransferInitiated](prefix)("data_all")
    val response: GraphqlMutationTransferInitiated = runTestRequest[GraphqlMutationTransferInitiated](prefix)("mutation_all", validUserToken())
    response.data should equal(expectedResponse.data)
    val field = getConsignmentField(UUID.fromString("6e3b76c4-1745-4467-8ac5-b4dd736e1b3e"), _, utils)
    Option(field("TransferInitiatedDatetime")).isDefined should equal(true)
    field("TransferInitiatedBy") should equal(userId.toString)
  }

  "consignments" should "allow a user with reporting access to return consignments in a paginated format" in withContainers { case container: PostgreSQLContainer =>
    val utils = TestUtils(container.database)
    val consignmentId1 = UUID.fromString("c31b3d3e-1931-421b-a829-e2ef4cd8930c")
    val consignmentId2 = UUID.fromString("5c761efa-ae1a-4ec8-bb08-dc609fce51f8")
    val consignmentId3 = UUID.fromString("614d0cba-380f-4b09-a6e4-542413dd7f4a")

    val file1Id = UUID.fromString("9b003759-a9a2-4bf9-8e34-14079bdaed58")
    val file2Id = UUID.fromString("62c53beb-84d6-4676-80ea-b43f5329de72")
    val file3Id = UUID.fromString("6f9d3202-aca0-48b6-b464-6c0a2ff61bd8")

    val statusId1 = UUID.fromString("21f3a11d-05f4-4565-b668-8586644fd441")
    val statusId2 = UUID.fromString("d752ee66-514a-4076-a832-e627b0f855ad")
    val statusId3 = UUID.fromString("a6e82df6-af6d-4412-a8b9-69aa62bc52da")

    val consignmentParams: List[ConsignmentParams] = List(
      ConsignmentParams(consignmentId1, "consignment-ref1", List(file1Id), statusParams = List(StatusParams(statusId1, UploadType.id, CompletedValue.value))),
      ConsignmentParams(consignmentId2, "consignment-ref2", List(file2Id), statusParams = List(StatusParams(statusId2, UploadType.id, CompletedValue.value))),
      ConsignmentParams(consignmentId3, "consignment-ref3", List(file3Id), statusParams = List(StatusParams(statusId3, UploadType.id, CompletedValue.value)))
    )
    utils.addFileProperty(SHA256ServerSideChecksum)
    utils.addFileProperty("FoiExemptionCode")
    setUpConsignments(consignmentParams, utils, fileRef = "REF1")
    utils.addFileMetadata(UUID.randomUUID().toString, file1Id.toString, "FoiExemptionCode", "open")
    utils.addFileMetadata(UUID.randomUUID().toString, file2Id.toString, "FoiExemptionCode", "open")
    utils.addFileMetadata(UUID.randomUUID().toString, file3Id.toString, "FoiExemptionCode", "open")

    utils.createFileStatusValues(UUID.randomUUID(), file2Id, UploadType.id, "Success")
    utils.createFileStatusValues(UUID.randomUUID(), file3Id, UploadType.id, "Success")

    utils.createFileStatusValues(UUID.randomUUID(), file1Id, "FFID", "Success")
    utils.createFileStatusValues(UUID.randomUUID(), file1Id, "ChecksumMatch", "Success")
    utils.createFileStatusValues(UUID.randomUUID(), file1Id, "Antivirus", FailedValue.value)

    utils.createFileStatusValues(UUID.randomUUID(), file2Id, "FFID", "Success")
    utils.createFileStatusValues(UUID.randomUUID(), file2Id, "ChecksumMatch", FailedValue.value)
    utils.createFileStatusValues(UUID.randomUUID(), file2Id, "Antivirus", "Success")

    val reportingAccessToken = validReportingToken("reporting")

    val expectedResponse: GraphqlConsignmentsQueryData = expectedConsignmentsQueryResponse("data_all")
    val response: GraphqlConsignmentsQueryData = runConsignmentsTestQuery("query_alldata", reportingAccessToken)

    response.data.get.consignments should equal(expectedResponse.data.get.consignments)
  }

  "consignments" should "allow a user with reporting access to return requested fields for consignments in a paginated format" in withContainers {
    case container: PostgreSQLContainer =>
      val utils = TestUtils(container.database)
      val consignmentParams: List[ConsignmentParams] = List(
        ConsignmentParams(UUID.fromString("c31b3d3e-1931-421b-a829-e2ef4cd8930c"), "consignment-ref1", List()),
        ConsignmentParams(UUID.fromString("5c761efa-ae1a-4ec8-bb08-dc609fce51f8"), "consignment-ref2", List()),
        ConsignmentParams(UUID.fromString("e6dadac0-0666-4653-b462-adca0b988095"), "consignment-ref3", List())
      )

      setUpConsignments(consignmentParams, utils, "REF1")
      val reportingAccessToken = validReportingToken("reporting")

      val expectedResponse: GraphqlConsignmentsQueryData = expectedConsignmentsQueryResponse("data_some")
      val response: GraphqlConsignmentsQueryData = runConsignmentsTestQuery("query_somedata", reportingAccessToken)
      response.data.get.consignments.edges.size should equal(2)

      response.data should equal(expectedResponse.data)
  }

  "consignments" should "allow a user with reporting access to return requested fields for given page number" in withContainers { case container: PostgreSQLContainer =>
    val utils = TestUtils(container.database)
    val consignmentParams: List[ConsignmentParams] = List(
      ConsignmentParams(UUID.fromString("c31b3d3e-1931-421b-a829-e2ef4cd8930c"), "consignment-ref1", List()),
      ConsignmentParams(UUID.fromString("5c761efa-ae1a-4ec8-bb08-dc609fce51f8"), "consignment-ref2", List()),
      ConsignmentParams(UUID.fromString("e6dadac0-0666-4653-b462-adca0b988095"), "consignment-ref3", List())
    )

    setUpConsignments(consignmentParams, utils, "REF1")
    val reportingAccessToken = validReportingToken("reporting")

    val expectedResponse: GraphqlConsignmentsQueryData = expectedConsignmentsQueryResponse("data_current_page")
    val response: GraphqlConsignmentsQueryData = runConsignmentsTestQuery("query_with_current_page", reportingAccessToken)
    response.data.get.consignments.edges.size should equal(1)

    response.data should equal(expectedResponse.data)
  }

  "consignments" should "allow a user without reporting access to return only their consignments" in withContainers { case container: PostgreSQLContainer =>
    val utils = TestUtils(container.database)
    val consignmentParams: List[ConsignmentParams] = List(
      ConsignmentParams(UUID.fromString("c31b3d3e-1931-421b-a829-e2ef4cd8930c"), "consignment-ref1", List(UUID.fromString("9b003759-a9a2-4bf9-8e34-14079bdaed58"))),
      ConsignmentParams(UUID.fromString("5c761efa-ae1a-4ec8-bb08-dc609fce51f8"), "consignment-ref2", List(UUID.fromString("62c53beb-84d6-4676-80ea-b43f5329de72")))
    )
    val consignmentParams2: List[ConsignmentParams] = List(
      ConsignmentParams(UUID.fromString("614d0cba-380f-4b09-a6e4-542413dd7f4a"), "consignment-ref3", List(UUID.fromString("6f9d3202-aca0-48b6-b464-6c0a2ff61bd8")))
    )
    val user2Id = UUID.randomUUID()
    utils.addFileProperty(SHA256ServerSideChecksum)
    setUpConsignments(consignmentParams, utils, "REF1")
    setUpConsignmentsFor(consignmentParams2, utils, user2Id, "REF2")

    val userAccessToken = validUserTokenNoBody

    val expectedResponse: GraphqlConsignmentsQueryData = expectedConsignmentsQueryResponse("data_userId")
    val response: GraphqlConsignmentsQueryData = runConsignmentsTestQuery("query_with_userId", userAccessToken)

    response.data.get.consignments should equal(expectedResponse.data.get.consignments)
  }

  "consignments" should "allow a user with reporting access to filter consignments by userId" in withContainers { case container: PostgreSQLContainer =>
    val utils = TestUtils(container.database)
    val consignmentParams: List[ConsignmentParams] = List(
      ConsignmentParams(UUID.fromString("c31b3d3e-1931-421b-a829-e2ef4cd8930c"), "consignment-ref1", List(UUID.fromString("9b003759-a9a2-4bf9-8e34-14079bdaed58"))),
      ConsignmentParams(UUID.fromString("5c761efa-ae1a-4ec8-bb08-dc609fce51f8"), "consignment-ref2", List(UUID.fromString("62c53beb-84d6-4676-80ea-b43f5329de72")))
    )
    val consignmentParams2: List[ConsignmentParams] = List(
      ConsignmentParams(UUID.fromString("614d0cba-380f-4b09-a6e4-542413dd7f4a"), "consignment-ref3", List(UUID.fromString("6f9d3202-aca0-48b6-b464-6c0a2ff61bd8")))
    )
    val user2Id = UUID.randomUUID()
    utils.addFileProperty(SHA256ServerSideChecksum)
    setUpConsignments(consignmentParams, utils, "REF1")
    setUpConsignmentsFor(consignmentParams2, utils, user2Id, "REF2")

    val reportingAccessToken = validReportingToken("reporting")

    val expectedResponse: GraphqlConsignmentsQueryData = expectedConsignmentsQueryResponse("data_userId")
    val response: GraphqlConsignmentsQueryData = runConsignmentsTestQuery("query_with_userId", reportingAccessToken)

    response.data.get.consignments should equal(expectedResponse.data.get.consignments)
  }

  "consignments" should "not allow a user without reporting access to access consignments without passing userId" in withContainers { case container: PostgreSQLContainer =>
    val utils = TestUtils(container.database)
    val consignmentParams: List[ConsignmentParams] = List(
      ConsignmentParams(UUID.fromString("c31b3d3e-1931-421b-a829-e2ef4cd8930c"), "consignment-ref1", List(UUID.fromString("9b003759-a9a2-4bf9-8e34-14079bdaed58"))),
      ConsignmentParams(UUID.fromString("5c761efa-ae1a-4ec8-bb08-dc609fce51f8"), "consignment-ref2", List(UUID.fromString("62c53beb-84d6-4676-80ea-b43f5329de72")))
    )
    utils.addFileProperty(SHA256ServerSideChecksum)
    setUpConsignments(consignmentParams, utils, "REF1")

    val userAccessToken = validUserTokenNoBody

    val response: GraphqlConsignmentsQueryData = runConsignmentsTestQuery("query_no_userId", userAccessToken)

    response.errors should have size 1
    response.errors.head.extensions.get.code should equal("NOT_AUTHORISED")
  }

  "consignments" should "not allow a user without reporting access to access other users' consignments" in withContainers { case container: PostgreSQLContainer =>
    val utils = TestUtils(container.database)
    val consignmentParams: List[ConsignmentParams] = List(
      ConsignmentParams(UUID.fromString("c31b3d3e-1931-421b-a829-e2ef4cd8930c"), "consignment-ref1", List(UUID.fromString("9b003759-a9a2-4bf9-8e34-14079bdaed58"))),
      ConsignmentParams(UUID.fromString("5c761efa-ae1a-4ec8-bb08-dc609fce51f8"), "consignment-ref2", List(UUID.fromString("62c53beb-84d6-4676-80ea-b43f5329de72")))
    )
    val consignmentParams2: List[ConsignmentParams] = List(
      ConsignmentParams(UUID.fromString("614d0cba-380f-4b09-a6e4-542413dd7f4a"), "consignment-ref3", List(UUID.fromString("6f9d3202-aca0-48b6-b464-6c0a2ff61bd8")))
    )
    val user2Id = UUID.fromString("fa8487b7-c76a-4816-8084-ee1139c92f98")
    utils.addFileProperty(SHA256ServerSideChecksum)
    setUpConsignments(consignmentParams, utils, "REF1")
    setUpConsignmentsFor(consignmentParams2, utils, user2Id, "REF2")

    val userAccessToken = validUserTokenNoBody

    val response: GraphqlConsignmentsQueryData = runConsignmentsTestQuery("query_other_userId", userAccessToken)

    response.errors should have size 1
    response.errors.head.extensions.get.code should equal("NOT_AUTHORISED")
  }

  "consignments" should "allow a user with reporting access to filter consignments by consignment type" in withContainers { case container: PostgreSQLContainer =>
    val utils = TestUtils(container.database)
    val consignmentParams: List[ConsignmentParams] = List(
      ConsignmentParams(UUID.fromString("c31b3d3e-1931-421b-a829-e2ef4cd8930c"), "consignment-ref1", Nil),
      ConsignmentParams(UUID.fromString("5c761efa-ae1a-4ec8-bb08-dc609fce51f8"), "consignment-ref2", Nil, "judgment")
    )

    utils.addFileProperty(SHA256ServerSideChecksum)
    setUpConsignments(consignmentParams, utils, "REF1")

    val reportingAccessToken = validReportingToken("reporting")

    val expectedResponse: GraphqlConsignmentsQueryData = expectedConsignmentsQueryResponse("data_consignment_type")
    val response: GraphqlConsignmentsQueryData = runConsignmentsTestQuery("query_with_consignment_type", reportingAccessToken)

    response.data.get.consignments should equal(expectedResponse.data.get.consignments)
  }

  "consignments" should "throw an error if user does not have reporting access" in withContainers { case _: PostgreSQLContainer =>
    val exportAccessToken = invalidReportingToken()
    val response: GraphqlConsignmentsQueryData = runConsignmentsTestQuery("query_somedata", exportAccessToken)

    response.errors should have size 1
    response.errors.head.extensions.get.code should equal("NOT_AUTHORISED")
  }

  "consignments" should "correctly deserialize orderBy enums and return ordered results" in withContainers { case container: PostgreSQLContainer =>
    val utils = TestUtils(container.database)

    val consignment1 = UUID.randomUUID()
    val consignment2 = UUID.randomUUID()

    utils.createConsignment(consignmentId = consignment1, consignmentRef = "ref-b", userId = userId, timestamp = Timestamp.from(Instant.parse("2024-01-01T10:00:00Z")))
    utils.createConsignment(consignmentId = consignment2, consignmentRef = "ref-a", userId = userId, timestamp = Timestamp.from(Instant.parse("2024-01-02T10:00:00Z")))

    val reportingAccessToken = validReportingToken("reporting")

    val response1 = runConsignmentsTestQuery("query_orderBy_createdDatetime_asc", reportingAccessToken)
    response1.errors should be(empty)
    response1.data.get.consignments.edges.map(_.node.consignmentid.get) should equal(List(consignment1, consignment2))

    val response2 = runConsignmentsTestQuery("query_orderBy_consignmentReference_desc", reportingAccessToken)
    response2.errors should be(empty)
    response2.data.get.consignments.edges.map(_.node.consignmentid.get) should equal(List(consignment1, consignment2))
  }

  // TODO: Remove these two tests when the deprecated getConsignmentsForMetadataReview query is removed from ConsignmentFields
  "getConsignmentsForMetadataReview" should "return InProgress consignments as Consignment type for TNA user" in withContainers { case container: PostgreSQLContainer =>
    val utils = TestUtils(container.database)
    utils.createConsignment(defaultConsignmentId, userId, fixedSeriesId, "TEST-TDR-2024-AFK")
    val consignmentId2 = UUID.fromString("e169c625-ba5f-4d7c-bbdf-af71ff4cc179")
    utils.createConsignment(consignmentId2, userId, fixedSeriesId, "TEST-TDR-2024-BRB")

    utils.createConsignmentStatus(defaultConsignmentId, MetadataReviewType.id, InProgressValue.value, statusId = UUID.fromString("21f3a11d-05f4-4565-b668-8586644fd441"))
    utils.createConsignmentStatus(consignmentId2, MetadataReviewType.id, InProgressValue.value, statusId = UUID.fromString("f19b1fe5-5763-4f59-896a-6f16f55a4063"))

    val expectedResponse: ConsignmentsForMetadataReviewData = expectedGetConsignmentForMetadataResponse("data_all")
    val response: ConsignmentsForMetadataReviewData = runGetConsignmentsForMetadataReview("query_alldata", validTNAUserToken(body = defaultBodyCode))

    response should equal(expectedResponse)
  }

  "getConsignmentsForMetadataReview" should "throw an error if user is not a TNAUser" in withContainers { case _: PostgreSQLContainer =>
    val response: ConsignmentsForMetadataReviewData = runGetConsignmentsForMetadataReview("query_alldata", validUserToken(body = defaultBodyCode))

    response.errors should have size 1
    response.errors.head.extensions.get.code should equal("NOT_AUTHORISED")
  }

  "getConsignmentReviewDetails" should "return all consignments when statusFilter is omitted" in withContainers { case container: PostgreSQLContainer =>
    val utils = TestUtils(container.database)
    utils.createConsignment(defaultConsignmentId, userId, fixedSeriesId, "TEST-TDR-2024-AFK")
    val consignmentId2 = UUID.fromString("e169c625-ba5f-4d7c-bbdf-af71ff4cc179")
    utils.createConsignment(consignmentId2, userId, fixedSeriesId, "TEST-TDR-2024-BRB")

    utils.createConsignmentStatus(defaultConsignmentId, MetadataReviewType.id, InProgressValue.value, statusId = UUID.fromString("21f3a11d-05f4-4565-b668-8586644fd441"))
    utils.createConsignmentStatus(consignmentId2, MetadataReviewType.id, CompletedValue.value, statusId = UUID.fromString("f19b1fe5-5763-4f59-896a-6f16f55a4063"))

    utils.addMetadataReviewLog(UUID.randomUUID(), defaultConsignmentId, userId, Submission.value)
    utils.addMetadataReviewLog(UUID.randomUUID(), consignmentId2, userId, Approval.value)

    val expectedResponse: MetadataReviewDetailsResultData = expectedGetConsignmentReviewDetailsResponse("data_all")
    val response: MetadataReviewDetailsResultData = runGetConsignmentReviewDetails("query_alldata", validTNAUserToken(body = defaultBodyCode))

    response should equal(expectedResponse)
  }

  "getConsignmentReviewDetails" should "return only Requested consignments when statusFilter is 'Requested'" in withContainers { case container: PostgreSQLContainer =>
    val utils = TestUtils(container.database)
    utils.createConsignment(defaultConsignmentId, userId, fixedSeriesId, "TEST-TDR-2024-AFK")
    val consignmentId2 = UUID.fromString("e169c625-ba5f-4d7c-bbdf-af71ff4cc179")
    utils.createConsignment(consignmentId2, userId, fixedSeriesId, "TEST-TDR-2024-BRB")

    utils.createConsignmentStatus(defaultConsignmentId, MetadataReviewType.id, InProgressValue.value, statusId = UUID.fromString("21f3a11d-05f4-4565-b668-8586644fd441"))
    utils.createConsignmentStatus(consignmentId2, MetadataReviewType.id, CompletedValue.value, statusId = UUID.fromString("f19b1fe5-5763-4f59-896a-6f16f55a4063"))

    utils.addMetadataReviewLog(UUID.randomUUID(), defaultConsignmentId, userId, Submission.value)
    utils.addMetadataReviewLog(UUID.randomUUID(), consignmentId2, userId, Approval.value)

    val expectedResponse: MetadataReviewDetailsResultData = expectedGetConsignmentReviewDetailsResponse("data_default")
    val response: MetadataReviewDetailsResultData = runGetConsignmentReviewDetails("query_default", validTNAUserToken(body = defaultBodyCode))

    response should equal(expectedResponse)
  }

  "getConsignmentReviewDetails" should "throw an error if user is not a TNAUser" in withContainers { case _: PostgreSQLContainer =>
    val response: MetadataReviewDetailsResultData = runGetConsignmentReviewDetails("query_alldata", validUserToken(body = defaultBodyCode))

    response.errors should have size 1
    response.errors.head.extensions.get.code should equal("NOT_AUTHORISED")
  }

  "getConsignmentFileCheckFailures" should "return standard consignments with CompletedWithIssues upload checks and their statuses for TNA users" in withContainers {
    case container: PostgreSQLContainer =>
      val utils = TestUtils(container.database)
      utils.createConsignment(defaultConsignmentId, userId, consignmentRef = "TEST-TDR-2024-AFK")
      utils.createConsignmentStatus(defaultConsignmentId, "ServerChecksum", CompletedWithIssuesValue.value)
      utils.createConsignmentStatus(defaultConsignmentId, "ServerFFID", InProgressValue.value)
      utils.createConsignmentStatus(defaultConsignmentId, "ClientChecks", CompletedValue.value)
      val completedId = UUID.randomUUID()
      utils.createConsignment(completedId, userId)
      utils.createConsignmentStatus(completedId, "ServerChecksum", CompletedValue.value)
      val judgmentId = UUID.randomUUID()
      utils.createConsignment(judgmentId, userId, consignmentType = "judgment")
      utils.createConsignmentStatus(judgmentId, "ClientChecks", CompletedWithIssuesValue.value)
      val unrelatedId = UUID.randomUUID()
      utils.createConsignment(unrelatedId, userId)
      utils.createConsignmentStatus(unrelatedId, UploadType.id, CompletedWithIssuesValue.value)
      Seq("InProgress", FailedValue.value, "").foreach { value =>
        val nonFailedId = UUID.randomUUID()
        utils.createConsignment(nonFailedId, userId)
        utils.createConsignmentStatus(nonFailedId, "ClientChecks", value)
      }

      val response = runTestRequest[UploadFailuresResultData](getConsignmentFileCheckFailuresJsonFilePrefix)("query_alldata", validTNAUserToken(body = defaultBodyCode))

      response.errors should be(empty)
      val consignments = response.data.get.getConsignmentFileCheckFailures
      consignments should have size 1
      val consignment = consignments.head
      consignment.consignmentid should be(defaultConsignmentId)
      consignment.consignmentReference should be("TEST-TDR-2024-AFK")
      consignment.consignmentType should be("standard")
      consignment.seriesName should be(Some("seriesName"))
      consignment.transferringBodyName should be(Some("transferringBodyName"))
      consignment.consignmentStatuses.map(status => (status.statusType, status.value)) should contain theSameElementsAs Seq(
        ("ServerChecksum", CompletedWithIssuesValue.value),
        ("ServerFFID", InProgressValue.value),
        ("ClientChecks", CompletedValue.value)
      )
  }

  "getConsignmentFileCheckFailures" should "return only the requested consignment when an ID is supplied" in withContainers { case container: PostgreSQLContainer =>
    val utils = TestUtils(container.database)
    utils.createConsignment(defaultConsignmentId, userId)
    utils.createConsignmentStatus(defaultConsignmentId, "ClientChecks", CompletedWithIssuesValue.value)
    val otherId = UUID.randomUUID()
    utils.createConsignment(otherId, userId)
    utils.createConsignmentStatus(otherId, "ServerChecksum", CompletedWithIssuesValue.value)

    val response = runTestRequest[UploadFailuresResultData](getConsignmentFileCheckFailuresJsonFilePrefix)("query_byid", validTNAUserToken(body = defaultBodyCode))

    response.errors should be(empty)
    response.data.get.getConsignmentFileCheckFailures.map(_.consignmentid) should be(List(defaultConsignmentId))

    val nullResponse = runTestRequest[UploadFailuresResultData](getConsignmentFileCheckFailuresJsonFilePrefix)("query_nullid", validTNAUserToken(body = defaultBodyCode))

    nullResponse.errors should be(empty)
    nullResponse.data.get.getConsignmentFileCheckFailures.map(_.consignmentid) should contain theSameElementsAs List(defaultConsignmentId, otherId)
  }

  "getConsignmentFileCheckFailures" should "return an empty list when the requested ID does not match" in withContainers { case container: PostgreSQLContainer =>
    val utils = TestUtils(container.database)
    val otherId = UUID.randomUUID()
    utils.createConsignment(otherId, userId)
    utils.createConsignmentStatus(otherId, "ClientChecks", CompletedWithIssuesValue.value)

    val response = runTestRequest[UploadFailuresResultData](getConsignmentFileCheckFailuresJsonFilePrefix)("query_byid", validTNAUserToken(body = defaultBodyCode))

    response.errors should be(empty)
    response.data.get.getConsignmentFileCheckFailures should be(empty)
  }

  "getConsignmentFileCheckFailures" should "return an empty list when there are no matching consignments" in withContainers { case _: PostgreSQLContainer =>
    val response = runTestRequest[UploadFailuresResultData](getConsignmentFileCheckFailuresJsonFilePrefix)("query_alldata", validTNAUserToken(body = defaultBodyCode))

    response.errors should be(empty)
    response.data.get.getConsignmentFileCheckFailures should be(empty)
  }

  "getConsignmentFileCheckFailures" should "exclude the requested consignment when its check is InProgress" in withContainers { case container: PostgreSQLContainer =>
    val utils = TestUtils(container.database)
    utils.createConsignment(defaultConsignmentId, userId)
    utils.createConsignmentStatus(defaultConsignmentId, "ClientChecks", InProgressValue.value)

    val response = runTestRequest[UploadFailuresResultData](getConsignmentFileCheckFailuresJsonFilePrefix)("query_byid", validTNAUserToken(body = defaultBodyCode))

    response.errors should be(empty)
    response.data.get.getConsignmentFileCheckFailures should be(empty)
  }

  "getConsignmentFileCheckFailures" should "reject users who are not TNA users" in withContainers { case _: PostgreSQLContainer =>
    val response = runTestRequest[UploadFailuresResultData](getConsignmentFileCheckFailuresJsonFilePrefix)("query_alldata", validUserToken(body = defaultBodyCode))

    response.errors should have size 1
    response.errors.head.extensions.get.code should be("NOT_AUTHORISED")

    val filteredResponse = runTestRequest[UploadFailuresResultData](getConsignmentFileCheckFailuresJsonFilePrefix)("query_byid", validUserToken(body = defaultBodyCode))

    filteredResponse.errors should have size 1
    filteredResponse.errors.head.extensions.get.code should be("NOT_AUTHORISED")
  }

  "startUpload" should "add the upload status, update the parent folder and 'IncludeTopLevelFolder' fields" in withContainers { case container: PostgreSQLContainer =>
    val utils = TestUtils(container.database)
    val consignmentId = new FixedUUIDSource().uuid
    utils.createConsignment(consignmentId, userId)
    runTestStartUploadMutation("mutation_alldata", validUserToken())

    val consignment = utils.getConsignment(consignmentId)
    consignment.getString("ParentFolder") should equal("parent")
    consignment.getBoolean("IncludeTopLevelFolder") should equal(true)
    utils.getConsignmentStatus(consignmentId, UploadType.id).getString("Value") should equal(InProgressValue.value)
  }

  "startUpload" should "return an error if the upload is in progress" in withContainers { case container: PostgreSQLContainer =>
    val utils = TestUtils(container.database)

    val consignmentId = new FixedUUIDSource().uuid
    utils.createConsignment(consignmentId, userId)
    utils.createConsignmentStatus(consignmentId, UploadType.id, InProgressValue.value)
    val response = runTestStartUploadMutation("mutation_alldata", validUserToken())

    response.errors.size should equal(1)
    response.errors.head.message should equal("Existing consignment upload status is 'InProgress', so cannot start new upload")
  }

  "startUpload" should "return an error if the upload is complete" in withContainers { case container: PostgreSQLContainer =>
    val utils = TestUtils(container.database)

    val consignmentId = new FixedUUIDSource().uuid
    utils.createConsignment(consignmentId, userId)
    utils.createConsignmentStatus(consignmentId, UploadType.id, "Complete")
    val response = runTestStartUploadMutation("mutation_alldata", validUserToken())

    response.errors.size should equal(1)
    response.errors.head.message should equal("Existing consignment upload status is 'Complete', so cannot start new upload")
  }

  "updateSeriesIdOfConsignment" should "update the consignment with a series id" in withContainers { case container: PostgreSQLContainer =>
    val utils = TestUtils(container.database)
    utils.createConsignment(new FixedUUIDSource().uuid, userId)

    val seriesId = "4252c920-b1ac-4b0a-9711-33409b8fae6e"
    val seriesCode = UUID.randomUUID().toString
    utils.addSeries(UUID.fromString(seriesId), fixedBodyId, code = seriesCode)

    val expectedResponse: GraphqlMutationUpdateSeriesIdOfConsignment = expectedUpdateConsignmentSeriesIdMutationResponse("data_all")
    val response: GraphqlMutationUpdateSeriesIdOfConsignment =
      runUpdateConsignmentSeriesIdMutation("mutation_all", validUserToken(body = defaultBodyCode))

    response.data.get.updateConsignmentSeriesId should equal(expectedResponse.data.get.updateConsignmentSeriesId)
    val field = getConsignmentField(UUID.fromString("6e3b76c4-1745-4467-8ac5-b4dd736e1b3e"), _, utils)
    field("SeriesId") should equal(seriesId)
  }

  "updateSeriesIdOfConsignment" should "throw an error if 'standard' user's body is not the same as the series body" in withContainers { case container: PostgreSQLContainer =>
    val utils = TestUtils(container.database)
    utils.createConsignment(new FixedUUIDSource().uuid, userId)

    val seriesId = "4252c920-b1ac-4b0a-9711-33409b8fae6b"
    val seriesCode = UUID.randomUUID().toString
    utils.addSeries(UUID.fromString(seriesId), fixedBodyId, code = seriesCode)

    val expectedResponse: GraphqlMutationUpdateSeriesIdOfConsignment = expectedUpdateConsignmentSeriesIdMutationResponse("data_incorrect_body")
    val response: GraphqlMutationUpdateSeriesIdOfConsignment =
      runUpdateConsignmentSeriesIdMutation("mutation_incorrect_body", validUserToken(body = "incorrect"))

    response.errors.head.message should equal(expectedResponse.errors.head.message)
  }

  "updateConsignmentMetadataSchemaLibraryVersion" should "update the consignment schema library version with version" in withContainers { case container: PostgreSQLContainer =>
    val utils = TestUtils(container.database)
    utils.createConsignment(new FixedUUIDSource().uuid, userId)

    val expectedResponse: GraphqlMutationUpdateMetadataSchemaLibraryVersion = expectedUpdateConsignmentMetadataSchemaLibraryVersionResponse("data_all")
    val response: GraphqlMutationUpdateMetadataSchemaLibraryVersion =
      runUpdateConsignmentMetadataSchemaLibraryVersionMutation("mutation_all", validUserToken(body = defaultBodyCode))

    response.data.get.updateConsignmentMetadataSchemaLibraryVersion should equal(expectedResponse.data.get.updateConsignmentMetadataSchemaLibraryVersion)
  }

  "updateClientSideDraftMetadataFileName" should "update the consignment client side draft metadata file name" in withContainers { case container: PostgreSQLContainer =>
    val utils = TestUtils(container.database)
    utils.createConsignment(new FixedUUIDSource().uuid, userId)

    val expectedResponse: GraphqlMutationUpdateDraftMetadataFileName = expectedUpdateClientSideDraftMetadataFileNameResponse("data_all")
    val response: GraphqlMutationUpdateDraftMetadataFileName =
      runUpdateClientSideDraftMetadataFileNameMutation("mutation_all", validUserToken(body = defaultBodyCode))

    response.data.get.updateClientSideDraftMetadataFileName should equal(expectedResponse.data.get.updateClientSideDraftMetadataFileName)
  }

  "updateParentFolder" should "update the parent folder for a consignment" in withContainers { case container: PostgreSQLContainer =>
    val utils = TestUtils(container.database)
    utils.createConsignment(new FixedUUIDSource().uuid, userId)

    val expectedResponse: GraphqlMutationUpdateParentFolder = expectedUpdateParentFolderResponse("data_all")
    val response: GraphqlMutationUpdateParentFolder = runUpdateUpdateParentFolderMutation("mutation_all", validUserToken(body = defaultBodyCode))

    response.data.get.updateParentFolder should equal(expectedResponse.data.get.updateParentFolder)
  }

  private def checkConsignmentExists(consignmentId: UUID, utils: TestUtils): Unit = {
    val result = utils.getConsignment(consignmentId)
    result.getString("ConsignmentId") should equal(consignmentId.toString)
  }

  private def getConsignmentField(consignmentId: UUID, field: String, utils: TestUtils): String = {
    val result = utils.getConsignment(consignmentId)
    result.getString(field)
  }

  private def setUpConsignments(consignmentParams: List[ConsignmentParams], utils: TestUtils, fileRef: String): Unit = {
    (defaultMetadataProperties ++ clientSideProperties).foreach(prop => utils.addFileProperty(prop))

    setUpConsignmentsFor(consignmentParams, utils, userId, fileRef)
  }

  private def setUpConsignmentsFor(consignmentParams: List[ConsignmentParams], utils: TestUtils, userId: UUID, fileRef: String): Unit = {
    consignmentParams.zipWithIndex.foreach { case (ps, index) =>
      utils.createConsignment(ps.consignmentId, userId, fixedSeriesId, consignmentRef = ps.consignmentRef, bodyId = fixedBodyId, consignmentType = ps.consignmentType)
      utils.addParentFolderName(ps.consignmentId, "ALL CONSIGNMENT DATA PARENT FOLDER")
      ps.fileIds.foreach { fs =>
        setUpFileAndStandardMetadata(ps.consignmentId, fs, utils, fileRef = Some(s"$fileRef$index"))
      }
      if (ps.statusParams.isEmpty) {
        utils.createConsignmentStatus(ps.consignmentId, UploadType.id, CompletedValue.value)
      } else {
        ps.statusParams.foreach(sp => {
          utils.createConsignmentStatus(ps.consignmentId, sp.statusType, sp.value, createdDate = sp.createdDatetime, statusId = sp.statusId)
        })
      }
    }
  }

  private def setUpFileAndStandardMetadata(
      consignmentId: UUID,
      fileId: UUID,
      utils: TestUtils,
      parentId: Option[UUID] = None,
      fileRef: Option[Reference],
      parentRef: Option[Reference] = None
  ): Unit = {
    utils.createFile(fileId, consignmentId, parentId = parentId, fileRef = fileRef, parentRef = parentRef)
    generateMetadataPropertiesForFile(fileId, utils, addProperty = false)
    utils.addAntivirusMetadata(fileId.toString)
    utils.addFileMetadata(UUID.randomUUID().toString, fileId.toString, SHA256ServerSideChecksum)
    setUpStandardFFIDMatchesForFile(fileId, utils)
  }

  private def generateMetadataPropertiesForFile(fileId: UUID, utils: TestUtils, addProperty: Boolean): Unit = {
    addDefaultMetaData(utils, fileId, addProperty)
    addClientSideProperties(utils, fileId, addProperty)
  }

  private def createDirectoryAndMetadata(
      consignmentId: UUID,
      fileId: UUID,
      utils: TestUtils,
      fileName: String,
      parentId: Option[UUID] = None,
      fileRef: Option[Reference],
      parentRef: Option[Reference] = None
  ): UUID = {
    utils.createFile(fileId, consignmentId, NodeType.directoryTypeIdentifier, fileName, parentId = parentId, fileRef = fileRef, parentRef = parentRef)
    addDefaultMetaData(utils, fileId, addProperty = false)
    utils.addFileMetadata(UUID.randomUUID.toString, fileId.toString, "ClientSideOriginalFilepath", fileName)
    fileId
  }

  private def addDefaultMetaData(utils: TestUtils, parentId: UUID, addProperty: Boolean): Unit = {
    defaultMetadataProperties.foreach { defaultMetadataProperty =>
      if (addProperty) {
        utils.addFileProperty(defaultMetadataProperty)
      }
      utils.addFileMetadata(
        UUID.randomUUID().toString,
        parentId.toString,
        defaultMetadataProperty,
        setPropertyDefaultValues(defaultMetadataProperty)
      )
    }
  }

  private def addClientSideProperties(utils: TestUtils, parentId: UUID, addProperty: Boolean): Unit = {
    clientSideProperties.foreach { clientSideProperty =>
      if (addProperty) {
        utils.addFileProperty(clientSideProperty)
      }
      utils.addFileMetadata(
        UUID.randomUUID().toString,
        parentId.toString,
        clientSideProperty,
        clientSideProperty match {
          case "ClientSideFileLastModifiedDate" => s"2021-02-08 16:00:00"
          case "ClientSideFileSize"             => "1"
          case _                                => s"$clientSideProperty value"
        }
      )
    }
  }

  private def setUpStandardFFIDMatchesForFile(fileId: UUID, utils: TestUtils): Unit = {
    val extensionMatch = "txt"
    val identificationBasisMatch = "TEST DATA identification"
    val puidMatch = "TEST DATA puid"

    val fileFfidMetadataId = utils.addFFIDMetadata(fileId.toString)
    utils.addFFIDMetadataMatches(fileFfidMetadataId.toString, extensionMatch, identificationBasisMatch, puidMatch)
  }

  private def setUpStandardConsignmentAndFiles(utils: TestUtils): Unit = {
    utils.createConsignment(defaultConsignmentId, userId, fixedSeriesId, "TEST-TDR-2021-MTB")
    utils.createFile(parentUUID.get, defaultConsignmentId, NodeType.directoryTypeIdentifier, "parentFolderName")
    utils.createFile(UUID.fromString(fileOneId), defaultConsignmentId, fileName = "fileOneName", parentId = parentUUID, uploadMatchId = Some("1"))
    utils.createFile(UUID.fromString(fileTwoId), defaultConsignmentId, fileName = "fileTwoName", parentId = parentUUID, uploadMatchId = Some("2"))
    utils.createFile(UUID.fromString(fileThreeId), defaultConsignmentId, fileName = "fileThreeName", parentId = parentUUID, uploadMatchId = Some("3"))
    utils.addParentFolderName(defaultConsignmentId, "ALL CONSIGNMENT DATA PARENT FOLDER")
    utils.createConsignmentStatus(defaultConsignmentId, UploadType.id, CompletedValue.value)
  }
}

case class StatusParams(statusId: UUID, statusType: String, value: String, createdDatetime: Timestamp = Timestamp.from(FixedTimeSource.now))

case class ConsignmentParams(consignmentId: UUID, consignmentRef: String, fileIds: List[UUID], consignmentType: String = "standard", statusParams: List[StatusParams] = Nil)
