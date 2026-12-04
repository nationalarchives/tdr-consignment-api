package uk.gov.nationalarchives.tdr.api.db.repository

import com.dimafeng.testcontainers.PostgreSQLContainer
import org.scalatest.concurrent.ScalaFutures
import org.scalatest.matchers.should.Matchers
import org.scalatest.prop.TableDrivenPropertyChecks
import org.scalatest.time.{Seconds, Span}
import uk.gov.nationalarchives.Tables._
import uk.gov.nationalarchives.tdr.api.model.file.NodeType
import uk.gov.nationalarchives.tdr.api.utils.TestAuthUtils.userId
import uk.gov.nationalarchives.tdr.api.utils.TestContainerUtils._
import uk.gov.nationalarchives.tdr.api.utils.{TestContainerUtils, TestUtils}
import uk.gov.nationalarchives.tdr.common.utils.statuses.StatusTypes.UploadType

import java.sql.Timestamp
import java.time.{Instant, ZoneOffset, ZonedDateTime}
import java.util.UUID
import scala.concurrent.ExecutionContext

class FileRepositorySpec extends TestContainerUtils with ScalaFutures with Matchers with TableDrivenPropertyChecks {
  implicit val executionContext: ExecutionContext = ExecutionContext.Implicits.global
  override implicit val patienceConfig: PatienceConfig = PatienceConfig(timeout = Span(60, Seconds))

  override def afterContainersStart(containers: containerDef.Container): Unit = super.afterContainersStart(containers)

  val folderOneId: UUID = UUID.fromString("92756098-b394-4f46-8b4d-bbd1953660c9")
  val fileOneId: UUID = UUID.fromString("20e0676a-f0a1-4051-9540-e7df1344ac11")
  val fileTwoId: UUID = UUID.fromString("b5111f11-4dca-4f92-8239-505da567b9d0")

  "addFiles" should "create files and metadata rows for a consignment" in withContainers { case container: PostgreSQLContainer =>
    val db = container.database
    val utils = TestUtils(db)
    val fileRepository = new FileRepository(db)
    val consignmentId = UUID.fromString("90d763f8-7d8c-4f52-a2d9-2cfe8c9ba4bf")
    val fileOneId = UUID.fromString("d8e8d53d-8070-4b40-81ef-7f3d9a3db0a5")
    val fileTwoId = UUID.fromString("7d2d3415-3dce-4700-b34d-7f2a03553baf")
    val fileRows = Seq(
      FileRow(fileOneId, consignmentId, userId, Timestamp.from(Instant.now), assetid = Some(UUID.randomUUID())),
      FileRow(fileTwoId, consignmentId, userId, Timestamp.from(Instant.now), assetid = Some(UUID.randomUUID()))
    )
    val fileMetadataRows = Seq(
      FilemetadataRow(UUID.randomUUID(), fileOneId, "checksum-one", Timestamp.from(Instant.now), userId, "SHA256ClientSideChecksum"),
      FilemetadataRow(UUID.randomUUID(), fileTwoId, "checksum-two", Timestamp.from(Instant.now), userId, "SHA256ClientSideChecksum")
    )

    utils.addFileProperty("SHA256ClientSideChecksum")
    utils.createConsignment(consignmentId, userId)

    fileRepository.addFiles(fileRows, fileMetadataRows).futureValue

    val savedFiles = fileRepository.getFiles(consignmentId, FileFilters()).futureValue
    savedFiles.size shouldBe 2
    savedFiles.map(_._1.fileid).toSet shouldBe Set(fileOneId, fileTwoId)
    savedFiles.flatMap(_._2).map(_.fileid).toSet shouldBe Set(fileOneId, fileTwoId)
    savedFiles.flatMap(_._2).map(_.value).toSet shouldBe Set("checksum-one", "checksum-two")
  }

  "addFiles" should "insert more file and metadata rows than fit in one statement" in withContainers { case container: PostgreSQLContainer =>
    val db = container.database
    val utils = TestUtils(db)
    val fileRepository = new FileRepository(db)
    val consignmentId = UUID.fromString("90d763f8-7d8c-4f52-a2d9-2cfe8c9ba4bf")
    val now = Timestamp.from(Instant.now)
    val fileRows = (1 to 11000).map(_ => FileRow(UUID.randomUUID(), consignmentId, userId, now))
    val fileMetadataRows = fileRows.flatMap(f => Seq("PropertyOne", "PropertyTwo").map(prop => FilemetadataRow(UUID.randomUUID(), f.fileid, "value", now, userId, prop)))
    utils.addFileProperty("PropertyOne")
    utils.addFileProperty("PropertyTwo")
    utils.createConsignment(consignmentId, userId)

    fileRepository.addFiles(fileRows, fileMetadataRows).futureValue

    utils.countRows("File") shouldBe fileRows.size
    utils.countRows("FileMetadata") shouldBe fileMetadataRows.size
  }

  "countFilesInConsignment" should "return 0 if a consignment has no files" in withContainers { case container: PostgreSQLContainer =>
    val db = container.database
    val utils = TestUtils(db)
    val fileRepository = new FileRepository(db)
    val consignmentId = UUID.fromString("c03fd4be-58c1-4cee-8d3c-d162bb4f7c02")

    utils.createConsignment(consignmentId, userId)

    val consignmentFiles = fileRepository.countFilesInConsignment(consignmentId).futureValue

    consignmentFiles shouldBe 0
  }

  "countFilesInConsignment" should "return the total number of files in a consignment" in withContainers { case container: PostgreSQLContainer =>
    val db = container.database
    val utils = TestUtils(db)
    val fileRepository = new FileRepository(db)
    val consignmentId = UUID.fromString("2e31c0ce-25e6-4bd7-a8a7-dc8bbb9335ba")

    utils.createConsignment(consignmentId, userId)

    utils.createFile(UUID.fromString("4bde68aa-6212-45dc-9097-769b9f77dbd9"), consignmentId)
    utils.createFile(UUID.fromString("d870fb86-0dd5-4025-98d3-11232690918b"), consignmentId)
    utils.createFile(UUID.fromString("2dfa0495-72a3-4e88-9c0e-b105d7802a4e"), consignmentId)
    utils.createFile(UUID.fromString("1ad53749-aba4-4369-8fd6-2311111427cc"), consignmentId)

    val consignmentFiles = fileRepository.countFilesInConsignment(consignmentId).futureValue

    consignmentFiles shouldBe 4
  }

  "countFilesInConsignment" should "return the total number of files and folders in a consignment" in withContainers { case container: PostgreSQLContainer =>
    val db = container.database
    val utils = TestUtils(db)
    val fileRepository = new FileRepository(db)
    val consignmentId = UUID.fromString("2e31c0ce-25e6-4bd7-a8a7-dc8bbb9335ba")
    val folderIdOne = UUID.fromString("4bde68aa-6212-45dc-9097-769b9f77dbd9")
    val folderIdTwo = UUID.fromString("2dfa0495-72a3-4e88-9c0e-b105d7802a4e")

    utils.createConsignment(consignmentId, userId)

    utils.createFile(folderIdOne, consignmentId, NodeType.directoryTypeIdentifier)
    utils.createFile(UUID.fromString("d870fb86-0dd5-4025-98d3-11232690918b"), consignmentId, parentId = Some(folderIdOne))
    utils.createFile(folderIdTwo, consignmentId, NodeType.directoryTypeIdentifier)
    utils.createFile(UUID.fromString("317c7084-d3d4-435b-acd2-cfb317793843"), consignmentId, parentId = Some(folderIdTwo))

    val consignmentFiles = fileRepository.countFilesInConsignment(consignmentId, fileTypeIdentifier = None).futureValue

    consignmentFiles shouldBe 4
  }

  "countFilesInConsignment" should "return the total number of folders in a consignment given a folder type filter" in withContainers { case container: PostgreSQLContainer =>
    val db = container.database
    val utils = TestUtils(db)
    val fileRepository = new FileRepository(db)
    val consignmentId = UUID.fromString("2e31c0ce-25e6-4bd7-a8a7-dc8bbb9335ba")

    utils.createConsignment(consignmentId, userId)

    utils.createFile(UUID.fromString("4bde68aa-6212-45dc-9097-769b9f77dbd9"), consignmentId, NodeType.directoryTypeIdentifier)
    utils.createFile(UUID.fromString("d870fb86-0dd5-4025-98d3-11232690918b"), consignmentId)
    utils.createFile(UUID.fromString("2dfa0495-72a3-4e88-9c0e-b105d7802a4e"), consignmentId)
    utils.createFile(UUID.fromString("1ad53749-aba4-4369-8fd6-2311111427cc"), consignmentId)

    val consignmentFiles = fileRepository.countFilesInConsignment(consignmentId, fileTypeIdentifier = Some(NodeType.directoryTypeIdentifier)).futureValue

    consignmentFiles shouldBe 1
  }

  "countFilesInConsignment" should "return the total number of files in a consignment given a file type filter" in withContainers { case container: PostgreSQLContainer =>
    val db = container.database
    val utils = TestUtils(db)
    val fileRepository = new FileRepository(db)
    val consignmentId = UUID.fromString("2e31c0ce-25e6-4bd7-a8a7-dc8bbb9335ba")

    utils.createConsignment(consignmentId, userId)

    utils.createFile(UUID.fromString("4bde68aa-6212-45dc-9097-769b9f77dbd9"), consignmentId, NodeType.directoryTypeIdentifier)
    utils.createFile(UUID.fromString("d870fb86-0dd5-4025-98d3-11232690918b"), consignmentId)
    utils.createFile(UUID.fromString("2dfa0495-72a3-4e88-9c0e-b105d7802a4e"), consignmentId)
    utils.createFile(UUID.fromString("1ad53749-aba4-4369-8fd6-2311111427cc"), consignmentId)

    val consignmentFiles = fileRepository.countFilesInConsignment(consignmentId, fileTypeIdentifier = Some(NodeType.fileTypeIdentifier)).futureValue

    consignmentFiles shouldBe 3
  }

  "countFilesInConsignment" should "return the total number of files and folders with the same parent given a parentId filter" in withContainers {
    case container: PostgreSQLContainer =>
      val db = container.database
      val utils = TestUtils(db)
      val fileRepository = new FileRepository(db)
      val consignmentId = UUID.fromString("2e31c0ce-25e6-4bd7-a8a7-dc8bbb9335ba")
      val folderId = UUID.fromString("4bde68aa-6212-45dc-9097-769b9f77dbd9")

      utils.createConsignment(consignmentId, userId)

      utils.createFile(folderId, consignmentId, NodeType.directoryTypeIdentifier)
      utils.createFile(UUID.fromString("d870fb86-0dd5-4025-98d3-11232690918b"), consignmentId, parentId = Some(folderId))
      utils.createFile(UUID.fromString("1ad53749-aba4-4369-8fd6-2311111427cc"), consignmentId, NodeType.directoryTypeIdentifier, parentId = Some(folderId))
      utils.createFile(UUID.fromString("2dfa0495-72a3-4e88-9c0e-b105d7802a4e"), consignmentId)

      val consignmentFiles = fileRepository.countFilesInConsignment(consignmentId, parentId = Some(folderId), None).futureValue

      consignmentFiles shouldBe 2
  }

  "countFilesInConsignments" should "return the number of files, excluding folders, for each consignment" in withContainers { case container: PostgreSQLContainer =>
    val db = container.database
    val utils = TestUtils(db)
    val fileRepository = new FileRepository(db)
    val consignmentIdOne = UUID.randomUUID()
    val consignmentIdTwo = UUID.randomUUID()
    val emptyConsignmentId = UUID.randomUUID()
    utils.createConsignment(consignmentIdOne, userId, consignmentRef = "TDR-2026-CF1")
    utils.createConsignment(consignmentIdTwo, userId, consignmentRef = "TDR-2026-CF2")
    utils.createConsignment(emptyConsignmentId, userId, consignmentRef = "TDR-2026-CF3")
    utils.createFile(UUID.randomUUID(), consignmentIdOne)
    utils.createFile(UUID.randomUUID(), consignmentIdOne)
    utils.createFile(UUID.randomUUID(), consignmentIdOne, NodeType.directoryTypeIdentifier)
    utils.createFile(UUID.randomUUID(), consignmentIdTwo)

    val counts = fileRepository.countFilesInConsignments(Seq(consignmentIdOne, consignmentIdTwo, emptyConsignmentId)).futureValue

    counts should equal(Map(consignmentIdOne -> 2, consignmentIdTwo -> 1))
  }

  "getFilesWithPassedAntivirus" should "return only files where the antivirus has found no virus" in withContainers { case container: PostgreSQLContainer =>
    val db = container.database
    val utils = TestUtils(db)
    val fileRepository = new FileRepository(db)
    val consignmentId = UUID.fromString("dba4515f-474c-4a5a-a297-260b6ba1ffa3")
    val fileOneId = UUID.fromString("92756098-b394-4f46-8b4d-bbd1953660c9")
    val fileTwoId = UUID.fromString("53d2927e-89dd-48a8-bb19-d33b7baa4e44")

    utils.createConsignment(consignmentId, userId)
    utils.createFile(fileOneId, consignmentId)
    utils.createFile(fileTwoId, consignmentId)

    utils.addAntivirusMetadata(fileOneId.toString, "")
    utils.addAntivirusMetadata(fileTwoId.toString)
    val files = fileRepository.getFilesWithPassedAntivirus(consignmentId).futureValue

    files.size shouldBe 1
    files.head.fileid shouldBe fileOneId
  }

  "getConsignmentForFile" should "return the correct consignment for the given file id" in withContainers { case container: PostgreSQLContainer =>
    val db = container.database
    val utils = TestUtils(db)
    val fileRepository = new FileRepository(db)
    val consignmentId = UUID.fromString("dba4515f-474c-4a5a-a297-260b6ba1ffa3")
    val fileOneId = UUID.fromString("92756098-b394-4f46-8b4d-bbd1953660c9")

    utils.createConsignment(consignmentId, userId)
    utils.createFile(fileOneId, consignmentId)

    val files = fileRepository.getConsignmentForFile(fileOneId).futureValue

    files.size shouldBe 1
    files.head.consignmentid shouldBe consignmentId
  }

  "getFileFields" should "return all files fields for given file ids" in withContainers { case container: PostgreSQLContainer =>
    val db = container.database
    val utils = TestUtils(db)
    val fileRepository = new FileRepository(db)
    val consignmentId = UUID.fromString("c6f78fef-704a-46a8-82c0-afa465199e66")
    setUpFilesAndDirectories(consignmentId, utils)

    val files = fileRepository.getFileFields(Set(folderOneId, fileOneId, fileTwoId)).futureValue
    files.size shouldBe 3
    val folderInfo = files.filter(_._1 == folderOneId).head
    folderInfo._2.contains(NodeType.directoryTypeIdentifier) shouldBe true
    folderInfo._3 shouldBe userId
    folderInfo._4 shouldBe consignmentId
    folderInfo._5 shouldBe None

    val fileOneInfo = files.filter(_._1 == fileOneId).head
    fileOneInfo._2.contains(NodeType.fileTypeIdentifier) shouldBe true
    fileOneInfo._3 shouldBe userId
    fileOneInfo._4 shouldBe consignmentId
    fileOneInfo._5 shouldBe Some("1")

    val fileTwoInfo = files.filter(_._1 == fileTwoId).head
    fileTwoInfo._2.contains(NodeType.fileTypeIdentifier) shouldBe true
    fileTwoInfo._3 shouldBe userId
    fileTwoInfo._4 shouldBe consignmentId
    fileTwoInfo._5 shouldBe Some("2")
  }

  "getFiles" should "return files, file metadata and folders where no type filter applied" in withContainers { case container: PostgreSQLContainer =>
    val db = container.database
    val utils = TestUtils(db)
    val fileRepository = new FileRepository(db)
    val consignmentId = UUID.fromString("c6f78fef-704a-46a8-82c0-afa465199e66")
    setUpFilesAndDirectories(consignmentId, utils)

    val files = fileRepository.getFiles(consignmentId, FileFilters(None)).futureValue
    files.size shouldBe 4
  }

  "getFiles" should "return files and file metadata only where 'file' type filter applied" in withContainers { case container: PostgreSQLContainer =>
    val db = container.database
    val utils = TestUtils(db)
    val fileRepository = new FileRepository(db)
    val consignmentId = UUID.fromString("c6f78fef-704a-46a8-82c0-afa465199e66")
    setUpFilesAndDirectories(consignmentId, utils)

    val files = fileRepository.getFiles(consignmentId, FileFilters(Some(NodeType.fileTypeIdentifier))).futureValue
    files.size shouldBe 3
  }

  "getFiles" should "return folders only where 'folder' type filter applied" in withContainers { case container: PostgreSQLContainer =>
    val db = container.database
    val utils = TestUtils(db)
    val fileRepository = new FileRepository(db)
    val consignmentId = UUID.fromString("c6f78fef-704a-46a8-82c0-afa465199e66")
    setUpFilesAndDirectories(consignmentId, utils)

    val files = fileRepository.getFiles(consignmentId, FileFilters(Some(NodeType.directoryTypeIdentifier))).futureValue
    files.size shouldBe 1
  }

  "getFiles" should "return files and file metadata where 'selectedFileIds' filter applied" in withContainers { case container: PostgreSQLContainer =>
    val db = container.database
    val utils = TestUtils(db)
    val fileRepository = new FileRepository(db)
    val consignmentId = UUID.fromString("c6f78fef-704a-46a8-82c0-afa465199e66")
    setUpFilesAndDirectories(consignmentId, utils)

    val files = fileRepository.getFiles(consignmentId, FileFilters(selectedFileIds = Some(List(fileOneId, folderOneId)))).futureValue
    files.forall(p => List(fileOneId, folderOneId).contains(p._1.fileid)) shouldBe true
  }

  "getFiles" should "return files and file metadata for selected files where 'file' type and 'selectedFileIds' filters are applied" in withContainers {
    case container: PostgreSQLContainer =>
      val db = container.database
      val utils = TestUtils(db)
      val fileRepository = new FileRepository(db)
      val consignmentId = UUID.fromString("c6f78fef-704a-46a8-82c0-afa465199e66")
      setUpFilesAndDirectories(consignmentId, utils)

      val files = fileRepository.getFiles(consignmentId, FileFilters(Some(NodeType.fileTypeIdentifier), Some(List(fileOneId)))).futureValue
      files.forall(_._1.fileid == fileOneId) shouldBe true
  }

  "getFileFields" should "return userId associated with a given fileId" in withContainers { case container: PostgreSQLContainer =>
    val db = container.database
    val utils = TestUtils(db)
    val fileRepository = new FileRepository(db)
    val consignmentId = UUID.fromString("dba4515f-474c-4a5a-a297-260b6ba1ffa3")
    val fileOneId = UUID.fromString("92756098-b394-4f46-8b4d-bbd1953660c9")
    val fileTwoId = UUID.fromString("53d2927e-89dd-48a8-bb19-d33b7baa4e44")

    utils.createConsignment(consignmentId, userId)
    utils.createFile(fileOneId, consignmentId)
    utils.createFile(fileTwoId, consignmentId, uploadMatchId = Some("2"))
    val fileIds = Set(fileOneId, fileTwoId)

    val files = fileRepository.getFileFields(fileIds).futureValue

    files.size shouldBe 2
    files.head._1 shouldBe fileOneId
    files.head._2 shouldBe Some(NodeType.fileTypeIdentifier)
    files.head._3 shouldBe userId
    files.head._4 shouldBe consignmentId
    files.head._5 shouldBe None

    files(1)._1 shouldBe fileTwoId
    files(1)._2 shouldBe Some(NodeType.fileTypeIdentifier)
    files(1)._3 shouldBe userId
    files(1)._4 shouldBe consignmentId
    files(1)._5 shouldBe Some("2")
  }

  "getFileFields" should "return an empty Seq if given no fileID" in withContainers { case container: PostgreSQLContainer =>
    val db = container.database
    val fileRepository = new FileRepository(db)

    val fileIds: Set[UUID] = Set()

    val files = fileRepository.getFileFields(fileIds).futureValue

    files.size shouldBe 0
  }

  "getPaginatedFiles" should "return all files and folders after the cursor up to the limit value" in withContainers { case container: PostgreSQLContainer =>
    val db = container.database
    val utils = TestUtils(db)
    val fileRepository = new FileRepository(db)
    val consignmentId = UUID.fromString("c6f78fef-704a-46a8-82c0-afa465199e66")
    setUpFilesAndDirectories(consignmentId, utils)

    val files = fileRepository.getPaginatedFiles(consignmentId, 2, 0, Some(fileOneId.toString), FileFilters()).futureValue
    files.size shouldBe 2
    files.head.fileid shouldBe fileOneId
    files.last.fileid shouldBe fileTwoId
  }

  "getPaginatedFiles" should "return only files when filter applied, after the cursor up to the limit value" in withContainers { case container: PostgreSQLContainer =>
    val db = container.database
    val utils = TestUtils(db)
    val fileRepository = new FileRepository(db)
    val consignmentId = UUID.fromString("c6f78fef-704a-46a8-82c0-afa465199e66")
    setUpFilesAndDirectories(consignmentId, utils)

    val files = fileRepository.getPaginatedFiles(consignmentId, 2, 0, Some(fileOneId.toString), FileFilters(Some(NodeType.fileTypeIdentifier))).futureValue
    files.size shouldBe 2
    files.head.fileid shouldBe fileOneId
  }

  "getPaginatedFiles" should "return all files and folders up to limit where no cursor provided including first file" in withContainers { case container: PostgreSQLContainer =>
    val db = container.database
    val utils = TestUtils(db)
    val fileRepository = new FileRepository(db)
    val consignmentId = UUID.fromString("c6f78fef-704a-46a8-82c0-afa465199e66")
    setUpFilesAndDirectories(consignmentId, utils)

    val files = fileRepository.getPaginatedFiles(consignmentId, 3, 0, None, FileFilters()).futureValue
    files.size shouldBe 3
    files.head.fileid shouldBe fileOneId
    files.last.fileid shouldBe folderOneId
  }

  "getPaginatedFiles" should "return no files where limit set at '0'" in withContainers { case container: PostgreSQLContainer =>
    val db = container.database
    val utils = TestUtils(db)
    val fileRepository = new FileRepository(db)
    val consignmentId = UUID.fromString("c6f78fef-704a-46a8-82c0-afa465199e66")
    setUpFilesAndDirectories(consignmentId, utils)

    val files = fileRepository.getPaginatedFiles(consignmentId, 0, 2, None, FileFilters()).futureValue
    files.size shouldBe 0
  }

  "getPaginatedFiles" should "return files where non-existent cursor value provided, and filedId is greater than the cursor value" in withContainers {
    case container: PostgreSQLContainer =>
      val nonExistentFileId = "820e2eed-a979-4982-8627-26c8a0dcdb2d"
      val db = container.database
      val utils = TestUtils(db)
      val fileRepository = new FileRepository(db)
      val consignmentId = UUID.fromString("c6f78fef-704a-46a8-82c0-afa465199e66")
      setUpFilesAndDirectories(consignmentId, utils)

      val files = fileRepository.getPaginatedFiles(consignmentId, 2, 0, Some(nonExistentFileId), FileFilters()).futureValue
      files.size shouldBe 2
      files.head.fileid shouldBe fileOneId
      files.last.fileid shouldBe fileTwoId
  }

  "getPaginatedFiles" should "return no files where there are no files" in withContainers { case container: PostgreSQLContainer =>
    val nonExistentFileId = "820e2eed-a979-4982-8627-26c8a0dcdb2d"
    val db = container.database
    val fileRepository = new FileRepository(db)
    val consignmentId = UUID.fromString("c6f78fef-704a-46a8-82c0-afa465199e66")

    val files = fileRepository.getPaginatedFiles(consignmentId, 2, 2, Some(nonExistentFileId), FileFilters()).futureValue
    files.size shouldBe 0
  }

  "getConsignmentParentFolder" should "return a parent folder for a consignment" in withContainers { case container: PostgreSQLContainer =>
    val db = container.database
    val utils = TestUtils(db)
    val fileRepository = new FileRepository(db)
    val consignmentId = UUID.fromString("c6f78fef-704a-46a8-82c0-afa465199e66")
    val parentFolderId = setUpFilesAndDirectories(consignmentId, utils)

    val parentFolder = fileRepository.getConsignmentParentFolder(consignmentId).futureValue
    parentFolder.size shouldBe 1
    parentFolder.head.fileid shouldBe parentFolderId
  }

  "getConsignmentParentFolder" should "not return a parent folder for a consignment which does not exist" in withContainers { case container: PostgreSQLContainer =>
    val db = container.database
    val fileRepository = new FileRepository(db)
    val consignmentId = UUID.fromString("c6f78fef-704a-46a8-82c0-afa465199e66")

    val parentFolder = fileRepository.getConsignmentParentFolder(consignmentId).futureValue
    parentFolder.size shouldBe 0
  }

  "getConsignmentParentFolder" should "not return a parent folder if it does not exist for a valid consignment" in withContainers { case container: PostgreSQLContainer =>
    val db = container.database
    val utils = TestUtils(db)
    val fileRepository = new FileRepository(db)
    val consignmentId = UUID.fromString("c6f78fef-704a-46a8-82c0-afa465199e66")
    utils.createConsignment(consignmentId, userId)

    val parentFolder = fileRepository.getConsignmentParentFolder(consignmentId).futureValue
    parentFolder.size shouldBe 0
  }

  "getFileIds" should "return all the file ids for the consignment" in withContainers { case container: PostgreSQLContainer =>
    val db = container.database
    val utils = TestUtils(db)
    val fileRepository = new FileRepository(db)
    val consignmentId = UUID.fromString("c6f78fef-704a-46a8-82c0-afa465199e66")
    utils.createConsignment(consignmentId, userId)
    utils.createFile(folderOneId, consignmentId, NodeType.directoryTypeIdentifier, "folderName")
    utils.createFile(fileOneId, consignmentId, fileName = "FileName1", parentId = Some(folderOneId), uploadMatchId = Some("1"))

    val fileIds = fileRepository.getFileIds(consignmentId).futureValue
    fileIds.size shouldBe 2
  }

  "getFileIds" should "return zero fileIds if no files are present for the consignment" in withContainers { case container: PostgreSQLContainer =>
    val db = container.database
    val utils = TestUtils(db)
    val fileRepository = new FileRepository(db)
    val consignmentId = UUID.fromString("c6f78fef-704a-46a8-82c0-afa465199e66")
    utils.createConsignment(consignmentId, userId)

    val fileIds = fileRepository.getFileIds(consignmentId).futureValue
    fileIds.size shouldBe 0
  }

  private def setUpFilesAndDirectories(consignmentId: UUID, utils: TestUtils): UUID = {
    utils.createConsignment(consignmentId, userId)
    utils.createFile(folderOneId, consignmentId, NodeType.directoryTypeIdentifier, "folderName")
    utils.createFile(fileOneId, consignmentId, fileName = "FileName1", parentId = Some(folderOneId), uploadMatchId = Some("1"))
    utils.createFile(fileTwoId, consignmentId, fileName = "FileName2", parentId = Some(folderOneId), uploadMatchId = Some("2"))

    utils.addFileProperty("FilePropertyOne")
    utils.addFileProperty("FilePropertyTwo")
    utils.addFileMetadata(UUID.randomUUID().toString, fileOneId.toString, "FilePropertyOne")
    utils.addFileMetadata(UUID.randomUUID().toString, fileOneId.toString, "FilePropertyTwo")
    utils.addFileMetadata(UUID.randomUUID().toString, fileTwoId.toString, "FilePropertyOne")
    folderOneId
  }

  private def checkConsignmentStatusExists(consignmentId: UUID, utils: TestUtils): Unit = {
    val rs = utils.getConsignmentStatus(consignmentId, UploadType.id)
    rs.getString("ConsignmentId") should equal(consignmentId.toString)
    rs.next() should equal(false)
  }

  "getFilesWithFileCheckFailures" should "return files with failed file checks" in withContainers { case container: PostgreSQLContainer =>
    val db = container.database
    val utils = TestUtils(db)
    val fileRepository = new FileRepository(db)
    val consignmentId = UUID.fromString("dba4515f-474c-4a5a-a297-260b6ba1ffa3")
    val fileOneId = UUID.fromString("92756098-b394-4f46-8b4d-bbd1953660c9")
    val fileTwoId = UUID.fromString("53d2927e-89dd-48a8-bb19-d33b7baa4e44")

    utils.createConsignment(consignmentId, userId)
    utils.createFile(fileId = fileOneId, consignmentId = consignmentId)
    utils.createFile(fileId = fileTwoId, consignmentId = consignmentId)

    utils.createFileStatusValues(UUID.randomUUID(), fileOneId, "Antivirus", "Failure")
    utils.createFileStatusValues(UUID.randomUUID(), fileTwoId, "FFID", "Success")

    utils.addAntivirusMetadata(fileOneId.toString, "virus")
    utils.addAntivirusMetadata(fileTwoId.toString, "")
    utils.addFFIDMetadata(fileOneId.toString)
    utils.addFFIDMetadata(fileTwoId.toString)

    val files = fileRepository.getFilesWithFileCheckFailures(None, None, None).futureValue

    files.size shouldBe 1
    files.head._1._1._1._1._1._1.fileid shouldBe fileOneId
    files.head._1._1._1._1._1._1.statustype shouldBe "Antivirus"
    files.head._1._1._1._1._1._1.value shouldBe "Failure"
  }

  "getFilesWithFileCheckFailures" should "filter by start and end datetime" in withContainers { case container: PostgreSQLContainer =>
    val db = container.database
    val utils = TestUtils(db)
    val fileRepository = new FileRepository(db)
    val consignmentId = UUID.fromString("dba4515f-474c-4a5a-a297-260b6ba1ffa3")
    val fileOneId = UUID.fromString("92756098-b394-4f46-8b4d-bbd1953660c9")
    val fileTwoId = UUID.fromString("53d2927e-89dd-48a8-bb19-d33b7baa4e44")

    utils.createConsignment(consignmentId, userId)
    utils.createFile(fileOneId, consignmentId)
    utils.createFile(fileTwoId, consignmentId)

    val now = Instant.now()
    val yesterday = now.minusSeconds(86400)
    val tomorrow = now.plusSeconds(86400)

    utils.createFileStatusValues(UUID.randomUUID(), fileOneId, "Antivirus", "Failure", Timestamp.from(now))
    utils.createFileStatusValues(UUID.randomUUID(), fileTwoId, "FFID", "Failure", Timestamp.from(yesterday))

    utils.addAntivirusMetadata(fileOneId.toString, "virus")
    utils.addAntivirusMetadata(fileTwoId.toString, "virus")
    utils.addFFIDMetadata(fileOneId.toString)
    utils.addFFIDMetadata(fileTwoId.toString)

    val startDateTime = ZonedDateTime.ofInstant(yesterday.plusSeconds(3600), ZoneOffset.UTC)
    val endDateTime = ZonedDateTime.ofInstant(tomorrow, ZoneOffset.UTC)

    val files = fileRepository.getFilesWithFileCheckFailures(None, Some(startDateTime), Some(endDateTime)).futureValue

    files.size shouldBe 1
    files.head._1._1._1._1._1._1.fileid shouldBe fileOneId
  }

  "getFilesWithFileCheckFailures" should "return empty result when no failures exist" in withContainers { case container: PostgreSQLContainer =>
    val db = container.database
    val utils = TestUtils(db)
    val fileRepository = new FileRepository(db)
    val consignmentId = UUID.fromString("dba4515f-474c-4a5a-a297-260b6ba1ffa3")
    val fileOneId = UUID.fromString("92756098-b394-4f46-8b4d-bbd1953660c9")

    utils.createConsignment(consignmentId, userId)
    utils.createFile(fileOneId, consignmentId)

    utils.createFileStatusValues(UUID.randomUUID(), fileOneId, "Antivirus", "Success")

    utils.addAntivirusMetadata(fileOneId.toString, "")
    utils.addFFIDMetadata(fileOneId.toString)

    val files = fileRepository.getFilesWithFileCheckFailures(None, None, None).futureValue

    files.size shouldBe 0
  }

  "getFilesWithFileCheckFailures" should "work without consignment filter" in withContainers { case container: PostgreSQLContainer =>
    val db = container.database
    val utils = TestUtils(db)
    val fileRepository = new FileRepository(db)
    val consignmentOneId = UUID.fromString("dba4515f-474c-4a5a-a297-260b6ba1ffa3")
    val consignmentTwoId = UUID.fromString("cba4515f-474c-4a5a-a297-260b6ba1ffa3")
    val fileOneId = UUID.fromString("92756098-b394-4f46-8b4d-bbd1953660c9")
    val fileTwoId = UUID.fromString("53d2927e-89dd-48a8-bb19-d33b7baa4e44")

    utils.createConsignment(consignmentOneId, userId)
    utils.createConsignment(consignmentTwoId, userId)
    utils.createFile(fileOneId, consignmentOneId)
    utils.createFile(fileTwoId, consignmentTwoId)

    utils.createFileStatusValues(UUID.randomUUID(), fileOneId, "Antivirus", "Failure")
    utils.createFileStatusValues(UUID.randomUUID(), fileTwoId, "FFID", "Failure")

    utils.addAntivirusMetadata(fileOneId.toString, "virus")
    utils.addAntivirusMetadata(fileTwoId.toString, "virus")
    utils.addFFIDMetadata(fileOneId.toString)
    utils.addFFIDMetadata(fileTwoId.toString)

    val files = fileRepository.getFilesWithFileCheckFailures(None, None, None).futureValue

    files.size shouldBe 2
    val fileIds = files.map(_._1._1._1._1._1._1.fileid)
    fileIds should contain(fileOneId)
    fileIds should contain(fileTwoId)
  }

  "getFilesWithFileCheckFailures" should "filter by consignment id correctly" in withContainers { case container: PostgreSQLContainer =>
    val db = container.database
    val utils = TestUtils(db)
    val fileRepository = new FileRepository(db)
    val consignmentOneId = UUID.fromString("dba4515f-474c-4a5a-a297-260b6ba1ffa3")
    val consignmentTwoId = UUID.fromString("cba4515f-474c-4a5a-a297-260b6ba1ffa3")
    val fileOneId = UUID.fromString("92756098-b394-4f46-8b4d-bbd1953660c9")
    val fileTwoId = UUID.fromString("53d2927e-89dd-48a8-bb19-d33b7baa4e44")
    val fileThreeId = UUID.fromString("43d2927e-89dd-48a8-bb19-d33b7baa4e44")

    utils.createConsignment(consignmentOneId, userId)
    utils.createConsignment(consignmentTwoId, userId)

    utils.createFile(fileOneId, consignmentOneId)
    utils.createFile(fileTwoId, consignmentOneId)
    utils.createFile(fileThreeId, consignmentTwoId)

    utils.createFileStatusValues(UUID.randomUUID(), fileOneId, "Antivirus", "Failure")
    utils.createFileStatusValues(UUID.randomUUID(), fileTwoId, "FFID", "Failure")
    utils.createFileStatusValues(UUID.randomUUID(), fileThreeId, "Antivirus", "Failure")

    utils.addAntivirusMetadata(fileOneId.toString, "virus")
    utils.addAntivirusMetadata(fileTwoId.toString, "")
    utils.addAntivirusMetadata(fileThreeId.toString, "virus")
    utils.addFFIDMetadata(fileOneId.toString)
    utils.addFFIDMetadata(fileTwoId.toString)
    utils.addFFIDMetadata(fileThreeId.toString)

    val files = fileRepository.getFilesWithFileCheckFailures(Some(consignmentOneId), None, None).futureValue

    files.size shouldBe 2
    val fileIds = files.map(_._1._1._1._1._1._1.fileid)
    fileIds should contain(fileOneId)
    fileIds should contain(fileTwoId)
    fileIds should not contain (fileThreeId)

    files.foreach { file =>
      file._1._1._1._1._1._2.consignmentid shouldBe consignmentOneId
    }
  }
}
