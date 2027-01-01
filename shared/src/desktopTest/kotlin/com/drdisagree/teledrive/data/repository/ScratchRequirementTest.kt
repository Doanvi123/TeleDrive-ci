package com.drdisagree.teledrive.data.repository

import com.drdisagree.teledrive.core.transfer.FileParts
import com.drdisagree.teledrive.data.local.entity.FileEntity
import com.drdisagree.teledrive.domain.model.BackupState
import com.drdisagree.teledrive.domain.model.FileCategory
import org.junit.Assert.assertEquals
import org.junit.Test

class ScratchRequirementTest {

    @Test
    fun `new encrypted upload reserves one default-sized chunk`() {
        val entity = entity(size = 300L * 1024 * 1024, partCount = 0)

        assertEquals(FileParts.DEFAULT_PART_SIZE, TransferRepositoryImpl.uploadScratchBytes(entity))
    }

    @Test
    fun `legacy split keeps its 512 MB chunk`() {
        val entity = entity(size = 600L * 1024 * 1024, partCount = 2)

        assertEquals(FileParts.LEGACY_PART_SIZE, TransferRepositoryImpl.uploadScratchBytes(entity))
    }

    @Test
    fun `stored part size wins over the defaults`() {
        val entity = entity(
            size = 900L * 1024 * 1024,
            partCount = 4,
            partSizeBytes = FileParts.DEFAULT_PART_SIZE
        )

        assertEquals(FileParts.DEFAULT_PART_SIZE, TransferRepositoryImpl.uploadScratchBytes(entity))
    }

    @Test
    fun `small files need scratch only for their own size`() {
        val size = 10L * 1024 * 1024
        val entity = entity(size = size, partCount = 0)

        assertEquals(size, TransferRepositoryImpl.uploadScratchBytes(entity))
    }

    private fun entity(
        size: Long,
        partCount: Int,
        partSizeBytes: Long? = null
    ) = FileEntity(
        id = "f",
        folderId = null,
        name = "file.bin",
        sizeBytes = size,
        mimeType = "application/octet-stream",
        category = FileCategory.OTHER,
        localPath = "/tmp/file.bin",
        contentHash = null,
        chatId = 1,
        messageId = null,
        remoteFileId = null,
        remoteUniqueId = null,
        backupState = BackupState.NONE,
        partCount = partCount,
        partSizeBytes = partSizeBytes,
        createdAt = 1,
        modifiedAt = 1,
        addedAt = 1
    )
}
