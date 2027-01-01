package com.drdisagree.teledrive.core.transfer

import androidx.room.Room
import androidx.sqlite.driver.bundled.BundledSQLiteDriver
import com.drdisagree.teledrive.core.crypto.StreamCrypto
import com.drdisagree.teledrive.core.dispatchers.DispatcherProvider
import com.drdisagree.teledrive.core.files.AppStoragePaths
import com.drdisagree.teledrive.core.telegram.RemoteDocument
import com.drdisagree.teledrive.core.telegram.TelegramClient
import com.drdisagree.teledrive.core.telegram.TelegramException
import com.drdisagree.teledrive.core.telegram.TelegramUploadEvent
import com.drdisagree.teledrive.data.local.database.TeleDriveDatabase
import com.drdisagree.teledrive.data.local.entity.FileEntity
import com.drdisagree.teledrive.data.remote.telegram.ManifestCodec
import com.drdisagree.teledrive.data.remote.telegram.RemoteFileManifest
import com.drdisagree.teledrive.data.repository.CountingScheduler
import com.drdisagree.teledrive.domain.model.BackupState
import com.drdisagree.teledrive.domain.model.FileCategory
import com.drdisagree.teledrive.testing.testDriveKeys
import com.drdisagree.teledrive.testing.unused
import java.io.File
import java.nio.file.Files
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicInteger
import kotlin.time.Duration
import kotlin.time.Duration.Companion.milliseconds
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.junit.After
import org.junit.Assert.assertEquals
import org.junit.Assert.assertTrue
import org.junit.Test

class PartStallRetryTest {

    private val dbFile = File.createTempFile("teledrive-part-retry", ".db")
    private val database: TeleDriveDatabase =
        Room.databaseBuilder<TeleDriveDatabase>(name = dbFile.absolutePath)
            .setDriver(BundledSQLiteDriver())
            .setQueryCoroutineContext(Dispatchers.IO)
            .build()
    private val workDir: File = Files.createTempDirectory("part-retry").toFile()
    private val sourceBytes = ByteArray(120) { (it * 7 % 101).toByte() }
    private val source = File(workDir, "big.bin").apply { writeBytes(sourceBytes) }
    private val codec = ManifestCodec(StreamCrypto(), testDriveKeys())

    @After
    fun tearDown() {
        database.close()
        dbFile.delete()
        workDir.deleteRecursively()
    }

    @Test
    fun `a stalled part is retried without restarting its siblings`() = runBlocking {
        val attempts = ConcurrentHashMap<Int, AtomicInteger>()
        val telegram = scriptedTelegram(attempts) { index, attempt ->
            if (index == 0 && attempt == 1) {
                awaitCancellation()
            }
            null
        }

        val events = withTimeout(10_000) {
            uploader(telegram, timeout = 150.milliseconds, retryDelay = 10.milliseconds).upload(
                entity(),
                source,
                CHAT,
                manifest(),
                encrypt = false,
                partSize = 40,
                partConcurrency = 2
            ).toList()
        }

        val completed = events.filterIsInstance<PartUploadEvent.Completed>().single()
        assertEquals(listOf(0, 1, 2), completed.parts.map { it.partIndex })
        assertEquals(3, database.filePartDao().countOf(FILE))
        assertEquals(2, attempts.getValue(0).get())
        assertEquals(1, attempts.getValue(1).get())
        assertEquals(1, attempts.getValue(2).get())
    }

    @Test
    fun `a rate-limited part is retried alone`() = runBlocking {
        val attempts = ConcurrentHashMap<Int, AtomicInteger>()
        val telegram = scriptedTelegram(attempts) { index, attempt ->
            if (index == 0 && attempt == 1) {
                TelegramException(429, "Too Many Requests: retry after 1", retryAfterSeconds = 1)
            } else {
                null
            }
        }

        val events = withTimeout(10_000) {
            uploader(telegram, timeout = 150.milliseconds, retryDelay = 10.milliseconds).upload(
                entity(),
                source,
                CHAT,
                manifest(),
                encrypt = false,
                partSize = 40,
                partConcurrency = 2
            ).toList()
        }

        val completed = events.filterIsInstance<PartUploadEvent.Completed>().single()
        assertEquals(listOf(0, 1, 2), completed.parts.map { it.partIndex })
        assertEquals(2, attempts.getValue(0).get())
        assertEquals(1, attempts.getValue(1).get())
        assertEquals(1, attempts.getValue(2).get())
    }

    @Test
    fun `a part that keeps stalling fails after the retry budget`() = runBlocking {
        val attempts = ConcurrentHashMap<Int, AtomicInteger>()
        val telegram = scriptedTelegram(attempts) { index, _ ->
            if (index == 0) awaitCancellation()
            null
        }

        val failure = runCatching {
            withTimeout(5_000) {
                uploader(telegram, timeout = 100.milliseconds, retryDelay = 10.milliseconds).upload(
                    entity(),
                    source,
                    CHAT,
                    manifest(),
                    encrypt = false,
                    partSize = 40,
                    partConcurrency = 2
                ).toList()
            }
        }.exceptionOrNull()

        assertTrue(failure is TelegramException)
        assertEquals(PART_RETRIES, attempts.getValue(0).get())
    }

    @Test
    fun `a stalled part is retried in the sequential path too`() = runBlocking {
        val attempts = ConcurrentHashMap<Int, AtomicInteger>()
        val telegram = scriptedTelegram(attempts) { index, attempt ->
            if (index == 1 && attempt == 1) {
                awaitCancellation()
            }
            null
        }

        val events = withTimeout(10_000) {
            uploader(telegram, timeout = 100.milliseconds, retryDelay = 10.milliseconds).upload(
                entity(),
                source,
                CHAT,
                manifest(),
                encrypt = false,
                partSize = 40,
                partConcurrency = 1
            ).toList()
        }

        val completed = events.filterIsInstance<PartUploadEvent.Completed>().single()
        assertEquals(listOf(0, 1, 2), completed.parts.map { it.partIndex })
        assertEquals(1, attempts.getValue(0).get())
        assertEquals(2, attempts.getValue(1).get())
        assertEquals(1, attempts.getValue(2).get())
    }

    private fun scriptedTelegram(
        attempts: ConcurrentHashMap<Int, AtomicInteger>,
        failure: suspend (index: Int, attempt: Int) -> TelegramException?
    ): TelegramClient = object : TelegramClient by unused() {
        override fun uploadDocument(
            chatId: Long,
            localPath: String,
            fileName: String,
            mimeType: String,
            caption: String,
            thumbnailPath: String?
        ): Flow<TelegramUploadEvent> = flow {
            val index = codec.decode(caption, CHAT)!!.partIndex
            val attempt = attempts.computeIfAbsent(index) { AtomicInteger(0) }.incrementAndGet()
            failure(index, attempt)?.let { throw it }

            val bytes = File(localPath).readBytes()
            emit(TelegramUploadEvent.Progress(bytes.size.toLong(), bytes.size.toLong()))
            emit(
                TelegramUploadEvent.Completed(
                    RemoteDocument(
                        chatId = chatId,
                        messageId = 100L + index,
                        remoteFileId = "r$index",
                        uniqueFileId = "u$index",
                        fileName = fileName,
                        mimeType = mimeType,
                        sizeBytes = bytes.size.toLong(),
                        caption = caption,
                        dateSeconds = 1
                    )
                )
            )
        }
    }

    private fun uploader(
        telegram: TelegramClient,
        timeout: Duration,
        retryDelay: Duration
    ): PartUploader {
        val paths = object : AppStoragePaths by unused() {
            override val cacheDir: File = workDir
        }
        val dispatchers = object : DispatcherProvider {
            override val main = Dispatchers.Unconfined
            override val io = Dispatchers.IO
            override val default = Dispatchers.Default
        }
        return PartUploader(
            storagePaths = paths,
            telegramClient = telegram,
            filePartDao = database.filePartDao(),
            manifestCodec = codec,
            streamCrypto = StreamCrypto(),
            driveKeys = testDriveKeys(),
            thumbnailStore = unused(),
            dispatchers = dispatchers,
            pendingDeleteDao = database.pendingDeleteDao(),
            publishScheduler = CountingScheduler(),
            partStallTimeout = timeout,
            partRetryDelay = retryDelay
        )
    }

    private fun manifest() = RemoteFileManifest(
        fileId = FILE,
        name = "big.bin",
        folderPath = "",
        mimeType = "application/octet-stream",
        sizeBytes = source.length(),
        createdAt = 1,
        modifiedAt = 1
    )

    private fun entity() = FileEntity(
        id = FILE,
        folderId = null,
        name = "big.bin",
        sizeBytes = source.length(),
        mimeType = "application/octet-stream",
        category = FileCategory.OTHER,
        localPath = source.absolutePath,
        contentHash = null,
        chatId = CHAT,
        messageId = null,
        remoteFileId = null,
        remoteUniqueId = null,
        backupState = BackupState.UPLOADING,
        createdAt = 1,
        modifiedAt = 1,
        addedAt = 1
    )

    private companion object {
        const val FILE = "f1"
        const val CHAT = -100L
        const val PART_RETRIES = 3
    }
}
