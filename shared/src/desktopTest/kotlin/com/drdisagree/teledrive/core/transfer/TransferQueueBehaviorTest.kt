package com.drdisagree.teledrive.core.transfer

import androidx.room.Room
import androidx.sqlite.driver.bundled.BundledSQLiteDriver
import com.drdisagree.teledrive.core.crypto.SecureFileDeleter
import com.drdisagree.teledrive.core.crypto.StreamCrypto
import com.drdisagree.teledrive.core.files.FileImporter
import com.drdisagree.teledrive.core.network.NetworkStatus
import com.drdisagree.teledrive.core.telegram.RemoteDocument
import com.drdisagree.teledrive.core.telegram.TelegramClient
import com.drdisagree.teledrive.core.telegram.TelegramException
import com.drdisagree.teledrive.core.telegram.TelegramLimits
import com.drdisagree.teledrive.core.telegram.TelegramUploadEvent
import com.drdisagree.teledrive.data.local.database.TeleDriveDatabase
import com.drdisagree.teledrive.data.local.entity.FileEntity
import com.drdisagree.teledrive.data.local.entity.TransferEntity
import com.drdisagree.teledrive.data.remote.telegram.ManifestCodec
import com.drdisagree.teledrive.data.repository.ActiveChannel
import com.drdisagree.teledrive.data.repository.CountingScheduler
import com.drdisagree.teledrive.data.repository.FakeSettings
import com.drdisagree.teledrive.data.repository.FolderPathResolver
import com.drdisagree.teledrive.domain.model.BackupState
import com.drdisagree.teledrive.domain.model.FileCategory
import com.drdisagree.teledrive.domain.model.TransferState
import com.drdisagree.teledrive.domain.model.TransferType
import com.drdisagree.teledrive.domain.model.UserPreferences
import com.drdisagree.teledrive.testing.testDriveKeys
import com.drdisagree.teledrive.testing.unused
import java.io.File
import java.nio.file.Files
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.junit.After
import org.junit.Assert.assertEquals
import org.junit.Test

class TransferQueueBehaviorTest {

    private val dbFile = File.createTempFile("teledrive-queue", ".db")
    private val database: TeleDriveDatabase =
        Room.databaseBuilder<TeleDriveDatabase>(name = dbFile.absolutePath)
            .setDriver(BundledSQLiteDriver())
            .setQueryCoroutineContext(Dispatchers.IO)
            .build()
    private val transfers = database.transferDao()
    private val folder = Files.createTempDirectory("queue-work").toFile()

    @After
    fun tearDown() {
        database.close()
        dbFile.delete()
        folder.deleteRecursively()
    }

    @Test
    fun `uploads run concurrently up to transfer concurrency`() = runBlocking {
        val gate = CompletableDeferred<Unit>()
        val twoStarted = CompletableDeferred<Unit>()
        val active = AtomicInteger()
        val peak = AtomicInteger()
        val started = AtomicInteger()
        val nextMessageId = AtomicLong(100)

        val telegram = object : TelegramClient by unused() {
            override suspend fun getLimits() = TelegramLimits.REGULAR

            override fun uploadDocument(
                chatId: Long,
                localPath: String,
                fileName: String,
                mimeType: String,
                caption: String,
                thumbnailPath: String?
            ): Flow<TelegramUploadEvent> = flow {
                val now = active.incrementAndGet()
                peak.updateAndGet { maxOf(it, now) }
                if (started.incrementAndGet() == 2) twoStarted.complete(Unit)
                try {
                    emit(TelegramUploadEvent.Progress(8, 16))
                    gate.await()
                    val messageId = nextMessageId.incrementAndGet()
                    emit(
                        TelegramUploadEvent.Completed(
                            RemoteDocument(
                                chatId = chatId,
                                messageId = messageId,
                                remoteFileId = "remote-$messageId",
                                uniqueFileId = "unique-$messageId",
                                fileName = fileName,
                                mimeType = mimeType,
                                sizeBytes = 16,
                                caption = caption,
                                dateSeconds = 1
                            )
                        )
                    )
                } finally {
                    active.decrementAndGet()
                }
            }
        }

        val ids = List(4) { "file-$it" }
        ids.forEach { queueUpload(it) }
        val drainer = drainer(
            UserPreferences(transferConcurrency = 2, transferRetryCount = 0),
            telegram
        )
        val job = async(Dispatchers.Default) { drainer.drain({ false }, {}) }

        withTimeout(10_000) { twoStarted.await() }
        assertEquals(2, active.get())
        assertEquals(2, transfers.nextQueuedOf(listOf(TransferType.UPLOAD), 10).size)
        gate.complete(Unit)

        withTimeout(10_000) {
            job.await()
            ids.forEach { id ->
                assertEquals(TransferState.COMPLETED, transfers.byId("transfer-$id")!!.state)
            }
        }
        assertEquals(2, peak.get())
        assertEquals(0, active.get())
    }

    @Test
    fun `rate limited upload retries even with no normal retry budget`() = runBlocking {
        val attempts = AtomicInteger()
        val telegram = object : TelegramClient by unused() {
            override suspend fun getLimits() = TelegramLimits.REGULAR

            override fun uploadDocument(
                chatId: Long,
                localPath: String,
                fileName: String,
                mimeType: String,
                caption: String,
                thumbnailPath: String?
            ): Flow<TelegramUploadEvent> = flow {
                if (attempts.getAndIncrement() == 0) {
                    throw TelegramException(429, "Too Many Requests: retry after 0", 0)
                }
                emit(
                    TelegramUploadEvent.Completed(
                        RemoteDocument(
                            chatId = chatId,
                            messageId = 200,
                            remoteFileId = "remote-200",
                            uniqueFileId = "unique-200",
                            fileName = fileName,
                            mimeType = mimeType,
                            sizeBytes = 16,
                            caption = caption,
                            dateSeconds = 1
                        )
                    )
                )
            }
        }

        queueUpload("limited")
        val drainer = drainer(
            UserPreferences(transferConcurrency = 1, transferRetryCount = 0),
            telegram
        )
        drainer.drain(isStopped = { false }, onTerminalFailure = {})

        assertEquals(2, attempts.get())
        assertEquals(
            TransferState.COMPLETED,
            transfers.byId("transfer-limited")!!.state
        )
    }

    private suspend fun queueUpload(id: String) {
        val file = File(folder, "$id.bin").apply { writeBytes(ByteArray(16)) }
        database.fileDao().upsert(
            FileEntity(
                id = id,
                folderId = null,
                name = file.name,
                sizeBytes = 16,
                mimeType = "application/octet-stream",
                category = FileCategory.OTHER,
                localPath = file.absolutePath,
                contentHash = null,
                chatId = 1,
                messageId = null,
                remoteFileId = null,
                remoteUniqueId = null,
                backupState = BackupState.QUEUED,
                createdAt = 1,
                modifiedAt = 1,
                addedAt = 1
            )
        )
        transfers.upsert(
            TransferEntity(
                id = "transfer-$id",
                type = TransferType.UPLOAD,
                fileId = id,
                displayName = file.name,
                localPath = file.absolutePath,
                chatId = 1,
                messageId = null,
                remoteFileId = null,
                sizeBytes = 16,
                state = TransferState.QUEUED,
                createdAt = 1,
                updatedAt = 1
            )
        )
    }

    private fun drainer(
        prefs: UserPreferences,
        telegram: TelegramClient
    ): TransferQueueDrainer {
        val settings = FakeSettings(prefs)
        val codec = ManifestCodec(StreamCrypto(), testDriveKeys())
        val partUploader = PartUploader(
            storagePaths = unused(),
            telegramClient = telegram,
            filePartDao = database.filePartDao(),
            manifestCodec = codec,
            streamCrypto = StreamCrypto(),
            driveKeys = testDriveKeys(),
            thumbnailStore = unused(),
            dispatchers = unused(),
            pendingDeleteDao = database.pendingDeleteDao(),
            publishScheduler = unused()
        )
        val executor = TransferExecutor(
            messages = namedErrorMessages(),
            storagePaths = unused(),
            telegramClient = telegram,
            transferDao = transfers,
            fileDao = database.fileDao(),
            backupDao = database.backupDao(),
            manifestCodec = codec,
            folderPathResolver = FolderPathResolver(
                database.folderDao(),
                ActiveChannel(settings),
                database.folderTombstoneDao()
            ),
            thumbnailStore = unused(),
            streamCrypto = StreamCrypto(),
            driveKeys = testDriveKeys(settings = settings),
            downloadWriter = unused(),
            fileImporter = object : FileImporter by unused() {
                override fun isStaged(path: String) = false
            },
            settingsRepository = settings,
            filePartDao = database.filePartDao(),
            partUploader = partUploader,
            partDownloader = PartDownloader(
                unused(), database.filePartDao(), StreamCrypto(), testDriveKeys(), unused()
            ),
            previewUploader = testPreviewUploader(database),
            localCopyDeleter = unused(),
            uploadVerifier = UploadVerifier(unused(), StreamCrypto(), testDriveKeys()),
            publishScheduler = CountingScheduler()
        )
        return TransferQueueDrainer(
            transferDao = transfers,
            fileDao = database.fileDao(),
            transferExecutor = executor,
            backupSessionTracker = NoOpBackupSessionTracker(),
            settingsRepository = settings,
            networkMonitor = FakeNetworkMonitor(NetworkStatus.UNMETERED),
            powerMonitor = FakePowerMonitor(true),
            backupResumeScheduler = RecordingBackupResumeScheduler(),
            damagedUploadNotifier = {},
            missingSourceCleaner = MissingSourceCleaner(
                fileDao = database.fileDao(),
                transferDao = transfers,
                backupDao = database.backupDao(),
                partUploader = partUploader,
                thumbnailDao = database.thumbnailDao(),
                secureFileDeleter = SecureFileDeleter(),
                backupSessionTracker = NoOpBackupSessionTracker()
            )
        )
    }
}
