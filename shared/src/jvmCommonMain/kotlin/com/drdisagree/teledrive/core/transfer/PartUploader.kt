package com.drdisagree.teledrive.core.transfer

import com.drdisagree.teledrive.core.common.SafeLog
import com.drdisagree.teledrive.core.crypto.DriveKeys
import com.drdisagree.teledrive.core.crypto.StreamCrypto
import com.drdisagree.teledrive.core.dispatchers.DispatcherProvider
import com.drdisagree.teledrive.core.files.AppStoragePaths
import com.drdisagree.teledrive.core.files.HashAccumulator
import com.drdisagree.teledrive.core.media.ThumbnailStore
import com.drdisagree.teledrive.core.publish.PublishScheduler
import com.drdisagree.teledrive.core.telegram.TelegramClient
import com.drdisagree.teledrive.core.telegram.TelegramException
import com.drdisagree.teledrive.core.telegram.TelegramUploadEvent
import com.drdisagree.teledrive.data.local.dao.FilePartDao
import com.drdisagree.teledrive.data.local.dao.PendingDeleteDao
import com.drdisagree.teledrive.data.local.entity.FileEntity
import com.drdisagree.teledrive.data.local.entity.FilePartEntity
import com.drdisagree.teledrive.data.local.entity.PendingDeleteEntity
import com.drdisagree.teledrive.data.remote.telegram.ManifestCodec
import com.drdisagree.teledrive.data.remote.telegram.RemoteFileManifest
import java.io.File
import java.io.InterruptedIOException
import java.util.concurrent.atomic.AtomicInteger
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.Deferred
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.async
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.channels.ProducerScope
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.channelFlow
import kotlinx.coroutines.launch
import kotlinx.coroutines.runInterruptible
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeoutOrNull
import kotlin.time.Duration
import kotlin.time.Duration.Companion.seconds

/**
 * Overlaps preparing the next part while the current part uploads when scratch space allows,
 * falling back to one part on disk at a time when storage is tight; recorded parts are skipped so
 * an interrupted upload resumes. Large files can also upload several parts at once.
 */
class PartUploader(
    private val storagePaths: AppStoragePaths,
    private val telegramClient: TelegramClient,
    private val filePartDao: FilePartDao,
    private val manifestCodec: ManifestCodec,
    private val streamCrypto: StreamCrypto,
    private val driveKeys: DriveKeys,
    private val thumbnailStore: ThumbnailStore,
    private val dispatchers: DispatcherProvider,
    private val pendingDeleteDao: PendingDeleteDao,
    private val publishScheduler: PublishScheduler,
    private val partStallTimeout: Duration = 180.seconds,
    private val partRetryDelay: Duration = 1.seconds
) {

    fun upload(
        entity: FileEntity,
        source: File,
        chatId: Long,
        manifest: RemoteFileManifest,
        encrypt: Boolean,
        thumbnailPath: String? = null,
        partSize: Long = FileParts.LEGACY_PART_SIZE,
        partConcurrency: Int = 1,
        stalledMessage: String = PART_STALLED_MESSAGE
    ): Flow<PartUploadEvent> = channelFlow {
        val totalSize = source.length()
        val partCount = FileParts.countFor(totalSize, partSize)
        val recorded = filePartDao.partsOf(entity.id).filter { it.messageId != null }
        val sourceChanged = entity.messageId == null && recorded.any { part ->
            part.plainOffset != FileParts.offsetOf(part.partIndex, partSize) ||
                    part.plainSize != FileParts.sizeOf(part.partIndex, totalSize, partSize) ||
                    part.uploadedAt < source.lastModified()
        }
        if (sourceChanged) discardParts(entity.id)
        val done = recorded.takeUnless { sourceChanged }.orEmpty()
            .associateBy { it.partIndex }
            .toMutableMap()

        var uploadedBefore = done.values.sumOf { it.plainSize }
        send(PartUploadEvent.Progress(uploadedBefore))

        val pendingIndices = (0 until partCount).filterNot { done.containsKey(it) }
        val encryptionKey =
            if (encrypt && pendingIndices.isNotEmpty()) driveKeys.forEncryption(chatId) else null
        val largestPart = pendingIndices.maxOfOrNull { index ->
            FileParts.sizeOf(index, totalSize, partSize)
        } ?: 0L
        val parallelWorkers = effectiveConcurrency(
            requested = partConcurrency,
            pendingCount = pendingIndices.size,
            largestPartPlainSize = largestPart,
            encrypt = encrypt
        )

        if (parallelWorkers <= 1) {
            val hasher = if (done.isEmpty()) HashAccumulator() else null
            var prefetched: PrefetchedPart? = null

            coroutineScope {
                try {
                    for (pos in pendingIndices.indices) {
                        val index = pendingIndices[pos]
                        val plainOffset = FileParts.offsetOf(index, partSize)
                        val plainSize = FileParts.sizeOf(index, totalSize, partSize)

                        val currentPrefetch = prefetched?.takeIf { it.index == index }
                        prefetched = null
                        val scratch = currentPrefetch?.scratch
                            ?: File(scratchDir(), "${entity.id}.${index}.part")

                        try {
                            if (currentPrefetch != null) {
                                if (encrypt && !currentPrefetch.job.isCompleted) {
                                    send(PartUploadEvent.Sealing(index))
                                }
                                currentPrefetch.job.await()
                                if (encrypt) send(PartUploadEvent.PartDone(index, partCount))
                            } else {
                                if (encrypt) send(PartUploadEvent.Sealing(index))
                                withContext(dispatchers.io) {
                                    writePart(
                                        source,
                                        plainOffset,
                                        plainSize,
                                        scratch,
                                        encryptionKey,
                                        hasher
                                    )
                                }
                                if (encrypt) send(PartUploadEvent.PartDone(index, partCount))
                            }

                            // Hasher runs strictly sequentially: current part finished reading above
                            // before the next part starts preparing in the background.
                            val nextIndex = pendingIndices.getOrNull(pos + 1)
                            if (nextIndex != null) {
                                val nextOffset = FileParts.offsetOf(nextIndex, partSize)
                                val nextSize = FileParts.sizeOf(nextIndex, totalSize, partSize)
                                if (canPrefetch(nextSize, encrypt)) {
                                    val nextScratch =
                                        File(scratchDir(), "${entity.id}.${nextIndex}.part")
                                    val nextJob = async(dispatchers.io) {
                                        writePart(
                                            source,
                                            nextOffset,
                                            nextSize,
                                            nextScratch,
                                            encryptionKey,
                                            hasher
                                        )
                                    }
                                    prefetched =
                                        PrefetchedPart(nextIndex, nextScratch, nextJob)
                                }
                            }

                            val partManifest = manifest.copy(
                                version = RemoteFileManifest.PART_VERSION,
                                partCount = partCount,
                                partIndex = index,
                                partOffset = plainOffset,
                                partSize = plainSize,
                                encrypted = encrypt
                            )
                            val partName = if (encrypt) {
                                FileParts.nameFor(entity.id, index)
                            } else {
                                FileParts.nameFor(entity.name, index)
                            }

                            val alreadySent = uploadedBefore
                            val part = uploadPartWithRetry(
                                entity = entity,
                                index = index,
                                chatId = chatId,
                                scratch = scratch,
                                partName = partName,
                                mimeType = if (encrypt) OCTET_STREAM else entity.mimeType,
                                caption = manifestCodec.encode(partManifest, encrypt, chatId),
                                thumbnailPath = if (index == 0) thumbnailPath else null,
                                plainOffset = plainOffset,
                                plainSize = plainSize,
                                stalledMessage = stalledMessage
                            ) { within ->
                                send(PartUploadEvent.Progress(alreadySent + within))
                            }
                            filePartDao.upsert(part)
                            done[index] = part
                            uploadedBefore += plainSize
                            send(PartUploadEvent.Progress(uploadedBefore))
                            send(PartUploadEvent.PartDone(index, partCount))
                        } finally {
                            if (currentPrefetch != null && !currentPrefetch.job.isCompleted) {
                                currentPrefetch.job.cancel()
                            }
                            withContext(NonCancellable + dispatchers.io) {
                                if (currentPrefetch != null) {
                                    runCatching { currentPrefetch.job.join() }
                                }
                                scratch.delete()
                            }
                        }
                    }
                } finally {
                    val leftover = prefetched
                    if (leftover != null) {
                        leftover.job.cancel()
                        withContext(NonCancellable + dispatchers.io) {
                            runCatching { leftover.job.join() }
                            leftover.scratch.delete()
                        }
                    }
                }
            }

            send(
                PartUploadEvent.Completed(
                    done.values.sortedBy { it.partIndex },
                    hasher?.result()
                )
            )
        } else {
            uploadPartsConcurrently(
                entity = entity,
                source = source,
                totalSize = totalSize,
                chatId = chatId,
                manifest = manifest,
                encrypt = encrypt,
                thumbnailPath = thumbnailPath,
                partSize = partSize,
                partCount = partCount,
                pendingIndices = pendingIndices,
                encryptionKey = encryptionKey,
                done = done,
                uploadedBefore = uploadedBefore,
                workers = parallelWorkers,
                stalledMessage = stalledMessage
            )
        }
    }

    /**
     * Each worker owns one scratch file and one upload at a time. Parts finish in any order and are
     * saved immediately, so cancelling keeps every part already delivered for the next resume.
     */
    private suspend fun ProducerScope<PartUploadEvent>.uploadPartsConcurrently(
        entity: FileEntity,
        source: File,
        totalSize: Long,
        chatId: Long,
        manifest: RemoteFileManifest,
        encrypt: Boolean,
        thumbnailPath: String?,
        partSize: Long,
        partCount: Int,
        pendingIndices: List<Int>,
        encryptionKey: ByteArray?,
        done: MutableMap<Int, FilePartEntity>,
        uploadedBefore: Long,
        workers: Int,
        stalledMessage: String
    ) {
        val hasher = if (done.isEmpty()) HashAccumulator() else null
        val nextPosition = AtomicInteger(0)
        val progressMutex = Mutex()
        var completedBytes = uploadedBefore
        val activeProgress = mutableMapOf<Int, Long>()

        suspend fun uploadPart(index: Int) {
            val plainOffset = FileParts.offsetOf(index, partSize)
            val plainSize = FileParts.sizeOf(index, totalSize, partSize)
            val scratch = File(scratchDir(), "${entity.id}.${index}.part")

            try {
                if (encrypt) send(PartUploadEvent.Sealing(index))
                withContext(dispatchers.io) {
                    writePart(
                        source,
                        plainOffset,
                        plainSize,
                        scratch,
                        encryptionKey,
                        hasher = null
                    )
                }
                if (encrypt) send(PartUploadEvent.PartDone(index, partCount))

                val partManifest = manifest.copy(
                    version = RemoteFileManifest.PART_VERSION,
                    partCount = partCount,
                    partIndex = index,
                    partOffset = plainOffset,
                    partSize = plainSize,
                    encrypted = encrypt
                )
                val partName = if (encrypt) {
                    FileParts.nameFor(entity.id, index)
                } else {
                    FileParts.nameFor(entity.name, index)
                }

                val part = uploadPartWithRetry(
                    entity = entity,
                    index = index,
                    chatId = chatId,
                    scratch = scratch,
                    partName = partName,
                    mimeType = if (encrypt) OCTET_STREAM else entity.mimeType,
                    caption = manifestCodec.encode(partManifest, encrypt, chatId),
                    thumbnailPath = if (index == 0) thumbnailPath else null,
                    plainOffset = plainOffset,
                    plainSize = plainSize,
                    stalledMessage = stalledMessage
                ) { transferred ->
                    progressMutex.withLock {
                        activeProgress[index] = transferred
                        send(
                            PartUploadEvent.Progress(
                                completedBytes + activeProgress.values.sum()
                            )
                        )
                    }
                }
                filePartDao.upsert(part)
                progressMutex.withLock {
                    activeProgress.remove(index)
                    completedBytes += plainSize
                    done[index] = part
                    send(
                        PartUploadEvent.Progress(
                            completedBytes + activeProgress.values.sum()
                        )
                    )
                }
                send(PartUploadEvent.PartDone(index, partCount))
            } finally {
                withContext(NonCancellable + dispatchers.io) {
                    scratch.delete()
                }
            }
        }

        coroutineScope {
            val hashJob = hasher?.let { accumulator ->
                async(dispatchers.io) {
                    hashSource(source, totalSize, accumulator)
                }
            }

            coroutineScope {
                repeat(minOf(workers, pendingIndices.size)) {
                    launch {
                        while (true) {
                            val position = nextPosition.getAndIncrement()
                            if (position >= pendingIndices.size) break
                            uploadPart(pendingIndices[position])
                        }
                    }
                }
            }

            val contentHash = hashJob?.await()
            send(
                PartUploadEvent.Completed(
                    done.values.sortedBy { it.partIndex },
                    contentHash
                )
            )
        }
    }

    private suspend fun hashSource(
        source: File,
        totalSize: Long,
        hasher: HashAccumulator
    ): String? = runInterruptible(dispatchers.io) {
        source.readRange(0, totalSize) { ranged ->
            val input = hasher.wrap(ranged)
            val buffer = ByteArray(StreamCrypto.IO_BUFFER_SIZE)
            while (true) {
                if (Thread.currentThread().isInterrupted) {
                    throw InterruptedIOException("Hashing interrupted")
                }
                val read = input.read(buffer)
                if (read == -1) break
            }
        }
        hasher.result()
    }

    /**
     * A dead connection can stop emitting progress without closing the flow. Parts get their own
     * watchdog so one stalled part is retried instead of holding a worker forever.
     */
    private suspend fun uploadPartWithRetry(
        entity: FileEntity,
        index: Int,
        chatId: Long,
        scratch: File,
        partName: String,
        mimeType: String,
        caption: String,
        thumbnailPath: String?,
        plainOffset: Long,
        plainSize: Long,
        stalledMessage: String,
        onProgress: suspend (Long) -> Unit
    ): FilePartEntity {
        var attempt = 0
        while (true) {
            try {
                var stored: FilePartEntity? = null
                telegramClient.uploadDocument(
                    chatId = chatId,
                    localPath = scratch.absolutePath,
                    fileName = partName,
                    mimeType = mimeType,
                    caption = caption,
                    thumbnailPath = thumbnailPath
                ).withIdleTimeout(stalledMessage).collect { event ->
                    when (event) {
                        is TelegramUploadEvent.Started -> Unit
                        is TelegramUploadEvent.Progress -> onProgress(
                            event.transferredBytes.coerceAtMost(plainSize)
                        )

                        is TelegramUploadEvent.Completed -> {
                            val document = event.document
                            stored = FilePartEntity(
                                fileId = entity.id,
                                partIndex = index,
                                chatId = document.chatId,
                                messageId = document.messageId,
                                remoteFileId = document.remoteFileId,
                                remoteUniqueId = document.uniqueFileId,
                                plainOffset = plainOffset,
                                plainSize = plainSize,
                                storedSize = scratch.length(),
                                uploadedAt = System.currentTimeMillis()
                            )
                        }
                    }
                }

                return stored ?: error("Part ${index + 1} did not finish")
            } catch (e: CancellationException) {
                throw e
            } catch (e: TelegramException) {
                val retryable = e.isRateLimit || e.code == PART_STALL_CODE
                if (!retryable || attempt + 1 >= MAX_PART_ATTEMPTS) throw e

                attempt++
                val wait = if (e.isRateLimit) {
                    (e.retryAfterSeconds ?: RATE_LIMIT_FALLBACK_SECONDS)
                        .coerceAtLeast(1)
                        .seconds
                } else {
                    partRetryDelay * (1 shl (attempt - 1))
                }
                SafeLog.w(
                    TAG,
                    "Part ${index + 1} of ${entity.id} failed (${e.code}); " +
                            "retrying $attempt/${MAX_PART_ATTEMPTS - 1} in ${wait.inWholeMilliseconds}ms"
                )
                delay(wait)
            }
        }
    }

    private fun <T> Flow<T>.withIdleTimeout(message: String): Flow<T> = channelFlow {
        val relay = Channel<T>(Channel.BUFFERED)
        val relayJob = launch {
            try {
                collect { relay.send(it) }
                relay.close()
            } catch (e: Throwable) {
                relay.close(e)
            }
        }

        try {
            while (true) {
                val received = withTimeoutOrNull(partStallTimeout.inWholeMilliseconds) {
                    relay.receiveCatching()
                } ?: throw TelegramException(PART_STALL_CODE, message)

                received.exceptionOrNull()?.let { throw it }
                if (received.isClosed) break
                send(received.getOrThrow())
            }
        } finally {
            relayJob.cancel()
            relay.cancel()
        }
    }

    suspend fun discardParts(fileId: String) {
        val sent = filePartDao.partsOf(fileId).mapNotNull { part ->
            val chatId = part.chatId ?: return@mapNotNull null
            val messageId = part.messageId ?: return@mapNotNull null
            PendingDeleteEntity(chatId, messageId, PendingDeleteEntity.NO_FILE)
        }

        if (sent.isNotEmpty()) pendingDeleteDao.upsertAll(sent)
        filePartDao.deleteFor(listOf(fileId))

        for ((chatId, group) in sent.groupBy { it.chatId }) {
            val messageIds = group.map { it.messageId }
            try {
                telegramClient.deleteMessages(chatId, messageIds)
                pendingDeleteDao.clear(chatId, messageIds)
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                SafeLog.w(TAG, "Deleting ${messageIds.size} orphan parts later", e)
                publishScheduler.kick()
            }
        }
    }

    private fun canPrefetch(nextPlainSize: Long, encrypt: Boolean): Boolean {
        val needed = if (encrypt) streamCrypto.storedSize(nextPlainSize) else nextPlainSize
        val usable = scratchDir().usableSpace
        return usable == 0L || usable >= needed + PREFETCH_SPACE_MARGIN_BYTES
    }

    /**
     * Keeps the number of scratch files bounded by free cache space; a phone with tight storage
     * falls back to one part at a time instead of failing with a full disk.
     */
    private fun effectiveConcurrency(
        requested: Int,
        pendingCount: Int,
        largestPartPlainSize: Long,
        encrypt: Boolean
    ): Int {
        val cap = requested.coerceIn(1, MAX_PART_CONCURRENCY).coerceAtMost(pendingCount)
        if (cap <= 1) return 1

        val perPart = if (encrypt) {
            streamCrypto.storedSize(largestPartPlainSize)
        } else {
            largestPartPlainSize
        }
        val usable = scratchDir().usableSpace
        if (usable <= 0L) return cap

        val affordable = ((usable - PREFETCH_SPACE_MARGIN_BYTES).coerceAtLeast(0L) /
                perPart.coerceAtLeast(1L))
            .coerceAtMost(cap.toLong())
            .toInt()
        return affordable.coerceAtLeast(1)
    }

    private fun writePart(
        source: File,
        plainOffset: Long,
        plainSize: Long,
        target: File,
        encryptionKey: ByteArray?,
        hasher: HashAccumulator?
    ) {
        target.parentFile?.mkdirs()
        source.readRange(plainOffset, plainSize) { ranged ->
            val hashed = hasher?.wrap(ranged) ?: ranged
            target.outputStream().buffered(StreamCrypto.IO_BUFFER_SIZE).use { output ->
                if (encryptionKey != null) {
                    streamCrypto.encryptStream(encryptionKey, hashed, output)
                } else {
                    hashed.copyTo(output, StreamCrypto.IO_BUFFER_SIZE)
                }
            }
        }
    }

    private fun scratchDir(): File = File(storagePaths.cacheDir, SCRATCH_DIR).apply { mkdirs() }

    private class PrefetchedPart(
        val index: Int,
        val scratch: File,
        val job: Deferred<Unit>
    )

    companion object {
        const val MAX_PART_CONCURRENCY = 3
        private const val TAG = "PartUploader"
        private const val SCRATCH_DIR = "parts"
        private const val OCTET_STREAM = "application/octet-stream"
        private const val PREFETCH_SPACE_MARGIN_BYTES = 256L * 1024 * 1024
        private const val MAX_PART_ATTEMPTS = 3
        private const val PART_STALL_CODE = 408
        private const val RATE_LIMIT_FALLBACK_SECONDS = 5
        private const val PART_STALLED_MESSAGE = "Upload stalled"
    }
}
