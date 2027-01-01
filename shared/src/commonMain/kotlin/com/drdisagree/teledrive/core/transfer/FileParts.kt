package com.drdisagree.teledrive.core.transfer

import com.drdisagree.teledrive.data.remote.telegram.RemoteFileManifest

object FileParts {

    /**
     * Small enough that an interrupted upload loses little, a seek fetches only the part it lands
     * in, and files split into enough parts to use parallel upload streams on typical connections.
     */
    const val DEFAULT_PART_SIZE: Long = 64L * 1024 * 1024

    /** Part size of files split before [DEFAULT_PART_SIZE] existed; kept for compatibility. */
    const val LEGACY_PART_SIZE: Long = 512L * 1024 * 1024

    @Deprecated("Pass the file's part size", ReplaceWith("LEGACY_PART_SIZE"))
    const val PART_SIZE: Long = LEGACY_PART_SIZE

    fun countFor(sizeBytes: Long, partSize: Long = LEGACY_PART_SIZE): Int {
        if (sizeBytes <= 0) return 1
        val whole = sizeBytes / partSize
        val remainder = sizeBytes % partSize
        return (whole + if (remainder > 0) 1 else 0).toInt().coerceAtLeast(1)
    }

    fun offsetOf(partIndex: Int, partSize: Long = LEGACY_PART_SIZE): Long =
        partIndex.toLong() * partSize

    fun sizeOf(
        partIndex: Int,
        totalSize: Long,
        partSize: Long = LEGACY_PART_SIZE
    ): Long =
        (totalSize - offsetOf(partIndex, partSize)).coerceAtMost(partSize).coerceAtLeast(0)

    fun indexOf(plainOffset: Long, partSize: Long = LEGACY_PART_SIZE): Int =
        (plainOffset / partSize).toInt()

    fun nameFor(name: String, partIndex: Int): String =
        name + "." + (partIndex + 1).toString().padStart(3, '0')

    fun splits(sizeBytes: Long, limitBytes: Long): Boolean = sizeBytes > limitBytes

    fun asFirstPart(
        manifest: RemoteFileManifest,
        partCount: Int = countFor(manifest.sizeBytes),
        partSize: Long = LEGACY_PART_SIZE
    ): RemoteFileManifest = manifest.copy(
        version = RemoteFileManifest.PART_VERSION,
        partCount = partCount,
        partIndex = 0,
        partOffset = offsetOf(0, partSize),
        partSize = sizeOf(0, manifest.sizeBytes, partSize)
    )

    data class UploadPlan(
        val split: Boolean,
        val partSize: Long,
        val partCount: Int
    )

    /**
     * Chooses the chunking for an upload:
     * - a file that already has parts always stays split with its stored (or legacy) size;
     * - an existing single document keeps the old limit-only rule with the legacy size, so it is
     *   not re-split into many messages;
     * - a new upload splits above 64 MB (or the Telegram limit when smaller) so a split upload
     *   always has at least two parts.
     *
     * [uploadSize] is the sealed size sent to Telegram (equal to [plainSize] when unencrypted) and
     * decides the Telegram limit; [plainSize] is what parts actually slice.
     */
    fun planUpload(
        existingPartCount: Int?,
        hasRemoteCopy: Boolean,
        storedPartSize: Long?,
        uploadSize: Long,
        limitBytes: Long,
        plainSize: Long = uploadSize
    ): UploadPlan {
        val existingSplit = (existingPartCount ?: 0) > 0 || storedPartSize != null
        if (existingSplit) {
            val partSize = storedPartSize ?: LEGACY_PART_SIZE
            return UploadPlan(
                split = true,
                partSize = partSize,
                partCount = countFor(plainSize, partSize).coerceAtLeast(2)
            )
        }

        if (hasRemoteCopy) {
            if (splits(uploadSize, limitBytes)) {
                return UploadPlan(
                    split = true,
                    partSize = LEGACY_PART_SIZE,
                    partCount = countFor(plainSize, LEGACY_PART_SIZE).coerceAtLeast(2)
                )
            }
            return UploadPlan(split = false, partSize = DEFAULT_PART_SIZE, partCount = 1)
        }

        val threshold = minOf(DEFAULT_PART_SIZE, limitBytes)
        if (splits(plainSize, threshold) || splits(uploadSize, limitBytes)) {
            return UploadPlan(
                split = true,
                partSize = threshold,
                partCount = countFor(plainSize, threshold).coerceAtLeast(2)
            )
        }
        return UploadPlan(split = false, partSize = DEFAULT_PART_SIZE, partCount = 1)
    }
}
