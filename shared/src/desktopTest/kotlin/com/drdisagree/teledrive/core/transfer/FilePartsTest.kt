package com.drdisagree.teledrive.core.transfer

import com.drdisagree.teledrive.data.remote.telegram.RemoteFileManifest
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test

class FilePartsTest {

    @Test
    fun `count and offsets use the requested part size`() {
        val part = FileParts.DEFAULT_PART_SIZE
        val remainder = part / 2
        val size = part * 2 + remainder

        assertEquals(1, FileParts.countFor(0, part))
        assertEquals(1, FileParts.countFor(part, part))
        assertEquals(2, FileParts.countFor(part + 1, part))
        assertEquals(3, FileParts.countFor(size, part))

        assertEquals(0L, FileParts.offsetOf(0, part))
        assertEquals(part, FileParts.offsetOf(1, part))
        assertEquals(part * 2, FileParts.offsetOf(2, part))

        assertEquals(part, FileParts.sizeOf(0, size, part))
        assertEquals(part, FileParts.sizeOf(1, size, part))
        assertEquals(remainder, FileParts.sizeOf(2, size, part))
        assertEquals(0L, FileParts.sizeOf(3, size, part))
    }

    @Test
    fun `index resolves the part a plain offset lands in`() {
        val part = FileParts.DEFAULT_PART_SIZE

        assertEquals(0, FileParts.indexOf(0, part))
        assertEquals(0, FileParts.indexOf(part - 1, part))
        assertEquals(1, FileParts.indexOf(part, part))
        assertEquals(3, FileParts.indexOf(part * 3 + 5, part))
    }

    @Test
    fun `asFirstPart writes the first chunk plaintext size`() {
        val size = FileParts.DEFAULT_PART_SIZE * 2 + 123
        val manifest = RemoteFileManifest(
            fileId = "f1",
            name = "video.mp4",
            folderPath = "",
            mimeType = "video/mp4",
            sizeBytes = size,
            createdAt = 1,
            modifiedAt = 1
        )

        val first = FileParts.asFirstPart(manifest, partCount = 3, partSize = FileParts.DEFAULT_PART_SIZE)

        assertEquals(RemoteFileManifest.PART_VERSION, first.version)
        assertEquals(3, first.partCount)
        assertEquals(0, first.partIndex)
        assertEquals(0L, first.partOffset)
        assertEquals(FileParts.DEFAULT_PART_SIZE, first.partSize)
        assertEquals(size, first.sizeBytes)
    }

    @Test
    fun `legacy alias keeps the old part size`() {
        assertEquals(512L * 1024 * 1024, FileParts.LEGACY_PART_SIZE)
        assertEquals(64L * 1024 * 1024, FileParts.DEFAULT_PART_SIZE)
        @Suppress("DEPRECATION")
        assertEquals(FileParts.LEGACY_PART_SIZE, FileParts.PART_SIZE)
    }

    @Test
    fun `new uploads split only above 64 MB`() {
        val limit = 2L * 1024 * 1024 * 1024

        val small = FileParts.planUpload(
            existingPartCount = null,
            hasRemoteCopy = false,
            storedPartSize = null,
            uploadSize = 32L * 1024 * 1024,
            limitBytes = limit
        )
        assertFalse(small.split)
        assertEquals(1, small.partCount)

        val boundary = FileParts.planUpload(null, false, null, FileParts.DEFAULT_PART_SIZE, limit)
        assertFalse(boundary.split)
        assertEquals(1, boundary.partCount)

        val over = FileParts.planUpload(null, false, null, FileParts.DEFAULT_PART_SIZE + 1, limit)
        assertTrue(over.split)
        assertEquals(FileParts.DEFAULT_PART_SIZE, over.partSize)
        assertEquals(2, over.partCount)

        val big = FileParts.planUpload(null, false, null, FileParts.DEFAULT_PART_SIZE * 3 + 7, limit)
        assertTrue(big.split)
        assertEquals(FileParts.DEFAULT_PART_SIZE, big.partSize)
        assertEquals(4, big.partCount)
    }

    @Test
    fun `new uploads use the smaller telegram limit as part size`() {
        val limit = 40L * 1024 * 1024
        val size = 250L * 1024 * 1024

        val plan = FileParts.planUpload(null, false, null, size, limit)

        assertTrue(plan.split)
        assertEquals(limit, plan.partSize)
        assertEquals(7, plan.partCount)
    }

    @Test
    fun `sealed growth crossing the telegram limit still splits a new upload`() {
        val limit = 2L * 1024 * 1024 * 1024
        val plain = limit - 1_000

        val plan = FileParts.planUpload(
            existingPartCount = 0,
            hasRemoteCopy = false,
            storedPartSize = null,
            uploadSize = limit + 500,
            limitBytes = limit,
            plainSize = plain
        )

        assertTrue(plan.split)
        assertEquals(FileParts.DEFAULT_PART_SIZE, plan.partSize)
        assertEquals(32, plan.partCount)
    }

    @Test
    fun `existing split files always split with their stored or legacy size`() {
        val size = FileParts.DEFAULT_PART_SIZE * 2 + 123

        val stored = FileParts.planUpload(
            existingPartCount = 3,
            hasRemoteCopy = false,
            storedPartSize = FileParts.DEFAULT_PART_SIZE,
            uploadSize = size,
            limitBytes = Long.MAX_VALUE
        )
        assertTrue(stored.split)
        assertEquals(FileParts.DEFAULT_PART_SIZE, stored.partSize)
        assertEquals(3, stored.partCount)

        val legacy = FileParts.planUpload(
            existingPartCount = 2,
            hasRemoteCopy = true,
            storedPartSize = null,
            uploadSize = 600L * 1024 * 1024,
            limitBytes = Long.MAX_VALUE
        )
        assertTrue(legacy.split)
        assertEquals(FileParts.LEGACY_PART_SIZE, legacy.partSize)
        assertEquals(2, legacy.partCount)

        val interrupted = FileParts.planUpload(
            existingPartCount = 1,
            hasRemoteCopy = false,
            storedPartSize = null,
            uploadSize = 600L * 1024 * 1024,
            limitBytes = Long.MAX_VALUE
        )
        assertTrue(interrupted.split)
        assertEquals(FileParts.LEGACY_PART_SIZE, interrupted.partSize)
        assertEquals(2, interrupted.partCount)

        val tinyLegacy = FileParts.planUpload(
            existingPartCount = 2,
            hasRemoteCopy = true,
            storedPartSize = null,
            uploadSize = 1024,
            limitBytes = Long.MAX_VALUE
        )
        assertTrue(tinyLegacy.split)
        assertEquals(2, tinyLegacy.partCount)
    }

    @Test
    fun `existing single documents keep the old limit rule`() {
        val limit = 2L * 1024 * 1024 * 1024

        val fits = FileParts.planUpload(
            existingPartCount = 0,
            hasRemoteCopy = true,
            storedPartSize = null,
            uploadSize = 600L * 1024 * 1024,
            limitBytes = limit
        )
        assertFalse(fits.split)
        assertEquals(1, fits.partCount)

        val tooBig = FileParts.planUpload(
            existingPartCount = 0,
            hasRemoteCopy = true,
            storedPartSize = null,
            uploadSize = limit + 1,
            limitBytes = limit
        )
        assertTrue(tooBig.split)
        assertEquals(FileParts.LEGACY_PART_SIZE, tooBig.partSize)
        assertEquals(5, tooBig.partCount)
    }
}
