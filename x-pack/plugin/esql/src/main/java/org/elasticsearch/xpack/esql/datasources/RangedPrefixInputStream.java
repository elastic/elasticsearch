/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.xpack.esql.core.util.Check;
import org.elasticsearch.xpack.esql.datasources.spi.SegmentableFormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;

import java.io.IOException;
import java.io.InputStream;
import java.util.Objects;
import java.util.function.BooleanSupplier;

/**
 * Sequential read of an object prefix as one or more ranged GETs.
 * <p>
 * The first range is at most {@code maxBytes}. A reader that continues (the CSV record that
 * crosses the byte cap, or a stream-only codec that still needs compressed bytes) is served
 * further ranges, each smaller than the first. The total delivered stays within
 * {@code maxBytes + }{@link SegmentableFormatReader#DEFAULT_MAX_RECORD_BYTES}; past that, if the
 * object continues, the read fails instead of returning a truncated record.
 */
final class RangedPrefixInputStream extends InputStream {

    private static final Logger logger = LogManager.getLogger(RangedPrefixInputStream.class);

    /** First follow-up range. Small, and never larger than the sample budget. */
    static final int FOLLOW_UP_RANGE_BYTES = 64 * 1024;

    private static final int MAX_FOLLOW_UP_RANGE_BYTES = 1024 * 1024;

    private final StorageObject object;
    private final long maxBytes;
    private final long totalCap;
    private final BooleanSupplier openable;

    private InputStream current;
    private long currentStart;
    private long currentLength;
    private long currentRead;
    private long delivered;
    private int nextFollowUp = FOLLOW_UP_RANGE_BYTES;
    private boolean started;
    private boolean sealed;
    private boolean aborted;

    RangedPrefixInputStream(StorageObject object, long maxBytes, BooleanSupplier openable) {
        if (maxBytes <= 0) {
            throw new IllegalArgumentException("schema sample bytes must be positive, got: " + maxBytes);
        }
        this.object = Objects.requireNonNull(object);
        this.maxBytes = maxBytes;
        this.totalCap = Math.addExact(maxBytes, SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES);
        this.openable = openable;
    }

    @Override
    public int read() throws IOException {
        byte[] one = new byte[1];
        int n = read(one, 0, 1);
        return n < 0 ? -1 : one[0] & 0xff;
    }

    @Override
    public int read(byte[] b, int off, int len) throws IOException {
        Objects.checkFromIndexSize(off, len, b.length);
        if (len == 0) {
            return 0;
        }
        if (sealed) {
            return -1;
        }
        ensureOpen();
        while (true) {
            if (current == null) {
                return -1;
            }
            int n = current.read(b, off, len);
            if (n > 0) {
                currentRead += n;
                delivered += n;
                return n;
            }
            if (n == 0) {
                return 0;
            }
            if (openNext() == false) {
                return -1;
            }
        }
    }

    /** No further ranges. Called before the codec is closed so its cleanup cannot open another GET. */
    void seal() {
        sealed = true;
    }

    /**
     * Drains at most {@link DecompressingStorageObject#MAX_TRAILING_DRAIN_BYTES} of the current body, then closes it.
     * A larger leftover is aborted by that {@code close}, the same threshold the rest of the read path uses.
     * Does not open another range. A fault while draining does not fail a sample that is already in hand:
     * provider streams throw {@link RuntimeException} for a transport error.
     */
    void drainAndClose() {
        seal();
        if (aborted || current == null) {
            try {
                closeCurrent();
            } catch (IOException | RuntimeException e) {
                logger.debug("schema sample close failed", e);
            }
            return;
        }
        InputStream raw = ResumeBypassingStorageObject.withoutResume(object, current);
        byte[] buf = new byte[8192];
        int cap = DecompressingStorageObject.MAX_TRAILING_DRAIN_BYTES;
        long trailing = 0;
        try {
            while (trailing <= cap) {
                int len = (int) Math.min(buf.length, cap + 1L - trailing);
                int n = raw.read(buf, 0, len);
                if (n < 0) {
                    break;
                }
                trailing += n;
            }
        } catch (IOException | RuntimeException e) {
            logger.debug("schema sample drain failed; dropping the rest of the range", e);
        } finally {
            try {
                closeCurrent();
            } catch (IOException | RuntimeException e) {
                logger.debug("schema sample close failed", e);
            }
        }
    }

    /** Drops the current body without reading it. */
    void abort() throws IOException {
        aborted = true;
        seal();
        abortCurrent();
    }

    private void ensureOpen() throws IOException {
        if (started) {
            return;
        }
        started = true;
        long known = object.knownLength();
        if (known == 0L) {
            return;
        }
        long len = maxBytes;
        if (known != StorageObject.READ_TO_END) {
            if (known < 0L) {
                throw new IOException("known length must be non-negative, got: " + known);
            }
            len = Math.min(maxBytes, known);
        }
        if (len <= 0L) {
            return;
        }
        openRange(0L, len);
    }

    /**
     * @return {@code true} when another range was opened
     */
    private boolean openNext() throws IOException {
        boolean shortBody = currentRead < currentLength;
        long end = currentStart + currentRead;
        closeCurrent();
        if (shortBody || sealed) {
            return false;
        }
        long len = followUpLength(end);
        if (len < 0L) {
            return false;
        }
        openRange(end, len);
        return current != null;
    }

    /**
     * Length of the next range, or {@code -1} when the object has ended.
     * Throws when the object continues past the read cap.
     */
    private long followUpLength(long position) {
        long known = object.knownLength();
        if (known == StorageObject.READ_TO_END || position >= known) {
            // Unknown length: a closed range past the end is a 416, not an empty body. A full
            // range with no reported size is treated as the end. A known length at or behind
            // position is the end.
            return -1L;
        }
        long remainCap = totalCap - delivered;
        if (remainCap <= 0L) {
            Check.clientError(false, "schema sample reached its read cap before the record ended; declare a schema");
        }
        long len = Math.min(nextFollowUp, Math.min(maxBytes, Math.min(known - position, remainCap)));
        if (nextFollowUp <= MAX_FOLLOW_UP_RANGE_BYTES / 2) {
            nextFollowUp *= 2;
        } else {
            nextFollowUp = MAX_FOLLOW_UP_RANGE_BYTES;
        }
        return len;
    }

    private void openRange(long position, long length) throws IOException {
        if (openable.getAsBoolean() == false) {
            throw new IOException("read cancelled");
        }
        closeCurrent();
        InputStream opened = object.newStream(position, length);
        if (openable.getAsBoolean() == false) {
            try {
                object.abortStream(opened);
            } catch (IOException e) {
                throw new IOException("read cancelled", e);
            }
            throw new IOException("read cancelled");
        }
        current = opened;
        currentStart = position;
        currentLength = length;
        currentRead = 0L;
    }

    private void closeCurrent() throws IOException {
        InputStream body = current;
        current = null;
        if (body != null) {
            body.close();
        }
    }

    private void abortCurrent() throws IOException {
        InputStream body = current;
        current = null;
        if (body != null) {
            object.abortStream(body);
        }
    }
}
