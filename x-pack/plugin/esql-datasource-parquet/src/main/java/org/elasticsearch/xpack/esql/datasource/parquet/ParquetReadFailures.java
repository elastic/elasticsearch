/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.apache.parquet.io.ParquetDecodingException;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalFailures;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;

/**
 * Maps a failure on the Parquet read path to the exception the iterator should throw, without
 * recasting I/O or typed Elasticsearch failures as {@link IllegalArgumentException}.
 * <p>
 * Blanket IAE recasts made every storage fault look like bad input (HTTP 400) and hid
 * {@code ExternalUnavailableException} (503) and bug-class {@code IllegalStateException} (500)
 * from {@link ExternalFailures#classify}. Callers replace {@code catch (Exception) → new IAE}
 * with {@code throw ParquetReadFailures.wrap(t, context)}. {@code Future.join()}/{@code get()}
 * wrap the raw cause in {@link java.util.concurrent.CompletionException}/
 * {@link java.util.concurrent.ExecutionException}; those are peeled here because
 * {@code ExceptionsHelper.unwrapCause} does not.
 * <p>
 * {@code context} is applied to I/O, to {@link IllegalArgumentException} (malformed pages), and
 * to {@link ParquetDecodingException} (decompress / decode faults) so call-site column/file
 * strings show up in the 400 message. Other {@link RuntimeException}s (typed ES failures,
 * bug-class ISE) pass through so {@link ExternalFailures#classify} still sees the original type.
 */
final class ParquetReadFailures {

    private ParquetReadFailures() {}

    /** A failure of a list whose message already says where in the file it is, which {@link #wrap} gives back as it is. */
    sealed interface Placed permits ListExpansionException, ListDecodingException {
        RuntimeException failure();
    }

    /**
     * {@code failure} as a failure of a list with {@code context} in front: damage in the file, or a page that cannot be
     * decoded. Any other failure, such as a breaker's, comes back as {@link #wrap} gives it.
     */
    static RuntimeException placed(Throwable failure, String context) {
        Throwable e = unwrapJoin(failure);
        return switch (e) {
            case IllegalArgumentException damaged -> new ListExpansionException(context + ": " + detailOf(damaged), damaged);
            case ParquetDecodingException undecodable -> new ListDecodingException(context + ": " + detailOf(undecodable), undecodable);
            default -> wrap(e, context);
        };
    }

    /**
     * Closes {@code releasable} via {@link Releasables#close}, adding any thrown
     * {@link RuntimeException} or {@link Error} as suppressed on {@code cause} rather than
     * replacing {@code cause}, without varargs array allocation.
     */
    static void closePreservingCause(Throwable cause, @Nullable Releasable releasable) {
        closeOne(cause, releasable);
    }

    /**
     * Closes two releasables via {@link Releasables#close}, adding any thrown
     * {@link RuntimeException} or {@link Error} as suppressed on {@code cause} and continuing to
     * the second slot, without varargs array allocation.
     */
    static void closePreservingCause(Throwable cause, @Nullable Releasable first, @Nullable Releasable second) {
        closeOne(cause, first);
        closeOne(cause, second);
    }

    /**
     * Closes {@code releasables} via {@link Releasables#close}, adding any thrown
     * {@link RuntimeException} or {@link Error} as suppressed on {@code cause} and continuing
     * through every remaining slot rather than stranding sibling resources or replacing {@code cause}.
     */
    static void closePreservingCause(Throwable cause, Releasable... releasables) {
        closeAll(cause, releasables);
    }

    /**
     * Closes {@code consumed} once without allocating a varargs array. If closing fails with a
     * {@link RuntimeException} or {@link Error}, also closes {@code replacement} preserving the
     * close failure as primary, and rethrows it.
     */
    static void closeConsumedOrReleaseReplacement(Releasable replacement, @Nullable Releasable consumed) {
        Throwable failure = closeOne(null, consumed);
        if (failure != null) {
            closeOne(failure, replacement);
            if (failure instanceof Error err) {
                throw err;
            }
            throw (RuntimeException) failure;
        }
    }

    /**
     * Closes every {@code consumed} input once, continuing through all inputs on any
     * {@link RuntimeException} or {@link Error}. If any close fails, also closes
     * {@code replacement} preserving the first release failure as primary, and rethrows it.
     */
    static void closeConsumedOrReleaseReplacement(Releasable replacement, Releasable... consumed) {
        Throwable failure = closeAll(null, consumed);
        if (failure != null) {
            closeOne(failure, replacement);
            if (failure instanceof Error err) {
                throw err;
            }
            throw (RuntimeException) failure;
        }
    }

    @Nullable
    private static Throwable closeAll(@Nullable Throwable primary, Releasable... releasables) {
        for (Releasable releasable : releasables) {
            primary = closeOne(primary, releasable);
        }
        return primary;
    }

    @Nullable
    private static Throwable closeOne(@Nullable Throwable primary, @Nullable Releasable releasable) {
        try {
            Releasables.close(releasable);
        } catch (RuntimeException | Error cleanupFailure) {
            if (primary == null) {
                primary = cleanupFailure;
            } else if (cleanupFailure != primary) {
                primary.addSuppressed(cleanupFailure);
            }
        }
        return primary;
    }

    static RuntimeException wrap(Throwable t, String context) {
        Throwable cause = unwrapJoin(t);
        if (cause instanceof Error error) {
            throw error;
        }
        if (cause instanceof IOException || cause instanceof UncheckedIOException) {
            return ExternalFailures.surface(cause, context);
        }
        if (cause instanceof Placed placed) {
            return placed.failure();
        }
        if (cause instanceof IllegalArgumentException iae) {
            return new IllegalArgumentException(context + ": " + detailOf(iae), iae);
        }
        if (cause instanceof ParquetDecodingException decoding) {
            return new ParquetDecodingException(context + ": " + detailOf(decoding), decoding);
        }
        if (cause instanceof RuntimeException re) {
            return re;
        }
        return ExternalFailures.surface(cause, context);
    }

    static String detailOf(Throwable t) {
        String detail = t.getMessage();
        if (detail == null || detail.isEmpty()) {
            return t.getClass().getSimpleName();
        }
        return detail;
    }

    static Throwable unwrapJoin(Throwable t) {
        Throwable current = t;
        while (current instanceof CompletionException || current instanceof ExecutionException) {
            Throwable next = current.getCause();
            if (next == null || next == current) {
                break;
            }
            current = next;
        }
        return current;
    }
}
