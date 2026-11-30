/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.operator;

import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.common.io.stream.NamedWriteable;
import org.elasticsearch.common.io.stream.VersionedNamedWriteable;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.compute.Describable;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xcontent.ToXContentObject;
import org.elasticsearch.xcontent.XContentBuilder;

import java.io.IOException;

/**
 * Operator is low-level building block that consumes, transforms and produces data.
 * An operator can have state, and assumes single-threaded access.
 * Data is processed in smaller batches (termed {@link Page}s) that are passed to
 * (see {@link #addInput(Page)}) or retrieved from (see {@link #getOutput()} operators.
 * The component that's in charge of passing data between operators is the {@link Driver}.
 *
 * More details on how this integrates with other components can be found in the package documentation of
 * {@link org.elasticsearch.compute}
 */
public interface Operator extends Releasable {
    /**
     * Target number of bytes in a page or block that operators build or
     * buffer themselves, such as split lookup results, emitted hash keys and
     * external source buffers. The planner's generic default positions per
     * page come from {@link #TARGET_PLANNED_PAGE_BYTES} instead.
     */
    int TARGET_PAGE_SIZE = Math.toIntExact(ByteSizeValue.ofKb(256).getBytes());

    /**
     * The minimum number of positions for a {@link SourceOperator} to
     * target generating. This isn't 1 because {@link Block}s have
     * non-trivial overhead and it's just not worth building even
     * smaller blocks without under normal circumstances.
     */
    int MIN_TARGET_PAGE_SIZE = 32;

    /**
     * Estimated bytes per page the planner divides by the estimated row size
     * to choose the default positions per page of sources, aggregations,
     * TopN and the other operators it sizes. It's larger than
     * {@link #TARGET_PAGE_SIZE} because per-page overhead dominates pages of
     * a few thousand narrow rows. It's only an estimate: nothing enforces it
     * on the pages actually built.
     */
    int TARGET_PLANNED_PAGE_BYTES = Math.toIntExact(ByteSizeValue.ofMb(1).getBytes());

    /**
     * The maximum number of positions to target when sizing pages from
     * {@link #TARGET_PLANNED_PAGE_BYTES} and an estimated row size. Without it a
     * narrow row estimate (a lone doc id, a couple of longs) produces pages
     * of 64k or more positions. At this size a single-valued {@code long} or
     * {@code double} vector is exactly 256kb, the largest array the
     * driver-local array pool recycles.
     */
    int MAX_TARGET_PAGE_SIZE = 32 * 1024;

    /**
     * whether the given operator can accept more input pages
     */
    boolean needsInput();

    /**
     * adds an input page to the operator. only called when needsInput() == true and isFinished() == false
     * @throws UnsupportedOperationException  if the operator is a {@link SourceOperator}
     */
    void addInput(Page page);

    /**
     * notifies the operator that it won't receive any more input pages
     */
    void finish();

    /**
     * whether the operator has finished processing all input pages and made the corresponding output pages available
     */
    boolean isFinished();

    /**
     * Returns true if the operator can produce more output pages without requiring additional input pages.
     * This is useful for operators that buffer data or have internal state that can produce multiple output pages.
     * <p>
     * Operators that do not buffer data should return {@code false} - they cannot produce pages out of thin air.
     * Examples of operators that may return {@code true}:
     * <ul>
     *   <li>Operators with internal buffers (e.g., {@link AsyncOperator} with pending results)</li>
     *   <li>Operators processing a single input page into multiple output pages</li>
     *   <li>Aggregation operators that buffer partial results</li>
     * </ul>
     *
     * @return {@code true} if the operator has buffered data that can produce output, {@code false} otherwise
     */
    boolean canProduceMoreDataWithoutExtraInput();

    /**
     * returns non-null if output page available. Only called when isFinished() == false
     * @throws UnsupportedOperationException  if the operator is a {@link SinkOperator}
     */
    Page getOutput();

    /**
     * notifies the operator that it won't be used anymore (i.e. none of the other methods called),
     * and its resources can be cleaned up.
     * <p>
     * Operators that return {@code true} from {@link #finalStatusAfterAsyncActions()} are an
     * exception: {@link #status()} stays readable after {@code close()} so the driver can
     * resnapshot after {@code DriverContext#waitForAsyncActions}.
     */
    @Override
    void close();

    /**
     * The status of the operator.
     */
    default Status status() {
        return null;
    }

    /**
     * When {@code true}, the driver keeps this operator after {@link #close()} and replaces its
     * completed {@link Status} after {@code DriverContext#waitForAsyncActions} so close-time
     * producer metrics appear in the query profile. Default {@code false}: no methods after close.
     */
    default boolean finalStatusAfterAsyncActions() {
        return false;
    }

    /**
     * An operator can be blocked on some action (e.g. waiting for some resources to become available).
     * If so, it returns a future that completes when the operator becomes unblocked.
     * If the operator is not blocked, this method returns {@link #NOT_BLOCKED} which is an already
     * completed future.
     */
    default IsBlockedResult isBlocked() {
        return NOT_BLOCKED;
    }

    IsBlockedResult NOT_BLOCKED = new IsBlockedResult(SubscribableListener.nullSuccess(), "not blocked");

    default Operator tryPromote(DriverContext driverContext) {
        return this;
    }

    /**
     * A factory for creating intermediate operators.
     */
    interface OperatorFactory extends Describable {
        /** Creates a new intermediate operator. */
        Operator get(DriverContext driverContext);
    }

    /**
     * Status of an {@link Operator} to be returned by the tasks API.
     */
    interface Status extends ToXContentObject, VersionedNamedWriteable {
        /**
         * The number of documents found by this operator. Most operators
         * don't find documents and will return {@code 0} here.
         */
        default long documentsFound() {
            return 0;
        }

        /**
         * The number of values loaded by this operator. Most operators
         * don't load values and will return {@code 0} here.
         */
        default long valuesLoaded() {
            return 0;
        }

        /** Rows emitted; source operators populate, summed for driver / response-root rollup. */
        default long rowsEmitted() {
            return 0;
        }

        /** Pre-decompression bytes from storage; external-source operators only. */
        default long bytesRead() {
            return 0;
        }

        /**
         * The bytes the values this operator decoded spell, against {@link #bytesRead()} the bytes they were
         * read from. An operator that decodes nothing returns {@code 0}.
         */
        default long bytesDecoded() {
            return 0;
        }

        /** Format-reader wall time on the producer thread; external-source operators only. */
        default long readNanos() {
            return 0;
        }

        /** Format-reader CPU time on the producer thread (no IO wait); external-source operators only. */
        default long readCpuNanos() {
            return 0;
        }

        /**
         * Additional stats attached by {@link Operator.Status}
         */
        abstract class ExtraStatus implements NamedWriteable {
            protected abstract void toXContent(XContentBuilder builder, ToXContent.Params params) throws IOException;
        }
    }
}
