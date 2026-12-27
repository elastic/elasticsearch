/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.textstructure.transport;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.common.CheckedSupplier;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.ThrottledTaskRunner;
import org.elasticsearch.threadpool.ThreadPool;

import java.util.concurrent.ExecutorService;

import static org.elasticsearch.common.util.concurrent.EsExecutors.DIRECT_EXECUTOR_SERVICE;
import static org.elasticsearch.common.util.concurrent.EsExecutors.allocatedProcessors;

/**
 * workaround for https://github.com/elastic/elasticsearch/issues/97916
 * TODO delete this entire class when we can
 */
public class TextStructExecutor {

    /**
     * Estimated heap bytes held per byte of raw sample: decoded strings, split lines and messages, and parsed field values.
     * An estimate rather than a measurement; it only has to make the request breaker trip before the heap is exhausted.
     */
    static final int WORKING_SET_BYTES_PER_SAMPLE_BYTE = 4;

    private static final String BREAKER_LABEL = "<find_structure>";

    private final ThrottledTaskRunner analysisRunner;
    private final CircuitBreaker breaker;

    public TextStructExecutor(ThreadPool threadPool, Settings settings, CircuitBreaker breaker) {
        this.analysisRunner = new ThrottledTaskRunner("find_structure", maxConcurrentAnalyses(settings), threadPool.generic());
        this.breaker = breaker;
    }

    /**
     * Structure analysis is CPU-bound and single-threaded per request, holding its whole expanded sample on
     * the heap for the duration. Admitting more analyses than there are processors therefore buys no
     * throughput and multiplies peak heap by the number of extra requests.
     */
    private static int maxConcurrentAnalyses(Settings settings) {
        return allocatedProcessors(settings);
    }

    static long estimatedWorkingSetBytes(long sampleBytes) {
        return sampleBytes * WORKING_SET_BYTES_PER_SAMPLE_BYTE;
    }

    /**
     * when the workaround is removed, change the value in each consuming class's constructor passes to the super constructor from
     * DIRECT_EXECUTOR_SERVICE back to threadpool.generic() so that we continue to fork off of the transport thread.
     */
    ExecutorService handledTransportActionExecutorService() {
        return DIRECT_EXECUTOR_SERVICE;
    }

    /**
     * Runs {@code supplier} once an analysis slot is free. The estimated working set for {@code sampleBytes} is charged to the
     * request breaker before queueing and released when the analysis finishes, so a tripped breaker fails the request with a 429.
     * <p>
     * when the workaround is removed, change the callers of this function to
     * {@link ActionListener#completeWith(ActionListener, CheckedSupplier)}.
     */
    <T> void execute(ActionListener<T> listener, long sampleBytes, CheckedSupplier<T, Exception> supplier) {
        final long estimatedBytes = estimatedWorkingSetBytes(sampleBytes);
        try {
            breaker.addEstimateBytesAndMaybeBreak(estimatedBytes, BREAKER_LABEL);
        } catch (CircuitBreakingException e) {
            listener.onFailure(e);
            return;
        }
        final ActionListener<T> releasing = ActionListener.runAfter(listener, () -> breaker.addWithoutBreaking(-estimatedBytes));
        // The throttle queue is unbounded; charging before enqueueing is what bounds the memory held by waiting requests.
        analysisRunner.enqueueTask(ActionListener.wrap(releasable -> {
            try (releasable) {
                ActionListener.completeWith(releasing, supplier);
            }
        }, releasing::onFailure));
    }
}
