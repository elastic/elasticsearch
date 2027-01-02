/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plugin;

import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.NumericUtils;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.compute.operator.topn.SharedMinCompetitive;
import org.elasticsearch.compute.operator.topn.SharedNumericThreshold;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.planner.LocalExecutionPlanner;

/**
 * Request-scoped worker handle holding one reference to the local {@link SharedNumericThreshold}
 * or {@link SharedMinCompetitive} side channel for the lifetime of a data-node external compute
 * attempt. Once {@link #close()} runs, late remote bounds are dropped and the closed
 * side-channel supplier is never called again.
 */
final class TopKWorkerRelay implements LocalExecutionPlanner.RemoteTopKBoundHook {

    private final Object lock = new Object();
    private boolean closed;
    @Nullable
    private Target target;

    private sealed interface Target extends Releasable {
        String fieldName();

        DataType dataType();

        boolean ascending();

        boolean nullsFirst();

        @Nullable
        TopKRelayBound copyLocalBound();

        void offerRemote(TopKRelayBound bound);
    }

    private static final class NumericTarget implements Target {
        private final SharedNumericThreshold channel;
        private final String fieldName;
        private final DataType dataType;
        private final boolean ascending;
        private final boolean nullsFirst;

        private NumericTarget(SharedNumericThreshold channel, String fieldName, DataType dataType, boolean ascending, boolean nullsFirst) {
            this.channel = channel;
            this.fieldName = fieldName;
            this.dataType = dataType;
            this.ascending = ascending;
            this.nullsFirst = nullsFirst;
        }

        @Override
        public String fieldName() {
            return fieldName;
        }

        @Override
        public DataType dataType() {
            return dataType;
        }

        @Override
        public boolean ascending() {
            return ascending;
        }

        @Override
        public boolean nullsFirst() {
            return nullsFirst;
        }

        @Override
        @Nullable
        public TopKRelayBound copyLocalBound() {
            if (channel.noFurtherCandidates() || channel.offeredCount() == 0) {
                return null;
            }
            long current = channel.current();
            if (ascending ? current == Long.MAX_VALUE : current == Long.MIN_VALUE) {
                return null;
            }
            if (dataType == DataType.DOUBLE && Double.isNaN(NumericUtils.sortableLongToDouble(current))) {
                return null;
            }
            return TopKRelayBound.ofLong(fieldName, dataType, ascending, nullsFirst, current);
        }

        @Override
        public void offerRemote(TopKRelayBound bound) {
            channel.offer(bound.longValue());
        }

        @Override
        public void close() {
            channel.close();
        }
    }

    private static final class MinCompetitiveTarget implements Target {
        private final SharedMinCompetitive channel;
        private final String fieldName;
        private final DataType dataType;
        private final boolean ascending;
        private final boolean nullsFirst;

        private MinCompetitiveTarget(
            SharedMinCompetitive channel,
            String fieldName,
            DataType dataType,
            boolean ascending,
            boolean nullsFirst
        ) {
            this.channel = channel;
            this.fieldName = fieldName;
            this.dataType = dataType;
            this.ascending = ascending;
            this.nullsFirst = nullsFirst;
        }

        @Override
        public String fieldName() {
            return fieldName;
        }

        @Override
        public DataType dataType() {
            return dataType;
        }

        @Override
        public boolean ascending() {
            return ascending;
        }

        @Override
        public boolean nullsFirst() {
            return nullsFirst;
        }

        @Override
        @Nullable
        public TopKRelayBound copyLocalBound() {
            if (channel.noFurtherCandidates()) {
                return null;
            }
            if (TopKRelayBound.isBytesDataType(dataType)) {
                BytesRef bytes = channel.copyLocalLeadingBytes(TopKRelayBound.MAX_BYTES_LENGTH);
                return bytes == null ? null : TopKRelayBound.ofBytes(fieldName, dataType, ascending, nullsFirst, bytes);
            }
            Long value = channel.copyLocalLeadingLong();
            return value == null ? null : TopKRelayBound.ofLong(fieldName, dataType, ascending, nullsFirst, value);
        }

        @Override
        public void offerRemote(TopKRelayBound bound) {
            if (TopKRelayBound.isBytesDataType(dataType)) {
                channel.offerRemoteLeadingBytes(bound.bytesValue());
            } else {
                channel.offerRemoteLeadingLong(bound.longValue());
            }
        }

        @Override
        public void close() {
            channel.close();
        }
    }

    @Override
    public void attachNumeric(
        SharedNumericThreshold.Supplier supplier,
        String fieldName,
        DataType dataType,
        boolean ascending,
        boolean nullsFirst
    ) {
        if (TopKRelayBound.isNumericDataType(dataType) == false) {
            return;
        }
        synchronized (lock) {
            if (closed || target != null) {
                return;
            }
            target = new NumericTarget(supplier.get(), fieldName, dataType, ascending, nullsFirst);
        }
    }

    @Override
    public void attachMinCompetitive(
        SharedMinCompetitive.Supplier supplier,
        String fieldName,
        DataType dataType,
        boolean ascending,
        boolean nullsFirst
    ) {
        if (TopKRelayBound.isSupportedDataType(dataType) == false) {
            return;
        }
        synchronized (lock) {
            if (closed || target != null) {
                return;
            }
            target = new MinCompetitiveTarget(supplier.get(), fieldName, dataType, ascending, nullsFirst);
        }
    }

    @Nullable
    TopKRelayBound copyLocalBound() {
        synchronized (lock) {
            if (closed || target == null) {
                return null;
            }
            return target.copyLocalBound();
        }
    }

    /**
     * Offers a remote bound into the held local side channel if open and descriptors match.
     * {@link CircuitBreakingException} is caught and ignored so best-effort propagation never
     * breaks the pull RPC listener.
     */
    void offerRemote(@Nullable TopKRelayBound remoteBound) {
        if (remoteBound == null) {
            return;
        }
        synchronized (lock) {
            if (closed || target == null) {
                return;
            }
            if (remoteBound.matchesDescriptor(target.fieldName(), target.dataType(), target.ascending(), target.nullsFirst()) == false) {
                return;
            }
            try {
                target.offerRemote(remoteBound);
            } catch (CircuitBreakingException ignored) {
                // Best-effort remote bound: fall back to local pruning.
            }
        }
    }

    boolean isClosed() {
        synchronized (lock) {
            return closed;
        }
    }

    @Override
    public void close() {
        Target toClose;
        synchronized (lock) {
            if (closed) {
                return;
            }
            closed = true;
            toClose = target;
            target = null;
        }
        if (toClose != null) {
            toClose.close();
        }
    }
}
