/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.engine;

import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.index.translog.Translog;

import java.util.Objects;

final class IndexVersionValue extends VersionValue {

    private static final long RAM_BYTES_USED = RamUsageEstimator.shallowSizeOfInstance(IndexVersionValue.class);

    private final Translog.OperationLocation operationLocation;
    // True when this entry records an in-place doc-values update rather than a newly indexed generation. Such an update patches the
    // existing generation instead of creating a new one, so a reader that trails it is not behind a pending reindex.
    private final boolean docValuesUpdate;

    IndexVersionValue(Translog.OperationLocation operationLocation, long version, long seqNo, long term) {
        this(operationLocation, version, seqNo, term, false);
    }

    IndexVersionValue(Translog.OperationLocation operationLocation, long version, long seqNo, long term, boolean docValuesUpdate) {
        super(version, seqNo, term);
        this.operationLocation = operationLocation;
        this.docValuesUpdate = docValuesUpdate;
    }

    boolean isDocValuesUpdate() {
        return docValuesUpdate;
    }

    @Override
    public long ramBytesUsed() {
        return RAM_BYTES_USED + (operationLocation != null
            ? RamUsageEstimator.shallowSizeOf(operationLocation) + RamUsageEstimator.shallowSizeOf(operationLocation.location())
            : 0L);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        if (super.equals(o) == false) return false;
        IndexVersionValue that = (IndexVersionValue) o;
        return docValuesUpdate == that.docValuesUpdate && Objects.equals(operationLocation, that.operationLocation);
    }

    @Override
    public int hashCode() {
        return Objects.hash(super.hashCode(), operationLocation, docValuesUpdate);
    }

    @Override
    public String toString() {
        return "IndexVersionValue{version="
            + version
            + ", seqNo="
            + seqNo
            + ", term="
            + term
            + ", location="
            + operationLocation
            + ", docValuesUpdate="
            + docValuesUpdate
            + '}';
    }

    @Override
    public Translog.OperationLocation getOperationLocation() {
        return operationLocation;
    }
}
