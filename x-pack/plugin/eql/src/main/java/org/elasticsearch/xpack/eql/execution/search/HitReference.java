/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.eql.execution.search;

import org.apache.lucene.util.Accountable;
import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.xpack.eql.action.EventDocReference;

import java.util.Objects;

import static org.elasticsearch.xpack.eql.util.SearchHitUtils.qualifiedIndex;

public class HitReference implements Accountable {

    private static final long SHALLOW_SIZE = RamUsageEstimator.shallowSizeOfInstance(HitReference.class);
    private static final long DOC_REFERENCE_SIZE = RamUsageEstimator.shallowSizeOfInstance(EventDocReference.class);

    private final String index;
    private final String id;
    @Nullable
    private final EventDocReference docReference;

    public HitReference(String index, String id) {
        this(index, id, null);
    }

    public HitReference(String index, String id, @Nullable EventDocReference docReference) {
        this.index = index;
        this.id = id;
        this.docReference = docReference;
    }

    public HitReference(SearchHit hit) {
        this(qualifiedIndex(hit), hit.getId());
    }

    public String index() {
        return index;
    }

    public String id() {
        return id;
    }

    @Nullable
    public EventDocReference docReference() {
        return docReference;
    }

    @Override
    public long ramBytesUsed() {
        // index string is cached in TumblingWindow and there is no need of accounting for it
        // the ShardId of a document reference is shared by all the hits a response returns from that shard
        return SHALLOW_SIZE + RamUsageEstimator.sizeOf(id) + (docReference == null ? 0 : DOC_REFERENCE_SIZE);
    }

    @Override
    public int hashCode() {
        return Objects.hash(index, id, docReference);
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }

        if (obj == null || getClass() != obj.getClass()) {
            return false;
        }

        HitReference other = (HitReference) obj;
        return Objects.equals(index, other.index) && Objects.equals(id, other.id) && Objects.equals(docReference, other.docReference);
    }

    @Override
    public String toString() {
        return "doc["
            + index
            + "]["
            + id
            + "]"
            + (docReference == null ? "" : "[" + docReference.shardId() + "][" + docReference.doc() + "]");
    }
}
