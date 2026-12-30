/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.eql.action;

import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.search.sort.ShardDocSortField;

import java.io.IOException;

/**
 * A matched document, as its shard and the Lucene doc id decoded from its {@code _shard_doc}: it identifies the document only within the
 * point in time whose search produced it.
 */
public record EventDocReference(ShardId shardId, int doc) implements Writeable {

    public EventDocReference {
        if (shardId == null) {
            throw new IllegalArgumentException("shardId must not be null");
        }
    }

    public EventDocReference(StreamInput in) throws IOException {
        this(new ShardId(in), in.readVInt());
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        shardId.writeTo(out);
        out.writeVInt(doc);
    }

    public static EventDocReference of(SearchHit hit) {
        if (hit.getShard() == null) {
            throw new IllegalStateException("hit [" + hit.getId() + "] has no shard");
        }
        if (hit.getShard().getClusterAlias() != null) {
            throw new IllegalStateException("hit [" + hit.getId() + "] is from remote cluster [" + hit.getShard().getClusterAlias() + "]");
        }
        Object[] sortValues = hit.getRawSortValues();
        if (sortValues.length == 0 || !(sortValues[sortValues.length - 1] instanceof Long shardDoc)) {
            throw new IllegalStateException("hit [" + hit.getId() + "] is not sorted by [" + ShardDocSortField.NAME + "]");
        }
        return new EventDocReference(hit.getShard().getShardId(), ShardDocSortField.decodeDoc(shardDoc));
    }
}
