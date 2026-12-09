/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.eql.action;

import org.elasticsearch.common.bytes.BytesReference;

import java.util.List;
import java.util.function.Consumer;

public record ExternalPointInTime(BytesReference id, int totalShards, int skippedShards, Consumer<BytesReference> idConsumer) {

    public ExternalPointInTime {
        if (id == null) {
            throw new IllegalArgumentException("id must not be null");
        }
        if (idConsumer == null) {
            throw new IllegalArgumentException("idConsumer must not be null");
        }
    }

    public List<EqlClusterShards> clusterShards() {
        return EqlClusterShards.from(totalShards, totalShards, skippedShards, 0, null);
    }
}
