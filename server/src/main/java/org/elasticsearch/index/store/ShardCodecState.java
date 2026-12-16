/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.store;

import org.apache.lucene.util.Accountable;

/**
 * State a codec shares across the segments of one shard, held by its {@link ShardCodecStateDirectory}.
 */
public interface ShardCodecState extends Accountable {

    /**
     * Releases what the state holds only while the shard is written to, and would build again if writes resume: called when
     * the shard goes inactive and when its {@code Store} closes. It must be safe concurrently with any other use of the
     * state, and leave it usable.
     */
    default void releaseTransientState() {}
}
