/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.action.update;

import org.apache.lucene.index.IndexReader;
import org.elasticsearch.core.AbstractRefCounted;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.index.engine.Engine;

import java.util.HashMap;
import java.util.Map;

/**
 * Lets many {@link Engine.GetResult}s that were resolved against the same reader share a single acquired searcher.
 * Every result a get returns owns a full searcher stack, whose per-searcher state is far larger than the
 * {@link org.elasticsearch.common.lucene.uid.VersionsAndSeqNoResolver.DocIdAndVersion} a caller needs to keep.
 *
 * <p>The first result seen for a reader becomes the pin; later results for the same reader release their own searcher
 * straight away and hold a reference on the pin instead. The pin's searcher is released once the last such result and
 * this object are closed. Not thread safe.
 */
public final class GetSearcherPins implements Releasable {

    private final Map<IndexReader.CacheKey, Pin> pins = new HashMap<>();

    /**
     * Takes ownership of {@code result}, which must exist and own a searcher, and returns an equivalent result that
     * holds a reference on the pin for its reader. The caller must release the returned result.
     */
    public Engine.GetResult share(Engine.GetResult result) {
        assert result.exists() && result.searcher() != null;
        final IndexReader.CacheKey key = result.searcher().getIndexReader().getReaderCacheHelper().getKey();
        Pin pin = pins.get(key);
        if (pin == null) {
            pin = new Pin(result);
            pins.put(key, pin);
        } else {
            result.close();
        }
        pin.incRef();
        return new Engine.GetResult(Releasables.assertOnce(pin::decRef), result.docIdAndVersion(), result.isFromTranslog());
    }

    @Override
    public void close() {
        final var toRelease = pins.values().toArray(Pin[]::new);
        pins.clear();
        for (Pin pin : toRelease) {
            pin.decRef();
        }
    }

    private static final class Pin extends AbstractRefCounted {
        private final Engine.GetResult owner;

        private Pin(Engine.GetResult owner) {
            this.owner = owner;
        }

        @Override
        protected void closeInternal() {
            owner.close();
        }
    }
}
