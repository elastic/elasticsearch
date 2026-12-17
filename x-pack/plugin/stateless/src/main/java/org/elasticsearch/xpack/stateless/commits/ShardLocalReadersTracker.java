/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.commits;

import org.apache.lucene.index.DirectoryReader;
import org.elasticsearch.xpack.stateless.engine.PrimaryTermAndGeneration;

import java.util.Collection;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Tracks all open {@link DirectoryReader} instances at the shard level to ensure their
 * underlying commit blobs are not deleted while still in use.
 * <p>
 * Readers are tied to the {@link org.elasticsearch.index.store.Store} rather than a particular
 * engine instance, so they survive across {@link org.elasticsearch.index.shard.IndexShard#resetEngine} resets.
 * This allows to close and recreate engines without losing or prematurely deleting
 * the blobs still referenced by existing readers.
 */
public class ShardLocalReadersTracker {

    // The values of this map are the sets of blobs referenced by the reader. This map is guarded by the openReaders monitor.
    private final Map<DirectoryReader, Set<Blob>> openReaders = new HashMap<>();

    private final IndexEngineLocalReaderListener localReaderListener;

    public ShardLocalReadersTracker(IndexEngineLocalReaderListener localReaderListener) {
        this.localReaderListener = localReaderListener;
    }

    public void onLocalReaderOpened(DirectoryReader directoryReader, Set<Blob> referencedBlobsForCommit) {
        synchronized (openReaders) {
            openReaders.put(directoryReader, referencedBlobsForCommit);
        }
    }

    public void onLocalReaderClosed(DirectoryReader reader) {
        Set<Blob> referencedBlobs;
        Set<Blob> remainingReferencedBlobs;
        // CHM iterators are weakly consistent, meaning that we're not guaranteed to see new insertions while we compute
        // the set of remainingReferencedBlobs, that's why we use a regular HashMap with synchronized.
        synchronized (openReaders) {
            referencedBlobs = openReaders.remove(reader);
            assert referencedBlobs != null : openReaders + " -> " + reader;
            assert referencedBlobs.isEmpty() == false;
            remainingReferencedBlobs = openReaders.values().stream().flatMap(Collection::stream).collect(Collectors.toSet());
        }

        // The commit held by the reader is stored in the most recent BCC among the blobs it references, the other blobs hold files
        // that the commit reuses. The BCC holding the commit is always one of the referenced blobs.
        long bccHoldingCommit = referencedBlobs.stream()
            .filter(BccBlob.class::isInstance)
            .map(blob -> ((BccBlob) blob).termAndGeneration())
            .max(PrimaryTermAndGeneration::compareTo)
            .orElseThrow(() -> new AssertionError("no BCC among the blobs " + referencedBlobs + " referenced by " + reader))
            .generation();
        localReaderListener.onLocalReaderClosed(bccHoldingCommit, remainingReferencedBlobs);
    }

    /**
     * @return a snapshot of the blobs referenced by each open reader
     */
    public Map<DirectoryReader, Set<Blob>> getOpenReaders() {
        synchronized (openReaders) {
            return Map.copyOf(openReaders);
        }
    }
}
