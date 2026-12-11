/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.commits;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.stateless.engine.PrimaryTermAndGeneration;

import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;

import static org.elasticsearch.xpack.stateless.commits.StatelessCompoundCommitTestUtils.randomShardId;

public class BlobReferenceTests extends ESTestCase {
    public void testNotifiesShardWhenLastReaderReleasesBlob() {
        var generation = new PrimaryTermAndGeneration(1, 1);
        var released = new AtomicReference<BlobReference>();
        var reference = new BlobReference(
            randomShardId(),
            new BccBlob(generation),
            Set.of(),
            Set.of(),
            Set.of(generation),
            Set.of(),
            Set.of("search-node"),
            blobReference -> assertNull(released.getAndSet(blobReference))
        );

        reference.removeLocalCommitRef(generation);
        reference.removeSearchNodes(Set.of("search-node"), generation.generation() + 1, Set.of());
        assertNull(released.get());

        reference.closedLocalReaders();
        assertSame(reference, released.get());
        reference.closedLocalReaders();
    }
}
