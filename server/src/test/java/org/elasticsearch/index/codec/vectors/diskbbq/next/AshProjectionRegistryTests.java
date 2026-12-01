/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.codec.vectors.diskbbq.next;

import org.apache.lucene.store.ByteBuffersDirectory;
import org.elasticsearch.index.codec.vectors.ash.AshProjectionMatrix;
import org.elasticsearch.test.ESTestCase;

import java.io.IOException;
import java.util.UUID;

import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.Matchers.sameInstance;

/**
 * Unit tests for the rules that decide a shard's shared projection matrix, see {@link AshProjectionRegistry}. Seeding from
 * the readers of a shard's segments is tested end to end, in {@link ESNextDiskASHVectorsFormatTests}.
 */
public class AshProjectionRegistryTests extends ESTestCase {

    private static final int DIMS = 8;
    private static final int N_DIMS = 4;
    private static final int FULL_SAMPLE = 100;

    /** A registry of its own: the directory is not a shard's, see {@link AshProjectionRegistry#of}. */
    private static AshProjectionRegistry registry() {
        return AshProjectionRegistry.of(new ByteBuffersDirectory());
    }

    private static AshProjectionMatrix learned(int nDims, int trainingSampleSize) {
        return AshProjectionMatrix.of(new float[DIMS * nDims], DIMS, nDims, UUID.randomUUID(), trainingSampleSize, 0.5f);
    }

    private static AshProjectionMatrix shared(AshProjectionRegistry registry) throws IOException {
        return registry.shared("f", DIMS, N_DIMS, FULL_SAMPLE);
    }

    public void testNoSharedProjectionUntilOneIsOffered() throws IOException {
        assertThat(shared(registry()), nullValue());
    }

    public void testSharesOnlyProjectionLearnedFromFullSample() throws IOException {
        AshProjectionRegistry registry = registry();
        registry.offer("f", learned(N_DIMS, FULL_SAMPLE - 1), FULL_SAMPLE);
        registry.offer("f", AshProjectionMatrix.seeded(DIMS, N_DIMS, randomLong(), null), FULL_SAMPLE);
        assertThat(shared(registry), nullValue());

        AshProjectionMatrix full = learned(N_DIMS, randomIntBetween(FULL_SAMPLE, 2 * FULL_SAMPLE));
        registry.offer("f", full, FULL_SAMPLE);
        assertThat(shared(registry), sameInstance(full));
        assertThat("per field", registry.shared("g", DIMS, N_DIMS, FULL_SAMPLE), nullValue());
    }

    public void testKeepsTheFirstSharedProjection() throws IOException {
        AshProjectionRegistry registry = registry();
        AshProjectionMatrix first = learned(N_DIMS, FULL_SAMPLE);
        registry.offer("f", first, FULL_SAMPLE);
        registry.offer("f", learned(N_DIMS, FULL_SAMPLE), FULL_SAMPLE);
        assertThat(shared(registry), sameInstance(first));
    }

    public void testProjectionOfTheConfiguredShapeReplacesAnotherShape() throws IOException {
        AshProjectionRegistry registry = registry();
        AshProjectionMatrix otherShape = learned(N_DIMS + 1, FULL_SAMPLE);
        registry.offer("f", otherShape, FULL_SAMPLE);
        assertThat("not of the shape asked for", shared(registry), nullValue());
        assertThat(registry.shared("f", DIMS, N_DIMS + 1, FULL_SAMPLE), sameInstance(otherShape));

        AshProjectionMatrix configured = learned(N_DIMS, FULL_SAMPLE);
        registry.offer("f", configured, FULL_SAMPLE);
        assertThat(shared(registry), sameInstance(configured));
    }

    public void testReplaceSharedProjectionThatDoesNotFit() throws IOException {
        AshProjectionRegistry registry = registry();
        AshProjectionMatrix stale = learned(N_DIMS, FULL_SAMPLE);
        registry.offer("f", stale, FULL_SAMPLE);
        AshProjectionMatrix replacement = learned(N_DIMS, randomIntBetween(FULL_SAMPLE, 2 * FULL_SAMPLE));
        registry.replace("f", stale, replacement, FULL_SAMPLE);
        assertThat(shared(registry), sameInstance(replacement));
    }

    public void testReplacementWithoutFullSampleKeepsSharedProjection() throws IOException {
        AshProjectionRegistry registry = registry();
        AshProjectionMatrix stale = learned(N_DIMS, FULL_SAMPLE);
        registry.offer("f", stale, FULL_SAMPLE);
        registry.replace("f", stale, learned(N_DIMS, FULL_SAMPLE - 1), FULL_SAMPLE);
        assertThat(shared(registry), sameInstance(stale));

        // until a replacement learned from a full sample
        AshProjectionMatrix full = learned(N_DIMS, FULL_SAMPLE);
        registry.replace("f", stale, full, FULL_SAMPLE);
        assertThat(shared(registry), sameInstance(full));
    }

    public void testReplacingAnotherProjectionOffersTheReplacement() throws IOException {
        AshProjectionRegistry registry = registry();
        // an input segment's matrix, not the shared one, did not fit: the merge's own matrix is offered
        AshProjectionMatrix replacement = learned(N_DIMS, FULL_SAMPLE);
        registry.replace("f", learned(N_DIMS, FULL_SAMPLE), replacement, FULL_SAMPLE);
        assertThat(shared(registry), sameInstance(replacement));

        // and does not replace the shared one, which is not the one that did not fit
        registry.replace("f", learned(N_DIMS, FULL_SAMPLE), learned(N_DIMS, FULL_SAMPLE), FULL_SAMPLE);
        registry.replace("f", learned(N_DIMS, FULL_SAMPLE), learned(N_DIMS, FULL_SAMPLE - 1), FULL_SAMPLE);
        assertThat(shared(registry), sameInstance(replacement));
    }

    public void testRamBytesUsedCountsSharedProjection() {
        AshProjectionRegistry registry = registry();
        long empty = registry.ramBytesUsed();
        AshProjectionMatrix matrix = learned(N_DIMS, FULL_SAMPLE);
        registry.offer("f", matrix, FULL_SAMPLE);
        long withMatrix = registry.ramBytesUsed();
        assertThat(withMatrix - empty, greaterThanOrEqualTo(matrix.ramBytesUsed()));
    }
}
