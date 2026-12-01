/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.codec.vectors.diskbbq.next;

import org.elasticsearch.index.codec.vectors.ash.AshProjectionMatrix;
import org.elasticsearch.index.codec.vectors.diskbbq.IvfSegmentConfig;
import org.elasticsearch.test.ESTestCase;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.UUID;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.Matchers.sameInstance;

/**
 * Unit tests for the merge-time projection-matrix selection rules ({@link ESNextDiskASHVectorsWriter#inheritable},
 * {@link ESNextDiskASHVectorsWriter#selectShareableCandidate} and
 * {@link ESNextDiskASHVectorsWriter#selectInheritanceCandidate}). They decide which input segment's matrix is reused
 * as-is, or else inherited (warm-started), in the merged segment.
 */
public class ESNextDiskASHVectorsWriterTests extends ESTestCase {

    /** An input segment of {@code size} vectors whose matrix has the given header. */
    private static ESNextDiskASHVectorsWriter.InheritanceCandidate candidate(AshProjectionMatrix.Header header, int size) {
        // the selection only uses the header and the size
        return new ESNextDiskASHVectorsWriter.InheritanceCandidate(header, size, null, null);
    }

    private static AshProjectionMatrix.Header learnedHeader(int originalDim, int nDims, int trainingSampleSize) {
        return new AshProjectionMatrix.Header(originalDim, nDims, AshProjectionMatrix.Kind.LEARNED, UUID.randomUUID(), trainingSampleSize);
    }

    /** A training sample a learned matrix can have: at least twice as many vectors as projected dimensions. */
    private static int learnedSample(int nDims) {
        return randomIntBetween(2 * nDims, 1000);
    }

    private static AshProjectionMatrix.Header seededHeader(int originalDim, int nDims) {
        return new AshProjectionMatrix.Header(originalDim, nDims, AshProjectionMatrix.Kind.SEEDED, UUID.randomUUID(), 0);
    }

    public void testInheritableOnlyForLearnedMatricesOfTheExpectedShape() {
        assertThat(ESNextDiskASHVectorsWriter.inheritable(learnedHeader(4, 2, learnedSample(2)), 4, 2), is(true));
        // a seeded matrix is a random rotation, which a merge should not carry into the merged segment
        assertThat(ESNextDiskASHVectorsWriter.inheritable(seededHeader(4, 2), 4, 2), is(false));
        assertThat("dimension mismatch", ESNextDiskASHVectorsWriter.inheritable(learnedHeader(8, 2, learnedSample(2)), 4, 2), is(false));
        assertThat(
            "projected dimension mismatch",
            ESNextDiskASHVectorsWriter.inheritable(learnedHeader(4, 3, learnedSample(3)), 4, 2),
            is(false)
        );
    }

    public void testReturnsNullWhenNoCandidates() {
        assertThat(ESNextDiskASHVectorsWriter.selectInheritanceCandidate(List.of()), nullValue());
    }

    public void testPrefersLargestLearnedSegment() {
        var small = candidate(learnedHeader(4, 2, learnedSample(2)), 10);
        var large = candidate(learnedHeader(4, 2, learnedSample(2)), 100);
        var candidates = new ArrayList<>(List.of(small, large));
        Collections.shuffle(candidates, random());
        assertThat(ESNextDiskASHVectorsWriter.selectInheritanceCandidate(candidates), sameInstance(large));
    }

    public void testInheritsProjectionOnlyWhenThereIsSomethingToInherit() {
        // without reduction and without Procrustes iterations the projection is the same seeded rotation everywhere
        int dims = randomIntBetween(2, 4096);
        var fullRotation = IvfSegmentConfig.AshConfig.of(2, 4, 1.0f, Integer.MAX_VALUE);
        assertThat(ESNextDiskASHVectorsWriter.inheritsProjection(fullRotation, dims), is(false));

        // Procrustes iterations refine even a full rotation
        var refinedRotation = new IvfSegmentConfig.AshConfig(1.0f, Integer.MAX_VALUE, 2, 4, 2, 10);
        assertThat(ESNextDiskASHVectorsWriter.inheritsProjection(refinedRotation, dims), is(true));

        // a reduced projection is learned from the data
        var halfProjection = IvfSegmentConfig.AshConfig.of(2, 4, 0.5f, Integer.MAX_VALUE);
        assertThat(ESNextDiskASHVectorsWriter.inheritsProjection(halfProjection, dims), is(true));
    }

    private static ESNextDiskASHVectorsWriter.InheritanceCandidate selectShareable(
        int requiredSampleSize,
        List<ESNextDiskASHVectorsWriter.InheritanceCandidate> candidates
    ) {
        return ESNextDiskASHVectorsWriter.selectShareableCandidate(requiredSampleSize, candidates);
    }

    public void testShareableSelectionReturnsNullWhenNoCandidates() {
        assertThat(selectShareable(100, List.of()), nullValue());
    }

    public void testShareableSelectionPrefersMatrixUsedByMostVectors() {
        int required = randomIntBetween(1, 100);
        var small = candidate(learnedHeader(4, 2, required), 10);
        var large = candidate(learnedHeader(4, 2, required + randomIntBetween(0, 100)), 100);
        var candidates = new ArrayList<>(List.of(small, large));
        Collections.shuffle(candidates, random());
        assertThat(selectShareable(required, candidates), sameInstance(large));
    }

    public void testShareableSelectionSumsVectorsOfSegmentsSharingAMatrix() {
        AshProjectionMatrix.Header shared = learnedHeader(4, 2, 100);
        var largest = candidate(learnedHeader(4, 2, 100), 100);
        // two segments sharing W hold more vectors together than the single largest segment
        var candidates = new ArrayList<>(List.of(candidate(shared, 60), candidate(shared, 60), largest));
        Collections.shuffle(candidates, random());
        assertThat(selectShareable(100, candidates).header().id(), equalTo(shared.id()));
    }

    public void testShareableSelectionBreaksTiesByCandidateOrder() {
        var first = candidate(learnedHeader(4, 2, 100), 50);
        var second = candidate(learnedHeader(4, 2, 100), 50);
        assertThat(selectShareable(100, List.of(first, second)), sameInstance(first));
        assertThat(selectShareable(100, List.of(second, first)), sameInstance(second));
    }

    public void testShareableSelectionSkipsPartialSamples() {
        var ineligible = List.of(candidate(learnedHeader(4, 2, 99), 10), candidate(learnedHeader(4, 2, randomIntBetween(4, 99)), 10));
        assertThat(selectShareable(100, ineligible), nullValue());

        // more vectors than all the ineligible inputs together
        var eligible = candidate(learnedHeader(4, 2, 100), 21);
        var candidates = new ArrayList<>(ineligible);
        candidates.add(eligible);
        Collections.shuffle(candidates, random());
        assertThat(selectShareable(100, candidates), sameInstance(eligible));
    }
}
