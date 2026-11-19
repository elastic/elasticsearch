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
 * Unit tests for the merge-time projection-matrix selection rules
 * ({@link ESNextDiskASHVectorsWriter#selectShareableCandidate} and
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

    /** The id of the projection matrix the selection inherits, or {@code null} if none. */
    private static UUID selected(
        int expectedDim,
        int expectedProjectedDims,
        List<ESNextDiskASHVectorsWriter.InheritanceCandidate> candidates
    ) {
        var selected = ESNextDiskASHVectorsWriter.selectInheritanceCandidate(expectedDim, expectedProjectedDims, candidates);
        return selected == null ? null : selected.header().id();
    }

    public void testReturnsNullWhenNoCandidates() {
        assertThat(selected(4, 2, List.of()), nullValue());
    }

    public void testPrefersLargestLearnedSegment() {
        AshProjectionMatrix.Header small = learnedHeader(4, 2, learnedSample(2));
        AshProjectionMatrix.Header large = learnedHeader(4, 2, learnedSample(2));
        var candidates = List.of(candidate(small, 10), candidate(large, 100));
        assertThat(selected(4, 2, candidates), equalTo(large.id()));
    }

    public void testSkipsSeededProjections() {
        AshProjectionMatrix.Header largeSeeded = seededHeader(4, 2);
        AshProjectionMatrix.Header smallLearned = learnedHeader(4, 2, learnedSample(2));
        var candidates = List.of(
            // The seeded one is bigger but must be skipped so a random projection is not inherited.
            candidate(largeSeeded, 1000),
            candidate(smallLearned, 10)
        );
        assertThat(selected(4, 2, candidates), equalTo(smallLearned.id()));
    }

    public void testReturnsNullWhenAllSeeded() {
        var candidates = List.of(candidate(seededHeader(4, 2), 10), candidate(seededHeader(4, 2), 20));
        assertThat(selected(4, 2, candidates), nullValue());
    }

    public void testSkipsDimensionMismatch() {
        AshProjectionMatrix.Header wrongDim = learnedHeader(8, 2, learnedSample(2));
        AshProjectionMatrix.Header rightDim = learnedHeader(4, 2, learnedSample(2));
        var candidates = List.of(candidate(wrongDim, 1000), candidate(rightDim, 10));
        assertThat(selected(4, 2, candidates), equalTo(rightDim.id()));
    }

    public void testSkipsProjectedDimensionMismatch() {
        AshProjectionMatrix.Header wrongProjectedDims = learnedHeader(4, 3, learnedSample(3));
        AshProjectionMatrix.Header rightProjectedDims = learnedHeader(4, 2, learnedSample(2));
        var candidates = List.of(candidate(wrongProjectedDims, 1000), candidate(rightProjectedDims, 10));
        assertThat(selected(4, 2, candidates), equalTo(rightProjectedDims.id()));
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

    public void testReturnsNullWhenAllDimensionMismatch() {
        var candidates = List.of(candidate(learnedHeader(8, 2, learnedSample(2)), 10));
        assertThat(selected(4, 2, candidates), nullValue());
    }

    private static ESNextDiskASHVectorsWriter.InheritanceCandidate selectShareable(
        int requiredSampleSize,
        List<ESNextDiskASHVectorsWriter.InheritanceCandidate> candidates
    ) {
        return ESNextDiskASHVectorsWriter.selectShareableCandidate(4, 2, requiredSampleSize, candidates);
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

    public void testShareableSelectionSkipsPartialSamplesSeededAndMismatchedShapes() {
        var ineligible = List.of(
            candidate(learnedHeader(4, 2, 99), 10),
            candidate(seededHeader(4, 2), 10),
            candidate(learnedHeader(8, 2, 100), 10),
            candidate(learnedHeader(4, 3, 100), 10)
        );
        assertThat(selectShareable(100, ineligible), nullValue());

        // more vectors than all the ineligible inputs together
        var eligible = candidate(learnedHeader(4, 2, 100), 41);
        var candidates = new ArrayList<>(ineligible);
        candidates.add(eligible);
        Collections.shuffle(candidates, random());
        assertThat(selectShareable(100, candidates), sameInstance(eligible));
    }
}
