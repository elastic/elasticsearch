/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.gradle.internal.ci;

import org.junit.Test;

import java.util.Map;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.equalTo;

public class CiPartAssignmentTests {

    private final CiPartAssignment assignment = new CiPartAssignment(4, Map.of(":server", 3, ":x", 1));

    @Test
    public void testListedProjectsWin() {
        assertThat(assignment.homePart(":server"), equalTo(3));
        assertThat(assignment.homePart(":x"), equalTo(1));
        assertThat(assignment.places(":server"), equalTo(true));
    }

    @Test
    public void testUnknownProjectsFallBackToTheHash() {
        assertThat(assignment.places(":new"), equalTo(false));
        assertThat(assignment.homePart(":new"), equalTo(1 + CiShards.bucket(":new", 4)));
    }

    @Test
    public void testRoundTripsThroughJson() {
        String json = assignment.toJson();
        assertThat(json.contains(CiPartAssignment.COMMENT), equalTo(true));
        assertThat(CiPartAssignment.parse(json), equalTo(assignment));
    }

    @Test(expected = IllegalArgumentException.class)
    public void testRejectsPartsOutOfRange() {
        new CiPartAssignment(2, Map.of(":server", 3));
    }

    @Test(expected = IllegalArgumentException.class)
    public void testRejectsNonPositivePartCount() {
        new CiPartAssignment(0, Map.of());
    }
}
