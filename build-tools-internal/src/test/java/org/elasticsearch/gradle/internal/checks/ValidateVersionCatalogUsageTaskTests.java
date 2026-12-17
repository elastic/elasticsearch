/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.gradle.internal.checks;

import org.junit.Test;

import java.util.List;
import java.util.Set;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

public class ValidateVersionCatalogUsageTaskTests {

    private static final List<String> CATALOG = List.of(
        "[versions]",
        "other = \"1.0\"",
        "[libraries]",
        "# a comment \"ignored.group:artifact\"",
        "netty-buffer = { module = \"io.netty:netty-buffer\", version.ref = \"netty\" }",
        "short = \"org.short:artifact:1.0\"",
        "split = { group = \"org.split\", name = \"artifact\", version = \"1\" }",
        "[bundles]",
        "b = [\"not.a:library\"]"
    );

    @Test
    public void testCatalogGroups() {
        assertEquals(Set.of("io.netty", "org.short", "org.split"), ValidateVersionCatalogUsageTask.catalogGroups(CATALOG));
    }

    @Test
    public void testFlagsVersionedCoordinatesOnManagedGroups() {
        Set<String> groups = Set.of("io.netty");
        List<String> lines = List.of(
            "dependencies {",
            "  api libs.netty.buffer",
            "  api \"io.netty:netty-codec:4.1.1.Final\"",
            "  api 'io.netty:netty-common:${versions.netty}'",
            "  api \"io.netty:netty-handler\"",
            "  api \"io.grpc:grpc-netty:1.0\"",
            "  // api \"io.netty:netty-resolver:4.1.1.Final\"",
            "  exclude group: \"io.netty\", module: \"netty-all\"",
            "}"
        );

        List<String> violations = ValidateVersionCatalogUsageTask.findViolations("x/build.gradle", lines, groups);

        assertEquals(2, violations.size());
        assertTrue(violations.get(0).startsWith("x/build.gradle:3:"));
        assertTrue(violations.get(1).startsWith("x/build.gradle:4:"));
    }
}
