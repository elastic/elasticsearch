/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.gradle.internal;

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.File;
import java.io.IOException;
import java.util.List;

import static org.junit.Assert.assertEquals;

public class BaseInternalPluginBuildPluginTests {

    @Rule
    public TemporaryFolder tmp = new TemporaryFolder();

    @Test
    public void noQaDirectoryYieldsNoPaths() throws IOException {
        File plugin = tmp.newFolder("foo");
        assertEquals(List.of(), BaseInternalPluginBuildPlugin.qaProjectPaths(":x-pack:plugin:foo", plugin));
    }

    @Test
    public void qaWithoutBuildFileYieldsNoPaths() throws IOException {
        File plugin = tmp.newFolder("foo");
        new File(plugin, "qa/a").mkdirs();
        project(plugin, "qa/a");
        assertEquals(List.of(), BaseInternalPluginBuildPlugin.qaProjectPaths(":x-pack:plugin:foo", plugin));
    }

    @Test
    public void nestedQaProjectsAreDiscoveredAndNestedBuildsExcluded() throws IOException {
        File plugin = tmp.newFolder("foo");
        project(plugin, "qa");
        project(plugin, "qa/a");
        project(plugin, "qa/b");
        project(plugin, "qa/b/nested");
        project(plugin, "qa/included-build");
        new File(plugin, "qa/included-build/settings.gradle").createNewFile();
        new File(plugin, "qa/no-build").mkdirs();
        assertEquals(
            List.of(":x-pack:plugin:foo:qa:a", ":x-pack:plugin:foo:qa:b", ":x-pack:plugin:foo:qa:b:nested"),
            BaseInternalPluginBuildPlugin.qaProjectPaths(":x-pack:plugin:foo", plugin)
        );
    }

    private static void project(File root, String relative) throws IOException {
        File dir = new File(root, relative);
        dir.mkdirs();
        new File(dir, "build.gradle").createNewFile();
    }
}
