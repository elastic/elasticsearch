/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.gradle.internal.test

import groovy.io.FileType

/**
 * The sources of the {@code :test:vintage-randomized-runner} module, containing the {@code ESRandomizedRunner} et al.
 * They cannot be a dependency of this build, see the integTest task definition in build.gradle.
 */
class RandomizedRunnerSources {

    /** The text of the sources, by their path below a source directory. */
    static Map<String, String> sources() {
        File sourceRoot = new File(System.getProperty("es.randomized.runner.sources"))
        Map<String, String> sources = [:]
        sourceRoot.eachFileRecurse(FileType.FILES) { File source ->
            if (source.name.endsWith(".java")) {
                sources[sourceRoot.toPath().relativize(source.toPath()).toString()] = source.text
            }
        }
        sources
    }
}
