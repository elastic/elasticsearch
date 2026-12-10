/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.gradle.internal.ci;

import java.io.Serializable;
import java.util.regex.Pattern;

/**
 * One suite of CI part tasks, as declared in the {@code ciParts} block of {@code settings.gradle} (see
 * {@link CiPartsSettingsPlugin}): {@code <partTaskPrefix>N} runs the share of {@code rootTask} that the suite's assignment
 * gives part N. Plain immutable data, kept in {@link CiPartSuitesService} as a build service parameter, so that every project
 * reads the declared suites without reading the settings or another project.
 *
 * @param name             the name of the suite in the {@code ciParts} block
 * @param partTaskPrefix   the part tasks are named {@code <partTaskPrefix>1..N}
 * @param rootTask         the task the home part of a project runs, or null for a suite whose assignment lists its projects
 *                         and their tasks (see {@link CiPartAssignment#roots()})
 * @param directory        directory of {@code config.json}, {@code durations.json} and {@code assignment.json}, relative to
 *                         the root of the build
 * @param assembles        whether the home part also runs {@code assemble} when {@link CiPartsExtension#getIncludeAssemble()}
 *                         asks for it (in release builds)
 * @param generateTaskName the root project task that regenerates the assignment
 */
public record CiPartSuite(String name, String partTaskPrefix, String rootTask, String directory, boolean assembles, String generateTaskName)
    implements
        Serializable {

    public String configFile() {
        return directory + "/config.json";
    }

    public String durationsFile() {
        return directory + "/durations.json";
    }

    public String assignmentFile() {
        return directory + "/assignment.json";
    }

    /** Matches a requested part task, e.g. {@code checkPart3} or {@code :server:checkPart3}; group 1 is the part. */
    Pattern partTaskPattern() {
        return Pattern.compile("(?:^|:)" + partTaskPrefix + "(\\d+)$");
    }
}
