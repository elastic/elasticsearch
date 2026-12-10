/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.gradle.internal.ci;

import org.gradle.api.InvalidUserDataException;
import org.gradle.api.Named;
import org.gradle.api.provider.Property;

import java.util.Locale;

/**
 * A suite of CI part tasks as declared in the {@code ciParts { suites { ... } } } block of {@code settings.gradle}. The
 * declaration is the only place a suite is defined in Gradle: its part tasks in every project and its generate task in the
 * root project are derived from it (see {@link CiPartsSettingsPlugin}).
 */
public abstract class CiPartSuiteSpec implements Named {

    /** Part tasks are named {@code <partTaskPrefix>1..N}; required. */
    public abstract Property<String> getPartTaskPrefix();

    /**
     * The task a project's home part runs. Without one, the suite's assignment lists the projects in it and the tasks each
     * one's home part runs (see {@link CiPartAssignment#roots()}).
     */
    public abstract Property<String> getRootTask();

    /** Directory of the suite's {@code config.json}, {@code durations.json} and {@code assignment.json}, relative to the build root; required. */
    public abstract Property<String> getDirectory();

    /** Whether a project's home part also runs {@code assemble} in release builds; false unless set. */
    public abstract Property<Boolean> getAssembles();

    /**
     * Whether the suite has a set of part tasks per BWC version, {@code v<version>#<partTaskPrefix>N}, that split
     * {@code v<version>#<rootTask>}; false unless set.
     */
    public abstract Property<Boolean> getVersioned();

    /**
     * Name of the root project task that regenerates the assignment; {@code generate<Name>PartAssignment} unless set, e.g.
     * {@code generateBcUpgradeTestPartAssignment} for a suite named {@code bcUpgradeTest}.
     */
    public abstract Property<String> getGenerateTaskName();

    CiPartSuite toSuite() {
        String name = getName();
        return new CiPartSuite(
            name,
            required(getPartTaskPrefix(), "partTaskPrefix"),
            getRootTask().getOrNull(),
            required(getDirectory(), "directory"),
            getAssembles().getOrElse(false),
            getVersioned().getOrElse(false),
            getGenerateTaskName().getOrElse(
                "generate" + name.substring(0, 1).toUpperCase(Locale.ROOT) + name.substring(1) + "PartAssignment"
            )
        );
    }

    private String required(Property<String> property, String propertyName) {
        if (property.isPresent() == false) {
            throw new InvalidUserDataException("CI part suite [" + getName() + "] in settings.gradle needs a [" + propertyName + "]");
        }
        return property.get();
    }
}
