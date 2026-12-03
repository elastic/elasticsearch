/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.gradle.internal.ci;

import org.gradle.api.invocation.Gradle;
import org.gradle.api.provider.ListProperty;
import org.gradle.api.services.BuildService;
import org.gradle.api.services.BuildServiceParameters;
import org.gradle.api.services.BuildServiceRegistration;

import java.util.List;

/**
 * Holds the suites of CI part tasks declared in the {@code ciParts} block of {@code settings.gradle}. Registered once per
 * build by {@link CiPartsSettingsPlugin}, so every project reads the same declarations from a build-wide service rather
 * than from the settings or from another project, as Isolated Projects and the configuration cache require.
 */
public abstract class CiPartSuitesService implements BuildService<CiPartSuitesService.Params> {

    public static final String NAME = "ciPartSuites";

    public interface Params extends BuildServiceParameters {
        ListProperty<CiPartSuite> getSuites();
    }

    public List<CiPartSuite> suites() {
        return getParameters().getSuites().get();
    }

    /** Registers the service with {@code suites}; the first registration of a build wins. */
    static void register(Gradle gradle, List<CiPartSuite> suites) {
        gradle.getSharedServices().registerIfAbsent(NAME, CiPartSuitesService.class, spec -> spec.getParameters().getSuites().set(suites));
    }

    /** The declared suites, or none in a build that does not apply {@link CiPartsSettingsPlugin} (like plugin tests). */
    static List<CiPartSuite> suitesOf(Gradle gradle) {
        BuildServiceRegistration<?, ?> registration = gradle.getSharedServices().getRegistrations().findByName(NAME);
        return registration == null ? List.of() : ((CiPartSuitesService) registration.getService().get()).suites();
    }
}
