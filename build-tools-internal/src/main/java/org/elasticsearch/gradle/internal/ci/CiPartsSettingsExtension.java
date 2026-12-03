/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.gradle.internal.ci;

import org.gradle.api.Action;
import org.gradle.api.NamedDomainObjectContainer;
import org.gradle.api.model.ObjectFactory;

import javax.inject.Inject;

/**
 * The {@code ciParts} block of {@code settings.gradle}, which declares the suites of CI part tasks (see
 * {@link CiPartsSettingsPlugin}).
 */
public abstract class CiPartsSettingsExtension {

    private final NamedDomainObjectContainer<CiPartSuiteSpec> suites;

    @Inject
    public CiPartsSettingsExtension(ObjectFactory objects) {
        this.suites = objects.domainObjectContainer(CiPartSuiteSpec.class);
    }

    public NamedDomainObjectContainer<CiPartSuiteSpec> getSuites() {
        return suites;
    }

    public void suites(Action<? super NamedDomainObjectContainer<CiPartSuiteSpec>> action) {
        action.execute(suites);
    }
}
