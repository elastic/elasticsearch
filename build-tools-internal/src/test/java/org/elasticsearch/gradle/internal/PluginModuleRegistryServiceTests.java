/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.gradle.internal;

import org.gradle.api.GradleException;
import org.gradle.api.Project;
import org.gradle.api.provider.ListProperty;
import org.gradle.api.provider.Property;
import org.gradle.testfixtures.ProjectBuilder;
import org.junit.Before;
import org.junit.Test;

import java.util.List;
import java.util.Optional;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

public class PluginModuleRegistryServiceTests {

    private Project project;
    private PluginModuleRegistryService service;

    @Before
    public void setUp() {
        project = ProjectBuilder.builder().build();
        service = project.getGradle()
            .getSharedServices()
            .registerIfAbsent(PluginModuleRegistryService.NAME, PluginModuleRegistryService.class, spec -> {})
            .get();
    }

    @Test
    public void testValuesSetAfterRegistrationAreResolvedAtLookup() {
        Property<String> name = project.getObjects().property(String.class).convention("default-name");
        ListProperty<String> extended = project.getObjects().listProperty(String.class);

        service.registerModule(":modules:a", name, extended, true);
        assertEquals(Optional.of(":modules:a"), service.modulePath("default-name"));
        assertEquals(List.of(), service.extendedPlugins(":modules:a"));

        name.set("renamed");
        extended.add("x-pack-core");

        assertEquals(Optional.empty(), service.modulePath("default-name"));
        assertEquals(Optional.of(":modules:a"), service.modulePath("renamed"));
        assertEquals(List.of("x-pack-core"), service.extendedPlugins(":modules:a"));
    }

    @Test
    public void testNonModulePluginsAreNotResolvableByNameButExposeExtendedPlugins() {
        service.registerModule(":plugins:p", property("p"), listProperty("lang-painless"), false);

        assertEquals(Optional.empty(), service.modulePath("p"));
        assertTrue(service.isRegistered(":plugins:p"));
        assertEquals(List.of("lang-painless"), service.extendedPlugins(":plugins:p"));
    }

    @Test
    public void testUnregisteredProject() {
        assertFalse(service.isRegistered(":nope"));
        assertEquals(List.of(), service.extendedPlugins(":nope"));
    }

    @Test
    public void testDuplicateModuleNamesAreAmbiguous() {
        service.registerModule(":modules:a", property("dup"), listProperty(), true);
        service.registerModule(":modules:b", property("dup"), listProperty(), true);

        GradleException e = assertThrows(GradleException.class, () -> service.modulePath("dup"));
        assertTrue(e.getMessage(), e.getMessage().contains("[:modules:a, :modules:b]"));
    }

    private Property<String> property(String value) {
        return project.getObjects().property(String.class).value(value);
    }

    private ListProperty<String> listProperty(String... values) {
        return project.getObjects().listProperty(String.class).value(List.of(values));
    }
}
