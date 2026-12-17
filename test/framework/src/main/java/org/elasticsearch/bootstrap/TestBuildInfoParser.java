/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.bootstrap;

import org.elasticsearch.core.SuppressForbidden;
import org.elasticsearch.xcontent.ObjectParser;
import org.elasticsearch.xcontent.ParseField;
import org.elasticsearch.xcontent.XContentFactory;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentParserConfiguration;
import org.elasticsearch.xcontent.XContentType;

import java.io.IOException;
import java.io.InputStream;
import java.lang.module.FindException;
import java.lang.module.ModuleFinder;
import java.lang.module.ModuleReader;
import java.lang.module.ModuleReference;
import java.net.URL;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;

public class TestBuildInfoParser {

    private static final String PLUGIN_TEST_BUILD_INFO_RESOURCES = "META-INF/plugin-test-build-info.json";
    private static final String SERVER_TEST_BUILD_INFO_RESOURCE = "META-INF/server-test-build-info.json";

    private static final ObjectParser<Builder, Void> PARSER = new ObjectParser<>("test_build_info", Builder::new);
    private static final ObjectParser<Location, Void> LOCATION_PARSER = new ObjectParser<>("location", Location::new);
    static {
        LOCATION_PARSER.declareString(Location::representativeClass, new ParseField("representative_class"));
        LOCATION_PARSER.declareString(Location::module, new ParseField("module"));

        PARSER.declareString(Builder::component, new ParseField("component"));
        PARSER.declareObjectArray(Builder::locations, LOCATION_PARSER, new ParseField("locations"));
    }

    private static class Location {
        private String representativeClass;
        private String module;

        public void module(final String module) {
            this.module = module;
        }

        public void representativeClass(final String representativeClass) {
            this.representativeClass = representativeClass;
        }
    }

    private static final class Builder {
        private String component;
        private List<Location> locations;

        public void component(final String component) {
            this.component = component;
        }

        public void locations(final List<Location> locations) {
            this.locations = locations;
        }

        TestBuildInfo build() {
            return new TestBuildInfo(
                component,
                locations.stream().map(l -> new TestBuildInfoLocation(l.representativeClass, l.module)).toList()
            );
        }
    }

    static TestBuildInfo fromXContent(final XContentParser parser) throws IOException {
        return PARSER.parse(parser, null).build();
    }

    public static List<TestBuildInfo> parseAllPluginTestBuildInfo() throws IOException {
        var xContent = XContentFactory.xContent(XContentType.JSON);
        List<TestBuildInfo> pluginsTestBuildInfos = new ArrayList<>();
        var resources = TestBuildInfoParser.class.getClassLoader().getResources(PLUGIN_TEST_BUILD_INFO_RESOURCES);
        while (resources.hasMoreElements()) {
            try (
                var stream = getStream(resources.nextElement());
                var parser = xContent.createParser(XContentParserConfiguration.EMPTY, stream)
            ) {
                pluginsTestBuildInfos.add(fromXContent(parser));
            }
        }
        return pluginsTestBuildInfos;
    }

    public static TestBuildInfo parseServerTestBuildInfo() throws IOException {
        var xContent = XContentFactory.xContent(XContentType.JSON);
        var resource = TestBuildInfoParser.class.getClassLoader().getResource(SERVER_TEST_BUILD_INFO_RESOURCE);
        // No test-build-info for server: this might be a non-gradle build. Proceed without TestBuildInfo
        if (resource == null) {
            return null;
        }
        try (var stream = getStream(resource); var parser = xContent.createParser(XContentParserConfiguration.EMPTY, stream)) {
            return fromXContent(parser);
        }
    }

    /**
     * Returns a copy of {@code serverBuildInfo} that additionally has a location for each of the given {@code moduleNames} whose jar is
     * on the test classpath but is not a server dependency, so not already part of {@code serverBuildInfo}.
     * <p>
     * Libs (unlike server and plugins) do not generate test build info. Their dependencies therefore cannot be attributed to any
     * component and are denied entitlements granted to them by a lib's {@code META-INF/test-server-entitlement-policy.yaml}.
     * Attributing these jars to the server component makes such per-lib grants effective.
     */
    public static TestBuildInfo withClasspathModules(TestBuildInfo serverBuildInfo, Set<String> moduleNames, Collection<Path> classpath)
        throws IOException {
        if (serverBuildInfo == null || moduleNames.isEmpty()) {
            return serverBuildInfo;
        }
        Set<String> missing = new HashSet<>(moduleNames);
        serverBuildInfo.locations().forEach(location -> missing.remove(location.module()));
        if (missing.isEmpty()) {
            return serverBuildInfo;
        }
        List<TestBuildInfoLocation> locations = new ArrayList<>(serverBuildInfo.locations());
        for (Path entry : classpath) {
            if (missing.isEmpty()) {
                break;
            }
            if (Files.isRegularFile(entry) == false || entry.toString().endsWith(".jar") == false) {
                continue;
            }
            Set<ModuleReference> modules;
            try {
                // Each jar is inspected on its own: a ModuleFinder over the whole classpath fails on any jar it cannot make a module of
                modules = ModuleFinder.of(entry).findAll();
            } catch (FindException e) {
                continue;
            }
            for (ModuleReference module : modules) {
                String moduleName = module.descriptor().name();
                if (missing.contains(moduleName)) {
                    representativeClass(module).ifPresent(className -> {
                        locations.add(new TestBuildInfoLocation(className, moduleName));
                        missing.remove(moduleName);
                    });
                }
            }
        }
        return new TestBuildInfo(serverBuildInfo.component(), locations);
    }

    private static Optional<String> representativeClass(ModuleReference module) throws IOException {
        try (ModuleReader reader = module.open(); var entries = reader.list()) {
            return entries.filter(name -> name.endsWith(".class"))
                .filter(name -> name.equals("module-info.class") == false && name.startsWith("META-INF/") == false)
                .findFirst();
        }
    }

    @SuppressForbidden(reason = "URLs from class loader")
    private static InputStream getStream(URL resource) throws IOException {
        return resource.openStream();
    }
}
