/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stack;

import org.elasticsearch.cluster.metadata.ComponentTemplate;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.compress.CompressedXContent;
import org.elasticsearch.common.logging.activity.ActivityLogProducer.Namespace;
import org.elasticsearch.common.logging.activity.QueryLogging;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.features.FeatureService;
import org.elasticsearch.test.ClusterServiceUtils;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.client.NoOpClient;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xcontent.NamedXContentRegistry;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentParserConfiguration;
import org.elasticsearch.xcontent.XContentType;
import org.junit.After;

import java.io.IOException;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.hamcrest.Matchers.anEmptyMap;
import static org.hamcrest.Matchers.not;

public class QueryLoggingTemplateRegistryTests extends ESTestCase {

    private ThreadPool threadPool;

    @After
    public void stopPool() throws Exception {
        if (threadPool != null) {
            threadPool.shutdownNow();
            threadPool = null;
        }
    }

    public void testDisabledDoesNotAddTemplates() {
        threadPool = new TestThreadPool(getClass().getName());
        ClusterService clusterService = ClusterServiceUtils.createClusterService(threadPool);
        Settings settings = Settings.builder().put(QueryLoggingTemplateRegistry.QUERY_LOGGING_REGISTRY_ENABLED.getKey(), false).build();
        QueryLoggingTemplateRegistry registry = new QueryLoggingTemplateRegistry(
            settings,
            clusterService,
            threadPool,
            new NoOpClient(threadPool),
            NamedXContentRegistry.EMPTY,
            new FeatureService(List.of())
        );
        assertThat(registry.getComposableTemplateConfigs(), anEmptyMap());
        assertThat(registry.getComponentTemplateConfigs(), anEmptyMap());
    }

    public void testEnabledAddsTemplates() {
        threadPool = new TestThreadPool(getClass().getName());
        ClusterService clusterService = ClusterServiceUtils.createClusterService(threadPool);
        QueryLoggingTemplateRegistry registry = new QueryLoggingTemplateRegistry(
            Settings.EMPTY,
            clusterService,
            threadPool,
            new NoOpClient(threadPool),
            NamedXContentRegistry.EMPTY,
            new FeatureService(List.of())
        );
        assertThat(registry.getComposableTemplateConfigs(), not(anEmptyMap()));
        assertTrue("a template upgrade rolls the query log data stream over", registry.applyRolloverAfterTemplateV2Update());
        assertThat(registry.getComponentTemplateConfigs(), not(anEmptyMap()));
    }

    public void testMappingsComponentTemplateHasValidDynamicTemplates() throws IOException {
        threadPool = new TestThreadPool(getClass().getName());
        ClusterService clusterService = ClusterServiceUtils.createClusterService(threadPool);
        QueryLoggingTemplateRegistry registry = new QueryLoggingTemplateRegistry(
            Settings.EMPTY,
            clusterService,
            threadPool,
            new NoOpClient(threadPool),
            NamedXContentRegistry.EMPTY,
            new FeatureService(List.of())
        );
        ComponentTemplate mappingsTemplate = registry.getComponentTemplateConfigs()
            .get(QueryLoggingTemplateRegistry.QUERY_LOGGING_MAPPINGS_NAME);
        assertNotNull(mappingsTemplate);
        CompressedXContent mappings = mappingsTemplate.template().mappings();
        assertNotNull(mappings);

        Set<String> validMatchMappingTypes = Set.of("object", "string", "long", "double", "boolean", "date", "binary");
        try (XContentParser parser = XContentType.JSON.xContent().createParser(XContentParserConfiguration.EMPTY, mappings.string())) {
            Map<String, Object> mappingsMap = parser.map();
            @SuppressWarnings("unchecked")
            List<Object> dynamicTemplates = (List<Object>) mappingsMap.get("dynamic_templates");
            if (dynamicTemplates != null) {
                for (int i = 0; i < dynamicTemplates.size(); i++) {
                    @SuppressWarnings("unchecked")
                    Map<String, Object> entry = (Map<String, Object>) dynamicTemplates.get(i);
                    assertEquals(
                        "dynamic_templates[" + i + "] must have exactly one key (its name), but had: " + entry.keySet(),
                        1,
                        entry.size()
                    );
                    @SuppressWarnings("unchecked")
                    Map<String, Object> templateDef = (Map<String, Object>) entry.values().iterator().next();
                    Object matchMappingType = templateDef.get("match_mapping_type");
                    if (matchMappingType instanceof String s) {
                        assertTrue(
                            "dynamic_templates["
                                + i
                                + "].match_mapping_type ["
                                + s
                                + "] is not a valid type; valid: "
                                + validMatchMappingTypes,
                            validMatchMappingTypes.contains(s)
                        );
                    } else if (matchMappingType instanceof List<?> list) {
                        for (Object t : list) {
                            assertTrue(
                                "dynamic_templates["
                                    + i
                                    + "].match_mapping_type ["
                                    + t
                                    + "] is not a valid type; valid: "
                                    + validMatchMappingTypes,
                                validMatchMappingTypes.contains(t)
                            );
                        }
                    }
                }
            }
        }
    }

    public void testEcsKeywordFieldsAreMappedWithoutTextSubfield() throws IOException {
        Object properties = loadMappings().get("properties");
        assertNotNull("mappings are missing properties", properties);
        assertKeywordWithoutTextSubfield(castMap(properties), "log", "file", "path");
        assertKeywordWithoutTextSubfield(castMap(properties), "process", "thread", "name");
        assertKeywordWithoutTextSubfield(castMap(properties), "service", "name");
    }

    /**
     * The root of the query log holds exactly the {@link QueryLogging#ROOT_FIELDS}, one object per producer {@link Namespace}, and the
     * names a release wrote at the root before they moved under a namespace, which stay mapped because readers query them.
     */
    public void testQueryLogRootHoldsExactlyRootFieldsNamespacesAndShippedNames() throws IOException {
        Map<String, Object> root = castMap(queryLogMapping().get("properties"));
        Set<String> expected = new HashSet<>(SHIPPED_ROOT_NAMES.keySet());
        for (var field : QueryLogging.ROOT_FIELDS) {
            expected.add(field.name().substring(QueryLogging.ES_QUERY_FIELDS_PREFIX.length()));
        }
        for (Namespace namespace : Namespace.values()) {
            if (root.containsKey(namespace.key())) {
                expected.add(namespace.key());
            }
        }
        assertEquals(
            "the root of the query log holds the root fields declared in QueryLogging.ROOT_FIELDS, the producer namespaces and the names a"
                + " release shipped there; a field for something only one producer has goes under its namespace",
            expected,
            root.keySet()
        );
    }

    /**
     * Each name a release wrote at the root keeps the mapping it shipped with, the field it moved to under a namespace is mapped the same
     * way, and nothing in the query log is mapped with {@code copy_to}: the producer writes both names, so neither depends on the other.
     */
    public void testShippedRootNamesKeepTheirMappingAndHaveANamespacedTwin() throws IOException {
        Map<String, Object> querylog = queryLogMapping();
        Map<String, Object> root = castMap(querylog.get("properties"));
        for (var shipped : SHIPPED_ROOT_NAMES.entrySet()) {
            String name = shipped.getKey();
            String[] moved = shipped.getValue().split("\\.");
            Map<String, Object> expected = castMap(root.get(name));
            assertEquals("[" + name + "] changed its mapping", SHIPPED_MAPPINGS.get(name), expected);
            Map<String, Object> namespaced = castMap(castMap(castMap(root.get(moved[0])).get("properties")).get(moved[1]));
            assertEquals("[" + shipped.getValue() + "] is not mapped like the root name it moved from", expected, namespaced);
        }
        assertNoCopyTo("elasticsearch.querylog", querylog);
    }

    private static void assertNoCopyTo(String path, Map<String, Object> mapping) {
        assertNull("[" + path + "] has copy_to", mapping.get("copy_to"));
        if (mapping.get("properties") instanceof Map<?, ?> properties) {
            for (var child : castMap(properties).entrySet()) {
                assertNoCopyTo(path + "." + child.getKey(), castMap(child.getValue()));
            }
        }
    }

    /**
     * The names a release wrote at the root of the query log before they moved under a namespace, with where they moved to. Spelled out
     * here rather than read from the producers, so that this test does not share their declarations.
     */
    private static final Map<String, String> SHIPPED_ROOT_NAMES = Map.of(
        "has_aggregations",
        "dsl.has_aggregations",
        "is_remote",
        "dsl.is_remote",
        "settings",
        "esql.settings",
        "view_settings",
        "esql.view_settings",
        "time_range_filter",
        "esql.time_range_filter"
    );

    private static final Map<String, Object> SHIPPED_MAPPINGS = Map.of(
        "has_aggregations",
        Map.of("type", "boolean", "index", false),
        "is_remote",
        Map.of("type", "boolean", "index", false),
        "settings",
        Map.of("dynamic", true, "type", "object"),
        "view_settings",
        Map.of("type", "flattened", "ignore_above", 256),
        "time_range_filter",
        Map.of("properties", Map.of("from", Map.of("type", "date"), "to", Map.of("type", "date")))
    );

    private Map<String, Object> queryLogMapping() throws IOException {
        return castMap(castMap(castMap(castMap(loadMappings().get("properties")).get("elasticsearch")).get("properties")).get("querylog"));
    }

    private Map<String, Object> loadMappings() throws IOException {
        threadPool = new TestThreadPool(getClass().getName());
        ClusterService clusterService = ClusterServiceUtils.createClusterService(threadPool);
        QueryLoggingTemplateRegistry registry = new QueryLoggingTemplateRegistry(
            Settings.EMPTY,
            clusterService,
            threadPool,
            new NoOpClient(threadPool),
            NamedXContentRegistry.EMPTY,
            new FeatureService(List.of())
        );
        ComponentTemplate mappingsTemplate = registry.getComponentTemplateConfigs()
            .get(QueryLoggingTemplateRegistry.QUERY_LOGGING_MAPPINGS_NAME);
        assertNotNull(mappingsTemplate);
        CompressedXContent mappings = mappingsTemplate.template().mappings();
        assertNotNull(mappings);
        try (XContentParser parser = XContentType.JSON.xContent().createParser(XContentParserConfiguration.EMPTY, mappings.string())) {
            return parser.map();
        }
    }

    private void assertKeywordWithoutTextSubfield(Map<String, Object> properties, String... path) {
        Map<String, Object> current = properties;
        for (int i = 0; i < path.length - 1; i++) {
            Object node = current.get(path[i]);
            assertNotNull("missing object [" + path[i] + "]", node);
            Object childProperties = castMap(node).get("properties");
            assertNotNull("missing properties under [" + path[i] + "]", childProperties);
            current = castMap(childProperties);
        }
        Object field = current.get(path[path.length - 1]);
        assertNotNull("missing field [" + String.join(".", path) + "]", field);
        Map<String, Object> fieldMapping = castMap(field);
        assertEquals("keyword", fieldMapping.get("type"));
        assertNull("field [" + String.join(".", path) + "] must not set ignore_above", fieldMapping.get("ignore_above"));
        assertNull("field [" + String.join(".", path) + "] must not define sub-fields", fieldMapping.get("fields"));
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> castMap(Object value) {
        return (Map<String, Object>) value;
    }
}
