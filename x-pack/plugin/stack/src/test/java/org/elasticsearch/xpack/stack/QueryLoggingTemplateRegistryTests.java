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
import org.elasticsearch.common.logging.activity.QueryLogging;
import org.elasticsearch.common.logging.activity.QueryLogging.QueryLanguage;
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
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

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
     * The fields directly under {@code elasticsearch.querylog} that are not specific to a query language, see
     * {@link QueryLogging#ES_QUERY_FIELDS_PREFIX}. A field for something only one language has goes under that language's namespace,
     * named with {@link QueryLanguage#field}, and is not added here.
     */
    private static final Set<String> SHARED_ROOT_FIELDS = Set.of(
        "query",
        "type",
        "took",
        "took_millis",
        "timed_out",
        "result_count",
        "indices",
        "filter",
        "params",
        "shards",
        "clusters",
        "resources",
        "is_system",
        "is_remote"
    );

    /**
     * Fields for something only one language has that were mapped at the root before the language namespaces existed. They stay until
     * they are moved, which changes the schema, and are removed from here when they are. Nothing new is added here.
     */
    private static final Set<String> SINGLE_LANGUAGE_ROOT_FIELDS = Set.of(
        "has_aggregations",
        "settings",
        "view_settings",
        "time_range_filter"
    );

    public void testQueryLogRootHoldsOnlySharedFieldsAndLanguageNamespaces() throws IOException {
        Map<String, Object> querylog = castMap(
            castMap(castMap(castMap(loadMappings().get("properties")).get("elasticsearch")).get("properties")).get("querylog")
        );
        Set<String> namespaces = Arrays.stream(QueryLanguage.values()).map(QueryLanguage::namespace).collect(Collectors.toSet());
        Set<String> rootFields = castMap(querylog.get("properties")).keySet();
        for (String field : SINGLE_LANGUAGE_ROOT_FIELDS) {
            assertTrue(
                "[" + field + "] is no longer mapped at the root; remove it from SINGLE_LANGUAGE_ROOT_FIELDS",
                rootFields.contains(field)
            );
        }
        for (String field : rootFields) {
            assertTrue(
                "["
                    + QueryLogging.ES_QUERY_FIELDS_PREFIX
                    + field
                    + "] is mapped at the root of the query log, which holds only fields that are not specific to a query language. A"
                    + " field for something only one language has goes under that language's namespace: name it with"
                    + " QueryLogging.QueryLanguage.field and map it there. A field that means the same thing for every language is added"
                    + " to SHARED_ROOT_FIELDS, with the query log schema owners' review.",
                SHARED_ROOT_FIELDS.contains(field) || namespaces.contains(field) || SINGLE_LANGUAGE_ROOT_FIELDS.contains(field)
            );
        }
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
