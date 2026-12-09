/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.analysis;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.fieldcaps.FieldCapabilitiesIndexResponse;
import org.elasticsearch.action.fieldcaps.FieldCapabilitiesResponse;
import org.elasticsearch.action.fieldcaps.IndexFieldCapabilities;
import org.elasticsearch.action.fieldcaps.IndexFieldCapabilitiesBuilder;
import org.elasticsearch.common.hash.MessageDigests;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xcontent.json.JsonXContent;
import org.elasticsearch.xpack.esql.TestAnalyzer;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.core.type.InvalidMappedField;
import org.elasticsearch.xpack.esql.index.EsIndex;
import org.elasticsearch.xpack.esql.index.FieldSemantics;
import org.elasticsearch.xpack.esql.index.IndexProperties;
import org.elasticsearch.xpack.esql.index.IndexResolution;
import org.elasticsearch.xpack.esql.plan.IndexPattern;
import org.elasticsearch.xpack.esql.plan.logical.UnresolvedRelation;
import org.elasticsearch.xpack.esql.session.IndexResolver;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

import static org.elasticsearch.xpack.esql.TestAnalyzer.loadMapping;

public final class AnalyzerTestUtils {

    private AnalyzerTestUtils() {}

    public static UnresolvedRelation unresolvedRelation(String index) {
        return new UnresolvedRelation(
            Source.EMPTY,
            new IndexPattern(Source.EMPTY, index),
            false,
            List.of(),
            IndexMode.STANDARD,
            null,
            "FROM"
        );
    }

    public static Map<IndexPattern, IndexResolution> indexResolutions(EsIndex... indexes) {
        Map<IndexPattern, IndexResolution> map = new HashMap<>();
        for (EsIndex index : indexes) {
            map.put(new IndexPattern(Source.EMPTY, index.name()), IndexResolution.valid(index));
        }
        return map;
    }

    public static Map<IndexPattern, IndexResolution> indexResolutions(IndexResolution... indexes) {
        Map<IndexPattern, IndexResolution> map = new HashMap<>();
        for (IndexResolution index : indexes) {
            map.put(new IndexPattern(Source.EMPTY, index.get().name()), index);
        }
        return map;
    }

    public static Map<String, IndexResolution> defaultLookupResolution() {
        return Map.of(
            "languages_lookup",
            loadMapping("mapping-languages.json", "languages_lookup", IndexMode.LOOKUP),
            "test_lookup",
            loadMapping("mapping-basic.json", "test_lookup", IndexMode.LOOKUP),
            "spatial_lookup",
            loadMapping("mapping-multivalue_geometries.json", "spatial_lookup", IndexMode.LOOKUP)
        );
    }

    public static final String RERANKING_INFERENCE_ID = "reranking-inference-id";
    public static final String COMPLETION_INFERENCE_ID = "completion-inference-id";
    public static final String TEXT_EMBEDDING_INFERENCE_ID = "text-embedding-inference-id";
    public static final String CHAT_COMPLETION_INFERENCE_ID = "chat-completion-inference-id";
    public static final String SPARSE_EMBEDDING_INFERENCE_ID = "sparse-embedding-inference-id";
    public static final String EMBEDDING_INFERENCE_ID = "embedding-inference-id";
    public static final List<String> VALID_INFERENCE_IDS = List.of(
        RERANKING_INFERENCE_ID,
        COMPLETION_INFERENCE_ID,
        TEXT_EMBEDDING_INFERENCE_ID,
        CHAT_COMPLETION_INFERENCE_ID,
        SPARSE_EMBEDDING_INFERENCE_ID,
        EMBEDDING_INFERENCE_ID
    );

    public static String randomInferenceId() {
        return ESTestCase.randomFrom(VALID_INFERENCE_IDS);
    }

    public static String randomInferenceIdOtherThan(String... excludes) {
        return ESTestCase.randomValueOtherThanMany(Arrays.asList(excludes)::contains, AnalyzerTestUtils::randomInferenceId);
    }

    /**
     * Loads a mapping file as {@link TestAnalyzer#loadMapping} does, and also fills {@link EsIndex#fieldSemantics} with role
     * {@link FieldSemantics.Role#SEMANTIC} for every {@code semantic_text} field. Field caps would report that role, but the
     * mapping file loader maps {@code semantic_text} to plain {@code text}, so without this nothing that needs a
     * {@code semantic_text} field resolves.
     */
    public static IndexResolution loadMappingWithSemanticText(String resource, String indexName) {
        EsIndex index = loadMapping(resource, indexName).get();
        Map<String, FieldSemantics> semantics = semanticTextFields(
            AnalyzerTestUtils.class.getResourceAsStream("/index/mappings/" + resource)
        );
        return IndexResolution.valid(
            new EsIndex(index.name(), index.mapping(), index.indexProperties(), index.originalIndices(), index.concreteIndices(), semantics)
        );
    }

    /** The {@link FieldSemantics} field caps would report for the {@code semantic_text} fields of a mapping file. */
    public static Map<String, FieldSemantics> semanticTextFields(InputStream mapping) {
        Map<String, FieldSemantics> semantics = new HashMap<>();
        try (InputStream in = mapping) {
            collectSemanticText("", XContentHelper.convertToMap(JsonXContent.jsonXContent, in, true), semantics);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return semantics;
    }

    @SuppressWarnings("unchecked")
    private static void collectSemanticText(String prefix, Map<String, Object> mapping, Map<String, FieldSemantics> into) {
        Map<String, Object> properties = (Map<String, Object>) mapping.get("properties");
        if (properties == null) {
            return;
        }
        for (Map.Entry<String, Object> entry : properties.entrySet()) {
            String path = prefix + entry.getKey();
            Map<String, Object> field = (Map<String, Object>) entry.getValue();
            if ("semantic_text".equals(field.get("type"))) {
                into.put(
                    path,
                    new FieldSemantics(
                        path,
                        FieldSemantics.Role.SEMANTIC,
                        null,
                        new TreeSet<>(),
                        new TreeSet<>(),
                        FieldSemantics.Origin.MAPPED
                    )
                );
            }
            collectSemanticText(path + ".", field, into);
        }
    }

    public static IndexResolution indexWithDateDateNanosUnionType() {
        // this method is shared by AnalyzerTest, QueryTranslatorTests and LocalPhysicalPlanOptimizerTests
        String dateDateNanos = "date_and_date_nanos"; // mixed date and date_nanos
        String dateDateNanosLong = "date_and_date_nanos_and_long"; // mixed date, date_nanos and long
        LinkedHashMap<String, Set<String>> typesToIndices1 = new LinkedHashMap<>();
        typesToIndices1.put("date", Set.of("index1", "index2"));
        typesToIndices1.put("date_nanos", Set.of("index3"));
        LinkedHashMap<String, Set<String>> typesToIndices2 = new LinkedHashMap<>();
        typesToIndices2.put("date", Set.of("index1"));
        typesToIndices2.put("date_nanos", Set.of("index2"));
        typesToIndices2.put("long", Set.of("index3"));
        EsField dateDateNanosField = new InvalidMappedField(dateDateNanos, typesToIndices1);
        EsField dateDateNanosLongField = new InvalidMappedField(dateDateNanosLong, typesToIndices2);
        EsIndex index = new EsIndex(
            "index*",
            Map.of(dateDateNanos, dateDateNanosField, dateDateNanosLong, dateDateNanosLongField),
            Map.of(
                "index1",
                new IndexProperties(IndexMode.STANDARD, 0),
                "index2",
                new IndexProperties(IndexMode.STANDARD, 0),
                "index3",
                new IndexProperties(IndexMode.STANDARD, 0)
            ),
            Map.of(),
            Map.of()
        );
        return IndexResolution.valid(index);
    }

    public static FieldCapabilitiesIndexResponse fieldCapabilitiesIndexResponse(
        String indexName,
        Map<String, IndexFieldCapabilities> fields
    ) {
        String indexMappingHash = new String(
            MessageDigests.sha256().digest(fields.toString().getBytes(StandardCharsets.UTF_8)),
            StandardCharsets.UTF_8
        );
        return new FieldCapabilitiesIndexResponse(indexName, indexMappingHash, fields, false, IndexMode.STANDARD, 0, 0, 0, 0, null);
    }

    public static Map<String, IndexFieldCapabilities> fieldResponseMap(String fieldName, String type) {
        return Map.of(fieldName, new IndexFieldCapabilitiesBuilder(fieldName, type).build());
    }

    public static Map<String, IndexFieldCapabilities> fieldResponseMap(Map<String, String> fieldTypes) {
        Map<String, IndexFieldCapabilities> result = new HashMap<>();
        for (Map.Entry<String, String> entry : fieldTypes.entrySet()) {
            result.putAll(fieldResponseMap(entry.getKey(), entry.getValue()));
        }
        return result;
    }

    public static IndexResolver.FieldsInfo fieldsInfoOnCurrentVersion(FieldCapabilitiesResponse caps) {
        return new IndexResolver.FieldsInfo(caps, TransportVersion.current(), false, false, false, false, true, true, true, null, true);
    }

    public static IndexResolution mergedResolution(String indexPattern, FieldCapabilitiesResponse caps) {
        return mergedResolution(indexPattern, caps, false);
    }

    public static IndexResolution mergedResolution(String indexPattern, FieldCapabilitiesResponse caps, boolean trackUnmappedFieldIndices) {
        return IndexResolver.mergedMappings(
            indexPattern,
            false,
            fieldsInfoOnCurrentVersion(caps),
            trackUnmappedFieldIndices,
            IndexResolver.DO_NOT_GROUP
        );
    }

    /** Header warning from {@code HighlightAnalyzers} when a named mapping analyzer cannot be built on this node. */
    public static String mappingAnalyzerFallbackWarning(String field, String analyzerName) {
        return highlightFallbackWarning(field, "analyzer [" + analyzerName + "] is not registered on this node");
    }

    /** Header warning from {@code HighlightAnalyzers} when no index reported an analyzer name for {@code field}. */
    public static String notReportedFallbackWarning(String field) {
        return highlightFallbackWarning(field, "its analyzer was not reported under a name any node can rebuild");
    }

    /** Header warning from {@code HighlightAnalyzers} when every row of {@code field} falls back to {@code standard}. */
    public static String highlightFallbackWarning(String field, String reason) {
        return "HIGHLIGHT on ["
            + field
            + "] falls back to [standard]: "
            + reason
            + ". Highlights may differ from what matched; specify WITH {\"analyzer\": <registered analyzer>} to control this.";
    }

    /** Fallback warning for the {@code english} mapping analyzer, which the test analysis registry cannot build. */
    public static String englishFallbackWarning(String field) {
        return mappingAnalyzerFallbackWarning(field, "english");
    }
}
