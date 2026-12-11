/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.services.sagemaker.schema.elastic;

import org.elasticsearch.common.Strings;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.index.mapper.vectors.DenseVectorFieldMapper;
import org.elasticsearch.inference.SimilarityMeasure;
import org.elasticsearch.xcontent.XContentParseException;
import org.elasticsearch.xpack.inference.services.ConfigurationParseContext;
import org.elasticsearch.xpack.inference.services.InferenceSettingsTestCase;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.inference.services.sagemaker.schema.elastic.ElasticTextEmbeddingPayload.ApiServiceSettings.ELEMENT_TYPE_FIELD;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.endsWith;
import static org.hamcrest.Matchers.hasKey;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;

public class SageMakerElasticTextEmbeddingServiceSettingsTests extends InferenceSettingsTestCase<
    ElasticTextEmbeddingPayload.ApiServiceSettings> {

    private static Map<String, Object> validMap() {
        return new HashMap<>(
            Map.of(
                "dimensions",
                123,
                "similarity",
                SimilarityMeasure.COSINE.toString(),
                ELEMENT_TYPE_FIELD,
                DenseVectorFieldMapper.ElementType.FLOAT.toString()
            )
        );
    }

    public void testFromMap_MissingSimilarity_Throws() {
        var map = validMap();
        map.remove("similarity");
        var e = expectThrows(
            IllegalArgumentException.class,
            () -> ElasticTextEmbeddingPayload.ApiServiceSettings.fromMap(map, ConfigurationParseContext.REQUEST)
        );
        assertThat(e.getMessage(), containsString("[service_settings] does not contain the required setting [similarity]"));
    }

    public void testFromMap_MissingElementType_Throws() {
        var map = validMap();
        map.remove(ELEMENT_TYPE_FIELD);
        var e = expectThrows(
            IllegalArgumentException.class,
            () -> ElasticTextEmbeddingPayload.ApiServiceSettings.fromMap(map, ConfigurationParseContext.REQUEST)
        );
        assertThat(e.getMessage(), containsString("[service_settings] does not contain the required setting [element_type]"));
    }

    public void testFromMap_InvalidSimilarity_Throws() {
        var map = validMap();
        map.put("similarity", "not_a_similarity");
        var e = expectThrows(
            XContentParseException.class,
            () -> ElasticTextEmbeddingPayload.ApiServiceSettings.fromMap(map, ConfigurationParseContext.REQUEST)
        );
        assertThat(e.getCause().getMessage(), containsString("Invalid value [not_a_similarity]"));
    }

    public void testFromMap_InvalidElementType_Throws() {
        var map = validMap();
        map.put(ELEMENT_TYPE_FIELD, "not_an_element_type");
        var e = expectThrows(
            XContentParseException.class,
            () -> ElasticTextEmbeddingPayload.ApiServiceSettings.fromMap(map, ConfigurationParseContext.REQUEST)
        );
        assertThat(e.getCause().getMessage(), containsString("Invalid value [not_an_element_type]"));
    }

    public void testFromMap_NonPositiveDimensions_Throws() {
        var map = validMap();
        map.put("dimensions", 0);
        var e = expectThrows(
            IllegalArgumentException.class,
            () -> ElasticTextEmbeddingPayload.ApiServiceSettings.fromMap(map, ConfigurationParseContext.REQUEST)
        );
        assertThat(e.getMessage(), containsString("[dimensions] must be a positive integer"));
    }

    public void testFromMap_ConsumesParsedEntriesAndLeavesUnknown() {
        var map = validMap();
        map.put("unknown_field", "value");
        ElasticTextEmbeddingPayload.ApiServiceSettings.fromMap(map, ConfigurationParseContext.REQUEST);
        assertThat(map, is(Map.of("unknown_field", "value")));
    }

    public void testFromRequest_DimensionsSetByUserIsDerivedFromDimensions() {
        var withDimensions = ElasticTextEmbeddingPayload.ApiServiceSettings.fromMap(validMap(), ConfigurationParseContext.REQUEST);
        assertThat(withDimensions.dimensions(), is(123));
        assertThat(withDimensions.dimensionsSetByUser(), is(true));

        var map = validMap();
        map.remove("dimensions");
        var withoutDimensions = ElasticTextEmbeddingPayload.ApiServiceSettings.fromMap(map, ConfigurationParseContext.REQUEST);
        assertThat(withoutDimensions.dimensions(), is(nullValue()));
        assertThat(withoutDimensions.dimensionsSetByUser(), is(false));
    }

    public void testFromRequest_ExplicitNullDimensions_TreatedAsAbsent() {
        var map = validMap();
        map.put("dimensions", null);
        var settings = ElasticTextEmbeddingPayload.ApiServiceSettings.fromMap(map, ConfigurationParseContext.REQUEST);
        assertThat(settings.dimensions(), is(nullValue()));
        assertThat(settings.dimensionsSetByUser(), is(false));
        assertThat(map, not(hasKey("dimensions")));
    }

    public void testFromStorage_ExplicitNullDimensions_TreatedAsAbsent() {
        var map = validMap();
        map.put("dimensions", null);
        map.put("dimensions_set_by_user", false);
        var settings = ElasticTextEmbeddingPayload.ApiServiceSettings.fromMap(map, ConfigurationParseContext.PERSISTENT);
        assertThat(settings.dimensions(), is(nullValue()));
    }

    public void testFromRequest_DoesNotConsumeDimensionsSetByUser() {
        // In a request, dimensions_set_by_user is not consumed, so it remains in the map for the service to reject as unknown.
        var map = validMap();
        map.put("dimensions_set_by_user", false);
        ElasticTextEmbeddingPayload.ApiServiceSettings.fromMap(map, ConfigurationParseContext.REQUEST);
        assertThat(map, hasKey("dimensions_set_by_user"));
    }

    public void testFromStorage_MissingDimensionsSetByUser_Throws() {
        // Persisted configs have always contained the field for this class, so a missing value indicates corrupt data.
        var e = expectThrows(
            IllegalArgumentException.class,
            () -> ElasticTextEmbeddingPayload.ApiServiceSettings.fromMap(validMap(), ConfigurationParseContext.PERSISTENT)
        );
        assertThat(e.getMessage(), containsString("[service_settings] does not contain the required setting [dimensions_set_by_user]"));
    }

    public void testFromStorage_ReadsDimensionsSetByUser() {
        var map = validMap();
        map.put("dimensions_set_by_user", false);
        var settings = ElasticTextEmbeddingPayload.ApiServiceSettings.fromMap(map, ConfigurationParseContext.PERSISTENT);
        assertThat(settings.dimensionsSetByUser(), is(false));
        assertThat(map, not(hasKey("dimensions_set_by_user")));
    }

    public void testUpdateServiceSettings_EmptyMap_ReturnsSameSettings() {
        var settings = randomInstance();
        assertThat(settings.updateServiceSettings(new HashMap<>()), is(settings));
    }

    public void testUpdateServiceSettings_CredentialsAreIgnored() {
        var settings = randomInstance();
        var update = new HashMap<String, Object>(Map.of("access_key", "key", "secret_key", "secret"));
        assertThat(settings.updateServiceSettings(update), is(settings));
    }

    public void testUpdateServiceSettings_ImmutableFields_Throw() {
        var settings = randomInstance();
        for (var field : List.of("dimensions", "dimensions_set_by_user", "similarity", ELEMENT_TYPE_FIELD, "unknown_field")) {
            var update = new HashMap<String, Object>();
            update.put(field, randomBoolean() ? null : "value");
            var e = expectThrows(XContentParseException.class, () -> settings.updateServiceSettings(update));
            assertThat(e.getMessage(), endsWith(Strings.format("[service_settings] unknown field [%s]", field)));
        }
    }

    @Override
    protected ElasticTextEmbeddingPayload.ApiServiceSettings fromMutableMap(Map<String, Object> mutableMap) {
        return ElasticTextEmbeddingPayload.ApiServiceSettings.fromMap(mutableMap, ConfigurationParseContext.PERSISTENT);
    }

    @Override
    protected Writeable.Reader<ElasticTextEmbeddingPayload.ApiServiceSettings> instanceReader() {
        return ElasticTextEmbeddingPayload.ApiServiceSettings::new;
    }

    @Override
    protected ElasticTextEmbeddingPayload.ApiServiceSettings createTestInstance() {
        return randomInstance();
    }

    static ElasticTextEmbeddingPayload.ApiServiceSettings randomInstance() {
        return randomInstance(randomFrom(DenseVectorFieldMapper.ElementType.values()));
    }

    static ElasticTextEmbeddingPayload.ApiServiceSettings randomInstance(DenseVectorFieldMapper.ElementType elementType) {
        return new ElasticTextEmbeddingPayload.ApiServiceSettings(
            randomIntBetween(1, 100),
            randomBoolean(),
            randomFrom(SimilarityMeasure.values()),
            elementType
        );
    }
}
