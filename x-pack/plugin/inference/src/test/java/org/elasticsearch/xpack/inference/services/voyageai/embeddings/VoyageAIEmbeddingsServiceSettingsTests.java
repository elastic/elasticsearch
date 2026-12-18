/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.services.voyageai.embeddings;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.inference.ModelConfigurations;
import org.elasticsearch.inference.SimilarityMeasure;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentFactory;
import org.elasticsearch.xcontent.XContentParseException;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xpack.core.ml.AbstractBWCWireSerializationTestCase;
import org.elasticsearch.xpack.inference.services.ConfigurationParseContext;
import org.elasticsearch.xpack.inference.services.ServiceFields;
import org.elasticsearch.xpack.inference.services.settings.RateLimitSettings;
import org.elasticsearch.xpack.inference.services.settings.RateLimitSettingsTests;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;

import static org.elasticsearch.xpack.inference.Utils.randomSimilarityMeasure;
import static org.elasticsearch.xpack.inference.services.ServiceFields.DIMENSIONS_SET_BY_USER;
import static org.hamcrest.Matchers.anEmptyMap;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.endsWith;
import static org.hamcrest.Matchers.is;

public class VoyageAIEmbeddingsServiceSettingsTests extends AbstractBWCWireSerializationTestCase<VoyageAIEmbeddingsServiceSettings> {

    private static final String TEST_MODEL_ID = "test-model-id";
    private static final String INITIAL_TEST_MODEL_ID = "initial-test-model-id";

    private static final int TEST_RATE_LIMIT = 20;
    private static final int INITIAL_TEST_RATE_LIMIT = 30;
    private static final int DEFAULT_RATE_LIMIT = 2_000;

    private static final int TEST_DIMENSIONS = 1536;
    private static final int INITIAL_TEST_DIMENSIONS = 3072;

    private static final int TEST_MAX_INPUT_TOKENS = 512;
    private static final int INITIAL_TEST_MAX_INPUT_TOKENS = 1024;

    private static final SimilarityMeasure TEST_SIMILARITY_MEASURE = SimilarityMeasure.COSINE;
    private static final SimilarityMeasure INITIAL_TEST_SIMILARITY_MEASURE = SimilarityMeasure.DOT_PRODUCT;

    private static final VoyageAIEmbeddingType TEST_EMBEDDING_TYPE = VoyageAIEmbeddingType.INT8;
    private static final VoyageAIEmbeddingType INITIAL_TEST_EMBEDDING_TYPE = VoyageAIEmbeddingType.FLOAT;
    private static final VoyageAIEmbeddingType DEFAULT_EMBEDDING_TYPE = VoyageAIEmbeddingType.FLOAT;

    public static VoyageAIEmbeddingsServiceSettings createRandom() {
        return new VoyageAIEmbeddingsServiceSettings(
            randomAlphaOfLength(15),
            RateLimitSettingsTests.createRandom(),
            randomFrom(VoyageAIEmbeddingType.values()),
            randomFrom(randomSimilarityMeasure(), null),
            randomFrom(randomIntBetween(128, 256), null),
            randomFrom(randomIntBetween(128, 2048), null),
            randomBoolean()
        );
    }

    public void testFromMap_Request_AllFields_CreatesSettingsCorrectly() {
        var serviceSettings = VoyageAIEmbeddingsServiceSettings.fromMap(
            buildServiceSettingsMap(
                TEST_MODEL_ID,
                TEST_EMBEDDING_TYPE.toString(),
                TEST_SIMILARITY_MEASURE.toString(),
                TEST_DIMENSIONS,
                TEST_MAX_INPUT_TOKENS,
                null,
                TEST_RATE_LIMIT
            ),
            ConfigurationParseContext.REQUEST
        );

        assertThat(
            serviceSettings,
            is(
                new VoyageAIEmbeddingsServiceSettings(
                    TEST_MODEL_ID,
                    new RateLimitSettings(TEST_RATE_LIMIT),
                    TEST_EMBEDDING_TYPE,
                    TEST_SIMILARITY_MEASURE,
                    TEST_DIMENSIONS,
                    TEST_MAX_INPUT_TOKENS,
                    true
                )
            )
        );
    }

    public void testFromMap_Persistent_AllFields_CreatesSettingsCorrectly() {
        var dimensionsSetByUser = randomBoolean();
        var serviceSettings = VoyageAIEmbeddingsServiceSettings.fromMap(
            buildServiceSettingsMap(
                TEST_MODEL_ID,
                TEST_EMBEDDING_TYPE.toString(),
                TEST_SIMILARITY_MEASURE.toString(),
                TEST_DIMENSIONS,
                TEST_MAX_INPUT_TOKENS,
                dimensionsSetByUser,
                TEST_RATE_LIMIT
            ),
            ConfigurationParseContext.PERSISTENT
        );

        assertThat(
            serviceSettings,
            is(
                new VoyageAIEmbeddingsServiceSettings(
                    TEST_MODEL_ID,
                    new RateLimitSettings(TEST_RATE_LIMIT),
                    TEST_EMBEDDING_TYPE,
                    TEST_SIMILARITY_MEASURE,
                    TEST_DIMENSIONS,
                    TEST_MAX_INPUT_TOKENS,
                    dimensionsSetByUser
                )
            )
        );
    }

    public void testFromMap_Request_OnlyMandatoryFields_CreatesSettingsCorrectly() {
        var serviceSettings = VoyageAIEmbeddingsServiceSettings.fromMap(
            buildServiceSettingsMap(TEST_MODEL_ID, null, null, null, null, null, null),
            ConfigurationParseContext.REQUEST
        );

        assertThat(
            serviceSettings,
            is(
                new VoyageAIEmbeddingsServiceSettings(
                    TEST_MODEL_ID,
                    new RateLimitSettings(DEFAULT_RATE_LIMIT),
                    DEFAULT_EMBEDDING_TYPE,
                    null,
                    null,
                    null,
                    false
                )
            )
        );
    }

    public void testFromMap_Persistent_OnlyMandatoryFields_CreatesSettingsCorrectly() {
        var dimensionsSetByUser = randomBoolean();
        var serviceSettings = VoyageAIEmbeddingsServiceSettings.fromMap(
            buildServiceSettingsMap(TEST_MODEL_ID, null, null, null, null, dimensionsSetByUser, null),
            ConfigurationParseContext.PERSISTENT
        );

        assertThat(
            serviceSettings,
            is(
                new VoyageAIEmbeddingsServiceSettings(
                    TEST_MODEL_ID,
                    new RateLimitSettings(DEFAULT_RATE_LIMIT),
                    DEFAULT_EMBEDDING_TYPE,
                    null,
                    null,
                    null,
                    dimensionsSetByUser
                )
            )
        );
    }

    public void testFromMap_Persistent_DimensionsSetByUserNotProvided_DefaultsToFalse() {
        var serviceSettings = VoyageAIEmbeddingsServiceSettings.fromMap(
            buildServiceSettingsMap(TEST_MODEL_ID, null, null, null, null, null, null),
            ConfigurationParseContext.PERSISTENT
        );

        assertThat(
            serviceSettings,
            is(
                new VoyageAIEmbeddingsServiceSettings(
                    TEST_MODEL_ID,
                    new RateLimitSettings(DEFAULT_RATE_LIMIT),
                    DEFAULT_EMBEDDING_TYPE,
                    null,
                    null,
                    null,
                    false
                )
            )
        );
    }

    public void testFromMap_Request_DimensionsSetByUser_ThrowsError() {
        var e = expectThrows(
            XContentParseException.class,
            () -> VoyageAIEmbeddingsServiceSettings.fromMap(
                buildServiceSettingsMap(TEST_MODEL_ID, null, null, TEST_DIMENSIONS, null, randomBoolean(), null),
                ConfigurationParseContext.REQUEST
            )
        );

        assertThat(e.getMessage(), endsWith(Strings.format("[service_settings] unknown field [%s]", DIMENSIONS_SET_BY_USER)));
    }

    public void testFromMap_MissingModelId_ThrowsException() {
        var e = expectThrows(
            IllegalArgumentException.class,
            () -> VoyageAIEmbeddingsServiceSettings.fromMap(
                buildServiceSettingsMap(null, null, null, null, null, null, null),
                randomFrom(ConfigurationParseContext.values())
            )
        );

        assertThat(e.getMessage(), is("[service_settings] does not contain the required setting [model_id]"));
    }

    public void testFromMap_InvalidSimilarity_ThrowsException() {
        var invalidSimilarity = "by_size";
        var e = expectThrows(
            XContentParseException.class,
            () -> VoyageAIEmbeddingsServiceSettings.fromMap(
                buildServiceSettingsMap(TEST_MODEL_ID, null, invalidSimilarity, null, null, null, null),
                randomFrom(ConfigurationParseContext.values())
            )
        );

        assertThat(e.getCause().getMessage(), containsString("Invalid value [by_size]; expected one of [cosine, dot_product, l2_norm]"));
    }

    public void testFromMap_InvalidEmbeddingType_ThrowsException() {
        var e = expectThrows(
            XContentParseException.class,
            () -> VoyageAIEmbeddingsServiceSettings.fromMap(
                buildServiceSettingsMap(TEST_MODEL_ID, "not_a_type", null, null, null, null, null),
                randomFrom(ConfigurationParseContext.values())
            )
        );

        assertThat(e.getCause().getMessage(), containsString("Invalid value [not_a_type]; expected one of"));
    }

    public void testFromMap_NonPositiveDimensions_ThrowsException() {
        var e = expectThrows(
            XContentParseException.class,
            () -> VoyageAIEmbeddingsServiceSettings.fromMap(
                buildServiceSettingsMap(TEST_MODEL_ID, null, null, 0, null, null, null),
                randomFrom(ConfigurationParseContext.values())
            )
        );

        assertThat(e.getCause().getMessage(), containsString("[dimensions] must be a positive integer"));
    }

    public void testFromMap_NonPositiveMaxInputTokens_ThrowsException() {
        var e = expectThrows(
            XContentParseException.class,
            () -> VoyageAIEmbeddingsServiceSettings.fromMap(
                buildServiceSettingsMap(TEST_MODEL_ID, null, null, null, -1, null, null),
                randomFrom(ConfigurationParseContext.values())
            )
        );

        assertThat(e.getCause().getMessage(), containsString("[max_input_tokens] must be a positive integer"));
    }

    public void testFromMap_ConsumesParsedEntries() {
        var map = buildServiceSettingsMap(
            TEST_MODEL_ID,
            TEST_EMBEDDING_TYPE.toString(),
            TEST_SIMILARITY_MEASURE.toString(),
            TEST_DIMENSIONS,
            TEST_MAX_INPUT_TOKENS,
            null,
            TEST_RATE_LIMIT
        );

        VoyageAIEmbeddingsServiceSettings.fromMap(map, ConfigurationParseContext.REQUEST);

        // The caller relies on fromMap consuming the parsed entries to verify that no unknown settings remain.
        assertThat(map, is(anEmptyMap()));
    }

    public void testFromMap_ExplicitNullRateLimit_UsesDefaultValue() {
        var map = buildServiceSettingsMap(TEST_MODEL_ID, null, null, null, null, null, null);
        map.put(RateLimitSettings.FIELD_NAME, null);

        var serviceSettings = VoyageAIEmbeddingsServiceSettings.fromMap(map, randomFrom(ConfigurationParseContext.values()));

        assertThat(serviceSettings.rateLimitSettings(), is(new RateLimitSettings(DEFAULT_RATE_LIMIT)));
    }

    public void testFromMap_ExplicitNullOptionalFields_TreatedAsAbsent() {
        var map = new HashMap<String, Object>();
        map.put(ServiceFields.MODEL_ID, TEST_MODEL_ID);
        map.put(ServiceFields.MAX_INPUT_TOKENS, null);
        map.put(ServiceFields.DIMENSIONS, null);
        map.put(ServiceFields.SIMILARITY, null);
        map.put(ServiceFields.EMBEDDING_TYPE, null);

        var serviceSettings = VoyageAIEmbeddingsServiceSettings.fromMap(map, randomFrom(ConfigurationParseContext.values()));

        assertThat(
            serviceSettings,
            is(
                new VoyageAIEmbeddingsServiceSettings(
                    TEST_MODEL_ID,
                    new RateLimitSettings(DEFAULT_RATE_LIMIT),
                    DEFAULT_EMBEDDING_TYPE,
                    null,
                    null,
                    null,
                    false
                )
            )
        );
    }

    public void testFromMap_UnknownField_RequestContext_ThrowsError() {
        var map = buildServiceSettingsMap(TEST_MODEL_ID, null, null, null, null, null, null);
        map.put("unknown_field", "value");

        var e = expectThrows(
            XContentParseException.class,
            () -> VoyageAIEmbeddingsServiceSettings.fromMap(map, ConfigurationParseContext.REQUEST)
        );

        assertThat(e.getMessage(), containsString("unknown field [unknown_field]"));
    }

    public void testFromMap_UnknownField_PersistentContext_IsIgnored() {
        var map = buildServiceSettingsMap(TEST_MODEL_ID, null, null, null, null, null, null);
        map.put("unknown_field", "value");

        var serviceSettings = VoyageAIEmbeddingsServiceSettings.fromMap(map, ConfigurationParseContext.PERSISTENT);

        assertThat(serviceSettings.modelId(), is(TEST_MODEL_ID));
    }

    public void testFromMap_ApiKey_IsIgnored() {
        // In REST requests api_key appears in the same JSON block as service_settings; the secret settings extract it separately, so the
        // strict parser must accept it as a no-op.
        var map = buildServiceSettingsMap(TEST_MODEL_ID, null, null, null, null, null, null);
        map.put("api_key", "some-secret");

        var serviceSettings = VoyageAIEmbeddingsServiceSettings.fromMap(map, ConfigurationParseContext.REQUEST);

        assertThat(serviceSettings.modelId(), is(TEST_MODEL_ID));
    }

    public void testUpdateServiceSettings_OnlyMutableFields_AreUpdated() {
        var originalServiceSettings = createInitialServiceSettings(randomBoolean());
        var updateMap = new HashMap<String, Object>();
        updateMap.put(ServiceFields.MAX_INPUT_TOKENS, TEST_MAX_INPUT_TOKENS);
        updateMap.put(RateLimitSettings.FIELD_NAME, new HashMap<>(Map.of(RateLimitSettings.REQUESTS_PER_MINUTE_FIELD, TEST_RATE_LIMIT)));

        var updatedServiceSettings = originalServiceSettings.updateServiceSettings(updateMap);

        assertThat(
            updatedServiceSettings,
            is(
                new VoyageAIEmbeddingsServiceSettings(
                    INITIAL_TEST_MODEL_ID,
                    new RateLimitSettings(TEST_RATE_LIMIT),
                    INITIAL_TEST_EMBEDDING_TYPE,
                    INITIAL_TEST_SIMILARITY_MEASURE,
                    INITIAL_TEST_DIMENSIONS,
                    TEST_MAX_INPUT_TOKENS,
                    originalServiceSettings.dimensionsSetByUser()
                )
            )
        );
        // The caller relies on updateServiceSettings consuming the parsed entries to verify that no unknown settings remain.
        assertThat(updateMap, is(anEmptyMap()));
    }

    public void testUpdateServiceSettings_AbsentFields_KeepExistingValues() {
        var originalServiceSettings = createInitialServiceSettings(randomBoolean());

        assertThat(originalServiceSettings.updateServiceSettings(new HashMap<>()), is(originalServiceSettings));
    }

    public void testUpdateServiceSettings_MaxInputTokensNull_ClearsValue() {
        var originalServiceSettings = createInitialServiceSettings(randomBoolean());
        var updateMap = new HashMap<String, Object>();
        updateMap.put(ServiceFields.MAX_INPUT_TOKENS, null);

        var updatedServiceSettings = originalServiceSettings.updateServiceSettings(updateMap);

        assertThat(updatedServiceSettings.maxInputTokens(), is((Integer) null));
        assertThat(updatedServiceSettings.rateLimitSettings(), is(new RateLimitSettings(INITIAL_TEST_RATE_LIMIT)));
    }

    public void testUpdateServiceSettings_RateLimitNull_ResetsToDefault() {
        var originalServiceSettings = createInitialServiceSettings(randomBoolean());
        var updateMap = new HashMap<String, Object>();
        updateMap.put(RateLimitSettings.FIELD_NAME, null);

        var updatedServiceSettings = originalServiceSettings.updateServiceSettings(updateMap);

        assertThat(updatedServiceSettings.rateLimitSettings(), is(new RateLimitSettings(DEFAULT_RATE_LIMIT)));
        assertThat(updatedServiceSettings.maxInputTokens(), is(INITIAL_TEST_MAX_INPUT_TOKENS));
    }

    public void testUpdateServiceSettings_NonPositiveMaxInputTokens_ThrowsException() {
        var originalServiceSettings = createInitialServiceSettings(randomBoolean());

        var e = expectThrows(
            XContentParseException.class,
            () -> originalServiceSettings.updateServiceSettings(new HashMap<>(Map.of(ServiceFields.MAX_INPUT_TOKENS, 0)))
        );

        assertThat(e.getCause().getMessage(), containsString("[max_input_tokens] must be a positive integer"));
    }

    public void testUpdateServiceSettings_GivenImmutableFields_ThrowsException() {
        var originalServiceSettings = createInitialServiceSettings(randomBoolean());
        var immutableFields = Map.<String, Object>of(
            ServiceFields.MODEL_ID,
            TEST_MODEL_ID,
            ServiceFields.EMBEDDING_TYPE,
            TEST_EMBEDDING_TYPE.toString(),
            ServiceFields.SIMILARITY,
            TEST_SIMILARITY_MEASURE.toString(),
            ServiceFields.DIMENSIONS,
            TEST_DIMENSIONS,
            DIMENSIONS_SET_BY_USER,
            true
        );

        for (var entry : immutableFields.entrySet()) {
            var e = expectThrows(
                XContentParseException.class,
                () -> originalServiceSettings.updateServiceSettings(new HashMap<>(Map.of(entry.getKey(), entry.getValue())))
            );
            assertThat(
                e.getMessage(),
                endsWith(Strings.format("[%s] unknown field [%s]", ModelConfigurations.SERVICE_SETTINGS, entry.getKey()))
            );
        }
    }

    private static VoyageAIEmbeddingsServiceSettings createInitialServiceSettings(boolean dimensionsSetByUser) {
        return new VoyageAIEmbeddingsServiceSettings(
            INITIAL_TEST_MODEL_ID,
            new RateLimitSettings(INITIAL_TEST_RATE_LIMIT),
            INITIAL_TEST_EMBEDDING_TYPE,
            INITIAL_TEST_SIMILARITY_MEASURE,
            INITIAL_TEST_DIMENSIONS,
            INITIAL_TEST_MAX_INPUT_TOKENS,
            dimensionsSetByUser
        );
    }

    public void testToXContent_WritesAllValues() throws IOException {
        boolean dimensionsSetByUser = randomBoolean();
        var serviceSettings = new VoyageAIEmbeddingsServiceSettings(
            TEST_MODEL_ID,
            new RateLimitSettings(TEST_RATE_LIMIT),
            TEST_EMBEDDING_TYPE,
            TEST_SIMILARITY_MEASURE,
            TEST_DIMENSIONS,
            TEST_MAX_INPUT_TOKENS,
            dimensionsSetByUser
        );

        XContentBuilder builder = XContentFactory.contentBuilder(XContentType.JSON);
        serviceSettings.toXContent(builder, null);
        String xContentResult = Strings.toString(builder);

        assertThat(
            xContentResult,
            is(
                XContentHelper.stripWhitespace(
                    Strings.format(
                        """
                            {
                                "model_id": "%s",
                                "rate_limit": {
                                    "requests_per_minute": %d
                                },
                                "similarity": "%s",
                                "dimensions": %d,
                                "max_input_tokens": %d,
                                "embedding_type": "%s",
                                "dimensions_set_by_user": %b
                            }
                            """,
                        TEST_MODEL_ID,
                        TEST_RATE_LIMIT,
                        TEST_SIMILARITY_MEASURE,
                        TEST_DIMENSIONS,
                        TEST_MAX_INPUT_TOKENS,
                        TEST_EMBEDDING_TYPE,
                        dimensionsSetByUser
                    )
                )
            )
        );
    }

    public void testToXContent_OnlyMandatoryFields_WritesOnlyMandatoryFieldsAndDefaults() throws IOException {
        boolean dimensionsSetByUser = randomBoolean();
        var serviceSettings = new VoyageAIEmbeddingsServiceSettings(
            TEST_MODEL_ID,
            null,
            TEST_EMBEDDING_TYPE,
            null,
            null,
            null,
            dimensionsSetByUser
        );

        XContentBuilder builder = XContentFactory.contentBuilder(XContentType.JSON);
        serviceSettings.toXContent(builder, null);
        String xContentResult = Strings.toString(builder);

        assertThat(xContentResult, is(XContentHelper.stripWhitespace(Strings.format("""
            {
                "model_id": "%s",
                "rate_limit": {
                    "requests_per_minute": %d
                },
                "embedding_type": "%s",
                "dimensions_set_by_user": %b
            }
            """, TEST_MODEL_ID, DEFAULT_RATE_LIMIT, TEST_EMBEDDING_TYPE.toString(), dimensionsSetByUser))));
    }

    @Override
    protected Writeable.Reader<VoyageAIEmbeddingsServiceSettings> instanceReader() {
        return VoyageAIEmbeddingsServiceSettings::new;
    }

    @Override
    protected VoyageAIEmbeddingsServiceSettings createTestInstance() {
        return createRandom();
    }

    @Override
    protected VoyageAIEmbeddingsServiceSettings mutateInstance(VoyageAIEmbeddingsServiceSettings instance) throws IOException {
        var modelId = instance.modelId();
        var rateLimitSettings = instance.rateLimitSettings();
        var embeddingType = instance.embeddingType();
        var similarity = instance.similarity();
        var dimensions = instance.dimensions();
        var maxInputTokens = instance.maxInputTokens();
        var dimensionsSetByUser = instance.dimensionsSetByUser();
        switch (randomInt(6)) {
            case 0 -> modelId = randomValueOtherThan(modelId, () -> randomAlphaOfLength(15));
            case 1 -> rateLimitSettings = randomValueOtherThan(rateLimitSettings, RateLimitSettingsTests::createRandom);
            case 2 -> embeddingType = randomValueOtherThan(embeddingType, () -> randomFrom(VoyageAIEmbeddingType.values()));
            case 3 -> similarity = randomValueOtherThan(similarity, () -> randomFrom(randomSimilarityMeasure(), null));
            case 4 -> dimensions = randomValueOtherThan(dimensions, () -> randomFrom(randomIntBetween(1, 2048), null));
            case 5 -> maxInputTokens = randomValueOtherThan(maxInputTokens, () -> randomFrom(randomIntBetween(128, 2048), null));
            case 6 -> dimensionsSetByUser = dimensionsSetByUser == false;
            default -> throw new AssertionError("Illegal randomisation branch");
        }

        return new VoyageAIEmbeddingsServiceSettings(
            modelId,
            rateLimitSettings,
            embeddingType,
            similarity,
            dimensions,
            maxInputTokens,
            dimensionsSetByUser
        );
    }

    public static Map<String, Object> buildServiceSettingsMap(String modelId) {
        return buildServiceSettingsMap(modelId, null, null, null, null, null, null);
    }

    private static Map<String, Object> buildServiceSettingsMap(
        @Nullable String modelId,
        @Nullable String embeddingType,
        @Nullable String similarity,
        @Nullable Integer dimensions,
        @Nullable Integer maxInputTokens,
        @Nullable Boolean dimensionsSetByUser,
        @Nullable Integer rateLimit
    ) {
        var map = new HashMap<String, Object>();
        if (modelId != null) {
            map.put(ServiceFields.MODEL_ID, modelId);
        }
        if (embeddingType != null) {
            map.put(ServiceFields.EMBEDDING_TYPE, embeddingType);
        }
        if (similarity != null) {
            map.put(ServiceFields.SIMILARITY, similarity);
        }
        if (dimensions != null) {
            map.put(ServiceFields.DIMENSIONS, dimensions);
        }
        if (maxInputTokens != null) {
            map.put(ServiceFields.MAX_INPUT_TOKENS, maxInputTokens);
        }
        if (dimensionsSetByUser != null) {
            map.put(DIMENSIONS_SET_BY_USER, dimensionsSetByUser);
        }
        if (rateLimit != null) {
            map.put(RateLimitSettings.FIELD_NAME, new HashMap<>(Map.of(RateLimitSettings.REQUESTS_PER_MINUTE_FIELD, rateLimit)));
        }
        return map;
    }

    @Override
    protected VoyageAIEmbeddingsServiceSettings mutateInstanceForVersion(
        VoyageAIEmbeddingsServiceSettings instance,
        TransportVersion version
    ) {
        return instance;
    }
}
