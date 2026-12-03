/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.services.jinaai.embeddings;

import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.inference.ModelConfigurations;
import org.elasticsearch.inference.SimilarityMeasure;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentFactory;
import org.elasticsearch.xcontent.XContentParseException;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xpack.core.ml.inference.MlInferenceNamedXContentProvider;
import org.elasticsearch.xpack.inference.InferenceNamedWriteablesProvider;
import org.elasticsearch.xpack.inference.services.ConfigurationParseContext;
import org.elasticsearch.xpack.inference.services.ServiceFields;
import org.elasticsearch.xpack.inference.services.jinaai.AbstractJinaAIServiceSettingsTests;
import org.elasticsearch.xpack.inference.services.settings.RateLimitSettings;
import org.elasticsearch.xpack.inference.services.settings.RateLimitSettingsTests;

import java.io.IOException;
import java.net.URI;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import static org.elasticsearch.xpack.inference.MatchersUtils.equalToIgnoringWhitespaceInJsonString;
import static org.elasticsearch.xpack.inference.Utils.randomSimilarityMeasure;
import static org.elasticsearch.xpack.inference.services.ConfigurationParseContext.PERSISTENT;
import static org.elasticsearch.xpack.inference.services.ConfigurationParseContext.REQUEST;
import static org.elasticsearch.xpack.inference.services.ServiceFields.DIMENSIONS;
import static org.elasticsearch.xpack.inference.services.ServiceFields.DIMENSIONS_SET_BY_USER;
import static org.elasticsearch.xpack.inference.services.ServiceFields.EMBEDDING_TYPE;
import static org.elasticsearch.xpack.inference.services.ServiceFields.MAX_INPUT_TOKENS;
import static org.elasticsearch.xpack.inference.services.ServiceFields.MODEL_ID;
import static org.elasticsearch.xpack.inference.services.ServiceFields.MULTIMODAL_MODEL;
import static org.elasticsearch.xpack.inference.services.ServiceFields.SIMILARITY;
import static org.elasticsearch.xpack.inference.services.jinaai.JinaAIService.JINA_AI_CUSTOM_URL_SUPPORT_ADDED;
import static org.elasticsearch.xpack.inference.services.jinaai.embeddings.BaseJinaAIEmbeddingsServiceSettings.JINA_AI_EMBEDDING_DIMENSIONS_SUPPORT_ADDED;
import static org.elasticsearch.xpack.inference.services.jinaai.embeddings.BaseJinaAIEmbeddingsServiceSettings.JINA_AI_EMBEDDING_TYPE_SUPPORT_ADDED;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.endsWith;
import static org.hamcrest.Matchers.is;

public class JinaAITextEmbeddingServiceSettingsTests extends AbstractJinaAIServiceSettingsTests<JinaAITextEmbeddingServiceSettings> {

    private static final SimilarityMeasure TEST_SIMILARITY = SimilarityMeasure.COSINE;
    private static final SimilarityMeasure INITIAL_TEST_SIMILARITY = SimilarityMeasure.DOT_PRODUCT;

    private static final int TEST_DIMENSIONS = 128;
    private static final int INITIAL_TEST_DIMENSIONS = 64;

    private static final int TEST_MAX_INPUT_TOKENS = 256;
    private static final int INITIAL_TEST_MAX_INPUT_TOKENS = 64;

    private static final JinaAIEmbeddingType TEST_EMBEDDING_TYPE = JinaAIEmbeddingType.FLOAT;
    private static final JinaAIEmbeddingType INITIAL_TEST_EMBEDDING_TYPE = JinaAIEmbeddingType.BINARY;

    private static final boolean TEST_DIMENSIONS_SET_BY_USER = true;
    private static final boolean INITIAL_TEST_DIMENSIONS_SET_BY_USER = false;

    public static JinaAITextEmbeddingServiceSettings createRandom() {
        SimilarityMeasure similarityMeasure = randomBoolean() ? null : randomSimilarityMeasure();
        Integer dimensions = randomBoolean() ? null : randomIntBetween(32, 256);
        Integer maxInputTokens = randomBoolean() ? null : randomIntBetween(128, 256);
        var embeddingType = randomBoolean() ? null : randomFrom(JinaAIEmbeddingType.values());
        var dimensionsSetByUser = randomBoolean();
        var url = randomBoolean() ? null : randomUrl();

        return new JinaAITextEmbeddingServiceSettings(
            randomAlphaOfLength(15),
            similarityMeasure,
            dimensions,
            maxInputTokens,
            embeddingType,
            dimensionsSetByUser,
            url,
            RateLimitSettingsTests.createRandom()
        );
    }

    private static URI randomUrl() {
        return URI.create("https://" + randomAlphaOfLength(8).toLowerCase(Locale.ROOT) + ".example.com/v1/embeddings");
    }

    public static JinaAITextEmbeddingServiceSettings createRandomWithNoNullValues() {
        return new JinaAITextEmbeddingServiceSettings(
            randomAlphaOfLength(15),
            randomSimilarityMeasure(),
            randomIntBetween(32, 256),
            randomIntBetween(128, 256),
            randomFrom(JinaAIEmbeddingType.values()),
            randomBoolean(),
            randomUrl(),
            RateLimitSettingsTests.createRandom()
        );
    }

    @Override
    protected JinaAITextEmbeddingServiceSettings fromMap(Map<String, Object> map, ConfigurationParseContext context) {
        return JinaAITextEmbeddingServiceSettings.fromMap(map, context);
    }

    @Override
    protected Map<String, Object> buildCommonServiceSettingsMap(@Nullable String modelId, @Nullable Integer rateLimit) {
        return buildServiceSettingsMap(modelId, null, null, null, null, null, rateLimit);
    }

    @Override
    protected JinaAITextEmbeddingServiceSettings createServiceSettings(String modelId, RateLimitSettings rateLimitSettings) {
        return new JinaAITextEmbeddingServiceSettings(modelId, null, null, null, null, false, rateLimitSettings);
    }

    @Override
    protected List<String> additionalImmutableFields() {
        return List.of(ServiceFields.SIMILARITY, ServiceFields.DIMENSIONS, ServiceFields.EMBEDDING_TYPE, ServiceFields.URL);
    }

    public void testFromMap_Persistent_AllFields_CreatesSettingsCorrectly() {
        testFromMap(randomIntBetween(1, 10_000), PERSISTENT);
    }

    public void testFromMap_Request_AllFields_CreatesSettingsCorrectly() {
        testFromMap(randomIntBetween(1, 10_000), REQUEST);
    }

    public void testFromMap_Request_NoDimensions_AllFields_CreatesSettingsCorrectly() {
        testFromMap(null, REQUEST);
    }

    private static void testFromMap(Integer dimensions, ConfigurationParseContext parseContext) {
        var similarity = randomSimilarityMeasure();
        var maxInputTokens = randomIntBetween(1, 10_000);
        var model = randomAlphanumericOfLength(8);
        var embeddingType = randomFrom(JinaAIEmbeddingType.values());
        var requestsPerMinute = randomIntBetween(1, 10_000);
        var settingsMap = buildServiceSettingsMap(model, similarity, dimensions, null, maxInputTokens, embeddingType, requestsPerMinute);

        boolean dimensionsSetByUser;
        if (parseContext == REQUEST) {
            dimensionsSetByUser = dimensions != null;
        } else {
            dimensionsSetByUser = randomBoolean();
            settingsMap.put(DIMENSIONS_SET_BY_USER, dimensionsSetByUser);
        }

        var serviceSettings = JinaAITextEmbeddingServiceSettings.fromMap(settingsMap, parseContext);

        assertThat(
            serviceSettings,
            is(
                new JinaAITextEmbeddingServiceSettings(
                    model,
                    similarity,
                    dimensions,
                    maxInputTokens,
                    embeddingType,
                    dimensionsSetByUser,
                    new RateLimitSettings(requestsPerMinute)
                )
            )
        );
    }

    public void testFromMap_InvalidEmbeddingType_ThrowsError() {
        var embeddingType = "invalid";
        var thrownException = expectThrows(
            IllegalArgumentException.class,
            () -> JinaAITextEmbeddingServiceSettings.fromMap(
                new HashMap<>(Map.of(MODEL_ID, TEST_MODEL_ID, EMBEDDING_TYPE, embeddingType)),
                randomFrom(ConfigurationParseContext.values())
            )
        );

        assertThat(
            thrownException.getMessage(),
            endsWith(Strings.format("[%s] failed to parse field [%s]", ModelConfigurations.SERVICE_SETTINGS, EMBEDDING_TYPE))
        );
        assertThat(
            thrownException.getCause().getMessage(),
            is(Strings.format("Invalid value [%s]; expected one of [float, bit, binary]", embeddingType))
        );
    }

    public void testFromMap_InvalidSimilarity_ThrowsError() {
        var similarity = "by_size";
        var thrownException = expectThrows(
            IllegalArgumentException.class,
            () -> JinaAITextEmbeddingServiceSettings.fromMap(
                new HashMap<>(Map.of(MODEL_ID, TEST_MODEL_ID, SIMILARITY, similarity)),
                randomFrom(ConfigurationParseContext.values())
            )
        );

        assertThat(
            thrownException.getMessage(),
            endsWith(Strings.format("[%s] failed to parse field [%s]", ModelConfigurations.SERVICE_SETTINGS, SIMILARITY))
        );
        assertThat(
            thrownException.getCause().getMessage(),
            is(Strings.format("Invalid value [%s]; expected one of [cosine, dot_product, l2_norm]", similarity))
        );
    }

    public void testFromMap_nonPositiveDimensions_ThrowsError() {
        var dimensions = randomIntBetween(-5, 0);
        var thrownException = expectThrows(
            IllegalArgumentException.class,
            () -> JinaAITextEmbeddingServiceSettings.fromMap(
                new HashMap<>(Map.of(MODEL_ID, TEST_MODEL_ID, DIMENSIONS, dimensions)),
                randomFrom(ConfigurationParseContext.values())
            )
        );

        assertThat(
            thrownException.getMessage(),
            endsWith(Strings.format("[%s] failed to parse field [%s]", ModelConfigurations.SERVICE_SETTINGS, DIMENSIONS))
        );
        assertThat(
            thrownException.getCause().getMessage(),
            is(
                Strings.format(
                    "[%s] Invalid value [%d]. [%s] must be a positive integer",
                    ModelConfigurations.SERVICE_SETTINGS,
                    dimensions,
                    DIMENSIONS
                )
            )
        );
    }

    public void testFromMap_Request_RejectsMultimodalModelField() {
        var e = expectThrows(
            XContentParseException.class,
            () -> JinaAITextEmbeddingServiceSettings.fromMap(
                new HashMap<>(Map.of(MODEL_ID, TEST_MODEL_ID, MULTIMODAL_MODEL, true)),
                REQUEST
            )
        );
        assertThat(
            e.getMessage(),
            endsWith(Strings.format("[%s] unknown field [%s]", ModelConfigurations.SERVICE_SETTINGS, MULTIMODAL_MODEL))
        );
    }

    public void testFromMap_Persistent_IgnoresMultimodalModelField() {
        var settingsMap = new HashMap<String, Object>(Map.of(MODEL_ID, TEST_MODEL_ID, MULTIMODAL_MODEL, true));
        var serviceSettings = JinaAITextEmbeddingServiceSettings.fromMap(settingsMap, PERSISTENT);

        assertThat(serviceSettings.isMultimodal(), is(false));
    }

    public void testUpdateServiceSettings_MutableFields_AreUpdated() {
        var settingsMap = new HashMap<String, Object>();
        settingsMap.put(MAX_INPUT_TOKENS, TEST_MAX_INPUT_TOKENS);
        settingsMap.put(RateLimitSettings.FIELD_NAME, new HashMap<>(Map.of(RateLimitSettings.REQUESTS_PER_MINUTE_FIELD, TEST_RATE_LIMIT)));
        var originalServiceSettings = new JinaAITextEmbeddingServiceSettings(
            INITIAL_TEST_MODEL_ID,
            INITIAL_TEST_SIMILARITY,
            INITIAL_TEST_DIMENSIONS,
            INITIAL_TEST_MAX_INPUT_TOKENS,
            INITIAL_TEST_EMBEDDING_TYPE,
            INITIAL_TEST_DIMENSIONS_SET_BY_USER,
            new RateLimitSettings(INITIAL_TEST_RATE_LIMIT)
        );
        var updatedServiceSettings = originalServiceSettings.updateServiceSettings(settingsMap);

        assertThat(
            updatedServiceSettings,
            is(
                new JinaAITextEmbeddingServiceSettings(
                    INITIAL_TEST_MODEL_ID,
                    INITIAL_TEST_SIMILARITY,
                    INITIAL_TEST_DIMENSIONS,
                    TEST_MAX_INPUT_TOKENS,
                    INITIAL_TEST_EMBEDDING_TYPE,
                    INITIAL_TEST_DIMENSIONS_SET_BY_USER,
                    new RateLimitSettings(TEST_RATE_LIMIT)
                )
            )
        );
    }

    public void testUpdateServiceSettings_RateLimitOmitted_KeepsExistingRateLimit() {
        var settingsMap = new HashMap<String, Object>();
        settingsMap.put(MAX_INPUT_TOKENS, TEST_MAX_INPUT_TOKENS);
        var originalServiceSettings = new JinaAITextEmbeddingServiceSettings(
            INITIAL_TEST_MODEL_ID,
            INITIAL_TEST_SIMILARITY,
            INITIAL_TEST_DIMENSIONS,
            INITIAL_TEST_MAX_INPUT_TOKENS,
            INITIAL_TEST_EMBEDDING_TYPE,
            INITIAL_TEST_DIMENSIONS_SET_BY_USER,
            new RateLimitSettings(INITIAL_TEST_RATE_LIMIT)
        );

        assertThat(
            originalServiceSettings.updateServiceSettings(settingsMap),
            is(
                new JinaAITextEmbeddingServiceSettings(
                    INITIAL_TEST_MODEL_ID,
                    INITIAL_TEST_SIMILARITY,
                    INITIAL_TEST_DIMENSIONS,
                    TEST_MAX_INPUT_TOKENS,
                    INITIAL_TEST_EMBEDDING_TYPE,
                    INITIAL_TEST_DIMENSIONS_SET_BY_USER,
                    new RateLimitSettings(INITIAL_TEST_RATE_LIMIT)
                )
            )
        );
    }

    public void testUpdateServiceSettings_ExplicitNullMaxInputTokens_ClearsField() {
        var settingsMap = new HashMap<String, Object>();
        settingsMap.put(MAX_INPUT_TOKENS, null);
        var originalServiceSettings = new JinaAITextEmbeddingServiceSettings(
            INITIAL_TEST_MODEL_ID,
            INITIAL_TEST_SIMILARITY,
            INITIAL_TEST_DIMENSIONS,
            INITIAL_TEST_MAX_INPUT_TOKENS,
            INITIAL_TEST_EMBEDDING_TYPE,
            INITIAL_TEST_DIMENSIONS_SET_BY_USER,
            new RateLimitSettings(INITIAL_TEST_RATE_LIMIT)
        );

        assertThat(
            originalServiceSettings.updateServiceSettings(settingsMap),
            is(
                new JinaAITextEmbeddingServiceSettings(
                    INITIAL_TEST_MODEL_ID,
                    INITIAL_TEST_SIMILARITY,
                    INITIAL_TEST_DIMENSIONS,
                    null,
                    INITIAL_TEST_EMBEDDING_TYPE,
                    INITIAL_TEST_DIMENSIONS_SET_BY_USER,
                    new RateLimitSettings(INITIAL_TEST_RATE_LIMIT)
                )
            )
        );
    }

    public void testUpdateServiceSettings_NonPositiveMaxInputTokens_ThrowsException() {
        var nonPositiveMaxInputTokens = randomIntBetween(-5, 0);
        var serviceSettings = new JinaAITextEmbeddingServiceSettings(
            INITIAL_TEST_MODEL_ID,
            INITIAL_TEST_SIMILARITY,
            INITIAL_TEST_DIMENSIONS,
            INITIAL_TEST_MAX_INPUT_TOKENS,
            INITIAL_TEST_EMBEDDING_TYPE,
            INITIAL_TEST_DIMENSIONS_SET_BY_USER,
            new RateLimitSettings(INITIAL_TEST_RATE_LIMIT)
        );

        var e = expectThrows(
            XContentParseException.class,
            () -> serviceSettings.updateServiceSettings(new HashMap<>(Map.of(MAX_INPUT_TOKENS, nonPositiveMaxInputTokens)))
        );
        assertThat(
            e.getMessage(),
            endsWith(Strings.format("[%s] failed to parse field [%s]", ModelConfigurations.SERVICE_SETTINGS, MAX_INPUT_TOKENS))
        );
        assertThat(
            e.getCause().getMessage(),
            is(
                Strings.format(
                    "[%s] Invalid value [%d]. [%s] must be a positive integer",
                    ModelConfigurations.SERVICE_SETTINGS,
                    nonPositiveMaxInputTokens,
                    MAX_INPUT_TOKENS
                )
            )
        );
    }

    public void testToXContent_WritesAllValues() throws IOException {
        var serviceSettings = new JinaAITextEmbeddingServiceSettings(
            TEST_MODEL_ID,
            TEST_SIMILARITY,
            TEST_DIMENSIONS,
            TEST_MAX_INPUT_TOKENS,
            TEST_EMBEDDING_TYPE,
            TEST_DIMENSIONS_SET_BY_USER,
            new RateLimitSettings(TEST_RATE_LIMIT)
        );

        XContentBuilder builder = XContentFactory.contentBuilder(XContentType.JSON);
        serviceSettings.toXContent(builder, null);
        String xContentResult = Strings.toString(builder);
        assertThat(
            xContentResult,
            equalToIgnoringWhitespaceInJsonString(
                Strings.format(
                    """
                        {
                            "model_id": "%s",
                            "rate_limit": {
                                "requests_per_minute": %d
                            },
                            "dimensions": %d,
                            "embedding_type": "%s",
                            "max_input_tokens": %d,
                            "similarity": "%s",
                            "dimensions_set_by_user": %b
                        }
                        """,
                    TEST_MODEL_ID,
                    TEST_RATE_LIMIT,
                    TEST_DIMENSIONS,
                    TEST_EMBEDDING_TYPE,
                    TEST_MAX_INPUT_TOKENS,
                    TEST_SIMILARITY,
                    TEST_DIMENSIONS_SET_BY_USER
                )
            )
        );
    }

    public void testToXContentFragmentOfExposedFields_WritesAllValues() throws IOException {
        var serviceSettings = new JinaAITextEmbeddingServiceSettings(
            TEST_MODEL_ID,
            TEST_SIMILARITY,
            TEST_DIMENSIONS,
            TEST_MAX_INPUT_TOKENS,
            TEST_EMBEDDING_TYPE,
            TEST_DIMENSIONS_SET_BY_USER,
            new RateLimitSettings(TEST_RATE_LIMIT)
        );

        XContentBuilder builder = XContentFactory.contentBuilder(XContentType.JSON);
        builder.startObject();
        serviceSettings.toXContentFragmentOfExposedFields(builder, null);
        builder.endObject();
        String xContentResult = Strings.toString(builder);
        assertThat(xContentResult, equalToIgnoringWhitespaceInJsonString(Strings.format("""
            {
                "model_id": "%s",
                "rate_limit": {
                    "requests_per_minute": %d
                },
                "dimensions": %d,
                "embedding_type": "%s",
                "max_input_tokens": %d,
                "similarity": "%s"
            }
            """, TEST_MODEL_ID, TEST_RATE_LIMIT, TEST_DIMENSIONS, TEST_EMBEDDING_TYPE, TEST_MAX_INPUT_TOKENS, TEST_SIMILARITY)));
    }

    public void testUpdate() {
        var settings = createRandom();
        var similarity = randomSimilarityMeasure();
        var dimensions = randomIntBetween(32, 256);

        var newSettings = settings.update(similarity, dimensions);

        var expectedSettings = new JinaAITextEmbeddingServiceSettings(
            settings.modelId(),
            similarity,
            dimensions,
            settings.maxInputTokens(),
            settings.getEmbeddingType(),
            settings.dimensionsSetByUser(),
            settings.url(),
            settings.rateLimitSettings()
        );

        assertThat(newSettings, is(expectedSettings));
    }

    public void testFromMap_WithUrl_ParsesUrl() {
        var url = "https://my-host.example.com/v1/embeddings";
        var settingsMap = new HashMap<String, Object>(Map.of(MODEL_ID, TEST_MODEL_ID, ServiceFields.URL, url));

        var serviceSettings = JinaAITextEmbeddingServiceSettings.fromMap(settingsMap, randomFrom(ConfigurationParseContext.values()));

        assertThat(serviceSettings.url(), is(URI.create(url)));
    }

    public void testFromMap_WithoutUrl_UrlIsNull() {
        var settingsMap = new HashMap<String, Object>(Map.of(MODEL_ID, TEST_MODEL_ID));

        var serviceSettings = JinaAITextEmbeddingServiceSettings.fromMap(settingsMap, randomFrom(ConfigurationParseContext.values()));

        assertNull(serviceSettings.url());
    }

    public void testFromMap_InvalidUrl_ThrowsError() {
        var settingsMap = new HashMap<String, Object>(Map.of(MODEL_ID, TEST_MODEL_ID, ServiceFields.URL, "^^^"));

        var exception = expectThrows(
            Exception.class,
            () -> JinaAITextEmbeddingServiceSettings.fromMap(settingsMap, ConfigurationParseContext.REQUEST)
        );

        assertThat(ExceptionsHelper.stackTrace(exception), containsString("^^^"));
    }

    public void testToXContent_WithUrl_WritesUrl() throws IOException {
        var url = "https://my-host.example.com/v1/embeddings";
        var serviceSettings = new JinaAITextEmbeddingServiceSettings(
            TEST_MODEL_ID,
            null,
            null,
            null,
            TEST_EMBEDDING_TYPE,
            false,
            URI.create(url),
            new RateLimitSettings(TEST_RATE_LIMIT)
        );

        XContentBuilder builder = XContentFactory.contentBuilder(XContentType.JSON);
        serviceSettings.toXContent(builder, null);

        assertThat(Strings.toString(builder), containsString("\"url\":\"" + url + "\""));
    }

    @Override
    protected Writeable.Reader<JinaAITextEmbeddingServiceSettings> instanceReader() {
        return JinaAITextEmbeddingServiceSettings::new;
    }

    @Override
    protected JinaAITextEmbeddingServiceSettings createTestInstance() {
        return createRandom();
    }

    @Override
    protected JinaAITextEmbeddingServiceSettings mutateInstance(JinaAITextEmbeddingServiceSettings instance) throws IOException {
        var modelId = instance.modelId();
        var rateLimitSettings = instance.rateLimitSettings();
        var similarity = instance.similarity();
        var dimensions = instance.dimensions();
        var maxInputTokens = instance.maxInputTokens();
        var embeddingType = instance.getEmbeddingType();
        var dimensionsSetByUser = instance.dimensionsSetByUser();
        var url = instance.url();
        switch (randomInt(7)) {
            case 0 -> modelId = randomValueOtherThan(modelId, () -> randomAlphaOfLength(15));
            case 1 -> rateLimitSettings = randomValueOtherThan(rateLimitSettings, RateLimitSettingsTests::createRandom);
            case 2 -> similarity = randomValueOtherThan(similarity, () -> randomFrom(randomSimilarityMeasure(), null));
            case 3 -> dimensions = randomValueOtherThan(dimensions, ESTestCase::randomNonNegativeIntOrNull);
            case 4 -> maxInputTokens = randomValueOtherThan(maxInputTokens, () -> randomFrom(randomIntBetween(128, 256), null));
            case 5 -> embeddingType = randomValueOtherThan(embeddingType, () -> randomFrom(JinaAIEmbeddingType.values()));
            case 6 -> dimensionsSetByUser = dimensionsSetByUser == false;
            case 7 -> url = randomValueOtherThan(url, () -> randomBoolean() ? null : randomUrl());
            default -> throw new AssertionError("Illegal randomisation branch");
        }

        return new JinaAITextEmbeddingServiceSettings(
            modelId,
            similarity,
            dimensions,
            maxInputTokens,
            embeddingType,
            dimensionsSetByUser,
            url,
            rateLimitSettings
        );
    }

    @Override
    protected JinaAITextEmbeddingServiceSettings mutateInstanceForVersion(
        JinaAITextEmbeddingServiceSettings instance,
        TransportVersion version
    ) {
        // default to a null embedding type if node is on a version before embedding type was introduced
        var embeddingType = version.supports(JINA_AI_EMBEDDING_TYPE_SUPPORT_ADDED) ? instance.getEmbeddingType() : null;
        var dimensionsSetByUser = version.supports(JINA_AI_EMBEDDING_DIMENSIONS_SUPPORT_ADDED) && instance.dimensionsSetByUser();
        // default to a null url if node is on a version before custom url support was introduced
        var url = version.supports(JINA_AI_CUSTOM_URL_SUPPORT_ADDED) ? instance.url() : null;

        return new JinaAITextEmbeddingServiceSettings(
            instance.modelId(),
            instance.similarity(),
            instance.dimensions(),
            instance.maxInputTokens(),
            embeddingType,
            dimensionsSetByUser,
            url,
            instance.rateLimitSettings()
        );
    }

    @Override
    protected NamedWriteableRegistry getNamedWriteableRegistry() {
        List<NamedWriteableRegistry.Entry> entries = new ArrayList<>();
        entries.addAll(new MlInferenceNamedXContentProvider().getNamedWriteables());
        entries.addAll(InferenceNamedWriteablesProvider.getNamedWriteables());
        return new NamedWriteableRegistry(entries);
    }

    public static Map<String, Object> buildServiceSettingsMap(
        @Nullable String modelId,
        @Nullable SimilarityMeasure similarity,
        @Nullable Integer dimensions,
        @Nullable Boolean dimensionsSetByUser,
        @Nullable Integer maxInputTokens,
        @Nullable JinaAIEmbeddingType embeddingType,
        @Nullable Integer rateLimit
    ) {
        var map = new HashMap<String, Object>();
        if (modelId != null) {
            map.put(MODEL_ID, modelId);
        }
        if (similarity != null) {
            map.put(SIMILARITY, similarity.toString());
        }
        if (dimensions != null) {
            map.put(DIMENSIONS, dimensions);
        }
        if (dimensionsSetByUser != null) {
            map.put(DIMENSIONS_SET_BY_USER, dimensionsSetByUser);
        }
        if (maxInputTokens != null) {
            map.put(MAX_INPUT_TOKENS, maxInputTokens);
        }
        if (embeddingType != null) {
            map.put(EMBEDDING_TYPE, embeddingType.toString());
        }
        if (rateLimit != null) {
            map.put(RateLimitSettings.FIELD_NAME, new HashMap<>(Map.of(RateLimitSettings.REQUESTS_PER_MINUTE_FIELD, rateLimit)));
        }
        return map;
    }
}
