/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.services.googlevertexai.completion;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.ValidationException;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Strings;
import org.elasticsearch.xpack.inference.services.ConfigurationParseContext;
import org.elasticsearch.xpack.inference.services.InferenceSettingsTestCase;
import org.elasticsearch.xpack.inference.services.googlevertexai.GoogleModelGardenProvider;
import org.elasticsearch.xpack.inference.services.settings.RateLimitSettings;
import org.elasticsearch.xpack.inference.services.settings.RateLimitSettingsTests;

import java.io.IOException;
import java.net.URI;
import java.util.HashMap;
import java.util.Map;

import static org.elasticsearch.xpack.inference.services.ServiceFields.MODEL_ID;
import static org.elasticsearch.xpack.inference.services.ServiceFields.URL;
import static org.elasticsearch.xpack.inference.services.ServiceUtils.createOptionalUri;
import static org.elasticsearch.xpack.inference.services.ServiceUtils.createUri;
import static org.elasticsearch.xpack.inference.services.googlevertexai.GoogleVertexAiServiceFields.LOCATION;
import static org.elasticsearch.xpack.inference.services.googlevertexai.GoogleVertexAiServiceFields.PROJECT_ID;
import static org.elasticsearch.xpack.inference.services.googlevertexai.GoogleVertexAiServiceFields.PROVIDER_SETTING_NAME;
import static org.elasticsearch.xpack.inference.services.googlevertexai.GoogleVertexAiServiceFields.STREAMING_URL_SETTING_NAME;
import static org.elasticsearch.xpack.inference.services.googlevertexai.request.GoogleVertexAiUtils.ML_INFERENCE_GOOGLE_MODEL_GARDEN_ADDED;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.nullValue;

public class GoogleVertexAIChatCompletionServiceSettingsTests extends InferenceSettingsTestCase<
    GoogleVertexAiChatCompletionServiceSettings> {
    private static final String TEST_PROJECT_ID = "some-project-id";
    private static final String INITIAL_TEST_PROJECT_ID = "initial-project-id";

    private static final String TEST_LOCATION = "us-central1";
    private static final String INITIAL_TEST_LOCATION = "europe-west1";

    private static final String TEST_MODEL_ID = "some-model-id";
    private static final String INITIAL_TEST_MODEL_ID = "initial-model-id";

    private static final String TEST_URL = "https://www.test.com";
    private static final String INITIAL_TEST_URL = "https://www.initial-test.com";

    private static final String TEST_STREAMING_URL = "https://www.test-streaming.com";
    private static final String INITIAL_TEST_STREAMING_URL = "https://www.initial-test-streaming.com";

    private static final Integer TEST_RATE_LIMIT = 10;
    private static final Integer INITIAL_TEST_RATE_LIMIT = 20;
    private static final Integer DEFAULT_RATE_LIMIT = 1000;

    @Override
    protected Writeable.Reader<GoogleVertexAiChatCompletionServiceSettings> instanceReader() {
        return GoogleVertexAiChatCompletionServiceSettings::new;
    }

    @Override
    protected GoogleVertexAiChatCompletionServiceSettings fromMutableMap(Map<String, Object> mutableMap) {
        return GoogleVertexAiChatCompletionServiceSettings.fromMap(mutableMap, ConfigurationParseContext.PERSISTENT);
    }

    @Override
    protected GoogleVertexAiChatCompletionServiceSettings mutateInstanceForVersion(
        GoogleVertexAiChatCompletionServiceSettings instance,
        TransportVersion version
    ) {
        if (version.supports(ML_INFERENCE_GOOGLE_MODEL_GARDEN_ADDED)) {
            return instance;
        } else {
            return new GoogleVertexAiChatCompletionServiceSettings(
                instance.projectId(),
                instance.location(),
                instance.modelId(),
                null,
                null,
                null,
                instance.rateLimitSettings()
            );
        }
    }

    public void testFromMapGoogleVertexAi_NoProvider_Success() {
        assertFromMapGoogleVertexAi_Success(
            buildServiceSettingsMap(TEST_PROJECT_ID, TEST_LOCATION, TEST_MODEL_ID, null, null, null, TEST_RATE_LIMIT)
        );
    }

    public void testFromMapGoogleVertexAi_ProviderGoogle_Success() {
        assertFromMapGoogleVertexAi_Success(
            buildServiceSettingsMap(
                TEST_PROJECT_ID,
                TEST_LOCATION,
                TEST_MODEL_ID,
                null,
                null,
                GoogleModelGardenProvider.GOOGLE.toString(),
                TEST_RATE_LIMIT
            )
        );
    }

    public void testFromMapGoogleVertexAi_NoRateLimitInMap_UsesDefaultRateLimit_Success() {
        GoogleVertexAiChatCompletionServiceSettings settings = GoogleVertexAiChatCompletionServiceSettings.fromMap(
            buildServiceSettingsMap(TEST_PROJECT_ID, TEST_LOCATION, TEST_MODEL_ID, null, null, null, null),
            ConfigurationParseContext.REQUEST
        );
        assertThat(
            settings,
            is(
                new GoogleVertexAiChatCompletionServiceSettings(
                    TEST_PROJECT_ID,
                    TEST_LOCATION,
                    TEST_MODEL_ID,
                    null,
                    null,
                    GoogleModelGardenProvider.GOOGLE,
                    new RateLimitSettings(DEFAULT_RATE_LIMIT)
                )
            )
        );
    }

    private static void assertFromMapGoogleVertexAi_Success(Map<String, Object> settingsMap) {
        GoogleVertexAiChatCompletionServiceSettings settings = GoogleVertexAiChatCompletionServiceSettings.fromMap(
            settingsMap,
            ConfigurationParseContext.REQUEST
        );
        assertThat(
            settings,
            is(
                new GoogleVertexAiChatCompletionServiceSettings(
                    TEST_PROJECT_ID,
                    TEST_LOCATION,
                    TEST_MODEL_ID,
                    null,
                    null,
                    GoogleModelGardenProvider.GOOGLE,
                    new RateLimitSettings(TEST_RATE_LIMIT)
                )
            )
        );
    }

    public void testFromMapGoogleVertexAi_BothUrlsPresent_Success() {
        assertFromMapGoogleVertexAiWithUrls_Success(TEST_PROJECT_ID, TEST_LOCATION, TEST_MODEL_ID, TEST_URL, TEST_STREAMING_URL, null);
    }

    public void testFromMapGoogleVertexAi_OnlyUrlPresent_Failure() {
        assertOnlyOneUrlFailure(TEST_URL, null, null);
    }

    public void testFromMapGoogleVertexAi_OnlyStreamingUrlPresent_Failure() {
        assertOnlyOneUrlFailure(null, TEST_STREAMING_URL, null);
    }

    public void testFromMapGoogleVertexAi_GoogleProvider_OnlyUrlPresent_Failure() {
        assertOnlyOneUrlFailure(TEST_URL, null, GoogleModelGardenProvider.GOOGLE.toString());
    }

    public void testFromMapGoogleVertexAi_GoogleProvider_OnlyStreamingUrlPresent_Failure() {
        assertOnlyOneUrlFailure(null, TEST_STREAMING_URL, GoogleModelGardenProvider.GOOGLE.toString());
    }

    /**
     * Google Vertex AI serves non-streaming and streaming requests from different URLs with different response formats,
     * so a single URL can't be reused for both request modes. This holds even if project_id and model_id are provided.
     */
    private static void assertOnlyOneUrlFailure(String url, String streamingUrl, String provider) {
        assertValidationFailure(
            buildServiceSettingsMap(TEST_PROJECT_ID, TEST_LOCATION, TEST_MODEL_ID, url, streamingUrl, provider, null),
            Strings.format("""
                Validation Failed: 1: For Google Vertex AI models, [url] and [streaming_url] must either both be provided \
                or both be omitted. Provided values: [url] is [%s], [streaming_url] is [%s];""", url, streamingUrl)
        );
    }

    /**
     * Google Vertex AI models can target endpoints which can't be built from project_id, location and model_id
     * (e.g. multi-region endpoints such as aiplatform.eu.rep.googleapis.com) by providing the URLs directly.
     */
    private static void assertFromMapGoogleVertexAiWithUrls_Success(
        String projectId,
        String location,
        String modelId,
        String url,
        String streamingUrl,
        String provider
    ) {
        GoogleVertexAiChatCompletionServiceSettings settings = GoogleVertexAiChatCompletionServiceSettings.fromMap(
            buildServiceSettingsMap(projectId, location, modelId, url, streamingUrl, provider, TEST_RATE_LIMIT),
            ConfigurationParseContext.REQUEST
        );
        assertThat(
            settings,
            is(
                new GoogleVertexAiChatCompletionServiceSettings(
                    projectId,
                    location,
                    modelId,
                    url == null ? null : createUri(url),
                    streamingUrl == null ? null : createUri(streamingUrl),
                    GoogleModelGardenProvider.GOOGLE,
                    new RateLimitSettings(TEST_RATE_LIMIT)
                )
            )
        );
    }

    public void testFromMapGoogleModelGarden_Success() {
        GoogleVertexAiChatCompletionServiceSettings settings = GoogleVertexAiChatCompletionServiceSettings.fromMap(
            buildServiceSettingsMap(
                null,
                null,
                null,
                TEST_URL,
                TEST_STREAMING_URL,
                GoogleModelGardenProvider.ANTHROPIC.toString(),
                TEST_RATE_LIMIT
            ),
            ConfigurationParseContext.REQUEST
        );
        assertThat(
            settings,
            is(
                new GoogleVertexAiChatCompletionServiceSettings(
                    null,
                    null,
                    null,
                    createUri(TEST_URL),
                    createUri(TEST_STREAMING_URL),
                    GoogleModelGardenProvider.ANTHROPIC,
                    new RateLimitSettings(TEST_RATE_LIMIT)
                )
            )
        );
    }

    public void testFromMapGoogleVertexAi_OnlyUrls_NoProvider_Success() {
        assertFromMapGoogleVertexAiWithUrls_Success(null, null, null, TEST_URL, TEST_STREAMING_URL, null);
    }

    public void testFromMapGoogleVertexAi_OnlyUrls_GoogleProvider_Success() {
        assertFromMapGoogleVertexAiWithUrls_Success(
            null,
            null,
            null,
            TEST_URL,
            TEST_STREAMING_URL,
            GoogleModelGardenProvider.GOOGLE.toString()
        );
    }

    public void testFromMapGoogleVertexAi_NoUrlsNoProjectNoModel_Failure() {
        assertValidationFailure(
            buildServiceSettingsMap(null, TEST_LOCATION, null, null, null, GoogleModelGardenProvider.GOOGLE.toString(), null),
            Strings.format("""
                Validation Failed: 1: For Google Vertex AI models, you must provide either [url] and [streaming_url], \
                or [project_id] and [model_id]. Provided values: [project_id] is [%s], [model_id] is [%s];""", null, null)
        );
    }

    public void testFromMapGoogleModelGarden_NoUrl_Success() {
        GoogleVertexAiChatCompletionServiceSettings settings = GoogleVertexAiChatCompletionServiceSettings.fromMap(
            buildServiceSettingsMap(
                null,
                null,
                null,
                null,
                TEST_STREAMING_URL,
                GoogleModelGardenProvider.ANTHROPIC.toString(),
                TEST_RATE_LIMIT
            ),
            ConfigurationParseContext.REQUEST
        );
        assertThat(
            settings,
            is(
                new GoogleVertexAiChatCompletionServiceSettings(
                    null,
                    null,
                    null,
                    null,
                    createUri(TEST_STREAMING_URL),
                    GoogleModelGardenProvider.ANTHROPIC,
                    new RateLimitSettings(TEST_RATE_LIMIT)
                )
            )
        );
    }

    public void testFromMapGoogleModelGarden_NoStreamingUrl_Success() {
        GoogleVertexAiChatCompletionServiceSettings settings = GoogleVertexAiChatCompletionServiceSettings.fromMap(
            buildServiceSettingsMap(null, null, null, TEST_URL, null, GoogleModelGardenProvider.ANTHROPIC.toString(), TEST_RATE_LIMIT),
            ConfigurationParseContext.REQUEST
        );
        assertThat(
            settings,
            is(
                new GoogleVertexAiChatCompletionServiceSettings(
                    null,
                    null,
                    null,
                    createUri(TEST_URL),
                    null,
                    GoogleModelGardenProvider.ANTHROPIC,
                    new RateLimitSettings(TEST_RATE_LIMIT)
                )
            )
        );
    }

    public void testFromMapGoogleModelGarden_NoUrls_Failure() {
        assertValidationFailure(
            buildServiceSettingsMap(null, null, null, null, null, GoogleModelGardenProvider.ANTHROPIC.toString(), null),
            Strings.format(
                """
                    Validation Failed: 1: Google Model Garden [provider] is [%s]. Either [uri] or [streaming_uri] must be provided;""",
                GoogleModelGardenProvider.ANTHROPIC.toString()
            )
        );
    }

    public void testFromMapGoogleVertexAi_NoModel_Failure() {
        assertValidationFailure(buildServiceSettingsMap(TEST_PROJECT_ID, TEST_LOCATION, null, null, null, null, null), Strings.format("""
            Validation Failed: 1: For Google Vertex AI models, you must provide either [url] and [streaming_url], \
            or [project_id] and [model_id]. Provided values: [project_id] is [%s], [model_id] is [%s];""", TEST_PROJECT_ID, null));
    }

    public void testFromMapGoogleVertexAi_NoLocation_DefaultsToGlobalEndpoint() {
        GoogleVertexAiChatCompletionServiceSettings settings = GoogleVertexAiChatCompletionServiceSettings.fromMap(
            buildServiceSettingsMap(TEST_PROJECT_ID, null, TEST_MODEL_ID, null, null, null, TEST_RATE_LIMIT),
            ConfigurationParseContext.REQUEST
        );
        assertThat(
            settings,
            is(
                new GoogleVertexAiChatCompletionServiceSettings(
                    TEST_PROJECT_ID,
                    null,
                    TEST_MODEL_ID,
                    null,
                    null,
                    GoogleModelGardenProvider.GOOGLE,
                    new RateLimitSettings(TEST_RATE_LIMIT)
                )
            )
        );
        assertThat(settings.location(), is(nullValue()));
    }

    public void testFromMapGoogleVertexAi_NoProject_Failure() {
        assertValidationFailure(buildServiceSettingsMap(null, TEST_LOCATION, TEST_MODEL_ID, null, null, null, null), Strings.format("""
            Validation Failed: 1: For Google Vertex AI models, you must provide either [url] and [streaming_url], \
            or [project_id] and [model_id]. Provided values: [project_id] is [%s], [model_id] is [%s];""", null, TEST_MODEL_ID));
    }

    public void testFromMapGoogleVertexAi_EmptyLocation_Failure() {
        assertValidationFailure(
            buildServiceSettingsMap(TEST_PROJECT_ID, "", TEST_MODEL_ID, null, null, null, null),
            "Validation Failed: 1: [service_settings] Invalid value empty string. [location] must be a non-empty string;"
        );
    }

    public void testUpdateServiceSettings_GoogleVertexAi_AllFields_OnlyMutableFieldsAreUpdated() {
        var settingsMap = buildServiceSettingsMap(
            TEST_PROJECT_ID,
            TEST_LOCATION,
            TEST_MODEL_ID,
            TEST_URL,
            TEST_STREAMING_URL,
            GoogleModelGardenProvider.META.toString(),
            TEST_RATE_LIMIT
        );
        var originalServiceSettings = new GoogleVertexAiChatCompletionServiceSettings(
            INITIAL_TEST_PROJECT_ID,
            INITIAL_TEST_LOCATION,
            INITIAL_TEST_MODEL_ID,
            null,
            null,
            GoogleModelGardenProvider.GOOGLE,
            new RateLimitSettings(INITIAL_TEST_RATE_LIMIT)
        );
        var updatedServiceSettings = originalServiceSettings.updateServiceSettings(settingsMap);

        assertThat(
            updatedServiceSettings,
            is(
                new GoogleVertexAiChatCompletionServiceSettings(
                    INITIAL_TEST_PROJECT_ID,
                    INITIAL_TEST_LOCATION,
                    INITIAL_TEST_MODEL_ID,
                    null,
                    null,
                    GoogleModelGardenProvider.GOOGLE,
                    new RateLimitSettings(TEST_RATE_LIMIT)
                )
            )
        );
    }

    public void testUpdateServiceSettings_GoogleVertexAi_EmptyMap_DoesNotChangeSettings() {
        var originalServiceSettings = new GoogleVertexAiChatCompletionServiceSettings(
            INITIAL_TEST_PROJECT_ID,
            INITIAL_TEST_LOCATION,
            INITIAL_TEST_MODEL_ID,
            null,
            null,
            GoogleModelGardenProvider.GOOGLE,
            new RateLimitSettings(INITIAL_TEST_RATE_LIMIT)
        );
        var serviceSettings = originalServiceSettings.updateServiceSettings(new HashMap<>());

        assertThat(serviceSettings, is(originalServiceSettings));
    }

    public void testUpdateServiceSettings_GoogleModelGarden_AllFields_OnlyMutableFieldsAreUpdated() {
        var settingsMap = buildServiceSettingsMap(
            TEST_PROJECT_ID,
            TEST_LOCATION,
            TEST_MODEL_ID,
            TEST_URL,
            TEST_STREAMING_URL,
            GoogleModelGardenProvider.META.toString(),
            TEST_RATE_LIMIT
        );
        var originalServiceSettings = new GoogleVertexAiChatCompletionServiceSettings(
            null,
            null,
            null,
            createUri(INITIAL_TEST_URL),
            createUri(INITIAL_TEST_STREAMING_URL),
            GoogleModelGardenProvider.ANTHROPIC,
            new RateLimitSettings(INITIAL_TEST_RATE_LIMIT)
        );
        var updatedServiceSettings = originalServiceSettings.updateServiceSettings(settingsMap);

        assertThat(
            updatedServiceSettings,
            is(
                new GoogleVertexAiChatCompletionServiceSettings(
                    null,
                    null,
                    null,
                    createUri(INITIAL_TEST_URL),
                    createUri(INITIAL_TEST_STREAMING_URL),
                    GoogleModelGardenProvider.ANTHROPIC,
                    new RateLimitSettings(TEST_RATE_LIMIT)
                )
            )
        );
    }

    public void testUpdateServiceSettings_GoogleModelGarden_EmptyMap_DoesNotChangeSettings() {
        var originalServiceSettings = new GoogleVertexAiChatCompletionServiceSettings(
            null,
            null,
            null,
            createUri(INITIAL_TEST_URL),
            createUri(INITIAL_TEST_STREAMING_URL),
            GoogleModelGardenProvider.ANTHROPIC,
            new RateLimitSettings(INITIAL_TEST_RATE_LIMIT)
        );
        var serviceSettings = originalServiceSettings.updateServiceSettings(new HashMap<>());

        assertThat(serviceSettings, is(originalServiceSettings));
    }

    private static void assertValidationFailure(Map<String, Object> serviceSettingsMap, String expectedErrorMessage) {
        var thrownException = expectThrows(
            ValidationException.class,
            () -> GoogleVertexAiChatCompletionServiceSettings.fromMap(serviceSettingsMap, ConfigurationParseContext.REQUEST)
        );
        assertThat(thrownException.getMessage(), is(expectedErrorMessage));
    }

    @Override
    protected GoogleVertexAiChatCompletionServiceSettings createTestInstance() {
        return createRandom();
    }

    @Override
    protected GoogleVertexAiChatCompletionServiceSettings mutateInstance(GoogleVertexAiChatCompletionServiceSettings instance)
        throws IOException {
        var projectId = instance.projectId();
        var location = instance.location();
        var modelId = instance.modelId();
        var uri = instance.uri();
        var streamingUri = instance.streamingUri();
        var provider = instance.provider();
        var rateLimitSettings = instance.rateLimitSettings();

        switch (randomInt(6)) {
            case 0 -> projectId = randomValueOtherThan(projectId, () -> randomAlphaOfLengthOrNull(10));
            case 1 -> location = randomValueOtherThan(location, () -> randomAlphaOfLengthOrNull(10));
            case 2 -> modelId = randomValueOtherThan(modelId, () -> randomAlphaOfLengthOrNull(10));
            case 3 -> uri = randomValueOtherThan(uri, () -> createOptionalUri(randomOptionalString()));
            case 4 -> streamingUri = randomValueOtherThan(streamingUri, () -> createOptionalUri(randomOptionalString()));
            case 5 -> provider = randomValueOtherThan(provider, () -> randomFrom(GoogleModelGardenProvider.values()));
            case 6 -> rateLimitSettings = randomValueOtherThan(rateLimitSettings, RateLimitSettingsTests::createRandom);
            default -> throw new AssertionError("Illegal randomisation branch");
        }

        return new GoogleVertexAiChatCompletionServiceSettings(
            projectId,
            location,
            modelId,
            uri,
            streamingUri,
            provider,
            rateLimitSettings
        );
    }

    private static GoogleVertexAiChatCompletionServiceSettings createRandom() {
        return switch (randomInt(2)) {
            case 0 -> createRandomWithGoogleVertexAiSettings();
            case 1 -> createRandomWithGoogleVertexAiUrls();
            case 2 -> createRandomWithGoogleModelGardenSettings();
            default -> throw new AssertionError("Illegal randomisation branch");
        };
    }

    private static GoogleVertexAiChatCompletionServiceSettings createRandomWithGoogleVertexAiUrls() {
        return new GoogleVertexAiChatCompletionServiceSettings(
            randomOptionalString(),
            randomOptionalString(),
            randomOptionalString(),
            createUri(randomString()),
            createUri(randomString()),
            randomFrom(GoogleModelGardenProvider.GOOGLE, null),
            new RateLimitSettings(randomIntBetween(1, DEFAULT_RATE_LIMIT))
        );
    }

    private static GoogleVertexAiChatCompletionServiceSettings createRandomWithGoogleVertexAiSettings() {
        return new GoogleVertexAiChatCompletionServiceSettings(
            randomString(),
            randomOptionalString(),
            randomString(),
            null,
            null,
            randomFrom(GoogleModelGardenProvider.GOOGLE, null),
            new RateLimitSettings(randomIntBetween(1, DEFAULT_RATE_LIMIT))
        );
    }

    private static GoogleVertexAiChatCompletionServiceSettings createRandomWithGoogleModelGardenSettings() {
        URI optionalUri = createOptionalUri(randomOptionalString());
        return new GoogleVertexAiChatCompletionServiceSettings(
            randomOptionalString(),
            randomOptionalString(),
            randomOptionalString(),
            optionalUri,
            optionalUri == null ? createUri(randomString()) : createOptionalUri(randomOptionalString()),
            randomFrom(
                GoogleModelGardenProvider.ANTHROPIC,
                GoogleModelGardenProvider.META,
                GoogleModelGardenProvider.MISTRAL,
                GoogleModelGardenProvider.HUGGING_FACE,
                GoogleModelGardenProvider.AI21
            ),
            new RateLimitSettings(randomIntBetween(1, DEFAULT_RATE_LIMIT))
        );
    }

    private static Map<String, Object> buildServiceSettingsMap(
        @Nullable String projectId,
        @Nullable String locationId,
        @Nullable String modelId,
        @Nullable String url,
        @Nullable String streamingUrl,
        @Nullable String provider,
        @Nullable Integer rateLimit
    ) {
        HashMap<String, Object> map = new HashMap<>();
        if (projectId != null) {
            map.put(PROJECT_ID, projectId);
        }
        if (locationId != null) {
            map.put(LOCATION, locationId);
        }
        if (modelId != null) {
            map.put(MODEL_ID, modelId);
        }
        if (url != null) {
            map.put(URL, url);
        }
        if (streamingUrl != null) {
            map.put(STREAMING_URL_SETTING_NAME, streamingUrl);
        }
        if (provider != null) {
            map.put(PROVIDER_SETTING_NAME, provider);
        }
        if (rateLimit != null) {
            map.put(RateLimitSettings.FIELD_NAME, new HashMap<>(Map.of(RateLimitSettings.REQUESTS_PER_MINUTE_FIELD, rateLimit)));
        }
        return map;
    }
}
