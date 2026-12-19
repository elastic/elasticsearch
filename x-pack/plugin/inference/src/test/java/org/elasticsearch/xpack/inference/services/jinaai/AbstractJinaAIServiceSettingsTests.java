/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.services.jinaai;

import org.elasticsearch.common.Strings;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.inference.ModelConfigurations;
import org.elasticsearch.inference.ServiceSettings;
import org.elasticsearch.xcontent.XContentParseException;
import org.elasticsearch.xpack.core.ml.AbstractBWCWireSerializationTestCase;
import org.elasticsearch.xpack.inference.services.ConfigurationParseContext;
import org.elasticsearch.xpack.inference.services.ServiceFields;
import org.elasticsearch.xpack.inference.services.settings.DefaultSecretSettings;
import org.elasticsearch.xpack.inference.services.settings.RateLimitSettings;

import java.net.URI;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.endsWith;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.startsWith;

/**
 * Base test case for the JinaAI service-settings classes. Holds the assertions for the fields common to every JinaAI task (model
 * identity and rate limiting) so they are exercised once for each task type instead of being duplicated in every concrete settings
 * test. Task-specific tests live in the concrete subclasses.
 */
public abstract class AbstractJinaAIServiceSettingsTests<T extends ServiceSettings> extends AbstractBWCWireSerializationTestCase<T> {

    protected static final String TEST_MODEL_ID = "test-model";
    protected static final String INITIAL_TEST_MODEL_ID = "initial-model";

    protected static final int TEST_RATE_LIMIT = 500;
    protected static final int INITIAL_TEST_RATE_LIMIT = 100;
    protected static final int DEFAULT_RATE_LIMIT = 2000;

    /**
     * Parses a settings instance from a settings map, mirroring the concrete subclass's {@code fromMap} entry point.
     */
    protected abstract T fromMap(Map<String, Object> map, ConfigurationParseContext context);

    /**
     * Builds a settings map populated with only the common fields, leaving any task-specific fields unset.
     */
    protected abstract Map<String, Object> buildCommonServiceSettingsMap(@Nullable String modelId, @Nullable Integer rateLimit);

    /**
     * Builds a settings map containing only the common JinaAI fields (model_id and rate_limit), omitting any that are {@code null}.
     */
    public static Map<String, Object> buildServiceSettingsMap(@Nullable String modelId, @Nullable Integer rateLimit) {
        var map = new HashMap<String, Object>();
        if (modelId != null) {
            map.put(ServiceFields.MODEL_ID, modelId);
        }
        if (rateLimit != null) {
            map.put(RateLimitSettings.FIELD_NAME, new HashMap<>(Map.of(RateLimitSettings.REQUESTS_PER_MINUTE_FIELD, rateLimit)));
        }
        return map;
    }

    /**
     * Creates a settings instance with the given common fields and defaults for any task-specific fields.
     */
    protected abstract T createServiceSettings(String modelId, @Nullable URI url, RateLimitSettings rateLimitSettings);

    /**
     * Creates a settings instance without a custom url, see {@link #createServiceSettings(String, URI, RateLimitSettings)}.
     */
    protected final T createServiceSettings(String modelId, RateLimitSettings rateLimitSettings) {
        return createServiceSettings(modelId, null, rateLimitSettings);
    }

    /**
     * The task-specific immutable fields an update request must reject, in addition to the common {@code model_id} field. Subclasses
     * override this when they declare additional immutable fields.
     */
    protected List<String> additionalImmutableFields() {
        return List.of();
    }

    public void testFromMap_RequestContext_IgnoresApiKey() {
        var map = buildCommonServiceSettingsMap(TEST_MODEL_ID, TEST_RATE_LIMIT);
        map.put(DefaultSecretSettings.API_KEY, "my-api-key");

        // The api_key field is declared as a no-op in the request parser; must not throw.
        var serviceSettings = fromMap(map, ConfigurationParseContext.REQUEST);

        assertThat(serviceSettings, is(createServiceSettings(TEST_MODEL_ID, new RateLimitSettings(TEST_RATE_LIMIT))));
    }

    public void testFromMap_OnlyMandatoryFields_UsesDefaultValues_Success() {
        var serviceSettings = fromMap(buildCommonServiceSettingsMap(TEST_MODEL_ID, null), randomFrom(ConfigurationParseContext.values()));

        assertThat(serviceSettings, is(createServiceSettings(TEST_MODEL_ID, new RateLimitSettings(DEFAULT_RATE_LIMIT))));
    }

    public void testFromMap_EmptyRateLimitObject_UsesDefaultValue() {
        var map = buildCommonServiceSettingsMap(TEST_MODEL_ID, null);
        map.put(RateLimitSettings.FIELD_NAME, new HashMap<>());

        var serviceSettings = fromMap(map, randomFrom(ConfigurationParseContext.values()));

        assertThat(serviceSettings, is(createServiceSettings(TEST_MODEL_ID, new RateLimitSettings(DEFAULT_RATE_LIMIT))));
    }

    public void testFromMap_NoModelId_ThrowsException() {
        var thrownException = expectThrows(
            IllegalArgumentException.class,
            () -> fromMap(buildCommonServiceSettingsMap(null, TEST_RATE_LIMIT), randomFrom(ConfigurationParseContext.values()))
        );

        assertThat(
            thrownException.getMessage(),
            is(
                Strings.format(
                    "[%s] does not contain the required setting [%s]",
                    ModelConfigurations.SERVICE_SETTINGS,
                    ServiceFields.MODEL_ID
                )
            )
        );
    }

    public void testUpdateServiceSettings_RateLimit_IsUpdated() {
        var originalServiceSettings = createServiceSettings(INITIAL_TEST_MODEL_ID, new RateLimitSettings(INITIAL_TEST_RATE_LIMIT));
        var updatedServiceSettings = originalServiceSettings.updateServiceSettings(
            new HashMap<>(Map.of(RateLimitSettings.FIELD_NAME, Map.of(RateLimitSettings.REQUESTS_PER_MINUTE_FIELD, TEST_RATE_LIMIT)))
        );

        assertThat(updatedServiceSettings, is(createServiceSettings(INITIAL_TEST_MODEL_ID, new RateLimitSettings(TEST_RATE_LIMIT))));
    }

    public void testUpdateServiceSettings_EmptyMap_DoesNotChangeSettings() {
        var originalServiceSettings = createServiceSettings(INITIAL_TEST_MODEL_ID, new RateLimitSettings(INITIAL_TEST_RATE_LIMIT));
        assertThat(originalServiceSettings.updateServiceSettings(new HashMap<>()), is(originalServiceSettings));
    }

    public void testUpdateServiceSettings_EmptyRateLimitObject_RevertsToDefault() {
        var originalServiceSettings = createServiceSettings(INITIAL_TEST_MODEL_ID, new RateLimitSettings(INITIAL_TEST_RATE_LIMIT));
        var updatedServiceSettings = originalServiceSettings.updateServiceSettings(
            new HashMap<>(Map.of(RateLimitSettings.FIELD_NAME, new HashMap<>()))
        );

        assertThat(updatedServiceSettings, is(createServiceSettings(INITIAL_TEST_MODEL_ID, new RateLimitSettings(DEFAULT_RATE_LIMIT))));
    }

    public void testUpdateServiceSettings_ExplicitNullRateLimit_RevertsToDefault() {
        var settingsMap = new HashMap<String, Object>();
        settingsMap.put(RateLimitSettings.FIELD_NAME, null);
        var originalServiceSettings = createServiceSettings(INITIAL_TEST_MODEL_ID, new RateLimitSettings(INITIAL_TEST_RATE_LIMIT));

        assertThat(
            originalServiceSettings.updateServiceSettings(settingsMap),
            is(createServiceSettings(INITIAL_TEST_MODEL_ID, new RateLimitSettings(DEFAULT_RATE_LIMIT)))
        );
    }

    public void testUpdateServiceSettings_ApiKey_IsIgnored() {
        var originalServiceSettings = createServiceSettings(INITIAL_TEST_MODEL_ID, new RateLimitSettings(INITIAL_TEST_RATE_LIMIT));
        var updatedServiceSettings = originalServiceSettings.updateServiceSettings(
            new HashMap<>(Map.of(DefaultSecretSettings.API_KEY, "secret-key"))
        );

        assertThat(updatedServiceSettings, is(originalServiceSettings));
    }

    /**
     * A url that is not a syntactically valid URI must be rejected when parsing, with an error that names the offending field.
     */
    public void testFromMap_InvalidUrl_ThrowsException() {
        var invalidUrl = "^^^";
        var map = buildCommonServiceSettingsMap(TEST_MODEL_ID, TEST_RATE_LIMIT);
        map.put(ServiceFields.URL, invalidUrl);

        var thrownException = expectThrows(
            XContentParseException.class,
            () -> fromMap(map, randomFrom(ConfigurationParseContext.values()))
        );

        assertThat(thrownException.getMessage(), endsWith("[service_settings] failed to parse field [url]"));
        assertThat(thrownException.getCause(), instanceOf(IllegalArgumentException.class));
        assertThat(
            thrownException.getCause().getMessage(),
            startsWith("[service_settings] Invalid url [" + invalidUrl + "] received for field [url]. Error: unable to parse url [")
        );
    }

    /**
     * The url cannot be changed by an update, so every update must carry the existing value over to the new settings instance.
     */
    public void testUpdateServiceSettings_KeepsUrl() {
        var url = URI.create("https://my-host.example.com/v1/endpoint");
        var originalServiceSettings = createServiceSettings(INITIAL_TEST_MODEL_ID, url, new RateLimitSettings(INITIAL_TEST_RATE_LIMIT));

        var updatedServiceSettings = originalServiceSettings.updateServiceSettings(buildCommonServiceSettingsMap(null, TEST_RATE_LIMIT));

        assertThat(updatedServiceSettings, is(createServiceSettings(INITIAL_TEST_MODEL_ID, url, new RateLimitSettings(TEST_RATE_LIMIT))));
        assertThat(((JinaAIServiceSettings) updatedServiceSettings).url(), is(url));
    }

    public void testUpdateServiceSettings_GivenImmutableFields_ThrowsException() {
        var serviceSettings = createServiceSettings(INITIAL_TEST_MODEL_ID, new RateLimitSettings(INITIAL_TEST_RATE_LIMIT));

        var immutableFields = new ArrayList<>(List.of(ServiceFields.MODEL_ID, ServiceFields.URL));
        immutableFields.addAll(additionalImmutableFields());
        for (String immutableField : immutableFields) {
            var e = expectThrows(
                XContentParseException.class,
                () -> serviceSettings.updateServiceSettings(new HashMap<>(Map.of(immutableField, "value")))
            );
            assertThat(
                e.getMessage(),
                endsWith(Strings.format("[%s] unknown field [%s]", ModelConfigurations.SERVICE_SETTINGS, immutableField))
            );
        }
    }
}
