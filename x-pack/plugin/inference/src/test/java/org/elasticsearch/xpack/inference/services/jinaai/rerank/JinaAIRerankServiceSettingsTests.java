/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.services.jinaai.rerank;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentFactory;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xpack.inference.services.ConfigurationParseContext;
import org.elasticsearch.xpack.inference.services.ServiceFields;
import org.elasticsearch.xpack.inference.services.jinaai.AbstractJinaAIServiceSettingsTests;
import org.elasticsearch.xpack.inference.services.settings.RateLimitSettings;
import org.elasticsearch.xpack.inference.services.settings.RateLimitSettingsTests;

import java.io.IOException;
import java.net.URI;
import java.util.Locale;
import java.util.Map;

import static org.elasticsearch.xpack.inference.MatchersUtils.equalToIgnoringWhitespaceInJsonString;
import static org.elasticsearch.xpack.inference.services.jinaai.JinaAIService.JINA_AI_CUSTOM_URL_SUPPORT_ADDED;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.is;

public class JinaAIRerankServiceSettingsTests extends AbstractJinaAIServiceSettingsTests<JinaAIRerankServiceSettings> {

    public static JinaAIRerankServiceSettings createRandom() {
        var url = randomBoolean() ? null : randomUrl();
        return new JinaAIRerankServiceSettings(randomAlphaOfLength(10), url, RateLimitSettingsTests.createRandom());
    }

    private static URI randomUrl() {
        return URI.create("https://" + randomAlphaOfLength(8).toLowerCase(Locale.ROOT) + ".example.com/v1/rerank");
    }

    @Override
    protected JinaAIRerankServiceSettings fromMap(Map<String, Object> map, ConfigurationParseContext context) {
        return JinaAIRerankServiceSettings.fromMap(map, context);
    }

    @Override
    protected Map<String, Object> buildCommonServiceSettingsMap(@Nullable String modelId, @Nullable Integer rateLimit) {
        return buildServiceSettingsMap(modelId, rateLimit);
    }

    @Override
    protected JinaAIRerankServiceSettings createServiceSettings(String modelId, @Nullable URI url, RateLimitSettings rateLimitSettings) {
        return new JinaAIRerankServiceSettings(modelId, url, rateLimitSettings);
    }

    public void testFromMap_AllFields_CreatesSettingsCorrectly() {
        var settingsMap = buildServiceSettingsMap(TEST_MODEL_ID, TEST_RATE_LIMIT);

        var serviceSettings = JinaAIRerankServiceSettings.fromMap(settingsMap, randomFrom(ConfigurationParseContext.values()));

        assertThat(serviceSettings, is(new JinaAIRerankServiceSettings(TEST_MODEL_ID, new RateLimitSettings(TEST_RATE_LIMIT))));
    }

    public void testToXContent_WritesAllValues() throws IOException {
        var serviceSettings = new JinaAIRerankServiceSettings(TEST_MODEL_ID, new RateLimitSettings(TEST_RATE_LIMIT));

        XContentBuilder builder = XContentFactory.contentBuilder(XContentType.JSON);
        serviceSettings.toXContent(builder, null);
        String xContentResult = Strings.toString(builder);

        assertThat(xContentResult, equalToIgnoringWhitespaceInJsonString(Strings.format("""
            {
                "model_id": "%s",
                "rate_limit": {
                    "requests_per_minute": %d
                }
            }
            """, TEST_MODEL_ID, TEST_RATE_LIMIT)));
    }

    public void testFromMap_WithUrl_ParsesUrl() {
        var url = "https://my-host.example.com/v1/rerank";
        var settingsMap = buildServiceSettingsMap(TEST_MODEL_ID, TEST_RATE_LIMIT);
        settingsMap.put(ServiceFields.URL, url);

        var serviceSettings = JinaAIRerankServiceSettings.fromMap(settingsMap, randomFrom(ConfigurationParseContext.values()));

        assertThat(serviceSettings.url(), is(URI.create(url)));
    }

    public void testFromMap_WithoutUrl_UrlIsNull() {
        var settingsMap = buildServiceSettingsMap(TEST_MODEL_ID, TEST_RATE_LIMIT);

        var serviceSettings = JinaAIRerankServiceSettings.fromMap(settingsMap, randomFrom(ConfigurationParseContext.values()));

        assertNull(serviceSettings.url());
    }

    public void testToXContent_WithUrl_WritesUrl() throws IOException {
        var url = "https://my-host.example.com/v1/rerank";
        var serviceSettings = new JinaAIRerankServiceSettings(TEST_MODEL_ID, URI.create(url), new RateLimitSettings(TEST_RATE_LIMIT));

        XContentBuilder builder = XContentFactory.contentBuilder(XContentType.JSON);
        serviceSettings.toXContent(builder, null);

        assertThat(Strings.toString(builder), containsString("\"url\":\"" + url + "\""));
    }

    @Override
    protected Writeable.Reader<JinaAIRerankServiceSettings> instanceReader() {
        return JinaAIRerankServiceSettings::new;
    }

    @Override
    protected JinaAIRerankServiceSettings createTestInstance() {
        return createRandom();
    }

    @Override
    protected JinaAIRerankServiceSettings mutateInstance(JinaAIRerankServiceSettings instance) throws IOException {
        var modelId = instance.modelId();
        var rateLimitSettings = instance.rateLimitSettings();
        var url = instance.url();
        switch (randomInt(2)) {
            case 0 -> modelId = randomValueOtherThan(modelId, () -> randomAlphaOfLength(10));
            case 1 -> rateLimitSettings = randomValueOtherThan(rateLimitSettings, RateLimitSettingsTests::createRandom);
            case 2 -> url = randomValueOtherThan(url, () -> randomBoolean() ? null : randomUrl());
            default -> throw new AssertionError("Illegal randomisation branch");
        }
        return new JinaAIRerankServiceSettings(modelId, url, rateLimitSettings);
    }

    @Override
    protected JinaAIRerankServiceSettings mutateInstanceForVersion(JinaAIRerankServiceSettings instance, TransportVersion version) {
        if (version.supports(JINA_AI_CUSTOM_URL_SUPPORT_ADDED)) {
            return instance;
        }
        // default to null url if node is on a version before custom url support was introduced
        return new JinaAIRerankServiceSettings(instance.modelId(), null, instance.rateLimitSettings());
    }
}
