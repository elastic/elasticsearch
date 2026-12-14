/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.services.sagemaker.schema.openai;

import org.elasticsearch.common.Strings;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.xcontent.XContentParseException;
import org.elasticsearch.xpack.inference.services.ConfigurationParseContext;
import org.elasticsearch.xpack.inference.services.InferenceSettingsTestCase;

import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.endsWith;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasKey;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.Matchers.sameInstance;

public class SageMakerOpenAiServiceSettingsTests extends InferenceSettingsTestCase<OpenAiTextEmbeddingPayload.ApiServiceSettings> {
    @Override
    protected OpenAiTextEmbeddingPayload.ApiServiceSettings fromMutableMap(Map<String, Object> mutableMap) {
        return OpenAiTextEmbeddingPayload.ApiServiceSettings.fromMap(mutableMap, ConfigurationParseContext.PERSISTENT);
    }

    @Override
    protected Writeable.Reader<OpenAiTextEmbeddingPayload.ApiServiceSettings> instanceReader() {
        return OpenAiTextEmbeddingPayload.ApiServiceSettings::new;
    }

    @Override
    protected OpenAiTextEmbeddingPayload.ApiServiceSettings createTestInstance() {
        return randomApiServiceSettings();
    }

    static OpenAiTextEmbeddingPayload.ApiServiceSettings randomApiServiceSettings() {
        var dimensions = randomBoolean() ? randomIntBetween(1, 100) : null;
        // When dimensions are present they may have been set by the user or auto-discovered, so exercise both.
        var dimensionsSetByUser = dimensions != null && randomBoolean();
        return new OpenAiTextEmbeddingPayload.ApiServiceSettings(dimensions, dimensionsSetByUser);
    }

    public void testDimensionsSetByUser() {
        var expectedDimensions = randomIntBetween(1, 100);
        var dimensionlessSettings = new OpenAiTextEmbeddingPayload.ApiServiceSettings(null, false);
        var updatedSettings = dimensionlessSettings.updateModelWithEmbeddingDetails(expectedDimensions);
        assertThat(updatedSettings, not(sameInstance(dimensionlessSettings)));
        assertThat(updatedSettings.dimensions(), equalTo(expectedDimensions));
    }

    public void testFromRequest_DimensionsSetByUserIsDerivedFromDimensions() {
        var withDimensions = OpenAiTextEmbeddingPayload.ApiServiceSettings.fromMap(
            new HashMap<String, Object>(Map.of("dimensions", 123)),
            ConfigurationParseContext.REQUEST
        );
        assertThat(withDimensions.dimensions(), equalTo(123));
        assertThat(withDimensions.dimensionsSetByUser(), equalTo(true));

        var withoutDimensions = OpenAiTextEmbeddingPayload.ApiServiceSettings.fromMap(
            new HashMap<String, Object>(),
            ConfigurationParseContext.REQUEST
        );
        assertThat(withoutDimensions.dimensions(), nullValue());
        assertThat(withoutDimensions.dimensionsSetByUser(), equalTo(false));
    }

    public void testFromRequest_DoesNotConsumeDimensionsSetByUser() {
        // In a request, dimensions_set_by_user is not consumed, so it remains in the map for the service to reject as unknown.
        var map = new HashMap<String, Object>(Map.of("dimensions", 123, "dimensions_set_by_user", false));
        OpenAiTextEmbeddingPayload.ApiServiceSettings.fromMap(map, ConfigurationParseContext.REQUEST);
        assertThat(map, hasKey("dimensions_set_by_user"));
    }

    public void testFromStorage_MissingDimensionsSetByUser_DefaultsToFalse() {
        // Configs persisted before the field existed treat their dimensions as auto-discovered.
        var settings = OpenAiTextEmbeddingPayload.ApiServiceSettings.fromMap(
            new HashMap<String, Object>(Map.of("dimensions", 123)),
            ConfigurationParseContext.PERSISTENT
        );
        assertThat(settings.dimensions(), equalTo(123));
        assertThat(settings.dimensionsSetByUser(), equalTo(false));
    }

    public void testFromStorage_ReadsDimensionsSetByUser() {
        var map = new HashMap<String, Object>(Map.of("dimensions", 123, "dimensions_set_by_user", false));
        var settings = OpenAiTextEmbeddingPayload.ApiServiceSettings.fromMap(map, ConfigurationParseContext.PERSISTENT);
        assertThat(settings.dimensionsSetByUser(), equalTo(false));
        assertThat(map, not(hasKey("dimensions_set_by_user")));
    }

    public void testFromMap_NonPositiveDimensions_Throws() {
        var map = new HashMap<String, Object>(Map.of("dimensions", 0));
        var e = expectThrows(
            IllegalArgumentException.class,
            () -> OpenAiTextEmbeddingPayload.ApiServiceSettings.fromMap(map, ConfigurationParseContext.REQUEST)
        );
        assertThat(e.getMessage(), containsString("[dimensions] must be a positive integer"));
    }

    public void testFromMap_NullDimensions_TreatedAsAbsent() {
        var map = new HashMap<String, Object>();
        map.put("dimensions", null);
        var settings = OpenAiTextEmbeddingPayload.ApiServiceSettings.fromMap(map, ConfigurationParseContext.REQUEST);
        assertThat(settings.dimensions(), nullValue());
        assertThat(settings.dimensionsSetByUser(), equalTo(false));
        assertThat(map, not(hasKey("dimensions")));
    }

    public void testFromMap_FractionalDimensions_Throws() {
        var map = new HashMap<String, Object>(Map.of("dimensions", 1536.5));
        expectThrows(
            XContentParseException.class,
            () -> OpenAiTextEmbeddingPayload.ApiServiceSettings.fromMap(map, ConfigurationParseContext.REQUEST)
        );
    }

    public void testFromMap_ConsumesParsedEntriesAndLeavesUnknown() {
        var map = new HashMap<String, Object>(Map.of("dimensions", 123, "unknown_field", "value"));
        OpenAiTextEmbeddingPayload.ApiServiceSettings.fromMap(map, ConfigurationParseContext.REQUEST);
        assertThat(map, is(Map.of("unknown_field", "value")));
    }

    public void testUpdateServiceSettings_EmptyMap_ReturnsSameSettings() {
        var settings = randomApiServiceSettings();
        assertThat(settings.updateServiceSettings(new HashMap<>()), is(settings));
    }

    public void testUpdateServiceSettings_CredentialsAreIgnored() {
        var settings = randomApiServiceSettings();
        var update = new HashMap<String, Object>(Map.of("access_key", "key", "secret_key", "secret"));
        assertThat(settings.updateServiceSettings(update), is(settings));
    }

    public void testUpdateServiceSettings_ImmutableFields_Throw() {
        var settings = randomApiServiceSettings();
        for (var field : List.of("dimensions", "dimensions_set_by_user", "unknown_field")) {
            var update = new HashMap<String, Object>();
            update.put(field, randomBoolean() ? null : "value");
            var e = expectThrows(XContentParseException.class, () -> settings.updateServiceSettings(update));
            assertThat(e.getMessage(), endsWith(Strings.format("[service_settings] unknown field [%s]", field)));
        }
    }

    public void testFilteredXContentObjectOmitsDimensionsSetByUser() throws IOException {
        var settings = new OpenAiTextEmbeddingPayload.ApiServiceSettings(randomIntBetween(1, 100), randomBoolean());
        // The persisted form keeps the internal flag so it survives a round-trip...
        assertThat(toMap(settings), hasKey("dimensions_set_by_user"));
        // ...but the filtered form returned in the GET response must not expose it.
        assertThat(toMap(settings.getFilteredXContentObject()), not(hasKey("dimensions_set_by_user")));
    }
}
