/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.codec.columnar;

import org.elasticsearch.action.admin.indices.settings.get.GetSettingsRequest;
import org.elasticsearch.action.admin.indices.settings.get.GetSettingsResponse;
import org.elasticsearch.action.admin.indices.template.put.PutComponentTemplateAction;
import org.elasticsearch.cluster.metadata.ComponentTemplate;
import org.elasticsearch.cluster.metadata.Template;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.test.ESSingleNodeTestCase;
import org.junit.Before;

import java.util.List;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.not;

public class ColumnarStringCompressionUnavailableTests extends ESSingleNodeTestCase {

    private static final String CHUNK_SIZE = "index.columnar.string.compression.chunk_size";
    private static final String LEVEL = "index.columnar.string.compression.level";

    @Before
    public void requireTheSettingsToBeUnavailable() {
        assumeFalse(
            "requires the columnar string compression settings to be unavailable",
            IndexSettings.columnarStringCompressionAvailable()
        );
    }

    public void testTheSettingsCannotBeUsedThroughIndexCreationOrTemplateApis() {
        for (String key : List.of(CHUNK_SIZE, LEVEL)) {
            final Settings settings = Settings.builder().put(key, key.equals(LEVEL) ? "3" : "64kb").build();

            final Exception create = expectThrows(
                Exception.class,
                () -> indicesAdmin().prepareCreate("rejected").setSettings(settings).get()
            );
            assertThat(create.getMessage(), containsString("unknown setting [" + key + "]"));

            final Exception component = expectThrows(
                Exception.class,
                () -> client().execute(
                    PutComponentTemplateAction.INSTANCE,
                    new PutComponentTemplateAction.Request("component").componentTemplate(
                        new ComponentTemplate(new Template(settings, null, null), null, null)
                    )
                ).actionGet()
            );
            assertThat(rootMessage(component), containsString("unknown setting [" + key + "]"));
        }
    }

    public void testAnIndexWithoutTheSettingsIsCreatedAsAlways() {
        assertAcked(
            indicesAdmin().prepareCreate("columnar")
                .setSettings(
                    Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).put("index.number_of_replicas", 0)
                )
                .setMapping("{\"properties\":{\"message\":{\"type\":\"text\",\"index\":false}}}")
        );
        final GetSettingsResponse response = indicesAdmin().getSettings(
            new GetSettingsRequest(TEST_REQUEST_TIMEOUT).indices("columnar").includeDefaults(true)
        ).actionGet();
        assertThat(
            "nothing about the feature is discoverable",
            response.getIndexToSettings().get("columnar").keySet().toString(),
            not(containsString("columnar.string.compression"))
        );
        assertThat(
            response.getIndexToDefaultSettings().get("columnar").keySet().toString(),
            not(containsString("columnar.string.compression"))
        );
    }

    private static String rootMessage(Exception e) {
        Throwable root = e;
        while (root.getCause() != null) {
            root = root.getCause();
        }
        return root.getMessage();
    }
}
