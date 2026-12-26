/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.monitoring;

import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.settings.SettingsFilter;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.monitoring.exporter.http.HttpExporter;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.nullValue;

public class MonitoringSettingsFilterTests extends ESTestCase {

    public void testExporterHeadersAreFiltered() {
        Settings settings = Settings.builder()
            .put("xpack.monitoring.exporters.my_http.type", "http")
            .put("xpack.monitoring.exporters.my_http.host", "http://localhost:9200")
            .put("xpack.monitoring.exporters.my_http.auth.username", "user")
            .put("xpack.monitoring.exporters.my_http.ssl.verification_mode", "none")
            .put("xpack.monitoring.exporters.my_http.headers.Authorization", "Bearer SECRET")
            .put("xpack.monitoring.exporters.my_http.headers.X-Api-Key", "api-key-secret")
            .build();

        Monitoring monitoring = new Monitoring(Settings.EMPTY);
        SettingsFilter settingsFilter = new SettingsFilter(monitoring.getSettingsFilter());
        Settings filtered = settingsFilter.filter(settings);

        assertThat(filtered.get("xpack.monitoring.exporters.my_http.type"), equalTo("http"));
        assertThat(filtered.get("xpack.monitoring.exporters.my_http.host"), equalTo("http://localhost:9200"));
        assertThat(filtered.get("xpack.monitoring.exporters.my_http.auth.username"), nullValue());
        assertThat(filtered.get("xpack.monitoring.exporters.my_http.ssl.verification_mode"), nullValue());
        assertThat(filtered.get("xpack.monitoring.exporters.my_http.headers.Authorization"), nullValue());
        assertThat(filtered.get("xpack.monitoring.exporters.my_http.headers.X-Api-Key"), nullValue());

        assertTrue(HttpExporter.HEADERS_SETTING.getConcreteSettingForNamespace("my_http").isFiltered());
    }
}
