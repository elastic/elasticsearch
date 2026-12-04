/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.ResourceNotFoundException;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.xpack.esql.datasource.http.HttpDataSourcePlugin;
import org.elasticsearch.xpack.esql.datasource.ndjson.NdJsonDataSourcePlugin;
import org.elasticsearch.xpack.esql.datasources.ExternalSourceSettings;
import org.elasticsearch.xpack.esql.datasources.dataset.DeleteDatasetAction;
import org.elasticsearch.xpack.esql.datasources.dataset.PutDatasetAction;
import org.elasticsearch.xpack.esql.datasources.datasource.DeleteDataSourceAction;
import org.elasticsearch.xpack.esql.datasources.datasource.PutDataSourceAction;
import org.elasticsearch.xpack.esql.datasources.metadata.DataSourceSetting;
import org.elasticsearch.xpack.esql.datasources.spi.DataSourcePlugin;
import org.elasticsearch.xpack.esql.datasources.spi.DataSourceValidator;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.junit.After;
import org.junit.Before;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.getValuesList;
import static org.elasticsearch.xpack.esql.action.EsqlQueryRequest.syncEsqlQueryRequest;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;

/**
 * End-to-end: NDJSON is one record per line. A record left open across a line break, two values on one line and
 * content after a record are each one dropped line under {@code skip_row}, and the good lines around them are
 * read. Under the default {@code fail_fast} the same file fails the query, naming the row. Runs through a real
 * {@code FROM <dataset>} query. The fixture is small, so it takes the byte-array path; the streaming path is covered
 * by the decoder unit tests.
 */
public class NdJsonRecordFramingIT extends AbstractEsqlIntegTestCase {

    private static final TimeValue TIMEOUT = TimeValue.timeValueSeconds(30);

    /** Minimal pass-through validator registered for type {@code test}; accepts any resource scheme. */
    public static final class TestDataSourcePlugin extends Plugin implements DataSourcePlugin {
        @Override
        public Map<String, DataSourceValidator> datasourceValidators(Settings settings) {
            return Map.of("test", new TestValidator());
        }
    }

    private static final class TestValidator implements DataSourceValidator {
        @Override
        public String type() {
            return "test";
        }

        @Override
        public Map<String, DataSourceSetting> validateDatasource(Map<String, Object> datasourceSettings) {
            Map<String, DataSourceSetting> out = new HashMap<>();
            for (Map.Entry<String, Object> e : datasourceSettings.entrySet()) {
                out.put(e.getKey(), new DataSourceSetting(e.getValue(), e.getKey().startsWith("secret_")));
            }
            return out;
        }

        @Override
        public Map<String, Object> validateDataset(
            Map<String, DataSourceSetting> datasourceSettings,
            String resource,
            Map<String, Object> datasetSettings
        ) {
            return datasetSettings == null ? Map.of() : new HashMap<>(datasetSettings);
        }
    }

    private Path fixture;
    private Path swallowedFixture;

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        List<Class<? extends Plugin>> plugins = new ArrayList<>(super.nodePlugins());
        plugins.add(HttpDataSourcePlugin.class);
        plugins.add(NdJsonDataSourcePlugin.class);
        plugins.add(TestDataSourcePlugin.class);
        return plugins;
    }

    @Override
    protected Settings nodeSettings(int nodeOrdinal, Settings otherSettings) {
        return Settings.builder()
            .put(super.nodeSettings(nodeOrdinal, otherSettings))
            .putList(ExternalSourceSettings.LOCAL_ALLOWED_PATHS.getKey(), createTempDir().getParent().toString())
            .build();
    }

    @Before
    public void requireFeatureFlag() {
        assumeTrue("requires dataset-in-from-command capability", EsqlCapabilities.Cap.DATASET_IN_FROM_COMMAND.isEnabled());
        assumeTrue("requires local filesystem feature flag", HttpDataSourcePlugin.ESQL_EXTERNAL_DATASOURCES_LOCAL_FEATURE_FLAG.isEnabled());
    }

    /**
     * Six lines, three of them mis-framed: line 2 is left open and runs into line 3, line 4 holds two values and
     * line 5 has content after its record. Registers {@code default_ds} (default error policy) and
     * {@code skip_row_ds} ({@code error_mode: skip_row}).
     */
    @Before
    public void writeFixtureAndRegister() throws Exception {
        fixture = createTempDir().resolve("mis-framed.ndjson");
        Files.writeString(
            fixture,
            String.join(
                "\n",
                "{\"id\":1,\"v\":\"a\"}",
                "{\"id\":2,\"v\":",
                "{\"id\":3,\"v\":\"c\"}",
                "{\"id\":4,\"v\":\"d\"}{\"id\":5,\"v\":\"e\"}",
                "{\"id\":6,\"v\":\"f\"} x",
                "{\"id\":7,\"v\":\"g\"}",
                ""
            )
        );
        swallowedFixture = fixture.resolveSibling("swallowed.ndjson");
        Files.writeString(swallowedFixture, String.join("\n", "{\"id\":1}", "{\"x\":", "{\"id\":3,\"only_swallowed\":\"s\"}", ""));
        assertAcked(client().execute(PutDataSourceAction.INSTANCE, putDataSourceRequest("local_ds", Map.of())));
        assertAcked(
            client().execute(
                PutDatasetAction.INSTANCE,
                putDatasetRequest(
                    "swallowed_ds",
                    "local_ds",
                    StoragePath.fileUri(swallowedFixture),
                    Map.of("format", "ndjson", "error_mode", "skip_row")
                )
            )
        );
        String resource = StoragePath.fileUri(fixture);
        assertAcked(
            client().execute(PutDatasetAction.INSTANCE, putDatasetRequest("default_ds", "local_ds", resource, Map.of("format", "ndjson")))
        );
        assertAcked(
            client().execute(
                PutDatasetAction.INSTANCE,
                putDatasetRequest("skip_row_ds", "local_ds", resource, Map.of("format", "ndjson", "error_mode", "skip_row"))
            )
        );
    }

    @After
    public void cleanupRegistry() throws Exception {
        for (String dataset : List.of("default_ds", "skip_row_ds", "swallowed_ds")) {
            try {
                client().execute(DeleteDatasetAction.INSTANCE, deleteDatasetRequest(dataset)).get(30, TimeUnit.SECONDS);
            } catch (ResourceNotFoundException ignored) {
                // already deleted
            } catch (Exception e) {
                logger.warn("dataset cleanup [{}] failed", dataset, e);
            }
        }
        try {
            client().execute(DeleteDataSourceAction.INSTANCE, deleteDataSourceRequest("local_ds")).get(30, TimeUnit.SECONDS);
        } catch (ResourceNotFoundException ignored) {
            // already deleted
        } catch (Exception e) {
            logger.warn("data source cleanup [local_ds] failed", e);
        }
        Files.deleteIfExists(fixture);
        Files.deleteIfExists(swallowedFixture);
    }

    /**
     * Only the three well-framed lines survive. Line 3 is read as its own record although line 2 was left open
     * across the break, and neither value of line 4 is kept.
     */
    public void testSkipRowKeepsOnlyWellFramedLines() {
        try (var response = run(syncEsqlQueryRequest("FROM skip_row_ds | KEEP id, v | SORT id"), TIMEOUT)) {
            List<List<Object>> rows = getValuesList(response);
            assertThat(rows.size(), equalTo(3));
            assertThat(((Number) rows.get(0).get(0)).intValue(), equalTo(1));
            assertThat(rows.get(0).get(1), equalTo("a"));
            assertThat(((Number) rows.get(1).get(0)).intValue(), equalTo(3));
            assertThat(rows.get(1).get(1), equalTo("c"));
            assertThat(((Number) rows.get(2).get(0)).intValue(), equalTo(7));
            assertThat(rows.get(2).get(1), equalTo("g"));
        }
    }

    /**
     * The record left open swallows the line below it in a parser, but the read goes back and reads that line as a
     * record. A column that only that line has must therefore be in the inferred schema, and hold its value.
     */
    public void testColumnOnlyInALineSwallowedByAnOpenRecordIsInferredAndRead() {
        try (var response = run(syncEsqlQueryRequest("FROM swallowed_ds | KEEP id, only_swallowed | SORT id"), TIMEOUT)) {
            List<List<Object>> rows = getValuesList(response);
            assertThat(rows.size(), equalTo(2));
            assertThat(((Number) rows.get(0).get(0)).intValue(), equalTo(1));
            assertNull(rows.get(0).get(1));
            assertThat(((Number) rows.get(1).get(0)).intValue(), equalTo(3));
            assertThat(rows.get(1).get(1), equalTo("s"));
        }
    }

    /** The row count is the number of well-framed lines, whatever the projection. */
    public void testSkipRowCountMatchesWellFramedLines() {
        try (var response = run(syncEsqlQueryRequest("FROM skip_row_ds | STATS c = COUNT(*)"), TIMEOUT)) {
            assertThat(((Number) getValuesList(response).get(0).get(0)).intValue(), equalTo(3));
        }
    }

    /** The default policy fails on the first mis-framed line and names its row. */
    public void testFailFastNamesTheFirstMisFramedRow() {
        Exception e = expectThrows(Exception.class, () -> {
            try (var ignored = run(syncEsqlQueryRequest("FROM default_ds | KEEP id, v | SORT id"), TIMEOUT)) {
                fail("fail_fast must not read past a mis-framed line");
            }
        });
        assertThat(e.getMessage(), containsString("row [2]"));
    }

    private static PutDataSourceAction.Request putDataSourceRequest(String name, Map<String, Object> settings) {
        return new PutDataSourceAction.Request(TIMEOUT, TIMEOUT, name, "test", null, new HashMap<>(settings));
    }

    private static PutDatasetAction.Request putDatasetRequest(
        String name,
        String dataSource,
        String resource,
        Map<String, Object> settings
    ) {
        return new PutDatasetAction.Request(TIMEOUT, TIMEOUT, name, dataSource, resource, null, new HashMap<>(settings));
    }

    private static DeleteDataSourceAction.Request deleteDataSourceRequest(String name) {
        return new DeleteDataSourceAction.Request(TIMEOUT, TIMEOUT, new String[] { name });
    }

    private static DeleteDatasetAction.Request deleteDatasetRequest(String name) {
        return new DeleteDatasetAction.Request(TIMEOUT, TIMEOUT, new String[] { name });
    }
}
