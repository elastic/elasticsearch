/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.apache.parquet.example.data.Group;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.esql.datasource.parquet.ParquetDataSourcePlugin;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.junit.Before;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collection;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.getValuesList;
import static org.elasticsearch.xpack.esql.action.EsqlQueryRequest.syncEsqlQueryRequest;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.not;

/**
 * {@code NESTED_EXPAND} over a Parquet list of structures, through the real resolver, analyzer and session: the command binds,
 * and the query is then refused, since nothing can run it yet.
 */
public class ExternalParquetNestedExpandIT extends AbstractExternalDataSourceIT {

    private static final String ITEMS = """
        message items {
          required binary id (UTF8);
          optional group items (LIST) {
            repeated group list {
              optional group element {
                optional int64 qty;
                optional binary sku (UTF8);
              }
            }
          }
        }
        """;

    private static final String TAGS = """
        message tags {
          required binary id (UTF8);
          optional group tags (LIST) {
            repeated group list {
              optional group element {
                optional group attrs (MAP) {
                  repeated group key_value {
                    required binary key (UTF8);
                    optional binary value (UTF8);
                  }
                }
              }
            }
          }
        }
        """;

    private static final String NOT_YET = "NESTED_EXPAND is not yet supported over datasets";

    @Override
    protected Collection<Class<? extends Plugin>> formatPlugins() {
        return List.of(ParquetDataSourcePlugin.class);
    }

    @Before
    public void requireNestedExpand() {
        assumeTrue("NESTED_EXPAND is snapshot-only", EsqlCapabilities.Cap.NESTED_EXPAND.isEnabled());
    }

    public void testExpansionIsRefused() throws Exception {
        assertRefused("FROM " + items() + " | NESTED_EXPAND items", NOT_YET);
    }

    /** The optimizer folds these to an empty result before mapping, so only the check after analysis refuses them. */
    public void testRefusedBeforeOptimizationCanDropIt() throws Exception {
        String items = items();
        assertRefused("FROM " + items + " | NESTED_EXPAND items | LIMIT 0", NOT_YET);
        assertRefused("FROM " + items + " | NESTED_EXPAND items | WHERE false", NOT_YET);
    }

    public void testExplainIsRefused() throws Exception {
        assertRefused("EXPLAIN (FROM " + items() + " | NESTED_EXPAND items)", NOT_YET);
    }

    public void testDescribeIsRefused() throws Exception {
        assertRefused("FROM " + items() + " | NESTED_EXPAND items | DESCRIBE", NOT_YET);
    }

    public void testListColumnStillReads() throws Exception {
        try (var response = run(syncEsqlQueryRequest("FROM " + items() + " | KEEP id, items | SORT id"))) {
            assertThat(response.columns().get(1).name(), equalTo("items"));
            assertThat(response.columns().get(1).outputType(), equalTo("unsupported"));
            assertThat(getValuesList(response).size(), equalTo(2));
        }
    }

    public void testUnreadableListSaysWhy() throws Exception {
        Path dir = createTempDir().resolve("tags");
        Files.createDirectories(dir);
        Path file = writeParquet(dir.resolve("tags.parquet"), TAGS, 1, 1000, (g, i) -> {
            g.add("id", "1");
            Group attrs = g.addGroup("tags").addGroup("list").addGroup("element").addGroup("attrs");
            Group entry = attrs.addGroup("key_value");
            entry.add("key", "k");
            entry.add("value", "v");
        });
        String tags = registerDataset("tags", StoragePath.fileUri(file), Map.of());
        VerificationException e = assertRefused(
            "FROM " + tags + " | NESTED_EXPAND tags",
            "NESTED_EXPAND cannot read [tags]: [tags] holds a map at [tags.attrs]"
        );
        assertThat(e.getMessage(), not(containsString(NOT_YET)));
    }

    /** One file of two rows: the first with two elements, the second with one. */
    private String items() throws Exception {
        Path dir = createTempDir().resolve("items");
        Files.createDirectories(dir);
        Path file = writeParquet(dir.resolve("items.parquet"), ITEMS, 2, 1000, (g, i) -> {
            g.add("id", Integer.toString(i));
            Group list = g.addGroup("items");
            for (int e = 0; e <= 1 - i; e++) {
                Group element = list.addGroup("list").addGroup("element");
                element.add("qty", (long) e);
                element.add("sku", "sku-" + e);
            }
        });
        return registerDataset("items", StoragePath.fileUri(file), Map.of());
    }

    private VerificationException assertRefused(String query, String message) {
        VerificationException e = expectThrows(VerificationException.class, () -> run(syncEsqlQueryRequest(query)).close());
        assertThat(query, e.getMessage(), containsString(message));
        assertThat(e.status(), equalTo(RestStatus.BAD_REQUEST));
        return e;
    }
}
