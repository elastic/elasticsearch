/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.qa.lance;

import org.elasticsearch.test.cluster.ElasticsearchCluster;
import org.elasticsearch.test.cluster.local.distribution.DistributionType;
import org.elasticsearch.test.rest.ESRestTestCase;
import org.elasticsearch.xpack.esql.AssertWarnings;
import org.elasticsearch.xpack.esql.datasources.DatasetRegistry;
import org.elasticsearch.xpack.esql.datasources.Federation;
import org.junit.AfterClass;
import org.junit.ClassRule;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.esql.qa.rest.RestEsqlTestCase.requestObjectBuilder;
import static org.elasticsearch.xpack.esql.qa.rest.RestEsqlTestCase.runEsqlSync;

public class LanceReadOnlyIT extends ESRestTestCase {
    private static final Path FIXTURES = Path.of(System.getProperty("tests.lance.fixtures")).toAbsolutePath().normalize();

    @ClassRule
    public static ElasticsearchCluster cluster = ElasticsearchCluster.local()
        .distribution(DistributionType.DEFAULT)
        .setting("xpack.security.enabled", "false")
        .setting("xpack.license.self_generated.type", "trial")
        .setting("xpack.ml.enabled", "false")
        .setting(Federation.FEDERATION_ENABLED.getKey(), "true")
        .setting("path.repo", FIXTURES.toString())
        .setting("esql.external.local_allowed_paths", FIXTURES.toString())
        .build();

    @Override
    protected String getTestRestCluster() {
        return cluster.getHttpAddresses();
    }

    @AfterClass
    public static void cleanupDatasets() throws Exception {
        try {
            DatasetRegistry.cleanup(client());
        } finally {
            DatasetRegistry.clearCaches();
        }
    }

    public void testRegisteredSnapshotsAndScalarFilter() throws Exception {
        DatasetRegistry.ensureDataSource(client(), "lance_local", "local", Map.of());
        String table = FIXTURES.resolve("sample.lance").toUri().toString();
        for (int version : List.of(1, 2)) {
            DatasetRegistry.ensureDataset(
                client(),
                "lance_v" + version,
                "lance_local",
                table,
                "{\"format\":\"lance\",\"lance_version\":" + version + "}"
            );
        }
        assertEquals(List.of(List.of(4)), rows("FROM lance_v1 | STATS n = COUNT(*)"));
        DatasetRegistry.ensureDataset(client(), "lance_latest", "lance_local", table, "{\"format\":\"lance\"}");
        assertEquals(List.of(List.of(7)), rows("FROM lance_latest | STATS n = COUNT(*)"));
        assertEquals(List.of(List.of(7)), rows("FROM lance_v2 | STATS n = COUNT(*)"));
        assertEquals(
            List.of(List.of("v1", 14), List.of("v2", 15), List.of("v2", 16)),
            rows("FROM lance_v2 | WHERE id >= 14 | KEEP model, id | SORT id")
        );
        assertEquals(List.of(List.of(2)), rows("FROM lance_v2 | WHERE model == \"v2\" | STATS n = COUNT(*)"));
        assertEquals(List.of(List.of(2)), rows("FROM lance_v2 | WHERE model IS NULL | KEEP seq"));
        assertEquals(List.of(List.of(15)), rows("FROM lance_v2 | WHERE id >= 15 | SORT id | KEEP id | LIMIT 1"));
        assertEquals(List.of(List.of(16)), rows("FROM lance_v2 | WHERE id == 16 | KEEP id | LIMIT 1"));
        DatasetRegistry.ensureDataset(
            client(),
            "lance_default",
            "lance_local",
            FIXTURES.resolve("v22.lance").toUri().toString(),
            "{\"format\":\"lance\"}"
        );
        assertEquals(List.of(List.of("中文")), rows("FROM lance_default | WHERE id == 13 | KEEP model"));
    }

    private List<?> rows(String query) throws Exception {
        Map<String, Object> response = runEsqlSync(requestObjectBuilder().query(query), new AssertWarnings.NoWarnings(), null);
        return (List<?>) response.get("values");
    }

    /** Compressed scalar columns must retain their values and null semantics through registered dataset queries. */
    public void testDefaultWriterCompressedProjectionAndFilters() throws Exception {
        DatasetRegistry.ensureDataSource(client(), "lance_local", "local", Map.of());
        DatasetRegistry.ensureDataset(
            client(),
            "lance_large",
            "lance_local",
            FIXTURES.resolve("large22.lance").toUri().toString(),
            "{\"format\":\"lance\"}"
        );
        var expected = new ArrayList<List<Object>>();
        var nullIds = new ArrayList<List<Integer>>();
        for (int id = 0; id < 8192; id++) {
            String model = id % 9 == 0 ? null : "m" + id % 3;
            expected.add(Arrays.asList(model, id, 17, (id + 1) * 0x9e3779b97f4a7c15L));
            if (model == null) {
                nullIds.add(List.of(id));
            }
        }
        assertEquals(expected, rows("FROM lance_large | KEEP model, id, tag, wide | SORT id | LIMIT 10000"));
        assertEquals(nullIds, rows("FROM lance_large | WHERE model IS NULL | KEEP id | SORT id | LIMIT 10000"));
        assertEquals(List.of(List.of(2731)), rows("FROM lance_large | WHERE model == \"m1\" | STATS n = COUNT(*)"));
        assertEquals(List.of(List.of(8192, 7281)), rows("FROM lance_large | STATS n = COUNT(*), models = COUNT(model)"));
        assertEquals(
            List.of(List.of("m1", 8191)),
            rows("FROM lance_large | WHERE id >= 8189 AND model == \"m1\" | KEEP model, id | SORT id")
        );
    }

    /** Fragment splits must preserve each registered snapshot and gather aggregates and limits across all fragments. */
    public void testFragmentedSnapshots() throws Exception {
        DatasetRegistry.ensureDataSource(client(), "lance_local", "local", Map.of());
        for (int version : List.of(1, 2)) {
            String name = "lance_fragments_v" + version;
            DatasetRegistry.ensureDataset(
                client(),
                name,
                "lance_local",
                FIXTURES.resolve("fragmented22.lance").toUri().toString(),
                "{\"format\":\"lance\",\"lance_version\":" + version + "}"
            );
            int count = version == 1 ? 6144 : 8192;
            var expected = new ArrayList<List<Object>>();
            for (int id = 0; id < count; id++) {
                expected.add(Arrays.asList(id % 9 == 0 ? null : "m" + id % 3, id, 17, (id + 1) * 0x9e3779b97f4a7c15L));
            }
            assertEquals(expected, rows("FROM " + name + " | KEEP model, id, tag, wide | SORT id | LIMIT 10000"));
            assertEquals(
                List.of(List.of(count, count - (count + 8) / 9)),
                rows("FROM " + name + " | STATS n = COUNT(*), models = COUNT(model)")
            );
            assertEquals(List.of(List.of(1026)), rows("FROM " + name + " | WHERE id >= 1020 AND id <= 1030 AND model IS NULL | KEEP id"));
            assertEquals(List.of(List.of(count - 1)), rows("FROM " + name + " | SORT id DESC | KEEP id | LIMIT 1"));
            int nulls = (count + 8) / 9;
            assertEquals(
                List.of(
                    Arrays.asList(null, nulls),
                    List.of("m0", (count + 2) / 3 - nulls),
                    List.of("m1", (count + 1) / 3),
                    List.of("m2", count / 3)
                ),
                rows("FROM " + name + " | STATS n = COUNT(*) BY model | KEEP model, n | SORT model ASC NULLS FIRST")
            );
        }
    }

    /** Exercise PyLance 15 numeric dictionaries, external constant strings, and a column literally named "*". */
    public void testNumericDictionariesConstantStringsAndLiteralStarColumn() throws Exception {
        DatasetRegistry.ensureDataSource(client(), "lance_local", "local", Map.of());
        DatasetRegistry.ensureDataset(
            client(),
            "lance_dict",
            "lance_local",
            FIXTURES.resolve("dict22.lance").toUri().toString(),
            "{\"format\":\"lance\"}"
        );
        assertEquals(
            List.of(
                List.of(1197, 1_000_000_000_000_000L, 3.14, "prod-中文", ""),
                List.of(1198, -1_000_000_000_000_000L, -2.71, "prod-中文", ""),
                Arrays.asList(1199, null, null, "prod-中文", "")
            ),
            rows("FROM lance_dict | WHERE `*` >= 1197 | KEEP `*`, i64_dict, f64_dict, const_str, const_empty | SORT `*`")
        );
        assertEquals(
            List.of(Arrays.asList(null, 400), List.of(-1_000_000_000_000_000L, 400), List.of(1_000_000_000_000_000L, 400)),
            rows("FROM lance_dict | STATS n = COUNT(*) BY i64_dict | KEEP i64_dict, n | SORT i64_dict ASC NULLS FIRST")
        );
    }
}
