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
}
