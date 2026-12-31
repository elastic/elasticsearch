/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.plugins.ExtensiblePlugin;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.xpack.esql.datasource.csv.CsvDataSourcePlugin;
import org.elasticsearch.xpack.esql.datasources.cache.ExternalSourceCacheService;
import org.elasticsearch.xpack.esql.datasources.cache.ExternalSourceCacheTestAccess;
import org.elasticsearch.xpack.esql.datasources.dataset.PutDatasetAction;
import org.elasticsearch.xpack.esql.datasources.datasource.PutDataSourceAction;
import org.elasticsearch.xpack.esql.datasources.datasource.TestEncryptionServicePlugin;
import org.elasticsearch.xpack.esql.datasources.spi.Configured;
import org.elasticsearch.xpack.esql.datasources.spi.DataSourcePlugin;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProvider;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProviderFactory;
import org.elasticsearch.xpack.esql.execution.PlanExecutor;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;
import org.junit.Before;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.getValuesList;
import static org.elasticsearch.xpack.esql.action.EsqlQueryRequest.syncEsqlQueryRequest;
import static org.hamcrest.Matchers.equalTo;

/**
 * A scan statistics contribution names the source that produced it, and the coordinator files it only on the records
 * of that source. The data node derives that name from its own storage provider and config, so a derivation that
 * differs from the coordinator's makes every harvest from another node match nothing, in silence. This reads a glob
 * through a data source whose provider reports a non-empty identity and consumes an encrypted secret, with the splits
 * spread over two nodes and no explicit format, and checks the coordinator filed every file's statistics.
 * <p>
 * A second data source serves the same files from another endpoint and is read first, so the coordinator holds two
 * records per file when the first source is read. An unstamped harvest could belong to either and enriches neither;
 * only one that names its source is filed, so this also fails if nothing is stamped.
 * <p>
 * Registered while the cluster has one node, as in {@link FileSourceSecretDecryptionAcrossNodesIT}, and for the same
 * reason.
 */
@ESIntegTestCase.ClusterScope(scope = ESIntegTestCase.Scope.TEST, numDataNodes = 1, numClientNodes = 0, supportsDedicatedMasters = false)
public class ExternalStatsProvenanceAcrossNodesIT extends AbstractEsqlIntegTestCase {

    private static final TimeValue TIMEOUT = TimeValue.timeValueSeconds(30);
    private static final String SECRET_KEY = "secret_token";
    private static final String SECRET_VALUE = "S3CR3T_provenance";
    private static final String ENDPOINT_KEY = "endpoint";
    private static final String SCHEME = "teststoreprov";
    private static final int FILE_COUNT = 8;

    /** Nodes that built a configured provider, which they do only to read. */
    static final Set<String> readingNodes = ConcurrentHashMap.newKeySet();

    public static final class EsqlEnterpriseWithDatasourceExtensions extends EsqlPluginWithEnterpriseOrTrialLicense {
        @Override
        public void loadExtensions(ExtensiblePlugin.ExtensionLoader loader) {
            super.loadExtensions(loader);
        }
    }

    public static final class IdentifiedDataSourcePlugin extends Plugin implements DataSourcePlugin {
        @Override
        public Set<String> supportedSchemes() {
            return Set.of(SCHEME);
        }

        @Override
        public Map<String, StorageProviderFactory> storageProviders(Settings settings) {
            return Map.of(SCHEME, new IdentifiedStorageProviderFactory());
        }
    }

    /** Reports the endpoint as its identity and the secret as its secret identity, as a cloud store would. */
    private static final class IdentifiedStorageProviderFactory implements StorageProviderFactory {
        @Override
        public StorageProvider create(Settings settings) {
            return new CountingStorageProvider();
        }

        @Override
        public Configured<StorageProvider> createTrackingConsumedKeys(Settings settings, Map<String, Object> config) {
            assertEquals("the registry hands the provider the decrypted secret", SECRET_VALUE, config.get(SECRET_KEY));
            readingNodes.add(settings.get("node.name", "unknown"));
            return new Configured<>(
                new CountingStorageProvider(),
                Set.of(SECRET_KEY, ENDPOINT_KEY),
                Configured.identityOf(config, Set.of(ENDPOINT_KEY)),
                Configured.secretIdentityOf(config, Set.of(SECRET_KEY))
            );
        }
    }

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        List<Class<? extends Plugin>> plugins = new ArrayList<>(super.nodePlugins());
        plugins.remove(EsqlPluginWithEnterpriseOrTrialLicense.class);
        plugins.add(EsqlEnterpriseWithDatasourceExtensions.class);
        plugins.add(CsvDataSourcePlugin.class);
        plugins.add(TestEncryptionServicePlugin.class);
        // IdentifiedDataSourcePlugin is registered through META-INF/services.
        return plugins;
    }

    @Before
    public void requireFeatureFlag() {
        assumeTrue("requires dataset-in-from-command capability", EsqlCapabilities.Cap.DATASET_IN_FROM_COMMAND.isEnabled());
        readingNodes.clear();
    }

    public void testAnotherNodesHarvestIsFiledOnTheCoordinatorsRecords() throws Exception {
        String coordinator = internalCluster().getNodeNames()[0];
        Path dir = createTempDir();
        long total = 0;
        for (int f = 0; f < FILE_COUNT; f++) {
            StringBuilder csv = new StringBuilder("id:integer,name:keyword\n");
            for (int i = 0; i <= f; i++) {
                csv.append(total++).append(",n").append(i).append('\n');
            }
            Files.writeString(dir.resolve("part-" + f + ".csv"), csv.toString());
        }

        String glob = SCHEME + "://" + StoragePath.fileUri(dir).substring("file://".length()) + "/*.csv";
        for (String store : List.of("a", "b")) {
            assertAcked(
                client().execute(
                    PutDataSourceAction.INSTANCE,
                    new PutDataSourceAction.Request(
                        TIMEOUT,
                        TIMEOUT,
                        "prov_src_" + store,
                        "test",
                        null,
                        new HashMap<>(Map.of(SECRET_KEY, SECRET_VALUE, ENDPOINT_KEY, "store-" + store))
                    )
                )
            );
            // No format: the reader is implied by the extension, on both sides.
            assertAcked(
                client().execute(
                    PutDatasetAction.INSTANCE,
                    new PutDatasetAction.Request(TIMEOUT, TIMEOUT, "prov_" + store, "prov_src_" + store, glob, null, new HashMap<>())
                )
            );
        }
        String joined = internalCluster().startDataOnlyNode();
        ensureGreen();

        // Store b first, while its records are the only ones; then store a, beside them.
        for (String store : List.of("b", "a")) {
            var request = syncEsqlQueryRequest("FROM prov_" + store + " | STATS c = COUNT(*)");
            request.pragmas(new QueryPragmas(Settings.builder().put(QueryPragmas.EXTERNAL_DISTRIBUTION.getKey(), "round_robin").build()));
            request.acceptedPragmaRisks(true);
            try (EsqlQueryResponse response = client(coordinator).execute(EsqlQueryAction.INSTANCE, request).get(30, TimeUnit.SECONDS)) {
                assertThat(((Number) getValuesList(response).get(0).get(0)).longValue(), equalTo(total));
            }
        }

        assertTrue(
            "the joined node [" + joined + "] must have read some of the files; readers " + readingNodes,
            readingNodes.contains(joined)
        );
        ExternalSourceCacheService cache = internalCluster().getInstance(PlanExecutor.class, coordinator).cacheService();
        assertThat(
            "every file's harvest of both stores, wherever it was read, must be filed on that store's records",
            ExternalSourceCacheTestAccess.enrichedPerFileEntries(cache, dir.getFileName().toString()),
            equalTo(2 * FILE_COUNT)
        );
    }
}
