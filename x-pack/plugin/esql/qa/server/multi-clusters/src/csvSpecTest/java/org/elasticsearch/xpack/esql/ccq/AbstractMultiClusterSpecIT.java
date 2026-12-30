/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.ccq;

import com.carrotsearch.randomizedtesting.annotations.ThreadLeakFilters;

import org.apache.http.HttpEntity;
import org.apache.http.HttpHost;
import org.elasticsearch.Version;
import org.elasticsearch.client.Request;
import org.elasticsearch.client.RequestOptions;
import org.elasticsearch.client.Response;
import org.elasticsearch.client.RestClient;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.IOUtils;
import org.elasticsearch.test.TestClustersThreadFilter;
import org.elasticsearch.test.cluster.ElasticsearchCluster;
import org.elasticsearch.test.rest.TestFeatureService;
import org.elasticsearch.xpack.esql.CsvSpecReader;
import org.elasticsearch.xpack.esql.CsvSpecReader.CsvTestCase;
import org.elasticsearch.xpack.esql.CsvTestUtils;
import org.elasticsearch.xpack.esql.CsvTestsDataLoader;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.qa.rest.EsqlSpecTestCase;
import org.junit.AfterClass;
import org.junit.ClassRule;
import org.junit.rules.RuleChain;
import org.junit.rules.TestRule;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import static java.util.stream.Collectors.toSet;
import static org.elasticsearch.xpack.esql.CsvTestUtils.isEnabled;
import static org.elasticsearch.xpack.esql.CsvTestsDataLoader.CSV_DATASET;
import static org.elasticsearch.xpack.esql.CsvTestsDataLoader.ENRICH_POLICIES;
import static org.elasticsearch.xpack.esql.action.EsqlCapabilities.Cap.APPROXIMATION_LOOKUP_JOIN_V2;
import static org.elasticsearch.xpack.esql.action.EsqlCapabilities.Cap.COMPLETION;
import static org.elasticsearch.xpack.esql.action.EsqlCapabilities.Cap.DECISION_COMMAND;
import static org.elasticsearch.xpack.esql.action.EsqlCapabilities.Cap.DENSE_VECTOR_COMMAND;
import static org.elasticsearch.xpack.esql.action.EsqlCapabilities.Cap.DENSE_VECTOR_EQUALITY;
import static org.elasticsearch.xpack.esql.action.EsqlCapabilities.Cap.EMBEDDING_FUNCTION;
import static org.elasticsearch.xpack.esql.action.EsqlCapabilities.Cap.ENABLE_FORK_FOR_REMOTE_INDICES_V2;
import static org.elasticsearch.xpack.esql.action.EsqlCapabilities.Cap.ENABLE_LOOKUP_JOIN_ON_REMOTE;
import static org.elasticsearch.xpack.esql.action.EsqlCapabilities.Cap.EQL_COMMAND;
import static org.elasticsearch.xpack.esql.action.EsqlCapabilities.Cap.FORK_V9;
import static org.elasticsearch.xpack.esql.action.EsqlCapabilities.Cap.INLINE_STATS;
import static org.elasticsearch.xpack.esql.action.EsqlCapabilities.Cap.INLINE_STATS_SUPPORTS_REMOTE;
import static org.elasticsearch.xpack.esql.action.EsqlCapabilities.Cap.JOIN_LOOKUP_V12;
import static org.elasticsearch.xpack.esql.action.EsqlCapabilities.Cap.JOIN_ON_SUBQUERY;
import static org.elasticsearch.xpack.esql.action.EsqlCapabilities.Cap.JOIN_ON_SUBQUERY_REMOTE;
import static org.elasticsearch.xpack.esql.action.EsqlCapabilities.Cap.JOIN_PLANNING_V1;
import static org.elasticsearch.xpack.esql.action.EsqlCapabilities.Cap.METADATA_FIELDS_REMOTE_TEST;
import static org.elasticsearch.xpack.esql.action.EsqlCapabilities.Cap.METRICS_INFO_COMMAND;
import static org.elasticsearch.xpack.esql.action.EsqlCapabilities.Cap.ML_ANOMALIES;
import static org.elasticsearch.xpack.esql.action.EsqlCapabilities.Cap.NAMED_SUBQUERY_LET;
import static org.elasticsearch.xpack.esql.action.EsqlCapabilities.Cap.RERANK;
import static org.elasticsearch.xpack.esql.action.EsqlCapabilities.Cap.SUBQUERY_IN_FROM_COMMAND;
import static org.elasticsearch.xpack.esql.action.EsqlCapabilities.Cap.TEXT_EMBEDDING_FUNCTION;
import static org.elasticsearch.xpack.esql.action.EsqlCapabilities.Cap.TS_INFO_COMMAND;
import static org.elasticsearch.xpack.esql.action.EsqlCapabilities.Cap.VIEWS_WITH_BRANCHING;
import static org.elasticsearch.xpack.esql.action.EsqlCapabilities.Cap.VIEWS_WITH_NO_BRANCHING;
import static org.elasticsearch.xpack.esql.action.EsqlCapabilities.Cap.WHERE_IN_SUBQUERY_WITHOUT_VIEW;
import static org.elasticsearch.xpack.esql.action.EsqlCapabilities.Cap.WHERE_IN_SUBQUERY_WITH_VIEW;
import static org.elasticsearch.xpack.esql.qa.rest.RestEsqlTestCase.doesntHaveCapabilities;
import static org.elasticsearch.xpack.esql.qa.rest.RestEsqlTestCase.hasCapabilities;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;

/**
 * Abstract base for per-csv-spec-file test classes generated by the Gradle build.
 * The two clusters (remote and local) are shared across all generated subclasses via
 * {@code shared(true)} in {@link Clusters}, so they start once for the whole JVM and
 * data is ingested exactly once (guarded by the {@code INGEST} lock in
 * {@link EsqlSpecTestCase}).
 * <p>
 * This suite loads the data into either the local cluster or the remote cluster, then
 * runs spec tests with CCQ. Some spec tests prevent splitting data across multiple
 * shards/indices/clusters.
 */
// Each generated class covers one csv-spec file and should complete in a few minutes at most
@ThreadLeakFilters(filters = TestClustersThreadFilter.class)
public abstract class AbstractMultiClusterSpecIT extends EsqlSpecTestCase {
    private static final Path CSV_DATA_PATH = CsvTestUtils.createCsvDataDirectory();

    static ElasticsearchCluster remoteCluster = Clusters.remoteCluster(CSV_DATA_PATH, LOGGING_CLUSTER_SETTINGS, true);
    static ElasticsearchCluster localCluster = Clusters.localCluster(CSV_DATA_PATH, remoteCluster, LOGGING_CLUSTER_SETTINGS, true);

    @ClassRule
    public static TestRule clusterRule = RuleChain.outerRule(remoteCluster).around(localCluster);

    private static TestFeatureService remoteFeaturesService;
    private static RestClient remoteClusterClient;
    static DataLocation dataLocation = null;

    private static final Set<String> LOCAL_ONLY_INFERENCE_CAPABILITIES = Set.of(
        RERANK.capabilityName(),
        COMPLETION.capabilityName(),
        DECISION_COMMAND.capabilityName(),
        TEXT_EMBEDDING_FUNCTION.capabilityName(),
        EMBEDDING_FUNCTION.capabilityName(),
        DENSE_VECTOR_COMMAND.capabilityName()
    );

    private static final RequestOptions DEPRECATED_DEFAULT_METRIC_WARNING_HANDLER = RequestOptions.DEFAULT.toBuilder()
        .setWarningsHandler(warnings -> {
            if (warnings.isEmpty()) {
                return false;
            } else {
                for (String warning : warnings) {
                    if ("Parameter [default_metric] is deprecated and will be removed in a future version".equals(warning) == false) {
                        return true;
                    }
                }
                return false;
            }
        })
        .build();

    protected AbstractMultiClusterSpecIT(
        String fileName,
        String groupName,
        String testName,
        Integer lineNumber,
        CsvTestCase testCase,
        String instructions
    ) {
        super(fileName, groupName, testName, lineNumber, convertToRemoteIndices(testCase), instructions);
    }

    // TODO: think how to handle this better
    public static final Set<String> NO_REMOTE_LOOKUP_JOIN_TESTS = Set.of(
        // Lookup join after STATS is not supported in CCS yet
        "statsAndLookupIPAndMessageFromIndex",
        "joinMaskingRegex",
        "statsAndLookupIPFromIndex",
        "statsAndLookupMessageFromIndex",
        "mvJoinKeyOnTheLookupIndexAfterStats",
        "mvJoinKeyOnFromAfterStats",
        "lookupBlocksAfterStatsWithRenamesAndLimit",
        // Lookup join after SORT is not supported in CCS yet
        "nullifiedJoinKeyToPurgeTheJoin",
        "sortBeforeAndAfterJoin",
        "sortEvalBeforeLookup",
        "sortBeforeAndAfterMultipleJoinAndMvExpand",
        "lookupJoinAfterTopNAndRemoteEnrich",
        "lookupJoinOnTwoFieldsAfterTop",
        "lookupJoinOnTwoFieldsMultipleTimes",
        // Lookup join after LIMIT is not supported in CCS yet
        "lookupJoinAfterLimitAndRemoteEnrich",
        "lookupJoinExpressionAfterLimitAndRemoteEnrich",
        "lookupJoinWithSemanticFilterDeduplicationComplex",
        // Lookup join after FORK is not support in CCS yet
        "forkBeforeLookupJoin",
        "anyAfterForkAndLookupJoin",
        // Lookup join after FROM-union subquery with remote indices is not supported in CCS yet
        "inSubqueryWithInSubqueryInsideFromSubqueryWithLookupJoin",
        "anyAfterSubqueryAndLookupJoin",
        // Lookup join after INLINE STATS (coordinator-only) is not supported in CCS yet
        "Inline stats by and lookup join",
        "lookupBlocksAroundInlineStats",
        "aggFilter_NoGroupMatches_ThenLookupJoin_PastInlineJoin",
        "aggFilter_ThenLookupJoin_PastInlineJoin",
        // Lookup join after STATS (coordinator-only) is not supported in CCS yet
        "Lookup join after stats by",
        // The second LOOKUP JOIN (after STATS) is not supported in CCS yet.
        // Previously passed accidentally: before #152845, Join#replaceChildren dropped the isRemote flag,
        // so postOptimizationVerification never saw isRemote=true on this join.
        // #152845 fixed the flag propagation, exposing that CCS LOOKUP JOIN after STATS is unsupported.
        "Lookup join before and after stats by",
        // A JOIN on a subquery whose left side reads a remote cluster runs on the coordinator, so a remote LOOKUP JOIN can't follow it
        "leftOuterJoinSubqueryThenLookupJoin"
    );

    /**
     * Tests whose short form JOIN target ({@code JOIN x ON k}) is an index loaded into only one cluster. This harness does not
     * rewrite a bare JOIN target, and can't rewrite it to {@code *:x,x} since the short form takes a single pattern, so the
     * join reads the local copy of x, which may hold none of its rows.
     */
    private static final Set<String> SINGLE_CLUSTER_JOIN_SHORT_FORM_TARGET_TESTS = Set.of("loadAllLeftJoinIndexUnmappedFieldsFromLeftSide");

    /**
     * The suite starts loading data and running queries as soon as the local node's own HTTP is up, but the cross-cluster
     * connection to the remote is established asynchronously. Because these suites run with
     * {@code skip_unavailable=true}, a query issued before the remote has connected silently skips it and fails. So we
     * must wait until the remote cluster is ready before starting the test suite.
     */
    @Override
    protected void ensureRemoteClustersConnected() throws Exception {
        // /_remote/info must go to the local (coordinating) cluster only. The shared client() mirrors non-query requests to
        // the remote too, whose nodes lack the remote_cluster_client role and reject it, so build a throwaway local client.
        // connected==true is the meaningful signal (num_nodes_connected is capped by connections_per_cluster=1, not node count).
        HttpHost[] localHosts = parseClusterHosts(localCluster.getHttpAddresses()).toArray(HttpHost[]::new);
        try (RestClient localClient = super.buildClient(restAdminSettings(), localHosts)) {
            assertBusy(() -> {
                var remoteInfo = assertOKAndCreateObjectPath(localClient.performRequest(new Request("GET", "/_remote/info")));
                assertEquals(Boolean.TRUE, remoteInfo.evaluate(Clusters.REMOTE_CLUSTER_NAME + ".connected"));
            }, 60, TimeUnit.SECONDS);
        }
    }

    @Override
    protected void shouldSkipTest(String testName) throws IOException {
        assumeFalse("query parameters in the source command aren't supported in CCS tests", hasParamsInSourceCommand(testCase));
        boolean remoteMetadata = testCase.requiredCapabilities.contains(METADATA_FIELDS_REMOTE_TEST.capabilityName());
        if (remoteMetadata) {
            // remove the capability from the test to enable it
            testCase.requiredCapabilities = testCase.requiredCapabilities.stream()
                .filter(c -> c.equals("metadata_fields_remote_test") == false)
                .toList();
        }
        // Check all capabilities on the local cluster first.
        super.shouldSkipTest(testName);

        // Slice tests need the slice dataset, which is not loaded when either cluster predates the current (renamed)
        // slice parameter (see clusterHasCapability). Slice indexing is unreleased, so skip them in a bwc CCS cluster.
        assumeFalse(
            "Slice indexing is unreleased and unsupported on the older bwc cluster",
            bothClustersAtCurrentVersion() == false
                && testCase.requiredCapabilities.contains(EsqlCapabilities.Cap.METADATA_SLICE.capabilityName())
        );

        assumeTrue(
            "Local cluster must not support " + testCase.missingCapabilitiesLocalCluster + " for test " + testName,
            doesntHaveCapabilities(adminClient(), testCase.missingCapabilitiesLocalCluster)
        );

        assumeTrue(
            "Remote cluster must not support " + testCase.missingCapabilitiesRemoteCluster + " for test " + testName,
            doesntHaveCapabilities(remoteClusterClient(), testCase.missingCapabilitiesRemoteCluster)
        );

        // Filter out capabilities that are required only on the local cluster and then check the remaining on the remote cluster.
        List<String> remoteCapabilities = testCase.requiredCapabilities.stream()
            .filter(c -> LOCAL_ONLY_INFERENCE_CAPABILITIES.contains(c) == false)
            .toList();
        checkCapabilities(remoteClusterClient(), remoteFeaturesService(), testName, remoteCapabilities);

        // Do not run tests including "METADATA _index" or "METADATA _name" unless marked with
        // metadata_fields_remote_test, because they may produce inconsistent results with multiple clusters.
        assumeFalse("can't test with cluster-qualified metadata", (remoteMetadata == false) && hasQualifiedNameMetadata(testCase.query));
        // METRICS_INFO/TS_INFO produce a data_stream column that includes the cluster alias prefix
        // when data is on a remote cluster. Non-remote tests expect the bare data stream name, so
        // they are always skipped in CCS. Remote tests need the data to be on the remote cluster,
        // which is only guaranteed when dataLocation == REMOTE_ONLY.
        boolean hasMetricsOrTsInfo = testCase.requiredCapabilities.contains(METRICS_INFO_COMMAND.capabilityName())
            || testCase.requiredCapabilities.contains(TS_INFO_COMMAND.capabilityName());
        if (hasMetricsOrTsInfo) {
            assumeFalse("METRICS_INFO/TS_INFO non-remote tests skipped in CCS; use *-remote.csv-spec variants", remoteMetadata == false);
            assumeTrue(
                "METRICS_INFO/TS_INFO remote tests require data on the remote cluster (dataLocation=REMOTE_ONLY)",
                dataLocation == DataLocation.REMOTE_ONLY
            );
        }
        Version oldVersion = Version.min(Clusters.localClusterVersion(), Clusters.remoteClusterVersion());
        assumeTrue("Test " + testName + " is skipped on " + oldVersion, isEnabled(testName, instructions, oldVersion));
        if (testCase.requiredCapabilities.contains(INLINE_STATS.capabilityName())
            || testCase.requiredCapabilities.contains(JOIN_PLANNING_V1.capabilityName())) {
            assumeTrue(
                "INLINE STATS in CCS not supported for this version",
                hasCapabilities(adminClient(), List.of(INLINE_STATS_SUPPORTS_REMOTE.capabilityName()))
            );
            assumeTrue(
                "INLINE STATS in CCS not supported for this version",
                hasCapabilities(remoteClusterClient(), List.of(INLINE_STATS_SUPPORTS_REMOTE.capabilityName()))
            );
        }
        if (testCase.requiredCapabilities.contains(JOIN_LOOKUP_V12.capabilityName())
            || testCase.requiredCapabilities.contains(APPROXIMATION_LOOKUP_JOIN_V2.capabilityName())) {
            assumeTrue(
                "LOOKUP JOIN not yet supported in CCS",
                hasCapabilities(adminClient(), List.of(ENABLE_LOOKUP_JOIN_ON_REMOTE.capabilityName()))
            );
        }
        // Tests that use capabilities not supported in CCS
        assumeFalse(
            "This syntax is not supported with remote LOOKUP JOIN",
            NO_REMOTE_LOOKUP_JOIN_TESTS.stream().anyMatch(testName::contains)
        );
        // Tests that do SORT before LOOKUP JOIN - not supported in CCS
        assumeFalse(
            "LOOKUP JOIN after SORT not yet supported in CCS",
            testName.contains("OnTheCoordinator") && testCase.requiredCapabilities.contains(JOIN_LOOKUP_V12.capabilityName())
        );
        if (testCase.requiredCapabilities.contains(JOIN_ON_SUBQUERY.capabilityName())) {
            // The join runs on the coordinating cluster, so only the local cluster needs to support remote indices.
            assumeTrue(
                "JOIN on a subquery in CCS not supported for this version",
                hasCapabilities(adminClient(), List.of(JOIN_ON_SUBQUERY_REMOTE.capabilityName()))
            );
            assumeFalse(
                "The short form JOIN target is an index loaded into only one cluster",
                SINGLE_CLUSTER_JOIN_SHORT_FORM_TARGET_TESTS.contains(testName)
            );
        }

        if (testCase.requiredCapabilities.contains(FORK_V9.capabilityName())) {
            assumeTrue(
                "FORK not yet supported with CCS",
                hasCapabilities(adminClient(), List.of(ENABLE_FORK_FOR_REMOTE_INDICES_V2.capabilityName()))
            );
        }

        // MultiCluster CCS does not yet support VIEWS, due to rewriting FROM name to FROM *:name
        assumeFalse("VIEWS not yet supported in CCS", testCase.requiredCapabilities.contains(VIEWS_WITH_NO_BRANCHING.capabilityName()));
        assumeFalse("VIEWS not yet supported in CCS", testCase.requiredCapabilities.contains(VIEWS_WITH_BRANCHING.capabilityName()));
        assumeFalse("VIEWS not yet supported in CCS", testCase.requiredCapabilities.contains(ML_ANOMALIES.capabilityName()));

        assumeFalse(
            "Dense vector equality is not supported in CCS unless all nodes support it",
            bothClustersAtCurrentVersion() == false && testCase.requiredCapabilities.contains(DENSE_VECTOR_EQUALITY.capabilityName())
        );
        assumeFalse(
            "DENSE_VECTOR command is not supported in CCS unless all nodes support it",
            bothClustersAtCurrentVersion() == false && testCase.requiredCapabilities.contains(DENSE_VECTOR_COMMAND.capabilityName())
        );
        assumeFalse(
            "DECISION command is not supported in CCS unless all nodes support it",
            bothClustersAtCurrentVersion() == false && testCase.requiredCapabilities.contains(DECISION_COMMAND.capabilityName())
        );

        assumeFalse("the subquery rewrite of this harness does not rewrite EQL sources for CCS", hasEqlAndSubqueries(testCase));
    }

    private TestFeatureService remoteFeaturesService() throws IOException {
        if (remoteFeaturesService == null) {
            var remoteNodeVersions = readVersionsFromNodesInfo(remoteClusterClient());
            remoteFeaturesService = createTestFeatureService(
                getClusterStateFeatures(remoteClusterClient()),
                fromSemanticVersions(remoteNodeVersions)
            );
        }
        return remoteFeaturesService;
    }

    private RestClient remoteClusterClient() throws IOException {
        if (remoteClusterClient == null) {
            HttpHost[] remoteHosts = parseClusterHosts(remoteCluster.getHttpAddresses()).toArray(HttpHost[]::new);
            remoteClusterClient = super.buildClient(restAdminSettings(), remoteHosts);
        }
        return remoteClusterClient;
    }

    @AfterClass
    public static void closeRemoteClusterClient() throws IOException {
        IOUtils.close(remoteClusterClient);
        remoteClusterClient = null;
        remoteFeaturesService = null;
        dataLocation = null;
    }

    @Override
    protected Path getCsvDataPath() {
        return CSV_DATA_PATH;
    }

    @Override
    protected String getTestRestCluster() {
        return localCluster.getHttpAddresses();
    }

    @Override
    protected RestClient buildClient(Settings settings, HttpHost[] localHosts) throws IOException {
        RestClient localClient = super.buildClient(settings, localHosts);
        HttpHost[] remoteHosts = parseClusterHosts(remoteCluster.getHttpAddresses()).toArray(HttpHost[]::new);
        RestClient remoteClient = super.buildClient(settings, remoteHosts);
        return twoClients(localClient, remoteClient);
    }

    // These indices are used in metadata tests so we want them on remote only for consistency
    public static final List<String> METADATA_INDICES = List.of("employees", "apps", "ul_logs");

    // These are lookup indices, we want them on both remotes and locals
    public static final Set<String> LOOKUP_INDICES = CSV_DATASET.values()
        .stream()
        .filter(td -> td.settingFileName() != null && td.settingFileName().equals("lookup-settings.json"))
        .map(CsvTestsDataLoader.TestDataset::indexName)
        .collect(toSet());

    public static final Set<String> LOOKUP_ENDPOINTS = LOOKUP_INDICES.stream().map(i -> "/" + i + "/_bulk").collect(toSet());

    public static final Set<String> ENRICH_ENDPOINTS = ENRICH_POLICIES.values()
        .stream()
        .map(p -> "/" + p.index() + "/_bulk")
        .collect(toSet());

    /**
     * Indices ingested into <em>both</em> the local and the remote cluster: enrich source indices  and lookup indices
     * (see {@link #twoClients}, which dispatches their {@code _bulk} requests to  both clusters). When such an index appears as a source
     * inside a subquery it must be rewritten  to either local-only or the remote-only pattern rather than {@code *:index,index}; otherwise
     * the union matches the identical rows on both clusters and double-counts them. This mirrors the {@code onlyRemotes} handling
     * {@link #convertToRemoteIndices} applies to top-level FROM commands.
     */
    private static final Set<String> INDICES_ON_BOTH_CLUSTERS = Set.copyOf(
        Stream.concat(LOOKUP_INDICES.stream(), ENRICH_POLICIES.values().stream().map(CsvTestsDataLoader.EnrichConfig::index))
            .map(name -> name.toLowerCase(Locale.ROOT))
            .collect(toSet())
    );

    /**
     * Creates a new mock client that dispatches every request to both the local and remote clusters, excluding _bulk, _query,
     *  and _inference requests :
     * - '_bulk' requests are randomly sent to either the local or remote cluster to populate data. Some spec tests, such as AVG,
     *   prevent the splitting of bulk requests.
     * - '_query' requests are dispatched to the local cluster only, as we are testing cross-cluster queries.
     * - '_inference' requests go to the local cluster, and are mirrored to the remote when it can host the inference
     *   test service, so that a dataset naming an inference endpoint can be loaded into either cluster.
     */
    static RestClient twoClients(RestClient localClient, RestClient remoteClient) throws IOException {
        RestClient twoClients = mock(RestClient.class);
        assertNotNull("data location was set", dataLocation);
        // write to a single cluster for now due to the precision of some functions such as avg and tests related to updates
        final RestClient bulkClient = dataLocation == DataLocation.REMOTE_ONLY ? remoteClient : randomFrom(localClient, remoteClient);
        when(twoClients.performRequest(any())).then(invocation -> {
            Request request = invocation.getArgument(0);
            String endpoint = request.getEndpoint();
            if (endpoint.startsWith("/_query")) {
                return localClient.performRequest(request);
            } else if (endpoint.startsWith("/_inference")) {
                // Endpoints must exist wherever an index that names them is created, so mirror them onto the remote
                // whenever it can host the test service. The local response is the one callers see.
                if (Clusters.remoteClusterSupportsInferenceTestService()) {
                    Request[] inferenceClones = cloneRequests(request, 2);
                    Response resp1 = remoteClient.performRequest(inferenceClones[0]);
                    Response resp2 = localClient.performRequest(inferenceClones[1]);
                    assertEquals(resp1.getStatusLine().getStatusCode(), resp2.getStatusLine().getStatusCode());
                    return resp2;
                }
                return localClient.performRequest(request);
            } else if (endpoint.endsWith("/_bulk") && METADATA_INDICES.stream().anyMatch(i -> endpoint.equals("/" + i + "/_bulk"))) {
                return remoteClient.performRequest(request);
            } else if (endpoint.endsWith("/_bulk")
                && ENRICH_ENDPOINTS.contains(endpoint) == false
                && LOOKUP_ENDPOINTS.contains(endpoint) == false) {
                    return bulkClient.performRequest(request);
                } else {
                    request.setOptions(DEPRECATED_DEFAULT_METRIC_WARNING_HANDLER);
                    Request[] clones = cloneRequests(request, 2);
                    Response resp1 = remoteClient.performRequest(clones[0]);
                    Response resp2 = localClient.performRequest(clones[1]);
                    assertEquals(resp1.getStatusLine().getStatusCode(), resp2.getStatusLine().getStatusCode());
                    return resp2;
                }
        });
        doAnswer(invocation -> {
            IOUtils.close(localClient, remoteClient);
            return null;
        }).when(twoClients).close();
        return twoClients;
    }

    enum DataLocation {
        REMOTE_ONLY,
        ANY_CLUSTER
    }

    static Request[] cloneRequests(Request orig, int numClones) throws IOException {
        Request[] clones = new Request[numClones];
        for (int i = 0; i < clones.length; i++) {
            clones[i] = new Request(orig.getMethod(), orig.getEndpoint());
            clones[i].addParameters(orig.getParameters());
            clones[i].setOptions(orig.getOptions());
        }
        HttpEntity entity = orig.getEntity();
        if (entity != null) {
            byte[] bytes = entity.getContent().readAllBytes();
            entity.getContent().close();
            for (Request clone : clones) {
                ByteArrayInputStream cloneInput = new ByteArrayInputStream(bytes);
                HttpEntity cloneEntity = spy(entity);
                when(cloneEntity.getContent()).thenReturn(cloneInput);
                clone.setEntity(cloneEntity);
            }
        }
        return clones;
    }

    /**
     * Whether the query parameters are used in the source command, like {@code PROMQL index=?idx ...}. The conversion to remote
     * indices parses the source command without the parameters, and can't rewrite an index name passed as a parameter.
     */
    private static boolean hasParamsInSourceCommand(CsvSpecReader.CsvTestCase testCase) {
        if (testCase.params.isEmpty()) {
            return false;
        }
        String sourceCommand = EsqlTestUtils.sourceCommand(testCase.query);
        // Also true for a "?" inside a string literal: a rare case, where it only skips a test that could run.
        return sourceCommand != null && sourceCommand.contains("?");
    }

    /**
     * Convert FROM employees ... => FROM *:employees,employees
     */
    static CsvSpecReader.CsvTestCase convertToRemoteIndices(CsvSpecReader.CsvTestCase testCase) {
        if (dataLocation == null) {
            dataLocation = randomFrom(DataLocation.values());
        }
        if (hasParamsInSourceCommand(testCase) || hasEqlAndSubqueries(testCase)) {
            // skipped in shouldSkipTest
            return testCase;
        }
        if (hasSubqueries(testCase)) {
            return convertSubqueryToRemoteIndices(testCase);
        }
        String query = testCase.query;
        // If true, we're using *:index, otherwise we're using *:index,index
        boolean onlyRemotes = canUseRemoteIndicesOnly() && randomBoolean();
        // Check if query contains enrich source indices - these are loaded into both clusters,
        // so we should use onlyRemotes=true to avoid duplicates
        var enrichSourceIndices = ENRICH_POLICIES.values().stream().map(CsvTestsDataLoader.EnrichConfig::index).collect(toSet());
        if (onlyRemotes == false && EsqlTestUtils.queryContainsIndices(query, enrichSourceIndices)) {
            onlyRemotes = true;
        }
        testCase.query = EsqlTestUtils.addRemoteIndices(testCase.query, LOOKUP_INDICES, onlyRemotes);

        int offset = testCase.query.length() - query.length();
        if (offset != 0) {
            final String pattern = "\\b1:(\\d+)\\b";
            final Pattern regex = Pattern.compile(pattern);
            int rewrittenFrom = Arrays.mismatch(query.toCharArray(), testCase.query.toCharArray());
            testCase.adjustExpectedWarnings(warning -> regex.matcher(warning).replaceAll(match -> {
                int position = Integer.parseInt(match.group(1));
                return "1:" + (position - 1 > rewrittenFrom ? position + offset : position);
            }));
        }
        return testCase;
    }

    private static boolean hasSubqueries(CsvSpecReader.CsvTestCase testCase) {
        return testCase.requiredCapabilities.contains(WHERE_IN_SUBQUERY_WITHOUT_VIEW.capabilityName())
            || testCase.requiredCapabilities.contains(WHERE_IN_SUBQUERY_WITH_VIEW.capabilityName())
            || testCase.requiredCapabilities.contains(SUBQUERY_IN_FROM_COMMAND.capabilityName())
            || testCase.requiredCapabilities.contains(JOIN_ON_SUBQUERY.capabilityName())
            || testCase.requiredCapabilities.contains(NAMED_SUBQUERY_LET.capabilityName());
    }

    private static boolean hasEqlAndSubqueries(CsvSpecReader.CsvTestCase testCase) {
        return testCase.requiredCapabilities.contains(EQL_COMMAND.capabilityName()) && hasSubqueries(testCase);
    }

    static boolean canUseRemoteIndicesOnly() {
        // If the data is indexed only into the remote cluster, we can query only the remote indices.
        // However, due to the union types bug in CCS, we must include the local indices in versions without the fix.
        return dataLocation == DataLocation.REMOTE_ONLY && Clusters.bwcVersion().onOrAfter(Version.V_9_1_0);
    }

    // _name aliases _index on an index, so a remote row answers it with the cluster-qualified name just as
    // _index does, and a spec written against a single cluster expects the bare one.
    private static final Pattern HAS_QUALIFIED_NAME_METADATA = Pattern.compile(
        "metadata\\s+[^|=]*(_index|_name)",
        Pattern.CASE_INSENSITIVE
    );

    static boolean hasQualifiedNameMetadata(String query) {
        return HAS_QUALIFIED_NAME_METADATA.matcher(query).find();
    }

    @Override
    protected boolean enableRoundingDoubleValuesOnAsserting() {
        return true;
    }

    @Override
    protected boolean supportsSemanticTextInference() {
        // The semantic_text dataset's mapping names its inference endpoints, and dataLocation decides at random
        // which cluster receives the bulk load, so both clusters have to be able to host the test service.
        return Clusters.bothClustersSupportInferenceTestService();
    }

    @Override
    protected boolean supportsInferenceTestServiceOnLocalCluster() {
        return Clusters.localClusterSupportsInferenceTestService();
    }

    @Override
    protected boolean supportsIndexModeLookup() {
        return hasCapabilities(adminClient(), List.of(JOIN_LOOKUP_V12.capabilityName()));
    }

    @Override
    protected boolean supportsSourceFieldMapping() {
        return false;
    }

    /**
     * The local cluster coordinates and the remote cluster runs the part of the query that reads its indices,
     * so an older cluster on either side can drop warnings.
     */
    @Override
    protected boolean mayDropWarnings() {
        return versionMayDropWarnings(Clusters.bwcVersion());
    }

    @Override
    protected boolean supportsTook() {
        // We don't read took properly in multi-cluster tests.
        return false;
    }

    @Override
    protected boolean supportsViews() {
        // MultiCluster CCS does not yet support VIEWS, due to rewriting FROM name to FROM *:name
        // In particular, we do not want to load views definitions, because that messes with `FROM *` queries
        // See, for example, "lookup-join/enrichLookupStatsBug"
        return false;
    }

    @Override
    protected boolean clusterHasCapability(EsqlCapabilities.Cap capability) {
        // Skip loading the slice dataset when a cluster predates the current (renamed) slice parameter: slice indexing
        // is unreleased, so the older bwc cluster cannot ingest it via the `slice` bulk parameter.
        if (capability == EsqlCapabilities.Cap.METADATA_SLICE && bothClustersAtCurrentVersion() == false) {
            return false;
        }
        try {
            return super.clusterHasCapability(capability) && hasCapabilities(remoteClusterClient(), List.of(capability.capabilityName()));
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }

    private static boolean bothClustersAtCurrentVersion() {
        return Version.min(Clusters.localClusterVersion(), Clusters.remoteClusterVersion()).before(Version.CURRENT) == false;
    }

    private static final Pattern WHITESPACE = Pattern.compile("\\s+");

    /**
     * Convert index patterns and subqueries in FROM and WHERE IN subqueries to use remote
     * indices for a given test case.
     */
    private static CsvSpecReader.CsvTestCase convertSubqueryToRemoteIndices(CsvSpecReader.CsvTestCase testCase) {
        String query = testCase.query;
        String converted = EsqlTestUtils.convertSubqueryToRemoteIndices(query, INDICES_ON_BOTH_CLUSTERS);
        // The rewrite puts the query on one line. When it adds no remote index, as for a query that reads only ROWs, keep the query as
        // written, so the positions in its expected warnings still hold.
        if (WHITESPACE.matcher(converted).replaceAll("").equals(WHITESPACE.matcher(query).replaceAll("")) == false) {
            testCase.query = converted;
        }
        return testCase;
    }
}
