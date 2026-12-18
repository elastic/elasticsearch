/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionType;
import org.elasticsearch.action.support.ActionFilters;
import org.elasticsearch.action.support.TransportAction;
import org.elasticsearch.client.RestClient;
import org.elasticsearch.client.internal.node.NodeClient;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.logging.HeaderWarning;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.ArrayUtils;
import org.elasticsearch.compute.operator.OperatorStatus;
import org.elasticsearch.index.mapper.extras.MapperExtrasPlugin;
import org.elasticsearch.index.store.Store;
import org.elasticsearch.ingest.common.IngestCommonPlugin;
import org.elasticsearch.injection.guice.Inject;
import org.elasticsearch.license.LicenseService;
import org.elasticsearch.license.XPackLicenseState;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.protocol.xpack.XPackInfoRequest;
import org.elasticsearch.protocol.xpack.XPackInfoResponse;
import org.elasticsearch.reindex.ReindexPlugin;
import org.elasticsearch.test.ESIntegTestCase.ClusterScope;
import org.elasticsearch.test.junit.annotations.TestLogging;
import org.elasticsearch.test.rest.ESRestTestCase;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.xpack.core.LocalStateCompositeXPackPlugin;
import org.elasticsearch.xpack.core.XPackSettings;
import org.elasticsearch.xpack.core.action.TransportXPackInfoAction;
import org.elasticsearch.xpack.core.action.XPackInfoFeatureAction;
import org.elasticsearch.xpack.core.action.XPackInfoFeatureResponse;
import org.elasticsearch.xpack.core.enrich.action.ExecuteEnrichPolicyAction;
import org.elasticsearch.xpack.core.enrich.action.GetEnrichPolicyAction;
import org.elasticsearch.xpack.enrich.EnrichPlugin;
import org.elasticsearch.xpack.esql.CsvTestsDataLoader;
import org.elasticsearch.xpack.esql.datasources.datasource.TestEncryptionServicePlugin;
import org.elasticsearch.xpack.esql.enrich.LookupFromIndexOperator;
import org.elasticsearch.xpack.esql.enrich.StreamingLookupFromIndexOperator;
import org.elasticsearch.xpack.esql.plugin.EsqlPlugin;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import static org.elasticsearch.test.ESIntegTestCase.Scope.SUITE;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.getValuesList;
import static org.elasticsearch.xpack.esql.action.EsqlQueryRequest.syncEsqlQueryRequest;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.startsWith;

@ClusterScope(scope = SUITE, numDataNodes = 1, numClientNodes = 0, supportsDedicatedMasters = false)
@TestLogging(
    // The JSON plan logger is under org.elasticsearch.xpack.esql, so TRACE there would also dump every plan of the 100 lookup chains as
    // JSON
    value = "org.elasticsearch.xpack.esql:TRACE,org.elasticsearch.compute:TRACE,org.elasticsearch.xpack.esql.plan.json:INFO",
    reason = "debug lookup join expression resolution"
)

/**
 * This test is used to test LOOKUP JOIN and ENRICH functionality in ESQL.
 * It is similar to the csv-spec tests, but loads only the needed indices and policies
 * for the current specific test case and on demand.
 * This allows rapid debugging of certain test cases without waiting for all indices to load
 */
public class LookupJoinIT extends AbstractEsqlIntegTestCase {

    private static final Logger logger = LogManager.getLogger(LookupJoinIT.class);

    // Index name constants
    private static final String EMPLOYEES_INDEX = "employees";
    private static final String AGES_INDEX = "ages";
    private static final String BOOKS_INDEX = "books";
    private static final String DATE_NANOS_INDEX = "date_nanos";
    private static final String LANGUAGES_INDEX = "languages";
    private static final String LANGUAGES_LOOKUP_INDEX = "languages_lookup";
    private static final String LANGUAGES_MIXED_NUMERICS_INDEX = "languages_mixed_numerics";
    private static final String MESSAGE_TYPES_LOOKUP_INDEX = "message_types_lookup";
    private static final String SAMPLE_DATA_INDEX = "sample_data";

    // Enrich policy name constants
    private static final String AGES_POLICY = "ages_policy";
    private static final String LANGUAGES_POLICY = "languages_policy";

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        List<Class<? extends Plugin>> plugins = new ArrayList<>();
        plugins.add(TestEncryptionServicePlugin.class);
        plugins.add(EsqlPluginWithEnterpriseOrTrialLicense.class);
        plugins.add(MapperExtrasPlugin.class);
        plugins.add(LocalStateEnrich.class);
        plugins.add(IngestCommonPlugin.class);
        plugins.add(ReindexPlugin.class);
        return plugins;
    }

    public static class LocalStateEnrich extends LocalStateCompositeXPackPlugin {

        public LocalStateEnrich(final Settings settings, final Path configPath) throws Exception {
            super(settings, configPath);

            plugins.add(new EnrichPlugin(settings) {
                @Override
                protected XPackLicenseState getLicenseState() {
                    return this.getLicenseState();
                }
            });
        }

        public static class EnrichTransportXPackInfoAction extends TransportXPackInfoAction {
            @Inject
            public EnrichTransportXPackInfoAction(
                TransportService transportService,
                ActionFilters actionFilters,
                LicenseService licenseService,
                NodeClient client
            ) {
                super(transportService, actionFilters, licenseService, client);
            }

            @Override
            protected List<ActionType<XPackInfoFeatureResponse>> infoActions() {
                return Collections.singletonList(XPackInfoFeatureAction.ENRICH);
            }
        }

        @Override
        protected Class<? extends TransportAction<XPackInfoRequest, XPackInfoResponse>> getInfoAction() {
            return EnrichTransportXPackInfoAction.class;
        }
    }

    @Override
    protected boolean addMockHttpTransport() {
        return false;  // Need real HTTP transport for RestClient
    }

    @Override
    protected Settings nodeSettings(int nodeOrdinal, Settings otherSettings) {
        return Settings.builder()
            .put(super.nodeSettings(nodeOrdinal, otherSettings))
            .put(Store.STORE_METRICS_ENABLED_SETTING.getKey(), true)
            // Disable security to avoid security context issues with enrich policy actions
            .put(XPackSettings.SECURITY_ENABLED.getKey(), false)
            .build();
    }

    /**
     * Ensures the specified indices exist, loading them if they don't.
     * Uses CsvTestsDataLoader.CSV_DATASET_MAP to get index definitions.
     * Only loads the indices that are explicitly requested.
     */
    private void ensureIndices(List<String> indexNames) throws IOException {
        RestClient restClient = getRestClient();

        for (String indexName : indexNames) {
            CsvTestsDataLoader.TestDataset dataset = CsvTestsDataLoader.CSV_DATASET.get(indexName);
            if (dataset == null) {
                throw new IllegalArgumentException("No definition found for index: " + indexName);
            }

            if (indexExists(indexName) == false) {
                // Ensure standard settings for test indices
                var indexSettings = Settings.builder()
                    .put(dataset.loadSettings())
                    .put("index.number_of_shards", 1)
                    .put("index.number_of_replicas", 0)
                    .build();

                // Create index - let exceptions propagate so test fails immediately
                ESRestTestCase.createIndex(restClient, indexName, indexSettings, dataset.loadMappings(), null);

                // Load CSV data if available
                if (dataset.hasData()) {
                    CsvTestsDataLoader.loadCsvData(restClient, indexName, dataset.streamData(), dataset.allowSubFields());
                }

                refresh(indexName);
                ensureGreen(indexName);
            } else {
                // Index exists, but verify it's ready
                refresh(indexName);
                ensureGreen(indexName);
            }
        }
    }

    /**
     * Ensures the specified enrich policies exist, creating and executing them if they don't.
     * Uses CsvTestsDataLoader.ENRICH_POLICIES to get policy definitions.
     */
    private void ensureEnrichPolicies(List<String> policyNames) throws IOException {
        RestClient restClient = getRestClient();

        for (String policyName : policyNames) {
            CsvTestsDataLoader.EnrichConfig config = CsvTestsDataLoader.ENRICH_POLICIES.get(policyName);
            if (config == null) {
                throw new IllegalArgumentException("No definition found for enrich policy: " + policyName);
            }

            // Check if policy already exists
            var response = client().execute(
                GetEnrichPolicyAction.INSTANCE,
                new GetEnrichPolicyAction.Request(TEST_REQUEST_TIMEOUT, policyName)
            ).actionGet();
            var existingPolicies = response.getPolicies();
            boolean policyExists = existingPolicies.stream().anyMatch(p -> p.getName().equals(policyName));

            // Check if enrich index exists (the alias .enrich-{policy_name})
            boolean enrichIndexExists = indexExists(".enrich-" + policyName);

            if (policyExists == false) {
                // Use CsvTestsDataLoader to load the enrich policy (it handles both creation and execution)
                CsvTestsDataLoader.loadEnrichPolicy(restClient, config);
                ensureGreen(); // Wait for enrich index to be ready
            }
            if (enrichIndexExists == false) {
                client().execute(
                    ExecuteEnrichPolicyAction.INSTANCE,
                    new ExecuteEnrichPolicyAction.Request(TEST_REQUEST_TIMEOUT, policyName)
                ).actionGet();
                ensureGreen(); // Wait for enrich index to be ready
            }
        }
    }

    private EsqlQueryResponse runQuery(String query) {
        return run(syncEsqlQueryRequest(query));
    }

    // Test case ported from enrichAgesStatsYear in enrich.csv-spec
    public void testEnrichAgesStatsYear() throws IOException {
        // Required indices and enrich policies for this test
        ensureIndices(List.of(EMPLOYEES_INDEX, AGES_INDEX));
        ensureEnrichPolicies(List.of(AGES_POLICY));

        String query = String.format(Locale.ROOT, """
            FROM %s
            | WHERE birth_date > "1960-01-01"
            | EVAL birth_year = DATE_EXTRACT("year", birth_date)
            | EVAL age = 2022 - birth_year
            | ENRICH ages_policy ON age WITH age_group = description
            | STATS count=count(age_group) BY age_group, birth_year
            | KEEP birth_year, age_group, count
            | SORT birth_year DESC
            """, EMPLOYEES_INDEX);

        try (EsqlQueryResponse response = runQuery(query)) {
            assertValues(
                response.values(),
                List.of(
                    List.of(1965L, "Middle-aged", 1L),
                    List.of(1964L, "Middle-aged", 4L),
                    List.of(1963L, "Middle-aged", 7L),
                    List.of(1962L, "Senior", 6L),
                    List.of(1961L, "Senior", 8L),
                    List.of(1960L, "Senior", 8L)
                )
            );
        }
    }

    // Test ported from csv-spec:lookup-join.floatJoinScaledFloat
    // Tests LOOKUP JOIN with mixed numeric fields, specifically float to scaled_float conversion
    public void testFloatJoinScaledFloat() throws IOException {
        // Required indices and enrich policies for this test
        ensureIndices(List.of(LANGUAGES_MIXED_NUMERICS_INDEX));

        // Run the query
        String query = String.format(Locale.ROOT, """
            FROM %s
            | WHERE language_code_float IS NOT NULL
            | EVAL language_code_scaled_float = language_code_float
            | LOOKUP JOIN %s ON language_code_scaled_float
            | SORT language_code_scaled_float, language_name
            | KEEP language_code_scaled_float, language_name
            """, LANGUAGES_MIXED_NUMERICS_INDEX, LANGUAGES_MIXED_NUMERICS_INDEX);

        try (EsqlQueryResponse response = runQuery(query)) {
            assertValues(
                response.values(),
                List.of(
                    List.of(-3.4028234663852886E38, "min_long"),
                    List.of(-3.4028234663852886E38, "min_long_minus_1"),
                    List.of(-9.223372036854776E18, "min_long"),
                    List.of(-9.223372036854776E18, "min_long"),
                    List.of(-9.223372036854776E18, "min_long_minus_1"),
                    List.of(-9.223372036854776E18, "min_long_minus_1"),
                    List.of(-2.147483648E9, "min_int"),
                    List.of(-2.147483648E9, "min_int"),
                    List.of(-65505.0, "min_half_float_minus_1"),
                    List.of(-65504.0, "min_half_float"),
                    List.of(-32769.0, "min_short_minus_1"),
                    List.of(-32768.0, "min_short"),
                    List.of(-129.0, "min_byte_minus_1"),
                    List.of(-128.0, "min_byte"),
                    List.of(1.0, "English"),
                    List.of(2.0, "French"),
                    List.of(3.0, "Spanish"),
                    List.of(4.0, "German"),
                    List.of(127.0, "max_byte"),
                    List.of(128.0, "max_byte_plus_1"),
                    List.of(32767.0, "max_short"),
                    List.of(32768.0, "max_short_plus_1"),
                    List.of(65504.0, "max_half_float"),
                    List.of(65505.0, "max_half_float_plus_1"),
                    List.of(2.147483648E9, "max_int_plus_1"),
                    List.of(2.147483648E9, "max_int_plus_1"),
                    List.of(2.147483648E9, "max_int_plus_1"),
                    List.of(9.223372036854776E18, "max_long"),
                    List.of(9.223372036854776E18, "max_long"),
                    List.of(9.223372036854776E18, "max_long"),
                    List.of(9.223372036854776E18, "max_long_minus_1"),
                    List.of(9.223372036854776E18, "max_long_minus_1"),
                    List.of(9.223372036854776E18, "max_long_minus_1"),
                    List.of(9.223372036854776E18, "max_long_plus_1"),
                    List.of(9.223372036854776E18, "max_long_plus_1"),
                    List.of(9.223372036854776E18, "max_long_plus_1"),
                    List.of(3.4028234663852886E38, "max_long"),
                    List.of(3.4028234663852886E38, "max_long_minus_1"),
                    List.of(3.4028234663852886E38, "max_long_plus_1")
                )
            );
        }
    }

    // Test ported from csv-spec:lookup-join.lookupMessageFromRowWithShadowing
    // Tests LOOKUP JOIN with shadowing - the type field gets replaced by the lookup result
    public void testLookupMessageFromRowWithShadowing() throws IOException {
        // Required indices and enrich policies for this test
        ensureIndices(List.of(MESSAGE_TYPES_LOOKUP_INDEX));

        // Run the query
        String query = String.format(Locale.ROOT, """
            ROW left = "left", message = "Connected to 10.1.0.1", type = "unknown", right = "right"
            | LOOKUP JOIN %s ON message
            """, MESSAGE_TYPES_LOOKUP_INDEX);

        try (EsqlQueryResponse response = runQuery(query)) {
            assertValues(response.values(), List.of(List.of("left", "Connected to 10.1.0.1", "right", "Success")));
        }
    }

    // Test ported from csv-spec:lookup-join.lookupMessageFromIndexKeep
    // Tests LOOKUP JOIN from an index with KEEP to select specific fields
    public void testLookupMessageFromIndexKeep() throws IOException {
        // Required indices for this test
        ensureIndices(List.of(SAMPLE_DATA_INDEX, MESSAGE_TYPES_LOOKUP_INDEX));

        // Run the query with profiling (added SORT for deterministic results - csv-spec uses ignoreOrder:true)
        String query = String.format(Locale.ROOT, """
            FROM %s
            | LOOKUP JOIN %s ON message
            | KEEP @timestamp, client_ip, event_duration, message, type
            | SORT @timestamp DESC
            """, SAMPLE_DATA_INDEX, MESSAGE_TYPES_LOOKUP_INDEX);

        try (EsqlQueryResponse response = run(syncEsqlQueryRequest(query).profile(true))) {
            assertValues(
                response.values(),
                List.of(
                    List.of("2023-10-23T13:55:01.543Z", "172.21.3.15", 1756467L, "Connected to 10.1.0.1", "Success"),
                    List.of("2023-10-23T13:53:55.832Z", "172.21.3.15", 5033755L, "Connection error", "Error"),
                    List.of("2023-10-23T13:52:55.015Z", "172.21.3.15", 8268153L, "Connection error", "Error"),
                    List.of("2023-10-23T13:51:54.732Z", "172.21.3.15", 725448L, "Connection error", "Error"),
                    List.of("2023-10-23T13:33:34.937Z", "172.21.0.5", 1232382L, "Disconnected", "Disconnected"),
                    List.of("2023-10-23T12:27:28.948Z", "172.21.2.113", 2764889L, "Connected to 10.1.0.2", "Success"),
                    List.of("2023-10-23T12:15:03.360Z", "172.21.2.162", 3450233L, "Connected to 10.1.0.3", "Success")
                )
            );

            // Verify the streaming lookup operator is used by default
            assertLookupOperator(response, true);
        }
    }

    /**
     * Tests that disabling {@code esql.query.lookup_join_streaming} falls back to the non-streaming lookup operator.
     */
    public void testLookupJoinStreamingDisabled() throws IOException {
        // Required indices for this test
        ensureIndices(List.of(SAMPLE_DATA_INDEX, MESSAGE_TYPES_LOOKUP_INDEX));

        String query = String.format(Locale.ROOT, """
            FROM %s
            | LOOKUP JOIN %s ON message
            | KEEP @timestamp, client_ip, event_duration, message, type
            | SORT @timestamp DESC
            """, SAMPLE_DATA_INDEX, MESSAGE_TYPES_LOOKUP_INDEX);

        updateClusterSettings(Settings.builder().put(EsqlPlugin.LOOKUP_JOIN_STREAMING.getKey(), false));
        try (EsqlQueryResponse response = run(syncEsqlQueryRequest(query).profile(true))) {
            assertLookupOperator(response, false);
        } finally {
            updateClusterSettings(Settings.builder().putNull(EsqlPlugin.LOOKUP_JOIN_STREAMING.getKey()));
        }
    }

    /**
     * The non-streaming lookup decides by itself whether an expression join can seek its keys in the terms dictionary,
     * which finds nothing for a {@code keyword} with {@code index: false}.
     */
    public void testExpressionJoinOnKeyWithoutTermsStreamingDisabled() {
        assertExpressionJoinStreamingDisabled("ip", "ip", "type=keyword,index=false");
    }

    public void testExpressionJoinOnAliasKeyStreamingDisabled() {
        // without doc values term queries find nothing, so only seeking the terms of the alias's target passes
        assertExpressionJoinStreamingDisabled("ip_real", "ip_real", "type=keyword,doc_values=false", "ip", "type=alias,path=ip_real");
    }

    private void assertExpressionJoinStreamingDisabled(String indexedAs, String... keyMapping) {
        assertAcked(prepareCreate("firewall").setMapping("ip", "type=keyword"));
        assertAcked(
            prepareCreate("threats").setSettings(Settings.builder().put("index.mode", "lookup").put("index.number_of_shards", 1))
                .setMapping(ArrayUtils.concat(keyMapping, new String[] { "threat_level", "type=keyword" }))
        );
        indexRandom(
            true,
            prepareIndex("firewall").setSource("ip", "192.0.2.1"),
            prepareIndex("firewall").setSource("ip", "203.0.113.5"),
            prepareIndex("threats").setSource(indexedAs, "203.0.113.5", "threat_level", "high")
        );

        String query = """
            FROM firewall
            | RENAME ip AS left_ip
            | LOOKUP JOIN threats ON left_ip == ip
            | KEEP left_ip, threat_level
            | SORT left_ip
            """;
        updateClusterSettings(Settings.builder().put(EsqlPlugin.LOOKUP_JOIN_STREAMING.getKey(), false));
        try (EsqlQueryResponse response = run(syncEsqlQueryRequest(query).profile(true))) {
            assertLookupOperator(response, false);
            assertThat(getValuesList(response), equalTo(List.of(Arrays.asList("192.0.2.1", null), List.of("203.0.113.5", "high"))));
        } finally {
            updateClusterSettings(Settings.builder().putNull(EsqlPlugin.LOOKUP_JOIN_STREAMING.getKey()));
        }
    }

    /**
     * The streaming lookup reads the children of a map-like field on the node that holds the lookup index, which loads them
     * without the rest of the field. The non-streaming lookup loads fields by their name only, so there the join returns the
     * map and the children are read from it. Both give the same rows, for a join on the data node and one on the coordinator.
     */
    public void testChildrenOfLookupMapWithAndWithoutStreaming() {
        assumeTrue("requires reads of the children of a flattened column", EsqlCapabilities.Cap.FLATTENED_KEY_READS.isEnabled());
        assertAcked(prepareCreate("hosts").setMapping("id", "type=keyword"));
        assertAcked(
            prepareCreate("host_attributes").setSettings(Settings.builder().put("index.mode", "lookup").put("index.number_of_shards", 1))
                .setMapping("id", "type=keyword", "attrs", "type=flattened")
        );
        indexRandom(
            true,
            prepareIndex("hosts").setSource("id", "h1"),
            prepareIndex("hosts").setSource("id", "h2"),
            prepareIndex("hosts").setSource("id", "h3"),
            prepareIndex("host_attributes").setSource(Map.of("id", "h1", "attrs", Map.of("name", List.of("a", "b"), "zone", "z1"))),
            prepareIndex("host_attributes").setSource(Map.of("id", "h2", "attrs", Map.of("zone", "z2")))
        );

        assertChildrenWithAndWithoutStreaming("""
            FROM hosts
            | LOOKUP JOIN host_attributes ON id
            | EVAL name = attrs.name, zone = attrs.zone
            | KEEP id, name, zone
            | SORT id
            """, List.of(List.of("h1", List.of("a", "b"), "z1"), Arrays.asList("h2", null, "z2"), Arrays.asList("h3", null, null)));
        // The aggregation makes the data node run the join
        assertChildrenWithAndWithoutStreaming("""
            FROM hosts
            | LOOKUP JOIN host_attributes ON id
            | WHERE attrs.zone IS NOT NULL
            | STATS ids = MV_SORT(VALUES(id)) BY zone = attrs.zone
            | SORT zone
            """, List.of(List.of("h1", "z1"), List.of("h2", "z2")));
        // Each join reads the children of its own map
        assertChildrenWithAndWithoutStreaming("""
            FROM hosts
            | LOOKUP JOIN host_attributes ON id
            | EVAL zone = attrs.zone
            | KEEP id, zone
            | LOOKUP JOIN host_attributes ON id
            | EVAL name = attrs.name
            | KEEP id, zone, name
            | SORT id
            """, List.of(List.of("h1", "z1", List.of("a", "b")), Arrays.asList("h2", "z2", null), Arrays.asList("h3", null, null)));
    }

    private void assertChildrenWithAndWithoutStreaming(String query, List<List<Object>> expected) {
        try (EsqlQueryResponse response = run(syncEsqlQueryRequest(query).profile(true))) {
            assertLookupOperator(response, true);
            assertThat(getValuesList(response), equalTo(expected));
            String lookupPlans = lookupStatuses(response);
            assertThat(lookupPlans, containsString("EXTRACT_FLATTENED_SUBFIELD"));
            assertThat(lookupPlans, not(containsString("FieldExtractExec[attrs{")));
        }
        updateClusterSettings(Settings.builder().put(EsqlPlugin.LOOKUP_JOIN_STREAMING.getKey(), false));
        try (EsqlQueryResponse response = run(syncEsqlQueryRequest(query).profile(true))) {
            assertLookupOperator(response, false);
            assertThat(getValuesList(response), equalTo(expected));
        } finally {
            updateClusterSettings(Settings.builder().putNull(EsqlPlugin.LOOKUP_JOIN_STREAMING.getKey()));
        }
    }

    /**
     * The statuses of the lookup operators of the profile, which have the plans of the node that holds the lookup index.
     */
    private static String lookupStatuses(EsqlQueryResponse response) {
        return response.profile()
            .drivers()
            .stream()
            .flatMap(d -> d.operators().stream())
            .filter(op -> op.operator().contains("LookupOperator"))
            .map(op -> Strings.toString(op.status()))
            .collect(Collectors.joining("\n"));
    }

    private static void assertLookupOperator(EsqlQueryResponse response, boolean expectStreaming) {
        assertNotNull("profile should be present", response.profile());
        List<String> allOperators = response.profile()
            .drivers()
            .stream()
            .flatMap(d -> d.operators().stream())
            .map(OperatorStatus::operator)
            .toList();
        boolean hasStreaming = allOperators.stream().anyMatch(op -> op.contains("StreamingLookupOperator"));
        boolean hasNonStreaming = allOperators.stream()
            .anyMatch(op -> op.contains("LookupOperator") && op.contains("StreamingLookupOperator") == false);
        if (expectStreaming) {
            assertTrue("expected StreamingLookupOperator, got: " + allOperators, hasStreaming);
            assertFalse("unexpected LookupOperator, got: " + allOperators, hasNonStreaming);
        } else {
            assertTrue("expected LookupOperator, got: " + allOperators, hasNonStreaming);
            assertFalse("unexpected StreamingLookupOperator, got: " + allOperators, hasStreaming);
        }
    }

    /**
     * Verifies that LOOKUP JOIN attributes bytes pulled from the
     * lookup-side Lucene store to the corresponding lookup operator status, and that
     * those bytes are reflected in the top-level response {@code bytesRead}.
     */
    public void testBytesReadAccountedForLookupJoin() throws IOException {
        ensureIndices(List.of(SAMPLE_DATA_INDEX, MESSAGE_TYPES_LOOKUP_INDEX));

        String query = String.format(Locale.ROOT, """
            FROM %s
            | LOOKUP JOIN %s ON message
            | KEEP @timestamp, client_ip, event_duration, message, type
            | SORT @timestamp DESC
            """, SAMPLE_DATA_INDEX, MESSAGE_TYPES_LOOKUP_INDEX);

        try (EsqlQueryResponse resp = run(syncEsqlQueryRequest(query).profile(true))) {
            // Top-level aggregate bytes read should be non-zero — combined data-shard and lookup-shard Lucene I/O.
            assertThat(resp.bytesRead(), greaterThan(0L));

            assertNotNull("profile should be present", resp.profile());
            List<OperatorStatus> lookupOperatorStatuses = resp.profile()
                .drivers()
                .stream()
                .flatMap(d -> d.operators().stream())
                .filter(
                    op -> op.status() instanceof LookupFromIndexOperator.Status
                        || op.status() instanceof StreamingLookupFromIndexOperator.StreamingLookupStatus
                )
                .toList();
            assertThat("expected at least one lookup operator in profile", lookupOperatorStatuses, not(Collections.emptyList()));

            long lookupBytesRead = lookupOperatorStatuses.stream().mapToLong(OperatorStatus::bytesRead).sum();
            assertThat("lookup operator(s) should attribute bytes read from the lookup index", lookupBytesRead, greaterThan(0L));
            assertThat(resp.bytesRead(), greaterThanOrEqualTo(lookupBytesRead));
        }
    }

    public void testLookupChainLongerThanTheRuleExecutionLimit() throws IOException {
        assertLookupChain(110, false);
    }

    public void testLookupChainWithSortAndLimit() throws IOException {
        assertLookupChain(99, true);
    }

    private void assertLookupChain(int blocks, boolean sortAndLimit) throws IOException {
        ensureIndices(List.of(EMPLOYEES_INDEX, LANGUAGES_LOOKUP_INDEX));

        StringBuilder chain = new StringBuilder("FROM ").append(EMPLOYEES_INDEX);
        for (int i = 0; i < blocks; i++) {
            chain.append(String.format(Locale.ROOT, """

                | EVAL language_code = languages
                | LOOKUP JOIN %s ON language_code
                | RENAME language_name AS lang%d""", LANGUAGES_LOOKUP_INDEX, i));
            if (sortAndLimit) {
                chain.append("\n| SORT lang").append(i).append(", emp_no\n| LIMIT 1000");
            } else {
                chain.append("\n| DROP language_code");
            }
        }
        String singleBlock = String.format(Locale.ROOT, """
            FROM %s
            | EVAL language_code = languages
            | LOOKUP JOIN %s ON language_code
            | RENAME language_name AS lang
            """, EMPLOYEES_INDEX, LANGUAGES_LOOKUP_INDEX);
        if (sortAndLimit) {
            singleBlock += "\n| SORT lang, emp_no\n| LIMIT 1000";
        }
        String last = "lang" + (blocks - 1);

        String stats = "\n| STATS c = COUNT(*) BY %s\n| SORT %s";
        try (
            EsqlQueryResponse expected = runQuery(singleBlock + String.format(Locale.ROOT, stats, "lang", "lang"));
            EsqlQueryResponse actual = runQuery(chain + String.format(Locale.ROOT, stats, last, last))
        ) {
            assertThat(getValuesList(actual), equalTo(getValuesList(expected)));
        }

        String limit = "\n| KEEP emp_no, %s\n| SORT emp_no\n| LIMIT 20";
        try (
            EsqlQueryResponse expected = runQuery(singleBlock + String.format(Locale.ROOT, limit, "lang"));
            EsqlQueryResponse actual = runQuery(chain + String.format(Locale.ROOT, limit, last))
        ) {
            assertThat(getValuesList(actual), equalTo(getValuesList(expected)));
        }
    }

    /**
     * Test ported from csv-spec:lookup-join.mvJoinKeyOnFrom
     * Tests that multi-value join keys generate the expected warnings.
     * This test uses real transport (not MockTransport) so warnings should propagate correctly.
     * Follows the same pattern as {@link WarningsIT}: send the request to a known coordinator node
     * and read warnings from that node's thread context in the response callback.
     */
    public void testMultiValueJoinKeyWarnings() throws Exception {
        // Required indices for this test
        ensureIndices(List.of(EMPLOYEES_INDEX, LANGUAGES_LOOKUP_INDEX));

        String query = String.format(Locale.ROOT, """
            FROM %s
            | WHERE emp_no < 10006
            | EVAL language_code = salary_change.int
            | LOOKUP JOIN %s ON language_code
            | SORT emp_no
            | KEEP emp_no, language_code, language_name
            """, EMPLOYEES_INDEX, LANGUAGES_LOOKUP_INDEX);

        // Pick a specific coordinator node so we read warnings from the right thread context
        DiscoveryNode coordinator = randomFrom(clusterService().state().nodes().stream().toList());

        CountDownLatch latch = new CountDownLatch(1);
        EsqlQueryRequest request = syncEsqlQueryRequest(query);
        AtomicReference<List<String>> capturedWarnings = new AtomicReference<>();

        client(coordinator.getName()).execute(EsqlQueryAction.INSTANCE, request, ActionListener.running(() -> {
            try {
                // Read warnings from the coordinator node's thread context (same node we sent to)
                var threadpool = internalCluster().getInstance(TransportService.class, coordinator.getName()).getThreadPool();
                Map<String, List<String>> responseHeaders = threadpool.getThreadContext().getResponseHeaders();
                capturedWarnings.set(new ArrayList<>(responseHeaders.getOrDefault("Warning", List.of())));
            } finally {
                latch.countDown();
            }
        }));

        assertTrue("Test timed out", latch.await(30, TimeUnit.SECONDS));

        // Verify warnings were captured
        List<String> warnings = capturedWarnings.get();
        assertNotNull("Warnings should not be null", warnings);

        List<String> warningValues = warnings.stream().map(w -> HeaderWarning.extractWarningValueFromWarningHeader(w, false)).toList();

        // Filter warnings for the LOOKUP JOIN multi-value warning
        List<String> lookupJoinWarnings = warningValues.stream().filter(w -> w.contains("LOOKUP JOIN encountered multi-value")).toList();

        assertThat(
            "Expected LOOKUP JOIN multi-value warning to be present. All warnings: " + warningValues,
            lookupJoinWarnings.size(),
            greaterThanOrEqualTo(1)
        );

        // Verify the source location is correctly propagated (not Line -1:-1 / empty expression).
        // The LOOKUP JOIN is on line 4, column 3 of the query (after "| ").
        assertThat(
            "Warning should contain correct source location, got: " + warningValues,
            warningValues,
            hasItem(startsWith("Line 4:3: evaluation of [LOOKUP JOIN languages_lookup ON language_code] failed"))
        );
        assertThat(
            "Warning should contain correct source location, got: " + warningValues,
            warningValues,
            hasItem(startsWith("Line 4:3: java.lang.IllegalArgumentException: LOOKUP JOIN encountered multi-value"))
        );
    }
}
