/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.esql.qa.rest;

import com.carrotsearch.randomizedtesting.annotations.ParametersFactory;
import com.carrotsearch.randomizedtesting.annotations.TimeoutSuite;

import org.apache.http.HttpEntity;
import org.apache.lucene.tests.util.TimeUnits;
import org.elasticsearch.Version;
import org.elasticsearch.client.Request;
import org.elasticsearch.client.ResponseException;
import org.elasticsearch.client.RestClient;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.features.NodeFeature;
import org.elasticsearch.index.mapper.MappedFieldType;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.test.MapMatcher;
import org.elasticsearch.test.rest.ESRestTestCase;
import org.elasticsearch.test.rest.TestFeatureService;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xpack.esql.AssertWarnings;
import org.elasticsearch.xpack.esql.CsvAssert;
import org.elasticsearch.xpack.esql.CsvSpecReader;
import org.elasticsearch.xpack.esql.CsvSpecReader.CsvTestCase;
import org.elasticsearch.xpack.esql.CsvTestUtils;
import org.elasticsearch.xpack.esql.CsvTestsDataLoader;
import org.elasticsearch.xpack.esql.SpecReader;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.planner.PlannerSettings;
import org.elasticsearch.xpack.esql.plugin.EsqlFeatures;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;
import org.elasticsearch.xpack.esql.qa.rest.RestEsqlTestCase.Mode;
import org.elasticsearch.xpack.esql.qa.rest.RestEsqlTestCase.RequestObjectBuilder;
import org.elasticsearch.xpack.esql.telemetry.TookMetrics;
import org.elasticsearch.xpack.esql.view.RestPutViewAction;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URL;
import java.nio.file.Path;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.elasticsearch.test.MapMatcher.assertMap;
import static org.elasticsearch.test.MapMatcher.matchesMap;
import static org.elasticsearch.xpack.esql.CsvAssert.assertDataWithValueConverter;
import static org.elasticsearch.xpack.esql.CsvAssert.assertMetadata;
import static org.elasticsearch.xpack.esql.CsvTestUtils.TestResults;
import static org.elasticsearch.xpack.esql.CsvTestUtils.assumeFalseLogging;
import static org.elasticsearch.xpack.esql.CsvTestUtils.assumeTrueLogging;
import static org.elasticsearch.xpack.esql.CsvTestUtils.csvFileTemplateResolver;
import static org.elasticsearch.xpack.esql.CsvTestUtils.isEnabled;
import static org.elasticsearch.xpack.esql.CsvTestUtils.loadCsvSpecValues;
import static org.elasticsearch.xpack.esql.CsvTestUtils.substituteTemplates;
import static org.elasticsearch.xpack.esql.CsvTestsDataLoader.createInferenceEndpoints;
import static org.elasticsearch.xpack.esql.CsvTestsDataLoader.deleteViews;
import static org.elasticsearch.xpack.esql.CsvTestsDataLoader.loadDataSetIntoEs;
import static org.elasticsearch.xpack.esql.CsvTestsDataLoader.loadViewsIntoEs;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.classpathResource;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.classpathResources;
import static org.elasticsearch.xpack.esql.action.EsqlCapabilities.Cap.COMPLETION;
import static org.elasticsearch.xpack.esql.action.EsqlCapabilities.Cap.DENSE_VECTOR_COMMAND;
import static org.elasticsearch.xpack.esql.action.EsqlCapabilities.Cap.DENSE_VECTOR_COMMAND_V2;
import static org.elasticsearch.xpack.esql.action.EsqlCapabilities.Cap.DENSE_VECTOR_COMMAND_V3;
import static org.elasticsearch.xpack.esql.action.EsqlCapabilities.Cap.EMBEDDING_FUNCTION;
import static org.elasticsearch.xpack.esql.action.EsqlCapabilities.Cap.JOIN_ON_SUBQUERY;
import static org.elasticsearch.xpack.esql.action.EsqlCapabilities.Cap.KNN_FUNCTION_V5;
import static org.elasticsearch.xpack.esql.action.EsqlCapabilities.Cap.ML_ANOMALIES;
import static org.elasticsearch.xpack.esql.action.EsqlCapabilities.Cap.RERANK;
import static org.elasticsearch.xpack.esql.action.EsqlCapabilities.Cap.SEMANTIC_TEXT_FIELD_CAPS;
import static org.elasticsearch.xpack.esql.action.EsqlCapabilities.Cap.SOURCE_FIELD_MAPPING;
import static org.elasticsearch.xpack.esql.action.EsqlCapabilities.Cap.TEXT_EMBEDDING_FUNCTION;
import static org.elasticsearch.xpack.esql.action.EsqlCapabilities.Cap.VIEWS_CRUD_AS_INDEX_ACTIONS;
import static org.elasticsearch.xpack.esql.qa.rest.RestEsqlTestCase.assertNotPartial;
import static org.elasticsearch.xpack.esql.qa.rest.RestEsqlTestCase.hasCapabilities;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.startsWith;

// Each class covers one csv-spec file and should complete well within 20 minutes;
// monolithic subclasses that run all spec files must add their own longer annotation.
@TimeoutSuite(millis = 20 * TimeUnits.MINUTE)
public abstract class EsqlSpecTestCase extends ESRestTestCase {

    @Rule(order = Integer.MIN_VALUE)
    public ProfileLogger profileLogger = new ProfileLogger();

    private static final Logger LOGGER = LogManager.getLogger(EsqlSpecTestCase.class);
    private static final Map<RestClient, Boolean> COORDINATORS_WITH_THE_FETCH_PHASE = new ConcurrentHashMap<>();
    private final String fileName;
    private final String groupName;
    private final String testName;
    private final Integer lineNumber;
    protected final CsvTestCase testCase;
    protected final String instructions;

    protected enum QueryMode {
        SYNC,
        ASYNC,
        STREAMING
    }

    protected final QueryMode queryMode;
    protected static Boolean supportsTook;
    protected static Boolean supportsViews;

    public static final Map<String, String> LOGGING_CLUSTER_SETTINGS = Map.of(
        // additional logging for https://github.com/elastic/elasticsearch/issues/139262 investigation
        "logger.org.elasticsearch.compute.operator.ChangePointOperator",
        "DEBUG",
        "logger.org.elasticsearch.xpack.esql.expression.function.scalar.convert",
        "TRACE"
    );

    @ParametersFactory(argumentFormatting = "csv-spec:%2$s.%3$s")
    public static List<Object[]> readScriptSpec() throws Exception {
        List<URL> urls = classpathResources("/*.csv-spec");
        assertTrue("Not enough specs found " + urls, urls.size() > 0);
        return SpecReader.readScriptSpec(urls, CsvSpecReader::specParser);
    }

    /**
     * Load test cases from a single named CSV spec file, e.g. {@code "/stats.csv-spec"}.
     * Intended for use by generated per-spec-file test classes.
     */
    protected static List<Object[]> readScriptSpec(String specFile) throws Exception {
        URL url = classpathResource(specFile);
        assertNotNull("No resource found for " + specFile, url);
        return SpecReader.readScriptSpec(List.of(url), CsvSpecReader::specParser);
    }

    protected EsqlSpecTestCase(
        String fileName,
        String groupName,
        String testName,
        Integer lineNumber,
        CsvTestCase testCase,
        String instructions
    ) {
        this.fileName = fileName;
        this.groupName = groupName;
        this.testName = testName;
        this.lineNumber = lineNumber;
        this.testCase = testCase;
        this.instructions = instructions;
        this.queryMode = randomFrom(QueryMode.values());
    }

    private static class Protected {
        private final String description;
        private volatile boolean completed = false;
        private volatile boolean started = false;
        private volatile Throwable failure = null;

        Protected(String description) {
            this.description = description;
        }

        private void protectedBlock(Callable<Void> callable) {
            if (completed) {
                LOGGER.debug("Skipping [{}]: already completed", description);
                return;
            }
            // In case tests get run in parallel, we ensure only one setup is run, and other tests wait for this
            synchronized (this) {
                if (completed) {
                    LOGGER.debug("Skipping [{}]: already completed", description);
                    return;
                }
                if (started) {
                    // Should only happen if a previous test setup failed, possibly with partial setup, let's fail fast the current test
                    if (failure != null) {
                        fail(failure, "Previous test setup failed: " + failure.getMessage());
                    }
                    fail("Previous test setup failed with unknown error");
                }
                started = true;
                LOGGER.info("Starting [{}]", description);
                try {
                    callable.call();
                    completed = true;
                    LOGGER.info("Completed [{}]", description);
                } catch (Throwable t) {
                    failure = t;
                    fail(failure, "Current test setup failed: " + failure.getMessage());
                }
            }
        }

        private synchronized void reset() {
            completed = false;
            started = false;
            failure = null;
        }
    }

    private static final Protected INGEST = new Protected("test data ingestion");
    private static final Protected VIEWS = new Protected("view loading");
    protected static boolean testClustersOk = true;
    protected static boolean checkEmptyBreaker = true;

    @Before
    public void setup() throws IOException {
        assumeTrue("test clusters were broken", testClustersOk);
        INGEST.protectedBlock(() -> {
            ensureRemoteClustersConnected();
            // Inference endpoints must be created before ingesting any datasets that rely on them (mapping of inference_id)
            // If multiple clusters are used, only create endpoints on the local cluster if it supports the inference test service.
            createInferenceEndpointsIfSupported();
            loadDataSetIntoEs(
                client(),
                supportsIndexModeLookup(),
                supportsSourceFieldMapping(),
                supportsSemanticTextInference(),
                timeSeriesOnly(),
                this::clusterHasCapability,
                indicesToLoad()
            );
            // wait until the newly created indices are ready to search
            ensureHealth(client(), "", request -> {
                request.addParameter("wait_for_status", "yellow");
                request.addParameter("wait_for_no_initializing_shards", "true");
                request.addParameter("wait_for_no_relocating_shards", "true");
                request.addParameter("timeout", "60s");
                request.addParameter("level", "shards");
            });
            return null;
        });
        // Views can be created before or after ingest, since index resolution is currently only done on the combined query.
        // Only load views for groups that reference them (see shouldLoadViews) to avoid issues with wildcards like "FROM *".
        if (shouldLoadViews()) {
            VIEWS.protectedBlock(() -> {
                if (supportsViews()) {
                    loadViewsIntoEs(adminClient(), this::clusterHasCapability);
                }
                return null;
            });
            // Skip view-group tests entirely when the cluster cannot support views: views are not loaded,
            // so running them would fail with "index not found" rather than giving a meaningful skip.
            if (allTestsInGroupNeedViews()) {
                assumeTrue(
                    "Cluster does not support views (" + RestPutViewAction.VIEWS_PUT_SERVERLESS_SCOPE + " capability absent)",
                    supportsViews()
                );
            }
        } else {
            deleteViews(adminClient());
            VIEWS.reset();
        }
    }

    /**
     * Hook, run once per JVM at the start of data ingestion, for suites that need a remote cluster to be connected before
     * any data load or query is issued.
     */
    protected void ensureRemoteClustersConnected() throws Exception {}

    public boolean logResults() {
        return false;
    }

    public final void test() throws Throwable {
        try {
            shouldSkipTest(testName);
            awaitReservedViews();
            doTest();
        } catch (Exception e) {
            ensureTestClustersAreOk(e);
            throw reworkException(e);
        }
    }

    /**
     * Reserved views are created asynchronously by the master after cluster startup, so wait for the ones the test relies on.
     */
    private void awaitReservedViews() throws Exception {
        if (testCase.requiredCapabilities.contains(ML_ANOMALIES.capabilityName())) {
            assertBusy(() -> adminClient().performRequest(new Request("GET", "/_query/view/.ml-anomalies")));
        }
    }

    protected void ensureTestClustersAreOk(Exception failure) {
        try {
            ensureHealth(client(), "", (request) -> {
                request.addParameter("wait_for_status", "yellow");
                request.addParameter("level", "shards");
            });
        } catch (Exception inner) {
            testClustersOk = false;
            failure.addSuppressed(inner);
        }
    }

    // Load views only for groups whose tests reference view fixtures
    protected boolean shouldLoadViews() {
        return "views".equals(groupName)
            || "approximation".equals(groupName)
            || "unmapped-load".equals(groupName)
            || "unmapped-load-all".equals(groupName)
            || "fillnull".equals(groupName)
            || "metadata-views-and-subqueries".equals(groupName)
            || "named_subquery".equals(groupName);
    }

    private boolean allTestsInGroupNeedViews() {
        return "views".equals(groupName) || "metadata-views-and-subqueries".equals(groupName);
    }

    /**
     * Indices to load during setup. Override to control which indices are loaded.
     *
     * @return null to load all indices (default); empty list to load nothing; non-empty list to load only those indices
     */
    protected List<String> indicesToLoad() {
        return null;
    }

    protected void shouldSkipTest(String testName) throws IOException {
        assumeTrueLogging("test clusters were broken", testClustersOk);
        if (requiresSemanticTextInference()) {
            assumeTrueLogging("Inference test service needs to be supported", supportsSemanticTextInference());
        }
        if (requiresInferenceEndpointOnLocalCluster()) {
            assumeTrueLogging("Inference test service needs to be supported", supportsInferenceTestServiceOnLocalCluster());
        }
        checkCapabilities(adminClient(), testFeatureService, testName, testCase);
        if (testCase.requiredCapabilities.contains(VIEWS_CRUD_AS_INDEX_ACTIONS.capabilityName())) {
            assumeTrueLogging("Cluster does not support views", supportsViews());
        }
        assumeTrueLogging("Test " + testName + " is not enabled", isEnabled(testName, instructions, Version.CURRENT));
        if (supportsSourceFieldMapping() == false) {
            assumeFalseLogging(
                "source mapping tests are muted",
                testCase.requiredCapabilities.contains(SOURCE_FIELD_MAPPING.capabilityName())
            );
        }
    }

    protected static void checkCapabilities(
        RestClient client,
        TestFeatureService testFeatureService,
        String testName,
        CsvTestCase testCase
    ) {
        checkCapabilities(client, testFeatureService, testName, testCase.requiredCapabilities);
        checkCapabilities(client, testFeatureService, testName, testCase.requiredCapabilitiesLocalCluster);
    }

    protected static void checkCapabilities(
        RestClient client,
        TestFeatureService testFeatureService,
        String testName,
        List<String> requiredCapabilities
    ) {
        if (hasCapabilities(client, requiredCapabilities)) {
            return;
        }

        var features = new EsqlFeatures().getFeatures().stream().map(NodeFeature::id).collect(Collectors.toSet());

        for (String feature : requiredCapabilities) {
            var esqlFeature = "esql." + feature;
            assumeTrueLogging("Requested capability " + feature + " is an ESQL cluster feature", features.contains(esqlFeature));
            assumeTrueLogging("Test " + testName + " requires " + feature, testFeatureService.clusterHasFeature(esqlFeature));
        }
    }

    protected boolean supportsSemanticTextInference() {
        return true;
    }

    protected boolean supportsInferenceTestServiceOnLocalCluster() {
        return true;
    }

    /**
     * Creates inference test endpoints when {@link #supportsInferenceTestServiceOnLocalCluster()} is true.
     * Subclasses may override to register a subset of endpoints for clusters that do not support all task types.
     */
    protected void createInferenceEndpointsIfSupported() throws IOException {
        if (supportsInferenceTestServiceOnLocalCluster()) {
            createInferenceEndpoints(adminClient());
        }
    }

    protected boolean requiresSemanticTextInference() {
        return testCase.requiredCapabilities.contains(SEMANTIC_TEXT_FIELD_CAPS.capabilityName());
    }

    protected boolean requiresInferenceEndpointOnLocalCluster() {
        return Stream.of(
            RERANK.capabilityName(),
            COMPLETION.capabilityName(),
            KNN_FUNCTION_V5.capabilityName(),
            TEXT_EMBEDDING_FUNCTION.capabilityName(),
            EMBEDDING_FUNCTION.capabilityName(),
            DENSE_VECTOR_COMMAND.capabilityName(),
            DENSE_VECTOR_COMMAND_V2.capabilityName(),
            DENSE_VECTOR_COMMAND_V3.capabilityName()
        ).anyMatch(testCase.requiredCapabilities::contains);
    }

    protected boolean timeSeriesOnly() {
        return Boolean.getBoolean("tests.esql.csv.timeseries_only");
    }

    protected boolean supportsIndexModeLookup() {
        return true;
    }

    protected boolean supportsSourceFieldMapping() {
        return true;
    }

    protected String maybeRandomizeQuery(String query) {
        return query;
    }

    /**
     * Intended to be used in {@link #maybeRandomizeQuery(String)} except in test cases that do not support {@code nullify}
     * (e.g. old test cases in bwc tests)
     */
    public String randomlyNullify(String query) {
        return randomBoolean()
            && testCase.expectedWarningsHavePositions() == false // avoid shifting warnings positions in source query
            && query.startsWith("SET") == false // avoid conflicts with provided settings
            // a JOIN on a subquery only supports unmapped_fields="default"
            && testCase.requiredCapabilities.contains(JOIN_ON_SUBQUERY.capabilityName()) == false
                ? "SET unmapped_fields=" + randomFrom("\"nullify\"; ", "\"default\"; ") + query
                : query;
    }

    /**
     * Returns true if the cluster under test supports the given ESQL capability.
     * Subclasses may override this to check additional clusters (e.g. remote clusters in CCS).
     */
    protected boolean clusterHasCapability(EsqlCapabilities.Cap capability) {
        return hasCapabilities(client(), List.of(capability.capabilityName()));
    }

    /**
     * Override in subclasses that support EXTERNAL; return the path used for path.repo.
     */
    protected Path getCsvDataPath() {
        return null;
    }

    protected void doTest() throws Throwable {
        // Dataset-backed specs (FROM <dataset>) need a registered data_source/dataset, which only the
        // external-source suites (AbstractExternalSourceSpecTestCase) provision. Plain spec subclasses
        // (single/multi-node, mixed-cluster, multi-cluster) share these csv-spec files via the
        // testFixtures classpath but have no fixture to back them, so skip rather than fail.
        assumeFalse(
            "dataset-backed spec; runs only on the external-source suites that register the dataset",
            testCase.datasetSources.isEmpty() == false
        );
        doTest(testCase.query);
    }

    protected final void doTest(String query) throws Throwable {
        if (query.trim().toUpperCase(Locale.ROOT).contains("EXTERNAL \"{{")) {
            // Multi-file glob templates ({{x_multifile}}, {{x_multifile_split}}, {{x_multifile_ubn}},
            // {{x_multifile_type_drift}}), and hive-partitioned templates ({{x_hive}}) are resolved by
            // specialised subclasses against their own fixtures. Plain EsqlSpecTestCase subclasses
            // have no resolver for these templates, so skip such tests here.
            assumeFalseLogging(
                "specialised EXTERNAL templates require dedicated test subclass",
                query.contains("_multifile}}")
                    || query.contains("_multifile_split}}")
                    || query.contains("_multifile_ubn}}")
                    || query.contains("_multifile_type_drift}}")
                    || query.contains("_hive}}")
            );
            Path path = getCsvDataPath();
            if (path != null) {
                query = substituteTemplates(query, csvFileTemplateResolver(path));
            }
        }
        query = maybeRandomizeQuery(query);

        RequestObjectBuilder builder = new RequestObjectBuilder(randomFrom(XContentType.values()));
        if (testCase.paramsJson() != null) {
            builder.params(testCase.paramsJson());
        }
        if (Strings.isNullOrEmpty(testCase.requestTimeRangeGte) == false) {
            String gte = testCase.requestTimeRangeGte;
            String lte = testCase.requestTimeRangeLte;
            builder.filter(b -> {
                b.startObject("range");
                b.startObject("@timestamp");
                b.field("gte", gte);
                b.field("lte", lte);
                b.endObject();
                b.endObject();
            });
        }

        boolean checkTook = supportsTook() && rarely();
        Map<?, ?> prevTooks = checkTook ? tooks() : null;

        Settings pragmas = addPragmas(builder);
        // an older node can't read the plans of the fetch phase, so the coordinator plans eagerly, which the profile shows
        boolean fetchPhaseFallsBack = QueryPragmas.FETCH_PHASE.get(pragmas)
            && hasCapabilities(adminClient(), List.of(EsqlCapabilities.Cap.FETCH_PHASE.capabilityName())) == false;
        if (fetchPhaseFallsBack) {
            builder.profile(true);
        }

        if (mayDropWarnings()) {
            testCase.makeWarningsOptional();
        }
        Map<String, Object> answer = executeQuery(builder, query);

        assertNotPartial(answer);
        if (fetchPhaseFallsBack) {
            assertNothingFetched(answer);
        }

        var expectedColumnsWithValues = loadCsvSpecValues(testCase.expectedResults);

        var metadata = answer.get("columns");
        assertNotNull(metadata);
        @SuppressWarnings("unchecked")
        var actualColumns = (List<Map<String, String>>) metadata;

        Logger logger = logResults() ? LOGGER : null;
        var values = answer.get("values");
        assertNotNull(values);
        @SuppressWarnings("unchecked")
        List<List<Object>> actualValues = (List<List<Object>>) values;

        assertResults(expectedColumnsWithValues, actualColumns, actualValues, logger);
        if (testCase.expectedDocumentsFound != null) {
            assertTrue(
                "cluster is too old to assert returned document count",
                clusterHasCapability(EsqlCapabilities.Cap.DOCUMENTS_FOUND_AND_VALUES_LOADED)
            );
            CsvAssert.assertDocumentsFound(testCase.expectedDocumentsFound, (int) answer.get("documents_found"));
        }
        if (testCase.expectedApproximationApplied != null && clusterHasCapability(EsqlCapabilities.Cap.APPROXIMATION_APPLIED_RESPONSE)) {
            CsvAssert.assertApproximationApplied(testCase.expectedApproximationApplied, (Boolean) answer.get("approximation_applied"));
        }

        if (checkTook) {
            LOGGER.info("checking took incremented from {}", prevTooks);
            long took = ((Number) answer.get("took")).longValue();
            int prevTookHisto = ((Number) prevTooks.remove(tookKey(took))).intValue();
            assertMap(tooks(), matchesMap(prevTooks).entry(tookKey(took), prevTookHisto + 1));
        }
    }

    protected Map<String, Object> executeQuery(RequestObjectBuilder builder, String query) throws Exception {
        AssertWarnings assertWarnings = testCase.assertWarnings(deduplicateExactWarnings());
        if (queryMode == QueryMode.STREAMING && streamingIncompatibility(query) == null) {
            return executeQueryStreaming(builder, query, assertWarnings);
        }
        return RestEsqlTestCase.runEsql(builder.query(query), assertWarnings, profileLogger, restMode());
    }

    /**
     * The sync/async REST mode to run a query in. A test in {@link QueryMode#STREAMING} that cannot stream falls back to a random one.
     */
    protected Mode restMode() {
        return switch (queryMode) {
            case SYNC -> Mode.SYNC;
            case ASYNC -> Mode.ASYNC;
            case STREAMING -> randomFrom(Mode.values());
        };
    }

    private Map<String, Object> executeQueryStreaming(RequestObjectBuilder builder, String query, AssertWarnings assertWarnings)
        throws Exception {
        boolean dropNullColumns = randomBoolean();
        LOGGER.info("running query through streaming: drop_null_columns={}", dropNullColumns);
        return RestEsqlTestCase.runEsqlStreaming(builder.query(query), assertWarnings, dropNullColumns);
    }

    private static final Pattern UNMAPPED_FIELDS_LOAD_ALL = Pattern.compile(
        "unmapped_fields\\s*=\\s*\"load_all\"",
        Pattern.CASE_INSENSITIVE
    );

    protected String streamingIncompatibility(String query) {
        if (clusterHasCapability(EsqlCapabilities.Cap.STREAMING_V2) == false) {
            return "streaming is not supported by the cluster under test";
        }
        if (UNMAPPED_FIELDS_LOAD_ALL.matcher(query).find()) {
            return "streaming rejects unmapped_fields=LOAD_ALL";
        }
        return null;
    }

    /**
     * Adds the pragmas of the test to {@code builder}, and returns them.
     */
    private Settings addPragmas(RequestObjectBuilder builder) throws IOException {
        MappedFieldType.FieldExtractPreference preference = fieldExtractPreference();
        Settings.Builder pragmaBuilder = Settings.builder();
        if (preference != null) {
            pragmaBuilder.put(QueryPragmas.FIELD_EXTRACT_PREFERENCE.getKey(), preference.toString()).build();
        }
        addRandomPragma(pragmaBuilder);
        testCase.pragmas.forEach(pragmaBuilder::put);

        Settings pragma = pragmaBuilder.build();
        if (pragma.isEmpty() == false) {
            builder.pragmas(pragma);
            builder.pragmasOk();
        }
        return pragma;
    }

    /**
     * No driver of the profile fetched, and no fetch operator ran.
     */
    private static void assertNothingFetched(Map<String, Object> answer) {
        Map<?, ?> profile = (Map<?, ?>) answer.get("profile");
        assertNotNull("the profile of a query that falls back to the eager plan", profile);
        for (Object driver : (List<?>) profile.get("drivers")) {
            Map<?, ?> driverProfile = (Map<?, ?>) driver;
            assertThat("a fetch driver ran", driverProfile.get("description"), not(equalTo("fetch")));
            for (Object operator : (List<?>) driverProfile.get("operators")) {
                assertThat(String.valueOf(((Map<?, ?>) operator).get("operator")), not(startsWith("FetchOperator")));
            }
        }
    }

    /**
     * Whether the nodes this test sends its queries to have the fetch phase. The capability of a cluster is the one of its
     * oldest node, but a coordinator that has the fetch phase takes the pragma in a mixed cluster too, and plans eagerly
     * while an older node is present. An older node that doesn't know {@code local_only} answers 4xx, and has no fetch
     * phase either.
     */
    private boolean coordinatorHasTheFetchPhase() {
        return COORDINATORS_WITH_THE_FETCH_PHASE.computeIfAbsent(client(), coordinator -> {
            Request request = new Request("GET", "_capabilities");
            request.addParameter("method", "POST");
            request.addParameter("path", "/_query");
            request.addParameter("capabilities", EsqlCapabilities.Cap.FETCH_PHASE.capabilityName());
            request.addParameter("local_only", "true");
            try {
                return Boolean.TRUE.equals(entityAsMap(coordinator.performRequest(request)).get("supported"));
            } catch (ResponseException e) {
                if (e.getResponse().getStatusLine().getStatusCode() / 100 == 4) {
                    return false;
                }
                throw new UncheckedIOException(e);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        });
    }

    /**
     * Add a random pragma to the request. Defaults to no-op
     */
    protected void addRandomPragma(Settings.Builder pragma) {
        if (randomBoolean() && hasCapabilities(client(), List.of("periodic_emit_partial_aggregation_results"))) {
            pragma.put(PlannerSettings.PARTIAL_AGGREGATION_EMIT_KEYS_THRESHOLD.getKey(), between(10, 1000))
                .put(PlannerSettings.PARTIAL_AGGREGATION_EMIT_UNIQUENESS_THRESHOLD.getKey(), randomDoubleBetween(0.1, 1.0, true));
        }
        if (enableRoundingDoubleValuesOnAsserting()
            && hasCapabilities(client(), List.of("auto_partition_docs_threshold"))
            && randomBoolean()) {
            pragma.put(PlannerSettings.DOC_THRESHOLD_AUTO_PARTITIONING.getKey(), between(1, 1000));
        }
        if (randomBoolean() && hasCapabilities(client(), List.of(EsqlCapabilities.Cap.PARTITIONING_AGGREGATIONS.capabilityName()))) {
            pragma.put(PlannerSettings.AGG_PARTITIONING_COUNT_THRESHOLD.getKey(), between(50_000, 100_000));
        }
        if (randomBoolean() && hasCapabilities(client(), List.of(EsqlCapabilities.Cap.TIME_SERIES_SINGLE_PASS.capabilityName()))) {
            pragma.put(QueryPragmas.TIME_SERIES_SINGLE_PASS.getKey(), randomBoolean());
        }
        // by default the fetch phase runs only where it pays off, the pragma runs it for every plan that can use it
        if (randomBoolean() && coordinatorHasTheFetchPhase()) {
            pragma.put(QueryPragmas.FETCH_PHASE.getKey(), true);
        }
        if (randomInt(100) < 20 && hasCapabilities(client(), List.of(EsqlCapabilities.Cap.SPLIT_TIME_SERIES_QUERIES.capabilityName()))) {
            pragma.put(QueryPragmas.TIME_SERIES_MAX_SPLITS.getKey(), between(2, 10))
                .put(QueryPragmas.TIME_SERIES_SPLIT_TARGET_MEMORY.getKey(), ByteSizeValue.ofBytes(randomLongBetween(2048, 1024 * 1024)));
        }
    }

    protected MappedFieldType.FieldExtractPreference fieldExtractPreference() {
        return null;
    }

    private Map<?, ?> tooks() throws IOException {
        Request request = new Request("GET", "/_xpack/usage");
        HttpEntity entity = client().performRequest(request).getEntity();
        Map<?, ?> usage = XContentHelper.convertToMap(XContentType.JSON.xContent(), entity.getContent(), false);
        Map<?, ?> esql = (Map<?, ?>) usage.get("esql");
        return (Map<?, ?>) esql.get("took");
    }

    /**
     * Should warnings be de-duplicated before checking for exact matches. Defaults
     * to {@code false}, but in some environments we emit duplicate warnings. We'd prefer
     * not to emit duplicate warnings but for now it isn't worth fighting with. So! In
     * those environments we override this to deduplicate.
     * <p>
     *     Note: This only applies to warnings declared as {@code warning:}. Those
     *     declared as {@code warningRegex:} are always a list of
     *     <strong>allowed</strong> warnings. {@code warningRegex:} matches 0 or more
     *     warnings. There is no need to deduplicate because there's no expectation
     *     of an exact match.
     * </p>
     *
     */
    protected boolean deduplicateExactWarnings() {
        return false;
    }

    /**
     * Can a node that runs part of this suite's queries drop compute warnings from the response?
     * Suites that put nodes of another version into the query path return
     * {@link #versionMayDropWarnings} for those versions. When {@code true}, {@code warning:}
     * lines become optional, but every warning that does arrive must still match one of them.
     */
    protected boolean mayDropWarnings() {
        return false;
    }

    /**
     * Released versions before the driver warning sink register compute warnings in the
     * {@code ThreadContext} of the thread that runs the operator. A driver that resumes on another
     * thread loses them, so the response can come back without its {@code Warning} headers.
     * 8.19.23, 9.4.8 and 9.5.5 onwards carry the warnings on the driver instead; no 9.0 to 9.3
     * release does.
     */
    public static boolean versionMayDropWarnings(Version version) {
        if (version.before(Version.V_9_0_0)) {
            return version.before(Version.V_8_19_23);
        }
        if (version.before(Version.V_9_4_0)) {
            return true;
        }
        if (version.before(Version.V_9_5_0)) {
            return version.before(Version.V_9_4_8);
        }
        return version.before(Version.V_9_5_5);
    }

    /**
     * Should the test ignore the order of individual values.
     */
    protected boolean ignoreValueOrder() {
        return false;
    }

    protected void assertResults(
        TestResults expected,
        List<Map<String, String>> actualColumns,
        List<List<Object>> actualValues,
        Logger logger
    ) {
        var actualColumnNames = actualColumns.stream().map(c -> c.get("name")).toList();
        var actualColumnTypes = actualColumns.stream().map(c -> CsvTestUtils.Type.asType(c.get("type"))).toList();
        assertMetadata(expected, actualColumnNames, actualColumnTypes, logger);
        assertDataWithValueConverter(
            expected,
            actualValues,
            testCase.ignoreOrder,
            ignoreValueOrder(),
            enableRoundingDoubleValuesOnAsserting(),
            logger
        );
    }

    /**
     * Rounds double values when asserting double values returned in queries.
     * By default, no rounding is performed.
     */
    protected boolean enableRoundingDoubleValuesOnAsserting() {
        return false;
    }

    private Throwable reworkException(Throwable th) {
        StackTraceElement[] stackTrace = th.getStackTrace();
        StackTraceElement[] redone = new StackTraceElement[stackTrace.length + 1];
        System.arraycopy(stackTrace, 0, redone, 1, stackTrace.length);
        redone[0] = new StackTraceElement(getClass().getName(), groupName + "." + testName, fileName, lineNumber);

        th.setStackTrace(redone);
        return th;
    }

    @Override
    protected boolean preserveClusterUponCompletion() {
        return true;
    }

    @After
    public void assertRequestBreakerEmptyAfterTests() throws Exception {
        if (testClustersOk && checkEmptyBreaker) {
            try {
                assertRequestBreakerEmpty();
            } catch (AssertionError e) {
                checkEmptyBreaker = false;
                throw e;
            }
        }
    }

    public static void assertRequestBreakerEmpty() throws Exception {
        assertBusy(() -> {
            HttpEntity entity = adminClient().performRequest(new Request("GET", "/_nodes/stats?metric=breaker")).getEntity();
            Map<?, ?> stats = XContentHelper.convertToMap(XContentType.JSON.xContent(), entity.getContent(), false);
            Map<?, ?> nodes = (Map<?, ?>) stats.get("nodes");

            MapMatcher breakersEmpty = matchesMap().extraOk().entry("estimated_size_in_bytes", 0).entry("estimated_size", "0b");

            MapMatcher nodesMatcher = matchesMap();
            for (Object name : nodes.keySet()) {
                nodesMatcher = nodesMatcher.entry(
                    name,
                    matchesMap().extraOk().entry("breakers", matchesMap().extraOk().entry("request", breakersEmpty))
                );
            }
            assertMap(requestBreakerResetMessage(nodes), stats, matchesMap().extraOk().entry("nodes", nodesMatcher));
        });
    }

    /**
     * Names the 64-byte unit charges when a spec suite leaves exactly that on the request breaker, so CI
     * does not have to guess HeaderBudget vs interned-schema vs listing-object shell.
     */
    private static String requestBreakerResetMessage(Map<?, ?> nodes) {
        long leftover = 0L;
        for (Object node : nodes.values()) {
            if (node instanceof Map<?, ?> nodeMap
                && nodeMap.get("breakers") instanceof Map<?, ?> breakersMap
                && breakersMap.get("request") instanceof Map<?, ?> requestMap
                && requestMap.get("estimated_size_in_bytes") instanceof Number size) {
                leftover = Math.max(leftover, size.longValue());
            }
        }
        if (leftover == 64L) {
            return "circuit breakers not reset to 0; 64b unit charge is esql-external-planning "
                + "(SchemaInterner schema shell or GenericFileList listing header) or csv_header_columns "
                + "(HeaderBudget SET_ENTRY_BYTES, only as part of a larger per-column formula)";
        }
        return "circuit breakers not reset to 0";
    }

    protected boolean supportsTook() {
        if (supportsTook == null) {
            supportsTook = hasCapabilities(adminClient(), List.of("usage_contains_took"));
        }
        return supportsTook;
    }

    protected boolean supportsViews() {
        if (supportsViews == null) {
            try {
                // Keep the views support probe identical to the data loader to avoid drift across test setup paths.
                supportsViews = CsvTestsDataLoader.clusterSupportsViews(adminClient());
            } catch (IOException e) {
                throw new RuntimeException(e);
            }
        }
        return supportsViews;
    }

    private String tookKey(long took) {
        if (took < 10) {
            return "lt_10ms";
        }
        if (took < 100) {
            return "lt_100ms";
        }
        if (took < TookMetrics.ONE_SECOND) {
            return "lt_1s";
        }
        if (took < TookMetrics.TEN_SECONDS) {
            return "lt_10s";
        }
        if (took < TookMetrics.ONE_MINUTE) {
            return "lt_1m";
        }
        if (took < TookMetrics.TEN_MINUTES) {
            return "lt_10m";
        }
        if (took < TookMetrics.ONE_DAY) {
            return "lt_1d";
        }
        return "gt_1d";
    }
}
