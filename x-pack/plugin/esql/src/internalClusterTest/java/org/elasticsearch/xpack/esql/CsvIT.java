/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql;

import com.carrotsearch.randomizedtesting.SeedUtils;
import com.carrotsearch.randomizedtesting.annotations.ParametersFactory;
import com.carrotsearch.randomizedtesting.annotations.TimeoutSuite;

import org.apache.lucene.tests.util.TimeUnits;
import org.elasticsearch.Version;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionRequest;
import org.elasticsearch.action.admin.indices.template.put.TransportPutComposableIndexTemplateAction;
import org.elasticsearch.action.bulk.BatchIndexingEnabled;
import org.elasticsearch.action.datastreams.CreateDataStreamAction;
import org.elasticsearch.action.support.ActionFilter;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.action.support.WriteRequest;
import org.elasticsearch.analysis.common.CommonAnalysisPlugin;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.cluster.metadata.ComposableIndexTemplate;
import org.elasticsearch.cluster.metadata.Template;
import org.elasticsearch.cluster.metadata.View;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.compress.CompressedXContent;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.logging.HeaderWarning;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.datastreams.DataStreamsPlugin;
import org.elasticsearch.index.analysis.CharFilterFactory;
import org.elasticsearch.index.analysis.TokenizerFactory;
import org.elasticsearch.index.mapper.extras.MapperExtrasPlugin;
import org.elasticsearch.index.query.RangeQueryBuilder;
import org.elasticsearch.indices.analysis.AnalysisModule;
import org.elasticsearch.ingest.common.IngestCommonPlugin;
import org.elasticsearch.ingest.geoip.GeoIpTestUtils;
import org.elasticsearch.ingest.geoip.IngestGeoIpPlugin;
import org.elasticsearch.license.License;
import org.elasticsearch.license.XPackLicenseState;
import org.elasticsearch.license.internal.XPackLicenseStatus;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.plugins.AnalysisPlugin;
import org.elasticsearch.plugins.NetworkPlugin;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.InternalTestCluster;
import org.elasticsearch.test.NodeConfigurationSource;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.TransportInterceptor;
import org.elasticsearch.transport.TransportRequest;
import org.elasticsearch.transport.TransportRequestHandler;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.useragent.UserAgentPlugin;
import org.elasticsearch.xcontent.XContentParserConfiguration;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xcontent.json.JsonXContent;
import org.elasticsearch.xpack.aggregatemetric.AggregateMetricMapperPlugin;
import org.elasticsearch.xpack.analytics.AnalyticsPlugin;
import org.elasticsearch.xpack.constantkeyword.ConstantKeywordMapperPlugin;
import org.elasticsearch.xpack.core.enrich.EnrichPolicy;
import org.elasticsearch.xpack.core.enrich.action.ExecuteEnrichPolicyAction;
import org.elasticsearch.xpack.core.enrich.action.PutEnrichPolicyAction;
import org.elasticsearch.xpack.core.inference.action.GetInferenceModelAction;
import org.elasticsearch.xpack.core.inference.action.PutInferenceModelAction;
import org.elasticsearch.xpack.enrich.EnrichPlugin;
import org.elasticsearch.xpack.esql.CsvTestUtils.ActualResults;
import org.elasticsearch.xpack.esql.CsvTestUtils.TestResults;
import org.elasticsearch.xpack.esql.action.ColumnInfoImpl;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.action.EsqlQueryAction;
import org.elasticsearch.xpack.esql.action.EsqlQueryRequest;
import org.elasticsearch.xpack.esql.action.EsqlQueryResponse;
import org.elasticsearch.xpack.esql.action.EsqlResolveFieldsAction;
import org.elasticsearch.xpack.esql.action.EsqlResolveFieldsRequest;
import org.elasticsearch.xpack.esql.action.QueryParamsTestUtils;
import org.elasticsearch.xpack.esql.analysis.Analyzer;
import org.elasticsearch.xpack.esql.datasources.datasource.TestEncryptionServicePlugin;
import org.elasticsearch.xpack.esql.enrich.EnrichPolicyResolver;
import org.elasticsearch.xpack.esql.planner.PlannerSettings;
import org.elasticsearch.xpack.esql.plugin.EsqlPlugin;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;
import org.elasticsearch.xpack.esql.spill.SpillSettings;
import org.elasticsearch.xpack.esql.spill.disk.DiskSpillPlugin;
import org.elasticsearch.xpack.esql.view.DeleteViewAction;
import org.elasticsearch.xpack.esql.view.GetViewAction;
import org.elasticsearch.xpack.esql.view.PutViewAction;
import org.elasticsearch.xpack.inference.LocalStateInferencePlugin;
import org.elasticsearch.xpack.ml.job.categorization.FirstLineWithLettersCharFilter;
import org.elasticsearch.xpack.ml.job.categorization.FirstLineWithLettersCharFilterFactory;
import org.elasticsearch.xpack.ml.job.categorization.FirstNonBlankLineCharFilter;
import org.elasticsearch.xpack.ml.job.categorization.FirstNonBlankLineCharFilterFactory;
import org.elasticsearch.xpack.ml.job.categorization.MlClassicTokenizer;
import org.elasticsearch.xpack.ml.job.categorization.MlClassicTokenizerFactory;
import org.elasticsearch.xpack.ml.job.categorization.MlStandardTokenizer;
import org.elasticsearch.xpack.ml.job.categorization.MlStandardTokenizerFactory;
import org.elasticsearch.xpack.spatial.SpatialPlugin;
import org.elasticsearch.xpack.unsignedlong.UnsignedLongMapperPlugin;
import org.elasticsearch.xpack.versionfield.VersionFieldPlugin;
import org.elasticsearch.xpack.wildcard.Wildcard;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.BeforeClass;

import java.io.IOException;
import java.io.InputStream;
import java.net.URL;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.xpack.esql.CsvTestUtils.assumeFalseLogging;
import static org.elasticsearch.xpack.esql.CsvTestUtils.assumeTrueLogging;
import static org.elasticsearch.xpack.esql.CsvTestUtils.isEnabled;
import static org.elasticsearch.xpack.esql.CsvTestUtils.loadCsvSpecValues;
import static org.elasticsearch.xpack.esql.CsvTestsDataLoader.ALIAS_CONFIGS;
import static org.elasticsearch.xpack.esql.CsvTestsDataLoader.CSV_DATASET;
import static org.elasticsearch.xpack.esql.CsvTestsDataLoader.INFERENCE_CONFIGS;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_FUNCTION_REGISTRY;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.classpathResources;
import static org.elasticsearch.xpack.esql.action.EsqlQueryRequest.syncEsqlQueryRequest;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.hasSize;

/**
 * CSV-based integration testing.
 * This test picks up *.csv-specs and run them against `InternalTestCluster`.
 * Unlike CsvTests this does not mock esql query execution infra and relies on real components.
 * InternalTestCluster` reuses current jvm. This enables debugging all scenarios from IDE.
 * Test data is loaded lazily in order to facilitate faster startup when running/debugging individual test cases.
 */
@TimeoutSuite(millis = TimeUnits.HOUR)
public class CsvIT extends ESTestCase {

    private static final Logger logger = LogManager.getLogger(CsvIT.class);
    private static final EsqlCapabilities ENABLED_CAPS = EsqlCapabilities.capabilities(TEST_FUNCTION_REGISTRY, false);
    private static final EsqlCapabilities ALL_CAPS = EsqlCapabilities.capabilities(TEST_FUNCTION_REGISTRY, true);
    private static final int BULK_INDEX_BATCH_SIZE = 10_000;

    private static final String ML_ANOMALIES_DATASET = ".ml-anomalies-shared";
    private static final Set<String> GROUPS_WITH_VIEWS = Set.of(
        "views",
        "approximation",
        "unmapped-load",
        "unmapped-load-all",
        "fillnull",
        "metadata-views-and-subqueries",
        "named_subquery"
    );

    private static InternalTestCluster cluster;
    private static String currentGroupName = null;

    /**
     * The suite's spill mode, from the system property {@code tests.esql.spill}: {@code always} sends every case with a
     * budget its operators cross at their first page and no own-state minimum, so every operator that can spill does;
     * {@code never} sends none; {@code random}, the default, a quarter of them. Half of the cases sent so also take a
     * partitioning threshold of a few keys, the size of a generation on the slice route. A case's own pragmas win over
     * the mode's. The results must be those of a run that fits, which is the contract every spilling operator keeps.
     */
    private static final String SPILL_MODE = System.getProperty("tests.esql.spill", "random");

    /**
     * Hook for differential tests: variants of the csv-spec corpus that run each query against a transformed setup and compare the
     * outcome with the original expectations, adjusted where the variant is meant to differ. A variant can load datasets with a
     * transformed mapping and/or transformed source documents, rewrite the csv-spec query before it is sent to the cluster, and
     * transform the expected and actual results before they are compared &mdash; for example to exercise ES|QL behavior with a
     * different field type than the dataset's mapping declares, or with a different {@code unmapped_fields} mode.
     */
    public interface DifferentialTestStrategy {
        /**
         * Returns the mapping JSON to use when creating the index for {@code dataset}.
         * The {@code originalMapping} is the mapping after {@link CsvTestsDataLoader#readMappingFile(CsvTestsDataLoader.TestDataset)}
         * has applied {@code TestDataset}-level overrides (e.g. {@code withTypeMapping}, {@code withDynamic}).
         */
        String transformMapping(CsvTestsDataLoader.TestDataset dataset, String originalMapping) throws IOException;

        /**
         * Returns the index settings to use when creating the index for {@code dataset}.
         */
        Settings transformSettings(CsvTestsDataLoader.TestDataset dataset, Settings settings);

        /**
         * Returns the document source JSON to bulk-index for {@code dataset}. Called once per CSV row.
         */
        String transformDocument(CsvTestsDataLoader.TestDataset dataset, String originalDocumentJson) throws IOException;

        /**
         * Returns the ES|QL query to send to the cluster, given the full {@link CsvSpecReader.CsvTestCase}
         * for context (in particular, {@link CsvSpecReader.CsvTestCase#expectedResults} lets a variant
         * recover the expected output column order). {@code testId} is the
         * {@code <fileName>.<testName>} pair the test runner uses to identify the case (the
         * same form {@link org.junit.AssumptionViolatedException} log lines surface) so a
         * variant can consult a per-test silencing registry without threading the test
         * instance into the strategy. The default {@link #IDENTITY_DIFFERENTIAL_TEST_STRATEGY}
         * returns the original query unchanged regardless of {@code testId}.
         * <p>
         * Implementations may throw {@link org.junit.AssumptionViolatedException} (typically via
         * {@code assumeTrue} / {@code assumeFalse}) to skip the test under this variant when the original
         * query is not relevant for the variant &mdash; for example, when no field that this variant rewrites
         * appears in the query and so re-running the spec would only re-test the unmodified behavior.
         */
        TransformedQuery transformQuery(String testId, CsvSpecReader.CsvTestCase testCase);

        record TransformedQuery(String query, Settings extraPragmas) {}

        /**
         * Transforms the expected results loaded from the csv-spec entry before they are compared
         * against the actual query output.
         */
        TestResults transformExpectedResults(String testId, CsvSpecReader.CsvTestCase testCase, TestResults expected);

        /**
         * Transforms the actual column names, types and values before they are compared against the expected results.
         */
        default TestResults transformActualResults(
            String testId,
            CsvSpecReader.CsvTestCase testCase,
            TestResults expected,
            TestResults actual
        ) {
            return actual;
        }

        /**
         * Normalizes a single warning string before warnings are compared. The <em>same</em>
         * function is applied to both the expected warnings declared in the csv-spec entry (via
         * {@link CsvSpecReader.CsvTestCase#adjustExpectedWarnings(java.util.function.Function)}) and
         * to each actual warning returned by the cluster, so a variant that mechanically rewrites
         * the query can reconcile warnings whose expression text or source position differs purely
         * as a side effect of the rewrite &mdash; without weakening the assertion for the parts of
         * the warning that still carry meaning. The default is identity, so the unmodified corpus
         * keeps asserting warnings verbatim.
         */
        default String normalizeWarning(String warning) {
            return warning;
        }

        /**
         * Called once after the index for {@code dataset} has been fully populated.
         */
        default void afterIndexLoaded(CsvTestsDataLoader.TestDataset dataset, Client client) throws IOException {}

        /**
         * When {@code true}, multi-value fields in the result rows are compared as unordered
         * sets rather than ordered lists. Use this for index modes (e.g. columnar) where the
         * storage layer returns multi-valued fields in source insertion order rather than the
         * doc-values order that the standard mode uses, causing spurious ordering differences
         * that are not behavioural regressions. The default is {@code false} (ordered comparison).
         */
        default boolean ignoreValueOrder() {
            return false;
        }

        /**
         * Lets a variant turn a failure that is tracked by an issue into a skip by throwing {@link org.junit.AssumptionViolatedException};
         * otherwise the failure propagates. Receives any throwable of the test body, skips included.
         */
        default void onFailure(String testId, CsvSpecReader.CsvTestCase testCase, Throwable failure) {}
    }

    public static final DifferentialTestStrategy IDENTITY_DIFFERENTIAL_TEST_STRATEGY = new DifferentialTestStrategy() {
        @Override
        public String transformMapping(CsvTestsDataLoader.TestDataset dataset, String originalMapping) {
            return originalMapping;
        }

        @Override
        public Settings transformSettings(CsvTestsDataLoader.TestDataset dataset, Settings settings) {
            return settings;
        }

        @Override
        public String transformDocument(CsvTestsDataLoader.TestDataset dataset, String originalDocumentJson) {
            return originalDocumentJson;
        }

        @Override
        public TransformedQuery transformQuery(String testId, CsvSpecReader.CsvTestCase testCase) {
            return new TransformedQuery(testCase.query, Settings.EMPTY);
        }

        @Override
        public TestResults transformExpectedResults(String testId, CsvSpecReader.CsvTestCase testCase, TestResults expected) {
            return expected;
        }
    };

    /**
     * Strategy for transforming mappings and documents before they are sent to the test cluster.
     * Defaults to the identity strategy (no transformation). Subclasses can replace this in their
     * own {@link BeforeClass} method, which by JUnit's contract runs after the parent's {@link #setupCluster()}.
     * <p>
     * {@link #setupCluster()} resets the field to {@link #IDENTITY_DIFFERENTIAL_TEST_STRATEGY} on every run so that
     * a stale subclass strategy from a prior class in the same JVM never leaks into a sibling test class.
     */
    protected static DifferentialTestStrategy differentialTestStrategy = IDENTITY_DIFFERENTIAL_TEST_STRATEGY;

    private final String fileName;
    private final String groupName;
    private final String testName;
    private final Integer lineNumber;
    private final CsvSpecReader.CsvTestCase testCase;
    private final String instructions;

    public CsvIT(
        String fileName,
        String groupName,
        String testName,
        Integer lineNumber,
        CsvSpecReader.CsvTestCase testCase,
        String instructions
    ) {
        this.fileName = fileName;
        this.groupName = groupName;
        this.testName = testName;
        this.lineNumber = lineNumber;
        this.testCase = testCase;
        this.instructions = instructions;
    }

    @ParametersFactory(argumentFormatting = "csv-spec:%2$s.%3$s", shuffle = false)
    public static List<Object[]> readScriptSpec() throws Exception {
        List<URL> urls = classpathResources("/*.csv-spec");
        assertThat("Not enough specs found " + urls, urls, hasSize(greaterThan(0)));

        var specs = SpecReader.readScriptSpec(urls, CsvSpecReader::specParser);
        var seed = Optional.ofNullable(System.getProperty("tests.seed")).map(SeedUtils::parseSeed).orElseGet(System::nanoTime);
        // forbidden aip require to pass random explicitly, however LuceneTestCase#random() is not yet initialized.
        Collections.shuffle(specs, new Random(seed));
        Collections.sort(specs, Comparator.comparing(spec -> GROUPS_WITH_VIEWS.contains((String) spec[1])));
        return specs;
    }

    @BeforeClass
    public static void setupCluster() throws Exception {
        differentialTestStrategy = IDENTITY_DIFFERENTIAL_TEST_STRATEGY;
        long start = System.currentTimeMillis();
        logger.info("Creating test cluster");
        var nodeDirectory = createTempDir();
        var configDirectory = nodeDirectory.resolve("config");
        createCustomRegexConfig(configDirectory);
        createGeoIpConfig(configDirectory);
        cluster = new InternalTestCluster(
            randomLong(),
            nodeDirectory,
            false,
            true,
            1,
            1,
            "esql_test_cluster",
            new NodeConfigurationSource() {
                @Override
                public Settings nodeSettings(int nodeOrdinal, Settings otherSettings) {
                    Settings.Builder settings = Settings.builder()
                        .put("xpack.security.enabled", false)
                        .put("xpack.license.self_generated.type", "trial")
                        .put("ingest.geoip.downloader.enabled", false)
                        .put(PlannerSettings.PARALLEL_OPERATOR_PROMOTION_THRESHOLD_ROWS.getKey(), 0);
                    if (SpillSettings.ESQL_SPILL_FEATURE_FLAG.isEnabled()) {
                        // registered behind the flag only; the spill mode sends the pragmas that make a case spill
                        settings.put(SpillSettings.ENABLED.getKey(), true);
                    }
                    return settings.build();
                }

                @Override
                public java.nio.file.Path nodeConfigPath(int nodeOrdinal) {
                    return configDirectory;
                }
            },
            0,
            "node_",
            List.of(
                getTestTransportPlugin(),
                // EncryptionService binding for the always-registered data-source CRUD actions.
                TestEncryptionServicePlugin.class,
                EsqlTestPlugin.class,
                DiskSpillPlugin.class,
                AggregateMetricMapperPlugin.class,
                AnalyticsPlugin.class,
                CommonAnalysisPlugin.class,
                ConstantKeywordMapperPlugin.class,
                DataStreamsPlugin.class,
                EnrichPlugin.class,
                IngestCommonPlugin.class,
                LocalStateInferencePlugin.class,
                MapperExtrasPlugin.class,
                SpatialPlugin.class,
                UnsignedLongMapperPlugin.class,
                UserAgentPlugin.class,
                IngestGeoIpPlugin.class,
                VersionFieldPlugin.class,
                Wildcard.class
            ),
            Function.identity(),
            TEST_ENTITLEMENTS::addEntitledNodePaths
        );
        cluster.beforeTest(random());
        // The loaders are static, so they outlive the cluster of the previous class that ran in this JVM. What they recorded as loaded
        // is not in this new cluster, and the next unloadAll() would delete views that it does not have.
        indices.reset();
        enrich.reset();
        inference.reset();
        views.reset();
        aliases.reset();

        long stop = System.currentTimeMillis();
        logger.info("Started test cluster in {} ms", stop - start);
    }

    @AfterClass
    public static void cleanupCluster() throws IOException {
        cluster.close();
    }

    @After
    public void resetNameIndexThreshold() {
        Analyzer.ResolveRefs.resetNameIndexThreshold();
    }

    @After
    public void resetBatchIndexing() {
        if (batchIndexingForced) {
            batchIndexingForced = false;
            setBatchIndexing(null);
        }
    }

    private boolean batchIndexingForced;

    /**
     * The test cluster randomly turns the {@code indices.batch_indexing} kill switch off to cover the non-batch path, but INTO only
     * writes through batch indexing. Turn it on for the INTO tests alone so the other tests keep that coverage.
     */
    private void forceBatchIndexingForInto() {
        if (BatchIndexingEnabled.FEATURE_FLAG.isEnabled()
            && testCase.requiredCapabilities.contains(EsqlCapabilities.Cap.INTO_COMMAND.capabilityName())) {
            batchIndexingForced = true;
            setBatchIndexing(true);
        }
    }

    private static void setBatchIndexing(Boolean enabled) {
        Settings.Builder settings = Settings.builder();
        settings.put(BatchIndexingEnabled.BATCH_INDEXING.getKey(), enabled == null ? null : enabled.toString());
        cluster.client()
            .admin()
            .cluster()
            .prepareUpdateSettings(TimeValue.THIRTY_SECONDS, TimeValue.THIRTY_SECONDS)
            .setPersistentSettings(settings)
            .get();
    }

    public final void test() throws Throwable {
        assumeTrueLogging("Test " + testName + " is not enabled", isEnabled(testName, instructions, Version.CURRENT));
        assumeFalseLogging(
            "runs in a single cluster/single node mode",
            testCase.requiredCapabilities.contains(EsqlCapabilities.Cap.METADATA_FIELDS_REMOTE_TEST.capabilityName())
        );
        assumeFalseLogging(
            "CSV tests cannot handle EXTERNAL sources (requires QA integration tests)",
            testCase.query.trim().toUpperCase(java.util.Locale.ROOT).startsWith("EXTERNAL")
        );
        assumeFalseLogging(
            "CSV tests cannot handle EQL sources (delegates to _search over real indices; requires QA integration tests)",
            // Key on the capability, not the query text: a SET-prefixed EQL query (e.g. unmapped-fields tests) does
            // not start with "EQL", but every EQL-command spec declares this capability.
            testCase.requiredCapabilities.contains(EsqlCapabilities.Cap.EQL_COMMAND.capabilityName())
        );
        assumeFalseLogging(
            "CSV tests cannot handle dataset-backed FROM <dataset> sources (requires QA integration tests)",
            testCase.datasetSources.isEmpty() == false
        );
        assumeTrueLogging(
            "CSV tests don't support remote cluster capability requirements",
            testCase.missingCapabilitiesRemoteCluster.isEmpty()
        );
        CsvTestUtils.checkTestCapabilities(ALL_CAPS, ENABLED_CAPS, testCase.requiredCapabilities);
        CsvTestUtils.checkTestCapabilities(ALL_CAPS, ENABLED_CAPS, testCase.requiredCapabilitiesLocalCluster);
        CsvTestUtils.checkMissingTestCapabilities(ENABLED_CAPS, testCase.missingCapabilitiesLocalCluster);
        CsvTestUtils.checkPragma(testCase.pragmas);

        forceBatchIndexingForInto();
        Analyzer.ResolveRefs.setNameIndexThresholdForTests(randomBoolean() ? 0 : Integer.MAX_VALUE);

        currentGroupName = groupName;
        // verify no prior failures
        indices.ensureNoFailures();
        enrich.ensureNoFailures();
        inference.ensureNoFailures();
        views.ensureNoFailures();

        DifferentialTestStrategy.TransformedQuery transformed = differentialTestStrategy.transformQuery(
            groupName + "." + testName,
            testCase
        );
        EsqlQueryRequest request = syncEsqlQueryRequest(transformed.query());
        if (testCase.paramsJson() != null) {
            request.params(QueryParamsTestUtils.parseParams(testCase.paramsJson()));
        }
        if (testCase.requestTimeRangeGte != null && testCase.requestTimeRangeGte.isEmpty() == false) {
            request.filter(new RangeQueryBuilder("@timestamp").gte(testCase.requestTimeRangeGte).lte(testCase.requestTimeRangeLte));
        }

        Settings.Builder pragmaSettings = Settings.builder();
        if (randomBoolean()) {
            pragmaSettings.put("max_concurrent_shards_per_node", randomBoolean() ? 1 : between(2, 10));
        }
        boolean spilling = spillThisCase()
            && spillChangesMembership(transformed.query()) == false
            && approximates(transformed.query()) == false;
        if (spilling) {
            pragmaSettings.put(QueryPragmas.SPILL_BUDGET.getKey(), "1kb");
            pragmaSettings.put(QueryPragmas.SPILL_MIN_BYTES.getKey(), "0b");
            if (randomBoolean()) {
                // the budget alone puts an aggregation that partitions on the slice route; a generation of a few keys
                // makes it write more of them, so that a partition comes back from many slice runs
                pragmaSettings.put(PlannerSettings.AGG_PARTITIONING_COUNT_THRESHOLD.getKey(), between(2, 32));
            }
        }
        // by default the fetch phase runs only where it pays off, the pragma runs it for every plan that can use it
        if (randomBoolean()) {
            pragmaSettings.put(QueryPragmas.FETCH_PHASE.getKey(), true);
        }
        pragmaSettings.put(transformed.extraPragmas());
        testCase.pragmas.forEach(pragmaSettings::put);
        if (pragmaSettings.build().isEmpty() == false) {
            request.acceptedPragmaRisks(true).pragmas(new QueryPragmas(pragmaSettings.build()));
        }

        var listener = new ResponseListener(cluster.getInstance(TransportService.class).getThreadPool());
        cluster.client().execute(EsqlQueryAction.INSTANCE, request, listener);
        // Using a longer timeout here as test infrastructure might populate data lazily while request is in progress.
        try (var response = listener.actionGet(5, TimeUnit.MINUTES)) {
            assertFalse("response must not be partial: " + response.getExecutionInfo(), response.isPartial());
            TestResults expected = differentialTestStrategy.transformExpectedResults(
                groupName + "." + testName,
                testCase,
                loadCsvSpecValues(testCase.expectedResults)
            );
            ActualResults actual = new ActualResults(
                response.zoneId(),
                response.columns().stream().map(ColumnInfoImpl::name).toList(),
                response.columns().stream().map(column -> CsvTestUtils.Type.asType(column.type().nameUpper())).toList(),
                response.columns().stream().map(ColumnInfoImpl::type).toList(),
                response.pages(),
                Map.of()
            );

            var actualResults = differentialTestStrategy.transformActualResults(
                groupName + "." + testName,
                testCase,
                expected,
                new TestResults(actual.columnNames(), actual.columnTypes(), actual.values())
            );

            var assertionLogger = logResults() ? logger : null;
            CsvAssert.assertMetadata(expected, actualResults.columnNames(), actualResults.columnTypes(), assertionLogger);
            CsvAssert.assertDataWithValueConverter(
                expected,
                actualResults.values(),
                testCase.ignoreOrder || (spilling && spillChangesOrder(transformed.query())),
                differentialTestStrategy.ignoreValueOrder(),
                // a spilled run sums doubles in another order, so they are compared to seven significant digits, as the
                // multi-node REST suites do
                spilling,
                assertionLogger
            );
            var warnings = listener.warnings.stream()
                .map(w -> HeaderWarning.extractWarningValueFromWarningHeader(w, false))
                .filter(w -> w.startsWith("No limit defined, adding default limit of") == false)
                .map(differentialTestStrategy::normalizeWarning)
                .toList();
            // Apply the same normalization to the expected warnings so a variant that rewrites the
            // query can reconcile warnings whose expression text or source position shifted purely
            // as a side effect of the rewrite. For the identity strategy this is a no-op.
            testCase.adjustExpectedWarnings(differentialTestStrategy::normalizeWarning);
            testCase.assertWarnings(false).assertWarnings(warnings, null);
            CsvAssert.assertDocumentsFound(testCase.expectedDocumentsFound, response.documentsFound());
            CsvAssert.assertApproximationApplied(testCase.expectedApproximationApplied, response.approximationApplied());
        } catch (Throwable t) {
            differentialTestStrategy.onFailure(groupName + "." + testName, testCase, t);
            t.setStackTrace(prependSpec(t.getStackTrace()));
            throw t;
        }
    }

    private StackTraceElement[] prependSpec(StackTraceElement[] original) {
        StackTraceElement[] copy = new StackTraceElement[original.length + 1];
        copy[0] = new StackTraceElement(getClass().getName(), groupName + "." + testName, fileName, lineNumber);
        System.arraycopy(original, 0, copy, 1, original.length);
        return copy;
    }

    public boolean logResults() {
        return false;
    }

    /**
     * Whether spilling may change the order of the case's rows: a grouping aggregation, {@code LIMIT ... BY} or
     * {@code DEDUP} spilled puts its groups out in the order of its partition runs rather than of its input, which is
     * the contract these commands keep, and a {@code SORT} after the last of them restores a deterministic order.
     */
    static boolean spillChangesOrder(String query) {
        int lastChanger = -1;
        for (Pattern changer : ORDER_CHANGERS) {
            Matcher matcher = changer.matcher(query);
            while (matcher.find()) {
                lastChanger = Math.max(lastChanger, matcher.start());
            }
        }
        if (lastChanger < 0) {
            return false;
        }
        int lastSort = -1;
        Matcher sort = SORT.matcher(query);
        while (sort.find()) {
            lastSort = Math.max(lastSort, sort.start());
        }
        return lastSort < lastChanger;
    }

    /**
     * Whether spilling may change which rows the case returns, not only their order: {@code LIMIT ... BY} or
     * {@code DEDUP} keeps the first rows per key in arrival order and a plain {@code LIMIT} the first rows, so one fed
     * by a grouping aggregation, {@code LIMIT ... BY} or {@code DEDUP} with no {@code SORT} between them keeps rows
     * that depend on an order no command fixed. Such a case is sent without the spill pragmas, since its expectation
     * holds for one arrival order only.
     */
    static boolean spillChangesMembership(String query) {
        List<int[]> keepers = new ArrayList<>();
        for (Pattern keeper : ROW_KEEPERS) {
            Matcher matcher = keeper.matcher(query);
            while (matcher.find()) {
                keepers.add(new int[] { matcher.start() });
            }
        }
        for (int[] keeper : keepers) {
            int at = keeper[0];
            int lastChanger = -1;
            for (Pattern changer : ORDER_CHANGERS) {
                Matcher matcher = changer.matcher(query);
                while (matcher.find()) {
                    if (matcher.start() < at) {
                        lastChanger = Math.max(lastChanger, matcher.start());
                    }
                }
            }
            if (lastChanger < 0) {
                continue;
            }
            int lastSort = -1;
            Matcher sort = SORT.matcher(query);
            while (sort.find()) {
                if (sort.start() < at) {
                    lastSort = Math.max(lastSort, sort.start());
                }
            }
            if (lastSort < lastChanger) {
                return true;
            }
        }
        return false;
    }

    private static final List<Pattern> ROW_KEEPERS = List.of(
        Pattern.compile("(?i)\\bLIMIT\\s+\\S+\\s+BY\\b"),
        Pattern.compile("(?i)\\bDEDUP\\b"),
        // a plain limit keeps the first rows of an order no command fixed as well
        Pattern.compile("(?i)\\bLIMIT\\s+\\d+\\b(?!\\s+BY\\b)")
    );
    private static final List<Pattern> ORDER_CHANGERS = List.of(
        Pattern.compile("(?i)\\bSTATS\\b"),
        Pattern.compile("(?i)\\bLIMIT\\s+\\S+\\s+BY\\b"),
        Pattern.compile("(?i)\\bDEDUP\\b"),
        // a grouped change point puts its groups out in the order of its grouping operator
        Pattern.compile("(?i)\\bCHANGE_POINT\\b[^|]*\\bBY\\b")
    );
    private static final Pattern SORT = Pattern.compile("(?i)\\bSORT\\b");

    /**
     * An approximated case expects ranges, which the unordered comparison a spilled case needs cannot sort, and
     * samples rows in an order of its own: such a case is sent without the spill pragmas.
     */
    private static boolean approximates(String query) {
        return APPROXIMATION.matcher(query).find();
    }

    private static final Pattern APPROXIMATION = Pattern.compile("(?i)\\bapproximation\\b");

    private static boolean spillThisCase() {
        if (SpillSettings.ESQL_SPILL_FEATURE_FLAG.isEnabled() == false) {
            return false;
        }
        return switch (SPILL_MODE) {
            case "always" -> true;
            case "never" -> false;
            case "random" -> randomInt(3) == 0;
            default -> throw new IllegalArgumentException("tests.esql.spill is one of always, never or random, not [" + SPILL_MODE + "]");
        };
    }

    public static class EsqlTestPlugin extends EsqlPlugin implements NetworkPlugin, AnalysisPlugin {
        protected XPackLicenseState getLicenseState() {
            return new XPackLicenseState(System::currentTimeMillis, new XPackLicenseStatus(License.OperationMode.ENTERPRISE, true, null));
        }

        @Override
        public void loadExtensions(ExtensionLoader loader) {
            // the spill store providers only: the rest would clash with super's SPI discoverer, which adds data source plugins
            loadSpillStoreProviders(loader);
        }

        @Override
        public Collection<ActionFilter> getActionFilters() {
            return List.of(new ActionFilter.Simple() {
                @Override
                public int order() {
                    return Integer.MAX_VALUE;
                }

                @Override
                protected boolean apply(String action, ActionRequest request, ActionListener<?> listener) {
                    switch (action) {
                        case EsqlQueryAction.NAME -> {
                            loadViews();
                            loadAliases();
                        }
                        case EsqlResolveFieldsAction.NAME -> loadIndices((EsqlResolveFieldsRequest) request);
                        case GetInferenceModelAction.NAME -> loadInference((GetInferenceModelAction.Request) request);
                    }
                    return true;
                }
            });
        }

        @Override
        public List<TransportInterceptor> getTransportInterceptors(
            NamedWriteableRegistry namedWriteableRegistry,
            ThreadContext threadContext
        ) {
            return List.of(new TransportInterceptor() {
                @Override
                public <T extends TransportRequest> TransportRequestHandler<T> interceptHandler(
                    String action,
                    Executor executor,
                    boolean forceExecution,
                    TransportRequestHandler<T> handler
                ) {
                    return switch (action) {
                        case EnrichPolicyResolver.RESOLVE_ACTION_NAME -> (request, channel, task) -> {
                            loadEnrichPolicy((EnrichPolicyResolver.LookupRequest) request);
                            handler.messageReceived(request, channel, task);
                        };
                        default -> handler;
                    };
                }
            });
        }

        @Override
        public Map<String, AnalysisModule.AnalysisProvider<CharFilterFactory>> getCharFilters() {
            return Map.of(
                FirstNonBlankLineCharFilter.NAME,
                FirstNonBlankLineCharFilterFactory::new,
                FirstLineWithLettersCharFilter.NAME,
                FirstLineWithLettersCharFilterFactory::new
            );
        }

        @Override
        public Map<String, AnalysisModule.AnalysisProvider<TokenizerFactory>> getTokenizers() {
            return Map.of(
                MlClassicTokenizer.NAME,
                MlClassicTokenizerFactory::new,
                MlStandardTokenizer.NAME,
                MlStandardTokenizerFactory::new
            );
        }
    }

    private static void loadViews() {
        if ("ml-anomalies".equals(currentGroupName)) {
            // The reserved .ml-anomalies view is created asynchronously by the master once a .ml-anomalies-* index exists.
            // Indices are otherwise loaded lazily when resolving fields, which is too late for a view: the query would
            // already have been resolved as an unknown index.
            var dataset = CSV_DATASET.get(ML_ANOMALIES_DATASET);
            indices.maybeLoad(dataset.indexName(), dataset);
            awaitView(".ml-anomalies");
        }
        // TODO We should instead load views once and never unload them
        if (GROUPS_WITH_VIEWS.contains(currentGroupName)) {
            CsvTestsDataLoader.VIEW_CONFIGS.forEach((name, view) -> {
                if (view.requiredCapabilities().stream().allMatch(EsqlCapabilities.Cap::isEnabled)) {
                    views.maybeLoad(name, view);
                }
            });
        } else {
            views.unloadAll();
        }
    }

    private static void awaitView(String name) {
        try {
            assertBusy(() -> {
                var request = new GetViewAction.Request(TEST_REQUEST_TIMEOUT);
                request.indices(name);
                assertThat(cluster.client().execute(GetViewAction.INSTANCE, request).actionGet().getViews(), hasSize(1));
            });
        } catch (Exception e) {
            throw new AssertionError("view [" + name + "] was not created", e);
        }
    }

    private static void loadAliases() {
        if ("views".equals(currentGroupName)) {
            ALIAS_CONFIGS.forEach((name, alias) -> {
                var backing = CSV_DATASET.get(alias.indexName());
                if (backing != null) {
                    indices.maybeLoad(backing.indexName(), backing);
                }
                aliases.maybeLoad(alias.aliasName(), alias);
            });
        }
    }

    private static void loadIndices(EsqlResolveFieldsRequest request) {
        Stream.of(request.indices()).flatMap(pattern -> {
            assert pattern.contains("<") == false : "Date-math is not supported in test";
            if (pattern.contains("*")) {
                if (pattern.equals("*")) {
                    switch (currentGroupName) {
                        // Temporarily allow a few so they have time to migrate away
                        case "enrich", "inlinestats", "limit", "lookup-join" -> logger.warn("stop using FROM *");
                        // Views tests need FROM * with exclusions to test wildcard view resolution (e.g. FROM *,-employees*)
                        case "views" -> logger.info("FROM * used in views test");
                        default -> throw new IllegalStateException(
                            "FROM * is not allowed in csv-spec tests because it makes them brittle. We add new data sets frequently."
                        );
                    }
                    return CSV_DATASET.values().stream();
                }
                if (pattern.endsWith("*") == false) {
                    throw new IllegalStateException("CsvIT only supports suffix patterns but got: " + pattern);
                }
                String prefix = pattern.substring(pattern.startsWith("-") ? 1 : 0, pattern.length() - 1);
                if (prefix.length() < 3) {
                    throw new IllegalStateException(
                        "FROM pattern* may not be short in csv-spec tests because it makes them brittle. We add new data sets frequently."
                    );
                }
                return CSV_DATASET.values().stream().filter(ds -> ds.indexName().startsWith(prefix));
            } else {
                var aliasConfig = ALIAS_CONFIGS.get(pattern);
                if (aliasConfig != null) {
                    // Load the backing index first, then create the alias.
                    var backing = CSV_DATASET.get(aliasConfig.indexName());
                    if (backing != null) {
                        indices.maybeLoad(backing.indexName(), backing);
                    }
                    aliases.maybeLoad(aliasConfig.aliasName(), aliasConfig);
                    return Stream.empty();
                }
                return Stream.of(CSV_DATASET.get(pattern));
            }
        })
            .filter(Objects::nonNull)
            .filter(resource -> resource.requiredCapabilities().stream().allMatch(EsqlCapabilities.Cap::isEnabled))
            .forEach(resource -> indices.maybeLoad(resource.indexName(), resource));
    }

    private static void loadInference(GetInferenceModelAction.Request request) {
        var inferenceId = request.getInferenceEntityId();
        if (!Objects.equals(inferenceId, "*")) {
            inference.maybeLoad(inferenceId, INFERENCE_CONFIGS.get(inferenceId));
        }
    }

    private static void loadEnrichPolicy(EnrichPolicyResolver.LookupRequest request) {
        for (var name : request.policyNames) {
            enrich.maybeLoad(name, CsvTestsDataLoader.ENRICH_POLICIES.get(name));
        }
    }

    private static ResourceLoader<CsvTestsDataLoader.TestDataset> indices = new ResourceLoader<>() {
        @Override
        protected void load(CsvTestsDataLoader.TestDataset dataset) throws IOException {
            logger.info("Loading dataset [{}]", dataset.indexName());
            for (String inferenceId : dataset.inferenceEndpoints()) {
                inference.maybeLoad(inferenceId, INFERENCE_CONFIGS.get(inferenceId));
            }
            String mapping = differentialTestStrategy.transformMapping(dataset, CsvTestsDataLoader.readMappingFile(dataset));
            Settings settings = differentialTestStrategy.transformSettings(dataset, dataset.loadSettings());
            if (dataset.dataStream()) {
                assertAcked(
                    cluster.client()
                        .execute(
                            TransportPutComposableIndexTemplateAction.TYPE,
                            new TransportPutComposableIndexTemplateAction.Request(
                                CsvTestsDataLoader.DATA_STREAM_TEMPLATE_PREFIX + dataset.indexName()
                            ).indexTemplate(
                                ComposableIndexTemplate.builder()
                                    .indexPatterns(List.of(dataset.indexName()))
                                    .template(Template.builder().settings(settings).mappings(new CompressedXContent(mapping)).build())
                                    .dataStreamTemplate(new ComposableIndexTemplate.DataStreamTemplate())
                                    .build()
                            )
                        )
                );
                assertAcked(
                    cluster.client()
                        .execute(
                            CreateDataStreamAction.INSTANCE,
                            new CreateDataStreamAction.Request(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT, dataset.indexName())
                        )
                );
            } else {
                assertAcked(
                    cluster.client().admin().indices().prepareCreate(dataset.indexName()).setMapping(mapping).setSettings(settings)
                );
            }
            if (dataset.hasData()) {
                var bulk = cluster.client().prepareBulk().setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE);

                for (var document : CsvTestsDataLoader.readCsvDocuments(dataset.streamData(), dataset.allowSubFields())) {
                    String source = differentialTestStrategy.transformDocument(dataset, document.json().toString());
                    var indexRequestBuilder = cluster.client()
                        .prepareIndex(dataset.indexName())
                        .setId(document.id())
                        .setSource(source, XContentType.JSON);
                    if (dataset.dataStream()) {
                        indexRequestBuilder.setCreate(true);
                    }
                    if (document.slice() != null) {
                        indexRequestBuilder.setRouting(document.slice());
                        indexRequestBuilder.setRoutingFromSlice(true);
                    }

                    bulk.add(indexRequestBuilder);
                    if (bulk.numberOfActions() >= BULK_INDEX_BATCH_SIZE) {
                        var result = bulk.get();
                        assertFalse(
                            "Must load dataset [" + dataset.indexName() + "] successfully: " + result.buildFailureMessage(),
                            result.hasFailures()
                        );
                        bulk = cluster.client().prepareBulk().setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE);
                    }
                }
                if (bulk.numberOfActions() > 0) {
                    var result = bulk.get();
                    assertFalse(
                        "Must load dataset [" + dataset.indexName() + "] successfully: " + result.buildFailureMessage(),
                        result.hasFailures()
                    );
                }
            }
            differentialTestStrategy.afterIndexLoaded(dataset, cluster.client());
        }
    };

    private static ResourceLoader<CsvTestsDataLoader.EnrichConfig> enrich = new ResourceLoader<>() {
        @Override
        protected void load(CsvTestsDataLoader.EnrichConfig policy) throws IOException {
            logger.info("Creating policy [{}]", policy.policyFileName());
            var p = EnrichPolicy.fromXContent(
                JsonXContent.jsonXContent.createParser(XContentParserConfiguration.EMPTY, policy.streamPolicy())
            );
            for (var index : p.getIndices()) {
                indices.maybeLoad(index, CSV_DATASET.get(index));
            }
            assertAcked(
                cluster.client()
                    .execute(
                        PutEnrichPolicyAction.INSTANCE,
                        new PutEnrichPolicyAction.Request(TEST_REQUEST_TIMEOUT, policy.policyName(), p)
                    )
            );
            var response = cluster.client()
                .execute(
                    ExecuteEnrichPolicyAction.INSTANCE,
                    new ExecuteEnrichPolicyAction.Request(TEST_REQUEST_TIMEOUT, policy.policyName())
                )
                .actionGet();
            assertTrue(response.getStatus().isCompleted());
        }
    };

    private static ResourceLoader<CsvTestsDataLoader.InferenceConfig> inference = new ResourceLoader<>() {
        @Override
        protected void load(CsvTestsDataLoader.InferenceConfig inference) {
            logger.info("Loading inference [{}]", inference.id());
            cluster.client()
                .execute(
                    PutInferenceModelAction.INSTANCE,
                    new PutInferenceModelAction.Request(
                        inference.type(),
                        inference.id(),
                        new BytesArray(inference.loadConfig()),
                        XContentType.JSON,
                        TEST_REQUEST_TIMEOUT
                    )
                )
                .actionGet();
        }
    };

    private static ResourceLoader<CsvTestsDataLoader.ViewConfig> views = new ResourceLoader<>() {
        @Override
        protected void load(CsvTestsDataLoader.ViewConfig view) {
            logger.info("Loading view [{}]", view.name());
            assertAcked(
                cluster.client()
                    .execute(
                        PutViewAction.INSTANCE,
                        new PutViewAction.Request(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT, new View(view.name(), view.loadQuery()))
                    )
            );
        }

        @Override
        protected void unload(String name) {
            logger.info("Unloading view [{}]", name);
            assertAcked(
                cluster.client()
                    .execute(
                        DeleteViewAction.INSTANCE,
                        new DeleteViewAction.Request(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT, new String[] { name })
                    )
            );
        }
    };

    private static ResourceLoader<CsvTestsDataLoader.AliasConfig> aliases = new ResourceLoader<>() {
        @Override
        protected void load(CsvTestsDataLoader.AliasConfig alias) {
            logger.info("Loading alias [{}] -> [{}]", alias.aliasName(), alias.indexName());
            assertAcked(
                cluster.client()
                    .admin()
                    .indices()
                    .prepareAliases(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT)
                    .addAlias(alias.indexName(), alias.aliasName())
            );
        }
    };

    private static void createCustomRegexConfig(Path configDir) throws IOException {
        // create a subdir for the user-agent with custom regex files so we can test the USER_AGENT with the regex_file option
        Path userAgentDir = configDir.resolve("user-agent");
        Files.createDirectories(userAgentDir);
        try (InputStream is = CsvIT.class.getResourceAsStream("/custom-regexes.yml")) {
            assert is != null : "custom-regexes.yml not found on classpath";
            Files.copy(is, userAgentDir.resolve("custom-regexes.yml"));
        }
    }

    private static void createGeoIpConfig(Path configDir) throws IOException {
        Path geoIpDir = configDir.resolve("ingest-geoip");
        Files.createDirectories(geoIpDir);
        GeoIpTestUtils.copyDefaultDatabases(geoIpDir);
    }

    private static class ResponseListener extends PlainActionFuture<EsqlQueryResponse> {
        private final ThreadPool threadPool;
        private List<String> warnings;

        ResponseListener(ThreadPool threadPool) {
            this.threadPool = threadPool;
        }

        @Override
        public void onResponse(EsqlQueryResponse result) {
            result.mustIncRef();
            warnings = threadPool.getThreadContext().getResponseHeaders().getOrDefault("Warning", List.of());
            if (set(result) == false) {
                result.decRef();
            }
        }
    }
}
