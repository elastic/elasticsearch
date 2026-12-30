/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer;

import com.carrotsearch.randomizedtesting.annotations.ParametersFactory;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.Build;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.common.geo.ShapeRelation;
import org.elasticsearch.common.logging.LoggerMessageFormat;
import org.elasticsearch.common.lucene.BytesRefs;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.set.Sets;
import org.elasticsearch.compute.aggregation.AggregatorMode;
import org.elasticsearch.compute.lucene.EmptyIndexedByShardId;
import org.elasticsearch.compute.operator.exchange.ExchangeSinkHandler;
import org.elasticsearch.compute.operator.exchange.ExchangeSourceHandler;
import org.elasticsearch.compute.operator.topn.GroupedTopNOperator;
import org.elasticsearch.compute.operator.topn.TopNOperator;
import org.elasticsearch.compute.querydsl.query.QueryWarnings;
import org.elasticsearch.compute.test.TestBlockFactory;
import org.elasticsearch.core.Tuple;
import org.elasticsearch.geometry.Circle;
import org.elasticsearch.geometry.Polygon;
import org.elasticsearch.geometry.ShapeType;
import org.elasticsearch.grok.MatcherWatchdog;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.mapper.MappedFieldType.FieldExtractPreference;
import org.elasticsearch.index.mapper.blockloader.BlockLoaderFunctionConfig;
import org.elasticsearch.index.query.BoolQueryBuilder;
import org.elasticsearch.index.query.ExistsQueryBuilder;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.index.query.RangeQueryBuilder;
import org.elasticsearch.index.query.RegexpQueryBuilder;
import org.elasticsearch.index.query.TermQueryBuilder;
import org.elasticsearch.index.query.TermsQueryBuilder;
import org.elasticsearch.index.query.WildcardQueryBuilder;
import org.elasticsearch.search.aggregations.bucket.sampler.random.RandomSamplingQueryBuilder;
import org.elasticsearch.search.sort.FieldSortBuilder;
import org.elasticsearch.search.sort.GeoDistanceSortBuilder;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.TransportVersionUtils;
import org.elasticsearch.xpack.core.enrich.EnrichPolicy;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.EsqlTestUtils.TestConfigurableSearchStats;
import org.elasticsearch.xpack.esql.EsqlTestUtils.TestConfigurableSearchStats.Config;
import org.elasticsearch.xpack.esql.TestAnalyzer;
import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.analysis.Analyzer;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Expressions;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.MetadataAttribute;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.expression.UnsupportedAttribute;
import org.elasticsearch.xpack.esql.core.expression.predicate.operator.comparison.BinaryComparison;
import org.elasticsearch.xpack.esql.core.querydsl.query.ExistsQuery;
import org.elasticsearch.xpack.esql.core.querydsl.query.NotQuery;
import org.elasticsearch.xpack.esql.core.tree.Node;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.core.type.FunctionEsField;
import org.elasticsearch.xpack.esql.core.util.CollectionUtils;
import org.elasticsearch.xpack.esql.core.util.Holder;
import org.elasticsearch.xpack.esql.enrich.ResolvedEnrichPolicy;
import org.elasticsearch.xpack.esql.expression.Foldables;
import org.elasticsearch.xpack.esql.expression.Order;
import org.elasticsearch.xpack.esql.expression.function.aggregate.AggregateFunction;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Count;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Min;
import org.elasticsearch.xpack.esql.expression.function.aggregate.SpatialAggregateFunction;
import org.elasticsearch.xpack.esql.expression.function.aggregate.SpatialCentroid;
import org.elasticsearch.xpack.esql.expression.function.aggregate.SpatialExtent;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Sum;
import org.elasticsearch.xpack.esql.expression.function.aggregate.UnaryAggregateFunction;
import org.elasticsearch.xpack.esql.expression.function.fulltext.Match;
import org.elasticsearch.xpack.esql.expression.function.fulltext.Score;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToLong;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToString;
import org.elasticsearch.xpack.esql.expression.function.scalar.math.Round;
import org.elasticsearch.xpack.esql.expression.function.scalar.spatial.BinarySpatialGeometryFunction;
import org.elasticsearch.xpack.esql.expression.function.scalar.spatial.SpatialContains;
import org.elasticsearch.xpack.esql.expression.function.scalar.spatial.SpatialDisjoint;
import org.elasticsearch.xpack.esql.expression.function.scalar.spatial.SpatialDocValuesFunction;
import org.elasticsearch.xpack.esql.expression.function.scalar.spatial.SpatialGridFunction;
import org.elasticsearch.xpack.esql.expression.function.scalar.spatial.SpatialIntersects;
import org.elasticsearch.xpack.esql.expression.function.scalar.spatial.SpatialRelatesFunction;
import org.elasticsearch.xpack.esql.expression.function.scalar.spatial.SpatialWithin;
import org.elasticsearch.xpack.esql.expression.function.scalar.spatial.StDistance;
import org.elasticsearch.xpack.esql.expression.function.scalar.spatial.StSimplify;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.ToLower;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.ToUpper;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.TopSnippets;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.regex.WildcardLike;
import org.elasticsearch.xpack.esql.expression.function.vector.DotProduct;
import org.elasticsearch.xpack.esql.expression.predicate.logical.And;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Not;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Or;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.Equals;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.EsqlBinaryComparison;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThan;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThanOrEqual;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.LessThan;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.LessThanOrEqual;
import org.elasticsearch.xpack.esql.index.EsIndex;
import org.elasticsearch.xpack.esql.index.EsIndexGenerator;
import org.elasticsearch.xpack.esql.index.IndexProperties;
import org.elasticsearch.xpack.esql.index.IndexResolution;
import org.elasticsearch.xpack.esql.optimizer.rules.physical.ProjectAwayColumns;
import org.elasticsearch.xpack.esql.parser.ParsingException;
import org.elasticsearch.xpack.esql.plan.QuerySettings;
import org.elasticsearch.xpack.esql.plan.logical.Aggregate;
import org.elasticsearch.xpack.esql.plan.logical.Enrich;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.Limit;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.MetricsInfo;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.plan.logical.TimeSeriesAggregate;
import org.elasticsearch.xpack.esql.plan.logical.TopN;
import org.elasticsearch.xpack.esql.plan.logical.TopNBy;
import org.elasticsearch.xpack.esql.plan.logical.TsInfo;
import org.elasticsearch.xpack.esql.plan.logical.join.InlineJoin;
import org.elasticsearch.xpack.esql.plan.logical.join.Join;
import org.elasticsearch.xpack.esql.plan.logical.join.JoinTypes;
import org.elasticsearch.xpack.esql.plan.logical.join.StubRelation;
import org.elasticsearch.xpack.esql.plan.logical.local.EmptyLocalSupplier;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalRelation;
import org.elasticsearch.xpack.esql.plan.physical.AggregateExec;
import org.elasticsearch.xpack.esql.plan.physical.DissectExec;
import org.elasticsearch.xpack.esql.plan.physical.EnrichExec;
import org.elasticsearch.xpack.esql.plan.physical.EsQueryExec;
import org.elasticsearch.xpack.esql.plan.physical.EsQueryExec.FieldSort;
import org.elasticsearch.xpack.esql.plan.physical.EsSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.EsStatsQueryExec;
import org.elasticsearch.xpack.esql.plan.physical.EstimatesRowSize;
import org.elasticsearch.xpack.esql.plan.physical.EvalExec;
import org.elasticsearch.xpack.esql.plan.physical.ExchangeExec;
import org.elasticsearch.xpack.esql.plan.physical.ExchangeSinkExec;
import org.elasticsearch.xpack.esql.plan.physical.FieldExtractExec;
import org.elasticsearch.xpack.esql.plan.physical.FilterExec;
import org.elasticsearch.xpack.esql.plan.physical.FragmentExec;
import org.elasticsearch.xpack.esql.plan.physical.GrokExec;
import org.elasticsearch.xpack.esql.plan.physical.HashJoinExec;
import org.elasticsearch.xpack.esql.plan.physical.LimitByExec;
import org.elasticsearch.xpack.esql.plan.physical.LimitExec;
import org.elasticsearch.xpack.esql.plan.physical.LocalSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.LookupJoinExec;
import org.elasticsearch.xpack.esql.plan.physical.MergeExec;
import org.elasticsearch.xpack.esql.plan.physical.MvExpandExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.plan.physical.ProjectExec;
import org.elasticsearch.xpack.esql.plan.physical.RegisteredDomainExec;
import org.elasticsearch.xpack.esql.plan.physical.TimeSeriesAggregateExec;
import org.elasticsearch.xpack.esql.plan.physical.TopNByExec;
import org.elasticsearch.xpack.esql.plan.physical.TopNExec;
import org.elasticsearch.xpack.esql.plan.physical.UnaryExec;
import org.elasticsearch.xpack.esql.plan.physical.UriPartsExec;
import org.elasticsearch.xpack.esql.plan.physical.inference.DecisionExec;
import org.elasticsearch.xpack.esql.planner.EsPhysicalOperationProviders;
import org.elasticsearch.xpack.esql.planner.FetchOperatorProvider;
import org.elasticsearch.xpack.esql.planner.LocalExecutionPlanner;
import org.elasticsearch.xpack.esql.planner.PlannerSettings;
import org.elasticsearch.xpack.esql.planner.PlannerUtils;
import org.elasticsearch.xpack.esql.planner.mapper.Mapper;
import org.elasticsearch.xpack.esql.plugin.ComputeService;
import org.elasticsearch.xpack.esql.plugin.EsqlFlags;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;
import org.elasticsearch.xpack.esql.plugin.ReductionPlan;
import org.elasticsearch.xpack.esql.querydsl.query.EqualsSyntheticSourceDelegate;
import org.elasticsearch.xpack.esql.querydsl.query.SingleValueQuery;
import org.elasticsearch.xpack.esql.querydsl.query.SpatialRelatesQuery;
import org.elasticsearch.xpack.esql.rule.RuleExecutor;
import org.elasticsearch.xpack.esql.session.Configuration;
import org.elasticsearch.xpack.esql.session.ConfigurationBuilder;
import org.elasticsearch.xpack.esql.session.Versioned;
import org.elasticsearch.xpack.esql.stats.SearchStats;
import org.elasticsearch.xpack.esql.type.EsqlDataTypeConverter;
import org.junit.Before;

import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import static java.util.Arrays.asList;
import static org.elasticsearch.compute.aggregation.AggregatorMode.FINAL;
import static org.elasticsearch.compute.aggregation.AggregatorMode.INITIAL;
import static org.elasticsearch.compute.aggregation.AggregatorMode.SINGLE;
import static org.elasticsearch.core.Tuple.tuple;
import static org.elasticsearch.index.query.QueryBuilders.boolQuery;
import static org.elasticsearch.test.ListMatcher.matchesList;
import static org.elasticsearch.test.MapMatcher.assertMap;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_CFG;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_PARSER;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_SEARCH_STATS;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.analyzer;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.as;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.asLimit;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.configuration;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.loadMapping;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.logicalOptimizerContext;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.statsForMissingField;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.withDefaultLimitWarning;
import static org.elasticsearch.xpack.esql.SerializationTestUtils.assertSerialization;
import static org.elasticsearch.xpack.esql.action.EsqlCapabilities.Cap.INLINE_STATS;
import static org.elasticsearch.xpack.esql.analysis.AnalyzerTestUtils.defaultLookupResolution;
import static org.elasticsearch.xpack.esql.core.expression.Expressions.name;
import static org.elasticsearch.xpack.esql.core.expression.Expressions.names;
import static org.elasticsearch.xpack.esql.core.expression.function.scalar.FunctionTestUtils.l;
import static org.elasticsearch.xpack.esql.core.type.DataType.CARTESIAN_POINT;
import static org.elasticsearch.xpack.esql.core.type.DataType.CARTESIAN_SHAPE;
import static org.elasticsearch.xpack.esql.core.type.DataType.GEO_POINT;
import static org.elasticsearch.xpack.esql.core.type.DataType.GEO_SHAPE;
import static org.elasticsearch.xpack.esql.core.type.DataType.INTEGER;
import static org.elasticsearch.xpack.esql.core.util.TestUtils.stripThrough;
import static org.elasticsearch.xpack.esql.parser.ExpressionBuilder.MAX_EXPRESSION_DEPTH;
import static org.elasticsearch.xpack.esql.parser.LogicalPlanBuilder.MAX_QUERY_DEPTH;
import static org.elasticsearch.xpack.esql.plan.physical.AbstractPhysicalPlanSerializationTests.randomEstimatedRowSize;
import static org.elasticsearch.xpack.esql.planner.mapper.MapperUtils.hasScoreAttribute;
import static org.hamcrest.Matchers.allOf;
import static org.hamcrest.Matchers.closeTo;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.containsInRelativeOrder;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.hasItems;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.isA;
import static org.hamcrest.Matchers.matchesRegex;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.Matchers.startsWith;

//@TestLogging(value = "org.elasticsearch.xpack.esql:TRACE", reason = "debug")
public class PhysicalPlanOptimizerTests extends ESTestCase {

    private static final String PARAM_FORMATTING = "%1$s";

    /**
     * Estimated size of a keyword field in bytes.
     */
    private static final int KEYWORD_EST = EstimatesRowSize.estimateSize(DataType.KEYWORD);

    private Mapper mapper;
    private TestDataSource testData;
    private TestDataSource testDataLimitedRaw;
    private int allFieldRowSize;    // TODO: Move this into testDataSource so tests that load other indexes can also assert on this
    private TestDataSource airports;
    private TestDataSource airportsNoDocValues; // Test when spatial field is indexed but has no doc values
    private TestDataSource airportsNotIndexed;  // Test when spatial field has doc values but is not indexed
    private TestDataSource airportsNotIndexedNorDocValues;  // Test when spatial field is neither indexed nor has doc-values
    private TestDataSource airportsWeb;         // Cartesian point field tests
    private TestDataSource airportsCityBoundaries;  // geo_shape field tests
    private TestDataSource airportsCityBoundariesNoPointDocValues; // Disable doc-values on geo_point fields, but not geo_shape fields
    private TestDataSource airportsCityBoundariesNoShapeDocValues; // Disable doc-values on geo_shape fields, but not geo_point fields
    private TestDataSource airportsCityBoundariesNoDocValues; // Dsiable doc-values on both geo_point and geo_shape fields
    private TestDataSource cartesianMultipolygons; // cartesian_shape field tests
    private TestDataSource cartesianMultipolygonsNoDocValues; // cartesian_shape field tests but has no doc values
    private TestDataSource countriesBbox;       // geo_shape field tests
    private TestDataSource countriesBboxWeb;    // cartesian_shape field tests
    private TestDataSource metricsData; // k8s metrics index with time-series fields
    private TestDataSource testAllMapping; // k8s metrics index with time-series fields

    private final Configuration config;
    /** Supplies the transport version to analyze at for this run — {@code current} or a fresh historical one. */
    private final Supplier<TransportVersion> minimumVersion;
    private PlannerSettings plannerSettings;

    private record TestDataSource(Map<String, EsField> mapping, EsIndex index, Analyzer analyzer, SearchStats stats) {
        TransportVersion minimumVersion() {
            return analyzer.context().minimumVersion();
        }

        /**
         * A logical optimizer configured for the same minimum transport version as the analyzer.
         */
        LogicalPlanOptimizer logicalOptimizer() {
            return new LogicalPlanOptimizer(logicalOptimizerContext(EsqlTestUtils.TEST_CFG, FoldContext.small(), minimumVersion()));
        }

        /**
         * A physical optimizer configured for the same minimum transport version as the analyzer.
         */
        PhysicalPlanOptimizer physicalOptimizer() {
            return new PhysicalPlanOptimizer(new PhysicalOptimizerContext(analyzer.context().configuration(), minimumVersion()));
        }
    }

    @ParametersFactory(argumentFormatting = PARAM_FORMATTING)
    public static List<Object[]> params() {
        List<Object[]> params = new ArrayList<>();
        for (Tuple<String, Map<String, Object>> setting : settings()) {
            var settings = Settings.builder().loadFromMap(setting.v2()).build();
            for (VersionMode mode : minimumVersionModes()) {
                params.add(new Object[] { setting.v1() + " " + mode.name(), configuration(new QueryPragmas(settings)), mode.version() });
            }
        }
        return params;
    }

    private record VersionMode(String name, Supplier<TransportVersion> version) {}

    /**
     * The two runs of each test. {@code current} pins {@link TransportVersion#current()} so a version-gated plan change is
     * exercised in its own PR; {@code historical} keeps the pre-existing per-build random version.
     */
    private static List<VersionMode> minimumVersionModes() {
        return List.of(
            new VersionMode("current", TransportVersion::current),
            new VersionMode("historical", EsqlTestUtils::randomMinimumVersion)
        );
    }

    private static List<Tuple<String, Map<String, Object>>> settings() {
        return List.of(new Tuple<>("default", Map.of()));
    }

    public PhysicalPlanOptimizerTests(String name, Configuration config, Supplier<TransportVersion> minimumVersion) {
        this.config = config;
        this.minimumVersion = minimumVersion;
    }

    @Before
    public void init() {
        mapper = new Mapper();
        // Most tests used data from the test index, so we load it here, and use it in the plan() function.
        this.testData = makeTestDataSource("test", "mapping-basic.json");
        this.testDataLimitedRaw = makeTestDataSource("test", "mapping-basic-limited-raw.json");
        allFieldRowSize = testData.mapping.values()
            .stream()
            .mapToInt(
                f -> (EstimatesRowSize.estimateSize(f.getDataType().widenSmallNumeric()) + f.getProperties()
                    .values()
                    .stream()
                    // check one more level since the mapping contains TEXT fields with KEYWORD multi-fields
                    .mapToInt(x -> EstimatesRowSize.estimateSize(x.getDataType().widenSmallNumeric()))
                    .sum())
            )
            .sum();

        // Some tests use data from the airports and countries indexes, so we load that here, and use it in the plan(q, airports) function.
        this.airports = makeTestDataSource("airports", "mapping-airports.json");
        this.airportsNoDocValues = makeTestDataSource(
            "airports-no-doc-values",
            "mapping-airports_no_doc_values.json",
            new TestConfigurableSearchStats().exclude(Config.DOC_VALUES, "location").exclude(Config.DOC_VALUES, "city_location")
        );
        this.airportsNotIndexed = makeTestDataSource(
            "airports-not-indexed",
            "mapping-airports_not_indexed.json",
            new TestConfigurableSearchStats().exclude(Config.INDEXED, "location")
        );
        this.airportsNotIndexedNorDocValues = makeTestDataSource(
            "airports-not-indexed-nor-doc-values",
            "mapping-airports_not_indexed_nor_doc_values.json",
            new TestConfigurableSearchStats().exclude(Config.INDEXED, "location").exclude(Config.DOC_VALUES, "location")
        );
        this.airportsWeb = makeTestDataSource("airports_web", "mapping-airports_web.json");
        this.airportsCityBoundaries = makeTestDataSource("airports_city_boundaries", "mapping-airport_city_boundaries.json");
        this.airportsCityBoundariesNoPointDocValues = makeTestDataSource(
            "airports_city_boundaries",
            "mapping-airport_city_boundaries.json",
            new TestConfigurableSearchStats().exclude(Config.DOC_VALUES, "location", "city_location")
        );
        this.airportsCityBoundariesNoShapeDocValues = makeTestDataSource(
            "airports_city_boundaries",
            "mapping-airport_city_boundaries.json",
            new TestConfigurableSearchStats().exclude(Config.DOC_VALUES, "city_boundary")
        );
        this.airportsCityBoundariesNoDocValues = makeTestDataSource(
            "airports_city_boundaries",
            "mapping-airport_city_boundaries.json",
            new TestConfigurableSearchStats().exclude(Config.DOC_VALUES, "city_boundary", "location", "city_location")
        );
        this.cartesianMultipolygons = makeTestDataSource("cartesian_multipolygons", "mapping-cartesian_multipolygons.json");
        this.cartesianMultipolygonsNoDocValues = makeTestDataSource(
            "cartesian_multipolygons_no_doc_values",
            "mapping-cartesian_multipolygons_no_doc_values.json",
            new TestConfigurableSearchStats().exclude(Config.DOC_VALUES, "shape")
        );
        this.countriesBbox = makeTestDataSource("countriesBbox", "mapping-countries_bbox.json");
        this.countriesBboxWeb = makeTestDataSource("countriesBboxWeb", "mapping-countries_bbox_web.json");
        this.metricsData = makeTestDataSource("k8s", "k8s-mappings.json");
        this.plannerSettings = PlannerSettings.DEFAULTS;
        this.testAllMapping = makeTestDataSource("test_all", "mapping-all-types.json");
    }

    TestDataSource makeTestDataSource(
        String indexName,
        String mappingFileName,
        Map<String, IndexResolution> lookupResolution,
        SearchStats stats
    ) {
        Map<String, EsField> mapping = loadMapping(mappingFileName);
        EsIndex index = EsIndexGenerator.esIndex(indexName, mapping, Map.of(indexName, IndexMode.STANDARD));
        TestAnalyzer builder = analyzer().configuration(config).addIndex(index);
        builder.minimumTransportVersion(minimumVersion.get());
        setupEnrichPolicies(builder);
        for (IndexResolution lookupIndex : lookupResolution.values()) {
            builder.addIndex(lookupIndex);
            builder.addLookupIndex(lookupIndex);
        }
        builder.addNoFieldsIndex();
        Analyzer analyzer = builder.buildAnalyzer();
        return new TestDataSource(mapping, index, analyzer, stats);
    }

    TestDataSource makeTestDataSource(String indexName, String mappingFileName, SearchStats stats) {
        return makeTestDataSource(indexName, mappingFileName, defaultLookupResolution(), stats);
    }

    TestDataSource makeTestDataSource(String indexName, String mappingFileName) {
        return makeTestDataSource(indexName, mappingFileName, TEST_SEARCH_STATS);
    }

    private TestDataSource testDataWithConfig(Configuration cfg) {
        TestAnalyzer builder = analyzer().configuration(cfg).addIndex(testData.index());
        builder.minimumTransportVersion(minimumVersion.get());
        setupEnrichPolicies(builder);
        builder.addNoFieldsIndex();
        return new TestDataSource(testData.mapping(), testData.index(), builder.buildAnalyzer(), testData.stats());
    }

    private static void setupEnrichPolicies(TestAnalyzer builder) {
        builder.addEnrichPolicy(
            Enrich.Mode.ANY,
            "foo",
            new ResolvedEnrichPolicy(
                "fld",
                EnrichPolicy.MATCH_TYPE,
                List.of("a", "b"),
                Map.of("", "idx"),
                Map.ofEntries(
                    Map.entry("a", new EsField("a", DataType.INTEGER, Map.of(), true, EsField.TimeSeriesFieldType.NONE)),
                    Map.entry("b", new EsField("b", DataType.LONG, Map.of(), true, EsField.TimeSeriesFieldType.NONE))
                )
            )
        );
        builder.addEnrichPolicy(
            Enrich.Mode.ANY,
            "city_boundaries",
            new ResolvedEnrichPolicy(
                "city_boundary",
                EnrichPolicy.GEO_MATCH_TYPE,
                List.of("city", "airport", "region", "city_boundary"),
                Map.of("", "airport_city_boundaries"),
                Map.ofEntries(
                    Map.entry("city", new EsField("city", DataType.KEYWORD, Map.of(), true, EsField.TimeSeriesFieldType.NONE)),
                    Map.entry("airport", new EsField("airport", DataType.TEXT, Map.of(), false, EsField.TimeSeriesFieldType.NONE)),
                    Map.entry("region", new EsField("region", DataType.TEXT, Map.of(), false, EsField.TimeSeriesFieldType.NONE)),
                    Map.entry(
                        "city_boundary",
                        new EsField("city_boundary", DataType.GEO_SHAPE, Map.of(), false, EsField.TimeSeriesFieldType.NONE)
                    )
                )
            )
        );
        builder.addEnrichPolicy(
            Enrich.Mode.ANY,
            "departments",
            new ResolvedEnrichPolicy(
                "employee_id",
                EnrichPolicy.MATCH_TYPE,
                List.of("department", "description"),
                Map.of("", ".enrich-departments-1", "cluster_1", ".enrich-departments-2"),
                Map.of(
                    "department",
                    new EsField("department", DataType.KEYWORD, Map.of(), true, EsField.TimeSeriesFieldType.NONE),
                    "description",
                    new EsField("description", DataType.TEXT, Map.of(), true, EsField.TimeSeriesFieldType.NONE)
                )
            )
        );
        builder.addEnrichPolicy(
            Enrich.Mode.COORDINATOR,
            "departments",
            new ResolvedEnrichPolicy(
                "employee_id",
                EnrichPolicy.MATCH_TYPE,
                List.of("department"),
                Map.of("", ".enrich-departments-3"),
                Map.of("department", new EsField("department", DataType.KEYWORD, Map.of(), true, EsField.TimeSeriesFieldType.NONE))
            )
        );
        builder.addEnrichPolicy(
            Enrich.Mode.REMOTE,
            "departments",
            new ResolvedEnrichPolicy(
                "employee_id",
                EnrichPolicy.MATCH_TYPE,
                List.of("department"),
                Map.of("cluster_1", ".enrich-departments-2"),
                Map.of("department", new EsField("department", DataType.KEYWORD, Map.of(), true, EsField.TimeSeriesFieldType.NONE))
            )
        );
        builder.addEnrichPolicy(
            Enrich.Mode.ANY,
            "supervisors",
            new ResolvedEnrichPolicy(
                "department",
                EnrichPolicy.MATCH_TYPE,
                List.of("supervisor"),
                Map.of("", ".enrich-supervisors-a", "cluster_1", ".enrich-supervisors-b"),
                Map.of("supervisor", new EsField("supervisor", DataType.KEYWORD, Map.of(), true, EsField.TimeSeriesFieldType.NONE))
            )
        );
        builder.addEnrichPolicy(
            Enrich.Mode.COORDINATOR,
            "supervisors",
            new ResolvedEnrichPolicy(
                "department",
                EnrichPolicy.MATCH_TYPE,
                List.of("supervisor"),
                Map.of("", ".enrich-supervisors-c"),
                Map.of("supervisor", new EsField("supervisor", DataType.KEYWORD, Map.of(), true, EsField.TimeSeriesFieldType.NONE))
            )
        );
        builder.addEnrichPolicy(
            Enrich.Mode.REMOTE,
            "supervisors",
            new ResolvedEnrichPolicy(
                "department",
                EnrichPolicy.MATCH_TYPE,
                List.of("supervisor"),
                Map.of("cluster_1", ".enrich-supervisors-b"),
                Map.of("supervisor", new EsField("supervisor", DataType.KEYWORD, Map.of(), true, EsField.TimeSeriesFieldType.NONE))
            )
        );
    }

    public void testSingleFieldExtractor() {
        // using a function (round()) here and following tests to prevent the optimizer from pushing the
        // filter down to the source and thus change the shape of the expected physical tree.
        var plan = physicalPlan("""
            from test
            | where round(emp_no) > 10
            """);

        var optimized = optimizedPlan(plan);
        var topLimit = as(optimized, LimitExec.class);
        var exchange = asRemoteExchange(topLimit.child());
        var project = as(exchange.child(), ProjectExec.class);
        var restExtract = as(project.child(), FieldExtractExec.class);
        var limit = as(restExtract.child(), LimitExec.class);
        var filter = as(limit.child(), FilterExec.class);
        var extract = as(filter.child(), FieldExtractExec.class);

        assertEquals(
            Sets.difference(allFields(testData.mapping), Set.of("emp_no")),
            Sets.newHashSet(names(restExtract.attributesToExtract()))
        );
        assertEquals(Set.of("emp_no"), Sets.newHashSet(names(extract.attributesToExtract())));

        var query = as(extract.child(), EsQueryExec.class);
        assertThat(query.estimatedRowSize(), equalTo(Integer.BYTES + allFieldRowSize));
    }

    private Set<String> allFields(Map<String, EsField> mapping) {
        Set<String> result = new HashSet<>();
        for (Map.Entry<String, EsField> entry : mapping.entrySet()) {
            String key = entry.getKey();
            result.add(key);
            for (Map.Entry<String, EsField> sub : entry.getValue().getProperties().entrySet()) {
                result.add(key + "." + sub.getKey());
            }
        }
        return result;
    }

    public void testExactlyOneExtractorPerFieldWithPruning() {
        var plan = physicalPlan("""
            from test
            | where round(emp_no) > 10
            | eval c = emp_no
            """);

        var optimized = optimizedPlan(plan);
        var eval = as(optimized, EvalExec.class);
        var topLimit = as(eval.child(), LimitExec.class);
        var exchange = asRemoteExchange(topLimit.child());
        var project = as(exchange.child(), ProjectExec.class);
        var restExtract = as(project.child(), FieldExtractExec.class);
        var limit = as(restExtract.child(), LimitExec.class);
        var filter = as(limit.child(), FilterExec.class);
        var extract = as(filter.child(), FieldExtractExec.class);

        assertEquals(
            Sets.difference(allFields(testData.mapping), Set.of("emp_no")),
            Sets.newHashSet(names(restExtract.attributesToExtract()))
        );
        assertThat(names(extract.attributesToExtract()), contains("emp_no"));

        var query = source(extract.child());
        // An int for doc id and one for c
        assertThat(query.estimatedRowSize(), equalTo(allFieldRowSize + Integer.BYTES * 2));
    }

    /**
     * Expects
     * LimitExec[1000[INTEGER]]
     * \_AggregateExec[[],[SUM(salary{f}#882) AS x],FINAL,null]
     *   \_ExchangeExec[[sum{r}#887, seen{r}#888],true]
     *     \_FragmentExec[filter=null, estimatedRowSize=0, fragment=[
     * Aggregate[[],[SUM(salary{f}#882) AS x]]
     * \_Filter[ROUND(emp_no{f}#877) > 10[INTEGER]]
     *   \_EsRelation[test][_meta_field{f}#883, emp_no{f}#877, first_name{f}#87..]]]
     */
    public void testDoubleExtractorPerFieldEvenWithAliasNoPruningDueToImplicitProjection() {
        var plan = physicalPlan("""
            from test
            | where round(emp_no) > 10
            | eval c = salary
            | stats x = sum(c)
            """);

        var optimized = optimizedPlan(plan);
        var limit = as(optimized, LimitExec.class);
        var aggregate = as(limit.child(), AggregateExec.class);
        assertThat(aggregate.estimatedRowSize(), equalTo(Long.BYTES));

        var exchange = asRemoteExchange(aggregate.child());
        aggregate = as(exchange.child(), AggregateExec.class);
        assertThat(aggregate.estimatedRowSize(), equalTo(Long.BYTES));

        var extract = as(aggregate.child(), FieldExtractExec.class);
        assertThat(names(extract.attributesToExtract()), contains("salary"));

        var filter = as(extract.child(), FilterExec.class);
        extract = as(filter.child(), FieldExtractExec.class);
        assertThat(names(extract.attributesToExtract()), contains("emp_no"));

        var query = source(extract.child());
        assertThat(query.estimatedRowSize(), equalTo(Integer.BYTES * 3 /* for doc id, emp_no and salary*/));
    }

    public void testTripleExtractorPerField() {
        var plan = physicalPlan("""
            from test
            | where round(emp_no) > 10
            | eval c = first_name
            | stats x = sum(salary)
            """);

        var optimized = optimizedPlan(plan);
        var limit = as(optimized, LimitExec.class);
        var aggregate = as(limit.child(), AggregateExec.class);
        var exchange = asRemoteExchange(aggregate.child());
        aggregate = as(exchange.child(), AggregateExec.class);

        var extract = as(aggregate.child(), FieldExtractExec.class);
        assertThat(names(extract.attributesToExtract()), contains("salary"));

        var filter = as(extract.child(), FilterExec.class);
        extract = as(filter.child(), FieldExtractExec.class);
        assertThat(names(extract.attributesToExtract()), contains("emp_no"));

        var query = source(extract.child());
        // for doc ids, emp_no, salary
        int estimatedSize = Integer.BYTES * 3;
        assertThat(query.estimatedRowSize(), equalTo(estimatedSize));
    }

    /** Expects
     * LimitExec[1000[INTEGER],2284]
     * \_ExchangeExec[[_meta_field{f}#11, emp_no{f}#5, first_name{f}#6, gender{f}#7, hire_date{f}#12, job{f}#13, job.raw{f}#14, lang
     * uages{f}#8, last_name{f}#9, long_noidx{f}#15, salary{f}#10, s{r}#4],false]
     *   \_ProjectExec[[_meta_field{f}#11, emp_no{f}#5, first_name{f}#6, gender{f}#7, hire_date{f}#12, job{f}#13, job.raw{f}#14, lang
     * uages{f}#8, last_name{f}#9, long_noidx{f}#15, salary{f}#10, s{r}#4]]
     *     \_FieldExtractExec[_meta_field{f}#11, emp_no{f}#5, gender{f}#7, hire_d..]
     *       \_EvalExec[[SCORE(MATCH(first_name{f}#6,foo[KEYWORD])) AS s#4]]
     *         \_FieldExtractExec[first_name{f}#6]
     *           \_EsQueryExec[test], indexMode[standard], [_doc{f}#28], limit[1000], sort[] estimatedRowSize[2288] queryBuilderAndTags
     *              [[QueryBuilderAndTags{queryBuilder=[null], tags=[]}]]
    */
    public void testEvalWithScoreImplicitLimit() {
        var plan = physicalPlan("""
            FROM test
            | EVAL s = SCORE(MATCH(first_name, "foo"))
            """);

        var optimized = optimizedPlan(plan);
        var limit = as(optimized, LimitExec.class);
        assertThat(limit.limit(), is(l(1000)));
        var exchange = asRemoteExchange(limit.child());
        var project = as(exchange.child(), ProjectExec.class);
        var fieldExtract = as(project.child(), FieldExtractExec.class);
        var eval = as(fieldExtract.child(), EvalExec.class);
        assertThat(eval.fields(), hasSize(1));
        assertThat(eval.fields().get(0).child(), isA(Score.class));
        var extract = as(eval.child(), FieldExtractExec.class);
        var query = source(extract.child());
        assertThat(query.limit(), is(l(1000)));
    }

    /**
     * LimitExec[42[INTEGER],2284]
     * \_ExchangeExec[[_meta_field{f}#11, emp_no{f}#5, first_name{f}#6, gender{f}#7, hire_date{f}#12, job{f}#13, job.raw{f}#14, lang
     * uages{f}#8, last_name{f}#9, long_noidx{f}#15, salary{f}#10, s{r}#4],false]
     *   \_ProjectExec[[_meta_field{f}#11, emp_no{f}#5, first_name{f}#6, gender{f}#7, hire_date{f}#12, job{f}#13, job.raw{f}#14, lang
     * uages{f}#8, last_name{f}#9, long_noidx{f}#15, salary{f}#10, s{r}#4]]
     *     \_FieldExtractExec[_meta_field{f}#11, emp_no{f}#5, gender{f}#7, hire_d..]
     *       \_EvalExec[[SCORE(MATCH(first_name{f}#6,foo[KEYWORD])) AS s#4]]
     *         \_FieldExtractExec[first_name{f}#6]
     *           \_EsQueryExec[test], indexMode[standard], [_doc{f}#28], limit[42], sort[] estimatedRowSize[2288] queryBuilderAndTags
     *              [[QueryBuilderAndTags{queryBuilder=[null], tags=[]}]]
     */
    public void testEvalWithScoreExplicitLimit() {
        var plan = physicalPlan("""
            FROM test
            | EVAL s = SCORE(MATCH(first_name, "foo"))
            | LIMIT 42
            """);

        var optimized = optimizedPlan(plan);
        var limit = as(optimized, LimitExec.class);
        assertThat(limit.limit(), is(l(42)));
        var exchange = asRemoteExchange(limit.child());
        var project = as(exchange.child(), ProjectExec.class);
        var fieldExtract = as(project.child(), FieldExtractExec.class);
        var eval = as(fieldExtract.child(), EvalExec.class);
        assertThat(eval.fields(), hasSize(1));
        assertThat(eval.fields().get(0).child(), isA(Score.class));
        var extract = as(eval.child(), FieldExtractExec.class);
        var query = source(extract.child());
        assertThat(query.limit(), is(l(42)));
    }

    /**
     * Asserts that {@code EVAL TOP_SNIPPETS(...)} is placed on the coordinator side of the
     * coordinator/data-node split (i.e. <em>above</em> the remote {@link ExchangeExec}).
     *
     * Unlike {@link Score} in {@link #testEvalWithScoreImplicitLimit()}, which is pushed down
     * into the data-node fragment (it needs per-shard Lucene scoring), {@code TOP_SNIPPETS}
     * has no rule to push it past the exchange and is therefore evaluated on the coordinator
     * after field values have been streamed up from the shards. Any analyzer resolution that
     * depends on per-index mappings must happen either (a) pre-planning via the coordinator's
     * {@code AnalysisRegistry} or (b) by a future rule that pushes {@code TOP_SNIPPETS} into
     * the fragment; this test guards against accidental silent changes to that placement.
     *
     * Expected shape:
     * EvalExec[[TOP_SNIPPETS(gender{f}#..,foo[KEYWORD]) AS s#..]]
     * \_LimitExec[1000[INTEGER], ...]
     *   \_ExchangeExec[...,false]
     *     \_ProjectExec[...]
     *       \_FieldExtractExec[...]
     *         \_EsQueryExec[test], ...
     */
    public void testEvalWithTopSnippetsRunsOnCoordinator() {
        var plan = physicalPlan("""
            FROM test
            | EVAL s = TOP_SNIPPETS(gender, "foo")
            """);

        var optimized = optimizedPlan(plan);
        var eval = as(optimized, EvalExec.class);
        assertThat(eval.fields(), hasSize(1));
        assertThat(eval.fields().get(0).child(), isA(TopSnippets.class));
        var limit = as(eval.child(), LimitExec.class);
        assertThat(limit.limit(), is(l(1000)));
        var exchange = asRemoteExchange(limit.child());
        var project = as(exchange.child(), ProjectExec.class);
        var fieldExtract = as(project.child(), FieldExtractExec.class);
        var query = source(fieldExtract.child());
        assertThat(query.limit(), is(l(1000)));
    }

    /**
     * Sibling of {@link #testEvalWithTopSnippetsRunsOnCoordinator()} for the filter path.
     * Unlike the EVAL case, {@code WHERE mv_count(TOP_SNIPPETS(...)) > 0} is pushed
     * <em>below</em> the remote {@link ExchangeExec} into the data-node fragment: the
     * filter predicate references only {@code gender}, so the optimizer treats it like any
     * other scalar filter and evaluates it on the data node. This means the runtime site
     * that must resolve {@code TOP_SNIPPETS}' analyzer is
     * {@code LocalExecutionPlanner.planFilter} on the <em>data node</em>, whose
     * {@code physicalOperationProviders} carries the node-level {@code AnalysisRegistry}
     * wired in {@code ComputeService} from {@code searchService.getIndicesService().getAnalysis()}.
     * This test guards the placement so any future change that moves {@code TOP_SNIPPETS}
     * through a different planner path is flagged.
     */
    public void testWhereWithTopSnippetsPushedToDataNode() {
        var plan = physicalPlan("""
            FROM test
            | WHERE mv_count(TOP_SNIPPETS(gender, "foo")) > 0
            """);

        var optimized = optimizedPlan(plan);
        var topLimit = as(optimized, LimitExec.class);
        assertThat(topLimit.limit(), is(l(1000)));
        var exchange = asRemoteExchange(topLimit.child());
        var project = as(exchange.child(), ProjectExec.class);
        var fieldExtractOuter = as(project.child(), FieldExtractExec.class);
        var innerLimit = as(fieldExtractOuter.child(), LimitExec.class);
        assertThat(innerLimit.limit(), is(l(1000)));
        var filter = as(innerLimit.child(), FilterExec.class);
        assertThat(filter.condition().anyMatch(TopSnippets.class::isInstance), is(true));
        var fieldExtractInner = as(filter.child(), FieldExtractExec.class);
        var query = source(fieldExtractInner.child());
        assertNull(query.limit());
    }

    /**
     * Expects
     * ProjectExec[[last_name{f}#13]]
     * \_TopNExec[[Order[emp_no{f}#9,ASC,LAST]],2[INTEGER],54]
     *   \_LimitExec[42[INTEGER],54]
     *     \_ExchangeExec[[emp_no{f}#9, last_name{f}#13],false]
     *       \_ProjectExec[[emp_no{f}#9, last_name{f}#13]]
     *         \_FieldExtractExec[emp_no{f}#9, last_name{f}#13]
     *           \_LimitExec[42[INTEGER],78]
     *             \_FilterExec[s{r}#4 > 0.5[DOUBLE]]
     *               \_EvalExec[[SCORE(MATCH(first_name{f}#10,foo[KEYWORD])) AS s#4]]
     *                 \_FieldExtractExec[first_name{f}#10]
     *                   \_EsQueryExec[test], indexMode[standard], [_doc{f}#32], limit[], sort[] estimatedRowSize[116] queryBuilderAndTags
     *                      [[QueryBuilderAndTags{queryBuilder=[{
     *   "exists" : {
     *     "field" : "last_name",
     *     "boost" : 0.0
     *   }
     * }], tags=[]}]]
     **/
    public void testEvalWithScoreAndFilterOnEval() {
        var plan = physicalPlan("""
            FROM test
            | EVAL s = SCORE(MATCH(first_name, "foo"))
            | WHERE s > 0.5 AND last_name IS NOT NULL
            | LIMIT 42
            | SORT emp_no
            | KEEP last_name
            | LIMIT 2
            """);

        var optimized = optimizedPlan(plan);
        var project = as(optimized, ProjectExec.class);
        assertThat(names(project.projections()), contains("last_name"));
        var topN = as(project.child(), TopNExec.class);
        assertThat(topN.limit(), is(l(2)));
        var limit = as(topN.child(), LimitExec.class);
        assertThat(limit.limit(), is(l(42)));
        var exchange = asRemoteExchange(limit.child());
        var project2 = as(exchange.child(), ProjectExec.class);
        var fieldExtract = as(project2.child(), FieldExtractExec.class);
        var dataNodeLimit = as(fieldExtract.child(), LimitExec.class);
        assertThat(dataNodeLimit.limit(), is(l(42)));
        var filter = as(dataNodeLimit.child(), FilterExec.class);
        var filterCondition = as(filter.condition(), GreaterThan.class);
        assertThat(filterCondition.toString(), equalTo("s > 0.5"));
        var eval = as(filter.child(), EvalExec.class);
        assertThat(eval.fields(), hasSize(1));
        assertThat(eval.fields().get(0).child(), isA(Score.class));
        var extract = as(eval.child(), FieldExtractExec.class);
        var query = source(extract.child());
        assertNull(query.limit());
        assertThat(query.query(), is(esqlExistsQuery("last_name")));
    }

    /**
     * Expects
     *ProjectExec[[s{r}#4]]
     * \_TopNExec[[Order[emp_no{f}#8,ASC,LAST]],2[INTEGER],12]
     *   \_LimitExec[42[INTEGER],12]
     *     \_ExchangeExec[[emp_no{f}#8, s{r}#4],false]
     *       \_ProjectExec[[emp_no{f}#8, s{r}#4]]
     *         \_FieldExtractExec[emp_no{f}#8]
     *           \_EvalExec[[SCORE(MATCH(first_name{f}#9,foo[KEYWORD])) AS s#4]]
     *             \_FieldExtractExec[first_name{f}#9]
     *               \_EsQueryExec[test], indexMode[standard], [_doc{f}#31], limit[42], sort[] estimatedRowSize[66] queryBuilderAndTags
     *                  [[QueryBuilderAndTags{queryBuilder=[{
     *   "exists" : {
     *     "field" : "last_name",
     *     "boost" : 0.0
     *   }
     * }], tags=[]}]]
     **/
    public void testEvalWithScoreAndGenericFilter() {
        var plan = physicalPlan("""
            FROM test
            | EVAL s = SCORE(MATCH(first_name, "foo"))
            | WHERE last_name IS NOT NULL
            | LIMIT 42
            | SORT emp_no
            | KEEP s
            | LIMIT 2
            """);

        // this should drop the eval as it is not needed for the filter nor the final projection
        var optimized = optimizedPlan(plan);
        var project = as(optimized, ProjectExec.class);
        assertThat(names(project.projections()), contains("s"));
        var topN = as(project.child(), TopNExec.class);
        assertThat(topN.limit(), is(l(2)));
        var limit = as(topN.child(), LimitExec.class);
        assertThat(limit.limit(), is(l(42)));
        var exchange = asRemoteExchange(limit.child());
        var project2 = as(exchange.child(), ProjectExec.class);
        var fieldExtract = as(project2.child(), FieldExtractExec.class);
        var eval = as(fieldExtract.child(), EvalExec.class);
        assertThat(eval.fields(), hasSize(1));
        assertThat(eval.fields().get(0).child(), isA(Score.class));
        var extract = as(eval.child(), FieldExtractExec.class);
        var query = source(extract.child());
        assertThat(query.limit(), is(l(42)));
        assertThat(query.query(), is(esqlExistsQuery("last_name")));
    }

    /**
     * Expects
     * TopNExec[[Order[last_name{f}#12,ASC,LAST]],2[INTEGER],2284]
     * \_TopNExec[[Order[s{r}#4,ASC,LAST]],42[INTEGER],2284]
     *   \_ExchangeExec[[_meta_field{f}#14, emp_no{f}#8, first_name{f}#9, gender{f}#10, hire_date{f}#15, job{f}#16, job.raw{f}#17, lan
     * guages{f}#11, last_name{f}#12, long_noidx{f}#18, salary{f}#13, s{r}#4],false]
     *     \_ProjectExec[[_meta_field{f}#14, emp_no{f}#8, first_name{f}#9, gender{f}#10, hire_date{f}#15, job{f}#16, job.raw{f}#17, lan
     * guages{f}#11, last_name{f}#12, long_noidx{f}#18, salary{f}#13, s{r}#4]]
     *       \_FieldExtractExec[_meta_field{f}#14, emp_no{f}#8, gender{f}#10, hire_..]
     *         \_TopNExec[[Order[s{r}#4,ASC,LAST]],42[INTEGER],2304]
     *           \_EvalExec[[SCORE(MATCH(first_name{f}#9,foo[KEYWORD])) AS s#4]]
     *             \_FieldExtractExec[first_name{f}#9]
     *               \_EsQueryExec[test], indexMode[standard], [_doc{f}#31], limit[], sort[] estimatedRowSize[62] queryBuilderAndTags
     *               [[QueryBuilderAndTags{queryBuilder=[{
     *   "exists" : {
     *     "field" : "last_name",
     *     "boost" : 0.0
     *   }
     * }], tags=[]}]]
     */
    public void testEvalWithScoreForTopN() {
        var plan = physicalPlan("""
            FROM test
            | EVAL s = SCORE(MATCH(first_name, "foo"))
            | WHERE last_name IS NOT NULL
            | SORT s
            | LIMIT 42
            | SORT last_name
            | LIMIT 2
            """);
        var optimized = optimizedPlan(plan);
        var topN = as(optimized, TopNExec.class);
        assertThat(topN.limit(), is(l(2)));
        var topN2 = as(topN.child(), TopNExec.class);
        assertThat(topN2.limit(), is(l(42)));
        var exchange = asRemoteExchange(topN2.child());
        var project = as(exchange.child(), ProjectExec.class);
        var fieldExtract = as(project.child(), FieldExtractExec.class);
        var dataNodeTopN = as(fieldExtract.child(), TopNExec.class);
        assertThat(dataNodeTopN.limit(), is(l(42)));
        var eval = as(dataNodeTopN.child(), EvalExec.class);
        assertThat(eval.fields(), hasSize(1));
        assertThat(eval.fields().getFirst().child(), isA(Score.class));
        var extract = as(eval.child(), FieldExtractExec.class);
        var query = source(extract.child());
        assertNull(query.limit());
        assertThat(query.query(), is(esqlExistsQuery("last_name")));
    }

    /**
     *LimitExec[10000[INTEGER],8]
     * \_AggregateExec[[],[SUM(salary{f}#13460,true[BOOLEAN]) AS x#13454],SINGLE,[$$x$sum{r}#13466, $$x$seen{r}#13467],8]
     *     \_FilterExec[ROUND(emp_no{f}#13455) > 10[INTEGER]]
     *       \_TopNExec[[Order[last_name{f}#13459,ASC,LAST]],10[INTEGER],58]
     *         \_ExchangeExec[[emp_no{f}#13455, last_name{f}#13459, salary{f}#13460],false]
     *           \_ProjectExec[[emp_no{f}#13455, last_name{f}#13459, salary{f}#13460]]              -- project away _doc
     *             \_FieldExtractExec[emp_no{f}#13455, last_name{f}#13459, salary{f}#1346..] &lt;[],[]&gt; -- local field extraction
     *               \_EsQueryExec[test], indexMode[standard], query[][_doc{f}#13482], limit[10],
     *               sort[[FieldSort[field=last_name{f}#13459, direction=ASC, nulls=LAST]]] estimatedRowSize[74]
     */
    public void testExtractorForField() {
        var plan = physicalPlan("""
            from test
            | sort last_name
            | limit 10
            | where round(emp_no) > 10
            | eval c = first_name
            | stats x = sum(salary)
            """);

        var optimized = optimizedPlan(plan);
        var limit = as(optimized, LimitExec.class);
        var agg = as(limit.child(), AggregateExec.class);
        assertThat(agg.estimatedRowSize(), equalTo(Long.BYTES));

        var filter = as(agg.child(), FilterExec.class);
        var topN = as(filter.child(), TopNExec.class);

        var exchange = asRemoteExchange(topN.child());
        var project = as(exchange.child(), ProjectExec.class);
        var extract = as(project.child(), FieldExtractExec.class);
        assertThat(names(extract.attributesToExtract()), contains("emp_no", "last_name", "salary"));
        var source = source(extract.child());
        assertThat(source.limit(), is(topN.limit()));
        assertThat(source.sorts(), is(fieldSorts(topN.order())));

        assertThat(source.limit(), is(l(10)));
        assertThat(source.sorts().size(), is(1));
        EsQueryExec.Sort order = source.sorts().get(0);
        assertThat(order.direction(), is(Order.OrderDirection.ASC));
        assertThat(name(order.field()), is("last_name"));
        // last name is keyword, salary, emp_no, doc id, segment, forwards and backwards doc id maps are all ints
        int estimatedSize = KEYWORD_EST + Integer.BYTES * 6;
        assertThat(source.estimatedRowSize(), equalTo(estimatedSize));
    }

    /**
     * Expected
     * EvalExec[[emp_no{f}#7 + 1[INTEGER] AS e, emp_no{f}#7 + 1[INTEGER] AS emp_no]]
     * \_LimitExec[10000[INTEGER]]
     *   \_ExchangeExec[[],false]
     *     \_ProjectExec[[_meta_field{f}#13, emp_no{f}#7, first_name{f}#8, gender{f}#9, job{f}#14, job.raw{f}#15, languages{f}#10, last
     * _name{f}#11, salary{f}#12]]
     *       \_FieldExtractExec[_meta_field{f}#13, emp_no{f}#7, first_name{f}#8, ge..]
     *         \_EsQueryExec[test], query[][_doc{f}#16], limit[10000], sort[] estimatedRowSize[324]
     */
    public void testExtractorMultiEvalWithDifferentNames() {
        var plan = physicalPlan("""
            from test
            | eval e = emp_no + 1
            | eval emp_no = emp_no + 1
            """);

        var optimized = optimizedPlan(plan);

        var eval = as(optimized, EvalExec.class);
        var topLimit = as(eval.child(), LimitExec.class);
        var exchange = asRemoteExchange(topLimit.child());
        var project = as(exchange.child(), ProjectExec.class);
        var extract = as(project.child(), FieldExtractExec.class);
        assertThat(
            names(extract.attributesToExtract()),
            containsInAnyOrder(
                "_meta_field",
                "emp_no",
                "first_name",
                "gender",
                "hire_date",
                "job",
                "job.raw",
                "languages",
                "last_name",
                "long_noidx",
                "salary"
            )
        );
    }

    /**
     * Expected
     * EvalExec[[emp_no{f}#7 + 1[INTEGER] AS emp_no, emp_no{r}#3 + 1[INTEGER] AS emp_no]]
     * \_LimitExec[10000[INTEGER]]
     *   \_ExchangeExec[[],false]
     *     \_ProjectExec[[_meta_field{f}#13, emp_no{f}#7, first_name{f}#8, gender{f}#9, job{f}#14, job.raw{f}#15, languages{f}#10, last
     * _name{f}#11, salary{f}#12]]
     *       \_FieldExtractExec[_meta_field{f}#13, emp_no{f}#7, first_name{f}#8, ge..]
     *         \_EsQueryExec[test], query[][_doc{f}#16], limit[10000], sort[] estimatedRowSize[324]
     */
    public void testExtractorMultiEvalWithSameName() {
        var plan = physicalPlan("""
            from test
            | eval emp_no = emp_no + 1
            | eval emp_no = emp_no + 1
            """);

        var optimized = optimizedPlan(plan);

        var eval = as(optimized, EvalExec.class);
        var topLimit = as(eval.child(), LimitExec.class);
        var exchange = asRemoteExchange(topLimit.child());
        var project = as(exchange.child(), ProjectExec.class);
        var extract = as(project.child(), FieldExtractExec.class);
        assertThat(
            names(extract.attributesToExtract()),
            containsInAnyOrder(
                "_meta_field",
                "emp_no",
                "first_name",
                "gender",
                "hire_date",
                "job",
                "job.raw",
                "languages",
                "last_name",
                "long_noidx",
                "salary"
            )
        );
    }

    public void testExtractorsOverridingFields() {
        var plan = physicalPlan("""
            from test
            | stats emp_no = sum(emp_no)
            """);

        var optimized = optimizedPlan(plan);
        var limit = as(optimized, LimitExec.class);
        var node = as(limit.child(), AggregateExec.class);
        var exchange = asRemoteExchange(node.child());
        var aggregate = as(exchange.child(), AggregateExec.class);

        var extract = as(aggregate.child(), FieldExtractExec.class);
        assertThat(names(extract.attributesToExtract()), contains("emp_no"));
    }

    /**
     * LimitExec[1000[INTEGER],58]
     * \_AggregateExec[[first_name{f}#3520],[SUM(salary{f}#3524,true[BOOLEAN]) AS x#3518, first_name{f}#3520],FINAL,[first_name{f}#3520,
     *  $$x$sum{r}#3530, $$x$seen{r}#3531],58]
     *   \_ExchangeExec[[first_name{f}#3520, $$x$sum{r}#3530, $$x$seen{r}#3531],true]
     *     \_AggregateExec[[first_name{f}#3520],[SUM(salary{f}#3524,true[BOOLEAN]) AS x#3518, first_name{f}#3520],INITIAL,[first_name{f}#352
     * 0, $$x$sum{r}#3546, $$x$seen{r}#3547],58]
     *       \_FieldExtractExec[first_name{f}#3520, salary{f}#3524]
     *         \_EsQueryExec[test], indexMode[standard], query[][_doc{f}#3548], limit[], sort[] estimatedRowSize[58]
     */
    public void testDoExtractGroupingFields() {
        var plan = physicalPlan("""
            from test
            | stats x = sum(salary) by first_name
            """);

        var optimized = optimizedPlan(plan);
        var limit = as(optimized, LimitExec.class);
        var aggregate = as(limit.child(), AggregateExec.class);
        assertThat(aggregate.estimatedRowSize(), equalTo(Long.BYTES + KEYWORD_EST));
        assertThat(aggregate.groupings(), hasSize(1));

        var exchange = asRemoteExchange(aggregate.child());
        aggregate = as(exchange.child(), AggregateExec.class);
        assertThat(aggregate.estimatedRowSize(), equalTo(Long.BYTES + KEYWORD_EST));
        assertThat(aggregate.groupings(), hasSize(1));

        var extract = as(aggregate.child(), FieldExtractExec.class);
        assertThat(names(extract.attributesToExtract()), equalTo(List.of("first_name", "salary")));

        var source = source(extract.child());
        // doc id and salary are ints. salary isn't extracted.
        // TODO salary kind of is extracted. At least sometimes it is. should it count?
        assertThat(source.estimatedRowSize(), equalTo(Integer.BYTES * 2 + 50));
    }

    public void testExtractGroupingFieldsIfAggd() {
        var plan = physicalPlan("""
            from test
            | stats x = count(first_name) by first_name
            """);

        var optimized = optimizedPlan(plan);
        var limit = as(optimized, LimitExec.class);
        var aggregate = as(limit.child(), AggregateExec.class);
        assertThat(aggregate.groupings(), hasSize(1));
        assertThat(aggregate.estimatedRowSize(), equalTo(Long.BYTES + KEYWORD_EST));

        var exchange = asRemoteExchange(aggregate.child());
        aggregate = as(exchange.child(), AggregateExec.class);
        assertThat(aggregate.groupings(), hasSize(1));
        assertThat(aggregate.estimatedRowSize(), equalTo(Long.BYTES + KEYWORD_EST));

        var extract = as(aggregate.child(), FieldExtractExec.class);
        assertThat(names(extract.attributesToExtract()), equalTo(List.of("first_name")));

        var source = source(extract.child());
        assertThat(source.estimatedRowSize(), equalTo(Integer.BYTES + KEYWORD_EST));
    }

    public void testExtractGroupingFieldsIfAggdWithEval() {
        var plan = physicalPlan("""
            from test
            | eval g = first_name
            | stats x = count(first_name) by first_name
            """);

        var optimized = optimizedPlan(plan);
        var limit = as(optimized, LimitExec.class);
        var aggregate = as(limit.child(), AggregateExec.class);
        assertThat(aggregate.groupings(), hasSize(1));
        assertThat(aggregate.estimatedRowSize(), equalTo(Long.BYTES + KEYWORD_EST));

        var exchange = asRemoteExchange(aggregate.child());
        aggregate = as(exchange.child(), AggregateExec.class);
        assertThat(aggregate.groupings(), hasSize(1));
        assertThat(aggregate.estimatedRowSize(), equalTo(Long.BYTES + KEYWORD_EST));

        var extract = as(aggregate.child(), FieldExtractExec.class);
        assertThat(names(extract.attributesToExtract()), equalTo(List.of("first_name")));

        var source = source(extract.child());
        assertThat(source.estimatedRowSize(), equalTo(Integer.BYTES + KEYWORD_EST));
    }

    /**
     * Expects
     * EvalExec[[agg_emp{r}#4 + 7[INTEGER] AS x]]
     * \_LimitExec[1000[INTEGER]]
     *   \_AggregateExec[[],[SUM(emp_no{f}#8) AS agg_emp],FINAL,16]
     *     \_ExchangeExec[[sum{r}#18, seen{r}#19],true]
     *       \_AggregateExec[[],[SUM(emp_no{f}#8) AS agg_emp],PARTIAL,8]
     *         \_FieldExtractExec[emp_no{f}#8]
     *           \_EsQueryExec[test], query[{"exists":{"field":"emp_no","boost":1.0}}][_doc{f}#34], limit[], sort[] estimatedRowSize[8]
     */
    public void testQueryWithAggregation() {
        var plan = physicalPlan("""
            from test
            | stats sum(emp_no)
            """);

        var optimized = optimizedPlan(plan);
        var limit = as(optimized, LimitExec.class);
        var node = as(limit.child(), AggregateExec.class);
        var exchange = asRemoteExchange(node.child());
        var aggregate = as(exchange.child(), AggregateExec.class);
        assertThat(aggregate.estimatedRowSize(), equalTo(Long.BYTES));

        var extract = as(aggregate.child(), FieldExtractExec.class);
        assertThat(names(extract.attributesToExtract()), contains("emp_no"));
        assertThat(aggregate.estimatedRowSize(), equalTo(Long.BYTES));

        var query = source(extract.child());
        assertThat(query.estimatedRowSize(), equalTo(Integer.BYTES * 2 /* for doc id, emp_no*/));
        assertThat(query.query(), is(esqlExistsQuery("emp_no")));
    }

    /**
     * Expects
     * EvalExec[[agg_emp{r}#4 + 7[INTEGER] AS x]]
     * \_LimitExec[1000[INTEGER]]
     *   \_AggregateExec[[],[SUM(emp_no{f}#8) AS agg_emp],FINAL,16]
     *     \_ExchangeExec[[sum{r}#18, seen{r}#19],true]
     *       \_AggregateExec[[],[SUM(emp_no{f}#8) AS agg_emp],PARTIAL,8]
     *         \_FieldExtractExec[emp_no{f}#8]
     *           \_EsQueryExec[test], query[{"exists":{"field":"emp_no","boost":1.0}}][_doc{f}#34], limit[], sort[] estimatedRowSize[8]
     */
    public void testQueryWithAggAfterEval() {
        var plan = physicalPlan("""
            from test
            | stats agg_emp = sum(emp_no)
            | eval x = agg_emp + 7
            """);

        var optimized = optimizedPlan(plan);
        var eval = as(optimized, EvalExec.class);
        var topLimit = as(eval.child(), LimitExec.class);
        var agg = as(topLimit.child(), AggregateExec.class);
        // sum and x are longs
        assertThat(agg.estimatedRowSize(), equalTo(Long.BYTES * 2));
        var exchange = asRemoteExchange(agg.child());
        var aggregate = as(exchange.child(), AggregateExec.class);
        // sum is long, x isn't calculated until the agg above
        assertThat(aggregate.estimatedRowSize(), equalTo(Long.BYTES));
        var extract = as(aggregate.child(), FieldExtractExec.class);
        assertThat(names(extract.attributesToExtract()), contains("emp_no"));

        var query = source(extract.child());
        assertThat(query.estimatedRowSize(), equalTo(Integer.BYTES * 2 /* for doc id, emp_no*/));
        assertThat(query.query(), is(esqlExistsQuery("emp_no")));
    }

    public void testQueryForStatWithMultiAgg() {
        var plan = physicalPlan("""
            from test
            | stats agg_1 = sum(emp_no), agg_2 = min(salary)
            """);

        var stats = statsWithIndexedFields("emp_no", "salary");
        var optimized = optimizedPlan(plan, stats);
        var topLimit = as(optimized, LimitExec.class);
        var agg = as(topLimit.child(), AggregateExec.class);
        var exchange = asRemoteExchange(agg.child());
        var aggregate = as(exchange.child(), AggregateExec.class);
        // sum is long, x isn't calculated until the agg above
        var extract = as(aggregate.child(), FieldExtractExec.class);
        assertThat(names(extract.attributesToExtract()), contains("emp_no", "salary"));

        var query = source(extract.child());
        assertThat(query.estimatedRowSize(), equalTo(Integer.BYTES * 3 /* for doc id, emp_no, salary*/));
        assertThat(query.query(), is(boolQuery().should(esqlExistsQuery("emp_no")).should(esqlExistsQuery("salary"))));
    }

    private static QueryBuilder esqlExistsQuery(String field) {
        return new ExistsQuery(Source.EMPTY, field).toQueryBuilder();
    }

    /**
     * This used to not allow pushing the sort down to the source, but now it does, since the eval is not used for the sort
     * <code>
     * TopNExec[[Order[emp_no{f}#6,ASC,LAST]],1[INTEGER],0]
     * \_ExchangeExec[[_meta_field{f}#12, emp_no{f}#6, first_name{f}#7, gender{f}#8, job{f}#13, job.raw{f}#14, ..],false]
     *   \_ProjectExec[[_meta_field{f}#12, emp_no{f}#6, first_name{f}#7, gender{f}#8, job{f}#13, job.raw{f}#14, ..]]
     *     \_FieldExtractExec[_meta_field{f}#12, emp_no{f}#6, first_name{f}#7, ge..][]
     *       \_EvalExec[[null[INTEGER] AS nullsum]]
     *         \_EsQueryExec[test], indexMode[standard], query[][_doc{f}#27], limit[1], sort[[
     *           FieldSort[field=emp_no{f}#6, direction=ASC, nulls=LAST]
     *         ]] estimatedRowSize[340]
     * </code>
     */
    public void testQueryWithNull() {
        var plan = physicalPlan("""
            from test
            | eval nullsum = emp_no + null
            | sort emp_no
            | limit 1
            """);

        var optimized = optimizedPlan(plan);
        var topN = as(optimized, TopNExec.class);
        // all fields + nullsum are loaded in the final TopN
        assertThat(topN.estimatedRowSize(), equalTo(allFieldRowSize + Integer.BYTES));

        var exchange = asRemoteExchange(topN.child());
        var project = as(exchange.child(), ProjectExec.class);
        var extract = as(project.child(), FieldExtractExec.class);
        var eval = as(extract.child(), EvalExec.class);
        var source = source(eval.child());
        // All fields loaded
        assertThat(source.estimatedRowSize(), equalTo(allFieldRowSize + 3 * Integer.BYTES + 2 * Integer.BYTES));
    }

    public void testPushAndInequalitiesFilter() {
        var plan = physicalPlan("""
            from test
            | where emp_no + 1 > 0
            | where salary < 10
            """);

        var optimized = optimizedPlan(plan);
        var topLimit = as(optimized, LimitExec.class);
        var exchange = asRemoteExchange(topLimit.child());
        var project = as(exchange.child(), ProjectExec.class);
        var fieldExtract = as(project.child(), FieldExtractExec.class);
        var source = source(fieldExtract.child());
        assertThat(source.estimatedRowSize(), equalTo(allFieldRowSize + Integer.BYTES));

        var bq = as(source.query(), BoolQueryBuilder.class);
        assertThat(bq.must(), hasSize(2));
        var first = as(sv(bq.must().get(0), "emp_no"), RangeQueryBuilder.class);
        assertThat(first.fieldName().toString(), equalTo("emp_no"));
        assertThat(first.from(), equalTo(-1));
        assertThat(first.includeLower(), equalTo(false));
        assertThat(first.to(), nullValue());
        var second = as(sv(bq.must().get(1), "salary"), RangeQueryBuilder.class);
        assertThat(second.fieldName().toString(), equalTo("salary"));
        assertThat(second.from(), nullValue());
        assertThat(second.to(), equalTo(10));
        assertThat(second.includeUpper(), equalTo(false));
    }

    public void testOnlyPushTranslatableConditionsInFilter() {
        var plan = physicalPlan("""
            from test
            | where round(emp_no) + 1 > 0
            | where salary < 10
            """);

        var optimized = optimizedPlan(plan);
        var topLimit = as(optimized, LimitExec.class);
        var exchange = asRemoteExchange(topLimit.child());
        var project = as(exchange.child(), ProjectExec.class);
        var extractRest = as(project.child(), FieldExtractExec.class);
        var limit = as(extractRest.child(), LimitExec.class);
        var filter = as(limit.child(), FilterExec.class);
        var extract = as(filter.child(), FieldExtractExec.class);
        var source = source(extract.child());
        assertThat(source.estimatedRowSize(), equalTo(allFieldRowSize + Integer.BYTES));

        var gt = as(filter.condition(), GreaterThan.class);
        as(gt.left(), Round.class);

        var rq = as(sv(source.query(), "salary"), RangeQueryBuilder.class);
        assertThat(rq.fieldName(), equalTo("salary"));
        assertThat(rq.to(), equalTo(10));
        assertThat(rq.includeLower(), equalTo(false));
        assertThat(rq.from(), nullValue());
    }

    public void testNoPushDownNonFoldableInComparisonFilter() {
        var plan = physicalPlan("""
            from test
            | where emp_no > salary
            """);

        var optimized = optimizedPlan(plan);
        var topLimit = as(optimized, LimitExec.class);
        var exchange = asRemoteExchange(topLimit.child());
        var project = as(exchange.child(), ProjectExec.class);
        var extractRest = as(project.child(), FieldExtractExec.class);
        var limit = as(extractRest.child(), LimitExec.class);
        var filter = as(limit.child(), FilterExec.class);
        var extract = as(filter.child(), FieldExtractExec.class);
        var source = source(extract.child());
        assertThat(source.estimatedRowSize(), equalTo(allFieldRowSize + Integer.BYTES));

        assertThat(names(filter.condition().collect(FieldAttribute.class::isInstance)), contains("emp_no", "salary"));
        assertThat(names(extract.attributesToExtract()), contains("emp_no", "salary"));
        assertNull(source.query());
    }

    public void testNoPushDownNonFieldAttributeInComparisonFilter() {
        var plan = physicalPlan("""
            from test
            | where round(emp_no) > 0
            """);

        var optimized = optimizedPlan(plan);
        var topLimit = as(optimized, LimitExec.class);
        var exchange = asRemoteExchange(topLimit.child());
        var project = as(exchange.child(), ProjectExec.class);
        var extractRest = as(project.child(), FieldExtractExec.class);
        var limit = as(extractRest.child(), LimitExec.class);
        var filter = as(limit.child(), FilterExec.class);
        var extract = as(filter.child(), FieldExtractExec.class);
        var source = source(extract.child());
        assertThat(source.estimatedRowSize(), equalTo(allFieldRowSize + Integer.BYTES));

        var gt = as(filter.condition(), GreaterThan.class);
        as(gt.left(), Round.class);
        assertNull(source.query());
    }

    public void testPushBinaryLogicFilters() {
        var plan = physicalPlan("""
            from test
            | where emp_no + 1 > 0 or salary < 10
            """);

        var optimized = optimizedPlan(plan);
        var topLimit = as(optimized, LimitExec.class);
        var exchange = asRemoteExchange(topLimit.child());
        var project = as(exchange.child(), ProjectExec.class);
        var fieldExtract = as(project.child(), FieldExtractExec.class);
        var source = source(fieldExtract.child());
        assertThat(source.estimatedRowSize(), equalTo(allFieldRowSize + Integer.BYTES));

        BoolQueryBuilder bq = as(source.query(), BoolQueryBuilder.class);
        assertThat(bq.should(), hasSize(2));
        var rq = as(sv(bq.should().get(0), "emp_no"), RangeQueryBuilder.class);
        assertThat(rq.fieldName(), equalTo("emp_no"));
        assertThat(rq.from(), equalTo(-1));
        assertThat(rq.includeLower(), equalTo(false));
        assertThat(rq.to(), nullValue());
        rq = as(sv(bq.should().get(1), "salary"), RangeQueryBuilder.class);
        assertThat(rq.fieldName(), equalTo("salary"));
        assertThat(rq.from(), nullValue());
        assertThat(rq.to(), equalTo(10));
        assertThat(rq.includeUpper(), equalTo(false));
    }

    public void testPushMultipleBinaryLogicFilters() {
        var plan = physicalPlan("""
            from test
            | where emp_no + 1 > 0 or salary < 10
            | where salary <= 10000 or salary >= 50000
            """);

        var optimized = optimizedPlan(plan);
        var topLimit = as(optimized, LimitExec.class);
        var exchange = asRemoteExchange(topLimit.child());
        var project = as(exchange.child(), ProjectExec.class);
        var fieldExtract = as(project.child(), FieldExtractExec.class);
        var source = source(fieldExtract.child());
        assertThat(source.estimatedRowSize(), equalTo(allFieldRowSize + Integer.BYTES));

        var top = as(source.query(), BoolQueryBuilder.class);
        assertThat(top.must(), hasSize(2));

        var first = as(top.must().get(0), BoolQueryBuilder.class);
        var rq = as(sv(first.should().get(0), "emp_no"), RangeQueryBuilder.class);
        assertThat(rq.fieldName(), equalTo("emp_no"));
        assertThat(rq.from(), equalTo(-1));
        assertThat(rq.includeLower(), equalTo(false));
        assertThat(rq.to(), nullValue());
        rq = as(sv(first.should().get(1), "salary"), RangeQueryBuilder.class);
        assertThat(rq.fieldName(), equalTo("salary"));
        assertThat(rq.from(), nullValue());
        assertThat(rq.to(), equalTo(10));
        assertThat(rq.includeUpper(), equalTo(false));

        var second = as(top.must().get(1), BoolQueryBuilder.class);
        rq = as(sv(second.should().get(0), "salary"), RangeQueryBuilder.class);
        assertThat(rq.fieldName(), equalTo("salary"));
        assertThat(rq.from(), nullValue());
        assertThat(rq.to(), equalTo(10000));
        assertThat(rq.includeUpper(), equalTo(true));
        rq = as(sv(second.should().get(1), "salary"), RangeQueryBuilder.class);
        assertThat(rq.fieldName(), equalTo("salary"));
        assertThat(rq.from(), equalTo(50000));
        assertThat(rq.includeLower(), equalTo(true));
        assertThat(rq.to(), nullValue());
    }

    /**
     * Expects
     *
     * LimitExec[1000[INTEGER]]
     * \_ExchangeExec[[_meta_field{f}#11, emp_no{f}#5, first_name{f}#6, gender{f}#7,
     *    hire_date{f}#12, job{f}#13, job.raw{f}#14, languages{f}#8, last_name{f}#9,
     *    long_noidx{f}#15, salary{f}#10],false]
     *   \_ProjectExec[[_meta_field{f}#11, emp_no{f}#5, first_name{f}#6, gender{f}#7,
     *      hire_date{f}#12, job{f}#13, job.raw{f}#14, languages{f}#8, last_name{f}#9,
     *      long_noidx{f}#15, salary{f}#10]]
     *     \_FieldExtractExec[_meta_field{f}#11, emp_no{f}#5, first_name{f}#6, ge..]
     *       \_EsQueryExec[test], indexMode[standard], query[
     *         {"bool":{"must":[
     *           {"bool":{"should":[
     *             {"esql_single_value":{"field":"first_name","next":
     *               {"wildcard":{"first_name":{"wildcard":"\\*Firs*","boost":1.0}}}
     *               "source":"starts_with(first_name, \"*Firs\")@2:9"}},
     *             {"esql_single_value":{"field":"first_name","next":
     *               {"wildcard":{"first_name":{"wildcard":"*irst\\*","boost":1.0}}},
     *               "source":"ends_with(first_name, \"irst*\")@2:45"}}],"boost":1.0}},
     *             {"esql_single_value":{"field":"last_name","next":
     *               {"wildcard":{"last_name":{"wildcard":"*ast","boost":1.0}}},
     *               "source":"ends_with(last_name, \"ast\")@3:9"}}
     *           ],"boost":1.0}}
     *       ][_doc{f}#27], limit[1000], sort[] estimatedRowSize[332]
     */
    public void testPushMultipleFunctions() {
        var plan = physicalPlan("""
            from test
            | where starts_with(first_name, "*Firs") or ends_with(first_name, "irst*")
            | where ends_with(last_name, "ast")
            """);

        var optimized = optimizedPlan(plan);
        var topLimit = as(optimized, LimitExec.class);
        var exchange = asRemoteExchange(topLimit.child());
        var project = as(exchange.child(), ProjectExec.class);
        var fieldExtract = as(project.child(), FieldExtractExec.class);
        var source = source(fieldExtract.child());
        assertThat(source.estimatedRowSize(), equalTo(allFieldRowSize + Integer.BYTES));

        var andBool = as(source.query(), BoolQueryBuilder.class);
        assertThat(andBool.must(), hasSize(2));
        assertThat(andBool.should(), hasSize(0));

        var orBool = as(andBool.must().get(0), BoolQueryBuilder.class);
        assertThat(orBool.should(), hasSize(2));
        assertThat(orBool.must(), hasSize(0));

        var orStartsWith = as(sv(orBool.should().get(0), "first_name"), WildcardQueryBuilder.class);
        assertThat(orStartsWith.fieldName(), equalTo("first_name"));
        assertThat(orStartsWith.caseInsensitive(), equalTo(false));
        assertThat(orStartsWith.value(), equalTo("\\*Firs*"));

        var orEndsWith = as(sv(orBool.should().get(1), "first_name"), WildcardQueryBuilder.class);
        assertThat(orEndsWith.fieldName(), equalTo("first_name"));
        assertThat(orEndsWith.caseInsensitive(), equalTo(false));
        assertThat(orEndsWith.value(), equalTo("*irst\\*"));

        var andEndsWith = as(sv(andBool.must().get(1), "last_name"), WildcardQueryBuilder.class);
        assertThat(andEndsWith.fieldName(), equalTo("last_name"));
        assertThat(andEndsWith.caseInsensitive(), equalTo(false));
        assertThat(andEndsWith.value(), equalTo("*ast"));
    }

    public void testLimit() {
        var optimized = optimizedPlan(physicalPlan("""
            from test
            | limit 10
            """));

        var topLimit = as(optimized, LimitExec.class);
        var exchange = asRemoteExchange(topLimit.child());
        var project = as(exchange.child(), ProjectExec.class);
        var fieldExtract = as(project.child(), FieldExtractExec.class);
        var source = source(fieldExtract.child());
        assertThat(source.estimatedRowSize(), equalTo(allFieldRowSize + Integer.BYTES));
        assertThat(source.limit().fold(FoldContext.small()), is(10));
    }

    /**
     * TopNExec[[Order[nullsum{r}#3,ASC,LAST]],1[INTEGER]]
     * \_ExchangeExec[]
     *   \_ProjectExec[[_meta_field{f}#11, emp_no{f}#5, first_name{f}#6, !gender, languages{f}#8, last_name{f}#9, salary{f}#10, nulls
     * um{r}#3]]
     *     \_FieldExtractExec[_meta_field{f}#11, emp_no{f}#5, first_name{f}#6, !g..]
     *       \_TopNExec[[Order[nullsum{r}#3,ASC,LAST]],1[INTEGER]]
     *         \_EvalExec[[null[INTEGER] AS nullsum]]
     *           \_EsQueryExec[test], query[][_doc{f}#12], limit[], sort[]
     */
    public void testExtractorForEvalWithoutProject() throws Exception {
        var optimized = optimizedPlan(physicalPlan("""
            from test
            | eval nullsum = emp_no + null
            | sort nullsum
            | limit 1
            """));
        // nullsum = emp_no + null folds to null → constant sort dropped; PushLimitToSource pushes limit=1
        // into EsQueryExec (Lucene stops at one doc) instead of a TopN heap.
        var eval = as(optimized, EvalExec.class);
        var limit = as(eval.child(), LimitExec.class);
        var exchange = asRemoteExchange(limit.child());
        var project = as(exchange.child(), ProjectExec.class);
        var extract = as(project.child(), FieldExtractExec.class);
        var source = source(extract.child());
        assertThat(source.limit().fold(FoldContext.small()), is(1));
        assertThat(source.estimatedRowSize(), equalTo(allFieldRowSize + Integer.BYTES * 2));
    }

    public void testProjectAfterTopN() throws Exception {
        var optimized = optimizedPlan(physicalPlan("""
            from test
            | sort emp_no
            | keep first_name
            | limit 2
            """));
        var topProject = as(optimized, ProjectExec.class);
        assertEquals(1, topProject.projections().size());
        assertEquals("first_name", topProject.projections().get(0).name());
        var topN = as(topProject.child(), TopNExec.class);
        var exchange = asRemoteExchange(topN.child());
        var project = as(exchange.child(), ProjectExec.class);
        List<String> projectionNames = project.projections().stream().map(NamedExpression::name).collect(Collectors.toList());
        assertTrue(projectionNames.containsAll(List.of("first_name", "emp_no")));
        var extract = as(project.child(), FieldExtractExec.class);
        var source = source(extract.child());
        assertThat(source.limit(), is(topN.limit()));
        assertThat(source.sorts(), is(fieldSorts(topN.order())));
        // an int for doc id, an int for segment id, two ints for doc id map, and int for emp_no.
        assertThat(source.estimatedRowSize(), equalTo(Integer.BYTES * 5 + KEYWORD_EST));
    }

    /**
     * Expected
     *
     * EvalExec[[emp_no{f}#248 * 10[INTEGER] AS emp_no_10]]
     * \_LimitExec[10[INTEGER]]
     *   \_ExchangeExec[]
     *     \_ProjectExec[[_meta_field{f}#247, emp_no{f}#248, first_name{f}#249, languages{f}#250, last_name{f}#251, salary{f}#252]]
     *       \_FieldExtractExec[_meta_field{f}#247, emp_no{f}#248, first_name{f}#24..]
     *         \_EsQueryExec[test], query[][_doc{f}#253], limit[10], sort[]
     */
    public void testPushLimitToSource() {
        var optimized = optimizedPlan(physicalPlan("""
            from test
            | eval emp_no_10 = emp_no * 10
            | limit 10
            """));

        var eval = as(optimized, EvalExec.class);
        var topLimit = as(eval.child(), LimitExec.class);
        var exchange = asRemoteExchange(topLimit.child());
        var project = as(exchange.child(), ProjectExec.class);
        var extract = as(project.child(), FieldExtractExec.class);
        var leaves = extract.collectLeaves();
        assertEquals(1, leaves.size());
        var source = as(leaves.get(0), EsQueryExec.class);
        assertThat(source.limit().fold(FoldContext.small()), is(10));
        // extra ints for doc id and emp_no_10
        assertThat(source.estimatedRowSize(), equalTo(allFieldRowSize + Integer.BYTES * 2));
    }

    /**
     * {@code
     * LimitExec[1000[INTEGER]]
     * \_LimitByExec[10[INTEGER],[emp_no{f}#]]
     *   \_ExchangeExec[[_meta_field{f}#, emp_no{f}#, first_name{f}#, ..],false]
     *     \_ProjectExec[[_meta_field{f}#, emp_no{f}#, first_name{f}#, ..]]
     *       \_FieldExtractExec[_meta_field{f}#, first_name{f}#, gender{f}#, ..]<[],[]>
     *         \_LimitByExec[10[INTEGER],[emp_no{f}#]]
     *           \_FieldExtractExec[emp_no{f}#]<[],[]>
     *             \_EsQueryExec[test], indexMode[standard], limit[], sort[]
     * }
     */
    public void testLimitByNotPushedToSource() {
        var optimized = optimizedPlan(physicalPlan("""
            from test
            | limit 10 by emp_no
            """));

        var leaves = optimized.collectLeaves();
        assertEquals(1, leaves.size());
        var source = as(leaves.get(0), EsQueryExec.class);
        assertThat(source.limit(), nullValue());
    }

    /**
     * {@code
     * LimitExec[1000[INTEGER]]
     * \_LimitByExec[5[INTEGER],[first_name{f}#, last_name{f}#]]
     *   \_ExchangeExec[[_meta_field{f}#, emp_no{f}#, first_name{f}#, ..],false]
     *     \_ProjectExec[[_meta_field{f}#, emp_no{f}#, first_name{f}#, ..]]
     *       \_FieldExtractExec[_meta_field{f}#, emp_no{f}#, gender{f}#, ..]<[],[]>
     *         \_LimitByExec[5[INTEGER],[first_name{f}#, last_name{f}#]]
     *           \_FieldExtractExec[first_name{f}#, last_name{f}#]<[],[]>
     *             \_EsQueryExec[test], indexMode[standard], limit[], sort[]
     * }
     */
    public void testLimitByMultipleKeys() {
        var optimized = optimizedPlan(physicalPlan("""
            from test
            | limit 5 by first_name, last_name
            """));

        var defaultLimit = as(optimized, LimitExec.class);

        var limitBy = as(defaultLimit.child(), LimitByExec.class);
        assertThat(limitBy.limitPerGroup().fold(FoldContext.small()), is(5));
        assertThat(limitBy.groupings(), hasSize(2));
        assertThat(names(limitBy.groupings()), contains("first_name", "last_name"));

        var exchange = asRemoteExchange(limitBy.child());

        var sources = exchange.collectLeaves().stream().filter(EsQueryExec.class::isInstance).toList();
        assertThat(sources, hasSize(1));
        assertThat(((EsQueryExec) sources.get(0)).limit(), is(nullValue()));
    }

    /**
     * {@code
     * ProjectExec[[avg_salary{r}#, first_name{f}#]]
     * \_EvalExec[[$$SUM$avg_salary$0{r$}# / $$COUNT$avg_salary$1{r$}# AS avg_salary#]]
     *   \_LimitExec[1000[INTEGER]]
     *     \_LimitByExec[5[INTEGER],[first_name{f}#]]
     *       \_AggregateExec[[first_name{f}#],[SUM(..) AS $$SUM$avg_salary$0#, COUNT(..) AS $$COUNT$avg_salary$1#, first_name{f}#],FINAL,..]
     *         \_ExchangeExec[[first_name{f}#, ..],true]
     *           \_AggregateExec[[first_name{f}#],[SUM(..) AS $$SUM$avg_salary$0#, COUNT(..) AS
     *                            $$COUNT$avg_salary$1#, first_name{f}#],INITIAL,..]
     *             \_FieldExtractExec[first_name{f}#, salary{f}#]<[],[]>
     *               \_EsQueryExec[test], indexMode[standard], limit[], sort[]
     * }
     */
    public void testLimitByAfterStats() {
        var optimized = optimizedPlan(physicalPlan("""
            from test
            | stats avg_salary = avg(salary) by first_name
            | limit 5 by first_name
            """));

        // AVG is decomposed into SUM/COUNT with a ProjectExec + EvalExec on top
        var project = as(optimized, ProjectExec.class);
        var eval = as(project.child(), EvalExec.class);

        var defaultLimit = as(eval.child(), LimitExec.class);

        var limitBy = as(defaultLimit.child(), LimitByExec.class);
        assertThat(limitBy.limitPerGroup().fold(FoldContext.small()), is(5));
        assertThat(limitBy.groupings(), hasSize(1));
        assertThat(names(limitBy.groupings()), contains("first_name"));

        var aggregate = as(limitBy.child(), AggregateExec.class);
        assertThat(aggregate.groupings(), hasSize(1));
    }

    /**
     * {@code
     * EvalExec[[salary{f}#12 + 1[INTEGER] AS x#5]]
     * \_LimitExec[1000[INTEGER],2276]
     *   \_LimitByExec[10[INTEGER],[first_name{f}#8],2276]
     *     \_ExchangeExec[[_meta_field{f}#13, emp_no{f}#7, first_name{f}#8, gender{f}#9, hire_date{f}#14, job{f}#15, job.raw{f}#16,
     *                    languages{f}#10, last_name{f}#11, long_noidx{f}#17, salary{f}#12],false]
     *       \_ProjectExec[[_meta_field{f}#13, emp_no{f}#7, first_name{f}#8, gender{f}#9, hire_date{f}#14, job{f}#15, job.raw{f}#16,
     *                     languages{f}#10, last_name{f}#11, long_noidx{f}#17, salary{f}#12]]
     *         \_FieldExtractExec[_meta_field{f}#13, emp_no{f}#7, gender{f}#9, hire_d..]<[],[]>
     *           \_LimitByExec[10[INTEGER],[first_name{f}#8],70]
     *             \_FieldExtractExec[first_name{f}#8]<[],[]>
     *               \_EsQueryExec[test], indexMode[standard], [_doc{f}#18], limit[], sort[] estimatedRowSize[2284]
     *                 queryBuilderAndTags [[QueryBuilderAndTags[query=null, tags=[]]]]
     * }
     */
    public void testLimitByAfterEval() {
        var optimized = optimizedPlan(physicalPlan("""
            from test
            | eval x = salary + 1
            | limit 10 by first_name
            """));

        // Eval is pushed above the limits by the logical optimizer
        var eval = as(optimized, EvalExec.class);

        var defaultLimit = as(eval.child(), LimitExec.class);

        var limitBy = as(defaultLimit.child(), LimitByExec.class);
        assertThat(limitBy.limitPerGroup().fold(FoldContext.small()), is(10));
        assertThat(limitBy.groupings(), hasSize(1));
        assertThat(names(limitBy.groupings()), contains("first_name"));

        var exchange = asRemoteExchange(limitBy.child());

        var sources = exchange.collectLeaves().stream().filter(EsQueryExec.class::isInstance).toList();
        assertThat(sources, hasSize(1));
        assertThat(((EsQueryExec) sources.get(0)).limit(), is(nullValue()));
    }

    /**
     * {@code
     * LimitExec[1000[INTEGER]]
     * \_LimitByExec[10[INTEGER],[emp_no{f}#]]
     *   \_ExchangeExec[[_meta_field{f}#, emp_no{f}#, first_name{f}#, ..],false]
     *     \_ProjectExec[[_meta_field{f}#, emp_no{f}#, first_name{f}#, ..]]
     *       \_FieldExtractExec[_meta_field{f}#, first_name{f}#, gender{f}#, ..]<[],[]>
     *         \_LimitByExec[10[INTEGER],[emp_no{f}#]]
     *           \_FieldExtractExec[emp_no{f}#]<[],[]>
     *             \_EsQueryExec[test], indexMode[standard], query[{"range":{"emp_no":{"gt":0,..}}}], limit[], sort[]
     * }
     */
    public void testLimitByWithFilter() {
        var optimized = optimizedPlan(physicalPlan("""
            from test
            | where emp_no > 0
            | limit 10 by emp_no
            """));

        var leaves = optimized.collectLeaves();
        assertEquals(1, leaves.size());
        var source = as(leaves.get(0), EsQueryExec.class);
        assertThat(source.limit(), nullValue());
        var rq = as(sv(source.query(), "emp_no"), RangeQueryBuilder.class);
        assertThat(rq.fieldName(), equalTo("emp_no"));
        assertThat(rq.from(), equalTo(0));
        assertThat(rq.includeLower(), equalTo(false));
        assertThat(rq.to(), nullValue());
    }

    /**
     * {@code
     * ProjectExec[[_meta_field{f}#, emp_no{f}#, first_name{f}#, ..]]
     * \_LimitExec[1000[INTEGER]]
     *   \_LimitByExec[10[INTEGER],[emp_no * 2{r}#]]
     *     \_ExchangeExec[[_meta_field{f}#, emp_no{f}#, first_name{f}#, .., emp_no * 2{r}#],false]
     *       \_ProjectExec[[_meta_field{f}#, emp_no{f}#, first_name{f}#, .., emp_no * 2{r}#]]
     *         \_FieldExtractExec[_meta_field{f}#, first_name{f}#, gender{f}#, ..]<[],[]>
     *           \_LimitByExec[10[INTEGER],[emp_no * 2{r}#]]
     *             \_EvalExec[[emp_no{f}# * 2[INTEGER] AS emp_no * 2#]]
     *               \_FieldExtractExec[emp_no{f}#]<[],[]>
     *                 \_EsQueryExec[test], indexMode[standard], query[{"range":{"emp_no":{"gt":0,..}}}], limit[], sort[]
     * }
     */
    public void testLimitByExpressionWithEval() {
        var optimized = optimizedPlan(physicalPlan("""
            from test
            | where emp_no > 0
            | limit 10 by emp_no * 2
            """));

        // ReplaceLimitByExpressionWithEval wraps the plan in a Project to hide the synthetic eval attribute
        var topProject = as(optimized, ProjectExec.class);

        var defaultLimit = as(topProject.child(), LimitExec.class);

        var limitBy = as(defaultLimit.child(), LimitByExec.class);
        assertThat(limitBy.limitPerGroup().fold(FoldContext.small()), is(10));
        assertThat(limitBy.groupings(), hasSize(1));
        var groupKey = as(limitBy.groupings().get(0), ReferenceAttribute.class);
        // TODO Check the groupKey is contained in the exchange
        var exchange = asRemoteExchange(limitBy.child());

        // An EvalExec for the "emp_no * 2" expression must be present inside the exchange
        assertThat(exchange.anyMatch(EvalExec.class::isInstance), is(true));

        var sources = exchange.collectLeaves().stream().filter(EsQueryExec.class::isInstance).toList();
        assertThat(sources, hasSize(1));
        var source = (EsQueryExec) sources.get(0);
        assertThat(source.limit(), is(nullValue()));
        var rq = as(sv(source.query(), "emp_no"), RangeQueryBuilder.class);
        assertThat(rq.fieldName(), equalTo("emp_no"));
    }

    /**
     * {@code
     * LimitExec[1000[INTEGER]]
     * \_LocalSourceExec[[_meta_field{f}#, emp_no{f}#, first_name{f}#, ..],EMPTY]
     * }
     */
    public void testLimitByZero() {
        var plan = optimizedPlan(physicalPlan("""
            FROM test
            | LIMIT 0 BY emp_no
            """));

        var limitExec = as(plan, LimitExec.class);
        assertThat(((Literal) limitExec.limit()).value(), equalTo(1000));
        as(limitExec.child(), LocalSourceExec.class);
    }

    /**
     * Expected
     * EvalExec[[emp_no{f}#5 * 10[INTEGER] AS emp_no_10]]
     * \_LimitExec[10[INTEGER]]
     *   \_ExchangeExec[]
     *     \_ProjectExec[[_meta_field{f}#11, emp_no{f}#5, first_name{f}#6, !gender, languages{f}#8, last_name{f}#9, salary{f}#10]]
     *       \_FieldExtractExec[_meta_field{f}#11, emp_no{f}#5, first_name{f}#6, !g..]
     *         \_EsQueryExec[test], query[{"range":{"emp_no":{"gt":0,"boost":1.0}}}][_doc{f}#12], limit[10], sort[]
     */
    public void testPushLimitAndFilterToSource() {
        var optimized = optimizedPlan(physicalPlan("""
            from test
            | eval emp_no_10 = emp_no * 10
            | where emp_no > 0
            | limit 10
            """));

        var eval = as(optimized, EvalExec.class);
        var topLimit = as(eval.child(), LimitExec.class);
        var exchange = asRemoteExchange(topLimit.child());
        var project = as(exchange.child(), ProjectExec.class);
        var extract = as(project.child(), FieldExtractExec.class);

        assertThat(
            names(extract.attributesToExtract()),
            contains(
                "_meta_field",
                "emp_no",
                "first_name",
                "gender",
                "hire_date",
                "job",
                "job.raw",
                "languages",
                "last_name",
                "long_noidx",
                "salary"
            )
        );

        var source = source(extract.child());
        assertThat(source.estimatedRowSize(), equalTo(allFieldRowSize + Integer.BYTES * 2));
        assertThat(source.limit().fold(FoldContext.small()), is(10));
        var rq = as(sv(source.query(), "emp_no"), RangeQueryBuilder.class);
        assertThat(rq.fieldName(), equalTo("emp_no"));
        assertThat(rq.from(), equalTo(0));
        assertThat(rq.includeLower(), equalTo(false));
        assertThat(rq.to(), nullValue());
    }

    /**
     * Expected
     * TopNExec[[Order[emp_no{f}#2,ASC,LAST]],1[INTEGER]]
     * \_LimitExec[1[INTEGER]]
     *   \_ExchangeExec[]
     *     \_ProjectExec[[_meta_field{f}#8, emp_no{f}#2, first_name{f}#3, !gender, languages{f}#5, last_name{f}#6, salary{f}#7]]
     *       \_FieldExtractExec[_meta_field{f}#8, emp_no{f}#2, first_name{f}#3, !ge..]
     *         \_EsQueryExec[test], query[][_doc{f}#9], limit[1], sort[]
     */
    public void testQueryWithLimitSort() throws Exception {
        var optimized = optimizedPlan(physicalPlan("""
            from test
            | limit 1
            | sort emp_no
            """));

        var topN = as(optimized, TopNExec.class);
        var limit = as(topN.child(), LimitExec.class);
        var exchange = asRemoteExchange(limit.child());
        var project = as(exchange.child(), ProjectExec.class);
        var extract = as(project.child(), FieldExtractExec.class);
        var source = source(extract.child());
        assertThat(source.estimatedRowSize(), equalTo(allFieldRowSize + Integer.BYTES));
    }

    /**
     * Expected
     * ProjectExec[[emp_no{f}#7, first_name{f}#8 AS x]]
     * \_TopNExec[[Order[emp_no{f}#7,ASC,LAST]],5[INTEGER],0]
     *   \_ExchangeExec[[],false]
     *     \_ProjectExec[[emp_no{f}#7, first_name{f}#8]]
     *       \_FieldExtractExec[emp_no{f}#7, first_name{f}#8]
     *         \_EsQueryExec[test], query[][_doc{f}#28], limit[5], sort[[FieldSort[field=emp_no{f}#7, direction=ASC, nulls=LAST]]]...
     */
    public void testLocalProjectIncludeLocalAlias() throws Exception {
        var optimized = optimizedPlan(physicalPlan("""
            from test
            | sort emp_no
            | eval x = first_name
            | keep emp_no, x
            | limit 5
            """));

        var project = as(optimized, ProjectExec.class);
        var topN = as(project.child(), TopNExec.class);
        var exchange = asRemoteExchange(topN.child());

        project = as(exchange.child(), ProjectExec.class);
        assertThat(names(project.projections()), contains("emp_no", "first_name"));
        var extract = as(project.child(), FieldExtractExec.class);
        var source = as(extract.child(), EsQueryExec.class);
    }

    /**
     * Expected
     * ProjectExec[[languages{f}#10, salary{f}#12, x{r}#6]]
     * \_EvalExec[[languages{f}#10 + 1[INTEGER] AS x]]
     *   \_TopNExec[[Order[salary{f}#12,ASC,LAST]],1[INTEGER]]
     *     \_ExchangeExec[]
     *       \_ProjectExec[[languages{f}#10, salary{f}#12]]
     *         \_FieldExtractExec[languages{f}#10]
     *           \_EsQueryExec[test], query[][_doc{f}#14], limit[1], sort[[salary]]
     */
    public void testDoNotAliasesDefinedAfterTheExchange() throws Exception {
        var optimized = optimizedPlan(physicalPlan("""
            from test
            | sort salary
            | limit 1
            | keep languages, salary
            | eval x = languages + 1
            """));

        var project = as(optimized, ProjectExec.class);
        var eval = as(project.child(), EvalExec.class);
        var topN = as(eval.child(), TopNExec.class);
        var exchange = asRemoteExchange(topN.child());

        project = as(exchange.child(), ProjectExec.class);
        assertThat(names(project.projections()), contains("languages", "salary"));
        var extract = as(project.child(), FieldExtractExec.class);
        assertThat(names(extract.attributesToExtract()), contains("languages", "salary"));
        var source = source(extract.child());
        assertThat(source.limit(), is(topN.limit()));
        assertThat(source.sorts(), is(fieldSorts(topN.order())));

        assertThat(source.limit(), is(l(1)));
        assertThat(source.sorts().size(), is(1));
        EsQueryExec.Sort order = source.sorts().get(0);
        assertThat(order.direction(), is(Order.OrderDirection.ASC));
        assertThat(name(order.field()), is("salary"));
        // ints for doc id, segment id, forwards and backwards mapping, languages, and salary
        assertThat(source.estimatedRowSize(), equalTo(Integer.BYTES * 6));
    }

    /**
     * Expected
     * TopNExec[[Order[emp_no{f}#3,ASC,LAST]],1[INTEGER]]
     * \_FilterExec[emp_no{f}#3 > 10[INTEGER]]
     *   \_LimitExec[1[INTEGER]]
     *     \_ExchangeExec[]
     *       \_ProjectExec[[_meta_field{f}#9, emp_no{f}#3, first_name{f}#4, !gender, languages{f}#6, last_name{f}#7, salary{f}#8]]
     *         \_FieldExtractExec[_meta_field{f}#9, emp_no{f}#3, first_name{f}#4, !ge..]
     *           \_EsQueryExec[test], query[][_doc{f}#10], limit[1], sort[]
     */
    public void testQueryWithLimitWhereSort() throws Exception {
        var optimized = optimizedPlan(physicalPlan("""
            from test
            | limit 1
            | where emp_no > 10
            | sort emp_no
            """));

        var topN = as(optimized, TopNExec.class);
        var filter = as(topN.child(), FilterExec.class);
        var limit = as(filter.child(), LimitExec.class);
        var exchange = asRemoteExchange(limit.child());
        var project = as(exchange.child(), ProjectExec.class);
        var extract = as(project.child(), FieldExtractExec.class);
        var source = source(extract.child());
        assertThat(source.limit(), is(topN.limit()));
        assertThat(source.limit(), is(l(1)));
        assertNull(source.sorts());
        assertThat(source.estimatedRowSize(), equalTo(allFieldRowSize + Integer.BYTES));
    }

    /**
     * Expected
     * TopNExec[[Order[x{r}#3,ASC,LAST]],3[INTEGER]]
     * \_EvalExec[[emp_no{f}#5 AS x]]
     *   \_LimitExec[3[INTEGER]]
     *     \_ExchangeExec[]
     *       \_ProjectExec[[_meta_field{f}#11, emp_no{f}#5, first_name{f}#6, !gender, languages{f}#8, last_name{f}#9, salary{f}#10]]
     *         \_FieldExtractExec[_meta_field{f}#11, emp_no{f}#5, first_name{f}#6, !g..]
     *           \_EsQueryExec[test], query[][_doc{f}#12], limit[3], sort[]
     */
    public void testQueryWithLimitWhereEvalSort() throws Exception {
        var optimized = optimizedPlan(physicalPlan("""
            from test
            | limit 3
            | eval x = emp_no
            | sort x
            """));

        var topN = as(optimized, TopNExec.class);
        var eval = as(topN.child(), EvalExec.class);
        var limit = as(eval.child(), LimitExec.class);
        var exchange = asRemoteExchange(limit.child());
        var project = as(exchange.child(), ProjectExec.class);
        var extract = as(project.child(), FieldExtractExec.class);
        var source = source(extract.child());
        // an int for doc id and one for x
        assertThat(source.estimatedRowSize(), equalTo(allFieldRowSize + Integer.BYTES * 2));
    }

    public void testQueryJustWithLimit() throws Exception {
        var optimized = optimizedPlan(physicalPlan("""
            from test
            | limit 3
            """));

        var limit = as(optimized, LimitExec.class);
        var exchange = asRemoteExchange(limit.child());
        var project = as(exchange.child(), ProjectExec.class);
        var extract = as(project.child(), FieldExtractExec.class);
        var source = source(extract.child());
        assertThat(source.estimatedRowSize(), equalTo(allFieldRowSize + Integer.BYTES));
    }

    public void testPushDownDisjunction() {
        var plan = physicalPlan("""
            from test
            | where emp_no == 10010 or emp_no == 10011
            """);

        var optimized = optimizedPlan(plan);
        var topLimit = as(optimized, LimitExec.class);
        var exchange = asRemoteExchange(topLimit.child());
        var project = as(exchange.child(), ProjectExec.class);
        var extractRest = as(project.child(), FieldExtractExec.class);
        var source = source(extractRest.child());
        assertThat(source.estimatedRowSize(), equalTo(allFieldRowSize + Integer.BYTES));

        var tqb = as(sv(source.query(), "emp_no"), TermsQueryBuilder.class);
        assertThat(tqb.fieldName(), is("emp_no"));
        assertThat(tqb.values(), is(List.of(10010, 10011)));
    }

    public void testPushDownDisjunctionAndConjunction() {
        var plan = physicalPlan("""
            from test
            | where first_name == "Bezalel" or first_name == "Suzette"
            | where salary > 50000
            """);

        var optimized = optimizedPlan(plan);
        var topLimit = as(optimized, LimitExec.class);
        var exchange = asRemoteExchange(topLimit.child());
        var project = as(exchange.child(), ProjectExec.class);
        var extractRest = as(project.child(), FieldExtractExec.class);
        var source = source(extractRest.child());
        assertThat(source.estimatedRowSize(), equalTo(allFieldRowSize + Integer.BYTES));

        BoolQueryBuilder query = as(source.query(), BoolQueryBuilder.class);
        assertThat(query.must(), hasSize(2));
        var tq = as(sv(query.must().get(0), "first_name"), TermsQueryBuilder.class);
        assertThat(tq.fieldName(), is("first_name"));
        assertThat(tq.values(), is(List.of("Bezalel", "Suzette")));
        var rqb = as(sv(query.must().get(1), "salary"), RangeQueryBuilder.class);
        assertThat(rqb.fieldName(), is("salary"));
        assertThat(rqb.from(), is(50_000));
        assertThat(rqb.includeLower(), is(false));
        assertThat(rqb.to(), nullValue());
    }

    public void testPushDownIn() {
        var plan = physicalPlan("""
            from test
            | where emp_no in (10020, 10030 + 10)
            """);

        var optimized = optimizedPlan(plan);
        var topLimit = as(optimized, LimitExec.class);
        var exchange = asRemoteExchange(topLimit.child());
        var project = as(exchange.child(), ProjectExec.class);
        var extractRest = as(project.child(), FieldExtractExec.class);
        var source = source(extractRest.child());
        assertThat(source.estimatedRowSize(), equalTo(allFieldRowSize + Integer.BYTES));

        var tqb = as(sv(source.query(), "emp_no"), TermsQueryBuilder.class);
        assertThat(tqb.fieldName(), is("emp_no"));
        assertThat(tqb.values(), is(List.of(10020, 10040)));
    }

    /**
     * {@code IN} on ip, version, unsigned_long, datetime and date_nanos fields must collapse into a single
     * {@code terms} query under a single {@code sv} wrapper, not into a disjunction of per-value {@code sv}-wrapped
     * term/range clauses. See https://github.com/elastic/elasticsearch/pull/120192 for the regression history.
     */
    public void testPushDownInIp() {
        var plan = physicalPlan("""
            from test_all
            | where ip in (to_ip("1.1.1.1"), to_ip("2.2.2.2"))
            """, testAllMapping);

        var optimized = optimizedPlan(plan, testAllMapping);
        var topLimit = as(optimized, LimitExec.class);
        var exchange = asRemoteExchange(topLimit.child());
        var project = as(exchange.child(), ProjectExec.class);
        var extractRest = as(project.child(), FieldExtractExec.class);
        var source = source(extractRest.child());

        var tqb = as(sv(source.query(), "ip"), TermsQueryBuilder.class);
        assertThat(tqb.fieldName(), is("ip"));
        assertThat(tqb.values(), is(List.of("1.1.1.1", "2.2.2.2")));
    }

    public void testPushDownInVersion() {
        var plan = physicalPlan("""
            from test_all
            | where version in (to_version("1.2.3"), to_version("4.5.6"))
            """, testAllMapping);

        var optimized = optimizedPlan(plan, testAllMapping);
        var topLimit = as(optimized, LimitExec.class);
        var exchange = asRemoteExchange(topLimit.child());
        var project = as(exchange.child(), ProjectExec.class);
        var extractRest = as(project.child(), FieldExtractExec.class);
        var source = source(extractRest.child());

        var tqb = as(sv(source.query(), "version"), TermsQueryBuilder.class);
        assertThat(tqb.fieldName(), is("version"));
        assertThat(tqb.values(), is(List.of("1.2.3", "4.5.6")));
    }

    public void testPushDownInUnsignedLong() {
        var plan = physicalPlan("""
            from test_all
            | where unsigned_long in (to_ul(10), to_ul(20))
            """, testAllMapping);

        var optimized = optimizedPlan(plan, testAllMapping);
        var topLimit = as(optimized, LimitExec.class);
        var exchange = asRemoteExchange(topLimit.child());
        var project = as(exchange.child(), ProjectExec.class);
        var extractRest = as(project.child(), FieldExtractExec.class);
        var source = source(extractRest.child());

        var tqb = as(sv(source.query(), "unsigned_long"), TermsQueryBuilder.class);
        assertThat(tqb.fieldName(), is("unsigned_long"));
        assertThat(tqb.values(), is(List.of(10L, 20L)));
    }

    public void testPushDownInDate() {
        String first = "2023-10-23T13:55:01.543Z";
        String second = "2023-10-24T00:00:00.000Z";
        var plan = physicalPlan(String.format(Locale.ROOT, """
            from test_all
            | where date in (to_datetime("%s"), to_datetime("%s"))
            """, first, second), testAllMapping);

        var optimized = optimizedPlan(plan, testAllMapping);
        var topLimit = as(optimized, LimitExec.class);
        var exchange = asRemoteExchange(topLimit.child());
        var project = as(exchange.child(), ProjectExec.class);
        var extractRest = as(project.child(), FieldExtractExec.class);
        var source = source(extractRest.child());

        var tqb = as(sv(source.query(), "date"), TermsQueryBuilder.class);
        assertThat(tqb.fieldName(), is("date"));
        assertThat(
            tqb.values(),
            is(
                List.of(
                    EsqlDataTypeConverter.dateTimeToString(EsqlDataTypeConverter.dateTimeToLong(first)),
                    EsqlDataTypeConverter.dateTimeToString(EsqlDataTypeConverter.dateTimeToLong(second))
                )
            )
        );
    }

    /**
     * date_nanos formatting/conversion is handled separately from datetime ({@link EsqlDataTypeConverter#nanoTimeToString}
     * vs. {@link EsqlDataTypeConverter#dateTimeToString}), so it's pinned here with its own test; date_nanos pushdown has
     * regressed independently of datetime before.
     */
    public void testPushDownInDateNanos() {
        String first = "2023-10-23T13:55:01.543123456Z";
        String second = "2017-10-23T13:53:55.832987654Z";
        var plan = physicalPlan(String.format(Locale.ROOT, """
            from test_all
            | where date_nanos in (to_date_nanos("%s"), to_date_nanos("%s"))
            """, first, second), testAllMapping);

        var optimized = optimizedPlan(plan, testAllMapping);
        var topLimit = as(optimized, LimitExec.class);
        var exchange = asRemoteExchange(topLimit.child());
        var project = as(exchange.child(), ProjectExec.class);
        var extractRest = as(project.child(), FieldExtractExec.class);
        var source = source(extractRest.child());

        var tqb = as(sv(source.query(), "date_nanos"), TermsQueryBuilder.class);
        assertThat(tqb.fieldName(), is("date_nanos"));
        assertThat(
            tqb.values(),
            is(
                List.of(
                    EsqlDataTypeConverter.nanoTimeToString(EsqlDataTypeConverter.dateNanosToLong(first)),
                    EsqlDataTypeConverter.nanoTimeToString(EsqlDataTypeConverter.dateNanosToLong(second))
                )
            )
        );
    }

    public void testPushDownInAndConjunction() {
        var plan = physicalPlan("""
            from test
            | where last_name in (concat("Sim", "mel"), "Pettey")
            | where salary > 60000
            """);

        var optimized = optimizedPlan(plan);
        var topLimit = as(optimized, LimitExec.class);
        var exchange = asRemoteExchange(topLimit.child());
        var project = as(exchange.child(), ProjectExec.class);
        var extractRest = as(project.child(), FieldExtractExec.class);
        var source = source(extractRest.child());
        assertThat(source.estimatedRowSize(), equalTo(allFieldRowSize + Integer.BYTES));

        BoolQueryBuilder bq = as(source.query(), BoolQueryBuilder.class);
        assertThat(bq.must(), hasSize(2));
        var tqb = as(sv(bq.must().get(0), "last_name"), TermsQueryBuilder.class);
        assertThat(tqb.fieldName(), is("last_name"));
        assertThat(tqb.values(), is(List.of("Simmel", "Pettey")));
        var rqb = as(sv(bq.must().get(1), "salary"), RangeQueryBuilder.class);
        assertThat(rqb.fieldName(), is("salary"));
        assertThat(rqb.from(), is(60_000));
    }

    // `where "Pettey" in (last_name, "Simmel") or last_name == "Parto"` --> `where last_name in ("Pettey", "Parto")`
    // LimitExec[10000[INTEGER]]
    // \_ExchangeExec[]
    // \_ProjectExec[[_meta_field{f}#9, emp_no{f}#3, first_name{f}#4, gender{f}#5, languages{f}#6, last_name{f}#7, salary{f}#8]]
    // \_FieldExtractExec[_meta_field{f}#9, emp_no{f}#3, first_name{f}#4, gen..]
    // \_EsQueryExec[test],
    // query[{"esql_single_value":{"field":"last_name","next":{"terms":{"last_name":["Pettey","Parto"],"boost":1.0}}}}][_doc{f}#10],
    // limit[10000], sort[]
    public void testPushDownRecombinedIn() {
        var plan = physicalPlan("""
            from test
            | where "Pettey" in (last_name, "Simmel") or last_name == "Parto"
            """);

        var optimized = optimizedPlan(plan);
        var topLimit = as(optimized, LimitExec.class);
        var exchange = asRemoteExchange(topLimit.child());
        var project = as(exchange.child(), ProjectExec.class);
        var extractRest = as(project.child(), FieldExtractExec.class);
        var source = source(extractRest.child());

        var tqb = as(sv(source.query(), "last_name"), TermsQueryBuilder.class);
        assertThat(tqb.fieldName(), is("last_name"));
        assertThat(tqb.values(), is(List.of("Pettey", "Parto")));
    }

    /**
     * Expected:
     *  LimitExec[10000[INTEGER]]
     *  \_ExchangeExec[REMOTE_SOURCE]
     *    \_ExchangeExec[REMOTE_SINK]
     *      \_ProjectExec[[_meta_field{f}#9, emp_no{f}#3, first_name{f}#4, !gender, languages{f}#6, last_name{f}#7, salary{f}#8]]
     *        \_FieldExtractExec[_meta_field{f}#9, emp_no{f}#3, first_name{f}#4, !ge..]
     *          \_EsQueryExec[test], query[sv(not(emp_no IN (10010, 10011)))][_doc{f}#10],
     *                                   limit[10000], sort[]
     */
    public void testPushDownNegatedDisjunction() {
        var plan = physicalPlan("""
            from test
            | where not (emp_no == 10010 or emp_no == 10011)
            """);

        var optimized = optimizedPlan(plan);
        var topLimit = as(optimized, LimitExec.class);
        var exchange = asRemoteExchange(topLimit.child());
        var project = as(exchange.child(), ProjectExec.class);
        var extractRest = as(project.child(), FieldExtractExec.class);
        var source = source(extractRest.child());
        assertThat(source.estimatedRowSize(), equalTo(allFieldRowSize + Integer.BYTES));

        var boolQuery = as(sv(source.query(), "emp_no"), BoolQueryBuilder.class);
        assertThat(boolQuery.mustNot(), hasSize(1));
        var termsQuery = as(boolQuery.mustNot().get(0), TermsQueryBuilder.class);
        assertThat(termsQuery.fieldName(), is("emp_no"));
        assertThat(termsQuery.values(), is(List.of(10010, 10011)));
    }

    /**
     * Expected:
     *  LimitExec[10000[INTEGER]]
     *  \_ExchangeExec[REMOTE_SOURCE]
     *    \_ExchangeExec[REMOTE_SINK]
     *      \_ProjectExec[[_meta_field{f}#9, emp_no{f}#3, first_name{f}#4, !gender, languages{f}#6, last_name{f}#7, salary{f}#8]]
     *        \_FieldExtractExec[_meta_field{f}#9, emp_no{f}#3, first_name{f}#4, !ge..]
     *          \_EsQueryExec[test], query[sv(emp_no, not(emp_no == 10010)) OR sv(not(first_name == "Parto"))], limit[10000], sort[]
     */
    public void testPushDownNegatedConjunction() {
        var plan = physicalPlan("""
            from test
            | where not (emp_no == 10010 and first_name == "Parto")
            """);

        var optimized = optimizedPlan(plan);
        var topLimit = as(optimized, LimitExec.class);
        var exchange = asRemoteExchange(topLimit.child());
        var project = as(exchange.child(), ProjectExec.class);
        var extractRest = as(project.child(), FieldExtractExec.class);
        var source = source(extractRest.child());
        assertThat(source.estimatedRowSize(), equalTo(allFieldRowSize + Integer.BYTES));

        var bq = as(source.query(), BoolQueryBuilder.class);
        assertThat(bq.should(), hasSize(2));
        var empNo = as(sv(bq.should().get(0), "emp_no"), BoolQueryBuilder.class);
        assertThat(empNo.mustNot(), hasSize(1));
        var tq = as(empNo.mustNot().get(0), TermQueryBuilder.class);
        assertThat(tq.fieldName(), equalTo("emp_no"));
        assertThat(tq.value(), equalTo(10010));
        var firstName = as(sv(bq.should().get(1), "first_name"), BoolQueryBuilder.class);
        assertThat(firstName.mustNot(), hasSize(1));
        tq = as(firstName.mustNot().get(0), TermQueryBuilder.class);
        assertThat(tq.fieldName(), equalTo("first_name"));
        assertThat(tq.value(), equalTo("Parto"));
    }

    /**
     * Expected:
     *  LimitExec[10000[INTEGER]]
     *  \_ExchangeExec[REMOTE_SOURCE]
     *    \_ExchangeExec[REMOTE_SINK]
     *      \_ProjectExec[[_meta_field{f}#8, emp_no{f}#2, first_name{f}#3, !gender, languages{f}#5, last_name{f}#6, salary{f}#7]]
     *        \_FieldExtractExec[_meta_field{f}#8, emp_no{f}#2, first_name{f}#3, !ge..]
     *          \_EsQueryExec[test], query[{"bool":{"must_not":[{"term":{"emp_no":{"value":10010}}}],"boost":1.0}}][_doc{f}#9],
     *                                     limit[10000], sort[]
     */
    public void testPushDownNegatedEquality() {
        var plan = physicalPlan("""
            from test
            | where not emp_no == 10010
            """);

        var optimized = optimizedPlan(plan);
        var topLimit = as(optimized, LimitExec.class);
        var exchange = asRemoteExchange(topLimit.child());
        var project = as(exchange.child(), ProjectExec.class);
        var extractRest = as(project.child(), FieldExtractExec.class);
        var source = source(extractRest.child());
        assertThat(source.estimatedRowSize(), equalTo(allFieldRowSize + Integer.BYTES));

        var boolQuery = as(sv(source.query(), "emp_no"), BoolQueryBuilder.class);
        assertThat(boolQuery.should(), hasSize(2));
        var lt = as(boolQuery.should().get(0), RangeQueryBuilder.class);
        assertThat(lt.fieldName(), is("emp_no"));
        assertThat(lt.to(), is(10010));
        assertFalse(lt.includeUpper());
        var gt = as(boolQuery.should().get(1), RangeQueryBuilder.class);
        assertThat(gt.fieldName(), is("emp_no"));
        assertThat(gt.from(), is(10010));
        assertFalse(gt.includeLower());
    }

    /**
     * Expected:
     *  LimitExec[10000[INTEGER]]
     *  \_ExchangeExec[REMOTE_SOURCE]
     *    \_ExchangeExec[REMOTE_SINK]
     *      \_ProjectExec[[_meta_field{f}#9, emp_no{f}#3, first_name{f}#4, !gender, languages{f}#6, last_name{f}#7, salary{f}#8]]
     *        \_FieldExtractExec[_meta_field{f}#9, first_name{f}#4, !gender, last_na..]
     *          \_LimitExec[10000[INTEGER]]
     *            \_FilterExec[NOT(emp_no{f}#3 == languages{f}#6)]
     *              \_FieldExtractExec[emp_no{f}#3, languages{f}#6]
     *                \_EsQueryExec[test], query[][_doc{f}#10], limit[], sort[]
     */
    public void testDontPushDownNegatedEqualityBetweenAttributes() {
        var plan = physicalPlan("""
            from test
            | where not emp_no == languages
            """);

        var optimized = optimizedPlan(plan);
        var topLimit = as(optimized, LimitExec.class);
        var exchange = asRemoteExchange(topLimit.child());
        var project = as(exchange.child(), ProjectExec.class);
        var extractRest = as(project.child(), FieldExtractExec.class);
        var localLimit = as(extractRest.child(), LimitExec.class);
        var filterExec = as(localLimit.child(), FilterExec.class);
        assertThat(filterExec.condition(), instanceOf(Not.class));
        var extractForFilter = as(filterExec.child(), FieldExtractExec.class);
        var source = source(extractForFilter.child());
        assertNull(source.query());
        assertThat(source.estimatedRowSize(), equalTo(allFieldRowSize + Integer.BYTES));
    }

    public void testEvalLike() {
        var plan = physicalPlan("""
            from test
            | eval x = concat(first_name, "--")
            | where x like "%foo%"
            """);

        var optimized = optimizedPlan(plan);
        var topLimit = as(optimized, LimitExec.class);
        var exchange = asRemoteExchange(topLimit.child());
        var project = as(exchange.child(), ProjectExec.class);
        var extractRest = as(project.child(), FieldExtractExec.class);
        var limit = as(extractRest.child(), LimitExec.class);
        var filter = as(limit.child(), FilterExec.class);
        var eval = as(filter.child(), EvalExec.class);
        var fieldExtract = as(eval.child(), FieldExtractExec.class);
        assertEquals(EsQueryExec.class, fieldExtract.child().getClass());
        var source = source(fieldExtract.child());
        assertThat(source.estimatedRowSize(), equalTo(allFieldRowSize + Integer.BYTES + KEYWORD_EST));
    }

    public void testPushDownLike() {
        var plan = physicalPlan("""
            from test
            | where first_name like "*foo*"
            """);

        var optimized = optimizedPlan(plan);
        var topLimit = as(optimized, LimitExec.class);
        var exchange = asRemoteExchange(topLimit.child());
        var project = as(exchange.child(), ProjectExec.class);
        var extractRest = as(project.child(), FieldExtractExec.class);
        var source = source(extractRest.child());
        assertThat(source.estimatedRowSize(), equalTo(allFieldRowSize + Integer.BYTES));

        QueryBuilder query = source.query();
        assertNotNull(query);
        assertEquals(SingleValueQuery.Builder.class, query.getClass());
        assertThat(((SingleValueQuery.Builder) query).next(), instanceOf(WildcardQueryBuilder.class));
        WildcardQueryBuilder wildcard = ((WildcardQueryBuilder) ((SingleValueQuery.Builder) query).next());
        assertEquals("first_name", wildcard.fieldName());
        assertEquals("*foo*", wildcard.value());
    }

    public void testPushDownNotLike() {
        var plan = physicalPlan("""
            from test
            | where not first_name like "%foo%"
            """);

        var optimized = optimizedPlan(plan);
        var topLimit = as(optimized, LimitExec.class);
        var exchange = asRemoteExchange(topLimit.child());
        var project = as(exchange.child(), ProjectExec.class);
        var extractRest = as(project.child(), FieldExtractExec.class);
        var source = source(extractRest.child());
        assertThat(source.estimatedRowSize(), equalTo(allFieldRowSize + Integer.BYTES));

        var boolQuery = as(sv(source.query(), "first_name"), BoolQueryBuilder.class);
        assertThat(boolQuery.mustNot(), hasSize(1));
        var tq = as(boolQuery.mustNot().get(0), TermQueryBuilder.class);
        assertThat(tq.fieldName(), is("first_name"));
        assertThat(tq.value(), is("%foo%"));
    }

    public void testEvalRLike() {
        var plan = physicalPlan("""
            from test
            | eval x = concat(first_name, "--")
            | where x rlike ".*foo.*"
            """);

        var optimized = optimizedPlan(plan);
        var topLimit = as(optimized, LimitExec.class);
        var exchange = asRemoteExchange(topLimit.child());
        var project = as(exchange.child(), ProjectExec.class);
        var extractRest = as(project.child(), FieldExtractExec.class);
        var limit = as(extractRest.child(), LimitExec.class);
        var filter = as(limit.child(), FilterExec.class);
        var eval = as(filter.child(), EvalExec.class);
        var fieldExtract = as(eval.child(), FieldExtractExec.class);
        assertEquals(EsQueryExec.class, fieldExtract.child().getClass());

        var source = source(fieldExtract.child());
        assertThat(source.estimatedRowSize(), equalTo(allFieldRowSize + Integer.BYTES + KEYWORD_EST));
    }

    public void testPushDownRLike() {
        var plan = physicalPlan("""
            from test
            | where first_name rlike ".*foo.*"
            """);

        var optimized = optimizedPlan(plan);
        var topLimit = as(optimized, LimitExec.class);
        var exchange = asRemoteExchange(topLimit.child());
        var project = as(exchange.child(), ProjectExec.class);
        var extractRest = as(project.child(), FieldExtractExec.class);
        var source = source(extractRest.child());
        assertThat(source.estimatedRowSize(), equalTo(allFieldRowSize + Integer.BYTES));

        QueryBuilder query = source.query();
        assertNotNull(query);
        assertEquals(SingleValueQuery.Builder.class, query.getClass());
        assertThat(((SingleValueQuery.Builder) query).next(), instanceOf(RegexpQueryBuilder.class));
        RegexpQueryBuilder wildcard = ((RegexpQueryBuilder) ((SingleValueQuery.Builder) query).next());
        assertEquals("first_name", wildcard.fieldName());
        assertEquals(".*foo.*", wildcard.value());
    }

    /**
     * LimitExec[1000[INTEGER]]
     * \_ExchangeExec[[],false]
     *   \_ProjectExec[[_meta_field{f}#9, emp_no{f}#3, first_name{f}#4, gender{f}#5, job{f}#10, job.raw{f}#11, languages{f}#6, last_n
     * ame{f}#7, long_noidx{f}#12, salary{f}#8]]
     *     \_FieldExtractExec[_meta_field{f}#9, emp_no{f}#3, first_name{f}#4, gen..]
     *       \_EsQueryExec[test], query[{"esql_single_value":{"field":"first_name","next":
     *       {"term":{"first_name":{"value":"foo","case_insensitive":true}}},"source":"first_name =~ \"foo\"@2:9"}}]
     *       [_doc{f}#23], limit[1000], sort[] estimatedRowSize[324]
     */
    @AwaitsFix(bugUrl = "https://github.com/elastic/elasticsearch/issues/103599")
    public void testPushDownEqualsIgnoreCase() {
        var plan = physicalPlan("""
            from test
            | where first_name =~ "foo"
            """);

        var optimized = optimizedPlan(plan);
        var topLimit = as(optimized, LimitExec.class);
        var exchange = asRemoteExchange(topLimit.child());
        var project = as(exchange.child(), ProjectExec.class);
        var extractRest = as(project.child(), FieldExtractExec.class);
        var source = source(extractRest.child());
        assertThat(source.estimatedRowSize(), equalTo(allFieldRowSize + Integer.BYTES));

        QueryBuilder query = source.query();
        assertNotNull(query); // TODO: verify query
    }

    /**
     * LimitExec[1000[INTEGER]]
     * \_ExchangeExec[[],false]
     *   \_ProjectExec[[_meta_field{f}#12, emp_no{f}#6, first_name{f}#7, gender{f}#8, job{f}#13, job.raw{f}#14, languages{f}#9, last_
     * name{f}#10, long_noidx{f}#15, salary{f}#11, x{r}#4]]
     *     \_FieldExtractExec[_meta_field{f}#12, emp_no{f}#6, gender{f}#8, job{f}..]
     *       \_LimitExec[1000[INTEGER]]
     *         \_FilterExec[x{r}#4 =~ [66 6f 6f][KEYWORD]]
     *           \_EvalExec[[CONCAT(first_name{f}#7,[66 6f 6f][KEYWORD]) AS x]]
     *             \_FieldExtractExec[first_name{f}#7]
     *               \_EsQueryExec[test], query[][_doc{f}#27], limit[], sort[] estimatedRowSize[374]
     */
    @AwaitsFix(bugUrl = "https://github.com/elastic/elasticsearch/issues/103599")
    public void testNoPushDownEvalEqualsIgnoreCase() {
        var plan = physicalPlan("""
            from test
            | eval x = concat(first_name, "foo")
            | where x =~ "foo"
            """);

        var optimized = optimizedPlan(plan);
        var topLimit = as(optimized, LimitExec.class);
        var exchange = asRemoteExchange(topLimit.child());
        var project = as(exchange.child(), ProjectExec.class);
        var extractRest = as(project.child(), FieldExtractExec.class);
        var limit = as(extractRest.child(), LimitExec.class);
        var filter = as(limit.child(), FilterExec.class);
        var eval = as(filter.child(), EvalExec.class);
        var extract = as(eval.child(), FieldExtractExec.class);
        var source = source(extract.child());

        QueryBuilder query = source.query();
        assertNull(query); // TODO: verify query
    }

    public void testPushDownEqualsToUpper() {
        doTestPushDownChangeCase("""
            from test
            | where to_upper(first_name) == "FOO"
            """, """
            {
              "esql_single_value" : {
                "field" : "first_name",
                "next" : {
                  "term" : {
                    "first_name" : {
                      "value" : "FOO",
                      "case_insensitive" : true,
                      "boost": 0.0
                    }
                  }
                },
                "source" : "to_upper(first_name) == \\"FOO\\"@2:9"
              }
            }""");
    }

    /*
     * LimitExec[1000[INTEGER]]
     * \_ExchangeExec[[_meta_field{f}#9, emp_no{f}#3, first_name{f}#4, gender{f}#5, hire_date{f}#10, job{f}#11, job.raw{f}#12,
     *                languages{f}#6, last_name{f}#7, long_noidx{f}#13, salary{f}#8],false]
     *   \_ProjectExec[[_meta_field{f}#9, emp_no{f}#3, first_name{f}#4, gender{f}#5, hire_date{f}#10, job{f}#11, job.raw{f}#12,
     *                  languages{f}#6, last_name{f}#7, long_noidx{f}#13, salary{f}#8]]
     *     \_FieldExtractExec[_meta_field{f}#9, emp_no{f}#3, first_name{f}#4, gen..]<[]>
     *       \_EsQueryExec[test], indexMode[standard], query[{...}}][_doc{f}#25], limit[1000], sort[] estimatedRowSize[332]
     */
    private void doTestPushDownChangeCase(String esql, String expected) {
        var plan = physicalPlan(esql);
        var optimized = optimizedPlan(plan);
        var topLimit = as(optimized, LimitExec.class);
        var exchange = asRemoteExchange(topLimit.child());
        var project = as(exchange.child(), ProjectExec.class);
        var extractRest = as(project.child(), FieldExtractExec.class);
        var source = source(extractRest.child());
        assertThat(source.estimatedRowSize(), equalTo(allFieldRowSize + Integer.BYTES));

        QueryBuilder query = source.query();
        assertThat(stripThrough(query.toString()), is(stripThrough(expected)));
    }

    public void testPushDownEqualsToLower() {
        doTestPushDownChangeCase("""
            from test
            | where to_lower(first_name) == "foo"
            """, """
            {
              "esql_single_value" : {
                "field" : "first_name",
                "next" : {
                  "term" : {
                    "first_name" : {
                      "value" : "foo",
                      "case_insensitive" : true,
                      "boost": 0.0
                    }
                  }
                },
                "source" : "to_lower(first_name) == \\"foo\\"@2:9"
              }
            }""");
    }

    public void testPushDownNotEqualsToUpper() {
        doTestPushDownChangeCase("""
            from test
            | where to_upper(first_name) != "FOO"
            """, """
            {
              "esql_single_value" : {
                "field" : "first_name",
                "next" : {
                  "bool" : {
                    "must_not" : [
                      {
                        "term" : {
                          "first_name" : {
                            "value" : "FOO",
                            "case_insensitive" : true,
                            "boost": 0.0
                          }
                        }
                      }
                    ],
                    "boost": 0.0
                  }
                },
                "source" : "to_upper(first_name) != \\"FOO\\"@2:9"
              }
            }""");
    }

    public void testPushDownNotEqualsToLower() {
        doTestPushDownChangeCase("""
            from test
            | where to_lower(first_name) != "foo"
            """, """
            {
              "esql_single_value" : {
                "field" : "first_name",
                "next" : {
                  "bool" : {
                    "must_not" : [
                      {
                        "term" : {
                          "first_name" : {
                            "value" : "foo",
                            "case_insensitive" : true,
                            "boost": 0.0
                          }
                        }
                      }
                    ],
                    "boost" : 0.0
                  }
                },
                "source" : "to_lower(first_name) != \\"foo\\"@2:9"
              }
            }""");
    }

    public void testPushDownChangeCaseMultiplePredicates() {
        doTestPushDownChangeCase("""
            from test
            | where to_lower(first_name) != "foo" or to_upper(first_name) == "FOO" or emp_no > 10
            """, """
            {
              "bool" : {
                "should" : [
                  {
                    "esql_single_value" : {
                      "field" : "first_name",
                      "next" : {
                        "bool" : {
                          "must_not" : [
                            {
                              "term" : {
                                "first_name" : {
                                  "value" : "foo",
                                  "case_insensitive" : true,
                                  "boost": 0.0
                                }
                              }
                            }
                          ],
                          "boost": 0.0
                        }
                      },
                      "source" : "to_lower(first_name) != \\"foo\\"@2:9"
                    }
                  },
                  {
                    "esql_single_value" : {
                      "field" : "first_name",
                      "next" : {
                        "term" : {
                          "first_name" : {
                            "value" : "FOO",
                            "case_insensitive" : true,
                            "boost": 0.0
                          }
                        }
                      },
                      "source" : "to_upper(first_name) == \\"FOO\\"@2:42"
                    }
                  },
                  {
                    "esql_single_value" : {
                      "field" : "emp_no",
                      "next" : {
                        "range" : {
                          "emp_no" : {
                            "gt" : 10,
                            "boost" : 0.0
                          }
                        }
                      },
                      "source" : "emp_no > 10@2:75"
                    }
                  }
                ],
                "boost" : 1.0
              }
            }
            """);
    }

    // same tree as with doTestPushDownChangeCase(), but with a topping EvalExec (for `x`)
    public void testPushDownChangeCaseThroughEval() {
        var esql = """
            from test
            | eval x = first_name
            | where to_lower(x) == "foo"
            """;
        var plan = physicalPlan(esql);
        var optimized = optimizedPlan(plan);
        var eval = as(optimized, EvalExec.class);
        var topLimit = as(eval.child(), LimitExec.class);
        var exchange = asRemoteExchange(topLimit.child());
        var project = as(exchange.child(), ProjectExec.class);
        var extractRest = as(project.child(), FieldExtractExec.class);
        var source = source(extractRest.child());

        var expected = """
            {
              "esql_single_value" : {
                "field" : "first_name",
                "next" : {
                  "term" : {
                    "first_name" : {
                      "value" : "foo",
                      "case_insensitive" : true,
                      "boost" : 0.0
                    }
                  }
                },
                "source" : "to_lower(x) == \\"foo\\"@3:9"
              }
            }""";
        QueryBuilder query = source.query();
        assertThat(stripThrough(query.toString()), is(stripThrough(expected)));
    }

    /*
     * LimitExec[1000[INTEGER]]
     * \_ExchangeExec[[_meta_field{f}#9, emp_no{f}#3, first_name{f}#4, gender{f}#5, hire_date{f}#10, job{f}#11, job.raw{f}#12,
     *                languages{f}#6, last_name{f}#7, long_noidx{f}#13, salary{f}#8],false]
     *   \_ProjectExec[[_meta_field{f}#9, emp_no{f}#3, first_name{f}#4, gender{f}#5, hire_date{f}#10, job{f}#11, job.raw{f}#12,
     *                 languages{f}#6, last_name{f}#7, long_noidx{f}#13, salary{f}#8]]
     *     \_FieldExtractExec[_meta_field{f}#9, emp_no{f}#3, gender{f}#5, hire_da..]<[]>
     *       \_LimitExec[1000[INTEGER]]
     *         \_FilterExec[NOT(INSENSITIVEEQUALS(CONCAT(first_name{f}#4,[66 6f 6f][KEYWORD]),[66 6f 6f][KEYWORD]))]
     *           \_FieldExtractExec[first_name{f}#4]<[]>
     *             \_EsQueryExec[test], indexMode[standard], query[][_doc{f}#25], limit[], sort[] estimatedRowSize[332]
     */
    public void testNoPushDownChangeCase() {
        var plan = physicalPlan("""
            from test
            | where to_lower(concat(first_name, "foo")) != "foo"
            """);

        var optimized = optimizedPlan(plan);
        var topLimit = as(optimized, LimitExec.class);
        var exchange = asRemoteExchange(topLimit.child());
        var project = as(exchange.child(), ProjectExec.class);
        var fieldExtract = as(project.child(), FieldExtractExec.class);
        var limit = as(fieldExtract.child(), LimitExec.class);
        var filter = as(limit.child(), FilterExec.class);
        var fieldExtract2 = as(filter.child(), FieldExtractExec.class);
        var source = source(fieldExtract2.child());
        assertThat(source.query(), nullValue());
    }

    /*
     * LimitExec[1000[INTEGER]]
     * \_ExchangeExec[[_meta_field{f}#9, emp_no{f}#3, first_name{f}#4, gender{f}#5, hire_date{f}#10, job{f}#11, job.raw{f}#12, langu
     *      ages{f}#6, last_name{f}#7, long_noidx{f}#13, salary{f}#8],false]
     *   \_ProjectExec[[_meta_field{f}#9, emp_no{f}#3, first_name{f}#4, gender{f}#5, hire_date{f}#10, job{f}#11, job.raw{f}#12, langu
     *          ages{f}#6, last_name{f}#7, long_noidx{f}#13, salary{f}#8]]
     *     \_FieldExtractExec[_meta_field{f}#9, emp_no{f}#3, first_name{f}#4, gen..]&lt;[],[]&gt;
     *       \_EsQueryExec[test], indexMode[standard], query[{"esql_single_value":{"field":"first_name","next":{"regexp":{"first_name":
     *       {"value":"foo*","flags_value":65791,"case_insensitive":true,"max_determinized_states":10000,"boost":0.0}}},
     *       "source":"TO_LOWER(first_name) RLIKE \"foo*\"@2:9"}}][_doc{f}#25], limit[1000], sort[] estimatedRowSize[332]
     */
    private void doTestPushDownCaseChangeRegexMatch(String query, String expected) {
        var plan = physicalPlan(query);
        var optimized = optimizedPlan(plan);

        var topLimit = as(optimized, LimitExec.class);
        var exchange = asRemoteExchange(topLimit.child());
        var project = as(exchange.child(), ProjectExec.class);
        var fieldExtract = as(project.child(), FieldExtractExec.class);
        var source = as(fieldExtract.child(), EsQueryExec.class);

        var singleValue = as(source.query(), SingleValueQuery.Builder.class);
        assertThat(stripThrough(singleValue.toString()), is(stripThrough(expected)));
    }

    public void testPushDownLowerCaseChangeRLike() {
        doTestPushDownCaseChangeRegexMatch("""
            FROM test
            | WHERE TO_LOWER(first_name) RLIKE "foo*"
            """, """
            {
                "esql_single_value": {
                    "field": "first_name",
                    "next": {
                        "regexp": {
                            "first_name": {
                                "value": "foo*",
                                "flags_value": 65791,
                                "case_insensitive": true,
                                "max_determinized_states": 10000,
                                "boost": 0.0
                            }
                        }
                    },
                    "source": "TO_LOWER(first_name) RLIKE \\"foo*\\"@2:9"
                }
            }
            """);
    }

    public void testPushDownUpperCaseChangeRLike() {
        doTestPushDownCaseChangeRegexMatch("""
            FROM test
            | WHERE TO_UPPER(first_name) RLIKE "FOO*"
            """, """
            {
                "esql_single_value": {
                    "field": "first_name",
                    "next": {
                        "regexp": {
                            "first_name": {
                                "value": "FOO*",
                                "flags_value": 65791,
                                "case_insensitive": true,
                                "max_determinized_states": 10000,
                                "boost": 0.0
                            }
                        }
                    },
                    "source": "TO_UPPER(first_name) RLIKE \\"FOO*\\"@2:9"
                }
            }
            """);
    }

    public void testPushDownLowerCaseChangeLike() {
        doTestPushDownCaseChangeRegexMatch("""
            FROM test
            | WHERE TO_LOWER(first_name) LIKE "foo*"
            """, """
            {
                "esql_single_value": {
                    "field": "first_name",
                    "next": {
                        "wildcard": {
                            "first_name": {
                                "wildcard": "foo*",
                                "case_insensitive": true,
                                "boost": 0.0
                            }
                        }
                    },
                    "source": "TO_LOWER(first_name) LIKE \\"foo*\\"@2:9"
                }
            }
            """);
    }

    public void testPushDownUpperCaseChangeLike() {
        doTestPushDownCaseChangeRegexMatch("""
            FROM test
            | WHERE TO_UPPER(first_name) LIKE "FOO*"
            """, """
            {
                "esql_single_value": {
                    "field": "first_name",
                    "next": {
                        "wildcard": {
                            "first_name": {
                                "wildcard": "FOO*",
                                "case_insensitive": true,
                                "boost": 0.0
                            }
                        }
                    },
                    "source": "TO_UPPER(first_name) LIKE \\"FOO*\\"@2:9"
                }
            }
            """);
    }

    /*
     * LimitExec[1000[INTEGER]]
     * \_ExchangeExec[[_meta_field{f}#10, emp_no{f}#4, first_name{f}#5, gender{f}#6, hire_date{f}#11, job{f}#12, job.raw{f}#13, lang
     * uages{f}#7, last_name{f}#8, long_noidx{f}#14, salary{f}#9],false]
     *   \_ProjectExec[[_meta_field{f}#10, emp_no{f}#4, first_name{f}#5, gender{f}#6, hire_date{f}#11, job{f}#12, job.raw{f}#13, lang
     * uages{f}#7, last_name{f}#8, long_noidx{f}#14, salary{f}#9]]
     *     \_FieldExtractExec[_meta_field{f}#10, gender{f}#6, hire_date{f}#11, jo..]&lt;[],[]&gt;
     *       \_LimitExec[1000[INTEGER]]
     *         \_FilterExec[LIKE(first_name{f}#5, "FOO*", true) OR IN(1[INTEGER],2[INTEGER],3[INTEGER],emp_no{f}#4 + 1[INTEGER])]
     *           \_FieldExtractExec[first_name{f}#5, emp_no{f}#4]&lt;[],[]&gt;
     *             \_EsQueryExec[test], indexMode[standard], query[][_doc{f}#26], limit[], sort[] estimatedRowSize[332]
     */
    public void testChangeCaseAsInsensitiveWildcardLikeNotPushedDown() {
        var esql = """
            FROM test
            | WHERE TO_UPPER(first_name) LIKE "FOO*" OR emp_no + 1 IN (1, 2, 3)
            """;
        var plan = physicalPlan(esql);
        var optimized = optimizedPlan(plan);

        var topLimit = as(optimized, LimitExec.class);
        var exchange = asRemoteExchange(topLimit.child());
        var project = as(exchange.child(), ProjectExec.class);
        var fieldExtract = as(project.child(), FieldExtractExec.class);
        var limit = as(fieldExtract.child(), LimitExec.class);
        var filter = as(limit.child(), FilterExec.class);
        fieldExtract = as(filter.child(), FieldExtractExec.class);
        var source = as(fieldExtract.child(), EsQueryExec.class);

        var or = as(filter.condition(), Or.class);
        var wildcard = as(or.left(), WildcardLike.class);
        assertThat(Expressions.name(wildcard.field()), is("first_name"));
        assertThat(wildcard.pattern().pattern(), is("FOO*"));
        assertThat(wildcard.caseInsensitive(), is(true));
    }

    public void testPushDownNotRLike() {
        var plan = physicalPlan("""
            from test
            | where not first_name rlike ".*foo.*"
            """);

        var optimized = optimizedPlan(plan);
        var topLimit = as(optimized, LimitExec.class);
        var exchange = asRemoteExchange(topLimit.child());
        var project = as(exchange.child(), ProjectExec.class);
        var extractRest = as(project.child(), FieldExtractExec.class);
        var source = source(extractRest.child());
        assertThat(source.estimatedRowSize(), equalTo(allFieldRowSize + Integer.BYTES));

        QueryBuilder query = source.query();
        assertNotNull(query);
        assertThat(query, instanceOf(SingleValueQuery.Builder.class));
        assertThat(((SingleValueQuery.Builder) query).next(), instanceOf(BoolQueryBuilder.class));
        var boolQuery = (BoolQueryBuilder) ((SingleValueQuery.Builder) query).next();
        List<QueryBuilder> mustNot = boolQuery.mustNot();
        assertThat(mustNot.size(), is(1));
        assertThat(mustNot.get(0), instanceOf(RegexpQueryBuilder.class));
        var regexpQuery = (RegexpQueryBuilder) mustNot.get(0);
        assertThat(regexpQuery.fieldName(), is("first_name"));
        assertThat(regexpQuery.value(), is(".*foo.*"));
    }

    /**
     * <code>
     * TopNExec[[Order[name{r}#4,ASC,LAST]],1000[INTEGER],0]
     * \_ExchangeExec[[_meta_field{f}#20, emp_no{f}#14, gender{f}#16, job{f}#21, job.raw{f}#22, languages{f}#17,
     *     long_noidx{f}#23, salary{f}#19, name{r}#4, first_name{r}#7, last_name{r}#10
     *   ],false]
     *   \_ProjectExec[[_meta_field{f}#20, emp_no{f}#14, gender{f}#16, job{f}#21, job.raw{f}#22, languages{f}#17,
     *       long_noidx{f}#23, salary{f}#19, name{r}#4, first_name{r}#7, last_name{r}#10
     *     ]]
     *     \_FieldExtractExec[_meta_field{f}#20, emp_no{f}#14, gender{f}#16, job{..][]
     *       \_EvalExec[[first_name{f}#15 AS name, last_name{f}#18 AS first_name, name{r}#4 AS last_name]]
     *         \_FieldExtractExec[first_name{f}#15, last_name{f}#18][]
     *           \_EsQueryExec[test], indexMode[standard], query[{
     *             "bool":{"must":[
     *               {"esql_single_value":{"field":"last_name","next":{"term":{"last_name":{"value":"foo"}}},"source":...}},
     *               {"esql_single_value":{"field":"first_name","next":{"term":{"first_name":{"value":"bar"}}},"source":...}}
     *             ],"boost":1.0}}][_doc{f}#37], limit[1000], sort[[
     *               FieldSort[field=first_name{f}#15, direction=ASC, nulls=LAST]
     *             ]] estimatedRowSize[486]
     * </code>
     */
    public void testPushDownEvalFilter() {
        var plan = physicalPlan("""
            FROM test
            | EVAL name = first_name, first_name = last_name, last_name = name
            | WHERE first_name == "foo" AND last_name == "bar"
            | SORT name
            """);
        var optimized = optimizedPlan(plan);

        var topN = as(optimized, TopNExec.class);
        var exchange = asRemoteExchange(topN.child());
        var project = as(exchange.child(), ProjectExec.class);
        var extract = as(project.child(), FieldExtractExec.class);
        assertThat(extract.attributesToExtract().size(), greaterThan(5));
        var eval = as(extract.child(), EvalExec.class);
        extract = as(eval.child(), FieldExtractExec.class);
        assertThat(
            extract.attributesToExtract().stream().map(Attribute::name).collect(Collectors.toList()),
            contains("first_name", "last_name")
        );

        // Now verify the correct Lucene push-down of both the filter and the sort
        var source = source(extract.child());
        QueryBuilder query = source.query();
        assertNotNull(query);
        assertThat(query, instanceOf(BoolQueryBuilder.class));
        var boolQuery = (BoolQueryBuilder) query;
        var must = boolQuery.must();
        assertThat(must.size(), is(2));
        var range1 = (TermQueryBuilder) ((SingleValueQuery.Builder) must.get(0)).next();
        assertThat(range1.fieldName(), is("last_name"));
        var range2 = (TermQueryBuilder) ((SingleValueQuery.Builder) must.get(1)).next();
        assertThat(range2.fieldName(), is("first_name"));
        var sort = source.sorts();
        assertThat(sort.size(), is(1));
        assertThat(sort.get(0).field().fieldName().string(), is("first_name"));
    }

    /**
     * <code>
     * ProjectExec[[last_name{f}#13858 AS name#13841, first_name{f}#13855 AS last_name#13844, last_name{f}#13858 AS first_name#13
     * 847]]
     * \_TopNExec[[Order[last_name{f}#13858,ASC,LAST]],10[INTEGER],100]
     *   \_ExchangeExec[[first_name{f}#13855, last_name{f}#13858],false]
     *     \_ProjectExec[[first_name{f}#13855, last_name{f}#13858]]
     *       \_FieldExtractExec[first_name{f}#13855, last_name{f}#13858]&lt;[],[]&gt;
     *         \_EsQueryExec[test], indexMode[standard], query[
     *         {"bool":{"must":[{"esql_single_value":{"field":"last_name","next":
     *         {"range":{"last_name":{"gt":"B","boost":0.0}}},"source":"first_name > \"B\"@3:9"}},
     *         {"exists":{"field":"first_name","boost":0.0}}],"boost":1.0}}
     *         ][_doc{f}#13879], limit[10], sort[[FieldSort[field=last_name{f}#13858, direction=ASC, nulls=LAST]]] estimatedRowSize[116]
     * </code>
     */
    public void testPushDownEvalSwapFilter() {
        var plan = physicalPlan("""
            FROM test
            | EVAL name = last_name, last_name = first_name, first_name = name
            | WHERE first_name > "B" AND last_name IS NOT NULL
            | SORT name
            | LIMIT 10
            | KEEP name, last_name, first_name
            """);
        var optimized = optimizedPlan(plan);

        var topProject = as(optimized, ProjectExec.class);
        var topN = as(topProject.child(), TopNExec.class);
        var exchange = asRemoteExchange(topN.child());
        var project = as(exchange.child(), ProjectExec.class);
        var extract = as(project.child(), FieldExtractExec.class);
        assertThat(
            extract.attributesToExtract().stream().map(Attribute::name).collect(Collectors.toList()),
            contains("first_name", "last_name")
        );

        // Now verify the correct Lucene push-down of both the filter and the sort
        var source = source(extract.child());
        QueryBuilder query = source.query();
        assertNotNull(query);
        assertThat(query, instanceOf(BoolQueryBuilder.class));
        var boolQuery = (BoolQueryBuilder) query;
        var must = boolQuery.must();
        assertThat(must.size(), is(2));
        var svq = (SingleValueQuery.Builder) must.get(0);
        var range = (RangeQueryBuilder) svq.next();
        assertThat(range.fieldName(), is("last_name"));
        var exists = (ExistsQueryBuilder) must.get(1);
        assertThat(exists.fieldName(), is("first_name"));
        var sort = source.sorts();
        assertThat(sort.size(), is(1));
        assertThat(sort.get(0).field().fieldName().string(), is("last_name"));
    }

    /**
     * EnrichExec[first_name{f}#3,foo,fld,idx,[a{r}#11, b{r}#12]]
     *  \_LimitExec[10000[INTEGER]]
     *    \_ExchangeExec[]
     *      \_ProjectExec[[_meta_field{f}#8, emp_no{f}#2, first_name{f}#3, gender{f}#4, languages{f}#5, last_name{f}#6, salary{f}#7]]
     *        \_FieldExtractExec[_meta_field{f}#8, emp_no{f}#2, first_name{f}#3, gen..]
     *          \_EsQueryExec[test], query[][_doc{f}#13], limit[10000], sort[] estimatedRowSize[216]
     */
    public void testEnrich() {
        var plan = physicalPlan("""
            from test
            | enrich foo on first_name
            """);

        var optimized = optimizedPlan(plan);
        var enrich = as(optimized, EnrichExec.class);
        var limit = as(enrich.child(), LimitExec.class);
        var exchange = asRemoteExchange(limit.child());
        var project = as(exchange.child(), ProjectExec.class);
        var extract = as(project.child(), FieldExtractExec.class);
        var source = source(extract.child());
        // an int for doc id, and int for the "a" enriched field, and a long for the "b" enriched field
        assertThat(source.estimatedRowSize(), equalTo(allFieldRowSize + Integer.BYTES * 2 + Long.BYTES));
    }

    public void testEnrichEstimateRowSize() {
        var plan = physicalPlan("""
                FROM test
                | ENRICH departments ON emp_no
                | KEEP emp_no, department, description
            """);
        var optimized = optimizedPlan(plan);
        var source = (EsQueryExec) optimized.collectFirstChildren(e -> e instanceof EsQueryExec).getFirst();
        assertThat(source.estimatedRowSize(), equalTo(108));
    }

    /**
     * Expects the filter to transform the source into a local relationship
     * LimitExec[10000[INTEGER]]
     * \_ExchangeExec[[],false]
     *   \_LocalSourceExec[[_meta_field{f}#8, emp_no{r}#2, first_name{f}#3, gender{f}#4, languages{f}#5, last_name{f}#6, salary{f}#7],EMPT
     * Y]
     */
    public void testLocallyMissingField() {
        var testStats = statsForMissingField("emp_no");

        var optimized = optimizedPlan(physicalPlan("""
              from test
            | where emp_no > 10
            """), testStats);

        var limit = as(optimized, LimitExec.class);
        var exchange = as(limit.child(), ExchangeExec.class);
        var source = as(exchange.child(), LocalSourceExec.class);
        assertEquals(EmptyLocalSupplier.EMPTY, source.supplier());
    }

    /**
     * GrokExec[first_name{f}#4,Parser[pattern=%{WORD:b}.*, grok=org.elasticsearch.grok.Grok@60a20ab6],[b{r}#2]]
     * \_LimitExec[10000[INTEGER]]
     *   \_ExchangeExec[]
     *     \_ProjectExec[[_meta_field{f}#9, emp_no{f}#3, first_name{f}#4, gender{f}#5, languages{f}#6, last_name{f}#7, salary{f}#8]]
     *       \_FieldExtractExec[_meta_field{f}#9, emp_no{f}#3, first_name{f}#4, gen..]
     *         \_EsQueryExec[test], query[][_doc{f}#10], limit[10000], sort[] estimatedRowSize[216]
     */
    public void testGrok() {
        var plan = physicalPlan("""
            from test
            | grok first_name "%{WORD:b}.*"
            """);

        var optimized = optimizedPlan(plan);
        var grok = as(optimized, GrokExec.class);
        var limit = as(grok.child(), LimitExec.class);
        var exchange = asRemoteExchange(limit.child());
        var project = as(exchange.child(), ProjectExec.class);
        var extract = as(project.child(), FieldExtractExec.class);
        var source = source(extract.child());
        assertThat(source.estimatedRowSize(), equalTo(allFieldRowSize + Integer.BYTES + KEYWORD_EST));
    }

    public void testDissect() {
        var plan = physicalPlan("""
            from test
            | dissect first_name "%{b} "
            """);

        var optimized = optimizedPlan(plan);
        var dissect = as(optimized, DissectExec.class);
        var limit = as(dissect.child(), LimitExec.class);
        var exchange = asRemoteExchange(limit.child());
        var project = as(exchange.child(), ProjectExec.class);
        var extract = as(project.child(), FieldExtractExec.class);
        var source = source(extract.child());
        assertThat(source.estimatedRowSize(), equalTo(allFieldRowSize + Integer.BYTES + KEYWORD_EST));
    }

    /*
     * LimitExec[1000[INTEGER]]
     * \_ExchangeExec[[_meta_field{f}#10, emp_no{f}#4, first_name{f}#5, gender{f}#6, hire_date{f}#11, job{f}#12, job.raw{f}#13, lang
     * uages{f}#7, last_name{f}#8, long_noidx{f}#14, salary{f}#9, _index{m}#2],false]
     *   \_ProjectExec[[_meta_field{f}#10, emp_no{f}#4, first_name{f}#5, gender{f}#6, hire_date{f}#11, job{f}#12, job.raw{f}#13, lang
     * uages{f}#7, last_name{f}#8, long_noidx{f}#14, salary{f}#9, _index{m}#2]]
     *     \_FieldExtractExec[_meta_field{f}#10, emp_no{f}#4, first_name{f}#5, ge..]&lt;[],[]&gt;
     *       \_EsQueryExec[test], indexMode[standard], query[{"wildcard":{"_index":{"wildcard":"test*","boost":0.0}}}][_doc{f}#27],
     *          limit[1000], sort[] estimatedRowSize[382]
     *
     */
    public void testPushDownMetadataIndexInWildcard() {
        var plan = physicalPlan("""
            from test metadata _index
            | where _index like "test*"
            """);

        var optimized = optimizedPlan(plan);
        var limit = as(optimized, LimitExec.class);
        var exchange = asRemoteExchange(limit.child());
        var project = as(exchange.child(), ProjectExec.class);
        var extract = as(project.child(), FieldExtractExec.class);
        var source = source(extract.child());

        var tq = as(source.query(), WildcardQueryBuilder.class);
        assertThat(tq.fieldName(), is("_index"));
        assertThat(tq.value(), is("test*"));
    }

    /*
     * LimitExec[10000[INTEGER]]
     * \_ExchangeExec[[],false]
     *   \_ProjectExec[[_meta_field{f}#9, emp_no{f}#3, first_name{f}#4, gender{f}#5, languages{f}#6, last_name{f}#7, salary{f}#8,
     *     _index{m}#1]]
     *     \_FieldExtractExec[_meta_field{f}#9, emp_no{f}#3, first_name{f}#4, gen..]
     *       \_EsQueryExec[test], query[{"esql_single_value":{"field":"_index","next":{"term":{"_index":{"value":"test"}}}}}]
     *         [_doc{f}#10], limit[10000], sort[] estimatedRowSize[266]
     */
    public void testPushDownMetadataIndexInEquality() {
        var plan = physicalPlan("""
            from test metadata _index
            | where _index == "test"
            """);

        var optimized = optimizedPlan(plan);
        var limit = as(optimized, LimitExec.class);
        var exchange = asRemoteExchange(limit.child());
        var project = as(exchange.child(), ProjectExec.class);
        var extract = as(project.child(), FieldExtractExec.class);
        var source = source(extract.child());

        var tq = as(source.query(), TermQueryBuilder.class);
        assertThat(tq.fieldName(), is("_index"));
        assertThat(tq.value(), is("test"));
    }

    /*
     * LimitExec[10000[INTEGER]]
     * \_ExchangeExec[[],false]
     *   \_ProjectExec[[_meta_field{f}#9, emp_no{f}#3, first_name{f}#4, gender{f}#5, languages{f}#6, last_name{f}#7, salary{f}#8,
     *     _index{m}#1]]
     *     \_FieldExtractExec[_meta_field{f}#9, emp_no{f}#3, first_name{f}#4, gen..]
     *       \_EsQueryExec[test], query[{"bool":{"must_not":[{"term":{"_index":{"value":"test"}}}],"boost":1.0}}]
     *         [_doc{f}#10], limit[10000], sort[] estimatedRowSize[266]
     */
    public void testPushDownMetadataIndexInNotEquality() {
        var plan = physicalPlan("""
            from test metadata _index
            | where _index != "test"
            """);

        var optimized = optimizedPlan(plan);
        var limit = as(optimized, LimitExec.class);
        var exchange = asRemoteExchange(limit.child());
        var project = as(exchange.child(), ProjectExec.class);
        var extract = as(project.child(), FieldExtractExec.class);
        var source = source(extract.child());

        var bq = as(source.query(), BoolQueryBuilder.class);
        assertThat(bq.mustNot().size(), is(1));
        var tq = as(bq.mustNot().get(0), TermQueryBuilder.class);
        assertThat(tq.fieldName(), is("_index"));
        assertThat(tq.value(), is("test"));
    }

    /*
     * LimitExec[10000[INTEGER]]
     * \_ExchangeExec[[],false]
     *   \_ProjectExec[[_meta_field{f}#9, emp_no{f}#3, first_name{f}#4, gender{f}#5, languages{f}#6, last_name{f}#7, salary{f}#8, _in
     *     dex{m}#1]]
     *     \_FieldExtractExec[_meta_field{f}#9, emp_no{f}#3, first_name{f}#4, gen..]
     *       \_LimitExec[10000[INTEGER]]
     *         \_FilterExec[_index{m}#1 > [74 65 73 74][KEYWORD]]
     *           \_FieldExtractExec[_index{m}#1]
     *             \_EsQueryExec[test], query[][_doc{f}#10], limit[], sort[] estimatedRowSize[266]
     */
    public void testDontPushDownMetadataIndexInInequality() {
        for (var t : List.of(
            tuple(">", GreaterThan.class),
            tuple(">=", GreaterThanOrEqual.class),
            tuple("<", LessThan.class),
            tuple("<=", LessThanOrEqual.class)
            // no NullEquals use
        )) {
            var plan = physicalPlan("from test metadata _index | where _index " + t.v1() + " \"test\"");

            var optimized = optimizedPlan(plan);
            var limit = as(optimized, LimitExec.class);
            var exchange = asRemoteExchange(limit.child());
            var project = as(exchange.child(), ProjectExec.class);
            var extract = as(project.child(), FieldExtractExec.class);
            limit = as(extract.child(), LimitExec.class);
            var filter = as(limit.child(), FilterExec.class);

            var comp = as(filter.condition(), t.v2());
            var metadataAttribute = as(comp.left(), MetadataAttribute.class);
            assertThat(metadataAttribute.name(), is("_index"));

            extract = as(filter.child(), FieldExtractExec.class);
            var source = source(extract.child());
        }
    }

    /*
     * LimitExec[1000[INTEGER],...]
     * \_ExchangeExec[[...],false]
     *   \_ProjectExec[[...]]
     *     \_FieldExtractExec[_meta_field{f}#8586, ...]<[],[]>
     *       \_EsQueryExec[test], query={"term":{"_tier":{"value":"data_hot","boost":0.0}}}
     */
    public void testPushDownMetadataTierInEquality() {
        assumeTrue("_tier metadata only available in snapshot builds", Build.current().isSnapshot());
        var plan = physicalPlan("""
            from test metadata _tier
            | where _tier == "data_hot"
            """);

        var optimized = optimizedPlan(plan);
        var limit = as(optimized, LimitExec.class);
        var exchange = asRemoteExchange(limit.child());
        var project = as(exchange.child(), ProjectExec.class);
        var extract = as(project.child(), FieldExtractExec.class);
        var source = source(extract.child());

        var tq = as(source.query(), TermQueryBuilder.class);
        assertThat(tq.fieldName(), is("_tier"));
        assertThat(tq.value(), is("data_hot"));
    }

    /*
     * LimitExec[1000[INTEGER],...]
     * \_ExchangeExec[[...],false]
     *   \_ProjectExec[[...]]
     *     \_FieldExtractExec[...]<[],[]>
     *       \_EsQueryExec[test], query={"terms":{"_tier":["data_hot","data_warm"],"boost":0.0}}
     */
    public void testPushDownMetadataTierInOperator() {
        assumeTrue("_tier metadata only available in snapshot builds", Build.current().isSnapshot());
        var plan = physicalPlan("""
            from test metadata _tier
            | where _tier IN ("data_hot", "data_warm")
            """);

        var optimized = optimizedPlan(plan);
        var limit = as(optimized, LimitExec.class);
        var exchange = asRemoteExchange(limit.child());
        var project = as(exchange.child(), ProjectExec.class);
        var extract = as(project.child(), FieldExtractExec.class);
        var source = source(extract.child());

        var tq = as(source.query(), TermsQueryBuilder.class);
        assertThat(tq.fieldName(), is("_tier"));
        assertThat(tq.values(), containsInAnyOrder("data_hot", "data_warm"));
    }

    /*
     * LimitExec[1000[INTEGER],...]
     * \_ExchangeExec[[...],false]
     *   \_ProjectExec[[...]]
     *     \_FieldExtractExec[...]<[],[]>
     *       \_EsQueryExec[test], query={"terms":{"_tier":["data_hot","data_warm"],"boost":0.0}}
     */
    public void testPushDownMetadataTierInOrOperator() {
        assumeTrue("_tier metadata only available in snapshot builds", Build.current().isSnapshot());
        var plan = physicalPlan("""
            from test metadata _tier
            | where _tier == "data_hot" OR _tier == "data_warm"
            """);

        var optimized = optimizedPlan(plan);
        var limit = as(optimized, LimitExec.class);
        var exchange = asRemoteExchange(limit.child());
        var project = as(exchange.child(), ProjectExec.class);
        var extract = as(project.child(), FieldExtractExec.class);
        var source = source(extract.child());

        var tq = as(source.query(), TermsQueryBuilder.class);
        assertThat(tq.fieldName(), is("_tier"));
        assertThat(tq.values(), containsInAnyOrder("data_hot", "data_warm"));
    }

    /*
     * LimitExec[1000[INTEGER],..]
     * \_ExchangeExec[[...],false]
     *   \_ProjectExec[[...]]
     *     \_FieldExtractExec[_meta_field{f}#9140, ...]<[],[]>
     *       \_EsQueryExec[test], query={"bool":{"must_not":[{"term":{"_tier":{"value":"data_hot","boost":0.0}}}],"boost":1.0}}
     */
    public void testPushDownMetadataTierInNotEquality() {
        assumeTrue("_tier metadata only available in snapshot builds", Build.current().isSnapshot());
        var plan = physicalPlan("""
            from test metadata _tier
            | where _tier != "data_hot"
            """);

        var optimized = optimizedPlan(plan);
        var limit = as(optimized, LimitExec.class);
        var exchange = asRemoteExchange(limit.child());
        var project = as(exchange.child(), ProjectExec.class);
        var extract = as(project.child(), FieldExtractExec.class);
        var source = source(extract.child());

        var bq = as(source.query(), BoolQueryBuilder.class);
        assertThat(bq.mustNot().size(), is(1));
        var tq = as(bq.mustNot().get(0), TermQueryBuilder.class);
        assertThat(tq.fieldName(), is("_tier"));
        assertThat(tq.value(), is("data_hot"));
    }

    /*
     * LimitExec[1000[INTEGER],...]
     * \_ExchangeExec[[...],false]
     *   \_ProjectExec[[...]]
     *     \_FieldExtractExec[...]<[],[]>
     *       \_EsQueryExec[test], query={"bool":{"must":[
     *       {"bool":{"must_not":[{"term":{"_tier":{"value":"data_hot","boost":0.0}}}],"boost":0.0}},
     *       {"bool":{"must_not":[{"term":{"_tier":{"value":"data_warm","boost":0.0}}}],"boost":0.0}}
     *     ],"boost":1.0}}
     */
    public void testPushDownMetadataTierInAndNotOperator() {
        assumeTrue("_tier metadata only available in snapshot builds", Build.current().isSnapshot());
        var plan = physicalPlan("""
            from test metadata _tier
            | where _tier != "data_hot" AND _tier != "data_warm"
            """);

        var optimized = optimizedPlan(plan);
        var limit = as(optimized, LimitExec.class);
        var exchange = asRemoteExchange(limit.child());
        var project = as(exchange.child(), ProjectExec.class);
        var extract = as(project.child(), FieldExtractExec.class);
        var source = source(extract.child());

        var bq = as(source.query(), BoolQueryBuilder.class);
        assertThat(bq.must().size(), is(2));
        var bq1 = as(bq.must().get(0), BoolQueryBuilder.class);
        assertThat(bq1.mustNot().size(), is(1));
        var tq1 = as(bq1.mustNot().get(0), TermQueryBuilder.class);
        assertThat(bq.must().size(), is(2));
        assertThat(tq1.fieldName(), is("_tier"));
        assertThat(tq1.value(), is("data_hot"));
        var bq2 = as(bq.must().get(1), BoolQueryBuilder.class);
        assertThat(bq2.mustNot().size(), is(1));
        var tq2 = as(bq2.mustNot().get(0), TermQueryBuilder.class);
        assertThat(tq2.fieldName(), is("_tier"));
        assertThat(tq2.value(), is("data_warm"));
    }

    /*
     * LimitExec[1000[INTEGER],...]
     * \_ExchangeExec[[...],false]
     *   \_ProjectExec[[_meta_field{f}#1816, ..., _tier{m}#1808]]
     *     \_FieldExtractExec[_meta_field{f}#1816, ...]<[],[]>
     *       \_EsQueryExec[test], query={"wildcard":{"_tier":{"wildcard":"data_*","boost":0.0}}}
     */
    public void testPushDownMetadataTierInWildcard() {
        assumeTrue("_tier metadata only available in snapshot builds", Build.current().isSnapshot());
        var plan = physicalPlan("""
            from test metadata _tier
            | where _tier like "data_*"
            """);

        var optimized = optimizedPlan(plan);
        var limit = as(optimized, LimitExec.class);
        var exchange = asRemoteExchange(limit.child());
        var project = as(exchange.child(), ProjectExec.class);
        var extract = as(project.child(), FieldExtractExec.class);
        var source = source(extract.child());

        var tq = as(source.query(), WildcardQueryBuilder.class);
        assertThat(tq.fieldName(), is("_tier"));
        assertThat(tq.value(), is("data_*"));
    }

    public void testDontPushDownMetadataVersionAndId() {
        for (var t : List.of(tuple("_version", "2"), tuple("_id", "\"2\""))) {
            var plan = physicalPlan("from test metadata " + t.v1() + " | where " + t.v1() + " == " + t.v2());

            var optimized = optimizedPlan(plan);
            var limit = as(optimized, LimitExec.class);
            var exchange = asRemoteExchange(limit.child());
            var project = as(exchange.child(), ProjectExec.class);
            var extract = as(project.child(), FieldExtractExec.class);
            limit = as(extract.child(), LimitExec.class);
            var filter = as(limit.child(), FilterExec.class);

            assertThat(filter.condition(), instanceOf(Equals.class));
            assertThat(((Equals) filter.condition()).left(), instanceOf(MetadataAttribute.class));
            var metadataAttribute = (MetadataAttribute) ((Equals) filter.condition()).left();
            assertThat(metadataAttribute.name(), is(t.v1()));

            extract = as(filter.child(), FieldExtractExec.class);
            var source = source(extract.child());
        }
    }

    public void testNoTextFilterPushDown() {
        var plan = physicalPlan("""
            from test
            | where gender == "M"
            """);

        var optimized = optimizedPlan(plan);
        var limit = as(optimized, LimitExec.class);
        var exchange = asRemoteExchange(limit.child());
        var project = as(exchange.child(), ProjectExec.class);
        var extract = as(project.child(), FieldExtractExec.class);
        var limit2 = as(extract.child(), LimitExec.class);
        var filter = as(limit2.child(), FilterExec.class);
        var extract2 = as(filter.child(), FieldExtractExec.class);
        var source = source(extract2.child());
        assertNull(source.query());
    }

    /** A field with doc values and no index is searched through its doc values, so a filter on it is pushed. */
    public void testNonIndexedFieldWithDocValuesFilterPushDown() {
        var plan = physicalPlan("""
            from test
            | where long_noidx == 1
            """);

        var optimized = optimizedPlan(plan, statsWithIndexedFields());
        var limit = as(optimized, LimitExec.class);
        var exchange = asRemoteExchange(limit.child());
        var project = as(exchange.child(), ProjectExec.class);
        var extract = as(project.child(), FieldExtractExec.class);
        var source = as(extract.child(), EsQueryExec.class);
        var qb = as(source.query(), SingleValueQuery.Builder.class);
        assertThat(qb.field(), equalTo("long_noidx"));
    }

    public void testTextWithRawFilterPushDown() {
        var plan = physicalPlan("""
            from test
            | where job == "foo"
            """);

        var optimized = optimizedPlan(plan);
        var limit = as(optimized, LimitExec.class);
        var exchange = asRemoteExchange(limit.child());
        var project = as(exchange.child(), ProjectExec.class);
        var extract = as(project.child(), FieldExtractExec.class);
        var source = as(extract.child(), EsQueryExec.class);
        var qb = as(source.query(), SingleValueQuery.Builder.class);
        assertThat(qb.field(), equalTo("job.raw"));
    }

    public void testNoTextSortPushDown() {
        var plan = physicalPlan("""
            from test
            | sort gender
            """);

        var optimized = optimizedPlan(plan);
        var topN = as(optimized, TopNExec.class);
        var exchange = as(topN.child(), ExchangeExec.class);
        var project = as(exchange.child(), ProjectExec.class);
        var extract = as(project.child(), FieldExtractExec.class);
        var topN2 = as(extract.child(), TopNExec.class);
        var extract2 = as(topN2.child(), FieldExtractExec.class);
        var source = source(extract2.child());
        assertNull(source.sorts());
    }

    /** A field with doc values and no index sorts on its doc values, so a sort on it is pushed. */
    public void testNonIndexedFieldWithDocValuesSortPushDown() {
        var plan = physicalPlan("""
            from test
            | sort long_noidx
            """);

        var optimized = optimizedPlan(plan, statsWithIndexedFields());
        var topN = as(optimized, TopNExec.class);
        var exchange = as(topN.child(), ExchangeExec.class);
        var project = as(exchange.child(), ProjectExec.class);
        var extract = as(project.child(), FieldExtractExec.class);
        var source = as(extract.child(), EsQueryExec.class);
        assertThat(source.sorts().size(), equalTo(1));
        assertThat(source.sorts().get(0).field().name(), equalTo("long_noidx"));
    }

    public void testTextWithRawSortPushDown() {
        var plan = physicalPlan("""
            from test
            | sort job
            """);

        var optimized = optimizedPlan(plan);
        var topN = as(optimized, TopNExec.class);
        var exchange = as(topN.child(), ExchangeExec.class);
        var project = as(exchange.child(), ProjectExec.class);
        var extract = as(project.child(), FieldExtractExec.class);
        var source = as(extract.child(), EsQueryExec.class);
        assertThat(source.sorts().size(), equalTo(1));
        assertThat(source.sorts().get(0).field().name(), equalTo("job.raw"));
    }

    public void testFieldExtractForTextAndSubfield() {
        var plan = physicalPlan("""
            from test
            | keep job*
            """);

        var project = as(plan, ProjectExec.class);
        assertThat(Expressions.names(project.projections()), contains("job", "job.raw"));
    }

    public void testFieldExtractWithoutSourceAttributes() {
        PhysicalPlan verifiedPlan = optimizedPlan(physicalPlan("""
            from test
            | where round(emp_no) > 10
            """));
        // Transform the verified plan so that it is invalid (i.e. no source attributes)
        var badPlan = verifiedPlan.transformDown(
            EsQueryExec.class,
            node -> new EsSourceExec(node.source(), node.indexPattern(), IndexMode.STANDARD, List.of(), node.query())
        );

        var e = expectThrows(VerificationException.class, () -> testData.physicalOptimizer().verify(badPlan, verifiedPlan.output()));
        assertThat(
            e.getMessage(),
            containsString(
                "Need to add field extractor for [[emp_no]] but cannot detect source attributes from node [EsSourceExec[test][]]"
            )
        );
    }

    public void testVerifierOnMissingReferences() {
        var plan = physicalPlan("""
            from test
            | stats s = sum(salary) by emp_no
            | where emp_no > 10
            """);
        final var planBeforeModification = plan;
        plan = plan.transformUp(
            AggregateExec.class,
            a -> new AggregateExec(
                a.source(),
                a.child(),
                a.groupings(),
                List.of(), // remove the aggs (and thus the groupings) entirely
                a.getMode(),
                a.intermediateAttributes(),
                a.estimatedRowSize()
            )
        );
        final var finalPlan = plan;
        var e = expectThrows(
            IllegalStateException.class,
            () -> testData.physicalOptimizer().verify(finalPlan, planBeforeModification.output())
        );
        assertThat(e.getMessage(), containsString(" > 10[INTEGER]]] optimized incorrectly due to missing references [emp_no{f}#"));
    }

    public void testVerifierOnMissingReferencesWithBinaryPlans() throws Exception {
        // Do not assert serialization:
        // This will have a LookupJoinExec, which is not serializable because it doesn't leave the coordinator.
        var plan = physicalPlanNoSerializationCheck("""
              FROM test
            | RENAME languages AS language_code
            | SORT language_code
            | LOOKUP JOIN languages_lookup ON language_code
            """);

        var planWithInvalidJoinLeftSide = plan.transformUp(LookupJoinExec.class, join -> join.replaceChildren(join.right(), join.right()));

        var e = expectThrows(
            IllegalStateException.class,
            () -> testData.physicalOptimizer().verify(planWithInvalidJoinLeftSide, plan.output())
        );
        assertThat(e.getMessage(), containsString(" optimized incorrectly due to missing references from left hand side [languages"));

        var planWithInvalidJoinRightSide = plan.transformUp(
            LookupJoinExec.class,
            // LookupJoinExec.rightReferences() is currently EMPTY (hack); use a HashJoinExec instead.
            join -> new HashJoinExec(
                join.source(),
                join.left(),
                join.left(),
                join.leftFields(),
                join.rightFields(),
                join.output(),
                JoinTypes.LEFT,
                false
            )
        );

        e = expectThrows(
            IllegalStateException.class,
            () -> testData.physicalOptimizer().verify(planWithInvalidJoinRightSide, plan.output())
        );
        assertThat(e.getMessage(), containsString(" optimized incorrectly due to missing references from right hand side [language_code"));
        assertWarnings(
            "No limit defined, adding default limit of [1000]",
            "Line 3:3: SORT is followed by a LOOKUP JOIN which does not preserve order; "
                + "add another SORT after the LOOKUP JOIN if order is required"
        );
    }

    public void testVerifierOnDuplicateOutputAttributes() {
        var plan = physicalPlan("""
            from test
            | stats s = sum(salary) by emp_no
            | where emp_no > 10
            """);
        final var planBeforeModification = plan;
        plan = plan.transformUp(AggregateExec.class, a -> {
            List<Attribute> intermediates = new ArrayList<>(a.intermediateAttributes());
            intermediates.add(intermediates.get(0));
            return new AggregateExec(
                a.source(),
                a.child(),
                a.groupings(),
                a.aggregates(),
                AggregatorMode.INTERMEDIATE,  // FINAL would deduplicate aggregates()
                intermediates,
                a.estimatedRowSize()
            );
        });
        final var finalPlan = plan;
        var e = expectThrows(
            IllegalStateException.class,
            () -> testData.physicalOptimizer().verify(finalPlan, planBeforeModification.output())
        );
        assertThat(
            e.getMessage(),
            containsString("Plan [LimitExec[1000[INTEGER],null]] optimized incorrectly due to duplicate output attribute emp_no{f}#")
        );
    }

    public void testProjectAwayColumns() {
        var rule = new ProjectAwayColumns();

        // FROM test | limit 10000
        //
        // as physical plan:
        //
        // LimitExec[10000[INTEGER]]
        // \_ExchangeExec[[],false]
        // \_FragmentExec[filter=null, estimatedRowSize=0, reducer=[], fragment=[<>
        // EsRelation[test][some_field1{f}#2, some_field2{f}#3]<>]]

        var esField = List.of(
            new EsField("some_field1", DataType.KEYWORD, Map.of(), true, EsField.TimeSeriesFieldType.NONE),
            new EsField("some_field2", DataType.KEYWORD, Map.of(), true, EsField.TimeSeriesFieldType.NONE)
        );
        var index = EsIndexGenerator.esIndex("test", esField.stream().collect(Collectors.toMap(EsField::getName, Function.identity())));
        var relation = new EsRelation(
            Source.EMPTY,
            index.name(),
            IndexMode.STANDARD,
            Map.of(),
            Map.of(),
            index.indexProperties(),
            esField.stream().map(field -> (Attribute) new FieldAttribute(Source.EMPTY, null, null, field.getName(), field)).toList()
        );
        Attribute some_field1 = relation.output().get(0);
        Attribute some_field2 = relation.output().get(1);
        FragmentExec fragment = new FragmentExec(relation);
        ExchangeExec exchange = new ExchangeExec(Source.EMPTY, fragment);
        LimitExec limitThenFragment = new LimitExec(
            Source.EMPTY,
            exchange,
            new Literal(Source.EMPTY, 10000, DataType.INTEGER),
            randomIntBetween(0, 1024)
        );

        // All the relation's fields are required.
        PhysicalPlan plan = rule.apply(limitThenFragment);
        Project project = as(
            as(as(as(plan, LimitExec.class).child(), ExchangeExec.class).child(), FragmentExec.class).fragment(),
            Project.class
        );
        assertThat(project.projections(), containsInAnyOrder(some_field1, some_field2));

        // FROM test | limit 10000 | keep some_field1
        ProjectExec projectLimitThenFragment = new ProjectExec(Source.EMPTY, limitThenFragment, List.of(some_field1));
        plan = rule.apply(projectLimitThenFragment);
        project = as(
            as(as(as(as(plan, ProjectExec.class).child(), LimitExec.class).child(), ExchangeExec.class).child(), FragmentExec.class)
                .fragment(),
            Project.class
        );
        assertThat(project.projections(), contains(some_field1));

        // FROM test | limit 10000 | eval x = to_lower(some_field1)
        Alias x = new Alias(Source.EMPTY, "x", new ToLower(Source.EMPTY, some_field1, config));
        EvalExec evalLimitThenFragment = new EvalExec(Source.EMPTY, limitThenFragment, List.of(x));
        plan = rule.apply(evalLimitThenFragment);
        project = as(
            as(as(as(as(plan, EvalExec.class).child(), LimitExec.class).child(), ExchangeExec.class).child(), FragmentExec.class)
                .fragment(),
            Project.class
        );
        assertThat(project.projections(), containsInAnyOrder(some_field1, some_field2));

        // FROM test | limit 10000 | eval x = to_lower(some_field1) | keep x
        ProjectExec projectEvalLimitThenFragment = new ProjectExec(Source.EMPTY, evalLimitThenFragment, List.of(x.toAttribute()));
        plan = rule.apply(projectEvalLimitThenFragment);
        project = as(
            as(
                as(as(as(as(plan, ProjectExec.class).child(), EvalExec.class).child(), LimitExec.class).child(), ExchangeExec.class)
                    .child(),
                FragmentExec.class
            ).fragment(),
            Project.class
        );
        assertThat(project.projections(), contains(some_field1));

        // FROM test | limit 10000 | rename some_field1 as some_field2
        ProjectExec renameLimitThenFragment = new ProjectExec(
            Source.EMPTY,
            limitThenFragment,
            List.of(new Alias(Source.EMPTY, some_field2.name(), some_field1))
        );
        plan = rule.apply(renameLimitThenFragment);
        project = as(
            as(as(as(as(plan, ProjectExec.class).child(), LimitExec.class).child(), ExchangeExec.class).child(), FragmentExec.class)
                .fragment(),
            Project.class
        );
        assertThat(project.projections(), contains(some_field1));

        // FROM test | limit 10000 | eval x = to_lower(some_field1), y = to_upper(x) | keep y
        Alias y = new Alias(Source.EMPTY, "y", new ToUpper(Source.EMPTY, x.toAttribute(), config));
        EvalExec evalTwiceLimitThenFragment = new EvalExec(Source.EMPTY, limitThenFragment, List.of(x, y));
        ProjectExec projectEvalTwiceLimitThenFragment = new ProjectExec(Source.EMPTY, evalTwiceLimitThenFragment, List.of(y.toAttribute()));
        plan = rule.apply(projectEvalTwiceLimitThenFragment);
        project = as(
            as(
                as(as(as(as(plan, ProjectExec.class).child(), EvalExec.class).child(), LimitExec.class).child(), ExchangeExec.class)
                    .child(),
                FragmentExec.class
            ).fragment(),
            Project.class
        );
        assertThat(project.projections(), contains(some_field1));
    }

    /**
     * Expects
     * ProjectExec[[avg(emp_no){r}#3]]
     * \_EvalExec[[$$SUM$avg(emp_no)$0{r:s}#14 / $$COUNT$avg(emp_no)$1{r:s}#15 AS avg(emp_no)]]
     *   \_LimitExec[1000[INTEGER]]
     *     \_AggregateExec[[],[SUM(emp_no{f}#4) AS $$SUM$avg(emp_no)$0, COUNT(emp_no{f}#4) AS $$COUNT$avg(emp_no)$1],FINAL,[sum{r}#16, seen{
     * r}#17, count{r}#18, seen{r}#19],24]
     *       \_ExchangeExec[[sum{r}#16, seen{r}#17, count{r}#18, seen{r}#19],true]
     *         \_AggregateExec[[],[SUM(emp_no{f}#4) AS $$SUM$avg(emp_no)$0, COUNT(emp_no{f}#4) AS $$COUNT$avg(emp_no)$1],INITIAL,[sum{r}#37,
     *           seen{r}#38, count{r}#39, seen{r}#40],16]
     *           \_FieldExtractExec[emp_no{f}#4]
     *             \_EsQueryExec[test], indexMode[standard], query[{"exists":{"field":"emp_no","boost":1.0}}][_doc{f}#41], limit[], sort[]
     *               estimatedRowSize[8]
     */
    public void testProjectAwayColumnsDoesNothingForPipelineBreakingAggs() {
        var plan = optimizedPlan(physicalPlan("""
            from test
            | stats avg(emp_no)
            """));

        ProjectExec project = as(plan, ProjectExec.class);
        EvalExec eval = as(project.child(), EvalExec.class);
        LimitExec limit = as(eval.child(), LimitExec.class);
        AggregateExec finalAgg = as(limit.child(), AggregateExec.class);
        ExchangeExec exchange = as(finalAgg.child(), ExchangeExec.class);
        // No projection inserted here.
        AggregateExec initialAgg = as(exchange.child(), AggregateExec.class);
    }

    /**
     * Expects
     * ProjectExec[[x{r}#3]]
     * \_EvalExec[[1[INTEGER] AS x]]
     *   \_LimitExec[10000[INTEGER]]
     *     \_ExchangeExec[[],false]
     *       \_ProjectExec[[&lt;all-fields-projected&gt;{r}#12]]
     *         \_EvalExec[[null[NULL] AS &lt;all-fields-projected&gt;]]
     *           \_EsQueryExec[test], query[{"esql_single_value":{"field":"emp_no","next":{"range":{"emp_no":{"gt":10,"boost":1.0}}}}}]
     *            [_doc{f}#13], limit[10000], sort[] estimatedRowSize[8]
     */
    public void testProjectAwayAllColumnsWhenOnlyTheCountMatters() {
        var plan = optimizedPlan(physicalPlan("""
            from test
            | where emp_no > 10
            | eval x = 1
            | keep x
            """));

        var project = as(plan, ProjectExec.class);
        var eval = as(project.child(), EvalExec.class);
        var limit = as(eval.child(), LimitExec.class);
        var exchange = as(limit.child(), ExchangeExec.class);
        var nullField = "<all-fields-projected>";
        project = as(exchange.child(), ProjectExec.class);
        assertThat(Expressions.names(project.projections()), contains(nullField));
        eval = as(project.child(), EvalExec.class);
        assertThat(Expressions.names(eval.fields()), contains(nullField));
        var source = source(eval.child());
        assertThat(Expressions.names(source.attrs()), contains("_doc"));
    }

    /**
     * Expects
     *
     * LimitExec[10000[INTEGER]]
     * \_AggregateExec[[],[COUNT([2a][KEYWORD]) AS count(*)],SINGLE,[count{r}#13, seen{r}#14],8]
     *     \_LimitExec[10[INTEGER]]
     *       \_ExchangeExec[[&lt;all-fields-projected&gt;{r:s}#28],false]
     *         \_ProjectExec[[&lt;all-fields-projected&gt;{r:s}#28]]
     *           \_EvalExec[[null[NULL] AS &lt;all-fields-projected&gt;]]
     *             \_EsQueryExec[test], indexMode[standard], query[][_doc{f}#29], limit[10], sort[] estimatedRowSize[4]
     */
    public void testProjectAwayAllColumnsWhenOnlyTheCountMattersInStats() {
        var plan = optimizedPlan(physicalPlan("""
            from test
            | limit 10
            | stats count(*)
            """));

        var limit = as(plan, LimitExec.class);
        var agg = as(limit.child(), AggregateExec.class);
        assertThat(agg.getMode(), equalTo(SINGLE));
        var limit10 = as(agg.child(), LimitExec.class);

        var exchange = as(limit10.child(), ExchangeExec.class);
        var project = as(exchange.child(), ProjectExec.class);
        var eval = as(project.child(), EvalExec.class);
        EsQueryExec esQuery = as(eval.child(), EsQueryExec.class);

        var nullField = "<all-fields-projected>";
        assertThat(Expressions.names(project.projections()), contains(nullField));
        assertThat(Expressions.names(eval.fields()), contains(nullField));
        assertThat(Expressions.names(esQuery.attrs()), contains("_doc"));
    }

    /**
     * The subquery branch is a bare relation once the analyzer strips its wrapper, so the union is a direct-leaf shape
     * and {@code PushAggregateThroughUnionAll} splits the count into per-branch partials that compile to Lucene-level
     * {@code EsStatsQueryExec} counts, summed by the combiner aggregate above the merge.
     * {@snippet lang="text":
     * LimitExec[1000[INTEGER],8]
     * \_AggregateExec[[],[SUM($$partial$$count(){r$}#4,...) AS count()#3],SINGLE,[$$count()$sum{r}#9, $$count()$seen{r}#10],8]
     *   \_MergeExec[[$$partial$$count(){r$}#4],UNION]
     *     |_AggregateExec[[],[COUNT(*[KEYWORD],...) AS $$partial$$count()#4],FINAL,...]
     *     | \_ExchangeExec[[$$partial$$count()$count{r}#5, $$partial$$count()$seen{r}#6],true]
     *     |   \_EsStatsQueryExec[no_fields_index], stats[BasicStat[name=*, type=COUNT, query=null]], ...]
     *     \_AggregateExec[[],[COUNT(*[KEYWORD],...) AS $$partial$$count()#4],FINAL,...]
     *       \_ExchangeExec[[$$partial$$count()$count{r}#7, $$partial$$count()$seen{r}#8],true]
     *         \_EsStatsQueryExec[no_fields_index], stats[BasicStat[name=*, type=COUNT, query=null]], ...]
     * }
     */
    public void testProjectAwayColumnsWithSubqueryCount() {
        for (String count : List.of("count()", "count(*)", "count(1)")) {
            String query = LoggerMessageFormat.format(null, """
                FROM no_fields_index, (FROM no_fields_index)
                | STATS {}
                """, count);
            var plan = optimizedPlan(physicalPlan(query, testData, false));

            LimitExec limit = as(plan, LimitExec.class);
            AggregateExec agg = as(limit.child(), AggregateExec.class);
            MergeExec merge = as(agg.child(), MergeExec.class);
            // The single merged column is the per-branch partial count, summed by the combiner aggregate above.
            assertEquals(1, merge.output().size());
            assertEquals(2, merge.children().size());

            for (PhysicalPlan child : merge.children()) {
                AggregateExec partial = as(child, AggregateExec.class);
                ExchangeExec exchange = as(partial.child(), ExchangeExec.class);
                EsStatsQueryExec statsQuery = as(exchange.child(), EsStatsQueryExec.class);
                var stat = as(statsQuery.stat(), EsStatsQueryExec.BasicStat.class);
                assertThat(stat.type(), is(EsStatsQueryExec.StatsType.COUNT));
            }
        }
    }

    /**
     * LimitExec[1000[INTEGER],336]
     * \_MvExpandExec[foo_1{r}#4236,foo_1{r}#4253]
     *   \_TopNExec[[Order[emp_no{f}#4242,ASC,LAST]],1000[INTEGER],336]
     *     \_ExchangeExec[[_meta_field{f}#4248, emp_no{f}#4242, first_name{f}#4243, gender{f}#4244, hire_date{f}#4249, job{f}#4250, job.
     * raw{f}#4251, languages{f}#4245, last_name{f}#4246, long_noidx{f}#4252, salary{f}#4247, foo_1{r}#4236, foo_2{r}#4238],
     * false]
     *       \_ProjectExec[[_meta_field{f}#4248, emp_no{f}#4242, first_name{f}#4243, gender{f}#4244, hire_date{f}#4249, job{f}#4250, job.
     * raw{f}#4251, languages{f}#4245, last_name{f}#4246, long_noidx{f}#4252, salary{f}#4247, foo_1{r}#4236, foo_2{r}#4238]]
     *         \_FieldExtractExec[_meta_field{f}#4248, emp_no{f}#4242, first_name{f}#..]&lt;[],[]&gt;
     *           \_EvalExec[[1[INTEGER] AS foo_1#4236, 1[INTEGER] AS foo_2#4238]]
     *             \_EsQueryExec[test], indexMode[standard], query[][_doc{f}#4268], limit[1000], sort[[FieldSort[field=emp_no{f}#4242,
     *             direction=ASC, nulls=LAST]]] estimatedRowSize[352]
     */
    public void testProjectAwayMvExpandColumnOrder() {
        var plan = optimizedPlan(physicalPlan("""
            from test
            | eval foo_1 = 1, foo_2 = 1
            | sort emp_no
            | mv_expand foo_1
            """));
        var limit = as(plan, LimitExec.class);
        var mvExpand = as(limit.child(), MvExpandExec.class);
        var topN = as(mvExpand.child(), TopNExec.class);
        var exchange = as(topN.child(), ExchangeExec.class);
        var project = as(exchange.child(), ProjectExec.class);

        assertThat(
            Expressions.names(project.projections()),
            containsInRelativeOrder(
                "_meta_field",
                "emp_no",
                "first_name",
                "gender",
                "hire_date",
                "job",
                "job.raw",
                "languages",
                "last_name",
                "long_noidx",
                "salary",
                "foo_1",
                "foo_2"
            )
        );
        var fieldExtract = as(project.child(), FieldExtractExec.class);
        var eval = as(fieldExtract.child(), EvalExec.class);
        EsQueryExec esQuery = as(eval.child(), EsQueryExec.class);
    }

    /**
     * ProjectExec[[a{r}#5]]
     * \_EvalExec[[__a_SUM@81823521{r}#15 / __a_COUNT@31645621{r}#16 AS a]]
     *   \_LimitExec[10000[INTEGER]]
     *     \_AggregateExec[[],[SUM(salary{f}#11) AS __a_SUM@81823521, COUNT(salary{f}#11) AS __a_COUNT@31645621],SINGLE,24]
     *         \_LimitExec[10[INTEGER]]
     *           \_ExchangeExec[[],false]
     *             \_ProjectExec[[salary{f}#11]]
     *               \_FieldExtractExec[salary{f}#11]
     *                 \_EsQueryExec[test], query[][_doc{f}#17], limit[10], sort[] estimatedRowSize[8]
     */
    public void testAvgSurrogateFunctionAfterRenameAndLimit() {
        var plan = optimizedPlan(physicalPlan("""
            from test
            | limit 10
            | rename first_name as FN
            | stats a = avg(salary)
            """));

        var project = as(plan, ProjectExec.class);
        var eval = as(project.child(), EvalExec.class);
        var limit = as(eval.child(), LimitExec.class);
        assertThat(limit.limit(), instanceOf(Literal.class));
        assertThat(limit.limit().fold(FoldContext.small()), equalTo(10000));
        var agg = as(limit.child(), AggregateExec.class);
        assertThat(agg.getMode(), equalTo(SINGLE));
        limit = as(agg.child(), LimitExec.class);
        assertThat(limit.limit(), instanceOf(Literal.class));
        assertThat(limit.limit().fold(FoldContext.small()), equalTo(10));

        var exchange = as(limit.child(), ExchangeExec.class);
        project = as(exchange.child(), ProjectExec.class);
        var expectedFields = List.of("salary");
        assertThat(Expressions.names(project.projections()), is(expectedFields));
        var fieldExtract = as(project.child(), FieldExtractExec.class);
        assertThat(Expressions.names(fieldExtract.attributesToExtract()), is(expectedFields));
        var source = source(fieldExtract.child());
        assertThat(source.limit().fold(FoldContext.small()), equalTo(10));
    }

    /**
     * Expects
     * LimitExec[1000[INTEGER]]
     * \_AggregateExec[[languages{f}#9],[MIN(salary{f}#11) AS m, languages{f}#9],FINAL,8]
     *   \_ExchangeExec[[languages{f}#9, min{r}#16, seen{r}#17],true]
     *     \_LocalSourceExec[[languages{f}#9, min{r}#16, seen{r}#17],EMPTY]
     */
    public void testAggToLocalRelationOnDataNode() {
        var plan = physicalPlan("""
            from test
            | where first_name is not null
            | stats m = min(salary) by languages
            """);

        var stats = new EsqlTestUtils.TestSearchStats() {
            @Override
            public boolean exists(FieldAttribute.FieldName field) {
                return "salary".equals(field.string());
            }
        };
        var optimized = optimizedPlan(plan, stats);

        var limit = as(optimized, LimitExec.class);
        var aggregate = as(limit.child(), AggregateExec.class);
        assertThat(aggregate.groupings(), hasSize(1));
        assertThat(aggregate.estimatedRowSize(), equalTo(Long.BYTES));

        var exchange = asRemoteExchange(aggregate.child());
        var localSourceExec = as(exchange.child(), LocalSourceExec.class);
        assertThat(Expressions.names(localSourceExec.output()), contains("languages", "$$m$min", "$$m$seen"));
    }

    /**
     * Expects
     * intermediate plan
     * <code>
     * LimitExec[1000[INTEGER]]
     * \_AggregateExec[[],[COUNT(emp_no{f}#6) AS c],FINAL,null]
     *   \_ExchangeExec[[count{r}#16, seen{r}#17],true]
     *     \_FragmentExec[filter=null, estimatedRowSize=0, fragment=[
     * Aggregate[[],[COUNT(emp_no{f}#6) AS c]]
     * \_Filter[emp_no{f}#6 > 10[INTEGER]]
     *   \_EsRelation[test][_meta_field{f}#12, emp_no{f}#6, first_name{f}#7, ge..]]]
     * </code>
     * and final plan is
     * <code>
     * LimitExec[1000[INTEGER]]
     * \_AggregateExec[[],[COUNT(emp_no{f}#6) AS c],FINAL,8]
     *   \_ExchangeExec[[count{r}#16, seen{r}#17],true]
     *     \_LocalSourceExec[[count{r}#16, seen{r}#17],[LongVectorBlock[vector=ConstantLongVector[positions=1, value=0]]]]
     * </code>
     */
    public void testPartialAggFoldingOutput() {
        var plan = physicalPlan("""
              from test
            | where emp_no > 10
            | stats c = count(emp_no)
            """);

        var stats = statsForMissingField("emp_no");
        var optimized = optimizedPlan(plan, stats);

        var limit = as(optimized, LimitExec.class);
        var agg = as(limit.child(), AggregateExec.class);
        var exchange = as(agg.child(), ExchangeExec.class);
        assertThat(Expressions.names(exchange.output()), contains("$$c$count", "$$c$seen"));
        var source = as(exchange.child(), LocalSourceExec.class);
        assertThat(Expressions.names(source.output()), contains("$$c$count", "$$c$seen"));
    }

    /**
     * Checks that when the folding happens on the coordinator, the intermediate agg state
     * are not used anymore.
     * <code>
     * Expects
     * LimitExec[10000[INTEGER]]
     * \_AggregateExec[[],[COUNT(emp_no{f}#5) AS c],FINAL,8]
     *   \_AggregateExec[[],[COUNT(emp_no{f}#5) AS c],PARTIAL,8]
     *     \_LimitExec[10[INTEGER]]
     *       \_ExchangeExec[[],false]
     *         \_ProjectExec[[emp_no{r}#5]]
     *           \_EvalExec[[null[INTEGER] AS emp_no]]
     *             \_EsQueryExec[test], query[][_doc{f}#26], limit[10], sort[] estimatedRowSize[8]
     * </code>
     */
    public void testGlobalAggFoldingOutput() {
        var plan = physicalPlan("""
              from test
            | limit 10
            | stats c = count(emp_no)
            """);

        var stats = statsForMissingField("emp_no");
        var optimized = optimizedPlan(plan, stats);

        var limit = as(optimized, LimitExec.class);
        var agg = as(limit.child(), AggregateExec.class);
        assertThat(agg.getMode(), equalTo(SINGLE));
        limit = as(agg.child(), LimitExec.class);
        var exchange = as(limit.child(), ExchangeExec.class);
        var project = as(exchange.child(), ProjectExec.class);
    }

    /**
     * Checks the folded aggregation preserves the intermediate output.
     * <code>
     * Expects
     * ProjectExec[[a{r}#5]]
     * \_EvalExec[[__a_SUM@734e2841{r}#16 / __a_COUNT@12536eab{r}#17 AS a]]
     *   \_LimitExec[1000[INTEGER]]
     *     \_AggregateExec[[],[SUM(emp_no{f}#6) AS __a_SUM@734e2841, COUNT(emp_no{f}#6) AS __a_COUNT@12536eab],FINAL,24]
     *       \_ExchangeExec[[sum{r}#18, seen{r}#19, count{r}#20, seen{r}#21],true]
     *         \_LocalSourceExec[[sum{r}#18, seen{r}#19, count{r}#20, seen{r}#21],[LongArrayBlock[positions=1, mvOrdering=UNORDERED,
     *         values=[0,
     * 0]], BooleanVectorBlock[vector=ConstantBooleanVector[positions=1, value=true]],
     *      LongVectorBlock[vector=ConstantLongVector[positions=1, value=0]],
     *      BooleanVectorBlock[vector=ConstantBooleanVector[positions=1, value=true]]]]
     * </code>
     */
    public void testPartialAggFoldingOutputForSyntheticAgg() {
        var plan = physicalPlan("""
              from test
            | where emp_no > 10
            | stats a = avg(emp_no)
            """);

        var stats = statsForMissingField("emp_no");
        var optimized = optimizedPlan(plan, stats);

        var project = as(optimized, ProjectExec.class);
        var eval = as(project.child(), EvalExec.class);
        var limit = as(eval.child(), LimitExec.class);
        var aggFinal = as(limit.child(), AggregateExec.class);
        assertThat(aggFinal.output(), hasSize(2));
        var exchange = as(aggFinal.child(), ExchangeExec.class);
        assertThat(
            Expressions.names(exchange.output()),
            contains("$$SUM$a$0$sum", "$$SUM$a$0$seen", "$$COUNT$a$1$count", "$$COUNT$a$1$seen")
        );
        var source = as(exchange.child(), LocalSourceExec.class);
        assertThat(
            Expressions.names(source.output()),
            contains("$$SUM$a$0$sum", "$$SUM$a$0$seen", "$$COUNT$a$1$count", "$$COUNT$a$1$seen")
        );
    }

    /**
     * Before local optimizations:
     * <code>
     * LimitExec[1000[INTEGER]]
     * \_AggregateExec[[],[SPATIALCENTROID(location{f}#9) AS centroid],FINAL,null]
     *   \_ExchangeExec[[xVal{r}#10, xDel{r}#11, yVal{r}#12, yDel{r}#13, count{r}#14],true]
     *     \_FragmentExec[filter=null, estimatedRowSize=0, fragment=[
     * Aggregate[[],[SPATIALCENTROID(location{f}#9) AS centroid]]
     * \_EsRelation[airports][abbrev{f}#5, location{f}#9, name{f}#6, scalerank{f}..]]]
     * </code>
     * After local optimizations:
     * <code>
     * LimitExec[1000[INTEGER]]
     * \_AggregateExec[[],[SPATIALCENTROID(location{f}#9) AS centroid],FINAL,50]
     *   \_ExchangeExec[[xVal{r}#10, xDel{r}#11, yVal{r}#12, yDel{r}#13, count{r}#14],true]
     *     \_AggregateExec[[],[SPATIALCENTROID(location{f}#9) AS centroid],PARTIAL,50]
     *       \_FilterExec[ISNOTNULL(location{f}#9)]
     *         \_FieldExtractExec[location{f}#9][location{f}#9]
     *           \_EsQueryExec[airports], query[][_doc{f}#26], limit[], sort[] estimatedRowSize[54]
     * </code>
     * Note the FieldExtractExec has 'location' set for stats: FieldExtractExec[location{f}#9][location{f}#9]
     * <p>
     * Also note that the type converting function is removed when it does not actually convert the type,
     * ensuring that ReferenceAttributes are not created for the same field, and the optimization can still work.
     */
    public void testSpatialTypesAndStatsCentroidUseDocValues() {
        for (String query : new String[] {
            "from airports | stats centroid = st_centroid_agg(location)",
            "from airports | stats centroid = st_centroid_agg(to_geopoint(location))",
            "from airports | eval location = to_geopoint(location) | stats centroid = st_centroid_agg(location)" }) {
            for (boolean withDocValues : new boolean[] { false, true }) {
                var testData = withDocValues ? airports : airportsNoDocValues;
                var fieldExtractPreference = withDocValues ? FieldExtractPreference.DOC_VALUES : FieldExtractPreference.NONE;
                var plan = physicalPlan(query.replace("airports", testData.index.name()), testData);

                var limit = as(plan, LimitExec.class);
                var agg = as(limit.child(), AggregateExec.class);
                // Before optimization the aggregation does not use doc-values
                assertAggregation(agg, "centroid", SpatialCentroid.class, GEO_POINT, FieldExtractPreference.NONE);

                var exchange = as(agg.child(), ExchangeExec.class);
                var fragment = as(exchange.child(), FragmentExec.class);
                var fAgg = as(fragment.fragment(), Aggregate.class);
                as(fAgg.child(), EsRelation.class);

                // Now optimize the plan and assert the aggregation uses doc-values
                var optimized = optimizedPlan(plan, testData.stats);
                limit = as(optimized, LimitExec.class);
                agg = as(limit.child(), AggregateExec.class);
                // Above the exchange (in coordinator) the aggregation is not using doc-values
                assertAggregation(agg, "centroid", SpatialCentroid.class, GEO_POINT, FieldExtractPreference.NONE);
                exchange = as(agg.child(), ExchangeExec.class);
                agg = as(exchange.child(), AggregateExec.class);
                // below the exchange (in data node) the aggregation is using doc-values
                assertAggregation(agg, "centroid", SpatialCentroid.class, GEO_POINT, fieldExtractPreference);
                assertChildIsGeoPointExtract(withDocValues ? agg : as(agg.child(), FilterExec.class), fieldExtractPreference);
            }
        }
    }

    /**
     * Before local optimizations:
     * <code>
     * LimitExec[1000[INTEGER]]
     *   \_AggregateExec[[],[SPATIALSTEXTENT(location{f}#48,true[BOOLEAN]) AS extent],FINAL,[minNegX{r}#52, minPosX{r}#53, maxNegX{r}#54,
     * maxPosX{r}#55, maxY{r}#56, minY{r}#57],null]
     *     \_ExchangeExec[[minNegX{r}#52, minPosX{r}#53, maxNegX{r}#54, maxPosX{r}#55, maxY{r}#56, minY{r}#57],true]
     *       \_FragmentExec[filter=null, estimatedRowSize=0, reducer=[], fragment=[
     * Aggregate[STANDARD,[],[SPATIALSTEXTENT(location{f}#48,true[BOOLEAN]) AS extent]]
     *         \_EsRelation[airports][abbrev{f}#44, city{f}#50, city_location{f}#51, coun..]]]
     * </code>
     * After local optimizations:
     * <code>
     * LimitExec[1000[INTEGER]]
     *   \_AggregateExec[[],[SPATIALSTEXTENT(location{f}#48,true[BOOLEAN]) AS extent],FINAL,[minNegX{r}#52, minPosX{r}#53, maxNegX{r}#54,
     * maxPosX{r}#55, maxY{r}#56, minY{r}#57],21]
     *     \_ExchangeExec[[minNegX{r}#52, minPosX{r}#53, maxNegX{r}#54, maxPosX{r}#55, maxY{r}#56, minY{r}#57],true]
     *       \_AggregateExec[[],[SPATIALSTEXTENT(location{f}#48,true[BOOLEAN]) AS extent],INITIAL,[
     * minNegX{r}#73, minPosX{r}#74, maxNegX{rb#75, maxPosX{r}#76, maxY{r}#77, minY{r}#78],21]
     *         \_FieldExtractExec[location{f}#48][location{f}#48]
     *           \_EsQueryExec[airports], indexMode[standard], query[{"exists":{"field":"location","boost":1.0}}][
     * _doc{f}#79], limit[], sort[] estimatedRowSize[25]
     * </code>
     * Note the FieldExtractExec has 'location' set for stats: FieldExtractExec[location{f}#9][location{f}#9]
     * <p>
     * Also note that the type converting function is removed when it does not actually convert the type,
     * ensuring that ReferenceAttributes are not created for the same field, and the optimization can still work.
     */
    public void testSpatialTypesAndStatsExtentUseDocValues() {
        for (String query : new String[] {
            "from airports | stats extent = st_extent_agg(location)",
            "from airports | stats extent = st_extent_agg(to_geopoint(location))",
            "from airports | eval location = to_geopoint(location) | stats extent = st_extent_agg(location)" }) {
            for (boolean withDocValues : new boolean[] { false, true }) {
                var fieldExtractPreference = withDocValues ? FieldExtractPreference.DOC_VALUES : FieldExtractPreference.NONE;
                var testData = withDocValues ? airports : airportsNoDocValues;
                var plan = physicalPlan(query.replace("airports", testData.index.name()), testData);

                var limit = as(plan, LimitExec.class);
                var agg = as(limit.child(), AggregateExec.class);
                // Before optimization the aggregation does not use doc-values
                assertAggregation(agg, "extent", SpatialExtent.class, GEO_POINT, FieldExtractPreference.NONE);

                var exchange = as(agg.child(), ExchangeExec.class);
                var fragment = as(exchange.child(), FragmentExec.class);
                var fAgg = as(fragment.fragment(), Aggregate.class);
                as(fAgg.child(), EsRelation.class);

                // Now optimize the plan and assert the aggregation uses doc-values
                var optimized = optimizedPlan(plan, testData.stats);
                limit = as(optimized, LimitExec.class);
                agg = as(limit.child(), AggregateExec.class);
                // Above the exchange (in coordinator) the aggregation is not using doc-values
                assertAggregation(agg, "extent", SpatialExtent.class, GEO_POINT, FieldExtractPreference.NONE);
                exchange = as(agg.child(), ExchangeExec.class);
                agg = as(exchange.child(), AggregateExec.class);
                // below the exchange (in data node) the aggregation is using doc-values
                assertAggregation(agg, "extent", SpatialExtent.class, GEO_POINT, fieldExtractPreference);
                assertChildIsGeoPointExtract(withDocValues ? agg : as(agg.child(), FilterExec.class), fieldExtractPreference);
            }
        }
    }

    /**
     * Before local optimizations:
     * <code>
     * LimitExec[1000[INTEGER]]
     * \_AggregateExec[[],[SPATIALEXTENT(location{f}#70,true[BOOLEAN]) AS extent, SPATIALCENTROID(location{f}#70,true[BOOLEAN]) AS cen
     * troid],FINAL,[...]]
     *   \_ExchangeExec[[...]]
     *     \_FragmentExec[filter=null, estimatedRowSize=0, reducer=[], fragment=[
     * Aggregate[STANDARD,[],[SPATIALEXTENT(location{f}#70,true[BOOLEAN]) AS extent, SPATIALCENTROID(location{f}#70,true[BOOLEAN]
     * ) AS centroid]]
     * \_EsRelation[airports][abbrev{f}#66, city{f}#72, city_location{f}#73, coun..]]]
     * </code>
     * After local optimizations:
     * <code>
     * LimitExec[1000[INTEGER]]
     * \_AggregateExec[[],[SPATIALEXTENT(location{f}#70,true[BOOLEAN]) AS extent, SPATIALCENTROID(location{f}#70,true[BOOLEAN]) AS cen
     * troid],FINAL,[...]]
     *   \_ExchangeExec[[...]]
     *     \_AggregateExec[[],[SPATIALEXTENT(location{f}#70,true[BOOLEAN]) AS extent, SPATIALCENTROID(location{f}#70,true[BOOLEAN]) AS cen
     * troid],INITIAL,[...]]
     *       \_FieldExtractExec[location{f}#70][location{f}#70],[]
     *         \_EsQueryExec[airports], indexMode[standard], query[{"exists":{"field":"location","boost":1.0}}][
     * _doc{f}#117], limit[], sort[] estimatedRowSize[25]
     * </code>
     * Note the FieldExtractExec has 'location' set for stats: FieldExtractExec[location{f}#9][location{f}#9]
     * <p>
     * Also note that the type converting function is removed when it does not actually convert the type,
     * ensuring that ReferenceAttributes are not created for the same field, and the optimization can still work.
     */
    public void testSpatialTypesAndStatsExtentAndCentroidUseDocValues() {
        for (String query : new String[] {
            "from airports | stats extent = st_extent_agg(location), centroid = st_centroid_agg(location)",
            "from airports | stats extent = st_extent_agg(location), centroid = st_centroid_agg(city_location)", }) {
            for (boolean withDocValues : new boolean[] { false, true }) {
                var fieldExtractPreference = withDocValues ? FieldExtractPreference.DOC_VALUES : FieldExtractPreference.NONE;
                var testData = withDocValues ? airports : airportsNoDocValues;
                var plan = physicalPlan(query.replace("airports", testData.index.name()), testData);

                var limit = as(plan, LimitExec.class);
                var agg = as(limit.child(), AggregateExec.class);
                // Before optimization the aggregation does not use doc-values
                assertAggregation(agg, "extent", SpatialExtent.class, GEO_POINT, FieldExtractPreference.NONE);

                var exchange = as(agg.child(), ExchangeExec.class);
                var fragment = as(exchange.child(), FragmentExec.class);
                var fAgg = as(fragment.fragment(), Aggregate.class);
                as(fAgg.child(), EsRelation.class);

                // Now optimize the plan and assert the aggregation uses doc-values
                var optimized = optimizedPlan(plan, testData.stats);
                limit = as(optimized, LimitExec.class);
                agg = as(limit.child(), AggregateExec.class);
                // Above the exchange (in coordinator) the aggregation is not using doc-values
                assertAggregation(agg, "extent", SpatialExtent.class, GEO_POINT, FieldExtractPreference.NONE);
                exchange = as(agg.child(), ExchangeExec.class);
                agg = as(exchange.child(), AggregateExec.class);
                // below the exchange (in data node) the aggregation is using doc-values
                assertAggregation(agg, "extent", SpatialExtent.class, GEO_POINT, fieldExtractPreference);
                assertChildIsGeoPointExtract(withDocValues ? agg : as(agg.child(), FilterExec.class), fieldExtractPreference);
            }
        }
    }

    /**
     * Before local optimizations:
     * <code>
     * LimitExec[1000[INTEGER],null]
     * \_AggregateExec[[grid{r}#5],[SPATIALCENTROID(location{f}#14,true[BOOLEAN],PT0S[TIME_DURATION]) AS centroid#9, grid{r}#5],FINAL,[g
     * rid{r}#5, $$centroid$xVal{r}#18, $$centroid$xDel{r}#19, $$centroid$yVal{r}#20, $$centroid$yDel{r}#21, $$centroid$count{r}#22],
     * null]
     *   \_ExchangeExec[[grid{r}#5, $$centroid$xVal{r}#18, $$centroid$xDel{r}#19, $$centroid$yVal{r}#20, $$centroid$yDel{r}#21, $$cent
     * roid$count{r}#22],true]
     *     \_FragmentExec[filter=null, estimatedRowSize=0, reducer=[], fragment=[
     *          Aggregate[[grid{r}#5],[SPATIALCENTROID(location{f}#14,true[BOOLEAN],PT0S[TIME_DURATION]) AS centroid#9, grid{r}#5]]
     *          \_Eval[[STGEOHASH(location{f}#14,2[INTEGER]) AS grid#5]]
     *          \_EsRelation[airports-no-doc-values][abbrev{f}#10, city{f}#16, city_location{f}#17, coun..]]
     *     ]
     * </code>
     *
     * After local optimizations:
     * <code>
     * LimitExec[1000[INTEGER],29]
     * \_AggregateExec[
     *     [grid{r}#5],
     *     [SPATIALCENTROID(location{f}#14,true[BOOLEAN],PT0S[TIME_DURATION]) AS centroid#9, grid{r}#5],
     *     FINAL,
     *     [grid{r}#5, $$centroid$xVal{r}#18, $$centroid$xDel{r}#19, $$centroid$yVal{r}#20, $$centroid$yDel{r}#21, $$centroid$count{r}#22],
     *     29]
     *   \_ExchangeExec[[grid{r}#5, $$centroid$xVal{r}#18, $$centroid$xDel{r}#19, $$centroid$yVal{r}#20, $$centroid$yDel{r}#21,
     *       $$centroid$count{r}#22],true]
     *     \_AggregateExec[
     *         [grid{r}#5]
     *         [SPATIALCENTROID(location{f}#14,true[BOOLEAN],PT0S[TIME_DURATION]) AS centroid#9, grid{r}#5],
     *         INITIAL,
     *         [grid{r}#5, $$centroid$xVal{r}#23, $$centroid$xDel{r}#24, $$centroid$yVal{r}#25, $$centroid$yDel{r}#26,
     *           $$centroid$count{r}#27],
     *         29]
     *       \_EvalExec[[STGEOHASH(location{f}#14,2[INTEGER]) AS grid#5]]
     *         \_FieldExtractExec[location{f}#14][location{f}#14],[]
     *           \_EsQueryExec[airports], indexMode[standard], [_doc{f}#28], limit[], sort[] estimatedRowSize[33]
     *               queryBuilderAndTags [[QueryBuilderAndTags[query=null, tags=[]]]]
     * </code>
     * Note the FieldExtractExec has 'location' set for stats: FieldExtractExec[location{f}#14][location{f}#14]
     * <p>
     * Also note that the type converting function is removed when it does not actually convert the type,
     * ensuring that ReferenceAttributes are not created for the same field, and the optimization can still work.
     * <p>
     * When location has doc-values the grid function is additionally fused into field loading, so the data node plan becomes
     * {@code AggregateExec -> FieldExtractExec[location (doc-values)] -> EvalExec[grid = $$location$ST_GEOHASH$..] ->
     * FieldExtractExec[$$location$ST_GEOHASH$..] -> EsQueryExec}.
     */
    public void testSpatialTypesAndStatsCentroidByGeoGridUseDocValues() {
        for (String grid : new String[] { "geohash", "geotile", "geohex" }) {
            var dataType = DataType.fromEs(grid);
            String query = "FROM airports | EVAL grid = st_" + grid + "(location, 2) | STATS centroid=ST_CENTROID_AGG(location) BY grid";
            for (boolean withDocValues : new boolean[] { false, true }) {
                var fieldExtractPreference = withDocValues ? FieldExtractPreference.DOC_VALUES : FieldExtractPreference.NONE;
                var testData = withDocValues ? airports : airportsNoDocValues;
                var plan = physicalPlan(query.replace("airports", testData.index.name()), testData);
                var optimized = optimizedPlan(plan, testData.stats);
                var limit = as(optimized, LimitExec.class);
                var agg = as(limit.child(), AggregateExec.class);
                // Above the exchange (in coordinator) the aggregation is not using doc-values
                assertAggregation(agg, "centroid", SpatialCentroid.class, GEO_POINT, FieldExtractPreference.NONE);
                assertThat(agg.groupings().size(), equalTo(1));
                var grouping = agg.groupings().getFirst();
                var attribute = as(grouping, ReferenceAttribute.class);
                assertThat(attribute.name(), equalTo("grid"));
                assertThat(grouping.dataType(), equalTo(dataType));
                var exchange = as(agg.child(), ExchangeExec.class);
                agg = as(exchange.child(), AggregateExec.class);
                // below the exchange (in data node) the aggregation is using doc-values.
                assertAggregation(agg, "centroid", SpatialCentroid.class, GEO_POINT, fieldExtractPreference);
                if (withDocValues) {
                    // The grid function is fused into field loading, so the EVAL no longer needs location: the centroid's doc-values
                    // extraction of location sits directly under the aggregation and the fused cell ids are loaded under the EVAL.
                    var locationExtract = as(agg.child(), FieldExtractExec.class);
                    assertThat(names(locationExtract.attributesToExtract()), is(List.of("location")));
                    assertThat(names(locationExtract.docValuesAttributes()), is(List.of("location")));
                    var evalExec = as(locationExtract.child(), EvalExec.class);
                    assertChildIsFusedGridExtract(evalExec, grid, 2);
                } else {
                    var evalExec = as(agg.child(), EvalExec.class);
                    var alias = as(evalExec.fields().getFirst(), Alias.class);
                    var spatialFunction = as(alias.child(), SpatialDocValuesFunction.class);
                    assertThat("Expected spatial function to evaluate location from source", spatialFunction.spatialDocValues(), is(false));
                    assertChildIsGeoPointExtract(evalExec, fieldExtractPreference);
                }
            }
        }
    }

    /**
     * Verifies the fix for https://github.com/elastic/elasticsearch/issues/141300.
     * When {@code TO_STRING(location)} is used in an EVAL alongside {@code ST_CENTROID_AGG(location)},
     * the doc-values extraction optimization must NOT be applied to {@code location}. Without the fix,
     * {@code SpatialDocValuesExtraction} would mark {@code location} for doc-values extraction (producing
     * a {@code LongBlock}), while {@code ToStringFromGeoPointEvaluator} expects a {@code BytesRefBlock},
     * causing a {@code ClassCastException} at runtime.
     */
    public void testSpatialToStringPreventsDocValuesExtraction() {
        // TO_STRING(location) in an EVAL combined with ST_CENTROID_AGG(location) in STATS must not
        // trigger doc-values extraction for location, even when doc-values are available.
        var query = """
            FROM airports
            | EVAL location_str = SUBSTRING(TO_STRING(location), 1, 5)
            | STATS centroid = ST_CENTROID_AGG(location) BY location_str""";

        var plan = physicalPlan(query, airports);
        var optimized = optimizedPlan(plan, airports.stats);
        var limit = as(optimized, LimitExec.class);
        var agg = as(limit.child(), AggregateExec.class);
        // Above the exchange (in coordinator) the aggregation is not using doc-values
        assertAggregation(agg, "centroid", SpatialCentroid.class, GEO_POINT, FieldExtractPreference.NONE);
        var exchange = as(agg.child(), ExchangeExec.class);
        agg = as(exchange.child(), AggregateExec.class);
        // Below the exchange (in data node) the aggregation must also NOT use doc-values,
        // because the location field is used in TO_STRING(location) which cannot handle LongBlock.
        assertAggregation(agg, "centroid", SpatialCentroid.class, GEO_POINT, FieldExtractPreference.NONE);
        var evalExec = as(agg.child(), EvalExec.class);
        // The FieldExtractExec must not extract location from doc-values
        assertChildIsGeoPointExtract(evalExec, FieldExtractPreference.NONE);
    }

    /**
     * Before local optimizations:
     * LimitExec[1000[INTEGER],null]
     * \_AggregateExec[[simplified{r}#5],[SPATIALEXTENT(location{f}#14,true[BOOLEAN],PT0S[TIME_DURATION]) AS extent#9, simplified{r}#5
     * ],FINAL,[simplified{r}#5, $$extent$top{r}#18, $$extent$bottom{r}#19, $$extent$negLeft{r}#20, $$extent$negRight{r
     * }#21, $$extent$posLeft{r}#22, $$extent$posRight{r}#23],null]
     *   \_ExchangeExec[[simplified{r}#5, $$extent$top{r}#18, $$extent$bottom{r}#19, $$extent$negLeft{r}#20, $$extent$negRight{r}#21,
     * $$extent$posLeft{r}#22, $$extent$posRight{r}#23],true]
     *     \_FragmentExec[filter=null, estimatedRowSize=0, reducer=[], fragment=[
     *          Aggregate[[simplified{r}#5],[SPATIALEXTENT(location{f}#14,true[BOOLEAN],PT0S[TIME_DURATION]) AS extent#9, simplified{r}#5]
     * ]
     * \_Eval[[STSIMPLIFY(location{f}#14,0.05[DOUBLE]) AS simplified#5]]
     *   \_EsRelation[airports-no-doc-values][abbrev{f}#10, city{f}#16, city_location{f}#17, coun..]]]
     *
     * After local optimizations:
     * <code>
     * LimitExec[1000[INTEGER],221]
     * \_AggregateExec[[simplified{r}#5],[SPATIALEXTENT(location{f}#14,true[BOOLEAN],PT0S[TIME_DURATION]) AS extent#9, simplified{r}#5
     * ],FINAL,[simplified{r}#5, $$extent$top{r}#18, $$extent$bottom{r}#19, $$extent$negLeft{r}#20, $$extent$negRight{r
     * }#21, $$extent$posLeft{r}#22, $$extent$posRight{r}#23],221]
     *   \_ExchangeExec[[simplified{r}#5, $$extent$top{r}#18, $$extent$bottom{r}#19, $$extent$negLeft{r}#20, $$extent$negRight{r}#21,
     * $$extent$posLeft{r}#22, $$extent$posRight{r}#23],true]
     *     \_AggregateExec[[simplified{r}#5],[SPATIALEXTENT(location{f}#14,true[BOOLEAN],PT0S[TIME_DURATION]) AS extent#9, simplified{r}#5
     * ],INITIAL,[simplified{r}#5, $$extent$top{r}#24, $$extent$bottom{r}#25, $$extent$negLeft{r}#26, $$extent$negRight
     * {r}#27, $$extent$posLeft{r}#28, $$extent$posRight{r}#29],221]
     *       \_EvalExec[[STSIMPLIFY(location{f}#14,0.05[DOUBLE]) AS simplified#5]]
     *         \_FieldExtractExec[location{f}#14][]
     *           \_EsQueryExec[airports-no-doc-values], indexMode[standard], [_doc{f}#30], limit[],
     *              sort[] estimatedRowSize[46] queryBuilderAndTags [[QueryBuilderAndTags[query=null, tags=[]]]]
     * </code>
     * Note the FieldExtractExec has 'location' set for stats: FieldExtractExec[location{f}#14][location{f}#14]
     * <p>
     * Also note that the type converting function is removed when it does not actually convert the type,
     * ensuring that ReferenceAttributes are not created for the same field, and the optimization can still work.
     */
    public void testSpatialSimplifyAndStatsExtentUseDocValues() {
        String query = """
            FROM airports
            | EVAL simplified = ST_SIMPLIFY(location, 0.05)
            | STATS extent = ST_EXTENT_AGG(location) BY simplified""";
        for (boolean withDocValues : new boolean[] { false, true }) {
            var fieldExtractPreference = withDocValues ? FieldExtractPreference.DOC_VALUES : FieldExtractPreference.NONE;
            var testData = withDocValues ? airports : airportsNoDocValues;
            var plan = physicalPlan(query.replace("airports", testData.index.name()), testData);
            var optimized = optimizedPlan(plan, testData.stats);
            var limit = as(optimized, LimitExec.class);
            var agg = as(limit.child(), AggregateExec.class);
            // Above the exchange (in coordinator) the aggregation is not using doc-values
            assertAggregation(agg, "extent", SpatialExtent.class, GEO_POINT, FieldExtractPreference.NONE);
            assertThat(agg.groupings().size(), equalTo(1));
            var exchange = as(agg.child(), ExchangeExec.class);
            agg = as(exchange.child(), AggregateExec.class);
            // below the exchange (in data node) the aggregation is using doc-values.
            assertAggregation(agg, "extent", SpatialExtent.class, GEO_POINT, fieldExtractPreference);
            var evalExec = as(agg.child(), EvalExec.class);
            var alias = as(evalExec.fields().getFirst(), Alias.class);
            var spatialFunction = as(alias.child(), SpatialDocValuesFunction.class);
            assertThat(
                "Expected spatial doc values to be used for spatial function",
                spatialFunction.spatialDocValues(),
                equalTo(withDocValues)
            );
            assertChildIsGeoPointExtract(evalExec, fieldExtractPreference);
        }
    }

    /**
     * Test that ST_BUFFER uses doc values, similarly to ST_SIMPLIFY above
     */
    public void testSpatialBufferAndStatsExtentUseDocValues() {
        String query = """
            FROM airports
            | EVAL buffered = ST_BUFFER(location, 0.05)
            | STATS extent = ST_EXTENT_AGG(location) BY buffered""";
        for (boolean withDocValues : new boolean[] { false, true }) {
            var fieldExtractPreference = withDocValues ? FieldExtractPreference.DOC_VALUES : FieldExtractPreference.NONE;
            var testData = withDocValues ? airports : airportsNoDocValues;
            var plan = physicalPlan(query.replace("airports", testData.index.name()), testData);
            var optimized = optimizedPlan(plan, testData.stats);
            var limit = as(optimized, LimitExec.class);
            var agg = as(limit.child(), AggregateExec.class);
            // Above the exchange (in coordinator) the aggregation is not using doc-values
            assertAggregation(agg, "extent", SpatialExtent.class, GEO_POINT, FieldExtractPreference.NONE);
            assertThat(agg.groupings().size(), equalTo(1));
            var exchange = as(agg.child(), ExchangeExec.class);
            agg = as(exchange.child(), AggregateExec.class);
            // below the exchange (in data node) the aggregation is using doc-values.
            assertAggregation(agg, "extent", SpatialExtent.class, GEO_POINT, fieldExtractPreference);
            var evalExec = as(agg.child(), EvalExec.class);
            var alias = as(evalExec.fields().getFirst(), Alias.class);
            var spatialFunction = as(alias.child(), SpatialDocValuesFunction.class);
            assertThat(
                "Expected spatial doc values to be used for spatial function",
                spatialFunction.spatialDocValues(),
                equalTo(withDocValues)
            );
            assertChildIsGeoPointExtract(evalExec, fieldExtractPreference);
        }
    }

    /**
     * Test that binary spatial geometry functions (ST_UNION, ST_INTERSECTION, ST_DIFFERENCE,
     * ST_SYMDIFFERENCE) receive doc-values for both arguments when both are geo_point fields
     * and a stats aggregation triggers doc-values extraction.
     */
    public void testSpatialBinaryGeometryFunctionsAndStatsUseDocValues() {
        for (String function : new String[] { "ST_UNION", "ST_INTERSECTION", "ST_DIFFERENCE", "ST_SYMDIFFERENCE" }) {
            String query = """
                FROM airports
                | EVAL result = FUNCTION(location, city_location)
                | STATS extent = ST_EXTENT_AGG(location) BY result
                """.replace("FUNCTION", function);
            for (boolean withDocValues : new boolean[] { false, true }) {
                var fieldExtractPreference = withDocValues ? FieldExtractPreference.DOC_VALUES : FieldExtractPreference.NONE;
                var testData = withDocValues ? airports : airportsNoDocValues;
                var plan = physicalPlan(query.replace("airports", testData.index.name()), testData);
                var optimized = optimizedPlan(plan, testData.stats);
                var limit = as(optimized, LimitExec.class);
                var agg = as(limit.child(), AggregateExec.class);
                // Above the exchange (in coordinator) the aggregation is not using doc-values
                assertAggregation(agg, "extent", SpatialExtent.class, GEO_POINT, FieldExtractPreference.NONE);
                assertThat(agg.groupings().size(), equalTo(1));
                var exchange = as(agg.child(), ExchangeExec.class);
                agg = as(exchange.child(), AggregateExec.class);
                // Below the exchange (in data node) the aggregation is using doc-values
                assertAggregation(agg, "extent", SpatialExtent.class, GEO_POINT, fieldExtractPreference);
                var evalExec = as(agg.child(), EvalExec.class);
                var alias = as(evalExec.fields().getFirst(), Alias.class);
                assertThat(alias.name(), equalTo("result"));
                var binaryFunction = as(alias.child(), BinarySpatialGeometryFunction.class);
                assertThat(function + ": expected leftDocValues=" + withDocValues, binaryFunction.leftDocValues(), equalTo(withDocValues));
                assertThat(
                    function + ": expected rightDocValues=" + withDocValues,
                    binaryFunction.rightDocValues(),
                    equalTo(withDocValues)
                );
                assertChildIsGeoPointExtract(evalExec, fieldExtractPreference);
            }
        }
    }

    /**
     * Test that when one of the binary spatial function's arguments (city_location) is used as
     * a grouping key in the STATS BY clause, it must survive to the coordinator and therefore
     * cannot be loaded from doc-values. Only the other argument (location) is consumed solely
     * by the aggregation and can use doc-values.
     */
    public void testSpatialBinaryGeometryFunctionsGroupByFieldNotDocValues() {
        for (String function : new String[] { "ST_UNION", "ST_INTERSECTION", "ST_DIFFERENCE", "ST_SYMDIFFERENCE" }) {
            String query = """
                FROM airports
                | EVAL result = FUNCTION(location, city_location)
                | STATS extent = ST_EXTENT_AGG(location) BY city_location, result
                """.replace("FUNCTION", function);
            for (boolean withDocValues : new boolean[] { false, true }) {
                var locationPreference = withDocValues ? FieldExtractPreference.DOC_VALUES : FieldExtractPreference.NONE;
                var testData = withDocValues ? airports : airportsNoDocValues;
                var plan = physicalPlan(query.replace("airports", testData.index.name()), testData);
                var optimized = optimizedPlan(plan, testData.stats);
                var limit = as(optimized, LimitExec.class);
                var agg = as(limit.child(), AggregateExec.class);
                assertAggregation(agg, "extent", SpatialExtent.class, GEO_POINT, FieldExtractPreference.NONE);
                var exchange = as(agg.child(), ExchangeExec.class);
                agg = as(exchange.child(), AggregateExec.class);
                // location uses doc-values for the aggregation; city_location does not (it's a grouping key)
                assertAggregation(agg, "extent", SpatialExtent.class, GEO_POINT, locationPreference);
                var evalExec = as(agg.child(), EvalExec.class);
                var alias = as(evalExec.fields().getFirst(), Alias.class);
                assertThat(alias.name(), equalTo("result"));
                var binaryFunction = as(alias.child(), BinarySpatialGeometryFunction.class);
                // location (left) can use doc-values since it's consumed by the aggregation, not passed to the coordinator
                assertThat(function + ": expected leftDocValues=" + withDocValues, binaryFunction.leftDocValues(), equalTo(withDocValues));
                // city_location (right) cannot use doc-values since it's in the BY grouping clause
                assertThat(
                    function + ": expected rightDocValues=false (city_location is a grouping key)",
                    binaryFunction.rightDocValues(),
                    is(false)
                );
                // Verify the FieldExtractExec directly: location uses doc-values, city_location always uses source
                var fieldExtract = as(evalExec.child(), FieldExtractExec.class);
                assertThat(Expressions.names(fieldExtract.attributesToExtract()), hasItems("location", "city_location"));
                if (withDocValues) {
                    assertThat(
                        function + ": only location should use doc-values",
                        Expressions.names(fieldExtract.docValuesAttributes()),
                        contains("location")
                    );
                } else {
                    assertThat(function + ": no doc-values without index support", fieldExtract.docValuesAttributes(), is(empty()));
                }
            }
        }
    }

    /**
     * Test that binary spatial geometry functions use doc-values for a geo_point argument
     * even when the other argument is a geo_shape (which never uses doc-values). This covers
     * the left-only and right-only doc-values paths, using a SORT to trigger doc-values
     * extraction.
     */
    public void testSpatialBinaryGeometryFunctionsMixedTypesAndSortUseDocValues() {
        for (String function : new String[] { "ST_UNION", "ST_INTERSECTION", "ST_DIFFERENCE", "ST_SYMDIFFERENCE" }) {
            // Test left=geo_point (doc-values capable), right=geo_shape (never doc-values)
            String query = """
                FROM airport_city_boundaries
                | EVAL result = FUNCTION(city_location, city_boundary)
                | SORT abbrev
                | KEEP abbrev, result
                """.replace("FUNCTION", function);
            for (boolean withDocValues : new boolean[] { false, true }) {
                var fieldExtractPreference = withDocValues ? FieldExtractPreference.DOC_VALUES : FieldExtractPreference.NONE;
                var testData = withDocValues ? airportsCityBoundaries : airportsCityBoundariesNoPointDocValues;
                var plan = physicalPlan(query.replace("airport_city_boundaries", testData.index.name()), testData);
                var optimized = optimizedPlan(plan, testData.stats);
                var project = as(optimized, ProjectExec.class);
                var topNExec = as(project.child(), TopNExec.class);
                var exchange = as(topNExec.child(), ExchangeExec.class);
                project = as(exchange.child(), ProjectExec.class);
                assertThat(
                    Expressions.names(project.projections()),
                    allOf(hasItems("abbrev", "result"), not(hasItems("city_location", "city_boundary")))
                );
                // sort by keyword field 'abbrev' is pushed into EsQueryExec — no inner TopNExec
                var fieldExtract = as(project.child(), FieldExtractExec.class);
                assertThat(
                    Expressions.names(fieldExtract.attributesToExtract()),
                    allOf(hasItems("abbrev"), not(hasItems("city_location", "city_boundary")))
                );
                var evalExec = as(fieldExtract.child(), EvalExec.class);
                var alias = as(evalExec.fields().getFirst(), Alias.class);
                assertThat(alias.name(), equalTo("result"));
                var binaryFunction = as(alias.child(), BinarySpatialGeometryFunction.class);
                // city_location (left) is geo_point: uses doc-values when available
                assertThat(
                    function + " left(geo_point): expected leftDocValues=" + withDocValues,
                    binaryFunction.leftDocValues(),
                    equalTo(withDocValues)
                );
                // city_boundary (right) is geo_shape: never uses doc-values
                assertThat(function + " right(geo_shape): expected rightDocValues=false", binaryFunction.rightDocValues(), is(false));
                assertChildIsGeoPointExtract(evalExec, fieldExtractPreference);
            }

            // Test left=geo_shape (never doc-values), right=geo_point (doc-values capable)
            String queryReversed = """
                FROM airport_city_boundaries
                | EVAL result = FUNCTION(city_boundary, city_location)
                | SORT abbrev
                | KEEP abbrev, result
                """.replace("FUNCTION", function);
            for (boolean withDocValues : new boolean[] { false, true }) {
                var fieldExtractPreference = withDocValues ? FieldExtractPreference.DOC_VALUES : FieldExtractPreference.NONE;
                var testData = withDocValues ? airportsCityBoundaries : airportsCityBoundariesNoPointDocValues;
                var plan = physicalPlan(queryReversed.replace("airport_city_boundaries", testData.index.name()), testData);
                var optimized = optimizedPlan(plan, testData.stats);
                var project = as(optimized, ProjectExec.class);
                var topNExec = as(project.child(), TopNExec.class);
                var exchange = as(topNExec.child(), ExchangeExec.class);
                project = as(exchange.child(), ProjectExec.class);
                // sort by keyword field 'abbrev' is pushed into EsQueryExec — no inner TopNExec
                var fieldExtract = as(project.child(), FieldExtractExec.class);
                var evalExec = as(fieldExtract.child(), EvalExec.class);
                var alias = as(evalExec.fields().getFirst(), Alias.class);
                assertThat(alias.name(), equalTo("result"));
                var binaryFunction = as(alias.child(), BinarySpatialGeometryFunction.class);
                // city_boundary (left) is geo_shape: never uses doc-values
                assertThat(function + " left(geo_shape): expected leftDocValues=false", binaryFunction.leftDocValues(), is(false));
                // city_location (right) is geo_point: uses doc-values when available
                assertThat(
                    function + " right(geo_point): expected rightDocValues=" + withDocValues,
                    binaryFunction.rightDocValues(),
                    equalTo(withDocValues)
                );
                assertChildIsGeoPointExtract(evalExec, fieldExtractPreference);
            }
        }
    }

    /**
     * Before local optimizations:
     * <code>
     * ProjectExec[[abbrev{f}#9, grid{r}#5]]
     * \_TopNExec[[Order[abbrev{f}#9,ASC,LAST]],1000[INTEGER],null]
     *   \_ExchangeExec[[],false]
     *     \_FragmentExec[filter=null, estimatedRowSize=0, reducer=[], fragment=[
     *          TopN[[Order[abbrev{f}#9,ASC,LAST]],1000[INTEGER],false
     *      ]
     * \_Eval[[STGEOHASH(location{f}#13,2[INTEGER]) AS grid#5]]
     *   \_EsRelation[airports][abbrev{f}#9, city{f}#15, city_location{f}#16, count..]]]
     * </code>
     * After local optimizations:
     * <code>
     * ProjectExec[[abbrev{f}#9, grid{r}#5]]
     * \_TopNExec[[Order[abbrev{f}#9,ASC,LAST]],1000[INTEGER],58]
     *   \_ExchangeExec[[abbrev{f}#9, grid{r}#5],false]
     *     \_ProjectExec[[abbrev{f}#9, grid{r}#5]]
     *       \_FieldExtractExec[abbrev{f}#9][],[]
     *         \_EvalExec[[STGEOHASH(location{f}#13,2[INTEGER]) AS grid#5]]
     *           \_FieldExtractExec[location{f}#13][location{f}#13],[]
     *             \_EsQueryExec[airports], indexMode[standard], [_doc{f}#17], limit[1000],
     *                 sort[[FieldSort[field=abbrev{f}#9, direction=ASC, nulls=LAST]]]
     *                 estimatedRowSize[95] queryBuilderAndTags [[QueryBuilderAndTags[query=null, tags=[]]]]
     * </code>
     * Note the FieldExtractExec has 'location' set for stats: FieldExtractExec[location{f}#9][location{f}#9]
     * <p>
     * Also note that the type converting function is removed when it does not actually convert the type,
     * ensuring that ReferenceAttributes are not created for the same field, and the optimization can still work.
     */
    public void testSpatialTypesAndSortGeoGridUseDocValues() {
        for (String grid : new String[] { "geohash", "geotile", "geohex" }) {
            for (boolean keepLocation : new boolean[] { false, true }) {
                String query = """
                    FROM airports
                    | EVAL grid = ST_GRID(location, 2)
                    | SORT abbrev
                    """.replace("GRID", grid) + (keepLocation ? "| KEEP abbrev, location, grid" : "| KEEP abbrev, grid");
                for (boolean withDocValues : new boolean[] { false, true }) {
                    var testData = withDocValues ? airports : airportsNoDocValues;
                    var plan = physicalPlan(query.replace("airports", testData.index.name()), testData);
                    var optimized = optimizedPlan(plan, testData.stats);
                    var project = as(optimized, ProjectExec.class);
                    var topNExec = as(project.child(), TopNExec.class);
                    var exchange = as(topNExec.child(), ExchangeExec.class);
                    project = as(exchange.child(), ProjectExec.class);
                    if (keepLocation) {
                        assertThat(Expressions.names(project.projections()), hasItems("abbrev", "location", "grid"));
                    } else {
                        assertThat(Expressions.names(project.projections()), allOf(hasItems("abbrev", "grid"), not(hasItems("location"))));
                    }
                    var fieldExtract = as(project.child(), FieldExtractExec.class);
                    var evalExec = as(fieldExtract.child(), EvalExec.class);
                    var alias = as(evalExec.fields().getLast(), Alias.class);
                    assertThat(alias.name(), equalTo("grid"));
                    if (withDocValues) {
                        // The grid function is fused into field loading regardless of whether location itself is kept, since the
                        // cell ids are loaded as a separate attribute. A kept location is then extracted (from source) above the EVAL.
                        assertThat(
                            Expressions.names(fieldExtract.attributesToExtract()),
                            keepLocation ? hasItems("abbrev", "location") : allOf(hasItems("abbrev"), not(hasItems("location")))
                        );
                        assertThat(fieldExtract.docValuesAttributes(), is(empty()));
                        assertChildIsFusedGridExtract(evalExec, grid, 2);
                    } else {
                        assertThat(
                            Expressions.names(fieldExtract.attributesToExtract()),
                            allOf(hasItems("abbrev"), not(hasItems("location")))
                        );
                        var gridFunction = as(alias.child(), SpatialGridFunction.class);
                        var spatialField = as(gridFunction.spatialField(), FieldAttribute.class);
                        assertThat(spatialField.name(), equalTo("location"));
                        assertThat(spatialField.dataType(), equalTo(GEO_POINT));
                        fieldExtract = as(evalExec.child(), FieldExtractExec.class);
                        assertThat(Expressions.names(fieldExtract.attributesToExtract()), is(List.of("location")));
                        assertChildIsGeoPointExtract(evalExec, FieldExtractPreference.NONE);
                    }
                }
            }
        }
    }

    /**
     * Before local optimizations:
     * <code>
     * LimitExec[1000[INTEGER],null]
     * \_AggregateExec[[grid{r}#5],[COUNT(*[KEYWORD],true[BOOLEAN],PT0S[TIME_DURATION]) AS count#8, grid{r}#5],FINAL,[grid{r}#5, $$count
     * $count{r}#17, $$count$seen{r}#18],null]
     *   \_ExchangeExec[[grid{r}#5, $$count$count{r}#17, $$count$seen{r}#18],true]
     *     \_FragmentExec[filter=null, estimatedRowSize=0, reducer=[], fragment=[
     * Aggregate[[grid{r}#5],[COUNT(*[KEYWORD],true[BOOLEAN],PT0S[TIME_DURATION]) AS count#8, grid{r}#5]]
     * \_Eval[[STGEOHASH(location{f}#13,2[INTEGER]) AS grid#5]]
     *   \_EsRelation[airports-no-doc-values][abbrev{f}#9, city{f}#15, city_location{f}#16, count..]]]
     * </code>
     * After local optimizations:
     * <code>
     * EvalExec[[STGEOHASH(location{f}#10,2[INTEGER]) AS grid#5]]
     * \_LimitExec[1000[INTEGER],1270]
     *   \_ExchangeExec[
     *       [abbrev{f}#6, city{f}#12, city_location{f}#13, country{f}#11, location{f}#10, name{f}#7, scalerank{f}#8,type{f}#9],false]
     *     \_ProjectExec[
     *         [abbrev{f}#6, city{f}#12, city_location{f}#13, country{f}#11, location{f}#10, name{f}#7, scalerank{f}#8, type{f}#9]]
     *       \_FieldExtractExec[abbrev{f}#6, city{f}#12, city_location{f}#13, count..][],[]
     *         \_EsQueryExec[airports-no-doc-values],
     *             indexMode[standard], [_doc{f}#14], limit[1000], sort[] estimatedRowSize[1282]
     *             queryBuilderAndTags [[QueryBuilderAndTags[query=null, tags=[]]]] _doc{f}#79], limit[], sort[] estimatedRowSize[25]
     * </code>
     * Note the FieldExtractExec has 'location' set for stats: FieldExtractExec[location{f}#9][location{f}#9]
     * <p>
     * Also note that the type converting function is removed when it does not actually convert the type,
     * ensuring that ReferenceAttributes are not created for the same field, and the optimization can still work.
     */
    public void testSpatialTypesAndStatsGeoGridUseDocValues() {
        for (String grid : new String[] { "geohash", "geotile", "geohex" }) {
            var dataType = DataType.fromEs(grid);
            for (String query : new String[] { "FROM airports | EVAL grid = st_" + grid + "(location, 2) | STATS count=COUNT() BY grid" }) {
                for (boolean withDocValues : new boolean[] { true, false, true }) {
                    var fieldExtractPreference = withDocValues ? FieldExtractPreference.DOC_VALUES : FieldExtractPreference.NONE;
                    var testData = withDocValues ? airports : airportsNoDocValues;
                    var plan = physicalPlan(query.replace("airports", testData.index.name()), testData);

                    var limit = as(plan, LimitExec.class);
                    var agg = as(limit.child(), AggregateExec.class);
                    assertAggregation(agg, "count", Count.class);
                    assertThat(agg.groupings().size(), equalTo(1));
                    var grouping = agg.groupings().getFirst();
                    var attribute = as(grouping, ReferenceAttribute.class);
                    var nameId = attribute.id();
                    assertThat(attribute.name(), equalTo("grid"));
                    assertThat(grouping.dataType(), equalTo(dataType));

                    var exchange = as(agg.child(), ExchangeExec.class);
                    var fragment = as(exchange.child(), FragmentExec.class);
                    var fAgg = as(fragment.fragment(), Aggregate.class);
                    var eval = as(fAgg.child(), Eval.class);
                    assertThat(eval.fields().size(), equalTo(1));
                    var alias = as(eval.fields().getFirst(), Alias.class);
                    assertThat(alias.name(), equalTo("grid"));
                    assertThat(alias.id(), equalTo(nameId));
                    var gridFunction = as(alias.child(), SpatialGridFunction.class);
                    var spatialField = as(gridFunction.spatialField(), FieldAttribute.class);
                    assertThat(spatialField.name(), equalTo("location"));
                    assertThat(spatialField.dataType(), equalTo(GEO_POINT));
                    var spatialNameId = spatialField.id();
                    as(eval.child(), EsRelation.class);

                    // Now optimize the plan and assert the aggregation uses doc-values
                    var optimized = optimizedPlan(plan, testData.stats);
                    limit = as(optimized, LimitExec.class);
                    agg = as(limit.child(), AggregateExec.class);
                    assertAggregation(agg, "count", Count.class);
                    assertThat(agg.groupings().size(), equalTo(1));
                    grouping = agg.groupings().getFirst();
                    attribute = as(grouping, ReferenceAttribute.class);
                    assertThat(attribute.name(), equalTo("grid"));
                    assertThat(grouping.dataType(), equalTo(dataType));
                    exchange = as(agg.child(), ExchangeExec.class);
                    agg = as(exchange.child(), AggregateExec.class);
                    assertAggregation(agg, "count", Count.class);
                    var evalExec = as(agg.child(), EvalExec.class);
                    if (withDocValues) {
                        // With doc-values the grid function is fused into field loading: the EVAL only renames an attribute
                        // that the FieldExtractExec below loads directly as cell ids, so no geo_point is extracted at all.
                        assertChildIsFusedGridExtract(evalExec, grid, 2);
                    } else {
                        assertChildIsGeoPointExtract(evalExec, fieldExtractPreference);
                    }
                }
            }
        }
    }

    /**
     * The shape of the geo-grid aggregation queries in the Rally geopoint track: a pushable bounding-box filter on the same field,
     * a bounded grid function and a COUNT grouped by the cell. The filter must end up in the Lucene query and the bounded grid
     * function must be fused into field loading, so the data node plan touches no geo_point value at all.
     */
    public void testSpatialGridStatsWithPushedFilterUsesFusedLoad() {
        for (String grid : new String[] { "geohash", "geotile", "geohex" }) {
            String query = """
                FROM airports
                | WHERE ST_INTERSECTS(location, TO_GEOSHAPE("BBOX(2.20, 2.40, 48.95, 48.75)"))
                | EVAL grid = ST_GRID(location, 5, TO_GEOSHAPE("BBOX(2.20, 2.40, 48.95, 48.75)"))
                | STATS count = COUNT(*) BY grid
                """.replace("GRID", grid);
            var plan = physicalPlan(query, airports);
            var optimized = optimizedPlan(plan, airports.stats);
            var limit = as(optimized, LimitExec.class);
            var agg = as(limit.child(), AggregateExec.class);
            var exchange = as(agg.child(), ExchangeExec.class);
            agg = as(exchange.child(), AggregateExec.class);
            assertAggregation(agg, "count", Count.class);
            var evalExec = as(agg.child(), EvalExec.class);
            var fused = assertGridFusedIntoFieldLoad(as(evalExec.fields().getFirst(), Alias.class).child(), grid, 5);
            var config = as(as(fused.field(), FunctionEsField.class).functionConfig(), BlockLoaderFunctionConfig.GeoGrid.class);
            assertThat(config.bounds(), notNullValue());
            var source = assertChildIsFusedGridExtract(evalExec, grid, 5);
            assertThat("bounding box filter should be pushed to Lucene", source.query(), notNullValue());
            assertThat(source.query().toString(), containsString("geo_shape"));
        }
    }

    /**
     * Grid functions over a geo_shape field are fused into field loading as well when the field has doc-values: the cells are
     * tiled from the indexed triangle tree in the doc values. Without doc-values the shape is loaded as WKB and evaluated.
     */
    public void testSpatialGridStatsOnGeoShapeUsesFusedLoad() {
        for (String grid : new String[] { "geohash", "geotile", "geohex" }) {
            for (boolean bounded : new boolean[] { false, true }) {
                String function = bounded
                    ? "ST_GRID(city_boundary, 2, TO_GEOSHAPE(\"BBOX(-180, 180, 90, -90)\"))"
                    : "ST_GRID(city_boundary, 2)";
                String query = ("FROM airports_city_boundaries | EVAL grid = " + function + " | STATS count = COUNT(*) BY grid").replace(
                    "GRID",
                    grid
                );
                for (boolean shapeDocValues : new boolean[] { true, false }) {
                    var testData = shapeDocValues ? airportsCityBoundaries : airportsCityBoundariesNoShapeDocValues;
                    var plan = physicalPlan(query, testData);
                    var optimized = optimizedPlan(plan, testData.stats);
                    var limit = as(optimized, LimitExec.class);
                    var agg = as(limit.child(), AggregateExec.class);
                    var exchange = as(agg.child(), ExchangeExec.class);
                    agg = as(exchange.child(), AggregateExec.class);
                    assertAggregation(agg, "count", Count.class);
                    var evalExec = as(agg.child(), EvalExec.class);
                    var alias = as(evalExec.fields().getFirst(), Alias.class);
                    if (shapeDocValues) {
                        var fused = assertGridFusedIntoFieldLoad(alias.child(), grid, 2);
                        var config = as(as(fused.field(), FunctionEsField.class).functionConfig(), BlockLoaderFunctionConfig.GeoGrid.class);
                        assertThat(config.bounds() != null, is(bounded));
                        assertChildIsFusedGridExtract(evalExec, grid, 2);
                    } else {
                        var gridFunction = as(alias.child(), SpatialGridFunction.class);
                        var spatialField = as(gridFunction.spatialField(), FieldAttribute.class);
                        assertThat(spatialField.name(), equalTo("city_boundary"));
                        assertThat(spatialField.dataType(), equalTo(GEO_SHAPE));
                        var extract = as(evalExec.child(), FieldExtractExec.class);
                        assertThat(names(extract.attributesToExtract()), is(List.of("city_boundary")));
                        assertThat(extract.docValuesAttributes(), is(empty()));
                        as(extract.child(), EsQueryExec.class);
                    }
                }
            }
        }
    }

    /**
     * Casting the grid cell to a long, for instance to sort on it, must not prevent the grid function from being fused into field
     * loading: the fused attribute is loaded below the TopN and the cast runs on the cell ids, while the kept location is only
     * extracted after the TopN.
     */
    public void testSpatialGridSortWithCastToLongUsesFusedLoad() {
        for (String grid : new String[] { "geohash", "geotile", "geohex" }) {
            String query = """
                FROM airports
                | EVAL grid = ST_GRID(location, 5)::long
                | SORT grid ASC
                | KEEP grid, location
                | LIMIT 10
                """.replace("GRID", grid);
            var plan = physicalPlan(query, airports);
            var optimized = optimizedPlan(plan, airports.stats);
            var project = as(optimized, ProjectExec.class);
            var topN = as(project.child(), TopNExec.class);
            var exchange = as(topN.child(), ExchangeExec.class);
            project = as(exchange.child(), ProjectExec.class);
            var locationExtract = as(project.child(), FieldExtractExec.class);
            assertThat(names(locationExtract.attributesToExtract()), is(List.of("location")));
            topN = as(locationExtract.child(), TopNExec.class);
            assertThat(topN.docValuesAttributes(), is(empty()));
            var evalExec = as(topN.child(), EvalExec.class);
            var alias = as(evalExec.fields().getFirst(), Alias.class);
            assertThat(alias.name(), equalTo("grid"));
            var cast = as(alias.child(), ToLong.class);
            assertGridFusedIntoFieldLoad(cast.field(), grid, 5);
            var extract = as(evalExec.child(), FieldExtractExec.class);
            assertThat(names(extract.attributesToExtract()), hasSize(1));
            as(extract.child(), EsQueryExec.class);
        }
    }

    /**
     * Tests that ST_GEOMETRYTYPE, ST_DIMENSION and ST_ISEMPTY use doc-values when available on geo_point and cartesian_point fields.
     * The query pattern is: FROM index | EVAL result = FUNCTION(location) | STATS count = COUNT(*) BY result
     */
    public void testSpatialTypesAndStatsGeometryIntrospectionUseDocValues() {
        record TestCase(
            String functionName,
            String index,
            TestDataSource withDocValues,
            TestDataSource withoutDocValues,
            DataType locType
        ) {}
        var testCases = new TestCase[] {
            new TestCase("ST_GEOMETRYTYPE", "airports", airports, airportsNoDocValues, GEO_POINT),
            new TestCase("ST_GEOMETRYTYPE", "airports_web", airportsWeb, null, CARTESIAN_POINT),
            new TestCase("ST_DIMENSION", "airports", airports, airportsNoDocValues, GEO_POINT),
            new TestCase("ST_DIMENSION", "airports_web", airportsWeb, null, CARTESIAN_POINT),
            new TestCase("ST_ISEMPTY", "airports", airports, airportsNoDocValues, GEO_POINT),
            new TestCase("ST_ISEMPTY", "airports_web", airportsWeb, null, CARTESIAN_POINT), };
        for (var testCase : testCases) {
            var query = "FROM "
                + testCase.index
                + " | EVAL result = "
                + testCase.functionName
                + "(location) | STATS count=COUNT() BY result";
            for (boolean withDocValues : new boolean[] { true, false }) {
                if (!withDocValues && testCase.withoutDocValues == null) {
                    continue; // No no-doc-values variant for this index
                }
                var testData = withDocValues ? testCase.withDocValues : testCase.withoutDocValues;
                var fieldExtractPreference = withDocValues ? FieldExtractPreference.DOC_VALUES : FieldExtractPreference.NONE;
                var plan = physicalPlan(query.replace(testCase.index, testData.index.name()), testData);

                var limit = as(plan, LimitExec.class);
                var agg = as(limit.child(), AggregateExec.class);
                assertAggregation(agg, "count", Count.class);

                var exchange = as(agg.child(), ExchangeExec.class);
                var fragment = as(exchange.child(), FragmentExec.class);
                var fAgg = as(fragment.fragment(), Aggregate.class);
                var eval = as(fAgg.child(), Eval.class);
                assertThat(eval.fields().size(), equalTo(1));
                var alias = as(eval.fields().getFirst(), Alias.class);
                assertThat(alias.name(), equalTo("result"));
                as(eval.child(), EsRelation.class);

                // Now optimize the plan and assert the field extraction uses doc-values
                var optimized = optimizedPlan(plan, testData.stats);
                limit = as(optimized, LimitExec.class);
                agg = as(limit.child(), AggregateExec.class);
                assertAggregation(agg, "count", Count.class);
                exchange = as(agg.child(), ExchangeExec.class);
                agg = as(exchange.child(), AggregateExec.class);
                assertAggregation(agg, "count", Count.class);
                var evalExec = as(agg.child(), EvalExec.class);
                assertChildIsExtractedAs(evalExec, fieldExtractPreference, testCase.locType);
            }
        }
    }

    /**
     * Before local optimizations:
     * <code>
     * ProjectExec[[abbrev{f}#13, gridString{r}#9]]
     * \_TopNExec[[Order[abbrev{f}#13,ASC,LAST]],1000[INTEGER],null]
     *   \_ExchangeExec[[],false]
     *     \_FragmentExec[filter=null, estimatedRowSize=0, reducer=[], fragment=[
     *          TopN[[Order[abbrev{f}#13,ASC,LAST]],1000[INTEGER],false
     *     ]
     * \_Eval[[TOSTRING(STGEOHASH(location{f}#17,1[INTEGER])) AS gridString#9]]
     *   \_Filter[TOSTRING(grid{r}#5) == 8108bffffffffff[KEYWORD]]
     *     \_Eval[[STGEOHASH(location{f}#17,1[INTEGER],[1 12 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 28 40 0 0 0 0 0 0 4e 40 0 0 0 0 0
     *  0 3e 40][GEO_SHAPE]) AS grid#5]]
     *       \_EsRelation[airports-no-doc-values][abbrev{f}#13, city{f}#19, city_location{f}#20, coun..]]]
     * </code>
     * After local optimizations:
     * <code>
     * ProjectExec[[abbrev{f}#13, gridString{r}#9]]
     * \_TopNExec[[Order[abbrev{f}#13,ASC,LAST]],1000[INTEGER],100]
     *   \_ExchangeExec[[abbrev{f}#13, gridString{r}#9],false]
     *     \_ProjectExec[[abbrev{f}#13, gridString{r}#9]]
     *       \_TopNExec[[Order[abbrev{f}#13,ASC,LAST]],1000[INTEGER],149]
     *         \_FieldExtractExec[abbrev{f}#13][],[]
     *           \_EvalExec[[TOSTRING(STGEOHASH(location{f}#17,1[INTEGER])) AS gridString#9]]
     *             \_FilterExec[TOSTRING(grid{r}#5) == 8108bffffffffff[KEYWORD]]
     *               \_EvalExec[[STGEOHASH(location{f}#17,1[INTEGER],
     *                   [1 12 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 28 40 0 0 0 0 0 0 4e 40 0 0 0 0 0 0 3e 40][GEO_SHAPE]) AS grid#5]]
     *                 \_FieldExtractExec[location{f}#17][],[]
     *                   \_EsQueryExec[airports-no-doc-values], indexMode[standard], [_doc{f}#21], limit[], sort[]
     *                       estimatedRowSize[133] queryBuilderAndTags [[QueryBuilderAndTags[query=null, tags=[]]]]
     * </code>
     * Note the FieldExtractExec has 'location' set for stats: FieldExtractExec[location{f}#9][location{f}#9]
     * <p>
     * Also note that the type converting function is removed when it does not actually convert the type,
     * ensuring that ReferenceAttributes are not created for the same field, and the optimization can still work.
     */
    public void testSpatialTypesAndSortGeoGridUseDocValues2() {
        for (String grid : new String[] { "geohash", "geotile", "geohex" }) {
            for (boolean keepLocation : new boolean[] { false, true }) {
                String query = """
                    FROM airports
                    | EVAL grid = ST_GRID(location, 1, TO_GEOSHAPE("BBOX(0.0, 12.0, 60.0, 30.0)"))
                    | WHERE TO_STRING(grid) == "8108bffffffffff"
                    | EVAL gridString = TO_STRING(ST_GRID(location, 1))
                    | KEEP abbrev, location, gridString
                    | SORT abbrev ASC""".replace("GRID", grid);
                if (keepLocation == false) {
                    query = query.replace("| KEEP abbrev, location, gridString", "| KEEP abbrev, gridString");
                }
                for (boolean withDocValues : new boolean[] { true, false }) {
                    // The index decides whether the grid functions are fused into field loading. From here on withDocValues means
                    // whether location itself may be extracted from doc-values, which additionally requires it not to be kept.
                    var testData = withDocValues ? airports : airportsNoDocValues;
                    boolean fused = withDocValues;
                    withDocValues &= keepLocation == false;
                    var fieldExtractPreference = withDocValues ? FieldExtractPreference.DOC_VALUES : FieldExtractPreference.NONE;
                    var plan = physicalPlan(query.replace("airports", testData.index.name()), testData);
                    var optimized = optimizedPlan(plan, testData.stats);
                    var project = as(optimized, ProjectExec.class);
                    var topNExec = as(project.child(), TopNExec.class);
                    assertThat(Expressions.names(topNExec.docValuesAttributes()), is(List.of()));
                    var exchange = as(topNExec.child(), ExchangeExec.class);
                    project = as(exchange.child(), ProjectExec.class);
                    if (keepLocation) {
                        assertThat(Expressions.names(project.projections()), hasItems("abbrev", "location", "gridString"));
                    } else {
                        assertThat(
                            Expressions.names(project.projections()),
                            allOf(hasItems("abbrev", "gridString"), not(hasItems("location")))
                        );
                    }
                    PhysicalPlan belowProject = project.child();
                    if (fused && keepLocation) {
                        // Once fused, nothing below the TopN reads location, so when it is kept for the output it is extracted as WKB
                        // only after the TopN has reduced the rows. Without doc-values it is extracted for the grid functions further
                        // down and flows through the TopN instead.
                        var locationExtract = as(belowProject, FieldExtractExec.class);
                        assertThat(Expressions.names(locationExtract.attributesToExtract()), is(List.of("location")));
                        assertThat(locationExtract.docValuesAttributes(), is(empty()));
                        belowProject = locationExtract.child();
                    }
                    topNExec = as(belowProject, TopNExec.class);
                    assertThat(Expressions.names(topNExec.docValuesAttributes()), is(List.of()));
                    var fieldExtract = as(topNExec.child(), FieldExtractExec.class);
                    assertThat(Expressions.names(fieldExtract.attributesToExtract()), allOf(hasItems("abbrev"), not(hasItems("location"))));
                    assertThat(fieldExtract.docValuesAttributes(), is(empty()));
                    var evalExec = as(fieldExtract.child(), EvalExec.class);
                    var alias = as(evalExec.fields().getLast(), Alias.class);
                    assertThat(alias.name(), equalTo("gridString"));
                    PhysicalPlan belowGridString = evalExec.child();
                    if (fused) {
                        // The unbounded grid function inside TO_STRING is fused into field loading, so its cell ids are loaded by a
                        // FieldExtractExec between the EVAL and the FILTER.
                        var toString = as(alias.child(), ToString.class);
                        var fusedGrid = assertGridFusedIntoFieldLoad(toString.field(), grid, 1);
                        var fusedExtract = as(belowGridString, FieldExtractExec.class);
                        assertThat(Expressions.names(fusedExtract.attributesToExtract()), is(List.of(fusedGrid.name())));
                        belowGridString = fusedExtract.child();
                    }
                    var filter = as(belowGridString, FilterExec.class);
                    evalExec = as(filter.child(), EvalExec.class);
                    alias = as(evalExec.fields().getLast(), Alias.class);
                    assertThat(alias.name(), equalTo("grid"));
                    if (fused) {
                        // The bounded grid function is fused as well, with the bounds recorded in the loader config
                        var fusedGrid = assertGridFusedIntoFieldLoad(alias.child(), grid, 1);
                        var config = as(
                            as(fusedGrid.field(), FunctionEsField.class).functionConfig(),
                            BlockLoaderFunctionConfig.GeoGrid.class
                        );
                        assertThat(config.bounds(), notNullValue());
                        assertChildIsFusedGridExtract(evalExec, grid, 1);
                    } else {
                        var gridFunction = as(alias.child(), SpatialGridFunction.class);
                        var spatialField = as(gridFunction.spatialField(), FieldAttribute.class);
                        assertThat(spatialField.name(), equalTo("location"));
                        assertThat(spatialField.dataType(), equalTo(GEO_POINT));
                        fieldExtract = as(evalExec.child(), FieldExtractExec.class);
                        assertThat(Expressions.names(fieldExtract.attributesToExtract()), is(List.of("location")));
                        assertChildIsGeoPointExtract(evalExec, fieldExtractPreference);
                    }
                }
            }
        }
    }

    /**
     * Before local optimizations:
     * <code>
     * ProjectExec[[airport{f}#10, simplified_city_location{r}#5]]
     * \_TopNExec[[Order[airport{f}#10,ASC,LAST]],1000[INTEGER],null]
     *   \_ExchangeExec[[],false]
     *     \_FragmentExec[filter=null, estimatedRowSize=0, reducer=[], fragment=[
     *          TopN[[Order[airport{f}#10,ASC,LAST]],1000[INTEGER],false
     *     ]
     * \_Eval[[STSIMPLIFY(city_location{f}#13,0.05[DOUBLE]) AS simplified_city_location#5]]
     *   \_EsRelation[airports_city_boundaries][abbrev{f}#9, airport{f}#10, city{f}#12, city_bounda..][]]]
     * </code>
     *
     * After local optimizations:
     * <code>
     * ProjectExec[[airport{f}#10, simplified_city_location{r}#5]]
     * \_TopNExec[[Order[airport{f}#10,ASC,LAST]],1000[INTEGER],1045]
     *   \_ExchangeExec[[airport{f}#10, simplified_city_location{r}#5],false]
     *     \_ProjectExec[[airport{f}#10, simplified_city_location{r}#5]]
     *       \_TopNExec[[Order[airport{f}#10,ASC,LAST]],1000[INTEGER],1086]
     *         \_FieldExtractExec[airport{f}#10][]
     *           \_EvalExec[[STSIMPLIFY(city_location{f}#13,0.05[DOUBLE]) AS simplified_city_location#5]]
     *             \_FieldExtractExec[city_location{f}#13][[city_location{f}#13],[]]
     *               \_EsQueryExec[airports_city_boundaries], indexMode[standard], [_doc{f}#15], limit[],
     *                  sort[] estimatedRowSize[1070] queryBuilderAndTags [[QueryBuilderAndTags[query=null, tags=[]]]]
     * </code>
     */
    public void testSpatialSimplifyUsesDocValues() {
        for (boolean keepLocation : new boolean[] { false, true }) {
            String query = """
                FROM airport_city_boundaries
                | EVAL simplified_city_location = ST_SIMPLIFY(city_location, 0.05)
                | SORT airport
                """ + (keepLocation
                ? "| KEEP airport, simplified_city_location, city_location"
                : "| KEEP airport, simplified_city_location");
            for (boolean withDocValues : new boolean[] { true, false }) {
                withDocValues &= keepLocation == false; // if we keep location, we cannot use doc-values
                var fieldExtractPreference = withDocValues ? FieldExtractPreference.DOC_VALUES : FieldExtractPreference.NONE;
                var testData = withDocValues ? airportsCityBoundaries : airportsCityBoundariesNoDocValues;
                var plan = physicalPlan(query.replace("airport_city_boundaries", testData.index.name()), testData);
                var optimized = optimizedPlan(plan, testData.stats);
                var project = as(optimized, ProjectExec.class);
                var topNExec = as(project.child(), TopNExec.class);
                var exchange = as(topNExec.child(), ExchangeExec.class);
                project = as(exchange.child(), ProjectExec.class);
                if (keepLocation) {
                    assertThat(Expressions.names(project.projections()), hasItems("airport", "simplified_city_location", "city_location"));
                } else {
                    assertThat(
                        Expressions.names(project.projections()),
                        allOf(hasItems("airport", "simplified_city_location"), not(hasItems("city_location")))
                    );
                }

                var topNExecDataNode = as(project.child(), TopNExec.class);
                var fieldExtract = as(topNExecDataNode.child(), FieldExtractExec.class);
                assertThat(
                    Expressions.names(fieldExtract.attributesToExtract()),
                    allOf(hasItems("airport"), not(hasItems("city_location")))
                );
                var evalExec = as(fieldExtract.child(), EvalExec.class);
                var alias = as(evalExec.fields().getLast(), Alias.class);
                assertThat(alias.name(), equalTo("simplified_city_location"));
                var stSimplifyFunction = as(alias.child(), StSimplify.class);
                var spatialField = as(stSimplifyFunction.spatialField(), FieldAttribute.class);
                assertThat(spatialField.name(), equalTo("city_location"));
                assertThat(spatialField.dataType(), equalTo(GEO_POINT));
                fieldExtract = as(evalExec.child(), FieldExtractExec.class);
                assertThat(Expressions.names(fieldExtract.attributesToExtract()), is(List.of("city_location")));
                assertChildIsGeoPointExtract(evalExec, fieldExtractPreference);
            }
        }
    }

    /**
     * Test that ST_SIMPLIFY on a geo_shape field uses doc-values when available and the original field is not in the output,
     * in which case it is fused into loading the doc values. When the field IS in the output, doc-values cannot be used because
     * the coordinator needs the original precision.
     */
    public void testSpatialSimplifyGeoShapeUsesDocValues() {
        for (boolean keepShape : new boolean[] { false, true }) {
            String query = """
                FROM airport_city_boundaries
                | EVAL simplified = ST_SIMPLIFY(city_boundary, 0.05)
                | SORT airport
                """ + (keepShape ? "| KEEP airport, simplified, city_boundary" : "| KEEP airport, simplified");
            for (boolean withDocValues : new boolean[] { true, false }) {
                withDocValues &= keepShape == false;
                var fieldExtractPreference = withDocValues ? FieldExtractPreference.DOC_VALUES : FieldExtractPreference.NONE;
                var testData = withDocValues ? airportsCityBoundaries : airportsCityBoundariesNoShapeDocValues;
                var plan = physicalPlan(query.replace("airport_city_boundaries", testData.index.name()), testData);
                var optimized = optimizedPlan(plan, testData.stats);
                var project = as(optimized, ProjectExec.class);
                var topNExec = as(project.child(), TopNExec.class);
                var exchange = as(topNExec.child(), ExchangeExec.class);
                project = as(exchange.child(), ProjectExec.class);
                if (keepShape) {
                    assertThat(Expressions.names(project.projections()), hasItems("airport", "simplified", "city_boundary"));
                } else {
                    assertThat(
                        Expressions.names(project.projections()),
                        allOf(hasItems("airport", "simplified"), not(hasItems("city_boundary")))
                    );
                }

                var topNExecDataNode = as(project.child(), TopNExec.class);
                var fieldExtract = as(topNExecDataNode.child(), FieldExtractExec.class);
                assertThat(
                    Expressions.names(fieldExtract.attributesToExtract()),
                    allOf(hasItems("airport"), not(hasItems("city_boundary")))
                );
                var evalExec = as(fieldExtract.child(), EvalExec.class);
                var alias = as(evalExec.fields().getLast(), Alias.class);
                assertThat(alias.name(), equalTo("simplified"));
                if (withDocValues) {
                    assertChildIsFusedGeometryTransformExtract(evalExec, BlockLoaderFunctionConfig.Function.ST_SIMPLIFY, GEO_SHAPE, 0.05);
                    continue;
                }
                var stSimplifyFunction = as(alias.child(), StSimplify.class);
                assertThat(stSimplifyFunction.spatialDocValues(), equalTo(false));
                var spatialField = as(stSimplifyFunction.spatialField(), FieldAttribute.class);
                assertThat(spatialField.name(), equalTo("city_boundary"));
                assertThat(spatialField.dataType(), equalTo(GEO_SHAPE));
                fieldExtract = as(evalExec.child(), FieldExtractExec.class);
                assertThat(Expressions.names(fieldExtract.attributesToExtract()), is(List.of("city_boundary")));
                assertChildIsExtractedAs(evalExec, fieldExtractPreference, GEO_SHAPE);
            }
        }
    }

    /**
     * Test that ST_SIMPLIFY on a cartesian_shape field uses doc-values when available and the original field is not in the output.
     * The SORT pushes the EVAL down to the data node where the SpatialDocValuesExtraction rule can optimize it.
     * Note: for Cartesian, the SORT is pushed into EsQueryExec directly (no TopNExec in data node plan).
     */
    public void testSpatialSimplifyCartesianShapeUsesDocValues() {
        for (boolean keepShape : new boolean[] { false, true }) {
            String query = """
                FROM cartesian_multipolygons
                | EVAL simplified = ST_SIMPLIFY(shape, 0.05)
                | SORT name
                """ + (keepShape ? "| KEEP name, simplified, shape" : "| KEEP name, simplified");
            for (boolean withDocValues : new boolean[] { true, false }) {
                withDocValues &= keepShape == false;
                var fieldExtractPreference = withDocValues ? FieldExtractPreference.DOC_VALUES : FieldExtractPreference.NONE;
                var testData = withDocValues ? cartesianMultipolygons : cartesianMultipolygonsNoDocValues;
                var plan = physicalPlan(query.replace("cartesian_multipolygons", testData.index.name()), testData);
                var optimized = optimizedPlan(plan, testData.stats);
                var project = as(optimized, ProjectExec.class);
                var topNExec = as(project.child(), TopNExec.class);
                var exchange = as(topNExec.child(), ExchangeExec.class);
                project = as(exchange.child(), ProjectExec.class);
                if (keepShape) {
                    assertThat(Expressions.names(project.projections()), hasItems("name", "simplified", "shape"));
                } else {
                    assertThat(Expressions.names(project.projections()), allOf(hasItems("name", "simplified"), not(hasItems("shape"))));
                }

                // The data node plan has FieldExtractExec → EvalExec → FieldExtractExec → EsQueryExec
                var fieldExtract = as(project.child(), FieldExtractExec.class);
                assertThat(Expressions.names(fieldExtract.attributesToExtract()), allOf(hasItems("name"), not(hasItems("shape"))));
                var evalExec = as(fieldExtract.child(), EvalExec.class);
                var alias = as(evalExec.fields().getLast(), Alias.class);
                assertThat(alias.name(), equalTo("simplified"));
                if (withDocValues) {
                    assertChildIsFusedGeometryTransformExtract(
                        evalExec,
                        BlockLoaderFunctionConfig.Function.ST_SIMPLIFY,
                        CARTESIAN_SHAPE,
                        0.05
                    );
                    continue;
                }
                var stSimplifyFunction = as(alias.child(), StSimplify.class);
                assertThat(stSimplifyFunction.spatialDocValues(), equalTo(false));
                var spatialField = as(stSimplifyFunction.spatialField(), FieldAttribute.class);
                assertThat(spatialField.name(), equalTo("shape"));
                assertThat(spatialField.dataType(), equalTo(CARTESIAN_SHAPE));
                fieldExtract = as(evalExec.child(), FieldExtractExec.class);
                assertThat(Expressions.names(fieldExtract.attributesToExtract()), is(List.of("shape")));
                assertChildIsExtractedAs(evalExec, fieldExtractPreference, CARTESIAN_SHAPE);
            }
        }
    }

    /**
     * A geo_shape field marked for doc-values by a scalar function must not switch a spatial aggregation over the same field
     * to {@code DOC_VALUES}, since the aggregations only read point doc-values (shapes use the bounds extraction instead).
     */
    public void testSpatialAggregationOnShapeMarkedForDocValues() {
        var testData = airportsCityBoundaries;
        var query = """
            FROM airport_city_boundaries
            | STATS extent = ST_EXTENT_AGG(city_boundary), xmax = MAX(ST_XMAX(city_boundary))
            """;
        var plan = physicalPlan(query.replace("airport_city_boundaries", testData.index.name()), testData);
        var optimized = optimizedPlan(plan, testData.stats);
        List<SpatialAggregateFunction> aggregates = new ArrayList<>();
        optimized.forEachDown(AggregateExec.class, agg -> agg.forEachExpressionDown(SpatialExtent.class, aggregates::add));
        assertThat(aggregates, not(empty()));
        for (SpatialAggregateFunction aggregate : aggregates) {
            assertThat(aggregate.fieldExtractPreference(), not(equalTo(FieldExtractPreference.DOC_VALUES)));
        }
    }

    /**
     * A geo_shape field loaded from doc-values is still WKB, so functions that also consume it, like ST_INTERSECTS, must keep
     * their source evaluators, and not be switched to the point doc-values evaluators.
     */
    public void testSpatialRelatesOnShapeLoadedFromDocValues() {
        var testData = airportsCityBoundaries;
        var query = """
            FROM airport_city_boundaries
            | EVAL boundary_length = ST_NPOINTS(city_boundary)
            | EVAL hit = ST_INTERSECTS(city_boundary, TO_GEOSHAPE("POLYGON((12 55, 13 55, 13 56, 12 56, 12 55))"))
            | SORT abbrev
            | KEEP abbrev, boundary_length, hit
            """;
        var plan = physicalPlan(query.replace("airport_city_boundaries", testData.index.name()), testData);
        var optimized = optimizedPlan(plan, testData.stats);
        Set<String> docValuesFields = new HashSet<>();
        optimized.forEachDown(FieldExtractExec.class, extract -> docValuesFields.addAll(Expressions.names(extract.docValuesAttributes())));
        assertThat(docValuesFields, hasItem("city_boundary"));
        List<SpatialIntersects> intersects = new ArrayList<>();
        optimized.forEachDown(EvalExec.class, eval -> eval.forEachExpressionDown(SpatialIntersects.class, intersects::add));
        assertThat(intersects, hasSize(1));
        assertThat(intersects.getFirst().leftDocValues(), equalTo(false));
        assertThat(intersects.getFirst().rightDocValues(), equalTo(false));
    }

    /**
     * A geo_shape field loaded from doc-values is still WKB, so a non-spatial aggregation like VALUES can consume it too, and
     * then returns geometries at index precision. Such an aggregation does not nominate the field for doc-values by itself,
     * so on its own it still reads from source.
     */
    public void testValuesOnShapeLoadedFromDocValues() {
        var testData = airportsCityBoundaries;
        for (boolean withNPoints : new boolean[] { true, false }) {
            var query = withNPoints ? """
                FROM airport_city_boundaries
                | EVAL n = ST_NPOINTS(city_boundary)
                | STATS boundaries = VALUES(city_boundary), points = SUM(n)
                """ : """
                FROM airport_city_boundaries
                | STATS boundaries = VALUES(city_boundary)
                """;
            var plan = physicalPlan(query.replace("airport_city_boundaries", testData.index.name()), testData);
            var optimized = optimizedPlan(plan, testData.stats);
            Set<String> extracted = new HashSet<>();
            Set<String> docValuesFields = new HashSet<>();
            optimized.forEachDown(FieldExtractExec.class, extract -> {
                extracted.addAll(Expressions.names(extract.attributesToExtract()));
                docValuesFields.addAll(Expressions.names(extract.docValuesAttributes()));
            });
            assertThat(extracted, hasItem("city_boundary"));
            if (withNPoints) {
                assertThat(docValuesFields, hasItem("city_boundary"));
            } else {
                assertThat(docValuesFields, not(hasItem("city_boundary")));
            }
        }
    }

    /**
     * Test that ST_SIMPLIFYPRESERVETOPOLOGY and ST_BUFFER on a geo_shape field are fused into loading its doc values like
     * ST_SIMPLIFY, and that buffers of the same field with different options are loaded as separate fused fields.
     */
    public void testSpatialGeometryTransformsFuseIntoDocValues() {
        for (var function : List.of(
            BlockLoaderFunctionConfig.Function.ST_SIMPLIFYPRESERVETOPOLOGY,
            BlockLoaderFunctionConfig.Function.ST_BUFFER
        )) {
            String query = String.format(Locale.ROOT, """
                FROM airport_city_boundaries
                | EVAL transformed = %s(city_boundary, 0.05)
                | SORT airport
                | KEEP airport, transformed
                """, function.name());
            var testData = airportsCityBoundaries;
            var plan = physicalPlan(query.replace("airport_city_boundaries", testData.index.name()), testData);
            var optimized = optimizedPlan(plan, testData.stats);
            var project = as(optimized, ProjectExec.class);
            var topNExec = as(project.child(), TopNExec.class);
            var exchange = as(topNExec.child(), ExchangeExec.class);
            project = as(exchange.child(), ProjectExec.class);
            var topNExecDataNode = as(project.child(), TopNExec.class);
            var fieldExtract = as(topNExecDataNode.child(), FieldExtractExec.class);
            var evalExec = as(fieldExtract.child(), EvalExec.class);
            assertChildIsFusedGeometryTransformExtract(evalExec, function, GEO_SHAPE, 0.05);
        }

        String query = """
            FROM airport_city_boundaries
            | EVAL round = ST_BUFFER(city_boundary, 0.05), flat = ST_BUFFER(city_boundary, 0.05, {"endcap": "flat"})
            | SORT airport
            | KEEP airport, round, flat
            """;
        var testData = airportsCityBoundaries;
        var plan = physicalPlan(query.replace("airport_city_boundaries", testData.index.name()), testData);
        var optimized = optimizedPlan(plan, testData.stats);
        List<FieldAttribute> fused = new ArrayList<>();
        optimized.forEachDown(EvalExec.class, eval -> {
            for (Alias alias : eval.fields()) {
                if (alias.child() instanceof FieldAttribute field && field.field() instanceof FunctionEsField) {
                    fused.add(field);
                }
            }
        });
        assertThat(fused.size(), equalTo(2));
        assertThat(fused.get(0).name(), not(equalTo(fused.get(1).name())));
    }

    /**
     * The combination of spatial grid functions and SORT will lead to doc-values being extracted for points.
     * We test that all nine spatial functions get correctly notified that they will receive doc value points,
     * except the grid function which, with doc-values available, is fused into field loading instead.
     */
    public void testSpatialGridTypesAndSortWithEnvelopeUseDocValues() {
        for (String grid : new String[] { "geohash", "geotile", "geohex" }) {
            for (boolean keepLocation : new boolean[] { false, true }) {
                String query = """
                    FROM airports
                    | EVAL envelope = ST_ENVELOPE(location)
                    | EVAL points = ST_NPOINTS(location)
                    | EVAL grid = ST_GRID(location, 2)
                    | EVAL x = ST_X(location)
                    | EVAL xmin = ST_XMIN(location)
                    | EVAL xmax = ST_XMAX(location)
                    | EVAL y = ST_Y(location)
                    | EVAL ymin = ST_YMIN(location)
                    | EVAL ymax = ST_YMAX(location)
                    | SORT abbrev
                    | KEEP abbrev, location, grid, envelope, points, x, y, xmin, xmax, ymin, ymax
                    """.replace("GRID", grid).replace("KEEP abbrev, location", (keepLocation ? "KEEP abbrev, location" : "KEEP abbrev"));
                for (boolean withDocValues : new boolean[] { false, true }) {
                    withDocValues &= keepLocation == false; // if we keep location, we cannot use doc-values
                    var fieldExtractPreference = withDocValues ? FieldExtractPreference.DOC_VALUES : FieldExtractPreference.NONE;
                    var testData = withDocValues ? airports : airportsNoDocValues;
                    var plan = physicalPlan(query.replace("airports", testData.index.name()), testData);
                    var optimized = optimizedPlan(plan, testData.stats);
                    var project = as(optimized, ProjectExec.class);
                    var topNExec = as(project.child(), TopNExec.class);
                    var exchange = as(topNExec.child(), ExchangeExec.class);
                    project = as(exchange.child(), ProjectExec.class);
                    if (keepLocation) {
                        assertThat(Expressions.names(project.projections()), hasItems("abbrev", "location", "grid", "envelope", "points"));
                    } else {
                        assertThat(
                            Expressions.names(project.projections()),
                            allOf(hasItems("abbrev", "grid", "envelope", "points"), not(hasItems("location")))
                        );
                    }
                    var fieldExtract = as(project.child(), FieldExtractExec.class);
                    assertThat(Expressions.names(fieldExtract.attributesToExtract()), allOf(hasItems("abbrev"), not(hasItems("location"))));
                    var evalExec = as(fieldExtract.child(), EvalExec.class);
                    assertThat(Expressions.names(evalExec.fields()), hasItems("grid", "envelope", "points"));
                    String fusedGridName = null;
                    for (var field : evalExec.fields()) {
                        var alias = as(field, Alias.class);
                        if (withDocValues && alias.name().equals("grid")) {
                            // The grid function is fused into field loading rather than evaluated from the doc-values point
                            fusedGridName = assertGridFusedIntoFieldLoad(alias.child(), grid, 2).name();
                            continue;
                        }
                        var gridFunction = as(alias.child(), SpatialDocValuesFunction.class);
                        assertThat(alias.name(), gridFunction.spatialDocValues(), is(withDocValues));
                        var spatialField = as(gridFunction.spatialField(), FieldAttribute.class);
                        assertThat(alias.name(), spatialField.name(), equalTo("location"));
                        assertThat(alias.name(), spatialField.dataType(), equalTo(GEO_POINT));
                    }
                    fieldExtract = as(evalExec.child(), FieldExtractExec.class);
                    if (withDocValues) {
                        assertThat(Expressions.names(fieldExtract.attributesToExtract()), containsInAnyOrder("location", fusedGridName));
                    } else {
                        assertThat(Expressions.names(fieldExtract.attributesToExtract()), is(List.of("location")));
                    }
                    assertChildIsGeoPointExtract(evalExec, fieldExtractPreference);
                }
            }
        }
    }

    /**
     * <code>
     * LimitExec[1000[INTEGER]]
     * \_AggregateExec[[],[SPATIALEXTENT(city_boundary{f}#10,true[BOOLEAN]) AS extent],FINAL,[
     *     $$extent$minNegX{r}#11, $$extent$minPosX{r}#12, $$extent$maxNegX{r}#13,
     *     $$extent$maxPosX{r}#14, $$extent$maxY{r}#15, $$extent$minY{r}#16],200]
     *   \_ExchangeExec[[
     *       $$extent$minNegX{r}#11, $$extent$minPosX{r}#12, $$extent$maxNegX{r}#13,
     *       $$extent$maxPosX{r}#14, $$extent$maxY{r}#15, $$extent$minY{r}#16],true]
     *     \_AggregateExec[[],[SPATIALEXTENT(city_boundary{f}#10,true[BOOLEAN]) AS extent],INITIAL,[
     *         $$extent$minNegX{r}#30, $$extent$minPosX{r}#31, $$extent$maxNegX{r}#32,
     *         $$extent$maxPosX{r}#33, $$extent$maxY{r}#34, $$extent$minY{r}#35],200]
     *       \_FieldExtractExec[city_boundary{f}#10][],[city_boundary{f}#10]
     *         \_EsQueryExec[airports_city_boundaries], indexMode[standard], query[
     *             {"exists":{"field":"city_boundary","boost":1.0}}
     *           ][_doc{f}#36], limit[], sort[] estimatedRowSize[204]
     * </code>
     */
    public void testSpatialTypesAndStatsExtentOfGeoShapeUsesBinaryExtraction() {
        var query = "FROM airports_city_boundaries | STATS extent = ST_EXTENT_AGG(city_boundary)";
        for (boolean useDocValues : new Boolean[] { true, false }) {
            var testData = useDocValues ? airportsCityBoundaries : airportsCityBoundariesNoDocValues;
            var plan = physicalPlan(query.replace("airports_city_boundaries", testData.index.name()), testData);

            var limit = as(plan, LimitExec.class);
            var agg = as(limit.child(), AggregateExec.class);
            // Before optimization the aggregation does not use extent extraction
            assertAggregation(agg, "extent", SpatialExtent.class, GEO_SHAPE, FieldExtractPreference.NONE);

            var exchange = as(agg.child(), ExchangeExec.class);
            var fragment = as(exchange.child(), FragmentExec.class);
            var fAgg = as(fragment.fragment(), Aggregate.class);
            as(fAgg.child(), EsRelation.class);

            // Now optimize the plan and assert the aggregation uses extent extraction
            var optimized = optimizedPlan(plan, testData.stats);
            limit = as(optimized, LimitExec.class);
            agg = as(limit.child(), AggregateExec.class);
            // Above the exchange (in coordinator) the aggregation is not using doc-values
            assertAggregation(agg, "extent", SpatialExtent.class, GEO_SHAPE, FieldExtractPreference.NONE);
            exchange = as(agg.child(), ExchangeExec.class);
            agg = as(exchange.child(), AggregateExec.class);
            // below the exchange (in data node) the aggregation is using a specific int[] which the aggregation needs to know about.
            var fieldExtractPreference = useDocValues ? FieldExtractPreference.EXTRACT_SPATIAL_BOUNDS : FieldExtractPreference.NONE;
            assertAggregation(agg, "extent", SpatialExtent.class, GEO_SHAPE, fieldExtractPreference);
            assertChildIsExtractedAs(agg, fieldExtractPreference, GEO_SHAPE);
        }
    }

    /**
     * This test verifies that the aggregation does not use spatial bounds extraction when the shape appears in an eval or filter.
     */
    public void testSpatialTypesAndStatsExtentOfShapesNegativeCases() {
        for (String query : new String[] { """
            FROM airports_city_boundaries
            | EVAL prefix = SUBSTRING(TO_STRING(city_boundary), 5)
            | STATS extent = ST_EXTENT_AGG(city_boundary) BY prefix""", """
            FROM airports_city_boundaries
            | WHERE STARTS_WITH(TO_STRING(city_boundary), "MULTIPOLYGON")
            | STATS extent = ST_EXTENT_AGG(city_boundary)""" }) {
            var testData = airportsCityBoundaries;
            var plan = physicalPlan(query, testData);

            var limit = as(plan, LimitExec.class);
            var agg = as(limit.child(), AggregateExec.class);
            assertAggregation(agg, "extent", SpatialExtent.class, GEO_SHAPE, FieldExtractPreference.NONE);

            var optimized = optimizedPlan(plan, testData.stats);
            limit = as(optimized, LimitExec.class);
            agg = as(limit.child(), AggregateExec.class);
            assertAggregation(agg, "extent", SpatialExtent.class, GEO_SHAPE, FieldExtractPreference.NONE);
            var exchange = as(agg.child(), ExchangeExec.class);
            agg = as(exchange.child(), AggregateExec.class);
            // Because the shape was used in EVAL/WHERE we cannot use doc-values bounds extraction optimization
            assertAggregation(agg, "extent", SpatialExtent.class, GEO_SHAPE, FieldExtractPreference.NONE);
            var exec = agg.child() instanceof FieldExtractExec ? agg : as(agg.child(), UnaryExec.class);
            assertChildIsExtractedAs(exec, FieldExtractPreference.NONE, GEO_SHAPE);
        }
    }

    /**
     * Test cartesian_shape bounds extraction occurs when the shape has doc-values and not otherwise.
     */
    public void testSpatialTypesAndStatsExtentOfCartesianShapesWithAndWithoutDocValues() {
        for (boolean hasDocValues : new boolean[] { true, false }) {
            var query = "FROM cartesian_multipolygons | STATS extent = ST_EXTENT_AGG(shape)";
            var testData = cartesianMultipolygons;
            var fieldExtractPreference = FieldExtractPreference.EXTRACT_SPATIAL_BOUNDS;
            if (hasDocValues == false) {
                query = "FROM cartesian_multipolygons_no_doc_values | STATS extent = ST_EXTENT_AGG(shape)";
                testData = cartesianMultipolygonsNoDocValues;
                fieldExtractPreference = FieldExtractPreference.NONE;
            }
            var plan = physicalPlan(query, testData);

            var limit = as(plan, LimitExec.class);
            var agg = as(limit.child(), AggregateExec.class);
            assertAggregation(agg, "extent", SpatialExtent.class, CARTESIAN_SHAPE, FieldExtractPreference.NONE);

            var optimized = optimizedPlan(plan, testData.stats);
            limit = as(optimized, LimitExec.class);
            agg = as(limit.child(), AggregateExec.class);
            assertAggregation(agg, "extent", SpatialExtent.class, CARTESIAN_SHAPE, FieldExtractPreference.NONE);
            var exchange = as(agg.child(), ExchangeExec.class);
            agg = as(exchange.child(), AggregateExec.class);
            // We extract bounds from doc-values into a special int[] which the aggregation needs to know about.
            assertAggregation(agg, "extent", "hasDocValues:" + hasDocValues, SpatialExtent.class, CARTESIAN_SHAPE, fieldExtractPreference);
            var exec = agg.child() instanceof FieldExtractExec ? agg : as(agg.child(), UnaryExec.class);
            // For cartesian_shape, the bounds extraction is done in the FieldExtractExec, so it does need to know about this
            assertChildIsExtractedAs(exec, fieldExtractPreference, CARTESIAN_SHAPE);
        }
    }

    /**
     * Test that ST_CENTROID_AGG on geo_shape uses centroid extraction from doc-values when available.
     * This is similar to bounds extraction for ST_EXTENT_AGG but extracts centroid data instead.
     */
    public void testSpatialTypesAndStatsCentroidOfGeoShapeUsesCentroidExtraction() {
        var query = "FROM airports_city_boundaries | STATS centroid = ST_CENTROID_AGG(city_boundary)";
        for (boolean useDocValues : new Boolean[] { true, false }) {
            var testData = useDocValues ? airportsCityBoundaries : airportsCityBoundariesNoDocValues;
            var plan = physicalPlan(query.replace("airports_city_boundaries", testData.index.name()), testData);

            var limit = as(plan, LimitExec.class);
            var agg = as(limit.child(), AggregateExec.class);
            // Before optimization the aggregation does not use centroid extraction
            assertAggregation(agg, "centroid", SpatialCentroid.class, GEO_SHAPE, FieldExtractPreference.NONE);

            var exchange = as(agg.child(), ExchangeExec.class);
            var fragment = as(exchange.child(), FragmentExec.class);
            var partialAgg = as(fragment.fragment(), Aggregate.class);
            as(partialAgg.child(), EsRelation.class);

            var optimized = optimizedPlan(plan, testData.stats);
            limit = as(optimized, LimitExec.class);
            agg = as(limit.child(), AggregateExec.class);
            // Above the exchange (in coordinator) the aggregation is not using doc-values
            assertAggregation(agg, "centroid", SpatialCentroid.class, GEO_SHAPE, FieldExtractPreference.NONE);
            exchange = as(agg.child(), ExchangeExec.class);
            agg = as(exchange.child(), AggregateExec.class);
            // below the exchange (in data node) the aggregation uses centroid extraction if doc-values are available
            var fieldExtractPreference = useDocValues ? FieldExtractPreference.EXTRACT_SPATIAL_CENTROID : FieldExtractPreference.NONE;
            assertAggregation(agg, "centroid", SpatialCentroid.class, GEO_SHAPE, fieldExtractPreference);
            assertChildIsExtractedAs(agg, fieldExtractPreference, GEO_SHAPE);
        }
    }

    /**
     * This test verifies that the aggregation does not use spatial centroid extraction when the shape appears in an eval or filter.
     */
    public void testSpatialTypesAndStatsCentroidOfShapesNegativeCases() {
        for (String query : new String[] { """
            FROM airports_city_boundaries
            | EVAL prefix = SUBSTRING(TO_STRING(city_boundary), 5)
            | STATS centroid = ST_CENTROID_AGG(city_boundary) BY prefix""", """
            FROM airports_city_boundaries
            | WHERE STARTS_WITH(TO_STRING(city_boundary), "MULTIPOLYGON")
            | STATS centroid = ST_CENTROID_AGG(city_boundary)""" }) {
            var testData = airportsCityBoundaries;
            var plan = physicalPlan(query, testData);

            var limit = as(plan, LimitExec.class);
            var agg = as(limit.child(), AggregateExec.class);
            assertAggregation(agg, "centroid", SpatialCentroid.class, GEO_SHAPE, FieldExtractPreference.NONE);

            var optimized = optimizedPlan(plan, testData.stats);
            limit = as(optimized, LimitExec.class);
            agg = as(limit.child(), AggregateExec.class);
            assertAggregation(agg, "centroid", SpatialCentroid.class, GEO_SHAPE, FieldExtractPreference.NONE);
            var exchange = as(agg.child(), ExchangeExec.class);
            agg = as(exchange.child(), AggregateExec.class);
            // Because the shape was used in EVAL/WHERE we cannot use doc-values centroid extraction optimization
            assertAggregation(agg, "centroid", SpatialCentroid.class, GEO_SHAPE, FieldExtractPreference.NONE);
            var exec = agg.child() instanceof FieldExtractExec ? agg : as(agg.child(), UnaryExec.class);
            assertChildIsExtractedAs(exec, FieldExtractPreference.NONE, GEO_SHAPE);
        }
    }

    /**
     * Test cartesian_shape centroid extraction occurs when the shape has doc-values and not otherwise.
     */
    public void testSpatialTypesAndStatsCentroidOfCartesianShapesWithAndWithoutDocValues() {
        for (boolean hasDocValues : new boolean[] { true, false }) {
            var query = "FROM cartesian_multipolygons | STATS centroid = ST_CENTROID_AGG(shape)";
            var testData = cartesianMultipolygons;
            var fieldExtractPreference = FieldExtractPreference.EXTRACT_SPATIAL_CENTROID;
            if (hasDocValues == false) {
                query = "FROM cartesian_multipolygons_no_doc_values | STATS centroid = ST_CENTROID_AGG(shape)";
                testData = cartesianMultipolygonsNoDocValues;
                fieldExtractPreference = FieldExtractPreference.NONE;
            }
            var plan = physicalPlan(query, testData);

            var limit = as(plan, LimitExec.class);
            var agg = as(limit.child(), AggregateExec.class);
            assertAggregation(agg, "centroid", SpatialCentroid.class, CARTESIAN_SHAPE, FieldExtractPreference.NONE);

            var optimized = optimizedPlan(plan, testData.stats);
            limit = as(optimized, LimitExec.class);
            agg = as(limit.child(), AggregateExec.class);
            assertAggregation(agg, "centroid", SpatialCentroid.class, CARTESIAN_SHAPE, FieldExtractPreference.NONE);
            var exchange = as(agg.child(), ExchangeExec.class);
            agg = as(exchange.child(), AggregateExec.class);
            // We extract centroid from doc-values into a special double[] which the aggregation needs to know about.
            assertAggregation(
                agg,
                "centroid",
                "hasDocValues:" + hasDocValues,
                SpatialCentroid.class,
                CARTESIAN_SHAPE,
                fieldExtractPreference
            );
            var exec = agg.child() instanceof FieldExtractExec ? agg : as(agg.child(), UnaryExec.class);
            // For cartesian_shape, the centroid extraction is done in the FieldExtractExec
            assertChildIsExtractedAs(exec, fieldExtractPreference, CARTESIAN_SHAPE);
        }
    }

    /**
     * Test combined ST_CENTROID_AGG and ST_EXTENT_AGG on the same geo_shape field.
     * When both aggregations are used on the same shape field with doc-values,
     * both should use EXTRACT_SPATIAL_BOUNDS_AND_CENTROID preference.
     */
    public void testSpatialTypesAndStatsBoundsAndCentroidOnSameGeoShape() {
        var query =
            "FROM airports_city_boundaries | STATS centroid = ST_CENTROID_AGG(city_boundary), extent = ST_EXTENT_AGG(city_boundary)";
        for (boolean useDocValues : new Boolean[] { true, false }) {
            var testData = useDocValues ? airportsCityBoundaries : airportsCityBoundariesNoDocValues;
            var plan = physicalPlan(query.replace("airports_city_boundaries", testData.index.name()), testData);

            var limit = as(plan, LimitExec.class);
            var agg = as(limit.child(), AggregateExec.class);
            // Before optimization the aggregations do not use doc-values extraction
            assertAggregation(agg, "centroid", SpatialCentroid.class, GEO_SHAPE, FieldExtractPreference.NONE);
            assertAggregation(agg, "extent", SpatialExtent.class, GEO_SHAPE, FieldExtractPreference.NONE);

            var exchange = as(agg.child(), ExchangeExec.class);
            var fragment = as(exchange.child(), FragmentExec.class);
            var partialAgg = as(fragment.fragment(), Aggregate.class);
            as(partialAgg.child(), EsRelation.class);

            var optimized = optimizedPlan(plan, testData.stats);
            limit = as(optimized, LimitExec.class);
            agg = as(limit.child(), AggregateExec.class);
            // Above the exchange (in coordinator) the aggregation is not using doc-values
            assertAggregation(agg, "centroid", SpatialCentroid.class, GEO_SHAPE, FieldExtractPreference.NONE);
            assertAggregation(agg, "extent", SpatialExtent.class, GEO_SHAPE, FieldExtractPreference.NONE);
            exchange = as(agg.child(), ExchangeExec.class);
            agg = as(exchange.child(), AggregateExec.class);
            // Below the exchange (in data node) both aggregations use combined bounds+centroid extraction if doc-values are available
            var fieldExtractPreference = useDocValues
                ? FieldExtractPreference.EXTRACT_SPATIAL_BOUNDS_AND_CENTROID
                : FieldExtractPreference.NONE;
            assertAggregation(agg, "centroid", "hasDocValues:" + useDocValues, SpatialCentroid.class, GEO_SHAPE, fieldExtractPreference);
            assertAggregation(agg, "extent", "hasDocValues:" + useDocValues, SpatialExtent.class, GEO_SHAPE, fieldExtractPreference);
            assertChildIsExtractedAs(agg, fieldExtractPreference, GEO_SHAPE);
        }
    }

    /**
     * Test combined ST_CENTROID_AGG and ST_EXTENT_AGG on different geo_shape and geo_point fields.
     * When each aggregation on different fields with different extractions,
     * the geo_point field should use DOC_VALUES preference and
     * the geo_shape field should use either EXTRACT_SPATIAL_BOUNDS or EXTRACT_SPATIAL_CENTROID preference.
     */
    public void testSpatialTypesAndStatsBoundsAndCentroidOnGeoPointAndGeoShape() {
        for (String query : new String[] {
            "FROM airports_city_boundaries | STATS centroid = ST_CENTROID_AGG(city_location), extent = ST_EXTENT_AGG(city_boundary)",
            "FROM airports_city_boundaries | STATS centroid = ST_CENTROID_AGG(city_boundary), extent = ST_EXTENT_AGG(city_location)" }) {
            boolean centroidOnShapes = query.contains("ST_CENTROID_AGG(city_boundary)");
            boolean extentOnShapes = query.contains("ST_EXTENT_AGG(city_boundary)");
            DataType centroidType = centroidOnShapes ? GEO_SHAPE : GEO_POINT;
            DataType extentType = extentOnShapes ? GEO_SHAPE : GEO_POINT;
            for (boolean useDocValues : new Boolean[] { true, false }) {
                var centroidExtractPreference = useDocValues
                    ? (centroidOnShapes ? FieldExtractPreference.EXTRACT_SPATIAL_CENTROID : FieldExtractPreference.DOC_VALUES)
                    : FieldExtractPreference.NONE;
                var extentExtractPreference = useDocValues
                    ? (extentOnShapes ? FieldExtractPreference.EXTRACT_SPATIAL_BOUNDS : FieldExtractPreference.DOC_VALUES)
                    : FieldExtractPreference.NONE;
                var testData = useDocValues ? airportsCityBoundaries : airportsCityBoundariesNoDocValues;
                var plan = physicalPlan(query.replace("airports_city_boundaries", testData.index.name()), testData);

                var limit = as(plan, LimitExec.class);
                var agg = as(limit.child(), AggregateExec.class);
                // Before optimization the aggregations do not use doc-values extraction
                assertAggregation(agg, "centroid", SpatialCentroid.class, centroidType, FieldExtractPreference.NONE);
                assertAggregation(agg, "extent", SpatialExtent.class, extentType, FieldExtractPreference.NONE);

                var exchange = as(agg.child(), ExchangeExec.class);
                var fragment = as(exchange.child(), FragmentExec.class);
                var partialAgg = as(fragment.fragment(), Aggregate.class);
                as(partialAgg.child(), EsRelation.class);

                var optimized = optimizedPlan(plan, testData.stats);
                limit = as(optimized, LimitExec.class);
                agg = as(limit.child(), AggregateExec.class);
                // Above the exchange (in coordinator) the aggregation is not using doc-values
                assertAggregation(agg, "centroid", SpatialCentroid.class, centroidType, FieldExtractPreference.NONE);
                assertAggregation(agg, "extent", SpatialExtent.class, extentType, FieldExtractPreference.NONE);
                exchange = as(agg.child(), ExchangeExec.class);
                agg = as(exchange.child(), AggregateExec.class);
                // Below the exchange (in data node) both aggregations use combined bounds+centroid extraction if doc-values are available
                assertAggregation(
                    agg,
                    "centroid",
                    "hasDocValues:" + useDocValues,
                    SpatialCentroid.class,
                    centroidType,
                    centroidExtractPreference
                );
                assertAggregation(agg, "extent", "hasDocValues:" + useDocValues, SpatialExtent.class, extentType, extentExtractPreference);
                var fieldExtractExec = as(agg.child(), FieldExtractExec.class);
                // Check that field extraction of points is from doc-values, and shapes from bounds or centroid depending on test function
                if (useDocValues) {
                    assertThat(
                        fieldExtractExec.docValuesAttributes().stream().map(Node::sourceText).toList(),
                        equalTo(List.of("city_location"))
                    );
                    if (extentOnShapes) {
                        assertThat(
                            fieldExtractExec.boundsAttributes().stream().map(Node::sourceText).toList(),
                            equalTo(List.of("city_boundary"))
                        );
                    }
                    if (centroidOnShapes) {
                        assertThat(
                            fieldExtractExec.centroidAttributes().stream().map(Node::sourceText).toList(),
                            equalTo(List.of("city_boundary"))
                        );
                    }
                } else {
                    assertThat(fieldExtractExec.docValuesAttributes(), equalTo(Set.of()));
                    assertThat(fieldExtractExec.boundsAttributes(), equalTo(Set.of()));
                    assertThat(fieldExtractExec.centroidAttributes(), equalTo(Set.of()));
                }
            }
        }
    }

    /**
     * Test combined ST_CENTROID_AGG and ST_EXTENT_AGG on the same cartesian_shape field.
     * When both aggregations are used on the same shape field with doc-values,
     * both should use EXTRACT_SPATIAL_BOUNDS_AND_CENTROID preference.
     */
    public void testSpatialTypesAndStatsBoundsAndCentroidOnSameCartesianShape() {
        for (boolean hasDocValues : new boolean[] { true, false }) {
            var query = "FROM cartesian_multipolygons | STATS centroid = ST_CENTROID_AGG(shape), extent = ST_EXTENT_AGG(shape)";
            var testData = cartesianMultipolygons;
            var fieldExtractPreference = FieldExtractPreference.EXTRACT_SPATIAL_BOUNDS_AND_CENTROID;
            if (hasDocValues == false) {
                query =
                    "FROM cartesian_multipolygons_no_doc_values | STATS centroid = ST_CENTROID_AGG(shape), extent = ST_EXTENT_AGG(shape)";
                testData = cartesianMultipolygonsNoDocValues;
                fieldExtractPreference = FieldExtractPreference.NONE;
            }
            var plan = physicalPlan(query, testData);

            var limit = as(plan, LimitExec.class);
            var agg = as(limit.child(), AggregateExec.class);
            // Before optimization the aggregations do not use doc-values extraction
            assertAggregation(agg, "centroid", SpatialCentroid.class, CARTESIAN_SHAPE, FieldExtractPreference.NONE);
            assertAggregation(agg, "extent", SpatialExtent.class, CARTESIAN_SHAPE, FieldExtractPreference.NONE);

            var optimized = optimizedPlan(plan, testData.stats);
            limit = as(optimized, LimitExec.class);
            agg = as(limit.child(), AggregateExec.class);
            // Above the exchange (in coordinator) the aggregation is not using doc-values
            assertAggregation(agg, "centroid", SpatialCentroid.class, CARTESIAN_SHAPE, FieldExtractPreference.NONE);
            assertAggregation(agg, "extent", SpatialExtent.class, CARTESIAN_SHAPE, FieldExtractPreference.NONE);
            var exchange = as(agg.child(), ExchangeExec.class);
            agg = as(exchange.child(), AggregateExec.class);
            // Below the exchange (in data node) both aggregations use combined bounds+centroid extraction if doc-values are available
            assertAggregation(
                agg,
                "centroid",
                "hasDocValues:" + hasDocValues,
                SpatialCentroid.class,
                CARTESIAN_SHAPE,
                fieldExtractPreference
            );
            assertAggregation(agg, "extent", "hasDocValues:" + hasDocValues, SpatialExtent.class, CARTESIAN_SHAPE, fieldExtractPreference);
            var exec = agg.child() instanceof FieldExtractExec ? agg : as(agg.child(), UnaryExec.class);
            assertChildIsExtractedAs(exec, fieldExtractPreference, CARTESIAN_SHAPE);
        }
    }

    /**
     * This tests all four combinations of geo_point and geo_shape with and without doc-values.
     * Since each will be extracted differently (points as encoded longs, and shapes as int[5] bounds representing Extents),
     * we want to verify that the combinations do not clash and work together.
     * The optimized query plan in the case when both points and shapes have doc-values will look like:
     * <code>
     * LimitExec[1000[INTEGER]]
     * \_AggregateExec[[],[
     *     SPATIALEXTENT(city_boundary{f}#13,true[BOOLEAN]) AS extent,
     *     SPATIALCENTROID(city_location{f}#12,true[BOOLEAN]) AS centroid
     *   ],FINAL,[...bounds attributes..., ...centroid attributes...],221]
     *   \_ExchangeExec[[...bounds attributes..., ...centroid attributes...],true]
     *     \_AggregateExec[[],[
     *         SPATIALEXTENT(city_boundary{f}#13,true[BOOLEAN]) AS extent,
     *         SPATIALCENTROID(city_location{f}#12,true[BOOLEAN]) AS centroid
     *       ],INITIAL,[...bounds attributes..., ...centroid attributes...],221]
     *       \_FieldExtractExec[city_boundary{f}#13, city_location{f}#12][city_location{f}#12],[city_boundary{f}#13]
     *         \_EsQueryExec[airports_city_boundaries], indexMode[standard], query[
     *             {"bool":{"should":[
     *               {"exists":{"field":"city_boundary","boost":1.0}},
     *               {"exists":{"field":"city_location","boost":1.0}}
     *             ],"boost":1.0}}
     *           ][_doc{f}#55], limit[], sort[] estimatedRowSize[225]
     * </code>
     */
    public void testMixedSpatialBoundsAndPointsExtracted() {
        var query = """
            FROM INDEX \
            | STATS extent = ST_EXTENT_AGG(city_boundary), centroid = ST_CENTROID_AGG(city_location)""";
        for (boolean pointDocValues : new Boolean[] { true, false }) {
            for (boolean shapeDocValues : new Boolean[] { true, false }) {
                var testData = pointDocValues
                    ? (shapeDocValues ? airportsCityBoundaries : airportsCityBoundariesNoShapeDocValues)
                    : (shapeDocValues ? airportsCityBoundariesNoPointDocValues : airportsCityBoundariesNoDocValues);
                var msg = "DocValues[point:" + pointDocValues + ", shape:" + shapeDocValues + "]";
                var plan = physicalPlan(query.replace("INDEX", testData.index.name()), testData);

                var limit = as(plan, LimitExec.class);
                var agg = as(limit.child(), AggregateExec.class);
                // Before optimization the aggregation does not use doc-values
                assertAggregation(agg, "extent", msg, SpatialExtent.class, GEO_SHAPE, FieldExtractPreference.NONE);
                assertAggregation(agg, "centroid", msg, SpatialCentroid.class, GEO_POINT, FieldExtractPreference.NONE);

                var exchange = as(agg.child(), ExchangeExec.class);
                var fragment = as(exchange.child(), FragmentExec.class);
                var fAgg = as(fragment.fragment(), Aggregate.class);
                as(fAgg.child(), EsRelation.class);

                // Now optimize the plan and assert the aggregation uses both doc-values and bounds extraction
                var optimized = optimizedPlan(plan, testData.stats);
                limit = as(optimized, LimitExec.class);
                agg = as(limit.child(), AggregateExec.class);
                // Above the exchange (in coordinator) the aggregation is not field-optimized.
                assertAggregation(agg, "extent", msg, SpatialExtent.class, GEO_SHAPE, FieldExtractPreference.NONE);
                assertAggregation(agg, "centroid", msg, SpatialCentroid.class, GEO_POINT, FieldExtractPreference.NONE);
                exchange = as(agg.child(), ExchangeExec.class);
                agg = as(exchange.child(), AggregateExec.class);
                var fieldExtractExec = as(agg.child(), FieldExtractExec.class);
                // below the exchange (in data node) the aggregation is field optimized.
                var shapeExtractPreference = shapeDocValues ? FieldExtractPreference.EXTRACT_SPATIAL_BOUNDS : FieldExtractPreference.NONE;
                assertAggregation(agg, "extent", msg, SpatialExtent.class, GEO_SHAPE, shapeExtractPreference);
                List<String> boundsAttributes = shapeDocValues ? List.of("city_boundary") : List.of();
                List<String> docValuesAttributes = pointDocValues ? List.of("city_location") : List.of();
                assertThat(fieldExtractExec.boundsAttributes().stream().map(Node::sourceText).toList(), equalTo(boundsAttributes));
                assertThat(fieldExtractExec.docValuesAttributes().stream().map(Node::sourceText).toList(), equalTo(docValuesAttributes));
            }
        }
    }

    /**
     * This test does not have real index fields, and therefor asserts that doc-values field extraction does NOT occur.
     * Before local optimizations:
     * <code>
     * LimitExec[1000[INTEGER]]
     * \_AggregateExec[[],[SPATIALCENTROID(__centroid_SPATIALCENTROID@ec8dd77e{r}#7) AS centroid],FINAL,null]
     *   \_AggregateExec[[],[SPATIALCENTROID(__centroid_SPATIALCENTROID@ec8dd77e{r}#7) AS centroid],PARTIAL,null]
     *     \_EvalExec[[[1 1 0 0 0 0 0 30 e2 4c 7c 45 40 0 0 e0 92 b0 82 2d 40][GEO_POINT] AS __centroid_SPATIALCENTROID@ec8dd77e]]
     *       \_RowExec[[[50 4f 49 4e 54 28 34 32 2e 39 37 31 30 39 36 32 39 39 35 38 38 36 38 20 31 34 2e 37 35 35 32 35 33 34 30 30
     *       36 35 33 36 29][KEYWORD] AS wkt]]
     * </code>
     * After local optimizations we expect no changes because field is extracted:
     * <code>
     * LimitExec[1000[INTEGER]]
     * \_AggregateExec[[],[SPATIALCENTROID(__centroid_SPATIALCENTROID@7ff910a{r}#7) AS centroid],SINGLE,50]
     *     \_EvalExec[[[1 1 0 0 0 0 0 30 e2 4c 7c 45 40 0 0 e0 92 b0 82 2d 40][GEO_POINT] AS __centroid_SPATIALCENTROID@7ff910a]]
     *       \_RowExec[[[50 4f 49 4e 54 28 34 32 2e 39 37 31 30 39 36 32 39 39 35 38 38 36 38 20 31 34 2e 37 35 35 32 35 33 34 30 30
     *       36 35 33 36 29][KEYWORD] AS wkt]]
     * </code>
     */
    public void testSpatialTypesAndStatsUseDocValuesNestedLiteral() {
        var plan = this.physicalPlan("""
            row wkt = "POINT(42.97109629958868 14.7552534006536)"
            | stats centroid = st_centroid_agg(to_geopoint(wkt))
            """, airports);

        var limit = as(plan, LimitExec.class);
        var agg = as(limit.child(), AggregateExec.class);
        assertThat("Aggregation is SINGLE", agg.getMode(), equalTo(SINGLE));
        assertThat("No groupings in aggregation", agg.groupings().size(), equalTo(0));
        assertAggregation(agg, "centroid", SpatialCentroid.class, GEO_POINT, FieldExtractPreference.NONE);
        var eval = as(agg.child(), EvalExec.class);
        as(eval.child(), LocalSourceExec.class);

        // Now optimize the plan and assert the same plan again, since no FieldExtractExec is added
        var optimized = optimizedPlan(plan);
        limit = as(optimized, LimitExec.class);
        agg = as(limit.child(), AggregateExec.class);
        assertThat("Aggregation is SINGLE", agg.getMode(), equalTo(SINGLE));
        assertThat("No groupings in aggregation", agg.groupings().size(), equalTo(0));
        assertAggregation(agg, "centroid", SpatialCentroid.class, GEO_POINT, FieldExtractPreference.NONE);
        eval = as(agg.child(), EvalExec.class);
        as(eval.child(), LocalSourceExec.class);
    }

    /**
     * Before local optimizations:
     * <code>
     * LimitExec[1000[INTEGER]]
     * \_AggregateExec[[],[SPATIALCENTROID(location{f}#11) AS centroid, COUNT([2a][KEYWORD]) AS count],FINAL,null]
     *   \_ExchangeExec[[xVal{r}#12, xDel{r}#13, yVal{r}#14, yDel{r}#15, count{r}#16, count{r}#17, seen{r}#18],true]
     *     \_FragmentExec[filter=null, estimatedRowSize=0, fragment=[
     * Aggregate[[],[SPATIALCENTROID(location{f}#11) AS centroid, COUNT([2a][KEYWORD]) AS count]]
     * \_EsRelation[airports][abbrev{f}#7, location{f}#11, name{f}#8, scalerank{f..]]]
     * </code>
     * After local optimizations:
     * <code>
     * LimitExec[1000[INTEGER]]
     * \_AggregateExec[[],[SPATIALCENTROID(location{f}#11) AS centroid, COUNT([2a][KEYWORD]) AS count],FINAL,58]
     *   \_ExchangeExec[[xVal{r}#12, xDel{r}#13, yVal{r}#14, yDel{r}#15, count{r}#16, count{r}#17, seen{r}#18],true]
     *     \_AggregateExec[[],[COUNT([2a][KEYWORD]) AS count, SPATIALCENTROID(location{f}#11) AS centroid],PARTIAL,58]
     *       \_FieldExtractExec[location{f}#11][location{f}#11]
     *         \_EsQueryExec[airports], query[][_doc{f}#33], limit[], sort[] estimatedRowSize[54]
     * </code>
     * Note the FieldExtractExec has 'location' set for stats: FieldExtractExec[location{f}#9][location{f}#9]
     */
    public void testSpatialTypesAndStatsUseDocValuesMultiAggregations() {
        var plan = this.physicalPlan("""
            from airports
            | stats centroid = st_centroid_agg(location), count = COUNT()
            """, airports);

        var limit = as(plan, LimitExec.class);
        var agg = as(limit.child(), AggregateExec.class);
        assertThat("No groupings in aggregation", agg.groupings().size(), equalTo(0));
        // Before optimization the aggregation does not use doc-values
        assertAggregation(agg, "count", Count.class);
        assertAggregation(agg, "centroid", SpatialCentroid.class, GEO_POINT, FieldExtractPreference.NONE);

        var exchange = as(agg.child(), ExchangeExec.class);
        var fragment = as(exchange.child(), FragmentExec.class);
        var fAgg = as(fragment.fragment(), Aggregate.class);
        as(fAgg.child(), EsRelation.class);

        // Now optimize the plan and assert the aggregation uses doc-values
        var optimized = optimizedPlan(plan);
        limit = as(optimized, LimitExec.class);
        agg = as(limit.child(), AggregateExec.class);
        // Above the exchange (in coordinator) the aggregation is not using doc-values
        assertAggregation(agg, "count", Count.class);
        assertAggregation(agg, "centroid", SpatialCentroid.class, GEO_POINT, FieldExtractPreference.NONE);
        exchange = as(agg.child(), ExchangeExec.class);
        agg = as(exchange.child(), AggregateExec.class);
        assertThat("Aggregation is PARTIAL", agg.getMode(), equalTo(INITIAL));
        // below the exchange (in data node) the aggregation is using doc-values
        assertAggregation(agg, "count", Count.class);
        assertAggregation(agg, "centroid", SpatialCentroid.class, GEO_POINT, FieldExtractPreference.DOC_VALUES);
        assertChildIsGeoPointExtract(agg, FieldExtractPreference.DOC_VALUES);
    }

    /**
     * Before local optimizations:
     * <code>
     * LimitExec[1000[INTEGER]]
     * \_AggregateExec[[],[SPATIALCENTROID(location{f}#14) AS airports, SPATIALCENTROID(city_location{f}#17) AS cities, COUNT([2a][KEY
     * WORD]) AS count],FINAL,null]
     *   \_ExchangeExec[[xVal{r}#18, xDel{r}#19, yVal{r}#20, yDel{r}#21, count{r}#22, xVal{r}#23, xDel{r}#24, yVal{r}#25, yDel{r}#26,
     * count{r}#27, count{r}#28, seen{r}#29],true]
     *     \_FragmentExec[filter=null, estimatedRowSize=0, fragment=[
     * Aggregate[[],[SPATIALCENTROID(location{f}#14) AS airports, SPATIALCENTROID(city_location{f}#17) AS cities, COUNT([2a][KEY
     * WORD]) AS count]]
     * \_EsRelation[airports][abbrev{f}#10, city{f}#16, city_location{f}#17, coun..]]]
     * </code>
     * After local optimizations:
     * <code>
     * LimitExec[1000[INTEGER]]
     * \_AggregateExec[[],[SPATIALCENTROID(location{f}#14) AS airports, SPATIALCENTROID(city_location{f}#17) AS cities, COUNT([2a][KEY
     * WORD]) AS count],FINAL,108]
     *   \_ExchangeExec[[xVal{r}#18, xDel{r}#19, yVal{r}#20, yDel{r}#21, count{r}#22, xVal{r}#23, xDel{r}#24, yVal{r}#25, yDel{r}#26,
     * count{r}#27, count{r}#28, seen{r}#29],true]
     *     \_AggregateExec[[],[SPATIALCENTROID(location{f}#14) AS airports, SPATIALCENTROID(city_location{f}#17) AS cities, COUNT([2a][KEY
     * WORD]) AS count],PARTIAL,108]
     *       \_FieldExtractExec[location{f}#14, city_location{f}#17][location{f}#14, city_location{f}#17]
     *         \_EsQueryExec[airports], query[][_doc{f}#53], limit[], sort[] estimatedRowSize[104]
     * </code>
     * Note the FieldExtractExec has 'location' set for stats: FieldExtractExec[location{f}#9][location{f}#9]
     */
    public void testSpatialTypesAndStatsUseDocValuesMultiSpatialAggregations() {
        var plan = this.physicalPlan("""
            FROM airports
            | STATS airports=ST_CENTROID_AGG(location), cities=ST_CENTROID_AGG(city_location), count=COUNT()
            """, airports);

        var limit = as(plan, LimitExec.class);
        var agg = as(limit.child(), AggregateExec.class);
        assertThat("No groupings in aggregation", agg.groupings().size(), equalTo(0));
        // Before optimization the aggregation does not use doc-values
        assertAggregation(agg, "count", Count.class);
        assertAggregation(agg, "airports", SpatialCentroid.class, GEO_POINT, FieldExtractPreference.NONE);
        assertAggregation(agg, "cities", SpatialCentroid.class, GEO_POINT, FieldExtractPreference.NONE);

        var exchange = as(agg.child(), ExchangeExec.class);
        var fragment = as(exchange.child(), FragmentExec.class);
        var fAgg = as(fragment.fragment(), Aggregate.class);
        as(fAgg.child(), EsRelation.class);

        // Now optimize the plan and assert the aggregation uses doc-values
        var optimized = optimizedPlan(plan);
        limit = as(optimized, LimitExec.class);
        agg = as(limit.child(), AggregateExec.class);
        // Above the exchange (in coordinator) the aggregation is not using doc-values
        assertAggregation(agg, "count", Count.class);
        assertAggregation(agg, "airports", SpatialCentroid.class, GEO_POINT, FieldExtractPreference.NONE);
        assertAggregation(agg, "cities", SpatialCentroid.class, GEO_POINT, FieldExtractPreference.NONE);
        exchange = as(agg.child(), ExchangeExec.class);
        agg = as(exchange.child(), AggregateExec.class);
        assertThat("Aggregation is PARTIAL", agg.getMode(), equalTo(INITIAL));
        // below the exchange (in data node) the aggregation is using doc-values
        assertAggregation(agg, "count", Count.class);
        assertAggregation(agg, "airports", SpatialCentroid.class, GEO_POINT, FieldExtractPreference.DOC_VALUES);
        assertAggregation(agg, "cities", SpatialCentroid.class, GEO_POINT, FieldExtractPreference.DOC_VALUES);
        assertChildIsGeoPointExtract(agg, FieldExtractPreference.DOC_VALUES);
    }

    /**
     * Reproducer for https://github.com/elastic/elasticsearch/issues/149814.
     * When {@code ST_CENTROID_AGG(location)} marks {@code location} for doc-values extraction, the
     * {@code BinarySpatialFunction} scan in {@code SpatialDocValuesExtraction} also adds {@code city_location}
     * to {@code foundAttributes} (because {@code ST_DISTANCE(location, city_location)} is a
     * {@code BinarySpatialFunction} whose both {@code FieldAttribute} operands are eligible for doc-values).
     * Both fields must therefore be extracted as {@code DOC_VALUES} and the {@code ST_DISTANCE} evaluator
     * must use the {@code DocValuesAndDocValues} variant. Previously only {@code DocValuesAndSource} existed,
     * so the right-hand {@code LongBlock} was incorrectly cast to {@code BytesRefBlock}, causing a
     * {@code ClassCastException} at runtime.
     */
    public void testSpatialStDistanceBothFieldsDocValues() {
        // AVG decomposes to SUM/COUNT + a final division EvalExec, so the physical plan has a
        // ProjectExec -> EvalExec (division) -> LimitExec -> AggregateExec(FINAL) on top.
        // Both location and city_location must be independently used by a spatial aggregation so that
        // Phase 1 of SpatialDocValuesExtraction adds BOTH to foundAttributes. Only then does Phase 2
        // call withDocValues(true, true) on ST_DISTANCE — the scenario that previously caused a crash.
        var optimized = optimizedPlan(this.physicalPlan("""
            FROM airports
            | STATS centroid = ST_CENTROID_AGG(location), city_centroid = ST_CENTROID_AGG(city_location),
                    avg_dist = AVG(ST_DISTANCE(location, city_location))
            """, airports));

        // Navigate past the AVG decomposition wrappers to the FINAL aggregation
        var project = as(optimized, ProjectExec.class);
        var evalDiv = as(project.child(), EvalExec.class);
        var limit = as(evalDiv.child(), LimitExec.class);
        var agg = as(limit.child(), AggregateExec.class);
        assertThat("Outer aggregation is FINAL", agg.getMode(), equalTo(FINAL));
        assertAggregation(agg, "centroid", SpatialCentroid.class, GEO_POINT, FieldExtractPreference.NONE);

        var exchange = as(agg.child(), ExchangeExec.class);
        agg = as(exchange.child(), AggregateExec.class);
        assertThat("Aggregation is PARTIAL", agg.getMode(), equalTo(INITIAL));
        assertAggregation(agg, "centroid", SpatialCentroid.class, GEO_POINT, FieldExtractPreference.DOC_VALUES);

        // ST_DISTANCE(location, city_location) is pre-evaluated in an EvalExec before the aggregation.
        // Both location and city_location must be extracted via doc-values because ST_DISTANCE is a
        // BinarySpatialFunction whose both FieldAttribute operands get added to foundAttributes by the
        // SpatialDocValuesExtraction rule. The DocValuesAndDocValues evaluator variant handles
        // the resulting LongBlock+LongBlock case; without it a ClassCastException occurs at runtime.
        var evalExec = as(agg.child(), EvalExec.class);
        var fieldExtract = as(evalExec.child(), FieldExtractExec.class);
        var dvNames = fieldExtract.docValuesAttributes().stream().map(Attribute::name).collect(Collectors.toSet());
        assertThat("location extracted via doc-values", dvNames, hasItem("location"));
        assertThat("city_location extracted via doc-values", dvNames, hasItem("city_location"));

        // Verify that the ST_DISTANCE expression in the EvalExec has both leftDocValues and rightDocValues set.
        // collectLeaves() skips ST_DISTANCE because it has children, so use forEachDown instead.
        List<StDistance> stDistances = new ArrayList<>();
        evalExec.fields().forEach(alias -> alias.forEachDown(StDistance.class, stDistances::add));
        assertThat("ST_DISTANCE found in EvalExec fields", stDistances, is(not(empty())));
        var stDist = stDistances.get(0);
        assertTrue("ST_DISTANCE left field uses doc-values", stDist.leftDocValues());
        assertTrue("ST_DISTANCE right field uses doc-values", stDist.rightDocValues());
    }

    /**
     * Before local optimizations:
     * <code>
     * LimitExec[1000[INTEGER]]
     * \_AggregateExec[[],[SPATIALCENTROID(location{f}#12) AS centroid, COUNT([2a][KEYWORD]) AS count],FINAL,null]
     *   \_ExchangeExec[[xVal{r}#13, xDel{r}#14, yVal{r}#15, yDel{r}#16, count{r}#17, count{r}#18, seen{r}#19],true]
     *     \_FragmentExec[filter=null, estimatedRowSize=0, fragment=[
     * Aggregate[[],[SPATIALCENTROID(location{f}#12) AS centroid, COUNT([2a][KEYWORD]) AS count]]
     * \_Filter[scalerank{f}#10 == 9[INTEGER]]
     *   \_EsRelation[airports][abbrev{f}#8, location{f}#12, name{f}#9, scalerank{f..]]]
     * </code>
     * After local optimizations:
     * <code>
     * LimitExec[1000[INTEGER]]
     * \_AggregateExec[[],[SPATIALCENTROID(location{f}#11) AS centroid, COUNT([2a][KEYWORD]) AS count],FINAL,58]
     *   \_ExchangeExec[[xVal{r}#12, xDel{r}#13, yVal{r}#14, yDel{r}#15, count{r}#16, count{r}#17, seen{r}#18],true]
     *     \_AggregateExec[[],[COUNT([2a][KEYWORD]) AS count, SPATIALCENTROID(location{f}#11) AS centroid],PARTIAL,58]
     *       \_FieldExtractExec[location{f}#11][location{f}#11]
     *         \_EsQueryExec[airports], query[{"esql_single_value":{"field":"scalerank","next":{"term":{"scalerank":{"value":9}}},
     *                                         "source":"scalerank == 9@2:9"}}][_doc{f}#34], limit[], sort[] estimatedRowSize[54]
     * </code>
     * Note the FieldExtractExec has 'location' set for stats: FieldExtractExec[location{f}#9][location{f}#9]
     */
    public void testSpatialTypesAndStatsUseDocValuesMultiAggregationsFiltered() {
        var plan = this.physicalPlan("""
            FROM airports
            | WHERE scalerank == 9
            | STATS centroid=ST_CENTROID_AGG(location), count=COUNT()
            """, airports);

        var limit = as(plan, LimitExec.class);
        var agg = as(limit.child(), AggregateExec.class);
        assertThat("No groupings in aggregation", agg.groupings().size(), equalTo(0));
        // Before optimization the aggregation does not use doc-values
        assertAggregation(agg, "count", Count.class);
        assertAggregation(agg, "centroid", SpatialCentroid.class, GEO_POINT, FieldExtractPreference.NONE);

        var exchange = as(agg.child(), ExchangeExec.class);
        var fragment = as(exchange.child(), FragmentExec.class);
        var fAgg = as(fragment.fragment(), Aggregate.class);
        var filter = as(fAgg.child(), Filter.class);
        assertFilterCondition(filter, Equals.class, "scalerank", 9);
        as(filter.child(), EsRelation.class);

        // Now optimize the plan and assert the aggregation uses doc-values
        var optimized = optimizedPlan(plan);
        limit = as(optimized, LimitExec.class);
        agg = as(limit.child(), AggregateExec.class);
        // Above the exchange (in coordinator) the aggregation is not using doc-values
        assertAggregation(agg, "count", Count.class);
        assertAggregation(agg, "centroid", SpatialCentroid.class, GEO_POINT, FieldExtractPreference.NONE);
        exchange = as(agg.child(), ExchangeExec.class);
        agg = as(exchange.child(), AggregateExec.class);
        assertThat("Aggregation is PARTIAL", agg.getMode(), equalTo(INITIAL));
        // below the exchange (in data node) the aggregation is using doc-values
        assertAggregation(agg, "count", Count.class);
        assertAggregation(agg, "centroid", SpatialCentroid.class, GEO_POINT, FieldExtractPreference.DOC_VALUES);
        var source = assertChildIsGeoPointExtract(agg, FieldExtractPreference.DOC_VALUES);
        var qb = as(source.query(), SingleValueQuery.Builder.class);
        assertThat("Expected predicate to be passed to Lucene query", qb.source().text(), equalTo("scalerank == 9"));
    }

    /**
     * Before local optimizations:
     * <code>
     * LimitExec[1000[INTEGER]]
     * \_AggregateExec[[scalerank{f}#10],[SPATIALCENTROID(location{f}#12) AS centroid, COUNT([2a][KEYWORD]) AS count, scalerank{f}#10],
     * FINAL,null]
     *   \_ExchangeExec[[scalerank{f}#10, xVal{r}#13, xDel{r}#14, yVal{r}#15, yDel{r}#16, count{r}#17, count{r}#18, seen{r}#19],true]
     *     \_FragmentExec[filter=null, estimatedRowSize=0, fragment=[
     * Aggregate[[scalerank{f}#10],[SPATIALCENTROID(location{f}#12) AS centroid, COUNT([2a][KEYWORD]) AS count, scalerank{f}#10]]
     * \_EsRelation[airports][abbrev{f}#8, location{f}#12, name{f}#9, scalerank{f..]]]
     * </code>
     * After local optimizations:
     * <code>
     * LimitExec[1000[INTEGER]]
     * \_AggregateExec[[scalerank{f}#10],[SPATIALCENTROID(location{f}#12) AS centroid, COUNT([2a][KEYWORD]) AS count, scalerank{f}#10],
     * FINAL,62]
     *   \_ExchangeExec[[scalerank{f}#10, xVal{r}#13, xDel{r}#14, yVal{r}#15, yDel{r}#16, count{r}#17, count{r}#18, seen{r}#19],true]
     *     \_AggregateExec[[scalerank{f}#10],[SPATIALCENTROID(location{f}#12) AS centroid, COUNT([2a][KEYWORD]) AS count, scalerank{f}#10],
     * PARTIAL,62]
     *       \_FieldExtractExec[location{f}#12][location{f}#12]
     *         \_EsQueryExec[airports], query[][_doc{f}#34], limit[], sort[] estimatedRowSize[54]
     * </code>
     * Note the FieldExtractExec has 'location' set for stats: FieldExtractExec[location{f}#9][location{f}#9]
     */
    public void testSpatialTypesAndStatsUseDocValuesMultiAggregationsGrouped() {
        for (boolean useDocValues : new boolean[] { false }) {
            var testData = useDocValues ? airports : airportsNoDocValues;
            var fieldExtractPreference = useDocValues ? FieldExtractPreference.DOC_VALUES : FieldExtractPreference.NONE;
            var plan = this.physicalPlan("""
                FROM airports
                | STATS centroid=ST_CENTROID_AGG(location), count=COUNT() BY scalerank
                """.replace("airports", testData.index.name()), testData);

            var limit = as(plan, LimitExec.class);
            var agg = as(limit.child(), AggregateExec.class);
            assertThat("One grouping in aggregation", agg.groupings().size(), equalTo(1));
            var att = as(agg.groupings().get(0), Attribute.class);
            assertThat(att.name(), equalTo("scalerank"));
            // Before optimization the aggregation does not use doc-values
            assertAggregation(agg, "count", Count.class);
            assertAggregation(agg, "centroid", SpatialCentroid.class, GEO_POINT, FieldExtractPreference.NONE);

            var exchange = as(agg.child(), ExchangeExec.class);
            var fragment = as(exchange.child(), FragmentExec.class);
            var fAgg = as(fragment.fragment(), Aggregate.class);
            as(fAgg.child(), EsRelation.class);

            // Now optimize the plan and assert the aggregation uses doc-values
            var optimized = optimizedPlan(plan, testData.stats);
            limit = as(optimized, LimitExec.class);
            agg = as(limit.child(), AggregateExec.class);
            att = as(agg.groupings().get(0), Attribute.class);
            assertThat(att.name(), equalTo("scalerank"));
            // Above the exchange (in coordinator) the aggregation is not using doc-values
            assertAggregation(agg, "count", Count.class);
            assertAggregation(agg, "centroid", SpatialCentroid.class, GEO_POINT, FieldExtractPreference.NONE);
            exchange = as(agg.child(), ExchangeExec.class);
            agg = as(exchange.child(), AggregateExec.class);
            assertThat("Aggregation is PARTIAL", agg.getMode(), equalTo(INITIAL));
            att = as(agg.groupings().get(0), Attribute.class);
            assertThat(att.name(), equalTo("scalerank"));
            // below the exchange (in data node) the aggregation is using doc-values
            assertAggregation(agg, "count", Count.class);
            assertAggregation(agg, "centroid", SpatialCentroid.class, GEO_POINT, fieldExtractPreference);
            assertChildIsGeoPointExtract(agg, fieldExtractPreference);
        }
    }

    /**
     * Before local optimizations:
     * <code>
     * LimitExec[1000[INTEGER]]
     * \_AggregateExec[[],[SPATIALCENTROID(centroid{r}#4) AS centroid, SUM(count{r}#6) AS count],FINAL,null]
     *   \_AggregateExec[[],[SPATIALCENTROID(centroid{r}#4) AS centroid, SUM(count{r}#6) AS count],PARTIAL,null]
     *     \_AggregateExec[[scalerank{f}#16],[SPATIALCENTROID(location{f}#18) AS centroid, COUNT([2a][KEYWORD]) AS count],FINAL,null]
     *       \_ExchangeExec[[scalerank{f}#16, xVal{r}#19, xDel{r}#20, yVal{r}#21, yDel{r}#22, count{r}#23, count{r}#24, seen{r}#25],true]
     *         \_FragmentExec[filter=null, estimatedRowSize=0, fragment=[
     * Aggregate[[scalerank{f}#16],[SPATIALCENTROID(location{f}#18) AS centroid, COUNT([2a][KEYWORD]) AS count]]
     * \_EsRelation[airports][abbrev{f}#14, location{f}#18, name{f}#15, scalerank..]]]
     * </code>
     * After local optimizations:
     * <code>
     * LimitExec[1000[INTEGER]]
     * \_AggregateExec[[],[SPATIALCENTROID(centroid{r}#4) AS centroid, SUM(count{r}#6) AS count],SINGLE,58]
     *     \_AggregateExec[[scalerank{f}#16],[SPATIALCENTROID(location{f}#18) AS centroid, COUNT([2a][KEYWORD]) AS count],FINAL,58]
     *       \_ExchangeExec[[scalerank{f}#16, xVal{r}#19, xDel{r}#20, yVal{r}#21, yDel{r}#22, count{r}#23, count{r}#24, seen{r}#25],true]
     *         \_AggregateExec[[scalerank{f}#16],[SPATIALCENTROID(location{f}#18) AS centroid, COUNT([2a][KEYWORD]) AS count],PARTIAL,58]
     *           \_FieldExtractExec[scalerank{f}#16][location{f}#18][location{f}#18]
     *             \_EsQueryExec[airports], query[][_doc{f}#42], limit[], sort[] estimatedRowSize[54]
     * </code>
     * Note the FieldExtractExec has 'location' set for stats: FieldExtractExec[location{f}#9][location{f}#9]
     */
    public void testSpatialTypesAndStatsUseDocValuesMultiAggregationsGroupedAggregated() {
        var plan = this.physicalPlan("""
            FROM airports
            | STATS centroid=ST_CENTROID_AGG(location), count=COUNT() BY scalerank
            | STATS centroid=ST_CENTROID_AGG(centroid), count=SUM(count)
            """, airports);

        var limit = as(plan, LimitExec.class);
        var agg = as(limit.child(), AggregateExec.class);
        assertThat("Aggregation is SINGLE", agg.getMode(), equalTo(SINGLE));
        assertThat("No groupings in aggregation", agg.groupings().size(), equalTo(0));
        assertAggregation(agg, "count", Sum.class);
        assertAggregation(agg, "centroid", SpatialCentroid.class, GEO_POINT, FieldExtractPreference.NONE);
        agg = as(agg.child(), AggregateExec.class);
        assertThat("Aggregation is FINAL", agg.getMode(), equalTo(FINAL));
        assertThat("One grouping in aggregation", agg.groupings().size(), equalTo(1));
        var att = as(agg.groupings().get(0), Attribute.class);
        assertThat(att.name(), equalTo("scalerank"));
        assertAggregation(agg, "count", Count.class);
        assertAggregation(agg, "centroid", SpatialCentroid.class, GEO_POINT, FieldExtractPreference.NONE);

        var exchange = as(agg.child(), ExchangeExec.class);
        var fragment = as(exchange.child(), FragmentExec.class);
        var fAgg = as(fragment.fragment(), Aggregate.class);
        as(fAgg.child(), EsRelation.class);

        // Now optimize the plan and assert the aggregation uses doc-values
        var optimized = optimizedPlan(plan);
        limit = as(optimized, LimitExec.class);
        agg = as(limit.child(), AggregateExec.class);
        assertThat("Aggregation is SINGLE", agg.getMode(), equalTo(SINGLE));
        assertThat("No groupings in aggregation", agg.groupings().size(), equalTo(0));
        assertAggregation(agg, "count", Sum.class);
        assertAggregation(agg, "centroid", SpatialCentroid.class, GEO_POINT, FieldExtractPreference.NONE);
        agg = as(agg.child(), AggregateExec.class);
        assertThat("Aggregation is FINAL", agg.getMode(), equalTo(FINAL));
        assertThat("One grouping in aggregation", agg.groupings().size(), equalTo(1));
        att = as(agg.groupings().get(0), Attribute.class);
        assertThat(att.name(), equalTo("scalerank"));
        assertAggregation(agg, "count", Count.class);
        assertAggregation(agg, "centroid", SpatialCentroid.class, GEO_POINT, FieldExtractPreference.NONE);
        exchange = as(agg.child(), ExchangeExec.class);
        agg = as(exchange.child(), AggregateExec.class);
        assertThat("One grouping in aggregation", agg.groupings().size(), equalTo(1));
        att = as(agg.groupings().get(0), Attribute.class);
        assertThat(att.name(), equalTo("scalerank"));
        // below the exchange (in data node) the aggregation is using doc-values
        assertThat("Aggregation is PARTIAL", agg.getMode(), equalTo(INITIAL));
        assertAggregation(agg, "count", Count.class);
        assertAggregation(agg, "centroid", SpatialCentroid.class, GEO_POINT, FieldExtractPreference.DOC_VALUES);
        assertChildIsGeoPointExtract(agg, FieldExtractPreference.DOC_VALUES);
    }

    /**
     * Plan:
     * <code>
     * LimitExec[1000[INTEGER]]
     * \_AggregateExec[[],[SPATIALCENTROID(city_location{f}#16) AS centroid],FINAL,null]
     *   \_ExchangeExec[[xVal{r}#24, xDel{r}#25, yVal{r}#26, yDel{r}#27, count{r}#28],true]
     *     \_FragmentExec[filter=null, estimatedRowSize=0, fragment=[
     * Aggregate[[],[SPATIALCENTROID(city_location{f}#16) AS centroid]]
     * \_Enrich[ANY,[63 69 74 79 5f 62 6f 75 6e 64 61 72 69 65 73][KEYWORD],city_location{f}#16,{"geo_match":{"indices":[],"match
     * _field":"city_boundary","enrich_fields":["city","airport","region","city_boundary"]}},{=airport_city_boundaries
     * },[airport{r}#21, region{r}#22, city_boundary{r}#23]]
     *   \_EsRelation[airports][abbrev{f}#9, city{f}#15, city_location{f}#16, count..]]]
     * </code>
     * Optimized:
     * <code>
     * LimitExec[1000[INTEGER]]
     * \_AggregateExec[[],[SPATIALCENTROID(city_location{f}#16) AS centroid],FINAL,50]
     *   \_ExchangeExec[[xVal{r}#24, xDel{r}#25, yVal{r}#26, yDel{r}#27, count{r}#28],true]
     *     \_AggregateExec[[],[SPATIALCENTROID(city_location{f}#16) AS centroid],PARTIAL,50]
     *       \_EnrichExec[ANY,geo_match,city_location{f}#16,city_boundaries,city_boundary,{=airport_city_boundaries},[airport{r}#21,
     *                    region{r}#22, city_boundary{r}#23]]
     *         \_FieldExtractExec[city_location{f}#16][city_location{f}#16]
     *           \_EsQueryExec[airports], query[{"exists":{"field":"city_location","boost":1.0}}][_doc{f}#46], limit[], sort[]
     *                         estimatedRowSize[204]
     * </code>
     * Note the FieldExtractExec has 'city_location' set for doc-values: FieldExtractExec[city_location{f}#16][city_location{f}#16]
     */
    public void testEnrichBeforeSpatialAggregationSupportsDocValues() {
        var plan = physicalPlan("""
            from airports
            | enrich city_boundaries ON city_location WITH airport, region, city_boundary
            | stats centroid = st_centroid_agg(city_location)
            """, airports);

        var limit = as(plan, LimitExec.class);
        var agg = as(limit.child(), AggregateExec.class);
        // Before optimization the aggregation does not use doc-values
        assertAggregation(agg, "centroid", SpatialCentroid.class, GEO_POINT, FieldExtractPreference.NONE);

        var exchange = as(agg.child(), ExchangeExec.class);
        var fragment = as(exchange.child(), FragmentExec.class);
        var fAgg = as(fragment.fragment(), Aggregate.class);
        var enrich = as(fAgg.child(), Enrich.class);
        assertThat(enrich.mode(), equalTo(Enrich.Mode.ANY));
        assertThat(enrich.concreteIndices(), equalTo(Map.of("", "airport_city_boundaries")));
        assertThat(enrich.enrichFields().size(), equalTo(3));
        as(enrich.child(), EsRelation.class);

        // Now optimize the plan and assert the aggregation uses doc-values
        var optimized = optimizedPlan(plan);
        limit = as(optimized, LimitExec.class);
        agg = as(limit.child(), AggregateExec.class);
        // Above the exchange (in coordinator) the aggregation is not using doc-values
        assertAggregation(agg, "centroid", SpatialCentroid.class, GEO_POINT, FieldExtractPreference.NONE);
        exchange = as(agg.child(), ExchangeExec.class);
        agg = as(exchange.child(), AggregateExec.class);
        // below the exchange (in data node) the aggregation is using doc-values
        assertAggregation(agg, "centroid", SpatialCentroid.class, GEO_POINT, FieldExtractPreference.DOC_VALUES);
        var enrichExec = as(agg.child(), EnrichExec.class);
        assertThat(enrichExec.mode(), equalTo(Enrich.Mode.ANY));
        assertThat(enrichExec.concreteIndices(), equalTo(Map.of("", "airport_city_boundaries")));
        assertThat(enrichExec.enrichFields().size(), equalTo(3));
        assertChildIsGeoPointExtract(enrichExec, FieldExtractPreference.DOC_VALUES);
    }

    /**
     * Plan:
     * <code>
     * LimitExec[500[INTEGER]]
     * \_ExchangeExec[[],false]
     *   \_FragmentExec[filter=null, estimatedRowSize=0, fragment=[
     * Limit[500[INTEGER]]
     * \_Filter[SPATIALINTERSECTS(location{f}#7,[50 4f 4c 59 47 4f 4e 28 29][KEYWORD])]
     *   \_EsRelation[airports][abbrev{f}#3, city{f}#9, city_location{f}#10, countr..]]]
     * </code>
     * Optimized:
     * <code>
     * LimitExec[500[INTEGER]]
     * \_ExchangeExec[[],false]
     *   \_ProjectExec[[abbrev{f}#3, city{f}#9, city_location{f}#10, country{f}#8, location{f}#7, name{f}#4, scalerank{f}#5, type{f}#
     * 6]]
     *     \_FieldExtractExec[abbrev{f}#3, city{f}#9, city_location{f}#10, countr..][]
     *       \_EsQueryExec[airports], query[{
     *         "esql_single_value":{
     *           "field":"location",
     *           "next":{
     *             "geo_shape":{
     *               "location":{
     *                 "shape":{
     *                   "type":"Polygon",
     *                   "coordinates":[[[42.0,14.0],[43.0,14.0],[43.0,15.0],[42.0,15.0],[42.0,14.0]]]
     *                 },
     *                 "relation":"intersects"
     *               },
     *               "ignore_unmapped":false,
     *               "boost":1.0
     *             }
     *           },
     *           "source":"ST_INTERSECTS(location, \"POLYGON((42 14, 43 14, 43 15, 42 15, 42 14))\")@2:9"
     *         }
     *       }][_doc{f}#19], limit[500], sort[] estimatedRowSize[358]
     * </code>
     */
    public void testPushSpatialIntersectsStringToSource() {
        for (String query : new String[] { """
            FROM airports
            | WHERE ST_INTERSECTS(location, TO_GEOSHAPE("POLYGON((42 14, 43 14, 43 15, 42 15, 42 14))"))
            """, """
            FROM airports
            | WHERE ST_INTERSECTS(TO_GEOSHAPE("POLYGON((42 14, 43 14, 43 15, 42 15, 42 14))"), location)
            """ }) {

            var plan = this.physicalPlan(query, airports);
            var limit = as(plan, LimitExec.class);
            var exchange = as(limit.child(), ExchangeExec.class);
            var fragment = as(exchange.child(), FragmentExec.class);
            var limit2 = as(fragment.fragment(), Limit.class);
            var filter = as(limit2.child(), Filter.class);
            assertThat("filter contains ST_INTERSECTS", filter.condition(), instanceOf(SpatialIntersects.class));

            var optimized = optimizedPlan(plan);
            var topLimit = as(optimized, LimitExec.class);
            exchange = as(topLimit.child(), ExchangeExec.class);
            var project = as(exchange.child(), ProjectExec.class);
            var fieldExtract = as(project.child(), FieldExtractExec.class);
            var source = source(fieldExtract.child());
            var condition = as(source.query(), SpatialRelatesQuery.ShapeQueryBuilder.class);
            assertThat("Geometry field name", condition.fieldName(), equalTo("location"));
            assertThat("Spatial relationship", condition.relation(), equalTo(ShapeRelation.INTERSECTS));
            assertThat("Geometry is Polygon", condition.shape().type(), equalTo(ShapeType.POLYGON));
            var polygon = as(condition.shape(), Polygon.class);
            assertThat("Polygon shell length", polygon.getPolygon().length(), equalTo(5));
            assertThat("Polygon holes", polygon.getNumberOfHoles(), equalTo(0));
        }
    }

    /**
     * Plan:
     * <code>
     * EvalExec[[scalerank{f}#8 AS rank]]
     * \_LimitExec[1000[INTEGER]]
     *   \_ExchangeExec[[],false]
     *     \_FragmentExec[filter=null, estimatedRowSize=0, reducer=[], fragment=[
     * Limit[1000[INTEGER]]
     * \_Filter[scalerank{f}#8 &lt; 4[INTEGER]]
     *   \_EsRelation[airports][abbrev{f}#6, city{f}#12, city_location{f}#13, count..]]]
     * </code>
     * Optimized:
     * <code>
     * EvalExec[[scalerank{f}#8 AS rank]]
     * \_LimitExec[1000[INTEGER]]
     *   \_ExchangeExec[[abbrev{f}#6, city{f}#12, city_location{f}#13, country{f}#11, location{f}#10, name{f}#7, scalerank{f}#8,
     *       type{f}#9],false
     *     ]
     *     \_ProjectExec[[abbrev{f}#6, city{f}#12, city_location{f}#13, country{f}#11, location{f}#10, name{f}#7, scalerank{f}#8,
     *         type{f}#9]
     *       ]
     *       \_FieldExtractExec[abbrev{f}#6, city{f}#12, city_location{f}#13, count..][]
     *         \_EsQueryExec[airports], indexMode[standard], query[{
     *           "esql_single_value":{"field":"scalerank","next":{"range":{"scalerank":{"lt":4,"boost":1.0}}},"source":"rank &lt; 4@3:9"}
     *          ][_doc{f}#23], limit[1000], sort[] estimatedRowSize[304]
     * </code>
     */
    public void testPushWhereEvalToSource() {
        String query = """
            FROM airports
            | EVAL rank = scalerank
            | WHERE rank < 4
            """;

        var plan = this.physicalPlan(query, airports);
        var eval = as(plan, EvalExec.class);
        var limit = as(eval.child(), LimitExec.class);
        var exchange = as(limit.child(), ExchangeExec.class);
        var fragment = as(exchange.child(), FragmentExec.class);
        var limit2 = as(fragment.fragment(), Limit.class);
        var filter = as(limit2.child(), Filter.class);
        assertThat("filter contains LessThan", filter.condition(), instanceOf(LessThan.class));

        var optimized = optimizedPlan(plan);
        eval = as(optimized, EvalExec.class);
        var topLimit = as(eval.child(), LimitExec.class);
        exchange = as(topLimit.child(), ExchangeExec.class);
        var project = as(exchange.child(), ProjectExec.class);
        var fieldExtract = as(project.child(), FieldExtractExec.class);
        assertThat(fieldExtract.attributesToExtract().size(), greaterThan(5));
        var source = source(fieldExtract.child());
        assertThat(source.limit(), is(topLimit.limit()));
        var condition = as(source.query(), SingleValueQuery.Builder.class);
        assertThat("Expected predicate to be passed to Lucene query", condition.source().text(), equalTo("rank < 4"));
        assertThat("Expected field to be passed to Lucene query", condition.field(), equalTo("scalerank"));
        var range = as(condition.next(), RangeQueryBuilder.class);
        assertThat("Expected range have no lower bound", range.from(), nullValue());
        assertThat("Expected range to be less than 4", range.to(), equalTo(4));
    }

    public void testPushSpatialIntersectsEvalToSource() {
        for (String query : new String[] { """
            FROM airports
            | EVAL point = location
            | WHERE ST_INTERSECTS(point, TO_GEOSHAPE("POLYGON((42 14, 43 14, 43 15, 42 15, 42 14))"))
            """, """
            FROM airports
            | EVAL point = location
            | WHERE ST_INTERSECTS(TO_GEOSHAPE("POLYGON((42 14, 43 14, 43 15, 42 15, 42 14))"), point)
            """ }) {

            var plan = this.physicalPlan(query, airports);
            var eval = as(plan, EvalExec.class);
            var limit = as(eval.child(), LimitExec.class);
            var exchange = as(limit.child(), ExchangeExec.class);
            var fragment = as(exchange.child(), FragmentExec.class);
            var limit2 = as(fragment.fragment(), Limit.class);
            var filter = as(limit2.child(), Filter.class);
            assertThat("filter contains ST_INTERSECTS", filter.condition(), instanceOf(SpatialIntersects.class));

            var optimized = optimizedPlan(plan);
            eval = as(optimized, EvalExec.class);
            var topLimit = as(eval.child(), LimitExec.class);
            exchange = as(topLimit.child(), ExchangeExec.class);
            var project = as(exchange.child(), ProjectExec.class);
            var fieldExtract = as(project.child(), FieldExtractExec.class);
            assertThat(fieldExtract.attributesToExtract().size(), greaterThan(5));
            var source = source(fieldExtract.child());
            assertThat(source.limit(), is(topLimit.limit()));
            var condition = as(source.query(), SpatialRelatesQuery.ShapeQueryBuilder.class);
            assertThat("Geometry field name", condition.fieldName(), equalTo("location"));
            assertThat("Spatial relationship", condition.relation(), equalTo(ShapeRelation.INTERSECTS));
            assertThat("Geometry is Polygon", condition.shape().type(), equalTo(ShapeType.POLYGON));
            var polygon = as(condition.shape(), Polygon.class);
            assertThat("Polygon shell length", polygon.getPolygon().length(), equalTo(5));
            assertThat("Polygon holes", polygon.getNumberOfHoles(), equalTo(0));
        }
    }

    private record TestSpatialRelation(ShapeRelation relation, TestDataSource index, boolean literalRight, boolean canPushToSource) {
        String function() {
            return switch (relation) {
                case INTERSECTS -> "ST_INTERSECTS";
                case DISJOINT -> "ST_DISJOINT";
                case WITHIN -> "ST_WITHIN";
                case CONTAINS -> "ST_CONTAINS";
                default -> throw new IllegalArgumentException("Unsupported relation: " + relation);
            };
        }

        Class<? extends SpatialRelatesFunction> functionClass() {
            return switch (relation) {
                case INTERSECTS -> SpatialIntersects.class;
                case DISJOINT -> SpatialDisjoint.class;
                case WITHIN -> literalRight ? SpatialWithin.class : SpatialContains.class;
                case CONTAINS -> literalRight ? SpatialContains.class : SpatialWithin.class;
                default -> throw new IllegalArgumentException("Unsupported relation: " + relation);
            };
        }

        ShapeRelation relationship() {
            return switch (relation) {
                case WITHIN -> literalRight ? ShapeRelation.WITHIN : ShapeRelation.CONTAINS;
                case CONTAINS -> literalRight ? ShapeRelation.CONTAINS : ShapeRelation.WITHIN;
                default -> relation;
            };
        }

        DataType locationType() {
            return index.index.name().endsWith("_web") ? CARTESIAN_POINT : GEO_POINT;
        }

        String castFunction() {
            return index.index.name().endsWith("_web") ? "TO_CARTESIANSHAPE" : "TO_GEOSHAPE";
        }

        String predicate() {
            String field = "location";
            String literal = castFunction() + "(\"POLYGON((42 14, 43 14, 43 15, 42 15, 42 14))\")";
            return literalRight ? function() + "(" + field + ", " + literal + ")" : function() + "(" + literal + ", " + field + ")";
        }
    }

    public void testPushDownSpatialRelatesStringToSource() {
        TestSpatialRelation[] tests = new TestSpatialRelation[] {
            new TestSpatialRelation(ShapeRelation.INTERSECTS, airports, true, true),
            new TestSpatialRelation(ShapeRelation.INTERSECTS, airports, false, true),
            new TestSpatialRelation(ShapeRelation.DISJOINT, airports, true, true),
            new TestSpatialRelation(ShapeRelation.DISJOINT, airports, false, true),
            new TestSpatialRelation(ShapeRelation.WITHIN, airports, true, true),
            new TestSpatialRelation(ShapeRelation.WITHIN, airports, false, true),
            new TestSpatialRelation(ShapeRelation.CONTAINS, airports, true, true),
            new TestSpatialRelation(ShapeRelation.CONTAINS, airports, false, true),
            new TestSpatialRelation(ShapeRelation.INTERSECTS, airportsWeb, true, true),
            new TestSpatialRelation(ShapeRelation.INTERSECTS, airportsWeb, false, true),
            new TestSpatialRelation(ShapeRelation.DISJOINT, airportsWeb, true, true),
            new TestSpatialRelation(ShapeRelation.DISJOINT, airportsWeb, false, true),
            new TestSpatialRelation(ShapeRelation.WITHIN, airportsWeb, true, true),
            new TestSpatialRelation(ShapeRelation.WITHIN, airportsWeb, false, true),
            new TestSpatialRelation(ShapeRelation.CONTAINS, airportsWeb, true, true),
            new TestSpatialRelation(ShapeRelation.CONTAINS, airportsWeb, false, true) };
        for (TestSpatialRelation test : tests) {
            var plan = this.physicalPlan("FROM " + test.index.index.name() + " | WHERE " + test.predicate(), test.index);
            var limit = as(plan, LimitExec.class);
            var exchange = as(limit.child(), ExchangeExec.class);
            var fragment = as(exchange.child(), FragmentExec.class);
            var limit2 = as(fragment.fragment(), Limit.class);
            var filter = as(limit2.child(), Filter.class);
            assertThat(test.predicate(), filter.condition(), instanceOf(test.functionClass()));

            var optimized = optimizedPlan(plan);
            var topLimit = as(optimized, LimitExec.class);
            exchange = as(topLimit.child(), ExchangeExec.class);
            var project = as(exchange.child(), ProjectExec.class);
            var fieldExtract = as(project.child(), FieldExtractExec.class);
            if (test.canPushToSource) {
                var source = source(fieldExtract.child());
                var condition = as(source.query(), SpatialRelatesQuery.ShapeQueryBuilder.class);
                assertThat("Geometry field name: " + test.predicate(), condition.fieldName(), equalTo("location"));
                assertThat("Spatial relationship: " + test.predicate(), condition.relation(), equalTo(test.relationship()));
                assertThat("Geometry is Polygon: " + test.predicate(), condition.shape().type(), equalTo(ShapeType.POLYGON));
                var polygon = as(condition.shape(), Polygon.class);
                assertThat("Polygon shell length: " + test.predicate(), polygon.getPolygon().length(), equalTo(5));
                assertThat("Polygon holes: " + test.predicate(), polygon.getNumberOfHoles(), equalTo(0));
            } else {
                // Currently CARTESIAN fields do not support lucene push-down for CONTAINS/WITHIN
                var limitExec = as(fieldExtract.child(), LimitExec.class);
                var filterExec = as(limitExec.child(), FilterExec.class);
                var fieldExtractLocation = as(filterExec.child(), FieldExtractExec.class);
                assertThat(test.predicate(), fieldExtractLocation.attributesToExtract().size(), equalTo(1));
                assertThat(test.predicate(), fieldExtractLocation.attributesToExtract().get(0).name(), equalTo("location"));
                var source = source(fieldExtractLocation.child());
                assertThat(test.predicate(), source.query(), equalTo(null));
            }
        }
    }

    public void testPushDownSpatialRelatesStringToSourceAndUseDocValuesForCentroid() {
        TestSpatialRelation[] tests = new TestSpatialRelation[] {
            new TestSpatialRelation(ShapeRelation.INTERSECTS, airports, true, true),
            new TestSpatialRelation(ShapeRelation.INTERSECTS, airports, false, true),
            new TestSpatialRelation(ShapeRelation.DISJOINT, airports, true, true),
            new TestSpatialRelation(ShapeRelation.DISJOINT, airports, false, true),
            new TestSpatialRelation(ShapeRelation.WITHIN, airports, true, true),
            new TestSpatialRelation(ShapeRelation.WITHIN, airports, false, true),
            new TestSpatialRelation(ShapeRelation.CONTAINS, airports, true, true),
            new TestSpatialRelation(ShapeRelation.CONTAINS, airports, false, true),
            new TestSpatialRelation(ShapeRelation.INTERSECTS, airportsWeb, true, true),
            new TestSpatialRelation(ShapeRelation.INTERSECTS, airportsWeb, false, true),
            new TestSpatialRelation(ShapeRelation.DISJOINT, airportsWeb, true, true),
            new TestSpatialRelation(ShapeRelation.DISJOINT, airportsWeb, false, true),
            new TestSpatialRelation(ShapeRelation.WITHIN, airportsWeb, true, true),
            new TestSpatialRelation(ShapeRelation.WITHIN, airportsWeb, false, true),
            new TestSpatialRelation(ShapeRelation.CONTAINS, airportsWeb, true, true),
            new TestSpatialRelation(ShapeRelation.CONTAINS, airportsWeb, false, true) };
        for (TestSpatialRelation test : tests) {
            var centroidExpr = "centroid=ST_CENTROID_AGG(location), count=COUNT()";
            var plan = this.physicalPlan(
                "FROM " + test.index.index.name() + " | WHERE " + test.predicate() + " | STATS " + centroidExpr,
                test.index
            );
            var limit = as(plan, LimitExec.class);
            var agg = as(limit.child(), AggregateExec.class);
            assertThat("No groupings in aggregation", agg.groupings().size(), equalTo(0));
            // Before optimization the aggregation does not use doc-values
            assertAggregation(agg, "count", Count.class);
            assertAggregation(agg, "centroid", SpatialCentroid.class, test.locationType(), FieldExtractPreference.NONE);
            var exchange = as(agg.child(), ExchangeExec.class);
            var fragment = as(exchange.child(), FragmentExec.class);
            var fAgg = as(fragment.fragment(), Aggregate.class);
            var filter = as(fAgg.child(), Filter.class);
            assertThat(test.predicate(), filter.condition(), instanceOf(test.functionClass()));

            // Now verify that optimization re-writes the ExchangeExec and pushed down the filter into the Lucene query
            var optimized = optimizedPlan(plan);
            limit = as(optimized, LimitExec.class);
            agg = as(limit.child(), AggregateExec.class);
            // Above the exchange (in coordinator) the aggregation is not using doc-values
            assertAggregation(agg, "count", Count.class);
            assertAggregation(agg, "centroid", SpatialCentroid.class, test.locationType(), FieldExtractPreference.NONE);
            exchange = as(agg.child(), ExchangeExec.class);
            agg = as(exchange.child(), AggregateExec.class);
            assertThat("Aggregation is PARTIAL", agg.getMode(), equalTo(INITIAL));
            // below the exchange (in data node) the aggregation is using doc-values
            assertAggregation(agg, "count", Count.class);
            assertAggregation(agg, "centroid", SpatialCentroid.class, test.locationType(), FieldExtractPreference.DOC_VALUES);
            if (test.canPushToSource) {
                var source = assertChildIsExtractedAs(agg, FieldExtractPreference.DOC_VALUES, test.locationType());
                var condition = as(source.query(), SpatialRelatesQuery.ShapeQueryBuilder.class);
                assertThat("Geometry field name: " + test.predicate(), condition.fieldName(), equalTo("location"));
                assertThat("Spatial relationship: " + test.predicate(), condition.relation(), equalTo(test.relationship()));
                assertThat("Geometry is Polygon: " + test.predicate(), condition.shape().type(), equalTo(ShapeType.POLYGON));
                var polygon = as(condition.shape(), Polygon.class);
                assertThat("Polygon shell length: " + test.predicate(), polygon.getPolygon().length(), equalTo(5));
                assertThat("Polygon holes: " + test.predicate(), polygon.getNumberOfHoles(), equalTo(0));
            } else {
                // Currently CARTESIAN fields do not support lucene push-down for CONTAINS/WITHIN
                var filterExec = as(agg.child(), FilterExec.class);
                var fieldExtractLocation = as(filterExec.child(), FieldExtractExec.class);
                assertThat(test.predicate(), fieldExtractLocation.attributesToExtract().size(), equalTo(1));
                assertThat(test.predicate(), fieldExtractLocation.attributesToExtract().get(0).name(), equalTo("location"));
                var source = source(fieldExtractLocation.child());
                assertThat(test.predicate(), source.query(), equalTo(null));

            }
        }
    }

    /**
     * Plan:
     * <code>
     * LimitExec[500[INTEGER]]
     * \_AggregateExec[[],[SPATIALCENTROID(location{f}#12) AS centroid, COUNT([2a][KEYWORD]) AS count],FINAL,null]
     *   \_ExchangeExec[[xVal{r}#16, xDel{r}#17, yVal{r}#18, yDel{r}#19, count{r}#20, count{r}#21, seen{r}#22],true]
     *     \_FragmentExec[filter=null, estimatedRowSize=0, fragment=[
     * Aggregate[[],[SPATIALCENTROID(location{f}#12) AS centroid, COUNT([2a][KEYWORD]) AS count]]
     * \_Filter[SPATIALINTERSECTS(location{f}#12,[50 4f 4c 59 47 4f 4e 28 28 34 32 20 31 34 2c 20 34 33 20 31 34 2c 20 34 33 2
     * 0 31 35 2c 20 34 32 20 31 35 2c 20 34 32 20 31 34 29 29][KEYWORD])]
     *   \_EsRelation[airports][abbrev{f}#8, city{f}#14, city_location{f}#15, count..]]]
     * </code>
     * Optimized:
     * <code>
     * LimitExec[1000[INTEGER]]
     * \_AggregateExec[[],[SPATIALCENTROID(location{f}#12) AS centroid, COUNT([2a][KEYWORD]) AS count],FINAL,[...],29]
     *   \_ExchangeExec[[xVal{r}#16, xDel{r}#17, yVal{r}#18, yDel{r}#19, count{r}#20, count{r}#21, seen{r}#22],true]
     *     \_AggregateExec[[],[SPATIALCENTROID(location{f}#12) AS centroid, COUNT([2a][KEYWORD]) AS count],INITIAL,[...],29]
     *       \_FieldExtractExec[location{f}#12][location{f}#12]
     *         \_EsQueryExec[airports], indexMode[standard], query[{
     *           "geo_shape":{
     *             "location":{
     *               "relation":"INTERSECTS",
     *               "shape":{
     *                 "type":"Polygon",
     *                 "coordinates":[[[42.0,14.0],[43.0,14.0],[43.0,15.0],[42.0,15.0],[42.0,14.0]]]
     *               }
     *             }
     *           }
     *         }][_doc{f}#47], limit[], sort[] estimatedRowSize[25]
     * </code>
     */
    public void testPushSpatialIntersectsStringToSourceAndUseDocValuesForCentroid() {
        for (String query : new String[] { """
            FROM airports
            | WHERE ST_INTERSECTS(location, TO_GEOSHAPE("POLYGON((42 14, 43 14, 43 15, 42 15, 42 14))"))
            | STATS centroid=ST_CENTROID_AGG(location), count=COUNT()
            """, """
            FROM airports
            | WHERE ST_INTERSECTS(TO_GEOSHAPE("POLYGON((42 14, 43 14, 43 15, 42 15, 42 14))"), location)
            | STATS centroid=ST_CENTROID_AGG(location), count=COUNT()
            """ }) {

            for (boolean isIndexed : new boolean[] { true, false }) {
                for (boolean useDocValues : new boolean[] { true, false }) {
                    var fieldExtractPreference = useDocValues ? FieldExtractPreference.DOC_VALUES : FieldExtractPreference.NONE;
                    var testData = useDocValues
                        ? (isIndexed ? airports : airportsNotIndexed)
                        : (isIndexed ? airportsNoDocValues : airportsNotIndexedNorDocValues);
                    var plan = this.physicalPlan(query.replace("airports", testData.index.name()), testData);
                    var limit = as(plan, LimitExec.class);
                    var agg = as(limit.child(), AggregateExec.class);
                    assertThat("No groupings in aggregation", agg.groupings().size(), equalTo(0));
                    // Before optimization the aggregation does not use doc-values
                    assertAggregation(agg, "count", Count.class);
                    assertAggregation(agg, "centroid", SpatialCentroid.class, GEO_POINT, FieldExtractPreference.NONE);

                    var exchange = as(agg.child(), ExchangeExec.class);
                    var fragment = as(exchange.child(), FragmentExec.class);
                    var fAgg = as(fragment.fragment(), Aggregate.class);
                    var filter = as(fAgg.child(), Filter.class);
                    assertThat("filter contains ST_INTERSECTS", filter.condition(), instanceOf(SpatialIntersects.class));

                    // Now verify that optimization re-writes the ExchangeExec and pushed down the filter into the Lucene query
                    var optimized = optimizedPlan(plan, testData.stats);
                    limit = as(optimized, LimitExec.class);
                    agg = as(limit.child(), AggregateExec.class);
                    // Above the exchange (in coordinator) the aggregation is not using doc-values
                    assertAggregation(agg, "count", Count.class);
                    assertAggregation(agg, "centroid", SpatialCentroid.class, GEO_POINT, FieldExtractPreference.NONE);
                    exchange = as(agg.child(), ExchangeExec.class);
                    agg = as(exchange.child(), AggregateExec.class);
                    assertThat("Aggregation is PARTIAL", agg.getMode(), equalTo(INITIAL));
                    // below the exchange (in data node) the aggregation is using doc-values
                    assertAggregation(agg, "count", Count.class);
                    assertAggregation(agg, "centroid", SpatialCentroid.class, GEO_POINT, fieldExtractPreference);
                    if (isIndexed) {
                        var source = assertChildIsGeoPointExtract(agg, fieldExtractPreference);
                        // Query is pushed to lucene if field is indexed (and does not require doc-values or isAggregatable)
                        var condition = as(source.query(), SpatialRelatesQuery.ShapeQueryBuilder.class);
                        assertThat("Geometry field name", condition.fieldName(), equalTo("location"));
                        assertThat("Spatial relationship", condition.relation(), equalTo(ShapeRelation.INTERSECTS));
                        assertThat("Geometry is Polygon", condition.shape().type(), equalTo(ShapeType.POLYGON));
                        var polygon = as(condition.shape(), Polygon.class);
                        assertThat("Polygon shell length", polygon.getPolygon().length(), equalTo(5));
                        assertThat("Polygon holes", polygon.getNumberOfHoles(), equalTo(0));
                    } else {
                        // If the field is not indexed, we cannot push the filter down to source, so assert that we need to have an explicit
                        // filter as well as extract the field needed for that filter.
                        var filterExec = as(agg.child(), FilterExec.class);
                        assertThat("filter contains ST_INTERSECTS", filterExec.condition(), instanceOf(SpatialIntersects.class));
                        var fieldExtractLocation = as(filterExec.child(), FieldExtractExec.class);
                        assertThat("location field is extracted", fieldExtractLocation.attributesToExtract().size(), equalTo(1));
                        assertThat(
                            "location field is extracted",
                            fieldExtractLocation.attributesToExtract().get(0).name(),
                            equalTo("location")
                        );
                        var source = source(fieldExtractLocation.child());
                        assertThat("source query is null", source.query(), equalTo(null));
                    }
                }
            }
        }
    }

    public void testPushSpatialIntersectsStringToSourceCompoundPredicate() {
        for (String query : new String[] { """
            FROM airports
            | WHERE scalerank == 9
              AND ST_INTERSECTS(location, TO_GEOSHAPE("POLYGON((42 14, 43 14, 43 15, 42 15, 42 14))"))
              AND type == "mid"
            """, """
            FROM airports
            | WHERE scalerank == 9
              AND ST_INTERSECTS(TO_GEOSHAPE("POLYGON((42 14, 43 14, 43 15, 42 15, 42 14))"), location)
              AND type == "mid"
            """ }) {

            var plan = this.physicalPlan(query, airports);
            var limit = as(plan, LimitExec.class);
            var exchange = as(limit.child(), ExchangeExec.class);
            var fragment = as(exchange.child(), FragmentExec.class);
            var limit2 = as(fragment.fragment(), Limit.class);
            var filter = as(limit2.child(), Filter.class);
            var and = as(filter.condition(), And.class);
            var left = as(and.left(), And.class);
            assertThat("filter contains ST_INTERSECTS", left.right(), instanceOf(SpatialIntersects.class));

            var optimized = optimizedPlan(plan);
            var topLimit = as(optimized, LimitExec.class);
            exchange = as(topLimit.child(), ExchangeExec.class);
            var project = as(exchange.child(), ProjectExec.class);
            var fieldExtract = as(project.child(), FieldExtractExec.class);
            var source = source(fieldExtract.child());
            var booleanQuery = as(source.query(), BoolQueryBuilder.class);
            assertThat("Expected boolean query of three predicates", booleanQuery.must().size(), equalTo(3));
            var condition = as(booleanQuery.must().get(1), SpatialRelatesQuery.ShapeQueryBuilder.class);
            assertThat("Geometry field name", condition.fieldName(), equalTo("location"));
            assertThat("Spatial relationship", condition.relation(), equalTo(ShapeRelation.INTERSECTS));
            assertThat("Geometry is Polygon", condition.shape().type(), equalTo(ShapeType.POLYGON));
            var polygon = as(condition.shape(), Polygon.class);
            assertThat("Polygon shell length", polygon.getPolygon().length(), equalTo(5));
            assertThat("Polygon holes", polygon.getNumberOfHoles(), equalTo(0));
        }
    }

    public void testPushSpatialIntersectsStringToSourceCompoundPredicateAndUseDocValuesForCentroid() {
        for (String query : new String[] { """
            FROM airports
            | WHERE scalerank == 9
              AND ST_INTERSECTS(location, TO_GEOSHAPE("POLYGON((42 14, 43 14, 43 15, 42 15, 42 14))"))
              AND type == "mid"
            | STATS centroid=ST_CENTROID_AGG(location), count=COUNT()
            """, """
            FROM airports
            | WHERE scalerank == 9
              AND ST_INTERSECTS(TO_GEOSHAPE("POLYGON((42 14, 43 14, 43 15, 42 15, 42 14))"), location)
              AND type == "mid"
            | STATS centroid=ST_CENTROID_AGG(location), count=COUNT()
            """ }) {

            var plan = this.physicalPlan(query, airports);
            var limit = as(plan, LimitExec.class);
            var agg = as(limit.child(), AggregateExec.class);
            assertThat("No groupings in aggregation", agg.groupings().size(), equalTo(0));
            // Before optimization the aggregation does not use doc-values
            assertAggregation(agg, "count", Count.class);
            assertAggregation(agg, "centroid", SpatialCentroid.class, GEO_POINT, FieldExtractPreference.NONE);

            var exchange = as(agg.child(), ExchangeExec.class);
            var fragment = as(exchange.child(), FragmentExec.class);
            var fAgg = as(fragment.fragment(), Aggregate.class);
            var filter = as(fAgg.child(), Filter.class);
            var and = as(filter.condition(), And.class);
            var left = as(and.left(), And.class);
            assertThat("filter contains ST_INTERSECTS", left.right(), instanceOf(SpatialIntersects.class));

            // Now verify that optimization re-writes the ExchangeExec and pushed down the filter into the Lucene query
            var optimized = optimizedPlan(plan);
            limit = as(optimized, LimitExec.class);
            agg = as(limit.child(), AggregateExec.class);
            // Above the exchange (in coordinator) the aggregation is not using doc-values
            assertAggregation(agg, "count", Count.class);
            assertAggregation(agg, "centroid", SpatialCentroid.class, GEO_POINT, FieldExtractPreference.NONE);
            exchange = as(agg.child(), ExchangeExec.class);
            agg = as(exchange.child(), AggregateExec.class);
            assertThat("Aggregation is PARTIAL", agg.getMode(), equalTo(INITIAL));
            // below the exchange (in data node) the aggregation is using doc-values
            assertAggregation(agg, "count", Count.class);
            assertAggregation(agg, "centroid", SpatialCentroid.class, GEO_POINT, FieldExtractPreference.DOC_VALUES);
            var source = assertChildIsGeoPointExtract(agg, FieldExtractPreference.DOC_VALUES);
            var booleanQuery = as(source.query(), BoolQueryBuilder.class);
            assertThat("Expected boolean query of three predicates", booleanQuery.must().size(), equalTo(3));
            var condition = as(booleanQuery.must().get(1), SpatialRelatesQuery.ShapeQueryBuilder.class);
            assertThat("Geometry field name", condition.fieldName(), equalTo("location"));
            assertThat("Spatial relationship", condition.relation(), equalTo(ShapeRelation.INTERSECTS));
            assertThat("Geometry is Polygon", condition.shape().type(), equalTo(ShapeType.POLYGON));
            var polygon = as(condition.shape(), Polygon.class);
            assertThat("Polygon shell length", polygon.getPolygon().length(), equalTo(5));
            assertThat("Polygon holes", polygon.getNumberOfHoles(), equalTo(0));
        }
    }

    /**
     * Plan:
     * LimitExec[1000[INTEGER]]
     * \_AggregateExec[[],[SPATIALCENTROID(location{f}#16) AS location, SPATIALCENTROID(city_location{f}#19) AS city_location, COUNT([
     * 2a][KEYWORD]) AS count],FINAL,null]
     *   \_ExchangeExec[[xVal{r}#20, xDel{r}#21, yVal{r}#22, yDel{r}#23, count{r}#24, xVal{r}#25, xDel{r}#26, yVal{r}#27, yDel{r}#28,
     * count{r}#29, count{r}#30, seen{r}#31],true]
     *     \_FragmentExec[filter=null, estimatedRowSize=0, fragment=[
     * Aggregate[[],[SPATIALCENTROID(location{f}#16) AS location, SPATIALCENTROID(city_location{f}#19) AS city_location, COUNT([
     * 2a][KEYWORD]) AS count]]
     * \_Filter[SPATIALINTERSECTS(location{f}#16,city_location{f}#19)]
     *   \_EsRelation[airports][abbrev{f}#12, city{f}#18, city_location{f}#19, coun..]]]
     *
     * Optimized:
     * LimitExec[1000[INTEGER]]
     * \_AggregateExec[[],[SPATIALCENTROID(location{f}#16) AS location, SPATIALCENTROID(city_location{f}#19) AS city_location, COUNT([
     * 2a][KEYWORD]) AS count],FINAL,108]
     *   \_ExchangeExec[[xVal{r}#20, xDel{r}#21, yVal{r}#22, yDel{r}#23, count{r}#24, xVal{r}#25, xDel{r}#26, yVal{r}#27, yDel{r}#28,
     * count{r}#29, count{r}#30, seen{r}#31],true]
     *     \_AggregateExec[[],[SPATIALCENTROID(location{f}#16) AS location, SPATIALCENTROID(city_location{f}#19) AS city_location, COUNT([
     * 2a][KEYWORD]) AS count],PARTIAL,108]
     *       \_FilterExec[SPATIALINTERSECTS(location{f}#16,city_location{f}#19)]
     *         \_FieldExtractExec[location{f}#16, city_location{f}#19][city_location{f}#19, location{f}#16]
     *           \_EsQueryExec[airports], query[][_doc{f}#55], limit[], sort[] estimatedRowSize[104]
     */
    public void testIntersectsOnTwoPointFieldAndBothCentroidUsesDocValues() {
        String query = """
            FROM airports
            | WHERE ST_INTERSECTS(location, city_location)
            | STATS location=ST_CENTROID_AGG(location), city_location=ST_CENTROID_AGG(city_location), count=COUNT()
            """;

        var plan = this.physicalPlan(query, airports);
        var limit = as(plan, LimitExec.class);
        var agg = as(limit.child(), AggregateExec.class);
        assertThat("No groupings in aggregation", agg.groupings().size(), equalTo(0));
        // Before optimization the aggregation does not use doc-values
        assertAggregation(agg, "count", Count.class);
        assertAggregation(agg, "location", SpatialCentroid.class, GEO_POINT, FieldExtractPreference.NONE);
        assertAggregation(agg, "city_location", SpatialCentroid.class, GEO_POINT, FieldExtractPreference.NONE);

        var exchange = as(agg.child(), ExchangeExec.class);
        var fragment = as(exchange.child(), FragmentExec.class);
        var fAgg = as(fragment.fragment(), Aggregate.class);
        var filter = as(fAgg.child(), Filter.class);
        assertThat("filter contains ST_INTERSECTS", filter.condition(), instanceOf(SpatialIntersects.class));

        // Now verify that optimization re-writes the ExchangeExec and pushed down the filter into the Lucene query
        var optimized = optimizedPlan(plan);
        limit = as(optimized, LimitExec.class);
        agg = as(limit.child(), AggregateExec.class);
        // Above the exchange (in coordinator) the aggregation is not using doc-values
        assertAggregation(agg, "count", Count.class);
        assertAggregation(agg, "location", SpatialCentroid.class, GEO_POINT, FieldExtractPreference.NONE);
        assertAggregation(agg, "city_location", SpatialCentroid.class, GEO_POINT, FieldExtractPreference.NONE);
        exchange = as(agg.child(), ExchangeExec.class);
        agg = as(exchange.child(), AggregateExec.class);
        assertThat("Aggregation is PARTIAL", agg.getMode(), equalTo(INITIAL));
        // below the exchange (in data node) the aggregation is using doc-values
        assertAggregation(agg, "count", Count.class);
        assertAggregation(agg, "location", SpatialCentroid.class, GEO_POINT, FieldExtractPreference.DOC_VALUES);
        assertAggregation(agg, "city_location", SpatialCentroid.class, GEO_POINT, FieldExtractPreference.NONE);
        var filterExec = as(agg.child(), FilterExec.class);
        var extract = as(filterExec.child(), FieldExtractExec.class);
        assertFieldExtractionWithDocValues(extract, GEO_POINT, "location");
        source(extract.child());
    }

    public void testIntersectsOnTwoPointFieldAndOneCentroidUsesDocValues() {
        for (String query : new String[] { """
            FROM airports
            | WHERE ST_INTERSECTS(location, city_location)
            | STATS location=ST_CENTROID_AGG(location), count=COUNT()
            """, """
            FROM airports
            | WHERE ST_INTERSECTS(location, city_location)
            | STATS city_location=ST_CENTROID_AGG(city_location), count=COUNT()
            """ }) {

            var plan = this.physicalPlan(query, airports);
            var limit = as(plan, LimitExec.class);
            var agg = as(limit.child(), AggregateExec.class);
            assertThat("No groupings in aggregation", agg.groupings().size(), equalTo(0));
            // Before optimization the aggregation does not use doc-values
            assertAggregation(agg, "count", Count.class);
            var aggFieldName = findSingleAggregation(agg, "location", "city_location");
            assertAggregation(agg, aggFieldName, SpatialCentroid.class, GEO_POINT, FieldExtractPreference.NONE);

            var exchange = as(agg.child(), ExchangeExec.class);
            var fragment = as(exchange.child(), FragmentExec.class);
            var fAgg = as(fragment.fragment(), Aggregate.class);
            var filter = as(fAgg.child(), Filter.class);
            assertThat("filter contains ST_INTERSECTS", filter.condition(), instanceOf(SpatialIntersects.class));

            // Now verify that optimization re-writes the ExchangeExec and pushed down the filter into the Lucene query
            var optimized = optimizedPlan(plan);
            limit = as(optimized, LimitExec.class);
            agg = as(limit.child(), AggregateExec.class);
            // Above the exchange (in coordinator) the aggregation is not using doc-values
            assertAggregation(agg, "count", Count.class);
            assertAggregation(agg, aggFieldName, SpatialCentroid.class, GEO_POINT, FieldExtractPreference.NONE);
            exchange = as(agg.child(), ExchangeExec.class);
            agg = as(exchange.child(), AggregateExec.class);
            assertThat("Aggregation is PARTIAL", agg.getMode(), equalTo(INITIAL));
            // below the exchange (in data node) the aggregation is using doc-values
            assertAggregation(agg, "count", Count.class);
            assertAggregation(agg, aggFieldName, SpatialCentroid.class, GEO_POINT, FieldExtractPreference.DOC_VALUES);
            var filterExec = as(agg.child(), FilterExec.class);
            var extract = as(filterExec.child(), FieldExtractExec.class);
            assertFieldExtractionWithDocValues(extract, GEO_POINT, aggFieldName);
            source(extract.child());
        }
    }

    public void testTwoIntersectsWithTwoCentroidsUsesDocValues() {
        String query = """
            FROM airports
            | WHERE ST_INTERSECTS(location, TO_GEOSHAPE("POLYGON((42 14, 43 14, 43 15, 42 15, 42 14))"))
                AND ST_INTERSECTS(city_location, TO_GEOSHAPE("POLYGON((42 14, 43 14, 43 15, 42 15, 42 14))"))
            | STATS location=ST_CENTROID_AGG(location), city_location=ST_CENTROID_AGG(city_location), count=COUNT()
            """;

        var plan = this.physicalPlan(query, airports);
        var limit = as(plan, LimitExec.class);
        var agg = as(limit.child(), AggregateExec.class);
        assertThat("No groupings in aggregation", agg.groupings().size(), equalTo(0));
        // Before optimization the aggregation does not use doc-values
        assertAggregation(agg, "count", Count.class);
        assertAggregation(agg, "location", SpatialCentroid.class, GEO_POINT, FieldExtractPreference.NONE);
        assertAggregation(agg, "city_location", SpatialCentroid.class, GEO_POINT, FieldExtractPreference.NONE);

        var exchange = as(agg.child(), ExchangeExec.class);
        var fragment = as(exchange.child(), FragmentExec.class);
        var fAgg = as(fragment.fragment(), Aggregate.class);
        var filter = as(fAgg.child(), Filter.class);
        var and = as(filter.condition(), And.class);
        assertThat("filter contains ST_INTERSECTS", and.left(), instanceOf(SpatialIntersects.class));
        assertThat("filter contains ST_INTERSECTS", and.right(), instanceOf(SpatialIntersects.class));

        // Now verify that optimization re-writes the ExchangeExec and pushed down the filter into the Lucene query
        var optimized = optimizedPlan(plan);
        limit = as(optimized, LimitExec.class);
        agg = as(limit.child(), AggregateExec.class);
        // Above the exchange (in coordinator) the aggregation is not using doc-values
        assertAggregation(agg, "count", Count.class);
        assertAggregation(agg, "location", SpatialCentroid.class, GEO_POINT, FieldExtractPreference.NONE);
        assertAggregation(agg, "city_location", SpatialCentroid.class, GEO_POINT, FieldExtractPreference.NONE);
        exchange = as(agg.child(), ExchangeExec.class);
        agg = as(exchange.child(), AggregateExec.class);
        assertThat("Aggregation is PARTIAL", agg.getMode(), equalTo(INITIAL));
        // below the exchange (in data node) the aggregation is using doc-values
        assertAggregation(agg, "count", Count.class);
        assertAggregation(agg, "location", SpatialCentroid.class, GEO_POINT, FieldExtractPreference.DOC_VALUES);
        assertAggregation(agg, "city_location", SpatialCentroid.class, GEO_POINT, FieldExtractPreference.DOC_VALUES);
        var extract = as(agg.child(), FieldExtractExec.class);
        assertFieldExtractionWithDocValues(extract, GEO_POINT, "location", "city_location");
        var source = source(extract.child());
        var booleanQuery = as(source.query(), BoolQueryBuilder.class);
        assertThat("Expected boolean query of two predicates", booleanQuery.must().size(), equalTo(2));
        String[] fieldNames = new String[] { "location", "city_location" };
        for (String fieldName : fieldNames) {
            var condition = as(findQueryBuilder(booleanQuery, fieldName), SpatialRelatesQuery.ShapeQueryBuilder.class);
            assertThat("Geometry field name", condition.fieldName(), equalTo(fieldName));
            assertThat("Spatial relationship", condition.relation(), equalTo(ShapeRelation.INTERSECTS));
            assertThat("Geometry is Polygon", condition.shape().type(), equalTo(ShapeType.POLYGON));
            var polygon = as(condition.shape(), Polygon.class);
            assertThat("Polygon shell length", polygon.getPolygon().length(), equalTo(5));
            assertThat("Polygon holes", polygon.getNumberOfHoles(), equalTo(0));
        }
    }

    public void testPushSpatialIntersectsShapeToSource() {
        for (String query : new String[] { """
            FROM countriesBbox
            | WHERE ST_INTERSECTS(shape, TO_GEOSHAPE("POLYGON((42 14, 43 14, 43 15, 42 15, 42 14))"))
            """, """
            FROM countriesBbox
            | WHERE ST_INTERSECTS(TO_GEOSHAPE("POLYGON((42 14, 43 14, 43 15, 42 15, 42 14))"), shape)
            """ }) {

            var plan = this.physicalPlan(query, countriesBbox);
            var limit = as(plan, LimitExec.class);
            var exchange = as(limit.child(), ExchangeExec.class);
            var fragment = as(exchange.child(), FragmentExec.class);
            var limit2 = as(fragment.fragment(), Limit.class);
            var filter = as(limit2.child(), Filter.class);
            assertThat("filter contains ST_INTERSECTS", filter.condition(), instanceOf(SpatialIntersects.class));

            var optimized = optimizedPlan(plan);
            var topLimit = as(optimized, LimitExec.class);
            exchange = as(topLimit.child(), ExchangeExec.class);
            var project = as(exchange.child(), ProjectExec.class);
            var fieldExtract = as(project.child(), FieldExtractExec.class);
            var source = source(fieldExtract.child());
            var condition = as(source.query(), SpatialRelatesQuery.ShapeQueryBuilder.class);
            assertThat("Geometry field name", condition.fieldName(), equalTo("shape"));
            assertThat("Spatial relationship", condition.relation(), equalTo(ShapeRelation.INTERSECTS));
            assertThat("Geometry is Polygon", condition.shape().type(), equalTo(ShapeType.POLYGON));
            var polygon = as(condition.shape(), Polygon.class);
            assertThat("Polygon shell length", polygon.getPolygon().length(), equalTo(5));
            assertThat("Polygon holes", polygon.getNumberOfHoles(), equalTo(0));
        }
    }

    public void testPushSpatialDistanceToSource() {
        for (String distanceFunction : new String[] {
            "ST_DISTANCE(location, TO_GEOPOINT(\"POINT(12.565 55.673)\"))",
            "ST_DISTANCE(TO_GEOPOINT(\"POINT(12.565 55.673)\"), location)" }) {

            for (boolean reverse : new Boolean[] { false, true }) {
                for (String op : new String[] { "<", "<=", ">", ">=", "==" }) {
                    var expected = ExpectedComparison.from(op, reverse, 600000.0);
                    var predicate = reverse ? "600000 " + op + " " + distanceFunction : distanceFunction + " " + op + " 600000";
                    var query = "FROM airports | WHERE " + predicate + " AND scalerank > 1";
                    var plan = this.physicalPlan(query, airports);
                    var limit = as(plan, LimitExec.class);
                    var exchange = as(limit.child(), ExchangeExec.class);
                    var fragment = as(exchange.child(), FragmentExec.class);
                    var limit2 = as(fragment.fragment(), Limit.class);
                    var filter = as(limit2.child(), Filter.class);
                    var and = as(filter.condition(), And.class);
                    var comp = as(and.left(), EsqlBinaryComparison.class);
                    assertThat("filter contains expected binary comparison for " + predicate, comp, instanceOf(expected.comp));
                    assertThat("filter contains ST_DISTANCE", comp.left(), instanceOf(StDistance.class));

                    var optimized = optimizedPlan(plan);
                    var topLimit = as(optimized, LimitExec.class);
                    exchange = as(topLimit.child(), ExchangeExec.class);
                    var project = as(exchange.child(), ProjectExec.class);
                    var fieldExtract = as(project.child(), FieldExtractExec.class);
                    var source = source(fieldExtract.child());
                    var bool = as(source.query(), BoolQueryBuilder.class);
                    var rangeQueryBuilders = bool.filter().stream().filter(p -> p instanceof SingleValueQuery.Builder).toList();
                    assertThat("Expected one range query builder", rangeQueryBuilders.size(), equalTo(1));
                    assertThat(((SingleValueQuery.Builder) rangeQueryBuilders.get(0)).field(), equalTo("scalerank"));
                    if (op.equals("==")) {
                        var boolQueryBuilders = bool.filter().stream().filter(p -> p instanceof BoolQueryBuilder).toList();
                        assertThat("Expected one sub-bool query builder", boolQueryBuilders.size(), equalTo(1));
                        var bool2 = as(boolQueryBuilders.get(0), BoolQueryBuilder.class);
                        var shapeQueryBuilders = bool2.must()
                            .stream()
                            .filter(p -> p instanceof SpatialRelatesQuery.ShapeQueryBuilder)
                            .toList();
                        assertShapeQueryRange(shapeQueryBuilders, Math.nextDown(expected.value), expected.value);
                    } else {
                        var shapeQueryBuilders = bool.filter()
                            .stream()
                            .filter(p -> p instanceof SpatialRelatesQuery.ShapeQueryBuilder)
                            .toList();
                        assertThat("Expected one shape query builder", shapeQueryBuilders.size(), equalTo(1));
                        var condition = as(shapeQueryBuilders.get(0), SpatialRelatesQuery.ShapeQueryBuilder.class);
                        assertThat("Geometry field name", condition.fieldName(), equalTo("location"));
                        assertThat("Spatial relationship", condition.relation(), equalTo(expected.shapeRelation()));
                        assertThat("Geometry is Circle", condition.shape().type(), equalTo(ShapeType.CIRCLE));
                        var circle = as(condition.shape(), Circle.class);
                        assertThat("Circle center-x", circle.getX(), equalTo(12.565));
                        assertThat("Circle center-y", circle.getY(), equalTo(55.673));
                        assertThat("Circle radius for predicate " + predicate, circle.getRadiusMeters(), equalTo(expected.value));
                    }
                }
            }
        }
    }

    public void testPushSpatialDistanceBandToSource() {
        var query = """
            FROM airports
            | WHERE ST_DISTANCE(location, TO_GEOPOINT("POINT(12.565 55.673)")) <= 600000
                AND ST_DISTANCE(location, TO_GEOPOINT("POINT(12.565 55.673)")) >= 400000
            """;
        var plan = this.physicalPlan(query, airports);
        var limit = as(plan, LimitExec.class);
        var exchange = as(limit.child(), ExchangeExec.class);
        var fragment = as(exchange.child(), FragmentExec.class);
        var limit2 = as(fragment.fragment(), Limit.class);
        var filter = as(limit2.child(), Filter.class);
        var and = as(filter.condition(), And.class);
        for (Expression expression : and.arguments()) {
            var comp = as(expression, EsqlBinaryComparison.class);
            var expectedComp = comp.equals(and.left()) ? LessThanOrEqual.class : GreaterThanOrEqual.class;
            assertThat("filter contains expected binary comparison", comp, instanceOf(expectedComp));
            assertThat("filter contains ST_DISTANCE", comp.left(), instanceOf(StDistance.class));
        }

        var optimized = optimizedPlan(plan);
        var topLimit = as(optimized, LimitExec.class);
        exchange = as(topLimit.child(), ExchangeExec.class);
        var project = as(exchange.child(), ProjectExec.class);
        var fieldExtract = as(project.child(), FieldExtractExec.class);
        var source = source(fieldExtract.child());
        var bool = as(source.query(), BoolQueryBuilder.class);
        var rangeQueryBuilders = bool.filter().stream().filter(p -> p instanceof SingleValueQuery.Builder).toList();
        assertThat("Expected zero range query builder", rangeQueryBuilders.size(), equalTo(0));
        var shapeQueryBuilders = bool.must().stream().filter(p -> p instanceof SpatialRelatesQuery.ShapeQueryBuilder).toList();
        assertShapeQueryRange(shapeQueryBuilders, 400000.0, 600000.0);
    }

    /**
     * Plan:
     * <code>
     * LimitExec[1000[INTEGER]]
     * \_ExchangeExec[[],false]
     *   \_FragmentExec[filter=null, estimatedRowSize=0, reducer=[], fragment=[
     *     Limit[1000[INTEGER]]
     *     \_Filter[distance{r}#4 le 600000[INTEGER] AND distance{r}#4 ge 400000[INTEGER]]
     *        \_Eval[[STDISTANCE(location{f}#11,[1 1 0 0 0 e1 7a 14 ae 47 21 29 40 a0 1a 2f dd 24 d6 4b 40][GEO_POINT])
     *          AS distance]]
     *          \_EsRelation[airports][abbrev{f}#7, city{f}#13, city_location{f}#14, count..]]]
     * </code>
     * Optimized:
     * <code>
     * LimitExec[1000[INTEGER]]
     * \_ExchangeExec[[abbrev{f}#7, city{f}#13, city_location{f}#14, country{f}#12, location{f}#11, name{f}#8, scalerank{f}#9, type{
     * f}#10, distance{r}#4],false]
     *   \_ProjectExec[[abbrev{f}#7, city{f}#13, city_location{f}#14, country{f}#12, location{f}#11, name{f}#8, scalerank{f}#9, type{
     * f}#10, distance{r}#4]]
     *     \_FieldExtractExec[abbrev{f}#7, city{f}#13, city_location{f}#14, count..][]
     *       \_LimitExec[1000[INTEGER]]
     *         \_EvalExec[[STDISTANCE(location{f}#11,[1 1 0 0 0 e1 7a 14 ae 47 21 29 40 a0 1a 2f dd 24 d6 4b 40][GEO_POINT])
     *           AS distance]]
     *           \_FieldExtractExec[location{f}#11][]
     *             \_EsQueryExec[airports], indexMode[standard], query[{
     *               "bool":{
     *                 "must":[
     *                   {
     *                     "geo_shape":{
     *                       "location":{
     *                         "relation":"INTERSECTS",
     *                         "shape":{
     *                           "type":"Circle",
     *                           "radius":"600000.0m",
     *                           "coordinates":[12.565,55.673]
     *                         }
     *                       }
     *                     }
     *                   },
     *                   {
     *                     "geo_shape":{
     *                       "location":{
     *                         "relation":"DISJOINT",
     *                         "shape":{
     *                           "type":"Circle",
     *                           "radius":"400000.0m",
     *                           "coordinates":[12.565,55.673]
     *                         }
     *                       }
     *                     }
     *                   }
     *                 ],
     *                 "boost":1.0
     *               }}][_doc{f}#24], limit[], sort[] estimatedRowSize[308]
     * </code>
     */
    public void testPushSpatialDistanceEvalToSource() {
        var query = """
            FROM airports
            | EVAL distance = ST_DISTANCE(location, TO_GEOPOINT("POINT(12.565 55.673)"))
            | WHERE distance <= 600000
                AND distance >= 400000
            """;
        var plan = this.physicalPlan(query, airports);
        var limit = as(plan, LimitExec.class);
        var exchange = as(limit.child(), ExchangeExec.class);
        var fragment = as(exchange.child(), FragmentExec.class);
        var limit2 = as(fragment.fragment(), Limit.class);
        var filter = as(limit2.child(), Filter.class);

        // Validate the EVAL expression
        var eval = as(filter.child(), Eval.class);
        var alias = as(eval.fields().get(0), Alias.class);
        assertThat(alias.name(), is("distance"));
        var stDistance = as(alias.child(), StDistance.class);
        var location = as(stDistance.left(), FieldAttribute.class);
        assertThat(location.fieldName().string(), is("location"));

        // Validate the filter condition
        var and = as(filter.condition(), And.class);
        for (Expression expression : and.arguments()) {
            var comp = as(expression, EsqlBinaryComparison.class);
            var expectedComp = comp.equals(and.left()) ? LessThanOrEqual.class : GreaterThanOrEqual.class;
            assertThat("filter contains expected binary comparison", comp, instanceOf(expectedComp));
            var distance = as(comp.left(), ReferenceAttribute.class);
            assertThat(distance.name(), is("distance"));
        }

        var optimized = optimizedPlan(plan);
        var topLimit = as(optimized, LimitExec.class);
        exchange = as(topLimit.child(), ExchangeExec.class);
        var project = as(exchange.child(), ProjectExec.class);
        var fieldExtract = as(project.child(), FieldExtractExec.class);
        var limit3 = as(fieldExtract.child(), LimitExec.class);
        var evalExec = as(limit3.child(), EvalExec.class);
        var fieldExtract2 = as(evalExec.child(), FieldExtractExec.class);
        var source = source(fieldExtract2.child());
        var bool = as(source.query(), BoolQueryBuilder.class);
        var rangeQueryBuilders = bool.filter().stream().filter(p -> p instanceof SingleValueQuery.Builder).toList();
        assertThat("Expected zero range query builder", rangeQueryBuilders.size(), equalTo(0));
        var shapeQueryBuilders = bool.must().stream().filter(p -> p instanceof SpatialRelatesQuery.ShapeQueryBuilder).toList();
        assertShapeQueryRange(shapeQueryBuilders, 400000.0, 600000.0);
    }

    public void testPushSpatialDistanceMultiEvalToSource() {
        var query = """
            FROM airports
            | EVAL poi = TO_GEOPOINT("POINT(12.565 55.673)")
            | EVAL distance = ST_DISTANCE(location, poi)
            | WHERE distance <= 600000
                AND distance >= 400000
            """;
        var plan = this.physicalPlan(query, airports);
        var limit = as(plan, LimitExec.class);
        var exchange = as(limit.child(), ExchangeExec.class);
        var fragment = as(exchange.child(), FragmentExec.class);
        var limit2 = as(fragment.fragment(), Limit.class);
        var filter = as(limit2.child(), Filter.class);

        // Validate the EVAL expression
        var eval = as(filter.child(), Eval.class);
        assertThat(eval.fields().size(), is(2));
        var alias1 = as(eval.fields().get(0), Alias.class);
        assertThat(alias1.name(), is("poi"));
        var poi = as(alias1.child(), Literal.class);
        assertThat(poi.value(), instanceOf(BytesRef.class));
        var alias2 = as(eval.fields().get(1), Alias.class);
        assertThat(alias2.name(), is("distance"));
        var stDistance = as(alias2.child(), StDistance.class);
        var location = as(stDistance.left(), FieldAttribute.class);
        assertThat(location.fieldName().string(), is("location"));
        var poiRef = as(stDistance.right(), Literal.class);
        assertThat(poiRef.value(), instanceOf(BytesRef.class));
        assertThat(poiRef.value().toString(), is(poi.value().toString()));

        // Validate the filter condition
        var and = as(filter.condition(), And.class);
        for (Expression expression : and.arguments()) {
            var comp = as(expression, EsqlBinaryComparison.class);
            var expectedComp = comp.equals(and.left()) ? LessThanOrEqual.class : GreaterThanOrEqual.class;
            assertThat("filter contains expected binary comparison", comp, instanceOf(expectedComp));
            var distance = as(comp.left(), ReferenceAttribute.class);
            assertThat(distance.name(), is("distance"));
        }

        var optimized = optimizedPlan(plan);
        var topLimit = as(optimized, LimitExec.class);
        exchange = as(topLimit.child(), ExchangeExec.class);
        var project = as(exchange.child(), ProjectExec.class);
        var fieldExtract = as(project.child(), FieldExtractExec.class);
        var limit3 = as(fieldExtract.child(), LimitExec.class);
        var evalExec = as(limit3.child(), EvalExec.class);
        var fieldExtract2 = as(evalExec.child(), FieldExtractExec.class);
        var source = source(fieldExtract2.child());
        var bool = as(source.query(), BoolQueryBuilder.class);
        var rangeQueryBuilders = bool.filter().stream().filter(p -> p instanceof SingleValueQuery.Builder).toList();
        assertThat("Expected zero range query builder", rangeQueryBuilders.size(), equalTo(0));
        var shapeQueryBuilders = bool.must().stream().filter(p -> p instanceof SpatialRelatesQuery.ShapeQueryBuilder).toList();
        assertShapeQueryRange(shapeQueryBuilders, 400000.0, 600000.0);
    }

    public void testPushSpatialDistanceDisjointBandsToSource() {
        var query = """
            FROM airports
            | WHERE (ST_DISTANCE(location, TO_GEOPOINT("POINT(12.565 55.673)")) <= 600000
                 AND ST_DISTANCE(location, TO_GEOPOINT("POINT(12.565 55.673)")) >= 400000)
               OR
                    (ST_DISTANCE(location, TO_GEOPOINT("POINT(12.565 55.673)")) <= 300000
                 AND ST_DISTANCE(location, TO_GEOPOINT("POINT(12.565 55.673)")) >= 200000)
            """;
        var plan = this.physicalPlan(query, airports);
        var limit = as(plan, LimitExec.class);
        var exchange = as(limit.child(), ExchangeExec.class);
        var fragment = as(exchange.child(), FragmentExec.class);
        var limit2 = as(fragment.fragment(), Limit.class);
        var filter = as(limit2.child(), Filter.class);
        var or = as(filter.condition(), Or.class);
        assertThat("OR has two predicates", or.arguments().size(), equalTo(2));
        for (Expression expression : or.arguments()) {
            var and = as(expression, And.class);
            for (Expression exp : and.arguments()) {
                var comp = as(exp, EsqlBinaryComparison.class);
                var expectedComp = comp.equals(and.left()) ? LessThanOrEqual.class : GreaterThanOrEqual.class;
                assertThat("filter contains expected binary comparison", comp, instanceOf(expectedComp));
                assertThat("filter contains ST_DISTANCE", comp.left(), instanceOf(StDistance.class));
            }
        }

        var optimized = optimizedPlan(plan);
        var topLimit = as(optimized, LimitExec.class);
        exchange = as(topLimit.child(), ExchangeExec.class);
        var project = as(exchange.child(), ProjectExec.class);
        var fieldExtract = as(project.child(), FieldExtractExec.class);
        var source = source(fieldExtract.child());
        var bool = as(source.query(), BoolQueryBuilder.class);
        var disjuntiveQueryBuilders = bool.should().stream().filter(p -> p instanceof BoolQueryBuilder).toList();
        assertThat("Expected two disjunctive query builders", disjuntiveQueryBuilders.size(), equalTo(2));
        for (int i = 0; i < disjuntiveQueryBuilders.size(); i++) {
            var subRangeBool = as(disjuntiveQueryBuilders.get(i), BoolQueryBuilder.class);
            var shapeQueryBuilders = subRangeBool.must().stream().filter(p -> p instanceof SpatialRelatesQuery.ShapeQueryBuilder).toList();
            assertShapeQueryRange(shapeQueryBuilders, i == 0 ? 400000.0 : 200000.0, i == 0 ? 600000.0 : 300000.0);
        }
    }

    public void testPushSpatialDistanceComplexPredicateToSource() {
        var query = """
            FROM airports
            | WHERE ((ST_DISTANCE(location, TO_GEOPOINT("POINT(12.565 55.673)")) <= 600000
                  AND ST_DISTANCE(location, TO_GEOPOINT("POINT(12.565 55.673)")) >= 400000
                  AND NOT (ST_DISTANCE(location, TO_GEOPOINT("POINT(12.565 55.673)")) <= 500000
                       AND ST_DISTANCE(location, TO_GEOPOINT("POINT(12.565 55.673)")) >= 430000))
                  OR (ST_DISTANCE(location, TO_GEOPOINT("POINT(12.565 55.673)")) <= 300000
                           AND ST_DISTANCE(location, TO_GEOPOINT("POINT(12.565 55.673)")) >= 200000))
                AND NOT abbrev == "PLQ"
                AND scalerank < 6
            """;
        var plan = this.physicalPlan(query, airports);
        var limit = as(plan, LimitExec.class);
        var exchange = as(limit.child(), ExchangeExec.class);
        var fragment = as(exchange.child(), FragmentExec.class);
        var limit2 = as(fragment.fragment(), Limit.class);
        var filter = as(limit2.child(), Filter.class);
        var outerAnd = as(filter.condition(), And.class);
        var outerLeft = as(outerAnd.left(), And.class);
        as(outerLeft.right(), Not.class);
        as(outerAnd.right(), LessThan.class);
        var or = as(outerLeft.left(), Or.class);
        var innerAnd1 = as(or.left(), And.class);
        var innerAnd2 = as(or.right(), And.class);
        for (Expression exp : innerAnd2.arguments()) {
            var comp = as(exp, EsqlBinaryComparison.class);
            var expectedComp = comp.equals(innerAnd2.left()) ? LessThanOrEqual.class : GreaterThanOrEqual.class;
            assertThat("filter contains expected binary comparison", comp, instanceOf(expectedComp));
            assertThat("filter contains ST_DISTANCE", comp.left(), instanceOf(StDistance.class));
        }

        var optimized = optimizedPlan(plan);
        var topLimit = as(optimized, LimitExec.class);
        exchange = as(topLimit.child(), ExchangeExec.class);
        var project = as(exchange.child(), ProjectExec.class);
        var fieldExtract = as(project.child(), FieldExtractExec.class);
        var source = source(fieldExtract.child());
        var bool = as(source.query(), BoolQueryBuilder.class);
        assertThat("Expected the pushed conjunction and disjunction as FILTER clauses", bool.filter().size(), equalTo(2));
        var conjunction = as(bool.filter().get(0), BoolQueryBuilder.class);
        assertThat("Expected boolean query of two MUST clauses", conjunction.must().size(), equalTo(2));
        var boolDisjuntive = as(bool.filter().get(1), BoolQueryBuilder.class);
        var disjuntiveQueryBuilders = boolDisjuntive.should().stream().filter(p -> p instanceof BoolQueryBuilder).toList();
        assertThat("Expected two disjunctive query builders", disjuntiveQueryBuilders.size(), equalTo(2));
        for (int i = 0; i < disjuntiveQueryBuilders.size(); i++) {
            var subRangeBool = as(disjuntiveQueryBuilders.get(i), BoolQueryBuilder.class);
            var shapeQueryBuilders = subRangeBool.must().stream().filter(p -> p instanceof SpatialRelatesQuery.ShapeQueryBuilder).toList();
            assertShapeQueryRange(shapeQueryBuilders, i == 0 ? 400000.0 : 200000.0, i == 0 ? 600000.0 : 300000.0);
        }
    }

    /**
     * <code>
     * \_ExchangeExec[[abbrev{f}#22, city{f}#28, city_location{f}#29, country{f}#27, location{f}#26, name{f}#23, scalerank{f}#24,
     *     type{f}#25, poi_x{r}#3, distance_x{r}#7, poi{r}#10, distance{r}#13],false]
     *   \_ProjectExec[[abbrev{f}#22, city{f}#28, city_location{f}#29, country{f}#27, location{f}#26, name{f}#23, scalerank{f}#24,
     *       type{f}#25, poi_x{r}#3, distance_x{r}#7, poi{r}#10, distance{r}#13]]
     *     \_FieldExtractExec[abbrev{f}#22, city{f}#28, city_location{f}#29, coun..][]
     *       \_LimitExec[1000[INTEGER]]
     *         \_EvalExec[[
     *             [1 1 0 0 0 e1 7a 14 ae 47 21 29 40 a0 1a 2f dd 24 d6 4b 40][GEO_POINT] AS poi_x,
     *             DISTANCE(location{f}#26,[1 1 0 0 0 e1 7a 14 ae 47 21 29 40 a0 1a 2f dd 24 d6 4b 40][GEO_POINT]) AS distance_x,
     *             [1 1 0 0 0 e1 7a 14 ae 47 21 29 40 a0 1a 2f dd 24 d6 4b 40][GEO_POINT] AS poi,
     *             distance_x{r}#7 AS distance
     *           ]]
     *           \_FieldExtractExec[location{f}#26][]
     *             \_EsQueryExec[airports], indexMode[standard], query[{
     *               "bool":{
     *                 "must":[
     *                   {"esql_single_value":{
     *                     "field":"abbrev",
     *                     "next":{"bool":{"must_not":[{"term":{"abbrev":{"value":"PLQ"}}}],"boost":1.0}},
     *                     "source":"NOT abbrev == \"PLQ\"@10:9"
     *                   }},
     *                   {"esql_single_value":{
     *                     "field":"scalerank",
     *                     "next":{"range":{"scalerank":{"lt":6,"boost":1.0}}},
     *                     "source":"scalerank lt 6@11:9"
     *                   }}
     *                 ],
     *                 "filter":[
     *                   {"bool":{
     *                     "should":[
     *                       {"bool":{"must":[
     *                         {"geo_shape":{"location":{"relation":"INTERSECTS","shape":{...}}}},
     *                         {"geo_shape":{"location":{"relation":"DISJOINT","shape":{...}}}},
     *                         {"bool":{"must_not":[
     *                           {"bool":{"must":[
     *                             {"geo_shape":{"location":{"relation":"INTERSECTS","shape":{...}}}},
     *                             {"geo_shape":{"location":{"relation":"DISJOINT","shape":{...}}}}
     *                           ],"boost":1.0}}
     *                         ],"boost":1.0}}
     *                       ],"boost":1.0}},
     *                       {"bool":{"must":[
     *                         {"geo_shape":{"location":{"relation":"INTERSECTS","shape":{...}}}},
     *                         {"geo_shape":{"location":{"relation":"DISJOINT","shape":{...}}}}
     *                       ],"boost":1.0}}
     *                     ],"boost":1.0
     *                   }}
     *                 ],"boost":1.0}}][_doc{f}#34], limit[], sort[] estimatedRowSize[329]
     * </code>
     */
    public void testPushSpatialDistanceComplexPredicateWithEvalToSource() {
        var query = """
            FROM airports
            | EVAL poi_x = TO_GEOPOINT("POINT(12.565 55.673)")
            | EVAL distance_x = ST_DISTANCE(location, poi_x)
            | EVAL poi = poi_x
            | EVAL distance = distance_x
            | WHERE ((distance <= 600000
                  AND distance >= 400000
                  AND NOT (distance <= 500000
                       AND distance >= 430000))
                  OR (distance <= 300000
                           AND distance >= 200000))
                AND NOT abbrev == "PLQ"
                AND scalerank < 6
            """;
        var plan = this.physicalPlan(query, airports);
        var optimized = optimizedPlan(plan);
        var topLimit = as(optimized, LimitExec.class);
        var exchange = as(topLimit.child(), ExchangeExec.class);
        var project = as(exchange.child(), ProjectExec.class);
        var fieldExtract = as(project.child(), FieldExtractExec.class);
        var limit2 = as(fieldExtract.child(), LimitExec.class);
        var evalExec = as(limit2.child(), EvalExec.class);
        var fieldExtract2 = as(evalExec.child(), FieldExtractExec.class);
        var source = source(fieldExtract2.child());
        var bool = as(source.query(), BoolQueryBuilder.class);
        assertThat("Expected the pushed conjunction and disjunction as FILTER clauses", bool.filter().size(), equalTo(2));
        var conjunction = as(bool.filter().get(0), BoolQueryBuilder.class);
        assertThat("Expected boolean query of two MUST clauses", conjunction.must().size(), equalTo(2));
        var boolDisjuntive = as(bool.filter().get(1), BoolQueryBuilder.class);
        var disjuntiveQueryBuilders = boolDisjuntive.should().stream().filter(p -> p instanceof BoolQueryBuilder).toList();
        assertThat("Expected two disjunctive query builders", disjuntiveQueryBuilders.size(), equalTo(2));
        for (int i = 0; i < disjuntiveQueryBuilders.size(); i++) {
            var subRangeBool = as(disjuntiveQueryBuilders.get(i), BoolQueryBuilder.class);
            var shapeQueryBuilders = subRangeBool.must().stream().filter(p -> p instanceof SpatialRelatesQuery.ShapeQueryBuilder).toList();
            assertShapeQueryRange(shapeQueryBuilders, i == 0 ? 400000.0 : 200000.0, i == 0 ? 600000.0 : 300000.0);
        }
    }

    /**
     * Plan:
     * <code>
     * LimitExec[1000[INTEGER]]
     * \_AggregateExec[[],[COUNT([2a][KEYWORD]) AS count],FINAL,[count{r}#17, seen{r}#18],null]
     *   \_ExchangeExec[[count{r}#17, seen{r}#18],true]
     *     \_FragmentExec[filter=null, estimatedRowSize=0, reducer=[], fragment=[
     * Aggregate[STANDARD,[],[COUNT([2a][KEYWORD]) AS count]]
     * \_Filter[distance{r}#4 lt 1000000[INTEGER] AND distance{r}#4 gt 10000[INTEGER]]
     *   \_Eval[[
     *       STDISTANCE(location{f}#13,[1 1 0 0 0 e1 7a 14 ae 47 21 29 40 a0 1a 2f dd 24 d6 4b 40][GEO_POINT]) AS distance
     *     ]]
     *     \_EsRelation[airports][abbrev{f}#9, city{f}#15, city_location{f}#16, count..]]]
     * </code>
     * Optimized:
     * <code>
     * LimitExec[1000[INTEGER]]
     * \_AggregateExec[[],[COUNT([2a][KEYWORD]) AS count],FINAL,[count{r}#17, seen{r}#18],8]
     *   \_ExchangeExec[[count{r}#17, seen{r}#18],true]
     *     \_AggregateExec[[],[COUNT([2a][KEYWORD]) AS count],INITIAL,[count{r}#31, seen{r}#32],8]
     *       \_EvalExec[[
     *           STDISTANCE(location{f}#13,[1 1 0 0 0 e1 7a 14 ae 47 21 29 40 a0 1a 2f dd 24 d6 4b 40][GEO_POINT]) AS distance
     *         ]]
     *         \_FieldExtractExec[location{f}#13][]
     *           \_EsQueryExec[airports], indexMode[standard], query[{
     *             "bool":{
     *               "must":[
     *                 {"geo_shape":{"location":{"relation":"INTERSECTS","shape":{...}}}},
     *                 {"geo_shape":{"location":{"relation":"DISJOINT","shape":{...}}}}
     *               ],"boost":1.0}}][_doc{f}#33], limit[], sort[] estimatedRowSize[33]
     * </code>
     */
    public void testPushSpatialDistanceEvalWithSimpleStatsToSource() {
        var query = """
            FROM airports
            | EVAL distance = ST_DISTANCE(location, TO_GEOPOINT("POINT(12.565 55.673)"))
            | WHERE distance < 1000000 AND distance > 10000
            | STATS count=COUNT(*)
            """;
        var plan = this.physicalPlan(query, airports);
        var limit = as(plan, LimitExec.class);
        var agg = as(limit.child(), AggregateExec.class);
        var exchange = as(agg.child(), ExchangeExec.class);
        var fragment = as(exchange.child(), FragmentExec.class);
        var agg2 = as(fragment.fragment(), Aggregate.class);
        var filter = as(agg2.child(), Filter.class);

        // Validate the filter condition (two distance filters)
        var and = as(filter.condition(), And.class);
        for (Expression expression : and.arguments()) {
            var comp = as(expression, EsqlBinaryComparison.class);
            var expectedComp = comp.equals(and.left()) ? LessThan.class : GreaterThan.class;
            assertThat("filter contains expected binary comparison", comp, instanceOf(expectedComp));
            var distance = as(comp.left(), ReferenceAttribute.class);
            assertThat(distance.name(), is("distance"));
        }

        // Validate the eval (calculating distance)
        var eval = as(filter.child(), Eval.class);
        var alias = as(eval.fields().get(0), Alias.class);
        assertThat(alias.name(), is("distance"));
        as(eval.child(), EsRelation.class);

        // Now optimize the plan — stats are pushed through the EvalExec to the source
        var optimized = optimizedPlan(plan);
        var topLimit = as(optimized, LimitExec.class);
        var aggExec = as(topLimit.child(), AggregateExec.class);
        var exchangeExec = as(aggExec.child(), ExchangeExec.class);
        var statsQuery = as(exchangeExec.child(), EsStatsQueryExec.class);

        // Verify COUNT(*) was pushed to source
        var stat = as(statsQuery.stat(), EsStatsQueryExec.BasicStat.class);
        assertThat(stat.type(), is(EsStatsQueryExec.StatsType.COUNT));

        // Fine-grained checks on the pushed down spatial query
        var bool = as(statsQuery.query(), BoolQueryBuilder.class);
        var shapeQueryBuilders = bool.must().stream().filter(p -> p instanceof SpatialRelatesQuery.ShapeQueryBuilder).toList();
        assertShapeQueryRange(shapeQueryBuilders, 10000.0, 1000000.0);
    }

    /**
     * Plan:
     * <code>
     * TopNExec[[Order[count{r}#10,DESC,FIRST], Order[country{f}#21,ASC,LAST]],1000[INTEGER],null]
     * \_AggregateExec[[country{f}#21],[COUNT([2a][KEYWORD]) AS count, SPATIALCENTROID(location{f}#20) AS centroid, country{f}#21],FINA
     * L,[country{f}#21, count{r}#24, seen{r}#25, xVal{r}#26, xDel{r}#27, yVal{r}#28, yDel{r}#29, count{r}#30],null]
     *   \_ExchangeExec[[country{f}#21, count{r}#24, seen{r}#25, xVal{r}#26, xDel{r}#27, yVal{r}#28, yDel{r}#29, count{r}#30],true]
     *     \_FragmentExec[filter=null, estimatedRowSize=0, reducer=[], fragment=[
     * Aggregate[STANDARD,[country{f}#21],[COUNT([2a][KEYWORD]) AS count, SPATIALCENTROID(location{f}#20) AS centroid, country{f}
     * #21]]
     * \_Filter[distance{r}#4 lt 1000000[INTEGER] AND distance{r}#4 gt 10000[INTEGER]]
     *   \_Eval[[STDISTANCE(location{f}#20,[1 1 0 0 0 e1 7a 14 ae 47 21 29 40 a0 1a 2f dd 24 d6 4b 40][GEO_POINT])
     *     AS distance]]
     *     \_Filter[scalerank{f}#18 lt 6[INTEGER]]
     *       \_EsRelation[airports][abbrev{f}#16, city{f}#22, city_location{f}#23, coun..]]]
     * </code>
     * Optimized:
     * <code>
     * TopNExec[[Order[count{r}#10,DESC,FIRST], Order[country{f}#21,ASC,LAST]],1000[INTEGER],0]
     * \_AggregateExec[[country{f}#21],[COUNT([2a][KEYWORD]) AS count, SPATIALCENTROID(location{f}#20) AS centroid, country{f}#21],FINA
     * L,[country{f}#21, count{r}#24, seen{r}#25, xVal{r}#26, xDel{r}#27, yVal{r}#28, yDel{r}#29, count{r}#30],79]
     *   \_ExchangeExec[[country{f}#21, count{r}#24, seen{r}#25, xVal{r}#26, xDel{r}#27, yVal{r}#28, yDel{r}#29, count{r}#30],true]
     *     \_AggregateExec[[country{f}#21],[COUNT([2a][KEYWORD]) AS count, SPATIALCENTROID(location{f}#20) AS centroid, country{f}#21],INIT
     * IAL,[country{f}#21, count{r}#49, seen{r}#50, xVal{r}#51, xDel{r}#52, yVal{r}#53, yDel{r}#54, count{r}#55],79]
     *      \_FieldExtractExec[country{f}#15254]
     *       \_EvalExec[[STDISTANCE(location{f}#20,[1 1 0 0 0 e1 7a 14 ae 47 21 29 40 a0 1a 2f dd 24 d6 4b 40][GEO_POINT])
     *         AS distance]]
     *         \_FieldExtractExec[location{f}#20][location{f}#20]
     *           \_EsQueryExec[airports], indexMode[standard], query[{
     *               "bool":{
     *                 "filter":[
     *                   {
     *                     "esql_single_value":{
     *                       "field":"scalerank",
     *                       "next":{"range":{"scalerank":{"lt":6,"boost":1.0}}},
     *                       "source":"scalerank lt 6@3:31"
     *                     }
     *                   },
     *                   {
     *                     "bool":{
     *                       "must":[
     *                         {"geo_shape":{
     *                           "location":{
     *                             "relation":"INTERSECTS",
     *                             "shape":{"type":"Circle","radius":"1000000m","coordinates":[12.565,55.673]}
     *                           }
     *                         }},
     *                         {"geo_shape":{
     *                           "location":{
     *                             "relation":"DISJOINT",
     *                             "shape":{"type":"Circle","radius":"10000m","coordinates":[12.565,55.673]}
     *                           }
     *                         }}
     *                       ],
     *                       "boost":1.0
     *                     }
     *                   }
     *                 ],
     *                 "boost":1.0
     *             }}][_doc{f}#56], limit[], sort[] estimatedRowSize[33]
     * </code>
     */
    public void testPushSpatialDistanceEvalWithStatsToSource() {
        var query = """
            FROM airports
            | EVAL distance = ST_DISTANCE(location, TO_GEOPOINT("POINT(12.565 55.673)"))
            | WHERE distance < 1000000 AND scalerank < 6 AND distance > 10000
            | STATS count=COUNT(*), centroid=ST_CENTROID_AGG(location) BY country
            | SORT count DESC, country ASC
            """;
        var plan = this.physicalPlan(query, airports);
        var topN = as(plan, TopNExec.class);
        var agg = as(topN.child(), AggregateExec.class);
        var exchange = as(agg.child(), ExchangeExec.class);
        var fragment = as(exchange.child(), FragmentExec.class);
        var agg2 = as(fragment.fragment(), Aggregate.class);
        var filter = as(agg2.child(), Filter.class);

        // Validate the filter condition (two distance filters)
        var and = as(filter.condition(), And.class);
        for (Expression expression : and.arguments()) {
            var comp = as(expression, EsqlBinaryComparison.class);
            var expectedComp = comp.equals(and.left()) ? LessThan.class : GreaterThan.class;
            assertThat("filter contains expected binary comparison", comp, instanceOf(expectedComp));
            var distance = as(comp.left(), ReferenceAttribute.class);
            assertThat(distance.name(), is("distance"));
        }

        // Validate the eval (calculating distance)
        var eval = as(filter.child(), Eval.class);
        var alias = as(eval.fields().get(0), Alias.class);
        assertThat(alias.name(), is("distance"));
        var filter2 = as(eval.child(), Filter.class);

        // Now optimize the plan
        var optimized = optimizedPlan(plan);
        var topLimit = as(optimized, TopNExec.class);
        var aggExec = as(topLimit.child(), AggregateExec.class);
        var exchangeExec = as(aggExec.child(), ExchangeExec.class);
        var aggExec2 = as(exchangeExec.child(), AggregateExec.class);
        // TODO: Remove the eval entirely, since the distance is no longer required after filter pushdown
        var extract = as(aggExec2.child(), FieldExtractExec.class);
        var evalExec = as(extract.child(), EvalExec.class);
        var stDistance = as(evalExec.fields().get(0).child(), StDistance.class);
        assertThat("Expect distance function to expect doc-values", stDistance.leftDocValues(), is(true));
        var source = assertChildIsGeoPointExtract(evalExec, FieldExtractPreference.DOC_VALUES);

        // No sort is pushed down
        assertThat(source.limit(), nullValue());
        assertThat(source.sorts(), nullValue());

        // Fine-grained checks on the pushed down query
        var bool = as(source.query(), BoolQueryBuilder.class);
        var rangeQueryBuilders = bool.filter().stream().filter(p -> p instanceof SingleValueQuery.Builder).toList();
        assertThat("Expected one range query builder", rangeQueryBuilders.size(), equalTo(1));
        assertThat(((SingleValueQuery.Builder) rangeQueryBuilders.get(0)).field(), equalTo("scalerank"));
        var filterBool = bool.filter().stream().filter(p -> p instanceof BoolQueryBuilder).toList();
        var fb = as(filterBool.get(0), BoolQueryBuilder.class);
        var shapeQueryBuilders = fb.must().stream().filter(p -> p instanceof SpatialRelatesQuery.ShapeQueryBuilder).toList();
        assertShapeQueryRange(shapeQueryBuilders, 10000.0, 1000000.0);
    }

    /**
     * ProjectExec[[languages{f}#8, salary{f}#10]]
     * \_TopNExec[[Order[salary{f}#10,DESC,FIRST]],10[INTEGER],0]
     *   \_ExchangeExec[[languages{f}#8, salary{f}#10],false]
     *     \_ProjectExec[[languages{f}#8, salary{f}#10]]
     *       \_FieldExtractExec[languages{f}#8, salary{f}#10][]
     *         \_EsQueryExec[test],
     *           indexMode[standard],
     *           query[][_doc{f}#25],
     *           limit[10],
     *           sort[[FieldSort[field=salary{f}#10, direction=DESC, nulls=FIRST]]] estimatedRowSize[24]
     */
    public void testPushTopNToSource() {
        var optimized = optimizedPlan(physicalPlan("""
            FROM test
            | SORT salary DESC
            | LIMIT 10
            | KEEP languages, salary
            """));

        var project = as(optimized, ProjectExec.class);
        var topN = as(project.child(), TopNExec.class);
        var exchange = asRemoteExchange(topN.child());

        project = as(exchange.child(), ProjectExec.class);
        assertThat(names(project.projections()), contains("languages", "salary"));
        var extract = as(project.child(), FieldExtractExec.class);
        assertThat(names(extract.attributesToExtract()), contains("languages", "salary"));
        var source = source(extract.child());
        assertThat(source.limit(), is(topN.limit()));
        assertThat(source.sorts(), is(fieldSorts(topN.order())));

        assertThat(source.limit(), is(l(10)));
        assertThat(source.sorts().size(), is(1));
        EsQueryExec.Sort sort = source.sorts().get(0);
        assertThat(sort.direction(), is(Order.OrderDirection.DESC));
        assertThat(name(sort.field()), is("salary"));
        assertThat(sort.sortBuilder(), isA(FieldSortBuilder.class));
        assertNull(source.query());
    }

    /**
     * ProjectExec[[languages{f}#9, salary{f}#11]]
     * \_TopNExec[[Order[salary{f}#11,DESC,FIRST]],10[INTEGER],0]
     *   \_ExchangeExec[[languages{f}#9, salary{f}#11],false]
     *     \_ProjectExec[[languages{f}#9, salary{f}#11]]
     *       \_FieldExtractExec[languages{f}#9, salary{f}#11][]
     *         \_EsQueryExec[test],
     *           indexMode[standard],
     *           query[{"esql_single_value":{
     *             "field":"salary",
     *             "next":{"range":{"salary":{"gt":50000,"boost":1.0}}},
     *             "source":"salary > 50000@2:9"
     *           }}][_doc{f}#26],
     *           limit[10],
     *           sort[[FieldSort[field=salary{f}#11, direction=DESC, nulls=FIRST]]] estimatedRowSize[24]
     */
    public void testPushTopNWithFilterToSource() {
        var optimized = optimizedPlan(physicalPlan("""
            FROM test
            | WHERE salary > 50000
            | SORT salary DESC
            | LIMIT 10
            | KEEP languages, salary
            """));

        var project = as(optimized, ProjectExec.class);
        var topN = as(project.child(), TopNExec.class);
        var exchange = asRemoteExchange(topN.child());

        project = as(exchange.child(), ProjectExec.class);
        assertThat(names(project.projections()), contains("languages", "salary"));
        var extract = as(project.child(), FieldExtractExec.class);
        assertThat(names(extract.attributesToExtract()), contains("languages", "salary"));
        var source = source(extract.child());
        assertThat(source.limit(), is(topN.limit()));
        assertThat(source.sorts(), is(fieldSorts(topN.order())));

        assertThat(source.limit(), is(l(10)));
        assertThat(source.sorts().size(), is(1));
        EsQueryExec.Sort sort = source.sorts().get(0);
        assertThat(sort.direction(), is(Order.OrderDirection.DESC));
        assertThat(name(sort.field()), is("salary"));
        assertThat(sort.sortBuilder(), isA(FieldSortBuilder.class));
        var rq = as(sv(source.query(), "salary"), RangeQueryBuilder.class);
        assertThat(rq.fieldName(), equalTo("salary"));
        assertThat(rq.from(), equalTo(50000));
        assertThat(rq.includeLower(), equalTo(false));
        assertThat(rq.to(), nullValue());
    }

    /**
     * ProjectExec[[abbrev{f}#4474, name{f}#4475, location{f}#4478, country{f}#4479, city{f}#4480]]
     * \_TopNExec[[Order[abbrev{f}#4474,ASC,LAST]],5[INTEGER],221]
     *   \_ExchangeExec[[abbrev{f}#4474, city{f}#4480, country{f}#4479, location{f}#4478, name{f}#4475],false]
     *     \_ProjectExec[[abbrev{f}#4474, city{f}#4480, country{f}#4479, location{f}#4478, name{f}#4475]]
     *       \_FieldExtractExec[abbrev{f}#4474, city{f}#4480, country{f}#4479, loca..]&lt;[],[]&gt;
     *         \_EsQueryExec[airports],
     *         indexMode[standard],
     *         query[][_doc{f}#4490],
     *         limit[5], sort[[FieldSort[field=abbrev{f}#4474, direction=ASC, nulls=LAST]]] estimatedRowSize[237]
     */
    public void testPushTopNKeywordToSource() {
        var optimized = optimizedPlan(physicalPlan("""
            FROM airports
            | SORT abbrev
            | LIMIT 5
            | KEEP abbrev, name, location, country, city
            """, airports));

        var project = as(optimized, ProjectExec.class);
        var topN = as(project.child(), TopNExec.class);
        var exchange = asRemoteExchange(topN.child());

        project = as(exchange.child(), ProjectExec.class);
        assertThat(names(project.projections()), contains("abbrev", "city", "country", "location", "name"));
        var extract = as(project.child(), FieldExtractExec.class);
        assertThat(names(extract.attributesToExtract()), contains("abbrev", "city", "country", "location", "name"));
        var source = source(extract.child());
        assertThat(source.limit(), is(topN.limit()));
        assertThat(source.sorts(), is(fieldSorts(topN.order())));

        assertThat(source.limit(), is(l(5)));
        assertThat(source.sorts().size(), is(1));
        EsQueryExec.Sort sort = source.sorts().get(0);
        assertThat(sort.direction(), is(Order.OrderDirection.ASC));
        assertThat(name(sort.field()), is("abbrev"));
        assertThat(sort.sortBuilder(), isA(FieldSortBuilder.class));
        assertNull(source.query());
    }

    /**
     * <code>
     * ProjectExec[[abbrev{f}#7828, name{f}#7829, location{f}#7832, country{f}#7833, city{f}#7834, abbrev{f}#7828 AS code#7820]]
     * \_TopNExec[[Order[abbrev{f}#7828,ASC,LAST]],5[INTEGER],221]
     *   \_ExchangeExec[[abbrev{f}#7828, city{f}#7834, country{f}#7833, location{f}#7832, name{f}#7829],false]
     *     \_ProjectExec[[abbrev{f}#7828, city{f}#7834, country{f}#7833, location{f}#7832, name{f}#7829]]
     *       \_FieldExtractExec[abbrev{f}#7828, city{f}#7834, country{f}#7833, loca..]&lt;[],[]&gt;
     *         \_EsQueryExec[airports], indexMode[standard], query[][_doc{f}#7845], limit[5],
     *         sort[[FieldSort[field=abbrev{f}#7828, direction=ASC, nulls=LAST]]] estimatedRowSize[237]
     * </code>
     */
    public void testPushTopNAliasedKeywordToSource() {
        var optimized = optimizedPlan(physicalPlan("""
            FROM airports
            | EVAL code = abbrev
            | SORT code
            | LIMIT 5
            | KEEP abbrev, name, location, country, city, code
            """, airports));

        var project = as(optimized, ProjectExec.class);
        assertThat(names(project.projections()), contains("abbrev", "name", "location", "country", "city", "code"));
        var topN = as(project.child(), TopNExec.class);
        var exchange = asRemoteExchange(topN.child());

        project = as(exchange.child(), ProjectExec.class);
        assertThat(names(project.projections()), contains("abbrev", "city", "country", "location", "name"));
        var extract = as(project.child(), FieldExtractExec.class);
        assertThat(names(extract.attributesToExtract()), contains("abbrev", "city", "country", "location", "name"));
        var source = source(extract.child());
        assertThat(source.limit(), is(topN.limit()));
        assertThat(source.sorts(), is(fieldSorts(topN.order())));

        assertThat(source.limit(), is(l(5)));
        assertThat(source.sorts().size(), is(1));
        EsQueryExec.Sort sort = source.sorts().get(0);
        assertThat(sort.direction(), is(Order.OrderDirection.ASC));
        assertThat(name(sort.field()), is("abbrev"));
        assertThat(sort.sortBuilder(), isA(FieldSortBuilder.class));
        assertNull(source.query());
    }

    /**
     * ProjectExec[[abbrev{f}#7283, name{f}#7284, location{f}#7287, country{f}#7288, city{f}#7289]]
     * \_TopNExec[[Order[distance{r}#7276,ASC,LAST]],5[INTEGER],229]
     *   \_ExchangeExec[[abbrev{f}#7283, city{f}#7289, country{f}#7288, location{f}#7287, name{f}#7284, distance{r}#7276],false]
     *     \_ProjectExec[[abbrev{f}#7283, city{f}#7289, country{f}#7288, location{f}#7287, name{f}#7284, distance{r}#7276]]
     *       \_FieldExtractExec[abbrev{f}#7283, city{f}#7289, country{f}#7288, name..]&lt;[],[]&gt;
     *         \_EvalExec[[STDISTANCE(location{f}#7287,[1 1 0 0 0 e1 7a 14 ae 47 21 29 40 a0 1a 2f dd 24 d6 4b 40][GEO_POINT]) AS distan
     * ce#7276]]
     *           \_FieldExtractExec[location{f}#7287]&lt;[],[]&gt;
     *             \_EsQueryExec[airports],
     *             indexMode[standard],
     *             query[][_doc{f}#7300],
     *             limit[5],
     *             sort[[GeoDistanceSort[field=location{f}#7287, direction=ASC, lat=55.673, lon=12.565]]] estimatedRowSize[245]
     */
    public void testPushTopNDistanceToSource() {
        var optimized = optimizedPlan(physicalPlan("""
            FROM airports
            | EVAL distance = ST_DISTANCE(location, TO_GEOPOINT("POINT(12.565 55.673)"))
            | SORT distance ASC
            | LIMIT 5
            | KEEP abbrev, name, location, country, city
            """, airports));

        var project = as(optimized, ProjectExec.class);
        var topN = as(project.child(), TopNExec.class);
        var exchange = asRemoteExchange(topN.child());

        project = as(exchange.child(), ProjectExec.class);
        assertThat(names(project.projections()), contains("abbrev", "city", "country", "location", "name", "distance"));
        var extract = as(project.child(), FieldExtractExec.class);
        assertThat(names(extract.attributesToExtract()), contains("abbrev", "city", "country", "name"));
        var evalExec = as(extract.child(), EvalExec.class);
        var alias = as(evalExec.fields().get(0), Alias.class);
        assertThat(alias.name(), is("distance"));
        var stDistance = as(alias.child(), StDistance.class);
        assertThat(stDistance.left().toString(), startsWith("location"));
        extract = as(evalExec.child(), FieldExtractExec.class);
        assertThat(names(extract.attributesToExtract()), contains("location"));
        var source = source(extract.child());

        // Assert that the TopN(distance) is pushed down as geo-sort(location)
        assertThat(source.limit(), is(topN.limit()));
        Set<String> orderSet = orderAsSet(topN.order());
        Set<String> sortsSet = sortsAsSet(source.sorts(), Map.of("location", "distance"));
        assertThat(orderSet, is(sortsSet));

        // Fine-grained checks on the pushed down sort
        assertThat(source.limit(), is(l(5)));
        assertThat(source.sorts().size(), is(1));
        EsQueryExec.Sort sort = source.sorts().get(0);
        assertThat(sort.direction(), is(Order.OrderDirection.ASC));
        assertThat(name(sort.field()), is("location"));
        assertThat(sort.sortBuilder(), isA(GeoDistanceSortBuilder.class));
        assertNull(source.query());
    }

    /**
     *ProjectExec[[abbrev{f}#5258, name{f}#5259, location{f}#5262, country{f}#5263, city{f}#5264]]
     * \_TopNExec[[Order[$$order_by$0$0{r}#5266,ASC,LAST]],5[INTEGER],229]
     *   \_ExchangeExec[[abbrev{f}#5258, city{f}#5264, country{f}#5263, location{f}#5262, name{f}#5259, $$order_by$0$0{r}#5266],false]
     *     \_ProjectExec[[abbrev{f}#5258, city{f}#5264, country{f}#5263, location{f}#5262, name{f}#5259, $$order_by$0$0{r}#5266]]
     *       \_FieldExtractExec[abbrev{f}#5258, city{f}#5264, country{f}#5263, name..]&lt;[],[]&gt;
     *         \_EvalExec[[STDISTANCE(location{f}#5262,[1 1 0 0 0 e1 7a 14 ae 47 21 29 40 a0 1a 2f dd 24 d6 4b 40][GEO_POINT]) AS $$orde
     * r_by$0$0#5266]]
     *           \_FieldExtractExec[location{f}#5262]&lt;[],[]&gt;
     *             \_EsQueryExec[airports],
     *             indexMode[standard],
     *             query[][_doc{f}#5276],
     *             limit[5],
     *             sort[[GeoDistanceSort[field=location{f}#5262, direction=ASC, lat=55.673, lon=12.565]]] estimatedRowSize[245]
     */
    public void testPushTopNInlineDistanceToSource() {
        var optimized = optimizedPlan(physicalPlan("""
            FROM airports
            | SORT ST_DISTANCE(location, TO_GEOPOINT("POINT(12.565 55.673)")) ASC
            | LIMIT 5
            | KEEP abbrev, name, location, country, city
            """, airports));

        var project = as(optimized, ProjectExec.class);
        var topN = as(project.child(), TopNExec.class);
        var exchange = asRemoteExchange(topN.child());

        project = as(exchange.child(), ProjectExec.class);
        // Depending on what is run before this test, the synthetic name could have variable suffixes, so we must only assert on the prefix
        assertThat(
            names(project.projections()),
            contains(
                equalTo("abbrev"),
                equalTo("city"),
                equalTo("country"),
                equalTo("location"),
                equalTo("name"),
                startsWith("$$order_by$0$")
            )
        );
        var extract = as(project.child(), FieldExtractExec.class);
        assertThat(names(extract.attributesToExtract()), contains("abbrev", "city", "country", "name"));
        var evalExec = as(extract.child(), EvalExec.class);
        var alias = as(evalExec.fields().get(0), Alias.class);
        assertThat(alias.name(), startsWith("$$order_by$0$"));
        var aliasName = alias.name();  // We need this name to know what to assert on later when comparing the Order to the Sort
        var stDistance = as(alias.child(), StDistance.class);
        assertThat(stDistance.left().toString(), startsWith("location"));
        extract = as(evalExec.child(), FieldExtractExec.class);
        assertThat(names(extract.attributesToExtract()), contains("location"));
        var source = source(extract.child());

        // Assert that the TopN(distance) is pushed down as geo-sort(location)
        assertThat(source.limit(), is(topN.limit()));
        Set<String> orderSet = orderAsSet(topN.order());
        Set<String> sortsSet = sortsAsSet(source.sorts(), Map.of("location", aliasName));
        assertThat(orderSet, is(sortsSet));

        // Fine-grained checks on the pushed down sort
        assertThat(source.limit(), is(l(5)));
        assertThat(source.sorts().size(), is(1));
        EsQueryExec.Sort sort = source.sorts().get(0);
        assertThat(sort.direction(), is(Order.OrderDirection.ASC));
        assertThat(name(sort.field()), is("location"));
        assertThat(sort.sortBuilder(), isA(GeoDistanceSortBuilder.class));
        assertNull(source.query());
    }

    /**
     * <code>
     * ProjectExec[[abbrev{f}#361, name{f}#362, location{f}#365, country{f}#366, city{f}#367]]
     * \_TopNExec[[Order[distance{r}#353,ASC,LAST]],5[INTEGER],229]
     *   \_ExchangeExec[[abbrev{f}#361, city{f}#367, country{f}#366, location{f}#365, name{f}#362, distance{r}#353],false]
     *     \_ProjectExec[[abbrev{f}#361, city{f}#367, country{f}#366, location{f}#365, name{f}#362, distance{r}#353]]
     *       \_FieldExtractExec[abbrev{f}#361, city{f}#367, country{f}#366, name{f}..]&lt;[],[]&gt;
     *         \_EvalExec[[STDISTANCE(location{f}#365,[1 1 0 0 0 e1 7a 14 ae 47 21 29 40 a0 1a 2f dd 24 d6 4b 40][GEO_POINT]) AS distanc
     * e#353]]
     *           \_FieldExtractExec[location{f}#365]&lt;[],[]&gt;
     *             \_EsQueryExec[airports], indexMode[standard], query[
     * {
     *   "geo_shape":{
     *     "location":{
     *       "relation":"DISJOINT",
     *       "shape":{
     *         "type":"Circle",
     *         "radius":"50000.00000000001m",
     *         "coordinates":[12.565,55.673]
     *       }
     *     }
     *   }
     * ][_doc{f}#378], limit[5], sort[[GeoDistanceSort[field=location{f}#365, direction=ASC, lat=55.673, lon=12.565]]] estimatedRowSize[245]
     * </code>
     */
    public void testPushTopNDistanceWithFilterToSource() {
        var optimized = optimizedPlan(physicalPlan("""
            FROM airports
            | EVAL distance = ST_DISTANCE(location, TO_GEOPOINT("POINT(12.565 55.673)"))
            | WHERE distance > 50000
            | SORT distance ASC
            | LIMIT 5
            | KEEP abbrev, name, location, country, city
            """, airports));

        var project = as(optimized, ProjectExec.class);
        var topN = as(project.child(), TopNExec.class);
        var exchange = asRemoteExchange(topN.child());

        project = as(exchange.child(), ProjectExec.class);
        assertThat(names(project.projections()), contains("abbrev", "city", "country", "location", "name", "distance"));
        var extract = as(project.child(), FieldExtractExec.class);
        assertThat(names(extract.attributesToExtract()), contains("abbrev", "city", "country", "name"));
        var evalExec = as(extract.child(), EvalExec.class);
        var alias = as(evalExec.fields().get(0), Alias.class);
        assertThat(alias.name(), is("distance"));
        var stDistance = as(alias.child(), StDistance.class);
        assertThat(stDistance.left().toString(), startsWith("location"));
        extract = as(evalExec.child(), FieldExtractExec.class);
        assertThat(names(extract.attributesToExtract()), contains("location"));
        var source = source(extract.child());

        // Assert that the TopN(distance) is pushed down as geo-sort(location)
        assertThat(source.limit(), is(topN.limit()));
        Set<String> orderSet = orderAsSet(topN.order());
        Set<String> sortsSet = sortsAsSet(source.sorts(), Map.of("location", "distance"));
        assertThat(orderSet, is(sortsSet));

        // Fine-grained checks on the pushed down sort
        assertThat(source.limit(), is(l(5)));
        assertThat(source.sorts().size(), is(1));
        EsQueryExec.Sort sort = source.sorts().get(0);
        assertThat(sort.direction(), is(Order.OrderDirection.ASC));
        assertThat(name(sort.field()), is("location"));
        assertThat(sort.sortBuilder(), isA(GeoDistanceSortBuilder.class));

        var condition = as(source.query(), SpatialRelatesQuery.ShapeQueryBuilder.class);
        assertThat("Geometry field name", condition.fieldName(), equalTo("location"));
        assertThat("Spatial relationship", condition.relation(), equalTo(ShapeRelation.DISJOINT));
        assertThat("Geometry is Circle", condition.shape().type(), equalTo(ShapeType.CIRCLE));
        var circle = as(condition.shape(), Circle.class);
        assertThat("Circle center-x", circle.getX(), equalTo(12.565));
        assertThat("Circle center-y", circle.getY(), equalTo(55.673));
        assertThat("Circle radius for predicate", circle.getRadiusMeters(), closeTo(50000.0, 1e-9));
    }

    /**
     * <code>
     * ProjectExec[[abbrev{f}#6367, name{f}#6368, location{f}#6371, country{f}#6372, city{f}#6373]]
     * \_TopNExec[[Order[distance{r}#6357,ASC,LAST]],5[INTEGER],229]
     *   \_ExchangeExec[[abbrev{f}#6367, city{f}#6373, country{f}#6372, location{f}#6371, name{f}#6368, distance{r}#6357],false]
     *     \_ProjectExec[[abbrev{f}#6367, city{f}#6373, country{f}#6372, location{f}#6371, name{f}#6368, distance{r}#6357]]
     *       \_FieldExtractExec[abbrev{f}#6367, city{f}#6373, country{f}#6372, name..]&lt;[],[]&gt;
     *         \_EvalExec[[STDISTANCE(location{f}#6371,[1 1 0 0 0 e1 7a 14 ae 47 21 29 40 a0 1a 2f dd 24 d6 4b 40][GEO_POINT]) AS distan
     * ce#6357]]
     *           \_FieldExtractExec[location{f}#6371]&lt;[],[]&gt;
     *             \_EsQueryExec[airports], indexMode[standard], query[
     *             {"bool":{"filter":[{"esql_single_value":{"field":"scalerank","next":{"range":
     *             {"scalerank":{"lt":6,"boost":0.0}}},"source":"scalerank &lt; 6@3:31"}},
     *             {"bool":{"must":[{"geo_shape":
     *             {"location":{"relation":"INTERSECTS","shape":
     *             {"type":"Circle","radius":"499999.99999999994m","coordinates":[12.565,55.673]}}}},
     *             {"geo_shape":{"location":{"relation":"DISJOINT","shape":
     *             {"type":"Circle","radius":"10000.000000000002m","coordinates":[12.565,55.673]}}}}]
     *             ,"boost":1.0}}],"boost":1.0}}
     *             ][_doc{f}#6384], limit[5], sort[
     *             [GeoDistanceSort[field=location{f}#6371, direction=ASC, lat=55.673, lon=12.565]]] estimatedRowSize[245]
     * </code>
     */
    public void testPushTopNDistanceWithCompoundFilterToSource() {
        var optimized = optimizedPlan(physicalPlan("""
            FROM airports
            | EVAL distance = ST_DISTANCE(location, TO_GEOPOINT("POINT(12.565 55.673)"))
            | WHERE distance < 500000 AND scalerank < 6 AND distance > 10000
            | SORT distance ASC
            | LIMIT 5
            | KEEP abbrev, name, location, country, city
            """, airports));

        var project = as(optimized, ProjectExec.class);
        var topN = as(project.child(), TopNExec.class);
        var exchange = asRemoteExchange(topN.child());

        project = as(exchange.child(), ProjectExec.class);
        assertThat(names(project.projections()), contains("abbrev", "city", "country", "location", "name", "distance"));
        var extract = as(project.child(), FieldExtractExec.class);
        assertThat(names(extract.attributesToExtract()), contains("abbrev", "city", "country", "name"));
        var evalExec = as(extract.child(), EvalExec.class);
        var alias = as(evalExec.fields().get(0), Alias.class);
        assertThat(alias.name(), is("distance"));
        var stDistance = as(alias.child(), StDistance.class);
        assertThat(stDistance.left().toString(), startsWith("location"));
        extract = as(evalExec.child(), FieldExtractExec.class);
        assertThat(names(extract.attributesToExtract()), contains("location"));
        var source = source(extract.child());

        // Assert that the TopN(distance) is pushed down as geo-sort(location)
        assertThat(source.limit(), is(topN.limit()));
        Set<String> orderSet = orderAsSet(topN.order());
        Set<String> sortsSet = sortsAsSet(source.sorts(), Map.of("location", "distance"));
        assertThat(orderSet, is(sortsSet));

        // Fine-grained checks on the pushed down sort
        assertThat(source.limit(), is(l(5)));
        assertThat(source.sorts().size(), is(1));
        EsQueryExec.Sort sort = source.sorts().get(0);
        assertThat(sort.direction(), is(Order.OrderDirection.ASC));
        assertThat(name(sort.field()), is("location"));
        assertThat(sort.sortBuilder(), isA(GeoDistanceSortBuilder.class));

        // Fine-grained checks on the pushed down query
        var bool = as(source.query(), BoolQueryBuilder.class);
        var rangeQueryBuilders = bool.filter().stream().filter(p -> p instanceof SingleValueQuery.Builder).toList();
        assertThat("Expected one range query builder", rangeQueryBuilders.size(), equalTo(1));
        assertThat(((SingleValueQuery.Builder) rangeQueryBuilders.get(0)).field(), equalTo("scalerank"));
        var filterBool = bool.filter().stream().filter(p -> p instanceof BoolQueryBuilder).toList();
        var fb = as(filterBool.get(0), BoolQueryBuilder.class);
        var shapeQueryBuilders = fb.must().stream().filter(p -> p instanceof SpatialRelatesQuery.ShapeQueryBuilder).toList();
        assertShapeQueryRange(shapeQueryBuilders, 10000.0, 500000.0);
    }

    /**
     * Tests that multiple sorts, including distance and a field, are pushed down to the source.
     * <code>
     * ProjectExec[[abbrev{f}#7429, name{f}#7430, location{f}#7433, country{f}#7434, city{f}#7435, scalerank{f}#7431, scale{r}#74
     * 11]]
     * \_TopNExec[[Order[distance{r}#7408,ASC,LAST], Order[scalerank{f}#7431,ASC,LAST], Order[scale{r}#7411,DESC,FIRST], Order[l
     * oc{r}#7414,DESC,FIRST]],5[INTEGER],287]
     *   \_ExchangeExec[[abbrev{f}#7429, city{f}#7435, country{f}#7434, location{f}#7433, name{f}#7430, scalerank{f}#7431, distance{r}
     * #7408, scale{r}#7411, loc{r}#7414],false]
     *     \_ProjectExec[[abbrev{f}#7429, city{f}#7435, country{f}#7434, location{f}#7433, name{f}#7430, scalerank{f}#7431, distance{r}
     * #7408, scale{r}#7411, loc{r}#7414]]
     *       \_FieldExtractExec[abbrev{f}#7429, city{f}#7435, country{f}#7434, name..]&lt;[],[]&gt;
     *         \_EvalExec[[STDISTANCE(location{f}#7433,[1 1 0 0 0 e1 7a 14 ae 47 21 29 40 a0 1a 2f dd 24 d6 4b 40][GEO_POINT]) AS distan
     * ce#7408, 10[INTEGER] - scalerank{f}#7431 AS scale#7411, TOSTRING(location{f}#7433) AS loc#7414]]
     *           \_FieldExtractExec[location{f}#7433, scalerank{f}#7431]&lt;[],[]&gt;
     *             \_EsQueryExec[airports], indexMode[standard], query[
     *             {"bool":{"filter":[{"esql_single_value":{"field":"scalerank","next":
     *             {"range":{"scalerank":{"lt":6,"boost":0.0}}},"source":"scalerank &lt; 6@3:31"}},
     *             {"bool":{"must":[{"geo_shape":{"location":{"relation":"INTERSECTS","shape":
     *             {"type":"Circle","radius":"499999.99999999994m","coordinates":[12.565,55.673]}}}},
     *             {"geo_shape":{"location":{"relation":"DISJOINT","shape":
     *             {"type":"Circle","radius":"10000.000000000002m","coordinates":[12.565,55.673]}}}}],
     *             "boost":1.0}}],"boost":1.0}}][_doc{f}#7448], limit[5], sort[
     *             [GeoDistanceSort[field=location{f}#7433, direction=ASC, lat=55.673, lon=12.565],
     *             FieldSort[field=scalerank{f}#7431, direction=ASC, nulls=LAST]]] estimatedRowSize[303]
     * </code>
     */
    public void testPushTopNDistanceAndPushableFieldWithCompoundFilterToSource() {
        var optimized = optimizedPlan(physicalPlan("""
            FROM airports
            | EVAL distance = ST_DISTANCE(location, TO_GEOPOINT("POINT(12.565 55.673)")), scale = 10 - scalerank, loc = location::string
            | WHERE distance < 500000 AND scalerank < 6 AND distance > 10000
            | SORT distance ASC, scalerank ASC, scale DESC, loc DESC
            | LIMIT 5
            | KEEP abbrev, name, location, country, city, scalerank, scale
            """, airports));

        var project = as(optimized, ProjectExec.class);
        var topN = as(project.child(), TopNExec.class);
        assertThat(topN.order().size(), is(4));
        var exchange = asRemoteExchange(topN.child());

        project = as(exchange.child(), ProjectExec.class);
        assertThat(
            names(project.projections()),
            contains("abbrev", "city", "country", "location", "name", "scalerank", "distance", "scale", "loc")
        );
        var extract = as(project.child(), FieldExtractExec.class);
        assertThat(names(extract.attributesToExtract()), contains("abbrev", "city", "country", "name"));
        // The trailing sort keys 'scale' and 'loc' are not pushable, so the four-key sort is not fully coverable and the
        // TopN is not pushed to the source. Pushing only the pushable 'distance, scalerank' prefix together with the limit
        // would let Lucene truncate to five documents ordered by that prefix alone, dropping documents the full sort would
        // rank into the top-five whenever the prefix ties (see PushTopNToSource). A local TopN therefore stays in the plan.
        var topNChild = as(extract.child(), TopNExec.class);
        assertThat(topNChild.order().size(), is(4));
        var evalExec = as(topNChild.child(), EvalExec.class);
        var alias = as(evalExec.fields().get(0), Alias.class);
        assertThat(alias.name(), is("distance"));
        var stDistance = as(alias.child(), StDistance.class);
        assertThat(stDistance.left().toString(), startsWith("location"));
        extract = as(evalExec.child(), FieldExtractExec.class);
        assertThat(names(extract.attributesToExtract()), contains("location", "scalerank"));
        var source = source(extract.child());

        // The TopN is not pushed down: the source carries no sort or limit and only the WHERE filter is pushed.
        assertThat(source.limit(), nullValue());
        assertThat(source.sorts(), nullValue());

        // Fine-grained checks on the pushed down query
        var bool = as(source.query(), BoolQueryBuilder.class);
        var rangeQueryBuilders = bool.filter().stream().filter(p -> p instanceof SingleValueQuery.Builder).toList();
        assertThat("Expected one range query builder", rangeQueryBuilders.size(), equalTo(1));
        assertThat(((SingleValueQuery.Builder) rangeQueryBuilders.get(0)).field(), equalTo("scalerank"));
        var filterBool = bool.filter().stream().filter(p -> p instanceof BoolQueryBuilder).toList();
        var fb = as(filterBool.get(0), BoolQueryBuilder.class);
        var shapeQueryBuilders = fb.must().stream().filter(p -> p instanceof SpatialRelatesQuery.ShapeQueryBuilder).toList();
        assertShapeQueryRange(shapeQueryBuilders, 10000.0, 500000.0);
    }

    /**
     * This test shows that if the filter contains a predicate on the same field that is sorted, we cannot push down the sort.
     * <code>
     * ProjectExec[[abbrev{f}#4856, name{f}#4857, location{f}#4860, country{f}#4861, city{f}#4862, scalerank{f}#4858 AS scale#484
     * 3]]
     * \_TopNExec[[Order[distance{r}#4837,ASC,LAST], Order[scalerank{f}#4858,ASC,LAST]],5[INTEGER],233]
     *   \_ExchangeExec[[abbrev{f}#4856, city{f}#4862, country{f}#4861, location{f}#4860, name{f}#4857, scalerank{f}#4858, distance{r}
     * #4837],false]
     *     \_ProjectExec[[abbrev{f}#4856, city{f}#4862, country{f}#4861, location{f}#4860, name{f}#4857, scalerank{f}#4858, distance{r}
     * #4837]]
     *       \_FieldExtractExec[abbrev{f}#4856, city{f}#4862, country{f}#4861, name..]&lt;[],[]&gt;
     *         \_TopNExec[[Order[distance{r}#4837,ASC,LAST], Order[scalerank{f}#4858,ASC,LAST]],5[INTEGER],303]
     *           \_FieldExtractExec[scalerank{f}#4858]&lt;[],[]&gt;
     *             \_FilterExec[SUBSTRING(position{r}#4840,1[INTEGER],5[INTEGER]) == POINT[KEYWORD]]
     *               \_EvalExec[[STDISTANCE(location{f}#4860,[1 1 0 0 0 e1 7a 14 ae 47 21 29 40 a0 1a 2f dd 24 d6 4b 40][GEO_POINT]) AS
     * distance#4837, TOSTRING(location{f}#4860) AS position#4840]]
     *                 \_FieldExtractExec[location{f}#4860]&lt;[],[]&gt;
     *                   \_EsQueryExec[airports], indexMode[standard], query[
     *                   {"bool":{"filter":[
     *                   {"esql_single_value":
     *                   {"field":"scalerank","next":{"range":{"scalerank":{"lt":6,"boost":0.0}}},"source":"scale &lt; 6@3:93"}},
     *                   {"bool":{"must":[
     *                   {"geo_shape":{"location":{"relation":"INTERSECTS","shape":
     *                   {"type":"Circle","radius":"499999.99999999994m","coordinates":[12.565,55.673]}}}},
     *                   {"geo_shape":{"location":{"relation":"DISJOINT","shape":
     *                   {"type":"Circle","radius":"10000.000000000002m","coordinates":[12.565,55.673]}}}}
     *                   ],"boost":1.0}}],"boost":1.0}}][_doc{f}#4875], limit[], sort[] estimatedRowSize[87]
     * </code>
     */
    public void testPushTopNDistanceAndNonPushableEvalWithCompoundFilterToSource() {
        var optimized = optimizedPlan(physicalPlan("""
            FROM airports
            | EVAL distance = ST_DISTANCE(location, TO_GEOPOINT("POINT(12.565 55.673)")), position = location::keyword, scale = scalerank
            | WHERE distance < 500000 AND SUBSTRING(position, 1, 5) == "POINT" AND distance > 10000 AND scale < 6
            | SORT distance ASC, scale ASC
            | LIMIT 5
            | KEEP abbrev, name, location, country, city, scale
            """, airports));

        var project = as(optimized, ProjectExec.class);
        var topN = as(project.child(), TopNExec.class);
        assertThat(topN.order().size(), is(2));
        var exchange = asRemoteExchange(topN.child());

        project = as(exchange.child(), ProjectExec.class);
        assertThat(names(project.projections()), contains("abbrev", "city", "country", "location", "name", "scalerank", "distance"));
        var extract = as(project.child(), FieldExtractExec.class);
        assertThat(names(extract.attributesToExtract()), contains("abbrev", "city", "country", "name"));
        var topNChild = as(extract.child(), TopNExec.class);
        extract = as(topNChild.child(), FieldExtractExec.class);
        assertThat(names(extract.attributesToExtract()), contains("scalerank"));
        var filter = as(extract.child(), FilterExec.class);
        var evalExec = as(filter.child(), EvalExec.class);
        assertThat(evalExec.fields().size(), is(2));
        var aliasDistance = as(evalExec.fields().get(0), Alias.class);
        assertThat(aliasDistance.name(), is("distance"));
        var stDistance = as(aliasDistance.child(), StDistance.class);
        assertThat(stDistance.left().toString(), startsWith("location"));
        var aliasPosition = as(evalExec.fields().get(1), Alias.class);
        assertThat(aliasPosition.name(), is("position"));
        extract = as(evalExec.child(), FieldExtractExec.class);
        assertThat(names(extract.attributesToExtract()), contains("location"));
        var source = source(extract.child());

        // In this example TopN is not pushed down (we can optimize that in later work)
        assertThat(source.limit(), nullValue());
        assertThat(source.sorts(), nullValue());

        // Fine-grained checks on the pushed down query
        var bool = as(source.query(), BoolQueryBuilder.class);
        var rangeQueryBuilders = bool.filter().stream().filter(p -> p instanceof SingleValueQuery.Builder).toList();
        assertThat("Expected one range query builder", rangeQueryBuilders.size(), equalTo(1));
        assertThat(((SingleValueQuery.Builder) rangeQueryBuilders.get(0)).field(), equalTo("scalerank"));
        var filterBool = bool.filter().stream().filter(p -> p instanceof BoolQueryBuilder).toList();
        var fb = as(filterBool.get(0), BoolQueryBuilder.class);
        var shapeQueryBuilders = fb.must().stream().filter(p -> p instanceof SpatialRelatesQuery.ShapeQueryBuilder).toList();
        assertShapeQueryRange(shapeQueryBuilders, 10000.0, 500000.0);
    }

    /**
     * This test shows that if the filter contains a predicate on the same field that is sorted, we cannot push down the sort.
     * <code>
     *ProjectExec[[abbrev{f}#1447, name{f}#1448, location{f}#1451, country{f}#1452, city{f}#1453, scalerank{r}#1434]]
     * \_TopNExec[[Order[distance{r}#1428,ASC,LAST], Order[scalerank{r}#1434,ASC,LAST]],5[INTEGER],233]
     *   \_ExchangeExec[[abbrev{f}#1447, city{f}#1453, country{f}#1452, location{f}#1451, name{f}#1448, distance{r}#1428, scalerank{r}
     * #1434],false]
     *     \_ProjectExec[[abbrev{f}#1447, city{f}#1453, country{f}#1452, location{f}#1451, name{f}#1448, distance{r}#1428, scalerank{r}
     * #1434]]
     *       \_FieldExtractExec[abbrev{f}#1447, city{f}#1453, country{f}#1452, name..]&lt;[],[]&gt;
     *         \_TopNExec[[Order[distance{r}#1428,ASC,LAST], Order[scalerank{r}#1434,ASC,LAST]],5[INTEGER],303]
     *           \_FilterExec[SUBSTRING(position{r}#1431,1[INTEGER],5[INTEGER]) == POINT[KEYWORD] AND scalerank{r}#1434 > 3[INTEGER]]
     *             \_EvalExec[[STDISTANCE(location{f}#1451,[1 1 0 0 0 e1 7a 14 ae 47 21 29 40 a0 1a 2f dd 24 d6 4b 40][GEO_POINT]) AS distan
     * ce#1428, TOSTRING(location{f}#1451) AS position#1431, 10[INTEGER] - scalerank{f}#1449 AS scalerank#1434]]
     *               \_FieldExtractExec[location{f}#1451, scalerank{f}#1449]&lt;[],[]&gt;
     *                 \_EsQueryExec[airports], indexMode[standard], query[
     *                 {"bool":{"must":[
     *                 {"geo_shape":{"location":{"relation":"INTERSECTS","shape":
     *                 {"type":"Circle","radius":"499999.99999999994m","coordinates":[12.565,55.673]}}}},
     *                 {"geo_shape":{"location":{"relation":"DISJOINT","shape":
     *                 {"type":"Circle","radius":"10000.000000000002m","coordinates":[12.565,55.673]}}}}
     *                 ],"boost":1.0}}][_doc{f}#1466], limit[], sort[] estimatedRowSize[91]
     * </code>
     */
    public void testPushTopNDistanceAndNonPushableEvalsWithCompoundFilterToSource() {
        var optimized = optimizedPlan(physicalPlan("""
            FROM airports
            | EVAL distance = ST_DISTANCE(location, TO_GEOPOINT("POINT(12.565 55.673)")),
                   position = location::keyword, scalerank = 10 - scalerank
            | WHERE distance < 500000 AND SUBSTRING(position, 1, 5) == "POINT" AND distance > 10000 AND scalerank > 3
            | SORT distance ASC, scalerank ASC
            | LIMIT 5
            | KEEP abbrev, name, location, country, city, scalerank
            """, airports));
        var project = as(optimized, ProjectExec.class);
        var topN = as(project.child(), TopNExec.class);
        assertThat(topN.order().size(), is(2));
        var exchange = asRemoteExchange(topN.child());

        project = as(exchange.child(), ProjectExec.class);
        assertThat(names(project.projections()), contains("abbrev", "city", "country", "location", "name", "distance", "scalerank"));
        var extract = as(project.child(), FieldExtractExec.class);
        assertThat(names(extract.attributesToExtract()), contains("abbrev", "city", "country", "name"));
        var topNChild = as(extract.child(), TopNExec.class);
        var filter = as(topNChild.child(), FilterExec.class);
        assertThat(filter.condition(), isA(And.class));
        var and = (And) filter.condition();
        assertThat(and.left(), isA(Equals.class));
        assertThat(and.right(), isA(GreaterThan.class));
        var evalExec = as(filter.child(), EvalExec.class);
        assertThat(evalExec.fields().size(), is(3));
        var aliasDistance = as(evalExec.fields().get(0), Alias.class);
        assertThat(aliasDistance.name(), is("distance"));
        var stDistance = as(aliasDistance.child(), StDistance.class);
        assertThat(stDistance.left().toString(), startsWith("location"));
        var aliasPosition = as(evalExec.fields().get(1), Alias.class);
        assertThat(aliasPosition.name(), is("position"));
        var aliasScale = as(evalExec.fields().get(2), Alias.class);
        assertThat(aliasScale.name(), is("scalerank"));
        extract = as(evalExec.child(), FieldExtractExec.class);
        assertThat(names(extract.attributesToExtract()), contains("location", "scalerank"));
        var source = source(extract.child());

        // In this example TopN is not pushed down (we can optimize that in later work)
        assertThat(source.limit(), nullValue());
        assertThat(source.sorts(), nullValue());

        // Fine-grained checks on the pushed down query, only the spatial distance gets pushed down, not the scale filter
        var bool = as(source.query(), BoolQueryBuilder.class);
        var shapeQueryBuilders = bool.must().stream().filter(p -> p instanceof SpatialRelatesQuery.ShapeQueryBuilder).toList();
        assertShapeQueryRange(shapeQueryBuilders, 10000.0, 500000.0);
    }

    /**
     * This test shows that with if the top level predicate contains a non-pushable component (eg. disjunction),
     * we should not push down the filter.
     * <code>
     * ProjectExec[[abbrev{f}#8612, name{f}#8613, location{f}#8616, country{f}#8617, city{f}#8618, scalerank{f}#8614 AS scale]]
     * \_TopNExec[[Order[distance{r}#8596,ASC,LAST], Order[scalerank{f}#8614,ASC,LAST]],5[INTEGER],0]
     *   \_ExchangeExec[[abbrev{f}#8612, name{f}#8613, location{f}#8616, country{f}#8617, city{f}#8618,
     *       scalerank{f}#8614, distance{r}#8596
     *     ],false]
     *     \_ProjectExec[[abbrev{f}#8612, name{f}#8613, location{f}#8616, country{f}#8617, city{f}#8618,
     *         scalerank{f}#8614, distance{r}#8596
     *       ]]
     *       \_FieldExtractExec[abbrev{f}#8612, name{f}#8613, country{f}#8617, city..][]
     *         \_TopNExec[[Order[distance{r}#8596,ASC,LAST], Order[scalerank{f}#8614,ASC,LAST]],5[INTEGER],208]
     *           \_FilterExec[
     *               distance{r}#8596 &lt; 500000[INTEGER]
     *               AND distance{r}#8596 &gt; 10000[INTEGER]
     *               AND scalerank{f}#8614 &lt; 6[INTEGER]
     *               OR SUBSTRING(TOSTRING(location{f}#8616),1[INTEGER],5[INTEGER]) == [50 4f 49 4e 54][KEYWORD]
     *             ]
     *             \_FieldExtractExec[scalerank{f}#8614][]
     *               \_EvalExec[[
     *                   STDISTANCE(location{f}#8616,[1 1 0 0 0 e1 7a 14 ae 47 21 29 40 a0 1a 2f dd 24 d6 4b 40][GEO_POINT]) AS distance
     *                 ]]
     *                 \_FieldExtractExec[location{f}#8616][]
     *                   \_EsQueryExec[airports], indexMode[standard], query[][_doc{f}#8630], limit[], sort[] estimatedRowSize[37]
     * </code>
     */
    public void testPushTopNDistanceWithCompoundFilterToSourceAndDisjunctiveNonPushableEval() {
        var optimized = optimizedPlan(physicalPlan("""
            FROM airports
            | EVAL distance = ST_DISTANCE(location, TO_GEOPOINT("POINT(12.565 55.673)")), scale = scalerank
            | WHERE distance < 500000 AND distance > 10000 AND scale < 6 OR SUBSTRING(location::keyword, 1, 5) == "POINT"
            | SORT distance ASC, scale ASC
            | LIMIT 5
            | KEEP abbrev, name, location, country, city, scale
            """, airports));

        var project = as(optimized, ProjectExec.class);
        var topN = as(project.child(), TopNExec.class);
        assertThat(topN.order().size(), is(2));
        var exchange = asRemoteExchange(topN.child());

        project = as(exchange.child(), ProjectExec.class);
        assertThat(names(project.projections()), contains("abbrev", "city", "country", "location", "name", "scalerank", "distance"));
        var extract = as(project.child(), FieldExtractExec.class);
        assertThat(names(extract.attributesToExtract()), contains("abbrev", "city", "country", "name"));
        var topNChild = as(extract.child(), TopNExec.class);
        var filter = as(topNChild.child(), FilterExec.class);
        assertThat(filter.condition(), isA(Or.class));
        var filterOr = (Or) filter.condition();
        assertThat(filterOr.left(), isA(And.class));
        assertThat(filterOr.right(), isA(Equals.class));
        extract = as(filter.child(), FieldExtractExec.class);
        assertThat(names(extract.attributesToExtract()), contains("scalerank"));
        var evalExec = as(extract.child(), EvalExec.class);
        assertThat(evalExec.fields().size(), is(1));
        var aliasDistance = as(evalExec.fields().get(0), Alias.class);
        assertThat(aliasDistance.name(), is("distance"));
        var stDistance = as(aliasDistance.child(), StDistance.class);
        assertThat(stDistance.left().toString(), startsWith("location"));
        extract = as(evalExec.child(), FieldExtractExec.class);
        assertThat(names(extract.attributesToExtract()), contains("location"));
        var source = source(extract.child());

        // In this example neither TopN not filter is pushed down
        assertThat(source.limit(), nullValue());
        assertThat(source.sorts(), nullValue());
        assertThat(source.query(), nullValue());
    }

    /**
     * <code>
     * ProjectExec[[abbrev{f}#6090, name{f}#6091, location{f}#6094, country{f}#6095, city{f}#6096]]
     * \_TopNExec[[Order[scalerank{f}#6092,ASC,LAST], Order[distance{r}#6079,ASC,LAST]],15[INTEGER],233]
     *   \_ExchangeExec[[abbrev{f}#6090, city{f}#6096, country{f}#6095, location{f}#6094, name{f}#6091, scalerank{f}#6092, distance{r}
     * #6079],false]
     *     \_ProjectExec[[abbrev{f}#6090, city{f}#6096, country{f}#6095, location{f}#6094, name{f}#6091, scalerank{f}#6092, distance{r}
     * #6079]]
     *       \_FieldExtractExec[abbrev{f}#6090, city{f}#6096, country{f}#6095, name..]&lt;[],[]&gt;
     *         \_EvalExec[[STDISTANCE(location{f}#6094,[1 1 0 0 0 e1 7a 14 ae 47 21 29 40 a0 1a 2f dd 24 d6 4b 40][GEO_POINT]) AS distan
     * ce#6079]]
     *           \_FieldExtractExec[location{f}#6094]&lt;[],[]&gt;
     *             \_EsQueryExec[airports], indexMode[standard], query[
     *             {"bool":{"filter":[
     *             {"esql_single_value":{"field":"scalerank","next":{"range":
     *             {"scalerank":{"lt":6,"boost":0.0}}},"source":"scalerank &lt; 6@3:31"}},
     *             {"bool":{"must":[
     *             {"geo_shape": {"location":{"relation":"INTERSECTS","shape":
     *             {"type":"Circle","radius":"499999.99999999994m","coordinates":[12.565,55.673]}}}},
     *             {"geo_shape":{"location":{"relation":"DISJOINT","shape":
     *             {"type":"Circle","radius":"10000.000000000002m","coordinates":[12.565,55.673]}}}}
     *             ],"boost":1.0}}],"boost":1.0}}
     *             ][_doc{f}#6107], limit[15], sort[
     *             [FieldSort[field=scalerank{f}#6092, direction=ASC, nulls=LAST],
     *             GeoDistanceSort[field=location{f}#6094, direction=ASC, lat=55.673, lon=12.565]]] estimatedRowSize[249]
     * </code>
     */
    public void testPushCompoundTopNDistanceWithCompoundFilterToSource() {
        var optimized = optimizedPlan(physicalPlan("""
            FROM airports
            | EVAL distance = ST_DISTANCE(location, TO_GEOPOINT("POINT(12.565 55.673)"))
            | WHERE distance < 500000 AND scalerank < 6 AND distance > 10000
            | SORT scalerank, distance
            | LIMIT 15
            | KEEP abbrev, name, location, country, city
            """, airports));

        var project = as(optimized, ProjectExec.class);
        assertThat(names(project.projections()), contains("abbrev", "name", "location", "country", "city"));
        var topN = as(project.child(), TopNExec.class);
        var exchange = asRemoteExchange(topN.child());

        project = as(exchange.child(), ProjectExec.class);
        assertThat(names(project.projections()), contains("abbrev", "city", "country", "location", "name", "scalerank", "distance"));
        var extract = as(project.child(), FieldExtractExec.class);
        assertThat(names(extract.attributesToExtract()), contains("abbrev", "city", "country", "name", "scalerank"));
        var evalExec = as(extract.child(), EvalExec.class);
        var alias = as(evalExec.fields().get(0), Alias.class);
        assertThat(alias.name(), is("distance"));
        var stDistance = as(alias.child(), StDistance.class);
        assertThat(stDistance.left().toString(), startsWith("location"));
        extract = as(evalExec.child(), FieldExtractExec.class);
        assertThat(names(extract.attributesToExtract()), contains("location"));
        var source = source(extract.child());

        // Assert that the TopN(distance) is pushed down as geo-sort(location)
        assertThat(source.limit(), is(topN.limit()));
        Set<String> orderSet = orderAsSet(topN.order());
        Set<String> sortsSet = sortsAsSet(source.sorts(), Map.of("location", "distance"));
        assertThat(orderSet, is(sortsSet));

        // Fine-grained checks on the pushed down sort
        assertThat(source.limit(), is(l(15)));
        assertThat(source.sorts().size(), is(2));
        EsQueryExec.Sort fieldSort = source.sorts().get(0);
        assertThat(fieldSort.direction(), is(Order.OrderDirection.ASC));
        assertThat(name(fieldSort.field()), is("scalerank"));
        assertThat(fieldSort.sortBuilder(), isA(FieldSortBuilder.class));
        EsQueryExec.Sort distSort = source.sorts().get(1);
        assertThat(distSort.direction(), is(Order.OrderDirection.ASC));
        assertThat(name(distSort.field()), is("location"));
        assertThat(distSort.sortBuilder(), isA(GeoDistanceSortBuilder.class));

        // Fine-grained checks on the pushed down query
        var bool = as(source.query(), BoolQueryBuilder.class);
        var rangeQueryBuilders = bool.filter().stream().filter(p -> p instanceof SingleValueQuery.Builder).toList();
        assertThat("Expected one range query builder", rangeQueryBuilders.size(), equalTo(1));
        assertThat(((SingleValueQuery.Builder) rangeQueryBuilders.get(0)).field(), equalTo("scalerank"));
        var filterBool = bool.filter().stream().filter(p -> p instanceof BoolQueryBuilder).toList();
        var fb = as(filterBool.get(0), BoolQueryBuilder.class);
        var shapeQueryBuilders = fb.must().stream().filter(p -> p instanceof SpatialRelatesQuery.ShapeQueryBuilder).toList();
        assertShapeQueryRange(shapeQueryBuilders, 10000.0, 500000.0);
    }

    /**
     * <code>
     * TopNExec[[Order[scalerank{f}#15,ASC,LAST], Order[distance{r}#7,ASC,LAST]],15[INTEGER],0]
     * \_ExchangeExec[[abbrev{f}#13, city{f}#19, city_location{f}#20, country{f}#18, location{f}#17, name{f}#14, scalerank{f}#15,
     *     type{f}#16, poi{r}#3, distance{r}#7],false]
     *   \_ProjectExec[[abbrev{f}#13, city{f}#19, city_location{f}#20, country{f}#18, location{f}#17, name{f}#14, scalerank{f}#15,
     *       type{f}#16, poi{r}#3, distance{r}#7]]
     *     \_FieldExtractExec[abbrev{f}#13, city{f}#19, city_location{f}#20, coun..][]
     *       \_EvalExec[[
     *           [1 1 0 0 0 e1 7a 14 ae 47 21 29 40 a0 1a 2f dd 24 d6 4b 40][GEO_POINT] AS poi,
     *           STDISTANCE(location{f}#17,[1 1 0 0 0 e1 7a 14 ae 47 21 29 40 a0 1a 2f dd 24 d6 4b 40][GEO_POINT]) AS distance
     *         ]]
     *         \_FieldExtractExec[location{f}#17][]
     *           \_EsQueryExec[airports], indexMode[standard], query[{
     *             "bool":{
     *               "filter":[
     *                 {"esql_single_value":{"field":"scalerank",...,"source":"scalerank lt 6@4:31"}},
     *                 {"bool":{"must":[
     *                   {"geo_shape":{"location":{"relation":"INTERSECTS","shape":{...}}}},
     *                   {"geo_shape":{"location":{"relation":"DISJOINT","shape":{...}}}}
     *                 ],"boost":1.0}}
     *               ],"boost":1.0
     *             }
     *           }][_doc{f}#31], limit[15], sort[[
     *             FieldSort[field=scalerank{f}#15, direction=ASC, nulls=LAST],
     *             GeoDistanceSort[field=location{f}#17, direction=ASC, lat=55.673, lon=12.565]
     *           ]] estimatedRowSize[341]
     * </code>
     */
    public void testPushCompoundTopNDistanceWithCompoundFilterAndCompoundEvalToSource() {
        var optimized = optimizedPlan(physicalPlan("""
            FROM airports
            | EVAL poi = TO_GEOPOINT("POINT(12.565 55.673)")
            | EVAL distance = ST_DISTANCE(location, poi)
            | WHERE distance < 500000 AND scalerank < 6 AND distance > 10000
            | SORT scalerank, distance
            | LIMIT 15
            """, airports));

        var topN = as(optimized, TopNExec.class);
        var exchange = asRemoteExchange(topN.child());

        var project = as(exchange.child(), ProjectExec.class);
        assertThat(
            names(project.projections()),
            containsInAnyOrder("abbrev", "name", "type", "location", "country", "city", "city_location", "scalerank", "poi", "distance")
        );
        var extract = as(project.child(), FieldExtractExec.class);
        assertThat(
            names(extract.attributesToExtract()),
            containsInAnyOrder("abbrev", "name", "type", "country", "city", "city_location", "scalerank")
        );
        var evalExec = as(extract.child(), EvalExec.class);
        assertThat(evalExec.fields().size(), is(2));
        var alias1 = as(evalExec.fields().get(0), Alias.class);
        assertThat(alias1.name(), is("poi"));
        var poi = as(alias1.child(), Literal.class);
        assertThat(poi.value(), instanceOf(BytesRef.class));
        var alias2 = as(evalExec.fields().get(1), Alias.class);
        assertThat(alias2.name(), is("distance"));
        var stDistance = as(alias2.child(), StDistance.class);
        var location = as(stDistance.left(), FieldAttribute.class);
        assertThat(location.fieldName().string(), is("location"));
        var poiRef = as(stDistance.right(), Literal.class);
        assertThat(poiRef.value(), instanceOf(BytesRef.class));
        assertThat(poiRef.value().toString(), is(poi.value().toString()));
        extract = as(evalExec.child(), FieldExtractExec.class);
        assertThat(names(extract.attributesToExtract()), contains("location"));
        var source = source(extract.child());

        // Assert that the TopN(distance) is pushed down as geo-sort(location)
        assertThat(source.limit(), is(topN.limit()));
        Set<String> orderSet = orderAsSet(topN.order());
        Set<String> sortsSet = sortsAsSet(source.sorts(), Map.of("location", "distance"));
        assertThat(orderSet, is(sortsSet));

        // Fine-grained checks on the pushed down sort
        assertThat(source.limit(), is(l(15)));
        assertThat(source.sorts().size(), is(2));
        EsQueryExec.Sort fieldSort = source.sorts().get(0);
        assertThat(fieldSort.direction(), is(Order.OrderDirection.ASC));
        assertThat(name(fieldSort.field()), is("scalerank"));
        assertThat(fieldSort.sortBuilder(), isA(FieldSortBuilder.class));
        EsQueryExec.Sort distSort = source.sorts().get(1);
        assertThat(distSort.direction(), is(Order.OrderDirection.ASC));
        assertThat(name(distSort.field()), is("location"));
        assertThat(distSort.sortBuilder(), isA(GeoDistanceSortBuilder.class));

        // Fine-grained checks on the pushed down query
        var bool = as(source.query(), BoolQueryBuilder.class);
        var rangeQueryBuilders = bool.filter().stream().filter(p -> p instanceof SingleValueQuery.Builder).toList();
        assertThat("Expected one range query builder", rangeQueryBuilders.size(), equalTo(1));
        assertThat(((SingleValueQuery.Builder) rangeQueryBuilders.get(0)).field(), equalTo("scalerank"));
        var filterBool = bool.filter().stream().filter(p -> p instanceof BoolQueryBuilder).toList();
        var fb = as(filterBool.get(0), BoolQueryBuilder.class);
        var shapeQueryBuilders = fb.must().stream().filter(p -> p instanceof SpatialRelatesQuery.ShapeQueryBuilder).toList();
        assertShapeQueryRange(shapeQueryBuilders, 10000.0, 500000.0);
    }

    public void testPushCompoundTopNDistanceWithDeeplyNestedCompoundEvalToSource() {
        var optimized = optimizedPlan(physicalPlan("""
            FROM airports
            | EVAL poi = TO_GEOPOINT("POINT(12.565 55.673)")
            | EVAL poi2 = poi, poi3 = poi2
            | EVAL loc2 = location
            | EVAL loc3 = loc2
            | EVAL dist = ST_DISTANCE(loc3, poi3)
            | EVAL distance = dist
            | SORT scalerank, distance
            | LIMIT 15
            """, airports));

        var topN = as(optimized, TopNExec.class);
        var exchange = asRemoteExchange(topN.child());

        var project = as(exchange.child(), ProjectExec.class);
        assertThat(
            names(project.projections()),
            containsInAnyOrder(
                "abbrev",
                "name",
                "type",
                "location",
                "country",
                "city",
                "city_location",
                "scalerank",
                "poi",
                "poi2",
                "poi3",
                "loc2",
                "loc3",
                "dist",
                "distance"
            )
        );
        var extract = as(project.child(), FieldExtractExec.class);
        assertThat(
            names(extract.attributesToExtract()),
            containsInAnyOrder("abbrev", "name", "type", "country", "city", "city_location", "scalerank")
        );
        var evalExec = as(extract.child(), EvalExec.class);
        assertThat(evalExec.fields().size(), is(7));
        var alias1 = as(evalExec.fields().get(0), Alias.class);
        assertThat(alias1.name(), is("poi"));
        var poi = as(alias1.child(), Literal.class);
        assertThat(poi.value(), instanceOf(BytesRef.class));
        var alias4 = as(evalExec.fields().get(3), Alias.class);
        assertThat(alias4.name(), is("loc2"));
        as(alias4.child(), FieldAttribute.class);
        var alias5 = as(evalExec.fields().get(4), Alias.class);
        assertThat(alias5.name(), is("loc3"));
        as(alias5.child(), ReferenceAttribute.class);
        var alias6 = as(evalExec.fields().get(5), Alias.class);
        assertThat(alias6.name(), is("dist"));
        var stDistance = as(alias6.child(), StDistance.class);
        var refLocation = as(stDistance.left(), ReferenceAttribute.class);
        assertThat(refLocation.name(), is("loc3"));
        var poiRef = as(stDistance.right(), Literal.class);
        assertThat(poiRef.value(), instanceOf(BytesRef.class));
        assertThat(poiRef.value().toString(), is(poi.value().toString()));
        var alias7 = as(evalExec.fields().get(6), Alias.class);
        assertThat(alias7.name(), is("distance"));
        as(alias7.child(), ReferenceAttribute.class);
        extract = as(evalExec.child(), FieldExtractExec.class);
        assertThat(names(extract.attributesToExtract()), contains("location"));
        var source = source(extract.child());

        // Assert that the TopN(distance) is pushed down as geo-sort(location)
        assertThat(source.limit(), is(topN.limit()));
        Set<String> orderSet = orderAsSet(topN.order());
        Set<String> sortsSet = sortsAsSet(source.sorts(), Map.of("location", "distance"));
        assertThat(orderSet, is(sortsSet));

        // Fine-grained checks on the pushed down sort
        assertThat(source.limit(), is(l(15)));
        assertThat(source.sorts().size(), is(2));
        EsQueryExec.Sort fieldSort = source.sorts().get(0);
        assertThat(fieldSort.direction(), is(Order.OrderDirection.ASC));
        assertThat(name(fieldSort.field()), is("scalerank"));
        assertThat(fieldSort.sortBuilder(), isA(FieldSortBuilder.class));
        EsQueryExec.Sort distSort = source.sorts().get(1);
        assertThat(distSort.direction(), is(Order.OrderDirection.ASC));
        assertThat(name(distSort.field()), is("location"));
        assertThat(distSort.sortBuilder(), isA(GeoDistanceSortBuilder.class));

        // No filter is pushed down
        assertThat(source.query(), nullValue());
    }

    /**
     * TopNExec[[Order[scalerank{f}#15,ASC,LAST], Order[distance{r}#7,ASC,LAST]],15[INTEGER],0]
     * \_ExchangeExec[[abbrev{f}#13, city{f}#19, city_location{f}#20, country{f}#18, location{f}#17, name{f}#14, scalerank{f}#15,
     *     type{f}#16, poi{r}#3, distance{r}#7],false]
     *   \_ProjectExec[[abbrev{f}#13, city{f}#19, city_location{f}#20, country{f}#18, location{f}#17, name{f}#14, scalerank{f}#15,
     *       type{f}#16, poi{r}#3, distance{r}#7]]
     *     \_FieldExtractExec[abbrev{f}#13, city{f}#19, city_location{f}#20, coun..][]
     *       \_EvalExec[[
     *           [1 1 0 0 0 e1 7a 14 ae 47 21 29 40 a0 1a 2f dd 24 d6 4b 40][GEO_POINT] AS poi,
     *           STDISTANCE(location{f}#17,[1 1 0 0 0 e1 7a 14 ae 47 21 29 40 a0 1a 2f dd 24 d6 4b 40][GEO_POINT]) AS distance]
     *         ]
     *         \_FieldExtractExec[location{f}#17][]
     *           \_EsQueryExec[airports], indexMode[standard], query[{"bool":{
     *             "filter":[
     *               {"esql_single_value":{"field":"scalerank","next":{"range":{...}},"source":"scalerank lt 6@4:31"}},
     *               {"bool":{"must":[
     *                 {"geo_shape":{"location":{"relation":"INTERSECTS","shape":{...}}}},
     *                 {"geo_shape":{"location":{"relation":"DISJOINT","shape":{...}}}}
     *               ],"boost":1.0}}
     *             ],"boost":1.0
     *           }}][_doc{f}#31], limit[15], sort[[
     *             FieldSort[field=scalerank{f}#15, direction=ASC, nulls=LAST],
     *             GeoDistanceSort[field=location{f}#17, direction=ASC, lat=55.673, lon=12.565]
     *           ]] estimatedRowSize[341]
     */
    public void testPushCompoundTopNDistanceWithCompoundFilterAndNestedCompoundEvalToSource() {
        var optimized = optimizedPlan(physicalPlan("""
            FROM airports
            | EVAL poi = TO_GEOPOINT("POINT(12.565 55.673)")
            | EVAL distance = ST_DISTANCE(location, poi)
            | WHERE distance < 500000 AND scalerank < 6 AND distance > 10000
            | SORT scalerank, distance
            | LIMIT 15
            """, airports));

        var topN = as(optimized, TopNExec.class);
        var exchange = asRemoteExchange(topN.child());

        var project = as(exchange.child(), ProjectExec.class);
        assertThat(
            names(project.projections()),
            containsInAnyOrder("abbrev", "name", "type", "location", "country", "city", "city_location", "scalerank", "poi", "distance")
        );
        var extract = as(project.child(), FieldExtractExec.class);
        assertThat(
            names(extract.attributesToExtract()),
            containsInAnyOrder("abbrev", "name", "type", "country", "city", "city_location", "scalerank")
        );
        var evalExec = as(extract.child(), EvalExec.class);
        assertThat(evalExec.fields().size(), is(2));
        var alias1 = as(evalExec.fields().get(0), Alias.class);
        assertThat(alias1.name(), is("poi"));
        var poi = as(alias1.child(), Literal.class);
        assertThat(poi.value(), instanceOf(BytesRef.class));
        var alias2 = as(evalExec.fields().get(1), Alias.class);
        assertThat(alias2.name(), is("distance"));
        var stDistance = as(alias2.child(), StDistance.class);
        var location = as(stDistance.left(), FieldAttribute.class);
        assertThat(location.fieldName().string(), is("location"));
        var poiRef = as(stDistance.right(), Literal.class);
        assertThat(poiRef.value(), instanceOf(BytesRef.class));
        assertThat(poiRef.value().toString(), is(poi.value().toString()));
        extract = as(evalExec.child(), FieldExtractExec.class);
        assertThat(names(extract.attributesToExtract()), contains("location"));
        var source = source(extract.child());

        // Assert that the TopN(distance) is pushed down as geo-sort(location)
        assertThat(source.limit(), is(topN.limit()));
        Set<String> orderSet = orderAsSet(topN.order());
        Set<String> sortsSet = sortsAsSet(source.sorts(), Map.of("location", "distance"));
        assertThat(orderSet, is(sortsSet));

        // Fine-grained checks on the pushed down sort
        assertThat(source.limit(), is(l(15)));
        assertThat(source.sorts().size(), is(2));
        EsQueryExec.Sort fieldSort = source.sorts().get(0);
        assertThat(fieldSort.direction(), is(Order.OrderDirection.ASC));
        assertThat(name(fieldSort.field()), is("scalerank"));
        assertThat(fieldSort.sortBuilder(), isA(FieldSortBuilder.class));
        EsQueryExec.Sort distSort = source.sorts().get(1);
        assertThat(distSort.direction(), is(Order.OrderDirection.ASC));
        assertThat(name(distSort.field()), is("location"));
        assertThat(distSort.sortBuilder(), isA(GeoDistanceSortBuilder.class));

        // Fine-grained checks on the pushed down query
        var bool = as(source.query(), BoolQueryBuilder.class);
        var rangeQueryBuilders = bool.filter().stream().filter(p -> p instanceof SingleValueQuery.Builder).toList();
        assertThat("Expected one range query builder", rangeQueryBuilders.size(), equalTo(1));
        assertThat(((SingleValueQuery.Builder) rangeQueryBuilders.get(0)).field(), equalTo("scalerank"));
        var filterBool = bool.filter().stream().filter(p -> p instanceof BoolQueryBuilder).toList();
        var fb = as(filterBool.get(0), BoolQueryBuilder.class);
        var shapeQueryBuilders = fb.must().stream().filter(p -> p instanceof SpatialRelatesQuery.ShapeQueryBuilder).toList();
        assertShapeQueryRange(shapeQueryBuilders, 10000.0, 500000.0);
    }

    /**
     * LimitExec[1000[INTEGER],474]
     * \_ExchangeExec[[_meta_field{f}#21, emp_no{f}#15, first_name{f}#16, gender{f}#17, hire_date{f}#22, job{f}#23, job.raw{f}#24,
     *     languages{f}#18, last_name{f}#19, long_noidx{f}#25, salary{f}#20, u.domain{r}#5, u.fragment{r}#6, u.path{r}#7, u.extension{r}#8,
     *     u.port{r}#9, u.query{r}#10, u.scheme{r}#11, u.username{r}#12, u.password{r}#13], false]
     *   \_ProjectExec[[_meta_field{f}#21, emp_no{f}#15, first_name{f}#16, gender{f}#17, hire_date{f}#22, job{f}#23, job.raw{f}#24,
     *       languages{f}#18, last_name{f}#19, long_noidx{f}#25, salary{f}#20, u.domain{r}#5, u.fragment{r}#6, u.path{r}#7,
     *       u.extension{r}#8, u.port{r}#9, u.query{r}#10, u.scheme{r}#11, u.username{r}#12, u.password{r}#13]]
     *     \_FieldExtractExec[_meta_field{f}#21, emp_no{f}#15, gender{f}#17, hire..]&lt;[],[]&gt;
     *       \_LimitExec[1000[INTEGER],474]
     *         \_FilterExec[u.domain{r}#5 == elastic.co[KEYWORD]]
     *           \_UriPartsExec[first_name{f}#16,[u.domain{r}#5, u.fragment{r}#6, u.path{r}#7, u.extension{r}#8, u.port{r}#9, u.query{r}#10,
     *               u.scheme{r}#11, u.username{r}#12, u.password{r}#13]]
     *             \_FieldExtractExec[first_name{f}#16]&lt;[],[]&gt;
     *               \_EsQueryExec[test], indexMode[standard], [_doc{f}#26], limit[], sort[] estimatedRowSize[2684] queryBuilderAndTags
     *                   [[QueryBuilderAndTags[query=null, tags=[]]]]
     */
    public void testFilterOnUriPartsIsNotPushedDown() {
        assumeTrue("requires uri_parts command capability", EsqlCapabilities.Cap.URI_PARTS_COMMAND.isEnabled());

        // Query with a filter on a field generated by URI_PARTS
        var plan = optimizedPlan(physicalPlan("""
            FROM test
            | uri_parts u = first_name
            | WHERE u.domain == "elastic.co"
            """));

        var coordinatorLimit = as(plan, LimitExec.class);
        var exchange = as(coordinatorLimit.child(), ExchangeExec.class);
        var project = as(exchange.child(), ProjectExec.class);
        var topFieldExtract = as(project.child(), FieldExtractExec.class);
        var dataNodeLimit = as(topFieldExtract.child(), LimitExec.class);
        // The filter should remain above UriPartsExec
        var filter = as(dataNodeLimit.child(), FilterExec.class);
        var eq = as(filter.condition(), Equals.class);
        assertThat(as(eq.left(), ReferenceAttribute.class).name(), is("u.domain"));
        var uriParts = as(filter.child(), UriPartsExec.class);
        var fieldExtract = as(uriParts.child(), FieldExtractExec.class);
        var queryExec = as(fieldExtract.child(), EsQueryExec.class);
        assertThat(filter.condition(), instanceOf(Equals.class));
        // The filter is not pushed down into the EsQueryExec
        assertNull("Filter was incorrectly pushed down into EsQueryExec", queryExec.query());
    }

    public void testFilterOnRegisteredDomainIsNotPushedDown() {
        assumeTrue("requires registered_domain command capability", EsqlCapabilities.Cap.REGISTERED_DOMAIN_COMMAND.isEnabled());

        var plan = optimizedPlan(physicalPlan("""
            FROM test
            | registered_domain rd = first_name
            | WHERE rd.registered_domain == "example.co.uk"
            """));

        var coordinatorLimit = as(plan, LimitExec.class);
        var exchange = as(coordinatorLimit.child(), ExchangeExec.class);
        var project = as(exchange.child(), ProjectExec.class);
        var topFieldExtract = as(project.child(), FieldExtractExec.class);
        var dataNodeLimit = as(topFieldExtract.child(), LimitExec.class);
        var filter = as(dataNodeLimit.child(), FilterExec.class);
        var eq = as(filter.condition(), Equals.class);
        assertThat(as(eq.left(), ReferenceAttribute.class).name(), is("rd.registered_domain"));
        var registeredDomain = as(filter.child(), RegisteredDomainExec.class);
        var fieldExtract = as(registeredDomain.child(), FieldExtractExec.class);
        var queryExec = as(fieldExtract.child(), EsQueryExec.class);
        assertThat(filter.condition(), instanceOf(Equals.class));
        assertNull("Filter was incorrectly pushed down into EsQueryExec", queryExec.query());
    }

    private Set<String> orderAsSet(List<Order> sorts) {
        return sorts.stream().map(o -> ((Attribute) o.child()).name() + "->" + o.direction()).collect(Collectors.toSet());
    }

    private Set<String> sortsAsSet(List<EsQueryExec.Sort> sorts, Map<String, String> fieldMap) {
        return sorts.stream()
            .map(s -> fieldMap.getOrDefault(s.field().name(), s.field().name()) + "->" + s.direction())
            .collect(Collectors.toSet());
    }

    private void assertShapeQueryRange(List<QueryBuilder> shapeQueryBuilders, double min, double max) {
        assertThat("Expected two shape query builders", shapeQueryBuilders.size(), equalTo(2));
        var relationStats = new HashMap<ShapeRelation, Integer>();
        for (var builder : shapeQueryBuilders) {
            var condition = as(builder, SpatialRelatesQuery.ShapeQueryBuilder.class);
            var expected = condition.relation() == ShapeRelation.INTERSECTS ? max : min;
            relationStats.compute(condition.relation(), (r, c) -> c == null ? 1 : c + 1);
            assertThat("Geometry field name", condition.fieldName(), equalTo("location"));
            assertThat("Geometry is Circle", condition.shape().type(), equalTo(ShapeType.CIRCLE));
            var circle = as(condition.shape(), Circle.class);
            assertThat("Circle center-x", circle.getX(), equalTo(12.565));
            assertThat("Circle center-y", circle.getY(), equalTo(55.673));
            assertThat("Circle radius for shape relation " + condition.relation(), circle.getRadiusMeters(), closeTo(expected, 1e-9));
        }
        assertThat("Expected one INTERSECTS and one DISJOINT", relationStats.size(), equalTo(2));
        assertThat("Expected one INTERSECTS", relationStats.get(ShapeRelation.INTERSECTS), equalTo(1));
        assertThat("Expected one DISJOINT", relationStats.get(ShapeRelation.DISJOINT), equalTo(1));
    }

    private record ExpectedComparison(Class<? extends EsqlBinaryComparison> comp, double value) {
        ShapeRelation shapeRelation() {
            return comp.getSimpleName().startsWith("GreaterThan") ? ShapeRelation.DISJOINT : ShapeRelation.INTERSECTS;
        }

        static ExpectedComparison from(String op, boolean reverse, double value) {
            double up = Math.nextUp(value);
            double down = Math.nextDown(value);
            return switch (op) {
                case "<" -> reverse ? from(GreaterThan.class, up) : from(LessThan.class, down);
                case "<=" -> reverse ? from(GreaterThanOrEqual.class, value) : from(LessThanOrEqual.class, value);
                case ">" -> reverse ? from(LessThan.class, down) : from(GreaterThan.class, up);
                case ">=" -> reverse ? from(LessThanOrEqual.class, value) : from(GreaterThanOrEqual.class, value);
                default -> from(Equals.class, value);
            };
        }

        static ExpectedComparison from(Class<? extends EsqlBinaryComparison> comp, double value) {
            return new ExpectedComparison(comp, value);
        }
    }

    public void testPushCartesianSpatialIntersectsToSource() {
        for (String query : new String[] { """
            FROM airports_web
            | WHERE ST_INTERSECTS(
                location,
                TO_CARTESIANSHAPE("POLYGON((4700000 1600000, 4800000 1600000, 4800000 1700000, 4700000 1700000, 4700000 1600000))")
              )
            """, """
            FROM airports_web
            | WHERE ST_INTERSECTS(
                TO_CARTESIANSHAPE("POLYGON((4700000 1600000, 4800000 1600000, 4800000 1700000, 4700000 1700000, 4700000 1600000))"),
                location
              )
            """ }) {

            var plan = this.physicalPlan(query, airportsWeb);
            var limit = as(plan, LimitExec.class);
            var exchange = as(limit.child(), ExchangeExec.class);
            var fragment = as(exchange.child(), FragmentExec.class);
            var limit2 = as(fragment.fragment(), Limit.class);
            var filter = as(limit2.child(), Filter.class);
            assertThat("filter contains ST_INTERSECTS", filter.condition(), instanceOf(SpatialIntersects.class));

            var optimized = optimizedPlan(plan);
            var topLimit = as(optimized, LimitExec.class);
            exchange = as(topLimit.child(), ExchangeExec.class);
            var project = as(exchange.child(), ProjectExec.class);
            var fieldExtract = as(project.child(), FieldExtractExec.class);
            var source = source(fieldExtract.child());
            var condition = as(source.query(), SpatialRelatesQuery.ShapeQueryBuilder.class);
            assertThat("Geometry field name", condition.fieldName(), equalTo("location"));
            assertThat("Spatial relationship", condition.relation(), equalTo(ShapeRelation.INTERSECTS));
            assertThat("Geometry is Polygon", condition.shape().type(), equalTo(ShapeType.POLYGON));
            var polygon = as(condition.shape(), Polygon.class);
            assertThat("Polygon shell length", polygon.getPolygon().length(), equalTo(5));
            assertThat("Polygon holes", polygon.getNumberOfHoles(), equalTo(0));
        }
    }

    public void testPushCartesianSpatialIntersectsShapeToSource() {
        for (String query : new String[] { """
            FROM countriesBboxWeb
            | WHERE ST_INTERSECTS(
                shape,
                TO_CARTESIANSHAPE(
                  "POLYGON((4700000 1600000, 4800000 1600000, 4800000 1700000, 4700000 1700000, 4700000 1600000))"
                )
              )
            """, """
            FROM countriesBboxWeb
            | WHERE ST_INTERSECTS(
                TO_CARTESIANSHAPE(
                  "POLYGON((4700000 1600000, 4800000 1600000, 4800000 1700000, 4700000 1700000, 4700000 1600000))"
                ),
                shape
              )
            """ }) {

            var plan = this.physicalPlan(query, countriesBboxWeb);

            var limit = as(plan, LimitExec.class);
            var exchange = as(limit.child(), ExchangeExec.class);
            var fragment = as(exchange.child(), FragmentExec.class);
            var limit2 = as(fragment.fragment(), Limit.class);
            var filter = as(limit2.child(), Filter.class);
            assertThat("filter contains ST_INTERSECTS", filter.condition(), instanceOf(SpatialIntersects.class));

            var optimized = optimizedPlan(plan);
            var topLimit = as(optimized, LimitExec.class);
            exchange = as(topLimit.child(), ExchangeExec.class);
            var project = as(exchange.child(), ProjectExec.class);
            var fieldExtract = as(project.child(), FieldExtractExec.class);
            var source = source(fieldExtract.child());
            var condition = as(source.query(), SpatialRelatesQuery.ShapeQueryBuilder.class);
            assertThat("Geometry field name", condition.fieldName(), equalTo("shape"));
            assertThat("Spatial relationship", condition.relation(), equalTo(ShapeRelation.INTERSECTS));
            assertThat("Geometry is Polygon", condition.shape().type(), equalTo(ShapeType.POLYGON));
            var polygon = as(condition.shape(), Polygon.class);
            assertThat("Polygon shell length", polygon.getPolygon().length(), equalTo(5));
            assertThat("Polygon holes", polygon.getNumberOfHoles(), equalTo(0));
        }
    }

    public void testEnrichBeforeAggregation() {
        {
            var plan = physicalPlan("""
                from test
                | eval employee_id = to_str(emp_no)
                | ENRICH _any:departments
                | STATS size=count(*) BY department""");
            var limit = as(plan, LimitExec.class);
            var finalAggs = as(limit.child(), AggregateExec.class);
            assertThat(finalAggs.getMode(), equalTo(FINAL));
            var exchange = as(finalAggs.child(), ExchangeExec.class);
            var fragment = as(exchange.child(), FragmentExec.class);
            var partialAggs = as(fragment.fragment(), Aggregate.class);
            var enrich = as(partialAggs.child(), Enrich.class);
            assertThat(enrich.mode(), equalTo(Enrich.Mode.ANY));
            assertThat(enrich.concreteIndices(), equalTo(Map.of("", ".enrich-departments-1", "cluster_1", ".enrich-departments-2")));
            var eval = as(enrich.child(), Eval.class);
            as(eval.child(), EsRelation.class);
        }
        {
            var plan = physicalPlan("""
                from test
                | eval employee_id = to_str(emp_no)
                | ENRICH _coordinator:departments
                | STATS size=count(*) BY department""");
            var limit = as(plan, LimitExec.class);
            var aggs = as(limit.child(), AggregateExec.class);
            assertThat(aggs.getMode(), equalTo(SINGLE));
            var enrich = as(aggs.child(), EnrichExec.class);
            assertThat(enrich.mode(), equalTo(Enrich.Mode.COORDINATOR));
            assertThat(enrich.concreteIndices(), equalTo(Map.of("", ".enrich-departments-3")));
            var exchange = as(enrich.child(), ExchangeExec.class);
            var fragment = as(exchange.child(), FragmentExec.class);
            var eval = as(fragment.fragment(), Eval.class);
            as(eval.child(), EsRelation.class);
        }
        {
            var plan = physicalPlan("""
                from test
                | eval employee_id = to_str(emp_no)
                | ENRICH _remote:departments
                | STATS size=count(*) BY department""");
            var limit = as(plan, LimitExec.class);
            var finalAggs = as(limit.child(), AggregateExec.class);
            assertThat(finalAggs.getMode(), equalTo(FINAL));
            var exchange = as(finalAggs.child(), ExchangeExec.class);
            var fragment = as(exchange.child(), FragmentExec.class);
            var partialAggs = as(fragment.fragment(), Aggregate.class);
            var enrich = as(partialAggs.child(), Enrich.class);
            assertThat(enrich.mode(), equalTo(Enrich.Mode.REMOTE));
            assertThat(enrich.concreteIndices(), equalTo(Map.of("cluster_1", ".enrich-departments-2")));
            var eval = as(enrich.child(), Eval.class);
            as(eval.child(), EsRelation.class);
        }
    }

    public void testEnrichAfterAggregation() {
        {
            var plan = physicalPlan("""
                from test
                | STATS size=count(*) BY emp_no
                | eval employee_id = to_str(emp_no)
                | ENRICH _any:departments
                """);
            var enrich = as(plan, EnrichExec.class);
            assertThat(enrich.mode(), equalTo(Enrich.Mode.ANY));
            assertThat(enrich.concreteIndices(), equalTo(Map.of("", ".enrich-departments-1", "cluster_1", ".enrich-departments-2")));
            var eval = as(enrich.child(), EvalExec.class);
            var limit = as(eval.child(), LimitExec.class);
            var finalAggs = as(limit.child(), AggregateExec.class);
            assertThat(finalAggs.getMode(), equalTo(FINAL));
            var exchange = as(finalAggs.child(), ExchangeExec.class);
            var fragment = as(exchange.child(), FragmentExec.class);
            var partialAggs = as(fragment.fragment(), Aggregate.class);
            as(partialAggs.child(), EsRelation.class);
        }
        {
            var plan = physicalPlan("""
                from test
                | STATS size=count(*) BY emp_no
                | eval employee_id = to_str(emp_no)
                | ENRICH _coordinator:departments
                """);
            var enrich = as(plan, EnrichExec.class);
            assertThat(enrich.mode(), equalTo(Enrich.Mode.COORDINATOR));
            assertThat(enrich.concreteIndices(), equalTo(Map.of("", ".enrich-departments-3")));
            var eval = as(enrich.child(), EvalExec.class);
            var limit = as(eval.child(), LimitExec.class);
            var finalAggs = as(limit.child(), AggregateExec.class);
            assertThat(finalAggs.getMode(), equalTo(FINAL));
            var exchange = as(finalAggs.child(), ExchangeExec.class);
            var fragment = as(exchange.child(), FragmentExec.class);
            var partialAggs = as(fragment.fragment(), Aggregate.class);
            as(partialAggs.child(), EsRelation.class);
        }
    }

    public void testAggThenEnrichRemote() {
        var error = expectThrows(VerificationException.class, () -> physicalPlan("""
            from test
            | STATS size=count(*) BY emp_no
            | eval employee_id = to_str(emp_no)
            | ENRICH _remote:departments
            """));
        assertThat(
            error.getMessage(),
            containsString("line 4:3: ENRICH with remote policy can't be executed after [STATS size=count(*) BY emp_no]@2:3")
        );
    }

    public void testEnrichBeforeLimit() {
        {
            var plan = physicalPlan("""
                FROM test
                | EVAL employee_id = to_str(emp_no)
                | ENRICH _any:departments
                | LIMIT 10""");
            var enrich = as(plan, EnrichExec.class);
            assertThat(enrich.mode(), equalTo(Enrich.Mode.ANY));
            assertThat(enrich.concreteIndices(), equalTo(Map.of("", ".enrich-departments-1", "cluster_1", ".enrich-departments-2")));
            var eval = as(enrich.child(), EvalExec.class);
            var finalLimit = as(eval.child(), LimitExec.class);
            var exchange = as(finalLimit.child(), ExchangeExec.class);
            var fragment = as(exchange.child(), FragmentExec.class);
            var partialLimit = as(fragment.fragment(), Limit.class);
            as(partialLimit.child(), EsRelation.class);
        }
        {
            var plan = physicalPlan("""
                FROM test
                | EVAL employee_id = to_str(emp_no)
                | ENRICH _coordinator:departments
                | LIMIT 10""");
            var enrich = as(plan, EnrichExec.class);
            assertThat(enrich.mode(), equalTo(Enrich.Mode.COORDINATOR));
            assertThat(enrich.concreteIndices(), equalTo(Map.of("", ".enrich-departments-3")));
            var eval = as(enrich.child(), EvalExec.class);
            var finalLimit = as(eval.child(), LimitExec.class);
            var exchange = as(finalLimit.child(), ExchangeExec.class);
            var fragment = as(exchange.child(), FragmentExec.class);
            var partialLimit = as(fragment.fragment(), Limit.class);
            as(partialLimit.child(), EsRelation.class);
        }
        {
            // Do not assert serialization:
            // This has local LIMIT which does not serialize to a local LIMIT.
            var plan = physicalPlanNoSerializationCheck("""
                FROM test
                | EVAL employee_id = to_str(emp_no)
                | ENRICH _remote:departments
                | LIMIT 10""");
            var finalLimit = as(plan, LimitExec.class);
            var exchange = as(finalLimit.child(), ExchangeExec.class);
            var fragment = as(exchange.child(), FragmentExec.class);
            var enrichLimit = asLimit(fragment.fragment(), 10, true, false);
            var enrich = as(enrichLimit.child(), Enrich.class);
            assertThat(enrich.mode(), equalTo(Enrich.Mode.REMOTE));
            assertThat(enrich.concreteIndices(), equalTo(Map.of("cluster_1", ".enrich-departments-2")));
            var evalFragment = as(enrich.child(), Eval.class);
            var partialLimit = asLimit(evalFragment.child(), 10, false, true);
            as(partialLimit.child(), EsRelation.class);
        }
    }

    public void testLimitThenEnrich() {
        {
            var plan = physicalPlan("""
                FROM test
                | LIMIT 10
                | EVAL employee_id = to_str(emp_no)
                | ENRICH _any:departments
                """);
            var enrich = as(plan, EnrichExec.class);
            assertThat(enrich.mode(), equalTo(Enrich.Mode.ANY));
            assertThat(enrich.concreteIndices(), equalTo(Map.of("", ".enrich-departments-1", "cluster_1", ".enrich-departments-2")));
            var eval = as(enrich.child(), EvalExec.class);
            var finalLimit = as(eval.child(), LimitExec.class);
            var exchange = as(finalLimit.child(), ExchangeExec.class);
            var fragment = as(exchange.child(), FragmentExec.class);
            var partialLimit = as(fragment.fragment(), Limit.class);
            as(partialLimit.child(), EsRelation.class);
        }
        {
            var plan = physicalPlan("""
                FROM test
                | LIMIT 10
                | EVAL employee_id = to_str(emp_no)
                | ENRICH _coordinator:departments
                """);
            var enrich = as(plan, EnrichExec.class);
            assertThat(enrich.mode(), equalTo(Enrich.Mode.COORDINATOR));
            assertThat(enrich.concreteIndices(), equalTo(Map.of("", ".enrich-departments-3")));
            var eval = as(enrich.child(), EvalExec.class);
            var finalLimit = as(eval.child(), LimitExec.class);
            var exchange = as(finalLimit.child(), ExchangeExec.class);
            var fragment = as(exchange.child(), FragmentExec.class);
            var partialLimit = as(fragment.fragment(), Limit.class);
            as(partialLimit.child(), EsRelation.class);
        }
    }

    public void testLimitThenEnrichRemote() {
        // Do not assert serialization:
        // This has local LIMIT which does not serialize to a local LIMIT.
        var plan = physicalPlanNoSerializationCheck("""
            FROM test
            | LIMIT 10
            | EVAL employee_id = to_str(emp_no)
            | ENRICH _remote:departments
            """);
        var finalLimit = as(plan, LimitExec.class);
        var exchange = as(finalLimit.child(), ExchangeExec.class);
        var fragment = as(exchange.child(), FragmentExec.class);
        var enrichLimit = asLimit(fragment.fragment(), 10, true, false);
        var enrich = as(enrichLimit.child(), Enrich.class);
        assertThat(enrich.mode(), equalTo(Enrich.Mode.REMOTE));
        assertThat(enrich.concreteIndices(), equalTo(Map.of("cluster_1", ".enrich-departments-2")));
        var evalFragment = as(enrich.child(), Eval.class);
        var partialLimit = asLimit(evalFragment.child(), 10, false, true);
        assertTrue(partialLimit.local());
        as(partialLimit.child(), EsRelation.class);
    }

    public void testEnrichBeforeTopN() {
        {
            var plan = physicalPlan("""
                FROM test
                | EVAL employee_id = to_str(emp_no)
                | ENRICH _any:departments
                | SORT department
                | LIMIT 10""");
            var topN = as(plan, TopNExec.class);
            var exchange = as(topN.child(), ExchangeExec.class);
            var fragment = as(exchange.child(), FragmentExec.class);
            var partialTopN = as(fragment.fragment(), TopN.class);
            var enrich = as(partialTopN.child(), Enrich.class);
            assertThat(enrich.mode(), equalTo(Enrich.Mode.ANY));
            assertThat(enrich.concreteIndices(), equalTo(Map.of("", ".enrich-departments-1", "cluster_1", ".enrich-departments-2")));
            var eval = as(enrich.child(), Eval.class);
            as(eval.child(), EsRelation.class);
        }
        {
            var plan = physicalPlan("""
                FROM test
                | EVAL employee_id = to_str(emp_no)
                | ENRICH _coordinator:departments
                | SORT department
                | LIMIT 10""");
            var topN = as(plan, TopNExec.class);
            var enrich = as(topN.child(), EnrichExec.class);
            assertThat(enrich.mode(), equalTo(Enrich.Mode.COORDINATOR));
            assertThat(enrich.concreteIndices(), equalTo(Map.of("", ".enrich-departments-3")));
            var exchange = as(enrich.child(), ExchangeExec.class);
            var fragment = as(exchange.child(), FragmentExec.class);
            var eval = as(fragment.fragment(), Eval.class);
            as(eval.child(), EsRelation.class);
        }
        {
            // Do not assert serialization:
            // This has local LIMIT which does not serialize to a local LIMIT.
            var plan = physicalPlanNoSerializationCheck("""
                FROM test
                | EVAL employee_id = to_str(emp_no)
                | ENRICH _remote:departments
                | SORT department
                | LIMIT 10""");
            var topN = as(plan, TopNExec.class);
            var exchange = as(topN.child(), ExchangeExec.class);
            var fragment = as(exchange.child(), FragmentExec.class);
            var partialTopN = as(fragment.fragment(), TopN.class);
            var enrich = as(partialTopN.child(), Enrich.class);
            assertThat(enrich.mode(), equalTo(Enrich.Mode.REMOTE));
            assertThat(enrich.concreteIndices(), equalTo(Map.of("cluster_1", ".enrich-departments-2")));
            var eval = as(enrich.child(), Eval.class);
            as(eval.child(), EsRelation.class);
        }
        {
            // Do not assert serialization:
            // This has local LIMIT which does not serialize to a local LIMIT.
            var plan = physicalPlanNoSerializationCheck("""
                FROM test
                | EVAL employee_id = to_str(emp_no)
                | ENRICH _remote:departments
                | SORT department
                | LIMIT 10""");
            var topN = as(plan, TopNExec.class);
            var exchange = as(topN.child(), ExchangeExec.class);
            var fragment = as(exchange.child(), FragmentExec.class);
            var partialTopN = as(fragment.fragment(), TopN.class);
            var enrich = as(partialTopN.child(), Enrich.class);
            assertThat(enrich.mode(), equalTo(Enrich.Mode.REMOTE));
            assertThat(enrich.concreteIndices(), equalTo(Map.of("cluster_1", ".enrich-departments-2")));
            var eval = as(enrich.child(), Eval.class);
            as(eval.child(), EsRelation.class);
        }
    }

    public void testEnrichAfterTopN() {
        {
            // Do not assert serialization:
            // This has local LIMIT which does not serialize to a local LIMIT.
            var plan = physicalPlanNoSerializationCheck("""
                FROM test
                | SORT emp_no
                | LIMIT 10
                | EVAL employee_id = to_str(emp_no)
                | ENRICH _any:departments
                """);
            var enrich = as(plan, EnrichExec.class);
            assertThat(enrich.mode(), equalTo(Enrich.Mode.ANY));
            assertThat(enrich.concreteIndices(), equalTo(Map.of("", ".enrich-departments-1", "cluster_1", ".enrich-departments-2")));
            var eval = as(enrich.child(), EvalExec.class);
            var topN = as(eval.child(), TopNExec.class);
            var exchange = as(topN.child(), ExchangeExec.class);
            var fragment = as(exchange.child(), FragmentExec.class);
            var partialTopN = as(fragment.fragment(), TopN.class);
            as(partialTopN.child(), EsRelation.class);
        }
        {
            var plan = physicalPlan("""
                FROM test
                | SORT emp_no
                | LIMIT 10
                | EVAL employee_id = to_str(emp_no)
                | ENRICH _coordinator:departments
                """);
            var enrich = as(plan, EnrichExec.class);
            assertThat(enrich.mode(), equalTo(Enrich.Mode.COORDINATOR));
            assertThat(enrich.concreteIndices(), equalTo(Map.of("", ".enrich-departments-3")));
            var eval = as(enrich.child(), EvalExec.class);
            var topN = as(eval.child(), TopNExec.class);
            var exchange = as(topN.child(), ExchangeExec.class);
            var fragment = as(exchange.child(), FragmentExec.class);
            var partialTopN = as(fragment.fragment(), TopN.class);
            as(partialTopN.child(), EsRelation.class);
        }
        {
            // Do not assert serialization:
            // This has local LIMIT which does not serialize to a local LIMIT.
            var plan = physicalPlanNoSerializationCheck("""
                FROM test
                | SORT emp_no
                | LIMIT 10
                | EVAL employee_id = to_str(emp_no)
                | ENRICH _remote:departments
                """);
            var topN = as(plan, TopNExec.class);
            var exchange = as(topN.child(), ExchangeExec.class);
            var fragment = as(exchange.child(), FragmentExec.class);
            var dupTopN = as(fragment.fragment(), TopN.class);
            assertThat(Foldables.limitValue(dupTopN.limit(), dupTopN.sourceText()), equalTo(10));
            var enrich = as(dupTopN.child(), Enrich.class);
            assertThat(enrich.mode(), equalTo(Enrich.Mode.REMOTE));
            assertThat(enrich.concreteIndices(), equalTo(Map.of("cluster_1", ".enrich-departments-2")));
            var evalFragment = as(enrich.child(), Eval.class);
            var partialTopN = as(evalFragment.child(), TopN.class);
            assertThat(Foldables.limitValue(partialTopN.limit(), partialTopN.sourceText()), equalTo(10));
            assertTrue(partialTopN.local());
            as(partialTopN.child(), EsRelation.class);
        }
    }

    public void testManyEnrich() {
        {
            var plan = physicalPlan("""
                FROM test
                | EVAL employee_id = to_str(emp_no)
                | ENRICH _any:departments
                | SORT emp_no
                | LIMIT 100
                | ENRICH _any:supervisors
                | STATS teams=count(*) BY supervisor
                """);
            var limit = as(plan, LimitExec.class);
            var agg = as(limit.child(), AggregateExec.class);
            var enrich1 = as(agg.child(), EnrichExec.class);
            assertThat(enrich1.policyName(), equalTo("supervisors"));
            assertThat(enrich1.mode(), equalTo(Enrich.Mode.ANY));
            var finalTopN = as(enrich1.child(), TopNExec.class);
            var exchange = as(finalTopN.child(), ExchangeExec.class);
            var fragment = as(exchange.child(), FragmentExec.class);
            var partialTopN = as(fragment.fragment(), TopN.class);
            var enrich2 = as(partialTopN.child(), Enrich.class);
            assertThat(BytesRefs.toString(enrich2.policyName().fold(FoldContext.small())), equalTo("departments"));
            assertThat(enrich2.mode(), equalTo(Enrich.Mode.ANY));
            var eval = as(enrich2.child(), Eval.class);
            as(eval.child(), EsRelation.class);
        }
        {
            var plan = physicalPlan("""
                from test
                | eval employee_id = to_str(emp_no)
                | ENRICH _any:departments
                | SORT emp_no
                | LIMIT 100
                | ENRICH _coordinator:supervisors
                | STATS teams=count(*) BY supervisor
                """);
            var limit = as(plan, LimitExec.class);
            var agg = as(limit.child(), AggregateExec.class);
            var enrich1 = as(agg.child(), EnrichExec.class);
            assertThat(enrich1.policyName(), equalTo("supervisors"));
            assertThat(enrich1.mode(), equalTo(Enrich.Mode.COORDINATOR));
            var finalTopN = as(enrich1.child(), TopNExec.class);
            var exchange = as(finalTopN.child(), ExchangeExec.class);
            var fragment = as(exchange.child(), FragmentExec.class);
            var partialTopN = as(fragment.fragment(), TopN.class);
            var enrich2 = as(partialTopN.child(), Enrich.class);
            assertThat(BytesRefs.toString(enrich2.policyName().fold(FoldContext.small())), equalTo("departments"));
            assertThat(enrich2.mode(), equalTo(Enrich.Mode.ANY));
            var eval = as(enrich2.child(), Eval.class);
            as(eval.child(), EsRelation.class);
        }
        {
            var plan = physicalPlan("""
                from test
                | eval employee_id = to_str(emp_no)
                | ENRICH _coordinator:departments
                | SORT emp_no
                | LIMIT 100
                | ENRICH _any:supervisors
                | STATS teams=count(*) BY supervisor
                """);
            var limit = as(plan, LimitExec.class);
            var agg = as(limit.child(), AggregateExec.class);
            var enrich1 = as(agg.child(), EnrichExec.class);
            assertThat(enrich1.policyName(), equalTo("supervisors"));
            assertThat(enrich1.mode(), equalTo(Enrich.Mode.ANY));
            var topN = as(enrich1.child(), TopNExec.class);
            var enrich2 = as(topN.child(), EnrichExec.class);
            assertThat(enrich2.policyName(), equalTo("departments"));
            assertThat(enrich2.mode(), equalTo(Enrich.Mode.COORDINATOR));
            var exchange = as(enrich2.child(), ExchangeExec.class);
            var fragment = as(exchange.child(), FragmentExec.class);
            var eval = as(fragment.fragment(), Eval.class);
            as(eval.child(), EsRelation.class);
        }
        {
            var plan = physicalPlan("""
                from test
                | eval employee_id = to_str(emp_no)
                | ENRICH _coordinator:departments
                | SORT emp_no
                | LIMIT 100
                | ENRICH _any:supervisors
                | STATS teams=count(*) BY supervisor
                """);
            var limit = as(plan, LimitExec.class);
            var agg = as(limit.child(), AggregateExec.class);
            var enrich1 = as(agg.child(), EnrichExec.class);
            assertThat(enrich1.policyName(), equalTo("supervisors"));
            assertThat(enrich1.mode(), equalTo(Enrich.Mode.ANY));
            var topN = as(enrich1.child(), TopNExec.class);
            var enrich2 = as(topN.child(), EnrichExec.class);
            assertThat(enrich2.policyName(), equalTo("departments"));
            assertThat(enrich2.mode(), equalTo(Enrich.Mode.COORDINATOR));
            var exchange = as(enrich2.child(), ExchangeExec.class);
            var fragment = as(exchange.child(), FragmentExec.class);
            var eval = as(fragment.fragment(), Eval.class);
            as(eval.child(), EsRelation.class);
        }
    }

    public void testRejectRemoteEnrichAfterCoordinatorEnrich() {
        var error = expectThrows(VerificationException.class, () -> physicalPlan("""
            from test
            | eval employee_id = to_str(emp_no)
            | ENRICH _coordinator:departments
            | ENRICH _remote:supervisors
            """));
        assertThat(
            error.getMessage(),
            containsString("ENRICH with remote policy can't be executed after [ENRICH _coordinator:departments]@3:3")
        );
    }

    public void testMaxExpressionDepth_cast() {
        StringBuilder queryBuilder = new StringBuilder(randomBoolean() ? "row a = 1" : "row a = 1 | eval b = a");
        queryBuilder.append("::long::int".repeat(MAX_EXPRESSION_DEPTH / 2 - 1));
        var query = queryBuilder.toString();

        physicalPlan(query);

        var e = expectThrows(ParsingException.class, () -> physicalPlan(query + "::long"));
        assertThat(
            e.getMessage(),
            containsString("ES|QL statement exceeded the maximum expression depth allowed (" + MAX_EXPRESSION_DEPTH + ")")
        );
    }

    public void testMaxExpressionDepth_math() {
        StringBuilder queryBuilder = new StringBuilder(randomBoolean() ? "row a = 1" : "row a = 1 | eval b = a");
        String expression = " " + randomFrom("+", "-", "*", "/") + " 1";
        queryBuilder.append(expression.repeat(MAX_EXPRESSION_DEPTH - 2));
        var query = queryBuilder.toString();

        physicalPlan(query);

        var e = expectThrows(ParsingException.class, () -> physicalPlan(query + expression));
        assertThat(
            e.getMessage(),
            containsString("ES|QL statement exceeded the maximum expression depth allowed (" + MAX_EXPRESSION_DEPTH + ")")
        );
    }

    public void testMaxExpressionDepth_boolean() {
        StringBuilder queryBuilder = new StringBuilder(randomBoolean() ? "row a = true " : "row a = true | eval b = a");
        String expression = " " + randomFrom("and", "or") + " true";
        queryBuilder.append(expression.repeat(MAX_EXPRESSION_DEPTH - 2));
        var query = queryBuilder.toString();

        physicalPlan(query);

        var e = expectThrows(ParsingException.class, () -> physicalPlan(query + expression));
        assertThat(
            e.getMessage(),
            containsString("ES|QL statement exceeded the maximum expression depth allowed (" + MAX_EXPRESSION_DEPTH + ")")
        );
    }

    public void testMaxExpressionDepth_parentheses() {
        String query = "row a = true | eval b = ";
        StringBuilder expression = new StringBuilder("(".repeat(MAX_EXPRESSION_DEPTH / 2 - 1));
        expression.append("a");
        expression.append(")".repeat(MAX_EXPRESSION_DEPTH / 2 - 1));

        physicalPlan(query + expression);

        var e = expectThrows(ParsingException.class, () -> physicalPlan(query + "(" + expression + ")"));
        assertThat(
            e.getMessage(),
            containsString("ES|QL statement exceeded the maximum expression depth allowed (" + MAX_EXPRESSION_DEPTH + ")")
        );
    }

    public void testMaxExpressionDepth_mixed() {
        String prefix = "abs(";
        String suffix = " + 12)";

        String from = "row a = 1 | eval b = ";

        StringBuilder queryBuilder = new StringBuilder();
        queryBuilder.append(prefix.repeat(MAX_EXPRESSION_DEPTH / 2 - 1));
        queryBuilder.append("a");
        queryBuilder.append(suffix.repeat(MAX_EXPRESSION_DEPTH / 2 - 1));
        var expression = queryBuilder.toString();

        physicalPlan(from + expression);

        var e = expectThrows(ParsingException.class, () -> physicalPlan(from + prefix + expression + suffix));
        assertThat(
            e.getMessage(),
            containsString("ES|QL statement exceeded the maximum expression depth allowed (" + MAX_EXPRESSION_DEPTH + ")")
        );
    }

    public void testMaxExpressionDepth_nestedAbs() {
        int depth = 20000;
        String query = "ROW a = " + "abs(".repeat(depth) + "1" + ")".repeat(depth);
        var e = expectThrows(ParsingException.class, () -> physicalPlan(query));
        assertThat(
            e.getMessage(),
            containsString("ES|QL statement exceeded the maximum expression depth allowed (" + MAX_EXPRESSION_DEPTH + ")")
        );
    }

    public void testMaxExpressionDepth_nestedAbs_maxAllowed() {
        // Last depth that succeeds: each abs() adds 1 to the expression depth counter, plus a base
        // overhead of 2 from the ROW field context (visitField -> expression() then
        // visitOperatorExpressionDefault -> expression()). So for N calls: depth = N + 2.
        // At N=MAX_EXPRESSION_DEPTH-2: depth = MAX_EXPRESSION_DEPTH, check is >, so false -> passes.
        int depth = MAX_EXPRESSION_DEPTH - 2;
        String query = "ROW a = " + "abs(".repeat(depth) + "1" + ")".repeat(depth);
        physicalPlan(query); // must not throw
    }

    public void testMaxExpressionDepth_nestedAbs_minOverflow() {
        // First depth at which the visitor rejects: at N=MAX_EXPRESSION_DEPTH-1, depth = MAX_EXPRESSION_DEPTH+1.
        int depth = MAX_EXPRESSION_DEPTH - 1;
        String query = "ROW a = " + "abs(".repeat(depth) + "1" + ")".repeat(depth);
        var e = expectThrows(ParsingException.class, () -> physicalPlan(query));
        assertThat(
            e.getMessage(),
            containsString("ES|QL statement exceeded the maximum expression depth allowed (" + MAX_EXPRESSION_DEPTH + ")")
        );
    }

    public void testMaxQueryDepth() {
        StringBuilder from = new StringBuilder("row a = 1 ");
        for (int i = 0; i < MAX_QUERY_DEPTH; i++) {
            from.append(randomBoolean() ? "| where a > 0 " : " | eval b" + i + " = a + " + i);
        }
        physicalPlan(from.toString());
        var e = expectThrows(ParsingException.class, () -> physicalPlan(from + (randomBoolean() ? "| sort a" : " | eval c = 10")));
        assertThat(e.getMessage(), containsString("ES|QL statement exceeded the maximum query depth allowed (" + MAX_QUERY_DEPTH + ")"));
    }

    public void testMaxQueryDepthPlusExpressionDepth() {
        StringBuilder mainQuery = new StringBuilder("row a = 1 ");
        for (int i = 0; i < MAX_QUERY_DEPTH; i++) {
            mainQuery.append(" | eval b" + i + " = a + " + i);
        }

        physicalPlan(mainQuery.toString());

        var cast = "::long::int".repeat(MAX_EXPRESSION_DEPTH / 2 - 2) + "::long";

        physicalPlan(mainQuery + cast);

        var e = expectThrows(ParsingException.class, () -> physicalPlan(mainQuery + cast + "::int"));
        assertThat(
            e.getMessage(),
            containsString("ES|QL statement exceeded the maximum expression depth allowed (" + MAX_EXPRESSION_DEPTH + ")")
        );

        e = expectThrows(ParsingException.class, () -> physicalPlan(mainQuery + cast + " | eval x = 10"));
        assertThat(e.getMessage(), containsString("ES|QL statement exceeded the maximum query depth allowed (" + MAX_QUERY_DEPTH + ")"));
    }

    @AwaitsFix(bugUrl = "lookup functionality is not yet implemented")
    public void testLookupSimple() {
        String query = """
            FROM test
            | RENAME languages AS int
            | LOOKUP_🐔 int_number_names ON int""";
        if (Build.current().isSnapshot() == false) {
            analyzer().addEmployees("test")
                .error(query, ParsingException.class, containsString("line 3:3: mismatched input 'LOOKUP' expecting {"));
            return;
        }
        PhysicalPlan plan = physicalPlanNoSerializationCheck(query); // HashJoinExec is not serialized
        var join = as(plan, HashJoinExec.class);
        assertMap(join.leftFields().stream().map(Object::toString).toList(), matchesList().item(startsWith("int{r}")));
        assertMap(
            join.output().stream().map(Object::toString).toList(),
            matchesList().item(startsWith("_meta_field{f}"))
                .item(startsWith("emp_no{f}"))
                .item(startsWith("first_name{f}"))
                .item(startsWith("gender{f}"))
                .item(startsWith("job{f}"))
                .item(startsWith("job.raw{f}"))
                .item(startsWith("int{r}"))
                .item(startsWith("last_name{f}"))
                .item(startsWith("long_noidx{f}"))
                .item(startsWith("salary{f}"))
                .item(startsWith("name{f}"))
        );
    }

    /**
     * Expected
     * {@code
     * ProjectExec[[emp_no{f}#17, int{r}#5 AS languages, name{f}#28 AS lang_name]]
     * \_HashJoinExec[
     *      LocalSourceExec[[int{f}#27, name{f}#28],[...]],
     *      [int{r}#5],
     *      [name{r}#28, _meta_field{f}#23, emp_no{f}#17, ...]]
     *   \_ProjectExec[[_meta_field{f}#23, emp_no{f}#17, ...]]
     *     \_TopNExec[[Order[emp_no{f}#17,ASC,LAST]],4[INTEGER],370]
     *       \_ExchangeExec[[],false]
     *         \_ProjectExec[[emp_no{f}#17, ..., languages{f}#20]]
     *           \_FieldExtractExec[emp_no{f}#17, _meta_field{f}#23, first_name{f}#18, ..]<[]>
     *             \_EsQueryExec[...]
     * }
     */
    @AwaitsFix(bugUrl = "lookup functionality is not yet implemented")
    public void testLookupThenProject() {
        String query = """
            FROM employees
            | SORT emp_no
            | LIMIT 4
            | RENAME languages AS int
            | LOOKUP_🐔 int_number_names ON int
            | RENAME int AS languages, name AS lang_name
            | KEEP emp_no, languages, lang_name""";
        if (Build.current().isSnapshot() == false) {
            analyzer().addEmployees("employees")
                .error(query, ParsingException.class, containsString("line 5:3: mismatched input 'LOOKUP_🐔' expecting {"));
            return;
        }
        PhysicalPlan plan = optimizedPlan(physicalPlanNoSerializationCheck(query)); // HashJoinExec is not serialized

        var outerProject = as(plan, ProjectExec.class);
        assertThat(outerProject.projections().toString(), containsString("AS lang_name"));
        var join = as(outerProject.child(), HashJoinExec.class);
        assertMap(join.leftFields().stream().map(Object::toString).toList(), matchesList().item(startsWith("int{r}")));
        assertMap(
            join.output().stream().map(Object::toString).toList(),
            matchesList().item(startsWith("_meta_field{f}"))
                .item(startsWith("emp_no{f}"))
                .item(startsWith("first_name{f}"))
                .item(startsWith("gender{f}"))
                .item(startsWith("job{f}"))
                .item(startsWith("job.raw{f}"))
                .item(startsWith("int{r}"))
                .item(startsWith("last_name{f}"))
                .item(startsWith("long_noidx{f}"))
                .item(startsWith("salary{f}"))
                .item(startsWith("name{f}"))
        );

        var middleProject = as(join.left(), ProjectExec.class);
        assertThat(middleProject.projections().stream().map(Objects::toString).toList(), not(hasItem(startsWith("name{f}"))));
        /*
         * At the moment we don't push projections past the HashJoin so we still include first_name here
         */
        assertThat(middleProject.projections().stream().map(Objects::toString).toList(), hasItem(startsWith("first_name{f}")));

        var outerTopn = as(middleProject.child(), TopNExec.class);
        var exchange = as(outerTopn.child(), ExchangeExec.class);
        var innerProject = as(exchange.child(), ProjectExec.class);
        assertThat(innerProject.projections().stream().map(Objects::toString).toList(), not(hasItem(startsWith("name{f}"))));
    }

    /**
     * Expects optimized data node plan of
     * {@snippet lang="text":
     * TopN[[Order[name{r}#25,ASC,LAST], Order[emp_no{f}#14,ASC,LAST]],1000[INTEGER]]
     * \_Join[JoinConfig[type=LEFT OUTER, unionFields=[int{r}#4]]]
     *   |_Project[[..., long_noidx{f}#23, salary{f}#19]]
     *   | \_EsRelation[test][_meta_field{f}#20, emp_no{f}#14, first_name{f}#15, ..]
     *   \_LocalRelation[[int{f}#24, name{f}#25],[...]]
     * }
     */
    @AwaitsFix(bugUrl = "lookup functionality is not yet implemented")
    public void testLookupThenTopN() {
        String query = """
            FROM employees
            | RENAME languages AS int
            | LOOKUP_🐔 int_number_names ON int
            | RENAME name AS languages
            | KEEP languages, emp_no
            | SORT languages ASC, emp_no ASC""";
        if (Build.current().isSnapshot() == false) {
            analyzer().addEmployees("employees")
                .error(query, ParsingException.class, containsString("line 3:3: mismatched input 'LOOKUP_🐔' expecting {"));
            return;
        }

        var plan = physicalPlan(query);

        ProjectExec outerProject = as(plan, ProjectExec.class);
        TopNExec outerTopN = as(outerProject.child(), TopNExec.class);
        ExchangeExec exchange = as(outerTopN.child(), ExchangeExec.class);
        FragmentExec frag = as(exchange.child(), FragmentExec.class);

        LogicalPlan opt = logicalOptimizer().optimize(frag.fragment());
        TopN innerTopN = as(opt, TopN.class);
        assertMap(
            innerTopN.order().stream().map(o -> o.child().toString()).toList(),
            matchesList().item(startsWith("name{f}")).item(startsWith("emp_no{f}"))
        );
        Join join = as(innerTopN.child(), Join.class);
        assertThat(join.config().type(), equalTo(JoinTypes.LEFT));
        assertMap(join.config().leftFields().stream().map(Objects::toString).toList(), matchesList().item(startsWith("int{r}")));

        Project innerProject = as(join.left(), Project.class);
        assertThat(innerProject.projections(), hasSize(10));
        assertMap(
            innerProject.projections().stream().map(Object::toString).toList(),
            matchesList().item(startsWith("_meta_field{f}"))
                .item(startsWith("emp_no{f}"))
                .item(startsWith("first_name{f}"))
                .item(startsWith("gender{f}"))
                .item(startsWith("job{f}"))
                .item(startsWith("job.raw{f}"))
                .item(matchesRegex("languages\\{f}#\\d+ AS int#\\d+"))
                .item(startsWith("last_name{f}"))
                .item(startsWith("long_noidx{f}"))
                .item(startsWith("salary{f}"))
        );

        LocalRelation lookup = as(join.right(), LocalRelation.class);
        assertMap(
            lookup.output().stream().map(Object::toString).toList(),
            matchesList().item(startsWith("int{f}")).item(startsWith("name{f}"))
        );
    }

    public void testLookupJoinFieldLoading() throws Exception {
        TestDataSource data = dataSetWithLookupIndices(Map.of("lookup_index", List.of("first_name", "foo", "bar", "baz")));

        String query = """
              FROM test
            | LOOKUP JOIN lookup_index ON first_name
            """;
        assertLookupJoinFieldNames(query, data, List.of(Set.of("foo", "bar", "baz")));

        query = """
              FROM test
            | LOOKUP JOIN lookup_index ON first_name
            | KEEP b*
            """;
        assertLookupJoinFieldNames(query, data, List.of(Set.of("bar", "baz")));

        query = """
              FROM test
            | LOOKUP JOIN lookup_index ON first_name
            | DROP b*
            """;
        assertLookupJoinFieldNames(query, data, List.of(Set.of("foo")));

        query = """
              FROM test
            | LOOKUP JOIN lookup_index ON first_name
            | EVAL bar = 10
            """;
        assertLookupJoinFieldNames(query, data, List.of(Set.of("foo", "baz")));

        query = """
              FROM test
            | LOOKUP JOIN lookup_index ON first_name
            | RENAME bar AS foobar
            | KEEP f*
            """;
        assertLookupJoinFieldNames(query, data, List.of(Set.of("foo", "bar")));

        query = """
              FROM test
            | LOOKUP JOIN lookup_index ON first_name
            | STATS count_distinct(foo) BY bar
            """;
        assertLookupJoinFieldNames(query, data, List.of(Set.of("foo", "bar")), true);

        query = """
              FROM test
            | LOOKUP JOIN lookup_index ON first_name
            | MV_EXPAND foo
            | KEEP foo
            """;
        assertLookupJoinFieldNames(query, data, List.of(Set.of("foo")));

        query = """
              FROM test
            | LOOKUP JOIN lookup_index ON first_name
            | MV_EXPAND foo
            | DROP foo
            """;
        assertLookupJoinFieldNames(query, data, List.of(Set.of("foo", "bar", "baz")));

        query = """
              FROM lookup_index
            | LOOKUP JOIN lookup_index ON first_name
            """;
        assertLookupJoinFieldNames(query, data, List.of(Set.of("foo", "bar", "baz")));

        query = """
              FROM lookup_index
            | LOOKUP JOIN lookup_index ON first_name
            | KEEP foo
            """;
        assertLookupJoinFieldNames(query, data, List.of(Set.of("foo")));
    }

    public void testLookupJoinFieldLoadingTwoLookups() throws Exception {
        TestDataSource data = dataSetWithLookupIndices(
            Map.of(
                "lookup_index1",
                List.of("first_name", "foo", "bar", "baz"),
                "lookup_index2",
                List.of("first_name", "foo", "bar2", "baz2")
            )
        );

        String query = """
              FROM test
            | LOOKUP JOIN lookup_index1 ON first_name
            | LOOKUP JOIN lookup_index2 ON first_name
            """;
        assertLookupJoinFieldNames(query, data, List.of(Set.of("bar", "baz"), Set.of("foo", "bar2", "baz2")));

        query = """
              FROM test
            | LOOKUP JOIN lookup_index1 ON first_name
            | LOOKUP JOIN lookup_index2 ON first_name
            | DROP foo
            """;
        assertLookupJoinFieldNames(query, data, List.of(Set.of("bar", "baz"), Set.of("bar2", "baz2")));

        query = """
              FROM test
            | LOOKUP JOIN lookup_index1 ON first_name
            | LOOKUP JOIN lookup_index2 ON first_name
            | KEEP b*
            """;
        assertLookupJoinFieldNames(query, data, List.of(Set.of("bar", "baz"), Set.of("bar2", "baz2")));

        query = """
              FROM test
            | LOOKUP JOIN lookup_index1 ON first_name
            | LOOKUP JOIN lookup_index2 ON first_name
            | DROP baz*
            """;
        assertLookupJoinFieldNames(query, data, List.of(Set.of("bar"), Set.of("foo", "bar2")));

        query = """
              FROM test
            | LOOKUP JOIN lookup_index1 ON first_name
            | EVAL foo = to_upper(foo)
            | LOOKUP JOIN lookup_index2 ON first_name
            | EVAL foo = to_lower(foo)
            """;
        assertLookupJoinFieldNames(query, data, List.of(Set.of("bar", "baz"), Set.of("foo", "bar2", "baz2")));
    }

    public void testLookupJoinFieldLoadingTwoLookupsProjectInBetween() throws Exception {
        TestDataSource data = dataSetWithLookupIndices(
            Map.of(
                "lookup_index1",
                List.of("first_name", "foo", "bar", "baz"),
                "lookup_index2",
                List.of("first_name", "foo", "bar2", "baz2")
            )
        );

        String query = """
              FROM test
            | LOOKUP JOIN lookup_index1 ON first_name
            | RENAME foo AS foo1
            | LOOKUP JOIN lookup_index2 ON first_name
            | DROP b*
            """;
        assertLookupJoinFieldNames(query, data, List.of(Set.of("foo"), Set.of("foo")));

        query = """
              FROM test
            | LOOKUP JOIN lookup_index1 ON first_name
            | DROP bar
            | LOOKUP JOIN lookup_index2 ON first_name
            | DROP b*
            """;
        assertLookupJoinFieldNames(query, data, List.of(Set.of(), Set.of("foo")));

        query = """
              FROM test
            | LOOKUP JOIN lookup_index1 ON first_name
            | KEEP first_name, b*
            | LOOKUP JOIN lookup_index2 ON first_name
            | DROP bar*
            """;
        assertLookupJoinFieldNames(query, data, List.of(Set.of("baz"), Set.of("foo", "baz2")));
    }

    public void testLookupJoinFieldLoadingDropAllFields() throws Exception {
        TestDataSource data = dataSetWithLookupIndices(Map.of("lookup_index", List.of("first_name", "foo", "bar", "baz")));

        String query = """
              FROM test
            | LOOKUP JOIN lookup_index ON first_name
            | DROP foo, b*
            """;
        assertLookupJoinFieldNames(query, data, List.of(Set.of()));

        query = """
              FROM test
            | LOOKUP JOIN lookup_index ON first_name
            | LOOKUP JOIN lookup_index ON first_name
            """;
        assertLookupJoinFieldNames(query, data, List.of(Set.of(), Set.of("foo", "bar", "baz")));
    }

    /**
     * LimitExec[1000[INTEGER],null]
     * \_AggregateExec[[last_name{r}#8],[COUNT(first_name{r}#5,true[BOOLEAN]) AS count(first_name)#11, last_name{r}#8],SINGLE,[last_name
     * {r}#8, $$count(first_name)$count{r}#25, $$count(first_name)$seen{r}#26],null]
     *   \_AggregateExec[[emp_no{f}#12],[VALUES(first_name{f}#13,true[BOOLEAN]) AS first_name#5, VALUES(last_name{f}#16,true[BOOLEAN]) A
     * S last_name#8],FINAL,[emp_no{f}#12, $$first_name$values{r}#23, $$last_name$values{r}#24],null]
     *     \_ExchangeExec[[emp_no{f}#12, $$first_name$values{r}#23, $$last_name$values{r}#24],true]
     *       \_FragmentExec[filter=null, estimatedRowSize=0, reducer=[], fragment=[
     * Aggregate[[emp_no{f}#12],[VALUES(first_name{f}#13,true[BOOLEAN]) AS first_name#5, VALUES(last_name{f}#16,true[BOOLEAN]) A
     * S last_name#8]]
     * \_EsRelation[test][_meta_field{f}#18, emp_no{f}#12, first_name{f}#13, ..]]]
     */
    public void testSingleModeAggregate() {
        String q = """
            FROM test
            | STATS first_name = VALUES(first_name), last_name = VALUES(last_name) BY emp_no
            | STATS count(first_name) BY last_name""";
        PhysicalPlan plan = physicalPlan(q);
        PhysicalPlan optimized = testData.physicalOptimizer().optimize(plan);
        LimitExec limit = as(optimized, LimitExec.class);
        AggregateExec second = as(limit.child(), AggregateExec.class);
        assertThat(second.getMode(), equalTo(SINGLE));
        AggregateExec first = as(second.child(), AggregateExec.class);
        assertThat(first.getMode(), equalTo(FINAL));
        as(first.child(), ExchangeExec.class);
    }

    public void testVectorFunctionsNotPushedInCoordinator() {
        String query = """
            from test_all
            | sort long
            | limit 10
            | eval s = v_dot_product(dense_vector, [1.0, 2.0, 3.0])
            | keep s
            """;

        PhysicalPlan plan = physicalPlan(query, testAllMapping);
        PhysicalPlan optimized = testData.physicalOptimizer().optimize(plan);

        // ProjectExec[[s{r}#6]]
        var project = as(optimized, ProjectExec.class);
        assertThat(Expressions.names(project.projections()), contains("s"));

        // Eval uses DotProduct for calculating the value, not pushed down as a field extraction
        var eval = as(project.child(), EvalExec.class);
        assertThat(eval.fields(), hasSize(1));
        var alias = eval.fields().get(0);
        assertThat(alias.name(), equalTo("s"));
        assertThat(alias.child(), instanceOf(DotProduct.class));

        var topN = as(eval.child(), TopNExec.class);
        // ExchangeExec has dense_vector instead of pushed down field extraction
        var exchange = asRemoteExchange(topN.child());
        assertThat(Expressions.names(exchange.output()), containsInAnyOrder("dense_vector", "long"));

        var fragment = as(exchange.child(), FragmentExec.class);
        var fragmentPlan = fragment.fragment();
        var fragmentProject = as(fragmentPlan, Project.class);
        assertThat(Expressions.names(fragmentProject.projections()), containsInAnyOrder("dense_vector", "long"));
    }

    /** A vector function after a cut runs in the fragment of the data nodes, so the coordinator receives its result. */
    public void testVectorFunctionsAfterACutRunOnTheDataNodes() {
        String query = """
            from test_all
            | sort long
            | limit 10
            | eval s = v_dot_product(dense_vector, [1.0, 2.0, 3.0])
            | keep s
            """;

        // the local TopN of the fragment is not serialized
        QueryPragmas pragmas = new QueryPragmas(Settings.builder().put(QueryPragmas.EVALUATE_ON_DATA_NODES.getKey(), true).build());
        var logicalOptimizer = new LogicalPlanOptimizer(
            logicalOptimizerContext(configuration(pragmas), FoldContext.small(), testAllMapping.minimumVersion())
        );
        var logical = logicalOptimizer.optimize(testAllMapping.analyzer().analyze(TEST_PARSER.parseQuery(query)));
        PhysicalPlan plan = mapper.map(new Versioned<>(logical, testAllMapping.minimumVersion()));
        PhysicalPlan optimized = testData.physicalOptimizer().optimize(plan);

        var project = as(optimized, ProjectExec.class);
        assertThat(Expressions.names(project.projections()), contains("s"));

        var topN = as(project.child(), TopNExec.class);
        // the exchange carries the score and the sort key, not the vector
        var exchange = asRemoteExchange(topN.child());
        assertThat(Expressions.names(exchange.output()), containsInAnyOrder("s", "long"));

        var fragment = as(exchange.child(), FragmentExec.class);
        var fragmentProject = as(fragment.fragment(), Project.class);
        var fragmentTopN = as(fragmentProject.child(), TopN.class);
        var fragmentEval = as(fragmentTopN.child(), Eval.class);
        assertThat(fragmentEval.fields(), hasSize(1));
        assertThat(fragmentEval.fields().get(0).name(), equalTo("s"));
        assertThat(fragmentEval.fields().get(0).child(), instanceOf(DotProduct.class));
        var localTopN = as(fragmentEval.child(), TopN.class);
        assertTrue(localTopN.local());
    }

    private void assertLookupJoinFieldNames(String query, TestDataSource data, List<Set<String>> expectedFieldNames) {
        assertLookupJoinFieldNames(query, data, expectedFieldNames, false);
    }

    private void assertLookupJoinFieldNames(
        String query,
        TestDataSource data,
        List<Set<String>> expectedFieldNames,
        boolean useDataNodePlan
    ) {
        // Do not assert serialization:
        // This will have a LookupJoinExec, which is not serializable because it doesn't leave the coordinator.
        var plan = physicalOptimizer().optimize(physicalPlan(query, data, false));

        var physicalOperations = physicalOperationsFromPhysicalPlan(plan, useDataNodePlan);

        List<Set<String>> fields = findFieldNamesInLookupJoinDescription(physicalOperations);

        assertEquals(expectedFieldNames.size(), fields.size());
        for (int i = 0; i < expectedFieldNames.size(); i++) {
            assertThat(fields.get(i), equalTo(expectedFieldNames.get(i)));
        }
    }

    private TestDataSource dataSetWithLookupIndices(Map<String, Collection<String>> indexNameToFieldNames) {
        Map<String, IndexResolution> lookupIndices = new HashMap<>();

        for (Map.Entry<String, Collection<String>> entry : indexNameToFieldNames.entrySet()) {
            String lookupIndexName = entry.getKey();
            Map<String, EsField> lookup_fields = fields(entry.getValue());

            EsIndex lookupIndex = EsIndexGenerator.esIndex(lookupIndexName, lookup_fields, Map.of(lookupIndexName, IndexMode.LOOKUP));
            lookupIndices.put(lookupIndexName, IndexResolution.valid(lookupIndex));
        }

        return makeTestDataSource("test", "mapping-basic.json", lookupIndices, TEST_SEARCH_STATS);
    }

    private Map<String, EsField> fields(Collection<String> fieldNames) {
        Map<String, EsField> fields = new HashMap<>();

        for (String fieldName : fieldNames) {
            fields.put(fieldName, new EsField(fieldName, DataType.KEYWORD, Map.of(), false, EsField.TimeSeriesFieldType.NONE));
        }

        return fields;
    }

    private LocalExecutionPlanner.LocalExecutionPlan physicalOperationsFromPhysicalPlan(PhysicalPlan plan, boolean useDataNodePlan) {
        // The TopN needs an estimated row size for the planner to work
        var plans = PlannerUtils.breakPlanBetweenCoordinatorAndDataNode(EstimatesRowSize.estimateRowSize(0, plan), config);
        plan = useDataNodePlan ? plans.v2() : plans.v1();
        var flags = new EsqlFlags(true);
        plan = PlannerUtils.localPlan(PlannerSettings.DEFAULTS, flags, config, FoldContext.small(), plan, TEST_SEARCH_STATS, null);
        ExchangeSinkHandler exchangeSinkHandler = new ExchangeSinkHandler(10, () -> 10);
        LocalExecutionPlanner planner = new LocalExecutionPlanner(
            "test",
            "",
            null,
            BigArrays.NON_RECYCLING_INSTANCE,
            TestBlockFactory.getNonBreakingInstance(),
            Settings.EMPTY,
            config,
            new ExchangeSourceHandler(10, null)::createExchangeSource,
            () -> exchangeSinkHandler.createExchangeSink(() -> {}),
            null,
            null,
            null,
            null,
            null,
            null,
            ProjectMetadata.builder(randomProjectIdOrDefault()).build(),
            new EsPhysicalOperationProviders(
                FoldContext.small(),
                TEST_CFG,
                EmptyIndexedByShardId.instance(),
                null,
                PlannerSettings.DEFAULTS,
                () -> 0L,
                QueryWarnings.EMIT
            ),
            null,  // OperatorFactoryRegistry - not needed for these tests
            FetchOperatorProvider.UNSUPPORTED,
            null,  // parallelWorkerExecutor - not needed for these tests
            0,     // esqlWorkerPoolSize - not needed for these tests
            MatcherWatchdog.noop(),
            TransportVersion.current(),
            null,  // client - not needed for these tests
            LocalExecutionPlanner.ExternalComputeContext.NONE,
            null,  // escfBulkService - not needed for these tests
            () -> false,
            null   // executionInfo - not needed for these tests
        );

        return planner.plan("test", FoldContext.small(), plannerSettings, plan, EmptyIndexedByShardId.instance(), randomBoolean());
    }

    private List<Set<String>> findFieldNamesInLookupJoinDescription(LocalExecutionPlanner.LocalExecutionPlan physicalOperations) {

        String[] descriptionLines = physicalOperations.describe().split("\\r?\\n|\\r");

        // Capture the inside of "...load_fields=[field{f}#19, other_field{f}#20]".
        String insidePattern = "[^\\]]*";
        Pattern expected = Pattern.compile("\\\\_LookupOperator.*load_fields=\\[(" + insidePattern + ")].*");

        List<Set<String>> results = new ArrayList<>();
        for (String line : descriptionLines) {
            var matcher = expected.matcher(line);
            if (matcher.find()) {
                String allFields = matcher.group(1);
                if (allFields.isEmpty()) {
                    results.add(Set.of());
                } else {
                    Set<String> loadedFields = Arrays.stream(allFields.split(","))
                        .map(name -> name.trim().split("\\{f}#")[0])
                        .collect(Collectors.toSet());
                    results.add(loadedFields);
                }
            }
        }

        return results;
    }

    public void testScore() {
        var plan = physicalPlan("""
            from test metadata _score
            | where match(first_name, "john")
            | keep _score
            """);

        ProjectExec outerProject = as(plan, ProjectExec.class);
        LimitExec limitExec = as(outerProject.child(), LimitExec.class);
        ExchangeExec exchange = as(limitExec.child(), ExchangeExec.class);
        FragmentExec frag = as(exchange.child(), FragmentExec.class);

        LogicalPlan opt = logicalOptimizer().optimize(frag.fragment());
        Limit limit = as(opt, Limit.class);
        Filter filter = as(limit.child(), Filter.class);

        Match match = as(filter.condition(), Match.class);
        assertTrue(match.field() instanceof FieldAttribute);
        assertEquals("first_name", ((FieldAttribute) match.field()).field().getName());

        EsRelation esRelation = as(filter.child(), EsRelation.class);
        assertTrue(esRelation.optimized());
        assertTrue(esRelation.resolved());
        assertTrue(hasScoreAttribute(esRelation.output()));
    }

    public void testScoreTopN() {
        var plan = physicalPlan("""
            from test metadata _score
            | where match(first_name, "john")
            | keep _score
            | sort _score desc
            """);

        ProjectExec projectExec = as(plan, ProjectExec.class);
        TopNExec topNExec = as(projectExec.child(), TopNExec.class);
        ExchangeExec exchange = as(topNExec.child(), ExchangeExec.class);
        FragmentExec frag = as(exchange.child(), FragmentExec.class);

        LogicalPlan opt = logicalOptimizer().optimize(frag.fragment());
        TopN topN = as(opt, TopN.class);
        List<Order> order = topN.order();
        Order scoreOrer = order.getFirst();
        assertEquals(Order.OrderDirection.DESC, scoreOrer.direction());
        Expression child = scoreOrer.child();
        assertTrue(MetadataAttribute.isScoreAttribute(child));
        Filter filter = as(topN.child(), Filter.class);

        Match match = as(filter.condition(), Match.class);
        assertTrue(match.field() instanceof FieldAttribute);
        assertEquals("first_name", ((FieldAttribute) match.field()).field().getName());

        EsRelation esRelation = as(filter.child(), EsRelation.class);
        assertTrue(esRelation.optimized());
        assertTrue(esRelation.resolved());
        assertTrue(hasScoreAttribute(esRelation.output()));
    }

    public void testReductionPlanForTopN() {
        int limit = between(1, 100);
        var plan = physicalPlan(String.format(Locale.ROOT, """
            FROM test
            | sort emp_no
            | LIMIT %d
            """, limit));
        Tuple<PhysicalPlan, PhysicalPlan> plans = PlannerUtils.breakPlanBetweenCoordinatorAndDataNode(plan, config);
        var reductionPlan = ((PlannerUtils.TopNReduction) PlannerUtils.reductionPlan(plans.v2())).plan();
        var topN = as(reductionPlan, TopNExec.class);
        assertThat(topN.limit(), equalTo(new Literal(Source.EMPTY, limit, DataType.INTEGER)));
    }

    /**
     * A query that returns unlimited results has no implicit Limit, so a plan without a pipeline breaker maps to a bare
     * {@link FragmentExec}, which has nothing to run on a data node. {@link Mapper#ensureExchangeForSubPlan} gives it the
     * exchange that splits it into a coordinator plan and a data node plan.
     */
    public void testUnlimitedResultsPlanWithoutPipelineBreakerSplitsIntoCoordinatorAndDataNodePlans() {
        var data = testDataWithConfig(config.withUnlimitedResults(true));
        var plan = physicalPlan("FROM test | WHERE emp_no > 10 | KEEP emp_no", data);
        as(plan, FragmentExec.class);
        assertNull(PlannerUtils.breakPlanBetweenCoordinatorAndDataNode(plan, config).v2());

        var withExchange = Mapper.ensureExchangeForSubPlan(plan);
        as(withExchange, ExchangeExec.class);
        ExchangeSinkExec sink = as(PlannerUtils.breakPlanBetweenCoordinatorAndDataNode(withExchange, config).v2(), ExchangeSinkExec.class);
        as(sink.child(), FragmentExec.class);
    }

    /**
     * A relation that already outputs a {@code _doc}, because the coordinator loads columns by document later, keeps it
     * through node-level late materialization. A second {@code _doc} would fail the data node's planning.
     */
    public void testLateMaterializationReusesTheDocOfTheRelation() {
        // the global optimization ends the fragment in the projection late materialization starts from
        var plan = testData.physicalOptimizer().optimize(physicalPlan("""
            FROM test
            | SORT emp_no
            | LIMIT 10
            | KEEP first_name
            """));
        ExchangeSinkExec sink = as(PlannerUtils.breakPlanBetweenCoordinatorAndDataNode(plan, config).v2(), ExchangeSinkExec.class);
        FragmentExec fragment = as(sink.child(), FragmentExec.class);
        Project project = as(fragment.fragment(), Project.class);
        FieldAttribute doc = new FieldAttribute(Source.EMPTY, null, null, EsQueryExec.DOC_ID_FIELD.getName(), EsQueryExec.DOC_ID_FIELD);
        List<NamedExpression> projections = new ArrayList<>();
        projections.add(doc);
        projections.addAll(project.projections());
        LogicalPlan withDoc = project.withProjections(projections)
            .transformUp(EsRelation.class, r -> r.withAttributes(CollectionUtils.prependToCopy(doc, r.output())));
        FragmentExec fragmentWithDoc = fragment.withFragment(withDoc);
        ExchangeSinkExec sinkWithDoc = new ExchangeSinkExec(sink.source(), fragmentWithDoc.output(), false, fragmentWithDoc);

        ReductionPlan reduction = ComputeService.reductionPlan(
            PlannerSettings.DEFAULTS,
            new EsqlFlags(false),
            config,
            config.newFoldContext(),
            sinkWithDoc,
            true,
            true,
            null
        );
        as(reduction.nodeReducePlan().child(), ProjectExec.class);
        FragmentExec dataFragment = as(reduction.dataNodePlan().child(), FragmentExec.class);
        EsRelation relation = EsqlTestUtils.singleValue(dataFragment.fragment().collect(EsRelation.class));
        assertThat(relation.output().stream().filter(EsQueryExec::isDocAttribute).toList(), equalTo(List.of(doc)));
        assertThat(reduction.dataNodePlan().output(), hasItem(doc));
    }

    public void testReductionPlanForTopNByUsesNonSortedOutput() {
        int limit = between(1, 100);
        var plan = physicalPlan(String.format(Locale.ROOT, """
            FROM test
            | sort salary
            | limit %d by languages
            """, limit));
        Tuple<PhysicalPlan, PhysicalPlan> plans = PlannerUtils.breakPlanBetweenCoordinatorAndDataNode(plan, config);
        var reductionPlan = ((PlannerUtils.TopNByReduction) PlannerUtils.reductionPlan(plans.v2())).plan();
        var topNBy = as(reductionPlan, TopNByExec.class);
        assertThat(as(topNBy.limitPerGroup(), Literal.class).value(), equalTo(limit));
        assertThat(topNBy.outputOrdering(), equalTo(GroupedTopNOperator.OutputOrdering.NOT_SORTED));
    }

    public void testReductionPlanForAggs() {
        var plan = physicalPlan("""
            FROM test
            | stats x = sum(salary) BY first_name
            """);
        Tuple<PhysicalPlan, PhysicalPlan> plans = PlannerUtils.breakPlanBetweenCoordinatorAndDataNode(plan, config);
        PhysicalPlan reduction = ((PlannerUtils.ReducedPlan) PlannerUtils.reductionPlan(plans.v2())).plan();
        AggregateExec reductionAggs = as(reduction, AggregateExec.class);
        assertThat(reductionAggs.estimatedRowSize(), equalTo(58)); // double and keyword
    }

    public void testReductionPlanForLimit() {
        var plan = physicalPlan("FROM test | LIMIT 10");
        Tuple<PhysicalPlan, PhysicalPlan> plans = PlannerUtils.breakPlanBetweenCoordinatorAndDataNode(plan, config);
        PhysicalPlan reduction = ((PlannerUtils.LimitReduction) PlannerUtils.reductionPlan(plans.v2())).plan();
        LimitExec limitExec = as(reduction, LimitExec.class);
        assertThat(limitExec.estimatedRowSize(), equalTo(2276));
    }

    public void testEqualsPushdownToDelegate() {
        var optimized = optimizedPlan(physicalPlan("""
            FROM test
            | WHERE job == "v"
            """, testDataLimitedRaw), SEARCH_STATS_SHORT_DELEGATES);
        var limit = as(optimized, LimitExec.class);
        var exchange = as(limit.child(), ExchangeExec.class);
        var project = as(exchange.child(), ProjectExec.class);
        var extract = as(project.child(), FieldExtractExec.class);
        var query = as(extract.child(), EsQueryExec.class);
        assertThat(
            query.query(),
            equalTo(new SingleValueQuery(new EqualsSyntheticSourceDelegate(Source.EMPTY, "job", "v"), "job", true).toQueryBuilder())
        );
    }

    public void testEqualsPushdownToDelegateTooBig() {
        var optimized = optimizedPlan(physicalPlan("""
            FROM test
            | WHERE job == "too_long"
            """, testDataLimitedRaw), SEARCH_STATS_SHORT_DELEGATES);
        var limit = as(optimized, LimitExec.class);
        var exchange = as(limit.child(), ExchangeExec.class);
        var project = as(exchange.child(), ProjectExec.class);
        var extract = as(project.child(), FieldExtractExec.class);
        var limit2 = as(extract.child(), LimitExec.class);
        as(limit2.child(), FilterExec.class);
    }

    public void testNotEqualsPushdownToDelegate() {
        var optimized = optimizedPlan(physicalPlan("""
            FROM test
            | WHERE job != "v"
            """, testDataLimitedRaw), SEARCH_STATS_SHORT_DELEGATES);
        var limit = as(optimized, LimitExec.class);
        var exchange = as(limit.child(), ExchangeExec.class);
        var project = as(exchange.child(), ProjectExec.class);
        var extract = as(project.child(), FieldExtractExec.class);
        var limit2 = as(extract.child(), LimitExec.class);
        var filter = as(limit2.child(), FilterExec.class);
        var extract2 = as(filter.child(), FieldExtractExec.class);
        var query = as(extract2.child(), EsQueryExec.class);
        assertThat(
            query.query(),
            equalTo(
                new SingleValueQuery(
                    new NotQuery(Source.EMPTY, new EqualsSyntheticSourceDelegate(Source.EMPTY, "job", "v")),
                    "job",
                    SingleValueQuery.UseSyntheticSourceDelegate.YES_NEGATED
                ).toQueryBuilder()
            )
        );
    }

    /*
     *    LimitExec[1000[INTEGER]]
     *    \_ExchangeExec[[_meta_field{f}#8, emp_no{f}#2, first_name{f}#3, gender{f}#4, hire_date{f}#9, job{f}#10, job.raw{f}#11, langua
     *              ges{f}#5, last_name{f}#6, long_noidx{f}#12, salary{f}#7],false]
     *      \_ProjectExec[[_meta_field{f}#8, emp_no{f}#2, first_name{f}#3, gender{f}#4, hire_date{f}#9, job{f}#10, job.raw{f}#11, langua
     *              ges{f}#5, last_name{f}#6, long_noidx{f}#12, salary{f}#7]]
     *        \_FieldExtractExec[_meta_field{f}#8, emp_no{f}#2, first_name{f}#3, gen..]&lt;[],[]&gt;
     *          \_EsQueryExec[test], indexMode[standard],
     *                  query[{"bool":{"filter":[{"sampling":{"probability":0.1,"seed":234,"hash":0}}],"boost":1.0}}]
     *                  [_doc{f}#24], limit[1000], sort[] estimatedRowSize[332]
     */
    public void testSamplePushDown() {
        assumeTrue("sample must be enabled", EsqlCapabilities.Cap.SAMPLE_V3.isEnabled());

        var plan = physicalPlan("""
            FROM test
            | SAMPLE +0.1
            """);
        var optimized = optimizedPlan(plan);

        var limit = as(optimized, LimitExec.class);
        var exchange = as(limit.child(), ExchangeExec.class);
        var project = as(exchange.child(), ProjectExec.class);
        var fieldExtract = as(project.child(), FieldExtractExec.class);
        var esQuery = as(fieldExtract.child(), EsQueryExec.class);

        var boolQuery = as(esQuery.query(), BoolQueryBuilder.class);
        var filter = boolQuery.filter();
        var randomSampling = as(filter.get(0), RandomSamplingQueryBuilder.class);
        assertThat(randomSampling.probability(), equalTo(0.1));
        assertThat(randomSampling.hash(), equalTo(0));
    }

    /**
     * Before single-pass time-series aggregation, the data node ends with the partial {@link TimeSeriesAggregate}, grouped by
     * {@code _tsid}, whose results are disjoint between shards, so node-reduce is disabled.
     */
    public void testDisableTimeSeriesAggsReduction() {
        var dataPlan = timeSeriesAggsDataPlan(TransportVersionUtils.getPreviousVersion(TimeSeriesAggregate.TIME_SERIES_SINGLE_PASS));
        var fragment = as(dataPlan.child(), FragmentExec.class);
        var tsAggregate = as(fragment.fragment(), TimeSeriesAggregate.class);
        assertFalse(tsAggregate.singlePass());

        assertThat(PlannerUtils.reductionPlan(dataPlan), equalTo(PlannerUtils.SimplePlanReduction.NO_REDUCTION));
    }

    /**
     * With single-pass time-series aggregation, the data node also runs the outer aggregation, grouped by bucket only, so
     * node-reduce merges its partial results like any other aggregation.
     */
    public void testSinglePassTimeSeriesAggsReduction() {
        var dataPlan = timeSeriesAggsDataPlan(TimeSeriesAggregate.TIME_SERIES_SINGLE_PASS);
        var fragment = as(dataPlan.child(), FragmentExec.class);
        var aggregate = as(fragment.fragment(), Aggregate.class);
        var tsAggregate = as(aggregate.child(), TimeSeriesAggregate.class);
        assertTrue(tsAggregate.singlePass());

        var reduction = as(PlannerUtils.reductionPlan(dataPlan), PlannerUtils.ReducedPlan.class);
        var aggregateExec = as(reduction.plan(), AggregateExec.class);
        assertThat(aggregateExec.getMode(), equalTo(AggregatorMode.INTERMEDIATE));
        assertThat(aggregateExec.groupings(), hasSize(1));
        as(aggregateExec.child(), TimeSeriesAggregateExec.class);
    }

    public void testDecisionRunsOnTheCoordinator() {
        assumeTrue("DECISION command required", EsqlCapabilities.Cap.DECISION_COMMAND.isEnabled());
        Analyzer analyzer = analyzer().configuration(config)
            .addIndex(testData.index())
            .addAnalysisTestsInferenceResolution()
            .minimumTransportVersion(TransportVersion.current())
            .buildAnalyzer();
        var data = new TestDataSource(testData.mapping(), testData.index(), analyzer, testData.stats());

        var plan = physicalPlan("""
            FROM test
            | DECISION p = PREDICATE("Is it urgent?") ON first_name WITH { "inference_id" : "decision-inference-id" }
            | WHERE p > 0.5
            """, data);
        Tuple<PhysicalPlan, PhysicalPlan> plans = PlannerUtils.breakPlanBetweenCoordinatorAndDataNode(plan, config);
        assertTrue(plans.v1().anyMatch(DecisionExec.class::isInstance));
        assertFalse(plans.v2().anyMatch(DecisionExec.class::isInstance));
    }

    private ExchangeSinkExec timeSeriesAggsDataPlan(TransportVersion minimumVersion) {
        var mapping = loadMapping("k8s-mappings.json");
        EsIndex index = EsIndexGenerator.esIndex("k8s", mapping, Map.of("k8s", IndexMode.TIME_SERIES));
        Analyzer analyzer = analyzer().configuration(config).addIndex(index).minimumTransportVersion(minimumVersion).buildAnalyzer();
        var timeSeriesData = new TestDataSource(mapping, index, analyzer, TEST_SEARCH_STATS);

        var plan = physicalPlan("""
            TS k8s
            | STATS max(rate(network.total_bytes_in)) BY TBUCKET(1 hour)
            """, timeSeriesData);
        Tuple<PhysicalPlan, PhysicalPlan> plans = PlannerUtils.breakPlanBetweenCoordinatorAndDataNode(plan, config);
        return as(plans.v2(), ExchangeSinkExec.class);
    }

    public void testDisableMetricsInfoReduction() {
        EsRelation esRelation = new EsRelation(
            Source.EMPTY,
            "k8s",
            IndexMode.TIME_SERIES,
            Map.of(),
            Map.of(),
            Map.of("k8s", new IndexProperties(IndexMode.TIME_SERIES, 0)),
            List.of()
        );
        MetricsInfo metricsInfo = new MetricsInfo(Source.EMPTY, esRelation);

        FragmentExec fragment = new FragmentExec(metricsInfo);
        ExchangeSinkExec dataPlan = new ExchangeSinkExec(Source.EMPTY, fragment.output(), false, fragment);

        assertThat(PlannerUtils.reductionPlan(dataPlan), equalTo(PlannerUtils.SimplePlanReduction.NO_REDUCTION));
    }

    public void testDisableTsInfoReduction() {
        EsRelation esRelation = new EsRelation(
            Source.EMPTY,
            "k8s",
            IndexMode.TIME_SERIES,
            Map.of(),
            Map.of(),
            Map.of("k8s", new IndexProperties(IndexMode.TIME_SERIES, 0)),
            List.of()
        );
        TsInfo tsInfo = new TsInfo(Source.EMPTY, esRelation);

        FragmentExec fragment = new FragmentExec(tsInfo);
        ExchangeSinkExec dataPlan = new ExchangeSinkExec(Source.EMPTY, fragment.output(), false, fragment);

        assertThat(PlannerUtils.reductionPlan(dataPlan), equalTo(PlannerUtils.SimplePlanReduction.NO_REDUCTION));
    }

    @SuppressWarnings("SameParameterValue")
    private static void assertFilterCondition(
        Filter filter,
        Class<? extends BinaryComparison> conditionClass,
        String fieldName,
        Object expected
    ) {
        var condition = as(filter.condition(), conditionClass);
        var field = as(condition.left(), FieldAttribute.class);
        assertThat("Expected filter field", field.name(), equalTo(fieldName));
        var value = as(condition.right(), Literal.class);
        assertThat("Expected filter value", value.value(), equalTo(expected));
    }

    /**
     * Asserts that {@code expression} is the attribute that replaces an unbounded {@code ST_GEOHASH}, {@code ST_GEOTILE} or
     * {@code ST_GEOHEX} over a {@code geo_point} field with doc-values once the function has been fused into field loading by
     * {@code PushExpressionsToFieldLoad}: a {@link FieldAttribute} backed by a {@link FunctionEsField} carrying the grid config.
     */
    private static FieldAttribute assertGridFusedIntoFieldLoad(Expression expression, String grid, int precision) {
        var fused = as(expression, FieldAttribute.class);
        assertThat(fused.dataType(), equalTo(DataType.fromEs(grid)));
        var functionField = as(fused.field(), FunctionEsField.class);
        var config = as(functionField.functionConfig(), BlockLoaderFunctionConfig.GeoGrid.class);
        assertThat(config.function().name(), equalTo("ST_" + grid.toUpperCase(Locale.ROOT)));
        assertThat(config.precision(), equalTo(precision));
        return fused;
    }

    /**
     * Asserts that the last field of the EVAL is a geometry transform such as ST_SIMPLIFY fused into loading the shape doc
     * values, and that the {@link FieldExtractExec} directly below loads only that fused attribute, without the shape itself.
     */
    private static void assertChildIsFusedGeometryTransformExtract(
        EvalExec evalExec,
        BlockLoaderFunctionConfig.Function function,
        DataType shapeType,
        double parameter
    ) {
        var alias = as(evalExec.fields().getLast(), Alias.class);
        var fused = as(alias.child(), FieldAttribute.class);
        assertThat(fused.dataType(), equalTo(shapeType));
        var functionField = as(fused.field(), FunctionEsField.class);
        var config = as(functionField.functionConfig(), BlockLoaderFunctionConfig.GeometryTransform.class);
        assertThat(config.function(), equalTo(function));
        assertThat(config.parameter(), equalTo(parameter));
        var extract = as(evalExec.child(), FieldExtractExec.class);
        assertThat(names(extract.attributesToExtract()), is(List.of(fused.name())));
        assertThat(extract.docValuesAttributes(), is(empty()));
    }

    /**
     * Asserts that the last field of the EVAL is a fused grid attribute (see {@link #assertGridFusedIntoFieldLoad}) and that the
     * {@link FieldExtractExec} directly below loads only that attribute, without any geo_point doc-values extraction.
     */
    private static EsQueryExec assertChildIsFusedGridExtract(EvalExec evalExec, String grid, int precision) {
        var alias = as(evalExec.fields().getLast(), Alias.class);
        var fused = assertGridFusedIntoFieldLoad(alias.child(), grid, precision);
        var extract = as(evalExec.child(), FieldExtractExec.class);
        assertThat(names(extract.attributesToExtract()), is(List.of(fused.name())));
        assertThat(extract.docValuesAttributes(), is(empty()));
        return as(extract.child(), EsQueryExec.class);
    }

    private EsQueryExec assertChildIsGeoPointExtract(UnaryExec parent, FieldExtractPreference fieldExtractPreference) {
        return assertChildIsExtractedAs(parent, fieldExtractPreference, GEO_POINT);
    }

    private static EsQueryExec assertChildIsExtractedAs(
        UnaryExec parent,
        FieldExtractPreference fieldExtractPreference,
        DataType dataType
    ) {
        var extract = as(parent.child(), FieldExtractExec.class);
        switch (fieldExtractPreference) {
            case NONE -> {
                assertThat("Extracting without doc-values", extract.docValuesAttributes(), is(empty()));
                assertThat("Extracting without doc-values", extract.boundsAttributes(), is(empty()));
                assertThat("Extracting without doc-values", extract.centroidAttributes(), is(empty()));
            }
            case DOC_VALUES -> {
                assertThat("Extracting from doc-values", extract.docValuesAttributes(), is(not(empty())));
                assertThat("Extracting from doc-values", extract.boundsAttributes(), is(empty()));
                assertThat("Extracting from doc-values", extract.centroidAttributes(), is(empty()));
            }
            case EXTRACT_SPATIAL_BOUNDS -> {
                assertThat("Extracting spatial bounds from doc-values", extract.docValuesAttributes(), is(empty()));
                assertThat("Extracting spatial bounds from doc-values", extract.boundsAttributes(), is(not(empty())));
                assertThat("Extracting spatial bounds from doc-values", extract.centroidAttributes(), is(empty()));
            }
            case EXTRACT_SPATIAL_CENTROID -> {
                assertThat("Extracting spatial centroid from doc-values", extract.docValuesAttributes(), is(empty()));
                assertThat("Extracting spatial centroid from doc-values", extract.boundsAttributes(), is(empty()));
                assertThat("Extracting spatial centroid from doc-values", extract.centroidAttributes(), is(not(empty())));
            }
            case EXTRACT_SPATIAL_BOUNDS_AND_CENTROID -> {
                assertThat("Extracting spatial bounds and centroid from doc-values", extract.docValuesAttributes(), is(empty()));
                assertThat("Extracting spatial bounds and centroid from doc-values", extract.boundsAttributes(), is(not(empty())));
                assertThat("Extracting spatial bounds and centroid from doc-values", extract.centroidAttributes(), is(not(empty())));
            }
        }
        assertTrue(
            "Expect field attribute to be extracted as " + fieldExtractPreference,
            extract.attributesToExtract()
                .stream()
                .filter(t -> t.dataType() == dataType)
                .allMatch(attr -> extract.fieldExtractPreference(attr) == fieldExtractPreference)
        );
        return source(extract.child());
    }

    private static void assertAggregation(
        PhysicalPlan plan,
        String aliasName,
        Class<? extends AggregateFunction> aggClass,
        DataType fieldType,
        FieldExtractPreference fieldExtractPreference
    ) {
        assertAggregation(plan, aliasName, "Aggregation with fieldExtractPreference", aggClass, fieldType, fieldExtractPreference);
    }

    private static void assertAggregation(
        PhysicalPlan plan,
        String aliasName,
        String reason,
        Class<? extends AggregateFunction> aggClass,
        DataType fieldType,
        FieldExtractPreference fieldExtractPreference
    ) {
        var aggFunc = assertAggregation(plan, aliasName, aggClass);
        var aggField = as(aggFunc.field(), Attribute.class);
        var spatialAgg = as(aggFunc, SpatialAggregateFunction.class);
        assertThat(reason, spatialAgg.fieldExtractPreference(), equalTo(fieldExtractPreference));
        assertThat(reason, aggField.dataType(), equalTo(fieldType));
    }

    private static UnaryAggregateFunction assertAggregation(
        PhysicalPlan plan,
        String aliasName,
        Class<? extends AggregateFunction> aggClass
    ) {
        var agg = as(plan, AggregateExec.class);
        var aggExp = agg.aggregates().stream().filter(a -> {
            var alias = as(a, Alias.class);
            return alias.name().equals(aliasName);
        }).findFirst().orElseThrow(() -> new AssertionError("Expected aggregation " + aliasName + " not found"));
        var alias = as(aggExp, Alias.class);
        assertThat(alias.name(), is(aliasName));
        var aggFunc = as(alias.child(), UnaryAggregateFunction.class);
        assertThat(aggFunc, instanceOf(aggClass));
        return aggFunc;
    }

    private static String findSingleAggregation(PhysicalPlan plan, String... aliasNames) {
        var agg = as(plan, AggregateExec.class);
        var aggExps = agg.aggregates().stream().filter(a -> {
            var alias = as(a, Alias.class);
            return Arrays.stream(aliasNames).anyMatch(name -> name.equals(alias.name()));
        }).toList();
        if (aggExps.size() != 1) {
            throw new AssertionError(
                "Expected single aggregation from " + Arrays.toString(aliasNames) + " but found " + aggExps.size() + " aggregations"
            );
        }
        var aggExp = aggExps.get(0);
        var alias = as(aggExp, Alias.class);
        return alias.name();
    }

    private static QueryBuilder findQueryBuilder(BoolQueryBuilder booleanQuery, String fieldName) {
        return booleanQuery.must()
            .stream()
            .filter(b -> ((SpatialRelatesQuery.ShapeQueryBuilder) b).fieldName().equals(fieldName))
            .findFirst()
            .get();
    }

    private void assertFieldExtractionWithDocValues(FieldExtractExec extract, DataType dataType, String... fieldNames) {
        var docValuesAttributes = extract.docValuesAttributes();
        extract.attributesToExtract().forEach(attr -> {
            String name = attr.name();
            if (asList(fieldNames).contains(name)) {
                assertThat("Expected field '" + name + "' to use doc-values", docValuesAttributes.contains(attr), equalTo(true));
                assertThat("Expected field '" + name + "' to have data type " + dataType, attr.dataType(), equalTo(dataType));
            } else {
                assertThat("Expected field '" + name + "' to NOT use doc-values", docValuesAttributes.contains(attr), equalTo(false));
            }
        });
    }

    private static EsQueryExec source(PhysicalPlan plan) {
        if (plan instanceof ExchangeExec exchange) {
            plan = exchange.child();
        }
        return as(plan, EsQueryExec.class);
    }

    private PhysicalPlan optimizedPlan(PhysicalPlan plan) {
        return optimizedPlan(plan, testData);
    }

    private PhysicalPlan optimizedPlan(PhysicalPlan plan, TestDataSource data) {
        return optimizedPlan(plan, data, data.stats());
    }

    private PhysicalPlan optimizedPlan(PhysicalPlan plan, SearchStats stats) {
        return optimizedPlan(plan, testData, stats);
    }

    private PhysicalPlan optimizedPlan(PhysicalPlan plan, TestDataSource data, SearchStats stats) {
        // System.out.println("* Physical Before\n" + plan);
        var p = EstimatesRowSize.estimateRowSize(0, data.physicalOptimizer().optimize(plan));
        // System.out.println("* Physical After\n" + p);
        // the real execution breaks the plan at the exchange and then decouples the plan
        // this is of no use in the unit tests, which checks the plan as a whole instead of each
        // individually hence why here the plan is kept as is

        var l = p.transformUp(FragmentExec.class, fragment -> {
            var flags = new EsqlFlags(true);
            var localPlan = PlannerUtils.localPlan(PlannerSettings.DEFAULTS, flags, config, FoldContext.small(), fragment, stats, null);
            return EstimatesRowSize.estimateRowSize(fragment.estimatedRowSize(), localPlan);
        });

        // handle local reduction alignment
        l = localRelationshipAlignment(l);
        // System.out.println("* Localized DataNode Plan\n" + l);
        return l;
    }

    static SearchStats statsWithIndexedFields(String... names) {
        return new TestConfigurableSearchStats().include(Config.INDEXED, names);
    }

    static PhysicalPlan localRelationshipAlignment(PhysicalPlan l) {
        // handle local reduction alignment
        return l.transformUp(ExchangeExec.class, exg -> {
            PhysicalPlan pl = exg;
            if (exg.inBetweenAggs() && exg.child() instanceof LocalSourceExec lse) {
                var output = exg.output();
                if (lse.output().equals(output) == false) {
                    pl = exg.replaceChild(new LocalSourceExec(lse.source(), output, lse.supplier()));
                }
            }
            return pl;
        });

    }

    private PhysicalPlan physicalPlan(String query) {
        return physicalPlan(query, testData);
    }

    private PhysicalPlan physicalPlan(String query, TestDataSource dataSource) {
        return physicalPlan(query, dataSource, true);
    }

    private PhysicalPlan physicalPlanNoSerializationCheck(String query) {
        return physicalPlan(query, testData, false);
    }

    private PhysicalPlan physicalPlan(String query, TestDataSource dataSource, boolean assertSerialization) {
        var logicalOptimizer = dataSource.logicalOptimizer();
        var logical = logicalOptimizer.optimize(dataSource.analyzer.analyze(TEST_PARSER.parseQuery(query)));
        // System.out.println("Logical\n" + logical);
        var physical = mapper.map(new Versioned<>(logical, dataSource.minimumVersion()));
        // System.out.println("Physical\n" + physical);
        if (assertSerialization) {
            assertSerialization(withoutAlwaysNull(physical), config);
        }
        return physical;
    }

    /**
     * {@link UnsupportedAttribute#isAlwaysNull()} is not serialized, so the plan is compared without it.
     */
    private static PhysicalPlan withoutAlwaysNull(PhysicalPlan plan) {
        PhysicalPlan stripped = plan.transformExpressionsDown(UnsupportedAttribute.class, attribute -> attribute.withAlwaysNull(false));
        return stripped.transformDown(
            FragmentExec.class,
            fragmentExec -> fragmentExec.withFragment(
                fragmentExec.fragment().transformExpressionsDown(UnsupportedAttribute.class, attribute -> attribute.withAlwaysNull(false))
            )
        );
    }

    private LogicalPlanOptimizer logicalOptimizer() {
        return testData.logicalOptimizer();
    }

    private PhysicalPlanOptimizer physicalOptimizer() {
        return testData.physicalOptimizer();
    }

    private List<FieldSort> fieldSorts(List<Order> orders) {
        return orders.stream().map(o -> new FieldSort((FieldAttribute) o.child(), o.direction(), o.nullsPosition())).toList();
    }

    private ExchangeExec asRemoteExchange(PhysicalPlan plan) {
        return as(plan, ExchangeExec.class);
    }

    /**
     * Asserts that a {@link QueryBuilder} is a {@link SingleValueQuery} that
     * acting on the provided field name and returns the {@link QueryBuilder}
     * that it wraps.
     */
    private QueryBuilder sv(QueryBuilder builder, String fieldName) {
        SingleValueQuery.Builder sv = as(builder, SingleValueQuery.Builder.class);
        assertThat(sv.field(), equalTo(fieldName));
        return sv.next();
    }

    private PhysicalPlanOptimizer getCustomRulesPhysicalPlanOptimizer(List<RuleExecutor.Batch<PhysicalPlan>> batches) {
        var analyzerContext = testData.analyzer.context();
        PhysicalOptimizerContext context = new PhysicalOptimizerContext(analyzerContext.configuration(), analyzerContext.minimumVersion());
        PhysicalPlanOptimizer PhysicalPlanOptimizer = new PhysicalPlanOptimizer(context) {
            @Override
            protected List<Batch<PhysicalPlan>> batches() {
                return batches;
            }
        };
        return PhysicalPlanOptimizer;
    }

    public void testVerifierOnAdditionalAttributeAdded() throws Exception {
        PhysicalPlan plan = physicalPlan("""
            from test
            | stats a = min(salary) by emp_no
            """);

        var limit = as(plan, LimitExec.class);
        var aggregate = as(limit.child(), AggregateExec.class);
        var min = as(Alias.unwrap(aggregate.aggregates().get(0)), Min.class);
        var salary = as(min.field(), NamedExpression.class);
        assertThat(salary.name(), is("salary"));
        Holder<Integer> appliedCount = new Holder<>(0);
        // use a custom rule that adds another output attribute
        var customRuleBatch = new RuleExecutor.Batch<>(
            "CustomRuleBatch",
            RuleExecutor.Limiter.ONCE,
            new PhysicalOptimizerRules.ParameterizedOptimizerRule<PhysicalPlan, PhysicalOptimizerContext>() {
                @Override
                public PhysicalPlan rule(PhysicalPlan plan, PhysicalOptimizerContext context) {
                    // This rule adds a missing attribute to the plan output
                    // We only want to apply it once, so we use a static counter
                    if (appliedCount.get() == 0) {
                        appliedCount.set(appliedCount.get() + 1);
                        Literal additionalLiteral = new Literal(Source.EMPTY, "additional literal", INTEGER);
                        return new EvalExec(
                            plan.source(),
                            plan,
                            List.of(new Alias(Source.EMPTY, "additionalAttribute", additionalLiteral))
                        );
                    }
                    return plan;
                }
            }
        );
        PhysicalPlanOptimizer customRulesPhysicalPlanOptimizer = getCustomRulesPhysicalPlanOptimizer(List.of(customRuleBatch));
        Exception e = expectThrows(VerificationException.class, () -> customRulesPhysicalPlanOptimizer.optimize(plan));
        assertThat(e.getMessage(), containsString("Output has changed from"));
        assertThat(e.getMessage(), containsString("additionalAttribute"));
        assertThat(e.getMessage(), containsString("[integer]"));
    }

    public void testVerifierOnAttributeDatatypeChanged() throws Exception {
        PhysicalPlan plan = physicalPlan("""
            from test
            | stats a = min(salary) by emp_no
            """);

        var limit = as(plan, LimitExec.class);
        var aggregate = as(limit.child(), AggregateExec.class);
        var min = as(Alias.unwrap(aggregate.aggregates().get(0)), Min.class);
        var salary = as(min.field(), NamedExpression.class);
        assertThat(salary.name(), is("salary"));
        Holder<Integer> appliedCount = new Holder<>(0);
        // use a custom rule that changes the datatype of an output attribute
        var customRuleBatch = new RuleExecutor.Batch<>(
            "CustomRuleBatch",
            RuleExecutor.Limiter.ONCE,
            new PhysicalOptimizerRules.ParameterizedOptimizerRule<PhysicalPlan, PhysicalOptimizerContext>() {
                @Override
                public PhysicalPlan rule(PhysicalPlan plan, PhysicalOptimizerContext context) {
                    // We only want to apply it once, so we use a static counter
                    if (appliedCount.get() == 0) {
                        appliedCount.set(appliedCount.get() + 1);
                        LimitExec limit = as(plan, LimitExec.class);
                        LimitExec newLimit = new LimitExec(
                            plan.source(),
                            limit.child(),
                            new Literal(Source.EMPTY, 1000, INTEGER),
                            randomEstimatedRowSize()
                        ) {
                            @Override
                            public List<Attribute> output() {
                                List<Attribute> oldOutput = super.output();
                                List<Attribute> newOutput = new ArrayList<>(oldOutput);
                                newOutput.set(0, oldOutput.get(0).withDataType(DataType.DATETIME));
                                return newOutput;
                            }
                        };
                        return newLimit;
                    }
                    return plan;
                }
            }
        );
        PhysicalPlanOptimizer customRulesPhysicalPlanOptimizer = getCustomRulesPhysicalPlanOptimizer(List.of(customRuleBatch));
        Exception e = expectThrows(VerificationException.class, () -> customRulesPhysicalPlanOptimizer.optimize(plan));
        assertThat(e.getMessage(), containsString("Output has changed from"));
        assertThat(e.getMessage(), containsString("integer -> datetime"));
    }

    public void testVerifierOnMultipleAttributeDatatypesChanged() throws Exception {
        PhysicalPlan plan = physicalPlan("""
            from test
            | stats a = min(salary), b = max(salary)
            """);

        // The plan outputs two integer reference attributes: a (position 0) and b (position 1).
        // Change both to different types to verify that all per-position diffs appear in the message.
        Holder<Integer> appliedCount = new Holder<>(0);
        var customRuleBatch = new RuleExecutor.Batch<>(
            "CustomRuleBatch",
            RuleExecutor.Limiter.ONCE,
            new PhysicalOptimizerRules.ParameterizedOptimizerRule<PhysicalPlan, PhysicalOptimizerContext>() {
                @Override
                public PhysicalPlan rule(PhysicalPlan plan, PhysicalOptimizerContext context) {
                    if (appliedCount.get() == 0) {
                        appliedCount.set(appliedCount.get() + 1);
                        LimitExec limit = as(plan, LimitExec.class);
                        LimitExec newLimit = new LimitExec(
                            plan.source(),
                            limit.child(),
                            new Literal(Source.EMPTY, 1000, INTEGER),
                            randomEstimatedRowSize()
                        ) {
                            @Override
                            public List<Attribute> output() {
                                List<Attribute> oldOutput = super.output();
                                List<Attribute> newOutput = new ArrayList<>(oldOutput);
                                newOutput.set(0, oldOutput.get(0).withDataType(DataType.DATETIME));
                                newOutput.set(1, oldOutput.get(1).withDataType(DataType.KEYWORD));
                                return newOutput;
                            }
                        };
                        return newLimit;
                    }
                    return plan;
                }
            }
        );
        PhysicalPlanOptimizer customRulesPhysicalPlanOptimizer = getCustomRulesPhysicalPlanOptimizer(List.of(customRuleBatch));
        Exception e = expectThrows(VerificationException.class, () -> customRulesPhysicalPlanOptimizer.optimize(plan));
        assertThat(e.getMessage(), containsString("Output has changed from"));
        assertThat(e.getMessage(), containsString("integer -> datetime"));
        assertThat(e.getMessage(), containsString("integer -> keyword"));
    }

    /**
     * <code>
     * LimitExec[1000[INTEGER],1774]
     * \_ExchangeExec[[@timestamp{f}#3, client.ip{f}#7, cluster{f}#4, event{f}#9, event_city{f}#12, event_city_boundary{f}#13, event
     * _location{f}#15, event_log{f}#10, event_shape{f}#14, events_received{f}#11, network.bytes_in{f}#17, network.cost{f}#20, ...],
     * false]
     *   \_ProjectExec[[@timestamp{f}#3, client.ip{f}#7, cluster{f}#4, event{f}#9, event_city{f}#12, event_city_boundary{f}#13, event
     * _location{f}#15, event_log{f}#10, event_shape{f}#14, events_received{f}#11, network.bytes_in{f}#17, network.cost{f}#20, ...]]
     *     \_FieldExtractExec[@timestamp{f}#3, client.ip{f}#7, cluster{f}#4, even..]
     *       \_EsQueryExec[k8s], indexMode[standard], [_doc{f}#30], limit[1000], sort[] estimatedRowSize[1778] queryBuilderAndTags
     *       [[QueryBuilderAndTags{queryBuilder=[{
     *   "esql_single_value" : {
     *     "field" : "@timestamp",
     *     "next" : {
     *       "range" : {
     *         "@timestamp" : {
     *           "gt" : "2023-10-23T12:00:00.000Z",
     *           "lte" : "2023-10-23T14:00:00.000Z",
     *           "format" : "strict_date_optional_time",
     *           "boost" : 0.0
     *         }
     *       }
     *     },
     *     "source" : "TRANGE(\"2023-10-23T12:00:00.000Z\", \"2023-10-23T14:00:00.000Z\")@2:9"
     *   }
     * }], tags=[]}]]
     * </code>
     */
    public void testPushTRangeFunction() {
        String startRange = "2023-10-23T12:00:00.000Z";
        String endRange = "2023-10-23T14:00:00.000Z";

        String query = String.format(Locale.ROOT, """
            FROM k8s
            | WHERE TRANGE("%s", "%s")
            """, startRange, endRange);

        var plan = physicalPlan(query, metricsData);
        var optimized = optimizedPlan(plan);
        var topLimit = as(optimized, LimitExec.class);
        var exchange = asRemoteExchange(topLimit.child());
        var project = as(exchange.child(), ProjectExec.class);
        var fieldExtract = as(project.child(), FieldExtractExec.class);
        var source = source(fieldExtract.child());

        var singleValue = as(source.query(), SingleValueQuery.Builder.class);
        assertThat(singleValue.fieldName(), equalTo("@timestamp"));

        var rangeQuery = as(sv(singleValue, "@timestamp"), RangeQueryBuilder.class);

        assertThat(rangeQuery.fieldName(), equalTo("@timestamp"));
        assertThat(rangeQuery.from(), equalTo(startRange));
        assertThat(rangeQuery.to(), equalTo(endRange));
        assertFalse(rangeQuery.includeLower());
        assertTrue(rangeQuery.includeUpper());
    }

    /**
     * Inverted {@code DATE_TRUNC(1 year, hire_date) == ...} pushes a Lucene range on the timestamp field.
     */
    public void testPushInvertedDateTruncEquals() {
        assertHireDateYearRangePushed("""
            FROM test
            | WHERE DATE_TRUNC(1 year, hire_date) == "1986-01-01T00:00:00Z"
            """, "1986-01-01T00:00:00.000Z", "1987-01-01T00:00:00.000Z");
    }

    public void testPushInvertedDateTruncQuotedIntervalEquals() {
        assertHireDateYearRangePushed("""
            FROM test
            | WHERE DATE_TRUNC("1 year", hire_date) == "1986-01-01T00:00:00Z"
            """, "1986-01-01T00:00:00.000Z", "1987-01-01T00:00:00.000Z");
    }

    /**
     * Inverted {@code DATE_EXTRACT("year", hire_date) == 1986} pushes the same Lucene range.
     */
    public void testPushInvertedDateExtractYearEquals() {
        assertHireDateYearRangePushed("""
            FROM test
            | WHERE DATE_EXTRACT("year", hire_date) == 1986
            """, "1986-01-01T00:00:00.000Z", "1987-01-01T00:00:00.000Z");
    }

    public void testPushInvertedDateExtractYearEqualsNonUtc() {
        Configuration ny = new ConfigurationBuilder(config).setting(QuerySettings.TIME_ZONE, ZoneId.of("America/New_York")).build();
        assertHireDateYearRangePushed("""
            FROM test
            | WHERE DATE_EXTRACT("year", hire_date) == 1986
            """, "1986-01-01T05:00:00.000Z", "1987-01-01T05:00:00.000Z", testDataWithConfig(ny));
    }

    private void assertHireDateYearRangePushed(String query, String start, String end) {
        assertHireDateYearRangePushed(query, start, end, testData);
    }

    private void assertHireDateYearRangePushed(String query, String start, String end, TestDataSource dataSource) {
        var plan = physicalPlan(query, dataSource);
        var optimized = optimizedPlan(plan, dataSource);
        var topLimit = as(optimized, LimitExec.class);
        var exchange = asRemoteExchange(topLimit.child());
        var project = as(exchange.child(), ProjectExec.class);
        var fieldExtract = as(project.child(), FieldExtractExec.class);
        var source = source(fieldExtract.child());

        var rangeQuery = as(sv(source.query(), "hire_date"), RangeQueryBuilder.class);
        assertThat(rangeQuery.fieldName(), equalTo("hire_date"));
        assertThat(rangeQuery.from(), equalTo(start));
        assertThat(rangeQuery.to(), equalTo(end));
        assertTrue(rangeQuery.includeLower());
        assertFalse(rangeQuery.includeUpper());
    }

    /**
     * {@snippet lang="text":
     * ProjectExec[[c{r}#4, n{r}#6]]
     * \_LimitExec[3[INTEGER],null]
     *   \_ExchangeExec[[c{r}#4, n{r}#6],false]
     *     \_FragmentExec[filter=null, estimatedRowSize=0, reducer=[], fragment=[<>
     * Project[[c{r}#4, n{r}#6]]
     * \_Limit[3[INTEGER],false,false]
     *   \_InlineJoin[LEFT,[n{r}#6],[n{r}#6]]
     *     |_Eval[[null[NULL] AS n#6]]
     *     | \_EsRelation[test][_meta_field{f}#15, emp_no{f}#9, first_name{f}#10, g..]
     *     \_Aggregate[[n{r}#6],[COUNT(*[KEYWORD],true[BOOLEAN],PT0S[TIME_DURATION]) AS c#4, n{r}#6]]
     *       \_StubRelation[[_meta_field{f}#15, emp_no{f}#9, first_name{f}#10, gender{f}#11, hire_date{f}#16, job{f}#17, job.raw{f}#18, la
     * nguages{f}#12, last_name{f}#13, long_noidx{f}#19, salary{f}#14, n{r}#6]]<>]]
     * }
     */
    public void testInlineStatsGroupByNullFromEmployees() {
        assumeTrue("INLINE STATS must be enabled", INLINE_STATS.isEnabled());

        var query = """
            FROM test
            | INLINE STATS c = COUNT(*) BY n = null
            | KEEP c, n
            | LIMIT 3
            """;
        PhysicalPlan plan = physicalPlanNoSerializationCheck(query);
        PhysicalPlan optimized = physicalOptimizer().optimize(plan);

        // ProjectExec[[c{r}#4, n{r}#6]]
        var project = as(optimized, ProjectExec.class);
        assertThat(Expressions.names(project.projections()), contains("c", "n"));

        // LimitExec[3[INTEGER],null]
        var limit = as(project.child(), LimitExec.class);
        assertThat(limit.limit().fold(FoldContext.small()), equalTo(3));

        // ExchangeExec[[c{r}#4, n{r}#6],false]
        var exchange = as(limit.child(), ExchangeExec.class);
        assertThat(exchange.inBetweenAggs(), equalTo(false));
        assertThat(Expressions.names(exchange.output()), contains("c", "n"));

        // FragmentExec containing the logical plan
        var fragment = as(exchange.child(), FragmentExec.class);
        var fragmentPlan = fragment.fragment();

        // Project[[c{r}#4, n{r}#6]]
        var fragmentProject = as(fragmentPlan, Project.class);
        assertThat(Expressions.names(fragmentProject.projections()), contains("c", "n"));

        // Limit[3[INTEGER],false,false]
        var fragmentLimit = as(fragmentProject.child(), Limit.class);
        assertThat(fragmentLimit.limit().fold(FoldContext.small()), equalTo(3));

        // InlineJoin[LEFT,[n{r}#6],[n{r}#6]]
        var inlineJoin = as(fragmentLimit.child(), InlineJoin.class);
        assertThat(Expressions.names(inlineJoin.config().leftFields()), contains("n"));
        assertThat(Expressions.names(inlineJoin.config().rightFields()), contains("n"));

        // Left branch: Eval[[null[NULL] AS n#6]] -> EsRelation[test]
        var leftEval = as(inlineJoin.left(), Eval.class);
        assertThat(Expressions.names(leftEval.fields()), contains("n"));
        var alias = as(leftEval.fields().get(0), Alias.class);
        assertThat(alias.child().fold(FoldContext.small()), nullValue());
        var esRelation = as(leftEval.child(), EsRelation.class);

        // Right branch: Aggregate[[n{r}#6],[COUNT(*) AS c#4, n{r}#6]] -> StubRelation
        var aggregate = as(inlineJoin.right(), Aggregate.class);
        assertThat(Expressions.names(aggregate.aggregates()), contains("c", "n"));
        assertThat(Expressions.names(aggregate.groupings()), contains("n"));
        var stubRelation = as(aggregate.child(), StubRelation.class);
    }

    /**
     * ProjectExec[[first_name{f}#6]]
     * \_TopNExec[[Order[last_name{f}#9,ASC,LAST]],1000[INTEGER],null]
     *   \_ExchangeExec[[],false]
     *     \_FragmentExec[filter=null, estimatedRowSize=0, reducer=[], fragment=[
     *                    TopN[[Order[last_name{f}#9,ASC,LAST]],1000[INTEGER],false]
     *       \_EsRelation[test][_meta_field{f}#11, emp_no{f}#5, first_name{f}#6, ge..]]]
     */
    public void testTopNUsesSortedInputFromDataNodes() {
        String query = """
              from test
            | sort last_name
            | keep first_name
            """;
        var plan = physicalPlan(query);

        var project = as(plan, ProjectExec.class);
        var topNExec = as(project.child(), TopNExec.class);
        assertThat(topNExec.inputOrdering(), equalTo(TopNOperator.InputOrdering.SORTED));
        var exchangeExec = as(topNExec.child(), ExchangeExec.class);
        var fragmentExec = as(exchangeExec.child(), FragmentExec.class);
        var topN = as(fragmentExec.fragment(), TopN.class);
        var sorts = topN.order();
        assertThat(sorts.size(), equalTo(1));
        assertThat(as(sorts.getFirst().child(), FieldAttribute.class).field().getName(), equalTo("last_name"));
        var esRelation = as(topN.child(), EsRelation.class);
    }

    /**
     * {@snippet lang="text":
     * ProjectExec[[first_name{f}#6, languages{f}#12, salary{f}#14]]
     * \_LimitExec[1000[INTEGER]]
     *   \_TopNByExec[[Order[salary{f}#14,DESC,LAST]],5[INTEGER],[languages{f}#12],null]
     *     \_ExchangeExec[[],false]
     *       \_FragmentExec[... TopNBy ...]
     * }
     */
    public void testTopNBySortOutputOnlyOnCoordinator() {
        String query = """
              from test
            | sort salary desc
            | limit 5 by languages
            | keep first_name, salary, languages
            """;
        var plan = physicalPlan(query);

        var project = as(plan, ProjectExec.class);
        var limit = as(project.child(), LimitExec.class);
        var topNByExec = as(limit.child(), TopNByExec.class);
        assertThat(topNByExec.outputOrdering(), equalTo(GroupedTopNOperator.OutputOrdering.SORTED));
        var exchangeExec = as(topNByExec.child(), ExchangeExec.class);
        var fragmentExec = as(exchangeExec.child(), FragmentExec.class);
        var topNBy = as(fragmentExec.fragment(), TopNBy.class);
        assertThat(as(topNBy.limitPerGroup(), Literal.class).value(), equalTo(5));
        var esRelation = as(topNBy.child(), EsRelation.class);
        assertThat(esRelation.indexPattern(), equalTo("test"));
    }

    /**
     * {@snippet lang="text":
     * ProjectExec[[]]
     * \_LimitExec[1000[INTEGER],1]
     *   \_MergeExec[[],UNION]
     *     \_ProjectExec[[]]
     *       \_LimitExec[1000[INTEGER],1]
     *         \_ExchangeExec[[],false]
     *           \_ProjectExec[[]]
     *             \_EsQueryExec[test], ...]
     * }
     */
    public void testForkWithEmptyOutput() {
        String query = """
            from test
            | FORK (WHERE true)
            | KEEP first_name
            | DROP first_name
            """;
        var plan = optimizedPlan(physicalPlan(query, testData, false));

        var project = as(plan, ProjectExec.class);
        assertThat(project.projections().size(), equalTo(0));
        var limit = as(project.child(), LimitExec.class);
        var merge = as(limit.child(), MergeExec.class);

        var branchProject = as(merge.children().getFirst(), ProjectExec.class);
        assertThat(project.projections().size(), equalTo(0));
        var branchLimit = as(branchProject.child(), LimitExec.class);
        var branchExchange = as(branchLimit.child(), ExchangeExec.class);
        assertThat(branchExchange.output().size(), equalTo(0));

        branchProject = as(branchExchange.child(), ProjectExec.class);
        assertThat(project.projections().size(), equalTo(0));

        var branchEsQuery = as(branchProject.child(), EsQueryExec.class);
        assertThat(names(branchEsQuery.output()), equalTo(List.of("_doc")));
    }

    /**
     * {@snippet lang="text":
     * LimitExec[10000[INTEGER],8]
     * \_AggregateExec[[],[COUNT(*[KEYWORD],true[BOOLEAN],PT0S[TIME_DURATION]) AS y#10],SINGLE,[$$y$count{r}#46, $$y$seen{r}#47],8]
     *   \_MergeExec[[],UNION]
     *     \_ProjectExec[[]]
     *       \_TopNExec[[Order[x{r}#4,ASC,LAST]],10[INTEGER],4]
     *         \_ExchangeExec[[x{r}#4],false]
     *           \_ProjectExec[[x{r}#4]]
     *             \_TopNExec[[Order[x{r}#4,ASC,LAST]],10[INTEGER],24]
     *               \_EvalExec[[1[INTEGER] AS x#4]]
     *                 \_EsQueryExec[test], ...]
     * }
     */
    public void testForkWithSortAndFinalAggregation() {
        String query = """
            FROM test
            | EVAL x = 1
            | FORK (SORT x | LIMIT 10) (WHERE true)
            | WHERE _fork == "fork1"
            | STATS y = COUNT(*)
            """;
        var plan = optimizedPlan(physicalPlan(query, testData, false));

        var limit = as(plan, LimitExec.class);
        var aggregate = as(limit.child(), AggregateExec.class);
        var merge = as(aggregate.child(), MergeExec.class);
        assertThat(merge.output().size(), equalTo(0));

        // only the first branch is kept
        assertThat(merge.children().size(), equalTo(1));
        var branchProject = as(merge.children().getFirst(), ProjectExec.class);
        assertThat(branchProject.projections().size(), equalTo(0));
        var branchTopN = as(branchProject.children().getFirst(), TopNExec.class);
        assertThat(branchTopN.limit(), is(l(10)));
        var branchExchange = as(branchTopN.child(), ExchangeExec.class);
        branchProject = as(branchExchange.child(), ProjectExec.class);
        assertThat(names(branchProject.projections()), equalTo(List.of("x")));

        // Below the exchange x is the constant 1 → sort pruned, limit pushed to source; above it x is opaque,
        // so the coordinator TopN keeps its sort.
        var branchEval = as(branchProject.child(), EvalExec.class);
        var branchEsQuery = as(branchEval.child(), EsQueryExec.class);
        assertThat(names(branchEsQuery.output()), equalTo(List.of("_doc")));
        assertThat(branchEsQuery.limit(), is(l(10)));
    }

    /**
     * {@snippet lang="text":
     * LimitExec[10000[INTEGER],8]
     * \_AggregateExec[[],[COUNT(*[KEYWORD],true[BOOLEAN],PT0S[TIME_DURATION]) AS y#14],SINGLE,[$$y$count{r}#87, $$y$seen{r}#88],8]
     *   \_MergeExec[[],UNION]
     *     |_AggregateExec[[first_name{f}#16],[],FINAL,[first_name{f}#16],1]
     *     | \_ExchangeExec[[first_name{f}#16],true]
     *     |   \_AggregateExec[[first_name{f}#16],[first_name{f}#16],INITIAL,[first_name{f}#16],50]
     *     |     \_FieldExtractExec[first_name{f}#16]<[],[],[]>
     *     |       \_EsQueryExec[test], ...]
     *     |_ProjectExec[[]]
     *     | \_TopNExec[[Order[emp_no{f}#26,ASC,LAST]],10[INTEGER],4]
     *     |   \_ExchangeExec[[emp_no{f}#26],false]
     *     |     \_ProjectExec[[emp_no{f}#26]]
     *     |       \_FieldExtractExec[emp_no{f}#26]<[],[],[]>
     *     |         \_EsQueryExec[test],...]
     *     \_ProjectExec[[]]
     *       \_LocalSourceExec[[x{r}#9],Page{blocks=[ConstantNullBlock[positions=1]]}]
     * }
     */
    public void testForkWithMultipleBranchesAndFinalStats() {
        String query = """
             from test
             | fork (stats z = count(*) by first_name)
                    (where emp_no > 10000 | SORT emp_no | LIMIT 10)
                    (stats x = count(*))
             | stats y = count(*)
            """;
        var plan = optimizedPlan(physicalPlan(query, testData, false));

        var limit = as(plan, LimitExec.class);
        var aggregate = as(limit.child(), AggregateExec.class);
        var merge = as(aggregate.child(), MergeExec.class);
        assertThat(merge.output().size(), equalTo(0));
        assertThat(merge.children().size(), equalTo(3));

        // first branch
        var firstBranchAggregate = as(merge.children().getFirst(), AggregateExec.class);
        assertThat(firstBranchAggregate.output().size(), equalTo(0));
        var firstBranchExchange = as(firstBranchAggregate.child(), ExchangeExec.class);
        firstBranchAggregate = as(firstBranchExchange.child(), AggregateExec.class);
        var firstBranchFieldExtract = as(firstBranchAggregate.child(), FieldExtractExec.class);
        assertThat(Expressions.names(firstBranchFieldExtract.attributesToExtract()), equalTo(List.of("first_name")));
        var firstBranchEsQuery = as(firstBranchFieldExtract.child(), EsQueryExec.class);
        assertThat(names(firstBranchEsQuery.output()), equalTo(List.of("_doc")));

        // second branch
        var secondBranchProject = as(merge.children().get(1), ProjectExec.class);
        assertThat(secondBranchProject.projections().size(), equalTo(0));
        var secondBranchTopN = as(secondBranchProject.child(), TopNExec.class);
        var secondBranchExchange = as(secondBranchTopN.child(), ExchangeExec.class);
        secondBranchProject = as(secondBranchExchange.child(), ProjectExec.class);
        assertThat(names(secondBranchProject.projections()), equalTo(List.of("emp_no")));
        var secondBranchFieldExtract = as(secondBranchProject.child(), FieldExtractExec.class);
        assertThat(Expressions.names(secondBranchFieldExtract.attributesToExtract()), equalTo(List.of("emp_no")));
        var secondBranchEsQuery = as(secondBranchFieldExtract.child(), EsQueryExec.class);
        assertThat(names(secondBranchEsQuery.output()), contains("_doc"));
        assertThat(secondBranchEsQuery.sorts().size(), equalTo(1));
        assertThat(secondBranchEsQuery.sorts().getFirst().field().name(), equalTo("emp_no"));

        // third branch
        var thirdBranchProject = as(merge.children().get(2), ProjectExec.class);
        assertThat(thirdBranchProject.projections().size(), equalTo(0));
        var thirdBranchLocalSource = as(thirdBranchProject.child(), LocalSourceExec.class);
        assertThat(names(thirdBranchLocalSource.output()), equalTo(List.of("x")));
    }

    @Override
    protected List<String> filteredWarnings() {
        return withDefaultLimitWarning(super.filteredWarnings());
    }

    private static final SearchStats SEARCH_STATS_SHORT_DELEGATES = new EsqlTestUtils.TestSearchStats() {
        @Override
        public boolean hasExactSubfield(FieldAttribute.FieldName field) {
            return false;
        }

        @Override
        public boolean canUseEqualityOnSyntheticSourceDelegate(FieldAttribute.FieldName name, String value) {
            return value.length() < 4;
        }
    };
}
