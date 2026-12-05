/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer;

import org.apache.lucene.queryparser.xml.builders.BooleanQueryBuilder;
import org.apache.lucene.search.IndexSearcher;
import org.elasticsearch.Build;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.network.NetworkAddress;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.Fuzziness;
import org.elasticsearch.compute.aggregation.AggregatorMode;
import org.elasticsearch.compute.data.BooleanBlock;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.operator.topn.GroupedTopNOperator;
import org.elasticsearch.compute.operator.topn.TopNOperator;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.mapper.MapperService;
import org.elasticsearch.index.mapper.ParsedDocument;
import org.elasticsearch.index.query.BoolQueryBuilder;
import org.elasticsearch.index.query.MatchQueryBuilder;
import org.elasticsearch.index.query.Operator;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.index.query.QueryStringQueryBuilder;
import org.elasticsearch.index.query.RangeQueryBuilder;
import org.elasticsearch.index.query.RegexpQueryBuilder;
import org.elasticsearch.index.query.SearchExecutionContext;
import org.elasticsearch.index.query.WildcardQueryBuilder;
import org.elasticsearch.search.vectors.KnnVectorQueryBuilder;
import org.elasticsearch.search.vectors.RescoreVectorBuilder;
import org.elasticsearch.test.VersionUtils;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.EsqlTestUtils.TestConfigurableSearchStats;
import org.elasticsearch.xpack.esql.EsqlTestUtils.TestSearchStats;
import org.elasticsearch.xpack.esql.SerializationTestUtils;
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
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.expression.TemporalityAttribute;
import org.elasticsearch.xpack.esql.core.expression.TimeSeriesMetadataAttribute;
import org.elasticsearch.xpack.esql.core.expression.UnsupportedAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.UnionTypeEsField;
import org.elasticsearch.xpack.esql.core.util.Holder;
import org.elasticsearch.xpack.esql.expression.Order;
import org.elasticsearch.xpack.esql.expression.function.WindowFilter;
import org.elasticsearch.xpack.esql.expression.function.aggregate.AggregateFunction;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Count;
import org.elasticsearch.xpack.esql.expression.function.aggregate.DimensionValues;
import org.elasticsearch.xpack.esql.expression.function.aggregate.FirstDocId;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Max;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Min;
import org.elasticsearch.xpack.esql.expression.function.aggregate.PackDimsAgg;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Rate;
import org.elasticsearch.xpack.esql.expression.function.fulltext.FullTextFunction;
import org.elasticsearch.xpack.esql.expression.function.fulltext.Kql;
import org.elasticsearch.xpack.esql.expression.function.fulltext.Match;
import org.elasticsearch.xpack.esql.expression.function.fulltext.MatchOperator;
import org.elasticsearch.xpack.esql.expression.function.fulltext.QueryString;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.regex.Re2Like;
import org.elasticsearch.xpack.esql.expression.function.vector.Knn;
import org.elasticsearch.xpack.esql.expression.predicate.Predicates;
import org.elasticsearch.xpack.esql.expression.predicate.logical.And;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Not;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Or;
import org.elasticsearch.xpack.esql.expression.predicate.nulls.IsNull;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.Equals;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThan;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThanOrEqual;
import org.elasticsearch.xpack.esql.index.EsIndexGenerator;
import org.elasticsearch.xpack.esql.index.IndexResolution;
import org.elasticsearch.xpack.esql.io.stream.ExpressionQueryBuilder;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.ExtractAggregateCommonFilter;
import org.elasticsearch.xpack.esql.optimizer.rules.physical.InsertPartialWindowAggregates;
import org.elasticsearch.xpack.esql.optimizer.rules.physical.local.ExtractDimensionFieldsAfterAggregation;
import org.elasticsearch.xpack.esql.optimizer.rules.physical.local.PushStatsToSource;
import org.elasticsearch.xpack.esql.parser.ParsingException;
import org.elasticsearch.xpack.esql.plan.QuerySettings;
import org.elasticsearch.xpack.esql.plan.SettingsValidationContext;
import org.elasticsearch.xpack.esql.plan.logical.Aggregate;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.Limit;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.OrderBy;
import org.elasticsearch.xpack.esql.plan.physical.AggregateExec;
import org.elasticsearch.xpack.esql.plan.physical.DissectExec;
import org.elasticsearch.xpack.esql.plan.physical.EsQueryExec;
import org.elasticsearch.xpack.esql.plan.physical.EsStatsQueryExec;
import org.elasticsearch.xpack.esql.plan.physical.EsStatsQueryExec.Stat;
import org.elasticsearch.xpack.esql.plan.physical.EstimatesRowSize;
import org.elasticsearch.xpack.esql.plan.physical.EvalExec;
import org.elasticsearch.xpack.esql.plan.physical.ExchangeExec;
import org.elasticsearch.xpack.esql.plan.physical.FieldExtractExec;
import org.elasticsearch.xpack.esql.plan.physical.FilterExec;
import org.elasticsearch.xpack.esql.plan.physical.FragmentExec;
import org.elasticsearch.xpack.esql.plan.physical.GrokExec;
import org.elasticsearch.xpack.esql.plan.physical.LimitByExec;
import org.elasticsearch.xpack.esql.plan.physical.LimitExec;
import org.elasticsearch.xpack.esql.plan.physical.LocalSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.LookupJoinExec;
import org.elasticsearch.xpack.esql.plan.physical.MvExpandExec;
import org.elasticsearch.xpack.esql.plan.physical.PackDimsExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.plan.physical.ProjectExec;
import org.elasticsearch.xpack.esql.plan.physical.ReadDimsExec;
import org.elasticsearch.xpack.esql.plan.physical.RegisteredDomainExec;
import org.elasticsearch.xpack.esql.plan.physical.TimeSeriesAggregateExec;
import org.elasticsearch.xpack.esql.plan.physical.TopNByExec;
import org.elasticsearch.xpack.esql.plan.physical.TopNExec;
import org.elasticsearch.xpack.esql.plan.physical.UnpackDimsExec;
import org.elasticsearch.xpack.esql.plan.physical.UriPartsExec;
import org.elasticsearch.xpack.esql.planner.AbstractPhysicalOperationProviders;
import org.elasticsearch.xpack.esql.planner.PlannerSettings;
import org.elasticsearch.xpack.esql.planner.PlannerUtils;
import org.elasticsearch.xpack.esql.plugin.EsqlFlags;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;
import org.elasticsearch.xpack.esql.querydsl.query.SingleValueQuery;
import org.elasticsearch.xpack.esql.rule.Rule;
import org.elasticsearch.xpack.esql.rule.RuleExecutor;
import org.elasticsearch.xpack.esql.session.Configuration;
import org.elasticsearch.xpack.esql.session.ConfigurationBuilder;
import org.elasticsearch.xpack.esql.stats.SearchContextStats;
import org.elasticsearch.xpack.esql.stats.SearchStats;
import org.elasticsearch.xpack.esql.type.EsqlDataTypeConverter;
import org.elasticsearch.xpack.kql.query.KqlQueryBuilder;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.stream.Stream;

import static org.apache.lucene.tests.index.BaseKnnVectorsFormatTestCase.randomVector;
import static org.elasticsearch.compute.aggregation.AggregatorMode.FINAL;
import static org.elasticsearch.index.query.QueryBuilders.boolQuery;
import static org.elasticsearch.index.query.QueryBuilders.existsQuery;
import static org.elasticsearch.index.query.QueryBuilders.matchAllQuery;
import static org.elasticsearch.index.query.QueryBuilders.rangeQuery;
import static org.elasticsearch.index.query.QueryBuilders.regexpQuery;
import static org.elasticsearch.index.query.QueryBuilders.termQuery;
import static org.elasticsearch.index.query.QueryBuilders.termsQuery;
import static org.elasticsearch.index.query.QueryBuilders.wildcardQuery;
import static org.elasticsearch.test.TransportVersionUtils.randomVersionSupporting;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.as;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.loadMapping;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.unboundLogicalOptimizerContext;
import static org.elasticsearch.xpack.esql.analysis.AnalyzerTestUtils.indexWithDateDateNanosUnionType;
import static org.elasticsearch.xpack.esql.core.querydsl.query.Query.unscore;
import static org.elasticsearch.xpack.esql.core.type.DataType.DATE_NANOS;
import static org.elasticsearch.xpack.esql.core.type.DataType.INTEGER;
import static org.elasticsearch.xpack.esql.core.type.DataType.NULL;
import static org.elasticsearch.xpack.esql.core.util.TestUtils.getFieldAttribute;
import static org.elasticsearch.xpack.esql.optimizer.AbstractLogicalPlanOptimizerTests.metricsAnalyzerAt;
import static org.elasticsearch.xpack.esql.plan.physical.AbstractPhysicalPlanSerializationTests.randomEstimatedRowSize;
import static org.elasticsearch.xpack.esql.plan.physical.EsStatsQueryExec.StatsType;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;

/**
 * Unit tests for local physical plan optimization rules. For pushdown-related tests (filter, sort),
 * prefer adding new cases to {@link PushdownGoldenTests} instead.
 */
// @TestLogging(value = "org.elasticsearch.xpack.esql:TRACE,org.elasticsearch.compute:TRACE", reason = "debug")
public class LocalPhysicalPlanOptimizerTests extends AbstractLocalPhysicalPlanOptimizerTests {

    public static final List<DataType> UNNECESSARY_CASTING_DATA_TYPES = List.of(
        DataType.BOOLEAN,
        DataType.INTEGER,
        DataType.LONG,
        DataType.DOUBLE,
        DataType.KEYWORD,
        DataType.TEXT
    );

    /**
     * Estimated size of a keyword field in bytes.
     */
    private static final int KEYWORD_EST = EstimatesRowSize.estimateSize(DataType.KEYWORD);
    public static final String MATCH_OPERATOR_QUERY = "from test | where %s:%s";
    public static final String MATCH_FUNCTION_QUERY = "from test | where match(%s, %s)";

    private final SearchStats IS_SV_STATS = new TestSearchStats() {
        @Override
        public boolean isSingleValue(FieldAttribute.FieldName field) {
            return true;
        }
    };

    private final SearchStats CONSTANT_K_STATS = new TestSearchStats() {
        @Override
        public boolean isSingleValue(FieldAttribute.FieldName field) {
            return true;
        }

        @Override
        public String constantValue(FieldAttribute.FieldName name) {
            return name.string().startsWith("constant_keyword") ? "foo" : null;
        }
    };

    public LocalPhysicalPlanOptimizerTests(String name, Configuration config) {
        super(name, config);
    }

    /**
     * Expects
     * LimitExec[1000[INTEGER]]
     * \_AggregateExec[[],[COUNT([2a][KEYWORD]) AS c],FINAL,null]
     *   \_ExchangeExec[[count{r}#24, seen{r}#25],true]
     *     \_EsStatsQueryExec[test], stats[Stat[name=*, type=COUNT, query=null]]], query[{"esql_single_value":{"field":"emp_no","next":
     *       {"range":{"emp_no":{"lt":10050,"boost":1.0}}}}}][count{r}#40, seen{r}#41], limit[],
     */
    // TODO: this is suboptimal due to eval not being removed/folded
    public void testCountAllWithEval() {
        var plan = plannerOptimizer.plan("""
              from test | eval s = salary | rename s as sr | eval hidden_s = sr | rename emp_no as e | where e < 10050
            | stats c = count(*)
            """);
        var stat = (EsStatsQueryExec.BasicStat) queryStatsFor(plan);
        assertThat(stat.type(), is(StatsType.COUNT));
        assertThat(stat.query(), is(nullValue()));
    }

    /**
     * Expects
     * LimitExec[1000[INTEGER]]
     * \_AggregateExec[[],[COUNT([2a][KEYWORD]) AS c],FINAL,null]
     *   \_ExchangeExec[[count{r}#14, seen{r}#15],true]
     *     \_EsStatsQueryExec[test], stats[Stat[name=*, type=COUNT, query=null]]],
     *     query[{"esql_single_value":{"field":"emp_no","next":{"range":{"emp_no":{"gt":10040,"boost":1.0}}}}}][count{r}#30, seen{r}#31],
     *       limit[],
     */
    public void testCountAllWithFilter() {
        var plan = plannerOptimizer.plan("from test | where emp_no > 10040 | stats c = count(*)");
        var stat = (EsStatsQueryExec.BasicStat) queryStatsFor(plan);
        assertThat(stat.type(), is(StatsType.COUNT));
        assertThat(stat.query(), is(nullValue()));
    }

    /**
     * Expects
     * LimitExec[1000[INTEGER]]
     * \_AggregateExec[[],[COUNT(emp_no{f}#5) AS c],FINAL,null]
     *   \_ExchangeExec[[count{r}#15, seen{r}#16],true]
     *     \_EsStatsQueryExec[test], stats[Stat[name=emp_no, type=COUNT, query={
     *   "exists" : {
     *     "field" : "emp_no",
     *     "boost" : 1.0
     *   }
     * }]]], query[{"esql_single_value":{"field":"emp_no","next":{"range":{"emp_no":{"gt":10040,"boost":1.0}}}}}][count{r}#31, seen{r}#32],
     *   limit[],
     */
    public void testCountFieldWithFilter() {
        var plan = plannerOptimizer.plan("from test | where emp_no > 10040 | stats c = count(emp_no)", IS_SV_STATS);
        var stat = (EsStatsQueryExec.BasicStat) queryStatsFor(plan);
        assertThat(stat.type(), is(StatsType.COUNT));
        // The filter leaves only rows with a single emp_no, so the rows are counted and there is no need to check that it exists
        assertThat(stat.query(), is(nullValue()));
    }

    /**
     * Expects
     * LimitExec[1000[INTEGER]]
     * \_AggregateExec[[],[COUNT(salary{f}#20) AS c],FINAL,null]
     *   \_ExchangeExec[[count{r}#25, seen{r}#26],true]
     *     \_EsStatsQueryExec[test], stats[Stat[name=salary, type=COUNT, query={
     *   "exists" : {
     *     "field" : "salary",
     *     "boost" : 1.0
     *   }
     */
    public void testCountFieldWithEval() {
        var plan = plannerOptimizer.plan("""
              from test | eval s = salary | rename s as sr | eval hidden_s = sr | rename emp_no as e | where e < 10050
            | stats c = count(hidden_s)
            """, IS_SV_STATS);

        var limit = as(plan, LimitExec.class);
        var agg = as(limit.child(), AggregateExec.class);
        var exg = as(agg.child(), ExchangeExec.class);
        var esStatsQuery = as(exg.child(), EsStatsQueryExec.class);

        assertThat(esStatsQuery.limit(), is(nullValue()));
        assertThat(Expressions.names(esStatsQuery.output()), contains("$$c$count", "$$c$seen"));
        var stat = as(esStatsQuery.stat(), EsStatsQueryExec.BasicStat.class);
        assertThat(stat.query(), is(existsQuery("salary")));
    }

    // optimized doesn't know yet how to push down count over field
    public void testCountOneFieldWithFilter() {
        String query = """
            from test
            | where salary > 1000
            | stats c = count(salary)
            """;
        var plan = plannerOptimizer.plan(query, IS_SV_STATS);

        var limit = as(plan, LimitExec.class);
        var agg = as(limit.child(), AggregateExec.class);
        assertThat(agg.getMode(), is(FINAL));
        assertThat(Expressions.names(agg.aggregates()), contains("c"));
        var exchange = as(agg.child(), ExchangeExec.class);
        var esStatsQuery = as(exchange.child(), EsStatsQueryExec.class);
        assertThat(esStatsQuery.limit(), is(nullValue()));
        assertThat(Expressions.names(esStatsQuery.output()), contains("$$c$count", "$$c$seen"));
        var stat = as(esStatsQuery.stat(), EsStatsQueryExec.BasicStat.class);
        Source source = new Source(2, 8, "salary > 1000");
        // The filter leaves only rows with a single salary, so the rows are counted and there is no need to check that it exists
        assertThat(stat.query(), is(nullValue()));
        var expected = wrapWithSingleQuery(query, unscore(rangeQuery("salary").gt(1000)), "salary", source);
        assertThat(esStatsQuery.query().toString(), is(expected.toString()));
    }

    // optimized doesn't know yet how to push down count over field
    public void testCountOneFieldWithFilterAndLimit() {
        var plan = plannerOptimizer.plan("""
            from test
            | where salary > 1000
            | limit 10
            | stats c = count(salary)
            """, IS_SV_STATS);
        assertThat(plan.anyMatch(EsQueryExec.class::isInstance), is(true));
    }

    public void testCountPushdownForSvAndMvFields() throws IOException {
        String properties = EsqlTestUtils.loadUtf8TextFile("/index/mappings/mapping-basic.json");
        String mapping = "{\"mappings\": " + properties + "}";

        String query = """
            from test
            | stats c = count(salary)
            """;

        PhysicalPlan plan;

        List<List<String>> docsCasesWithoutPushdown = List.of(
            // No pushdown yet in case of MVs
            List.of("{ \"salary\" : [1,2] }"),
            List.of("{ \"salary\" : [1,2] }", "{ \"salary\" : null}")
        );
        for (List<String> docs : docsCasesWithoutPushdown) {
            plan = planWithMappingAndDocs(query, mapping, docs);
            // No EsSatsQueryExec as leaf of the plan.
            assertThat(plan.anyMatch(EsQueryExec.class::isInstance), is(true));
        }

        // Cases where we can push this down as a COUNT(*) since there are only SVs
        List<List<String>> docsCasesWithPushdown = List.of(List.of(), List.of("{ \"salary\" : 1 }"), List.of("{ \"salary\": null }"));
        for (List<String> docs : docsCasesWithPushdown) {
            plan = planWithMappingAndDocs(query, mapping, docs);

            Holder<EsStatsQueryExec> leaf = new Holder<>();
            plan.forEachDown(p -> {
                if (p instanceof EsStatsQueryExec s) {
                    leaf.set(s);
                }
            });

            String expectedStats = """
                BasicStat[name=salary, type=COUNT, query={
                  "exists" : {
                    "field" : "salary",
                    "boost" : 1.0
                  }
                }]""";
            assertNotNull(leaf.get());
            assertThat(leaf.get().stat().toString(), equalTo(expectedStats));
        }
    }

    /**
     * Keyword MV field: isSingleValueLeaf has a false positive when terms.size() == terms.getDocCount().
     * See SearchContextStats.isSingleValueLeaf(MappedFieldType, LeafReader, String) where this check was wrong for KeywordFieldType.
     *
     * doc1: first_name=["A","B"]
     * doc2: first_name=["A"]
     * segment has terms.size()=2, getDocCount()=2 which wrongly reported the field as being single-valued.
     */
    public void testCountPushDownFor_SpecificDistributionOfMVValues() throws IOException {
        String properties = EsqlTestUtils.loadUtf8TextFile("/index/mappings/mapping-basic.json");
        String mapping = "{\"mappings\": " + properties + "}";
        String keywordQuery = """
            from test
            | stats c = count(first_name)
            """;
        List<List<String>> keywordMvCasesWithoutPushdown = List.of(
            List.of("{ \"first_name\" : [\"A\", \"B\"] }", "{ \"first_name\" : [\"A\"] }")
        );

        PhysicalPlan plan;
        for (List<String> docs : keywordMvCasesWithoutPushdown) {
            plan = planWithMappingAndDocs(keywordQuery, mapping, docs);
            // No EsSatsQueryExec as leaf of the plan.
            assertThat(plan.anyMatch(EsQueryExec.class::isInstance), is(true));
        }
    }

    private PhysicalPlan planWithMappingAndDocs(String query, String mapping, List<String> docs) throws IOException {
        MapperService mapperService = createMapperService(mapping);
        List<ParsedDocument> parsedDocs = docs.stream().map(d -> mapperService.documentMapper().parse(source(d))).toList();

        Holder<PhysicalPlan> plan = new Holder<>(null);
        withLuceneIndex(mapperService, indexWriter -> {
            for (ParsedDocument parsedDoc : parsedDocs) {
                indexWriter.addDocument(parsedDoc.rootDoc());
            }
        }, directoryReader -> {
            IndexSearcher searcher = newSearcher(directoryReader);
            SearchExecutionContext ctx = createSearchExecutionContext(mapperService, searcher);
            plan.set(plannerOptimizer.plan(query, SearchContextStats.from(List.of(ctx))));
        });

        return plan.get();
    }

    // optimizer doesn't know yet how to break down different multi count
    public void testCountMultipleFieldsWithFilter() {
        var plan = plannerOptimizer.plan("""
            from test
            | where salary > 1000 and emp_no > 10010
            | stats cs = count(salary), ce = count(emp_no)
            """, IS_SV_STATS);
        // The filter leaves only rows with a single salary and a single emp_no, so both count the rows: one count, pushed down
        assertThat(plan.anyMatch(EsQueryExec.class::isInstance), is(false));
        assertThat(plan.anyMatch(EsStatsQueryExec.class::isInstance), is(true));
    }

    public void testAnotherCountAllWithFilter() {
        String query = """
            from test
            | where emp_no > 10010
            | stats c = count()
            """;
        var plan = plannerOptimizer.plan(query, IS_SV_STATS);

        var limit = as(plan, LimitExec.class);
        var agg = as(limit.child(), AggregateExec.class);
        assertThat(agg.getMode(), is(FINAL));
        assertThat(Expressions.names(agg.aggregates()), contains("c"));
        var exchange = as(agg.child(), ExchangeExec.class);
        var esStatsQuery = as(exchange.child(), EsStatsQueryExec.class);
        assertThat(esStatsQuery.limit(), is(nullValue()));
        assertThat(Expressions.names(esStatsQuery.output()), contains("$$c$count", "$$c$seen"));
        var source = ((SingleValueQuery.Builder) esStatsQuery.query()).source();
        var expected = wrapWithSingleQuery(query, unscore(rangeQuery("emp_no").gt(10010)), "emp_no", source);
        assertThat(expected.toString(), is(esStatsQuery.query().toString()));
    }

    // optimizer doesn't know yet how to normalize and deduplicate cout(*), count(), count(1) etc.
    public void testMultiCountAllWithFilter() {
        var plan = plannerOptimizer.plan("""
            from test
            | where emp_no > 10010
            | stats c = count(), call = count(*), c_literal = count(1)
            """, IS_SV_STATS);
        assertThat(plan.anyMatch(EsQueryExec.class::isInstance), is(true));
    }

    @SuppressWarnings("unchecked")
    public void testSingleCountWithStatsFilter() {
        // an optimizer that filters out the ExtractAggregateCommonFilter rule
        var logicalOptimizer = new LogicalPlanOptimizer(unboundLogicalOptimizerContext()) {
            @Override
            protected List<Batch<LogicalPlan>> batches() {
                var oldBatches = super.batches();
                List<Batch<LogicalPlan>> newBatches = new ArrayList<>(oldBatches.size());
                for (var batch : oldBatches) {
                    List<Rule<?, LogicalPlan>> rules = new ArrayList<>(List.of(batch.rules()));
                    rules.removeIf(r -> r instanceof ExtractAggregateCommonFilter);
                    newBatches.add(batch.with(rules.toArray(Rule[]::new)));
                }
                return newBatches;
            }
        };
        var analyzer = makeAnalyzer("mapping-default.json");
        var plannerOptimizer = new TestPlannerOptimizer(config, analyzer, logicalOptimizer);
        var plan = plannerOptimizer.plan("""
            from test
            | stats c = count(hire_date) where emp_no < 10042
            """, IS_SV_STATS);

        var limit = as(plan, LimitExec.class);
        var agg = as(limit.child(), AggregateExec.class);
        assertThat(agg.getMode(), is(FINAL));
        var exchange = as(agg.child(), ExchangeExec.class);
        var esStatsQuery = as(exchange.child(), EsStatsQueryExec.class);

        Function<String, String> compact = s -> s.replaceAll("\\s+", "");
        assertThat(compact.apply(esStatsQuery.query().toString()), is(compact.apply("""
            {
                "bool": {
                    "must": [
                        {
                            "exists": {
                                "field": "hire_date",
                                "boost": 0.0
                            }
                        },
                        {
                            "esql_single_value": {
                                "field": "emp_no",
                                "next": {
                                    "range": {
                                        "emp_no": {
                                            "lt": 10042,
                                            "boost": 0.0
                                        }
                                    }
                                },
                                "source": "emp_no < 10042@2:36"
                            }
                        }
                    ],
                    "boost": 1.0
                }
            }
            """)));
    }

    // optimizer doesn't know yet how to break down different multi count
    public void testCountFieldsAndAllWithFilter() {
        var plan = plannerOptimizer.plan("""
            from test
            | where emp_no > 10010
            | stats c = count(), cs = count(salary), ce = count(emp_no)
            """, IS_SV_STATS);
        assertThat(plan.anyMatch(EsQueryExec.class::isInstance), is(true));
    }

    /**
     * Expecting
     * LimitExec[1000[INTEGER]]
     * \_AggregateExec[[],[COUNT([2a][KEYWORD]) AS c],FINAL,null]
     *   \_ExchangeExec[[count{r}#14, seen{r}#15],true]
     *     \_LocalSourceExec[[c{r}#3],[LongVectorBlock[vector=ConstantLongVector[positions=1, value=0]]]]
     */
    public void testLocalAggOptimizedToLocalRelation() {
        var stats = new TestSearchStats() {
            @Override
            public boolean exists(FieldAttribute.FieldName field) {
                return "emp_no".equals(field.string()) == false;
            }
        };

        var plan = plannerOptimizer.plan("""
            from test
            | where emp_no > 10010
            | stats c = count()
            """, stats);

        var limit = as(plan, LimitExec.class);
        var agg = as(limit.child(), AggregateExec.class);
        assertThat(agg.getMode(), is(FINAL));
        assertThat(Expressions.names(agg.aggregates()), contains("c"));
        var exchange = as(agg.child(), ExchangeExec.class);
        assertThat(exchange.inBetweenAggs(), is(true));
        var localSource = as(exchange.child(), LocalSourceExec.class);
        assertThat(Expressions.names(localSource.output()), contains("$$c$count", "$$c$seen"));
    }

    /**
     * Expects
     * LimitExec[1000[INTEGER]]
     * \_ExchangeExec[[],false]
     *   \_ProjectExec[[_meta_field{f}#9, emp_no{f}#3, first_name{f}#4, gender{f}#5, job{f}#10, job.raw{f}#11, languages{f}#6, last_n
     * ame{f}#7, long_noidx{f}#12, salary{f}#8]]
     *     \_FieldExtractExec[_meta_field{f}#9, emp_no{f}#3, first_name{f}#4, gen..]
     *       \_EsQueryExec[test], query[{"exists":{"field":"emp_no","boost":1.0}}][_doc{f}#13], limit[1000], sort[] estimatedRowSize[324]
     */
    public void testIsNotNullPushdownFilter() {
        var plan = plannerOptimizer.plan("from test | where emp_no is not null");

        var limit = as(plan, LimitExec.class);
        var exchange = as(limit.child(), ExchangeExec.class);
        var project = as(exchange.child(), ProjectExec.class);
        var field = as(project.child(), FieldExtractExec.class);
        var query = as(field.child(), EsQueryExec.class);
        assertThat(as(query.limit(), Literal.class).value(), is(1000));
        var expected = unscore(existsQuery("emp_no"));
        assertThat(query.query().toString(), is(expected.toString()));
    }

    /**
     * Expects
     *
     * LimitExec[1000[INTEGER]]
     * \_ExchangeExec[[],false]
     *   \_ProjectExec[[_meta_field{f}#9, emp_no{f}#3, first_name{f}#4, gender{f}#5, job{f}#10, job.raw{f}#11, languages{f}#6, last_n
     * ame{f}#7, long_noidx{f}#12, salary{f}#8]]
     *     \_FieldExtractExec[_meta_field{f}#9, emp_no{f}#3, first_name{f}#4, gen..]
     *       \_EsQueryExec[test], query[{"bool":{"must_not":[{"exists":{"field":"emp_no","boost":1.0}}],"boost":1.0}}][_doc{f}#13],
     *         limit[1000], sort[] estimatedRowSize[324]
     */
    public void testIsNullPushdownFilter() {
        var plan = plannerOptimizer.plan("from test | where emp_no is null");

        var limit = as(plan, LimitExec.class);
        var exchange = as(limit.child(), ExchangeExec.class);
        var project = as(exchange.child(), ProjectExec.class);
        var field = as(project.child(), FieldExtractExec.class);
        var query = as(field.child(), EsQueryExec.class);
        assertThat(as(query.limit(), Literal.class).value(), is(1000));
        var expected = unscore(boolQuery().mustNot(unscore(existsQuery("emp_no"))));
        assertThat(query.query().toString(), is(expected.toString()));
    }

    public void testScoreEqualsIsNotPushedToSource() {
        assertScoreFilterNotPushedToSource("_score == 0.5");
    }

    public void testScoreNotEqualsIsNotPushedToSource() {
        assertScoreFilterNotPushedToSource("_score != 0.5");
    }

    public void testScoreInIsNotPushedToSource() {
        assertScoreFilterNotPushedToSource("_score in (0.5, 1.5)");
    }

    public void testScoreRangeIsNotPushedToSource() {
        assertScoreFilterNotPushedToSource("_score >= 0.5 and _score <= 1.5");
    }

    /**
     * {@code _score} is not an indexed field, so a filter on it has no Lucene query to push down to: it must stay
     * in a {@link FilterExec} and be evaluated on the computed score.
     */
    private void assertScoreFilterNotPushedToSource(String condition) {
        var plan = plannerOptimizer.plan("from test metadata _score | where " + condition);

        assertThat(plan.collect(FilterExec.class), hasSize(1));
        var queries = plan.collect(EsQueryExec.class);
        assertThat(queries, hasSize(1));
        assertThat(String.valueOf(queries.get(0).query()), not(containsString("\"_score\"")));
    }

    /**
     * Expects
     *
     * LimitExec[500[INTEGER]]
     * \_AggregateExec[[],[COUNT(gender{f}#7) AS count(gender)],FINAL,null]
     *   \_ExchangeExec[[count{r}#15, seen{r}#16],true]
     *     \_AggregateExec[[],[COUNT(gender{f}#7) AS count(gender)],PARTIAL,8]
     *       \_FieldExtractExec[gender{f}#7]
     *         \_EsQueryExec[test], query[{"exists":{"field":"gender","boost":1.0}}][_doc{f}#17], limit[], sort[] estimatedRowSize[54]
     */
    public void testIsNotNull_TextField_Pushdown() {
        String textField = randomFrom("gender", "job");
        // The fields may be multivalued, so count() cannot be pushed down as a stats query.
        var plan = plannerOptimizer.plan(
            String.format(Locale.ROOT, "from test | where %s is not null | stats count(%s)", textField, textField),
            new TestSearchStats(true, true)
        );

        var limit = as(plan, LimitExec.class);
        var finalAgg = as(limit.child(), AggregateExec.class);
        var exchange = as(finalAgg.child(), ExchangeExec.class);
        var partialAgg = as(exchange.child(), AggregateExec.class);
        var fieldExtract = as(partialAgg.child(), FieldExtractExec.class);
        var query = as(fieldExtract.child(), EsQueryExec.class);
        var expected = unscore(existsQuery(textField));
        assertThat(query.query().toString(), is(expected.toString()));
    }

    /**
     * mv_in_range over an indexed numeric field pushes a bare (any-value) range query to Lucene and drops the FilterExec
     * entirely (YES): the range matches exactly what the evaluator computes for a numeric field, so no row-level recheck
     * is needed. The range is not wrapped in a SingleValueQuery — any-value semantics are exactly what a bare range gives.
     */
    public void testMvInRangePushdown() {
        var plan = plannerOptimizer.plan("from test | where mv_in_range(salary, 25000, 30000)");
        assertThat(plan.anyMatch(FilterExec.class::isInstance), is(false));
        var expected = unscore(rangeQuery("salary").from(25000, true).to(30000, true));
        assertThat(pushedQuery(plan).toString(), equalTo(expected.toString()));
    }

    /**
     * NOT mv_in_range over an exact type (integral, keyword, ip, version) pushes must_not(range) and drops the
     * FilterExec (YES) — sound because the pushed range is exact, so negating it in Lucene is exact too.
     */
    public void testMvInRangeNotPushdown() {
        var plan = plannerOptimizer.plan("from test | where not mv_in_range(salary, 25000, 30000)");
        assertThat(plan.anyMatch(FilterExec.class::isInstance), is(false));
        var expected = unscore(boolQuery().mustNot(unscore(rangeQuery("salary").from(25000, true).to(30000, true))));
        assertThat(pushedQuery(plan).toString(), equalTo(expected.toString()));

        var planner = plannerOptimizer.withAnalyzer(makeAnalyzer("mapping-all-types.json"));
        var kw = planner.plan("from test | where not mv_in_range(keyword, \"a\", \"m\")", IS_SV_STATS);
        assertThat(kw.anyMatch(FilterExec.class::isInstance), is(false));
        assertThat(
            pushedQuery(kw).toString(),
            equalTo(unscore(boolQuery().mustNot(unscore(rangeQuery("keyword").from("a", true).to("m", true)))).toString())
        );

        var ip = planner.plan("from test | where not mv_in_range(ip, \"1.1.1.1\"::ip, \"2.2.2.2\"::ip)", IS_SV_STATS);
        assertThat(ip.anyMatch(FilterExec.class::isInstance), is(false));
        assertThat(
            pushedQuery(ip).toString(),
            equalTo(unscore(boolQuery().mustNot(unscore(rangeQuery("ip").from("1.1.1.1", true).to("2.2.2.2", true)))).toString())
        );

        var version = planner.plan("from test | where not mv_in_range(version, \"1.0.0\"::version, \"2.0.0\"::version)", IS_SV_STATS);
        assertThat(version.anyMatch(FilterExec.class::isInstance), is(false));
        assertThat(
            pushedQuery(version).toString(),
            equalTo(unscore(boolQuery().mustNot(unscore(rangeQuery("version").from("1.0.0", true).to("2.0.0", true)))).toString())
        );
    }

    /**
     * mv_in_range over a keyword field pushes an exact range and drops the FilterExec (YES): keyword's UTF-8
     * BytesRef order matches TermRangeQuery, so the pushed range is faithful and the filter can go.
     */
    public void testMvInRangeKeywordPushdown() {
        var plan = plannerOptimizer.plan("from test | where mv_in_range(first_name, \"a\", \"m\")");
        assertThat(plan.anyMatch(FilterExec.class::isInstance), is(false));
        var expected = unscore(rangeQuery("first_name").from("a", true).to("m", true));
        assertThat(pushedQuery(plan).toString(), equalTo(expected.toString()));
    }

    /**
     * A text field is never pushed: a Lucene range over analyzed tokens is not a whole-string comparison. {@code job}
     * has a {@code .raw} keyword subfield, so it is otherwise pushable — only the TEXT gate stops it. If text were
     * classified YES, FilterExec would drop and a token range would push (this assertion fails).
     */
    public void testMvInRangeTextNotPushed() {
        var plan = plannerOptimizer.plan("from test | where mv_in_range(job, \"a\", \"z\")");
        assertThat(plan.anyMatch(FilterExec.class::isInstance), is(true));
        assertThat(pushedQuery(plan), nullValue());
    }

    /**
     * A multivalued (or null) literal bound is never pushed: it has no well-defined range, so the predicate stays in
     * the FilterExec rather than pushing a degenerate range that RECHECK could not correct under negation.
     */
    public void testMvInRangeMultivaluedBoundNotPushed() {
        var plan = plannerOptimizer.plan("from test | where mv_in_range(salary, [25000, 26000], 30000)");
        assertThat(plan.anyMatch(FilterExec.class::isInstance), is(true));
        assertThat(pushedQuery(plan), nullValue());
    }

    /**
     * A date field is a YES type too — it drops the FilterExec and pins the date path through Range's per-type bound
     * formatting, which the integer plan tests above do not exercise.
     */
    public void testMvInRangeDatePushdown() {
        var plan = plannerOptimizer.plan("from test | where mv_in_range(hire_date, \"2020-01-01\"::datetime, \"2021-01-01\"::datetime)");
        assertThat(plan.anyMatch(FilterExec.class::isInstance), is(false));
        var expected = unscore(
            rangeQuery("hire_date").from("2020-01-01T00:00:00.000Z", true)
                .to("2021-01-01T00:00:00.000Z", true)
                .format("strict_date_optional_time")
        );
        assertThat(pushedQuery(plan).toString(), equalTo(expected.toString()));
    }

    /** long, date_nanos and unsigned_long are YES types with no recheck net, so pin their per-type pushed-range shape. */
    public void testMvInRangeYesTypeFormatting() {
        var planner = plannerOptimizer.withAnalyzer(makeAnalyzer("mapping-all-types.json"));
        var lng = planner.plan("from test | where mv_in_range(long, 10::long, 20::long)", IS_SV_STATS);
        assertThat(lng.anyMatch(FilterExec.class::isInstance), is(false));
        assertThat(pushedQuery(lng).toString(), equalTo(unscore(rangeQuery("long").from(10, true).to(20, true)).toString()));

        var dn = planner.plan(
            "from test | where mv_in_range(date_nanos, \"2020-01-01\"::date_nanos, \"2021-01-01\"::date_nanos)",
            IS_SV_STATS
        );
        assertThat(dn.anyMatch(FilterExec.class::isInstance), is(false));
        var expectedDn = unscore(
            rangeQuery("date_nanos").from("2020-01-01T00:00:00.000Z", true)
                .to("2021-01-01T00:00:00.000Z", true)
                .format("strict_date_optional_time_nanos")
        );
        assertThat(pushedQuery(dn).toString(), equalTo(expectedDn.toString()));

        var ul = planner.plan("from test | where mv_in_range(unsigned_long, 10::unsigned_long, 20::unsigned_long)", IS_SV_STATS);
        assertThat(ul.anyMatch(FilterExec.class::isInstance), is(false));
        var expectedUl = unscore(rangeQuery("unsigned_long").from(10, true).to(20, true));
        assertThat(pushedQuery(ul).toString(), equalTo(expectedUl.toString()));
    }

    /**
     * Double-family fields stay RECHECK, never YES: float/half_float/scaled_float all widen to DataType.DOUBLE, so the
     * pushed range can be evaluated at reduced precision (the mapper rounds the bound to float/scaled precision) while the
     * evaluator compares full doubles. Those roundings only over-match, so the range stays a superset and the retained
     * evaluator re-checks the surfaced documents to drop the false positives — the FilterExec stays for exactly that.
     */
    public void testMvInRangeDoubleRecheck() {
        var planner = plannerOptimizer.withAnalyzer(makeAnalyzer("mapping-all-types.json"));
        for (var field : List.of("double", "float", "half_float", "scaled_float")) {
            var plan = planner.plan("from test | where mv_in_range(" + field + ", 1.0, 2.0)", IS_SV_STATS);
            assertThat("field " + field + " must RECHECK (retain the FilterExec)", plan.anyMatch(FilterExec.class::isInstance), is(true));
            assertThat("field " + field + " must still push a range pre-filter", pushedQuery(plan), is(not(nullValue())));
        }
    }

    /** ip and version push an exact range and drop the FilterExec (YES) — same byte-faithful encoding as keyword. */
    public void testMvInRangeIpVersionPushdown() {
        var planner = plannerOptimizer.withAnalyzer(makeAnalyzer("mapping-all-types.json"));
        var ip = planner.plan("from test | where mv_in_range(ip, \"1.1.1.1\"::ip, \"2.2.2.2\"::ip)", IS_SV_STATS);
        assertThat(ip.anyMatch(FilterExec.class::isInstance), is(false));
        assertThat(pushedQuery(ip).toString(), equalTo(unscore(rangeQuery("ip").from("1.1.1.1", true).to("2.2.2.2", true)).toString()));

        var version = planner.plan("from test | where mv_in_range(version, \"1.0.0\"::version, \"2.0.0\"::version)", IS_SV_STATS);
        assertThat(version.anyMatch(FilterExec.class::isInstance), is(false));
        assertThat(
            pushedQuery(version).toString(),
            equalTo(unscore(rangeQuery("version").from("1.0.0", true).to("2.0.0", true)).toString())
        );
    }

    /**
     * NOT of a DOUBLE-family mv_in_range (double / float / half_float / scaled_float) is not pushed at all. The range is
     * a superset (reduced-precision mappers round bounds outward), so must_not(range) would drop true matches and the
     * retained recheck can't restore them — the whole predicate stays a filter (NO). Contrast the exact YES types
     * (integral, keyword, ip, version), whose NOT pushes must_not(range) (testMvInRangeNotPushdown).
     */
    public void testMvInRangeNotRecheckTypeNotPushed() {
        var planner = plannerOptimizer.withAnalyzer(makeAnalyzer("mapping-all-types.json"));
        for (var field : List.of("double", "float", "half_float", "scaled_float")) {
            var plan = planner.plan("from test | where not mv_in_range(" + field + ", 1.0, 2.0)", IS_SV_STATS);
            assertThat("NOT over " + field + " must retain the filter", plan.anyMatch(FilterExec.class::isInstance), is(true));
            assertThat("NOT over " + field + " must not push a range", pushedQuery(plan), is(nullValue()));
        }
    }

    /**
     * Exclusive bounds via the options map. For an exact type the pushed range carries the exact exclusive endpoints
     * (gt/lt) and the FilterExec is still dropped (YES). For DOUBLE the range is only a pre-filter, so the exclusive
     * flags are NOT pushed — the range stays inclusive (a true superset, avoiding the inward rounding a reduced-precision
     * mapper would apply to an exclusive bound) and the retained evaluator applies the exclusivity. (A zero double lower
     * bound is widened outward to -0.0 to keep both signed zeros in the superset.)
     */
    public void testMvInRangeExclusivePushdown() {
        var lower = plannerOptimizer.plan("from test | where mv_in_range(salary, 25000, 30000, {\"include_lower\": false})");
        assertThat(lower.anyMatch(FilterExec.class::isInstance), is(false));
        assertThat(pushedQuery(lower).toString(), equalTo(unscore(rangeQuery("salary").from(25000, false).to(30000, true)).toString()));

        var both = plannerOptimizer.plan(
            "from test | where mv_in_range(salary, 25000, 30000, {\"include_lower\": false, \"include_upper\": false})"
        );
        assertThat(both.anyMatch(FilterExec.class::isInstance), is(false));
        assertThat(pushedQuery(both).toString(), equalTo(unscore(rangeQuery("salary").from(25000, false).to(30000, false)).toString()));

        // DOUBLE RECHECK: the exclusive flags stay in the retained evaluator; the pushed range is the inclusive superset.
        var dbl = plannerOptimizer.withAnalyzer(makeAnalyzer("mapping-all-types.json"))
            .plan("from test | where mv_in_range(double, 0.0, 1.0, {\"include_lower\": false, \"include_upper\": false})", IS_SV_STATS);
        assertThat(dbl.anyMatch(FilterExec.class::isInstance), is(true));
        assertThat(pushedQuery(dbl).toString(), equalTo(unscore(rangeQuery("double").from(-0.0, true).to(1.0, true)).toString()));

        // Keyword is YES: exclusive endpoints push exactly and the FilterExec drops.
        var kw = plannerOptimizer.withAnalyzer(makeAnalyzer("mapping-all-types.json"))
            .plan("from test | where mv_in_range(keyword, \"a\", \"m\", {\"include_lower\": false})", IS_SV_STATS);
        assertThat(kw.anyMatch(FilterExec.class::isInstance), is(false));
        assertThat(pushedQuery(kw).toString(), equalTo(unscore(rangeQuery("keyword").from("a", false).to("m", true)).toString()));

        // ip and version exclusive bounds push exactly too.
        var planner = plannerOptimizer.withAnalyzer(makeAnalyzer("mapping-all-types.json"));
        var ip = planner.plan(
            "from test | where mv_in_range(ip, \"1.1.1.1\"::ip, \"2.2.2.2\"::ip, {\"include_upper\": false})",
            IS_SV_STATS
        );
        assertThat(ip.anyMatch(FilterExec.class::isInstance), is(false));
        assertThat(pushedQuery(ip).toString(), equalTo(unscore(rangeQuery("ip").from("1.1.1.1", true).to("2.2.2.2", false)).toString()));

        var version = planner.plan(
            "from test | where mv_in_range(version, \"1.0.0\"::version, \"2.0.0\"::version, {\"include_lower\": false})",
            IS_SV_STATS
        );
        assertThat(version.anyMatch(FilterExec.class::isInstance), is(false));
        assertThat(
            pushedQuery(version).toString(),
            equalTo(unscore(rangeQuery("version").from("1.0.0", false).to("2.0.0", true)).toString())
        );
    }

    /**
     * Pins why the double family cannot be promoted with ip/version/keyword: a float-mapped field with a double bound
     * that is not exactly representable as float. The float mapper rounds the bound when building the Lucene range, so
     * the pushed query over-matches relative to the evaluator's full-double comparison — the FilterExec (recheck) stays,
     * and NOT cannot be pushed.
     */
    public void testMvInRangeFloatBoundaryRecheck() {
        var planner = plannerOptimizer.withAnalyzer(makeAnalyzer("mapping-all-types.json"));
        // 1.0000001 lies between 1.0f and Math.nextUp(1.0f); the float mapper rounds the lower bound, over-matching.
        String bound = "1.0000001";
        var plan = planner.plan("from test | where mv_in_range(float, " + bound + ", 2.0)", IS_SV_STATS);
        assertThat(plan.anyMatch(FilterExec.class::isInstance), is(true));
        assertThat(pushedQuery(plan), is(not(nullValue())));

        var notPlan = planner.plan("from test | where not mv_in_range(float, " + bound + ", 2.0)", IS_SV_STATS);
        assertThat(notPlan.anyMatch(FilterExec.class::isInstance), is(true));
        assertThat(pushedQuery(notPlan), is(nullValue()));
    }

    /**
     * mv_greater over an indexed numeric field pushes a bare one-sided range and drops the FilterExec (YES). The bare
     * form is exclusive ({@code gt}); {@code include_bound: true} pushes {@code gte}.
     */
    public void testMvGreaterPushdown() {
        var plan = plannerOptimizer.plan("from test | where mv_greater(salary, 25000)");
        assertThat(plan.anyMatch(FilterExec.class::isInstance), is(false));
        assertThat(pushedQuery(plan).toString(), equalTo(unscore(rangeQuery("salary").from(25000, false)).toString()));

        var inclusive = plannerOptimizer.plan("from test | where mv_greater(salary, 25000, {\"include_bound\": true})");
        assertThat(inclusive.anyMatch(FilterExec.class::isInstance), is(false));
        assertThat(pushedQuery(inclusive).toString(), equalTo(unscore(rangeQuery("salary").from(25000, true)).toString()));
    }

    /** NOT mv_greater over a numeric field pushes must_not(range) and drops the FilterExec (YES). */
    public void testMvGreaterNotPushdown() {
        var plan = plannerOptimizer.plan("from test | where not mv_greater(salary, 25000)");
        assertThat(plan.anyMatch(FilterExec.class::isInstance), is(false));
        var expected = unscore(boolQuery().mustNot(unscore(rangeQuery("salary").from(25000, false))));
        assertThat(pushedQuery(plan).toString(), equalTo(expected.toString()));
    }

    /** mv_greater over keyword/ip/version is YES: drop FilterExec and push the real exclusivity. */
    public void testMvGreaterKeywordIpVersionPushdown() {
        var plan = plannerOptimizer.plan("from test | where mv_greater(first_name, \"m\")");
        assertThat(plan.anyMatch(FilterExec.class::isInstance), is(false));
        assertThat(pushedQuery(plan).toString(), equalTo(unscore(rangeQuery("first_name").from("m", false)).toString()));

        var planner = plannerOptimizer.withAnalyzer(makeAnalyzer("mapping-all-types.json"));
        var ip = planner.plan("from test | where mv_greater(ip, \"1.1.1.1\"::ip)", IS_SV_STATS);
        assertThat(ip.anyMatch(FilterExec.class::isInstance), is(false));
        assertThat(pushedQuery(ip).toString(), equalTo(unscore(rangeQuery("ip").from("1.1.1.1", false)).toString()));

        var version = planner.plan("from test | where mv_greater(version, \"1.0.0\"::version)", IS_SV_STATS);
        assertThat(version.anyMatch(FilterExec.class::isInstance), is(false));
        assertThat(pushedQuery(version).toString(), equalTo(unscore(rangeQuery("version").from("1.0.0", false)).toString()));
    }

    /** A text field is never pushed for mv_greater. */
    public void testMvGreaterTextNotPushed() {
        var plan = plannerOptimizer.plan("from test | where mv_greater(job, \"a\")");
        assertThat(plan.anyMatch(FilterExec.class::isInstance), is(true));
        assertThat(pushedQuery(plan), nullValue());
    }

    /** A multivalued literal bound is never pushed for mv_greater. */
    public void testMvGreaterMultivaluedBoundNotPushed() {
        var plan = plannerOptimizer.plan("from test | where mv_greater(salary, [25000, 26000])");
        assertThat(plan.anyMatch(FilterExec.class::isInstance), is(true));
        assertThat(pushedQuery(plan), nullValue());
    }

    /** mv_greater over a date field is YES and pins the date formatting path. */
    public void testMvGreaterDatePushdown() {
        var plan = plannerOptimizer.plan("from test | where mv_greater(hire_date, \"2020-01-01\"::datetime)");
        assertThat(plan.anyMatch(FilterExec.class::isInstance), is(false));
        var expected = unscore(rangeQuery("hire_date").from("2020-01-01T00:00:00.000Z", false).format("strict_date_optional_time"));
        assertThat(pushedQuery(plan).toString(), equalTo(expected.toString()));
    }

    /**
     * mv_less over an indexed numeric field pushes a bare one-sided upper range and drops the FilterExec (YES).
     */
    public void testMvLessPushdown() {
        var plan = plannerOptimizer.plan("from test | where mv_less(salary, 30000)");
        assertThat(plan.anyMatch(FilterExec.class::isInstance), is(false));
        assertThat(pushedQuery(plan).toString(), equalTo(unscore(rangeQuery("salary").to(30000, false)).toString()));

        var inclusive = plannerOptimizer.plan("from test | where mv_less(salary, 30000, {\"include_bound\": true})");
        assertThat(inclusive.anyMatch(FilterExec.class::isInstance), is(false));
        assertThat(pushedQuery(inclusive).toString(), equalTo(unscore(rangeQuery("salary").to(30000, true)).toString()));
    }

    /** NOT mv_less over a numeric field pushes must_not(range) and drops the FilterExec (YES). */
    public void testMvLessNotPushdown() {
        var plan = plannerOptimizer.plan("from test | where not mv_less(salary, 30000)");
        assertThat(plan.anyMatch(FilterExec.class::isInstance), is(false));
        var expected = unscore(boolQuery().mustNot(unscore(rangeQuery("salary").to(30000, false))));
        assertThat(pushedQuery(plan).toString(), equalTo(expected.toString()));
    }

    /** mv_less over keyword/ip/version is YES: drop FilterExec and push the real exclusivity. */
    public void testMvLessKeywordIpVersionPushdown() {
        var plan = plannerOptimizer.plan("from test | where mv_less(first_name, \"m\")");
        assertThat(plan.anyMatch(FilterExec.class::isInstance), is(false));
        assertThat(pushedQuery(plan).toString(), equalTo(unscore(rangeQuery("first_name").to("m", false)).toString()));

        var planner = plannerOptimizer.withAnalyzer(makeAnalyzer("mapping-all-types.json"));
        var ip = planner.plan("from test | where mv_less(ip, \"2.2.2.2\"::ip)", IS_SV_STATS);
        assertThat(ip.anyMatch(FilterExec.class::isInstance), is(false));
        assertThat(pushedQuery(ip).toString(), equalTo(unscore(rangeQuery("ip").to("2.2.2.2", false)).toString()));

        var version = planner.plan("from test | where mv_less(version, \"2.0.0\"::version)", IS_SV_STATS);
        assertThat(version.anyMatch(FilterExec.class::isInstance), is(false));
        assertThat(pushedQuery(version).toString(), equalTo(unscore(rangeQuery("version").to("2.0.0", false)).toString()));
    }

    /** A text field is never pushed for mv_less. */
    public void testMvLessTextNotPushed() {
        var plan = plannerOptimizer.plan("from test | where mv_less(job, \"a\")");
        assertThat(plan.anyMatch(FilterExec.class::isInstance), is(true));
        assertThat(pushedQuery(plan), nullValue());
    }

    /** A multivalued literal bound is never pushed for mv_less. */
    public void testMvLessMultivaluedBoundNotPushed() {
        var plan = plannerOptimizer.plan("from test | where mv_less(salary, [25000, 26000])");
        assertThat(plan.anyMatch(FilterExec.class::isInstance), is(true));
        assertThat(pushedQuery(plan), nullValue());
    }

    /** mv_less over a date field is YES and pins the date formatting path. */
    public void testMvLessDatePushdown() {
        var plan = plannerOptimizer.plan("from test | where mv_less(hire_date, \"2021-01-01\"::datetime)");
        assertThat(plan.anyMatch(FilterExec.class::isInstance), is(false));
        var expected = unscore(rangeQuery("hire_date").to("2021-01-01T00:00:00.000Z", false).format("strict_date_optional_time"));
        assertThat(pushedQuery(plan).toString(), equalTo(expected.toString()));
    }

    /**
     * NOT over exact byte-encoded types pushes must_not(range). Keyword/ip/version share the YES path with
     * integral types (see testMvGreaterNotPushdown); only the double family stays RECHECK and unpushed under NOT.
     */
    public void testMvGreaterNotExactBytesRefPushdown() {
        var planner = plannerOptimizer.withAnalyzer(makeAnalyzer("mapping-all-types.json"));
        var kw = planner.plan("from test | where not mv_greater(keyword, \"m\")", IS_SV_STATS);
        assertThat(kw.anyMatch(FilterExec.class::isInstance), is(false));
        assertThat(
            pushedQuery(kw).toString(),
            equalTo(unscore(boolQuery().mustNot(unscore(rangeQuery("keyword").from("m", false)))).toString())
        );

        var ip = planner.plan("from test | where not mv_greater(ip, \"1.1.1.1\"::ip)", IS_SV_STATS);
        assertThat(ip.anyMatch(FilterExec.class::isInstance), is(false));
        assertThat(
            pushedQuery(ip).toString(),
            equalTo(unscore(boolQuery().mustNot(unscore(rangeQuery("ip").from("1.1.1.1", false)))).toString())
        );
    }

    /** NOT of a RECHECK-typed (double-family) mv_greater is not pushed at all. */
    public void testMvGreaterNotRecheckTypeNotPushed() {
        var planner = plannerOptimizer.withAnalyzer(makeAnalyzer("mapping-all-types.json"));
        for (var field : List.of("double", "float", "half_float", "scaled_float")) {
            var plan = planner.plan("from test | where not mv_greater(" + field + ", 1.0)", IS_SV_STATS);
            assertThat("NOT over " + field + " must retain the filter", plan.anyMatch(FilterExec.class::isInstance), is(true));
            assertThat("NOT over " + field + " must not push a range", pushedQuery(plan), is(nullValue()));
        }
    }

    /** NOT over exact byte-encoded types for mv_less pushes must_not(range). */
    public void testMvLessNotExactBytesRefPushdown() {
        var planner = plannerOptimizer.withAnalyzer(makeAnalyzer("mapping-all-types.json"));
        var kw = planner.plan("from test | where not mv_less(keyword, \"m\")", IS_SV_STATS);
        assertThat(kw.anyMatch(FilterExec.class::isInstance), is(false));
        assertThat(
            pushedQuery(kw).toString(),
            equalTo(unscore(boolQuery().mustNot(unscore(rangeQuery("keyword").to("m", false)))).toString())
        );

        var ip = planner.plan("from test | where not mv_less(ip, \"2.2.2.2\"::ip)", IS_SV_STATS);
        assertThat(ip.anyMatch(FilterExec.class::isInstance), is(false));
        assertThat(
            pushedQuery(ip).toString(),
            equalTo(unscore(boolQuery().mustNot(unscore(rangeQuery("ip").to("2.2.2.2", false)))).toString())
        );
    }

    /** NOT of a RECHECK-typed (double-family) mv_less is not pushed at all. */
    public void testMvLessNotRecheckTypeNotPushed() {
        var planner = plannerOptimizer.withAnalyzer(makeAnalyzer("mapping-all-types.json"));
        for (var field : List.of("double", "float", "half_float", "scaled_float")) {
            var plan = planner.plan("from test | where not mv_less(" + field + ", 1.0)", IS_SV_STATS);
            assertThat("NOT over " + field + " must retain the filter", plan.anyMatch(FilterExec.class::isInstance), is(true));
            assertThat("NOT over " + field + " must not push a range", pushedQuery(plan), is(nullValue()));
        }
    }

    /**
     * Exclusive vs inclusive push for RECHECK doubles: exclusivity stays in the evaluator; the pushed range is the
     * inclusive superset, and a zero lower bound is widened outward to -0.0.
     */
    public void testMvGreaterDoubleRecheckInclusiveSuperset() {
        var plan = plannerOptimizer.withAnalyzer(makeAnalyzer("mapping-all-types.json"))
            .plan("from test | where mv_greater(double, 0.0)", IS_SV_STATS);
        assertThat(plan.anyMatch(FilterExec.class::isInstance), is(true));
        assertThat(pushedQuery(plan).toString(), equalTo(unscore(rangeQuery("double").from(-0.0, true)).toString()));
    }

    /**
     * RECHECK doubles for mv_less: exclusivity stays in the evaluator; the pushed range is the inclusive
     * superset, and a zero upper bound stays +0.0 (widened outward on the less side).
     */
    public void testMvLessDoubleRecheckInclusiveSuperset() {
        var plan = plannerOptimizer.withAnalyzer(makeAnalyzer("mapping-all-types.json"))
            .plan("from test | where mv_less(double, 0.0)", IS_SV_STATS);
        assertThat(plan.anyMatch(FilterExec.class::isInstance), is(true));
        assertThat(pushedQuery(plan).toString(), equalTo(unscore(rangeQuery("double").to(0.0, true)).toString()));
    }

    /**
     * mv_like over an indexed keyword field pushes a BARE wildcard query and drops the FilterExec entirely (YES).
     * The bare query is the predicate: a Lucene wildcard query already matches a document when any of the field's
     * terms matches. Critically it is NOT wrapped in SingleValueQuery — that wrap is what scalar LIKE gets
     * (see PhysicalPlanOptimizerTests#testLikePushdown), and it would match only single-valued documents, which is
     * the exact bug mv_like exists to fix.
     */
    public void testMvLikePushdown() {
        var plan = plannerOptimizer.plan("from test | where mv_like(first_name, \"Ann*\")");
        assertThat(plan.anyMatch(FilterExec.class::isInstance), is(false));
        var query = pushedQuery(plan);
        assertThat(query, instanceOf(WildcardQueryBuilder.class));
        assertThat(query.toString(), equalTo(unscore(wildcardQuery("first_name", "Ann*")).toString()));
    }

    /**
     * NOT mv_like pushes must_not(wildcard) and drops the FilterExec — sound because the pushed query is exact, so
     * negating it in Lucene is exact too. A document with no value for the field has no matching term, so it survives
     * the must_not, which is what the two-valued contract requires.
     */
    public void testMvLikeNotPushdown() {
        var plan = plannerOptimizer.plan("from test | where not mv_like(first_name, \"Ann*\")");
        assertThat(plan.anyMatch(FilterExec.class::isInstance), is(false));
        var expected = unscore(boolQuery().mustNot(unscore(wildcardQuery("first_name", "Ann*"))));
        assertThat(pushedQuery(plan).toString(), equalTo(expected.toString()));
    }

    /**
     * A text field is not pushed at all, even though `job` carries an exact `.raw` subfield: the subfield's
     * ignore_above hole would make the pushed query under-match relative to the evaluator. The FilterExec stays,
     * so the NO fallback is asserted rather than assumed.
     */
    public void testMvLikeTextNotPushed() {
        var plan = plannerOptimizer.plan("from test | where mv_like(job, \"Ann*\")");
        assertThat(plan.anyMatch(FilterExec.class::isInstance), is(true));
        assertThat(pushedQuery(plan), not(instanceOf(WildcardQueryBuilder.class)));
    }

    /**
     * The empty pattern is deliberately NOT pushed. The evaluator maps it to Automata.makeEmptyString() so it matches a
     * value that is the empty string (agreeing with LIKE), but a Lucene wildcard query built from an empty pattern
     * matches no term, so pushing it would drop those documents. The FilterExec is retained and the evaluator answers.
     * The pushed-vs-evaluator differential in EsqlActionIT is what surfaced this.
     */
    public void testMvLikeEmptyPatternNotPushed() {
        var plan = plannerOptimizer.plan("from test | where mv_like(first_name, \"\")");
        assertThat(plan.anyMatch(FilterExec.class::isInstance), is(true));
        assertThat(pushedQuery(plan), not(instanceOf(WildcardQueryBuilder.class)));
    }

    /**
     * mv_rlike pushes a BARE regexp query for the same reason mv_like pushes a bare wildcard: a Lucene regexp query is
     * existential over the field's terms, so it is the predicate rather than an approximation of it. Not wrapped in
     * SingleValueQuery, and the FilterExec is dropped.
     */
    public void testMvRLikePushdown() {
        var plan = plannerOptimizer.plan("from test | where mv_rlike(first_name, \"Ann.*\")");
        assertThat(plan.anyMatch(FilterExec.class::isInstance), is(false));
        var query = pushedQuery(plan);
        assertThat(query, instanceOf(RegexpQueryBuilder.class));
        assertThat(query.toString(), equalTo(unscore(regexpQuery("first_name", "Ann.*")).toString()));
    }

    /** NOT mv_rlike pushes must_not(regexp) and drops the FilterExec — exact, as the positive form is exact. */
    public void testMvRLikeNotPushdown() {
        var plan = plannerOptimizer.plan("from test | where not mv_rlike(first_name, \"Ann.*\")");
        assertThat(plan.anyMatch(FilterExec.class::isInstance), is(false));
        var expected = unscore(boolQuery().mustNot(unscore(regexpQuery("first_name", "Ann.*"))));
        assertThat(pushedQuery(plan).toString(), equalTo(expected.toString()));
    }

    /**
     * A text field is not pushed for mv_rlike either, for the same reason as mv_like: the exact subfield's ignore_above
     * hole would make the pushed query under-match. Without this, deleting the TEXT gate in MvRegexMatch.translatable
     * would silently push a wrong-answer RegexpQuery against job.raw with no red test.
     */
    public void testMvRLikeTextNotPushed() {
        var plan = plannerOptimizer.plan("from test | where mv_rlike(job, \"Ann.*\")");
        assertThat(plan.anyMatch(FilterExec.class::isInstance), is(true));
        assertThat(pushedQuery(plan), not(instanceOf(RegexpQueryBuilder.class)));
    }

    /**
     * A calculated (non-FieldAttribute) argument cannot push — isPushableFieldAttribute requires a FieldAttribute. The
     * FilterExec is retained and the evaluator answers.
     */
    public void testMvLikeCalculatedFieldNotPushed() {
        var plan = plannerOptimizer.plan("from test | eval f = concat(first_name, \"x\") | where mv_like(f, \"Ann*\")");
        assertThat(plan.anyMatch(FilterExec.class::isInstance), is(true));
        assertThat(pushedQuery(plan), not(instanceOf(WildcardQueryBuilder.class)));
    }

    /**
     * Pins the premise of the pushed-vs-evaluator differential in EsqlActionIT. That differential compares
     * {@code WHERE mv_like(v, p)} (pushed) against {@code EVAL x = mv_like(v, p) | WHERE x} (evaluated), and it only
     * proves anything if the second form does NOT push. This is that exact shape — a reference attribute over a plain
     * field, not a calculated field — and it must retain the FilterExec. If a future optimizer inlined the single-use
     * eval alias into the filter, both differential arms would push, the differential would compare pushed against
     * pushed, and this test is what goes red first.
     */
    public void testMvLikeEvalReferenceNotPushed() {
        var plan = plannerOptimizer.plan("from test | eval x = mv_like(first_name, \"Ann*\") | where x");
        assertThat(plan.anyMatch(FilterExec.class::isInstance), is(true));
        assertThat(pushedQuery(plan), not(instanceOf(WildcardQueryBuilder.class)));
    }

    /**
     * mv_rlike DOES push the empty pattern, the one case where the two functions diverge: RegExp("") accepts exactly the
     * empty string and a Lucene RegexpQuery("") matches the empty-string term, so pushed and evaluator agree (unlike
     * mv_like's empty wildcard, which matches no term — see testMvLikeEmptyPatternNotPushed). Pinning both sides makes
     * the deliberate asymmetry deletion-proof.
     */
    public void testMvRLikeEmptyPatternPushdown() {
        var plan = plannerOptimizer.plan("from test | where mv_rlike(first_name, \"\")");
        assertThat(plan.anyMatch(FilterExec.class::isInstance), is(false));
        assertThat(pushedQuery(plan), instanceOf(RegexpQueryBuilder.class));
        assertThat(pushedQuery(plan).toString(), equalTo(unscore(regexpQuery("first_name", "")).toString()));
    }

    /**
     * A {@code text} field whose index holds no exact form of its value is pushable where its own values answer the
     * query. {@code gender} is such a field: text with no keyword sub-field.
     */
    public void testLikeOverAFieldsOwnValues() {
        var stats = new TestConfigurableSearchStats().include(TestConfigurableSearchStats.Config.VALUE_QUERIES, "gender");
        var plan = plannerOptimizer.plan("from test | where gender like \"F*\"", stats);
        assertThat(plan.anyMatch(FilterExec.class::isInstance), is(false));
        var query = pushedQuery(plan);
        assertThat(query, instanceOf(SingleValueQuery.Builder.class));
        var inner = ((SingleValueQuery.Builder) query).next();
        assertThat(inner, instanceOf(WildcardQueryBuilder.class));
        // Named as it stands - there is no exact sub-field to name - and asking for the value, not its tokens.
        assertThat(((WildcardQueryBuilder) inner).fieldName(), equalTo("gender"));
    }

    /** The same field keeping no values has nothing to answer with, so the filter stays where it was. */
    public void testLikeWithoutValuesIsNotPushed() {
        var plan = plannerOptimizer.plan("from test | where gender like \"F*\"", new TestConfigurableSearchStats());
        assertThat(plan.anyMatch(FilterExec.class::isInstance), is(true));
    }

    /** A field with an exact sub-field names that sub-field. */
    public void testLikeStillPrefersAnExactSubfield() {
        var stats = new TestConfigurableSearchStats().include(TestConfigurableSearchStats.Config.VALUE_QUERIES, "job");
        var plan = plannerOptimizer.plan("from test | where job like \"Ann*\"", stats);
        assertThat(plan.anyMatch(FilterExec.class::isInstance), is(false));
        var inner = ((SingleValueQuery.Builder) pushedQuery(plan)).next();
        assertThat(((WildcardQueryBuilder) inner).fieldName(), equalTo("job.raw"));
    }

    /** STARTS_WITH, ENDS_WITH and CONTAINS ask the same question of the value, so they travel the same way. */
    public void testTheOtherPatternsOverAFieldsOwnValues() {
        var stats = new TestConfigurableSearchStats().include(TestConfigurableSearchStats.Config.VALUE_QUERIES, "gender");
        for (String where : List.of("starts_with(gender, \"F\")", "ends_with(gender, \"e\")", "contains(gender, \"em\")")) {
            var plan = plannerOptimizer.plan("from test | where " + where, stats);
            assertThat(where, plan.anyMatch(FilterExec.class::isInstance), is(false));
            var inner = ((SingleValueQuery.Builder) pushedQuery(plan)).next();
            assertThat(where, inner, instanceOf(WildcardQueryBuilder.class));
            assertThat(where, ((WildcardQueryBuilder) inner).fieldName(), equalTo("gender"));
        }
    }

    /**
     * RLIKE, equality, IN and the string comparisons answer over the value too, and travel as the expression that
     * builds the query on the shard - the field type says there how its values are framed.
     */
    public void testTheRestOfTheFamilyOverAFieldsOwnValues() {
        var stats = new TestConfigurableSearchStats().include(TestConfigurableSearchStats.Config.VALUE_QUERIES, "gender");
        for (String where : List.of(
            "gender rlike \"F.*\"",
            "gender == \"F\"",
            "gender in (\"F\", \"M\")",
            "gender > \"F\"",
            "gender <= \"M\""
        )) {
            var plan = plannerOptimizer.plan("from test | where " + where, stats);
            assertThat(where, plan.anyMatch(FilterExec.class::isInstance), is(false));
            var inner = ((SingleValueQuery.Builder) pushedQuery(plan)).next();
            assertThat(where, inner, instanceOf(ExpressionQueryBuilder.class));
            assertThat(where, ((ExpressionQueryBuilder) inner).fieldName(), equalTo("gender"));
        }
    }

    /** An inequality is the same query, negated by the one that wraps it. */
    public void testNotEqualsOverAFieldsOwnValues() {
        var stats = new TestConfigurableSearchStats().include(TestConfigurableSearchStats.Config.VALUE_QUERIES, "gender");
        var plan = plannerOptimizer.plan("from test | where gender != \"F\"", stats);
        assertThat(plan.anyMatch(FilterExec.class::isInstance), is(false));
        var inner = ((SingleValueQuery.Builder) pushedQuery(plan)).next();
        assertThat(inner, instanceOf(BoolQueryBuilder.class));
        var mustNot = ((BoolQueryBuilder) inner).mustNot();
        assertThat(mustNot, hasSize(1));
        assertThat(mustNot.get(0), instanceOf(ExpressionQueryBuilder.class));
    }

    /**
     * A PromQL label regex is RE2, which a regexp query would read as Lucene syntax, so it travels as the expression and
     * builds its automaton on the shard.
     */
    public void testPromqlLabelRegexPushesAsExpression() {
        assumeTrue("requires PROMQL command", EsqlCapabilities.Cap.PROMQL_COMMAND_V0.isEnabled());
        var plan = plannerOptimizerTimeSeries.plan(
            "PROMQL index=k8s step=1h result=(sum(rate(network.total_bytes_in{pod=~\"(?i)a.*b\"}[1h])))"
        );
        var queries = expressionQueries(plan.collect(EsQueryExec.class).getFirst().query());
        assertThat(queries, hasSize(1));
        assertThat(queries.getFirst().fieldName(), equalTo("pod"));
        var re2Like = as(queries.getFirst().getExpression(), Re2Like.class);
        assertThat(re2Like.pattern().pattern(), equalTo("(?i)a.*b"));
    }

    private static List<ExpressionQueryBuilder> expressionQueries(QueryBuilder query) {
        return switch (query) {
            case ExpressionQueryBuilder expression -> List.of(expression);
            case SingleValueQuery.Builder singleValue -> expressionQueries(singleValue.next());
            case BoolQueryBuilder bool -> Stream.of(bool.must(), bool.filter(), bool.should(), bool.mustNot())
                .flatMap(List::stream)
                .flatMap(clause -> expressionQueries(clause).stream())
                .toList();
            case null, default -> List.of();
        };
    }

    /** Without values none of them is pushed. */
    public void testTheRestOfTheFamilyWithoutValuesIsNotPushed() {
        for (String where : List.of("gender rlike \"F.*\"", "gender == \"F\"", "gender in (\"F\", \"M\")", "gender > \"F\"")) {
            var plan = plannerOptimizer.plan("from test | where " + where, new TestConfigurableSearchStats());
            assertThat(where, plan.anyMatch(FilterExec.class::isInstance), is(true));
        }
    }

    private static QueryBuilder pushedQuery(PhysicalPlan plan) {
        var esQueryExec = (EsQueryExec) plan.collectLeaves()
            .stream()
            .filter(EsQueryExec.class::isInstance)
            .findFirst()
            .orElseThrow(() -> new AssertionError("no EsQueryExec leaf in plan"));
        return esQueryExec.query();
    }

    /**
     * Expects
     * LimitExec[1000[INTEGER]]
     * \_ExchangeExec[[],false]
     *   \_ProjectExec[[_meta_field{f}#9, emp_no{f}#3, first_name{f}#4, gender{f}#5, job{f}#10, job.raw{f}#11, languages{f}#6, last_n
     *     ame{f}#7, long_noidx{f}#12, salary{f}#8]]
     *     \_FieldExtractExec[_meta_field{f}#9, emp_no{f}#3, first_name{f}#4, gen..]
     *       \_EsQueryExec[test], query[{"bool":{"must_not":[{"exists":{"field":"gender","boost":1.0}}],"boost":1.0}}]
     *         [_doc{f}#13], limit[1000], sort[] estimatedRowSize[324]
     */
    public void testIsNull_TextField_Pushdown() {
        String textField = randomFrom("gender", "job");
        var plan = plannerOptimizer.plan(String.format(Locale.ROOT, "from test | where %s is null", textField, textField));

        var limit = as(plan, LimitExec.class);
        var exchange = as(limit.child(), ExchangeExec.class);
        var project = as(exchange.child(), ProjectExec.class);
        var fieldExtract = as(project.child(), FieldExtractExec.class);
        var query = as(fieldExtract.child(), EsQueryExec.class);
        var expected = unscore(boolQuery().mustNot(unscore(existsQuery(textField))));
        assertThat(query.query().toString(), is(expected.toString()));
    }

    /**
     * count(x) adds an implicit "exists(x)" filter in the pushed down query
     * This test checks this "exists" doesn't clash with the "is null" pushdown on the text field.
     * In this particular query, "exists(x)" and "x is null" cancel each other out.
     *
     * Expects
     *
     * LimitExec[1000[INTEGER]]
     * \_AggregateExec[[],[COUNT(job{f}#19) AS c],FINAL,8]
     *   \_ExchangeExec[[count{r}#22, seen{r}#23],true]
     *     \_LocalSourceExec[[count{r}#22, seen{r}#23],[LongVectorBlock[vector=ConstantLongVector[positions=1, value=0]], BooleanVectorBlock
     * [vector=ConstantBooleanVector[positions=1, value=true]]]]
     */
    public void testIsNull_TextField_Pushdown_WithCount() {
        var plan = plannerOptimizer.plan("""
              from test
              | eval filtered_job = job, count_job = job
              | where filtered_job IS NULL
              | stats c = COUNT(count_job)
            """, IS_SV_STATS);

        var limit = as(plan, LimitExec.class);
        var agg = as(limit.child(), AggregateExec.class);
        var exg = as(agg.child(), ExchangeExec.class);
        as(exg.child(), LocalSourceExec.class);
    }

    /**
     * count(x) adds an implicit "exists(x)" filter in the pushed down query.
     * This test checks this "exists" doesn't clash with the "is null" pushdown on the text field.
     * In this particular query, "exists(x)" and "x is not null" go hand in hand and the query is pushed down to Lucene.
     *
     * Expects
     *
     * LimitExec[1000[INTEGER]]
     * \_AggregateExec[[],[COUNT(job{f}#19) AS c],FINAL,8]
     *   \_ExchangeExec[[count{r}#22, seen{r}#23],true]
     *     \_EsStatsQueryExec[test], stats[Stat[name=job, type=COUNT, query={
     *   "exists" : {
     *     "field" : "job",
     *     "boost" : 1.0
     *   }
     * }]]], query[{"exists":{"field":"job","boost":1.0}}][count{r}#25, seen{r}#26], limit[],
     */
    public void testIsNotNull_TextField_Pushdown_WithCount() {
        var plan = plannerOptimizer.plan("""
              from test
              | eval filtered_job = job, count_job = job
              | where filtered_job IS NOT NULL
              | stats c = COUNT(count_job)
            """, IS_SV_STATS);

        var limit = as(plan, LimitExec.class);
        var agg = as(limit.child(), AggregateExec.class);
        var exg = as(agg.child(), ExchangeExec.class);
        var esStatsQuery = as(exg.child(), EsStatsQueryExec.class);
        assertThat(esStatsQuery.limit(), is(nullValue()));
        assertThat(Expressions.names(esStatsQuery.output()), contains("$$c$count", "$$c$seen"));
        var stat = as(esStatsQuery.stat(), EsStatsQueryExec.BasicStat.class);
        assertThat(stat.query(), is(existsQuery("job")));
    }

    private record OutOfRangeTestCase(String fieldName, String tooLow, String tooHigh) {};

    private static final String LT = "<";
    private static final String LTE = "<=";
    private static final String GT = ">";
    private static final String GTE = ">=";
    private static final String EQ = "==";
    private static final String NEQ = "!=";

    public void testOutOfRangeFilterPushdown() {
        var allTypeMappingAnalyzer = makeAnalyzer("mapping-all-types.json");

        String largerThanInteger = String.valueOf(randomLongBetween(Integer.MAX_VALUE + 1L, Long.MAX_VALUE));
        String smallerThanInteger = String.valueOf(randomLongBetween(Long.MIN_VALUE, Integer.MIN_VALUE - 1L));

        // These values are already out of bounds for longs due to rounding errors.
        double longLowerBoundExclusive = (double) Long.MIN_VALUE;
        double longUpperBoundExclusive = (double) Long.MAX_VALUE;
        String largerThanLong = String.valueOf(randomDoubleBetween(longUpperBoundExclusive, Double.MAX_VALUE, true));
        String smallerThanLong = String.valueOf(randomDoubleBetween(-Double.MAX_VALUE, longLowerBoundExclusive, true));

        List<OutOfRangeTestCase> cases = List.of(
            new OutOfRangeTestCase("byte", smallerThanInteger, largerThanInteger),
            new OutOfRangeTestCase("short", smallerThanInteger, largerThanInteger),
            new OutOfRangeTestCase("integer", smallerThanInteger, largerThanInteger),
            new OutOfRangeTestCase("long", smallerThanLong, largerThanLong)
            // TODO: add unsigned_long https://github.com/elastic/elasticsearch/issues/102935
        );

        for (OutOfRangeTestCase testCase : cases) {
            List<String> trueForSingleValuesPredicates = List.of(
                LT + testCase.tooHigh,
                LTE + testCase.tooHigh,
                GT + testCase.tooLow,
                GTE + testCase.tooLow,
                NEQ + testCase.tooHigh,
                NEQ + testCase.tooLow
            );
            List<String> alwaysFalsePredicates = List.of(
                LT + testCase.tooLow,
                LTE + testCase.tooLow,
                GT + testCase.tooHigh,
                GTE + testCase.tooHigh,
                EQ + testCase.tooHigh,
                EQ + testCase.tooLow
            );

            for (String truePredicate : trueForSingleValuesPredicates) {
                String comparison = testCase.fieldName + truePredicate;
                var query = "from test | where " + comparison;
                Source expectedSource = new Source(1, 18, comparison);

                logger.info("Query: " + query);
                EsQueryExec actualQueryExec = doTestOutOfRangeFilterPushdown(query, allTypeMappingAnalyzer);

                assertThat(actualQueryExec.query(), is(instanceOf(SingleValueQuery.Builder.class)));
                var actualLuceneQuery = (SingleValueQuery.Builder) actualQueryExec.query();
                assertThat(actualLuceneQuery.field(), equalTo(testCase.fieldName));
                assertThat(actualLuceneQuery.source(), equalTo(expectedSource));

                assertThat(actualLuceneQuery.next(), equalTo(unscore(matchAllQuery())));
            }

            for (String falsePredicate : alwaysFalsePredicates) {
                String comparison = testCase.fieldName + falsePredicate;
                var query = "from test | where " + comparison;
                Source expectedSource = new Source(1, 18, comparison);

                EsQueryExec actualQueryExec = doTestOutOfRangeFilterPushdown(query, allTypeMappingAnalyzer);

                assertThat(actualQueryExec.query(), is(instanceOf(SingleValueQuery.Builder.class)));
                var actualLuceneQuery = (SingleValueQuery.Builder) actualQueryExec.query();
                assertThat(actualLuceneQuery.field(), equalTo(testCase.fieldName));
                assertThat(actualLuceneQuery.source(), equalTo(expectedSource));

                var expectedInnerQuery = unscore(boolQuery().mustNot(unscore(matchAllQuery())));
                assertThat(actualLuceneQuery.next(), equalTo(expectedInnerQuery));
            }
        }
    }

    public void testOutOfRangeFilterPushdownWithFloatAndHalfFloat() {
        var allTypeMappingAnalyzer = makeAnalyzer("mapping-all-types.json");

        String smallerThanFloat = String.valueOf(randomDoubleBetween(-Double.MAX_VALUE, -Float.MAX_VALUE - 1d, true));
        String largerThanFloat = String.valueOf(randomDoubleBetween(Float.MAX_VALUE + 1d, Double.MAX_VALUE, true));

        List<OutOfRangeTestCase> cases = List.of(
            new OutOfRangeTestCase("float", smallerThanFloat, largerThanFloat),
            new OutOfRangeTestCase("half_float", smallerThanFloat, largerThanFloat)
        );

        for (OutOfRangeTestCase testCase : cases) {
            for (var value : List.of(testCase.tooHigh, testCase.tooLow)) {
                for (String predicate : List.of(LT, LTE, GT, GTE, EQ, NEQ)) {
                    String comparison = testCase.fieldName + predicate + value;
                    var query = "from test | where " + comparison;

                    Source expectedSource = new Source(1, 18, comparison);

                    logger.info("Query: " + query);
                    EsQueryExec actualQueryExec = doTestOutOfRangeFilterPushdown(query, allTypeMappingAnalyzer);

                    assertThat(actualQueryExec.query(), is(instanceOf(SingleValueQuery.Builder.class)));
                    var actualLuceneQuery = (SingleValueQuery.Builder) actualQueryExec.query();
                    assertThat(actualLuceneQuery.field(), equalTo(testCase.fieldName));
                    assertThat(actualLuceneQuery.source(), equalTo(expectedSource));

                    QueryBuilder actualInnerLuceneQuery = actualLuceneQuery.next();

                    if (predicate.equals(EQ)) {
                        QueryBuilder expectedInnerQuery = unscore(termQuery(testCase.fieldName, Double.parseDouble(value)));
                        assertThat(actualInnerLuceneQuery, equalTo(expectedInnerQuery));
                    } else if (predicate.equals(NEQ)) {
                        double parsed = Double.parseDouble(value);
                        var bool = as(actualInnerLuceneQuery, BoolQueryBuilder.class);
                        assertThat(bool.should(), hasSize(2));
                        var lt = as(bool.should().get(0), RangeQueryBuilder.class);
                        assertThat(lt.fieldName(), equalTo(testCase.fieldName));
                        assertThat(lt.to(), equalTo(parsed));
                        assertThat(lt.includeUpper(), equalTo(false));
                        var gt = as(bool.should().get(1), RangeQueryBuilder.class);
                        assertThat(gt.fieldName(), equalTo(testCase.fieldName));
                        assertThat(gt.from(), equalTo(parsed));
                        assertThat(gt.includeLower(), equalTo(false));
                    } else { // one of LT, LTE, GT, GTE
                        assertTrue(actualInnerLuceneQuery instanceof RangeQueryBuilder);
                        assertThat(((RangeQueryBuilder) actualInnerLuceneQuery).fieldName(), equalTo(testCase.fieldName));
                    }
                }
            }
        }
    }

    /**
     * Expects e.g.
     * LimitExec[1000[INTEGER]]
     * \_ExchangeExec[[],false]
     *   \_ProjectExec[[!alias_integer, boolean{f}#190, byte{f}#191, constant_keyword-foo{f}#192, date{f}#193, double{f}#194, ...]]
     *     \_FieldExtractExec[!alias_integer, boolean{f}#190, byte{f}#191, consta..][]
     *       \_EsQueryExec[test], query[{"esql_single_value":{"field":"byte","next":{"match_all":{"boost":1.0}},...}}]
     */
    private EsQueryExec doTestOutOfRangeFilterPushdown(String query, Analyzer analyzer) {
        var plan = plannerOptimizer.withAnalyzer(analyzer).plan(query, EsqlTestUtils.TEST_SEARCH_STATS);

        var limit = as(plan, LimitExec.class);
        var exchange = as(limit.child(), ExchangeExec.class);
        var project = as(exchange.child(), ProjectExec.class);
        var fieldExtract = as(project.child(), FieldExtractExec.class);
        var luceneQuery = as(fieldExtract.child(), EsQueryExec.class);

        return luceneQuery;
    }

    /*
     * Expects
     * LimitExec[1000[INTEGER]]
     * \_ExchangeExec[[_meta_field{f}#8, emp_no{f}#2, first_name{f}#3, gender{f}#4, hire_date{f}#9, job{f}#10, job.raw{f}#11, langua
     * ges{f}#5, last_name{f}#6, long_noidx{f}#12, salary{f}#7],false]
     *   \_ProjectExec[[_meta_field{f}#8, emp_no{r}#2, first_name{r}#3, gender{f}#4, hire_date{f}#9, job{f}#10, job.raw{f}#11, langua
     * ges{f}#5, first_name{r}#3 AS last_name, long_noidx{f}#12, emp_no{r}#2 AS salary]]
     *     \_FieldExtractExec[_meta_field{f}#8, gender{f}#4, hire_date{f}#9, job{..]<[],[]>
     *       \_EvalExec[[null[INTEGER] AS emp_no, null[KEYWORD] AS first_name]]
     *         \_EsQueryExec[test], indexMode[standard], query[][_doc{f}#13], limit[1000], sort[] estimatedRowSize[278]
     */
    public void testMissingFieldsDoNotGetExtracted() {
        var stats = EsqlTestUtils.statsForMissingField("first_name", "last_name", "emp_no", "salary");

        var plan = plannerOptimizer.plan("from test", stats);
        var limit = as(plan, LimitExec.class);
        var exchange = as(limit.child(), ExchangeExec.class);
        var project = as(exchange.child(), ProjectExec.class);
        var projections = project.projections();
        assertThat(
            Expressions.names(projections),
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
        // emp_no
        assertThat(projections.get(1), instanceOf(ReferenceAttribute.class));
        // first_name
        assertThat(projections.get(2), instanceOf(ReferenceAttribute.class));

        // last_name --> first_name
        var nullAlias = Alias.unwrap(projections.get(8));
        assertThat(Expressions.name(nullAlias), is("first_name"));
        // salary --> emp_no
        nullAlias = Alias.unwrap(projections.get(10));
        assertThat(Expressions.name(nullAlias), is("emp_no"));
        // check field extraction is skipped and that evaled fields are not extracted anymore
        var field = as(project.child(), FieldExtractExec.class);
        var fields = field.attributesToExtract();
        assertThat(Expressions.names(fields), contains("_meta_field", "gender", "hire_date", "job", "job.raw", "languages", "long_noidx"));
    }

    /*
     * LimitExec[1000[INTEGER]]
     * \_AggregateExec[[language_code{r}#6],[COUNT(emp_no{f}#12,true[BOOLEAN]) AS c#11, language_code{r}#6],FINAL,[language_code{r}#6, $
     *      $c$count{r}#25, $$c$seen{r}#26],12]
     *   \_ExchangeExec[[language_code{r}#6, $$c$count{r}#25, $$c$seen{r}#26],true]
     *     \_AggregateExec[[languages{r}#15],[COUNT(emp_no{f}#12,true[BOOLEAN]) AS c#11, languages{r}#15 AS language_code#6],INITIAL,[langua
     *          ges{r}#15, $$c$count{r}#27, $$c$seen{r}#28],12]
     *       \_FieldExtractExec[emp_no{f}#12]<[],[]>
     *         \_EvalExec[[null[INTEGER] AS languages#15]]
     *           \_EsQueryExec[test], indexMode[standard], query[][_doc{f}#29], limit[], sort[] estimatedRowSize[12]
     */
    public void testMissingFieldsPurgesTheJoinLocally() {
        var stats = EsqlTestUtils.statsForMissingField("languages");

        var plan = plannerOptimizer.plan("""
            from test
            | keep emp_no, languages
            | rename languages AS language_code
            | lookup join languages_lookup ON language_code
            | stats c = count(emp_no) by language_code
            """, stats);

        var limit = as(plan, LimitExec.class);
        var agg = as(limit.child(), AggregateExec.class);
        assertThat(Expressions.names(agg.output()), contains("c", "language_code"));

        var exchange = as(agg.child(), ExchangeExec.class);
        agg = as(exchange.child(), AggregateExec.class);
        var extract = as(agg.child(), FieldExtractExec.class);
        var eval = as(extract.child(), EvalExec.class);
        var source = as(eval.child(), EsQueryExec.class);
    }

    /**
     * Expects
     * {@snippet lang="text":
     * LimitExec[1000[INTEGER],12]
     * \_AggregateExec[[languages{f}#22],[COUNT(emp_no{r}#32,true[BOOLEAN],PT0S[TIME_DURATION]) AS c#18, languages{f}#22 AS language_c
     * ode#8],FINAL,[languages{f}#22, $$c$count{r}#33, $$c$seen{r}#34],12]
     *   \_ExchangeExec[[languages{f}#22, $$c$count{r}#33, $$c$seen{r}#34],true]
     *     \_AggregateExec[[languages{r}#22],[COUNT(emp_no{r}#32,true[BOOLEAN],PT0S[TIME_DURATION]) AS c#18, languages{r}#22 AS language_c
     * ode#8],INITIAL,[languages{r}#22, $$c$count{r}#35, $$c$seen{r}#36],12]
     *       \_MvExpandExec[emp_no{f}#19,emp_no{r}#32]
     *         \_FieldExtractExec[emp_no{f}#19]<[],[]>
     *           \_EvalExec[[null[INTEGER] AS languages#22]]
     *             \_EsQueryExec[test], indexMode[standard], [_doc{f}#37], limit[], sort[] estimatedRowSize[12] queryBuilderAndTags
     *             [[QueryBuilderAndTags[query=null, tags=[]]]]
     * }
     */
    public void testMissingFieldsPurgesTheJoinLocallyThroughCommands() {
        var stats = EsqlTestUtils.statsForMissingField("languages");

        var plan = plannerOptimizer.plan("""
            from test
            | keep emp_no, languages, first_name
            | rename languages AS language_code
            | mv_expand emp_no
            | grok first_name "%{WORD:foo}"
            | lookup join languages_lookup ON language_code
            | stats c = count(emp_no) by language_code
            """, stats);

        var limit = as(plan, LimitExec.class);
        var agg = as(limit.child(), AggregateExec.class);
        assertThat(Expressions.names(agg.output()), contains("c", "language_code"));

        var exchange = as(agg.child(), ExchangeExec.class);
        agg = as(exchange.child(), AggregateExec.class);
        var mvExpand = as(agg.child(), MvExpandExec.class);
        var fieldExtract = as(mvExpand.child(), FieldExtractExec.class);
        var eval = as(fieldExtract.child(), EvalExec.class);
        var source = as(eval.child(), EsQueryExec.class);
    }

    /**
     * Expects
     * {@snippet lang="text":
     * LimitExec[1000[INTEGER],12]
     * \_AggregateExec[[language_code{r}#13],[COUNT(emp_no{r}#32,true[BOOLEAN],PT0S[TIME_DURATION]) AS c#18, language_code{r}#13],FINAL,
     * [language_code{r}#13, $$c$count{r}#33, $$c$seen{r}#34],12]
     *   \_ExchangeExec[[language_code{r}#13, $$c$count{r}#33, $$c$seen{r}#34],true]
     *     \_AggregateExec[[language_code{r}#13],[COUNT(emp_no{r}#32,true[BOOLEAN],PT0S[TIME_DURATION]) AS c#18, language_code{r}#13],INITI
     * AL,[language_code{r}#13, $$c$count{r}#35, $$c$seen{r}#36],12]
     *       \_LookupJoinExec[[language_code{r}#13],[language_code{f}#30],[],null]
     *         |_GrokExec[first_name{f}#20,Parser[pattern=%{NUMBER:language_code:int}, grok=org.elasticsearch.grok.Grok@271441f4],[languag
     * e_code{r}#13]]
     *         | \_FieldExtractExec[first_name{f}#20]<[],[]>
     *         |   \_MvExpandExec[emp_no{f}#19,emp_no{r}#32]
     *         |     \_FieldExtractExec[emp_no{f}#19]<[],[]>
     *         |       \_EsQueryExec[test], indexMode[standard], [_doc{f}#37], limit[], sort[] estimatedRowSize[62] queryBuilderAndTags
     *                  [[QueryBuilderAndTags[query=null, tags=[]]]]
     *         \_FragmentExec[filter=null, estimatedRowSize=0, reducer=[], fragment=[<>
     * EsRelation[languages_lookup][LOOKUP][language_code{f}#30]<>]]
     * }
     */
    public void testMissingFieldsNotPurgingTheJoinLocally() {
        var stats = EsqlTestUtils.statsForMissingField("languages");

        var plan = plannerOptimizer.plan("""
            from test
            | keep emp_no, languages, first_name
            | rename languages AS language_code
            | mv_expand emp_no
            | grok first_name "%{NUMBER:language_code:int}" // this reassigns language_code
            | lookup join languages_lookup ON language_code
            | stats c = count(emp_no) by language_code
            """, stats);

        var limit = as(plan, LimitExec.class);
        var agg = as(limit.child(), AggregateExec.class);
        assertThat(Expressions.names(agg.output()), contains("c", "language_code"));

        var exchange = as(agg.child(), ExchangeExec.class);
        agg = as(exchange.child(), AggregateExec.class);
        var join = as(agg.child(), LookupJoinExec.class);
        var grok = as(join.left(), GrokExec.class);
        var extract1 = as(grok.child(), FieldExtractExec.class);
        var mvExpand = as(extract1.child(), MvExpandExec.class);
        var extract2 = as(mvExpand.child(), FieldExtractExec.class);
        var source = as(extract2.child(), EsQueryExec.class);
        var right = as(join.right(), FragmentExec.class);
        var relation = as(right.fragment(), EsRelation.class);
    }

    /*
     * LimitExec[1000[INTEGER],62]
     * \_LookupJoinExec[[language_code{r}#6],[language_code{f}#23],[language_name{f}#24]]
     *   |_LimitExec[1000[INTEGER],12]
     *   | \_AggregateExec[[languages{f}#15],[COUNT(emp_no{f}#12,true[BOOLEAN]) AS c#10, languages{f}#15 AS language_code#6],FINAL,[language
     * s{f}#15, $$c$count{r}#25, $$c$seen{r}#26],62]
     *   |   \_ExchangeExec[[languages{f}#15, $$c$count{r}#25, $$c$seen{r}#26],true]
     *   |     \_AggregateExec[[languages{r}#15],[COUNT(emp_no{f}#12,true[BOOLEAN]) AS c#10, languages{r}#15 AS language_code#6],INITIAL,
     * [languages{r}#15, $$c$count{r}#27, $$c$seen{r}#28],12]
     * ges{r}#15, $$c$count{r}#27, $$c$seen{r}#28],12]
     *   |       \_FieldExtractExec[emp_no{f}#12]<[],[]>
     *   |         \_EvalExec[[null[INTEGER] AS languages#15]]
     *   |           \_EsQueryExec[test], indexMode[standard], [_doc{f}#29], limit[], sort[] estimatedRowSize[12]
     *  queryBuilderAndTags [[QueryBuilderAndTags{queryBuilder=[null], tags=[]}]]
     *   \_FragmentExec[filter=null, estimatedRowSize=0, reducer=[], fragment=[<>
     * EsRelation[languages_lookup][LOOKUP][language_code{f}#23, language_name{f}#24]<>]]
     */
    public void testMissingFieldsDoesNotPurgeTheJoinOnCoordinator() {
        var stats = EsqlTestUtils.statsForMissingField("languages");

        // same as the query above, but with the last two lines swapped, so that the join is no longer pushed to the data nodes
        var plan = plannerOptimizer.plan("""
            from test
            | keep emp_no, languages
            | rename languages AS language_code
            | stats c = count(emp_no) by language_code
            | lookup join languages_lookup ON language_code
            """, stats);

        var limit = as(plan, LimitExec.class);
        var join = as(limit.child(), LookupJoinExec.class);
        limit = as(join.left(), LimitExec.class);
        var agg = as(limit.child(), AggregateExec.class);
        var exchange = as(agg.child(), ExchangeExec.class);
        agg = as(exchange.child(), AggregateExec.class);
        var extract = as(agg.child(), FieldExtractExec.class);
        var eval = as(extract.child(), EvalExec.class);
        assertThat(eval.fields().size(), is(1));
        var alias = as(eval.fields().getFirst(), Alias.class);
        assertThat(alias.name(), is("languages"));
        var literal = as(alias.child(), Literal.class);
        assertNull(literal.value());
        var source = as(eval.child(), EsQueryExec.class);
        assertThat(source.indexPattern(), is("test"));
        assertThat(source.indexMode(), is(IndexMode.STANDARD));

        var right = as(join.right(), FragmentExec.class);
        var relation = as(right.fragment(), EsRelation.class);
        assertThat(relation.indexPattern(), is("languages_lookup"));
        assertThat(relation.indexMode(), is(IndexMode.LOOKUP));
    }

    /*
     Checks that match filters are pushed down to Lucene when using no casting, for example:
     WHERE first_name:"Anna")
     WHERE age:17
     WHERE salary:24.5
     */
    public void testSingleMatchOperatorFilterPushdownWithoutCasting() {
        checkMatchFunctionPushDown(
            (value, dataType) -> DataType.isString(dataType) ? "\"" + value + "\"" : value.toString(),
            value -> value,
            UNNECESSARY_CASTING_DATA_TYPES,
            MATCH_OPERATOR_QUERY
        );
    }

    /*
    Checks that match filters are pushed down to Lucene when using strings, for example:
    WHERE ip:"127.0.0.1"
    WHERE date:"2024-07-01"
    WHERE date:"8.17.1"
    */
    public void testSingleMatchOperatorFilterPushdownWithStringValues() {
        checkMatchFunctionPushDown(
            (value, dataType) -> "\"" + value + "\"",
            Object::toString,
            Match.FIELD_DATA_TYPES,
            MATCH_OPERATOR_QUERY
        );
    }

    /*
     Checks that match filters are pushed down to Lucene when using no casting, for example:
     WHERE match(first_name, "Anna")
     WHERE match(age, 17)
     WHERE match(salary, 24.5)
     */
    public void testSingleMatchFunctionFilterPushdownWithoutCasting() {
        checkMatchFunctionPushDown(
            (value, dataType) -> DataType.isString(dataType) ? "\"" + value + "\"" : value.toString(),
            value -> value,
            UNNECESSARY_CASTING_DATA_TYPES,
            MATCH_FUNCTION_QUERY
        );
    }

    /*
    Checks that match filters are pushed down to Lucene when using casting, for example:
    WHERE match(ip, "127.0.0.1"::IP)
    WHERE match(date, "2024-07-01"::DATETIME)
    WHERE match(date, "8.17.1"::VERSION)
    */
    public void testSingleMatchFunctionPushdownWithCasting() {
        checkMatchFunctionPushDown(
            LocalPhysicalPlanOptimizerTests::queryValueAsCasting,
            value -> value,
            Match.FIELD_DATA_TYPES,
            MATCH_FUNCTION_QUERY
        );
    }

    /*
    Checks that match filters are pushed down to Lucene when using strings, for example:
    WHERE match(ip, "127.0.0.1")
    WHERE match(date, "2024-07-01")
    WHERE match(date, "8.17.1")
    */
    public void testSingleMatchFunctionFilterPushdownWithStringValues() {
        checkMatchFunctionPushDown(
            (value, dataType) -> "\"" + value + "\"",
            Object::toString,
            Match.FIELD_DATA_TYPES,
            MATCH_FUNCTION_QUERY
        );
    }

    /**
     * Expects
     * LimitExec[1000[INTEGER]]
     * \_ExchangeExec[[],false]
     *   \_ProjectExec[[_meta_field{f}#9, emp_no{f}#3, first_name{f}#4, gender{f}#5, job{f}#10, job.raw{f}#11, languages{f}#6, last_n
     * ame{f}#7, long_noidx{f}#12, salary{f}#8]]
     *     \_FieldExtractExec[_meta_field{f}#9, emp_no{f}#3, first_name{f}#4, gen..]
     *       \_EsQueryExec[test], indexMode[standard], query[{"match":{"first_name":{"query":"Anna"}}}][_doc{f}#13], limit[1000], sort[]
     *       estimatedRowSize[324]
     */
    private void checkMatchFunctionPushDown(
        BiFunction<Object, DataType, String> queryValueProvider,
        Function<Object, Object> expectedValueProvider,
        Collection<DataType> fieldDataTypes,
        String queryFormat
    ) {
        var planner = plannerOptimizer.withAnalyzer(makeAnalyzer("mapping-all-types.json"));
        // Check for every possible query data type
        for (DataType fieldDataType : fieldDataTypes) {
            if (DataType.UNDER_CONSTRUCTION.contains(fieldDataType) || fieldDataType == NULL) {
                continue;
            }

            var queryValue = randomQueryValue(fieldDataType);

            String fieldName = fieldDataType == DataType.DATETIME ? "date" : fieldDataType.name().toLowerCase(Locale.ROOT);
            var esqlQuery = String.format(Locale.ROOT, queryFormat, fieldName, queryValueProvider.apply(queryValue, fieldDataType));

            try {
                var plan = planner.plan(esqlQuery, IS_SV_STATS);
                var limit = as(plan, LimitExec.class);
                var exchange = as(limit.child(), ExchangeExec.class);
                var project = as(exchange.child(), ProjectExec.class);
                var fieldExtract = as(project.child(), FieldExtractExec.class);
                var actualLuceneQuery = as(fieldExtract.child(), EsQueryExec.class).query();

                var expectedLuceneQuery = new MatchQueryBuilder(fieldName, expectedValueProvider.apply(queryValue)).lenient(true);
                assertThat("Unexpected match query for data type " + fieldDataType, actualLuceneQuery, equalTo(expectedLuceneQuery));
            } catch (ParsingException e) {
                fail("Error parsing ESQL query: " + esqlQuery + "\n" + e.getMessage());
            }
        }
    }

    private static Object randomQueryValue(DataType dataType) {
        return switch (dataType) {
            case BOOLEAN -> randomBoolean();
            case INTEGER -> randomInt();
            case LONG -> randomLong();
            case UNSIGNED_LONG -> randomBigInteger();
            case DATE_NANOS -> EsqlDataTypeConverter.nanoTimeToString(randomMillisUpToYear9999());
            case DATETIME -> EsqlDataTypeConverter.dateTimeToString(randomMillisUpToYear9999());
            case DOUBLE -> randomDouble();
            case KEYWORD -> randomAlphaOfLength(5);
            case IP -> NetworkAddress.format(randomIp(randomBoolean()));
            case TEXT -> randomAlphaOfLength(50);
            case VERSION -> VersionUtils.randomVersion().toString();
            default -> throw new IllegalArgumentException("Unexpected type: " + dataType);
        };
    }

    private static String queryValueAsCasting(Object value, DataType dataType) {
        if (value instanceof String) {
            value = "\"" + value + "\"";
        }
        return switch (dataType) {
            case VERSION -> value + "::VERSION";
            case IP -> value + "::IP";
            case DATETIME -> value + "::DATETIME";
            case DATE_NANOS -> value + "::DATE_NANOS";
            case INTEGER -> value + "::INTEGER";
            case LONG -> value + "::LONG";
            case BOOLEAN -> String.valueOf(value).toLowerCase(Locale.ROOT);
            case UNSIGNED_LONG -> "\"" + value + "\"::UNSIGNED_LONG";
            default -> value.toString();
        };
    }

    public void testMatchOptionsPushDown() {
        String query = """
            from test
            | where match(first_name, "Anna", {"fuzziness": "AUTO", "prefix_length": 3, "max_expansions": 10,
            "fuzzy_transpositions": false, "auto_generate_synonyms_phrase_query": true, "analyzer": "my_analyzer",
            "boost": 2.1, "minimum_should_match": 2, "operator": "AND"})
            """;
        var plan = plannerOptimizer.plan(query);

        var limit = as(plan, LimitExec.class);
        var exchange = as(limit.child(), ExchangeExec.class);
        var project = as(exchange.child(), ProjectExec.class);
        var fieldExtract = as(project.child(), FieldExtractExec.class);
        var actualLuceneQuery = as(fieldExtract.child(), EsQueryExec.class).query();

        Source filterSource = new Source(4, 8, "emp_no > 10000");
        var expectedLuceneQuery = new MatchQueryBuilder("first_name", "Anna").fuzziness(Fuzziness.AUTO)
            .prefixLength(3)
            .maxExpansions(10)
            .fuzzyTranspositions(false)
            .autoGenerateSynonymsPhraseQuery(true)
            .analyzer("my_analyzer")
            .boost(2.1f)
            .minimumShouldMatch("2")
            .operator(Operator.AND)
            .prefixLength(3)
            .lenient(true);
        assertThat(actualLuceneQuery.toString(), is(expectedLuceneQuery.toString()));
    }

    public void testQStrOptionsPushDown() {
        String query = """
            from test
            | where QSTR("first_name: Anna", {"allow_leading_wildcard": "true", "analyze_wildcard": "true",
            "analyzer": "auto", "auto_generate_synonyms_phrase_query": "false", "default_field": "test", "default_operator": "AND",
            "enable_position_increments": "true", "fuzziness": "auto", "fuzzy_max_expansions": 4, "fuzzy_prefix_length": 3,
            "fuzzy_transpositions": "true", "lenient": "false", "max_determinized_states": 10, "minimum_should_match": 3,
            "quote_analyzer": "q_analyzer", "quote_field_suffix": "q_field_suffix", "phrase_slop": 20, "rewrite": "fuzzy",
            "time_zone": "America/Los_Angeles"})
            """;
        var plan = plannerOptimizer.plan(query);

        AtomicReference<String> planStr = new AtomicReference<>();
        plan.forEachDown(EsQueryExec.class, result -> planStr.set(result.query().toString()));

        var expectedQStrQuery = new QueryStringQueryBuilder("first_name: Anna").allowLeadingWildcard(true)
            .analyzeWildcard(true)
            .analyzer("auto")
            .autoGenerateSynonymsPhraseQuery(false)
            .defaultField("test")
            .defaultOperator(Operator.fromString("AND"))
            .enablePositionIncrements(true)
            .fuzziness(Fuzziness.fromString("auto"))
            .fuzzyPrefixLength(3)
            .fuzzyMaxExpansions(4)
            .fuzzyTranspositions(true)
            .lenient(false)
            .maxDeterminizedStates(10)
            .minimumShouldMatch("3")
            .quoteAnalyzer("q_analyzer")
            .quoteFieldSuffix("q_field_suffix")
            .phraseSlop(20)
            .rewrite("fuzzy")
            .timeZone("America/Los_Angeles");
        assertThat(expectedQStrQuery.toString(), is(planStr.get()));
    }

    public void testKnnOptionsPushDown() {
        String query = """
            from test
            | where KNN(dense_vector, [0.1, 0.2, 0.3],
                {"k": 10, "min_candidates": 20, "rescore_oversample": 1.5, "similarity": 0.5, "boost": 2.0, "visit_percentage": 0.25})
            | limit 50
            """;
        var planner = plannerOptimizer.withAnalyzer(makeAnalyzer("mapping-all-types.json"));
        var plan = planner.plan(query, IS_SV_STATS);

        AtomicReference<String> planStr = new AtomicReference<>();
        plan.forEachDown(EsQueryExec.class, result -> planStr.set(result.query().toString()));

        var expectedQuery = new KnnVectorQueryBuilder(
            "dense_vector",
            new float[] { 0.1f, 0.2f, 0.3f },
            10,
            20,
            0.25f,
            new RescoreVectorBuilder(1.5f),
            0.5f
        ).boost(2.0f);
        assertEquals(expectedQuery.toString(), planStr.get());
    }

    public void testKnnUsesLimitForK() {
        String query = """
            from test
            | where KNN(dense_vector, [0.1, 0.2, 0.3])
            | limit 10
            """;
        var planner = plannerOptimizer.withAnalyzer(makeAnalyzer("mapping-all-types.json"));
        var plan = planner.plan(query, IS_SV_STATS);

        AtomicReference<String> planStr = new AtomicReference<>();
        plan.forEachDown(EsQueryExec.class, result -> planStr.set(result.query().toString()));

        var expectedQuery = new KnnVectorQueryBuilder("dense_vector", new float[] { 0.1f, 0.2f, 0.3f }, 10, null, null, null, null);
        assertEquals(expectedQuery.toString(), planStr.get());
    }

    public void testKnnKOverridesLimitK() {
        String query = """
            from test
            | where KNN(dense_vector, [0.1, 0.2, 0.3], {"k": 20})
            | limit 10
            """;
        var planner = plannerOptimizer.withAnalyzer(makeAnalyzer("mapping-all-types.json"));
        var plan = planner.plan(query, IS_SV_STATS);

        AtomicReference<String> planStr = new AtomicReference<>();
        plan.forEachDown(EsQueryExec.class, result -> planStr.set(result.query().toString()));

        var expectedQuery = new KnnVectorQueryBuilder("dense_vector", new float[] { 0.1f, 0.2f, 0.3f }, 20, null, null, null, null);
        assertEquals(expectedQuery.toString(), planStr.get());
    }

    /**
     * An inline {@code TO_DENSE_VECTOR} over a keyword field has no indexed vector behind it, so KNN must stay in a
     * {@link FilterExec} as a runtime search rather than be pushed as a Lucene knn query on the keyword field.
     */
    public void testKnnOnInlineToDenseVectorOfKeywordNotPushed() {
        String query = """
            from test
            | where KNN(to_dense_vector(keyword), [0.1, 0.2, 0.3])
            | limit 10
            """;
        var plan = knnRuntimePlannerOptimizer().plan(query, IS_SV_STATS);

        assertThat(pushedQuery(plan), nullValue());
        var knn = as(runtimeFilterCondition(plan), Knn.class);
        assertTrue(knn.isRuntimeSearch());
    }

    /**
     * Only the indexed leg of a conjunction is pushed; the runtime KNN over an inline {@code TO_DENSE_VECTOR} stays behind.
     */
    public void testKnnOnInlineToDenseVectorOfKeywordAndIndexedFilterSplit() {
        String query = """
            from test
            | where KNN(to_dense_vector(keyword), [0.1, 0.2, 0.3]) and integer > 10
            | limit 10
            """;
        var plan = knnRuntimePlannerOptimizer().plan(query, IS_SV_STATS);

        var pushed = pushedQuery(plan);
        assertThat(pushed, notNullValue());
        assertThat(pushed, not(instanceOf(BooleanQueryBuilder.class)));
        assertThat(pushed.toString(), not(containsString("knn")));
        assertThat(pushed, instanceOf(SingleValueQuery.Builder.class));
        var rangeQueryBuilder = as(((SingleValueQuery.Builder) pushed).next(), RangeQueryBuilder.class);
        assertEquals("integer", rangeQueryBuilder.fieldName());
        assertEquals(10, rangeQueryBuilder.from());
        assertFalse(rangeQueryBuilder.includeLower());
        var knn = as(runtimeFilterCondition(plan), Knn.class);
        assertTrue(knn.isRuntimeSearch());
    }

    /**
     * Runtime KNN is rejected when a participating node predates it, so pin the minimum version to one that supports it.
     */
    private TestPlannerOptimizer knnRuntimePlannerOptimizer() {
        var analyzer = EsqlTestUtils.analyzer()
            .configuration(config)
            .addIndex("test", "mapping-all-types.json")
            .minimumTransportVersion(randomVersionSupporting(Knn.ESQL_KNN_RUNTIME_FIELD))
            .buildAnalyzer();
        return new TestPlannerOptimizer(config, analyzer);
    }

    /**
     * Expects
     * LimitExec[1000[INTEGER]]
     * \_ExchangeExec[[_meta_field{f}#9, emp_no{f}#3, first_name{f}#4, gender{f}#5, hire_date{f}#10, job{f}#11, job.raw{f}#12
     *   \_ProjectExec[[_meta_field{f}#9, emp_no{f}#3, first_name{f}#4, gender{f}#5, hire_date{f}#10, job{f}#11, job.raw{f}#12
     *     \_FieldExtractExec[_meta_field{f}#9, emp_no{f}#3, first_name{f}#4, gen]
     *       \_EsQueryExec[test], indexMode[standard], query[{"match":{"emp_no":{"query":123456}}}][_doc{f}#14],
     *       limit[1000], sort[] estimatedRowSize[332]
     */
    public void testMatchWithFieldCasting() {
        String query = """
            from test
            | where emp_no::long : 123456
            """;
        var plan = plannerOptimizer.plan(query);

        var limit = as(plan, LimitExec.class);
        var exchange = as(limit.child(), ExchangeExec.class);
        var project = as(exchange.child(), ProjectExec.class);
        var fieldExtract = as(project.child(), FieldExtractExec.class);
        var queryExec = as(fieldExtract.child(), EsQueryExec.class);
        var queryBuilder = as(queryExec.query(), MatchQueryBuilder.class);
        assertThat(queryBuilder.fieldName(), is("emp_no"));
        assertThat(queryBuilder.value(), is(123456));
    }

    public void testMatchFunction() {
        testFullTextFunction(new MatchFunctionTestCase());
    }

    public void testMatchOperator() {
        testFullTextFunction(new MatchOperatorTestCase());
    }

    public void testQstrFunction() {
        testFullTextFunction(new QueryStringFunctionTestCase());
    }

    public void testKqlFunction() {
        testFullTextFunction(new KqlFunctionTestCase());
    }

    /**
     * Executes all tests for full text functions
     */
    private void testFullTextFunction(FullTextFunctionTestCase testCase) {
        // TODO create a new class for testing full text functions that uses parameterized tests
        testBasicFullTextFunction(testCase);
        testFullTextFunctionWithFunctionsPushedToLucene(testCase);
        testFullTextFunctionConjunctionWhereOperands(testCase);
        testFullTextFunctionMultipleWhereClauses(testCase);
        testFullTextFunctionMultipleFullTextFunctions(testCase);
        testFullTextFunctionWithNonPushableConjunction(testCase);
        testFullTextFunctionWithPushableConjunction(testCase);
        testFullTextFunctionWithNonPushableDisjunction(testCase);
        testFullTextFunctionWithPushableDisjunction(testCase);
        testFullTextFunctionWithPushableDisjunction(testCase);
        testMultipleFullTextFunctionFilterPushdown(testCase);
        testFullTextFunctionsDisjunctionPushdown(testCase);
        testFullTextFunctionsDisjunctionWithFiltersPushdown(testCase);
        testFullTextFunctionWithStatsWherePushable(testCase);
        testFullTextFunctionWithStatsPushableAndNonPushableCondition(testCase);
        testFullTextFunctionStatsWithNonPushableCondition(testCase);
        testFullTextFunctionWithStatsBy(testCase);
    }

    private void testBasicFullTextFunction(FullTextFunctionTestCase testCase) {
        String query = String.format(Locale.ROOT, """
            from test
            | where %s
            """, testCase.esqlQuery());
        var plan = plannerOptimizer.withAnalyzer(makeAnalyzer("mapping-all-types.json")).plan(query, IS_SV_STATS);

        var limit = as(plan, LimitExec.class);
        var exchange = as(limit.child(), ExchangeExec.class);
        var project = as(exchange.child(), ProjectExec.class);
        var field = as(project.child(), FieldExtractExec.class);
        var esQuery = as(field.child(), EsQueryExec.class);
        assertThat(as(esQuery.limit(), Literal.class).value(), is(1000));
        var expected = testCase.queryBuilder();
        assertEquals(expected.toString(), esQuery.query().toString());
    }

    private void testFullTextFunctionWithFunctionsPushedToLucene(FullTextFunctionTestCase testCase) {
        String queryText = String.format(Locale.ROOT, """
            from test
            | where %s and cidr_match(ip, "127.0.0.1/32")
            """, testCase.esqlQuery());
        var planner = plannerOptimizer.withAnalyzer(makeAnalyzer("mapping-all-types.json"));
        var plan = planner.plan(queryText, IS_SV_STATS);

        var limit = as(plan, LimitExec.class);
        var exchange = as(limit.child(), ExchangeExec.class);
        var project = as(exchange.child(), ProjectExec.class);
        var field = as(project.child(), FieldExtractExec.class);
        var query = as(field.child(), EsQueryExec.class);
        assertThat(as(query.limit(), Literal.class).value(), is(1000));

        Source filterSource = new Source(2, testCase.esqlQuery().length() + 13, "cidr_match(ip, \"127.0.0.1/32\")");
        var terms = wrapWithSingleQuery(queryText, unscore(termsQuery("ip", "127.0.0.1/32")), "ip", filterSource);
        var queryBuilder = testCase.queryBuilder();
        var expected = boolQuery().must(queryBuilder).must(terms);
        assertEquals(expected.toString(), query.query().toString());
    }

    private void testFullTextFunctionConjunctionWhereOperands(FullTextFunctionTestCase testCase) {
        String queryText = String.format(Locale.ROOT, """
            from test
            | where %s and integer > 10010
            """, testCase.esqlQuery());
        var planner = plannerOptimizer.withAnalyzer(makeAnalyzer("mapping-all-types.json"));
        var plan = planner.plan(queryText, IS_SV_STATS);

        var limit = as(plan, LimitExec.class);
        var exchange = as(limit.child(), ExchangeExec.class);
        var project = as(exchange.child(), ProjectExec.class);
        var field = as(project.child(), FieldExtractExec.class);
        var query = as(field.child(), EsQueryExec.class);
        assertThat(as(query.limit(), Literal.class).value(), is(1000));

        Source filterSource = new Source(2, testCase.esqlQuery().length() + 13, "integer > 10000");
        var range = wrapWithSingleQuery(queryText, unscore(rangeQuery("integer").gt(10010)), "integer", filterSource);
        var queryBuilder = testCase.queryBuilder();
        var expected = boolQuery().must(queryBuilder).must(range);
        assertEquals(expected.toString(), query.query().toString());
    }

    private void testFullTextFunctionMultipleFullTextFunctions(FullTextFunctionTestCase testCase) {
        FullTextFunctionTestCase second = randomFullTextFunctionTestCase();

        String queryText = String.format(Locale.ROOT, """
            from test
            | where %s and %s
            """, testCase.esqlQuery(), second.esqlQuery());
        var planner = plannerOptimizer.withAnalyzer(makeAnalyzer("mapping-all-types.json"));
        var plan = planner.plan(queryText, IS_SV_STATS);

        var limit = as(plan, LimitExec.class);
        var exchange = as(limit.child(), ExchangeExec.class);
        var project = as(exchange.child(), ProjectExec.class);
        var field = as(project.child(), FieldExtractExec.class);
        var query = as(field.child(), EsQueryExec.class);
        assertThat(as(query.limit(), Literal.class).value(), is(1000));

        var queryBuiilderLeft = testCase.queryBuilder();
        var queryBuilderRight = second.queryBuilder();
        var expected = boolQuery().must(queryBuiilderLeft).must(queryBuilderRight);
        assertEquals(expected.toString(), query.query().toString());
    }

    private void testFullTextFunctionMultipleWhereClauses(FullTextFunctionTestCase testCase) {
        String queryText = String.format(Locale.ROOT, """
            from test
            | where %s
            | where integer > 10010
            """, testCase.esqlQuery());
        var planner = plannerOptimizer.withAnalyzer(makeAnalyzer("mapping-all-types.json"));
        var plan = planner.plan(queryText, IS_SV_STATS);

        var limit = as(plan, LimitExec.class);
        var exchange = as(limit.child(), ExchangeExec.class);
        var project = as(exchange.child(), ProjectExec.class);
        var field = as(project.child(), FieldExtractExec.class);
        var query = as(field.child(), EsQueryExec.class);
        assertThat(as(query.limit(), Literal.class).value(), is(1000));

        Source filterSource = new Source(3, 8, "integer > 10000");
        var range = wrapWithSingleQuery(queryText, unscore(rangeQuery("integer").gt(10010)), "integer", filterSource);
        var queryBuilder = testCase.queryBuilder();
        var expected = boolQuery().must(queryBuilder).must(range);
        assertEquals(expected.toString(), query.query().toString());
    }

    private void testFullTextFunctionWithNonPushableConjunction(FullTextFunctionTestCase testCase) {
        String query = String.format(Locale.ROOT, """
            from test
            | where %s and length(text) > 10
            """, testCase.esqlQuery());
        var plan = plannerOptimizer.withAnalyzer(makeAnalyzer("mapping-all-types.json")).plan(query, IS_SV_STATS);

        var limit = as(plan, LimitExec.class);
        var exchange = as(limit.child(), ExchangeExec.class);
        var project = as(exchange.child(), ProjectExec.class);
        var fieldExtract = as(project.child(), FieldExtractExec.class);
        var filterLimit = as(fieldExtract.child(), LimitExec.class);
        var filter = as(filterLimit.child(), FilterExec.class);
        assertThat(filter.condition(), instanceOf(GreaterThan.class));
        var fieldFilterExtract = as(filter.child(), FieldExtractExec.class);
        var esQuery = as(fieldFilterExtract.child(), EsQueryExec.class);
        assertEquals(testCase.queryBuilder().toString(), esQuery.query().toString());
    }

    private void testFullTextFunctionWithPushableConjunction(FullTextFunctionTestCase testCase) {
        String query = String.format(Locale.ROOT, """
            from test metadata _score
            | where %s and integer > 10000
            """, testCase.esqlQuery());
        var plan = plannerOptimizer.withAnalyzer(makeAnalyzer("mapping-all-types.json")).plan(query, IS_SV_STATS);

        var limit = as(plan, LimitExec.class);
        var exchange = as(limit.child(), ExchangeExec.class);
        var project = as(exchange.child(), ProjectExec.class);
        var fieldExtract = as(project.child(), FieldExtractExec.class);
        var esQuery = as(fieldExtract.child(), EsQueryExec.class);
        Source source = new Source(2, testCase.esqlQuery().length() + 13, "integer > 10000");
        BoolQueryBuilder expected = new BoolQueryBuilder().must(testCase.queryBuilder())
            .must(wrapWithSingleQuery(query, unscore(rangeQuery("integer").gt(10000)), "integer", source));
        assertEquals(expected.toString(), esQuery.query().toString());
    }

    private void testFullTextFunctionWithNonPushableDisjunction(FullTextFunctionTestCase testCase) {
        String query = String.format(Locale.ROOT, """
            from test
            | where %s or length(text) > 10
            """, testCase.esqlQuery());
        var plan = plannerOptimizer.withAnalyzer(makeAnalyzer("mapping-all-types.json")).plan(query, IS_SV_STATS);

        var limit = as(plan, LimitExec.class);
        var exchange = as(limit.child(), ExchangeExec.class);
        var project = as(exchange.child(), ProjectExec.class);
        var field = as(project.child(), FieldExtractExec.class);
        var filterLimit = as(field.child(), LimitExec.class);
        var filter = as(filterLimit.child(), FilterExec.class);
        Or or = as(filter.condition(), Or.class);
        assertThat(or.left(), instanceOf(testCase.fullTextFunction()));
        assertThat(or.right(), instanceOf(GreaterThan.class));
        var fieldExtract = as(filter.child(), FieldExtractExec.class);
        assertThat(fieldExtract.child(), instanceOf(EsQueryExec.class));
    }

    private void testFullTextFunctionWithPushableDisjunction(FullTextFunctionTestCase testCase) {
        String query = String.format(Locale.ROOT, """
            from test
            | where %s or integer > 10000
            """, testCase.esqlQuery());
        var plan = plannerOptimizer.withAnalyzer(makeAnalyzer("mapping-all-types.json")).plan(query, IS_SV_STATS);

        var limit = as(plan, LimitExec.class);
        var exchange = as(limit.child(), ExchangeExec.class);
        var project = as(exchange.child(), ProjectExec.class);
        var fieldExtract = as(project.child(), FieldExtractExec.class);
        var esQuery = as(fieldExtract.child(), EsQueryExec.class);
        Source source = new Source(2, testCase.esqlQuery().length() + 12, "integer > 10000");
        BoolQueryBuilder expected = new BoolQueryBuilder().should(testCase.queryBuilder())
            .should(wrapWithSingleQuery(query, unscore(rangeQuery("integer").gt(10000)), "integer", source));
        assertEquals(expected.toString(), esQuery.query().toString());
    }

    private FullTextFunctionTestCase randomFullTextFunctionTestCase() {
        return switch (randomIntBetween(0, 3)) {
            case 0 -> new MatchFunctionTestCase();
            case 1 -> new MatchOperatorTestCase();
            case 2 -> new KqlFunctionTestCase();
            case 3 -> new QueryStringFunctionTestCase();
            default -> throw new IllegalStateException("Unexpected value");
        };
    }

    private void testMultipleFullTextFunctionFilterPushdown(FullTextFunctionTestCase testCase) {
        FullTextFunctionTestCase second = randomFullTextFunctionTestCase();
        FullTextFunctionTestCase third = new MatchFunctionTestCase();

        String query = String.format(Locale.ROOT, """
            from test
            | where %s and %s
            | sort integer
            | where integer > 10000
            | eval description = concat("integer: ", to_str(integer), ", text: ", text, " ", keyword)
            | where %s
            """, testCase.esqlQuery(), second.esqlQuery(), third.esqlQuery());
        var plan = plannerOptimizer.withAnalyzer(makeAnalyzer("mapping-all-types.json")).plan(query, IS_SV_STATS);

        var eval = as(plan, EvalExec.class);
        var topNExec = as(eval.child(), TopNExec.class);
        var exchange = as(topNExec.child(), ExchangeExec.class);
        var project = as(exchange.child(), ProjectExec.class);
        var fieldExtract = as(project.child(), FieldExtractExec.class);
        var actualLuceneQuery = as(fieldExtract.child(), EsQueryExec.class).query();

        Source filterSource = new Source(4, 8, "integer > 10000");
        var expectedLuceneQuery = new BoolQueryBuilder().must(testCase.queryBuilder())
            .must(second.queryBuilder())
            .must(wrapWithSingleQuery(query, unscore(rangeQuery("integer").gt(10000)), "integer", filterSource))
            .must(third.queryBuilder());
        assertEquals(expectedLuceneQuery.toString(), actualLuceneQuery.toString());
    }

    public void testFullTextFunctionsDisjunctionPushdown(FullTextFunctionTestCase testCase) {
        FullTextFunctionTestCase second = randomFullTextFunctionTestCase();
        FullTextFunctionTestCase third = randomFullTextFunctionTestCase();

        String query = String.format(Locale.ROOT, """
            from test
            | where (%s or %s) and %s
            | sort integer
            """, testCase.esqlQuery(), second.esqlQuery(), third.esqlQuery());
        var plan = plannerOptimizer.withAnalyzer(makeAnalyzer("mapping-all-types.json")).plan(query, IS_SV_STATS);
        var topNExec = as(plan, TopNExec.class);
        var exchange = as(topNExec.child(), ExchangeExec.class);
        var project = as(exchange.child(), ProjectExec.class);
        var fieldExtract = as(project.child(), FieldExtractExec.class);
        var actualLuceneQuery = as(fieldExtract.child(), EsQueryExec.class).query();
        var expectedLuceneQuery = new BoolQueryBuilder().must(
            new BoolQueryBuilder().should(testCase.queryBuilder()).should(second.queryBuilder())
        ).must(third.queryBuilder());
        assertEquals(expectedLuceneQuery.toString(), actualLuceneQuery.toString());
    }

    public void testFullTextFunctionsDisjunctionWithFiltersPushdown(FullTextFunctionTestCase testCase) {
        FullTextFunctionTestCase second = randomFullTextFunctionTestCase();

        String query = String.format(Locale.ROOT, """
            from test
            | where (%s or %s) and length(keyword) > 5
            | sort integer
            """, testCase.esqlQuery(), second.esqlQuery());
        var plan = plannerOptimizer.withAnalyzer(makeAnalyzer("mapping-all-types.json")).plan(query, IS_SV_STATS);
        var topNExec = as(plan, TopNExec.class);
        var exchange = as(topNExec.child(), ExchangeExec.class);
        var project = as(exchange.child(), ProjectExec.class);
        var fieldExtract = as(project.child(), FieldExtractExec.class);
        var secondTopNExec = as(fieldExtract.child(), TopNExec.class);
        var secondFieldExtract = as(secondTopNExec.child(), FieldExtractExec.class);
        var filterExec = as(secondFieldExtract.child(), FilterExec.class);
        var thirdFilterExtract = as(filterExec.child(), FieldExtractExec.class);
        var actualLuceneQuery = as(thirdFilterExtract.child(), EsQueryExec.class).query();
        var expectedLuceneQuery = new BoolQueryBuilder().should(testCase.queryBuilder()).should(second.queryBuilder());
        assertEquals(expectedLuceneQuery.toString(), actualLuceneQuery.toString());
    }

    public void testFullTextFunctionWithStatsWherePushable(FullTextFunctionTestCase testCase) {
        String query = String.format(Locale.ROOT, """
            from test
            | stats c = count(*) where %s
            """, testCase.esqlQuery());
        var plan = plannerOptimizer.withAnalyzer(makeAnalyzer("mapping-all-types.json")).plan(query, IS_SV_STATS);

        var limit = as(plan, LimitExec.class);
        var agg = as(limit.child(), AggregateExec.class);
        var exchange = as(agg.child(), ExchangeExec.class);
        var stats = as(exchange.child(), EsStatsQueryExec.class);
        QueryBuilder expected = testCase.queryBuilder();
        assertThat(stats.query().toString(), equalTo(expected.toString()));
    }

    public void testFullTextFunctionWithStatsPushableAndNonPushableCondition(FullTextFunctionTestCase testCase) {
        String query = String.format(Locale.ROOT, """
            from test
            | where length(keyword) > 10
            | stats c = count(*) where %s
            """, testCase.esqlQuery());
        var plan = plannerOptimizer.withAnalyzer(makeAnalyzer("mapping-all-types.json")).plan(query, IS_SV_STATS);

        var limit = as(plan, LimitExec.class);
        var agg = as(limit.child(), AggregateExec.class);
        var exchange = as(agg.child(), ExchangeExec.class);
        var aggExec = as(exchange.child(), AggregateExec.class);
        var filter = as(aggExec.child(), FilterExec.class);
        assertTrue(filter.condition() instanceof GreaterThan);
        var fieldExtract = as(filter.child(), FieldExtractExec.class);
        var esQuery = as(fieldExtract.child(), EsQueryExec.class);
        QueryBuilder expected = testCase.queryBuilder();
        assertThat(esQuery.query().toString(), equalTo(expected.toString()));
    }

    public void testFullTextFunctionStatsWithNonPushableCondition(FullTextFunctionTestCase testCase) {
        FullTextFunctionTestCase second = randomFullTextFunctionTestCase();

        String query = String.format(Locale.ROOT, """
            from test
            | stats c = count(*) where %s, d = count(*) where %s
            """, testCase.esqlQuery(), second.esqlQuery());
        var plan = plannerOptimizer.withAnalyzer(makeAnalyzer("mapping-all-types.json")).plan(query, IS_SV_STATS);

        var limit = as(plan, LimitExec.class);
        var agg = as(limit.child(), AggregateExec.class);
        var aggregates = agg.aggregates();
        assertThat(aggregates.size(), is(2));
        for (NamedExpression aggregate : aggregates) {
            var alias = as(aggregate, Alias.class);
            var count = as(alias.child(), Count.class);
            var fullTextFunction = as(count.filter(), FullTextFunction.class);
        }
        var exchange = as(agg.child(), ExchangeExec.class);
        var aggExec = as(exchange.child(), AggregateExec.class);
        aggExec.forEachDown(EsQueryExec.class, esQueryExec -> { assertNull(esQueryExec.query()); });
    }

    public void testFullTextFunctionWithStatsBy(FullTextFunctionTestCase testCase) {
        String query = String.format(Locale.ROOT, """
            from test
            | stats count(*) where %s by keyword
            """, testCase.esqlQuery());
        var plan = plannerOptimizer.withAnalyzer(makeAnalyzer("mapping-all-types.json")).plan(query, IS_SV_STATS);

        var limit = as(plan, LimitExec.class);
        var agg = as(limit.child(), AggregateExec.class);
        var grouping = as(agg.groupings().get(0), FieldAttribute.class);
        assertEquals("keyword", grouping.name());
        var aggregateAlias = as(agg.aggregates().get(0), Alias.class);
        assertEquals("count(*) where " + testCase.esqlQuery(), aggregateAlias.name());
        var count = as(aggregateAlias.child(), Count.class);
        var countFilter = as(count.filter(), testCase.fullTextFunction());
        var aggregateFieldAttr = as(agg.aggregates().get(1), FieldAttribute.class);
        assertEquals("keyword", aggregateFieldAttr.name());
        var exchange = as(agg.child(), ExchangeExec.class);
        var aggExec = as(exchange.child(), AggregateExec.class);
        aggExec.forEachDown(EsQueryExec.class, esQueryExec -> { assertNull(esQueryExec.query()); });
    }

    public void testKnnPrefilters() {
        String query = """
            from test
            | where knn(dense_vector, [0, 1, 2]) and integer > 10
            """;
        var plan = plannerOptimizer.withAnalyzer(makeAnalyzer("mapping-all-types.json")).plan(query, IS_SV_STATS);

        var limit = as(plan, LimitExec.class);
        var exchange = as(limit.child(), ExchangeExec.class);
        var project = as(exchange.child(), ProjectExec.class);
        var field = as(project.child(), FieldExtractExec.class);
        var queryExec = as(field.child(), EsQueryExec.class);
        QueryBuilder expectedFilterQueryBuilder = wrapWithSingleQuery(
            query,
            unscore(rangeQuery("integer").gt(10)),
            "integer",
            new Source(2, 41, "integer > 10")
        );
        KnnVectorQueryBuilder expectedKnnQueryBuilder = new KnnVectorQueryBuilder(
            "dense_vector",
            new float[] { 0, 1, 2 },
            1000,
            null,
            null,
            null,
            null
        ).addFilterQuery(expectedFilterQueryBuilder);
        var expectedQuery = boolQuery().must(expectedKnnQueryBuilder).must(expectedFilterQueryBuilder);
        assertEquals(expectedQuery.toString(), queryExec.query().toString());
    }

    public void testKnnPrefiltersWithMultipleFilters() {
        String query = """
            from test
            | where knn(dense_vector, [0, 1, 2])
            | where integer > 10
            | where keyword == "test"
            """;
        var plan = plannerOptimizer.withAnalyzer(makeAnalyzer("mapping-all-types.json")).plan(query, IS_SV_STATS);

        var limit = as(plan, LimitExec.class);
        var exchange = as(limit.child(), ExchangeExec.class);
        var project = as(exchange.child(), ProjectExec.class);
        var field = as(project.child(), FieldExtractExec.class);
        var queryExec = as(field.child(), EsQueryExec.class);
        var integerFilter = wrapWithSingleQuery(query, unscore(rangeQuery("integer").gt(10)), "integer", new Source(3, 8, "integer > 10"));
        var keywordFilter = wrapWithSingleQuery(
            query,
            unscore(termQuery("keyword", "test")),
            "keyword",
            new Source(4, 8, "keyword == \"test\"")
        );
        QueryBuilder expectedFilterQueryBuilder = boolQuery().must(integerFilter).must(keywordFilter);
        KnnVectorQueryBuilder expectedKnnQueryBuilder = new KnnVectorQueryBuilder(
            "dense_vector",
            new float[] { 0, 1, 2 },
            1000,
            null,
            null,
            null,
            null
        ).addFilterQuery(expectedFilterQueryBuilder);
        var expectedQuery = boolQuery().must(expectedKnnQueryBuilder).must(integerFilter).must(keywordFilter);
        assertEquals(expectedQuery.toString(), queryExec.query().toString());
    }

    public void testPushDownConjunctionsToKnnPrefilter() {
        String query = """
            from test
            | where knn(dense_vector, [0, 1, 2]) and integer > 10
            """;
        var plan = plannerOptimizer.withAnalyzer(makeAnalyzer("mapping-all-types.json")).plan(query, IS_SV_STATS);

        var limit = as(plan, LimitExec.class);
        var exchange = as(limit.child(), ExchangeExec.class);
        var project = as(exchange.child(), ProjectExec.class);
        var field = as(project.child(), FieldExtractExec.class);
        var queryExec = as(field.child(), EsQueryExec.class);

        // The filter condition should be pushed down to both the KNN query and the main query
        QueryBuilder expectedFilterQueryBuilder = wrapWithSingleQuery(
            query,
            unscore(rangeQuery("integer").gt(10)),
            "integer",
            new Source(2, 41, "integer > 10")
        );

        KnnVectorQueryBuilder expectedKnnQueryBuilder = new KnnVectorQueryBuilder(
            "dense_vector",
            new float[] { 0, 1, 2 },
            1000,
            null,
            null,
            null,
            null
        ).addFilterQuery(expectedFilterQueryBuilder);

        var expectedQuery = boolQuery().must(expectedKnnQueryBuilder).must(expectedFilterQueryBuilder);

        assertEquals(expectedQuery.toString(), queryExec.query().toString());
    }

    public void testPushDownNegatedConjunctionsToKnnPrefilter() {
        String query = """
            from test
            | where knn(dense_vector, [0, 1, 2]) and NOT integer > 10
            """;
        var plan = plannerOptimizer.withAnalyzer(makeAnalyzer("mapping-all-types.json")).plan(query, IS_SV_STATS);

        var limit = as(plan, LimitExec.class);
        var exchange = as(limit.child(), ExchangeExec.class);
        var project = as(exchange.child(), ProjectExec.class);
        var field = as(project.child(), FieldExtractExec.class);
        var queryExec = as(field.child(), EsQueryExec.class);

        // The filter condition should be pushed down to both the KNN query and the main query
        QueryBuilder expectedFilterQueryBuilder = wrapWithSingleQuery(
            query,
            unscore(boolQuery().mustNot(unscore(rangeQuery("integer").gt(10)))),
            "integer",
            new Source(2, 41, "NOT integer > 10")
        );

        KnnVectorQueryBuilder expectedKnnQueryBuilder = new KnnVectorQueryBuilder(
            "dense_vector",
            new float[] { 0, 1, 2 },
            1000,
            null,
            null,
            null,
            null
        ).addFilterQuery(expectedFilterQueryBuilder);

        var expectedQuery = boolQuery().must(expectedKnnQueryBuilder).must(expectedFilterQueryBuilder);

        assertEquals(expectedQuery.toString(), queryExec.query().toString());
    }

    public void testNotPushDownDisjunctionsToKnnPrefilter() {
        String query = """
            from test
            | where knn(dense_vector, [0, 1, 2]) or integer > 10
            """;
        var plan = plannerOptimizer.withAnalyzer(makeAnalyzer("mapping-all-types.json")).plan(query, IS_SV_STATS);

        var limit = as(plan, LimitExec.class);
        var exchange = as(limit.child(), ExchangeExec.class);
        var project = as(exchange.child(), ProjectExec.class);
        var field = as(project.child(), FieldExtractExec.class);
        var queryExec = as(field.child(), EsQueryExec.class);

        // The disjunction should not be pushed down to the KNN query
        KnnVectorQueryBuilder knnQueryBuilder = new KnnVectorQueryBuilder(
            "dense_vector",
            new float[] { 0, 1, 2 },
            1000,
            null,
            null,
            null,
            null
        );
        QueryBuilder rangeQueryBuilder = wrapWithSingleQuery(
            query,
            unscore(rangeQuery("integer").gt(10)),
            "integer",
            new Source(2, 40, "integer > 10")
        );

        var expectedQuery = boolQuery().should(knnQueryBuilder).should(rangeQueryBuilder);

        assertEquals(expectedQuery.toString(), queryExec.query().toString());
    }

    public void testNotPushDownKnnWithNonPushablePrefilters() {
        String query = """
            from test
            | where ((knn(dense_vector, [0, 1, 2]) AND integer > 10) and ((keyword == "test") or length(text) > 10))
            """;
        var plan = plannerOptimizer.withAnalyzer(makeAnalyzer("mapping-all-types.json")).plan(query, IS_SV_STATS);

        var limit = as(plan, LimitExec.class);
        var exchange = as(limit.child(), ExchangeExec.class);
        var project = as(exchange.child(), ProjectExec.class);
        var field = as(project.child(), FieldExtractExec.class);
        var secondLimit = as(field.child(), LimitExec.class);
        var filter = as(secondLimit.child(), FilterExec.class);
        var and = as(filter.condition(), And.class);
        var knn = as(and.left(), Knn.class);
        assertEquals("(keyword == \"test\") or length(text) > 10", knn.filterExpressions().get(0).toString());
        assertEquals("integer > 10", knn.filterExpressions().get(1).toString());

        var fieldExtract = as(filter.child(), FieldExtractExec.class);
        var queryExec = as(fieldExtract.child(), EsQueryExec.class);

        // The query should only contain the pushable condition
        QueryBuilder integerGtQuery = wrapWithSingleQuery(
            query,
            unscore(rangeQuery("integer").gt(10)),
            "integer",
            new Source(2, 43, "integer > 10")
        );

        assertEquals(integerGtQuery.toString(), queryExec.query().toString());
    }

    public void testPushDownComplexNegationsToKnnPrefilter() {
        String query = """
            from test
            | where ((knn(dense_vector, [0, 1, 2]) or NOT integer > 10)
              and NOT ((keyword == "test") or knn(dense_vector, [4, 5, 6])))
            """;
        var plan = plannerOptimizer.withAnalyzer(makeAnalyzer("mapping-all-types.json")).plan(query, IS_SV_STATS);

        var limit = as(plan, LimitExec.class);
        var exchange = as(limit.child(), ExchangeExec.class);
        var project = as(exchange.child(), ProjectExec.class);
        var fieldExtract = as(project.child(), FieldExtractExec.class);
        var queryExec = as(fieldExtract.child(), EsQueryExec.class);

        QueryBuilder notKeywordQuery = wrapWithSingleQuery(
            query,
            unscore(boolQuery().mustNot(unscore(termQuery("keyword", "test")))),
            "keyword",
            new Source(3, 12, "keyword == \"test\"")
        );
        QueryBuilder notKeywordFilter = wrapWithSingleQuery(
            query,
            unscore(boolQuery().mustNot(unscore(termQuery("keyword", "test")))),
            "keyword",
            new Source(3, 6, "NOT ((keyword == \"test\") or knn(dense_vector, [4, 5, 6]))")
        );

        QueryBuilder notIntegerGt10 = wrapWithSingleQuery(
            query,
            unscore(boolQuery().mustNot(unscore(rangeQuery("integer").gt(10)))),
            "integer",
            new Source(2, 42, "NOT integer > 10")
        );

        KnnVectorQueryBuilder firstKnn = new KnnVectorQueryBuilder("dense_vector", new float[] { 0, 1, 2 }, 1000, null, null, null, null);
        KnnVectorQueryBuilder secondKnn = new KnnVectorQueryBuilder("dense_vector", new float[] { 4, 5, 6 }, 1000, null, null, null, null);

        firstKnn.addFilterQuery(notKeywordFilter);
        secondKnn.addFilterQuery(notIntegerGt10);

        // Build the main boolean query structure
        BoolQueryBuilder expectedQuery = boolQuery().must(notKeywordQuery)  // NOT (keyword == "test")
            .must(unscore(boolQuery().mustNot(secondKnn)))
            .must(boolQuery().should(firstKnn).should(notIntegerGt10));

        assertEquals(expectedQuery.toString(), queryExec.query().toString());
    }

    public void testMultipleKnnQueriesInPrefilters() {
        String query = """
            from test
            | where ((knn(dense_vector, [0, 1, 2]) or integer > 10) and ((keyword == "test") or knn(dense_vector, [4, 5, 6])))
            """;
        var plan = plannerOptimizer.withAnalyzer(makeAnalyzer("mapping-all-types.json")).plan(query, IS_SV_STATS);

        var limit = as(plan, LimitExec.class);
        var exchange = as(limit.child(), ExchangeExec.class);
        var project = as(exchange.child(), ProjectExec.class);
        var field = as(project.child(), FieldExtractExec.class);
        var queryExec = as(field.child(), EsQueryExec.class);

        KnnVectorQueryBuilder firstKnnQuery = new KnnVectorQueryBuilder(
            "dense_vector",
            new float[] { 0, 1, 2 },
            1000,
            null,
            null,
            null,
            null
        );
        // Integer range query (right side of first OR)
        QueryBuilder integerRangeQuery = wrapWithSingleQuery(
            query,
            unscore(rangeQuery("integer").gt(10)),
            "integer",
            new Source(2, 42, "integer > 10")
        );

        // Second KNN query (right side of second OR)
        KnnVectorQueryBuilder secondKnnQuery = new KnnVectorQueryBuilder(
            "dense_vector",
            new float[] { 4, 5, 6 },
            1000,
            null,
            null,
            null,
            null
        );

        // Keyword term query (left side of second OR)
        QueryBuilder keywordQuery = wrapWithSingleQuery(
            query,
            unscore(termQuery("keyword", "test")),
            "keyword",
            new Source(2, 62, "keyword == \"test\"")
        );

        // First OR (knn1 OR integer > 10)
        var firstOr = boolQuery().should(firstKnnQuery).should(integerRangeQuery);
        // Second OR (keyword == "test" OR knn2)
        var secondOr = boolQuery().should(keywordQuery).should(secondKnnQuery);
        firstKnnQuery.addFilterQuery(keywordQuery);
        secondKnnQuery.addFilterQuery(integerRangeQuery);

        // Top-level AND combining both ORs
        var expectedQuery = boolQuery().must(firstOr).must(secondOr);
        assertEquals(expectedQuery.toString(), queryExec.query().toString());
    }

    /**
     * LimitExec[1000[INTEGER]]
     * \_ExchangeExec[[!alias_integer, boolean{f}#415, byte{f}#416, constant_keyword-foo{f}#417, date{f}#418, date_nanos{f}#419,
     *   double{f}#420, float{f}#421, half_float{f}#422, integer{f}#424, ip{f}#425, keyword{f}#426, long{f}#427, scaled_float{f}#423,
     *   !semantic_text, short{f}#429, text{f}#430, unsigned_long{f}#428, version{f}#431, wildcard{f}#432], false]
     *   \_ProjectExec[[!alias_integer, boolean{f}#415, byte{f}#416, constant_keyword-foo{f}#417, date{f}#418, date_nanos{f}#419,
     *     double{f}#420, float{f}#421, half_float{f}#422, integer{f}#424, ip{f}#425, keyword{f}#426, long{f}#427, scaled_float{f}#423,
     *     !semantic_text, short{f}#429, text{f}#430, unsigned_long{f}#428, version{f}#431, wildcard{f}#432]]
     *     \_FieldExtractExec[!alias_integer, boolean{f}#415, byte{f}#416, consta..]
     *       \_EsQueryExec[test], indexMode[standard], query[][_doc{f}#434], limit[1000], sort[] estimatedRowSize[412]
     */
    public void testConstantKeywordWithMatchingFilter() {
        String queryText = """
            from test
            | where `constant_keyword-foo` == "foo"
            """;
        var planner = plannerOptimizer.withAnalyzer(makeAnalyzer("mapping-all-types.json"));
        var plan = planner.plan(queryText, CONSTANT_K_STATS);

        var limit = as(plan, LimitExec.class);
        var exchange = as(limit.child(), ExchangeExec.class);
        var project = as(exchange.child(), ProjectExec.class);
        var field = as(project.child(), FieldExtractExec.class);
        var query = as(field.child(), EsQueryExec.class);
        assertThat(as(query.limit(), Literal.class).value(), is(1000));
        assertNull(query.query());
    }

    /**
     * LimitExec[1000[INTEGER]]
     * \_ExchangeExec[[!alias_integer, boolean{f}#4, byte{f}#5, constant_keyword-foo{f}#6, date{f}#7, date_nanos{f}#8, double{f}#9,
     *    float{f}#10, half_float{f}#11, integer{f}#13, ip{f}#14, keyword{f}#15, long{f}#16, scaled_float{f}#12, !semantic_text,
     *    short{f}#18, text{f}#19, unsigned_long{f}#17, version{f}#20, wildcard{f}#21], false]
     *   \_LocalSourceExec[[!alias_integer, boolean{f}#4, byte{f}#5, constant_keyword-foo{f}#6, date{f}#7, date_nanos{f}#8, double{f}#9,
     *     float{f}#10, half_float{f}#11, integer{f}#13, ip{f}#14, keyword{f}#15, long{f}#16, scaled_float{f}#12, !semantic_text,
     *     short{f}#18, text{f}#19, unsigned_long{f}#17, version{f}#20, wildcard{f}#21], EMPTY]
     */
    public void testConstantKeywordWithNonMatchingFilter() {
        String queryText = """
            from test
            | where `constant_keyword-foo` == "non-matching"
            """;
        var planner = plannerOptimizer.withAnalyzer(makeAnalyzer("mapping-all-types.json"));
        var plan = planner.plan(queryText, CONSTANT_K_STATS);

        var limit = as(plan, LimitExec.class);
        var exchange = as(limit.child(), ExchangeExec.class);
        var source = as(exchange.child(), LocalSourceExec.class);
    }

    /**
     * LimitExec[1000[INTEGER]]
     * \_ExchangeExec[[!alias_integer, boolean{f}#6, byte{f}#7, constant_keyword-foo{r}#25, date{f}#9, date_nanos{f}#10, double{f}#1...
     *   \_ProjectExec[[!alias_integer, boolean{f}#6, byte{f}#7, constant_keyword-foo{r}#25, date{f}#9, date_nanos{f}#10, double{f}#1...
     *     \_FieldExtractExec[!alias_integer, boolean{f}#6, byte{f}#7, date{f}#9,
     *       \_LimitExec[1000[INTEGER]]
     *         \_FilterExec[constant_keyword-foo{r}#25 == [66 6f 6f][KEYWORD]]
     *           \_MvExpandExec[constant_keyword-foo{f}#8,constant_keyword-foo{r}#25]
     *             \_FieldExtractExec[constant_keyword-foo{f}#8]
     *               \_EsQueryExec[test], indexMode[standard], query[][_doc{f}#26], limit[], sort[] estimatedRowSize[412]
     */
    public void testConstantKeywordExpandFilter() {
        String queryText = """
            from test
            | mv_expand `constant_keyword-foo`
            | where `constant_keyword-foo` == "foo"
            """;
        var planner = plannerOptimizer.withAnalyzer(makeAnalyzer("mapping-all-types.json"));
        var plan = planner.plan(queryText, CONSTANT_K_STATS);

        var limit = as(plan, LimitExec.class);
        var exchange = as(limit.child(), ExchangeExec.class);
        var project = as(exchange.child(), ProjectExec.class);
        var fieldExtract = as(project.child(), FieldExtractExec.class);
        var limit2 = as(fieldExtract.child(), LimitExec.class);
        var filter = as(limit2.child(), FilterExec.class);
        var expand = as(filter.child(), MvExpandExec.class);
        var field = as(expand.child(), FieldExtractExec.class); // MV_EXPAND is not optimized yet (it doesn't accept literals)
        as(field.child(), EsQueryExec.class);
    }

    /**
     * DissectExec[constant_keyword-foo{f}#8,Parser[pattern=%{bar}, appendSeparator=, ...
     * \_LimitExec[1000[INTEGER]]
     *   \_ExchangeExec[[!alias_integer, boolean{f}#6, byte{f}#7, constant_keyword-foo{f}#8, date{f}#9, date_nanos{f}#10, double{f}#11...
     *     \_ProjectExec[[!alias_integer, boolean{f}#6, byte{f}#7, constant_keyword-foo{f}#8, date{f}#9, date_nanos{f}#10, double{f}#11...
     *       \_FieldExtractExec[!alias_integer, boolean{f}#6, byte{f}#7, constant_k..]
     *         \_EsQueryExec[test], indexMode[standard], query[][_doc{f}#25], limit[1000], sort[] estimatedRowSize[462]
     */
    public void testConstantKeywordDissectFilter() {
        String queryText = """
            from test
            | dissect `constant_keyword-foo` "%{bar}"
            | where `constant_keyword-foo` == "foo"
            """;
        var planner = plannerOptimizer.withAnalyzer(makeAnalyzer("mapping-all-types.json"));
        var plan = planner.plan(queryText, CONSTANT_K_STATS);

        var dissect = as(plan, DissectExec.class);
        var limit = as(dissect.child(), LimitExec.class);
        var exchange = as(limit.child(), ExchangeExec.class);
        var project = as(exchange.child(), ProjectExec.class);
        var field = as(project.child(), FieldExtractExec.class);
        var query = as(field.child(), EsQueryExec.class);
        assertNull(query.query());
    }

    public void testConstantFieldUriPartsFilter() {
        assumeTrue("requires uri_parts command capability", EsqlCapabilities.Cap.URI_PARTS_COMMAND.isEnabled());
        String query = """
            FROM test
            | uri_parts u = `constant_keyword-foo`
            | WHERE `constant_keyword-foo` == "foo"
            """;
        var planner = plannerOptimizer.withAnalyzer(makeAnalyzer("mapping-all-types.json"));
        var plan = planner.plan(query, CONSTANT_K_STATS);

        var uriParts = as(plan, UriPartsExec.class);
        var limit = as(uriParts.child(), LimitExec.class);
        var exchange = as(limit.child(), ExchangeExec.class);
        var project = as(exchange.child(), ProjectExec.class);
        var field = as(project.child(), FieldExtractExec.class);
        var queryExec = as(field.child(), EsQueryExec.class);
        assertNull(queryExec.query());
    }

    public void testConstantFieldRegisteredDomainFilter() {
        assumeTrue("requires registered_domain command capability", EsqlCapabilities.Cap.REGISTERED_DOMAIN_COMMAND.isEnabled());
        String query = """
            FROM test
            | registered_domain rd = `constant_keyword-foo`
            | WHERE `constant_keyword-foo` == "foo"
            """;
        var planner = plannerOptimizer.withAnalyzer(makeAnalyzer("mapping-all-types.json"));
        var plan = planner.plan(query, CONSTANT_K_STATS);

        var registeredDomain = as(plan, RegisteredDomainExec.class);
        var limit = as(registeredDomain.child(), LimitExec.class);
        var exchange = as(limit.child(), ExchangeExec.class);
        var project = as(exchange.child(), ProjectExec.class);
        var field = as(project.child(), FieldExtractExec.class);
        var queryExec = as(field.child(), EsQueryExec.class);
        assertNull(queryExec.query());
    }

    public void testMatchFunctionWithStatsWherePushable() {
        String query = """
            from test
            | stats c = count(*) where match(last_name, "Smith")
            """;
        var plan = plannerOptimizer.plan(query);

        var limit = as(plan, LimitExec.class);
        var agg = as(limit.child(), AggregateExec.class);
        var exchange = as(agg.child(), ExchangeExec.class);
        var stats = as(exchange.child(), EsStatsQueryExec.class);
        QueryBuilder expected = new MatchQueryBuilder("last_name", "Smith").lenient(true);
        assertThat(stats.query().toString(), equalTo(expected.toString()));
    }

    public void testMatchFunctionWithStatsPushableAndNonPushableCondition() {
        String query = """
            from test
            | where length(first_name) > 10
            | stats c = count(*) where match(last_name, "Smith")
            """;
        var plan = plannerOptimizer.plan(query);

        var limit = as(plan, LimitExec.class);
        var agg = as(limit.child(), AggregateExec.class);
        var exchange = as(agg.child(), ExchangeExec.class);
        var aggExec = as(exchange.child(), AggregateExec.class);
        var filter = as(aggExec.child(), FilterExec.class);
        assertTrue(filter.condition() instanceof GreaterThan);
        var fieldExtract = as(filter.child(), FieldExtractExec.class);
        var esQuery = as(fieldExtract.child(), EsQueryExec.class);
        QueryBuilder expected = new MatchQueryBuilder("last_name", "Smith").lenient(true);
        assertThat(esQuery.query().toString(), equalTo(expected.toString()));
    }

    public void testMatchFunctionStatisWithNonPushableCondition() {
        String query = """
            from test
            | stats c = count(*) where match(last_name, "Smith"), d = count(*) where match(first_name, "Anna")
            """;
        var plan = plannerOptimizer.plan(query);

        var limit = as(plan, LimitExec.class);
        var agg = as(limit.child(), AggregateExec.class);
        var aggregates = agg.aggregates();
        assertThat(aggregates.size(), is(2));
        for (NamedExpression aggregate : aggregates) {
            var alias = as(aggregate, Alias.class);
            var count = as(alias.child(), Count.class);
            var match = as(count.filter(), Match.class);
        }
        var exchange = as(agg.child(), ExchangeExec.class);
        var aggExec = as(exchange.child(), AggregateExec.class);
        var fieldExtract = as(aggExec.child(), FieldExtractExec.class);
        var esQuery = as(fieldExtract.child(), EsQueryExec.class);
        assertNull(esQuery.query());
    }

    /**
     * A conjunction of a runtime match and an indexed match splits: the indexed leg is pushed to Lucene while the runtime
     * leg stays behind in a {@link FilterExec}.
     */
    public void testRuntimeMatchAndIndexedMatchSplit() {
        var plan = plannerOptimizer.plan("from test | where match(to_text(first_name), \"anna\") and match(last_name, \"Smith\")");

        QueryBuilder expected = new MatchQueryBuilder("last_name", "Smith").lenient(true);
        assertThat(pushedQuery(plan).toString(), equalTo(expected.toString()));
        assertThat(runtimeFilterCondition(plan), instanceOf(Match.class));
    }

    /**
     * A disjunction with a runtime match cannot be split: pushing only the indexed leg would drop rows matched by the
     * runtime leg, so the whole condition stays in the {@link FilterExec}.
     */
    public void testRuntimeMatchOrIndexedMatchNotPushed() {
        var plan = plannerOptimizer.plan("from test | where match(to_text(first_name), \"anna\") or match(last_name, \"Smith\")");

        assertThat(pushedQuery(plan), nullValue());
        assertThat(runtimeFilterCondition(plan), instanceOf(Or.class));
    }

    public void testNegatedRuntimeMatchNotPushed() {
        var plan = plannerOptimizer.plan("from test | where not match(to_text(first_name), \"anna\")");

        assertThat(pushedQuery(plan), nullValue());
        var not = as(runtimeFilterCondition(plan), Not.class);
        assertThat(not.field(), instanceOf(Match.class));
    }

    private static Expression runtimeFilterCondition(PhysicalPlan plan) {
        List<FilterExec> filters = new ArrayList<>();
        plan.forEachDown(FilterExec.class, filters::add);
        assertThat(filters, hasSize(1));
        return filters.get(0).condition();
    }

    public void testToDateNanosPushDown() {
        IndexResolution indexWithUnionTypedFields = indexWithDateDateNanosUnionType();
        plannerOptimizerDateDateNanosUnionTypes = new TestPlannerOptimizer(EsqlTestUtils.TEST_CFG, makeAnalyzer(indexWithUnionTypedFields));
        var stats = EsqlTestUtils.statsForExistingField("date_and_date_nanos", "date_and_date_nanos_and_long");
        String query = """
            from index*
            | where date_and_date_nanos < "2025-01-01" and date_and_date_nanos_and_long::date_nanos >= "2024-01-01\"""";
        var plan = plannerOptimizerDateDateNanosUnionTypes.plan(query, stats);

        // date_and_date_nanos should be pushed down to EsQueryExec, date_and_date_nanos_and_long should not be pushed down
        var project = as(plan, ProjectExec.class);
        List<? extends NamedExpression> projections = project.projections();
        assertEquals(2, projections.size());
        FieldAttribute fa = as(projections.get(0), FieldAttribute.class);
        assertEquals(DATE_NANOS, fa.dataType());
        assertEquals("date_and_date_nanos", fa.fieldName().string());
        assertTrue(isMultiTypeEsField(fa)); // mixed date and date_nanos are auto-casted
        UnsupportedAttribute ua = as(projections.get(1), UnsupportedAttribute.class); // mixed date, date_nanos and long are not auto-casted
        assertEquals("date_and_date_nanos_and_long", ua.fieldName().string());
        var limit = as(project.child(), LimitExec.class);
        var exchange = as(limit.child(), ExchangeExec.class);
        project = as(exchange.child(), ProjectExec.class);
        var fieldExtract = as(project.child(), FieldExtractExec.class);
        limit = as(fieldExtract.child(), LimitExec.class);
        // date_and_date_nanos_and_long::date_nanos >= "2024-01-01" is not pushed down
        var filter = as(limit.child(), FilterExec.class);
        GreaterThanOrEqual gt = as(filter.condition(), GreaterThanOrEqual.class);
        fa = as(gt.left(), FieldAttribute.class);
        assertTrue(isMultiTypeEsField(fa));
        assertEquals("date_and_date_nanos_and_long", fa.fieldName().string());
        fieldExtract = as(filter.child(), FieldExtractExec.class); // extract date_and_date_nanos_and_long
        var esQuery = as(fieldExtract.child(), EsQueryExec.class);
        var source = ((SingleValueQuery.Builder) esQuery.query()).source();
        var expected = wrapWithSingleQuery(
            query,
            unscore(
                rangeQuery("date_and_date_nanos").lt("2025-01-01T00:00:00.000Z").timeZone("Z").format("strict_date_optional_time_nanos")
            ),
            "date_and_date_nanos",
            source
        ); // date_and_date_nanos is pushed down
        assertThat(expected.toString(), is(esQuery.query().toString()));
    }

    public void testVerifierOnMissingReferences() throws Exception {

        PhysicalPlan plan = plannerOptimizer.plan("""
            from test
            | stats a = min(salary) by emp_no
            """);

        var limit = as(plan, LimitExec.class);
        var aggregate = as(limit.child(), AggregateExec.class);
        var min = as(Alias.unwrap(aggregate.aggregates().get(0)), Min.class);
        var salary = as(min.field(), NamedExpression.class);
        assertThat(salary.name(), is("salary"));
        // emulate a rule that adds a missing attribute
        FieldAttribute missingAttr = getFieldAttribute("missing attr");
        List<Order> orders = List.of(new Order(plan.source(), missingAttr, Order.OrderDirection.ASC, Order.NullsPosition.FIRST));
        TopNExec topNExec = new TopNExec(plan.source(), plan, orders, new Literal(Source.EMPTY, limit, INTEGER), randomEstimatedRowSize());

        // We want to verify that the localOptimize detects the missing attribute.
        // However, it also throws an error in one of the rules before we get to the verifier.
        // So we use an implementation of LocalPhysicalPlanOptimizer that does not have any rules.
        LocalPhysicalPlanOptimizer optimizerWithNoRules = getCustomRulesLocalPhysicalPlanOptimizer(List.of());
        Exception e = expectThrows(IllegalStateException.class, () -> optimizerWithNoRules.localOptimize(topNExec));
        assertThat(e.getMessage(), containsString(" optimized incorrectly due to missing references [missing attr"));
    }

    private LocalPhysicalPlanOptimizer getCustomRulesLocalPhysicalPlanOptimizer(List<RuleExecutor.Batch<PhysicalPlan>> batches) {
        var flags = new EsqlFlags(true);
        LocalPhysicalOptimizerContext context = new LocalPhysicalOptimizerContext(
            PlannerSettings.DEFAULTS,
            flags,
            config,
            FoldContext.small(),
            SearchStats.EMPTY
        );
        LocalPhysicalPlanOptimizer localPhysicalPlanOptimizer = new LocalPhysicalPlanOptimizer(context) {
            @Override
            protected List<Batch<PhysicalPlan>> batches() {
                return batches;
            }
        };
        return localPhysicalPlanOptimizer;
    }

    public void testVerifierOnAdditionalAttributeAdded() throws Exception {

        PhysicalPlan plan = plannerOptimizer.plan("""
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
            new PhysicalOptimizerRules.ParameterizedOptimizerRule<PhysicalPlan, LocalPhysicalOptimizerContext>() {
                @Override
                public PhysicalPlan rule(PhysicalPlan plan, LocalPhysicalOptimizerContext context) {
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
        LocalPhysicalPlanOptimizer customRulesLocalPhysicalPlanOptimizer = getCustomRulesLocalPhysicalPlanOptimizer(
            List.of(customRuleBatch)
        );
        Exception e = expectThrows(VerificationException.class, () -> customRulesLocalPhysicalPlanOptimizer.localOptimize(plan));
        assertThat(e.getMessage(), containsString("Output has changed from"));
        assertThat(e.getMessage(), containsString("additionalAttribute"));
        assertThat(e.getMessage(), containsString("[integer]"));
    }

    public void testVerifierOnAttributeDatatypeChanged() throws Exception {

        PhysicalPlan plan = plannerOptimizer.plan("""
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
            new PhysicalOptimizerRules.ParameterizedOptimizerRule<PhysicalPlan, LocalPhysicalOptimizerContext>() {
                @Override
                public PhysicalPlan rule(PhysicalPlan plan, LocalPhysicalOptimizerContext context) {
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
        LocalPhysicalPlanOptimizer customRulesLocalPhysicalPlanOptimizer = getCustomRulesLocalPhysicalPlanOptimizer(
            List.of(customRuleBatch)
        );
        Exception e = expectThrows(VerificationException.class, () -> customRulesLocalPhysicalPlanOptimizer.localOptimize(plan));
        assertThat(e.getMessage(), containsString("Output has changed from"));
        assertThat(e.getMessage(), containsString("integer -> datetime"));
    }

    public void testVerifierOnMultipleAttributeDatatypesChanged() throws Exception {
        PhysicalPlan plan = plannerOptimizer.plan("""
            from test
            | stats a = min(salary), b = max(salary)
            """);

        // The plan outputs two integer reference attributes: a (position 0) and b (position 1).
        // Change both to different types to verify that all per-position diffs appear in the message.
        Holder<Integer> appliedCount = new Holder<>(0);
        var customRuleBatch = new RuleExecutor.Batch<>(
            "CustomRuleBatch",
            RuleExecutor.Limiter.ONCE,
            new PhysicalOptimizerRules.ParameterizedOptimizerRule<PhysicalPlan, LocalPhysicalOptimizerContext>() {
                @Override
                public PhysicalPlan rule(PhysicalPlan plan, LocalPhysicalOptimizerContext context) {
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
        LocalPhysicalPlanOptimizer customRulesLocalPhysicalPlanOptimizer = getCustomRulesLocalPhysicalPlanOptimizer(
            List.of(customRuleBatch)
        );
        Exception e = expectThrows(VerificationException.class, () -> customRulesLocalPhysicalPlanOptimizer.localOptimize(plan));
        assertThat(e.getMessage(), containsString("Output has changed from"));
        assertThat(e.getMessage(), containsString("integer -> datetime"));
        assertThat(e.getMessage(), containsString("integer -> keyword"));
    }

    public void testSinglePassRateOnSingleIndex() {
        var plan = plannerOptimizerTimeSeries.withAnalyzer(metricsAnalyzerAt(TransportVersion.current()).buildAnalyzer())
            .plan("TS k8s | STATS sum(rate(network.total_bytes_in)) BY pod, TBUCKET(5 minute)", EsqlTestUtils.TEST_SEARCH_STATS);
        var timeSeriesAggs = plan.collect(TimeSeriesAggregateExec.class);
        assertThat(timeSeriesAggs, hasSize(1));
        assertThat(timeSeriesAggs.getFirst().getMode(), equalTo(AggregatorMode.SINGLE));
        assertThat(Alias.unwrap(timeSeriesAggs.getFirst().aggregates().getFirst()), instanceOf(Rate.class));
        var outerModes = plan.collect(AggregateExec.class)
            .stream()
            .filter(agg -> agg instanceof TimeSeriesAggregateExec == false)
            .map(AggregateExec::getMode)
            .toList();
        assertThat(outerModes, containsInAnyOrder(AggregatorMode.INITIAL, AggregatorMode.FINAL));
        assertThat(plan.collect(ExchangeExec.class), hasSize(1));
    }

    public void testSinglePassRateOnMultipleIndices() {
        for (boolean enabled : List.of(false, true)) {
            assertSinglePassRateOnMultipleIndices(planSinglePassRateOnMultipleIndices(enabled, null), enabled);
            assertSinglePassRateOnMultipleIndices(planSinglePassRateOnMultipleIndices(enabled == false, enabled), enabled);
        }
    }

    private void assertSinglePassRateOnMultipleIndices(PhysicalPlan plan, boolean enabled) {
        var timeSeriesAggs = plan.collect(TimeSeriesAggregateExec.class);
        if (enabled) {
            assertThat(timeSeriesAggs, hasSize(1));
            assertThat(timeSeriesAggs.getFirst().getMode(), equalTo(AggregatorMode.SINGLE));
            assertThat(Alias.unwrap(timeSeriesAggs.getFirst().aggregates().getFirst()), instanceOf(Rate.class));
            assertThat(plan.collect(ExchangeExec.class), hasSize(1));
        } else {
            assertThat(timeSeriesAggs, hasSize(greaterThanOrEqualTo(1)));
            assertFalse(timeSeriesAggs.stream().anyMatch(agg -> agg.getMode() == AggregatorMode.SINGLE));
        }
    }

    private PhysicalPlan planSinglePassRateOnMultipleIndices(boolean flagEnabled, Boolean setValue) {
        String query = "TS * | STATS sum(rate(network.total_bytes_in)) BY pod, TBUCKET(5 minute)";
        String statementText = (setValue == null ? "" : "SET time_series_reduce_per_index=" + setValue + "; ") + query;
        var statement = EsqlTestUtils.TEST_PARSER.createStatement(statementText);
        var resolvedSettings = QuerySettings.resolve(
            Map.of(),
            statement,
            new SettingsValidationContext(false, Build.current().isSnapshot())
        );
        var configuration = new ConfigurationBuilder(EsqlTestUtils.configuration(QueryPragmas.EMPTY)).resolvedSettings(resolvedSettings)
            .build();
        var index = EsIndexGenerator.esIndex(
            "*",
            loadMapping("k8s-mappings.json"),
            Map.of("metrics-1", IndexMode.TIME_SERIES, "metrics-2", IndexMode.TIME_SERIES)
        );
        var analyzer = EsqlTestUtils.analyzer()
            .minimumTransportVersion(TransportVersion.current())
            .addIndex(IndexResolution.valid(index))
            .buildAnalyzer();
        var optimizer = new LogicalPlanOptimizer(
            new LogicalOptimizerContext(
                configuration,
                FoldContext.small(),
                TransportVersion.current(),
                EsqlFlags.withTimeSeriesReducePerIndex(flagEnabled)
            )
        );
        return new TestPlannerOptimizer(configuration, analyzer, optimizer).plan(query, EsqlTestUtils.TEST_SEARCH_STATS);
    }

    public void testDisableSinglePassWindowedAggregations() {
        String query = "TS k8s | STATS sum(rate(network.total_bytes_in, 10 minute)) BY pod, TBUCKET(5 minute)";
        for (String set : List.of("", "SET time_series_reduce_per_index=false; ", "SET time_series_reduce_per_index=true; ")) {
            var statement = EsqlTestUtils.TEST_PARSER.createStatement(set + query);
            var resolvedSettings = QuerySettings.resolve(
                Map.of(),
                statement,
                new SettingsValidationContext(false, Build.current().isSnapshot())
            );
            var configuration = new ConfigurationBuilder(EsqlTestUtils.configuration(QueryPragmas.EMPTY)).resolvedSettings(resolvedSettings)
                .build();
            var analyzer = metricsAnalyzerAt(TransportVersion.current()).buildAnalyzer();
            var plan = new TestPlannerOptimizer(configuration, analyzer).plan(query, EsqlTestUtils.TEST_SEARCH_STATS);
            var timeSeriesAggs = plan.collect(TimeSeriesAggregateExec.class);
            assertThat(timeSeriesAggs, hasSize(greaterThanOrEqualTo(1)));
            assertFalse(timeSeriesAggs.stream().anyMatch(agg -> agg.getMode() == AggregatorMode.SINGLE));
        }
    }

    public void testSinglePassDisabledByPragma() {
        var configuration = EsqlTestUtils.configuration(new QueryPragmas(Settings.builder().put("time_series_single_pass", false).build()));
        var analyzer = metricsAnalyzerAt(TransportVersion.current()).buildAnalyzer();
        var plan = new TestPlannerOptimizer(configuration, analyzer).plan(
            "TS k8s | STATS sum(rate(network.total_bytes_in)) BY pod, TBUCKET(5 minute)",
            EsqlTestUtils.TEST_SEARCH_STATS
        );
        var timeSeriesAggs = plan.collect(TimeSeriesAggregateExec.class);
        assertThat(timeSeriesAggs, hasSize(greaterThanOrEqualTo(1)));
        assertThat(timeSeriesAggs.stream().anyMatch(agg -> agg.getMode() == AggregatorMode.SINGLE), equalTo(false));
    }

    public void testRateOverWindowIsNotSinglePass() {
        var plan = plannerOptimizerTimeSeries.withAnalyzer(metricsAnalyzerAt(TransportVersion.current()).buildAnalyzer())
            .plan("TS k8s | STATS sum(rate(network.total_bytes_in, 10 minute)) BY TBUCKET(5 minute)", EsqlTestUtils.TEST_SEARCH_STATS);
        var timeSeriesAggs = plan.collect(TimeSeriesAggregateExec.class);
        assertThat(timeSeriesAggs, hasSize(greaterThanOrEqualTo(1)));
        assertThat(timeSeriesAggs.stream().anyMatch(agg -> agg.getMode() == AggregatorMode.SINGLE), equalTo(false));
    }

    public void testTranslateMetricsGroupedByTwoDimension() {
        var query = "TS k8s | STATS sum(rate(network.total_bytes_in)) BY cluster, pod";
        var plan = plannerOptimizerTimeSeries.withAnalyzer(metricsAnalyzerAt(DimensionValues.DIMENSION_VALUES_VERSION).buildAnalyzer())
            .plan(query, EsqlTestUtils.TEST_SEARCH_STATS);
        var project = as(plan, ProjectExec.class);
        var limit = as(project.child(), LimitExec.class);
        var unpack = as(limit.child(), UnpackDimsExec.class);
        var secondAgg = as(unpack.child(), AggregateExec.class);
        var pack = as(secondAgg.child(), PackDimsExec.class);
        var finalAgg = as(pack.child(), TimeSeriesAggregateExec.class);
        var sink = as(finalAgg.child(), ExchangeExec.class);
        ProjectExec projectExec = as(sink.child(), ProjectExec.class);
        EvalExec evalExec = as(projectExec.child(), EvalExec.class);
        ReadDimsExec readDimensions = as(evalExec.child(), ReadDimsExec.class);
        assertThat(Expressions.names(readDimensions.dims()), containsInAnyOrder("cluster", "pod"));
        assertThat(readDimensions.tsidAttribute().name(), equalTo("_tsid"));
        TimeSeriesAggregateExec partialAgg = as(readDimensions.child(), TimeSeriesAggregateExec.class);
        assertThat(partialAgg.aggregates(), hasSize(2));
        assertThat(Alias.unwrap(partialAgg.aggregates().get(0)), instanceOf(Rate.class));
        assertThat(Alias.unwrap(partialAgg.aggregates().get(1)), instanceOf(FirstDocId.class));
        FieldExtractExec readMetrics = as(partialAgg.child(), FieldExtractExec.class);
        assertThat(
            Expressions.names(readMetrics.attributesToExtract()),
            containsInAnyOrder("_tsid", "@timestamp", "network.total_bytes_in", TemporalityAttribute.NAME)
        );
        as(readMetrics.child(), EsQueryExec.class);
    }

    /**
     * The {@code _timeseries} container behind a {@code WITHOUT} grouping is read after the time-series aggregation,
     * once per {@code _tsid}, and never extracted below it.
     */
    public void testTimeSeriesMetadataReadOncePerSeries() {
        assumeTrue("requires WITHOUT grouping", EsqlCapabilities.Cap.ESQL_WITHOUT_GROUPING.isEnabled());
        var plan = plannerOptimizerTimeSeries.withAnalyzer(metricsAnalyzerAt(TransportVersion.current()).buildAnalyzer())
            .plan("TS k8s | STATS avg_cost = AVG(network.cost) BY WITHOUT(pod, region)", EsqlTestUtils.TEST_SEARCH_STATS);
        var readDims = plan.collect(ReadDimsExec.class);
        assertThat(readDims, hasSize(1));
        assertThat(readDims.getFirst().dims().getFirst(), instanceOf(TimeSeriesMetadataAttribute.class));
        assertTrue(GoldenTestCase.checkTimeSeriesMetadataLoadOncePerTimeSeries(plan));
    }

    /**
     * Without {@link ExtractDimensionFieldsAfterAggregation} the {@code _timeseries} container is extracted below the
     * time-series aggregation, once per sample, and the check the golden tests run on every local plan fails.
     */
    @SuppressWarnings("unchecked")
    public void testTimeSeriesMetadataReadPerSampleFailsCheck() {
        assumeTrue("requires WITHOUT grouping", EsqlCapabilities.Cap.ESQL_WITHOUT_GROUPING.isEnabled());
        var physicalPlan = new TestPlannerOptimizer(config, metricsAnalyzerAt(TransportVersion.current()).buildAnalyzer()).distributedPlan(
            "TS k8s | STATS avg_cost = AVG(network.cost) BY WITHOUT(pod, region)"
        );
        var logicalOptimizer = new LocalLogicalPlanOptimizer(
            new LocalLogicalOptimizerContext(config, FoldContext.small(), EsqlTestUtils.TEST_SEARCH_STATS)
        );
        // an optimizer that filters out the ExtractDimensionFieldsAfterAggregation rule
        var physicalOptimizer = new LocalPhysicalPlanOptimizer(
            new LocalPhysicalOptimizerContext(
                PlannerSettings.DEFAULTS,
                new EsqlFlags(true),
                config,
                FoldContext.small(),
                EsqlTestUtils.TEST_SEARCH_STATS
            )
        ) {
            @Override
            protected List<Batch<PhysicalPlan>> batches() {
                var oldBatches = super.batches();
                List<Batch<PhysicalPlan>> newBatches = new ArrayList<>(oldBatches.size());
                for (var batch : oldBatches) {
                    List<Rule<?, PhysicalPlan>> rules = new ArrayList<>(List.of(batch.rules()));
                    rules.removeIf(r -> r instanceof ExtractDimensionFieldsAfterAggregation);
                    newBatches.add(batch.with(rules.toArray(Rule[]::new)));
                }
                return newBatches;
            }
        };
        var plan = PlannerUtils.localPlan(physicalPlan, logicalOptimizer, physicalOptimizer, null);
        assertThat(plan.collect(ReadDimsExec.class), hasSize(0));
        assertFalse(GoldenTestCase.checkTimeSeriesMetadataLoadOncePerTimeSeries(plan));
    }

    /**
     * Grouping by the same dimension twice ({@code cluster} and {@code c2 = cluster}) must read the dimension once.
     * Regression test for https://github.com/elastic/elasticsearch/issues/166793.
     */
    public void testTranslateMetricsGroupedBySameDimensionTwice() {
        var query = "TS k8s | STATS sum(rate(network.total_bytes_in)) BY cluster, c2 = cluster, pod";
        for (TransportVersion version : List.of(DimensionValues.DIMENSION_VALUES_VERSION, PackDimsAgg.PACK_DIMS_AGG_VERSION)) {
            var plan = plannerOptimizerTimeSeries.withAnalyzer(metricsAnalyzerAt(version).buildAnalyzer())
                .plan(query, EsqlTestUtils.TEST_SEARCH_STATS);
            List<ReadDimsExec> readDims = new ArrayList<>();
            plan.forEachDown(ReadDimsExec.class, readDims::add);
            assertThat(readDims, hasSize(1));
            assertThat(Expressions.names(readDims.get(0).dims()), containsInAnyOrder("cluster", "pod"));
        }
    }

    /**
     * A window that is not an exact multiple of the time bucket ({@code 7m = 5m + 2m}) is decomposed by
     * {@code InsertPartialWindowAggregates} into the full windowed aggregate plus a partial sibling with no window,
     * filtered to the trailing remainder. Both execute as ordinary aggregates on the data node (INITIAL) and are
     * paired only on the coordinator (FINAL); the sibling's state crosses the exchange as ordinary intermediate
     * attributes.
     */
    public void testNonMultipleWindowInsertsPartialAggregate() {
        var query = "TS k8s | STATS sum(rate(network.total_bytes_in, 7 minute)) BY TBUCKET(5 minute)";
        var plan = plannerOptimizerTimeSeries.withAnalyzer(metricsAnalyzerAt(DimensionValues.DIMENSION_VALUES_VERSION).buildAnalyzer())
            .plan(query, EsqlTestUtils.TEST_SEARCH_STATS);
        List<TimeSeriesAggregateExec> tsAggs = new ArrayList<>();
        plan.forEachDown(TimeSeriesAggregateExec.class, tsAggs::add);
        assertThat(tsAggs, hasSize(2));
        assertThat(tsAggs.get(0).getMode(), equalTo(AggregatorMode.FINAL));
        assertThat(tsAggs.get(1).getMode(), equalTo(AggregatorMode.INITIAL));
        for (TimeSeriesAggregateExec agg : tsAggs) {
            Rate full = null;
            for (NamedExpression ne : agg.aggregates()) {
                if (Alias.unwrap(ne) instanceof Rate rate && rate.hasWindow()) {
                    full = rate;
                }
            }
            assertNotNull("expected the windowed rate in " + agg.getMode(), full);
            assertThat(full.window().fold(FoldContext.small()), equalTo(Duration.ofMinutes(7)));
            assertFalse(full.hasFilter());
            AggregateFunction sibling = InsertPartialWindowAggregates.findPartialSibling(
                agg.aggregates(),
                full,
                Duration.ofMinutes(2),
                FoldContext.small()
            );
            assertNotNull("expected a partial sibling for the 7m window over 5m buckets in " + agg.getMode(), sibling);
            assertThat(sibling, instanceOf(Rate.class));
            assertFalse(sibling.hasWindow());
            assertThat(sibling.filter(), instanceOf(WindowFilter.class));
        }
        TimeSeriesAggregateExec finalAgg = tsAggs.get(0);
        assertTrue(
            "expected the sibling's state in the intermediate attributes",
            finalAgg.intermediateAttributes().stream().anyMatch(a -> a.name().contains("$partial"))
        );
        var exchange = as(finalAgg.child(), ExchangeExec.class);
        assertThat(exchange.output(), equalTo(finalAgg.intermediateAttributes()));
    }

    /**
     * The exchange that {@code InsertPartialWindowAggregates} rebuilds around the widened aggregate is the same hop as the one it
     * replaces, so it keeps the exchange id and plan id. Otherwise the plan logs of the stages before and after the rule would
     * show two different hops.
     */
    public void testInsertPartialWindowAggregatesKeepsTheIdentityOfTheExchange() {
        var planner = plannerOptimizerTimeSeries.withAnalyzer(metricsAnalyzerAt(DimensionValues.DIMENSION_VALUES_VERSION).buildAnalyzer());
        PhysicalPlan before = planner.physicalPlan("TS k8s | STATS sum(rate(network.total_bytes_in, 7 minute)) BY TBUCKET(5 minute)");
        PhysicalPlan after = new InsertPartialWindowAggregates().apply(before);

        List<ExchangeExec> exchangesBefore = new ArrayList<>();
        before.forEachDown(ExchangeExec.class, exchangesBefore::add);
        List<ExchangeExec> exchangesAfter = new ArrayList<>();
        after.forEachDown(ExchangeExec.class, exchangesAfter::add);
        assertThat(exchangesBefore, hasSize(1));
        assertThat(exchangesAfter, hasSize(1));
        ExchangeExec exchangeBefore = exchangesBefore.get(0);
        ExchangeExec exchangeAfter = exchangesAfter.get(0);
        assertNotSame("the rule should have planted a partial sibling and rebuilt the exchange", exchangeBefore, exchangeAfter);
        assertThat(exchangeAfter.exchange(), equalTo(exchangeBefore.exchange()));
        assertThat(exchangeAfter.planId(), equalTo(exchangeBefore.planId()));
    }

    /**
     * Windows leaving the same remainder over the same input share one partial sibling: {@code 7m} and {@code 12m}
     * over 5-minute buckets both need the trailing {@code 2m}, so only one sibling is planted.
     */
    public void testNonMultipleWindowsShareOnePartialAggregate() {
        var query = "TS k8s"
            + " | STATS sum(rate(network.total_bytes_in, 7 minute)), avg(rate(network.total_bytes_in, 12 minute))"
            + " BY TBUCKET(5 minute)";
        var plan = plannerOptimizerTimeSeries.withAnalyzer(metricsAnalyzerAt(DimensionValues.DIMENSION_VALUES_VERSION).buildAnalyzer())
            .plan(query, EsqlTestUtils.TEST_SEARCH_STATS);
        List<TimeSeriesAggregateExec> tsAggs = new ArrayList<>();
        plan.forEachDown(TimeSeriesAggregateExec.class, tsAggs::add);
        assertThat(tsAggs, hasSize(2));
        for (TimeSeriesAggregateExec agg : tsAggs) {
            List<Rate> rates = new ArrayList<>();
            for (NamedExpression ne : agg.aggregates()) {
                if (Alias.unwrap(ne) instanceof Rate rate) {
                    rates.add(rate);
                }
            }
            // the 7m and 12m windows plus one shared sibling
            assertThat(rates, hasSize(3));
            Rate full7m = rates.stream().filter(r -> windowOf(r).equals(Duration.ofMinutes(7))).findFirst().orElseThrow();
            Rate full12m = rates.stream().filter(r -> windowOf(r).equals(Duration.ofMinutes(12))).findFirst().orElseThrow();
            AggregateFunction sibling7m = InsertPartialWindowAggregates.findPartialSibling(
                agg.aggregates(),
                full7m,
                Duration.ofMinutes(2),
                FoldContext.small()
            );
            AggregateFunction sibling12m = InsertPartialWindowAggregates.findPartialSibling(
                agg.aggregates(),
                full12m,
                Duration.ofMinutes(2),
                FoldContext.small()
            );
            assertNotNull(sibling7m);
            assertSame("both windows must share the one planted sibling", sibling7m, sibling12m);
        }
    }

    /**
     * A pre-existing aggregate with the sibling's exact shape is reused instead of planting a duplicate: a window
     * smaller than the bucket is rewritten by the analyzer to the same filtered, windowless form, so the {@code 2m}
     * aggregate below doubles as the partial sibling of the {@code 7m} window.
     */
    public void testNonMultipleWindowReusesSmallWindowAggregate() {
        var query = "TS k8s"
            + " | STATS min(max_over_time(network.bytes_in, 2 minute)), avg(max_over_time(network.bytes_in, 7 minute))"
            + " BY TBUCKET(5 minute)";
        var plan = plannerOptimizerTimeSeries.withAnalyzer(metricsAnalyzerAt(DimensionValues.DIMENSION_VALUES_VERSION).buildAnalyzer())
            .plan(query, EsqlTestUtils.TEST_SEARCH_STATS);
        List<TimeSeriesAggregateExec> tsAggs = new ArrayList<>();
        plan.forEachDown(TimeSeriesAggregateExec.class, tsAggs::add);
        assertThat(tsAggs, hasSize(2));
        for (TimeSeriesAggregateExec agg : tsAggs) {
            List<Max> maxes = new ArrayList<>();
            for (NamedExpression ne : agg.aggregates()) {
                if (Alias.unwrap(ne) instanceof Max max) {
                    maxes.add(max);
                }
            }
            // no third aggregate is planted: the rewritten 2m window is the sibling
            assertThat(maxes, hasSize(2));
            Max full7m = maxes.stream().filter(AggregateFunction::hasWindow).findFirst().orElseThrow();
            Max smallWindow = maxes.stream().filter(m -> m.hasWindow() == false).findFirst().orElseThrow();
            AggregateFunction sibling = InsertPartialWindowAggregates.findPartialSibling(
                agg.aggregates(),
                full7m,
                Duration.ofMinutes(2),
                FoldContext.small()
            );
            assertSame("the 7m window must reuse the rewritten 2m aggregate as its sibling", smallWindow, sibling);
        }
    }

    /**
     * A filtered aggregate with a non-multiple window gets a sibling whose filter is the aggregate's own filter
     * extended by the {@link WindowFilter} over the remainder, and the sibling is still found by its structural
     * signature.
     */
    public void testNonMultipleWindowWithFilteredAggregate() {
        var query = "TS k8s" + " | STATS sum(rate(network.total_bytes_in, 7 minute)) WHERE pod == \"one\"" + " BY TBUCKET(5 minute)";
        var plan = plannerOptimizerTimeSeries.withAnalyzer(metricsAnalyzerAt(DimensionValues.DIMENSION_VALUES_VERSION).buildAnalyzer())
            .plan(query, EsqlTestUtils.TEST_SEARCH_STATS);
        List<TimeSeriesAggregateExec> tsAggs = new ArrayList<>();
        plan.forEachDown(TimeSeriesAggregateExec.class, tsAggs::add);
        assertThat(tsAggs, hasSize(2));
        for (TimeSeriesAggregateExec agg : tsAggs) {
            Rate full = null;
            for (NamedExpression ne : agg.aggregates()) {
                if (Alias.unwrap(ne) instanceof Rate rate && rate.hasWindow()) {
                    full = rate;
                }
            }
            assertNotNull(full);
            assertTrue("the inline filter must stay on the windowed aggregate", full.hasFilter());
            AggregateFunction sibling = InsertPartialWindowAggregates.findPartialSibling(
                agg.aggregates(),
                full,
                Duration.ofMinutes(2),
                FoldContext.small()
            );
            assertNotNull("expected a partial sibling despite the aggregate's own filter", sibling);
            List<Expression> conjuncts = Predicates.splitAnd(sibling.filter());
            assertThat(conjuncts, hasSize(2));
            assertTrue("the sibling keeps the aggregate's own filter as a conjunct", conjuncts.stream().anyMatch(full.filter()::equals));
            assertTrue("the sibling adds the remainder filter", conjuncts.stream().anyMatch(c -> c instanceof WindowFilter));
        }
    }

    /**
     * An exact multiple needs no partial state: the final phase merges whole buckets, so no sibling is planted and
     * the plan is unchanged.
     */
    public void testExactMultipleWindowPlansNoPartialAggregate() {
        var query = "TS k8s | STATS sum(rate(network.total_bytes_in, 10 minute)) BY TBUCKET(5 minute)";
        var plan = plannerOptimizerTimeSeries.withAnalyzer(metricsAnalyzerAt(DimensionValues.DIMENSION_VALUES_VERSION).buildAnalyzer())
            .plan(query, EsqlTestUtils.TEST_SEARCH_STATS);
        List<TimeSeriesAggregateExec> tsAggs = new ArrayList<>();
        plan.forEachDown(TimeSeriesAggregateExec.class, tsAggs::add);
        assertThat(tsAggs, hasSize(2));
        for (TimeSeriesAggregateExec agg : tsAggs) {
            List<Rate> rates = new ArrayList<>();
            for (NamedExpression ne : agg.aggregates()) {
                if (Alias.unwrap(ne) instanceof Rate rate) {
                    rates.add(rate);
                }
            }
            assertThat(rates, hasSize(1));
            assertThat(windowOf(rates.get(0)), equalTo(Duration.ofMinutes(10)));
            assertFalse(rates.get(0).hasFilter());
        }
        TimeSeriesAggregateExec finalAgg = tsAggs.get(0);
        assertFalse(finalAgg.intermediateAttributes().stream().anyMatch(a -> a.name().contains("$partial")));
    }

    private static Duration windowOf(AggregateFunction af) {
        return af.hasWindow() ? (Duration) af.window().fold(FoldContext.small()) : Duration.ZERO;
    }

    /**
     * ProjectExec[[first_name{f}#6]]
     * \_TopNExec[[Order[last_name{f}#9,ASC,LAST]],1000[INTEGER],100]
     *   \_ExchangeExec[[first_name{f}#6, last_name{f}#9],false]
     *     \_ProjectExec[[first_name{f}#6, last_name{f}#9]]
     *       \_FieldExtractExec[first_name{f}#6, last_name{f}#9][],[]
     *         \_EsQueryExec[test], indexMode[standard], [_doc{f}#16], limit[1000],
     *              sort[[FieldSort[field=last_name{f}#9, direction=ASC, nulls=LAST]]] estimatedRowSize[116]
     *              queryBuilderAndTags [[QueryBuilderAndTags[query=null, tags=[]]]]
     */
    public void testTopNUsesSortedInputFromDataNodes() {
        String query = """
              from test
            | sort last_name
            | keep first_name
            """;
        var plan = plannerOptimizer.plan(query);

        var projectExec = as(plan, ProjectExec.class);
        var topNExec = as(projectExec.child(), TopNExec.class);
        assertThat(topNExec.inputOrdering(), equalTo(TopNOperator.InputOrdering.SORTED));
        var exchangeExec = as(topNExec.child(), ExchangeExec.class);
        var projectDataNode = as(exchangeExec.child(), ProjectExec.class);
        var fieldExtract = as(projectDataNode.child(), FieldExtractExec.class);
        var esQueryExec = as(fieldExtract.child(), EsQueryExec.class);
        var sorts = esQueryExec.sorts();
        assertThat(sorts.size(), equalTo(1));
        assertThat(sorts.getFirst().field().name(), equalTo("last_name"));
    }

    public void testLimitByNotPushedToSource() {
        var plan = plannerOptimizer.plan("""
            from test
            | limit 10 by first_name
            """);

        var limit = as(plan, LimitExec.class);

        var limitBy = as(limit.child(), LimitByExec.class);
        assertThat(limitBy.limitPerGroup().fold(FoldContext.small()), is(10));
        assertThat(limitBy.groupings(), hasSize(1));
        assertThat(Expressions.names(limitBy.groupings()), contains("first_name"));

        // LIMIT BY must NOT push the limit into EsQueryExec
        var sources = plan.collectLeaves().stream().filter(EsQueryExec.class::isInstance).toList();
        assertThat(sources, hasSize(1));
        assertThat(((EsQueryExec) sources.get(0)).limit(), is(nullValue()));
    }

    public void testLimitByMultipleKeys() {
        var plan = plannerOptimizer.plan("""
            from test
            | limit 5 by first_name, last_name
            """);

        var limit = as(plan, LimitExec.class);

        var limitBy = as(limit.child(), LimitByExec.class);
        assertThat(limitBy.limitPerGroup().fold(FoldContext.small()), is(5));
        assertThat(limitBy.groupings(), hasSize(2));
        assertThat(Expressions.names(limitBy.groupings()), contains("first_name", "last_name"));

        var sources = plan.collectLeaves().stream().filter(EsQueryExec.class::isInstance).toList();
        assertThat(sources, hasSize(1));
        assertThat(((EsQueryExec) sources.get(0)).limit(), is(nullValue()));
    }

    public void testLimitByWithFilter() {
        var plan = plannerOptimizer.plan("""
            from test
            | where salary > 1000
            | limit 10 by first_name
            """);

        var limit = as(plan, LimitExec.class);

        var limitBy = as(limit.child(), LimitByExec.class);
        assertThat(limitBy.limitPerGroup().fold(FoldContext.small()), is(10));
        assertThat(limitBy.groupings(), hasSize(1));
        assertThat(Expressions.names(limitBy.groupings()), contains("first_name"));

        // Filter should be pushed to source but limit should not
        var sources = plan.collectLeaves().stream().filter(EsQueryExec.class::isInstance).toList();
        assertThat(sources, hasSize(1));
        var source = (EsQueryExec) sources.get(0);
        assertThat(source.limit(), is(nullValue()));
        assertThat(source.query(), is(not(nullValue())));
    }

    /**
     * {@code
     * ProjectExec[[first_name{f}#10, last_name{f}#13, salary{f}#14, languages{f}#12]]
     * \_TopNByExec[[Order[salary{f}#14,DESC,LAST]],5[INTEGER],[languages{f}#12],108]
     *   \_ExchangeExec[[first_name{f}#10, languages{f}#12, last_name{f}#13, salary{f}#14],false]
     *     \_ProjectExec[[first_name{f}#10, languages{f}#12, last_name{f}#13, salary{f}#14]]
     *       \_FieldExtractExec[first_name{f}#10, last_name{f}#13][],[]
     *         \_TopNByExec[[Order[salary{f}#14,DESC,LAST]],5[INTEGER],[languages{f}#12],128]
     *           \_FieldExtractExec[salary{f}#14, languages{f}#12][],[]
     *             \_EsQueryExec[test], indexMode[standard], [_doc{f}#20], limit[], sort[] estimatedRowSize[12]
     *             queryBuilderAndTags [[QueryBuilderAndTags[query=null, tags=[]]]]
     * }
     */
    public void testSortWithLimitBy() {
        String query = """
             FROM test
            | SORT salary DESC NULLS LAST
            | LIMIT 5 BY languages
            | KEEP first_name, last_name, salary, languages""";
        PhysicalPlan plan = plannerOptimizer.plan(query);

        var project = as(plan, ProjectExec.class);
        var limit = as(project.child(), LimitExec.class);
        var topNBy = as(limit.child(), TopNByExec.class);

        assertThat(as(as(topNBy.limitPerGroup(), Literal.class).value(), Integer.class), equalTo(5));
        assertThat(topNBy.groupings(), hasSize(1));
        var fieldAttr = as(topNBy.groupings().get(0), FieldAttribute.class);
        assertThat(fieldAttr.name(), equalTo("languages"));

        var topNOrder = topNBy.order();
        assertThat(topNOrder.size(), equalTo(1));
        var order = as(topNOrder.get(0), Order.class);
        assertThat(as(order.child(), FieldAttribute.class).name(), equalTo("salary"));
        assertThat(order.direction(), equalTo(Order.OrderDirection.DESC));
        assertThat(order.nullsPosition(), equalTo(Order.NullsPosition.LAST));
        assertThat(topNBy.outputOrdering(), equalTo(GroupedTopNOperator.OutputOrdering.SORTED));

        var exchangeExec = as(topNBy.child(), ExchangeExec.class);
        var projectDataNode = as(exchangeExec.child(), ProjectExec.class);
        var fieldExtractDataNode = as(projectDataNode.child(), FieldExtractExec.class);
        var topNExec = as(fieldExtractDataNode.child(), TopNByExec.class);
        assertThat(topNExec.outputOrdering(), equalTo(GroupedTopNOperator.OutputOrdering.NOT_SORTED));
        var fieldExtractExec = as(topNExec.child(), FieldExtractExec.class);
        var esQueryExec = as(fieldExtractExec.child(), EsQueryExec.class);
    }

    private boolean isMultiTypeEsField(Expression e) {
        return e instanceof FieldAttribute fa && fa.field() instanceof UnionTypeEsField;
    }

    /** The type the fields of the test index are read as, which is how the statistics name the type of a field. */
    private static DataType mappedTypeOf(FieldAttribute.FieldName field) {
        return switch (field.string()) {
            case "hire_date" -> DataType.DATETIME;
            case "emp_no", "salary", "languages" -> DataType.INTEGER;
            default -> DataType.LONG;
        };
    }

    private static SearchStats exactMinMaxStats(boolean hasValues, long min, long max) {
        return new TestSearchStats() {
            @Override
            public SearchStats.ExactMinMax exactMinMax(FieldAttribute.FieldName field) {
                return hasValues
                    ? new SearchStats.ExactMinMax(true, min, max, mappedTypeOf(field))
                    : SearchStats.ExactMinMax.noValues(mappedTypeOf(field));
            }
        };
    }

    private static LocalSourceExec singleLocalSource(PhysicalPlan plan) {
        List<LocalSourceExec> found = new ArrayList<>();
        plan.forEachDown(LocalSourceExec.class, found::add);
        assertThat(found, hasSize(1));
        return found.get(0);
    }

    /** MIN and MAX of dates become one row of the segment bounds, and the index is not read at all. */
    public void testMinMaxAnsweredFromExactStats() {
        var plan = plannerOptimizer.plan("from test | stats min(hire_date), max(hire_date)", exactMinMaxStats(true, 100L, 900L));
        assertThat(plan.anyMatch(EsQueryExec.class::isInstance), is(false));
        assertThat(plan.anyMatch(EsStatsQueryExec.class::isInstance), is(false));
        var page = singleLocalSource(plan).supplier().peek();
        // the intermediate state of each aggregate: the value and whether a value was seen
        assertThat(page.getBlockCount(), equalTo(4));
        assertThat(as(page.getBlock(0), LongBlock.class).getLong(0), equalTo(100L));
        assertThat(as(page.getBlock(1), BooleanBlock.class).getBoolean(0), is(true));
        assertThat(as(page.getBlock(2), LongBlock.class).getLong(0), equalTo(900L));
        assertThat(as(page.getBlock(3), BooleanBlock.class).getBoolean(0), is(true));
    }

    public void testMinMaxOfIntegerAnsweredFromExactStats() {
        var plan = plannerOptimizer.plan("from test | stats max(salary)", exactMinMaxStats(true, -5L, 77L));
        var page = singleLocalSource(plan).supplier().peek();
        assertThat(as(page.getBlock(0), IntBlock.class).getInt(0), equalTo(77));
    }

    /** A {@code byte} field is read as an integer. */
    public void testMinMaxOfByteAnsweredFromExactStats() {
        var plan = plannerOptimizer.plan("from test | stats min(languages)", exactMinMaxStats(true, 1L, 5L));
        assertThat(as(singleLocalSource(plan).supplier().peek().getBlock(0), IntBlock.class).getInt(0), equalTo(1));
    }

    public void testMinMaxOfFieldWithoutValuesIsNotSeen() {
        var plan = plannerOptimizer.plan("from test | stats min(hire_date)", exactMinMaxStats(false, 0L, 0L));
        var page = singleLocalSource(plan).supplier().peek();
        assertThat(as(page.getBlock(1), BooleanBlock.class).getBoolean(0), is(false));
    }

    /** With a field that is not indexed there is no filter on the documents that hold a value, so every document is read. */
    public void testMinMaxAnsweredFromStatsWhenNoNonNullFilterIsInferred() {
        var stats = new TestSearchStats() {
            @Override
            public SearchStats.ExactMinMax exactMinMax(FieldAttribute.FieldName field) {
                return new SearchStats.ExactMinMax(true, 1L, 2L, mappedTypeOf(field));
            }

            @Override
            public boolean isIndexed(FieldAttribute.FieldName field) {
                return field.string().equals("salary") == false;
            }
        };
        var plan = plannerOptimizer.plan("from test | stats min(hire_date), max(salary)", stats);
        assertThat(plan.anyMatch(EsQueryExec.class::isInstance), is(false));
        singleLocalSource(plan);
    }

    /**
     * A field mapped as date in one index and date_nanos in another is read as date_nanos. A data node that holds only the date
     * shards sees the type date, and its bounds are milliseconds, which are not the nanoseconds the aggregate returns.
     */
    public void testMinMaxNotAnsweredFromStatsWhenTheFieldIsReadAsAnotherType() {
        var unionTypes = new TestPlannerOptimizer(EsqlTestUtils.TEST_CFG, makeAnalyzer(indexWithDateDateNanosUnionType()));
        var asked = new AtomicBoolean();
        String query = "from index* | stats min(date_and_date_nanos)";
        for (DataType mappedType : List.of(DataType.DATETIME, DataType.DATE_NANOS)) {
            asked.set(false);
            var stats = new TestSearchStats() {
                @Override
                public SearchStats.ExactMinMax exactMinMax(FieldAttribute.FieldName field) {
                    asked.set(true);
                    return new SearchStats.ExactMinMax(true, 1L, 2L, mappedType);
                }

                // Without the IS NOT NULL filter the optimizer infers, which stays above the source for a field that is converted
                // as it is read, the aggregate sits directly on the source.
                @Override
                public boolean isIndexed(FieldAttribute.FieldName field) {
                    return false;
                }

                @Override
                public boolean hasDocValues(FieldAttribute.FieldName field) {
                    return false;
                }
            };
            var plan = unionTypes.plan(query, stats);
            // the rule must reach the statistics for the type check to be what decides
            assertThat(mappedType.typeName(), asked.get(), is(true));
            assertThat(mappedType.typeName(), plan.anyMatch(LocalSourceExec.class::isInstance), is(mappedType == DataType.DATE_NANOS));
        }
    }

    /** A query that narrows the documents is rejected before the statistics, which read the segments of every shard, are asked. */
    public void testStatisticsAreNotReadForAQueryThatNarrowsTheDocuments() {
        var stats = new TestSearchStats() {
            @Override
            public SearchStats.ExactMinMax exactMinMax(FieldAttribute.FieldName field) {
                throw new AssertionError("the statistics must not be read for a filtered query");
            }
        };
        var plan = plannerOptimizer.plan("from test | where salary > 1000 | stats min(hire_date)", stats);
        assertThat(plan.anyMatch(LocalSourceExec.class::isInstance), is(false));
    }

    /** With a field extract preference a scan loads the values the way it asks, which the segment metadata may not describe. */
    public void testMinMaxNotAnsweredFromStatsWithAFieldExtractPreference() {
        var analyzer = makeAnalyzer("mapping-default.json");
        for (String query : List.of("from test | stats min(salary), max(salary)", "from test | stats min(hire_date), max(hire_date)")) {
            for (String preference : List.of("none", "stored", "doc_values")) {
                var configuration = EsqlTestUtils.configuration(
                    new QueryPragmas(Settings.builder().put("field_extract_preference", preference).build())
                );
                var plan = new TestPlannerOptimizer(configuration, analyzer).plan(query, exactMinMaxStats(true, 1L, 2L));
                assertThat(query + " " + preference, plan.anyMatch(LocalSourceExec.class::isInstance), is(preference.equals("none")));
            }
        }
    }

    /** Without exact statistics the query reads the index, as it always did. */
    public void testMinMaxNotAnsweredWithoutExactStats() {
        var plan = plannerOptimizer.plan("from test | stats min(hire_date), max(hire_date)");
        assertThat(plan.anyMatch(LocalSourceExec.class::isInstance), is(false));
        assertThat(plan.anyMatch(EsQueryExec.class::isInstance), is(true));
    }

    public void testMinMaxNotAnsweredFromStatsWhenTheQueryNarrowsTheDocuments() {
        var stats = exactMinMaxStats(true, 1L, 2L);
        for (String query : List.of(
            "from test | where salary > 1000 | stats min(hire_date)",
            "from test | limit 5 | stats min(hire_date)",
            "from test | stats min(hire_date) by languages",
            "from test | stats min(hire_date) where salary > 1000",
            "from test | stats min(hire_date) where salary > emp_no",
            "from test | stats min(hire_date) where salary > emp_no, max(hire_date)",
            "from test | sort salary | limit 5 | stats min(hire_date)",
            "from test | stats min(hire_date), sum(salary)",
            "from test | stats min(hire_date), count(*)",
            "from test | stats min(first_name)",
            "from test | stats min(to_double(salary))"
        )) {
            var plan = plannerOptimizer.plan(query, stats);
            assertThat(query, plan.anyMatch(LocalSourceExec.class::isInstance), is(false));
        }
    }

    private Stat queryStatsFor(PhysicalPlan plan) {
        var limit = as(plan, LimitExec.class);
        var agg = as(limit.child(), AggregateExec.class);
        var exg = as(agg.child(), ExchangeExec.class);
        var statSource = as(exg.child(), EsStatsQueryExec.class);
        return statSource.stat();
    }

    /**
     * Base class for random full text function test cases.
     * Each test case should implement the queryBuilder and query methods to return the expected QueryBuilder and query string.
     */
    private abstract class FullTextFunctionTestCase {
        private final Class<? extends FullTextFunction> fullTextFunction;
        private final Object queryString;
        private final String fieldName;

        protected FullTextFunctionTestCase(Class<? extends FullTextFunction> fullTextFunction, String fieldName, Object queryString) {
            this.fullTextFunction = fullTextFunction;
            this.fieldName = fieldName;
            this.queryString = queryString;
        }

        protected FullTextFunctionTestCase(Class<? extends FullTextFunction> fullTextFunction) {
            this(fullTextFunction, randomFrom("text", "keyword"), randomAlphaOfLengthBetween(5, 10));
        }

        public Class<? extends FullTextFunction> fullTextFunction() {
            return fullTextFunction;
        }

        public Object queryString() {
            return queryString;
        }

        public String fieldName() {
            return fieldName;
        }

        /**
         * Returns the expected QueryBuilder for the full text function.
         */
        public abstract QueryBuilder queryBuilder();

        /**
         * Returns the query as a string representation that can be used in the ESQL query.
         * @return
         */
        public abstract String esqlQuery();
    }

    private class MatchFunctionTestCase extends FullTextFunctionTestCase {
        MatchFunctionTestCase() {
            super(Match.class);
        }

        @Override
        public QueryBuilder queryBuilder() {
            return new MatchQueryBuilder(fieldName(), queryString()).lenient(true);
        }

        @Override
        public String esqlQuery() {
            return "match(" + fieldName() + ", \"" + queryString() + "\")";
        }
    }

    private class MatchOperatorTestCase extends FullTextFunctionTestCase {
        MatchOperatorTestCase() {
            super(MatchOperator.class);
        }

        @Override
        public QueryBuilder queryBuilder() {
            return new MatchQueryBuilder(fieldName(), queryString()).lenient(true);
        }

        @Override
        public String esqlQuery() {
            return fieldName() + ": \"" + queryString() + "\"";
        }
    }

    private class KqlFunctionTestCase extends FullTextFunctionTestCase {
        KqlFunctionTestCase() {
            super(Kql.class);
        }

        @Override
        public QueryBuilder queryBuilder() {
            return new KqlQueryBuilder(fieldName() + ": " + queryString());
        }

        @Override
        public String esqlQuery() {
            return "kql(\"" + fieldName() + ": " + queryString() + "\")";
        }
    }

    private class QueryStringFunctionTestCase extends FullTextFunctionTestCase {
        QueryStringFunctionTestCase() {
            super(QueryString.class);
        }

        @Override
        public QueryBuilder queryBuilder() {
            return new QueryStringQueryBuilder(fieldName() + ": " + queryString());
        }

        @Override
        public String esqlQuery() {
            return "qstr(\"" + fieldName() + ": " + queryString() + "\")";
        }
    }

    private class KnnFunctionTestCase extends FullTextFunctionTestCase {

        final int k;

        KnnFunctionTestCase() {
            super(Knn.class, "dense_vector", randomVector(randomIntBetween(10, 20)));
            k = randomIntBetween(1, 10);
        }

        @Override
        public QueryBuilder queryBuilder() {
            return new KnnVectorQueryBuilder(fieldName(), (float[]) queryString(), k, null, null, null, null);
        }

        @Override
        public String esqlQuery() {
            return "knn(" + fieldName() + ", " + Arrays.toString(((float[]) queryString())) + ", " + k + ")";
        }
    }

    // ── date_range pushdown tests ──────────────────────────────────────────────

    private Analyzer mvDecadesAnalyzer() {
        var mapping = loadMapping("mapping-mv_decades.json");
        var index = EsIndexGenerator.esIndex("mv_decades", mapping, Map.of("mv_decades", IndexMode.STANDARD));
        return makeAnalyzer(IndexResolution.valid(index));
    }

    /**
     * RANGE_WITHIN(date_range_field, literal_range) pushes a WITHIN range query to Lucene
     * and keeps a FilterExec in the plan for row-level recheck (RECHECK semantics).
     */
    public void testRangeWithinDateRangeFieldPushdown() {
        assumeTrue("requires DATE_RANGE_FIELD_TYPE_V6", EsqlCapabilities.Cap.DATE_RANGE_FIELD_TYPE_V6.isEnabled());
        var plan = plannerOptimizer.withAnalyzer(mvDecadesAnalyzer()).plan("""
            FROM mv_decades
            | WHERE range_within(date_range, TO_DATE_RANGE("1960-01-01..1970-01-01"))
            """, EsqlTestUtils.TEST_SEARCH_STATS);

        assertThat(plan.anyMatch(FilterExec.class::isInstance), is(true));

        var esQueryExec = (EsQueryExec) plan.collectLeaves()
            .stream()
            .filter(EsQueryExec.class::isInstance)
            .findFirst()
            .orElseThrow(() -> new AssertionError("no EsQueryExec leaf in plan"));
        var expected = unscore(
            rangeQuery("date_range").from("1960-01-01T00:00:00.000Z", true)
                .to("1970-01-01T00:00:00.000Z", false)
                .format("strict_date_optional_time")
                .relation("within")
        );
        assertThat(esQueryExec.query().toString(), equalTo(expected.toString()));
    }

    /**
     * RANGE_WITHIN(date_field, literal_range) pushes a plain range query to Lucene (no relation, date field)
     * and keeps FilterExec for recheck.
     */
    public void testRangeWithinDateFieldPushdown() {
        assumeTrue("requires DATE_RANGE_FIELD_TYPE_V6", EsqlCapabilities.Cap.DATE_RANGE_FIELD_TYPE_V6.isEnabled());
        var plan = plannerOptimizer.withAnalyzer(mvDecadesAnalyzer()).plan("""
            FROM mv_decades
            | WHERE range_within(event_dates, TO_DATE_RANGE("1960-01-01..1970-01-01"))
            """, EsqlTestUtils.TEST_SEARCH_STATS);

        assertThat(plan.anyMatch(FilterExec.class::isInstance), is(true));

        var esQueryExec = (EsQueryExec) plan.collectLeaves()
            .stream()
            .filter(EsQueryExec.class::isInstance)
            .findFirst()
            .orElseThrow(() -> new AssertionError("no EsQueryExec leaf in plan"));
        var expected = unscore(
            rangeQuery("event_dates").from("1960-01-01T00:00:00.000Z", true)
                .to("1970-01-01T00:00:00.000Z", false)
                .format("strict_date_optional_time")
        );
        assertThat(esQueryExec.query().toString(), equalTo(expected.toString()));
    }

    /**
     * RANGE_INTERSECTS(date_range_field, literal_range) pushes an INTERSECTS range query to Lucene
     * and keeps FilterExec for recheck.
     */
    public void testRangeIntersectsDateRangeFieldPushdown() {
        assumeTrue("requires DATE_RANGE_FIELD_TYPE_V6", EsqlCapabilities.Cap.DATE_RANGE_FIELD_TYPE_V6.isEnabled());
        var plan = plannerOptimizer.withAnalyzer(mvDecadesAnalyzer()).plan("""
            FROM mv_decades
            | WHERE range_intersects(date_range, TO_DATE_RANGE("1960-01-01..1970-01-01"))
            """, EsqlTestUtils.TEST_SEARCH_STATS);

        assertThat(plan.anyMatch(FilterExec.class::isInstance), is(true));

        var esQueryExec = (EsQueryExec) plan.collectLeaves()
            .stream()
            .filter(EsQueryExec.class::isInstance)
            .findFirst()
            .orElseThrow(() -> new AssertionError("no EsQueryExec leaf in plan"));
        var expected = unscore(
            rangeQuery("date_range").from("1960-01-01T00:00:00.000Z", true)
                .to("1970-01-01T00:00:00.000Z", false)
                .format("strict_date_optional_time")
                .relation("intersects")
        );
        assertThat(esQueryExec.query().toString(), equalTo(expected.toString()));
    }

    /**
     * RANGE_INTERSECTS(date_field, literal_range) pushes a plain range query to Lucene (no relation)
     * and keeps FilterExec for recheck.
     */
    public void testRangeIntersectsDateFieldPushdown() {
        assumeTrue("requires DATE_RANGE_FIELD_TYPE_V6", EsqlCapabilities.Cap.DATE_RANGE_FIELD_TYPE_V6.isEnabled());
        var plan = plannerOptimizer.withAnalyzer(mvDecadesAnalyzer()).plan("""
            FROM mv_decades
            | WHERE range_intersects(event_dates, TO_DATE_RANGE("1960-01-01..1970-01-01"))
            """, EsqlTestUtils.TEST_SEARCH_STATS);

        assertThat(plan.anyMatch(FilterExec.class::isInstance), is(true));

        var esQueryExec = (EsQueryExec) plan.collectLeaves()
            .stream()
            .filter(EsQueryExec.class::isInstance)
            .findFirst()
            .orElseThrow(() -> new AssertionError("no EsQueryExec leaf in plan"));
        var expected = unscore(
            rangeQuery("event_dates").from("1960-01-01T00:00:00.000Z", true)
                .to("1970-01-01T00:00:00.000Z", false)
                .format("strict_date_optional_time")
                .relation("intersects")
        );
        assertThat(esQueryExec.query().toString(), equalTo(expected.toString()));
    }

    /**
     * RANGE_CONTAINS(date_range_field, date_literal) is lowered to RANGE_WITHIN(date_literal, date_range_field)
     * via surrogate, which pushes a CONTAINS range query to Lucene and keeps FilterExec for recheck.
     */
    public void testRangeContainsDateRangeFieldPushdown() {
        assumeTrue("requires DATE_RANGE_FIELD_TYPE_V6", EsqlCapabilities.Cap.DATE_RANGE_FIELD_TYPE_V6.isEnabled());
        var plan = plannerOptimizer.withAnalyzer(mvDecadesAnalyzer()).plan("""
            FROM mv_decades
            | WHERE range_contains(date_range, TO_DATETIME("1965-06-01T00:00:00.000Z"))
            """, EsqlTestUtils.TEST_SEARCH_STATS);

        assertThat(plan.anyMatch(FilterExec.class::isInstance), is(true));

        var esQueryExec = (EsQueryExec) plan.collectLeaves()
            .stream()
            .filter(EsQueryExec.class::isInstance)
            .findFirst()
            .orElseThrow(() -> new AssertionError("no EsQueryExec leaf in plan"));
        var expected = unscore(
            rangeQuery("date_range").from("1965-06-01T00:00:00.000Z", true)
                .to("1965-06-01T00:00:00.000Z", true)
                .format("strict_date_optional_time")
                .relation("contains")
        );
        assertThat(esQueryExec.query().toString(), equalTo(expected.toString()));
    }

    /**
     * A mapping without fields gives the relation the {@code <no-fields>} placeholder. No field loader produces it,
     * so the data node evaluates it as null instead of failing the plan verification.
     */
    public void testNoFieldsPlaceholderIsNullOnDataNode() {
        var planner = noFieldsPlanner();
        for (String query : List.of("FROM empty", "FROM empty | LIMIT 5", "FROM empty | WHERE true")) {
            assertNoFieldsEvaluatedAsNull(query, planner.plan(query));
        }
    }

    /**
     * The data node reads a deserialized fragment whose {@code <no-fields>} attribute has a new name id.
     */
    public void testNoFieldsPlaceholderIsNullOnDataNodeAfterSerialization() {
        var planner = noFieldsPlanner();
        for (String query : List.of("FROM empty", "FROM empty | LIMIT 5", "FROM empty | WHERE true")) {
            assertNoFieldsEvaluatedAsNull(query, localPlanAfterSerialization(planner, query));
        }
    }

    /**
     * A stats or a lookup join over a mapping without fields: the data node plan builds, before and after serialization,
     * and loads no field.
     */
    public void testNoFieldsUnderStatsAndLookupJoin() {
        var planner = noFieldsPlanner();
        for (String query : List.of(
            "FROM empty | STATS c = count(*)",
            "FROM empty | STATS c = count(*) BY b = 1",
            "FROM empty | EVAL language_code = 1 | LOOKUP JOIN languages_lookup ON language_code"
        )) {
            for (PhysicalPlan plan : List.of(planner.plan(query), localPlanAfterSerialization(planner, query))) {
                assertThat(query + "\n" + plan, plan.collect(FieldExtractExec.class), empty());
            }
        }
    }

    /**
     * Plans {@code query} for the data node as it runs there: from a serialized fragment, which gives every attribute a new name id.
     */
    private PhysicalPlan localPlanAfterSerialization(TestPlannerOptimizer planner, String query) {
        PhysicalPlan dataNodePlan = PlannerUtils.breakPlanBetweenCoordinatorAndDataNode(planner.distributedPlan(query), config).v2();
        PhysicalPlan deserialized = SerializationTestUtils.serializeDeserialize(
            dataNodePlan,
            StreamOutput::writeNamedWriteable,
            in -> in.readNamedWriteable(PhysicalPlan.class),
            config
        );
        var localLogical = new LocalLogicalPlanOptimizer(
            new LocalLogicalOptimizerContext(config, FoldContext.small(), EsqlTestUtils.TEST_SEARCH_STATS)
        );
        var localPhysical = new LocalPhysicalPlanOptimizer(
            new LocalPhysicalOptimizerContext(
                PlannerSettings.DEFAULTS,
                new EsqlFlags(true),
                config,
                FoldContext.small(),
                EsqlTestUtils.TEST_SEARCH_STATS
            )
        );
        return PlannerUtils.localPlan(deserialized, localLogical, localPhysical, null);
    }

    private TestPlannerOptimizer noFieldsPlanner() {
        var empty = EsIndexGenerator.esIndex("empty", Map.of(), Map.of("empty", IndexMode.STANDARD));
        return new TestPlannerOptimizer(config, makeAnalyzer(IndexResolution.valid(empty)));
    }

    private static void assertNoFieldsEvaluatedAsNull(String query, PhysicalPlan plan) {
        var nullAliases = plan.collect(EvalExec.class)
            .stream()
            .flatMap(eval -> eval.fields().stream())
            .filter(alias -> Analyzer.NO_FIELDS_NAME.equals(alias.name()))
            .toList();
        assertThat(query + "\n" + plan, nullAliases, hasSize(1));
        assertThat(as(nullAliases.getFirst().child(), Literal.class).value(), nullValue());
        assertThat(plan.collect(FieldExtractExec.class), empty());
    }

    /**
     * {@code COUNT(chunks)} must not become an exists query on {@code body}. The planned query cannot show it, as the
     * {@code IS NOT NULL} filter kept under the count leaves the rule no query to push into, so the rule is also applied directly
     * to an aggregation over the query.
     */
    public void testCountOfChunksIsNotPushedToSource() {
        var relation = SemanticChunksRelation.create();

        var countOfMessage = plannerOptimizer.plan(count(relation, relation.message()), IS_SV_STATS);
        var stat = as(as(countOfMessage.collectLeaves().getFirst(), EsStatsQueryExec.class).stat(), EsStatsQueryExec.BasicStat.class);
        assertThat(stat.query(), is(existsQuery("message")));

        var countOfChunks = plannerOptimizer.plan(count(relation, relation.chunks()), IS_SV_STATS);
        assertThat(countOfChunks.anyMatch(EsStatsQueryExec.class::isInstance), is(false));

        assertThat(pushStatsToSource(relation.message()), instanceOf(EsStatsQueryExec.class));
        var chunksAggregate = as(pushStatsToSource(relation.chunks()), AggregateExec.class);
        assertThat(as(chunksAggregate.child(), EsQueryExec.class).query(), is(nullValue()));
    }

    /**
     * Nothing is indexed under the chunk column, so a predicate or sort over it stays in the compute engine even though
     * {@code body} is indexed.
     */
    public void testPredicatesAndSortsOverChunksAreNotPushedToLucene() {
        var relation = SemanticChunksRelation.create();
        List<Expression> predicates = List.of(
            new IsNull(Source.EMPTY, relation.chunks()),
            new Equals(Source.EMPTY, relation.chunks(), Literal.keyword(Source.EMPTY, "x"), null)
        );
        for (Expression predicate : predicates) {
            var plan = plannerOptimizer.plan(limit(new Filter(Source.EMPTY, relation.relation(), predicate)), IS_SV_STATS);
            assertThat(predicate.toString(), plan.anyMatch(FilterExec.class::isInstance), is(true));
            assertThat(predicate.toString(), pushedQuery(plan), is(nullValue()));
        }
        // the same predicate over body is pushed, so the column is what stops it
        var onBody = plannerOptimizer.plan(
            limit(new Filter(Source.EMPTY, relation.relation(), new IsNull(Source.EMPTY, relation.body()))),
            IS_SV_STATS
        );
        assertThat(pushedQuery(onBody), is(notNullValue()));

        Order order = new Order(Source.EMPTY, relation.chunks(), Order.OrderDirection.ASC, Order.NullsPosition.LAST);
        var sorted = plannerOptimizer.plan(limit(new OrderBy(Source.EMPTY, relation.relation(), List.of(order))), IS_SV_STATS);
        assertThat(sorted.anyMatch(TopNExec.class::isInstance), is(true));
        var esQueryExec = as(sorted.collectLeaves().getFirst(), EsQueryExec.class);
        assertThat(esQueryExec.sorts(), is(nullValue()));
        Order bodyOrder = new Order(Source.EMPTY, relation.body(), Order.OrderDirection.ASC, Order.NullsPosition.LAST);
        var sortedBody = plannerOptimizer.plan(limit(new OrderBy(Source.EMPTY, relation.relation(), List.of(bodyOrder))), IS_SV_STATS);
        assertThat(as(sortedBody.collectLeaves().getFirst(), EsQueryExec.class).sorts(), hasSize(1));
    }

    private PhysicalPlan pushStatsToSource(FieldAttribute field) {
        EsQueryExec queryExec = new EsQueryExec(
            Source.EMPTY,
            "test",
            IndexMode.STANDARD,
            List.of(),
            null,
            null,
            null,
            List.of(new EsQueryExec.QueryBuilderAndTags(null, List.of()))
        );
        Alias count = new Alias(Source.EMPTY, "c", new Count(Source.EMPTY, field));
        List<Attribute> intermediate = AbstractPhysicalOperationProviders.intermediateAttributes(List.of(count), List.of());
        var aggregate = new AggregateExec(Source.EMPTY, queryExec, List.of(), List.of(count), AggregatorMode.INITIAL, intermediate, null);
        var context = new LocalPhysicalOptimizerContext(
            PlannerSettings.DEFAULTS,
            EsqlFlags.DEFAULTS,
            config,
            FoldContext.small(),
            IS_SV_STATS
        );
        return new PushStatsToSource().apply(aggregate, context);
    }

    private static LogicalPlan count(SemanticChunksRelation relation, FieldAttribute field) {
        return new Aggregate(
            Source.EMPTY,
            relation.relation(),
            List.of(),
            List.of(new Alias(Source.EMPTY, "c", new Count(Source.EMPTY, field)))
        );
    }

    private static LogicalPlan limit(LogicalPlan child) {
        return new Limit(Source.EMPTY, new Literal(Source.EMPTY, 10, DataType.INTEGER), child);
    }
}
