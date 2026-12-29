/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.analysis;

import org.elasticsearch.Build;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.fieldcaps.FieldCapabilitiesIndexResponse;
import org.elasticsearch.action.fieldcaps.FieldCapabilitiesResponse;
import org.elasticsearch.action.fieldcaps.IndexFieldCapabilities;
import org.elasticsearch.action.fieldcaps.IndexFieldCapabilitiesBuilder;
import org.elasticsearch.common.logging.LoggerMessageFormat;
import org.elasticsearch.common.lucene.BytesRefs;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.analysis.IndexAnalyzers;
import org.elasticsearch.index.mapper.TimeSeriesParams;
import org.elasticsearch.inference.SimilarityMeasure;
import org.elasticsearch.inference.TaskType;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.test.TransportVersionUtils;
import org.elasticsearch.xpack.core.enrich.EnrichPolicy;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.LoadMapping;
import org.elasticsearch.xpack.esql.TestAnalyzer;
import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.esql.VersionMode;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.analysis.rules.ResolveHighlightIndexKey;
import org.elasticsearch.xpack.esql.approximation.ApproximationSettings;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.AnalyzedTextExpression;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.AttributeSet;
import org.elasticsearch.xpack.esql.core.expression.EntryExpression;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Expressions;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.MapExpression;
import org.elasticsearch.xpack.esql.core.expression.MetadataAttribute;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.expression.UnresolvedAttribute;
import org.elasticsearch.xpack.esql.core.expression.UnresolvedMetadataAttributeExpression;
import org.elasticsearch.xpack.esql.core.expression.UnresolvedTimestamp;
import org.elasticsearch.xpack.esql.core.expression.UnsupportedAttribute;
import org.elasticsearch.xpack.esql.core.expression.predicate.regex.RLikePatternList;
import org.elasticsearch.xpack.esql.core.expression.predicate.regex.WildcardPatternList;
import org.elasticsearch.xpack.esql.core.querydsl.QueryDslTimestampBoundsExtractor;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.core.type.IndexAnalyzerGroup;
import org.elasticsearch.xpack.esql.core.type.InvalidMappedField;
import org.elasticsearch.xpack.esql.core.type.InvalidMappedRoleField;
import org.elasticsearch.xpack.esql.core.type.KeywordEsField;
import org.elasticsearch.xpack.esql.core.type.PotentiallyUnmappedSingleTypeEsField;
import org.elasticsearch.xpack.esql.core.type.TextEsField;
import org.elasticsearch.xpack.esql.core.type.TypeConflictedField;
import org.elasticsearch.xpack.esql.core.type.UnionTypeEsField;
import org.elasticsearch.xpack.esql.core.type.UnsupportedEsField;
import org.elasticsearch.xpack.esql.enrich.ResolvedEnrichPolicy;
import org.elasticsearch.xpack.esql.expression.OnlySurrogateExpression;
import org.elasticsearch.xpack.esql.expression.Order;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Count;
import org.elasticsearch.xpack.esql.expression.function.aggregate.FilteredExpression;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Max;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Min;
import org.elasticsearch.xpack.esql.expression.function.fulltext.Match;
import org.elasticsearch.xpack.esql.expression.function.fulltext.MatchOperator;
import org.elasticsearch.xpack.esql.expression.function.fulltext.MatchPhrase;
import org.elasticsearch.xpack.esql.expression.function.fulltext.QueryString;
import org.elasticsearch.xpack.esql.expression.function.fulltext.SingleFieldFullTextFunction;
import org.elasticsearch.xpack.esql.expression.function.grouping.Bucket;
import org.elasticsearch.xpack.esql.expression.function.grouping.TBucket;
import org.elasticsearch.xpack.esql.expression.function.inference.CompletionFunction;
import org.elasticsearch.xpack.esql.expression.function.inference.TextEmbedding;
import org.elasticsearch.xpack.esql.expression.function.scalar.approximate.Random;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ConvertFunction;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToDateNanos;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToDatetime;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToDenseVector;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToInteger;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToIntegerBase;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToIntegerSurrogate;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToIp;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToIpLeadingZerosDecimal;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToIpLeadingZerosOctal;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToIpLeadingZerosRejected;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToLong;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToLongBase;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToLongSurrogate;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToString;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToText;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.Concat;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.Substring;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.regex.DeferredRegexExpression;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.regex.RLike;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.regex.RLikeList;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.regex.WildcardLike;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.regex.WildcardLikeList;
import org.elasticsearch.xpack.esql.expression.function.vector.Knn;
import org.elasticsearch.xpack.esql.expression.function.vector.Magnitude;
import org.elasticsearch.xpack.esql.expression.function.vector.VectorSimilarityFunction;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Or;
import org.elasticsearch.xpack.esql.expression.predicate.operator.arithmetic.Add;
import org.elasticsearch.xpack.esql.expression.predicate.operator.arithmetic.Sub;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.Equals;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThan;
import org.elasticsearch.xpack.esql.index.EsIndex;
import org.elasticsearch.xpack.esql.index.EsIndexGenerator;
import org.elasticsearch.xpack.esql.index.IndexProperties;
import org.elasticsearch.xpack.esql.index.IndexResolution;
import org.elasticsearch.xpack.esql.parser.ParsingException;
import org.elasticsearch.xpack.esql.parser.QueryParams;
import org.elasticsearch.xpack.esql.plan.IndexPattern;
import org.elasticsearch.xpack.esql.plan.QuerySettings;
import org.elasticsearch.xpack.esql.plan.ResolvedSettings;
import org.elasticsearch.xpack.esql.plan.logical.Aggregate;
import org.elasticsearch.xpack.esql.plan.logical.Dedup;
import org.elasticsearch.xpack.esql.plan.logical.Dissect;
import org.elasticsearch.xpack.esql.plan.logical.Enrich;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.Fork;
import org.elasticsearch.xpack.esql.plan.logical.Highlight;
import org.elasticsearch.xpack.esql.plan.logical.InlineStats;
import org.elasticsearch.xpack.esql.plan.logical.IpLocation;
import org.elasticsearch.xpack.esql.plan.logical.Limit;
import org.elasticsearch.xpack.esql.plan.logical.LimitBy;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.Lookup;
import org.elasticsearch.xpack.esql.plan.logical.MvExpand;
import org.elasticsearch.xpack.esql.plan.logical.OrderBy;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.plan.logical.RegisteredDomain;
import org.elasticsearch.xpack.esql.plan.logical.Row;
import org.elasticsearch.xpack.esql.plan.logical.TimeSeriesAggregate;
import org.elasticsearch.xpack.esql.plan.logical.UnionAll;
import org.elasticsearch.xpack.esql.plan.logical.UnresolvedRelation;
import org.elasticsearch.xpack.esql.plan.logical.UriParts;
import org.elasticsearch.xpack.esql.plan.logical.UserAgent;
import org.elasticsearch.xpack.esql.plan.logical.fuse.FuseScoreEval;
import org.elasticsearch.xpack.esql.plan.logical.inference.Completion;
import org.elasticsearch.xpack.esql.plan.logical.inference.Decision;
import org.elasticsearch.xpack.esql.plan.logical.inference.DenseVector;
import org.elasticsearch.xpack.esql.plan.logical.inference.Rerank;
import org.elasticsearch.xpack.esql.plan.logical.join.AntiJoin;
import org.elasticsearch.xpack.esql.plan.logical.join.LookupJoin;
import org.elasticsearch.xpack.esql.plan.logical.join.MarkJoin;
import org.elasticsearch.xpack.esql.plan.logical.join.SemiJoin;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalRelation;
import org.elasticsearch.xpack.esql.session.Configuration;
import org.elasticsearch.xpack.esql.session.ConfigurationBuilder;
import org.elasticsearch.xpack.esql.session.ExemplarsSettings;
import org.elasticsearch.xpack.esql.session.IndexResolver;
import org.junit.After;

import java.io.IOException;
import java.time.Instant;
import java.time.Period;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.elasticsearch.test.ListMatcher.matchesList;
import static org.elasticsearch.test.MapMatcher.assertMap;
import static org.elasticsearch.web.UriParts.DOMAIN;
import static org.elasticsearch.web.UriParts.EXTENSION;
import static org.elasticsearch.web.UriParts.FRAGMENT;
import static org.elasticsearch.web.UriParts.PASSWORD;
import static org.elasticsearch.web.UriParts.PATH;
import static org.elasticsearch.web.UriParts.PORT;
import static org.elasticsearch.web.UriParts.QUERY;
import static org.elasticsearch.web.UriParts.SCHEME;
import static org.elasticsearch.web.UriParts.USERNAME;
import static org.elasticsearch.web.UriParts.USER_INFO;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.as;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.assumeHighlightImplicitQueryAndFieldsEnabled;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.configuration;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.equalToIgnoringIds;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.fieldNames;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.getAttributeByName;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.paramAsConstant;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.paramAsIdentifier;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.paramAsPattern;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.referenceAttribute;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.soleHighlight;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.withDefaultLimitWarning;
import static org.elasticsearch.xpack.esql.TestAnalyzer.loadMapping;
import static org.elasticsearch.xpack.esql.analysis.Analyzer.NO_FIELDS;
import static org.elasticsearch.xpack.esql.analysis.AnalyzerTestUtils.EMBEDDING_INFERENCE_ID;
import static org.elasticsearch.xpack.esql.analysis.AnalyzerTestUtils.TEXT_EMBEDDING_INFERENCE_ID;
import static org.elasticsearch.xpack.esql.analysis.AnalyzerTestUtils.englishFallbackWarning;
import static org.elasticsearch.xpack.esql.analysis.AnalyzerTestUtils.fieldCapabilitiesIndexResponse;
import static org.elasticsearch.xpack.esql.analysis.AnalyzerTestUtils.fieldResponseMap;
import static org.elasticsearch.xpack.esql.analysis.AnalyzerTestUtils.highlightFallbackWarning;
import static org.elasticsearch.xpack.esql.analysis.AnalyzerTestUtils.indexWithDateDateNanosUnionType;
import static org.elasticsearch.xpack.esql.analysis.AnalyzerTestUtils.mergedResolution;
import static org.elasticsearch.xpack.esql.analysis.AnalyzerTestUtils.notReportedFallbackWarning;
import static org.elasticsearch.xpack.esql.analysis.AnalyzerTestUtils.randomInferenceIdOtherThan;
import static org.elasticsearch.xpack.esql.analysis.AnalyzerTestUtils.unresolvedRelation;
import static org.elasticsearch.xpack.esql.core.tree.Source.EMPTY;
import static org.elasticsearch.xpack.esql.core.type.DataType.AGGREGATE_METRIC_DOUBLE;
import static org.elasticsearch.xpack.esql.core.type.DataType.DATETIME;
import static org.elasticsearch.xpack.esql.core.type.DataType.DATE_NANOS;
import static org.elasticsearch.xpack.esql.core.type.DataType.DATE_PERIOD;
import static org.elasticsearch.xpack.esql.core.type.DataType.DENSE_VECTOR;
import static org.elasticsearch.xpack.esql.core.type.DataType.DOUBLE;
import static org.elasticsearch.xpack.esql.core.type.DataType.INTEGER;
import static org.elasticsearch.xpack.esql.core.type.DataType.KEYWORD;
import static org.elasticsearch.xpack.esql.core.type.DataType.LONG;
import static org.elasticsearch.xpack.esql.core.type.DataType.UNSUPPORTED;
import static org.elasticsearch.xpack.esql.type.EsqlDataTypeConverter.dateTimeToString;
import static org.hamcrest.Matchers.allOf;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.everyItem;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.hasItems;
import static org.hamcrest.Matchers.hasKey;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.matchesRegex;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.Matchers.startsWith;

//@TestLogging(value = "org.elasticsearch.xpack.esql.analysis:TRACE", reason = "debug")
/**
 * Parses a plan, builds an AST for it, runs logical analysis.
 * So if we don't error out in the process, analysis was successful
 * Use this class if you want to test analysis phase
 * and especially if you expect to get a VerificationException during analysis
 */
public class AnalyzerTests extends AnalyzerTestCase {

    public AnalyzerTests(VersionMode versionMode) {
        super(versionMode);
    }

    private static final UnresolvedRelation UNRESOLVED_RELATION = unresolvedRelation("idx");
    private static final int MAX_LIMIT = AnalyzerSettings.QUERY_RESULT_TRUNCATION_MAX_SIZE.getDefault(Settings.EMPTY);
    private static final int DEFAULT_LIMIT = AnalyzerSettings.QUERY_RESULT_TRUNCATION_DEFAULT_SIZE.getDefault(Settings.EMPTY);
    private static final int DEFAULT_TIMESERIES_LIMIT = AnalyzerSettings.QUERY_TIMESERIES_RESULT_TRUNCATION_DEFAULT_SIZE.getDefault(
        Settings.EMPTY
    );

    @After
    public void resetNameIndexThreshold() {
        // A few tests flip the mutable static Analyzer.ResolveRefs#nameIndexThreshold to force a specific
        // resolution path. Restore the production default after every test so the setting can never leak across
        // tests that share this JVM, even if a test were to change it without restoring.
        Analyzer.ResolveRefs.nameIndexThreshold = Analyzer.ResolveRefs.NAME_INDEX_THRESHOLD_DEFAULT;
    }

    public void testIndexResolution() {
        EsIndex idx = EsIndexGenerator.esIndex("idx");
        var analyzer = analyzer().addIndex(idx).buildAnalyzer();
        var plan = analyzer.analyze(UNRESOLVED_RELATION);
        var limit = as(plan, Limit.class);

        assertEquals(
            new EsRelation(EMPTY, idx.name(), IndexMode.STANDARD, Map.of(), Map.of(), idx.indexProperties(), NO_FIELDS),
            limit.child()
        );
    }

    public void testFailOnUnresolvedIndex() {
        analyzer().addIndex("idx", IndexResolution.invalid("Unknown index [idx]")).error("FROM idx", containsString("Unknown index [idx]"));
    }

    /**
     * The analyzer types each known {@code METADATA} name: the relation's last columns, in the order written, of the registered type
     * and with the name's own token as source.
     */
    public void testKnownMetadataNamesResolveInDeclaredOrder() {
        LogicalPlan plan = analyzer().addDefaultIndex().query("FROM test METADATA _index, _id");
        List<EsRelation> relations = plan.collect(EsRelation.class);
        assertThat(relations, hasSize(1));
        List<Attribute> output = relations.get(0).output();
        List<Attribute> metadata = output.subList(output.size() - 2, output.size());
        assertThat(metadata.stream().map(Attribute::name).toList(), contains(MetadataAttribute.INDEX, "_id"));
        for (Attribute attribute : metadata) {
            MetadataAttribute typed = as(attribute, MetadataAttribute.class);
            MetadataAttribute registered = as(MetadataAttribute.create(Source.EMPTY, typed.name()), MetadataAttribute.class);
            assertThat(typed.dataType(), equalTo(registered.dataType()));
            assertThat(typed.searchable(), equalTo(registered.searchable()));
            assertThat(typed.source().text(), equalTo(typed.name()));
        }
        assertThat(metadata.get(0).source().columnNumber(), equalTo(20));
        assertThat(metadata.get(1).source().columnNumber(), equalTo(28));
    }

    /**
     * A missing index reports only itself: a known {@code METADATA} name next to it adds no line of its own.
     */
    public void testUnresolvedIndexWithKnownMetadataReportsOnlyTheIndex() {
        analyzer().addIndex("missing", IndexResolution.notFound("missing"))
            .error("FROM missing METADATA _index", equalTo("Found 1 problem\nline 1:1: Unknown index [missing]"));
    }

    /**
     * A known {@code METADATA} name that reaches the analyzer unresolved is typed there, so a missing index next to it still reports
     * only itself.
     */
    public void testUnresolvedIndexTypesKnownMetadataName() {
        UnresolvedRelation relation = new UnresolvedRelation(
            Source.EMPTY,
            new IndexPattern(Source.EMPTY, "missing"),
            false,
            List.of(new UnresolvedMetadataAttributeExpression(Source.EMPTY, MetadataAttribute.INDEX)),
            IndexMode.STANDARD,
            null,
            "FROM"
        );
        var analyzer = analyzer().addIndex("missing", IndexResolution.notFound("missing")).buildAnalyzer();
        VerificationException e = expectThrows(VerificationException.class, () -> analyzer.analyze(relation));
        assertThat(e.getMessage(), equalTo("Found 1 problem\nline -1:-1: Unknown index [missing]"));
    }

    /**
     * A missing index with an unknown and a pattern {@code METADATA} name next to a known one: the known name adds no line, each of
     * the others adds one.
     */
    public void testUnresolvedIndexWithUnknownMetadataReportsEachUnknownName() {
        analyzer().addIndex("missing", IndexResolution.notFound("missing"))
            .error(
                "FROM missing METADATA _index, _bogus",
                equalTo("Found 2 problems\nline 1:1: Unknown index [missing]\nline 1:31: Unresolved metadata pattern [_bogus]")
            );
        analyzer().addIndex("missing", IndexResolution.notFound("missing"))
            .error(
                "FROM missing METADATA _ind*",
                equalTo("Found 2 problems\nline 1:1: Unknown index [missing]\nline 1:23: Unresolved metadata pattern [_ind*]")
            );
    }

    public void testIndexWithClusterResolution() {
        EsIndex idx = EsIndexGenerator.esIndex("cluster:idx");
        var analyzer = analyzer().addIndex(idx).buildAnalyzer();

        var plan = analyzer.analyze(unresolvedRelation("cluster:idx"));
        var limit = as(plan, Limit.class);

        assertEquals(
            new EsRelation(EMPTY, idx.name(), IndexMode.STANDARD, Map.of(), Map.of(), idx.indexProperties(), NO_FIELDS),
            limit.child()
        );
    }

    public void testAttributeResolution() {
        EsIndex idx = EsIndexGenerator.esIndex("idx", LoadMapping.loadMapping("mapping-one-field.json"));
        var analyzer = analyzer().addIndex(idx).buildAnalyzer();

        var plan = analyzer.analyze(
            new Eval(EMPTY, UNRESOLVED_RELATION, List.of(new Alias(EMPTY, "e", new UnresolvedAttribute(EMPTY, "emp_no"))))
        );

        var limit = as(plan, Limit.class);
        var eval = as(limit.child(), Eval.class);
        assertEquals(1, eval.fields().size());
        assertThat(
            eval.fields().get(0),
            equalToIgnoringIds(new Alias(EMPTY, "e", new FieldAttribute(EMPTY, "emp_no", idx.mapping().get("emp_no"))))
        );

        assertEquals(2, eval.output().size());
        Attribute empNo = eval.output().get(0);
        assertEquals("emp_no", empNo.name());
        assertThat(empNo, instanceOf(FieldAttribute.class));
        Attribute e = eval.output().get(1);
        assertEquals("e", e.name());
        assertThat(e, instanceOf(ReferenceAttribute.class));
    }

    public void testAttributeResolutionOfChainedReferences() {
        var analyzer = analyzer().addIndex("idx", "mapping-one-field.json").buildAnalyzer();

        var plan = analyzer.analyze(
            new Eval(
                EMPTY,
                new Eval(EMPTY, UNRESOLVED_RELATION, List.of(new Alias(EMPTY, "e", new UnresolvedAttribute(EMPTY, "emp_no")))),
                List.of(new Alias(EMPTY, "ee", new UnresolvedAttribute(EMPTY, "e")))
            )
        );

        var limit = as(plan, Limit.class);
        var eval = as(limit.child(), Eval.class);

        assertEquals(1, eval.fields().size());
        Alias eeField = eval.fields().get(0);
        assertEquals("ee", eeField.name());
        assertEquals("e", ((ReferenceAttribute) eeField.child()).name());

        assertEquals(3, eval.output().size());
        Attribute empNo = eval.output().get(0);
        assertEquals("emp_no", empNo.name());
        assertThat(empNo, instanceOf(FieldAttribute.class));
        Attribute e = eval.output().get(1);
        assertEquals("e", e.name());
        assertThat(e, instanceOf(ReferenceAttribute.class));
        Attribute ee = eval.output().get(2);
        assertEquals("ee", ee.name());
        assertThat(ee, instanceOf(ReferenceAttribute.class));
    }

    public void testRowAttributeResolution() {
        EsIndex idx = EsIndexGenerator.esIndex("idx");
        var analyzer = analyzer().addIndex(idx).buildAnalyzer();

        var plan = analyzer.analyze(
            new Eval(
                EMPTY,
                new Row(EMPTY, List.of(new Alias(EMPTY, "emp_no", new Literal(EMPTY, 1, INTEGER)))),
                List.of(new Alias(EMPTY, "e", new UnresolvedAttribute(EMPTY, "emp_no")))
            )
        );

        var limit = as(plan, Limit.class);
        var eval = as(limit.child(), Eval.class);
        assertEquals(1, eval.fields().size());
        assertThat(
            eval.fields().get(0),
            equalToIgnoringIds(new Alias(EMPTY, "e", new ReferenceAttribute(EMPTY, "emp_no", DataType.INTEGER)))
        );

        assertEquals(2, eval.output().size());
        Attribute empNo = eval.output().get(0);
        assertEquals("emp_no", empNo.name());
        assertThat(empNo, instanceOf(ReferenceAttribute.class));
        Attribute e = eval.output().get(1);
        assertEquals("e", e.name());
        assertThat(e, instanceOf(ReferenceAttribute.class));

        Row row = (Row) eval.child();
        ReferenceAttribute rowEmpNo = (ReferenceAttribute) row.output().get(0);
        assertEquals(rowEmpNo.id(), empNo.id());
    }

    public void testRowWithForwardReferences() {
        EsIndex idx = EsIndexGenerator.esIndex("idx");
        var analyzer = analyzer().addIndex(idx).buildAnalyzer();

        var plan = analyzer.analyze(
            new Row(
                EMPTY,
                List.of(
                    new Alias(EMPTY, "x", new Literal(EMPTY, 4, INTEGER)),
                    new Alias(EMPTY, "y", new Literal(EMPTY, 2, INTEGER)),
                    new Alias(
                        EMPTY,
                        "z",
                        new Add(EMPTY, new UnresolvedAttribute(EMPTY, "x"), new UnresolvedAttribute(EMPTY, "y"), EsqlTestUtils.TEST_CFG)
                    )
                )
            )
        );

        var limit = as(plan, Limit.class);
        var row = as(limit.child(), Row.class);

        assertEquals(3, row.fields().size());

        Alias xField = row.fields().get(0);
        assertEquals("x", xField.name());
        assertThat(xField.child(), instanceOf(Literal.class));
        assertEquals(4, ((Literal) xField.child()).value());

        Alias yField = row.fields().get(1);
        assertEquals("y", yField.name());
        assertThat(yField.child(), instanceOf(Literal.class));
        assertEquals(2, ((Literal) yField.child()).value());

        Alias zField = row.fields().get(2);
        assertEquals("z", zField.name());
        assertThat(zField.child(), instanceOf(Add.class));
        Add addExpr = (Add) zField.child();
        assertThat(addExpr.left(), instanceOf(ReferenceAttribute.class));
        assertThat(addExpr.right(), instanceOf(ReferenceAttribute.class));
        assertEquals("x", ((ReferenceAttribute) addExpr.left()).name());
        assertEquals("y", ((ReferenceAttribute) addExpr.right()).name());
        assertEquals(xField.id(), ((ReferenceAttribute) addExpr.left()).id());
        assertEquals(yField.id(), ((ReferenceAttribute) addExpr.right()).id());
    }

    public void testRowWithNonDeterministicReference() {
        EsIndex idx = EsIndexGenerator.esIndex("idx");
        var analyzer = analyzer().addIndex(idx).buildAnalyzer();

        // row a = random(5), b = a
        // (yes, random() is an internal command, thus why the test builds one "manually")
        var plan = analyzer.analyze(
            new Row(
                EMPTY,
                List.of(
                    new Alias(EMPTY, "a", new Random(EMPTY, new Literal(EMPTY, 5, INTEGER))),
                    new Alias(EMPTY, "b", new UnresolvedAttribute(EMPTY, "a"))
                )
            )
        );

        var limit = as(plan, Limit.class);
        var row = as(limit.child(), Row.class);

        assertEquals(2, row.fields().size());

        Alias aField = row.fields().get(0);
        assertEquals("a", aField.name());
        assertThat(aField.child(), instanceOf(Random.class));

        Alias bField = row.fields().get(1);
        assertEquals("b", bField.name());
        assertThat(bField.child(), instanceOf(ReferenceAttribute.class));
        assertEquals("a", ((ReferenceAttribute) bField.child()).name());
        assertEquals(aField.id(), ((ReferenceAttribute) bField.child()).id());
    }

    public void testRowAndEvalWithNonDeterministicReference() {
        EsIndex idx = EsIndexGenerator.esIndex("idx");
        var analyzer = analyzer().addIndex(idx).buildAnalyzer();

        // row a = random(100), b = a | eval x = random(100), y = x
        // (yes, random() is an internal command, thus why the test builds one "manually")
        var plan = analyzer.analyze(
            new Eval(
                EMPTY,
                new Row(
                    EMPTY,
                    List.of(
                        new Alias(EMPTY, "a", new Random(EMPTY, new Literal(EMPTY, 100, INTEGER))),
                        new Alias(EMPTY, "b", new UnresolvedAttribute(EMPTY, "a"))
                    )
                ),
                List.of(
                    new Alias(EMPTY, "x", new Random(EMPTY, new Literal(EMPTY, 100, INTEGER))),
                    new Alias(EMPTY, "y", new UnresolvedAttribute(EMPTY, "x"))
                )
            )
        );

        var limit = as(plan, Limit.class);
        var eval = as(limit.child(), Eval.class);
        var row = as(eval.child(), Row.class);

        // ROW part: b must reference a (same id guarantees same value at runtime)
        Alias aField = row.fields().get(0);
        assertEquals("a", aField.name());
        assertThat(aField.child(), instanceOf(Random.class));

        Alias bField = row.fields().get(1);
        assertEquals("b", bField.name());
        assertThat(bField.child(), instanceOf(ReferenceAttribute.class));
        assertEquals(aField.id(), ((ReferenceAttribute) bField.child()).id());

        // EVAL part: y must reference x (same id guarantees same value at runtime)
        Alias xField = eval.fields().get(0);
        assertEquals("x", xField.name());
        assertThat(xField.child(), instanceOf(Random.class));

        Alias yField = eval.fields().get(1);
        assertEquals("y", yField.name());
        assertThat(yField.child(), instanceOf(ReferenceAttribute.class));
        assertEquals(xField.id(), ((ReferenceAttribute) yField.child()).id());
    }

    public void testRowWithUnresolvableForwardReferences() {
        analyzer().error("ROW a = b + c, b = 1, c = 2", containsString("""
            Found 2 problems
            line 1:9: Unknown column [b]
            line 1:13: Unknown column [c]"""));
    }

    public void testRowWithSelfReference() {
        analyzer().error("""
            ROW a = a
            """, containsString("line 1:9: Unknown column [a]"));
    }

    public void testUnresolvableAttribute() {
        var analyzer = analyzer().addIndex("idx", "mapping-one-field.json").buildAnalyzer();

        VerificationException ve = expectThrows(
            VerificationException.class,
            () -> analyzer.analyze(
                new Eval(EMPTY, UNRESOLVED_RELATION, List.of(new Alias(EMPTY, "e", new UnresolvedAttribute(EMPTY, "emp_nos"))))
            )
        );

        assertThat(ve.getMessage(), containsString("Unknown column [emp_nos], did you mean [emp_no]?"));
    }

    public void testProjectBasic() {
        assertProjection(basic().query("""
            from test
            | keep first_name
            """), "first_name");
    }

    public void testProjectBasicPattern() {
        assertProjection(basic().query("""
            from test
            | keep first*name
            """), "first_name");
        assertProjectionTypes(basic().query("""
            from test
            | keep first*name
            """), DataType.KEYWORD);
    }

    public void testProjectIncludePattern() {
        assertProjection(basic().query("""
            from test
            | keep *name
            """), "first_name", "last_name");
    }

    public void testProjectIncludeMultiStarPattern() {
        assertProjection(basic().query("""
            from test
            | keep *t*name
            """), "first_name", "last_name");
    }

    public void testProjectStar() {
        assertProjection(
            basic().query("""
                from test
                | keep *
                """),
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
        );
    }

    public void testEscapedStar() {
        assertProjection(basic().query("""
            from test
            | eval a = 1, `a*` = 2
            | keep `a*`
            """), "a*");
    }

    public void testEscapeStarPlusPattern() {
        assertProjection(basic().query("""
            row a = 0, `a*` = 1, `ab*` = 2, `ab*cd` = 3, `abc*de` = 4
            | keep `a*`*, abc*
            """), "a*", "abc*de");
    }

    public void testBacktickPlusPattern() {
        assertProjection(basic().query("""
            row a = 0, `a``` = 1, `a``b*` = 2, `ab*cd` = 3, `abc*de` = 4
            | keep a*, a````b`*`
            """), "a", "a`", "ab*cd", "abc*de", "a`b*");
    }

    public void testRenameBacktickPlusPattern() {
        assertProjection(basic().query("""
            row a = 0, `a*` = 1, `ab*` = 2, `ab*cd` = 3, `abc*de` = 4
            | rename `ab*` as `xx*`
            """), "a", "a*", "xx*", "ab*cd", "abc*de");
    }

    public void testNoProjection() {
        assertProjection(
            basic().query("""
                from test
                """),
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
        );
        assertProjectionTypes(
            basic().query("""
                from test
                """),
            DataType.KEYWORD,
            INTEGER,
            DataType.KEYWORD,
            DataType.TEXT,
            DATETIME,
            DataType.TEXT,
            DataType.KEYWORD,
            INTEGER,
            DataType.KEYWORD,
            DataType.LONG,
            INTEGER
        );
    }

    public void testDuplicateProjections() {
        assertProjection(basic().query("""
            from test
            | keep first_name, first_name
            """), "first_name");
        assertProjection(basic().query("""
            from test
            | keep first_name, first_name, last_name, first_name
            """), "last_name", "first_name");
    }

    public void testProjectWildcard() {
        assertProjection(
            basic().query("""
                from test
                | keep first_name, *, last_name
                """),
            "first_name",
            "_meta_field",
            "emp_no",
            "gender",
            "hire_date",
            "job",
            "job.raw",
            "languages",
            "long_noidx",
            "salary",
            "last_name"
        );
        assertProjection(
            basic().query("""
                from test
                | keep first_name, last_name, *
                """),
            "first_name",
            "last_name",
            "_meta_field",
            "emp_no",
            "gender",
            "hire_date",
            "job",
            "job.raw",
            "languages",
            "long_noidx",
            "salary"
        );
        assertProjection(
            basic().query("""
                from test
                | keep *, first_name, last_name
                """),
            "_meta_field",
            "emp_no",
            "gender",
            "hire_date",
            "job",
            "job.raw",
            "languages",
            "long_noidx",
            "salary",
            "first_name",
            "last_name"
        );

        basic().error("""
            from test
            | keep *, first_name, last_name, *
            """, ParsingException.class, containsString("Cannot specify [*] more than once"));
    }

    public void testProjectMixedWildcard() {
        assertProjection(basic().query("""
            from test
            | keep *name, first*
            """), "last_name", "first_name");
        assertProjection(basic().query("""
            from test
            | keep first_name, *name, first*
            """), "first_name", "last_name");
        assertProjection(basic().query("""
            from test
            | keep *ob*, first_name, *name, first*
            """), "job", "job.raw", "first_name", "last_name");
        assertProjection(
            basic().query("""
                from test
                | keep first_name, *, *name
                """),
            "first_name",
            "_meta_field",
            "emp_no",
            "gender",
            "hire_date",
            "job",
            "job.raw",
            "languages",
            "long_noidx",
            "salary",
            "last_name"
        );
        assertProjection(
            basic().query("""
                from test
                | keep first*, *, last_name, first_name
                """),
            "_meta_field",
            "emp_no",
            "gender",
            "hire_date",
            "job",
            "job.raw",
            "languages",
            "long_noidx",
            "salary",
            "last_name",
            "first_name"
        );
        assertProjection(
            basic().query("""
                from test
                | keep first*, *, last_name, fir*
                """),
            "_meta_field",
            "emp_no",
            "gender",
            "hire_date",
            "job",
            "job.raw",
            "languages",
            "long_noidx",
            "salary",
            "last_name",
            "first_name"
        );
        assertProjection(
            basic().query("""
                from test
                | keep *, job*
                """),
            "_meta_field",
            "emp_no",
            "first_name",
            "gender",
            "hire_date",
            "languages",
            "last_name",
            "long_noidx",
            "salary",
            "job",
            "job.raw"
        );
    }

    public void testProjectThenDropName() {
        assertProjection(basic().query("""
            from test
            | keep *name
            | drop first_name
            """), "last_name");
    }

    public void testProjectAfterDropName() {
        assertProjection(basic().query("""
            from test
            | drop first_name
            | keep *name
            """), "last_name");
    }

    public void testProjectKeepAndDropName() {
        assertProjection(basic().query("""
            from test
            | drop first_name
            | keep last_name
            """), "last_name");
    }

    public void testProjectDropPattern() {
        assertProjection(basic().query("""
            from test
            | keep *
            | drop *_name
            """), "_meta_field", "emp_no", "gender", "hire_date", "job", "job.raw", "languages", "long_noidx", "salary");
    }

    public void testProjectDropNoStarPattern() {
        assertProjection(basic().query("""
            from test
            | drop *_name
            """), "_meta_field", "emp_no", "gender", "hire_date", "job", "job.raw", "languages", "long_noidx", "salary");
    }

    public void testProjectOrderPatternWithRest() {
        assertProjection(
            basic().query("""
                from test
                | keep *name, *, emp_no
                """),
            "first_name",
            "last_name",
            "_meta_field",
            "gender",
            "hire_date",
            "job",
            "job.raw",
            "languages",
            "long_noidx",
            "salary",
            "emp_no"
        );
    }

    public void testProjectDropPatternAndKeepOthers() {
        assertProjection(basic().query("""
            from test
            | drop l*
            | keep first_name, salary
            """), "first_name", "salary");
    }

    public void testErrorOnNoMatchingPatternInclusion() {
        basic().error("""
            from test
            | keep *nonExisting
            """, containsString("No matches found for pattern [*nonExisting]"));
    }

    public void testErrorOnNoMatchingPatternExclusion() {
        basic().error("""
            from test
            | drop *nonExisting
            """, containsString("No matches found for pattern [*nonExisting]"));
    }

    //
    // Unsupported field
    //

    public void testIncludeUnsupportedFieldExplicit() {
        assertProjection(multiFieldVariation().query("""
            from test
            | keep unsupported
            """), "unsupported");
    }

    public void testUnsupportedFieldAfterProject() {
        var mfv = multiFieldVariation();
        var errorMessage = "Cannot use field [unsupported] with unsupported type [ip_range]";

        mfv.error("""
            from test
            | keep unsupported
            | eval x = unsupported
            """, containsString(errorMessage));
    }

    public void testUnsupportedFieldEvalAfterProject() {
        var mfv = multiFieldVariation();
        var errorMessage = "Cannot use field [unsupported] with unsupported type [ip_range]";

        mfv.error("""
            from test
            | keep unsupported
            | eval x = unsupported + 1
            """, containsString(errorMessage));
    }

    public void testUnsupportedFieldFilterAfterProject() {
        var mfv = multiFieldVariation();
        var errorMessage = "Cannot use field [unsupported] with unsupported type [ip_range]";

        mfv.error("""
            from test
            | keep unsupported
            | where unsupported == null
            """, containsString(errorMessage));
    }

    public void testUnsupportedFieldFunctionAfterProject() {
        var mfv = multiFieldVariation();
        var errorMessage = "Cannot use field [unsupported] with unsupported type [ip_range]";

        mfv.error("""
            from test
            | keep unsupported
            | where length(unsupported) > 0
            """, containsString(errorMessage));
    }

    public void testUnsupportedFieldSortAfterProject() {
        var mfv = multiFieldVariation();
        var errorMessage = "Cannot use field [unsupported] with unsupported type [ip_range]";

        mfv.error("""
            from test
            | keep unsupported
            | sort unsupported
            """, containsString(errorMessage));
    }

    public void testIncludeUnsupportedFieldPattern() {
        basic().error("""
            from test
            | keep un*
            """, containsString("No matches found for pattern [un*]"));
    }

    public void testDropUnsupportedFieldExplicit() {
        assertProjection(
            multiFieldVariation().query("""
                from test
                | drop unsupported
                """),
            "bool",
            "date",
            "date_nanos",
            "float",
            "foo_type",
            "int",
            "ip",
            "keyword",
            "long",
            "point",
            "shape",
            "some.ambiguous",
            "some.ambiguous.normalized",
            "some.ambiguous.one",
            "some.ambiguous.two",
            "some.dotted.field",
            "some.string",
            "some.string.normalized",
            "some.string.typical",
            "text",
            "unsigned_long",
            "version"
        );
    }

    public void testDropMultipleUnsupportedFieldsExplicitly() {
        multiFieldVariation().error("""
            from test
            | drop languages, gender
            """, containsString("Unknown column [languages]"));
    }

    public void testDropPatternUnsupportedFields() {
        assertProjection(basic().query("""
            from test
            | drop *ala*
            """), "_meta_field", "emp_no", "first_name", "gender", "hire_date", "job", "job.raw", "languages", "last_name", "long_noidx");
    }

    public void testDropUnsupportedPattern() {
        assertProjection(
            multiFieldVariation().query("""
                from test
                | drop un*
                """),
            "bool",
            "date",
            "date_nanos",
            "float",
            "foo_type",
            "int",
            "ip",
            "keyword",
            "long",
            "point",
            "shape",
            "some.ambiguous",
            "some.ambiguous.normalized",
            "some.ambiguous.one",
            "some.ambiguous.two",
            "some.dotted.field",
            "some.string",
            "some.string.normalized",
            "some.string.typical",
            "text",
            "version"
        );
    }

    public void testRename() {
        assertProjection(basic().query("""
            from test
            | rename emp_no as e
            | keep first_name, e
            """), "first_name", "e");
    }

    public void testChainedRename() {
        assertProjection(basic().query("""
            from test
            | rename emp_no as r1, r1 as r2, r2 as r3
            | keep first_name, r3
            """), "first_name", "r3");
    }

    public void testChainedRenameReuse() {
        assertProjection(basic().query("""
            from test
            | rename emp_no as r1, r1 as r2, r2 as r3, first_name as r1
            | keep r1, r3
            """), "r1", "r3");
    }

    public void testRenameBackAndForth() {
        assertProjection(basic().query("""
            from test
            | rename emp_no as r1, r1 as emp_no
            | keep emp_no
            """), "emp_no");
    }

    public void testRenameReuseAlias() {
        assertProjection(basic().query("""
            from test
            | rename emp_no as e, first_name as e
            """), "_meta_field", "e", "gender", "hire_date", "job", "job.raw", "languages", "last_name", "long_noidx", "salary");
    }

    public void testRenameUnsupportedSubFieldAndResolved() {
        assertProjection(multiFieldVariation().query("""
            from test
            | rename some.string as ss, float as f
            | keep int, ss, f
            """), "int", "ss", "f");
    }

    public void testRenameUnsupportedAndUnknown() {
        multiFieldVariation().error("""
            from test
            | rename text as t, doesnotexist as d
            """, containsString("Found 1 problem\n" + "line 2:21: Unknown column [doesnotexist]"));
    }

    public void testRenameResolvedAndUnknown() {
        multiFieldVariation().error("""
            from test
            | rename int as i, doesnotexist as d
            """, containsString("Found 1 problem\n" + "line 2:20: Unknown column [doesnotexist]"));
    }

    public void testUnsupportedFieldUsedExplicitly() {
        assertProjection(multiFieldVariation().query("""
            from test
            | keep foo_type
            """), "foo_type");
    }

    public void testUnsupportedFieldTypes() {
        assertProjection(multiFieldVariation().query("""
            from test
            | keep unsigned_long, date, date_nanos, unsupported, point, version
            """), "unsigned_long", "date", "date_nanos", "unsupported", "point", "version");
    }

    public void testUnsupportedDottedFieldUsedExplicitly() {
        assertProjection(multiFieldVariation().query("""
            from test
            | keep some.string
            """), "some.string");
    }

    public void testUnsupportedParentField() {
        analyzer().addIndex("test", "mapping-multi-field.json")
            .error(
                """
                    from test
                    | keep text, text.keyword
                    """,
                containsString(
                    "Found 1 problem\n" + "line 2:14: Unknown column [text.keyword], did you mean any of [text.wildcard, text.raw]?"
                )
            );
    }

    public void testUnsupportedParentFieldAndItsSubField() {
        assertProjection(analyzer().addIndex("test", "mapping-multi-field.json").query("""
            from test
            | keep text, text.english
            """), "text", "text.english");
    }

    public void testUnsupportedDeepHierarchy() {
        assertProjection(multiFieldWithNested().query("""
            from test
            | keep x.y.z.w, x.y.z, x.y, x
            """), "x.y.z.w", "x.y.z", "x.y", "x");
    }

    /**
     * Here x.y.z.v is of type "keyword" but its parent is of unsupported type "foobar".
     */
    public void testUnsupportedValidFieldTypeInDeepHierarchy() {
        assertProjection(multiFieldWithNested().query("""
            from test
            | keep x.y.z.v
            """), "x.y.z.v");
    }

    public void testUnsupportedValidFieldTypeInNestedParentField() {
        multiFieldWithNested().error("""
            from test
            | keep dep.dep_id.keyword
            """, containsString("Found 1 problem\n" + "line 2:8: Unknown column [dep.dep_id.keyword]"));
    }

    public void testUnsupportedObjectAndNested() {
        multiFieldWithNested().error("""
            from test
            | keep dep, some
            """, containsString("Found 2 problems\n" + "line 2:8: Unknown column [dep]\n" + "line 2:13: Unknown column [some]"));
    }

    public void testDropNestedField() {
        multiFieldWithNested().error(
            """
                from test
                | drop dep, dep.dep_id.keyword
                """,
            containsString("Found 2 problems\n" + "line 2:8: Unknown column [dep]\n" + "line 2:13: Unknown column [dep.dep_id.keyword]")
        );
    }

    public void testDropNestedWildcardField() {
        multiFieldWithNested().error("""
            from test
            | drop dep.*
            """, containsString("Found 1 problem\n" + "line 2:8: No matches found for pattern [dep.*]"));
    }

    public void testSupportedDeepHierarchy() {
        assertProjection(multiFieldWithNested().query("""
            from test
            | keep some.dotted.field, some.string.normalized
            """), "some.dotted.field", "some.string.normalized");
    }

    public void testDropSupportedDottedField() {
        assertProjection(
            multiFieldVariation().query("""
                from test
                | drop some.dotted.field
                """),
            "bool",
            "date",
            "date_nanos",
            "float",
            "foo_type",
            "int",
            "ip",
            "keyword",
            "long",
            "point",
            "shape",
            "some.ambiguous",
            "some.ambiguous.normalized",
            "some.ambiguous.one",
            "some.ambiguous.two",
            "some.string",
            "some.string.normalized",
            "some.string.typical",
            "text",
            "unsigned_long",
            "unsupported",
            "version"
        );
    }

    public void testImplicitProjectionOfDeeplyComplexMapping() {
        assertProjection(
            multiFieldWithNested().query("from test"),
            "binary",
            "binary_stored",
            "bool",
            "date",
            "date_nanos",
            "geo_shape",
            "int",
            "keyword",
            "shape",
            "some.ambiguous",
            "some.ambiguous.normalized",
            "some.ambiguous.one",
            "some.ambiguous.two",
            "some.dotted.field",
            "some.string",
            "some.string.normalized",
            "some.string.typical",
            "text",
            "unsigned_long",
            "unsupported",
            "x",
            "x.y",
            "x.y.z",
            "x.y.z.v",
            "x.y.z.w"
        );
    }

    public void testDropWildcardDottedField() {
        assertProjection(
            multiFieldWithNested().query("""
                from test
                | drop some.ambiguous.*
                """),
            "binary",
            "binary_stored",
            "bool",
            "date",
            "date_nanos",
            "geo_shape",
            "int",
            "keyword",
            "shape",
            "some.ambiguous",
            "some.dotted.field",
            "some.string",
            "some.string.normalized",
            "some.string.typical",
            "text",
            "unsigned_long",
            "unsupported",
            "x",
            "x.y",
            "x.y.z",
            "x.y.z.v",
            "x.y.z.w"
        );
    }

    public void testDropWildcardDottedField2() {
        assertProjection(
            multiFieldWithNested().query("""
                from test
                | drop some.*
                """),
            "binary",
            "binary_stored",
            "bool",
            "date",
            "date_nanos",
            "geo_shape",
            "int",
            "keyword",
            "shape",
            "text",
            "unsigned_long",
            "unsupported",
            "x",
            "x.y",
            "x.y.z",
            "x.y.z.v",
            "x.y.z.w"
        );
    }

    public void testProjectOrderPatternWithDottedFields() {
        assertProjection(
            multiFieldWithNested().query("""
                from test
                | keep *some.string*, *, some.ambiguous.two, keyword
                """),
            "some.string",
            "some.string.normalized",
            "some.string.typical",
            "binary",
            "binary_stored",
            "bool",
            "date",
            "date_nanos",
            "geo_shape",
            "int",
            "shape",
            "some.ambiguous",
            "some.ambiguous.normalized",
            "some.ambiguous.one",
            "some.dotted.field",
            "text",
            "unsigned_long",
            "unsupported",
            "x",
            "x.y",
            "x.y.z",
            "x.y.z.v",
            "x.y.z.w",
            "some.ambiguous.two",
            "keyword"
        );
    }

    public void testUnsupportedFieldUsedExplicitly2() {
        assertProjection(multiFieldVariation().query("""
            from test
            | keep keyword, point
            """), "keyword", "point");
    }

    public void testCantFilterAfterDrop() {
        multiFieldVariation().error("""
            from test
            | stats c = avg(float) by int
            | drop int
            | where int > 0
            """, containsString("Unknown column [int]"));
    }

    public void testProjectAggGroupsRefs() {
        assertProjection(basic().query("""
            from test
            | stats c = count(salary) by last_name
            | eval d = c + 1
            | keep d, last_name
            """), "d", "last_name");
    }

    public void testImplicitLimit() {
        var plan = basic().query("""
            from test
            """);
        var limit = as(plan, Limit.class);
        assertThat(as(limit.limit(), Literal.class).value(), equalTo(DEFAULT_LIMIT));
        as(limit.child(), EsRelation.class);
    }

    public void testImplicitMaxLimitAfterLimit() {
        for (int i = -1; i <= 1; i++) {
            var plan = basic().query("from test | limit " + (MAX_LIMIT + i));
            var limit = as(plan, Limit.class);
            assertThat(as(limit.limit(), Literal.class).value(), equalTo(MAX_LIMIT));
            limit = as(limit.child(), Limit.class);
            as(limit.child(), EsRelation.class);
        }
    }

    /*
    Limit[10000[INTEGER]]
    \_Filter[s{r}#3 > 0[INTEGER]]
      \_Eval[[salary{f}#10 * 10[INTEGER] AS s]]
        \_Limit[10000[INTEGER]]
          \_EsRelation[test][_meta_field{f}#11, emp_no{f}#5, first_name{f}#6, ge..]
     */
    public void testImplicitMaxLimitAfterLimitAndNonLimit() {
        for (int i = -1; i <= 1; i++) {
            var plan = basic().query("from test | limit " + (MAX_LIMIT + i) + " | eval s = salary * 10 | where s > 0");
            var limit = as(plan, Limit.class);
            assertThat(as(limit.limit(), Literal.class).value(), equalTo(MAX_LIMIT));
            var filter = as(limit.child(), Filter.class);
            var eval = as(filter.child(), Eval.class);
            limit = as(eval.child(), Limit.class);
            as(limit.child(), EsRelation.class);
        }
    }

    public void testImplicitDefaultLimitAfterLimitAndBreaker() {
        for (var breaker : List.of("stats c = count(salary) by last_name", "sort salary")) {
            var plan = basic().query("from test | limit 100000 | " + breaker);
            var limit = as(plan, Limit.class);
            assertThat(as(limit.limit(), Literal.class).value(), equalTo(MAX_LIMIT));
        }
    }

    public void testImplicitDefaultLimitAfterBreakerAndNonBreakers() {
        for (var breaker : List.of("stats c = count(salary) by last_name", "eval c = salary | sort c")) {
            var plan = basic().query("from test | " + breaker + " | eval cc = c * 10 | where cc > 0");
            var limit = as(plan, Limit.class);
            assertThat(as(limit.limit(), Literal.class).value(), equalTo(DEFAULT_LIMIT));
        }
    }

    public void testImplicitLimitOnDescribeIsTheNumberOfColumns() {
        int columns = basic().query("from test | limit 0").output().size();
        for (String query : List.of(
            "from test | describe",
            "from test | describe | keep name, type",
            "from test | describe | where type == \"keyword\" | eval n = name | sort name",
            "from test | describe | dissect name \"%{a}_%{b}\""
        )) {
            var limit = as(basic().query(query), Limit.class);
            assertThat(query, as(limit.limit(), Literal.class).value(), equalTo(columns));
        }
    }

    public void testImplicitLimitOnDescribeWithApproximation() {
        String query = "from test | stats c = count() | describe";
        var analyzer = basic().configuration(
            configuration(query).withSetting(QuerySettings.APPROXIMATION, new ApproximationSettings(10000, 0.9))
        );
        var limit = as(analyzer.query(query), Limit.class);
        // c, its confidence interval and whether it is certified
        assertThat(as(limit.limit(), Literal.class).value(), equalTo(3));
        assertThat(as(limit.child(), LocalRelation.class).supplier().get().getPositionCount(), equalTo(3));
    }

    public void testImplicitLimitAfterDescribeAddingRows() {
        for (String query : List.of("from test | describe | mv_expand unit", "from test | describe | stats c = count(*) by unit")) {
            var limit = as(basic().query(query), Limit.class);
            assertThat(query, as(limit.limit(), Literal.class).value(), equalTo(DEFAULT_LIMIT));
        }
    }

    /**
     * The implicit limit of DESCRIBE goes above the user's LIMIT, which stays, also when streaming with no other implicit limit.
     */
    public void testImplicitLimitOnDescribeAndLimit() {
        int columns = basic().query("from test | limit 0").output().size();
        for (int explicit : List.of(1, MAX_LIMIT + 1)) {
            for (String query : List.of(
                "from test | describe | limit " + explicit,
                "from test | describe | sort name | limit " + explicit
            )) {
                for (TestAnalyzer analyzer : List.of(basic(), withUnlimitedResults(basic(), query))) {
                    var limit = as(analyzer.query(query), Limit.class);
                    assertThat(query, as(limit.limit(), Literal.class).value(), equalTo(columns));
                    limit = as(limit.child(), Limit.class);
                    assertThat(query, as(limit.limit(), Literal.class).value(), equalTo(explicit));
                }
            }
        }
    }

    private TestAnalyzer withUnlimitedResults(TestAnalyzer analyzer, String query) {
        return analyzer.configuration(configuration(query).withUnlimitedResults(true));
    }

    public void testUnlimitedResultsAddsNoImplicitLimit() {
        String query = "from test";
        var plan = withUnlimitedResults(basic(), query).query(query);
        as(plan, EsRelation.class);

        query = "from test | where emp_no > 10 | keep emp_no";
        var keep = as(withUnlimitedResults(basic(), query).query(query), Project.class);
        var filter = as(keep.child(), Filter.class);
        as(filter.child(), EsRelation.class);
    }

    public void testUnlimitedResultsDoesNotCapAnExplicitLimit() {
        String query = "from test | limit " + (MAX_LIMIT + 1);
        var limit = as(withUnlimitedResults(basic(), query).query(query), Limit.class);
        assertThat(as(limit.limit(), Literal.class).value(), equalTo(MAX_LIMIT + 1));
        as(limit.child(), EsRelation.class);
    }

    /**
     * With {@code SET exemplars} the analyzed metrics query is replaced by the exemplars query, so its SORT is never executed and the
     * unbounded SORT check does not apply. Without exemplars the same query is still rejected.
     */
    public void testUnlimitedResultsWithExemplarsAcceptsAnUnboundedSort() {
        String query = "TS test | STATS avg = AVG(network.bytes_in) BY host | SORT avg";
        for (ExemplarsSettings settings : List.of(ExemplarsSettings.ENABLED, new ExemplarsSettings(true, 2, false))) {
            Configuration configuration = new ConfigurationBuilder(configuration(query)).unlimitedResults(true)
                .resolvedSettings(ResolvedSettings.EMPTY.withOverride(QuerySettings.EXEMPLARS, settings))
                .build();
            // query() fails the test if the analysis reports any verification failure
            assertNotNull(tsdb().configuration(configuration).query(query));
        }

        withUnlimitedResults(tsdb(), query).error(query, containsString("without a LIMIT is not supported"));
    }

    public void testUnlimitedResultsRejectsAnUnboundedSort() {
        for (var queryAndSort : List.of(
            Map.entry("from test | sort salary", "sort salary"),
            Map.entry("from test | sort salary | keep salary", "sort salary"),
            Map.entry("from test | limit 5 | mv_expand languages | sort emp_no", "sort emp_no"),
            Map.entry("from test | describe | mv_expand unit | sort name", "sort name")
        )) {
            String query = queryAndSort.getKey();
            withUnlimitedResults(basic(), query).error(
                query,
                containsString(
                    "SORT ["
                        + queryAndSort.getValue()
                        + "] without a LIMIT is not supported by [_query/stream] with [store] set to [none]: "
                        + "add a LIMIT after the SORT, or remove the SORT"
                )
            );
        }
    }

    /** An unresolved column is reported by the Verifier, not hidden by the unbounded SORT check. */
    public void testUnlimitedResultsReportsAnUnknownColumnInAnUnboundedSort() {
        String query = "from test | sort nonexistent";
        withUnlimitedResults(basic(), query).error(
            query,
            allOf(containsString("Unknown column [nonexistent]"), not(containsString("without a LIMIT is not supported")))
        );
    }

    public void testUnlimitedResultsRejectsASortAfterAnInferenceCommand() {
        String query = """
            FROM books METADATA _score
            | RERANK "food" ON title WITH { "inference_id" : "reranking-inference-id" }
            | SORT title
            """;
        withUnlimitedResults(books(), query).error(
            query,
            containsString(
                "SORT [SORT title] without a LIMIT is not supported by [_query/stream] with [store] set to [none]: "
                    + "add a LIMIT after the SORT, or remove the SORT"
            )
        );
    }

    /** The row limit of an inference command bounds a SORT before it, so the SORT is not unbounded. */
    public void testUnlimitedResultsAcceptsASortBoundedByAnInferenceCommand() {
        String query = """
            FROM books METADATA _score
            | SORT _score DESC
            | RERANK "food" ON title WITH { "inference_id" : "reranking-inference-id" }
            """;
        var rerank = as(withUnlimitedResults(books(), query).query(query), Rerank.class);
        as(rerank.child(), OrderBy.class);

        query = """
            FROM books METADATA _score
            | SORT _score DESC
            | COMPLETION CONCAT("Translate this text in French\\n", description) WITH { "inference_id" : "completion-inference-id" }
            """;
        var completion = as(withUnlimitedResults(books(), query).query(query), Completion.class);
        as(completion.child(), OrderBy.class);
    }

    public void testUnlimitedResultsAcceptsASortThatIsBoundedOrRedundant() {
        String query = "from test | sort salary | limit 10";
        var limit = as(withUnlimitedResults(basic(), query).query(query), Limit.class);
        as(limit.child(), OrderBy.class);

        query = "from test | sort salary | stats c = count(*) by gender";
        as(withUnlimitedResults(basic(), query).query(query), Aggregate.class);
    }

    /** A SORT whose input is capped by a LIMIT sees at most that many rows, so it gets a LIMIT of that value, as on _query. */
    public void testUnlimitedResultsBoundsASortOverALimit() {
        for (var queryAndLimit : List.of(
            Map.entry("from test | limit 2 | sort salary", 2),
            Map.entry("from test | limit 2 | where emp_no > 10 | eval x = salary | sort salary", 2),
            Map.entry("from test | sort salary | limit 5 | sort emp_no", 5)
        )) {
            String query = queryAndLimit.getKey();
            var limit = as(withUnlimitedResults(basic(), query).query(query), Limit.class);
            assertThat(query, as(limit.limit(), Literal.class).value(), equalTo(queryAndLimit.getValue()));
            as(limit.child(), OrderBy.class);
        }

        // The LIMIT goes directly above the SORT, not at the root, as MV_EXPAND after the SORT adds rows.
        String query = "from test | limit 2 | sort salary | mv_expand languages";
        var mvExpand = as(withUnlimitedResults(basic(), query).query(query), MvExpand.class);
        var limit = as(mvExpand.child(), Limit.class);
        assertThat(as(limit.limit(), Literal.class).value(), equalTo(2));
        as(limit.child(), OrderBy.class);
    }

    public void testUnlimitedResultsBoundsASortAfterDescribe() {
        int columns = basic().query("from test | limit 0").output().size();
        for (String query : List.of(
            "from test | describe | sort name",
            "from test | describe | where type == \"keyword\" | eval n = name | sort name"
        )) {
            var limit = as(withUnlimitedResults(basic(), query).query(query), Limit.class);
            assertThat(query, as(limit.limit(), Literal.class).value(), equalTo(columns));
            as(limit.child(), OrderBy.class);
        }
    }

    public void testUnlimitedResultsTimeSeriesWithoutLimitHasNoImplicitTimestampSort() {
        String query = "TS test | KEEP @timestamp, host";
        var keep = as(withUnlimitedResults(tsdb(), query).query(query), Project.class);
        as(keep.child(), EsRelation.class);
    }

    public void testUnlimitedResultsTimeSeriesKeepsImplicitTimestampSortUnderALimitThatIsNotLast() {
        String query = "TS test | LIMIT 5 | KEEP @timestamp, host";
        var keep = as(withUnlimitedResults(tsdb(), query).query(query), Project.class);
        var limit = as(keep.child(), Limit.class);
        assertThat(as(limit.limit(), Literal.class).value(), equalTo(5));
        var orderBy = as(limit.child(), OrderBy.class);
        assertThat(orderBy.order(), hasSize(1));
        assertThat(orderBy.order().get(0).direction(), equalTo(Order.OrderDirection.DESC));
        assertThat(as(orderBy.order().get(0).child(), FieldAttribute.class).name(), equalTo("@timestamp"));
    }

    public void testUnlimitedResultsTimeSeriesKeepsImplicitTimestampSortUnderTheUsersLimit() {
        String query = "TS test | KEEP @timestamp, host | LIMIT 5";
        var limit = as(withUnlimitedResults(tsdb(), query).query(query), Limit.class);
        var orderBy = as(limit.child(), OrderBy.class);
        assertThat(orderBy.order(), hasSize(1));
        assertThat(orderBy.order().get(0).direction(), equalTo(Order.OrderDirection.DESC));
        assertThat(as(orderBy.order().get(0).child(), FieldAttribute.class).name(), equalTo("@timestamp"));
    }

    public void testImplicitDefaultLimitAfterLimitBy() {
        var plan = basic().query("from test | limit 1 by emp_no");

        var defaultLimit = as(plan, Limit.class);
        assertThat(as(defaultLimit.limit(), Literal.class).value(), equalTo(DEFAULT_LIMIT));
        var limitBy = as(defaultLimit.child(), LimitBy.class);
        assertThat(Expressions.names(limitBy.groupings()), contains("emp_no"));
    }

    public void testImplicitDefaultLimitWithLimitOnlyInSubquery() {
        for (String query : List.of(
            "from test | where emp_no in (from test | sort emp_no | limit 5 | keep emp_no)",
            "from test | where emp_no not in (from test | sort emp_no | limit 5 | keep emp_no)"
        )) {
            var limit = as(basic().query(query), Limit.class);
            assertThat(query, as(limit.limit(), Literal.class).value(), equalTo(DEFAULT_LIMIT));
            assertWarnings("No limit defined, adding default limit of [" + DEFAULT_LIMIT + "]");
        }
    }

    public void testImplicitMaxLimitWithLimitBeforeInSubquery() {
        var limit = as(basic().query("from test | limit 5 | where emp_no in (from test | keep emp_no)"), Limit.class);
        assertThat(as(limit.limit(), Literal.class).value(), equalTo(MAX_LIMIT));
    }

    public void testImplicitDefaultLimitWithTimeSeriesAggregationOnlyInSubquery() {
        var plan = analyzer().addK8s().query("""
            from k8s
            | where cluster in (ts k8s | stats m = max(rate(network.total_bytes_in)) by cluster | keep cluster)
            """);
        var limit = as(plan, Limit.class);
        assertThat(as(limit.limit(), Literal.class).value(), equalTo(DEFAULT_LIMIT));
        assertWarnings("No limit defined, adding default limit of [" + DEFAULT_LIMIT + "]");
    }

    public void testImplicitMaxLimitWithTimeSeriesAggregationOnlyInSubquery() {
        var plan = analyzer().addK8s().query("""
            from k8s
            | where cluster in (ts k8s | stats m = max(rate(network.total_bytes_in)) by cluster | keep cluster)
            | limit 20000
            """);
        var limit = as(plan, Limit.class);
        assertThat(as(limit.limit(), Literal.class).value(), equalTo(MAX_LIMIT));
    }

    public void testImplicitTimeSeriesDefaultLimitWithLimitOnlyInSubquery() {
        var plan = analyzer().addK8s().query("""
            ts k8s
            | stats mx = max(network.bytes_in) where cluster in (from k8s | keep cluster | limit 1) by cluster
            """);
        var limit = as(plan, Limit.class);
        assertThat(as(limit.limit(), Literal.class).value(), equalTo(DEFAULT_TIMESERIES_LIMIT));
        assertThat(takeResponseWarnings(), hasSize(0));
    }

    private static final String[] COMPARISONS = new String[] { "==", "!=", "<", "<=", ">", ">=" };

    public void testCompareIntToString() {
        for (String comparison : COMPARISONS) {
            basic().error(
                """
                    from test
                    | where emp_no COMPARISON "foo"
                    """.replace("COMPARISON", comparison),
                containsString(
                    "first argument of [emp_no COMPARISON \"foo\"] is [numeric] so second argument must also be [numeric] but was [keyword]"
                        .replace("COMPARISON", comparison)
                )
            );
        }
    }

    public void testCompareStringToInt() {
        for (String comparison : COMPARISONS) {
            basic().error(
                """
                    from test
                    | where "foo" COMPARISON emp_no
                    """.replace("COMPARISON", comparison),
                containsString(
                    "first argument of [\"foo\" COMPARISON emp_no] is [keyword] so second argument must also be [keyword] but was [integer]"
                        .replace("COMPARISON", comparison)
                )
            );
        }
    }

    public void testCompareDateToString() {
        for (String comparison : COMPARISONS) {
            assertProjection(multiFieldVariation().query("""
                from test
                | where date COMPARISON "1985-01-01T00:00:00Z"
                | keep date
                """.replace("COMPARISON", comparison)), "date");
        }
    }

    public void testCompareStringToDate() {
        for (String comparison : COMPARISONS) {
            assertProjection(multiFieldVariation().query("""
                from test
                | where "1985-01-01T00:00:00Z" COMPARISON date
                | keep date
                """.replace("COMPARISON", comparison)), "date");
        }
    }

    public void testCompareDateToStringFails() {
        var mfv = multiFieldVariation();
        for (String comparison : COMPARISONS) {
            mfv.error("""
                from test
                | where date COMPARISON "not-a-date"
                | keep date
                """.replace("COMPARISON", comparison), containsString("Cannot convert string [not-a-date] to [DATETIME]"));
        }
    }

    public void testDateFormatOnInt() {
        multiFieldVariation().error("""
            from test
            | eval date_format(int)
            """, containsString("first argument of [date_format(int)] must be [datetime or date_nanos], found value [int] type [integer]"));
    }

    public void testDateFormatOnFloat() {
        multiFieldVariation().error(
            """
                from test
                | eval date_format(float)
                """,
            containsString("first argument of [date_format(float)] must be [datetime or date_nanos], found value [float] type [double]")
        );
    }

    public void testDateFormatOnText() {
        multiFieldVariation().error(
            """
                from test
                | eval date_format(keyword)
                """,
            containsString(
                "first argument of [date_format(keyword)] must be [datetime or date_nanos], found value [keyword] type [keyword]"
            )
        );
    }

    public void testDateFormatWithNumericFormat() {
        multiFieldVariation().error("""
            from test
            | eval date_format(1, date)
            """, containsString("first argument of [date_format(1, date)] must be [string], found value [1] type [integer]"));
    }

    public void testDateFormatWithDateFormat() {
        multiFieldVariation().error("""
            from test
            | eval date_format(date, date)
            """, containsString("first argument of [date_format(date, date)] must be [string], found value [date] type [datetime]"));
    }

    public void testDateParseOnInt() {
        multiFieldVariation().error("""
            from test
            | eval date_parse(keyword, int)
            """, containsString("second argument of [date_parse(keyword, int)] must be [string], found value [int] type [integer]"));
    }

    public void testDateParseOnDate() {
        multiFieldVariation().error("""
            from test
            | eval date_parse(keyword, date)
            """, containsString("second argument of [date_parse(keyword, date)] must be [string], found value [date] type [datetime]"));
    }

    public void testDateParseOnIntPattern() {
        multiFieldVariation().error("""
            from test
            | eval date_parse(int, keyword)
            """, containsString("first argument of [date_parse(int, keyword)] must be [string], found value [int] type [integer]"));
    }

    public void testDateTruncOnInt() {
        multiFieldVariation().error(
            """
                from test
                | eval date_trunc(1 month, int)
                """,
            containsString(
                "second argument of [date_trunc(1 month, int)] must be [date_nanos or datetime], found value [int] type [integer]"
            )
        );
    }

    public void testDateTruncOnFloat() {
        multiFieldVariation().error(
            """
                from test
                | eval date_trunc(1 month, float)
                """,
            containsString(
                "second argument of [date_trunc(1 month, float)] must be [date_nanos or datetime], found value [float] type [double]"
            )
        );
    }

    public void testDateTruncOnText() {
        multiFieldVariation().error(
            """
                from test
                | eval date_trunc(1 month, keyword)
                """,
            containsString(
                "second argument of [date_trunc(1 month, keyword)] must be [date_nanos or datetime], found value [keyword] type [keyword]"
            )
        );
    }

    public void testDateTruncWithNumericInterval() {
        multiFieldVariation().error(
            """
                from test
                | eval date_trunc(1, date)
                """,
            containsString("first argument of [date_trunc(1, date)] must be [dateperiod or timeduration], found value [1] type [integer]")
        );
    }

    public void testDateTruncWithDateInterval() {
        multiFieldVariation().error(
            """
                from test
                | eval date_trunc(date, date)
                """,
            containsString(
                "first argument of [date_trunc(date, date)] must be [dateperiod or timeduration], found value [date] type [datetime]"
            )
        );
    }

    // check field declaration is validated even across duplicated declarations
    public void testAggsWithDuplicatesAndNonExistingFunction() throws Exception {
        analyzer().error("""
            row a = 1, b = 2
            | stats x = non_existing(a), x = count(a) by b
            """, containsString("Unknown function [non_existing]"));
    }

    // check field declaration is validated even across duplicated declarations
    public void testAggsWithDuplicatesAndNonExistingField() throws Exception {
        analyzer().error("""
            row a = 1, b = 2
            | stats x = max(non_existing), x = count(a) by b
            """, containsString("Unknown column [non_existing]"));
    }

    // duplicates get merged after stats and do not prevent following commands to blow up
    // due to ambiguity
    public void testAggsWithDuplicates() throws Exception {
        var plan = basic().query("""
            row a = 1, b = 2
            | stats x = count(a), x = min(a), x = max(a) by b
            | sort x
            """);

        var limit = as(plan, Limit.class);
        var order = as(limit.child(), OrderBy.class);
        var agg = as(order.child(), Aggregate.class);
        var aggregates = agg.aggregates();
        var output = agg.output();
        assertThat(output, hasSize(2));
        assertThat(Expressions.names(output), contains("x", "b"));
        var alias = as(aggregates.get(0), Alias.class);
        var count = as(alias.child(), Count.class);
        alias = as(aggregates.get(1), Alias.class);
        var min = as(alias.child(), Min.class);
        alias = as(aggregates.get(2), Alias.class);
        var max = as(alias.child(), Max.class);
    }

    // expected stats b by b (grouping overrides the rest of the aggs)
    public void testAggsWithOverridingInputAndGrouping() throws Exception {
        var plan = basic().query("""
            row a = 1, b = 2
            | stats b = count(a), b = max(a) by b
            | sort b
            """);
        var limit = as(plan, Limit.class);
        var order = as(limit.child(), OrderBy.class);
        var agg = as(order.child(), Aggregate.class);
        var output = agg.output();
        assertThat(output, hasSize(1));
        assertThat(Expressions.names(output), contains("b"));
    }

    /**
     * Expects
     * Limit[1000[INTEGER]]
     * \_EsqlAggregate[[emp_no{f}#9 + languages{f}#12 AS emp_no + languages],[MIN(emp_no{f}#9 + languages{f}#12) AS min(emp_no + langu
     * ages), emp_no + languages{r}#7]]
     *   \_EsRelation[test][_meta_field{f}#15, emp_no{f}#9, first_name{f}#10, g..]
     */
    public void testAggsOverGroupingKey() throws Exception {
        var plan = basic().query("""
            from test
            | stats min(emp_no + languages) by emp_no + languages
            """);
        var limit = as(plan, Limit.class);
        var agg = as(limit.child(), Aggregate.class);
        var output = agg.output();
        assertThat(output, hasSize(2));
        var aggs = agg.aggregates();
        var min = as(Alias.unwrap(aggs.get(0)), Min.class);
        assertThat(min.arguments(), hasSize(3));    // field + filter + window
        var group = Alias.unwrap(agg.groupings().get(0));
        assertEquals(min.arguments().get(0), group);
    }

    /**
     * Expects
     * Limit[1000[INTEGER]]
     * \_EsqlAggregate[[emp_no{f}#9 + languages{f}#12 AS a],[MIN(a{r}#7) AS min(a), a{r}#7]]
     *   \_EsRelation[test][_meta_field{f}#15, emp_no{f}#9, first_name{f}#10, g..]
     */
    public void testAggsOverGroupingKeyWithAlias() throws Exception {
        var plan = basic().query("""
            from test
            | stats min(a) by a = emp_no + languages
            """);
        var limit = as(plan, Limit.class);
        var agg = as(limit.child(), Aggregate.class);
        var output = agg.output();
        assertThat(output, hasSize(2));
        var aggs = agg.aggregates();
        var min = as(Alias.unwrap(aggs.get(0)), Min.class);
        assertThat(min.arguments(), hasSize(3));    // field + filter
        assertEquals(Expressions.attribute(min.arguments().get(0)), Expressions.attribute(agg.groupings().get(0)));
    }

    public void testAggsWithoutAgg() throws Exception {
        var plan = basic().query("""
            row a = 1, b = 2
            | stats by a
            """);

        var limit = as(plan, Limit.class);
        var agg = as(limit.child(), Aggregate.class);
        var aggregates = agg.aggregates();
        assertThat(aggregates, hasSize(1));
        assertThat(Expressions.names(aggregates), contains("a"));
        assertThat(Expressions.names(agg.groupings()), contains("a"));
        assertEquals(agg.groupings(), agg.aggregates());
    }

    public void testAggsWithoutAggAndFollowingCommand() throws Exception {
        var plan = basic().query("""
            row a = 1, b = 2
            | stats by a
            | sort a
            """);

        var limit = as(plan, Limit.class);
        var order = as(limit.child(), OrderBy.class);
        var agg = as(order.child(), Aggregate.class);
        var aggregates = agg.aggregates();
        assertThat(aggregates, hasSize(1));
        assertThat(Expressions.names(aggregates), contains("a"));
        assertThat(Expressions.names(agg.groupings()), contains("a"));
        assertEquals(agg.groupings(), agg.aggregates());
    }

    public void testEmptyEsRelationOnLimitZeroWithCount() throws IOException {
        var query = """
            from test*
            | stats count=count(*)
            | sort count desc
            | limit 0""";
        var plan = analyzeWithEmptyFieldCapsResponse(query);
        var limit = as(plan, Limit.class);
        limit = as(limit.child(), Limit.class);
        assertThat(as(limit.limit(), Literal.class).value(), equalTo(0));
        var orderBy = as(limit.child(), OrderBy.class);
        var agg = as(orderBy.child(), Aggregate.class);
        assertEmptyEsRelation(agg.child());
    }

    public void testEmptyEsRelationOnConstantEvalAndKeep() throws IOException {
        var query = """
            from test*
            | eval c = 1
            | keep c
            | limit 2""";
        var plan = analyzeWithEmptyFieldCapsResponse(query);
        var limit = as(plan, Limit.class);
        limit = as(limit.child(), Limit.class);
        assertThat(as(limit.limit(), Literal.class).value(), equalTo(2));
        var project = as(limit.child(), Project.class);
        var eval = as(project.child(), Eval.class);
        assertEmptyEsRelation(eval.child());
    }

    public void testEmptyEsRelationOnConstantEvalAndStats() throws IOException {
        var query = """
            from test*
            | limit 10
            | eval x = 1
            | stats c = count(x)""";
        var plan = analyzeWithEmptyFieldCapsResponse(query);
        var limit = as(plan, Limit.class);
        var agg = as(limit.child(), Aggregate.class);
        var eval = as(agg.child(), Eval.class);
        limit = as(eval.child(), Limit.class);
        assertThat(as(limit.limit(), Literal.class).value(), equalTo(10));
        assertEmptyEsRelation(limit.child());
    }

    public void testEmptyEsRelationOnCountStar() throws IOException {
        var query = """
            from test*
            | stats c = count(*)""";
        var plan = analyzeWithEmptyFieldCapsResponse(query);
        var limit = as(plan, Limit.class);
        var agg = as(limit.child(), Aggregate.class);
        assertEmptyEsRelation(agg.child());
    }

    public void testUnsupportedFieldsInStats() {
        var mfv = multiFieldVariation();
        var errorMsg = "Cannot use field [unsupported] with unsupported type [ip_range]";

        mfv.error("""
            from test
            | stats max(unsupported)
            """, containsString(errorMsg));
        mfv.error("""
            from test
            | stats max(int) by unsupported
            """, containsString(errorMsg));
        mfv.error("""
            from test
            | stats max(int) by bool, unsupported
            """, containsString(errorMsg));
    }

    public void testUnsupportedFieldsInEval() {
        var mfv = multiFieldVariation();
        var errorMsg = "Cannot use field [unsupported] with unsupported type [ip_range]";

        mfv.error("""
            from test
            | eval x = unsupported
            """, containsString(errorMsg));
        mfv.error("""
            from test
            | eval foo = 1, x = unsupported
            """, containsString(errorMsg));
        mfv.error("""
            from test
            | eval x = 1 + unsupported
            """, containsString(errorMsg));
    }

    public void testUnsupportedFieldsInWhere() {
        var mfv = multiFieldVariation();
        var errorMsg = "Cannot use field [unsupported] with unsupported type [ip_range]";

        mfv.error("""
            from test
            | where unsupported == "[1.0, 1.0]"
            """, containsString(errorMsg));
        mfv.error("""
            from test
            | where int > 2 and unsupported == "[1.0, 1.0]"
            """, containsString(errorMsg));
    }

    public void testUnsupportedFieldsInSort() {
        var mfv = multiFieldVariation();
        var errorMsg = "Cannot use field [unsupported] with unsupported type [ip_range]";

        mfv.error("""
            from test
            | sort unsupported
            """, containsString(errorMsg));
        mfv.error("""
            from test
            | sort int, unsupported
            """, containsString(errorMsg));
    }

    public void testUnsupportedFieldsInDissect() {
        var errorMsg = "Cannot use field [unsupported] with unsupported type [ip_range]";
        multiFieldVariation().error("""
            from test
            | dissect unsupported "%{foo}"
            """, containsString(errorMsg));
    }

    public void testUnsupportedFieldsInGrok() {
        var errorMsg = "Cannot use field [unsupported] with unsupported type [ip_range]";
        multiFieldVariation().error("""
            from test
            | grok unsupported "%{WORD:foo}"
            """, containsString(errorMsg));
    }

    public void testUnsupportedFieldsInUriParts() {
        assumeTrue("requires uri_parts command capability", EsqlCapabilities.Cap.URI_PARTS_COMMAND.isEnabled());
        var errorMsg = "Cannot use field [unsupported] with unsupported type [ip_range]";
        multiFieldVariation().error("""
            from test
            | uri_parts p = unsupported
            """, containsString(errorMsg));
    }

    public void testUnsupportedFieldsInRegisteredDomain() {
        assumeTrue("requires registered_domain command capability", EsqlCapabilities.Cap.REGISTERED_DOMAIN_COMMAND.isEnabled());
        var errorMsg = "Cannot use field [unsupported] with unsupported type [ip_range]";
        multiFieldVariation().error("""
            from test
            | registered_domain rd = unsupported
            """, containsString(errorMsg));
    }

    public void testRegexOnInt() {
        for (String op : new String[] { "like", "rlike" }) {
            basic().error(
                """
                    from test
                    | where emp_no COMPARISON "foo"
                    """.replace("COMPARISON", op),
                containsString(
                    "argument of [emp_no COMPARISON \"foo\"] must be [string], found value [emp_no] type [integer]".replace(
                        "COMPARISON",
                        op
                    )
                )
            );
        }
    }

    /**
     * A non-string field must be rejected at analysis for a constant-expression pattern exactly as it is
     * for a literal pattern (see {@link #testRegexOnInt}); the field type is known at analysis even when
     * the pattern is not yet foldable.
     */
    public void testRegexConstantExpressionOnInt() {
        assumeTrue("requires like_rlike_constant_expression", EsqlCapabilities.Cap.LIKE_RLIKE_CONSTANT_EXPRESSION.isEnabled());
        for (String op : new String[] { "like", "rlike" }) {
            basic().error(
                """
                    from test
                    | where emp_no COMPARISON concat("1", "*")
                    """.replace("COMPARISON", op),
                containsString(
                    "argument of [emp_no COMPARISON concat(\"1\", \"*\")] must be [string], found value [emp_no] type [integer]".replace(
                        "COMPARISON",
                        op
                    )
                )
            );
        }
    }

    public void testUnsupportedTypesWithToString() {
        // DATE_PERIOD and TIME_DURATION types have been added, but not really patched through the engine; i.e. supported.
        final String supportedTypes =
            "aggregate_metric_double or boolean or cartesian_point or cartesian_shape or date_nanos or date_range or datetime "
                + "or dense_vector or double_range or exponential_histogram or flattened or geo_point "
                + "or geo_shape or geohash or geohex or geotile or histogram or ip or numeric or string or tdigest or version";
        analyzer().error(
            "row period = 1 year | eval to_string(period)",
            containsString(
                "line 1:28: argument of [to_string(period)] must be [" + supportedTypes + "], found value [period] type [date_period]"
            )
        );
        analyzer().error(
            "row duration = 1 hour | eval to_string(duration)",
            containsString(
                "line 1:30: argument of [to_string(duration)] must be [" + supportedTypes + "], found value [duration] type [time_duration]"
            )
        );
        if (minimumVersion.supports(ConvertFunction.LENIENT_CAST)) {
            // A field of an unsupported type is a value that can't be converted: it's null, and the warning names the type.
            assertTrue(multiFieldVariation().query("from test | eval x = to_string(unsupported) | keep x | limit 1").resolved());
            assertWarnings("[unsupported] of type [ip_range] cannot be converted to [KEYWORD] and will be null.");
            return;
        }
        multiFieldVariation().error(
            "from test | eval to_string(unsupported)",
            containsString("line 1:28: Cannot use field [unsupported] with unsupported type [ip_range]")
        );
    }

    public void testEnrichPolicyWithError() {
        var analyzer = basic().addEnrichPolicy(
            Enrich.Mode.COORDINATOR,
            EnrichPolicy.MATCH_TYPE,
            "languages",
            "language_code",
            "languages_idx",
            "mapping-languages.json"
        )
            .addEnrichError("languages", Enrich.Mode.REMOTE, "error-1")
            .addEnrichError("languages", Enrich.Mode.ANY, "error-2")
            .addEnrichError("foo", Enrich.Mode.ANY, "foo-error-101");
        {
            LogicalPlan plan = analyzer.query("from test | EVAL x = to_string(languages) | ENRICH _coordinator:languages ON x");
            List<Enrich> resolved = new ArrayList<>();
            plan.forEachDown(Enrich.class, resolved::add);
            assertThat(resolved, hasSize(1));
        }
        analyzer.error("from test | EVAL x = to_string(languages) | ENRICH _any:languages ON x", containsString("error-2"));
        analyzer.error("from test | EVAL x = to_string(languages) | ENRICH languages ON xs", containsString("error-2"));
        analyzer.error("from test | EVAL x = to_string(languages) | ENRICH _remote:languages ON x", containsString("error-1"));
        analyzer.error("from test | ENRICH foo", containsString("foo-error-101"));
    }

    public void testEnrichPolicyMatchFieldName() {
        var mfv = multiFieldVariation().addEnrichPolicy("match", "languages", "language_code", "languages_idx", "mapping-languages.json");
        mfv.error("from test | enrich languages on bar", containsString("Unknown column [bar]"));
        mfv.error("from test | enrich languages on keywords", containsString("Unknown column [keywords], did you mean [keyword]?"));
        mfv.error(
            "from test | enrich languages on keyword with foo",
            containsString("Enrich field [foo] not found in enrich policy [languages]")
        );
        mfv.error(
            "from test | enrich languages on keyword with language_namez",
            containsString("Enrich field [language_namez] not found in enrich policy [languages], did you mean [language_name]")
        );
        mfv.error(
            "from test | enrich languages on keyword with x = language_namez",
            containsString("Enrich field [language_namez] not found in enrich policy [languages], did you mean [language_name]")
        );
    }

    public void testEnrichWrongMatchFieldType() {
        basicWithEnrich().error("""
            from test
            | eval x = to_boolean(languages)
            | enrich languages on x
            | keep first_name, language_name, id
            """, containsString("Unsupported type [boolean] for enrich matching field [x]; only [keyword, "));

        analyzer().addAirports()
            .addEnrichPolicy(
                EnrichPolicy.GEO_MATCH_TYPE,
                "city_boundaries",
                "city_boundary",
                "airport_city_boundaries",
                "mapping-airport_city_boundaries.json"
            )
            .error("""
                FROM airports
                | EVAL x = to_string(city_location)
                | ENRICH city_boundaries ON x
                | KEEP abbrev, airport, region
                """, containsString("Unsupported type [keyword] for enrich matching field [x]; only [geo_point, "));
    }

    public void testValidEnrich() {
        var withEnrich = basicWithEnrich();
        assertProjection(withEnrich.query("""
            from test
            | eval x = to_string(languages)
            | enrich languages on x
            | keep first_name, language_name
            """), "first_name", "language_name");

        assertProjection(withEnrich.query("""
            from test
            | eval x = to_string(languages)
            | enrich languages on x with language_name
            | keep first_name, language_name
            """), "first_name", "language_name");

        assertProjection(withEnrich.query("""
            from test
            | eval x = to_string(languages)
            | enrich languages on x with y = language_name
            | keep first_name, y
            """), "first_name", "y");

        assertProjection(
            sampleData().addEnrichPolicy(EnrichPolicy.RANGE_TYPE, "client_cidr", "client_cidr", "client_cidr", "mapping-client_cidr.json")
                .query("""
                    FROM sample_data
                    | ENRICH client_cidr ON client_ip WITH env
                    | KEEP client_ip, env
                    """),
            "client_ip",
            "env"
        );

        assertProjection(
            analyzer().addIndex("employees", "mapping-default.json")
                .addEnrichPolicy(EnrichPolicy.RANGE_TYPE, "ages_policy", "age_range", "ages", "mapping-ages.json")
                .query("""
                    FROM employees
                    | WHERE birth_date > "1960-01-01"
                    | EVAL birth_year = DATE_EXTRACT("year", birth_date)
                    | EVAL age = 2022 - birth_year
                    | ENRICH ages_policy ON age WITH age_group = description
                    | KEEP first_name, last_name, age, age_group
                    """),
            "first_name",
            "last_name",
            "age",
            "age_group"
        );

        assertProjection(
            analyzer().addIndex("employees", "mapping-default.json")
                .addEnrichPolicy(EnrichPolicy.RANGE_TYPE, "heights_policy", "height_range", "heights", "mapping-heights.json")
                .query("""
                    FROM employees
                    | ENRICH heights_policy ON height WITH height_group = description
                    | KEEP first_name, last_name, height, height_group
                    """),
            "first_name",
            "last_name",
            "height",
            "height_group"
        );

        assertProjection(
            analyzer().addIndex("employees", "mapping-default.json")
                .addEnrichPolicy(EnrichPolicy.RANGE_TYPE, "decades_policy", "date_range", "decades", "mapping-decades.json")
                .query("""
                    FROM employees
                    | ENRICH decades_policy ON birth_date WITH birth_decade = decade, birth_description = description
                    | ENRICH decades_policy ON hire_date WITH hire_decade = decade
                    | KEEP first_name, last_name, birth_decade, hire_decade, birth_description
                    """),
            "first_name",
            "last_name",
            "birth_decade",
            "hire_decade",
            "birth_description"
        );

        assertProjection(
            analyzer().addAirports()
                .addEnrichPolicy(
                    EnrichPolicy.GEO_MATCH_TYPE,
                    "city_boundaries",
                    "city_boundary",
                    "airport_city_boundaries",
                    "mapping-airport_city_boundaries.json"
                )
                .query("""
                    FROM airports
                    | WHERE abbrev == "CPH"
                    | ENRICH city_boundaries ON city_location WITH airport, region
                    | KEEP abbrev, airport, region
                    """),
            "abbrev",
            "airport",
            "region"
        );
    }

    public void testEnrichExcludesPolicyKey() {
        basicWithEnrich().error("""
            from test
            | eval x = to_string(languages)
            | enrich languages on x
            | keep first_name, language_name, id
            """, containsString("Unknown column [id]"));
    }

    public void testEnrichFieldsIncludeMatchField() {
        IndexResolution languageIndex = loadMapping("mapping-languages.json", "languages");
        LogicalPlan plan = basic().addEnrichPolicy(
            Enrich.Mode.ANY,
            "languages",
            new ResolvedEnrichPolicy(
                "language_code",
                EnrichPolicy.MATCH_TYPE,
                List.of("language_code", "language_name"),
                Map.of("", "languages"),
                languageIndex.get().mapping()
            )
        ).query("""
            FROM test
            | EVAL x = to_string(languages)
            | ENRICH languages ON x
            | KEEP language_name, language_code
            """);
        var limit = as(plan, Limit.class);
        assertThat(Expressions.names(limit.output()), contains("language_name", "language_code"));
    }

    public void testChainedEvalFieldsUse() {
        var query = "from test | eval x0 = pow(salary, 1), x1 = pow(x0, 2), x2 = pow(x1, 3)";
        int additionalEvals = randomIntBetween(0, 5);
        for (int i = 0, j = 3; i < additionalEvals; i++, j++) {
            query += ", x" + j + " = pow(x" + (j - 1) + ", " + i + ")";
        }
        assertProjection(
            basic().query(query + " | keep x*"),
            IntStream.range(0, additionalEvals + 3).mapToObj(v -> "x" + v).toArray(String[]::new)
        );
    }

    public void testCounterTypes() {
        LogicalPlan plan = tsdb().query("FROM test | KEEP network.* | LIMIT 10");
        var limit = as(plan, Limit.class);
        var attributes = limit.output().stream().collect(Collectors.toMap(NamedExpression::name, a -> a));
        assertThat(
            attributes.keySet(),
            equalTo(Set.of("network.connections", "network.bytes_in", "network.bytes_out", "network.message_in", "network.message_out"))
        );
        assertThat(attributes.get("network.connections").dataType(), equalTo(DataType.LONG));
        assertThat(attributes.get("network.bytes_in").dataType(), equalTo(DataType.COUNTER_LONG));
        assertThat(attributes.get("network.bytes_out").dataType(), equalTo(DataType.COUNTER_LONG));
        assertThat(attributes.get("network.message_in").dataType(), equalTo(DataType.COUNTER_DOUBLE));
    }

    public void testMissingAttributeException_InChainedEval() {
        basic().error("""
            from test
            | eval x1 = concat(first_name, "."), x2 = concat(x1, last_name), x3 = concat(x2, x1), x4 = concat(x3, x5)
            | keep x*
            """, containsString("Unknown column [x5], did you mean any of [x1, x2, x3]?"));
    }

    @AwaitsFix(bugUrl = "https://github.com/elastic/elasticsearch/issues/103599")
    public void testInsensitiveEqualsWrongType() {
        basic().error("""
            from test
            | where first_name =~ 12
            """, containsString("second argument of [first_name =~ 12] must be [string], found value [12] type [integer]"));
        basic().error("""
            from test
            | where first_name =~ languages
            """, containsString("second argument of [first_name =~ languages] must be [string], found value [languages] type [integer]"));
        basic().error("""
            from test
            | where languages =~ "foo"
            """, containsString("first argument of [languages =~ \"foo\"] must be [string], found value [languages] type [integer]"));
    }

    public void testUnresolvedMvExpand() {
        basic().error("row foo = 1 | mv_expand bar", containsString("Unknown column [bar]"));
    }

    public void testRegularStats() {
        var plan = basic().query("""
            from test
            | stats by salary
            """);

        var limit = as(plan, Limit.class);
    }

    public void testLiteralInAggregateNoGrouping() {
        basic().error("""
             from test
            |stats 1
            """, containsString("expected an aggregate function but found [1]"));
    }

    public void testLiteralBehindEvalInAggregateNoGrouping() {
        basic().error("""
             from test
            |eval x = 1
            |stats x
            """, containsString("column [x] must appear in the STATS BY clause or be used in an aggregate function"));
    }

    public void testLiteralsInAggregateNoGrouping() {
        basic().error("""
             from test
            |stats 1 + 2
            """, containsString("expected an aggregate function but found [1 + 2]"));
    }

    public void testLiteralsBehindEvalInAggregateNoGrouping() {
        basic().error("""
             from test
            |eval x = 1 + 2
            |stats x
            """, containsString("column [x] must appear in the STATS BY clause or be used in an aggregate function"));
    }

    public void testFoldableInAggregateWithGrouping() {
        basic().error("""
             from test
            |stats 1 + 2 by languages
            """, containsString("expected an aggregate function but found [1 + 2]"));
    }

    public void testLiteralsInAggregateWithGrouping() {
        basic().error("""
             from test
            |stats "a" by languages
            """, containsString("expected an aggregate function but found [\"a\"]"));
    }

    public void testFoldableBehindEvalInAggregateWithGrouping() {
        basic().error("""
             from test
            |eval x = 1 + 2
            |stats x by languages
            """, containsString("column [x] must appear in the STATS BY clause or be used in an aggregate function"));
    }

    public void testFoldableInGrouping() {
        basic().error("""
             from test
            |stats x by 1
            """, containsString("Unknown column [x]"));
    }

    public void testScalarFunctionsInStats() {
        basic().error("""
             from test
            |stats salary % 3 by languages
            """, containsString("column [salary] must appear in the STATS BY clause or be used in an aggregate function"));
    }

    public void testDeferredGroupingInStats() {
        basic().error("""
             from test
             |eval x = first_name
             |stats x by first_name
            """, containsString("column [x] must appear in the STATS BY clause or be used in an aggregate function"));
    }

    public void testUnsupportedTypesInStats() {
        analyzer().error("""
              row x = to_unsigned_long("10")
              | stats  avg(x), count_distinct(x), max(x), median(x), median_absolute_deviation(x), min(x), percentile(x, 10), sum(x)
            """, containsString("""
            Found 6 problems
            line 2:12: argument of [avg(x)] must be [aggregate_metric_double,\
             exponential_histogram, tdigest or numeric except unsigned_long or counter types],\
             found value [x] type [unsigned_long]
            line 2:20: argument of [count_distinct(x)] must be [any exact type except unsigned_long, _source, or counter types],\
             found value [x] type [unsigned_long]
            line 2:47: argument of [median(x)] must be [exponential_histogram, tdigest or numeric except unsigned_long or counter types],\
             found value [x] type [unsigned_long]
            line 2:58: argument of [median_absolute_deviation(x)] must be [numeric except unsigned_long or counter types],\
             found value [x] type [unsigned_long]
            line 2:96: first argument of [percentile(x, 10)] must be [exponential_histogram, tdigest or numeric except unsigned_long],\
             found value [x] type [unsigned_long]
            line 2:115: argument of [sum(x)] must be [aggregate_metric_double,\
             exponential_histogram, tdigest or numeric except unsigned_long or counter types],\
             found value [x] type [unsigned_long]"""));

        analyzer().error("""
            row x = to_version("1.2")
            | stats  avg(x), median(x), median_absolute_deviation(x), percentile(x, 10), sum(x)
            """, containsString("""
            Found 5 problems
            line 2:10: argument of [avg(x)] must be [aggregate_metric_double,\
             exponential_histogram, tdigest or numeric except unsigned_long or counter types],\
             found value [x] type [version]
            line 2:18: argument of [median(x)] must be [exponential_histogram, tdigest or numeric except unsigned_long or counter types],\
             found value [x] type [version]
            line 2:29: argument of [median_absolute_deviation(x)] must be [numeric except unsigned_long or counter types],\
             found value [x] type [version]
            line 2:59: first argument of [percentile(x, 10)] must be [exponential_histogram, tdigest or numeric except unsigned_long],\
             found value [x] type [version]
            line 2:78: argument of [sum(x)] must be [aggregate_metric_double,\
             exponential_histogram, tdigest or numeric except unsigned_long or counter types],\
             found value [x] type [version]"""));
    }

    public void testInOnText() {
        var a = analyzer().addIndex("a_index", "mapping-multi-field-variation.json");
        assertProjection(a.query("""
            from a_index
            | eval text in ("a", "b", "c")
            | keep text
            """), "text");

        assertProjection(a.query("""
            from a_index
            | eval text in ("a", "b", "c", text)
            | keep text
            """), "text");

        assertProjection(a.query("""
            from a_index
            | eval text not in ("a", "b", "c")
            | keep text
            """), "text");

        assertProjection(a.query("""
            from a_index
            | eval text not in ("a", "b", "c", text)
            | keep text
            """), "text");
    }

    public void testMvAppendValidation() {
        String[][] fields = {
            { "bool", "boolean" },
            { "int", "integer" },
            { "unsigned_long", "unsigned_long" },
            { "float", "double" },
            { "text", "text" },
            { "keyword", "keyword" },
            { "date", "datetime" },
            { "point", "geo_point" },
            { "shape", "geo_shape" },
            { "long", "long" },
            { "ip", "ip" },
            { "version", "version" } };

        Supplier<Integer> supplier = () -> randomInt(fields.length - 1);
        int first = supplier.get();
        int second = randomValueOtherThan(first, supplier);
        Function<String, String> noText = (type) -> type.equals("text") ? "keyword" : type;
        assumeTrue(
            "Ignore tests with TEXT and KEYWORD combinations because they are now valid",
            noText.apply(fields[first][0]).equals(noText.apply(fields[second][0])) == false
        );

        String signature = "mv_append(" + fields[first][0] + ", " + fields[second][0] + ")";
        multiFieldVariation().error(
            " from test | eval " + signature,
            containsString(
                "second argument of ["
                    + signature
                    + "] must be ["
                    + noText.apply(fields[first][1])
                    + "], found value ["
                    + fields[second][0]
                    + "] type ["
                    + fields[second][1]
                    + "]"
            )
        );
    }

    public void testLookup() {
        String query = """
              FROM test
            | RENAME languages AS int
            | LOOKUP_🐔 int_number_names ON int
            """;
        if (Build.current().isSnapshot() == false) {
            basic().error(query, ParsingException.class, containsString("3:3: mismatched input 'LOOKUP_🐔' expecting {"));
            return;
        }
        LogicalPlan plan = basic().query(query);
        var limit = as(plan, Limit.class);
        assertThat(as(limit.limit(), Literal.class).value(), equalTo(1000));

        var lookup = as(limit.child(), Lookup.class);
        assertThat(as(lookup.tableName(), Literal.class).value(), equalTo(BytesRefs.toBytesRef("int_number_names")));
        assertMap(lookup.matchFields().stream().map(Object::toString).toList(), matchesList().item(startsWith("int{r}")));
        assertThat(
            lookup.localRelation().output().stream().map(Object::toString).toList(),
            matchesList().item(startsWith("int{f}")).item(startsWith("name{f}"))
        );

        var project = as(lookup.child(), Project.class);
        assertThat(project.projections().stream().map(Object::toString).toList(), hasItem(matchesRegex("languages\\{f}#\\d+ AS int#\\d+")));

        var esRelation = as(project.child(), EsRelation.class);
        assertThat(esRelation.indexPattern(), equalTo("test"));

        // Lookup's output looks sensible too
        assertMap(
            lookup.output().stream().map(Object::toString).toList(),
            matchesList().item(startsWith("_meta_field{f}"))
                // TODO prune unused columns down through the join
                .item(startsWith("emp_no{f}"))
                .item(startsWith("first_name{f}"))
                .item(startsWith("gender{f}"))
                .item(startsWith("hire_date{f}"))
                .item(startsWith("job{f}"))
                .item(startsWith("job.raw{f}"))
                /*
                 * Int is a reference here because we renamed it in project.
                 * If we hadn't it'd be a field and that'd be fine.
                 */
                .item(containsString("int{r}"))
                .item(startsWith("last_name{f}"))
                .item(startsWith("long_noidx{f}"))
                .item(startsWith("salary{f}"))
                /*
                 * As is the name column from the right side.
                 */
                .item(containsString("name{f}"))
        );
    }

    public void testLookupMissingField() {
        String query = """
              FROM test
            | LOOKUP_🐔 int_number_names ON garbage
            """;
        if (Build.current().isSnapshot() == false) {
            basic().error(query, ParsingException.class, containsString("2:3: mismatched input 'LOOKUP_🐔' expecting {"));
            return;
        }
        basic().error(query, containsString("Unknown column in lookup target [garbage]"));
    }

    public void testLookupMissingTable() {
        String query = """
              FROM test
            | LOOKUP_🐔 garbage ON a
            """;
        if (Build.current().isSnapshot() == false) {
            basic().error(query, ParsingException.class, containsString("2:3: mismatched input 'LOOKUP_🐔' expecting {"));
            return;
        }
        basic().error(query, containsString("Unknown table [garbage]"));
    }

    public void testLookupMatchTypeWrong() {
        String query = """
              FROM test
            | RENAME last_name AS int
            | LOOKUP_🐔 int_number_names ON int
            """;
        if (Build.current().isSnapshot() == false) {
            basic().error(query, ParsingException.class, containsString("3:3: mismatched input 'LOOKUP_🐔' expecting {"));
            return;
        }
        basic().error(query, containsString("column type mismatch, table column was [integer] and original column was [keyword]"));
    }

    public void testLookupJoinUnknownIndex() {
        String errorMessage = "Unknown index [foobar]";
        var analyzer = basic().addLookupIndex("foobar", IndexResolution.invalid(errorMessage));

        analyzer.error("FROM test | LOOKUP JOIN foobar ON last_name", containsString("1:25: " + errorMessage));

        analyzer.error(
            "FROM test | LOOKUP JOIN foobar ON missing_field",
            allOf(containsString("1:25: " + errorMessage), not(containsString("[missing_field]")))
        );
    }

    public void testLookupJoinUnknownField() {
        var analyzer = basic().addLanguagesLookup();

        String query = "FROM test | LOOKUP JOIN languages_lookup ON last_name";
        analyzer.error(query, containsString("1:45: Unknown column [last_name] in right side of join"));

        analyzer.error(
            "FROM test | LOOKUP JOIN languages_lookup ON language_code",
            containsString("1:45: Unknown column [language_code] in left side of join")
        );

        analyzer.error(
            "FROM test | LOOKUP JOIN languages_lookup ON missing_altogether",
            allOf(
                containsString("1:45: Unknown column [missing_altogether] in left side of join"),
                containsString("1:45: Unknown column [missing_altogether] in right side of join")
            )
        );
    }

    public void testMultipleLookupJoinsGiveDifferentAttributes() {
        // The field attributes that get contributed by different LOOKUP JOIN commands must have different name ids,
        // even if they have the same names. Otherwise, things like dependency analysis - like in PruneColumns - cannot work based on
        // name ids and shadowing semantics proliferate into all kinds of optimizer code.

        String query = "FROM test"
            + "| EVAL language_code = languages"
            + "| LOOKUP JOIN languages_lookup ON language_code"
            + "| LOOKUP JOIN languages_lookup ON language_code";
        LogicalPlan analyzedPlan = basic().addLanguagesLookup().query(query);

        List<AttributeSet> lookupFields = new ArrayList<>();
        List<Set<String>> lookupFieldNames = new ArrayList<>();
        analyzedPlan.forEachUp(EsRelation.class, esRelation -> {
            if (esRelation.indexMode() == IndexMode.LOOKUP) {
                lookupFields.add(esRelation.outputSet());
                lookupFieldNames.add(esRelation.outputSet().stream().map(NamedExpression::name).collect(Collectors.toSet()));
            }
        });

        assertEquals(lookupFieldNames.size(), 2);
        assertEquals(lookupFieldNames.get(0), lookupFieldNames.get(1));

        assertEquals(lookupFields.size(), 2);
        AttributeSet intersection = lookupFields.get(0).intersect(lookupFields.get(1));
        assertEquals(AttributeSet.EMPTY, intersection);
    }

    // Lookup modes are now tested on index resulution

    public void testImplicitCasting() {
        basic().error(
            "from test | eval x = concat(\"2024\", \"-04\", \"-01\") + 1 day",
            containsString(
                "first argument of [concat(\"2024\", \"-04\", \"-01\") + 1 day] must be "
                    + "[date_nanos, datetime, numeric or dense_vector]"
            )
        );
        basic().error(
            "from test | eval x = to_string(null) - 1 day",
            containsString("first argument of [to_string(null) - 1 day] must be " + "[date_nanos, datetime, numeric or dense_vector]")
        );
        basic().error(
            "from test | eval x = concat(\"2024\", \"-04\", \"-01\") + \"1 day\"",
            containsString(
                "first argument of [concat(\"2024\", \"-04\", \"-01\") + \"1 day\"] must be "
                    + "[date_nanos, datetime, numeric or dense_vector]"
            )
        );
        basic().error(
            "from test | eval x = 1 year - \"2024-01-01\" + 1 day",
            containsString(
                "arguments are in unsupported order: cannot subtract a [DATETIME] value [\"2024-01-01\"] "
                    + "from a [DATE_PERIOD] amount [1 year]"
            )
        );
        basic().error(
            "from test | eval x = \"2024-01-01\" - 1 day - \"2023-12-31\"",
            containsString("[-] has arguments with incompatible types [datetime] and [datetime]")
        );

        basic().error(
            "from test | eval x = \"2024-01-01\" - 1 day + \"2023-12-31\"",
            containsString("[+] has arguments with incompatible types [datetime] and [datetime]")
        );
    }

    public void testEvalResolvesForwardReferenceWithImplicitCasting() {
        analyzer().addIndex("hosts", "mapping-hosts.json").query("""
            FROM hosts
            | EVAL ip = CASE(CIDR_MATCH(ip0, "10.0.0.0/8") OR ip0 == "127.0.0.1", TO_STRING(ip0), null),
                   field = CASE(ip IS NOT NULL, "a", "b")
            | STATS count = COUNT(*) BY field
            """);
    }

    public void testEvalResolvesForwardReferenceWithImplicitCasting2() {
        analyzer().addIndex("hosts", "mapping-hosts.json").query("""
            FROM hosts
            | EVAL ip = CASE(CIDR_MATCH(ip0, "10.0.0.0/8") OR ip0 IN ("127.0.0.1", "192.168.1.1"), TO_STRING(ip0), null),
                   field = CASE(ip IS NOT NULL, "a", "b")
            | STATS count = COUNT(*) BY field
            """);
    }

    public void testEvalResolvesForwardReferenceWithImplicitCasting3() {
        analyzer().addIndex("hosts", "mapping-hosts.json").query("""
            FROM hosts
            | EVAL ip = CASE(CIDR_MATCH(ip0, "10.0.0.0/8") OR ip0 IN ("127.0.0.1", "192.168.1.1"::ip), TO_STRING(ip0), null),
                   field = CASE(ip IS NOT NULL, "a", "b")
            | STATS count = COUNT(*) BY field
            """);
    }

    public void testDenseVectorImplicitCastingKnn() {
        checkDenseVectorCastingHexKnn("float_vector");
        checkDenseVectorCastingKnn("float_vector");
        checkDenseVectorCastingKnn("byte_vector");
        checkDenseVectorCastingHexKnn("byte_vector");
        checkDenseVectorEvalCastingKnn("byte_vector");
        checkDenseVectorCastingKnn("bit_vector");
        checkDenseVectorCastingHexKnn("bit_vector");
        checkDenseVectorEvalCastingKnn("bit_vector");
        checkDenseVectorEvalCastingKnn("bfloat16_vector");
        checkDenseVectorCastingHexKnn("bfloat16_vector");
    }

    private void checkDenseVectorCastingKnn(String fieldName) {
        var plan = denseVector().query(String.format(Locale.ROOT, """
            from test | where knn(%s, [0, 1, 2])
            """, fieldName));

        var limit = as(plan, Limit.class);
        var filter = as(limit.child(), Filter.class);
        var knn = as(filter.condition(), Knn.class);
        var conversion = as(knn.query(), ToDenseVector.class);
        var literal = as(conversion.field(), Literal.class);
        assertThat(literal.value(), equalTo(List.of(0, 1, 2)));
    }

    private void checkDenseVectorCastingHexKnn(String fieldName) {
        var plan = denseVector().query(String.format(Locale.ROOT, """
            from test | where knn(%s, "000102")
            """, fieldName));

        var limit = as(plan, Limit.class);
        var filter = as(limit.child(), Filter.class);
        var knn = as(filter.condition(), Knn.class);
        var queryVector = as(knn.query(), Literal.class);
        assertEquals(DataType.DENSE_VECTOR, queryVector.dataType());
        assertThat(queryVector.value(), equalTo(List.of(0.0f, 1.0f, 2.0f)));
    }

    private void checkDenseVectorEvalCastingKnn(String fieldName) {
        var plan = denseVector().query(String.format(Locale.ROOT, """
            from test | eval query = to_dense_vector([0, 1, 2]) | where knn(%s, query)
            """, fieldName));

        var limit = as(plan, Limit.class);
        var filter = as(limit.child(), Filter.class);
        var knn = as(filter.condition(), Knn.class);
        var queryVector = as(knn.query(), ReferenceAttribute.class);
        assertEquals(DataType.DENSE_VECTOR, queryVector.dataType());
        assertThat(queryVector.name(), is("query"));
    }

    public void testDenseVectorImplicitCastingKnnQueryParams() {
        checkDenseVectorCastingKnnQueryParams("float_vector");
        checkDenseVectorCastingKnnQueryParams("byte_vector");
        checkDenseVectorCastingKnnQueryParams("bit_vector");
        checkDenseVectorCastingKnnQueryParams("bfloat16_vector");
    }

    private void checkDenseVectorCastingKnnQueryParams(String fieldName) {
        var plan = denseVector().query(String.format(Locale.ROOT, """
            from test | where knn(%s, ?query_vector)
            """, fieldName), new QueryParams(List.of(paramAsConstant("query_vector", List.of(0, 1, 2)))));

        var limit = as(plan, Limit.class);
        var filter = as(limit.child(), Filter.class);
        var knn = as(filter.condition(), Knn.class);
        var queryVector = as(knn.query(), ToDenseVector.class);
        var literal = as(queryVector.field(), Literal.class);
        assertThat(literal.value(), equalTo(List.of(0, 1, 2)));
    }

    public void testDenseVectorImplicitCastingSimilarityFunctions() {
        checkDenseVectorImplicitCastingSimilarityFunction("v_cosine(float_vector, [0.342, 0.164, 0.234])", List.of(0.342, 0.164, 0.234));
        checkDenseVectorImplicitCastingSimilarityFunction("v_cosine(byte_vector, [1, 2, 3])", List.of(1, 2, 3));
        checkDenseVectorImplicitCastingSimilarityFunction("v_cosine(bfloat16_vector, [1, 2, 3])", List.of(1, 2, 3));
        checkDenseVectorImplicitCastingSimilarityFunction(
            "v_dot_product(float_vector, [0.342, 0.164, 0.234])",
            List.of(0.342, 0.164, 0.234)
        );
        checkDenseVectorImplicitCastingSimilarityFunction("v_dot_product(byte_vector, [1, 2, 3])", List.of(1, 2, 3));
        checkDenseVectorImplicitCastingSimilarityFunction("v_dot_product(bfloat16_vector, [1, 2, 3])", List.of(1, 2, 3));
        checkDenseVectorImplicitCastingSimilarityFunction("v_l1_norm(float_vector, [0.342, 0.164, 0.234])", List.of(0.342, 0.164, 0.234));
        checkDenseVectorImplicitCastingSimilarityFunction("v_l1_norm(byte_vector, [1, 2, 3])", List.of(1, 2, 3));
        checkDenseVectorImplicitCastingSimilarityFunction("v_l1_norm(bfloat16_vector, [1, 2, 3])", List.of(1, 2, 3));
        checkDenseVectorImplicitCastingSimilarityFunction("v_l2_norm(float_vector, [0.342, 0.164, 0.234])", List.of(0.342, 0.164, 0.234));
        checkDenseVectorImplicitCastingSimilarityFunction("v_l2_norm(float_vector, [1, 2, 3])", List.of(1, 2, 3));
        checkDenseVectorImplicitCastingSimilarityFunction("v_l2_norm(byte_vector, [1, 2, 3])", List.of(1, 2, 3));
        checkDenseVectorImplicitCastingSimilarityFunction("v_l2_norm(bit_vector, [1, 2])", List.of(1, 2));
        checkDenseVectorImplicitCastingSimilarityFunction("v_l2_norm(bfloat16_vector, [1, 2, 3])", List.of(1, 2, 3));
        checkDenseVectorImplicitCastingSimilarityFunction("v_hamming(byte_vector, [0.342, 0.164, 0.234])", List.of(0.342, 0.164, 0.234));
        checkDenseVectorImplicitCastingSimilarityFunction("v_hamming(byte_vector, [1, 2, 3])", List.of(1, 2, 3));
        checkDenseVectorImplicitCastingSimilarityFunction("v_hamming(bit_vector, [1, 2])", List.of(1, 2));
    }

    private void checkDenseVectorImplicitCastingSimilarityFunction(String similarityFunction, List<Number> expectedElems) {
        var plan = denseVector().query(String.format(Locale.ROOT, """
            from test | eval similarity = %s
            """, similarityFunction));

        var limit = as(plan, Limit.class);
        var eval = as(limit.child(), Eval.class);
        var alias = as(eval.fields().get(0), Alias.class);
        assertEquals("similarity", alias.name());
        var similarity = as(alias.child(), VectorSimilarityFunction.class);
        var left = as(similarity.left(), FieldAttribute.class);
        assertThat(List.of("float_vector", "byte_vector", "bit_vector", "bfloat16_vector"), hasItem(left.name()));
        var right = as(similarity.right(), ToDenseVector.class);
        var literal = as(right.field(), Literal.class);
        assertThat(literal.value(), equalTo(expectedElems));
    }

    public void testDenseVectorEvalCastingSimilarityFunctions() {
        checkDenseVectorEvalCastingSimilarityFunction("v_cosine(float_vector, query)");
        checkDenseVectorEvalCastingSimilarityFunction("v_cosine(byte_vector, query)");
        checkDenseVectorEvalCastingSimilarityFunction("v_cosine(bfloat16_vector, query)");
        checkDenseVectorEvalCastingSimilarityFunction("v_dot_product(float_vector, query)");
        checkDenseVectorEvalCastingSimilarityFunction("v_dot_product(byte_vector, query)");
        checkDenseVectorEvalCastingSimilarityFunction("v_dot_product(bfloat16_vector, query)");
        checkDenseVectorEvalCastingSimilarityFunction("v_l1_norm(float_vector, query)");
        checkDenseVectorEvalCastingSimilarityFunction("v_l1_norm(byte_vector, query)");
        checkDenseVectorEvalCastingSimilarityFunction("v_l1_norm(bfloat16_vector, query)");
        checkDenseVectorEvalCastingSimilarityFunction("v_l2_norm(float_vector, query)");
        checkDenseVectorEvalCastingSimilarityFunction("v_l2_norm(byte_vector, query)");
        checkDenseVectorEvalCastingSimilarityFunction("v_l2_norm(bit_vector, query)");
        checkDenseVectorEvalCastingSimilarityFunction("v_l2_norm(bfloat16_vector, query)");
        checkDenseVectorEvalCastingSimilarityFunction("v_hamming(byte_vector, query)");
        checkDenseVectorEvalCastingSimilarityFunction("v_hamming(bit_vector, query)");
    }

    private void checkDenseVectorEvalCastingSimilarityFunction(String similarityFunction) {
        var plan = denseVector().query(String.format(Locale.ROOT, """
            from test | eval query = to_dense_vector([0.342, 0.164, 0.234]) | eval similarity = %s
            """, similarityFunction));

        var limit = as(plan, Limit.class);
        var eval = as(limit.child(), Eval.class);
        var alias = as(eval.fields().get(0), Alias.class);
        assertEquals("similarity", alias.name());
        var similarity = as(alias.child(), VectorSimilarityFunction.class);
        var left = as(similarity.left(), FieldAttribute.class);
        assertThat(List.of("float_vector", "byte_vector", "bit_vector", "bfloat16_vector"), hasItem(left.name()));
        var right = as(similarity.right(), ReferenceAttribute.class);
        assertThat(right.dataType(), is(DENSE_VECTOR));
        assertThat(right.name(), is("query"));
    }

    public void testVectorFunctionHexImplicitCastingError() {
        checkVectorFunctionHexImplicitCastingError("where knn(float_vector, \"notcorrect\")");
        checkVectorFunctionHexImplicitCastingError("eval s = v_dot_product(\"notcorrect\", 0.342)");
        checkVectorFunctionHexImplicitCastingError("eval s = v_l1_norm(\"notcorrect\", 0.342)");
        checkVectorFunctionHexImplicitCastingError("eval s = v_l2_norm(\"notcorrect\", 0.342)");
        checkVectorFunctionHexImplicitCastingError("eval s = v_hamming(\"notcorrect\", 0.342)");
    }

    private void checkVectorFunctionHexImplicitCastingError(String clause) {
        denseVector().error(
            "from test | " + clause,
            containsString(
                "Cannot convert string [notcorrect] to [DENSE_VECTOR], "
                    + "error [notcorrect is not a valid hex string: not a hexadecimal digit: \"n\" = 110]"
            )
        );
    }

    public void testMagnitudePlanWithDenseVectorImplicitCasting() {
        assumeTrue("v_magnitude not available", EsqlCapabilities.Cap.MAGNITUDE_SCALAR_VECTOR_FUNCTION.isEnabled());

        var plan = denseVector().query("""
            from test | eval scalar = v_magnitude([1, 2, 3])
            """);

        var limit = as(plan, Limit.class);
        var eval = as(limit.child(), Eval.class);
        var alias = as(eval.fields().get(0), Alias.class);
        assertEquals("scalar", alias.name());
        var scalar = as(alias.child(), Magnitude.class);
        var child = as(scalar.field(), ToDenseVector.class);
        var literal = as(child.field(), Literal.class);
        assertThat(literal.value(), equalTo(List.of(1, 2, 3)));
    }

    public void testTimeseriesDefaultLimitIs1B() {
        assertDefaultLimitForQuery("TS test | STATS avg(rate(network.bytes_in))", DEFAULT_TIMESERIES_LIMIT);
        assertDefaultLimitForQuery("TS test ", DEFAULT_LIMIT);
        assertDefaultLimitForQuery(
            "TS test | STATS avg(rate(network.bytes_in)) BY tbucket=bucket(@timestamp, 1 minute)| sort tbucket",
            DEFAULT_TIMESERIES_LIMIT
        );
        assertDefaultLimitForQuery("FROM test | STATS avg(to_long(network.bytes_in))", DEFAULT_LIMIT);
    }

    public void testLimitForPromQL() {
        assertDefaultLimitForQuery("""
            PROMQL index=test
                step=5m start="2024-05-10T00:20:00.000Z" end="2024-05-10T00:25:00.000Z"
                avg(rate(network.bytes_in[5m]))""", DEFAULT_TIMESERIES_LIMIT);
    }

    private void assertDefaultLimitForQuery(String query, int expectedLimit) {
        var plan = tsdb().query(query);
        var limit = as(plan, Limit.class);
        assertThat(query, as(limit.limit(), Literal.class).value(), equalTo(expectedLimit));
    }

    public void testImplicitTimestampSortForTsQuery() {
        // TS query without STATS or SORT should have implicit sort
        var plan = tsdb().query("TS test");

        var limit = as(plan, Limit.class);
        var orderBy = as(limit.child(), OrderBy.class);
        var orders = orderBy.order();
        assertThat(orders, hasSize(1));

        var order = orders.get(0);
        assertThat(order.direction(), equalTo(Order.OrderDirection.DESC));
        assertThat(order.nullsPosition(), equalTo(Order.NullsPosition.LAST));
        var orderChild = as(order.child(), FieldAttribute.class);
        assertThat(orderChild.name(), equalTo("@timestamp"));
    }

    public void testImplicitTimestampSortWithKeep() {
        // TS query with KEEP should have implicit sort
        var plan = tsdb().query("TS test | KEEP @timestamp, host");

        var limit = as(plan, Limit.class);
        var orderBy = as(limit.child(), OrderBy.class);
        var orders = orderBy.order();
        assertThat(orders, hasSize(1));

        var order = orders.get(0);
        assertThat(order.direction(), equalTo(Order.OrderDirection.DESC));
        var orderChild = as(order.child(), FieldAttribute.class);
        assertThat(orderChild.name(), equalTo("@timestamp"));
    }

    public void testImplicitTimestampSortWithExplicitLimit() {
        // TS query with explicit LIMIT should still have implicit sort below the user's limit
        var plan = tsdb().query("TS test | KEEP @timestamp, host | LIMIT 5");

        // AddImplicitLimit wraps the user's Limit in a cap Limit
        var outerLimit = as(plan, Limit.class);
        var innerLimit = as(outerLimit.child(), Limit.class);
        // The OrderBy should be injected below the innermost Limit
        var orderBy = as(innerLimit.child(), OrderBy.class);
        var orders = orderBy.order();
        assertThat(orders, hasSize(1));

        var order = orders.get(0);
        assertThat(order.direction(), equalTo(Order.OrderDirection.DESC));
        var orderChild = as(order.child(), FieldAttribute.class);
        assertThat(orderChild.name(), equalTo("@timestamp"));
    }

    public void testNoImplicitTimestampSortWithStats() {
        // TS query with STATS should NOT have implicit sort
        var plan = tsdb().query("TS test | STATS avg(rate(network.bytes_in))");

        var limit = as(plan, Limit.class);
        assertThat(limit.child(), not(instanceOf(OrderBy.class)));
    }

    public void testNoImplicitTimestampSortWithExplicitSort() {
        // TS query with explicit sort should keep it
        var plan = tsdb().query("TS test | SORT host");

        var limit = as(plan, Limit.class);
        var orderBy = as(limit.child(), OrderBy.class);
        var orders = orderBy.order();
        assertThat(orders, hasSize(1));

        var orderChild = as(orders.get(0).child(), FieldAttribute.class);
        assertThat(orderChild.name(), equalTo("host"));
    }

    public void testNoImplicitTimestampSortWhenTimestampDropped() {
        // TS query with @timestamp dropped
        var plan = tsdb().query("TS test | DROP @timestamp");

        var limit = as(plan, Limit.class);
        assertThat(limit.child(), not(instanceOf(OrderBy.class)));
    }

    public void testFirstWithNullSortAndDroppedTimestampFailsGracefully() {
        // Dropping @timestamp before the STATS command makes the implicit timestamp sort parameter of first()/last()
        // unresolvable; this must surface as a normal resolution failure rather than an internal exception (#153487).
        tsdb().error(
            "TS test | KEEP network.connections, host | STATS x = first(network.connections, null) by host",
            containsString(UnresolvedTimestamp.UNRESOLVED_SUFFIX)
        );
    }

    public void testFirstWithNullSortAndTimestampPresent() {
        // When @timestamp is still resolvable, first()/last() with a null sort should resolve without error.
        var plan = tsdb().query("TS test | STATS x = first(network.connections, null) by host");
        assertTrue(plan.resolved());
    }

    public void testNonTimeSeriesFirstWithNullSort() {
        var plan = basic().query("FROM test | STATS x = first(last_name, null) by first_name");
        assertTrue(plan.resolved());
    }

    public void testNoImplicitTimestampSortForNotTsQuery() {
        // Not TS query should NOT have implicit sort
        var plan = tsdb().query("FROM test");

        var limit = as(plan, Limit.class);
        assertThat(limit.child(), not(instanceOf(OrderBy.class)));
    }

    public void testRateRequiresCounterTypes() {
        tsdb().error(
            "TS test | STATS avg(rate(network.connections))",
            containsString(
                "first argument of [rate(network.connections)] must be"
                    + " [counter_long, counter_integer or counter_double], found value [network.connections] type [long]"
            )
        );
    }

    public void testConditionalFunctionsWithMixedNumericTypes() {
        validateConditionalFunctions(defaultMapping().query("""
            from test
            | eval x = coalesce(salary_change, null, 0), y = coalesce(languages, null, 0), z = coalesce(languages.long, null, 0)
            , w = coalesce(salary_change, null, 0::long)
            | keep x, y, z, w
            """));

        validateConditionalFunctions(defaultMapping().query("""
            from test
            | eval x = case(languages == 1, salary_change, languages == 2, salary, languages == 3, salary_change.long, 0)
                   , y = case(languages == 1, salary_change.int, languages == 2, salary, 0)
                   , z = case(languages == 1, salary_change.long, languages == 2, salary, 0::long)
                   , w = case(languages == 1, salary_change, languages == 2, salary, languages == 3, salary_change.long, null)
            | keep x, y, z, w
            """));

        validateConditionalFunctions(defaultMapping().query("""
            from test
            | eval x = greatest(salary_change, salary, salary_change.long)
                   , y = least(salary_change.int, salary)
                   , z = greatest(salary_change.long, salary, null)
                   , w = least(null, salary_change, salary_change.long, salary, null)
            | keep x, y, z, w
            """));
    }

    private void validateConditionalFunctions(LogicalPlan plan) {
        var limit = as(plan, Limit.class);
        var project = as(limit.child(), Project.class);
        List<?> projections = project.projections();
        var projection = as(projections.get(0), ReferenceAttribute.class);
        assertEquals(projection.name(), "x");
        assertEquals(projection.dataType(), DataType.DOUBLE);
        projection = as(projections.get(1), ReferenceAttribute.class);
        assertEquals(projection.name(), "y");
        assertEquals(projection.dataType(), INTEGER);
        projection = as(projections.get(2), ReferenceAttribute.class);
        assertEquals(projection.name(), "z");
        assertEquals(projection.dataType(), DataType.LONG);
        projection = as(projections.get(3), ReferenceAttribute.class);
        assertEquals(projection.name(), "w");
        assertEquals(projection.dataType(), DataType.DOUBLE);
        assertThat(as(limit.limit(), Literal.class).value(), equalTo(1000));
    }

    public void testNamedParamsForIdentifiers() {
        var nested = multiFieldWithNested();
        assertProjection(
            nested.query(
                """
                    from test
                    | eval ?f1 = ?fn1(?f2)
                    | where ?f1 == ?f2
                    | stats ?f8 = ?fn2(?f3.?f4.?f5) by ?f3.?f6.?f7
                    | sort ?f36.?f7, ?f8
                    | keep ?f367, ?f8
                    """,
                new QueryParams(
                    List.of(
                        paramAsIdentifier("f1", "a"),
                        paramAsIdentifier("f2", "keyword"),
                        paramAsIdentifier("f3", "some"),
                        paramAsIdentifier("f4", "dotted"),
                        paramAsIdentifier("f5", "field"),
                        paramAsIdentifier("f6", "string"),
                        paramAsIdentifier("f7", "typical"),
                        paramAsIdentifier("f8", "y"),
                        paramAsIdentifier("f36", "some.string"),
                        paramAsIdentifier("f367", "some.string.typical"),
                        paramAsIdentifier("fn1", "trim"),
                        paramAsIdentifier("fn2", "count")
                    )
                )
            ),
            "some.string.typical",
            "y"
        );

        assertProjection(
            nested.query(
                """
                    from test
                    | eval ?f1 = ?fn1(?f2)
                    | where ?f1 == ?f2
                    | mv_expand ?f3.?f4.?f5
                    | dissect ?f8 "%{bar}"
                    | grok ?f2 "%{WORD:foo}"
                    | rename ?f9 as ?f10
                    | sort ?f3.?f6.?f7
                    | drop ?f11
                    """,
                new QueryParams(
                    List.of(
                        paramAsIdentifier("f1", "a"),
                        paramAsIdentifier("f2", "keyword"),
                        paramAsIdentifier("f3", "some"),
                        paramAsIdentifier("f4", "dotted"),
                        paramAsIdentifier("f5", "field"),
                        paramAsIdentifier("f6", "string"),
                        paramAsIdentifier("f7", "typical"),
                        paramAsIdentifier("f8", "text"),
                        paramAsIdentifier("f9", "date"),
                        paramAsIdentifier("f10", "datetime"),
                        paramAsIdentifier("f11", "bool"),
                        paramAsIdentifier("fn1", "trim")
                    )
                )
            ),
            "binary",
            "binary_stored",
            "datetime",
            "date_nanos",
            "geo_shape",
            "int",
            "keyword",
            "shape",
            "some.ambiguous",
            "some.ambiguous.normalized",
            "some.ambiguous.one",
            "some.ambiguous.two",
            "some.dotted.field",
            "some.string",
            "some.string.normalized",
            "some.string.typical",
            "text",
            "unsigned_long",
            "unsupported",
            "x",
            "x.y",
            "x.y.z",
            "x.y.z.v",
            "x.y.z.w",
            "a",
            "bar",
            "foo"
        );
    }

    public void testInvalidNamedParamsForIdentifiers() {
        // missing field
        multiFieldWithNested().error(
            """
                from test
                | eval ?f1 = ?fn1(?f2)
                | keep ?f3
                """,
            containsString("Unknown column [some.string.nonexisting]"),
            new QueryParams(
                List.of(
                    paramAsIdentifier("f1", "a"),
                    paramAsIdentifier("f2", "keyword"),
                    paramAsIdentifier("f3", "some.string.nonexisting"),
                    paramAsIdentifier("fn1", "trim")
                )
            )
        );

        // field name pattern is not supported in where/stats/sort/dissect/grok, they only take identifier
        // eval/rename/enrich/mvexpand are covered in StatementParserTests
        for (String invalidParam : List.of(
            "where ?f1 == \"a\"",
            "stats x = count(?f1)",
            "sort ?f1",
            "dissect ?f1 \"%{bar}\"",
            "grok ?f1 \"%{WORD:foo}\""
        )) {
            for (String pattern : List.of("keyword*", "*")) {
                multiFieldWithNested().error(
                    "from test | " + invalidParam,
                    containsString("Unresolved pattern [" + pattern + "]"),
                    new QueryParams(List.of(paramAsPattern("f1", pattern)))
                );
            }
        }

        // pattern and constant for function are covered in StatementParserTests
        for (String pattern : List.of("count*", "*")) {
            multiFieldWithNested().error(
                "from test | stats x = ?fn1(*)",
                containsString("Unknown function [" + pattern + "]"),
                new QueryParams(List.of(paramAsIdentifier("fn1", pattern)))
            );
        }

        // identifier provided in param is not expected to be in backquote
        List<String> commands = List.of(
            "eval x = ?f1",
            "where ?f1 == \"a\"",
            "stats x = count(?f1)",
            "sort ?f1",
            "dissect ?f1 \"%{bar}\"",
            "grok ?f1 \"%{WORD:foo}\"",
            "mv_expand ?f1"
        );
        for (Object command : commands) {
            multiFieldWithNested().error(
                "from test | " + command,
                containsString("Unknown column [`keyword`]"),
                new QueryParams(List.of(paramAsIdentifier("f1", "`keyword`")))
            );
        }
    }

    public void testNamedDoubleParamsForIdentifiers() {
        assumeTrue("double parameters markers for identifiers", EsqlCapabilities.Cap.DOUBLE_PARAMETER_MARKERS_FOR_IDENTIFIERS.isEnabled());
        var nested = multiFieldWithNested();
        assertProjection(
            nested.query(
                """
                    from test
                    | eval ??f1 = ??fn1(??f2)
                    | where ??f1 == ??f2
                    | stats ??f8 = ??fn2(??f3.??f4.??f5) by ??f3.??f6.??f7
                    | sort ??f36.??f7, ??f8
                    | keep ??f367, ??f8
                    """,
                new QueryParams(
                    List.of(
                        paramAsConstant("f1", "a"),
                        paramAsConstant("f2", "keyword"),
                        paramAsConstant("f3", "some"),
                        paramAsConstant("f4", "dotted"),
                        paramAsConstant("f5", "field"),
                        paramAsConstant("f6", "string"),
                        paramAsConstant("f7", "typical"),
                        paramAsConstant("f8", "y"),
                        paramAsConstant("f36", "some.string"),
                        paramAsConstant("f367", "some.string.typical"),
                        paramAsConstant("fn1", "trim"),
                        paramAsConstant("fn2", "count")
                    )
                )
            ),
            "some.string.typical",
            "y"
        );

        assertProjection(
            nested.query(
                """
                    from test
                    | eval ??f1 = ??fn1(??f2)
                    | where ??f1 == ??f2
                    | mv_expand ??f3.??f4.??f5
                    | dissect ??f8 "%{bar}"
                    | grok ??f2 "%{WORD:foo}"
                    | rename ??f9 as ??f10
                    | sort ??f3.??f6.??f7
                    | drop ??f11
                    """,
                new QueryParams(
                    List.of(
                        paramAsConstant("f1", "a"),
                        paramAsConstant("f2", "keyword"),
                        paramAsConstant("f3", "some"),
                        paramAsConstant("f4", "dotted"),
                        paramAsConstant("f5", "field"),
                        paramAsConstant("f6", "string"),
                        paramAsConstant("f7", "typical"),
                        paramAsConstant("f8", "text"),
                        paramAsConstant("f9", "date"),
                        paramAsConstant("f10", "datetime"),
                        paramAsConstant("f11", "bool"),
                        paramAsConstant("fn1", "trim")
                    )
                )
            ),
            "binary",
            "binary_stored",
            "datetime",
            "date_nanos",
            "geo_shape",
            "int",
            "keyword",
            "shape",
            "some.ambiguous",
            "some.ambiguous.normalized",
            "some.ambiguous.one",
            "some.ambiguous.two",
            "some.dotted.field",
            "some.string",
            "some.string.normalized",
            "some.string.typical",
            "text",
            "unsigned_long",
            "unsupported",
            "x",
            "x.y",
            "x.y.z",
            "x.y.z.v",
            "x.y.z.w",
            "a",
            "bar",
            "foo"
        );

        assertProjection(
            nested.addLanguagesLookup()
                .query(
                    """
                        FROM test
                        | EVAL ??f1 = ??f2
                        | LOOKUP JOIN languages_lookup ON ??f1
                        | KEEP ??f3.??f6.??f7
                        """,
                    new QueryParams(
                        List.of(
                            paramAsConstant("f1", "language_code"),
                            paramAsConstant("f2", "int"),
                            paramAsConstant("f3", "some"),
                            paramAsConstant("f6", "string"),
                            paramAsConstant("f7", "typical")
                        )
                    )
                ),
            "some.string.typical"
        );
    }

    public void testInvalidNamedDoubleParamsForIdentifiers() {
        assumeTrue("double parameters markers for identifiers", EsqlCapabilities.Cap.DOUBLE_PARAMETER_MARKERS_FOR_IDENTIFIERS.isEnabled());
        var mfn = multiFieldWithNested().addLanguagesLookup();
        // missing field
        mfn.error(
            """
                from test
                | eval ??f1 = ??fn1(??f2)
                | keep ??f3
                """,
            containsString("Unknown column [some.string.nonexisting]"),
            new QueryParams(
                List.of(
                    paramAsConstant("f1", "a"),
                    paramAsConstant("f2", "keyword"),
                    paramAsConstant("f3", "some.string.nonexisting"),
                    paramAsConstant("fn1", "trim")
                )
            )
        );

        // field name pattern is not supported in where/stats/sort/dissect/grok, they only take identifier
        // eval/rename/enrich/mvexpand are covered in StatementParserTests
        for (String invalidParam : List.of(
            "where ??f1 == \"a\"",
            "stats x = count(??f1)",
            "sort ??f1",
            "dissect ??f1 \"%{bar}\"",
            "grok ??f1 \"%{WORD:foo}\"",
            "lookup join languages_lookup on ??f1"
        )) {
            for (String pattern : List.of("keyword*", "*")) {
                mfn.error(
                    "from test | " + invalidParam,
                    containsString("Unknown column [" + pattern + "]"),
                    new QueryParams(List.of(paramAsConstant("f1", pattern)))
                );
            }
        }

        // pattern and constant for function are covered in StatementParserTests
        for (String pattern : List.of("count*", "*")) {
            mfn.error(
                "from test | stats x = ??fn1(*)",
                containsString("Unknown function [" + pattern + "]"),
                new QueryParams(List.of(paramAsConstant("fn1", pattern)))
            );
        }

        // identifier provided in param is not expected to be in backquote
        List<String> commands = List.of(
            "eval x = ??f1",
            "where ??f1 == \"a\"",
            "stats x = count(??f1)",
            "sort ??f1",
            "dissect ??f1 \"%{bar}\"",
            "grok ??f1 \"%{WORD:foo}\"",
            "mv_expand ??f1",
            "lookup join languages_lookup on ??f1"
        );
        for (Object command : commands) {
            mfn.error(
                "from test | " + command,
                containsString("Unknown column [`keyword`]"),
                new QueryParams(List.of(paramAsConstant("f1", "`keyword`")))
            );
        }
    }

    public void testNamedParamsForIdentifierPatterns() {
        assertProjection(
            multiFieldWithNested().query(
                """
                    from test
                    | keep ?f1, ?f2.?f3
                    | drop ?f1.?f6.?f7.?f8, ?f2.?f4, ?f2.?f5.?f3
                    """,
                new QueryParams(
                    List.of(
                        paramAsPattern("f1", "x*"),
                        paramAsIdentifier("f2", "some"),
                        paramAsPattern("f3", "*"),
                        paramAsPattern("f4", "ambiguous*"),
                        paramAsIdentifier("f5", "dotted"),
                        paramAsIdentifier("f6", "y"),
                        paramAsIdentifier("f7", "z"),
                        paramAsIdentifier("f8", "v")
                    )
                )
            ),
            "x",
            "x.y",
            "x.y.z",
            "x.y.z.w",
            "some.string",
            "some.string.normalized",
            "some.string.typical"
        );
    }

    public void testInvalidNamedParamsForIdentifierPatterns() {
        // missing pattern
        multiFieldWithNested().error("""
            from test | keep ?f1
            """, containsString("No matches found for pattern [a*]"), new QueryParams(List.of(paramAsPattern("f1", "a*"))));
        // invalid type
        multiFieldWithNested().error("""
            from test | keep ?f1
            """, containsString("Unknown column [x*], did you mean [x]?"), new QueryParams(List.of(paramAsIdentifier("f1", "x*"))));
    }

    public void testFromEnrichAndMatchColonUsage() {
        LogicalPlan plan = analyzer().addIndex("*:test", "mapping-default.json")
            .addEnrichPolicy(EnrichPolicy.MATCH_TYPE, "languages", "language_code", "languages_idx", "mapping-languages.json")
            .query("""
                from *:test
                | EVAL x = to_string(languages)
                | ENRICH _any:languages ON x
                | WHERE first_name: "Anna"
                """);
        var limit = as(plan, Limit.class);
        var filter = as(limit.child(), Filter.class);
        var match = as(filter.condition(), MatchOperator.class);
        var enrich = as(filter.child(), Enrich.class);
        assertEquals(enrich.mode(), Enrich.Mode.ANY);
        assertEquals(enrich.policy().getMatchField(), "language_code");
        var eval = as(enrich.child(), Eval.class);
        var esRelation = as(eval.child(), EsRelation.class);
        assertEquals(esRelation.indexPattern(), "*:test"); // This tests nothing, as whatever appears here comes from the test itself
    }

    public void testFunctionNamedParamsAsFunctionArgument() {
        LogicalPlan plan = basic().query("""
            from test
            | WHERE MATCH(first_name, "Anna Smith", {"minimum_should_match": 2.0})
            """);
        Limit limit = as(plan, Limit.class);
        Filter filter = as(limit.child(), Filter.class);
        Match match = as(filter.condition(), Match.class);
        MapExpression me = as(match.options(), MapExpression.class);
        assertEquals(1, me.entryExpressions().size());
        EntryExpression ee = as(me.entryExpressions().get(0), EntryExpression.class);
        assertEquals(new Literal(EMPTY, BytesRefs.toBytesRef("minimum_should_match"), DataType.KEYWORD), ee.key());
        assertEquals(new Literal(EMPTY, 2.0, DataType.DOUBLE), ee.value());
        assertEquals(DataType.DOUBLE, ee.dataType());
    }

    public void testFunctionNamedParamsAsFunctionArgument1() {
        LogicalPlan plan = basic().query("""
            from test
            | WHERE QSTR("first_name: Anna", {"minimum_should_match": 3.0})
            """);
        Limit limit = as(plan, Limit.class);
        Filter filter = as(limit.child(), Filter.class);
        QueryString qstr = as(filter.condition(), QueryString.class);
        MapExpression me = as(qstr.options(), MapExpression.class);
        assertEquals(1, me.entryExpressions().size());
        EntryExpression ee = as(me.entryExpressions().get(0), EntryExpression.class);
        assertEquals(new Literal(EMPTY, BytesRefs.toBytesRef("minimum_should_match"), DataType.KEYWORD), ee.key());
        assertEquals(new Literal(EMPTY, 3.0, DataType.DOUBLE), ee.value());
        assertEquals(DataType.DOUBLE, ee.dataType());
    }

    public void testResolveDenseVector() {
        FieldCapabilitiesResponse caps = FieldCapabilitiesResponse.builder()
            .withIndexResponses(
                List.of(fieldCapabilitiesIndexResponse("foo", Map.of("v", new IndexFieldCapabilitiesBuilder("v", "dense_vector").build())))
            )
            .build();
        {
            IndexResolution resolution = IndexResolver.mergedMappings(
                "foo",
                false,
                new IndexResolver.FieldsInfo(caps, TransportVersion.minimumCompatible(), false, true, true, false, false, true),
                false,
                IndexResolver.DO_NOT_GROUP
            );
            var plan = analyzer().addIndex(resolution).query("FROM foo");
            assertThat(plan.output(), hasSize(1));
            assertThat(plan.output().getFirst().dataType(), equalTo(DENSE_VECTOR));
        }
        {
            IndexResolution resolution = IndexResolver.mergedMappings(
                "foo",
                false,
                new IndexResolver.FieldsInfo(caps, TransportVersion.minimumCompatible(), false, true, false, false, false, true),
                false,
                IndexResolver.DO_NOT_GROUP
            );
            var plan = analyzer().addIndex(resolution).query("FROM foo");
            assertThat(plan.output(), hasSize(1));
            assertThat(plan.output().getFirst().dataType(), equalTo(UNSUPPORTED));
        }
    }

    public void testResolveAggregateMetricDouble() {
        FieldCapabilitiesResponse caps = FieldCapabilitiesResponse.builder()
            .withIndexResponses(
                List.of(
                    fieldCapabilitiesIndexResponse(
                        "foo",
                        Map.of("v", new IndexFieldCapabilitiesBuilder("v", "aggregate_metric_double").build())
                    )
                )
            )
            .build();
        {
            IndexResolution resolution = IndexResolver.mergedMappings(
                "foo",
                false,
                new IndexResolver.FieldsInfo(caps, TransportVersion.minimumCompatible(), false, true, true, false, false, true),
                false,
                IndexResolver.DO_NOT_GROUP
            );
            var plan = analyzer().addIndex(resolution).query("FROM foo");
            assertThat(plan.output(), hasSize(1));
            assertThat(
                plan.output().getFirst().dataType(),
                equalTo(EsqlCapabilities.Cap.AGGREGATE_METRIC_DOUBLE_V0.isEnabled() ? AGGREGATE_METRIC_DOUBLE : UNSUPPORTED)
            );
        }
        {
            IndexResolution resolution = IndexResolver.mergedMappings(
                "foo",
                false,
                new IndexResolver.FieldsInfo(caps, TransportVersion.minimumCompatible(), false, false, true, false, false, true),
                false,
                IndexResolver.DO_NOT_GROUP
            );
            var plan = analyzer().addIndex(resolution).query("FROM foo");
            assertThat(plan.output(), hasSize(1));
            assertThat(plan.output().getFirst().dataType(), equalTo(UNSUPPORTED));
        }
    }

    /**
     * A field that is a dimension in one index and a metric in another does not prevent a FROM query from succeeding,
     * because the time series merge is only enforced when a time series aggregation (TS + STATS) is present.
     */
    public void testFromQueryWithConflictingTsTypesSucceeds() {
        FieldCapabilitiesResponse caps = buildCapsWithConflictingTsTypes();
        IndexResolution resolution = IndexResolver.mergedMappings(
            "test",
            false,
            fieldsInfoOnCurrentVersion(caps, false),
            false,
            (p, r) -> Map.of()
        );
        var plan = analyzer().addIndex(resolution).query("FROM test | KEEP status");
        assertThat(plan.output(), hasSize(1));
        assertThat(plan.output().getFirst().name(), equalTo("status"));
        assertThat(plan.output().getFirst().dataType(), equalTo(KEYWORD));
    }

    /**
     * When a TS source is followed by STATS, the time series merge is enforced and conflicting
     * dimension/metric roles across indices produce an {@link InvalidMappedRoleField}. Because
     * {@code mappingAsAttributes} converts it to an {@link UnsupportedAttribute} immediately,
     * any query that references the field is rejected with a clear error message.
     */
    public void testTsStatsQueryWithConflictingTsTypesMarksFieldUnsupported() {
        FieldCapabilitiesResponse caps = buildCapsWithConflictingTsTypes();
        IndexResolution resolution = IndexResolver.mergedMappings(
            "test",
            false,
            fieldsInfoOnCurrentVersion(caps, true),
            false,
            (p, r) -> Map.of()
        );
        assertThat(resolution.get().mapping().get("status"), instanceOf(InvalidMappedRoleField.class));
        analyzer().addIndex(resolution)
            .error(
                "TS test | STATS avg(rate(bytes_in)) BY status",
                allOf(
                    containsString("Time Series Metadata conflict.  Cannot merge [METRIC] with [DIMENSION]."),
                    not(containsString("Cannot use field"))
                )
            );
    }

    /**
     * TS without STATS does not produce a TimeSeriesAggregate, so conflicting
     * dimension/metric types are ignored and the field resolves as KEYWORD.
     */
    public void testTsWithoutStatsAndConflictingTsTypesSucceeds() {
        FieldCapabilitiesResponse caps = buildCapsWithConflictingTsTypes();
        IndexResolution resolution = IndexResolver.mergedMappings(
            "test",
            false,
            fieldsInfoOnCurrentVersion(caps, false),
            false,
            (p, r) -> Map.of()
        );
        var plan = analyzer().addIndex(resolution).query("TS test | KEEP status");
        assertThat(plan.output(), hasSize(1));
        assertThat(plan.output().getFirst().name(), equalTo("status"));
        assertThat(plan.output().getFirst().dataType(), equalTo(KEYWORD));
    }

    /**
     * PROMQL queries operate on time series data and should enforce time series field type merging,
     * just like TS + STATS.
     */
    public void testPromqlQueryWithConflictingTsTypesMarksFieldUnsupported() {
        assumeTrue("Requires PROMQL", EsqlCapabilities.Cap.PROMQL_COMMAND_V0.isEnabled());

        FieldCapabilitiesResponse caps = buildCapsWithConflictingTsTypes();
        IndexResolution resolution = IndexResolver.mergedMappings(
            "test",
            false,
            fieldsInfoOnCurrentVersion(caps, true),
            false,
            (p, r) -> Map.of()
        );
        assertThat(resolution.get().mapping().get("status"), instanceOf(InvalidMappedRoleField.class));
        var plan = analyzer().addIndex(resolution).query("""
            PROMQL index=test
                step=5m start="2024-05-10T00:20:00.000Z" end="2024-05-10T00:25:00.000Z"
                avg(rate(bytes_in[5m]))""");
        assertThat(resolution.get().mapping().get("status").getDataType(), equalTo(UNSUPPORTED));
    }

    private static FieldCapabilitiesResponse buildCapsWithConflictingTsTypes() {
        IndexFieldCapabilities timestamp = new IndexFieldCapabilitiesBuilder("@timestamp", "date").build();
        IndexFieldCapabilities dimensionField = new IndexFieldCapabilitiesBuilder("status", "keyword").isDimension(true).build();
        IndexFieldCapabilities metricField = new IndexFieldCapabilitiesBuilder("status", "keyword").metricType(
            TimeSeriesParams.MetricType.GAUGE
        ).build();
        IndexFieldCapabilities counter = new IndexFieldCapabilitiesBuilder("bytes_in", "long").metricType(
            TimeSeriesParams.MetricType.COUNTER
        ).build();
        Map<String, IndexFieldCapabilities> tsFields = Map.of("@timestamp", timestamp, "status", dimensionField, "bytes_in", counter);
        Map<String, IndexFieldCapabilities> stdFields = Map.of("@timestamp", timestamp, "status", metricField, "bytes_in", counter);
        return new FieldCapabilitiesResponse(
            List.of(
                new FieldCapabilitiesIndexResponse("ts_index", "hash_a", tsFields, false, IndexMode.TIME_SERIES, 0, 0, 0, 0, null),
                new FieldCapabilitiesIndexResponse("std_index", "hash_b", stdFields, false, IndexMode.STANDARD, 0, 0, 0, 0, null)
            ),
            List.of()
        );
    }

    public void testBasicFork() {
        LogicalPlan plan = basic().query("""
            from test
            | KEEP emp_no, first_name, last_name
            | WHERE first_name == "Chris"
            | FORK ( WHERE emp_no > 1 )
                   ( WHERE emp_no > 2 )
                   ( WHERE emp_no > 3 | SORT emp_no | LIMIT 7 )
                   ( SORT emp_no )
                   ( LIMIT 9 )
            """);
        plan = aligned(plan);

        var expectedOutput = List.of("emp_no", "first_name", "last_name", "_fork");
        Limit limit = as(plan, Limit.class);
        Fork fork = as(limit.child(), Fork.class);

        var subPlans = fork.children();
        assertThat(subPlans.size(), equalTo(5));

        // fork branch 1
        Project project = as(subPlans.get(0), Project.class);
        List<String> projectColumns = project.expressions().stream().map(exp -> as(exp, Attribute.class).name()).toList();
        assertThat(projectColumns, equalTo(expectedOutput));
        Eval eval = as(project.child(), Eval.class);
        assertThat(as(eval.fields().get(0), Alias.class), equalToIgnoringIds(alias("_fork", string("fork1"))));
        Filter filter = as(eval.child(), Filter.class);
        assertThat(as(filter.condition(), GreaterThan.class).right(), equalTo(literal(1)));

        filter = as(filter.child(), Filter.class);
        assertThat(as(filter.condition(), Equals.class).right(), equalTo(string("Chris")));
        project = as(filter.child(), Project.class);
        var esRelation = as(project.child(), EsRelation.class);
        assertThat(esRelation.indexPattern(), equalTo("test"));

        // fork branch 2
        project = as(subPlans.get(1), Project.class);
        projectColumns = project.expressions().stream().map(exp -> as(exp, Attribute.class).name()).toList();
        assertThat(projectColumns, equalTo(expectedOutput));
        eval = as(project.child(), Eval.class);
        assertThat(as(eval.fields().get(0), Alias.class), equalToIgnoringIds(alias("_fork", string("fork2"))));
        filter = as(eval.child(), Filter.class);
        assertThat(as(filter.condition(), GreaterThan.class).right(), equalTo(literal(2)));

        filter = as(filter.child(), Filter.class);
        assertThat(as(filter.condition(), Equals.class).right(), equalTo(string("Chris")));
        project = as(filter.child(), Project.class);
        esRelation = as(project.child(), EsRelation.class);
        assertThat(esRelation.indexPattern(), equalTo("test"));

        // fork branch 3
        project = as(subPlans.get(2), Project.class);
        projectColumns = project.expressions().stream().map(exp -> as(exp, Attribute.class).name()).toList();
        assertThat(projectColumns, equalTo(expectedOutput));
        eval = as(project.child(), Eval.class);
        assertThat(as(eval.fields().get(0), Alias.class), equalToIgnoringIds(alias("_fork", string("fork3"))));
        limit = as(eval.child(), Limit.class);
        assertThat(as(limit.limit(), Literal.class).value(), equalTo(7));
        var orderBy = as(limit.child(), OrderBy.class);
        filter = as(orderBy.child(), Filter.class);
        assertThat(as(filter.condition(), GreaterThan.class).right(), equalTo(literal(3)));
        filter = as(filter.child(), Filter.class);
        assertThat(as(filter.condition(), Equals.class).right(), equalTo(string("Chris")));
        project = as(filter.child(), Project.class);
        esRelation = as(project.child(), EsRelation.class);
        assertThat(esRelation.indexPattern(), equalTo("test"));

        // fork branch 4
        project = as(subPlans.get(3), Project.class);
        projectColumns = project.expressions().stream().map(exp -> as(exp, Attribute.class).name()).toList();
        assertThat(projectColumns, equalTo(expectedOutput));
        eval = as(project.child(), Eval.class);
        assertThat(as(eval.fields().get(0), Alias.class), equalToIgnoringIds(alias("_fork", string("fork4"))));
        orderBy = as(eval.child(), OrderBy.class);
        filter = as(orderBy.child(), Filter.class);
        assertThat(as(filter.condition(), Equals.class).right(), equalTo(string("Chris")));
        project = as(filter.child(), Project.class);
        esRelation = as(project.child(), EsRelation.class);
        assertThat(esRelation.indexPattern(), equalTo("test"));

        // fork branch 5
        project = as(subPlans.get(4), Project.class);
        projectColumns = project.expressions().stream().map(exp -> as(exp, Attribute.class).name()).toList();
        assertThat(projectColumns, equalTo(expectedOutput));
        eval = as(project.child(), Eval.class);
        assertThat(as(eval.fields().get(0), Alias.class), equalToIgnoringIds(alias("_fork", string("fork5"))));
        limit = as(eval.child(), Limit.class);
        assertThat(as(limit.limit(), Literal.class).value(), equalTo(9));
        filter = as(limit.child(), Filter.class);
        assertThat(as(filter.condition(), Equals.class).right(), equalTo(string("Chris")));
        project = as(filter.child(), Project.class);
        esRelation = as(project.child(), EsRelation.class);
        assertThat(esRelation.indexPattern(), equalTo("test"));
    }

    public void testForkBranchesWithDifferentSchemas() {
        LogicalPlan plan = basic().query("""
            from test
            | WHERE first_name == "Chris"
            | KEEP emp_no, first_name
            | FORK ( WHERE emp_no > 3 | SORT emp_no | LIMIT 7 )
                   ( WHERE emp_no > 2 | EVAL xyz = "def" )
                   ( DISSECT first_name "%{d} %{e} %{f}"
                   | STATS x = MIN(d::double), y = MAX(e::double) WHERE d::double > 1000
                   | EVAL xyz = "abc")
            """);
        plan = aligned(plan);

        Limit limit = as(plan, Limit.class);
        Fork fork = as(limit.child(), Fork.class);

        var subPlans = fork.children();
        var expectedOutput = List.of("emp_no", "first_name", "_fork", "xyz", "x", "y");

        // fork branch 1
        Project project = as(subPlans.get(0), Project.class);
        List<String> projectColumns = project.expressions().stream().map(exp -> as(exp, Attribute.class).name()).toList();
        assertThat(projectColumns, equalTo(expectedOutput));

        Eval eval = as(project.child(), Eval.class);
        assertEquals(eval.fields().size(), 3);

        Set<String> evalFieldNames = eval.fields().stream().map(a -> a.name()).collect(Collectors.toSet());
        assertThat(evalFieldNames, equalTo(Set.of("x", "xyz", "y")));

        for (Alias a : eval.fields()) {
            assertThat(as(a.child(), Literal.class).value(), equalTo(null));
        }

        eval = as(eval.child(), Eval.class);
        assertThat(as(eval.fields().get(0), Alias.class), equalToIgnoringIds(alias("_fork", string("fork1"))));
        limit = as(eval.child(), Limit.class);
        assertThat(as(limit.limit(), Literal.class).value(), equalTo(7));
        var orderBy = as(limit.child(), OrderBy.class);
        Filter filter = as(orderBy.child(), Filter.class);
        assertThat(as(filter.condition(), GreaterThan.class).right(), equalTo(literal(3)));

        project = as(filter.child(), Project.class);
        filter = as(project.child(), Filter.class);
        assertThat(as(filter.condition(), Equals.class).right(), equalTo(string("Chris")));
        var esRelation = as(filter.child(), EsRelation.class);
        assertThat(esRelation.indexPattern(), equalTo("test"));

        // fork branch 2
        project = as(subPlans.get(1), Project.class);
        projectColumns = project.expressions().stream().map(exp -> as(exp, Attribute.class).name()).toList();
        assertThat(projectColumns, equalTo(expectedOutput));
        eval = as(project.child(), Eval.class);
        assertEquals(eval.fields().size(), 2);
        evalFieldNames = eval.fields().stream().map(a -> a.name()).collect(Collectors.toSet());
        assertThat(evalFieldNames, equalTo(Set.of("x", "y")));

        for (Alias a : eval.fields()) {
            assertThat(as(a.child(), Literal.class).value(), equalTo(null));
        }

        eval = as(eval.child(), Eval.class);
        assertThat(as(eval.fields().get(0), Alias.class), equalToIgnoringIds(alias("_fork", string("fork2"))));
        eval = as(eval.child(), Eval.class);
        Alias alias = as(eval.fields().get(0), Alias.class);
        assertThat(alias.name(), equalTo("xyz"));
        assertThat(as(alias.child(), Literal.class), equalTo(string("def")));
        filter = as(eval.child(), Filter.class);
        assertThat(as(filter.condition(), GreaterThan.class).right(), equalTo(literal(2)));

        project = as(filter.child(), Project.class);
        filter = as(project.child(), Filter.class);
        assertThat(as(filter.condition(), Equals.class).right(), equalTo(string("Chris")));
        esRelation = as(filter.child(), EsRelation.class);
        assertThat(esRelation.indexPattern(), equalTo("test"));

        // fork branch 3
        project = as(subPlans.get(2), Project.class);
        projectColumns = project.expressions().stream().map(exp -> as(exp, Attribute.class).name()).toList();
        assertThat(projectColumns, equalTo(expectedOutput));
        eval = as(project.child(), Eval.class);
        assertEquals(eval.fields().size(), 2);
        evalFieldNames = eval.fields().stream().map(a -> a.name()).collect(Collectors.toSet());
        assertThat(evalFieldNames, equalTo(Set.of("emp_no", "first_name")));

        for (Alias a : eval.fields()) {
            assertThat(as(a.child(), Literal.class).value(), equalTo(null));
        }

        eval = as(eval.child(), Eval.class);
        assertThat(as(eval.fields().get(0), Alias.class), equalToIgnoringIds(alias("_fork", string("fork3"))));

        eval = as(eval.child(), Eval.class);
        alias = as(eval.fields().get(0), Alias.class);
        assertThat(alias.name(), equalTo("xyz"));
        assertThat(as(alias.child(), Literal.class), equalTo(string("abc")));

        Aggregate aggregate = as(eval.child(), Aggregate.class);
        assertEquals(aggregate.aggregates().size(), 2);
        alias = as(aggregate.aggregates().get(0), Alias.class);
        assertThat(alias.name(), equalTo("x"));

        alias = as(aggregate.aggregates().get(1), Alias.class);
        assertThat(alias.name(), equalTo("y"));
        FilteredExpression filteredExp = as(alias.child(), FilteredExpression.class);

        GreaterThan greaterThan = as(filteredExp.filter(), GreaterThan.class);
        assertThat(as(greaterThan.right(), Literal.class).value(), equalTo(1000));

        Dissect dissect = as(aggregate.child(), Dissect.class);
        assertThat(dissect.parser().pattern(), equalTo("%{d} %{e} %{f}"));
        assertThat(as(dissect.input(), FieldAttribute.class).name(), equalTo("first_name"));

        project = as(dissect.child(), Project.class);
        filter = as(project.child(), Filter.class);
        assertThat(as(filter.condition(), Equals.class).right(), equalTo(string("Chris")));
        esRelation = as(filter.child(), EsRelation.class);
        assertThat(esRelation.indexPattern(), equalTo("test"));
    }

    /**
     * A FORK over a wide index aligns every branch to all of its columns. The alignment used to be quadratic in the number of
     * columns (#163560); this checks the wide case still aligns the branches correctly.
     */
    public void testForkAlignmentOverWideIndex() {
        int width = 10_000;
        Map<String, EsField> mapping = new LinkedHashMap<>();
        for (int i = 0; i < width; i++) {
            String name = String.format(Locale.ROOT, "f%05d", i);
            mapping.put(name, new EsField(name, KEYWORD, Map.of(), true, EsField.TimeSeriesFieldType.NONE));
        }
        TestAnalyzer analyzer = analyzer().addIndex(EsIndexGenerator.esIndex("wide", mapping));

        LogicalPlan plan = analyzer.query("""
            FROM wide
            | FORK ( EVAL a = 1 )
                   ( EVAL b = 2 )
            """);
        plan = aligned(plan);

        Fork fork = as(as(plan, Limit.class).child(), Fork.class);
        List<String> expected = new ArrayList<>(mapping.keySet());
        expected.addAll(List.of("a", "_fork", "b"));
        assertThat(Expressions.names(fork.output()), equalTo(expected));
        for (LogicalPlan branch : fork.children()) {
            assertThat(Expressions.names(as(branch, Project.class).projections()), equalTo(expected));
        }
    }

    public void testForkError() {
        basic().error("""
            from test
            | FORK ( WHERE emp_no > 1 )
                   ( WHERE foo > 1 )
            """, containsString("Unknown column [foo]"));
        basic().error("""
            from test
            | FORK ( WHERE bar == 1 )
                   ( WHERE emp_no > 1 )
            """, containsString("Unknown column [bar]"));
        basic().error("""
            from test
            | FORK ( WHERE emp_no > 1 )
                   ( WHERE emp_no > 2 )
                   ( WHERE emp_no > 3 )
                   ( WHERE emp_no > 4 )
                   ( WHERE emp_no > 5 )
                   ( WHERE emp_no > 6 | SORT baz )
            """, containsString("Unknown column [baz]"));
        basic().error("""
            from test
            | FORK ( WHERE emp_no > 1 )
                   ( WHERE emp_no > 2 )
                   ( WHERE emp_no > 3 | LIMIT me)
                   ( WHERE emp_no > 4 )
                   ( WHERE emp_no > 5 )
                   ( WHERE emp_no > 6 | SORT emp_no | LIMIT 5 )
            """, ParsingException.class, containsString("mismatched input 'me' expecting {"));
        basic().error("""
            FROM test
            | FORK ( WHERE emp_no > 1 )
                   ( WHERE emp_no > 2 | SORT emp_no | LIMIT 10 | EVAL x = abc + 2 )
            """, containsString("Unknown column [abc]"));
        basic().error("""
            FROM test
            | FORK ( STATS a = CONCAT(first_name, last_name) BY emp_no )
                   ( WHERE emp_no > 2 | SORT emp_no | LIMIT 10 )
            """, containsString("column [first_name] must appear in the STATS BY clause or be used in an aggregate function"));
        basic().error("""
            FROM test
            | FORK ( DISSECT emp_no "%{abc} %{def}" )
                   ( WHERE emp_no > 2 | SORT emp_no | LIMIT 10 )
            """, containsString("Dissect only supports KEYWORD or TEXT values, found expression [emp_no] type [INTEGER]"));
        basic().error("""
            FROM test
            | FORK ( EVAL c = COUNT(first_name) )
                   ( WHERE emp_no > 2 | SORT emp_no | LIMIT 10 )
            """, containsString("aggregate function [COUNT(first_name)] not allowed outside STATS command"));
        basic().error("""
            FROM test
            | FORK (EVAL a = 1) (EVAL a = 2)
            | FORK (EVAL b = 3) (EVAL b = 4)
            """, containsString("Only a single FORK command is supported, but found multiple"));
        basic().error("""
            FROM test
            | FORK (FORK (WHERE true) (WHERE true))
                   (WHERE true)
            """, containsString("Only a single FORK command is supported, but found multiple"));

        basic().error("""
            FROM test
            | FORK (EVAL conflict_field = "string_value")
                   (EVAL conflict_field = 123)
            | EVAL y = conflict_field
            """, containsString("Column [conflict_field] has conflicting data types in FORK branches: [INTEGER] and [KEYWORD]"));

        basic().error("""
            FROM test
            | FORK (EVAL shared_field = "abc")
                   (EVAL shared_field = 100.5)
            | WHERE shared_field > 50
            """, containsString("first argument of [shared_field > 50] is [keyword]"));
    }

    public void testForkWithAmbiguousFieldType() {
        IndexResolution resolution = IndexResolver.mergedMappings(
            "k8s-downsampled,k8s",
            false,
            fieldsInfoOnCurrentVersion(
                new FieldCapabilitiesResponse(
                    List.of(
                        fieldCapabilitiesIndexResponse(
                            "k8s-downsampled",
                            Map.of(
                                "network.eth0.tx",
                                new IndexFieldCapabilitiesBuilder("network.eth0.tx", "aggregate_metric_double").build()
                            )
                        ),
                        fieldCapabilitiesIndexResponse(
                            "k8s",
                            Map.of("network.eth0.tx", new IndexFieldCapabilitiesBuilder("network.eth0.tx", "integer").build())
                        )
                    ),
                    List.of()
                )
            ),
            false,
            IndexResolver.DO_NOT_GROUP
        );

        analyzer().addIndex(resolution)
            .error(
                """
                    from k8s-downsampled, k8s
                    | fork (where true) (where true)
                    | eval x = network.eth0.tx + 1
                    """,
                VerificationException.class,
                containsString(
                    "Cannot use field [network.eth0.tx] due to ambiguities being mapped as [2] incompatible types: "
                        + "[aggregate_metric_double] in [k8s-downsampled], [integer] in [k8s]"
                )
            );

        analyzer().addIndex(resolution)
            .error(
                """
                    from k8s-downsampled, k8s
                    | fork (where true) (where false)
                    | stats c = COUNT() BY network.eth0.tx
                    """,
                VerificationException.class,
                containsString(
                    "Cannot use field [network.eth0.tx] due to ambiguities being mapped as [2] incompatible types: "
                        + "[aggregate_metric_double] in [k8s-downsampled], [integer] in [k8s]"
                )
            );

        analyzer().addIndex(resolution)
            .error(
                """
                    from k8s-downsampled, k8s
                    | fork (KEEP network.eth0.tx) (DROP network.eth0.tx)
                    | eval x = network.eth0.tx + 1
                    """,
                VerificationException.class,
                containsString(
                    "Cannot use field [network.eth0.tx] due to ambiguities being mapped as [2] incompatible types: "
                        + "[aggregate_metric_double] in [k8s-downsampled], [integer] in [k8s]"
                )
            );

        analyzer().addIndex(resolution)
            .error(
                """
                    from k8s-downsampled, k8s
                    | fork (EVAL x = network.eth0.tx + 1)
                           (WHERE true)
                    """,
                VerificationException.class,
                containsString(
                    "Cannot use field [network.eth0.tx] due to ambiguities being mapped as [2] incompatible types: "
                        + "[aggregate_metric_double] in [k8s-downsampled], [integer] in [k8s]"
                )
            );
    }

    /**
     * The {@code leading_zeros} option of {@code TO_IP} selects the conversion used for each type of a union-typed field, both when
     * the field is the input and when it's converted first, as in {@code value::keyword}.
     */
    public void testToIpOptionsOnUnionType() {
        FieldCapabilitiesResponse caps = new FieldCapabilitiesResponse(
            List.of(
                fieldCapabilitiesIndexResponse("foo", fieldResponseMap("value", "ip")),
                fieldCapabilitiesIndexResponse("bar", fieldResponseMap("value", "keyword"))
            ),
            List.of()
        );
        Map<String, Class<? extends Expression>> conversionByOption = Map.of(
            "octal",
            ToIpLeadingZerosOctal.class,
            "decimal",
            ToIpLeadingZerosDecimal.class,
            "reject",
            ToIpLeadingZerosRejected.class
        );
        for (Map.Entry<String, Class<? extends Expression>> entry : conversionByOption.entrySet()) {
            String options = "{\"leading_zeros\": \"" + entry.getKey() + "\"}";

            LogicalPlan direct = analyzer().addIndex(mergedResolution("foo,bar", caps))
                .query("FROM foo, bar | EVAL x = TO_IP(value, " + options + ")");
            List<UnionTypeEsField> unionFields = new ArrayList<>();
            direct.forEachDown(EsRelation.class, relation -> {
                for (Attribute attribute : relation.output()) {
                    if (attribute instanceof FieldAttribute field && field.field() instanceof UnionTypeEsField union) {
                        unionFields.add(union);
                    }
                }
            });
            assertThat(unionFields, hasSize(1));
            assertThat(unionFields.get(0).getConversionExpressions(), not(hasSize(0)));
            assertThat(unionFields.get(0).getConversionExpressions(), everyItem(instanceOf(entry.getValue())));

            LogicalPlan nested = analyzer().addIndex(mergedResolution("foo,bar", caps))
                .query("FROM foo, bar | EVAL x = TO_IP(value::keyword, " + options + ")");
            List<ToIp> conversions = new ArrayList<>();
            nested.forEachExpressionDown(ToIp.class, conversions::add);
            assertThat(conversions, hasSize(1));
            assertThat(conversions.get(0).children(), hasSize(2));
            assertThat(conversions.get(0).children().get(1), instanceOf(MapExpression.class));
            assertThat(
                ToIp.LeadingZeros.from((MapExpression) conversions.get(0).children().get(1)),
                equalTo(ToIp.LeadingZeros.from(entry.getKey()))
            );
        }
    }

    /**
     * TO_TEXT only accepts {@code keyword}/{@code text} inputs (see {@code ToText#EVALUATORS}). When
     * a union-typed field has a leg outside that set (here {@code ip} vs {@code keyword}), a lenient
     * conversion is {@code null} for that leg and warns about it. Below {@link ConvertFunction#LENIENT_CAST}, the field falls
     * through to the generic ambiguous-type-conflict error rather than being implicitly converted.
     * See union_types.csv-spec#multiIndexIpToTextWithExplicitCast for the workaround (an explicit inner cast to a type TO_TEXT does
     * accept) that keeps the values of the leg.
     */
    public void testToTextOnNonStringUnionType() {
        FieldCapabilitiesResponse caps = new FieldCapabilitiesResponse(
            List.of(
                fieldCapabilitiesIndexResponse("foo", fieldResponseMap("value", "ip")),
                fieldCapabilitiesIndexResponse("bar", fieldResponseMap("value", "keyword"))
            ),
            List.of()
        );
        IndexResolution resolution = mergedResolution("foo,bar", caps);
        if (minimumVersion.supports(ConvertFunction.LENIENT_CAST) == false) {
            analyzer().addIndex(resolution)
                .error(
                    "FROM foo, bar | EVAL x = TO_TEXT(value)",
                    equalTo(
                        "Found 1 problem\n"
                            + "line 1:34: Cannot use field [value] due to ambiguities being mapped as [2] incompatible types: "
                            + "[ip] in [foo], [keyword] in [bar]"
                    )
                );
            return;
        }
        LogicalPlan plan = analyzer().addIndex(resolution).query("FROM foo, bar | EVAL x = TO_TEXT(value) | KEEP x | LIMIT 1");
        assertTrue(plan.resolved());
        assertWarnings("Field [value] of type [ip] in [foo] cannot be converted to [TEXT] and will be null in those indices.");
    }

    private static FieldCapabilitiesResponse unionOfValueTypes(String fooType, String barType) {
        return new FieldCapabilitiesResponse(
            List.of(
                fieldCapabilitiesIndexResponse("foo", fieldResponseMap(Map.of("value", fooType, "base", "integer"))),
                fieldCapabilitiesIndexResponse("bar", fieldResponseMap(Map.of("value", barType, "base", "integer")))
            ),
            List.of()
        );
    }

    /**
     * {@code TO_LONG(x, base)} and {@code TO_INTEGER(x, base)} on a field that is keyword and text across indices convert it per
     * type like any other conversion, keeping the constant base in every per-type conversion.
     */
    public void testConversionWithBaseOnUnionOfStringTypes() {
        FieldCapabilitiesResponse caps = unionOfValueTypes("keyword", "text");
        Map<String, Class<? extends Expression>> conversionClasses = Map.of("TO_LONG", ToLongBase.class, "TO_INTEGER", ToIntegerBase.class);
        for (Map.Entry<String, Class<? extends Expression>> function : conversionClasses.entrySet()) {
            for (String base : List.of("16", "8 + 8", "TO_INTEGER(\"16\")")) {
                LogicalPlan plan = analyzer().addIndex(mergedResolution("foo,bar", caps))
                    .query("FROM foo, bar | EVAL x = " + function.getKey() + "(value, " + base + ")");

                List<UnionTypeEsField> unionFields = new ArrayList<>();
                plan.forEachDown(EsRelation.class, relation -> {
                    for (Attribute attribute : relation.output()) {
                        if (attribute instanceof FieldAttribute fa && fa.field() instanceof UnionTypeEsField union) {
                            unionFields.add(union);
                        }
                    }
                });
                assertThat(unionFields, hasSize(1));
                Collection<Expression> conversions = unionFields.get(0).getConversionExpressions();
                assertThat(conversions, hasSize(2));
                for (Expression conversion : conversions) {
                    assertThat(conversion, instanceOf(function.getValue()));
                    assertThat(conversion.children(), hasSize(2));
                    // The only attribute is the loaded field, the base is a constant that can be evaluated while loading.
                    assertThat(conversion.references(), hasSize(1));
                    assertTrue(conversion.children().get(1).foldable());
                    // The conversion is serialized with the field, so there can't be surrogates left in the base
                    conversion.children()
                        .get(1)
                        .forEachDown(Expression.class, e -> assertThat(e, not(instanceOf(OnlySurrogateExpression.class))));
                }
            }
        }
    }

    /**
     * A base is only for strings, so a field that is not only keyword and text across indices is a type conflict, like for any
     * other conversion that doesn't support all of the types. Converting it to a string first works.
     */
    public void testConversionWithBaseOnUnionWithNonStringTypeFails() {
        FieldCapabilitiesResponse caps = unionOfValueTypes("keyword", "long");
        for (String function : List.of("TO_LONG", "TO_INTEGER")) {
            analyzer().addIndex(mergedResolution("foo,bar", caps))
                .error(
                    "FROM foo, bar | EVAL x = " + function + "(value, 16)",
                    containsString("Cannot use field [value] due to ambiguities being mapped as [2] incompatible types")
                );
            // Without a base the same union is fine, as longs can be converted.
            analyzer().addIndex(mergedResolution("foo,bar", caps)).query("FROM foo, bar | EVAL x = " + function + "(value)");

            LogicalPlan plan = analyzer().addIndex(mergedResolution("foo,bar", caps))
                .query("FROM foo, bar | EVAL x = " + function + "(value::keyword, 16)");
            List<Expression> conversions = new ArrayList<>();
            plan.forEachExpressionDown(ToLongSurrogate.class, conversions::add);
            plan.forEachExpressionDown(ToIntegerSurrogate.class, conversions::add);
            assertThat(conversions, hasSize(1));
            assertThat(conversions.get(0).children(), hasSize(2));
            assertThat(conversions.get(0).children().get(1).sourceText(), equalTo("16"));
        }
    }

    /**
     * {@code TO_LONG(x)} and {@code TO_INTEGER(x)} on a union with a small numeric type, like {@code short}, resolve every type: the
     * {@code short} is widened when converting. The conversions are serialized with the field, so none can be left as a surrogate.
     */
    public void testConversionOnUnionWithSmallNumericType() {
        FieldCapabilitiesResponse caps = unionOfValueTypes("short", "long");
        Map<String, Class<? extends Expression>> conversionClasses = Map.of("TO_LONG", ToLong.class, "TO_INTEGER", ToInteger.class);
        for (Map.Entry<String, Class<? extends Expression>> function : conversionClasses.entrySet()) {
            LogicalPlan plan = analyzer().addIndex(mergedResolution("foo,bar", caps))
                .query("FROM foo, bar | EVAL x = " + function.getKey() + "(value)");

            List<UnionTypeEsField> unionFields = new ArrayList<>();
            plan.forEachDown(EsRelation.class, relation -> {
                for (Attribute attribute : relation.output()) {
                    if (attribute instanceof FieldAttribute fa && fa.field() instanceof UnionTypeEsField union) {
                        unionFields.add(union);
                    }
                }
            });
            assertThat(unionFields, hasSize(1));
            Collection<Expression> conversions = unionFields.get(0).getConversionExpressions();
            assertThat(conversions, hasSize(2));
            assertThat(conversions, everyItem(instanceOf(function.getValue())));
            assertThat(conversions, everyItem(not(instanceOf(OnlySurrogateExpression.class))));
        }
    }

    /**
     * The conversions of a union run while loading the field, where other fields aren't available, so the base has to be a constant.
     */
    public void testConversionWithNonConstantBaseOnUnionFails() {
        FieldCapabilitiesResponse caps = unionOfValueTypes("keyword", "text");
        for (String function : List.of("TO_LONG", "TO_INTEGER")) {
            for (String base : List.of("base", "base + 1", "COUNT(*)")) {
                String query = "FROM foo, bar | EVAL x = " + function + "(value, " + base + ")";
                analyzer().addIndex(mergedResolution("foo,bar", caps))
                    .error(
                        query,
                        containsString(
                            "["
                                + function
                                + "(value, "
                                + base
                                + ")] can't convert a field with multiple types if its other arguments are not constants"
                        )
                    );
            }
        }
    }

    /**
     * An invalid base is reported as for a field of a single type, instead of failing while building the per-type conversions.
     */
    public void testConversionWithInvalidBaseOnUnionFails() {
        FieldCapabilitiesResponse caps = unionOfValueTypes("keyword", "text");
        for (String function : List.of("TO_LONG", "TO_INTEGER")) {
            analyzer().addIndex(mergedResolution("foo,bar", caps))
                .error(
                    "FROM foo, bar | EVAL x = " + function + "(value, 1.5)",
                    containsString("second argument of [" + function + "(value, 1.5)] must be [integer], found value [1.5] type [double]")
                );
        }
    }

    public void testValidFuse() {
        LogicalPlan plan = basic().query("""
             from test metadata _id, _index, _score
             | fork ( where first_name:"foo" | LIMIT 100)
                    ( where first_name:"bar" | LIMIT 100)
             | fuse
            """);

        Limit limit = as(plan, Limit.class);

        Aggregate aggregate = as(limit.child(), Aggregate.class);
        assertThat(aggregate.groupings().size(), equalTo(2));

        FuseScoreEval scoreEval = as(aggregate.child(), FuseScoreEval.class);
        assertThat(scoreEval.score(), instanceOf(MetadataAttribute.class));
        assertThat(scoreEval.score().name(), equalTo("_score"));
        assertThat(scoreEval.discriminator(), instanceOf(ReferenceAttribute.class));
        assertThat(scoreEval.discriminator().name(), equalTo("_fork"));

        assertThat(scoreEval.child(), instanceOf(Fork.class));
    }

    public void testFuseError() {
        basic().error(
            """
                from test
                | fuse
                """,
            allOf(
                containsString("FUSE requires a score column, default [_score] column not found."),
                containsString("FUSE requires a column to group by, default [_fork] column not found."),
                containsString("FUSE requires a key column, default [_index] column not found"),
                containsString("FUSE requires a key column, default [_id] column not found")
            )
        );
        basic().error("""
            from test metadata _id, _index
            | FORK ( WHERE emp_no == 1 )
                   ( WHERE emp_no > 1 )
            | FUSE
            """, containsString("FUSE requires a score column, default [_score] column not found."));
        basic().error("""
            from test metadata _score, _id
            | FORK ( WHERE emp_no == 1 )
                   ( WHERE emp_no > 1 )
            | FUSE
            """, containsString("FUSE requires a key column, default [_index] column not found"));
        basic().error("""
            from test metadata _score, _index
            | FORK ( WHERE emp_no == 1 )
                   ( WHERE emp_no > 1 )
            | FUSE
            """, containsString("FUSE requires a key column, default [_id] column not found"));
    }

    private void assertProjection(LogicalPlan plan, String... names) {
        var limit = as(plan, Limit.class);
        assertThat(Expressions.names(limit.output()), contains(names));
    }

    private void assertProjectionTypes(LogicalPlan plan, DataType... types) {
        var limit = as(plan, Limit.class);
        assertThat(limit.output().stream().map(NamedExpression::dataType).toList(), contains(types));
    }

    @Override
    protected List<String> filteredWarnings() {
        return withInlinestatsWarning(withDefaultLimitWarning(super.filteredWarnings()));
    }

    // TODO: drop after next minor release
    public static List<String> withInlinestatsWarning(List<String> warnings) {
        List<String> allWarnings = warnings != null ? new ArrayList<>(warnings) : new ArrayList<>();
        allWarnings.add("INLINESTATS is deprecated, use INLINE STATS instead");
        return allWarnings;
    }

    private LogicalPlan analyzeWithEmptyFieldCapsResponse(String query) throws IOException {
        List<FieldCapabilitiesIndexResponse> idxResponses = List.of(
            new FieldCapabilitiesIndexResponse("idx", "idx", Map.of(), true, IndexMode.STANDARD, 0, 0, 0, 0, null)
        );
        IndexResolution resolution = mergedResolution("test*", new FieldCapabilitiesResponse(idxResponses, List.of()));
        return analyzer().addIndex(resolution).query(query);
    }

    private void assertEmptyEsRelation(LogicalPlan plan) {
        assertThat(plan, instanceOf(EsRelation.class));
        EsRelation esRelation = (EsRelation) plan;
        assertThat(esRelation.output(), equalTo(NO_FIELDS));
    }

    public void testTextEmbeddingResolveInferenceId() {
        LogicalPlan plan = books().query(String.format(Locale.ROOT, """
            FROM books METADATA _score | EVAL embedding = TEXT_EMBEDDING("italian food recipe", "%s")""", TEXT_EMBEDDING_INFERENCE_ID));

        Eval eval = as(as(plan, Limit.class).child(), Eval.class);
        assertThat(eval.fields(), hasSize(1));
        Alias alias = as(eval.fields().get(0), Alias.class);
        assertThat(alias.name(), equalTo("embedding"));
        TextEmbedding function = as(alias.child(), TextEmbedding.class);

        assertThat(function.inputText(), equalTo(string("italian food recipe")));
        assertThat(function.inferenceId(), equalTo(string(TEXT_EMBEDDING_INFERENCE_ID)));
    }

    public void testTextEmbeddingFunctionResolveType() {
        LogicalPlan plan = books().query(String.format(Locale.ROOT, """
            FROM books METADATA _score| EVAL embedding = TEXT_EMBEDDING("italian food recipe", "%s")""", TEXT_EMBEDDING_INFERENCE_ID));

        Eval eval = as(as(plan, Limit.class).child(), Eval.class);
        assertThat(eval.fields(), hasSize(1));
        Alias alias = as(eval.fields().get(0), Alias.class);
        assertThat(alias.name(), equalTo("embedding"));

        TextEmbedding function = as(alias.child(), TextEmbedding.class);

        assertThat(function.foldable(), equalTo(true));
        assertThat(function.dataType(), equalTo(DENSE_VECTOR));
    }

    public void testTextEmbeddingFunctionMissingInferenceIdError() {
        books().error(
            String.format(Locale.ROOT, """
                FROM books METADATA _score| EVAL embedding = TEXT_EMBEDDING("italian food recipe", "%s")""", "unknow-inference-id"),
            containsString("unresolved inference [unknow-inference-id]")
        );
    }

    public void testTextEmbeddingFunctionInvalidInferenceIdError() {
        String inferenceId = randomInferenceIdOtherThan(TEXT_EMBEDDING_INFERENCE_ID);
        books().error(
            String.format(Locale.ROOT, """
                FROM books METADATA _score| EVAL embedding = TEXT_EMBEDDING("italian food recipe", "%s")""", inferenceId),
            containsString(String.format(Locale.ROOT, "cannot use inference endpoint [%s] with task type", inferenceId))
        );
    }

    public void testTextEmbeddingFunctionWithoutModel() {
        books().error(
            """
                FROM books METADATA _score| EVAL embedding = TEXT_EMBEDDING("italian food recipe")""",
            ParsingException.class,
            containsString("error building [text_embedding]: expects two or three arguments")
        );
    }

    public void testTextEmbeddingFunctionInvalidOptions() {
        books().error(
            String.format(
                Locale.ROOT,
                """
                    FROM books METADATA _score| EVAL embedding = TEXT_EMBEDDING("italian food recipe", "%s", {"invalid": "value"})""",
                TEXT_EMBEDDING_INFERENCE_ID
            ),
            containsString("Invalid option [invalid]")
        );

        books().error(
            String.format(
                Locale.ROOT,
                """
                    FROM books METADATA _score| EVAL embedding = TEXT_EMBEDDING("italian food recipe", "%s", {"timeout": "a long one"})""",
                TEXT_EMBEDDING_INFERENCE_ID
            ),
            containsString("failed to parse setting [timeout]")
        );
    }

    public void testKnnFunctionWithTextEmbedding() {
        LogicalPlan plan = denseVector().addAnalysisTestsInferenceResolution().query(String.format(Locale.ROOT, """
            from test | where KNN(float_vector, TEXT_EMBEDDING("italian food recipe", "%s"))""", TEXT_EMBEDDING_INFERENCE_ID));

        Limit limit = as(plan, Limit.class);
        Filter filter = as(limit.child(), Filter.class);
        Knn knn = as(filter.condition(), Knn.class);
        assertThat(knn.field(), instanceOf(FieldAttribute.class));
        assertThat(((FieldAttribute) knn.field()).name(), equalTo("float_vector"));

        TextEmbedding textEmbedding = as(knn.query(), TextEmbedding.class);
        assertThat(textEmbedding.inputText(), equalTo(string("italian food recipe")));
        assertThat(textEmbedding.inferenceId(), equalTo(string(TEXT_EMBEDDING_INFERENCE_ID)));
    }

    public void testKnnInfersSimilarityFromDenseVectorAndTextEmbedding() {
        assumeKnnRuntimeEnabled();
        assumeDenseVectorCommandEnabled();
        TestAnalyzer analyzer = analyzer().minimumTransportVersion(minimumVersionAtLeast(Knn.ESQL_KNN_RUNTIME_FIELD))
            .addIndex("books", "mapping-books.json")
            .addInferenceResolution("field-endpoint", TaskType.TEXT_EMBEDDING, SimilarityMeasure.L2_NORM)
            .addInferenceResolution("query-endpoint", TaskType.TEXT_EMBEDDING, SimilarityMeasure.L2_NORM);

        LogicalPlan plan = analyzer.query("""
            FROM books
            | DENSE_VECTOR vector = title WITH { "inference_id": "field-endpoint" }
            | WHERE KNN(vector, TEXT_EMBEDDING("italian food recipe", "query-endpoint"))
            | LIMIT 10
            """);

        Knn knn = findKnn(plan);
        MapExpression options = as(knn.options(), MapExpression.class);
        assertThat(options.get(Knn.SIMILARITY_FUNCTION_OPTION), equalTo(string("l2_norm")));
    }

    public void testKnnInfersSimilarityFromDenseVectorForRuntimeExpression() {
        assumeKnnRuntimeEnabled();
        assumeDenseVectorCommandEnabled();
        TestAnalyzer analyzer = analyzer().minimumTransportVersion(minimumVersionAtLeast(Knn.ESQL_KNN_RUNTIME_FIELD))
            .addIndex("books", "mapping-books.json")
            .addInferenceResolution("field-endpoint", TaskType.TEXT_EMBEDDING, SimilarityMeasure.L2_NORM);

        LogicalPlan plan = analyzer.query("""
            FROM books
            | DENSE_VECTOR vector = title WITH { "inference_id": "field-endpoint" }
            | WHERE KNN(vector, [1.0, 0.0, 0.0])
            | LIMIT 10
            """);

        Knn knn = findKnn(plan);
        MapExpression options = as(knn.options(), MapExpression.class);
        assertThat(options.get(Knn.SIMILARITY_FUNCTION_OPTION), equalTo(string("l2_norm")));
    }

    public void testKnnInfersSimilarityFromTextEmbeddingForRuntimeExpression() {
        assumeKnnRuntimeEnabled();
        TestAnalyzer analyzer = denseVector().minimumTransportVersion(minimumVersionAtLeast(Knn.ESQL_KNN_RUNTIME_FIELD))
            .addInferenceResolution("query-endpoint", TaskType.TEXT_EMBEDDING, SimilarityMeasure.DOT_PRODUCT);

        LogicalPlan plan = analyzer.query("""
            ROW runtime_vector = TO_DENSE_VECTOR([1.0, 0.0, 0.0])
            | WHERE KNN(runtime_vector, TEXT_EMBEDDING("italian food recipe", "query-endpoint"))
            | LIMIT 10
            """);

        Knn knn = findKnn(plan);
        MapExpression options = as(knn.options(), MapExpression.class);
        assertThat(options.get(Knn.SIMILARITY_FUNCTION_OPTION), equalTo(string("dot_product")));
    }

    public void testKnnInfersSimilarityFromEmbeddingForRuntimeExpression() {
        assumeKnnRuntimeEnabled();
        TestAnalyzer analyzer = denseVector().minimumTransportVersion(minimumVersionAtLeast(Knn.ESQL_KNN_RUNTIME_FIELD))
            .addInferenceResolution("query-endpoint", TaskType.EMBEDDING, SimilarityMeasure.L2_NORM);

        LogicalPlan plan = analyzer.query("""
            ROW runtime_vector = TO_DENSE_VECTOR([1.0, 0.0, 0.0])
            | WHERE KNN(runtime_vector, EMBEDDING("italian food recipe", "query-endpoint"))
            | LIMIT 10
            """);

        Knn knn = findKnn(plan);
        MapExpression options = as(knn.options(), MapExpression.class);
        assertThat(options.get(Knn.SIMILARITY_FUNCTION_OPTION), equalTo(string("l2_norm")));
    }

    public void testKnnHonorsSimilarityOverride() {
        assumeKnnRuntimeEnabled();
        assumeDenseVectorCommandEnabled();
        TestAnalyzer analyzer = analyzer().minimumTransportVersion(minimumVersionAtLeast(Knn.ESQL_KNN_RUNTIME_FIELD))
            .addIndex("books", "mapping-books.json")
            .addInferenceResolution("field-endpoint", TaskType.TEXT_EMBEDDING, SimilarityMeasure.DOT_PRODUCT)
            .addInferenceResolution("query-endpoint", TaskType.TEXT_EMBEDDING, SimilarityMeasure.DOT_PRODUCT);

        LogicalPlan plan = analyzer.query("""
            FROM books
            | DENSE_VECTOR vector = title WITH { "inference_id": "field-endpoint" }
            | WHERE KNN(vector, TEXT_EMBEDDING("italian food recipe", "query-endpoint"), { "similarity_function": "l2_norm" })
            | LIMIT 10
            """);
        Knn knn = findKnn(plan);
        MapExpression options = as(knn.options(), MapExpression.class);
        assertThat(options.get(Knn.SIMILARITY_FUNCTION_OPTION), equalTo(string("l2_norm")));
    }

    public void testKnnRejectsConflictingInferredSimilarities() {
        assumeKnnRuntimeEnabled();
        assumeDenseVectorCommandEnabled();
        TestAnalyzer analyzer = analyzer().minimumTransportVersion(minimumVersionAtLeast(Knn.ESQL_KNN_RUNTIME_FIELD))
            .addIndex("books", "mapping-books.json")
            .addInferenceResolution("field-endpoint", TaskType.TEXT_EMBEDDING, SimilarityMeasure.L2_NORM)
            .addInferenceResolution("query-endpoint", TaskType.TEXT_EMBEDDING, SimilarityMeasure.COSINE);

        analyzer.error(
            """
                FROM books
                | DENSE_VECTOR vector = title WITH { "inference_id": "field-endpoint" }
                | WHERE KNN(vector, TEXT_EMBEDDING("italian food recipe", "query-endpoint"))
                | LIMIT 10
                """,
            containsString(
                "KNN field inference endpoint [field-endpoint] uses similarity [l2_norm] "
                    + "but query inference endpoint [query-endpoint] uses similarity [cosine]"
            )
        );
    }

    public void testInferKnnSimilarityDoesNotRunOnIndexField() {
        assumeKnnRuntimeEnabled();
        TestAnalyzer analyzer = analyzer().minimumTransportVersion(minimumVersionAtLeast(Knn.ESQL_KNN_RUNTIME_FIELD))
            .addIndex("index", "mapping-dense_vector.json")
            .addInferenceResolution("query-endpoint", TaskType.TEXT_EMBEDDING, SimilarityMeasure.L2_NORM);

        LogicalPlan plan = analyzer.query("""
            FROM index
            | WHERE KNN(float_vector, TEXT_EMBEDDING("italian food recipe", "query-endpoint"))
            | LIMIT 10
            """);
        Knn knn = findKnn(plan);
        assertThat(knn.options(), nullValue());
    }

    /**
     * KNN is performed on {@code manipulated_vector}, a field derived from {@code DENSE_VECTOR vector}.
     * Although the similarity function could be inferred from {@code vector}'s inference endpoint metadata, we don't fold
     * this into {@code manipulated_vector}'s similarity measure.
     * The resolved similarity is therefore query embedding endpoint's similarity (L2_NORM).
     */
    public void testKnnInfersSimilarityWithDerivedField() {
        assumeKnnRuntimeEnabled();
        assumeDenseVectorCommandEnabled();
        TestAnalyzer analyzer = analyzer().minimumTransportVersion(minimumVersionAtLeast(Knn.ESQL_KNN_RUNTIME_FIELD))
            .addIndex("books", "mapping-books.json")
            .addInferenceResolution("field-endpoint", TaskType.TEXT_EMBEDDING, SimilarityMeasure.DOT_PRODUCT)
            .addInferenceResolution("query-endpoint", TaskType.TEXT_EMBEDDING, SimilarityMeasure.L2_NORM);

        LogicalPlan plan = analyzer.query("""
            FROM books
            | DENSE_VECTOR vector = title WITH { "inference_id": "field-endpoint" }
            | EVAL manipulated_vector = vector * 2.0
            | WHERE KNN(manipulated_vector, TEXT_EMBEDDING("italian food recipe", "query-endpoint"))
            | LIMIT 10
            """);
        Knn knn = findKnn(plan);
        MapExpression options = as(knn.options(), MapExpression.class);
        assertThat(options.get(Knn.SIMILARITY_FUNCTION_OPTION), equalTo(string("l2_norm")));
    }

    public void testKnnInfersSimilarityThroughAliases() {
        assumeKnnRuntimeEnabled();
        assumeDenseVectorCommandEnabled();
        TestAnalyzer analyzer = analyzer().minimumTransportVersion(minimumVersionAtLeast(Knn.ESQL_KNN_RUNTIME_FIELD))
            .addIndex("books", "mapping-books.json")
            .addInferenceResolution("field-endpoint", TaskType.TEXT_EMBEDDING, SimilarityMeasure.L2_NORM);

        for (String aliases : List.of(
            "RENAME vector AS emb",
            "EVAL emb = vector",
            "EVAL intermediate = vector, emb = intermediate",
            "RENAME vector AS renamed_vector | EVAL copied_vector = renamed_vector | KEEP copied_vector | RENAME copied_vector AS emb",
            "EVAL emb = vector | EVAL vector = TO_DENSE_VECTOR([0.0, 1.0, 0.0])"
        )) {
            LogicalPlan plan = analyzer.query(
                "FROM books | DENSE_VECTOR vector = title WITH { \"inference_id\": \"field-endpoint\" } | "
                    + aliases
                    + " | WHERE KNN(emb, [1.0, 0.0, 0.0]) | LIMIT 10"
            );
            MapExpression options = as(findKnn(plan).options(), MapExpression.class);
            assertThat(options.get(Knn.SIMILARITY_FUNCTION_OPTION), equalTo(string("l2_norm")));
        }
    }

    /**
     * Same test as above, except tests similarity function inference works for query vector through aliases.
     */
    public void testKnnInfersQuerySimilarityThroughAliases() {
        assumeKnnRuntimeEnabled();
        assumeDenseVectorCommandEnabled();
        TestAnalyzer analyzer = analyzer().minimumTransportVersion(minimumVersionAtLeast(Knn.ESQL_KNN_RUNTIME_FIELD))
            .addInferenceResolution("query-endpoint", TaskType.TEXT_EMBEDDING, SimilarityMeasure.L2_NORM);

        for (String aliases : List.of(
            "RENAME vector AS query_vector",
            "EVAL query_vector = vector",
            "EVAL intermediate = vector, query_vector = intermediate",
            "RENAME vector AS renamed_vector | EVAL copied_vector = renamed_vector "
                + "| KEEP copied_vector, dense_vector_field | RENAME copied_vector AS query_vector"
        )) {
            LogicalPlan plan = analyzer.query(
                "ROW dense_vector_field = TO_DENSE_VECTOR([1.0, 0.0, 0.0]) | "
                    + "EVAL vector = TEXT_EMBEDDING(\"italian food recipe\", \"query-endpoint\") | "
                    + aliases
                    + " | WHERE KNN(dense_vector_field, query_vector) | LIMIT 10"
            );
            MapExpression options = as(findKnn(plan).options(), MapExpression.class);
            assertThat(options.get(Knn.SIMILARITY_FUNCTION_OPTION), equalTo(string("l2_norm")));
        }
    }

    public void testKnnAliasSimilarityHonorsOverride() {
        assumeKnnRuntimeEnabled();
        assumeDenseVectorCommandEnabled();
        TestAnalyzer analyzer = analyzer().minimumTransportVersion(minimumVersionAtLeast(Knn.ESQL_KNN_RUNTIME_FIELD))
            .addIndex("books", "mapping-books.json")
            .addInferenceResolution("field-endpoint", TaskType.TEXT_EMBEDDING, SimilarityMeasure.L2_NORM)
            .addInferenceResolution("query-endpoint", TaskType.TEXT_EMBEDDING, SimilarityMeasure.COSINE);

        LogicalPlan plan = analyzer.query("""
            FROM books
            | DENSE_VECTOR vector = title WITH { "inference_id": "field-endpoint" }
            | RENAME vector AS intermediate
            | EVAL emb = intermediate
            | WHERE KNN(emb, [1.0, 0.0, 0.0], { "similarity_function": "dot_product" })
            | LIMIT 10
            """);
        MapExpression options = as(findKnn(plan).options(), MapExpression.class);
        assertThat(options.get(Knn.SIMILARITY_FUNCTION_OPTION), equalTo(string("dot_product")));

        // query_vector is aliased, but similarity is still inferred from the explicit similarity override.
        plan = analyzer.query("""
            ROW emb = TO_DENSE_VECTOR([1.0, 0.0, 0.0])
            | EVAL q_vector = TEXT_EMBEDDING("italian food recipe", "query-endpoint")
            | RENAME q_vector AS intermediate
            | EVAL query_vector = intermediate
            | WHERE KNN(emb, query_vector, { "similarity_function": "dot_product" })
            | LIMIT 10
            """);
        options = as(findKnn(plan).options(), MapExpression.class);
        assertThat(options.get(Knn.SIMILARITY_FUNCTION_OPTION), equalTo(string("dot_product")));
    }

    public void testKnnDoesNotInferSimilarityThroughModifiedVector() {
        assumeKnnRuntimeEnabled();
        assumeDenseVectorCommandEnabled();
        TestAnalyzer analyzer = analyzer().minimumTransportVersion(minimumVersionAtLeast(Knn.ESQL_KNN_RUNTIME_FIELD))
            .addIndex("books", "mapping-books.json")
            .addInferenceResolution("field-endpoint", TaskType.TEXT_EMBEDDING, SimilarityMeasure.L2_NORM);

        LogicalPlan plan = analyzer.query("""
            FROM books
            | DENSE_VECTOR vector = title WITH { "inference_id": "field-endpoint" }
            | EVAL modified = vector * 2.0 | RENAME modified AS emb
            | WHERE KNN(emb, [1.0, 0.0, 0.0]) | LIMIT 10
            """);
        assertThat(findKnn(plan).options(), nullValue());
    }

    public void testKnnAliasSimilarityRejectsConflicts() {
        assumeKnnRuntimeEnabled();
        assumeDenseVectorCommandEnabled();
        TestAnalyzer analyzer = analyzer().minimumTransportVersion(minimumVersionAtLeast(Knn.ESQL_KNN_RUNTIME_FIELD))
            .addIndex("books", "mapping-books.json")
            .addInferenceResolution("field-endpoint", TaskType.TEXT_EMBEDDING, SimilarityMeasure.L2_NORM)
            .addInferenceResolution("query-endpoint", TaskType.TEXT_EMBEDDING, SimilarityMeasure.COSINE);

        analyzer.error(
            """
                FROM books
                | DENSE_VECTOR vector = title WITH { "inference_id": "field-endpoint" }
                | RENAME vector AS intermediate
                | EVAL emb = intermediate
                | WHERE KNN(emb, TEXT_EMBEDDING("italian food recipe", "query-endpoint"))
                | LIMIT 10
                """,
            containsString(
                "KNN field inference endpoint [field-endpoint] uses similarity [l2_norm] "
                    + "but query inference endpoint [query-endpoint] uses similarity [cosine]"
            )
        );

        // still error even though similarity is explicitly specified.
        analyzer.error(
            """
                FROM books
                | DENSE_VECTOR vector = title WITH { "inference_id": "field-endpoint" }
                | RENAME vector AS intermediate
                | EVAL emb = intermediate
                | WHERE KNN(emb, TEXT_EMBEDDING("italian food recipe", "query-endpoint"), { "similarity_function": "dot_product" })
                | LIMIT 10
                """,
            containsString(
                "KNN field inference endpoint [field-endpoint] uses similarity [l2_norm] "
                    + "but query inference endpoint [query-endpoint] uses similarity [cosine]"
            )
        );

        // conflict detect through aliases for both dense_vector field and query.
        analyzer.error(
            """
                FROM books
                | DENSE_VECTOR vector = title WITH { "inference_id": "field-endpoint" }
                | EVAL q_vector = TEXT_EMBEDDING("italian food recipe", "query-endpoint")
                | RENAME vector AS intermediate
                | RENAME q_vector AS q_intermediate
                | EVAL emb = intermediate, query_vector = q_intermediate
                | WHERE KNN(emb, query_vector)
                | LIMIT 10
                """,
            containsString(
                "KNN field inference endpoint [field-endpoint] uses similarity [l2_norm] "
                    + "but query inference endpoint [query-endpoint] uses similarity [cosine]"
            )
        );

        // still error even though similarity is explicitly specified.
        analyzer.error(
            """
                FROM books
                | DENSE_VECTOR vector = title WITH { "inference_id": "field-endpoint" }
                | EVAL q_vector = TEXT_EMBEDDING("italian food recipe", "query-endpoint")
                | RENAME vector AS intermediate
                | RENAME q_vector AS q_intermediate
                | EVAL emb = intermediate, query_vector = q_intermediate
                | WHERE KNN(emb, query_vector, { "similarity_function": "dot_product" })
                | LIMIT 10
                """,
            containsString(
                "KNN field inference endpoint [field-endpoint] uses similarity [l2_norm] "
                    + "but query inference endpoint [query-endpoint] uses similarity [cosine]"
            )
        );
    }

    private static void assumeKnnRuntimeEnabled() {
        assumeTrue("Knn on runtime expression requires corresponding capability", EsqlCapabilities.Cap.KNN_RUNTIME_FIELD.isEnabled());
    }

    private static Knn findKnn(LogicalPlan plan) {
        List<Knn> functions = new ArrayList<>();
        plan.forEachDown(LogicalPlan.class, node -> node.forEachExpression(Knn.class, functions::add));
        assertThat(functions, hasSize(1));
        return functions.getFirst();
    }

    public void testResolveRerankInferenceId() {
        {
            LogicalPlan plan = books().query("""
                FROM books METADATA _score
                | RERANK "italian food recipe" ON title WITH { "inference_id" : "reranking-inference-id" }
                """);
            Rerank rerank = as(as(plan, Limit.class).child(), Rerank.class);
            assertThat(rerank.inferenceId(), equalTo(string("reranking-inference-id")));
        }

        {
            books().error(
                """
                    FROM books METADATA _score
                    | RERANK "italian food recipe" ON title WITH { "inference_id" : "completion-inference-id" }
                    """,
                containsString(
                    "cannot use inference endpoint [completion-inference-id] with task type [completion] within a Rerank command. "
                        + "Only inference endpoints with the task type [rerank] are supported"
                )
            );
        }

        {
            books().error("""
                FROM books METADATA _score
                | RERANK "italian food recipe" ON title WITH { "inference_id" : "error-inference-id" }
                """, containsString("error with inference resolution"));
        }

        {
            books().error("""
                FROM books  METADATA _score
                | RERANK "italian food recipe" ON title WITH { "inference_id" : "unknown-inference-id" }
                """, containsString("unresolved inference [unknown-inference-id]"));
        }
    }

    public void testResolveRerankFields() {
        {
            // Single field.
            LogicalPlan plan = books().query("""
                FROM books METADATA _score
                | WHERE title:"italian food recipe" OR description:"italian food recipe"
                | KEEP description, title, year, _score
                | DROP description
                | RERANK "italian food recipe" ON title WITH { "inference_id" : "reranking-inference-id" }
                """);

            Limit limit = as(plan, Limit.class); // Implicit limit added by AddImplicitLimit rule.
            Rerank rerank = as(limit.child(), Rerank.class);
            Project keep = as(rerank.child(), Project.class);
            Project drop = as(keep.child(), Project.class);
            Filter filter = as(drop.child(), Filter.class);
            EsRelation relation = as(filter.child(), EsRelation.class);

            Attribute titleAttribute = getAttributeByName(relation.output(), "title");
            assertThat(getAttributeByName(relation.output(), "title"), notNullValue());

            assertThat(rerank.queryText(), equalTo(string("italian food recipe")));
            assertThat(rerank.inferenceId(), equalTo(string("reranking-inference-id")));
            assertThat(rerank.rerankFields(), equalToIgnoringIds(List.of(alias("title", titleAttribute))));
            assertThat(rerank.scoreAttribute(), equalTo(getAttributeByName(relation.output(), MetadataAttribute.SCORE)));
        }

        {
            // Multiple fields.
            LogicalPlan plan = books().query("""
                FROM books METADATA _score
                | WHERE title:"food"
                | RERANK "food" ON title, description=SUBSTRING(description, 0, 100)
                  WITH { "inference_id" : "reranking-inference-id" }
                """);

            Limit limit = as(plan, Limit.class); // Implicit limit added by AddImplicitLimit rule.
            Rerank rerank = as(limit.child(), Rerank.class);
            Filter filter = as(rerank.child(), Filter.class);
            EsRelation relation = as(filter.child(), EsRelation.class);

            assertThat(rerank.queryText(), equalTo(string("food")));
            assertThat(rerank.inferenceId(), equalTo(string("reranking-inference-id")));

            assertThat(rerank.rerankFields(), hasSize(2));
            Attribute titleAttribute = getAttributeByName(relation.output(), "title");
            assertThat(titleAttribute, notNullValue());
            assertThat(rerank.rerankFields().get(0), equalToIgnoringIds(alias("title", titleAttribute)));

            Attribute descriptionAttribute = getAttributeByName(relation.output(), "description");
            assertThat(descriptionAttribute, notNullValue());
            Alias descriptionAlias = rerank.rerankFields().get(1);
            assertThat(descriptionAlias.name(), equalTo("description"));
            assertThat(
                as(descriptionAlias.child(), Substring.class).children(),
                equalTo(List.of(descriptionAttribute, literal(0), literal(100)))
            );

            assertThat(rerank.scoreAttribute(), equalTo(getAttributeByName(relation.output(), MetadataAttribute.SCORE)));
        }

        {
            books().error("""
                FROM books METADATA _score
                | RERANK "italian food recipe" ON missingField WITH { "inference_id" : "reranking-inference-id" }
                """, containsString("Unknown column [missingField]"));
        }
    }

    public void testResolveRerankScoreField() {
        {
            // When the metadata field is required in FROM, it is reused.
            LogicalPlan plan = books().query("""
                FROM books METADATA _score
                | WHERE title:"italian food recipe" OR description:"italian food recipe"
                | RERANK "italian food recipe" ON title WITH { "inference_id" : "reranking-inference-id" }
                """);

            Limit limit = as(plan, Limit.class); // Implicit limit added by AddImplicitLimit rule.
            Rerank rerank = as(limit.child(), Rerank.class);
            Filter filter = as(rerank.child(), Filter.class);
            EsRelation relation = as(filter.child(), EsRelation.class);

            Attribute metadataScoreAttribute = getAttributeByName(relation.output(), MetadataAttribute.SCORE);
            assertThat(rerank.scoreAttribute(), equalTo(metadataScoreAttribute));
            assertThat(rerank.output(), hasItem(metadataScoreAttribute));
        }

        {
            // When the metadata field is not required in FROM, it is added to the output of RERANK
            LogicalPlan plan = books().query("""
                FROM books
                | WHERE title:"italian food recipe" OR description:"italian food recipe"
                | RERANK "italian food recipe" ON title WITH { "inference_id" : "reranking-inference-id" }
                """);

            Limit limit = as(plan, Limit.class); // Implicit limit added by AddImplicitLimit rule.
            Rerank rerank = as(limit.child(), Rerank.class);
            Filter filter = as(rerank.child(), Filter.class);
            EsRelation relation = as(filter.child(), EsRelation.class);

            assertThat(relation.output().stream().noneMatch(attr -> attr.name().equals(MetadataAttribute.SCORE)), is(true));
            assertThat(rerank.scoreAttribute(), equalToIgnoringIds(MetadataAttribute.create(EMPTY, MetadataAttribute.SCORE)));
            assertThat(rerank.output(), hasItem(rerank.scoreAttribute()));
        }

        {
            // When using a custom fields that does not exist
            LogicalPlan plan = books().query("""
                FROM books METADATA _score
                | WHERE title:"italian food recipe" OR description:"italian food recipe"
                | RERANK rerank_score = "italian food recipe" ON title WITH { "inference_id" : "reranking-inference-id" }
                """);

            Limit limit = as(plan, Limit.class); // Implicit limit added by AddImplicitLimit rule.
            Rerank rerank = as(limit.child(), Rerank.class);

            Attribute scoreAttribute = rerank.scoreAttribute();
            assertThat(scoreAttribute.name(), equalTo("rerank_score"));
            assertThat(scoreAttribute.dataType(), equalTo(DOUBLE));
            assertThat(rerank.output(), hasItem(scoreAttribute));
        }

        {
            // When using a custom fields that already exists
            LogicalPlan plan = books().query("""
                FROM books METADATA _score
                | WHERE title:"italian food recipe" OR description:"italian food recipe"
                | EVAL rerank_score = _score
                | RERANK rerank_score = "italian food recipe" ON title WITH { "inference_id" : "reranking-inference-id" }
                """);

            Limit limit = as(plan, Limit.class); // Implicit limit added by AddImplicitLimit rule.
            Rerank rerank = as(limit.child(), Rerank.class);

            Attribute scoreAttribute = rerank.scoreAttribute();
            assertThat(scoreAttribute.name(), equalTo("rerank_score"));
            assertThat(scoreAttribute.dataType(), equalTo(DOUBLE));
            assertThat(rerank.output(), hasItem(scoreAttribute));
            assertThat(rerank.child().output().stream().anyMatch(scoreAttribute::equals), is(true));
        }
    }

    public void testRerankInvalidQueryTypes() {
        books().error("""
            FROM books METADATA _score
            | RERANK rerank_score = 42 ON title WITH { "inference_id" : "reranking-inference-id" }
            """, containsString("query must be a valid string in RERANK, found [42]"));

        books().error("""
            FROM books METADATA _score
            | RERANK rerank_score = null ON title WITH { "inference_id" : "reranking-inference-id" }
            """, containsString("query must be a valid string in RERANK, found [null]"));
    }

    public void testRerankFieldsInvalidTypes() {
        List<String> invalidFieldNames = List.of(
            "boolean",
            "byte",
            "date",
            "date_nanos",
            "dense_vector",
            "double",
            "float",
            "half_float",
            "integer",
            "ip",
            "long",
            "scaled_float",
            "short",
            "unsigned_long",
            "version"
        );

        for (String fieldName : invalidFieldNames) {
            LogManager.getLogger(AnalyzerTests.class).warn("[{}]", fieldName);
            allTypes().error(
                "FROM books METADATA _score | RERANK rerank_score = \"test query\" ON "
                    + fieldName
                    + " WITH { \"inference_id\" : \"reranking-inference-id\" }",
                containsString("rerank field must be a valid string expression, found [" + fieldName + "]")
            );
        }
    }

    public void testRerankFieldValidTypes() {
        List<String> validFieldNames = List.of("`constant_keyword-foo`", "keyword", "text", "wildcard");

        for (String fieldName : validFieldNames) {
            LogicalPlan plan = allTypes().query(
                "FROM books METADATA _score | RERANK rerank_score = \"test query\" ON "
                    + fieldName
                    + " WITH { \"inference_id\" : \"reranking-inference-id\" }"
            );

            Rerank rerank = as(as(plan, Limit.class).child(), Rerank.class);
            EsRelation relation = as(rerank.child(), EsRelation.class);
            Attribute fieldAttribute = getAttributeByName(relation.output(), fieldName);
            assertEquals(1, rerank.rerankFields().size());
            assertEquals(fieldName, rerank.rerankFields().getFirst().child().sourceText());
        }
    }

    public void testInvalidValidRerankQuery() {
        books().error("""
            FROM books METADATA _score
            | RERANK rerank_score = 42 ON title WITH { "inference_id" : "reranking-inference-id" }
            """, containsString("query must be a valid string in RERANK, found [42]"));
    }

    public void testResolveDecision() {
        assumeTrue("DECISION command required", EsqlCapabilities.Cap.DECISION_COMMAND.isEnabled());
        LogicalPlan plan = decisionBooks().query("""
            FROM books
            | DECISION fiction = PREDICATE("Is this fiction?"), era = CHOICE("Which era?", ["old", "new"])
              ON title, year WITH { "inference_id" : "decision-inference-id", "confidence": true }
            """);

        Decision decision = as(as(plan, Limit.class).child(), Decision.class);
        assertThat(decision.inferenceId(), equalTo(string("decision-inference-id")));
        assertThat(decision.inputFields().stream().map(f -> f.child().dataType()).toList(), contains(DataType.TEXT, DataType.KEYWORD));
        List<String> output = Expressions.names(decision.output());
        assertThat(output.subList(output.size() - 3, output.size()), contains("fiction", "era", "era_confidence"));
    }

    public void testResolveDecisionNonStringInputsAreConvertedToString() {
        assumeTrue("DECISION command required", EsqlCapabilities.Cap.DECISION_COMMAND.isEnabled());
        for (String inputs : List.of("year", "title, year")) {
            LogicalPlan plan = decisionBooks().query(
                "FROM books | DECISION recent = PREDICATE(\"Is this recent?\") ON "
                    + inputs
                    + " WITH { \"inference_id\" : \"decision-inference-id\" }"
            );

            Decision decision = as(as(plan, Limit.class).child(), Decision.class);
            as(decision.inputFields().getLast().child(), ToString.class);
        }
    }

    public void testResolveDecisionInvalidTaskType() {
        assumeTrue("DECISION command required", EsqlCapabilities.Cap.DECISION_COMMAND.isEnabled());
        decisionBooks().error(
            """
                FROM books
                | DECISION p = PREDICATE("P?") ON title WITH { "inference_id" : "completion-inference-id" }
                """,
            containsString("cannot use inference endpoint [completion-inference-id] with task type [completion] within a Decision command.")
        );
    }

    public void testDecisionConfidenceColumnNameClash() {
        assumeTrue("DECISION command required", EsqlCapabilities.Cap.DECISION_COMMAND.isEnabled());
        String with = " WITH { \"inference_id\" : \"decision-inference-id\", \"confidence\" : true }";
        decisionBooks().error(
            "FROM books | DECISION era = CHOICE(\"Era?\", [\"old\", \"new\"]), era_confidence = PREDICATE(\"Sure?\") ON title" + with,
            containsString("DECISION confidence column [era_confidence] has the same name as question [era_confidence]")
        );
        decisionBooks().error(
            "FROM books | EVAL era_confidence = 1 | DECISION era = SCORE(\"Era?\", [\"old\", \"new\"]) ON title" + with,
            containsString("DECISION confidence column [era_confidence] has the same name as an existing column; rename that column")
        );
        // Without the option there is no confidence column, so nothing clashes
        decisionBooks().query("""
            FROM books
            | EVAL era_confidence = 1
            | DECISION era = CHOICE("Era?", ["old", "new"]) ON title WITH { "inference_id" : "decision-inference-id" }
            """);
    }

    /**
     * A single input that only resolves after implicit casting is not converted to a string, so it is rejected.
     */
    public void testDecisionSingleInputMustBeString() {
        assumeTrue("DECISION command required", EsqlCapabilities.Cap.DECISION_COMMAND.isEnabled());
        decisionBooks().error("""
            FROM books
            | DECISION p = PREDICATE("P?") ON d = "2024-01-01" + 1 day WITH { "inference_id" : "decision-inference-id" }
            """, containsString("DECISION input [d] must be a string, found [datetime]; use TO_STRING"));
    }

    private TestAnalyzer decisionBooks() {
        return books().minimumTransportVersion(minimumVersionAtLeast(Decision.ESQL_DECISION_COMMAND));
    }

    public void testResolveCompletionInferenceId() {
        LogicalPlan plan = books().query("""
            FROM books METADATA _score
            | COMPLETION CONCAT("Translate this text in French\\n", description) WITH { "inference_id" : "completion-inference-id" }
            """);

        Completion completion = as(as(plan, Limit.class).child(), Completion.class);
        assertThat(completion.inferenceId(), equalTo(string("completion-inference-id")));
    }

    public void testResolveCompletionInferenceIdInvalidTaskType() {
        books().error(
            """
                FROM books METADATA _score
                | COMPLETION CONCAT("Translate this text in French\\n", description) WITH { "inference_id" : "reranking-inference-id" }
                """,
            containsString(
                "cannot use inference endpoint [reranking-inference-id] with task type [rerank] within a Completion command."
                    + " Only inference endpoints with the task type [completion] are supported"
            )
        );
    }

    public void testResolveCompletionInferenceMissingInferenceId() {
        books().error("""
            FROM books METADATA _score
            | COMPLETION CONCAT("Translate the following text in French\\n", description) WITH { "inference_id" : "unknown-inference-id" }
            """, containsString("unresolved inference [unknown-inference-id]"));
    }

    public void testResolveCompletionInferenceIdResolutionError() {
        books().error("""
            FROM books METADATA _score
            | COMPLETION CONCAT("Translate the following text in French\\n", description) WITH { "inference_id" : "error-inference-id" }
            """, containsString("error with inference resolution"));
    }

    public void testResolveCompletionTargetField() {
        LogicalPlan plan = books().query("""
            FROM books METADATA _score
            | COMPLETION translation = CONCAT("Translate the following text in French\\n", description)
              WITH { "inference_id" : "completion-inference-id" }
            """);

        Completion completion = as(as(plan, Limit.class).child(), Completion.class);
        assertThat(completion.targetField(), equalToIgnoringIds(referenceAttribute("translation", DataType.KEYWORD)));
    }

    public void testResolveCompletionDefaultTargetField() {
        LogicalPlan plan = books().query("""
            FROM books METADATA _score
            | COMPLETION CONCAT("Translate this text in French\\n", description) WITH { "inference_id" : "completion-inference-id" }
            """);

        Completion completion = as(as(plan, Limit.class).child(), Completion.class);
        assertThat(completion.targetField(), equalToIgnoringIds(referenceAttribute("completion", DataType.KEYWORD)));
    }

    public void testResolveCompletionPrompt() {
        LogicalPlan plan = books().query("""
            FROM books METADATA _score
            | COMPLETION CONCAT("Translate this text in French\\n", description) WITH { "inference_id" : "completion-inference-id" }
            """);

        Completion completion = as(as(plan, Limit.class).child(), Completion.class);
        EsRelation esRelation = as(completion.child(), EsRelation.class);

        assertThat(
            as(completion.prompt(), Concat.class).children(),
            equalTo(List.of(string("Translate this text in French\n"), getAttributeByName(esRelation.output(), "description")))
        );
    }

    public void testResolveCompletionTimeout() {
        LogicalPlan plan = books().query("""
            FROM books METADATA _score
            | COMPLETION CONCAT("Translate this text in French\\n", description)
              WITH { "inference_id" : "completion-inference-id", "timeout" : "1ms" }
            """);

        Completion completion = as(as(plan, Limit.class).child(), Completion.class);
        assertThat(completion.timeout(), equalTo(TimeValue.timeValueMillis(1)));
    }

    public void testResolveCompletionPromptInvalidType() {
        books().error("""
            FROM books METADATA _score
            | COMPLETION LENGTH(description) WITH { "inference_id" : "completion-inference-id" }
            """, containsString("prompt must be of type [text] but is [integer]"));
    }

    public void testResolveCompletionOutputFieldOverwriteInputField() {
        LogicalPlan plan = books().query("""
            FROM books METADATA _score
            | COMPLETION description = CONCAT("Translate the following text in French\\n", description)
              WITH { "inference_id" : "completion-inference-id" }
            """);

        Completion completion = as(as(plan, Limit.class).child(), Completion.class);
        assertThat(completion.targetField(), equalToIgnoringIds(referenceAttribute("description", DataType.KEYWORD)));

        EsRelation esRelation = as(completion.child(), EsRelation.class);
        assertThat(getAttributeByName(completion.output(), "description"), equalTo(completion.targetField()));
        assertThat(getAttributeByName(esRelation.output(), "description"), not(equalTo(completion.targetField())));
    }

    public void testFoldableCompletionTransformedToEval() {
        // Test that a foldable Completion plan (with literal prompt) is transformed to Eval with CompletionFunction
        LogicalPlan plan = books().query("""
            FROM books METADATA _score
            | COMPLETION "Translate this text in French" WITH { "inference_id" : "completion-inference-id" }
            """);

        Eval eval = as(as(plan, Limit.class).child(), Eval.class);
        assertThat(eval.fields().size(), equalTo(1));

        Alias alias = eval.fields().get(0);
        assertThat(alias.name(), equalTo("completion"));
        assertThat(alias.child(), instanceOf(CompletionFunction.class));

        CompletionFunction completionFunction = as(alias.child(), CompletionFunction.class);
        assertThat(completionFunction.prompt(), equalTo(string("Translate this text in French")));
        assertThat(completionFunction.inferenceId(), equalTo(string("completion-inference-id")));
        assertThat(completionFunction.taskSettings(), equalTo(new MapExpression(Source.EMPTY, List.of())));
        assertThat(completionFunction.taskType(), equalTo(TaskType.COMPLETION));
    }

    public void testFoldableCompletionWithCustomTargetFieldTransformedToEval() {
        // Test that a foldable Completion plan with custom target field is transformed correctly
        LogicalPlan plan = books().query("""
            FROM books METADATA _score
            | COMPLETION translation = "Translate this text" WITH { "inference_id" : "completion-inference-id" }
            """);

        Eval eval = as(as(plan, Limit.class).child(), Eval.class);
        assertThat(eval.fields().size(), equalTo(1));

        Alias alias = eval.fields().get(0);
        assertThat(alias.name(), equalTo("translation"));
        assertThat(alias.child(), instanceOf(CompletionFunction.class));

        CompletionFunction completionFunction = as(alias.child(), CompletionFunction.class);
        assertThat(completionFunction.prompt(), equalTo(string("Translate this text")));
        assertThat(completionFunction.inferenceId(), equalTo(string("completion-inference-id")));
        assertThat(completionFunction.taskSettings(), equalTo(new MapExpression(Source.EMPTY, List.of())));
    }

    public void testFoldableCompletionWithFoldableExpressionTransformedToEval() {
        // Test that a foldable Completion plan with a foldable expression (not just a literal) is transformed correctly
        // Using CONCAT with all literal arguments to ensure it's foldable during analysis
        LogicalPlan plan = books().query("""
            FROM books METADATA _score
            | COMPLETION CONCAT("Translate", " ", "this text") WITH { "inference_id" : "completion-inference-id" }
            """);

        Eval eval = as(as(plan, Limit.class).child(), Eval.class);
        assertThat(eval.fields().size(), equalTo(1));

        Alias alias = eval.fields().get(0);
        assertThat(alias.name(), equalTo("completion"));
        assertThat(alias.child(), instanceOf(CompletionFunction.class));

        CompletionFunction completionFunction = as(alias.child(), CompletionFunction.class);
        // The prompt should be a Concat expression that is foldable (all arguments are literals)
        assertThat(completionFunction.prompt(), instanceOf(Concat.class));
        assertThat(completionFunction.prompt().foldable(), equalTo(true));
        assertThat(completionFunction.inferenceId(), equalTo(string("completion-inference-id")));
    }

    private static void assumeDenseVectorCommandEnabled() {
        assumeTrue("DENSE_VECTOR requires corresponding capability", EsqlCapabilities.Cap.DENSE_VECTOR_COMMAND.isEnabled());
    }

    /**
     * Books analyzer pinned to a version that supports DENSE_VECTOR (rejected below
     * {@link DenseVector#ESQL_DENSE_VECTOR_COMMAND_MIN_VERSION}).
     */
    private TestAnalyzer denseVectorBooks() {
        return books().minimumTransportVersion(minimumVersionAtLeast(DenseVector.ESQL_DENSE_VECTOR_COMMAND_MIN_VERSION));
    }

    public void testDenseVectorResolvesTextField() {
        assumeDenseVectorCommandEnabled();
        LogicalPlan plan = denseVectorBooks().query("""
            FROM books
            | DENSE_VECTOR title WITH {"inference_id" : "text-embedding-inference-id" }
            """);

        DenseVector denseVector = as(as(plan, Limit.class).child(), DenseVector.class);
        assertThat(denseVector.fields(), hasSize(1));
        assertThat(denseVector.fields().get(0).name(), equalTo("title"));
        assertThat(DataType.isString(denseVector.fields().get(0).dataType()), equalTo(true));

        assertThat(denseVector.generatedAttributes(), hasSize(1));
        Attribute generated = getAttributeByName(denseVector.output(), "title_dense_vector");
        assertThat(generated, notNullValue());
        assertThat(generated.dataType(), equalTo(DataType.DENSE_VECTOR));

        assertThat(denseVector.inferenceId(), equalTo(string(TEXT_EMBEDDING_INFERENCE_ID)));
    }

    public void testDenseVectorResolvesMultipleFields() {
        assumeDenseVectorCommandEnabled();
        LogicalPlan plan = denseVectorBooks().query("""
            FROM books
            | DENSE_VECTOR title, description WITH { "inference_id" : "text-embedding-inference-id" }
            """);

        DenseVector denseVector = as(as(plan, Limit.class).child(), DenseVector.class);
        assertThat(denseVector.generatedAttributes(), hasSize(2));
        assertThat(denseVector.generatedAttributes().get(0).name(), equalTo("title_dense_vector"));
        assertThat(denseVector.generatedAttributes().get(1).name(), equalTo("description_dense_vector"));
        assertThat(getAttributeByName(denseVector.output(), "title_dense_vector"), notNullValue());
        assertThat(getAttributeByName(denseVector.output(), "description_dense_vector"), notNullValue());
    }

    public void testDenseVectorResolvesQualifiedFieldNames() {
        assumeDenseVectorCommandEnabled();
        LogicalPlan plan = analyzer().minimumTransportVersion(minimumVersionAtLeast(DenseVector.ESQL_DENSE_VECTOR_COMMAND_MIN_VERSION))
            .addIndex("test", "mapping-multi-field.json")
            .addAnalysisTestsInferenceResolution()
            .query("""
                FROM test
                | DENSE_VECTOR text.raw, text.english WITH { "inference_id" : "text-embedding-inference-id" }
                """);

        DenseVector denseVector = as(as(plan, Limit.class).child(), DenseVector.class);
        // One generated column per input field, keyed by the full dotted field name (no collision/shadowing).
        assertThat(denseVector.generatedAttributes(), hasSize(2));
        assertThat(denseVector.generatedAttributes().get(0).name(), equalTo("text.raw_dense_vector"));
        assertThat(denseVector.generatedAttributes().get(1).name(), equalTo("text.english_dense_vector"));
        assertThat(getAttributeByName(denseVector.output(), "text.raw_dense_vector"), notNullValue());
        assertThat(getAttributeByName(denseVector.output(), "text.english_dense_vector"), notNullValue());
    }

    public void testDenseVectorResolvesNestedAndMixedFields() {
        assumeDenseVectorCommandEnabled();
        LogicalPlan plan = analyzer().minimumTransportVersion(minimumVersionAtLeast(DenseVector.ESQL_DENSE_VECTOR_COMMAND_MIN_VERSION))
            .addIndex("test", "mapping-multi-field-variation.json")
            .addAnalysisTestsInferenceResolution()
            .query("""
                FROM test
                | DENSE_VECTOR keyword, some.dotted.field, some.string, some.string.typical
                    WITH { "inference_id" : "text-embedding-inference-id" }
                """);

        DenseVector denseVector = as(as(plan, Limit.class).child(), DenseVector.class);
        // A plain root field, a deeply nested field, and a parent text field vs its keyword subfield all
        // produce distinct full-path generated columns.
        assertThat(denseVector.generatedAttributes(), hasSize(4));
        assertThat(denseVector.generatedAttributes().get(0).name(), equalTo("keyword_dense_vector"));
        assertThat(denseVector.generatedAttributes().get(1).name(), equalTo("some.dotted.field_dense_vector"));
        assertThat(denseVector.generatedAttributes().get(2).name(), equalTo("some.string_dense_vector"));
        assertThat(denseVector.generatedAttributes().get(3).name(), equalTo("some.string.typical_dense_vector"));
        assertThat(getAttributeByName(denseVector.output(), "keyword_dense_vector"), notNullValue());
        assertThat(getAttributeByName(denseVector.output(), "some.dotted.field_dense_vector"), notNullValue());
        assertThat(getAttributeByName(denseVector.output(), "some.string_dense_vector"), notNullValue());
        assertThat(getAttributeByName(denseVector.output(), "some.string.typical_dense_vector"), notNullValue());
    }

    public void testDenseVectorResolvesKeywordField() {
        assumeDenseVectorCommandEnabled();
        LogicalPlan plan = denseVectorBooks().query("""
            FROM books
            | DENSE_VECTOR book_no WITH { "inference_id" : "text-embedding-inference-id" }
            """);

        DenseVector denseVector = as(as(plan, Limit.class).child(), DenseVector.class);
        assertThat(denseVector.generatedAttributes(), hasSize(1));
        assertThat(getAttributeByName(denseVector.output(), "book_no_dense_vector"), notNullValue());
    }

    public void testDenseVectorNonTextFieldFails() {
        assumeDenseVectorCommandEnabled();
        denseVectorBooks().error(
            "FROM books | DENSE_VECTOR year WITH { \"inference_id\" : \"text-embedding-inference-id\" }",
            containsString("DENSE_VECTOR field [year] must be [text] or [keyword], found [integer]")
        );
    }

    public void testDenseVectorTextAcceptsTextEmbeddingEndpoint() {
        assumeDenseVectorCommandEnabled();
        LogicalPlan plan = denseVectorBooks().query("""
            FROM books
            | DENSE_VECTOR title WITH { "inference_id" : "text-embedding-inference-id", "type" : "text" }
            """);
        DenseVector denseVector = as(as(plan, Limit.class).child(), DenseVector.class);
        assertThat(denseVector.inferenceId(), equalTo(string(TEXT_EMBEDDING_INFERENCE_ID)));
    }

    public void testDenseVectorTextAcceptsEmbeddingEndpoint() {
        assumeDenseVectorCommandEnabled();
        LogicalPlan plan = denseVectorBooks().query("""
            FROM books
            | DENSE_VECTOR title WITH { "inference_id" : "embedding-inference-id", "type" : "text" }
            """);
        DenseVector denseVector = as(as(plan, Limit.class).child(), DenseVector.class);
        assertThat(denseVector.inferenceId(), equalTo(string(EMBEDDING_INFERENCE_ID)));
    }

    public void testDenseVectorImageAcceptsEmbeddingEndpoint() {
        assumeDenseVectorCommandEnabled();
        LogicalPlan plan = denseVectorBooks().query("""
            FROM books
            | DENSE_VECTOR title WITH { "inference_id" : "embedding-inference-id", "type" : "image" }
            """);
        DenseVector denseVector = as(as(plan, Limit.class).child(), DenseVector.class);
        assertThat(denseVector.inputType(), equalTo(org.elasticsearch.inference.DataType.IMAGE));
        assertThat(denseVector.inferenceId(), equalTo(string(EMBEDDING_INFERENCE_ID)));
    }

    public void testDenseVectorImageRejectsTextEmbeddingEndpoint() {
        assumeDenseVectorCommandEnabled();
        denseVectorBooks().error(
            "FROM books | DENSE_VECTOR title WITH { \"inference_id\" : \"text-embedding-inference-id\", \"type\" : \"image\" }",
            containsString(
                "cannot use inference endpoint [text-embedding-inference-id] with task type [text_embedding] within a DENSE_VECTOR "
                    + "command. Only inference endpoints with the task type [embedding] are supported"
            )
        );
    }

    /**
     * The default {@code text} modality is the only case accepting more than one task type, so this is also where the
     * rendered order of that list is pinned.
     */
    public void testDenseVectorRejectsCompletionEndpoint() {
        assumeDenseVectorCommandEnabled();
        denseVectorBooks().error(
            "FROM books | DENSE_VECTOR title WITH { \"inference_id\" : \"completion-inference-id\" }",
            containsString(
                "cannot use inference endpoint [completion-inference-id] with task type [completion] within a DENSE_VECTOR "
                    + "command. Only inference endpoints with the task type [text_embedding, embedding] are supported"
            )
        );
    }

    /**
     * A query naming no endpoint takes the first candidate this deployment has. The EIS endpoint is preferred over the ML-node
     * one, so a serverless deployment - which runs no ML nodes - still resolves.
     */
    public void testDenseVectorDefaultInferenceIdPrefersEisCandidate() {
        assumeDenseVectorCommandEnabled();
        LogicalPlan plan = denseVectorBooks().addInferenceResolution(DenseVector.EIS_JINA_V5_INFERENCE_ID, TaskType.TEXT_EMBEDDING)
            .addInferenceResolution(DenseVector.DEFAULT_INFERENCE_ID, TaskType.TEXT_EMBEDDING)
            .query("FROM books | DENSE_VECTOR title");

        DenseVector denseVector = as(as(plan, Limit.class).child(), DenseVector.class);
        assertThat(denseVector.inferenceId(), equalTo(string(DenseVector.EIS_JINA_V5_INFERENCE_ID)));
        assertThat(denseVector.endpointTaskType(), equalTo(TaskType.TEXT_EMBEDDING));
    }

    /**
     * Where the EIS endpoint is absent - a stateful deployment that never reached it - the ML-node endpoint is used instead.
     */
    public void testDenseVectorDefaultInferenceIdFallsBackToMlCandidate() {
        assumeDenseVectorCommandEnabled();
        LogicalPlan plan = denseVectorBooks().addInferenceResolution(DenseVector.DEFAULT_INFERENCE_ID, TaskType.TEXT_EMBEDDING)
            .query("FROM books | DENSE_VECTOR title");

        DenseVector denseVector = as(as(plan, Limit.class).child(), DenseVector.class);
        assertThat(denseVector.inferenceId(), equalTo(string(DenseVector.DEFAULT_INFERENCE_ID)));
    }

    /**
     * An endpoint the query names is used as given, even when a candidate is available: selecting a candidate over it would move
     * the query off the endpoint its author chose.
     */
    public void testDenseVectorExplicitInferenceIdIsNotReplacedByCandidate() {
        assumeDenseVectorCommandEnabled();
        LogicalPlan plan = denseVectorBooks().addInferenceResolution(DenseVector.EIS_JINA_V5_INFERENCE_ID, TaskType.TEXT_EMBEDDING)
            .query("FROM books | DENSE_VECTOR title WITH { \"inference_id\" : \"text-embedding-inference-id\" }");

        DenseVector denseVector = as(as(plan, Limit.class).child(), DenseVector.class);
        assertThat(denseVector.inferenceId(), equalTo(string(TEXT_EMBEDDING_INFERENCE_ID)));
    }

    /**
     * Naming the ML-node endpoint explicitly keeps it, even though it is also the last candidate. The id alone cannot tell the
     * two apart, so this pins the behaviour that distinguishes them.
     */
    public void testDenseVectorExplicitMlEndpointIsNotReplacedByCandidate() {
        assumeDenseVectorCommandEnabled();
        LogicalPlan plan = denseVectorBooks().addInferenceResolution(DenseVector.EIS_JINA_V5_INFERENCE_ID, TaskType.TEXT_EMBEDDING)
            .addInferenceResolution(DenseVector.DEFAULT_INFERENCE_ID, TaskType.TEXT_EMBEDDING)
            .query("FROM books | DENSE_VECTOR title WITH { \"inference_id\" : \"" + DenseVector.DEFAULT_INFERENCE_ID + "\" }");

        DenseVector denseVector = as(as(plan, Limit.class).child(), DenseVector.class);
        assertThat(denseVector.inferenceId(), equalTo(string(DenseVector.DEFAULT_INFERENCE_ID)));
    }

    /**
     * Where the deployment has no candidate at all, the failure names every candidate tried and the option to set.
     */
    public void testDenseVectorNoDefaultInferenceIdAvailable() {
        assumeDenseVectorCommandEnabled();
        denseVectorBooks().error(
            "FROM books | DENSE_VECTOR title",
            containsString(
                "no inference endpoint is available for the DENSE_VECTOR command: "
                    + "["
                    + DenseVector.EIS_JINA_V5_INFERENCE_ID
                    + "]: unresolved inference ["
                    + DenseVector.EIS_JINA_V5_INFERENCE_ID
                    + "]; ["
                    + DenseVector.DEFAULT_INFERENCE_ID
                    + "]: unresolved inference ["
                    + DenseVector.DEFAULT_INFERENCE_ID
                    + "]. Specify an endpoint using the [inference_id] option."
            )
        );
    }

    /**
     * A candidate whose task type the input cannot use is skipped. A sparse EIS endpoint under the candidate id leaves the
     * ML-node candidate as the only usable one.
     */
    public void testDenseVectorSkipsCandidateWithUnusableTaskType() {
        assumeDenseVectorCommandEnabled();
        LogicalPlan plan = denseVectorBooks().addInferenceResolution(DenseVector.EIS_JINA_V5_INFERENCE_ID, TaskType.SPARSE_EMBEDDING)
            .addInferenceResolution(DenseVector.DEFAULT_INFERENCE_ID, TaskType.TEXT_EMBEDDING)
            .query("FROM books | DENSE_VECTOR title");

        DenseVector denseVector = as(as(plan, Limit.class).child(), DenseVector.class);
        assertThat(denseVector.inferenceId(), equalTo(string(DenseVector.DEFAULT_INFERENCE_ID)));
    }

    /**
     * When no candidate is usable, the failure explains each one: an absent candidate reports its resolution error, and a
     * present candidate whose task type the input cannot use reports that task type. Here the EIS candidate embeds sparsely and
     * the ML candidate is absent.
     */
    public void testDenseVectorNoDefaultInferenceIdReportsWhyEachCandidateFails() {
        assumeDenseVectorCommandEnabled();
        denseVectorBooks().addInferenceResolution(DenseVector.EIS_JINA_V5_INFERENCE_ID, TaskType.SPARSE_EMBEDDING)
            .error(
                "FROM books | DENSE_VECTOR title",
                containsString(
                    "no inference endpoint is available for the DENSE_VECTOR command: "
                        + "["
                        + DenseVector.EIS_JINA_V5_INFERENCE_ID
                        + "]: task type [sparse_embedding] is not supported; ["
                        + DenseVector.DEFAULT_INFERENCE_ID
                        + "]: unresolved inference ["
                        + DenseVector.DEFAULT_INFERENCE_ID
                        + "]. Specify an endpoint using the [inference_id] option."
                )
            );
    }

    public void testDenseVectorUnknownColumnFails() {
        assumeDenseVectorCommandEnabled();
        denseVectorBooks().error(
            "FROM books | DENSE_VECTOR nonexistent WITH { \"inference_id\" : \"text-embedding-inference-id\" }",
            containsString("Unknown column [nonexistent]")
        );
    }

    public void testDenseVectorInvalidInferenceIdFails() {
        assumeDenseVectorCommandEnabled();
        denseVectorBooks().error(
            "FROM books | DENSE_VECTOR title WITH { \"inference_id\" : \"unknown-inference-id\" }",
            containsString("unresolved inference [unknown-inference-id]")
        );
    }

    public void testDenseVectorDuplicateFieldIsDeduped() {
        assumeDenseVectorCommandEnabled();
        LogicalPlan plan = denseVectorBooks().query("""
            FROM books
            | DENSE_VECTOR title, title WITH { "inference_id" : "text-embedding-inference-id" }
            """);

        DenseVector denseVector = as(as(plan, Limit.class).child(), DenseVector.class);
        assertThat(denseVector.fields(), hasSize(1));
        assertThat(denseVector.generatedAttributes(), hasSize(1));
        assertThat(getAttributeByName(denseVector.output(), "title_dense_vector"), notNullValue());
    }

    private static void assumeDenseVectorNamingEnabled() {
        assumeTrue("DENSE_VECTOR naming requires corresponding capability", EsqlCapabilities.Cap.DENSE_VECTOR_COMMAND_V3.isEnabled());
    }

    public void testDenseVectorExplicitOutputNameResolves() {
        assumeDenseVectorNamingEnabled();
        LogicalPlan plan = denseVectorBooks().query("""
            FROM books
            | DENSE_VECTOR vec = title WITH { "inference_id" : "text-embedding-inference-id" }
            """);

        DenseVector denseVector = as(as(plan, Limit.class).child(), DenseVector.class);
        assertThat(denseVector.generatedAttributes(), hasSize(1));
        assertThat(denseVector.generatedAttributes().get(0).name(), equalTo("vec"));
        Attribute generated = getAttributeByName(denseVector.output(), "vec");
        assertThat(generated, notNullValue());
        assertThat(generated.dataType(), equalTo(DataType.DENSE_VECTOR));
        // The default name is not produced alongside the explicit one.
        assertThat(getAttributeByName(denseVector.output(), "title_dense_vector"), nullValue());
        // The source column survives; DENSE_VECTOR appends rather than replaces.
        assertThat(getAttributeByName(denseVector.output(), "title"), notNullValue());
    }

    public void testDenseVectorSuffixResolvesForEachField() {
        assumeDenseVectorNamingEnabled();
        LogicalPlan plan = denseVectorBooks().query("""
            FROM books
            | DENSE_VECTOR suffix = "_dv" ON title, description WITH { "inference_id" : "text-embedding-inference-id" }
            """);

        DenseVector denseVector = as(as(plan, Limit.class).child(), DenseVector.class);
        assertThat(denseVector.generatedAttributes(), hasSize(2));
        assertThat(denseVector.generatedAttributes().get(0).name(), equalTo("title_dv"));
        assertThat(denseVector.generatedAttributes().get(1).name(), equalTo("description_dv"));
        assertThat(getAttributeByName(denseVector.output(), "title_dv"), notNullValue());
        assertThat(getAttributeByName(denseVector.output(), "description_dv"), notNullValue());
        assertThat(getAttributeByName(denseVector.output(), "title_dense_vector"), nullValue());
    }

    /**
     * An explicit name that collides with an existing column replaces it, the same shadowing rule EVAL follows. The surviving
     * column carries the generated {@code dense_vector} type rather than the shadowed column's type.
     */
    public void testDenseVectorExplicitNameShadowsExistingColumn() {
        assumeDenseVectorNamingEnabled();
        LogicalPlan plan = denseVectorBooks().query("""
            FROM books
            | DENSE_VECTOR description = title WITH { "inference_id" : "text-embedding-inference-id" }
            """);

        DenseVector denseVector = as(as(plan, Limit.class).child(), DenseVector.class);
        Attribute shadowed = getAttributeByName(denseVector.output(), "description");
        assertThat(shadowed, notNullValue());
        assertThat(shadowed.dataType(), equalTo(DataType.DENSE_VECTOR));
        assertThat(denseVector.output().stream().filter(a -> a.name().equals("description")).count(), equalTo(1L));
    }

    /**
     * Naming the output after its own input leaves the embedding in place of the source text, so the source column is no longer
     * reachable downstream.
     */
    public void testDenseVectorOutputNameMatchingInputReplacesIt() {
        assumeDenseVectorNamingEnabled();
        LogicalPlan plan = denseVectorBooks().query("""
            FROM books
            | DENSE_VECTOR title = title WITH { "inference_id" : "text-embedding-inference-id" }
            """);

        DenseVector denseVector = as(as(plan, Limit.class).child(), DenseVector.class);
        Attribute title = getAttributeByName(denseVector.output(), "title");
        assertThat(title, notNullValue());
        assertThat(title.dataType(), equalTo(DataType.DENSE_VECTOR));
        assertThat(denseVector.output().stream().filter(a -> a.name().equals("title")).count(), equalTo(1L));
    }

    /** Chained clauses naming the same output column: the later clause shadows the earlier one. */
    public void testDenseVectorChainedClausesWithSameOutputName() {
        assumeDenseVectorNamingEnabled();
        LogicalPlan plan = denseVectorBooks().query("""
            FROM books
            | DENSE_VECTOR vec = title WITH { "inference_id" : "text-embedding-inference-id" }
            | DENSE_VECTOR vec = description WITH { "inference_id" : "text-embedding-inference-id" }
            """);

        DenseVector outer = as(as(plan, Limit.class).child(), DenseVector.class);
        assertThat(outer.fields().get(0).name(), equalTo("description"));
        assertThat(outer.output().stream().filter(a -> a.name().equals("vec")).count(), equalTo(1L));
        assertThat(getAttributeByName(outer.output(), "vec").dataType(), equalTo(DataType.DENSE_VECTOR));
    }

    /** A suffix that reproduces an existing column's name shadows it, exactly as the default suffix would. */
    public void testDenseVectorSuffixShadowsExistingColumn() {
        assumeDenseVectorNamingEnabled();
        LogicalPlan plan = denseVectorBooks().query("""
            FROM books
            | EVAL title_dv = "placeholder"
            | DENSE_VECTOR suffix = "_dv" ON title WITH { "inference_id" : "text-embedding-inference-id" }
            """);

        DenseVector denseVector = as(as(plan, Limit.class).child(), DenseVector.class);
        Attribute shadowed = getAttributeByName(denseVector.output(), "title_dv");
        assertThat(shadowed, notNullValue());
        assertThat(shadowed.dataType(), equalTo(DataType.DENSE_VECTOR));
        assertThat(denseVector.output().stream().filter(a -> a.name().equals("title_dv")).count(), equalTo(1L));
    }

    public void testDenseVectorNamedOutputOnNonTextFieldFails() {
        assumeDenseVectorNamingEnabled();
        denseVectorBooks().error(
            "FROM books | DENSE_VECTOR vec = year WITH { \"inference_id\" : \"text-embedding-inference-id\" }",
            containsString("DENSE_VECTOR field [year] must be [text] or [keyword], found [integer]")
        );
        denseVectorBooks().error(
            "FROM books | DENSE_VECTOR suffix = \"_dv\" ON year WITH { \"inference_id\" : \"text-embedding-inference-id\" }",
            containsString("DENSE_VECTOR field [year] must be [text] or [keyword], found [integer]")
        );
    }

    public void testDenseVectorNamedOutputOnUnknownColumnFails() {
        assumeDenseVectorNamingEnabled();
        denseVectorBooks().error(
            "FROM books | DENSE_VECTOR vec = no_such_column WITH { \"inference_id\" : \"text-embedding-inference-id\" }",
            containsString("Unknown column [no_such_column]")
        );
    }

    public void testResolveGroupingsBeforeResolvingImplicitReferencesToGroupings() {
        var plan = defaultMapping().query("""
            FROM test
            | EVAL date = "2025-01-01"::datetime
            | STATS c = count(emp_no) BY d = (date == "2025-01-01")
            """);

        var limit = as(plan, Limit.class);
        var agg = as(limit.child(), Aggregate.class);
        var aggregates = agg.aggregates();
        assertThat(aggregates, hasSize(2));
        Alias a = as(aggregates.get(0), Alias.class);
        assertEquals("c", a.name());
        Count c = as(a.child(), Count.class);
        FieldAttribute fa = as(c.field(), FieldAttribute.class);
        assertEquals("emp_no", fa.name());
        ReferenceAttribute ra = as(aggregates.get(1), ReferenceAttribute.class); // reference in aggregates is resolved
        assertEquals("d", ra.name());
        List<Expression> groupings = agg.groupings();
        assertEquals(1, groupings.size());
        a = as(groupings.get(0), Alias.class); // reference in groupings is resolved
        assertEquals("d", ra.name());
        Equals equals = as(a.child(), Equals.class);
        ra = as(equals.left(), ReferenceAttribute.class);
        assertEquals("date", ra.name());
        Literal literal = as(equals.right(), Literal.class);
        assertEquals("2025-01-01T00:00:00.000Z", dateTimeToString(Long.parseLong(literal.value().toString())));
        assertEquals(DATETIME, literal.dataType());
    }

    public void testResolveGroupingsBeforeResolvingExplicitReferencesToGroupings() {
        var plan = defaultMapping().query("""
            FROM test
            | EVAL date = "2025-01-01"::datetime
            | STATS c = count(emp_no), x = d::int + 1 BY d = (date == "2025-01-01")
            """);

        var limit = as(plan, Limit.class);
        var agg = as(limit.child(), Aggregate.class);
        var aggregates = agg.aggregates();
        assertThat(aggregates, hasSize(3));
        Alias a = as(aggregates.get(0), Alias.class);
        assertEquals("c", a.name());
        Count c = as(a.child(), Count.class);
        FieldAttribute fa = as(c.field(), FieldAttribute.class);
        assertEquals("emp_no", fa.name());
        a = as(aggregates.get(1), Alias.class); // explicit reference to groupings is resolved
        assertEquals("x", a.name());
        Add add = as(a.child(), Add.class);
        ToInteger toInteger = as(add.left(), ToInteger.class);
        ReferenceAttribute ra = as(toInteger.field(), ReferenceAttribute.class);
        assertEquals("d", ra.name());
        ra = as(aggregates.get(2), ReferenceAttribute.class); // reference in aggregates is resolved
        assertEquals("d", ra.name());
        List<Expression> groupings = agg.groupings();
        assertEquals(1, groupings.size());
        a = as(groupings.get(0), Alias.class); // reference in groupings is resolved
        assertEquals("d", ra.name());
        Equals equals = as(a.child(), Equals.class);
        ra = as(equals.left(), ReferenceAttribute.class);
        assertEquals("date", ra.name());
        Literal literal = as(equals.right(), Literal.class);
        assertEquals("2025-01-01T00:00:00.000Z", dateTimeToString(Long.parseLong(literal.value().toString())));
        assertEquals(DATETIME, literal.dataType());
    }

    public void testBucketWithIntervalInStringInBothAggregationAndGrouping() {
        var plan = defaultMapping().query("""
            FROM test
            | STATS c = count(emp_no), b = BUCKET(hire_date, "1 year") + 1 year BY yr = BUCKET(hire_date, "1 year")
            """);

        var limit = as(plan, Limit.class);
        var agg = as(limit.child(), Aggregate.class);
        var aggregates = agg.aggregates();
        assertThat(aggregates, hasSize(3));
        Alias a = as(aggregates.get(0), Alias.class);
        assertEquals("c", a.name());
        Count c = as(a.child(), Count.class);
        FieldAttribute fa = as(c.field(), FieldAttribute.class);
        assertEquals("emp_no", fa.name());
        a = as(aggregates.get(1), Alias.class); // explicit reference to groupings is resolved
        assertEquals("b", a.name());
        Add add = as(a.child(), Add.class);
        Bucket bucket = as(add.left(), Bucket.class);
        fa = as(bucket.field(), FieldAttribute.class);
        assertEquals("hire_date", fa.name());
        Literal literal = as(bucket.buckets(), Literal.class);
        Literal oneYear = new Literal(EMPTY, Period.ofYears(1), DATE_PERIOD);
        assertEquals(oneYear, literal);
        literal = as(add.right(), Literal.class);
        assertEquals(oneYear, literal);
        ReferenceAttribute ra = as(aggregates.get(2), ReferenceAttribute.class); // reference in aggregates is resolved
        assertEquals("yr", ra.name());
        List<Expression> groupings = agg.groupings();
        assertEquals(1, groupings.size());
        a = as(groupings.get(0), Alias.class); // reference in groupings is resolved
        assertEquals("yr", ra.name());
        bucket = as(a.child(), Bucket.class);
        fa = as(bucket.field(), FieldAttribute.class);
        assertEquals("hire_date", fa.name());
        literal = as(bucket.buckets(), Literal.class);
        assertEquals(oneYear, literal);
    }

    public void testBucketWithIntervalInStringInGroupingReferencedInAggregation() {
        var plan = defaultMapping().query("""
            FROM test
            | STATS c = count(emp_no), b = yr + 1 year BY yr = BUCKET(hire_date, "1 year")
            """);

        var limit = as(plan, Limit.class);
        var agg = as(limit.child(), Aggregate.class);
        var aggregates = agg.aggregates();
        assertThat(aggregates, hasSize(3));
        Alias a = as(aggregates.get(0), Alias.class);
        assertEquals("c", a.name());
        Count c = as(a.child(), Count.class);
        FieldAttribute fa = as(c.field(), FieldAttribute.class);
        assertEquals("emp_no", fa.name());
        a = as(aggregates.get(1), Alias.class); // explicit reference to groupings is resolved
        assertEquals("b", a.name());
        Add add = as(a.child(), Add.class);
        ReferenceAttribute ra = as(add.left(), ReferenceAttribute.class);
        assertEquals("yr", ra.name());
        Literal oneYear = new Literal(EMPTY, Period.ofYears(1), DATE_PERIOD);
        Literal literal = as(add.right(), Literal.class);
        assertEquals(oneYear, literal);
        ra = as(aggregates.get(2), ReferenceAttribute.class); // reference in aggregates is resolved
        assertEquals("yr", ra.name());
        List<Expression> groupings = agg.groupings();
        assertEquals(1, groupings.size());
        a = as(groupings.get(0), Alias.class); // reference in groupings is resolved
        assertEquals("yr", ra.name());
        Bucket bucket = as(a.child(), Bucket.class);
        fa = as(bucket.field(), FieldAttribute.class);
        assertEquals("hire_date", fa.name());
        literal = as(bucket.buckets(), Literal.class);
        assertEquals(oneYear, literal);
    }

    public void testBucketInvalidNumberOfArguments() {
        basic().error("""
            FROM test | STATS c = COUNT(*) BY b = BUCKET(hire_date, {"include_empty_buckets": true})
            """, containsString("expects between two and four positional arguments"));
    }

    public void testBucketInvalidOption() {
        basic().error("""
            FROM test | STATS c = COUNT(*) BY b = BUCKET(hire_date, 1 year, {"invalid_option": 42})
            """, containsString("Invalid option [invalid_option]"));
        basic().error("""
            FROM test | STATS c = COUNT(*)
                        BY b = BUCKET(hire_date, 20, "1985-01-01T00:00:00Z", "1986-01-01T00:00:00Z", {"invalid_option": 42})
            """, containsString("Invalid option [invalid_option]"));
    }

    public void testBucketOptionInsertEmptyBuckets_twoPositionalArgs() {
        basic().error("""
            FROM test | STATS c = COUNT(*) BY b = BUCKET(hire_date, 1 year, {"include_empty_buckets": true})
            """, containsString("with [include_empty_buckets] requires a range, i.e. both a [from] and a [to] argument"));
    }

    public void testBucketOptionInsertEmptyBuckets_histogramsRejected() {
        analyzer().addIndex("exp_histo_sample", "exp_histo_sample-mappings.json").error("""
            FROM exp_histo_sample
            | STATS c = COUNT(*) BY b = BUCKET(responseTime, 10, 0, 100, {"include_empty_buckets": true})
            """, containsString("does not support option [include_empty_buckets] for [exponential_histogram] inputs"));
        analyzer().addIndex("tdigest_standard_index", "mapping-tdigest_standard_index.json").error("""
            FROM tdigest_standard_index
            | STATS c = COUNT(*) BY b = BUCKET(responseTime, 10, 0, 100, {"include_empty_buckets": true})
            """, containsString("does not support option [include_empty_buckets] for [tdigest] inputs"));
    }

    public void testProjectionForUnionTypeResolution() {
        LinkedHashMap<String, Set<String>> typesToIndices = new LinkedHashMap<>();
        typesToIndices.put("keyword", Set.of("union_index_1"));
        typesToIndices.put("integer", Set.of("union_index_2"));

        EsField idField = new InvalidMappedField("id", typesToIndices);
        EsField fooField = new EsField("foo", DataType.KEYWORD, Map.of(), true, EsField.TimeSeriesFieldType.NONE);

        EsIndex index = new EsIndex(
            "union_index*",
            Map.of("id", idField, "foo", fooField), // Updated mapping keys
            Map.of(
                "union_index_1",
                new IndexProperties(IndexMode.STANDARD, 0),
                "union_index_2",
                new IndexProperties(IndexMode.STANDARD, 0)
            ),
            Map.of(),
            Map.of()
        );
        IndexResolution resolution = IndexResolution.valid(index);

        String query = "FROM union_index* | KEEP id, foo | MV_EXPAND foo | EVAL id = id::keyword";
        LogicalPlan plan = analyzer().addIndex(resolution).query(query);

        Project project = as(plan, Project.class);
        Eval eval = as(project.child().children().getFirst(), Eval.class);
        FieldAttribute convertedFa = as(eval.output().get(1), FieldAttribute.class);

        // The synthetic field used for the conversion should be propagated through intermediate nodes (like MV_EXPAND) but ultimately
        // stripped from the final output, leaving only the aliased 'id' and 'foo'.
        verifyNameAndType(convertedFa.name(), convertedFa.dataType(), "$$id$converted_to$keyword", KEYWORD);

        eval.forEachDown(Project.class, p -> {
            if (p.inputSet().contains(convertedFa)) {
                assertTrue(p.outputSet().contains(convertedFa));
            }
        });

        var output = plan.output();
        assertThat(output, hasSize(2));

        var fooAttr = output.getFirst();
        var idAttr = output.getLast();
        assertThat(fooAttr.dataType(), equalTo(KEYWORD));
        assertThat(idAttr.dataType(), equalTo(KEYWORD));
        assertThat(idAttr.name(), equalTo("id"));
    }

    /** Name of the conflicted sub-field under test; must match the key in the parent's properties map. */
    private static final String CONFLICTED_SUBFIELD = "analyzed";

    public void testTypeConflictedMultifieldIsCleanedAfterAnalysis() {
        // A conflicted sub-field must be neutralized so its parent FieldAttribute is transportable.
        LinkedHashMap<String, Set<String>> typesToIndices = new LinkedHashMap<>();
        typesToIndices.put(KEYWORD.typeName(), Set.of("conflict-a"));
        typesToIndices.put(DataType.TEXT.typeName(), Set.of("conflict-b"));
        assertConflictedMultifieldIsCleaned(new InvalidMappedField(CONFLICTED_SUBFIELD, typesToIndices));
    }

    public void testTsRoleConflictedMultifieldIsCleanedAfterAnalysis() {
        // InvalidMappedRoleField is not a TypeConflictedField but also throws on transport, so it must be neutralized too.
        EsField cleanedParent = assertConflictedMultifieldIsCleaned(new InvalidMappedRoleField(CONFLICTED_SUBFIELD, "role conflict"));
        // The rebuilt parent keeps its keyword type so exact-match/sort still work.
        assertThat(cleanedParent, instanceOf(KeywordEsField.class));
    }

    private EsField assertConflictedMultifieldIsCleaned(EsField conflictedMultifield) {
        EsField parent = new KeywordEsField(
            "my_field",
            Map.of(CONFLICTED_SUBFIELD, conflictedMultifield),
            true,
            256,
            false,
            false,
            EsField.TimeSeriesFieldType.NONE
        );
        EsIndex index = new EsIndex(
            "conflict-*",
            Map.of("my_field", parent),
            Map.of("conflict-a", new IndexProperties(IndexMode.STANDARD, 0), "conflict-b", new IndexProperties(IndexMode.STANDARD, 0)),
            Map.of(),
            Map.of()
        );

        LogicalPlan plan = analyzer().addIndex(IndexResolution.valid(index)).query("FROM conflict-* | SORT my_field | LIMIT 2");

        List<FieldAttribute> parentAttributes = new ArrayList<>();
        plan.forEachExpressionDown(FieldAttribute.class, fieldAttribute -> {
            assertNoConflicts(fieldAttribute.field());
            if (fieldAttribute.name().equals("my_field")) {
                parentAttributes.add(fieldAttribute);
            }
        });
        assertFalse(parentAttributes.isEmpty());
        EsField cleanedParent = null;
        for (FieldAttribute parentAttribute : parentAttributes) {
            // The conflict is replaced by a transportable UnsupportedEsField, not dropped: the sub-field key stays.
            assertThat(parentAttribute.field().getProperties(), hasKey(CONFLICTED_SUBFIELD));
            assertThat(parentAttribute.field().getProperties().get(CONFLICTED_SUBFIELD), instanceOf(UnsupportedEsField.class));
            cleanedParent = parentAttribute.field();
        }
        return cleanedParent;
    }

    /** Asserts no coordinator-only conflict field ({@link TypeConflictedField} or {@link InvalidMappedRoleField}) survives anywhere. */
    private static void assertNoConflicts(EsField field) {
        assertThat(field, not(instanceOf(TypeConflictedField.class)));
        assertThat(field, not(instanceOf(InvalidMappedRoleField.class)));
        if (field.getProperties() != null) {
            field.getProperties().values().forEach(AnalyzerTests::assertNoConflicts);
        }
    }

    public void testTextFieldKeepsHealthySubfields() {
        // Healthy sub-fields are kept untouched - including a text field's exact keyword, which pushdown resolves on the data node.
        EsField exact = new KeywordEsField("keyword", Map.of(), true, 256, false, false, EsField.TimeSeriesFieldType.NONE);
        EsField normalized = new KeywordEsField("norm", Map.of(), true, 256, true, false, EsField.TimeSeriesFieldType.NONE);
        EsField message = new TextEsField(
            "message",
            new LinkedHashMap<>(Map.of("keyword", exact, "norm", normalized)),
            false,
            false,
            EsField.TimeSeriesFieldType.NONE
        );

        EsField parentField = shippedFieldAfterAnalysis("message", message, "FROM idx | SORT message | LIMIT 2");
        assertThat(parentField, instanceOf(TextEsField.class));
        assertThat(parentField.getProperties(), hasKey("keyword"));
        assertThat(parentField.getProperties(), hasKey("norm"));
        assertThat(parentField.getExactInfo().hasExact(), is(true));
    }

    public void testTextFieldWithConflictedExactSubfieldIsNeutralized() {
        // The only keyword sub-field is itself type-conflicted: neutralize it to a transportable UnsupportedEsField (no exact left).
        LinkedHashMap<String, Set<String>> typesToIndices = new LinkedHashMap<>();
        typesToIndices.put(KEYWORD.typeName(), Set.of("idx-a"));
        typesToIndices.put(DataType.LONG.typeName(), Set.of("idx-b"));
        EsField message = new TextEsField(
            "message",
            new LinkedHashMap<>(Map.of("keyword", new InvalidMappedField("keyword", typesToIndices))),
            false,
            false,
            EsField.TimeSeriesFieldType.NONE
        );

        EsField parentField = shippedFieldAfterAnalysis("message", message, "FROM idx | LIMIT 2");
        assertThat(parentField, instanceOf(TextEsField.class));
        assertThat(parentField.getProperties().get("keyword"), instanceOf(UnsupportedEsField.class));
        assertThat(parentField.getExactInfo().hasExact(), is(false));
    }

    public void testPunkFallbackStripsNestedConflictedSubfield() {
        // A potentially-unmapped field falls back to its mapped type; that mapped field's conflicted sub-field must be neutralized.
        LinkedHashMap<String, Set<String>> typesToIndices = new LinkedHashMap<>();
        typesToIndices.put(KEYWORD.typeName(), Set.of("idx-a"));
        typesToIndices.put(DataType.LONG.typeName(), Set.of("idx-b"));
        EsField mapped = new KeywordEsField(
            "val",
            new LinkedHashMap<>(Map.of("sub", new InvalidMappedField("sub", typesToIndices))),
            true,
            256,
            false,
            false,
            EsField.TimeSeriesFieldType.NONE
        );
        EsField punk = new PotentiallyUnmappedSingleTypeEsField(mapped, Set.of("idx-a"));

        EsField parentField = shippedFieldAfterAnalysis("val", punk, "FROM idx | LIMIT 2");
        // The mapped keyword type is kept (not the PUNK marker) and its conflicted sub-field is neutralized to unsupported.
        assertThat(parentField, instanceOf(KeywordEsField.class));
        assertThat(parentField.getProperties().get("sub"), instanceOf(UnsupportedEsField.class));
    }

    public void testConflictedSubfieldNestedTwoLevelsDeepIsCleaned() {
        // Not a reachable mapping shape today (https://github.com/elastic/elasticsearch/issues/144400 keeps multi-level sub-fields
        // from resolving under a proper field attribute), but the cleaner already recurses, so guard the >1-level case.
        LinkedHashMap<String, Set<String>> typesToIndices = new LinkedHashMap<>();
        typesToIndices.put(KEYWORD.typeName(), Set.of("idx-a"));
        typesToIndices.put(DataType.TEXT.typeName(), Set.of("idx-b"));
        EsField sub = new KeywordEsField(
            "sub",
            Map.of(CONFLICTED_SUBFIELD, new InvalidMappedField(CONFLICTED_SUBFIELD, typesToIndices)),
            true,
            256,
            false,
            false,
            EsField.TimeSeriesFieldType.NONE
        );
        EsField parent = new KeywordEsField("my_field", Map.of("sub", sub), true, 256, false, false, EsField.TimeSeriesFieldType.NONE);

        EsField parentField = shippedFieldAfterAnalysis("my_field", parent, "FROM idx | SORT my_field | LIMIT 2");
        EsField cleanedSub = parentField.getProperties().get("sub");
        assertThat(cleanedSub, instanceOf(KeywordEsField.class));
        assertThat(cleanedSub.getProperties().get(CONFLICTED_SUBFIELD), instanceOf(UnsupportedEsField.class));
    }

    public void testUnsupportedParentWithPropagatedSubfieldIsUntouched() {
        // Regression (FieldExtractorIT): an unsupported parent with a healthy/inherited sub-field must not be downgraded - it must
        // stay unsupported and keep its original types, otherwise it drops out of the Verifier and loses original_types.
        EsField raw = new UnsupportedEsField("raw", List.of("ip_range"), "ip_range", Map.of());
        EsField parent = new UnsupportedEsField("f", List.of("ip_range"), null, Map.of("raw", raw));
        EsIndex index = new EsIndex(
            "idx",
            Map.of("f", parent),
            Map.of("idx-a", new IndexProperties(IndexMode.STANDARD, 0)),
            Map.of(),
            Map.of()
        );

        LogicalPlan plan = analyzer().addIndex(IndexResolution.valid(index)).query("FROM idx | LIMIT 2");

        List<UnsupportedAttribute> found = new ArrayList<>();
        plan.forEachExpressionDown(UnsupportedAttribute.class, ua -> {
            if (ua.name().equals("f")) {
                found.add(ua);
            }
        });
        assertFalse("expected [f] to remain an UnsupportedAttribute", found.isEmpty());
        UnsupportedEsField cleaned = found.getLast().field();
        assertThat(cleaned.getOriginalTypes(), contains("ip_range"));
        assertThat(cleaned.getProperties(), hasKey("raw"));
    }

    /** Analyzes {@code query} over a single-field index and returns the last {@code fieldName} attribute's (cleaned) field. */
    private EsField shippedFieldAfterAnalysis(String fieldName, EsField field, String query) {
        EsIndex index = new EsIndex(
            "idx",
            Map.of(fieldName, field),
            Map.of("idx-a", new IndexProperties(IndexMode.STANDARD, 0), "idx-b", new IndexProperties(IndexMode.STANDARD, 0)),
            Map.of(),
            Map.of()
        );
        LogicalPlan plan = analyzer().addIndex(IndexResolution.valid(index)).query(query);

        List<EsField> found = new ArrayList<>();
        plan.forEachExpressionDown(FieldAttribute.class, fieldAttribute -> {
            assertNoConflicts(fieldAttribute.field());
            if (fieldAttribute.name().equals(fieldName)) {
                found.add(fieldAttribute.field());
            }
        });
        assertFalse("expected a [" + fieldName + "] field attribute", found.isEmpty());
        return found.get(found.size() - 1);
    }

    public void testWideOutputResolvesThroughNameIndex() {
        IndexResolution resolution = keywordFieldsIndex("wide", 200);

        String query = """
            FROM wide
            | WHERE f5 == "a"
            | SORT f10 ASC
            | KEEP f0, f5, f10, f199
            """;
        LogicalPlan plan = analyzer().addIndex(resolution).query(query);

        var output = plan.output();
        assertThat(Expressions.names(output), contains("f0", "f5", "f10", "f199"));
        for (Attribute a : output) {
            assertTrue(a + " should be resolved", a.resolved());
        }

        // Explicit DROP at the same scale resolves the removals through dropResolver's index path; the
        // four named columns are removed and every remaining column stays resolved.
        String dropQuery = "FROM wide | DROP f0, f5, f10, f199";
        LogicalPlan dropPlan = analyzer().addIndex(resolution).query(dropQuery);
        var dropOutput = dropPlan.output();
        assertThat(dropOutput, hasSize(196));
        assertThat(Expressions.names(dropOutput), not(hasItems("f0", "f5", "f10", "f199")));
        for (Attribute a : dropOutput) {
            assertTrue(a + " should be resolved", a.resolved());
        }

        // Unknown column at the same scale still errors through the shared no-match path, for both KEEP and DROP.
        String unknown = "FROM wide | KEEP does_not_exist";
        VerificationException e = expectThrows(VerificationException.class, () -> analyzer().addIndex(resolution).query(unknown));
        assertThat(e.getMessage(), containsString("Unknown column [does_not_exist]"));
        VerificationException dropError = expectThrows(
            VerificationException.class,
            () -> analyzer().addIndex(resolution).query("FROM wide | DROP does_not_exist")
        );
        assertThat(dropError.getMessage(), containsString("Unknown column [does_not_exist]"));
    }

    public void testWideAndNarrowOutputsResolveIdentically() {
        IndexResolution narrow = keywordFieldsIndex("narrow", 50);
        IndexResolution wide = keywordFieldsIndex("wide", 200);

        List<String> narrowKeep = Expressions.names(
            analyzer().addIndex(narrow).query("FROM narrow | WHERE f5 == \"a\" | SORT f10 ASC | KEEP f0, f5, f10, f40").output()
        );
        List<String> wideKeep = Expressions.names(
            analyzer().addIndex(wide).query("FROM wide | WHERE f5 == \"a\" | SORT f10 ASC | KEEP f0, f5, f10, f40").output()
        );
        assertThat(narrowKeep, contains("f0", "f5", "f10", "f40"));
        assertThat(wideKeep, equalTo(narrowKeep));

        List<String> narrowDrop = Expressions.names(analyzer().addIndex(narrow).query("FROM narrow | DROP f0, f5, f10, f40").output());
        List<String> wideDrop = Expressions.names(analyzer().addIndex(wide).query("FROM wide | DROP f0, f5, f10, f40").output());
        assertThat(narrowDrop, hasSize(46));
        assertThat(wideDrop, hasSize(196));
        for (int i = 0; i < 50; i++) {
            String f = "f" + i;
            assertThat(f + " parity", wideDrop.contains(f), equalTo(narrowDrop.contains(f)));
        }
    }

    public void testNameIndexThresholdBoundary() {
        IndexResolution atThreshold = keywordFieldsIndex("at_threshold", 128);
        IndexResolution overThreshold = keywordFieldsIndex("over_threshold", 129);

        List<String> atKeep = Expressions.names(
            analyzer().addIndex(atThreshold).query("FROM at_threshold | WHERE f1 == \"a\" | KEEP f0, f1, f127").output()
        );
        List<String> overKeep = Expressions.names(
            analyzer().addIndex(overThreshold).query("FROM over_threshold | WHERE f1 == \"a\" | KEEP f0, f1, f127").output()
        );
        assertThat(atKeep, contains("f0", "f1", "f127"));
        assertThat(overKeep, equalTo(atKeep));

        assertThat(analyzer().addIndex(atThreshold).query("FROM at_threshold | DROP f0").output(), hasSize(127));
        assertThat(analyzer().addIndex(overThreshold).query("FROM over_threshold | DROP f0").output(), hasSize(128));
    }

    public void testIndexAndScanPathsResolveIdenticallyGenerative() {
        int iterations = 100;
        for (int iter = 0; iter < iterations; iter++) {
            int width = randomIntBetween(1, 260);
            IndexResolution index = keywordFieldsIndex("gen", width);
            String query = randomResolutionQuery(width, randomInt(4) == 0);
            String indexPath = resolveToComparable(index, query, 0);
            String scanPath = resolveToComparable(index, query, Integer.MAX_VALUE);
            assertEquals("index vs scan path divergence for query:\n" + query, scanPath, indexPath);
        }
    }

    private String randomResolutionQuery(int width, boolean injectUnknown) {
        String known1 = "f" + randomIntBetween(0, width - 1);
        String known2 = "f" + randomIntBetween(0, width - 1);
        String known3 = "f" + randomIntBetween(0, width - 1);
        String absent = "f" + (width + randomIntBetween(1, 100)); // never present in the mapping
        StringBuilder q = new StringBuilder("FROM gen");
        q.append("\n| WHERE ").append(injectUnknown && randomBoolean() ? absent : known1).append(" == \"a\"");
        q.append("\n| SORT ").append(known2).append(" ASC");
        if (randomBoolean()) {
            q.append("\n| KEEP ").append(known1).append(", ").append(known3);
            if (injectUnknown) {
                q.append(", ").append(absent);
            }
        } else {
            q.append("\n| DROP ").append(known3);
            if (injectUnknown) {
                q.append(", ").append(absent);
            }
        }
        return q.toString();
    }

    private String resolveToComparable(IndexResolution index, String query, int threshold) {
        int previous = Analyzer.ResolveRefs.nameIndexThreshold;
        Analyzer.ResolveRefs.nameIndexThreshold = threshold;
        try {
            return "names=" + Expressions.names(analyzer().addIndex(index).query(query).output());
        } catch (VerificationException e) {
            return "error=" + e.getMessage();
        } finally {
            Analyzer.ResolveRefs.nameIndexThreshold = previous;
        }
    }

    public void testWideOutputUnknownColumnSuggestsSimilarThroughIndex() {
        IndexResolution wide = keywordFieldsIndex("wide", 200);

        VerificationException whereErr = expectThrows(
            VerificationException.class,
            () -> analyzer().addIndex(wide).query("FROM wide | WHERE f100x == \"a\"")
        );
        assertThat(whereErr.getMessage(), containsString("Unknown column [f100x]"));
        assertThat(whereErr.getMessage(), containsString("f100"));

        VerificationException keepErr = expectThrows(
            VerificationException.class,
            () -> analyzer().addIndex(wide).query("FROM wide | KEEP f100x")
        );
        assertThat(keepErr.getMessage(), containsString("Unknown column [f100x]"));
        assertThat(keepErr.getMessage(), containsString("f100"));
    }

    public void testWideKeepExactAndWildcardCombine() {
        IndexResolution wide = keywordFieldsIndex("wide", 200);
        LogicalPlan plan = analyzer().addIndex(wide).query("FROM wide | KEEP f5, f1*");
        List<String> names = Expressions.names(plan.output());
        assertThat(names, hasSize(112));
        assertThat(names, hasItems("f5", "f1", "f10", "f19", "f100", "f199"));
        assertThat(names, not(hasItem("f0")));
        for (Attribute a : plan.output()) {
            assertTrue(a + " should be resolved", a.resolved());
        }
    }

    public void testWideDropWildcardAndOverlap() {
        IndexResolution wide = keywordFieldsIndex("wide", 200);

        List<String> single = Expressions.names(analyzer().addIndex(wide).query("FROM wide | DROP f1*").output());
        assertThat(single, hasSize(89));
        assertThat(single, not(hasItems("f1", "f10", "f19", "f100", "f199")));
        assertThat(single, hasItems("f0", "f2", "f9"));

        List<String> overlap = Expressions.names(analyzer().addIndex(wide).query("FROM wide | DROP f1*, f1*").output());
        assertThat(overlap, equalTo(single));

        LogicalPlan mixedPlan = analyzer().addIndex(wide).query("FROM wide | DROP f0, f1*");
        List<String> mixed = Expressions.names(mixedPlan.output());
        assertThat(mixed, hasSize(88));
        assertThat(mixed, not(hasItems("f0", "f1", "f10", "f199")));
        for (Attribute a : mixedPlan.output()) {
            assertTrue(a + " should be resolved", a.resolved());
        }
    }

    public void testWideCustomMessageAttributeIsNotReResolvedToAmbiguity() {
        List<Attribute> attrs = new ArrayList<>();
        for (int i = 0; i < 129; i++) {
            String f = "f" + i;
            attrs.add(
                new FieldAttribute(Source.EMPTY, f, new EsField(f, DataType.KEYWORD, Map.of(), true, EsField.TimeSeriesFieldType.NONE))
            );
        }
        EsField dupField = new EsField("dup", DataType.KEYWORD, Map.of(), true, EsField.TimeSeriesFieldType.NONE);
        attrs.add(new FieldAttribute(Source.EMPTY, "dup", dupField));
        attrs.add(new FieldAttribute(Source.EMPTY, "dup", dupField));

        EsRelation relation = new EsRelation(
            Source.EMPTY,
            "wide",
            IndexMode.STANDARD,
            Map.of(),
            Map.of(),
            Map.of("wide", new IndexProperties(IndexMode.STANDARD, 0)),
            attrs
        );

        // A reference that already failed to resolve on an earlier pass (customMessage == true), matching the
        // duplicated name.
        String customMessage = "Unknown column [dup]";
        UnresolvedAttribute alreadyFailed = new UnresolvedAttribute(Source.EMPTY, "dup", customMessage);
        assertTrue(alreadyFailed.customMessage());
        Filter filter = new Filter(Source.EMPTY, relation, alreadyFailed);

        LogicalPlan resolved = new Analyzer.ResolveRefs().apply(filter, analyzer().buildContext());

        Filter resolvedFilter = as(resolved, Filter.class);
        UnresolvedAttribute condition = as(resolvedFilter.condition(), UnresolvedAttribute.class);
        assertTrue("custom message must be preserved, not re-resolved into an ambiguity error", condition.customMessage());
        assertThat(condition.unresolvedMessage(), equalTo(customMessage));
    }

    private static IndexResolution keywordFieldsIndex(String name, int fieldCount) {
        LinkedHashMap<String, EsField> mapping = new LinkedHashMap<>();
        for (int i = 0; i < fieldCount; i++) {
            String f = "f" + i;
            mapping.put(f, new EsField(f, DataType.KEYWORD, Map.of(), true, EsField.TimeSeriesFieldType.NONE));
        }
        return IndexResolution.valid(
            new EsIndex(name, mapping, Map.of(name, new IndexProperties(IndexMode.STANDARD, 0)), Map.of(), Map.of())
        );
    }

    public void testExplicitRetainOriginalFieldWithCast() {
        // Use the existing union index fixture (id has keyword/integer union types)
        LinkedHashMap<String, Set<String>> typesToIndices = new LinkedHashMap<>();
        typesToIndices.put("keyword", Set.of("test1"));
        typesToIndices.put("integer", Set.of("test2"));
        EsField idField = new InvalidMappedField("id", typesToIndices);
        EsIndex index = new EsIndex(
            "union_index*",
            Map.of("id", idField),
            Map.of("test1", new IndexProperties(IndexMode.STANDARD, 0), "test2", new IndexProperties(IndexMode.STANDARD, 0)),
            Map.of(),
            Map.of()
        );
        IndexResolution resolution = IndexResolution.valid(index);

        String query = """
            FROM union_index*
            | KEEP id
            | EVAL x = id::long
            """;
        LogicalPlan plan = analyzer().addIndex(resolution).query(query);

        Project topProject = as(plan, Project.class);
        var projections = topProject.projections();
        assertThat(projections, hasSize(2));
        assertThat(projections.get(0).name(), equalTo("id"));
        assertThat(projections.get(0).dataType(), equalTo(UNSUPPORTED));

        ReferenceAttribute xRef = as(projections.get(1), ReferenceAttribute.class);
        assertThat(xRef.name(), equalTo("x"));
        assertThat(xRef.dataType(), equalTo(LONG));

        Limit limit = as(topProject.child(), Limit.class);
        Eval eval = as(limit.child(), Eval.class);
        Alias xAlias = as(eval.fields().get(0), Alias.class);
        assertThat(xAlias.name(), equalTo("x"));
        FieldAttribute syntheticFieldAttr = as(xAlias.child(), FieldAttribute.class);
        assertThat(syntheticFieldAttr.name(), equalTo("$$id$converted_to$long"));
        assertThat(xRef, is(xAlias.toAttribute()));

        Project innerProject = as(eval.child(), Project.class);
        EsRelation relation = as(innerProject.child(), EsRelation.class);
        assertEquals("union_index*", relation.indexPattern());
        var relationOutput = relation.output();
        assertThat(relationOutput, hasSize(2));
        assertThat(relationOutput.get(0).name(), equalTo("id"));
        assertThat(relationOutput.get(0).dataType(), equalTo(UNSUPPORTED));
        var syntheticField = relationOutput.get(1);
        assertThat(syntheticField.name(), equalTo("$$id$converted_to$long"));
        assertThat(syntheticField.dataType(), equalTo(LONG));
        assertThat(syntheticFieldAttr.id(), equalTo(syntheticField.id()));
    }

    public void testFillNullAllFieldsSkipsUnionTypeSyntheticColumn() {
        assumeTrue("requires FILLNULL capability", EsqlCapabilities.Cap.FILLNULL.isEnabled());
        IndexResolution indexWithUnionTypedFields = indexWithDateDateNanosUnionType();
        for (String value : List.of("DEFAULT", "0", "\"z\"")) {
            String query = "FROM index* | FILLNULL " + value + " ON * | EVAL x = date_and_date_nanos::keyword";
            LogicalPlan plan = analyzer().addIndex(indexWithUnionTypedFields).query(query);
            assertThat(query, plan.resolved(), is(true));
            for (Attribute attribute : plan.output()) {
                assertThat("the synthetic union-type column must not reach the output: " + query, attribute.name(), not(startsWith("$$")));
            }
        }
    }

    public void testImplicitCastingForDateAndDateNanosFields() {
        IndexResolution indexWithUnionTypedFields = indexWithDateDateNanosUnionType();

        // Validate if a union typed field is cast to a type explicitly, implicit casting won't be applied again, and include some cases of
        // nested casting as well.
        LogicalPlan plan = analyzer().addIndex(indexWithUnionTypedFields).query("""
            FROM index*
            | Eval a = date_and_date_nanos, b = date_and_date_nanos::datetime, c = date_and_date_nanos::date_nanos,
                   d = date_and_date_nanos::datetime::datetime, e = date_and_date_nanos::datetime::date_nanos,
                   f = date_and_date_nanos::date_nanos::datetime, g = date_and_date_nanos::date_nanos::date_nanos,
                   h = date_and_date_nanos::datetime::long, i = date_and_date_nanos::date_nanos::long,
                   j = date_and_date_nanos::long::datetime, k = date_and_date_nanos::long::date_nanos
            """);

        Project project = as(plan, Project.class);
        List<? extends NamedExpression> projections = project.projections();
        assertEquals(13, projections.size());
        // implicit casting
        FieldAttribute fa = as(projections.get(0), FieldAttribute.class);
        verifyNameAndTypeAndMultiTypeEsField(fa.name(), fa.dataType(), "date_and_date_nanos", DATE_NANOS, fa);
        // long is not cast to date_nanos
        UnsupportedAttribute ua = as(projections.get(1), UnsupportedAttribute.class);
        verifyNameAndType(ua.name(), ua.dataType(), "date_and_date_nanos_and_long", UNSUPPORTED);
        // implicit casting
        ReferenceAttribute ra = as(projections.get(2), ReferenceAttribute.class);
        verifyNameAndType(ra.name(), ra.dataType(), "a", DATE_NANOS);
        // explicit casting
        ra = as(projections.get(3), ReferenceAttribute.class);
        verifyNameAndType(ra.name(), ra.dataType(), "b", DATETIME);
        ra = as(projections.get(4), ReferenceAttribute.class);
        verifyNameAndType(ra.name(), ra.dataType(), "c", DATE_NANOS);
        ra = as(projections.get(5), ReferenceAttribute.class);
        verifyNameAndType(ra.name(), ra.dataType(), "d", DATETIME);
        ra = as(projections.get(6), ReferenceAttribute.class);
        verifyNameAndType(ra.name(), ra.dataType(), "e", DATE_NANOS);
        ra = as(projections.get(7), ReferenceAttribute.class);
        verifyNameAndType(ra.name(), ra.dataType(), "f", DATETIME);
        ra = as(projections.get(8), ReferenceAttribute.class);
        verifyNameAndType(ra.name(), ra.dataType(), "g", DATE_NANOS);
        ra = as(projections.get(9), ReferenceAttribute.class);
        verifyNameAndType(ra.name(), ra.dataType(), "h", LONG);
        ra = as(projections.get(10), ReferenceAttribute.class);
        verifyNameAndType(ra.name(), ra.dataType(), "i", LONG);
        ra = as(projections.get(11), ReferenceAttribute.class);
        verifyNameAndType(ra.name(), ra.dataType(), "j", DATETIME);
        ra = as(projections.get(12), ReferenceAttribute.class);
        verifyNameAndType(ra.name(), ra.dataType(), "k", DATE_NANOS);

        Limit limit = as(project.child(), Limit.class);
        // original Eval coded in the query
        Eval eval = as(limit.child(), Eval.class);
        List<Alias> aliases = eval.fields();
        assertEquals(11, aliases.size());
        // implicit casting
        Alias a = aliases.get(0); // a = date_and_date_nanos
        verifyNameAndTypeAndMultiTypeEsField(a.name(), a.dataType(), "a", DATE_NANOS, a.child());
        // explicit casting
        a = aliases.get(1); // b = date_and_date_nanos::datetime
        verifyNameAndTypeAndMultiTypeEsField(a.name(), a.dataType(), "b", DATETIME, a.child());
        a = aliases.get(2); // c = date_and_date_nanos::date_nanos
        verifyNameAndTypeAndMultiTypeEsField(a.name(), a.dataType(), "c", DATE_NANOS, a.child());
        a = aliases.get(3); // d = date_and_date_nanos::datetime::datetime
        verifyNameAndType(a.name(), a.dataType(), "d", DATETIME);
        ToDatetime toDatetime = as(a.child(), ToDatetime.class);
        fa = as(toDatetime.field(), FieldAttribute.class);
        verifyNameAndTypeAndMultiTypeEsField(
            fa.name(),
            fa.dataType(),
            "$$date_and_date_nanos$converted_to$datetime",
            DATETIME,
            toDatetime.field()
        );
        a = aliases.get(4); // e = date_and_date_nanos::datetime::date_nanos
        verifyNameAndType(a.name(), a.dataType(), "e", DATE_NANOS);
        ToDateNanos toDateNanos = as(a.child(), ToDateNanos.class);
        fa = as(toDateNanos.field(), FieldAttribute.class);
        verifyNameAndTypeAndMultiTypeEsField(
            fa.name(),
            fa.dataType(),
            "$$date_and_date_nanos$converted_to$datetime",
            DATETIME,
            toDateNanos.field()
        );
        a = aliases.get(5); // f = date_and_date_nanos::date_nanos::datetime
        verifyNameAndType(a.name(), a.dataType(), "f", DATETIME);
        toDatetime = as(a.child(), ToDatetime.class);
        fa = as(toDatetime.field(), FieldAttribute.class);
        verifyNameAndTypeAndMultiTypeEsField(fa.name(), fa.dataType(), "$$date_and_date_nanos$converted_to$date_nanos", DATE_NANOS, fa);
        a = aliases.get(6); // g = date_and_date_nanos::date_nanos::date_nanos
        verifyNameAndType(a.name(), a.dataType(), "g", DATE_NANOS);
        toDateNanos = as(a.child(), ToDateNanos.class);
        fa = as(toDateNanos.field(), FieldAttribute.class);
        verifyNameAndTypeAndMultiTypeEsField(fa.name(), fa.dataType(), "$$date_and_date_nanos$converted_to$date_nanos", DATE_NANOS, fa);
        a = aliases.get(7); // h = date_and_date_nanos::datetime::long
        verifyNameAndType(a.name(), a.dataType(), "h", LONG);
        ToLong toLong = as(a.child(), ToLong.class);
        fa = as(toLong.field(), FieldAttribute.class);
        verifyNameAndTypeAndMultiTypeEsField(fa.name(), fa.dataType(), "$$date_and_date_nanos$converted_to$datetime", DATETIME, fa);
        a = aliases.get(8); // i = date_and_date_nanos::date_nanos::long
        verifyNameAndType(a.name(), a.dataType(), "i", LONG);
        toLong = as(a.child(), ToLong.class);
        fa = as(toLong.field(), FieldAttribute.class);
        verifyNameAndTypeAndMultiTypeEsField(fa.name(), fa.dataType(), "$$date_and_date_nanos$converted_to$date_nanos", DATE_NANOS, fa);
        a = aliases.get(9); // j = date_and_date_nanos::long::datetime
        verifyNameAndType(a.name(), a.dataType(), "j", DATETIME);
        toDatetime = as(a.child(), ToDatetime.class);
        fa = as(toDatetime.field(), FieldAttribute.class);
        verifyNameAndTypeAndMultiTypeEsField(fa.name(), fa.dataType(), "$$date_and_date_nanos$converted_to$long", LONG, fa);
        a = aliases.get(10); // k = date_and_date_nanos::long::date_nanos
        verifyNameAndType(a.name(), a.dataType(), "k", DATE_NANOS);
        toDateNanos = as(a.child(), ToDateNanos.class);
        fa = as(toDateNanos.field(), FieldAttribute.class);
        verifyNameAndTypeAndMultiTypeEsField(fa.name(), fa.dataType(), "$$date_and_date_nanos$converted_to$long", LONG, fa);
        EsRelation esRelation = as(eval.child(), EsRelation.class);
        assertEquals("index*", esRelation.indexPattern());
    }

    /**
     * Reproducer for #150375.
     */
    public void testExplicitCastOfDateAndDateNanosUnionToIncompatibleType() {
        IndexResolution index = indexWithDateDateNanosUnionType();
        if (minimumVersion.supports(ConvertFunction.LENIENT_CAST)) {
            // The types the cast doesn't accept are null, and the query warns about them.
            assertTrue(
                analyzer().addIndex(index).query("FROM index* | EVAL x = date_and_date_nanos::double | KEEP x | LIMIT 1").resolved()
            );
            assertWarnings(
                "Field [date_and_date_nanos] of type [date_nanos] cannot be converted to [DOUBLE] and will be null where it has that type."
            );
            assertTrue(analyzer().addIndex(index).query("FROM index* | EVAL x = date_and_date_nanos::ip | KEEP x | LIMIT 1").resolved());
            assertWarnings(
                "Field [date_and_date_nanos] of type [datetime] cannot be converted to [IP] and will be null where it has that type.",
                "Field [date_and_date_nanos] of type [date_nanos] cannot be converted to [IP] and will be null where it has that type."
            );
            return;
        }
        analyzer().addIndex(index)
            .error(
                "FROM index* | EVAL x = date_and_date_nanos::double",
                containsString("Mapped types [date_nanos] of [date_and_date_nanos] cannot be accepted in [date_and_date_nanos::double]")
            );
        analyzer().addIndex(index)
            .error(
                "FROM index* | EVAL x = date_and_date_nanos::ip",
                containsString(
                    "Mapped types [date_nanos, datetime] of [date_and_date_nanos] cannot be accepted in [date_and_date_nanos::ip]"
                )
            );
    }

    // With two groupings of the same name the last wins, so the aggregates refer to it and not to the first (#165753).
    public void testGroupingTwiceByTheSameNameResolvesToTheLast() {
        var plan = defaultMapping().query("from test | stats y = count(x) by x = emp_no, x = languages");
        Aggregate aggregate = plan.collect(Aggregate.class).getFirst();
        NameId last = as(aggregate.groupings().get(1), Alias.class).id();
        // Only the references inside y: STATS adds an output reference for each grouping, which would satisfy a check over all of them.
        Alias y = as(aggregate.aggregates().stream().filter(a -> a.name().equals("y")).findFirst().orElseThrow(), Alias.class);
        List<NameId> referenced = new ArrayList<>();
        y.child().forEachDown(ReferenceAttribute.class, reference -> referenced.add(reference.id()));
        assertThat(referenced.isEmpty(), is(false));
        assertThat(referenced, everyItem(equalTo(last)));
    }

    public void testGroupingOverridesInStats() {
        defaultMapping().error("""
            from test
            | stats MIN(salary) BY x = languages, x = x + 1
            """, containsString("Found 1 problem\n" + "line 2:43: Unknown column [x]"));
    }

    public void testGroupingOverridesInInlineStats() {
        assumeTrue("INLINE STATS required", EsqlCapabilities.Cap.INLINE_STATS.isEnabled());
        defaultMapping().error("""
            from test
            | inline stats MIN(salary) BY x = languages, x = x + 1
            """, containsString("Found 1 problem\n" + "line 2:50: Unknown column [x]"));
    }

    /**
     * An {@code INLINE STATS} has each grouping with a name of its own a second time, in its aggregates. That copy is the grouping,
     * so a name in it is a column of the input, also when the grouping has that name, and whatever the type of the grouping.
     */
    public void testInlineStatsGroupingWithTheNameOfAColumnItReads() {
        for (String grouping : List.of(
            "emp_no = emp_no + 1",
            "first_name = LENGTH(first_name)",
            "salary = emp_no > salary",
            "first_name = CONCAT(first_name, last_name), last_name = CONCAT(last_name, first_name)",
            "emp_no = emp_no + 1, emp_no = emp_no + 2"
        )) {
            String query = "FROM test | INLINE STATS c = COUNT(*), m = MAX(languages) BY " + grouping + " | SORT languages | KEEP c";
            LogicalPlan plan = defaultMapping().query(query);
            Aggregate aggregate = as(plan.collect(InlineStats.class).getFirst().child(), Aggregate.class);
            List<? extends NamedExpression> copies = aggregate.aggregates().subList(2, aggregate.aggregates().size());
            assertThat(query, copies, equalTo(aggregate.groupings()));
            for (Expression g : aggregate.groupings()) {
                for (Attribute read : g.references()) {
                    assertThat(query, read, instanceOf(FieldAttribute.class));
                }
            }
        }
    }

    /**
     * The same in a branch: of a FORK, in a subquery and in the body of a view. Their outputs are aligned by name and type, which
     * needs the grouping, and its copy in the aggregates, to be resolved.
     */
    public void testInlineStatsGroupingWithTheNameOfAColumnItReadsInBranches() {
        String inlineStats = "INLINE STATS c = COUNT(*) BY first_name = LENGTH(first_name)";
        for (String query : List.of(
            "FROM test | FORK (WHERE emp_no > 10020 | " + inlineStats + ") (WHERE emp_no <= 10003 | " + inlineStats + ")",
            "FROM test, (FROM test | " + inlineStats + " | RENAME first_name AS len) | KEEP emp_no, first_name, len, c",
            "FROM v | SORT emp_no | KEEP emp_no, first_name, c"
        )) {
            LogicalPlan plan = defaultMapping().addView("v", "FROM test | " + inlineStats).query(query);
            List<InlineStats> found = plan.collect(InlineStats.class);
            assertThat(query, found.isEmpty(), is(false));
            for (InlineStats inline : found) {
                Aggregate aggregate = as(inline.child(), Aggregate.class);
                assertThat(query, aggregate.aggregates().getLast(), equalTo(aggregate.groupings().getFirst()));
                assertThat(query, aggregate.output().getLast().dataType(), equalTo(DataType.INTEGER));
            }
        }
    }

    /**
     * A FORK branch whose grouping has another type than the column of its name, which the other branch outputs, fails for
     * INLINE STATS like it does for STATS.
     */
    public void testForkBranchWithGroupingOfAnotherTypeThanTheColumnOfItsName() {
        for (String command : List.of("STATS", "INLINE STATS")) {
            defaultMapping().error(
                "FROM test | FORK (WHERE emp_no > 10020 | "
                    + command
                    + " c = COUNT(*) BY first_name = LENGTH(first_name)) (WHERE emp_no <= 10003)",
                containsString("Column [first_name] has conflicting data types in FORK branches: [KEYWORD] and [INTEGER]")
            );
        }
    }

    public void testInlineStatsStats() {
        assumeTrue("INLINE STATS required", EsqlCapabilities.Cap.INLINE_STATS.isEnabled());
        defaultMapping().error("""
            from test
            | inline stats stats
            """, containsString("Found 1 problem\n" + "line 2:16: Unknown column [stats]"));
        // TODO: drop after next minor release
        defaultMapping().error("""
            from test
            | inlinestats stats
            """, containsString("Found 1 problem\n" + "line 2:15: Unknown column [stats]"));
    }

    public void testTBucketAutoBucketingWithTimestampBounds() {
        Instant start = Instant.parse("2024-01-01T00:00:00Z");
        Instant end = Instant.parse("2024-01-02T00:00:00Z");
        var bounds = new QueryDslTimestampBoundsExtractor.TimestampBounds(start, end);
        LogicalPlan plan = sampleData().timestampBounds(bounds).query("FROM sample_data | STATS count = COUNT() BY bucket = TBUCKET(100)");

        Limit limit = as(plan, Limit.class);
        Aggregate agg = as(limit.child(), Aggregate.class);

        List<Expression> groupings = agg.groupings();
        assertEquals(1, groupings.size());
        Alias a = as(groupings.get(0), Alias.class);
        TBucket tbucket = as(a.child(), TBucket.class);
        assertFalse(tbucket.needsTimestampBounds());
        assertNotNull(tbucket.from());
        assertNotNull(tbucket.to());
        FieldAttribute fa = as(tbucket.timestamp(), FieldAttribute.class);
        assertEquals("@timestamp", fa.name());
        Literal fromLiteral = as(tbucket.from(), Literal.class);
        assertEquals(start.toEpochMilli(), fromLiteral.value());
        Literal toLiteral = as(tbucket.to(), Literal.class);
        assertEquals(end.toEpochMilli(), toLiteral.value());
    }

    public void testTBucketTsWithoutBoundsFailsVerification() {
        // Regression test for https://github.com/elastic/elasticsearch/issues/159602:
        // translation runs before verification, so missing bounds must surface as a
        // VerificationException, not a crash on the surrogate invariant.
        k8s().error(
            "TS k8s | STATS SUM(RATE(network.total_bytes_in)) BY TBUCKET(100) | LIMIT 0",
            containsString("numeric bucket count in [TBUCKET(100)] requires [from] and [to] parameters")
        );
    }

    public void testTBucketTsDurationWithoutBoundsSucceeds() {
        // Duration form needs no bounds: translation must run, not bail out.
        LogicalPlan plan = k8s().query("TS k8s | STATS s = SUM(RATE(network.total_bytes_in)) BY b = TBUCKET(1 hour)");
        assertEquals(List.of("s", "b"), Expressions.names(plan.output()));
        var tsAggs = plan.collect(TimeSeriesAggregate.class);
        assertFalse(tsAggs.isEmpty());
        assertNotNull(tsAggs.get(0).timeBucket());
    }

    public void testTBucketWithDatePeriodInBothAggregationAndGrouping() {
        LogicalPlan plan = sampleData().query("""
            FROM sample_data
            | STATS min = MIN(@timestamp), max = MAX(@timestamp) BY bucket = TBUCKET(1 week)
            | SORT min
            """);

        Limit limit = as(plan, Limit.class);
        OrderBy orderBy = as(limit.child(), OrderBy.class);
        Aggregate agg = as(orderBy.child(), Aggregate.class);

        List<? extends NamedExpression> aggregates = agg.aggregates();
        assertThat(aggregates, hasSize(3));
        Alias a = as(aggregates.get(0), Alias.class);
        assertEquals("min", a.name());
        Min min = as(a.child(), Min.class);
        FieldAttribute fa = as(min.field(), FieldAttribute.class);
        assertEquals("@timestamp", fa.name());
        a = as(aggregates.get(1), Alias.class);
        assertEquals("max", a.name());
        Max max = as(a.child(), Max.class);
        fa = as(max.field(), FieldAttribute.class);
        assertEquals("@timestamp", fa.name());
        ReferenceAttribute ra = as(aggregates.get(2), ReferenceAttribute.class);
        assertEquals("bucket", ra.name());

        List<Expression> groupings = agg.groupings();
        assertEquals(1, groupings.size());
        a = as(groupings.get(0), Alias.class); // reference in groupings is resolved
        TBucket tbucket = as(a.child(), TBucket.class);
        fa = as(tbucket.timestamp(), FieldAttribute.class);
        assertEquals("@timestamp", fa.name());
        Literal literal = as(tbucket.buckets(), Literal.class);
        Literal oneWeek = new Literal(EMPTY, Period.ofWeeks(1), DATE_PERIOD);
        assertEquals(oneWeek, literal);
    }

    private void verifyNameAndType(String actualName, DataType actualType, String expectedName, DataType expectedType) {
        assertEquals(expectedName, actualName);
        assertEquals(expectedType, actualType);
    }

    public void testImplicitCastingForAggregateMetricDouble() {
        assumeTrue(
            "aggregate metric double implicit casting must be available",
            EsqlCapabilities.Cap.AGGREGATE_METRIC_DOUBLE_V0.isEnabled()
        );
        Map<String, EsField> mapping = Map.of(
            "@timestamp",
            new EsField("@timestamp", DATETIME, Map.of(), true, EsField.TimeSeriesFieldType.NONE),
            "cluster",
            new EsField("cluster", KEYWORD, Map.of(), true, EsField.TimeSeriesFieldType.DIMENSION),
            "metric_field",
            new InvalidMappedField("metric_field", Map.of("aggregate_metric_double", Set.of("k8s-downsampled"), "double", Set.of("k8s")))
        );

        var esIndex = new EsIndex(
            "k8s,k8s-downsampled",
            mapping,
            Map.of("k8s", new IndexProperties(IndexMode.TIME_SERIES, 0), "k8s-downsampled", new IndexProperties(IndexMode.TIME_SERIES, 0)),
            Map.of(),
            Map.of()
        );
        var testAnalyzer = analyzer().addIndex(esIndex);
        var stddevPlan = testAnalyzer.query("""
            from k8s,k8s-downsampled | stats std_dev = std_dev(metric_field)
            """);
        assertProjection(stddevPlan, "std_dev");

        var plan = testAnalyzer.query("""
            from k8s,k8s-downsampled | stats max = max(metric_field),
            avg = avg(metric_field),
            sum = sum(metric_field),
            min = min(metric_field),
            count = count(metric_field)
            """);
        assertProjection(plan, "max", "avg", "sum", "min", "count");

        var plan2 = testAnalyzer.query("""
            TS k8s,k8s-downsampled | stats s1 = sum(sum_over_time(metric_field)),
            s2 = sum(avg_over_time(metric_field)),
            min = min(max_over_time(metric_field)),
            count = count(count_over_time(metric_field)),
            avg = avg(min_over_time(metric_field))
            by cluster, time_bucket = bucket(@timestamp,1minute)
            """);
        assertProjection(plan2, "s1", "s2", "min", "count", "avg", "cluster", "time_bucket");
    }

    public void testToGaugeStrippedOnAggregateMetricDoubleAndGaugeUnion() {
        assumeTrue("to_gauge must be available", EsqlCapabilities.Cap.TO_GAUGE.isEnabled());
        assumeTrue(
            "aggregate metric double implicit casting must be available",
            EsqlCapabilities.Cap.AGGREGATE_METRIC_DOUBLE_V0.isEnabled()
        );
        Map<String, EsField> mapping = Map.of(
            "@timestamp",
            new EsField("@timestamp", DATETIME, Map.of(), true, EsField.TimeSeriesFieldType.NONE),
            "network.eth0.rx",
            new InvalidMappedField(
                "network.eth0.rx",
                Map.of("aggregate_metric_double", Set.of("k8s-downsampled"), "integer", Set.of("k8s"))
            )
        );

        var esIndex = new EsIndex(
            "k8s,k8s-downsampled",
            mapping,
            Map.of("k8s", new IndexProperties(IndexMode.TIME_SERIES, 0), "k8s-downsampled", new IndexProperties(IndexMode.TIME_SERIES, 0)),
            Map.of(),
            Map.of()
        );
        var testAnalyzer = analyzer().addIndex(esIndex);
        var plan = testAnalyzer.query("""
            TS k8s,k8s-downsampled | stats bytes = sum(avg_over_time(network.eth0.rx::gauge)) by time_bucket = bucket(@timestamp, 1minute)
            """);
        assertProjection(plan, "bytes", "time_bucket");
    }

    public void testCountWithForkWithNoFields() {
        for (String count : List.of("count()", "count(*)", "count(1)")) {
            String query = LoggerMessageFormat.format(null, """
                FROM no_fields_index
                | FORK (WHERE 1 == 1) (WHERE 2 == 2)
                | STATS {}
                """, count);
            var plan = basic().addNoFieldsIndex().query(query);
            plan = aligned(plan);

            Limit limit = as(plan, Limit.class);
            Aggregate aggregate = as(limit.child(), Aggregate.class);
            Fork fork = as(aggregate.child(), Fork.class);
            assertEquals(1, fork.output().size());
            assertEquals(2, fork.children().size());

            for (int i = 0; i < 2; i++) {
                Project project = as(fork.children().get(i), Project.class);
                assertEquals(1, project.projections().size());
                ReferenceAttribute referenceAttribute = as(project.projections().getFirst(), ReferenceAttribute.class);
                assertEquals("_fork", referenceAttribute.name());
                Eval eval = as(project.child(), Eval.class);
                Filter filter = as(eval.child(), Filter.class);
                EsRelation relation = as(filter.child(), EsRelation.class);
                assertEquals("no_fields_index", relation.indexPattern());
            }
        }
    }

    public void testCountWithForkWithEmptyIndex() {
        for (String count : List.of("count()", "count(*)", "count(1)")) {
            String query = LoggerMessageFormat.format(null, """
                FROM empty_index
                | FORK (WHERE 1 == 1) (WHERE 2 == 2)
                | STATS {}
                """, count);
            var plan = basic().addEmptyIndex().query(query);
            plan = aligned(plan);

            Limit limit = as(plan, Limit.class);
            Aggregate aggregate = as(limit.child(), Aggregate.class);
            Fork fork = as(aggregate.child(), Fork.class);
            assertEquals(1, fork.output().size());
            assertEquals(2, fork.children().size());

            for (int i = 0; i < 2; i++) {
                Project project = as(fork.children().get(i), Project.class);
                assertEquals(1, project.projections().size());
                ReferenceAttribute referenceAttribute = as(project.projections().getFirst(), ReferenceAttribute.class);
                assertEquals("_fork", referenceAttribute.name());
                Eval eval = as(project.child(), Eval.class);
                Filter filter = as(eval.child(), Filter.class);
                EsRelation relation = as(filter.child(), EsRelation.class);
                assertEquals("empty_index", relation.indexPattern());
            }
        }
    }

    public void testLookupJoinOnFieldNotAnywhereElse() {
        assumeTrue(
            "requires LOOKUP JOIN ON boolean expression capability",
            EsqlCapabilities.Cap.LOOKUP_JOIN_WITH_FULL_TEXT_FUNCTION_BUGFIX.isEnabled()
        );

        LogicalPlan analyzedPlan = defaultMapping().addLanguagesLookup()
            .minimumTransportVersion(Analyzer.ESQL_LOOKUP_JOIN_FULL_TEXT_FUNCTION)
            .query(
                "FROM test | LOOKUP JOIN languages_lookup "
                    + "ON languages == language_code AND MATCH(language_name, \"English\")"
                    + "| KEEP languages"
            );

        Limit limit = as(analyzedPlan, Limit.class);
        assertThat(limit.limit(), instanceOf(Literal.class));
        assertEquals(1000, as(limit.limit(), Literal.class).value());

        Project project = as(limit.child(), Project.class);
        assertEquals(1, project.projections().size());

        LookupJoin lookupJoin = as(project.child(), LookupJoin.class);

        // Verify join condition contains MATCH function
        assertThat(lookupJoin.config().joinOnConditions(), notNullValue());
        Expression joinCondition = lookupJoin.config().joinOnConditions();
        // Check that the join condition contains a MATCH function (it should be an AND expression)
        assertThat(joinCondition.toString(), containsString("MATCH"));

        // Verify left relation is test index
        EsRelation leftRelation = as(lookupJoin.left(), EsRelation.class);
        assertEquals("test", leftRelation.indexPattern());

        // Verify right relation is languages_lookup with LOOKUP mode
        EsRelation rightRelation = as(lookupJoin.right(), EsRelation.class);
        assertEquals("languages_lookup", rightRelation.indexPattern());
        assertEquals(IndexMode.LOOKUP, rightRelation.indexMode());
    }

    public void testLikeParameters() {
        if (EsqlCapabilities.Cap.LIKE_PARAMETER_SUPPORT.isEnabled()) {
            var anonymous_plan = basic().query(
                "from test | where first_name like ?",
                new QueryParams(List.of(paramAsConstant(null, "Anna*")))
            );
            var limit = as(anonymous_plan, Limit.class);
            var filter = as(limit.child(), Filter.class);
            WildcardLike like = as(filter.condition(), WildcardLike.class);
            assertEquals("Anna*", like.pattern().pattern());
        }
    }

    public void testLikeListParameters() {
        if (EsqlCapabilities.Cap.LIKE_PARAMETER_SUPPORT.isEnabled()) {
            var positional_plan = basic().query(
                "from test | where first_name like (?1, ?2)",
                new QueryParams(List.of(paramAsConstant(null, "Anna*"), paramAsConstant(null, "Chris*")))
            );
            var limit = as(positional_plan, Limit.class);
            var filter = as(limit.child(), Filter.class);
            var likelist = as(filter.condition(), WildcardLikeList.class);
            var patternlist = as(likelist.pattern(), WildcardPatternList.class);
            assertEquals("(\"Anna*\", \"Chris*\")", patternlist.pattern());
        }
    }

    public void testRLikeParameters() {
        if (EsqlCapabilities.Cap.LIKE_PARAMETER_SUPPORT.isEnabled()) {
            var named_plan = basic().query(
                "from test | where first_name rlike ?pattern",
                new QueryParams(List.of(paramAsConstant("pattern", "Anna*")))
            );
            var limit = as(named_plan, Limit.class);
            var filter = as(limit.child(), Filter.class);
            RLike rlike = as(filter.condition(), RLike.class);
            assertEquals("Anna*", rlike.pattern().pattern());
        }
    }

    public void testRLikeListParameters() {
        if (EsqlCapabilities.Cap.LIKE_PARAMETER_SUPPORT.isEnabled()) {
            var named_plan = basic().query(
                "from test | where first_name rlike (?p1, ?p2)",
                new QueryParams(List.of(paramAsConstant("p1", "Anna*"), paramAsConstant("p2", "Chris*")))
            );
            var limit = as(named_plan, Limit.class);
            var filter = as(limit.child(), Filter.class);
            RLikeList rlikelist = as(filter.condition(), RLikeList.class);
            RLikePatternList patternlist = as(rlikelist.pattern(), RLikePatternList.class);
            assertEquals("(\"Anna*\", \"Chris*\")", patternlist.pattern());
        }
    }

    /**
     * After analysis (before optimization), a constant-expression LIKE pattern remains as
     * DeferredRegexExpression. The optimizer's ConstantFolding + ReplaceDeferredRegex rule
     * converts it to a concrete WildcardLike; see OptimizerVerificationTests.
     */
    public void testLikeConstantExpressionRemainsUnresolvedAfterAnalysis() {
        assumeTrue("requires like_rlike_constant_expression", EsqlCapabilities.Cap.LIKE_RLIKE_CONSTANT_EXPRESSION.isEnabled());
        var plan = basic().query("from test | where first_name like concat(\"Anna\", \"*\")");
        var limit = as(plan, Limit.class);
        var filter = as(limit.child(), Filter.class);
        DeferredRegexExpression expr = as(filter.condition(), DeferredRegexExpression.class);
        assertEquals(DeferredRegexExpression.Variant.LIKE, expr.variant());
    }

    /**
     * Same as {@link #testLikeConstantExpressionRemainsUnresolvedAfterAnalysis} for RLIKE.
     */
    public void testRLikeConstantExpressionRemainsUnresolvedAfterAnalysis() {
        assumeTrue("requires like_rlike_constant_expression", EsqlCapabilities.Cap.LIKE_RLIKE_CONSTANT_EXPRESSION.isEnabled());
        var plan = basic().query("from test | where first_name rlike concat(\"Anna\", \".*\")");
        var limit = as(plan, Limit.class);
        var filter = as(limit.child(), Filter.class);
        DeferredRegexExpression expr = as(filter.condition(), DeferredRegexExpression.class);
        assertEquals(DeferredRegexExpression.Variant.RLIKE, expr.variant());
    }

    /**
     * A non-foldable pattern (field reference) passes analysis; the "must be a constant" error
     * is raised by post-optimization verification. See OptimizerVerificationTests.
     */
    public void testLikeNonFoldableExpressionPassesAnalysis() {
        assumeTrue("requires like_rlike_constant_expression", EsqlCapabilities.Cap.LIKE_RLIKE_CONSTANT_EXPRESSION.isEnabled());
        var plan = basic().query("from test | where first_name like last_name");
        var limit = as(plan, Limit.class);
        var filter = as(limit.child(), Filter.class);
        as(filter.condition(), DeferredRegexExpression.class);
    }

    /**
     * Same as {@link #testLikeNonFoldableExpressionPassesAnalysis} for RLIKE.
     */
    public void testRLikeNonFoldableExpressionPassesAnalysis() {
        assumeTrue("requires like_rlike_constant_expression", EsqlCapabilities.Cap.LIKE_RLIKE_CONSTANT_EXPRESSION.isEnabled());
        var plan = basic().query("from test | where first_name rlike last_name");
        var limit = as(plan, Limit.class);
        var filter = as(limit.child(), Filter.class);
        as(filter.condition(), DeferredRegexExpression.class);
    }

    /**
     * A foldable integer pattern passes analysis; the type error is raised at post-optimization
     * verification. See OptimizerVerificationTests.
     */
    public void testLikeWrongTypeConstantExpressionPassesAnalysis() {
        assumeTrue("requires like_rlike_constant_expression", EsqlCapabilities.Cap.LIKE_RLIKE_CONSTANT_EXPRESSION.isEnabled());
        var plan = basic().query("from test | where first_name like to_integer(\"42\")");
        var limit = as(plan, Limit.class);
        var filter = as(limit.child(), Filter.class);
        as(filter.condition(), DeferredRegexExpression.class);
    }

    /**
     * Same as {@link #testLikeWrongTypeConstantExpressionPassesAnalysis} for RLIKE.
     */
    public void testRLikeWrongTypeConstantExpressionPassesAnalysis() {
        assumeTrue("requires like_rlike_constant_expression", EsqlCapabilities.Cap.LIKE_RLIKE_CONSTANT_EXPRESSION.isEnabled());
        var plan = basic().query("from test | where first_name rlike to_integer(\"42\")");
        var limit = as(plan, Limit.class);
        var filter = as(limit.child(), Filter.class);
        as(filter.condition(), DeferredRegexExpression.class);
    }

    public void testConfigurationAwareResolved() {
        var query = """
            from test
            | eval a = hire_date + 1d, b = hire_date - 1d
            """;
        Configuration configuration = configuration(query);
        var plan = basic().configuration(configuration).query(query);

        var limit = as(plan, Limit.class);
        var eval = as(limit.child(), Eval.class);
        assertThat(Expressions.names(eval.fields()), is(List.of("a", "b")));
        var add = as(Alias.unwrap(eval.fields().get(0)), Add.class);
        var sub = as(Alias.unwrap(eval.fields().get(1)), Sub.class);
        assertThat(add.configuration(), is(configuration));
        assertThat(sub.configuration(), is(configuration));
    }

    public void testConfigurationAwareCastsResolved() {
        var query = """
            from test
            | eval string = hire_date::string, date = first_name::date, nanos = first_name::date_nanos
            """;
        Configuration configuration = configuration(query);
        var plan = basic().configuration(configuration).query(query);

        var limit = as(plan, Limit.class);
        var eval = as(limit.child(), Eval.class);
        assertThat(Expressions.names(eval.fields()), is(List.of("string", "date", "nanos")));
        var stringCast = as(Alias.unwrap(eval.fields().get(0)), ToString.class);
        var dateCast = as(Alias.unwrap(eval.fields().get(1)), ToDatetime.class);
        var nanosCast = as(Alias.unwrap(eval.fields().get(2)), ToDateNanos.class);
        assertThat(stringCast.configuration(), is(configuration));
        assertThat(dateCast.configuration(), is(configuration));
        assertThat(nanosCast.configuration(), is(configuration));
    }

    public void testMetadataWildcards() {
        var query = """
            from test METADATA _inde*
            """;
        var plan = basic().configuration(configuration(query)).query(query);
        var limit = as(plan, Limit.class);
        var relation = as(limit.child(), EsRelation.class);
        var output = relation.output();
        var metadata = output.stream().filter(MetadataAttribute.class::isInstance).toList();
        assertEquals(2, metadata.size());
        verifyNameAndType(metadata.get(0).name(), metadata.get(0).dataType(), "_index", DataType.KEYWORD);
        verifyNameAndType(metadata.get(1).name(), metadata.get(1).dataType(), "_index_mode", DataType.KEYWORD);
    }

    public void testMetadataWildcardsWithRepetitions() {
        var query = """
            from test METADATA  _index, _inde*
            """;
        var plan = basic().configuration(configuration(query)).query(query);
        var limit = as(plan, Limit.class);
        var relation = as(limit.child(), EsRelation.class);
        var output = relation.output();
        var metadata = output.stream().filter(MetadataAttribute.class::isInstance).toList();
        assertEquals(2, metadata.size());
        verifyNameAndType(metadata.get(0).name(), metadata.get(0).dataType(), "_index", DataType.KEYWORD);
        verifyNameAndType(metadata.get(1).name(), metadata.get(1).dataType(), "_index_mode", DataType.KEYWORD);
    }

    public void testMetadataWildcardsWithRepetitionsWildcardFirst() {
        var query = """
            from test METADATA  _inde*, _index
            """;
        var plan = basic().configuration(configuration(query)).query(query);
        var limit = as(plan, Limit.class);
        var relation = as(limit.child(), EsRelation.class);
        var output = relation.output();
        var metadata = output.stream().filter(MetadataAttribute.class::isInstance).toList();
        assertEquals(2, metadata.size());
        verifyNameAndType(metadata.get(0).name(), metadata.get(0).dataType(), "_index_mode", DataType.KEYWORD);
        verifyNameAndType(metadata.get(1).name(), metadata.get(1).dataType(), "_index", DataType.KEYWORD);
    }

    public void testMetadataLeadingAndTrailingWildcards() {
        var query = """
            from test METADATA *nde*
            """;
        var plan = basic().configuration(configuration(query)).query(query);
        var limit = as(plan, Limit.class);
        var relation = as(limit.child(), EsRelation.class);
        var output = relation.output();
        var metadata = output.stream().filter(MetadataAttribute.class::isInstance).toList();
        assertEquals(2, metadata.size());
        verifyNameAndType(metadata.get(0).name(), metadata.get(0).dataType(), "_index", DataType.KEYWORD);
        verifyNameAndType(metadata.get(1).name(), metadata.get(1).dataType(), "_index_mode", DataType.KEYWORD);
    }

    public void testUriParts() {
        assumeTrue("requires uri_parts command capability", EsqlCapabilities.Cap.URI_PARTS_COMMAND.isEnabled());
        LogicalPlan plan = basic().query("ROW uri=\"http://user:pass@host.com:8080/path/file.ext?query=1#frag\" | uri_parts p = uri");

        Limit limit = as(plan, Limit.class);
        UriParts parts = as(limit.child(), UriParts.class);

        final List<Attribute> attributes = parts.generatedAttributes();

        // verify that the attributes list is unmodifiable
        assertThrows(UnsupportedOperationException.class, () -> attributes.add(new UnresolvedAttribute(EMPTY, "test")));

        // detect output schema changes by matching attributes explicitly to known fields
        assertContainsAttribute(attributes, "p." + DOMAIN, DataType.KEYWORD);
        assertContainsAttribute(attributes, "p." + FRAGMENT, DataType.KEYWORD);
        assertContainsAttribute(attributes, "p." + PATH, DataType.KEYWORD);
        assertContainsAttribute(attributes, "p." + EXTENSION, DataType.KEYWORD);
        assertContainsAttribute(attributes, "p." + PORT, DataType.INTEGER);
        assertContainsAttribute(attributes, "p." + QUERY, DataType.KEYWORD);
        assertContainsAttribute(attributes, "p." + SCHEME, DataType.KEYWORD);
        assertContainsAttribute(attributes, "p." + USER_INFO, DataType.KEYWORD);
        assertContainsAttribute(attributes, "p." + USERNAME, DataType.KEYWORD);
        assertContainsAttribute(attributes, "p." + PASSWORD, DataType.KEYWORD);
        assertEquals(10, attributes.size());

        // Test invalid input type
        basic().error("ROW uri=123 | uri_parts p = uri", containsString("Input for URI_PARTS must be of type [string] but is [integer]"));
    }

    public void testRegisteredDomain() {
        assumeTrue("requires registered_domain command capability", EsqlCapabilities.Cap.REGISTERED_DOMAIN_COMMAND.isEnabled());
        LogicalPlan plan = basic().query("ROW fqdn=\"www.example.co.uk\" | registered_domain rd = fqdn");

        Limit limit = as(plan, Limit.class);
        RegisteredDomain parts = as(limit.child(), RegisteredDomain.class);

        final List<Attribute> attributes = parts.generatedAttributes();

        assertThrows(UnsupportedOperationException.class, () -> attributes.add(new UnresolvedAttribute(EMPTY, "test")));

        assertContainsAttribute(attributes, "rd.domain", DataType.KEYWORD);
        assertContainsAttribute(attributes, "rd.registered_domain", DataType.KEYWORD);
        assertContainsAttribute(attributes, "rd.top_level_domain", DataType.KEYWORD);
        assertContainsAttribute(attributes, "rd.subdomain", DataType.KEYWORD);
        assertEquals(4, attributes.size());

        basic().error(
            "ROW fqdn=123 | registered_domain rd = fqdn",
            containsString("Input for REGISTERED_DOMAIN must be of type [string] but is [integer]")
        );
    }

    public void testUserAgent() {
        assumeTrue("requires user_agent command capability", EsqlCapabilities.Cap.USER_AGENT_COMMAND.isEnabled());
        LogicalPlan plan = basic().query("ROW ua=\"Mozilla/5.0\" | user_agent p = ua WITH { \"extract_device_type\": true }");

        Limit limit = as(plan, Limit.class);
        UserAgent userAgent = as(limit.child(), UserAgent.class);

        final List<Attribute> attributes = userAgent.generatedAttributes();

        assertThrows(UnsupportedOperationException.class, () -> attributes.add(new UnresolvedAttribute(EMPTY, "test")));

        assertContainsAttribute(attributes, "p.name", DataType.KEYWORD);
        assertContainsAttribute(attributes, "p.version", DataType.KEYWORD);
        assertContainsAttribute(attributes, "p.os.name", DataType.KEYWORD);
        assertContainsAttribute(attributes, "p.os.version", DataType.KEYWORD);
        assertContainsAttribute(attributes, "p.os.full", DataType.KEYWORD);
        assertContainsAttribute(attributes, "p.device.name", DataType.KEYWORD);
        assertContainsAttribute(attributes, "p.device.type", DataType.KEYWORD);
        assertEquals(7, attributes.size());

        basic().error(
            "ROW ua=123 | user_agent p = ua WITH { \"extract_device_type\": true }",
            containsString("Input for USER_AGENT must be of type [string] but is [integer]")
        );
    }

    public void testIpLocation() {
        assumeTrue("requires ip_location command capability", EsqlCapabilities.Cap.IP_LOCATION_COMMAND.isEnabled());
        LogicalPlan plan = basic().query("ROW ip=\"1.2.3.4\" | ip_location g = ip");

        Limit limit = as(plan, Limit.class);
        IpLocation ipLocation = as(limit.child(), IpLocation.class);

        final List<Attribute> attributes = ipLocation.generatedAttributes();

        assertThrows(UnsupportedOperationException.class, () -> attributes.add(new UnresolvedAttribute(EMPTY, "test")));

        assertContainsAttribute(attributes, "g.country_iso_code", DataType.KEYWORD);
        assertContainsAttribute(attributes, "g.country_name", DataType.KEYWORD);
        assertContainsAttribute(attributes, "g.continent_name", DataType.KEYWORD);
        assertContainsAttribute(attributes, "g.region_iso_code", DataType.KEYWORD);
        assertContainsAttribute(attributes, "g.region_name", DataType.KEYWORD);
        assertContainsAttribute(attributes, "g.city_name", DataType.KEYWORD);
        assertContainsAttribute(attributes, "g.location", DataType.GEO_POINT);
        assertEquals(7, attributes.size());
    }

    public void testIpLocationStringInput() {
        assumeTrue("requires ip_location command capability", EsqlCapabilities.Cap.IP_LOCATION_COMMAND.isEnabled());
        // KEYWORD input should be accepted
        basic().query("ROW ip=\"1.2.3.4\" | ip_location g = ip");
    }

    public void testIpLocationIpInput() {
        assumeTrue("requires ip_location command capability", EsqlCapabilities.Cap.IP_LOCATION_COMMAND.isEnabled());
        // IP-typed input should be accepted
        basic().query("ROW ip=\"1.2.3.4\"::ip | ip_location g = ip");
    }

    public void testIpLocationInvalidInput() {
        assumeTrue("requires ip_location command capability", EsqlCapabilities.Cap.IP_LOCATION_COMMAND.isEnabled());
        basic().error(
            "ROW ip=123 | ip_location g = ip",
            containsString("Input for IP_LOCATION must be of type [string] or [ip] but is [integer]")
        );
    }

    public void testIpLocationCustomDatabase() {
        assumeTrue("requires ip_location command capability", EsqlCapabilities.Cap.IP_LOCATION_COMMAND.isEnabled());
        LogicalPlan plan = basic().query("ROW ip=\"1.2.3.4\" | ip_location g = ip WITH { \"database_file\": \"GeoLite2-Country.mmdb\" }");

        Limit limit = as(plan, Limit.class);
        IpLocation ipLocation = as(limit.child(), IpLocation.class);
        assertEquals("GeoLite2-Country.mmdb", ipLocation.databaseFile());

        final List<Attribute> attributes = ipLocation.generatedAttributes();
        assertContainsAttribute(attributes, "g.continent_name", DataType.KEYWORD);
        assertContainsAttribute(attributes, "g.country_name", DataType.KEYWORD);
        assertContainsAttribute(attributes, "g.country_iso_code", DataType.KEYWORD);
    }

    public void testIpLocationPropertiesFilter() {
        assumeTrue("requires ip_location command capability", EsqlCapabilities.Cap.IP_LOCATION_COMMAND.isEnabled());
        LogicalPlan plan = basic().query(
            "ROW ip=\"1.2.3.4\" | ip_location g = ip WITH { \"properties\": [\"city_name\", \"country_iso_code\"] }"
        );

        Limit limit = as(plan, Limit.class);
        IpLocation ipLocation = as(limit.child(), IpLocation.class);

        final List<Attribute> attributes = ipLocation.generatedAttributes();
        assertEquals(2, attributes.size());
        assertContainsAttribute(attributes, "g.city_name", DataType.KEYWORD);
        assertContainsAttribute(attributes, "g.country_iso_code", DataType.KEYWORD);
    }

    public void testIpLocationUnrecognizedDatabaseFile() {
        assumeTrue("requires ip_location command capability", EsqlCapabilities.Cap.IP_LOCATION_COMMAND.isEnabled());
        basic().error(
            "ROW ip=\"1.2.3.4\" | ip_location g = ip WITH { \"database_file\": \"totally-unknown.mmdb\" }",
            containsString("IP location database [totally-unknown.mmdb] is not recognized")
        );
    }

    public void testIpLocationInvalidProperty() {
        assumeTrue("requires ip_location command capability", EsqlCapabilities.Cap.IP_LOCATION_COMMAND.isEnabled());
        // Properties are validated against the database schema by the analyzer; an unknown property is a verification failure.
        basic().error(
            "ROW ip=\"1.2.3.4\" | ip_location g = ip WITH { \"properties\": [\"not_a_real_property\"] }",
            containsString("illegal property value [not_a_real_property]")
        );
    }

    private void assertContainsAttribute(List<Attribute> attributes, String expectedName, DataType expectedType) {
        Attribute attr = attributes.stream().filter(a -> a.name().equals(expectedName)).findFirst().orElse(null);
        assertNotNull("Expected attribute " + expectedName + " not found", attr);
        assertEquals("Data type mismatch for attribute " + expectedName, expectedType, attr.dataType());
    }

    private void verifyNameAndTypeAndMultiTypeEsField(
        String actualName,
        DataType actualType,
        String expectedName,
        DataType expectedType,
        Expression e
    ) {
        assertEquals(expectedName, actualName);
        assertEquals(expectedType, actualType);
        assertTrue(isMultiTypeEsField(e));
    }

    private boolean isMultiTypeEsField(Expression e) {
        return e instanceof FieldAttribute fa && fa.field() instanceof UnionTypeEsField;
    }

    @Override
    protected IndexAnalyzers createDefaultIndexAnalyzers() {
        return super.createDefaultIndexAnalyzers();
    }

    // ---- values-analyzer propagation: a reference to an analyzer-carrying TO_TEXT carries the declared analyzer
    // as attribute metadata (set by Alias#toAttribute and preserved across RENAME/MV_EXPAND), so a full-text
    // function consuming the reference discovers it the same way as with an inline TO_TEXT ----

    public void testMatchOnAnalyzedToTextReferenceCarriesValuesAnalyzer() {
        LogicalPlan plan = defaultMapping().query("""
            from test
            | eval t = to_text(concat(first_name, last_name), {"analyzer": "whitespace"})
            | where match(t, "cat")
            """);
        assertAnalyzedReferenceField(plan, Match.class, "t");
    }

    public void testMatchOnRenamedAnalyzedToTextReferenceCarriesValuesAnalyzer() {
        LogicalPlan plan = defaultMapping().query("""
            from test
            | eval t = to_text(concat(first_name, last_name), {"analyzer": "whitespace"})
            | rename t as u
            | where match(u, "cat")
            """);
        assertAnalyzedReferenceField(plan, Match.class, "u");
    }

    public void testMatchOnMvExpandedAnalyzedToTextReferenceCarriesValuesAnalyzer() {
        LogicalPlan plan = defaultMapping().query("""
            from test
            | eval t = to_text(concat(first_name, last_name), {"analyzer": "whitespace"})
            | mv_expand t
            | where match(t, "cat")
            """);
        assertAnalyzedReferenceField(plan, Match.class, "t");
    }

    public void testMatchAfterLookupJoinOnAnalyzedToTextReferenceCarriesValuesAnalyzer() {
        LogicalPlan plan = basic().addLanguagesLookup().query("""
            from test
            | eval t = to_text(concat(first_name, last_name), {"analyzer": "whitespace"})
            | eval language_code = languages
            | lookup join languages_lookup on language_code
            | where match(t, "cat")
            """);
        assertAnalyzedReferenceField(plan, Match.class, "t");
    }

    public void testMatchAfterEnrichOnAnalyzedToTextReferenceCarriesValuesAnalyzer() {
        LogicalPlan plan = basic().addEnrichPolicy(
            Enrich.Mode.COORDINATOR,
            EnrichPolicy.MATCH_TYPE,
            "languages",
            "language_code",
            "languages_idx",
            "mapping-languages.json"
        ).query("""
            from test
            | eval t = to_text(concat(first_name, last_name), {"analyzer": "whitespace"})
            | eval x = to_string(languages)
            | enrich _coordinator:languages on x
            | where match(t, "cat")
            """);
        assertAnalyzedReferenceField(plan, Match.class, "t");
    }

    public void testMatchPhraseOnAnalyzedToTextReferenceCarriesValuesAnalyzer() {
        LogicalPlan plan = defaultMapping().query("""
            from test
            | eval t = to_text(concat(first_name, last_name), {"analyzer": "whitespace"})
            | where match_phrase(t, "cat dog")
            """);
        assertAnalyzedReferenceField(plan, MatchPhrase.class, "t");
    }

    public void testMatchOnPlainToTextReferenceHasNoValuesAnalyzer() {
        // without a declared analyzer there is nothing to carry
        LogicalPlan plan = defaultMapping().query("""
            from test
            | eval t = to_text(concat(first_name, last_name))
            | where match(t, "cat")
            """);
        var filter = as(as(plan, Limit.class).child(), Filter.class);
        var match = as(filter.condition(), Match.class);
        var reference = as(match.field(), ReferenceAttribute.class);
        assertNull(reference.valuesAnalyzer());
    }

    public void testMatchOnInlineToTextKeepsAnalyzer() {
        LogicalPlan plan = defaultMapping().query("""
            from test
            | where match(to_text(concat(first_name, last_name), {"analyzer": "whitespace"}), "cat")
            """);
        var filter = as(as(plan, Limit.class).child(), Filter.class);
        var match = as(filter.condition(), Match.class);
        var toText = as(match.field(), ToText.class);
        assertThat(toText.valuesAnalyzer(), equalTo("whitespace"));
    }

    private static void assertAnalyzedReferenceField(
        LogicalPlan plan,
        Class<? extends SingleFieldFullTextFunction> functionType,
        String referenceName
    ) {
        var filter = as(as(plan, Limit.class).child(), Filter.class);
        var function = as(filter.condition(), functionType);
        var reference = as(function.field(), ReferenceAttribute.class);
        assertThat(reference.name(), equalTo(referenceName));
        assertThat(reference.valuesAnalyzer(), equalTo("whitespace"));
    }

    static Alias alias(String name, Expression value) {
        return new Alias(EMPTY, name, value);
    }

    static Literal string(String value) {
        return new Literal(EMPTY, BytesRefs.toBytesRef(value), DataType.KEYWORD);
    }

    static Literal literal(int value) {
        return new Literal(EMPTY, value, INTEGER);
    }

    static IndexResolver.FieldsInfo fieldsInfoOnCurrentVersion(FieldCapabilitiesResponse caps) {
        return fieldsInfoOnCurrentVersion(caps, false);
    }

    static IndexResolver.FieldsInfo fieldsInfoOnCurrentVersion(FieldCapabilitiesResponse caps, boolean hasTimeSeriesAggregation) {
        return new IndexResolver.FieldsInfo(caps, TransportVersion.current(), false, false, false, hasTimeSeriesAggregation, true, true);
    }

    public void testHighlightCombinesImplicitQueriesFromMultipleWhereCommands() {
        assumeHighlightImplicitQueryAndFieldsEnabled();
        Highlight highlight = soleHighlight(supportsHighlight(basic()).query("""
            FROM test
            | WHERE MATCH(first_name, "x")
            | WHERE MATCH(last_name, "y")
            | HIGHLIGHT ON first_name
            """));

        Or query = as(highlight.query(), Or.class);
        assertThat(Expressions.name(as(query.left(), Match.class).field()), equalTo("last_name"));
        assertThat(Expressions.name(as(query.right(), Match.class).field()), equalTo("first_name"));
    }

    public void testHighlightCollectsOnlyPositiveFullTextConjuncts() {
        assumeHighlightImplicitQueryAndFieldsEnabled();
        Highlight highlight = soleHighlight(supportsHighlight(basic()).query("""
            FROM test
            | WHERE MATCH(first_name, "x") AND salary > 3 AND NOT MATCH(last_name, "y")
            | HIGHLIGHT ON first_name
            """));
        assertThat(highlight.query(), instanceOf(Match.class));

        supportsHighlight(basic()).error(
            "FROM test | WHERE NOT MATCH(first_name, \"x\") | HIGHLIGHT ON first_name",
            containsString("HIGHLIGHT found no borrowable condition in the preceding WHERE")
        );
    }

    public void testHighlightImplicitQueryIgnoresNonHighlightableFields() {
        assumeHighlightImplicitQueryAndFieldsEnabled();
        Highlight highlight = soleHighlight(supportsHighlight(basic()).query("""
            FROM test
            | WHERE MATCH(first_name, "x") AND MATCH(salary, 3)
            | HIGHLIGHT
            """));

        assertThat(fieldNames(highlight.fields()), equalTo(List.of("first_name")));
        assertTrue(highlight.implicitQuery());

        supportsHighlight(basic()).error(
            "FROM test | WHERE MATCH(salary, 3) | HIGHLIGHT",
            allOf(
                containsString("HIGHLIGHT found no text or keyword fields to highlight"),
                containsString("salary"),
                containsString("not a text or keyword column")
            )
        );
    }

    /** LOOKUP JOIN and FORK are not {@code UnaryPlan}; without {@code blockedBy} they would look like a missing WHERE. */
    public void testHighlightImplicitQueryStopsAtBarriers() {
        assumeHighlightImplicitQueryAndFieldsEnabled();
        var blocked = allOf(containsString("HIGHLIGHT cannot borrow the WHERE before"), containsString("does not preserve documents"));
        supportsHighlight(basic()).error(
            "FROM test | WHERE MATCH(first_name, \"x\") | STATS c = COUNT(*) BY first_name | HIGHLIGHT ON first_name",
            allOf(blocked, containsString("STATS c = COUNT(*) BY first_name"))
        );
        supportsHighlight(basic().addLanguagesLookup()).error("""
            FROM test
            | WHERE MATCH(first_name, "x")
            | EVAL language_code = languages
            | LOOKUP JOIN languages_lookup ON language_code
            | HIGHLIGHT ON first_name
            """, allOf(blocked, containsString("LOOKUP JOIN languages_lookup ON language_code")));
        supportsHighlight(basic()).error("""
            FROM test
            | WHERE MATCH(first_name, "x")
            | FORK (WHERE emp_no > 1) (WHERE emp_no > 2)
            | HIGHLIGHT ON first_name
            """, allOf(blocked, containsString("FORK (WHERE emp_no > 1) (WHERE emp_no > 2)")));
    }

    public void testHighlightImplicitQueryDescendsThroughInlineStats() {
        assumeHighlightImplicitQueryAndFieldsEnabled();
        assumeTrue("INLINE STATS required", EsqlCapabilities.Cap.INLINE_STATS.isEnabled());
        Highlight highlight = soleHighlight(supportsHighlight(basic()).query("""
            FROM test
            | WHERE MATCH(first_name, "x")
            | INLINE STATS c = COUNT(*)
            | HIGHLIGHT ON first_name
            """));

        assertThat(highlight.query(), instanceOf(Match.class));
        assertTrue(highlight.implicitQuery());
    }

    /** Both WHEREs are below one HIGHLIGHT, so it ORs them across INLINE STATS and derives both fields. */
    public void testHighlightImplicitQueryBorrowsWheresOnBothSidesOfInlineStats() {
        assumeHighlightImplicitQueryAndFieldsEnabled();
        assumeTrue("INLINE STATS required", EsqlCapabilities.Cap.INLINE_STATS.isEnabled());
        Highlight highlight = soleHighlight(supportsHighlight(basic()).query("""
            FROM test
            | WHERE MATCH(first_name, "x")
            | INLINE STATS c = COUNT(*)
            | WHERE MATCH(last_name, "y")
            | HIGHLIGHT
            """));
        Or query = as(highlight.query(), Or.class);
        assertThat(Expressions.name(as(query.left(), Match.class).field()), equalTo("last_name"));
        assertThat(Expressions.name(as(query.right(), Match.class).field()), equalTo("first_name"));
        assertThat(fieldNames(highlight.fields()), containsInAnyOrder("first_name", "last_name"));
    }

    /**
     * An implicit HIGHLIGHT does not copy a WHERE or mapping analyzer into WITH options.
     * Mixed leaf analyzers remain query-side and are accepted without synthesizing WITH.
     */
    public void testHighlightNeverSynthesizesLeafAnalyzerIntoOptions() {
        assumeHighlightImplicitQueryAndFieldsEnabled();
        for (String query : List.of(
            "FROM test | WHERE MATCH(first_name, \"x\", {\"analyzer\": \"standard\"}) | HIGHLIGHT ON first_name",
            "FROM test | WHERE MATCH(first_name, \"x\") | HIGHLIGHT"
        )) {
            Highlight highlight = soleHighlight(supportsHighlight(basic()).query(query));
            assertTrue(query, highlight.implicitQuery());
            assertNull(query, highlight.options());
        }
        Highlight mapped = soleHighlight(
            supportsHighlight(analyzer().addIndex("books_english", "mapping-books_english.json")).query(
                "FROM books_english | WHERE MATCH(title, \"ring\") | HIGHLIGHT ON title"
            )
        );
        assertTrue(mapped.implicitQuery());
        assertNull(mapped.options());
        assertWarnings(englishFallbackWarning("title"));
    }

    public void testHighlightAnalyzerOnUnsupportedShapeDoesNotBorrow() {
        assumeHighlightImplicitQueryAndFieldsEnabled();
        Highlight highlight = soleHighlight(supportsHighlight(basic()).query("""
            FROM test
            | WHERE MATCH(first_name, "x") AND NOT MATCH(last_name, "y", {"analyzer": "whitespace"})
            | HIGHLIGHT ON first_name
            """));
        assertThat(highlight.query(), instanceOf(Match.class));
        assertTrue(highlight.implicitQuery());
        assertNull(highlight.options());
    }

    public void testHighlightCarriesMappingAnalyzerName() {
        assumeHighlightImplicitQueryAndFieldsEnabled();
        Highlight highlight = soleHighlight(
            supportsHighlight(analyzer().addIndex("books_english", "mapping-books_english.json")).query(
                "FROM books_english | HIGHLIGHT \"ring\" ON title"
            )
        );
        FieldAttribute title = as(highlight.fields().getFirst(), FieldAttribute.class);
        assertThat(title.field(), instanceOf(TextEsField.class));
        assertThat(((TextEsField) title.field()).analyzerName(), equalTo("english"));
        assertNull(highlight.options());
        assertWarnings(englishFallbackWarning("title"));
    }

    /**
     * When the indices disagree on an ON field's analyzer, HIGHLIGHT gets a synthetic alias of each row's {@code _index}
     * through the projections below it, and emits no fallback warning. The alias stays out of the final output, and a
     * renamed user {@code _index} appears only under its new name.
     */
    public void testHighlightPerIndexAnalyzerThreadsIndexKey() {
        assumeHighlightImplicitQueryAndFieldsEnabled();
        LogicalPlan plan = booksWithConflictingTitleAnalyzer().query("""
            FROM books*
            | WHERE MATCH(title, "ring")
            | KEEP title, book_no
            | SORT book_no
            | HIGHLIGHT
            """);
        Highlight highlight = soleHighlight(plan);
        ReferenceAttribute key = as(highlight.indexKey(), ReferenceAttribute.class);
        assertThat(key.name(), equalTo(ResolveHighlightIndexKey.INDEX_KEY_NAME));
        assertTrue(key.synthetic());
        assertThat(highlight.child().outputSet(), hasItem(key));
        assertThat(highlight.references(), hasItem(key));
        assertThat(fieldNames(plan.output()), equalTo(List.of("title", "book_no", "highlight_title")));
        // The KEEP below HIGHLIGHT projects the key. The alias is in an EVAL right above the relation, over a synthetic _index.
        Project keep = highlight.child().collect(Project.class).getFirst();
        assertThat(List.<NamedExpression>copyOf(keep.projections()), hasItem(key));
        Eval alias = highlight.child().collect(Eval.class).getFirst();
        MetadataAttribute index = as(as(alias.fields().getFirst(), Alias.class).child(), MetadataAttribute.class);
        assertThat(index.name(), equalTo(MetadataAttribute.INDEX));
        assertTrue(index.synthetic());
        assertThat(as(alias.child(), EsRelation.class).output(), hasItem(index));

        plan = booksWithConflictingTitleAnalyzer().query("""
            FROM books* METADATA _index
            | RENAME _index AS idx
            | HIGHLIGHT "ring" ON title
            """);
        assertNotNull(soleHighlight(plan).indexKey());
        assertThat(fieldNames(plan.output()), equalTo(List.of("book_no", "title", "idx", "highlight_title")));

        // A second HIGHLIGHT reuses the first one's key.
        plan = booksWithConflictingTitleAnalyzer().query("""
            FROM books*
            | HIGHLIGHT "ring" ON title
            | KEEP title, highlight_title
            | HIGHLIGHT prefix = "again_" "ring" ON title
            """);
        List<Highlight> highlights = plan.collect(Highlight.class);
        assertThat(highlights, hasSize(2));
        assertNotNull(highlights.getFirst().indexKey());
        assertThat(highlights.getLast().indexKey(), equalTo(highlights.getFirst().indexKey()));
        assertThat(fieldNames(plan.output()), equalTo(List.of("title", "highlight_title", "again_title")));
        // HIGHLIGHT uses each row's own index analyzer, so it emits no warning.
        assertWarnings();
    }

    /**
     * HIGHLIGHT gets no index key when rows have no single source index, when WITH sets the analyzer, or when an older
     * node is in the cluster. Without the key, indices that disagree fail the query, except with an older node, where
     * HIGHLIGHT falls back to standard and warns.
     */
    public void testHighlightPerIndexAnalyzerFallsBackWithoutIndexKey() {
        assumeHighlightImplicitQueryAndFieldsEnabled();
        booksWithConflictingTitleAnalyzer().error(
            "FROM books* | STATS c = COUNT(*) BY title | HIGHLIGHT \"ring\" ON title",
            containsString(analyzerConflictError("title"))
        );
        assertNull(
            soleHighlight(booksWithConflictingTitleAnalyzer().query("ROW title = \"ring\" | HIGHLIGHT \"ring\" ON title")).indexKey()
        );
        assertWarnings();

        assertNull(
            soleHighlight(
                booksWithConflictingTitleAnalyzer().minimumTransportVersion(
                    TransportVersionUtils.getPreviousVersion(TextEsField.TEXT_FIELD_ANALYZER)
                ).query("FROM books* | HIGHLIGHT \"ring\" ON title")
            ).indexKey()
        );
        assertWarnings(analyzerConflictFallbackWarning("title"));

        assertNull(
            soleHighlight(
                booksWithConflictingTitleAnalyzer().query("FROM books* | HIGHLIGHT \"ring\" ON title WITH {\"analyzer\": \"keyword\"}")
            ).indexKey()
        );
        assertWarnings();
    }

    /**
     * DEDUP would group by the key, so HIGHLIGHT after it gets none and fails when the indices disagree. INLINE STATS
     * keeps every row, so the key goes below it.
     */
    public void testHighlightPerIndexAnalyzerThroughDedupAndInlineStats() {
        assumeHighlightImplicitQueryAndFieldsEnabled();
        assumeTrue("requires DEDUP", EsqlCapabilities.Cap.DEDUP_COMMAND.isEnabled());
        assumeTrue("requires INLINE STATS", EsqlCapabilities.Cap.INLINE_STATS.isEnabled());
        booksWithConflictingTitleAnalyzer().error(
            "FROM books* | KEEP title | DEDUP | HIGHLIGHT \"ring\" ON title",
            containsString(analyzerConflictError("title"))
        );

        LogicalPlan plan = booksWithConflictingTitleAnalyzer().query(
            "FROM books* | INLINE STATS c = COUNT(*) BY book_no | HIGHLIGHT \"ring\" ON title"
        );
        Attribute key = soleHighlight(plan).indexKey();
        assertNotNull(key);
        InlineStats inlineStats = plan.collect(InlineStats.class).getFirst();
        assertThat(inlineStats.aggregate().child().outputSet(), hasItem(key));
        assertThat(fieldNames(plan.output()), not(hasItem(ResolveHighlightIndexKey.INDEX_KEY_NAME)));
        assertWarnings();
    }

    /**
     * The key and the added {@code _index} must not become DEDUP grouping columns, or pass through DEDUP to a later
     * HIGHLIGHT, which therefore fails because the indices disagree.
     */
    public void testHighlightIndexKeyDoesNotAffectFollowingDedup() {
        assumeHighlightImplicitQueryAndFieldsEnabled();
        assumeTrue("requires DEDUP", EsqlCapabilities.Cap.DEDUP_COMMAND.isEnabled());
        for (String metadata : List.of("", " METADATA _index")) {
            String query = "FROM books*"
                + metadata
                + " | HIGHLIGHT \"ring\" ON title | DEDUP | HIGHLIGHT prefix = \"again_\" \"ring\" ON title";
            booksWithConflictingTitleAnalyzer().error(query, containsString(analyzerConflictError("title")));

            LogicalPlan plan = booksWithConflictingTitleAnalyzer().query(query + " WITH {\"analyzer\": \"standard\"}");
            Dedup dedup = plan.collect(Dedup.class).getFirst();
            assertThat(fieldNames(dedup.child().output()), not(hasItem(ResolveHighlightIndexKey.INDEX_KEY_NAME)));
            assertEquals(metadata.isEmpty() == false, fieldNames(dedup.child().output()).contains(MetadataAttribute.INDEX));
            assertNotNull(plan.collect(Highlight.class).getLast().indexKey());
            assertWarnings();
        }
    }

    /** A join's rows come from its left side, and a lone FROM subquery is its inner plan, so both carry the key. */
    public void testHighlightPerIndexAnalyzerThroughLookupJoinAndSubquery() {
        assumeHighlightImplicitQueryAndFieldsEnabled();
        LogicalPlan plan = booksWithConflictingTitleAnalyzer().addLanguagesLookup().query("""
            FROM books*
            | EVAL language_code = 1
            | LOOKUP JOIN languages_lookup ON language_code
            | HIGHLIGHT "ring" ON title
            """);
        Attribute key = soleHighlight(plan).indexKey();
        assertNotNull(key);
        LookupJoin join = plan.collect(LookupJoin.class).getFirst();
        assertThat(join.left().outputSet(), hasItem(key));
        assertThat(join.right().outputSet(), not(hasItem(key)));
        assertThat(fieldNames(plan.output()), not(hasItem(ResolveHighlightIndexKey.INDEX_KEY_NAME)));

        plan = booksWithConflictingTitleAnalyzer().query("FROM (FROM books* | WHERE MATCH(title, \"ring\")) | HIGHLIGHT \"ring\" ON title");
        assertNotNull(soleHighlight(plan).indexKey());
        assertThat(fieldNames(plan.output()), not(hasItem(ResolveHighlightIndexKey.INDEX_KEY_NAME)));
        assertWarnings();
    }

    /**
     * A LOOKUP JOIN field's analyzer groups name lookup indices, but the key only holds the indices the rows are read from.
     * HIGHLIGHT gets no key, so it fails on the lookup field, and on a field next to it that the key could route.
     */
    public void testHighlightPerIndexAnalyzerSkipsLookupJoinField() {
        assumeHighlightImplicitQueryAndFieldsEnabled();
        TestAnalyzer analyzer = booksWithConflictingTitleAnalyzer().addLookupIndex(reviewsLookup());
        String query = "FROM books* | LOOKUP JOIN reviews_lookup ON book_no | HIGHLIGHT \"ring\" ON ";
        analyzer.error(query + "review", containsString(analyzerConflictError("review")));
        analyzer.error(
            query + "title, review",
            allOf(containsString(analyzerConflictError("title")), containsString(analyzerConflictError("review")))
        );
    }

    /** A HIGHLIGHT inside a FORK branch gets the key, and the branch's alignment projection keeps it out of FORK's output. */
    public void testHighlightPerIndexAnalyzerInsideForkBranch() {
        assumeHighlightImplicitQueryAndFieldsEnabled();
        LogicalPlan plan = booksWithConflictingTitleAnalyzer().query(
            "FROM books* | FORK (HIGHLIGHT \"ring\" ON title) (WHERE book_no == \"2\")"
        );
        assertNotNull(soleHighlight(plan).indexKey());
        assertThat(fieldNames(plan.collect(Fork.class).getFirst().output()), not(hasItem(ResolveHighlightIndexKey.INDEX_KEY_NAME)));
        assertThat(fieldNames(plan.output()), not(hasItem(ResolveHighlightIndexKey.INDEX_KEY_NAME)));
        assertWarnings();
    }

    /**
     * After FORK, a LOOKUP JOIN field's merged mapping keeps the conflict but not its groups, which name lookup indices.
     * HIGHLIGHT gets no key and fails because the indices disagree.
     */
    public void testHighlightAfterForkSkipsLookupJoinField() {
        assumeHighlightImplicitQueryAndFieldsEnabled();
        booksWithConflictingTitleAnalyzer().addLookupIndex(reviewsLookup()).error("""
            FROM books*
            | LOOKUP JOIN reviews_lookup ON book_no
            | FORK (WHERE book_no == "1") (WHERE book_no == "2")
            | HIGHLIGHT "ring" ON review
            """, containsString(analyzerConflictError("review")));
    }

    /**
     * FORK outputs reference attributes, which carry no mapping, so a HIGHLIGHT after FORK gets the mapping the branches
     * agree on, and every branch gets the key. UNION ALL branches get the key the same way.
     */
    public void testHighlightPerIndexAnalyzerAndFork() {
        assumeHighlightImplicitQueryAndFieldsEnabled();
        LogicalPlan plan = booksWithConflictingTitleAnalyzer().query("""
            FROM books*
            | FORK (WHERE book_no == "1") (WHERE book_no == "2")
            | HIGHLIGHT "ring" ON title
            """);
        Highlight highlight = soleHighlight(plan);
        assertThat(as(highlight.fields().getFirst(), ReferenceAttribute.class).name(), equalTo("title"));
        assertThat(highlight.fieldMappings().get("title").analyzerGroups(), hasSize(2));
        Attribute key = highlight.indexKey();
        assertNotNull(key);
        assertTrue(key.synthetic());
        Fork fork = plan.collect(Fork.class).getFirst();
        assertThat(fork.output(), hasItem(key));
        for (LogicalPlan branch : fork.children()) {
            assertThat(fieldNames(branch.output()), hasItem(ResolveHighlightIndexKey.INDEX_KEY_NAME));
        }
        assertThat(fieldNames(plan.output()), not(hasItem(ResolveHighlightIndexKey.INDEX_KEY_NAME)));
        assertWarnings();

        plan = booksWithConflictingTitleAnalyzer().query("""
            FROM (FROM books* | WHERE book_no == "1"), (FROM books* | WHERE book_no == "2")
            | HIGHLIGHT "ring" ON title
            """);
        highlight = soleHighlight(plan);
        assertNotNull(highlight.indexKey());
        assertThat(plan.collect(UnionAll.class).getFirst().output(), hasItem(highlight.indexKey()));
        assertThat(fieldNames(plan.output()), not(hasItem(ResolveHighlightIndexKey.INDEX_KEY_NAME)));
        assertWarnings();
    }

    /**
     * FUSE reads each column through FIRST, so a HIGHLIGHT after FORK and FUSE keeps the mapping the branches agree on.
     * FUSE groups by {@code _index}, so each row still comes from one index and the key passes through FUSE. Without
     * {@code _index} in KEY BY, one row can merge documents from several indices, so HIGHLIGHT gets no key and fails.
     */
    public void testHighlightAfterForkAndFuseKeepsMapping() {
        assumeHighlightImplicitQueryAndFieldsEnabled();
        String forkAndFuse = " METADATA _id, _index, _score"
            + " | FORK (WHERE MATCH(title, \"ring\") | LIMIT 10) (WHERE MATCH(title, \"return\") | LIMIT 10)"
            + " | FUSE";
        String highlight = " | HIGHLIGHT \"ring\" ON title";
        Highlight english = soleHighlight(
            analyzer().addIndex("books_english", "mapping-books_english.json")
                .minimumTransportVersion(TextEsField.TEXT_FIELD_ANALYZER)
                .query("FROM books_english" + forkAndFuse + highlight)
        );
        assertThat(english.fieldMappings().get("title").analyzerName(), equalTo("english"));
        assertWarnings(englishFallbackWarning("title"));

        LogicalPlan plan = booksWithConflictingTitleAnalyzer().query("FROM books*" + forkAndFuse + highlight);
        Highlight perIndex = soleHighlight(plan);
        assertThat(perIndex.fieldMappings().get("title").analyzerGroups(), hasSize(2));
        assertNotNull(perIndex.indexKey());
        assertThat(fieldNames(plan.output()), not(hasItem(ResolveHighlightIndexKey.INDEX_KEY_NAME)));
        assertWarnings();

        booksWithConflictingTitleAnalyzer().error(
            "FROM books*" + forkAndFuse + " KEY BY _id" + highlight,
            containsString(analyzerConflictError("title"))
        );
    }

    /**
     * A {@code RENAME} or {@code EVAL} copy of {@code _index} in KEY BY still groups each row by its index, below or above
     * FORK, so the key passes through FUSE. A column that is only named {@code _index}, or that one branch overwrites or
     * fills with nulls, can merge documents from several indices, so HIGHLIGHT gets no key and fails.
     */
    public void testHighlightAfterFuseKeyByCopyOfIndex() {
        assumeHighlightImplicitQueryAndFieldsEnabled();
        String fork = " | FORK (WHERE MATCH(title, \"ring\") | LIMIT 10) (WHERE MATCH(title, \"return\") | LIMIT 10)";
        String highlight = " | HIGHLIGHT \"ring\" ON title";
        for (String query : List.of(
            "FROM books* METADATA _id, _index, _score | EVAL new_id = _id, new_index = _index" + fork + " | FUSE KEY BY new_id, new_index",
            "FROM books* METADATA _id, _index, _score" + fork + " | RENAME _index AS idx | FUSE KEY BY _id, idx",
            "FROM books* METADATA _id, _index, _score | RENAME _index AS idx" + fork + " | EVAL i = idx | FUSE KEY BY _id, i"
        )) {
            LogicalPlan plan = booksWithConflictingTitleAnalyzer().query(query + highlight);
            assertNotNull(query, soleHighlight(plan).indexKey());
            assertThat(query, fieldNames(plan.output()), not(hasItem(ResolveHighlightIndexKey.INDEX_KEY_NAME)));
            assertWarnings();
        }

        for (String query : List.of(
            "FROM books* METADATA _id, _score | EVAL _index = book_no" + fork + " | FUSE",
            "FROM books* METADATA _id, _index, _score | FORK (WHERE book_no == \"1\") (EVAL _index = book_no) | FUSE",
            "FROM books* METADATA _id, _index, _score | FORK (WHERE book_no == \"1\") (DROP _index) | FUSE"
        )) {
            booksWithConflictingTitleAnalyzer().error(query + highlight, containsString(analyzerConflictError("title")));
        }
    }

    /**
     * When one branch computes the column and another maps it, no single analyzer fits every row, so HIGHLIGHT rejects the
     * query. A STATS branch agrees on the mapping but has no source index per row, so HIGHLIGHT gets no key and fails
     * because the indices disagree.
     */
    public void testHighlightAfterForkWithoutSharedAnalyzer() {
        assumeHighlightImplicitQueryAndFieldsEnabled();
        booksWithConflictingTitleAnalyzer().error("""
            FROM books*
            | FORK (WHERE book_no == "1") (EVAL title = TO_TEXT(CONCAT(title, "")))
            | HIGHLIGHT "ring" ON title
            """, containsString(branchConflictError("title")));

        booksWithConflictingTitleAnalyzer().error("""
            FROM books*
            | FORK (WHERE book_no == "1") (STATS c = COUNT(*) BY title)
            | HIGHLIGHT "ring" ON title
            """, containsString(analyzerConflictError("title")));
    }

    /**
     * FORK's merged column keeps the analyzer TO_TEXT declares, so HIGHLIGHT uses it instead of a mapping inferred from
     * the branches, which compute the column. A mapped ON field next to it still gets the mapping its branches agree on.
     */
    public void testHighlightAfterForkKeepsDeclaredAnalyzer() {
        assumeHighlightImplicitQueryAndFieldsEnabled();
        LogicalPlan plan = booksWithConflictingTitleAnalyzer().query("""
            FROM books*
            | EVAL t = TO_TEXT(CONCAT(title, ""), {"analyzer": "whitespace"})
            | FORK (WHERE book_no == "1") (WHERE book_no == "2")
            | HIGHLIGHT "ring" ON title, t
            """);
        Highlight highlight = soleHighlight(plan);
        assertThat(as(highlight.fields().getLast(), ReferenceAttribute.class).valuesAnalyzer(), equalTo("whitespace"));
        assertThat(highlight.fieldMappings().keySet(), equalTo(Set.of("title")));
        assertWarnings();
    }

    /**
     * FUSE reads each column through FIRST, which returns {@code text} as {@code keyword} and drops the analyzer TO_TEXT
     * declares. HIGHLIGHT follows the column back through FIRST, also after a later RENAME or EVAL copy, and still uses
     * the declared analyzer.
     */
    public void testHighlightAfterFuseKeepsDeclaredAnalyzer() {
        assumeHighlightImplicitQueryAndFieldsEnabled();
        String fuse = "FROM books* METADATA _id, _index, _score"
            + " | EVAL t = TO_TEXT(CONCAT(title, \"\"), {\"analyzer\": \"whitespace\"})"
            + " | FORK (WHERE MATCH(title, \"ring\") | LIMIT 10) (WHERE MATCH(title, \"return\") | LIMIT 10)"
            + " | FUSE";
        for (String query : List.of(
            fuse + " | HIGHLIGHT \"ring\" ON t",
            fuse + " | RENAME t AS u | HIGHLIGHT \"ring\" ON u",
            fuse + " | EVAL u = t | HIGHLIGHT \"ring\" ON u"
        )) {
            Highlight highlight = soleHighlight(booksWithConflictingTitleAnalyzer().query(query));
            NamedExpression column = highlight.fields().getFirst();
            assertNull(query, AnalyzedTextExpression.valuesAnalyzerOf(column));
            TextEsField mapping = highlight.fieldMappings().get(column.name());
            assertNotNull(query, mapping);
            assertThat(query, mapping.analyzerName(), equalTo("whitespace"));
            assertThat(query, mapping.unknownAnalyzer(), equalTo(TextEsField.UnknownAnalyzer.NONE));
            assertNull(query, mapping.analyzerGroups());
            assertWarnings();
        }
    }

    /**
     * Threading the key through a merge keeps the merge's other columns. A branch that lacks {@code t} has it filled with
     * nulls, so re-deriving the output would take {@code t} from that branch and drop the analyzer TO_TEXT declares in the
     * other, which FORK then rejects as a conflict.
     */
    public void testHighlightIndexKeyKeepsMergedColumns() {
        assumeHighlightImplicitQueryAndFieldsEnabled();
        String t = "EVAL t = TO_TEXT(CONCAT(title, \"\"), {\"analyzer\": \"whitespace\"})";
        LogicalPlan plan = booksWithConflictingTitleAnalyzer().query(
            "FROM books* | FORK (KEEP book_no, title) (" + t + ") | HIGHLIGHT \"ring\" ON title, t"
        );
        assertNotNull(soleHighlight(plan).indexKey());
        assertThat(mergedValuesAnalyzer(plan.collect(Fork.class).getFirst(), "t"), equalTo("whitespace"));
        assertWarnings();

        plan = booksWithConflictingTitleAnalyzer().query(
            "FROM (FROM books* | KEEP book_no, title), (FROM books* | " + t + ") | HIGHLIGHT \"ring\" ON title, t"
        );
        assertNotNull(soleHighlight(plan).indexKey());
        assertThat(mergedValuesAnalyzer(plan.collect(UnionAll.class).getFirst(), "t"), equalTo("whitespace"));
        assertWarnings();
    }

    private static String mergedValuesAnalyzer(LogicalPlan merge, String name) {
        Attribute column = merge.output().stream().filter(a -> a.name().equals(name)).findFirst().orElseThrow();
        return as(column, ReferenceAttribute.class).valuesAnalyzer();
    }

    /**
     * A column every branch computes carries no mapping, so HIGHLIGHT analyzes it like any computed column, without a
     * warning. Branches that declare different TO_TEXT analyzers do disagree. FORK rejects them, and after UNION ALL,
     * HIGHLIGHT does.
     */
    public void testHighlightAfterMergeOfComputedColumn() {
        assumeHighlightImplicitQueryAndFieldsEnabled();
        LogicalPlan plan = booksWithConflictingTitleAnalyzer().query("""
            FROM books*
            | FORK (EVAL t = TO_TEXT(CONCAT(title, ""))) (EVAL t = TO_TEXT(CONCAT(title, "")))
            | HIGHLIGHT "ring" ON t
            """);
        assertThat(soleHighlight(plan).fieldMappings(), equalTo(Map.of()));
        assertWarnings();

        booksWithConflictingTitleAnalyzer().error("""
            FROM (FROM books* | EVAL t = TO_TEXT(CONCAT(title, ""), {"analyzer": "whitespace"})),
                 (FROM books* | EVAL t = TO_TEXT(CONCAT(title, ""), {"analyzer": "stop"}))
            | HIGHLIGHT "ring" ON t
            """, containsString(branchConflictError("t")));
    }

    /**
     * UNION ALL branches over differently analyzed indices disagree on the column's mapping, but each row still comes from
     * one index, so HIGHLIGHT gets each index's analyzer and each row's index, and emits no warning. A nested UNION ALL whose
     * own branches agree, or whose other branch has no values of the column, still names the indices its rows come from.
     * So do branches that rename the field, also when the RENAME sits above a nested UNION ALL.
     */
    public void testHighlightPerIndexAnalyzerAcrossUnionAllBranches() {
        assumeHighlightImplicitQueryAndFieldsEnabled();
        int gap = TextEsField.DEFAULT_POSITION_INCREMENT_GAP;
        for (String query : List.of(
            "FROM (FROM books), (FROM books_english) | HIGHLIGHT \"ring\" ON title",
            "FROM (FROM (FROM books), (FROM books)), (FROM books_english) | HIGHLIGHT \"ring\" ON title",
            "FROM (FROM (FROM books | EVAL x = 1 | KEEP x), (FROM books)), (FROM books_english) | HIGHLIGHT \"ring\" ON title",
            "FROM (FROM books | RENAME title AS t), (FROM books_english | RENAME title AS t) | HIGHLIGHT \"ring\" ON t",
            "FROM (FROM (FROM books), (FROM books) | RENAME title AS t), (FROM books_english | RENAME title AS t) | HIGHLIGHT \"ring\" ON t"
        )) {
            LogicalPlan plan = booksWithConflictingTitleAnalyzer().addIndex(singleBooksIndex("books", "whitespace"))
                .addIndex(singleBooksIndex("books_english", "stop"))
                .query(query);
            Highlight highlight = soleHighlight(plan);
            assertThat(
                query,
                highlight.fieldMappings().get(highlight.fields().getFirst().name()).analyzerGroups(),
                containsInAnyOrder(
                    new IndexAnalyzerGroup("whitespace", false, gap, Set.of("books")),
                    new IndexAnalyzerGroup("stop", false, gap, Set.of("books_english"))
                )
            );
            assertNotNull(query, highlight.indexKey());
            assertWarnings();
        }
    }

    /**
     * A relation whose indices agree on a field's analyzer does not say which of them map the field. So UNION ALL branches
     * that both read an index without the field give that index two analyzers. The index has no values for the field, so
     * the other indices keep their own analyzers, as they would under {@code FROM idx_a,idx_b,idx_c}.
     */
    public void testHighlightPerIndexAnalyzerAcrossOverlappingUnionAllBranches() {
        assumeHighlightImplicitQueryAndFieldsEnabled();
        int gap = TextEsField.DEFAULT_POSITION_INCREMENT_GAP;
        Highlight highlight = soleHighlight(
            booksWithConflictingTitleAnalyzer().addIndex(
                booksIndex("idx_a,idx_c", Map.of("title", textField("title", "whitespace")), "idx_a", "idx_c")
            )
                .addIndex(booksIndex("idx_b,idx_c", Map.of("title", textField("title", "stop")), "idx_b", "idx_c"))
                .query("FROM (FROM idx_a,idx_c), (FROM idx_b,idx_c) | HIGHLIGHT \"ring\" ON title")
        );
        assertThat(
            highlight.fieldMappings().get("title").analyzerGroups(),
            containsInAnyOrder(
                new IndexAnalyzerGroup("whitespace", false, gap, Set.of("idx_a")),
                new IndexAnalyzerGroup("stop", false, gap, Set.of("idx_b"))
            )
        );
        assertNotNull(highlight.indexKey());
        assertWarnings();
    }

    /**
     * Branches that read different fields into one column disagree even over the same index. One case renames another
     * field to the column. Another renames a LOOKUP JOIN field, whose groups name lookup indices. Index-local and
     * unreported analyzers have no name, so when they differ on an index both relations read, that index may still map
     * the field. HIGHLIGHT rejects the query in every case.
     */
    public void testHighlightAcrossDisagreeingUnionAllBranchesFails() {
        assumeHighlightImplicitQueryAndFieldsEnabled();
        TestAnalyzer analyzer = booksWithConflictingTitleAnalyzer().addLookupIndex(reviewsLookup())
            .addIndex(booksIndex("books", Map.of("title", textField("title", "whitespace"), "other", textField("other", "stop")), "books"))
            .addIndex(
                booksIndex(
                    "local_a,idx_c",
                    Map.of("title", textField("title", null, TextEsField.UnknownAnalyzer.INDEX_LOCAL)),
                    "local_a",
                    "idx_c"
                )
            )
            .addIndex(
                booksIndex(
                    "unreported_b,idx_c",
                    Map.of("title", textField("title", null, TextEsField.UnknownAnalyzer.NOT_REPORTED)),
                    "unreported_b",
                    "idx_c"
                )
            );
        for (String query : List.of(
            "FROM (FROM books), (FROM books | RENAME other AS title) | HIGHLIGHT \"ring\" ON title",
            "FROM (FROM books*), (FROM books* | LOOKUP JOIN reviews_lookup ON book_no | RENAME review AS title) "
                + "| HIGHLIGHT \"ring\" ON title",
            "FROM (FROM local_a,idx_c), (FROM unreported_b,idx_c) | HIGHLIGHT \"ring\" ON title"
        )) {
            analyzer.error(query, containsString(branchConflictError("title")));
        }
    }

    /**
     * An index-local analyzer has no name, but its branch still lists the relation's indices. HIGHLIGHT gets the key, warns
     * only for the index-local index, and keeps the other branch's analyzer.
     */
    public void testHighlightIndexLocalAnalyzerAcrossUnionAllBranches() {
        assumeHighlightImplicitQueryAndFieldsEnabled();
        int gap = TextEsField.DEFAULT_POSITION_INCREMENT_GAP;
        TextEsField indexLocal = textField("title", null, TextEsField.UnknownAnalyzer.INDEX_LOCAL);
        Highlight highlight = soleHighlight(
            booksWithConflictingTitleAnalyzer().addIndex(booksIndex("books_custom", Map.of("title", indexLocal), "books_custom"))
                .addIndex(singleBooksIndex("books", "whitespace"))
                .query("FROM (FROM books_custom), (FROM books) | HIGHLIGHT \"ring\" ON title")
        );
        assertThat(
            highlight.fieldMappings().get("title").analyzerGroups(),
            containsInAnyOrder(
                new IndexAnalyzerGroup(null, true, gap, Set.of("books_custom")),
                new IndexAnalyzerGroup("whitespace", false, gap, Set.of("books"))
            )
        );
        assertNotNull(highlight.indexKey());
        assertWarnings(
            "HIGHLIGHT on [title] falls back to [standard] for indices [books_custom]: its analyzer is defined in the index settings, "
                + "which no node can rebuild by name. Highlights may differ from what matched; "
                + "specify WITH {\"analyzer\": <registered analyzer>} to control this."
        );
    }

    /**
     * Without the index key every row uses standard, including rows from an index whose analyzer is known. So one known
     * analyzer next to an index-local one fails the query, like two known analyzers do. With the key, only the
     * index-local index falls back.
     */
    public void testHighlightKnownAndIndexLocalAnalyzerFailsWithoutIndexKey() {
        assumeHighlightImplicitQueryAndFieldsEnabled();
        int gap = TextEsField.DEFAULT_POSITION_INCREMENT_GAP;
        TextEsField title = new TextEsField(
            "title",
            Map.of(),
            false,
            false,
            EsField.TimeSeriesFieldType.NONE,
            null,
            gap,
            TextEsField.UnknownAnalyzer.CONFLICT,
            List.of(
                new IndexAnalyzerGroup("whitespace", false, gap, Set.of("known_whitespace")),
                new IndexAnalyzerGroup(null, true, gap, Set.of("hidden_custom"))
            )
        );
        TestAnalyzer analyzer = analyzer().addIndex(
            booksIndex("known_whitespace,hidden_custom", Map.of("title", title), "known_whitespace", "hidden_custom")
        ).stripErrorPrefix(true).minimumTransportVersion(TextEsField.TEXT_FIELD_ANALYZER);
        analyzer.error(
            "FROM known_whitespace,hidden_custom | STATS count = COUNT(*) BY title | HIGHLIGHT \"foo\" ON title",
            containsString(analyzerConflictError("title"))
        );

        assertNotNull(soleHighlight(analyzer.query("FROM known_whitespace,hidden_custom | HIGHLIGHT \"foo\" ON title")).indexKey());
        assertWarnings(
            "HIGHLIGHT on [title] falls back to [standard] for indices [hidden_custom]: its analyzer is defined in the index settings, "
                + "which no node can rebuild by name. Highlights may differ from what matched; "
                + "specify WITH {\"analyzer\": <registered analyzer>} to control this."
        );
    }

    /**
     * A computed branch that declares the analyzer the mapped branches agree on analyzes its rows the same way. The merged
     * column keeps that mapping, and HIGHLIGHT emits no warning. A computed branch that declares nothing uses standard,
     * which disagrees with the mapping, so HIGHLIGHT rejects the query.
     */
    public void testHighlightAfterUnionAllOfMappedAndComputedColumn() {
        assumeHighlightImplicitQueryAndFieldsEnabled();
        TestAnalyzer analyzer = booksWithConflictingTitleAnalyzer().addIndex(singleBooksIndex("books", "whitespace"));
        TextEsField mapping = soleHighlight(analyzer.query("""
            FROM (FROM books), (FROM books | EVAL title = TO_TEXT(CONCAT(title, ""), {"analyzer": "whitespace"}))
            | HIGHLIGHT "ring" ON title
            """)).fieldMappings().get("title");
        assertThat(mapping.analyzerName(), equalTo("whitespace"));
        assertThat(mapping.unknownAnalyzer(), equalTo(TextEsField.UnknownAnalyzer.NONE));
        assertWarnings();

        analyzer.error("""
            FROM (FROM books), (FROM books | EVAL title = TO_TEXT(CONCAT(title, "")))
            | HIGHLIGHT "ring" ON title
            """, containsString(branchConflictError("title")));
    }

    /**
     * A RENAME of a mapped field is analyzed exactly as the field: it gets the field's mapping, and the index key when the
     * indices disagree, through a chain of RENAMEs and across FORK. A renamed LOOKUP JOIN field fails like the field.
     */
    public void testHighlightRenamedFieldKeepsMapping() {
        assumeHighlightImplicitQueryAndFieldsEnabled();
        Highlight highlight = soleHighlight(
            analyzer().addIndex("books_english", "mapping-books_english.json")
                .minimumTransportVersion(TextEsField.TEXT_FIELD_ANALYZER)
                .query("FROM books_english | RENAME title AS t | HIGHLIGHT \"ring\" ON t")
        );
        assertThat(highlight.fieldMappings().get("t").analyzerName(), equalTo("english"));
        assertWarnings(englishFallbackWarning("t"));

        for (String query : List.of(
            "FROM books* | RENAME title AS t | HIGHLIGHT \"ring\" ON t",
            "FROM books* | RENAME title AS a | RENAME a AS t | HIGHLIGHT \"ring\" ON t",
            "FROM books* | RENAME title AS t | FORK (WHERE book_no == \"1\") (WHERE book_no == \"2\") | HIGHLIGHT \"ring\" ON t",
            "FROM books* | FORK (WHERE book_no == \"1\") (WHERE book_no == \"2\") | RENAME title AS t | HIGHLIGHT \"ring\" ON t",
            "FROM books* | FORK (RENAME title AS t) (RENAME title AS t) | HIGHLIGHT \"ring\" ON t"
        )) {
            highlight = soleHighlight(booksWithConflictingTitleAnalyzer().query(query));
            assertThat(query, highlight.fieldMappings().get("t").analyzerGroups(), hasSize(2));
            assertNotNull(query, highlight.indexKey());
        }
        assertWarnings();

        booksWithConflictingTitleAnalyzer().addLookupIndex(reviewsLookup())
            .error(
                "FROM books* | LOOKUP JOIN reviews_lookup ON book_no | RENAME review AS r | HIGHLIGHT \"ring\" ON r",
                containsString(analyzerConflictError("r"))
            );
    }

    /**
     * {@code EVAL t = title} keeps the field's mapping, and the index key when the indices disagree. That still holds
     * after a {@code RENAME} of the copy and inside {@code FORK}. An expression over the field gets neither, and
     * HIGHLIGHT analyzes it like any other computed column, with no warning.
     */
    public void testHighlightEvalCopyOfFieldKeepsMapping() {
        assumeHighlightImplicitQueryAndFieldsEnabled();
        for (String query : List.of(
            "FROM books* | EVAL t = title | HIGHLIGHT \"ring\" ON t",
            "FROM books* | EVAL u = title | RENAME u AS t | HIGHLIGHT \"ring\" ON t",
            "FROM books* | EVAL t = title | FORK (WHERE book_no == \"1\") (WHERE book_no == \"2\") | HIGHLIGHT \"ring\" ON t",
            "FROM books* | FORK (EVAL t = title) (EVAL t = title) | HIGHLIGHT \"ring\" ON t"
        )) {
            Highlight highlight = soleHighlight(booksWithConflictingTitleAnalyzer().query(query));
            assertThat(query, highlight.fieldMappings().get("t").analyzerGroups(), hasSize(2));
            assertNotNull(query, highlight.indexKey());
        }

        Highlight highlight = soleHighlight(
            booksWithConflictingTitleAnalyzer().query("FROM books* | EVAL t = TO_TEXT(CONCAT(title, \"\")) | HIGHLIGHT \"ring\" ON t")
        );
        assertThat(highlight.fieldMappings(), equalTo(Map.of()));
        assertNull(highlight.indexKey());
        assertWarnings();
    }

    private static String analyzerConflictFallbackWarning(String field) {
        return highlightFallbackWarning(field, "the queried indices disagree on the analyzer for this field");
    }

    private static String analyzerConflictError(String field) {
        return "HIGHLIGHT on ["
            + field
            + "] cannot resolve an analyzer across inputs: the queried indices disagree on the analyzer for this field";
    }

    private static String branchConflictError(String field) {
        return "HIGHLIGHT on ["
            + field
            + "] cannot resolve an analyzer across inputs: the FORK or UNION ALL branches disagree on the analyzer";
    }

    /**
     * {@code books} analyzes {@code title} with {@code whitespace}, and {@code books_english} with {@code stop}. The minimum
     * transport version is {@link TextEsField#TEXT_FIELD_ANALYZER}, the oldest that can read HIGHLIGHT's index key.
     */
    public static TestAnalyzer booksWithConflictingTitleAnalyzer() {
        int gap = TextEsField.DEFAULT_POSITION_INCREMENT_GAP;
        TextEsField title = new TextEsField(
            "title",
            Map.of(),
            false,
            false,
            EsField.TimeSeriesFieldType.NONE,
            null,
            gap,
            TextEsField.UnknownAnalyzer.CONFLICT,
            List.of(
                new IndexAnalyzerGroup("whitespace", false, gap, Set.of("books")),
                new IndexAnalyzerGroup("stop", false, gap, Set.of("books_english"))
            )
        );
        EsField bookNo = new KeywordEsField("book_no", Map.of(), true, Short.MAX_VALUE, false, false, EsField.TimeSeriesFieldType.NONE);
        EsIndex index = new EsIndex(
            "books*",
            Map.of("title", title, "book_no", bookNo),
            Map.of("books", new IndexProperties(IndexMode.STANDARD, 1), "books_english", new IndexProperties(IndexMode.STANDARD, 1)),
            Map.of(),
            Map.of()
        );
        return EsqlTestUtils.analyzer().addIndex(index).stripErrorPrefix(true).minimumTransportVersion(TextEsField.TEXT_FIELD_ANALYZER);
    }

    /** A single index named {@code name} that analyzes {@code title} with {@code analyzer}. */
    private static EsIndex singleBooksIndex(String name, String analyzer) {
        return booksIndex(name, Map.of("title", textField("title", analyzer)), name);
    }

    /** {@code pattern}, which resolves to {@code indices} and maps {@code fields}. */
    private static EsIndex booksIndex(String pattern, Map<String, EsField> fields, String... indices) {
        Map<String, IndexProperties> properties = Set.of(indices)
            .stream()
            .collect(Collectors.toMap(Function.identity(), index -> new IndexProperties(IndexMode.STANDARD, 1)));
        return new EsIndex(pattern, fields, properties, Map.of(), Map.of());
    }

    /** A text field that every index analyzes with {@code analyzer}. */
    private static TextEsField textField(String name, String analyzer) {
        return textField(name, analyzer, TextEsField.UnknownAnalyzer.NONE);
    }

    private static TextEsField textField(String name, String analyzer, TextEsField.UnknownAnalyzer unknownAnalyzer) {
        return new TextEsField(
            name,
            Map.of(),
            false,
            false,
            EsField.TimeSeriesFieldType.NONE,
            analyzer,
            TextEsField.DEFAULT_POSITION_INCREMENT_GAP,
            unknownAnalyzer,
            null
        );
    }

    /** {@code reviews_lookup}, whose {@code review} field two remote clusters analyze differently, as CCS can resolve it. */
    private static IndexResolution reviewsLookup() {
        int gap = TextEsField.DEFAULT_POSITION_INCREMENT_GAP;
        TextEsField review = new TextEsField(
            "review",
            Map.of(),
            false,
            false,
            EsField.TimeSeriesFieldType.NONE,
            null,
            gap,
            TextEsField.UnknownAnalyzer.CONFLICT,
            List.of(
                new IndexAnalyzerGroup("whitespace", false, gap, Set.of("remote_a:reviews_lookup")),
                new IndexAnalyzerGroup("stop", false, gap, Set.of("remote_b:reviews_lookup"))
            )
        );
        EsField bookNo = new KeywordEsField("book_no", Map.of(), true, Short.MAX_VALUE, false, false, EsField.TimeSeriesFieldType.NONE);
        return IndexResolution.valid(
            new EsIndex(
                "reviews_lookup",
                Map.of("book_no", bookNo, "review", review),
                Map.of("reviews_lookup", new IndexProperties(IndexMode.LOOKUP, 1)),
                Map.of(),
                Map.of()
            )
        );
    }

    public void testHighlightImplicitQueryPassesDocPreservingCommands() {
        assumeHighlightImplicitQueryAndFieldsEnabled();
        for (String highlightCommand : List.of("HIGHLIGHT ON first_name", "HIGHLIGHT")) {
            Highlight highlight = soleHighlight(supportsHighlight(basicWithEnrich()).query("""
                FROM test
                | WHERE MATCH(first_name, "x")
                | EVAL copy = first_name
                | KEEP first_name, last_name, languages, copy
                | SORT first_name
                | LIMIT 10
                | DISSECT copy "%{part}"
                | EVAL x = to_string(languages)
                | ENRICH languages ON x
                | SAMPLE 0.5
                """ + "| " + highlightCommand));

            assertThat(highlightCommand, highlight.query(), instanceOf(Match.class));
            assertTrue(highlightCommand, highlight.implicitQuery());
            assertThat(highlightCommand, fieldNames(highlight.fields()), equalTo(List.of("first_name")));
        }
    }

    public void testHighlightImplicitQueryPassesCommonCommands() {
        assumeHighlightImplicitQueryAndFieldsEnabled();
        TestAnalyzer analyzer = supportsHighlight(basic());
        for (String command : List.of(
            "EVAL x = emp_no + 1",
            "DROP last_name",
            "KEEP first_name, emp_no",
            "SORT emp_no",
            "LIMIT 2 BY languages",
            "SORT emp_no | LIMIT 2 BY languages"
        )) {
            Highlight highlight = soleHighlight(analyzer.query("FROM test | WHERE MATCH(first_name, \"x\") | " + command + " | HIGHLIGHT"));
            assertThat(command, Expressions.name(as(highlight.query(), Match.class).field()), equalTo("first_name"));
            assertTrue(command, highlight.implicitQuery());
            assertThat(command, fieldNames(highlight.fields()), equalTo(List.of("first_name")));
        }
    }

    /**
     * IN / NOT IN subqueries keep the outer rows, so HIGHLIGHT borrows through the left side of the join. The subquery's own
     * WHERE selects other documents and is never borrowed.
     */
    public void testHighlightImplicitQueryDescendsThroughInSubqueryJoins() {
        assumeHighlightImplicitQueryAndFieldsEnabled();
        TestAnalyzer analyzer = supportsHighlight(basic());
        String subquery = "(FROM test | WHERE MATCH(last_name, \"y\") | KEEP emp_no)";
        for (var shape : List.<Map.Entry<String, Class<? extends LogicalPlan>>>of(
            Map.entry("WHERE MATCH(first_name, \"x\") | WHERE emp_no IN " + subquery, SemiJoin.class),
            Map.entry("WHERE MATCH(first_name, \"x\") AND emp_no IN " + subquery, SemiJoin.class),
            Map.entry("WHERE MATCH(first_name, \"x\") | WHERE emp_no NOT IN " + subquery, AntiJoin.class),
            Map.entry("WHERE MATCH(first_name, \"x\") | WHERE emp_no IN " + subquery + " OR emp_no > 5", MarkJoin.class)
        )) {
            Highlight highlight = soleHighlight(analyzer.query("FROM test | " + shape.getKey() + " | HIGHLIGHT"));
            assertTrue(shape.getKey(), highlight.anyMatch(shape.getValue()::isInstance));
            assertThat(shape.getKey(), Expressions.name(as(highlight.query(), Match.class).field()), equalTo("first_name"));
            assertTrue(shape.getKey(), highlight.implicitQuery());
            assertThat(shape.getKey(), fieldNames(highlight.fields()), equalTo(List.of("first_name")));
        }
        analyzer.error(
            "FROM test | WHERE emp_no IN " + subquery + " | HIGHLIGHT",
            containsString("HIGHLIGHT requires a query or a preceding full-text WHERE")
        );
    }

    public void testBareHighlightDerivesQueryFieldsAndGeneratedOutput() {
        assumeHighlightImplicitQueryAndFieldsEnabled();
        Highlight highlight = soleHighlight(supportsHighlight(basic()).query("""
            FROM test
            | WHERE MATCH(first_name, "x")
            | HIGHLIGHT
            """));

        assertThat(highlight.query(), instanceOf(Match.class));
        assertTrue(highlight.implicitQuery());
        assertThat(fieldNames(highlight.fields()), equalTo(List.of("first_name")));
        assertThat(highlight.generatedAttributes(), hasSize(1));
        Attribute generated = highlight.generatedAttributes().getFirst();
        assertThat(generated.name(), equalTo("highlight_first_name"));
        assertThat(generated.dataType(), equalTo(KEYWORD));
        assertTrue(highlight.output().contains(generated));
    }

    public void testBareHighlightFallsBackToAllStringFields() {
        assumeHighlightImplicitQueryAndFieldsEnabled();
        Highlight highlight = soleHighlight(supportsHighlight(basic()).query("FROM test | HIGHLIGHT \"fox\""));
        List<String> expected = highlight.child()
            .output()
            .stream()
            .filter(a -> DataType.isString(a.dataType()) && a instanceof MetadataAttribute == false)
            .map(Attribute::name)
            .toList();

        assertThat(fieldNames(highlight.fields()), equalTo(expected));
    }

    public void testHighlightDerivedFieldsIgnoreNegativeExplicitSubtrees() {
        assumeHighlightImplicitQueryAndFieldsEnabled();
        Highlight highlight = soleHighlight(
            supportsHighlight(basic()).query("FROM test | HIGHLIGHT MATCH(first_name, \"x\") AND NOT MATCH(last_name, \"y\")")
        );

        assertThat(fieldNames(highlight.fields()), equalTo(List.of("first_name")));
        assertTrue(highlight.derivedFields());
    }

    public void testHighlightOnStarExcludesSyntheticUnionTypeAttributes() {
        assumeHighlightImplicitQueryAndFieldsEnabled();
        // ::keyword plus unresolved timestamp keeps the Filter open until ResolveUnionTypes appends $$title$...;
        // ON * must not mint highlight_$$....
        FieldCapabilitiesResponse caps = new FieldCapabilitiesResponse(
            List.of(
                fieldCapabilitiesIndexResponse("idx1", fieldResponseMap(Map.of("title", "text", "body", "text", "@timestamp", "date"))),
                fieldCapabilitiesIndexResponse("idx2", fieldResponseMap(Map.of("title", "keyword", "body", "text", "@timestamp", "date")))
            ),
            List.of()
        );
        Highlight highlight = soleHighlight(supportsHighlight(analyzer().addIndex(mergedResolution("idx1,idx2", caps))).query("""
            FROM idx1,idx2
            | WHERE title::keyword == "x" AND @timestamp > "2020-01-01"
            | HIGHLIGHT "x" ON *
            """));

        assertThat(fieldNames(highlight.fields()), hasItem("body"));
        assertThat(fieldNames(highlight.generatedAttributes()), everyItem(not(startsWith("highlight_$$"))));
        assertThat(fieldNames(highlight.fields()), everyItem(not(startsWith("$$"))));
        // These caps report no analyzer names.
        assertWarnings(notReportedFallbackWarning("body"));
    }

    public void testHighlightExplicitQueryBeatsUpstreamWhere() {
        assumeHighlightImplicitQueryAndFieldsEnabled();
        Highlight highlight = soleHighlight(supportsHighlight(basic()).query("""
            FROM test
            | WHERE MATCH(first_name, "x")
            | HIGHLIGHT MATCH(last_name, "y") ON last_name
            """));

        Match match = as(highlight.query(), Match.class);
        assertThat(Expressions.name(match.field()), equalTo("last_name"));
        assertFalse(highlight.implicitQuery());
    }

    public void testHighlightRejectsDerivedQueryTargetingOnlyDroppedField() {
        assumeHighlightImplicitQueryAndFieldsEnabled();
        supportsHighlight(basic()).error(
            "FROM test | WHERE MATCH(first_name, \"x\") | DROP first_name | HIGHLIGHT",
            allOf(
                containsString("HIGHLIGHT found no text or keyword fields to highlight"),
                containsString("first_name"),
                containsString("renamed or dropped")
            )
        );
    }

    public void testHighlightImplicitQueryFollowsRenamedFields() {
        assumeHighlightImplicitQueryAndFieldsEnabled();
        TestAnalyzer analyzer = supportsHighlight(basic());
        for (var follow : List.of(Map.entry("RENAME first_name AS fn", "fn"), Map.entry("MV_EXPAND first_name", "first_name"))) {
            Highlight highlight = soleHighlight(
                analyzer.query("FROM test | WHERE MATCH(first_name, \"x\") | " + follow.getKey() + " | HIGHLIGHT")
            );
            assertThat(Expressions.name(as(highlight.query(), Match.class).field()), equalTo(follow.getValue()));
            assertTrue(highlight.implicitQuery());
            assertThat(fieldNames(highlight.fields()), equalTo(List.of(follow.getValue())));
        }
        analyzer.error(
            "FROM test | WHERE MATCH(first_name, \"x\") | EVAL first_name = last_name | HIGHLIGHT",
            allOf(
                containsString("HIGHLIGHT cannot borrow the WHERE condition on"),
                containsString("first_name"),
                containsString("redefined after the WHERE")
            )
        );
    }

    public void testHighlightAnalysisConverges() {
        assumeHighlightImplicitQueryAndFieldsEnabled();
        TestAnalyzer testAnalyzer = supportsHighlight(basic());
        LogicalPlan analyzed = testAnalyzer.query("FROM test | WHERE MATCH(first_name, \"x\") | HIGHLIGHT");
        LogicalPlan analyzedAgain = testAnalyzer.buildAnalyzer().analyze(analyzed);

        assertThat(soleHighlight(analyzedAgain), equalTo(soleHighlight(analyzed)));
    }

    /**
     * Implicit HIGHLIGHT is rejected below {@link Highlight#ESQL_HIGHLIGHT_IMPLICIT_QUERY_AND_FIELDS}, so these
     * tests must pin a version that supports the derived query and field flags rather than take the randomized default.
     */
    private static TestAnalyzer supportsHighlight(TestAnalyzer analyzer) {
        return analyzer.minimumTransportVersion(Highlight.ESQL_HIGHLIGHT_IMPLICIT_QUERY_AND_FIELDS);
    }

    private TestAnalyzer basic() {
        return analyzer().addEmployees("test").stripErrorPrefix(true);
    }

    private TestAnalyzer basicWithEnrich() {
        return basic().addEnrichPolicy("match", "languages", "language_code", "languages_idx", "mapping-languages.json");
    }

    private TestAnalyzer denseVector() {
        return analyzer().addIndex("test", "mapping-dense_vector-all_element_types.json");
    }

    private TestAnalyzer tsdb() {
        return analyzer().addIndex("test", "tsdb-mapping.json", IndexMode.TIME_SERIES);
    }

    private TestAnalyzer k8s() {
        return analyzer().addK8sDownsampled();
    }

    private TestAnalyzer allTypes() {
        return analyzer().addIndex("books", "mapping-all-types.json").addAnalysisTestsInferenceResolution();
    }

    private TestAnalyzer sampleData() {
        return analyzer().addSampleData();
    }

    private TestAnalyzer books() {
        return analyzer().addIndex("books", "mapping-books.json").addAnalysisTestsInferenceResolution();
    }

    private TestAnalyzer defaultMapping() {
        return analyzer().addDefaultIndex();
    }

    private TestAnalyzer multiFieldVariation() {
        return analyzer().addIndex("test", "mapping-multi-field-variation.json");
    }

    private TestAnalyzer multiFieldWithNested() {
        return analyzer().addIndex("test", "mapping-multi-field-with-nested.json");
    }
}
