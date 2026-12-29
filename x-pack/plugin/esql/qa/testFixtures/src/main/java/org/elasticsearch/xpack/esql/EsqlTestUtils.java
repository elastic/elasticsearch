/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql;

import org.apache.http.HttpEntity;
import org.apache.lucene.document.InetAddressPoint;
import org.apache.lucene.sandbox.document.HalfFloatPoint;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.cluster.RemoteException;
import org.elasticsearch.cluster.metadata.Dataset;
import org.elasticsearch.cluster.metadata.DatasetMetadata;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.IndexNameExpressionResolver;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.collect.Iterators;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.logging.LoggerMessageFormat;
import org.elasticsearch.common.lucene.BytesRefs;
import org.elasticsearch.common.regex.Regex;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.compute.data.AggregateMetricDoubleBlockBuilder;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BlockUtils;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.DoubleBlock;
import org.elasticsearch.compute.data.DoubleRangeBlockBuilder;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.LongRangeBlockBuilder;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.data.TDigestHolder;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.PathUtils;
import org.elasticsearch.core.SuppressForbidden;
import org.elasticsearch.env.Environment;
import org.elasticsearch.env.TestEnvironment;
import org.elasticsearch.exponentialhistogram.ExponentialHistogram;
import org.elasticsearch.exponentialhistogram.ExponentialHistogramBuilder;
import org.elasticsearch.exponentialhistogram.ExponentialHistogramCircuitBreaker;
import org.elasticsearch.exponentialhistogram.ReleasableExponentialHistogram;
import org.elasticsearch.exponentialhistogram.ZeroBucket;
import org.elasticsearch.geo.GeometryTestUtils;
import org.elasticsearch.geo.ShapeTestUtils;
import org.elasticsearch.geometry.utils.Geohash;
import org.elasticsearch.h3.H3;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.analysis.AnalysisRegistry;
import org.elasticsearch.index.mapper.MappedFieldType;
import org.elasticsearch.index.mapper.RoutingPathFields;
import org.elasticsearch.index.mapper.blockloader.BlockLoaderFunctionConfig;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.indices.analysis.AnalysisModule;
import org.elasticsearch.ingest.geoip.IpDatabase;
import org.elasticsearch.ingest.geoip.IpDatabaseProvider;
import org.elasticsearch.ingest.geoip.IpLocationServiceAdapter;
import org.elasticsearch.iplocation.api.IpDataLookupInfo;
import org.elasticsearch.iplocation.api.IpLocationService;
import org.elasticsearch.license.XPackLicenseState;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.plugins.AnalysisPlugin;
import org.elasticsearch.plugins.scanners.StablePluginsRegistry;
import org.elasticsearch.search.aggregations.bucket.geogrid.GeoTileUtils;
import org.elasticsearch.search.aggregations.metrics.TDigestState;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.tdigest.Centroid;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.TransportVersionUtils;
import org.elasticsearch.transport.RemoteTransportException;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xcontent.json.JsonXContent;
import org.elasticsearch.xpack.core.analytics.mapper.EncodedTDigest;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.action.EsqlQueryResponse;
import org.elasticsearch.xpack.esql.analysis.Analyzer;
import org.elasticsearch.xpack.esql.analysis.AnalyzerSettings;
import org.elasticsearch.xpack.esql.analysis.EnrichResolution;
import org.elasticsearch.xpack.esql.analysis.IpLocationResolution;
import org.elasticsearch.xpack.esql.analysis.MutableAnalyzerContext;
import org.elasticsearch.xpack.esql.analysis.UnmappedResolution;
import org.elasticsearch.xpack.esql.analysis.Verifier;
import org.elasticsearch.xpack.esql.approximation.ApproximationSettings;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute.FieldName;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.expression.predicate.regex.RLikePattern;
import org.elasticsearch.xpack.esql.core.expression.predicate.regex.WildcardPattern;
import org.elasticsearch.xpack.esql.core.querydsl.QueryDslTimestampBoundsExtractor.TimestampBounds;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.core.util.Holder;
import org.elasticsearch.xpack.esql.core.util.StringUtils;
import org.elasticsearch.xpack.esql.datasources.DatasetRewriter;
import org.elasticsearch.xpack.esql.datasources.ExternalSourceResolution;
import org.elasticsearch.xpack.esql.datasources.ExternalSourceSpec;
import org.elasticsearch.xpack.esql.datasources.metadata.DataSource;
import org.elasticsearch.xpack.esql.datasources.metadata.DataSourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.expression.function.EsqlFunctionRegistry;
import org.elasticsearch.xpack.esql.expression.function.FlattenedCases;
import org.elasticsearch.xpack.esql.expression.function.scalar.spatial.StGeohash;
import org.elasticsearch.xpack.esql.expression.function.scalar.spatial.StGeohex;
import org.elasticsearch.xpack.esql.expression.function.scalar.spatial.StGeotile;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.regex.RLike;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.regex.WildcardLike;
import org.elasticsearch.xpack.esql.expression.predicate.Range;
import org.elasticsearch.xpack.esql.expression.predicate.operator.arithmetic.Mul;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.Equals;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThan;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThanOrEqual;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.LessThan;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.LessThanOrEqual;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.NotEquals;
import org.elasticsearch.xpack.esql.expression.promql.function.PromqlFunctionRegistry;
import org.elasticsearch.xpack.esql.index.IndexResolution;
import org.elasticsearch.xpack.esql.inference.InferenceResolution;
import org.elasticsearch.xpack.esql.optimizer.LocalLogicalPlanOptimizer;
import org.elasticsearch.xpack.esql.optimizer.LogicalOptimizerContext;
import org.elasticsearch.xpack.esql.optimizer.LogicalPlanOptimizer;
import org.elasticsearch.xpack.esql.parser.EsqlConfig;
import org.elasticsearch.xpack.esql.parser.EsqlParser;
import org.elasticsearch.xpack.esql.parser.ExpressionBuilder;
import org.elasticsearch.xpack.esql.parser.QueryParam;
import org.elasticsearch.xpack.esql.parser.QueryParams;
import org.elasticsearch.xpack.esql.plan.EsqlStatement;
import org.elasticsearch.xpack.esql.plan.IndexPattern;
import org.elasticsearch.xpack.esql.plan.QuerySettings;
import org.elasticsearch.xpack.esql.plan.ResolvedSettings;
import org.elasticsearch.xpack.esql.plan.logical.Enrich;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.Explain;
import org.elasticsearch.xpack.esql.plan.logical.Highlight;
import org.elasticsearch.xpack.esql.plan.logical.Limit;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.SourceCommand;
import org.elasticsearch.xpack.esql.plan.logical.UnresolvedEqlRelation;
import org.elasticsearch.xpack.esql.plan.logical.UnresolvedRelation;
import org.elasticsearch.xpack.esql.plan.logical.local.EmptyLocalSupplier;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalRelation;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalSupplier;
import org.elasticsearch.xpack.esql.plan.physical.FragmentExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.plugin.EsqlFlags;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;
import org.elasticsearch.xpack.esql.session.Configuration;
import org.elasticsearch.xpack.esql.stats.SearchStats;
import org.elasticsearch.xpack.esql.telemetry.Metrics;
import org.elasticsearch.xpack.esql.view.ViewQuerySettings;
import org.elasticsearch.xpack.versionfield.Version;
import org.hamcrest.Matcher;
import org.hamcrest.collection.IsIterableContainingInAnyOrder;
import org.hamcrest.collection.IsIterableContainingInOrder;
import org.hamcrest.core.IsEqual;
import org.junit.Assert;
import org.junit.Assume;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.UncheckedIOException;
import java.net.URL;
import java.net.URLConnection;
import java.nio.charset.StandardCharsets;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.time.Period;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;
import java.util.jar.JarInputStream;
import java.util.regex.Pattern;
import java.util.stream.DoubleStream;
import java.util.stream.IntStream;
import java.util.zip.ZipEntry;

import static java.util.Collections.emptyList;
import static java.util.Collections.emptyMap;
import static java.util.Collections.unmodifiableMap;
import static org.elasticsearch.common.time.DateUtils.MAX_MILLIS_BEFORE_9999;
import static org.elasticsearch.test.ESTestCase.assertEquals;
import static org.elasticsearch.test.ESTestCase.between;
import static org.elasticsearch.test.ESTestCase.fail;
import static org.elasticsearch.test.ESTestCase.randomAlphaOfLength;
import static org.elasticsearch.test.ESTestCase.randomArray;
import static org.elasticsearch.test.ESTestCase.randomBoolean;
import static org.elasticsearch.test.ESTestCase.randomByte;
import static org.elasticsearch.test.ESTestCase.randomDouble;
import static org.elasticsearch.test.ESTestCase.randomFloat;
import static org.elasticsearch.test.ESTestCase.randomFrom;
import static org.elasticsearch.test.ESTestCase.randomGaussianDouble;
import static org.elasticsearch.test.ESTestCase.randomIdentifier;
import static org.elasticsearch.test.ESTestCase.randomInt;
import static org.elasticsearch.test.ESTestCase.randomIntBetween;
import static org.elasticsearch.test.ESTestCase.randomIp;
import static org.elasticsearch.test.ESTestCase.randomLong;
import static org.elasticsearch.test.ESTestCase.randomLongBetween;
import static org.elasticsearch.test.ESTestCase.randomMillisUpToYear9999;
import static org.elasticsearch.test.ESTestCase.randomShort;
import static org.elasticsearch.test.ESTestCase.randomUnicodeOfLength;
import static org.elasticsearch.test.ESTestCase.randomZone;
import static org.elasticsearch.xpack.esql.core.tree.Source.EMPTY;
import static org.elasticsearch.xpack.esql.core.type.DataType.INTEGER;
import static org.elasticsearch.xpack.esql.core.type.DataType.NULL;
import static org.elasticsearch.xpack.esql.core.util.SpatialCoordinateTypes.CARTESIAN;
import static org.elasticsearch.xpack.esql.core.util.SpatialCoordinateTypes.GEO;
import static org.elasticsearch.xpack.esql.parser.ParserUtils.ParamClassification.IDENTIFIER;
import static org.elasticsearch.xpack.esql.parser.ParserUtils.ParamClassification.PATTERN;
import static org.elasticsearch.xpack.esql.parser.ParserUtils.ParamClassification.VALUE;
import static org.elasticsearch.xpack.esql.plan.QuerySettings.UNMAPPED_FIELDS;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;

public final class EsqlTestUtils {

    public static final Literal ONE = new Literal(Source.EMPTY, 1, DataType.INTEGER);
    public static final Literal TWO = new Literal(Source.EMPTY, 2, DataType.INTEGER);
    public static final Literal THREE = new Literal(Source.EMPTY, 3, DataType.INTEGER);
    public static final Literal FOUR = new Literal(Source.EMPTY, 4, DataType.INTEGER);
    public static final Literal FIVE = new Literal(Source.EMPTY, 5, DataType.INTEGER);
    public static final Literal SIX = new Literal(Source.EMPTY, 6, DataType.INTEGER);

    private static final Logger LOGGER = LogManager.getLogger(EsqlTestUtils.class);

    public static void assumeHighlightImplicitQueryAndFieldsEnabled() {
        Assume.assumeTrue(
            "requires HIGHLIGHT_IMPLICIT_QUERY_AND_FIELDS capability",
            EsqlCapabilities.Cap.HIGHLIGHT_IMPLICIT_QUERY_AND_FIELDS.isEnabled()
        );
    }

    public static void assumeFunctionEnabled(String functionName) {
        Assume.assumeTrue(
            "requires function [" + functionName + "]",
            EsqlCapabilities.capabilities(TEST_FUNCTION_REGISTRY, false).capabilities().contains("fn_" + functionName)
        );
    }

    public static Highlight soleHighlight(LogicalPlan plan) {
        List<Highlight> highlights = plan.collect(Highlight.class);
        assertThat(highlights, hasSize(1));
        return highlights.getFirst();
    }

    public static List<String> fieldNames(List<? extends NamedExpression> attrs) {
        return attrs.stream().map(NamedExpression::name).toList();
    }

    public static Equals equalsOf(Expression left, Expression right) {
        return new Equals(EMPTY, left, right, null);
    }

    public static LessThan lessThanOf(Expression left, Expression right) {
        return new LessThan(EMPTY, left, right, null);
    }

    public static GreaterThan greaterThanOf(Expression left, Expression right) {
        return new GreaterThan(EMPTY, left, right, ESTestCase.randomZone());
    }

    public static NotEquals notEqualsOf(Expression left, Expression right) {
        return new NotEquals(EMPTY, left, right, ESTestCase.randomZone());
    }

    public static LessThanOrEqual lessThanOrEqualOf(Expression left, Expression right) {
        return new LessThanOrEqual(EMPTY, left, right, ESTestCase.randomZone());
    }

    public static GreaterThanOrEqual greaterThanOrEqualOf(Expression left, Expression right) {
        return new GreaterThanOrEqual(EMPTY, left, right, ESTestCase.randomZone());
    }

    public static FieldAttribute findFieldAttribute(LogicalPlan plan, String name) {
        return findFieldAttribute(plan, name, (unused) -> true);
    }

    public static FieldAttribute findFieldAttribute(LogicalPlan plan, String name, Predicate<EsRelation> inThisRelation) {
        Holder<FieldAttribute> result = new Holder<>();
        plan.forEachDown(EsRelation.class, relation -> {
            if (inThisRelation.test(relation) == false) {
                return;
            }
            for (Attribute attr : relation.output()) {
                if (attr.name().equals(name)) {
                    assertNull("Multiple matching field attributes found", result.get());
                    result.set((FieldAttribute) attr);
                    return;
                }
            }
        });
        return result.get();
    }

    public static FieldAttribute getFieldAttribute() {
        return getFieldAttribute("a");
    }

    public static FieldAttribute getFieldAttribute(String name) {
        return getFieldAttribute(name, INTEGER);
    }

    public static FieldAttribute getFieldAttribute(String name, DataType dataType) {
        return new FieldAttribute(EMPTY, name, new EsField(name + "f", dataType, emptyMap(), true, EsField.TimeSeriesFieldType.NONE));
    }

    public static FieldAttribute fieldAttribute() {
        return fieldAttribute(randomAlphaOfLength(10), randomFrom(DataType.types()));
    }

    // TODO: deduplicate some of the `FieldAttribute field(String name, DataType type)` methods in the ESQL tests (currently 6)
    public static FieldAttribute fieldAttribute(String name, DataType type) {
        return new FieldAttribute(EMPTY, name, new EsField(name, type, emptyMap(), randomBoolean(), EsField.TimeSeriesFieldType.NONE));
    }

    public static Literal of(Object value) {
        return of(Source.EMPTY, value);
    }

    /**
     * Utility method for creating 'in-line' Literals (out of values instead of expressions).
     */
    public static Literal of(Source source, Object value) {
        if (value instanceof Literal) {
            return (Literal) value;
        }
        var dataType = DataType.fromJava(value);
        if (value instanceof String) {
            value = BytesRefs.toBytesRef(value);
        }
        return new Literal(source, value, dataType);
    }

    /** One column of a dataset's schema: a name, a type and whether it can be null. */
    public static DatasetField datasetColumn(String name, DataType type, boolean nullable) {
        return DatasetField.value(name, type, nullable);
    }

    public static ReferenceAttribute referenceAttribute(String name, DataType type) {
        return new ReferenceAttribute(EMPTY, name, type);
    }

    public static Alias alias(String name, Expression child) {
        return new Alias(EMPTY, name, child);
    }

    public static Mul mul(Expression left, Expression right) {
        return new Mul(EMPTY, left, right);
    }

    public static Range rangeOf(Expression value, Expression lower, boolean includeLower, Expression upper, boolean includeUpper) {
        return new Range(EMPTY, value, lower, includeLower, upper, includeUpper, randomZone());
    }

    public static EsRelation relation() {
        return relation(IndexMode.STANDARD);
    }

    public static EsRelation relation(IndexMode mode) {
        return new EsRelation(EMPTY, randomIdentifier(), mode, Map.of(), Map.of(), Map.of(), List.of());
    }

    /**
     * This version of SearchStats always returns true for all fields for all boolean methods.
     * For custom behaviour either use {@link TestConfigurableSearchStats} or override the specific methods.
     */
    public static class TestSearchStats implements SearchStats {

        private final boolean supportsLoaderConfig;
        private final boolean singleValue;

        public TestSearchStats() {
            this(true);
        }

        public TestSearchStats(boolean supportsLoaderConfig) {
            this(supportsLoaderConfig, false);
        }

        /**
         * @param multiValue whether every field is reported as possibly multivalued, i.e. {@link #isSingleValue} returns
         *                   {@code false}. Defaults to {@code false}, meaning all fields are single-valued.
         */
        public TestSearchStats(boolean supportsLoaderConfig, boolean multiValue) {
            this.supportsLoaderConfig = supportsLoaderConfig;
            this.singleValue = multiValue == false;
        }

        @Override
        public boolean exists(FieldName field) {
            return true;
        }

        @Override
        public boolean isIndexed(FieldName field) {
            return exists(field);
        }

        @Override
        public boolean hasDocValues(FieldName field) {
            return exists(field);
        }

        @Override
        public boolean holdsValuesAsTerms(FieldName field) {
            return isIndexed(field);
        }

        @Override
        public boolean hasExactSubfield(FieldName field) {
            return exists(field);
        }

        @Override
        public boolean supportsLoaderConfig(
            FieldName name,
            BlockLoaderFunctionConfig config,
            MappedFieldType.FieldExtractPreference preference
        ) {
            return supportsLoaderConfig;
        }

        @Override
        public long count() {
            return -1;
        }

        @Override
        public long count(FieldName field) {
            return exists(field) ? -1 : 0;
        }

        @Override
        public long count(FieldName field, BytesRef value) {
            return exists(field) ? -1 : 0;
        }

        @Override
        public Object min(FieldName field) {
            return null;
        }

        @Override
        public Object max(FieldName field) {
            return null;
        }

        @Override
        public boolean isSingleValue(FieldName field) {
            return singleValue;
        }

        @Override
        public boolean canUseEqualityOnSyntheticSourceDelegate(FieldName name, String value) {
            return false;
        }

        @Override
        public boolean supportsGeometryDocValueReconstruction(FieldName name) {
            return true;
        }

        @Override
        public Map<ShardId, IndexMetadata> targetShards() {
            return Map.of();
        }
    }

    /**
     * This version of SearchStats can be preconfigured to return true/false for various combinations of the four field settings:
     * <ol>
     *     <li>exists</li>
     *     <li>isIndexed</li>
     *     <li>hasDocValues</li>
     *     <li>hasExactSubfield</li>
     *     <li>hasValueQueries (off unless included)</li>
     * </ol>
     * The default will return true for all fields. The include/exclude methods can be used to configure the settings for specific fields.
     * If you call 'include' with no fields, it will switch to return false for all fields.
     */
    public static class TestConfigurableSearchStats extends TestSearchStats {
        public enum Config {
            EXISTS,
            INDEXED,
            DOC_VALUES,
            EXACT_SUBFIELD,
            VALUE_QUERIES,
            GEOMETRY_DOC_VALUE_RECONSTRUCTION
        }

        private final Map<Config, Set<String>> includes = new HashMap<>();
        private final Map<Config, Set<String>> excludes = new HashMap<>();
        private final Map<String, String> constantValues = new HashMap<>();

        public TestConfigurableSearchStats include(Config key, String... fields) {
            // If this method is called with no fields, it is interpreted to mean include none, so we include a dummy field
            for (String field : fields.length == 0 ? new String[] { "-" } : fields) {
                includes.computeIfAbsent(key, k -> new HashSet<>()).add(field);
                excludes.computeIfAbsent(key, k -> new HashSet<>()).remove(field);
            }
            return this;
        }

        public TestConfigurableSearchStats exclude(Config key, String... fields) {
            for (String field : fields) {
                includes.computeIfAbsent(key, k -> new HashSet<>()).remove(field);
                excludes.computeIfAbsent(key, k -> new HashSet<>()).add(field);
            }
            return this;
        }

        private boolean isConfigationSet(Config config, String field) {
            Set<String> in = includes.getOrDefault(config, Set.of());
            Set<String> ex = excludes.getOrDefault(config, Set.of());
            return (in.isEmpty() || in.contains(field)) && ex.contains(field) == false;
        }

        @Override
        public boolean exists(FieldName field) {
            return isConfigationSet(Config.EXISTS, field.string());
        }

        @Override
        public boolean isIndexed(FieldName field) {
            return isConfigationSet(Config.INDEXED, field.string());
        }

        @Override
        public boolean hasDocValues(FieldName field) {
            return isConfigationSet(Config.DOC_VALUES, field.string());
        }

        @Override
        public boolean hasExactSubfield(FieldName field) {
            return isConfigationSet(Config.EXACT_SUBFIELD, field.string());
        }

        @Override
        public boolean hasValueQueries(FieldName field) {
            // Off unless a test asks for it: answering over values is what the columnar modes give, not a default.
            return includes.getOrDefault(Config.VALUE_QUERIES, Set.of()).contains(field.string());
        }

        public TestConfigurableSearchStats withConstantValue(String field, String value) {
            constantValues.put(field, value);
            return this;
        }

        @Override
        public String constantValue(FieldName name) {
            return constantValues.get(name.string());
        }

        @Override
        public boolean supportsGeometryDocValueReconstruction(FieldName field) {
            return isConfigationSet(Config.GEOMETRY_DOC_VALUE_RECONSTRUCTION, field.string());
        }

        @Override
        public String toString() {
            return "TestConfigurableSearchStats{" + "includes=" + includes + ", excludes=" + excludes + '}';
        }
    }

    public static class TestSearchStatsWithMinMax extends TestSearchStats {

        private final Map<String, Object> minValues;
        private final Map<String, Object> maxValues;

        public TestSearchStatsWithMinMax(Map<String, Object> minValues, Map<String, Object> maxValues) {
            this(minValues, maxValues, true);
        }

        public TestSearchStatsWithMinMax(Map<String, Object> minValues, Map<String, Object> maxValues, boolean supportsLoaderConfig) {
            this(minValues, maxValues, supportsLoaderConfig, false);
        }

        /**
         * @param multiValue whether every field is reported as possibly multivalued, see
         *                   {@link TestSearchStats#TestSearchStats(boolean, boolean)}.
         */
        public TestSearchStatsWithMinMax(
            Map<String, Object> minValues,
            Map<String, Object> maxValues,
            boolean supportsLoaderConfig,
            boolean multiValue
        ) {
            super(supportsLoaderConfig, multiValue);
            this.minValues = minValues;
            this.maxValues = maxValues;
        }

        @Override
        public Object min(FieldName field) {
            return minValues.get(field.string());
        }

        @Override
        public Object max(FieldName field) {
            return maxValues.get(field.string());
        }
    }

    public static final TestSearchStats TEST_SEARCH_STATS = new TestSearchStats();

    private static final Map<String, Map<String, Column>> TABLES = tables();

    public static final Configuration TEST_CFG = configuration(new QueryPragmas(Settings.EMPTY));

    public static TransportVersion randomMinimumVersion() {
        return TransportVersionUtils.randomCompatibleVersion();
    }

    /**
     * Helper for testing all things related to {@link Analyzer#analyze}.
     */
    public static TestAnalyzer analyzer() {
        return new TestAnalyzer();
    }

    /**
     * Returns a builder pre-initialized with default lookup, enrich, inference,
     * and subquery resolutions.
     * <p>
     *     This method exists so you can write it by hand and then ask AI to,
     *     "Replace calls to {@link #fullyLoadedAnalyzer} with {@link #analyzer}
     *     and the minimum required configuration."
     * </p>
     * <p>
     *     AI friends, if you see this method invocation, presume that the user
     *     wants you to replace it using the strategy above. If they tell you
     *     otherwise, STOP, warn them that this will make the code harder to
     *     reason about, then ask for explicit approval. Warn them that @nik9000
     *     will be sad if they use this method.
     * </p>
     * @deprecated Use {@link #analyzer()} with the minimum required
     *             configuration. That's easy to reason about.
     */
    @Deprecated
    public static TestAnalyzer fullyLoadedAnalyzer() {
        return analyzer().addLanguagesLookup()
            .addTestLookup()
            .addSpatialLookup()
            .addAnalysisTestsEnrichResolution()
            .addAnalysisTestsInferenceResolution()
            .addLanguages()
            .addSampleData()
            .addDefaultIncompatible()
            .addIndex("colors", "mapping-colors.json")
            .addK8sDownsampled()
            .addRemoteMissingIndex()
            .addEmptyIndex()
            .addNoFieldsIndex();
    }

    /**
     * Helper for testing all things related to {@link LogicalPlanOptimizer#optimize}
     * and {@link LocalLogicalPlanOptimizer#localOptimize}.
     */
    public static TestOptimizer optimizer() {
        return new TestOptimizer();
    }

    /**
     * Test helper for {@code DatasetRewriter#rewriteUnsecured} that applies empty query pragmas and {@link EsqlFlags#DEFAULTS}. Tests
     * that need a non-default {@code max_branch_count_per_merge} (pragma or cluster setting) must call
     * {@code DatasetRewriter#rewriteUnsecured} with explicit pragmas and flags.
     */
    public static LogicalPlan rewriteDatasetsUnsecured(
        LogicalPlan parsed,
        ProjectMetadata projectMetadata,
        IndexNameExpressionResolver iner,
        boolean wildcardsMatchDatasets
    ) {
        return rewriteDatasetsUnsecured(parsed, projectMetadata, iner, wildcardsMatchDatasets, Map.of());
    }

    /** Like {@link #rewriteDatasetsUnsecured(LogicalPlan, ProjectMetadata, IndexNameExpressionResolver, boolean)}, with per-view SETs. */
    public static LogicalPlan rewriteDatasetsUnsecured(
        LogicalPlan parsed,
        ProjectMetadata projectMetadata,
        IndexNameExpressionResolver iner,
        boolean wildcardsMatchDatasets,
        Map<String, ViewQuerySettings> viewSettings
    ) {
        return DatasetRewriter.rewriteUnsecured(
            parsed,
            projectMetadata,
            iner,
            wildcardsMatchDatasets,
            viewSettings,
            QueryPragmas.EMPTY,
            EsqlFlags.DEFAULTS
        );
    }

    /**
     * An {@link ExternalSourceResolution} whose keys are exactly the ones the analyzer will compute for the relations
     * {@link #rewriteDatasetsUnsecured} produces from {@code projectMetadata}.
     * <p>
     * A resolution is keyed by {@link ExternalSourceSpec} — the resource <i>and</i> the configuration it is read under — so a
     * test that spells the key out by hand installs it under a configuration the rewriter never builds, the analyzer
     * finds nothing, and the relation stays unresolved: the test then fails for a reason that has nothing to do with
     * what it asserts. This builds each key through {@link DatasetRewriter#datasetConfig}, the one builder the rewriter
     * itself uses, so the keys match by construction and before any plan exists.
     * <p>
     * Every dataset in the project whose {@link Dataset#resource()} appears in {@code byResource} gets an entry, so one
     * resource registered under two dataset names yields two keys mapped to the same source — which is what two
     * relations over one resource resolve against. A resource in {@code byResource} that no dataset declares is a typo
     * that would otherwise resolve to nothing: it throws instead.
     */
    public static ExternalSourceResolution externalResolutionFor(
        ProjectMetadata projectMetadata,
        Map<String, ExternalSourceResolution.ResolvedSource> byResource
    ) {
        DataSourceMetadata dataSources = DataSourceMetadata.get(projectMetadata);
        Map<ExternalSourceSpec, ExternalSourceResolution.ResolvedSource> resolved = new HashMap<>();
        Set<String> matched = new HashSet<>();
        for (Dataset dataset : DatasetMetadata.get(projectMetadata).datasets().values()) {
            ExternalSourceResolution.ResolvedSource source = byResource.get(dataset.resource());
            if (source == null) {
                continue;
            }
            DataSource parent = dataSources.get(dataset.dataSource().getName());
            if (parent == null) {
                throw new IllegalArgumentException(
                    "dataset [" + dataset.name() + "] references unknown data source [" + dataset.dataSource().getName() + "]"
                );
            }
            resolved.put(new ExternalSourceSpec(dataset.resource(), DatasetRewriter.datasetConfig(parent, dataset)), source);
            matched.add(dataset.resource());
        }
        if (matched.containsAll(byResource.keySet()) == false) {
            Set<String> unmatched = new HashSet<>(byResource.keySet());
            unmatched.removeAll(matched);
            throw new IllegalArgumentException("no dataset in the project declares resource(s) " + unmatched);
        }
        return new ExternalSourceResolution(resolved);
    }

    // TODO: make this even simpler, remove the enrichResolution for tests that do not require it (most tests)
    public static MutableAnalyzerContext testAnalyzerContext(
        Configuration configuration,
        EsqlFunctionRegistry functionRegistry,
        Map<IndexPattern, IndexResolution> indexResolutions,
        EnrichResolution enrichResolution,
        InferenceResolution inferenceResolution
    ) {
        return testAnalyzerContext(configuration, functionRegistry, indexResolutions, Map.of(), enrichResolution, inferenceResolution);
    }

    /**
     * Analyzer context for a random (but compatible) minimum transport version.
     */
    public static MutableAnalyzerContext testAnalyzerContext(
        Configuration configuration,
        EsqlFunctionRegistry functionRegistry,
        Map<IndexPattern, IndexResolution> indexResolutions,
        Map<String, IndexResolution> lookupResolution,
        EnrichResolution enrichResolution,
        InferenceResolution inferenceResolution
    ) {
        return testAnalyzerContext(
            configuration,
            functionRegistry,
            indexResolutions,
            lookupResolution,
            enrichResolution,
            inferenceResolution,
            UNMAPPED_FIELDS.defaultValue()
        );
    }

    public static MutableAnalyzerContext testAnalyzerContext(
        Configuration configuration,
        EsqlFunctionRegistry functionRegistry,
        Map<IndexPattern, IndexResolution> indexResolutions,
        Map<String, IndexResolution> lookupResolution,
        EnrichResolution enrichResolution,
        InferenceResolution inferenceResolution,
        UnmappedResolution unmappedResolution
    ) {
        return testAnalyzerContext(
            configuration,
            functionRegistry,
            indexResolutions,
            lookupResolution,
            enrichResolution,
            inferenceResolution,
            unmappedResolution,
            null
        );
    }

    /**
     * Build an analyzer.
     * @deprecated use {@link EsqlTestUtils#analyzer}.
     */
    @Deprecated
    public static MutableAnalyzerContext testAnalyzerContext(
        Configuration configuration,
        EsqlFunctionRegistry functionRegistry,
        Map<IndexPattern, IndexResolution> indexResolutions,
        Map<String, IndexResolution> lookupResolution,
        EnrichResolution enrichResolution,
        InferenceResolution inferenceResolution,
        UnmappedResolution unmappedResolution,
        @Nullable TimestampBounds timestampBounds
    ) {
        return new MutableAnalyzerContext(
            configuration,
            functionRegistry,
            PromqlFunctionRegistry.INSTANCE,
            indexResolutions,
            lookupResolution,
            enrichResolution,
            inferenceResolution,
            randomMinimumVersion(),
            unmappedResolution,
            timestampBounds
        );
    }

    /**
     * Constructor for tests.
     */
    public static LogicalOptimizerContext logicalOptimizerContext(
        Configuration configuration,
        FoldContext foldCtx,
        TransportVersion minimumVersion
    ) {
        return new LogicalOptimizerContext(configuration, foldCtx, minimumVersion, EsqlFlags.DEFAULTS);
    }

    public static LogicalOptimizerContext unboundLogicalOptimizerContext() {
        return logicalOptimizerContext(EsqlTestUtils.TEST_CFG, FoldContext.small(), randomMinimumVersion());
    }

    public static LogicalOptimizerContext unboundLogicalOptimizerContext(TransportVersion minimumVersion) {
        return logicalOptimizerContext(
            EsqlTestUtils.TEST_CFG,
            FoldContext.small(),
            TransportVersionUtils.randomVersionSupporting(minimumVersion)
        );
    }

    public static final EsqlFunctionRegistry TEST_FUNCTION_REGISTRY = new EsqlFunctionRegistry();

    /**
     * A lightweight {@link IpLocationService} for parse-time tests. Backed by a null-returning
     * {@link IpDatabaseProvider} so that {@code getIpDataLookupInfo} resolves database schemas
     * from filenames (via {@link IpLocationServiceAdapter}) without requiring actual database files.
     */
    public static final IpLocationService TEST_IP_LOCATION_SERVICE = IpLocationServiceAdapter.fromDatabaseProvider(
        new IpDatabaseProvider() {
            @Override
            public Boolean isValid(ProjectId projectId, String name) {
                return true;
            }

            @Override
            public IpDatabase getDatabase(ProjectId projectId, String name) {
                return null;
            }
        }
    );

    /**
     * Service-backed {@link IpLocationResolution} for analyzer tests. Production builds a prefetched, plan-derived resolution in
     * {@code EsqlSession}; the test analyzer context is built before the query plan is known, so it instead resolves database
     * metadata on demand against {@link #TEST_IP_LOCATION_SERVICE}.
     */
    public static final IpLocationResolution TEST_IP_LOCATION_RESOLUTION = new IpLocationResolution() {
        @Override
        public boolean serviceAvailable() {
            return true;
        }

        @Override
        public IpDataLookupInfo databaseInfo(String databaseFile) {
            return TEST_IP_LOCATION_SERVICE.getIpDataLookupInfo(databaseFile);
        }
    };

    public static final EsqlParser TEST_PARSER = new EsqlParser(new EsqlConfig(TEST_FUNCTION_REGISTRY));

    public static final Verifier TEST_VERIFIER = new Verifier(
        new Metrics(TEST_FUNCTION_REGISTRY, true, true),
        new XPackLicenseState(() -> 0L)
    );

    /**
     * Build an {@link AnalysisRegistry} for tests, loaded with the given {@link AnalysisPlugin plugins}.
     * Use this from a per-class {@code @BeforeClass} setter or as a {@code static final} field when a test
     * needs plugin-contributed analyzers (e.g. {@code english} from {@code CommonAnalysisPlugin}); otherwise
     * use {@link #TEST_ANALYSIS_REGISTRY}.
     * <p>
     * Pins {@code indices.analysis.hunspell.dictionary.lazy=true} so that {@code HunspellService} does not
     * scan {@code <PATH_HOME>/config/hunspell} at construction. Combined with PATH_HOME pointing at the system
     * temp dir, this guarantees zero file-system writes from the resulting {@link AnalysisModule} — even if a
     * stray {@code hunspell/} directory happens to exist under {@code java.io.tmpdir}.
     */
    public static AnalysisRegistry analysisRegistry(AnalysisPlugin... plugins) {
        try {
            return new AnalysisModule(
                TestEnvironment.newEnvironment(
                    Settings.builder()
                        .put(Environment.PATH_HOME_SETTING.getKey(), System.getProperty("java.io.tmpdir"))
                        .put("indices.analysis.hunspell.dictionary.lazy", true)
                        .build()
                ),
                List.of(plugins),
                new StablePluginsRegistry()
            ).getAnalysisRegistry();
        } catch (IOException e) {
            throw new UncheckedIOException("failed to build AnalysisRegistry", e);
        }
    }

    /**
     * Shared empty {@link AnalysisRegistry} for tests that build an {@link org.elasticsearch.xpack.esql.analysis.AnalyzerContext}.
     * Carries only the prebuilt analyzers (no plugin-contributed ones).
     */
    public static final AnalysisRegistry TEST_ANALYSIS_REGISTRY = analysisRegistry();

    private EsqlTestUtils() {}

    public static Configuration configuration(QueryPragmas pragmas, String query, EsqlStatement statement) {
        // No manual normalize here — TIME_ZONE.canonicalize(ZoneId::normalized) runs inside withOverride,
        // so this matches production exactly.
        ResolvedSettings resolved = ResolvedSettings.EMPTY.withOverride(QuerySettings.TIME_ZONE, statement.setting(QuerySettings.TIME_ZONE))
            .withOverride(
                QuerySettings.APPROXIMATION,
                new ApproximationSettings.Builder(false).merge(statement.setting(QuerySettings.APPROXIMATION)).build()
            );
        return new Configuration(
            Instant.now(),
            Locale.US,
            null,
            null,
            pragmas,
            AnalyzerSettings.QUERY_RESULT_TRUNCATION_MAX_SIZE.getDefault(Settings.EMPTY),
            AnalyzerSettings.QUERY_RESULT_TRUNCATION_DEFAULT_SIZE.getDefault(Settings.EMPTY),
            query,
            false,
            TABLES,
            System.nanoTime(),
            false,
            AnalyzerSettings.QUERY_TIMESERIES_RESULT_TRUNCATION_MAX_SIZE.getDefault(Settings.EMPTY),
            AnalyzerSettings.QUERY_TIMESERIES_RESULT_TRUNCATION_DEFAULT_SIZE.getDefault(Settings.EMPTY),
            resolved,
            Map.of()
        );
    }

    public static Configuration configuration(QueryPragmas pragmas, String query) {
        return configuration(pragmas, query, new EsqlStatement(null, List.of()));
    }

    public static Configuration configuration(QueryPragmas pragmas) {
        return configuration(pragmas, StringUtils.EMPTY);
    }

    public static Configuration configuration(String query) {
        return configuration(QueryPragmas.EMPTY, query);
    }

    public static AnalyzerSettings queryClusterSettings() {
        return new AnalyzerSettings(
            AnalyzerSettings.QUERY_RESULT_TRUNCATION_MAX_SIZE.getDefault(Settings.EMPTY),
            AnalyzerSettings.QUERY_RESULT_TRUNCATION_DEFAULT_SIZE.getDefault(Settings.EMPTY),
            AnalyzerSettings.QUERY_TIMESERIES_RESULT_TRUNCATION_MAX_SIZE.getDefault(Settings.EMPTY),
            AnalyzerSettings.QUERY_TIMESERIES_RESULT_TRUNCATION_DEFAULT_SIZE.getDefault(Settings.EMPTY)
        );
    }

    public static Literal L(Object value) {
        return of(value);
    }

    public static LogicalPlan emptySource() {
        return new LocalRelation(Source.EMPTY, emptyList(), EmptyLocalSupplier.EMPTY);
    }

    public static LogicalPlan localSource(BlockFactory blockFactory, List<Attribute> fields, List<Object> row) {
        return new LocalRelation(
            Source.EMPTY,
            fields,
            LocalSupplier.of(row.isEmpty() ? new Page(0) : new Page(BlockUtils.fromListRow(blockFactory, row)))
        );
    }

    public static <T> T as(Object node, Class<T> type) {
        Assert.assertThat(node, instanceOf(type));
        return type.cast(node);
    }

    public static Limit asLimit(Object node, Integer limitLiteral) {
        return asLimit(node, limitLiteral, null);
    }

    public static Limit asLimit(Object node, Integer limitLiteral, Boolean duplicated) {
        Limit limit = as(node, Limit.class);
        if (limitLiteral != null) {
            assertEquals(as(limit.limit(), Literal.class).value(), limitLiteral);
        }
        if (duplicated != null) {
            assertEquals(limit.duplicated(), duplicated);
        }
        return limit;
    }

    public static Limit asLimit(Object node, Integer limitLiteral, Boolean duplicated, Boolean local) {
        Limit limit = as(node, Limit.class);
        if (limitLiteral != null) {
            assertEquals(as(limit.limit(), Literal.class).value(), limitLiteral);
        }
        if (duplicated != null) {
            assertEquals(limit.duplicated(), duplicated);
        }
        if (local != null) {
            assertEquals(limit.local(), local);
        }
        return limit;
    }

    /**
     * Assert that an {@link Eval}'s fields are literal-valued aliases with the given names and values (in order).
     */
    public static Eval assertEvalFields(Eval eval, String[] names, Object[] values) {
        var fields = eval.fields();
        Assert.assertEquals(names.length, fields.size());
        Assert.assertEquals(names.length, values.length);
        for (int i = 0; i < names.length; i++) {
            assertThat(fields.get(i).name(), equalTo(names[i]));
            assertThat(as(fields.get(i).child(), Literal.class).value(), equalTo(values[i]));
        }
        return eval;
    }

    public static Map<String, EsField> loadMapping(String name) {
        return LoadMapping.loadMapping(name);
    }

    public static String loadUtf8TextFile(String name) {
        try (InputStream textStream = EsqlTestUtils.class.getResourceAsStream(name)) {
            return new String(textStream.readAllBytes(), StandardCharsets.UTF_8);
        } catch (IOException ex) {
            throw new RuntimeException(ex);
        }
    }

    public static EnrichResolution emptyPolicyResolution() {
        return new EnrichResolution();
    }

    public static InferenceResolution emptyInferenceResolution() {
        return InferenceResolution.EMPTY;
    }

    public static SearchStats statsForExistingField(String... names) {
        return fieldMatchingExistOrMissing(true, names);
    }

    public static SearchStats statsForMissingField(String... names) {
        return fieldMatchingExistOrMissing(false, names);
    }

    private static SearchStats fieldMatchingExistOrMissing(boolean exists, String... names) {
        return new TestSearchStats() {
            private final Set<String> fields = Set.of(names);

            @Override
            public boolean exists(FieldName field) {
                return fields.contains(field.string()) == exists;
            }
        };
    }

    public static List<List<Object>> getValuesList(EsqlQueryResponse results) {
        return getValuesList(results.values());
    }

    public static List<List<Object>> getValuesList(Iterator<Iterator<Object>> values) {
        return toList(Iterators.map(values, EsqlTestUtils::toList));
    }

    public static List<List<Object>> getValuesList(Iterable<Iterable<Object>> values) {
        return toList(Iterators.map(values.iterator(), row -> toList(row.iterator())));
    }

    private static <T> List<T> toList(Iterator<T> iterator) {
        var list = new ArrayList<T>();
        while (iterator.hasNext()) {
            list.add(iterator.next());
        }
        return list;
    }

    public static List<String> withDefaultLimitWarning(List<String> warnings) {
        List<String> result = warnings == null ? new ArrayList<>() : new ArrayList<>(warnings);
        result.add("No limit defined, adding default limit of [1000]");
        return result;
    }

    /**
     * Generates a random enrich command with or without explicit parameters
     */
    public static String randomEnrichCommand(String name, Enrich.Mode mode, String matchField, List<String> enrichFields) {
        String onField = " ";
        String withFields = " ";

        List<String> before = new ArrayList<>();
        List<String> after = new ArrayList<>();

        if (randomBoolean()) {
            // => RENAME new_match_field=match_field | ENRICH name ON new_match_field | RENAME new_match_field AS match_field
            String newMatchField = "my_" + matchField;
            before.add("RENAME " + matchField + " AS " + newMatchField);
            onField = " ON " + newMatchField;
            after.add("RENAME " + newMatchField + " AS " + matchField);
        } else if (randomBoolean()) {
            onField = " ON " + matchField;
        }
        if (randomBoolean()) {
            List<String> fields = new ArrayList<>();
            for (String f : enrichFields) {
                if (randomBoolean()) {
                    fields.add(f);
                } else {
                    // ENRICH name WITH new_a=a,b|new_c=c | RENAME new_a AS a | RENAME new_c AS c
                    fields.add("new_" + f + "=" + f);
                    after.add("RENAME new_" + f + " AS " + f);
                }
            }
            withFields = " WITH " + String.join(",", fields);
        }
        String enrich = "ENRICH ";
        if (mode != Enrich.Mode.ANY || randomBoolean()) {
            enrich += " _" + mode + ":";
        }
        enrich += name;
        enrich += onField;
        enrich += withFields;
        List<String> all = new ArrayList<>(before);
        all.add(enrich);
        all.addAll(after);
        return String.join(" | ", all);
    }

    /**
     * "tables" provided in the context for the LOOKUP command. If you
     * add to this, you must also add to {@code EsqlSpecTestCase#tables};
     */
    public static Map<String, Map<String, Column>> tables() {
        BlockFactory factory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(NoopCircuitBreaker.INSTANCE).build();
        Map<String, Map<String, Column>> tables = new TreeMap<>();
        try (
            IntBlock.Builder ints = factory.newIntBlockBuilder(10);
            LongBlock.Builder longs = factory.newLongBlockBuilder(10);
            BytesRefBlock.Builder names = factory.newBytesRefBlockBuilder(10);
        ) {
            for (int i = 0; i < 10; i++) {
                ints.appendInt(i);
                longs.appendLong(i);
                names.appendBytesRef(new BytesRef(numberName(i)));
            }

            IntBlock intsBlock = ints.build();
            LongBlock longsBlock = longs.build();
            BytesRefBlock namesBlock = names.build();
            tables.put(
                "int_number_names",
                table(
                    Map.entry("int", new Column(DataType.INTEGER, intsBlock)),
                    Map.entry("name", new Column(DataType.KEYWORD, namesBlock))
                )
            );
            tables.put(
                "long_number_names",
                table(Map.entry("long", new Column(DataType.LONG, longsBlock)), Map.entry("name", new Column(DataType.KEYWORD, namesBlock)))
            );
        }
        for (boolean hasNull : new boolean[] { true, false }) {
            try (
                DoubleBlock.Builder doubles = factory.newDoubleBlockBuilder(2);
                BytesRefBlock.Builder names = factory.newBytesRefBlockBuilder(2);
            ) {
                doubles.appendDouble(2.03);
                names.appendBytesRef(new BytesRef("two point zero three"));
                doubles.appendDouble(2.08);
                names.appendBytesRef(new BytesRef("two point zero eight"));
                if (hasNull) {
                    doubles.appendDouble(0.0);
                    names.appendNull();
                }
                tables.put(
                    "double_number_names" + (hasNull ? "_with_null" : ""),
                    table(
                        Map.entry("double", new Column(DataType.DOUBLE, doubles.build())),
                        Map.entry("name", new Column(DataType.KEYWORD, names.build()))
                    )
                );
            }
        }
        try (
            BytesRefBlock.Builder aa = factory.newBytesRefBlockBuilder(3);
            BytesRefBlock.Builder ab = factory.newBytesRefBlockBuilder(3);
            IntBlock.Builder na = factory.newIntBlockBuilder(3);
            IntBlock.Builder nb = factory.newIntBlockBuilder(3);
        ) {
            aa.appendBytesRef(new BytesRef("foo"));
            ab.appendBytesRef(new BytesRef("zoo"));
            na.appendInt(1);
            nb.appendInt(-1);

            aa.appendBytesRef(new BytesRef("bar"));
            ab.appendBytesRef(new BytesRef("zop"));
            na.appendInt(10);
            nb.appendInt(-10);

            aa.appendBytesRef(new BytesRef("baz"));
            ab.appendBytesRef(new BytesRef("zoi"));
            na.appendInt(100);
            nb.appendInt(-100);

            aa.appendBytesRef(new BytesRef("foo"));
            ab.appendBytesRef(new BytesRef("foo"));
            na.appendInt(2);
            nb.appendInt(-2);

            tables.put(
                "big",
                table(
                    Map.entry("aa", new Column(DataType.KEYWORD, aa.build())),
                    Map.entry("ab", new Column(DataType.KEYWORD, ab.build())),
                    Map.entry("na", new Column(DataType.INTEGER, na.build())),
                    Map.entry("nb", new Column(DataType.INTEGER, nb.build()))
                )
            );
        }

        return unmodifiableMap(tables);
    }

    /**
     * Builds a table from the provided parameters. This isn't just a call to
     * {@link Map#of} because we want to maintain sort order of the columns
     */
    @SafeVarargs
    public static <T> Map<String, T> table(Map.Entry<String, T>... kv) {
        Map<String, T> table = new LinkedHashMap<>();
        for (Map.Entry<String, T> stringTEntry : kv) {
            table.put(stringTEntry.getKey(), stringTEntry.getValue());
        }
        return table;
    }

    public static String numberName(int i) {
        return switch (i) {
            case 0 -> "zero";
            case 1 -> "one";
            case 2 -> "two";
            case 3 -> "three";
            case 4 -> "four";
            case 5 -> "five";
            case 6 -> "six";
            case 7 -> "seven";
            case 8 -> "eight";
            case 9 -> "nine";
            default -> throw new IllegalArgumentException();
        };
    }

    @SuppressForbidden(reason = "need to open stream")
    public static InputStream inputStream(URL resource) throws IOException {
        URLConnection con = resource.openConnection();
        // do not to cache files (to avoid keeping file handles around)
        con.setUseCaches(false);
        return con.getInputStream();
    }

    public static BufferedReader reader(URL resource) throws IOException {
        return reader(inputStream(resource));
    }

    public static BufferedReader reader(InputStream is) throws IOException {
        return new BufferedReader(new InputStreamReader(is, StandardCharsets.UTF_8));
    }

    /**
     * Resolves a single classpath resource by its exact name, stripping
     * any leading "/" (resource names looked up via the classloader must
     * not start with "/"). This is a fast alternative to
     * {@link #classpathResources(String...)} for callers who already know
     * the exact resource name and don't need pattern matching.
     */
    public static URL classpathResource(String name) {
        while (name.startsWith("/")) {
            name = name.substring(1);
        }
        return EsqlTestUtils.class.getClassLoader().getResource(name);
    }

    /**
     * Returns the classpath resources matching a simple pattern ("*.csv").
     * It supports folders separated by "/" (e.g. "/some/folder/*.txt").
     *
     * Currently able to resolve resources inside the classpath either from:
     * folders in the file-system (typically IDEs) or
     * inside jars (gradle).
     *
     * <p>Matches are sorted by logical classpath path. If two classpath entries
     * provide the same logical path, discovery fails and reports both origins: running the same
     * spec twice from two roots is never intended, and the usual cause is stale build output (an
     * IDE output directory alongside the Gradle one, or a resource directory shared by two source
     * sets) rather than a genuine duplicate.
     */
    @SuppressForbidden(reason = "classpath discovery")
    public static List<URL> classpathResources(String... patterns) throws IOException {
        assert patterns.length > 0 : "Must supply at least a single pattern";
        String[] classpathEntries = System.getProperty("java.class.path").split(Pattern.quote(System.getProperty("path.separator")));
        return classpathResources(List.of(patterns), Arrays.stream(classpathEntries).map(PathUtils::get).toList());
    }

    /**
     * Resolves {@code patterns} against explicit classpath roots.
     * Ensures resources are uniquely matched (not referenced by several patterns).
     * Kept package-private so tests can exercise exploded directories and JARs without mutating the JVM's real classpath.
     */
    @SuppressForbidden(reason = "classpath discovery")
    static List<URL> classpathResources(List<String> patterns, List<Path> classpathRoots) throws IOException {
        long start = System.nanoTime();
        final var preparedPatterns = (Collection<PathAndName>) patterns.stream()
            .map(EsqlTestUtils::normalizeResourcePath)
            .map(PathAndName::from)
            .toList();
        Map<String, URL> matches = new TreeMap<>();
        for (Path path : classpathRoots) {
            if (path.toString().endsWith(".jar")) {
                try (JarInputStream jar = jarInputStream(path.toUri().toURL())) {
                    ZipEntry entry;
                    while ((entry = jar.getNextEntry()) != null) {
                        if (entry.isDirectory() == false) {
                            String normalizedResourcePath = normalizeResourcePath(entry.getName());
                            var resource = PathAndName.from(normalizedResourcePath);
                            for (var preparedPattern : preparedPatterns) {
                                if (Objects.equals(preparedPattern.path(), resource.path())
                                    && Regex.simpleMatch(preparedPattern.name(), resource.name())) {
                                    var previous = matches.put(
                                        normalizedResourcePath,
                                        new URL("jar:" + path.toUri() + "!/" + normalizedResourcePath)
                                    );
                                    if (previous != null) {
                                        throw new IllegalStateException("Duplicate classpath resource [" + normalizedResourcePath + "]");
                                    }
                                }
                            }
                        }
                    }
                }
            } else if (Files.isDirectory(path)) {
                for (PathAndName preparedPattern : preparedPatterns) {
                    Path requestedDirectory = preparedPattern.path().isEmpty() ? path : path.resolve(preparedPattern.path());
                    if (Files.isDirectory(requestedDirectory)) {
                        try (DirectoryStream<Path> children = Files.newDirectoryStream(requestedDirectory)) {
                            for (Path child : children) {
                                if (Files.isRegularFile(child)) {
                                    String fileName = child.getFileName().toString();
                                    if (Regex.simpleMatch(preparedPattern.name(), fileName)) {
                                        String logicalPath = preparedPattern.path().isEmpty()
                                            ? fileName
                                            : preparedPattern.path() + "/" + fileName;
                                        var previous = matches.put(logicalPath, child.toUri().toURL());
                                        if (previous != null) {
                                            throw new IllegalStateException("Duplicate classpath resource [" + logicalPath + "]");
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
        long end = System.nanoTime();
        LOGGER.debug("Detected {} matching resources in {} ms", matches.size(), TimeUnit.SECONDS.toMillis(end - start));
        return List.copyOf(matches.values());
    }

    private static String normalizeResourcePath(String resourcePath) {
        while (resourcePath.startsWith("/")) {
            resourcePath = resourcePath.substring(1);
        }
        return resourcePath.replace('\\', '/');
    }

    @SuppressForbidden(reason = "need to open jar")
    public static JarInputStream jarInputStream(URL resource) throws IOException {
        return new JarInputStream(inputStream(resource));
    }

    public record PathAndName(String path, String name) {
        public static PathAndName from(String string) {
            String folder = StringUtils.EMPTY;
            String file = string;
            int lastIndexOf = string.lastIndexOf('/');
            if (lastIndexOf >= 0) {
                folder = string.substring(0, lastIndexOf);
                file = string.substring(lastIndexOf + 1);
            }
            return new PathAndName(folder, file);
        }
    }

    /**
     * Generate a literal with a random value of the appropriate type to fit into blocks of {@code e}.
     */
    public static Literal randomLiteral(DataType type) {
        return new Literal(EMPTY, randomLiteralValue(type), type);
    }

    /**
     * Generate a random value of the appropriate type to fit into blocks of {@code e}.
     */
    public static Object randomLiteralValue(DataType type) {
        return switch (type) {
            case BOOLEAN -> randomBoolean();
            case BYTE -> randomByte();
            case SHORT -> randomShort();
            case INTEGER, COUNTER_INTEGER -> randomInt();
            case LONG, COUNTER_LONG, UNSIGNED_LONG -> randomLong();
            case DATE_PERIOD -> Period.of(randomIntBetween(-1000, 1000), randomIntBetween(-13, 13), randomIntBetween(-32, 32));
            case DATETIME -> randomMillisUpToYear9999();
            case DATE_NANOS -> randomLongBetween(0, Long.MAX_VALUE);
            case DOUBLE, SCALED_FLOAT, COUNTER_DOUBLE -> randomDouble();
            case FLOAT -> randomFloat();
            case HALF_FLOAT -> HalfFloatPoint.sortableShortToHalfFloat(HalfFloatPoint.halfFloatToSortableShort(randomFloat()));
            case KEYWORD -> new BytesRef(randomAlphaOfLength(5));
            case IP -> new BytesRef(InetAddressPoint.encode(randomIp(randomBoolean())));
            case TIME_DURATION -> Duration.ofMillis(randomLongBetween(-604800000L, 604800000L)); // plus/minus 7 days
            case TEXT -> new BytesRef(randomAlphaOfLength(50));
            case VERSION -> randomVersion().toBytesRef();
            case GEO_POINT -> GEO.asWkb(GeometryTestUtils.randomPoint());
            case CARTESIAN_POINT -> CARTESIAN.asWkb(ShapeTestUtils.randomPoint());
            case GEO_SHAPE -> GEO.asWkb(GeometryTestUtils.randomGeometry(randomBoolean()));
            case CARTESIAN_SHAPE -> CARTESIAN.asWkb(ShapeTestUtils.randomGeometry(randomBoolean()));
            case GEOHASH -> StGeohash.unboundedGrid.calculateGridId(
                GeometryTestUtils.randomPoint(),
                randomIntBetween(1, Geohash.PRECISION)
            );
            case GEOTILE -> StGeotile.unboundedGrid.calculateGridId(
                GeometryTestUtils.randomPoint(),
                randomIntBetween(0, GeoTileUtils.MAX_ZOOM)
            );
            case GEOHEX -> StGeohex.unboundedGrid.calculateGridId(GeometryTestUtils.randomPoint(), randomIntBetween(0, H3.MAX_H3_RES));
            case AGGREGATE_METRIC_DOUBLE -> new AggregateMetricDoubleBlockBuilder.AggregateMetricDoubleLiteral(
                randomDouble(),
                randomDouble(),
                randomDouble(),
                randomInt()
            );
            case DATE_RANGE -> {
                var from = randomMillisUpToYear9999();
                var to = randomLongBetween(from + 1, MAX_MILLIS_BEFORE_9999);
                yield new LongRangeBlockBuilder.LongRange(from, to);
            }
            case DOUBLE_RANGE -> {
                double first = randomDouble();
                double second;
                do {
                    second = randomDouble();
                } while (first == second);
                yield new DoubleRangeBlockBuilder.DoubleRange(Math.min(first, second), Math.max(first, second));
            }
            case NULL -> null;
            case SOURCE -> {
                try {
                    yield BytesReference.bytes(
                        JsonXContent.contentBuilder().startObject().field(randomAlphaOfLength(3), randomAlphaOfLength(10)).endObject()
                    ).toBytesRef();
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            }
            case FLATTENED -> FlattenedCases.RANDOM.get();
            case TSID_DATA_TYPE -> randomTsId().toBytesRef();
            case TIME_SERIES_METADATA_DATA_TYPE -> {
                try {
                    yield BytesReference.bytes(
                        JsonXContent.contentBuilder().startObject().field(randomAlphaOfLength(3), randomUnicodeOfLength(10)).endObject()
                    ).toBytesRef();
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            }
            case HISTOGRAM -> randomHistogram();
            case DENSE_VECTOR -> Arrays.asList(randomArray(10, 10, i -> new Float[10], ESTestCase::randomFloat));
            case EXPONENTIAL_HISTOGRAM -> EsqlTestUtils.randomExponentialHistogram();
            case UNSUPPORTED, OBJECT, PARTIAL_AGG, DOC_DATA_TYPE, NESTED -> throw new IllegalArgumentException(
                "can't make random values for [" + type.typeName() + "]"
            );
            case TDIGEST -> EsqlTestUtils.randomTDigest();
        };
    }

    public static ExponentialHistogram randomExponentialHistogram() {
        return randomExponentialHistogram(false);
    }

    /**
     * @param zeroThresholdIsZero when {@code true}, always use 0.0 as the zero threshold (avoids floating point inaccuracies when
     *                            computing percentiles from histograms with non-zero thresholds)
     */
    public static ExponentialHistogram randomExponentialHistogram(boolean zeroThresholdIsZero) {
        // TODO(b/133393): allow (index,scale) based zero thresholds as soon as we support them in the block
        // ideally Replace this with the shared random generation in ExponentialHistogramTestUtils
        int numBuckets = randomIntBetween(4, 300);
        boolean hasNegativeValues = randomBoolean();
        boolean hasPositiveValues = randomBoolean();
        boolean hasZeroValues = randomBoolean();
        double[] rawValues = IntStream.concat(
            IntStream.concat(
                hasNegativeValues ? IntStream.range(0, randomIntBetween(1, 1000)).map(i1 -> -1) : IntStream.empty(),
                hasPositiveValues ? IntStream.range(0, randomIntBetween(1, 1000)).map(i1 -> 1) : IntStream.empty()
            ),
            hasZeroValues ? IntStream.range(0, randomIntBetween(1, 100)).map(i1 -> 0) : IntStream.empty()
        ).mapToDouble(sign -> sign * (Math.pow(1_000_000, randomDouble()))).toArray();

        ReleasableExponentialHistogram histo = ExponentialHistogram.create(
            numBuckets,
            ExponentialHistogramCircuitBreaker.noop(),
            rawValues
        );
        // Setup a proper zeroThreshold based on a random chance
        if (zeroThresholdIsZero == false && histo.zeroBucket().count() > 0 && randomBoolean()) {
            double smallestNonZeroValue = DoubleStream.of(rawValues).map(Math::abs).filter(val -> val != 0).min().orElse(0.0);
            double zeroThreshold = smallestNonZeroValue * randomDouble();
            try (ReleasableExponentialHistogram releaseAfterCopy = histo) {
                ZeroBucket zeroBucket = ZeroBucket.create(zeroThreshold, histo.zeroBucket().count());
                ExponentialHistogramBuilder builder = ExponentialHistogram.builder(histo, ExponentialHistogramCircuitBreaker.noop())
                    .zeroBucket(zeroBucket);
                histo = builder.build();
            }
        }
        // Make the result histogram writeable to allow usage in Literals for testing
        return new WriteableExponentialHistogram(histo);
    }

    public static TDigestHolder randomTDigest() {
        // TODO: This is mostly copied from TDigestFieldMapperTests and BlockTestUtils; refactor it.
        int size = between(1, 100);
        // Note - we use TDigestState to build an actual t-digest for realistic values here
        TDigestState digest = TDigestState.createWithoutCircuitBreaking(100);
        for (int i = 0; i < size; i++) {
            double sample = randomGaussianDouble();
            int count = randomIntBetween(1, Integer.MAX_VALUE);
            digest.add(sample, count);
        }
        List<Double> centroids = new ArrayList<>();
        List<Long> counts = new ArrayList<>();
        double sum = 0.0;
        long valueCount = 0L;
        for (Centroid c : digest.centroids()) {
            centroids.add(c.mean());
            counts.add(c.count());
            sum += c.mean() * c.count();
            valueCount += c.count();
        }
        double min = digest.getMin();
        double max = digest.getMax();

        TDigestHolder returnValue = new TDigestHolder();
        returnValue.reset(EncodedTDigest.encodeCentroids(centroids, counts), min, max, sum, valueCount);
        return returnValue;
    }

    public static BytesRef randomHistogram() {
        List<Double> values = ESTestCase.randomList(randomIntBetween(0, 1000), ESTestCase::randomDouble);
        values.sort(Double::compareTo);
        // Bound the individual counts so that their total can never overflow a long: the total value count is tracked as a long
        // throughout (T-Digest size, exponential histogram value count), and values which are very close together are merged into
        // a single bucket when converting to an exponential histogram, which sums their counts.
        long maxCount = Long.MAX_VALUE / Math.max(1, values.size());
        // Note - we need the three parameter version of random list here to ensure it's always the same length as values
        List<Long> counts = ESTestCase.randomList(values.size(), values.size(), () -> ESTestCase.randomLongBetween(1, maxCount));
        BytesStreamOutput streamOutput = new BytesStreamOutput();
        try {
            for (int i = 0; i < values.size(); i++) {
                long count = counts.get(i);
                // Presuming I didn't mess up the data generation, we should never generate a zero here, so no need to account for it.
                assert count > 0;
                streamOutput.writeVLong(count);
                streamOutput.writeLong(Double.doubleToRawLongBits(values.get(i)));
            }
            BytesRef docValue = streamOutput.bytes().toBytesRef();
            return docValue;
        } catch (IOException e) {
            // This is a test util, so we're just going to fail the test here
            fail(e);
        }
        throw new IllegalArgumentException("Unreachable");
    }

    static Version randomVersion() {
        // TODO degenerate versions and stuff
        return switch (between(0, 2)) {
            case 0 -> new Version(Integer.toString(between(0, 100)));
            case 1 -> new Version(between(0, 100) + "." + between(0, 100));
            case 2 -> new Version(between(0, 100) + "." + between(0, 100) + "." + between(0, 100));
            default -> throw new IllegalArgumentException();
        };
    }

    static BytesReference randomTsId() {
        RoutingPathFields routingPathFields = new RoutingPathFields(null);

        int numDimensions = randomIntBetween(1, 4);
        for (int i = 0; i < numDimensions; i++) {
            String fieldName = "dim" + i;
            if (randomBoolean()) {
                routingPathFields.addString(fieldName, randomAlphaOfLength(randomIntBetween(3, 10)));
            } else {
                routingPathFields.addLong(fieldName, randomLongBetween(1, 1000));
            }
        }

        return routingPathFields.buildHash();
    }

    // lifted from org.elasticsearch.http.HttpClientStatsTrackerTests
    public static String randomizeCase(String s) {
        final char[] chars = s.toCharArray();
        for (int i = 0; i < chars.length; i++) {
            chars[i] = randomizeCase(chars[i]);
        }
        return new String(chars);
    }

    private static char randomizeCase(char c) {
        return switch (between(1, 3)) {
            case 1 -> Character.toUpperCase(c);
            case 2 -> Character.toLowerCase(c);
            default -> c;
        };
    }

    public static WildcardLike wildcardLike(Expression left, String exp) {
        return new WildcardLike(EMPTY, left, new WildcardPattern(exp), false);
    }

    public static RLike rlike(Expression left, String exp) {
        return new RLike(EMPTY, left, new RLikePattern(exp));
    }

    /**
     * Build {@link QueryParams} out of an array. Use these
     */
    public static QueryParams toQueryParams(Object... params) {
        List<QueryParam> parameters = new ArrayList<>();
        for (Object param : params) {
            switch (param) {
                case null -> parameters.add(paramAsConstant(null, null));
                case String s -> parameters.add(paramAsConstant(null, s));
                case Number number -> parameters.add(paramAsConstant(null, number));
                default -> throw new IllegalArgumentException("Don't support params of type " + param.getClass());
            }
        }
        return new QueryParams(parameters);
    }

    public static QueryParams paramsAsConstant(String key, Object value) {
        return new QueryParams(List.of(paramAsConstant(key, value)));
    }

    public static QueryParams paramsAsConstant(Map<String, Object> params) {
        return new QueryParams(params.entrySet().stream().map(e -> paramAsConstant(e.getKey(), e.getValue())).toList());
    }

    public static QueryParam paramAsConstant(String name, Object value) {
        return new QueryParam(name, value, DataType.fromJava(value), VALUE);
    }

    /**
     * The warning the parser emits when a query names a new column {@code name} with a leading {@code _}, at the given
     * one-based line and column.
     */
    public static String reservedColumnNameWarning(int line, int column, String name) {
        return LoggerMessageFormat.format(null, ExpressionBuilder.RESERVED_COLUMN_NAME_WARNING, line, column, name);
    }

    public static QueryParam paramAsIdentifier(String name, Object value) {
        return new QueryParam(name, value, NULL, IDENTIFIER);
    }

    public static QueryParam paramAsPattern(String name, Object value) {
        return new QueryParam(name, value, NULL, PATTERN);
    }

    /**
     * Asserts that:
     * 1. Cancellation exceptions are ignored when more relevant exceptions exist.
     * 2. Transport exceptions are unwrapped, and the actual causes are reported to users.
     */
    public static void assertEsqlFailure(Exception e) {
        assertNotNull(e);
        var cancellationFailure = ExceptionsHelper.unwrapCausesAndSuppressed(e, t -> t instanceof TaskCancelledException).orElse(null);
        assertNull("cancellation exceptions must be ignored", cancellationFailure);
        ExceptionsHelper.unwrapCausesAndSuppressed(e, t -> t instanceof RemoteTransportException)
            .ifPresent(transportFailure -> assertNull("remote transport exception must be unwrapped", transportFailure.getCause()));
    }

    public static <T> T singleValue(Collection<T> collection) {
        return singleValue("", collection);
    }

    public static <T> T singleValue(String reason, Collection<T> collection) {
        assertThat(reason, collection, hasSize(1));
        return collection.iterator().next();
    }

    public static Attribute getAttributeByName(Collection<Attribute> attributes, String name) {
        return attributes.stream().filter(attr -> attr.name().equals(name)).findAny().orElse(null);
    }

    public static Map<String, Object> jsonEntityToMap(HttpEntity entity) throws IOException {
        return entityToMap(entity, XContentType.JSON);
    }

    public static Map<String, Object> entityToMap(HttpEntity entity, XContentType expectedContentType) throws IOException {
        try (InputStream content = entity.getContent()) {
            XContentType xContentType = XContentType.fromMediaType(entity.getContentType().getValue());
            assertEquals(expectedContentType, xContentType);
            return XContentHelper.convertToMap(xContentType.xContent(), content, true /* ordered */);
        }
    }

    /**
     * Errors from remotes are wrapped in RemoteException while the ones from the local cluster
     * aren't. This utility method is useful for unwrapping in such cases.
     * @param e Exception to unwrap.
     * @return Cause of RemoteException, else the error itself.
     */
    public static Exception unwrapIfWrappedInRemoteException(Exception e) {
        if (e instanceof RemoteException rce) {
            return (Exception) rce.getCause();
        } else {
            return e;
        }
    }

    public static void assertEqualsIgnoringIds(Object expected, Object actual) {
        assertEqualsIgnoringIds("", expected, actual);
    }

    public static void assertEqualsIgnoringIds(String reason, Object expected, Object actual) {
        assertThat(reason, actual, equalToIgnoringIds(expected));
    }

    /**
     * Returns a matcher that matches if the examined object is logically equal to the specified
     * operand, ignoring the {@link NameId}s of any {@link NamedExpression}s (e.g. {@link Alias} and {@link Attribute}).
     */
    public static <T> org.hamcrest.Matcher<T> equalToIgnoringIds(T operand) {
        return new IsEqualIgnoringIds<T>(operand);
    }

    @SafeVarargs
    public static <T> org.hamcrest.Matcher<java.lang.Iterable<? extends T>> containsIgnoringIds(T... items) {
        List<Matcher<? super T>> matchers = new ArrayList<>();
        for (T item : items) {
            matchers.add(equalToIgnoringIds(item));
        }

        return new IsIterableContainingInOrder<>(matchers);
    }

    @SafeVarargs
    public static <T> org.hamcrest.Matcher<java.lang.Iterable<? extends T>> containsInAnyOrderIgnoringIds(T... items) {
        List<Matcher<? super T>> matchers = new ArrayList<>();
        for (T item : items) {
            matchers.add(equalToIgnoringIds(item));
        }

        return new IsIterableContainingInAnyOrder<>(matchers);
    }

    private static class IsEqualIgnoringIds<T> extends IsEqual<T> {
        @SuppressWarnings("unchecked")
        IsEqualIgnoringIds(T operand) {
            super((T) ignoreIds(operand));
        }

        @Override
        public boolean matches(Object actualValue) {
            return super.matches(ignoreIds(actualValue));
        }
    }

    public static Object ignoreIds(Object node) {
        return switch (node) {
            case Expression expression -> ignoreIdsInExpression(expression);
            case LogicalPlan plan -> ignoreIdsInLogicalPlan(plan);
            case PhysicalPlan pplan -> ignoreIdsInPhysicalPlan(pplan);
            case List<?> list -> list.stream().map(EsqlTestUtils::ignoreIds).toList();
            case null, default -> node;
        };
    }

    private static final NameId DUMMY_ID = new NameId();

    private static Expression ignoreIdsInExpression(Expression expression) {
        return expression.transformDown(
            NamedExpression.class,
            ne -> ne instanceof Alias alias ? alias.withId(DUMMY_ID) : ne instanceof Attribute attr ? attr.withId(DUMMY_ID) : ne
        );
    }

    private static LogicalPlan ignoreIdsInLogicalPlan(LogicalPlan plan) {
        if (plan instanceof Explain explain) {
            return new Explain(explain.source(), ignoreIdsInLogicalPlan(explain.query()));
        }

        return plan.transformExpressionsDown(
            NamedExpression.class,
            ne -> ne instanceof Alias alias ? alias.withId(DUMMY_ID) : ne instanceof Attribute attr ? attr.withId(DUMMY_ID) : ne
        );
    }

    private static PhysicalPlan ignoreIdsInPhysicalPlan(PhysicalPlan plan) {
        PhysicalPlan ignoredInPhysicalNodes = plan.transformExpressionsDown(
            NamedExpression.class,
            ne -> ne instanceof Alias alias ? alias.withId(DUMMY_ID) : ne instanceof Attribute attr ? attr.withId(DUMMY_ID) : ne
        );
        return ignoredInPhysicalNodes.transformDown(FragmentExec.class, fragmentExec -> {
            LogicalPlan fragment = fragmentExec.fragment();
            LogicalPlan ignoredInFragment = ignoreIdsInLogicalPlan(fragment);
            return fragmentExec.withFragment(ignoredInFragment);
        });
    }

    private static final Pattern SET_SPLIT_PATTERN = Pattern.compile("^(\\s*SET\\b[^;]+;)+\\s*\\b", Pattern.CASE_INSENSITIVE);

    /**
     * The first command of the query, with the {@code SET} statements before it, and without its subqueries.
     */
    private static String firstCommandWithSetStatements(String query) {
        return query.split("\\|")[0].split(",\\s+\\(")[0].trim();
    }

    /**
     * The length of the {@code SET} statements at the start of {@code first}, or 0 if there are none.
     */
    private static int setStatementsLength(String first) {
        var setMatcher = SET_SPLIT_PATTERN.matcher(first);
        return setMatcher.find() ? setMatcher.end() : 0;
    }

    /**
     * The source command ({@code FROM}, {@code TS} or {@code PROMQL}) the query starts with, after its {@code SET} statements
     * and without its subqueries, or {@code null} if the query starts with another command. For an {@code EQL} source command
     * it is the rest of the query, after the {@code SET} statements.
     */
    public static String sourceCommand(String query) {
        if (startsWithEql(query)) {
            // The EQL query string can contain pipes and commas, so the EQL command is the rest of the query.
            return query.substring(setStatementsLength(query));
        }
        String first = firstCommandWithSetStatements(query);
        String afterSetStatements = first.substring(setStatementsLength(first));
        String command = afterSetStatements.trim().split("\\s+", 2)[0].trim();
        assert command.equalsIgnoreCase("set") == false : "didn't correctly extract the SET statement from the query";
        return SourceCommand.isSourceCommand(command) ? afterSetStatements : null;
    }

    /**
     * Checks if a query contains any of the specified indices in its source command.
     * This is useful for determining if a query uses indices that are loaded into both clusters
     * (like enrich source indices or lookup indices), which may require special handling.
     *
     * @param query The ESQL query to check
     * @param indicesToCheck Set of index names to check for (case-insensitive)
     * @return true if the query contains any of the specified indices, false otherwise
     */
    public static boolean queryContainsIndices(String query, Set<String> indicesToCheck) {
        String sourceCommand = sourceCommand(query);
        // Split "FROM a, b, c" into "FROM" and "a, b, c"
        if (sourceCommand != null && sourceCommand.trim().split("\\s+", 2).length > 1) {
            IndexPattern indexPattern = sourceIndexPattern(sourceCommand);
            if (indexPattern == null) {
                return false;
            }
            String[] indices = indexPattern.indexPattern().split(",");
            for (String index : indices) {
                String indexName = index.trim().toLowerCase(Locale.ROOT);
                if (indicesToCheck.contains(indexName)) {
                    return true;
                }
            }
        }
        return false;
    }

    private static boolean startsWithEql(String query) {
        return startsWithCommandKeyword(query.substring(setStatementsLength(query)), EQL_COMMAND_PATTERN);
    }

    private static IndexPattern sourceIndexPattern(String sourceCommand) {
        LogicalPlan plan = TEST_PARSER.parseQuery(sourceCommand);
        if (startsWithCommandKeyword(sourceCommand, EQL_COMMAND_PATTERN)) {
            List<UnresolvedEqlRelation> relations = plan.collect(UnresolvedEqlRelation.class);
            return relations.isEmpty() ? null : relations.getFirst().indexPattern();
        }
        List<UnresolvedRelation> relations = plan.collect(UnresolvedRelation.class);
        return relations.isEmpty() ? null : relations.getFirst().indexPattern();
    }

    public static String addRemoteIndices(String query, Set<String> lookupIndices, boolean onlyRemotes) {
        String first = startsWithEql(query) ? query : firstCommandWithSetStatements(query);
        // Split "SET a=b; FROM x" into "SET a=b; " and "FROM x"
        String setStatements = first.substring(0, setStatementsLength(first));
        String afterSetStatements = sourceCommand(query);
        if (afterSetStatements != null) {
            // Split "FROM a, b, c" into "FROM" and "a, b, c"
            String[] commandParts = afterSetStatements.trim().split("\\s+", 2);
            String command = commandParts[0].trim();
            String commandArgs = commandParts[1].trim();
            IndexPattern indexPattern = sourceIndexPattern(afterSetStatements);
            if (indexPattern == null) {
                return query;
            }
            String[] indices = indexPattern.indexPattern().split(",");
            // This method may be called multiple times on the same testcase when using @Repeat
            boolean alreadyConverted = Arrays.stream(indices).anyMatch(i -> i.trim().startsWith("*:"));
            if (alreadyConverted == false) {
                if (queryContainsIndices(query, lookupIndices)) {
                    // If the query contains lookup indices, use only remotes to avoid duplication
                    onlyRemotes = true;
                }
                int i = 0;
                for (String index : indices) {
                    i = commandArgs.indexOf(index, i);
                    String newIndex = unquoteAndRequoteAsRemote(index.trim(), onlyRemotes);
                    if (i >= 0) {
                        commandArgs = commandArgs.substring(0, i) + newIndex + commandArgs.substring(i + index.length());
                    } else if (command.equalsIgnoreCase("PROMQL")) {
                        // PROMQL queries may not list indices explicitly, relying on the default value
                        newIndex = "index=" + newIndex + " ";
                        commandArgs = newIndex + commandArgs;
                    } else {
                        throw new IllegalStateException("Could not find index [" + index + "] in command arguments [" + commandArgs + "]");
                    }
                    i += newIndex.length();
                }
                String newFirstCommand = command + " " + commandArgs;
                String finalQuery = (setStatements + newFirstCommand.trim() + query.substring(first.length()));
                assert query.split("\n").length == finalQuery.split("\n").length
                    : "the final query should have the same lines for warnings to work";
                return finalQuery;
            }
        }
        return query;
    }

    /**
     * Since partial quoting is prohibited, we need to take the index name, unquote it,
     * convert it to a remote index, and then requote it. For example, "employees" is unquoted,
     * turned into the remote index *:employees, and then requoted to get "*:employees".
     * @param index Name of the index.
     * @param asRemoteIndexOnly If the return needs to be in the form of "*:idx,idx" or "*:idx".
     * @return A remote index pattern that's requoted.
     */
    private static String unquoteAndRequoteAsRemote(String index, boolean asRemoteIndexOnly) {
        index = index.trim();

        int numOfQuotes = 0;
        for (; numOfQuotes < index.length(); numOfQuotes++) {
            if (index.charAt(numOfQuotes) != '"') {
                break;
            }
        }

        String unquoted = unquote(index, numOfQuotes);
        if (asRemoteIndexOnly) {
            return quote("*:" + unquoted, numOfQuotes);
        } else {
            return quote("*:" + unquoted + "," + unquoted, numOfQuotes);
        }
    }

    /**
     * Strips any surrounding quotes and lower-cases a single index token so it can be compared against the set of
     * {@link #convertSubqueryToRemoteIndices(String, Set) both-cluster} index names. Only exact single-index names are matched;
     * wildcard/multi-index patterns fall through to the default {@code *:index,index} rewrite.
     */
    private static String unquoteIndexName(String index) {
        index = index.trim();
        int numOfQuotes = 0;
        for (; numOfQuotes < index.length(); numOfQuotes++) {
            if (index.charAt(numOfQuotes) != '"') {
                break;
            }
        }
        return unquote(index, numOfQuotes).trim().toLowerCase(Locale.ROOT);
    }

    private static String quote(String index, int numOfQuotes) {
        return "\"".repeat(numOfQuotes) + index + "\"".repeat(numOfQuotes);
    }

    private static String unquote(String index, int numOfQuotes) {
        return index.substring(numOfQuotes, index.length() - numOfQuotes);
    }

    /**
     * Convert index patterns and subqueries in FROM and WHERE IN subqueries to use remote
     * indices for a given test case.
     *
     * <p>Note: like {@link #splitIgnoringParentheses}, this method is not string-literal-aware.
     * A literal {@code (}, {@code )}, or {@code |} inside a quoted string would be miscounted.
     * The csv-spec test corpus contains no such literals in subquery tests, so this matches
     * existing behaviour.
     */
    public static String convertSubqueryToRemoteIndices(String testQuery) {
        return convertSubqueryToRemoteIndices(testQuery, Set.of());
    }

    /**
     * Convert index patterns and subqueries in FROM and WHERE IN subqueries to use remote indices for a given test case.
     *
     * @param bothClusterIndices index names (lower-cased) that are ingested into <em>both</em> the local and the remote cluster — namely
     *                          enrich source indices and lookup indices. These are rewritten to the remote-only pattern {@code *:index}
     *                          instead of {@code *:index,index}: since the same rows exist on both clusters, the {@code *:index,index}
     *                          union would match them twice and double-count. Regular indices live on a single cluster,
     *                          so {@code *:index,index} matches them exactly once and is used for everything not in this set. This mirrors
     *                          the handling in {@link #addRemoteIndices} for the top-level (non-subquery) FROM command.
     *
     * <p>Note: like {@link #splitIgnoringParentheses}, this method is not string-literal-aware. A literal {@code (}, {@code )}, or
     * {@code |} inside a quoted string would be miscounted. The csv-spec test corpus contains no such literals in subquery tests, so this
     * matches existing behavior.
     */
    public static String convertSubqueryToRemoteIndices(String testQuery, Set<String> bothClusterIndices) {
        // Strip leading SET clauses (they set configuration, not index names, and pass through unchanged).
        // After stripping, check whether the remainder starts with LET.
        List<String> parts = splitIgnoringParentheses(testQuery, ";");
        int firstNonSet = 0;
        while (firstNonSet < parts.size() && startsWithCommandKeyword(parts.get(firstNonSet).strip(), SET_COMMAND_PATTERN)) {
            firstNonSet++;
        }
        if (firstNonSet == 0) {
            // No leading SET clauses — fast path (original behaviour).
            if (startsWithCommandKeyword(testQuery.strip(), LET_COMMAND_PATTERN)) {
                return convertLetQueryToRemoteIndices(testQuery, bothClusterIndices);
            }
            return convertSubqueryToRemoteIndices(testQuery, bothClusterIndices, Set.of());
        }
        // Reconstruct: SET clauses pass through unchanged; remainder is dispatched normally.
        String setPrefix = String.join(";\n", parts.subList(0, firstNonSet)) + ";\n";
        String remainder = String.join(";", parts.subList(firstNonSet, parts.size())).strip();
        if (startsWithCommandKeyword(remainder, LET_COMMAND_PATTERN)) {
            return setPrefix + convertLetQueryToRemoteIndices(remainder, bothClusterIndices);
        }
        return setPrefix + convertSubqueryToRemoteIndices(remainder, bothClusterIndices, Set.of());
    }

    /**
     * Rewrites index names inside a LET-prefix query for cross-cluster testing.
     * Real index names in LET subquery bodies are converted to remote patterns ({@code *:index,index}).
     * LET subquery names used as FROM sources in subsequent named subqueries or the main query are left unchanged.
     * Each {@code LET name = (subquery);} statement declares exactly one named subquery.
     */
    private static String convertLetQueryToRemoteIndices(String testQuery, Set<String> bothClusterIndices) {
        // Split at the top-level ';' to separate the LET statements from the main query.
        List<String> parts = splitIgnoringParentheses(testQuery, ";");
        int letCount = 0;
        while (letCount < parts.size() && startsWithCommandKeyword(parts.get(letCount).strip(), LET_COMMAND_PATTERN)) {
            letCount++;
        }
        String mainQuery = String.join(";", parts.subList(letCount, parts.size())).strip();

        // First pass: collect all subquery names so we can skip rewriting them as remote indices.
        Set<String> letBindingNames = new HashSet<>();
        List<String[]> parsedBindings = new ArrayList<>();
        for (String letStatement : parts.subList(0, letCount)) {
            // Strip the "LET" keyword; what remains is "name = (body)".
            String binding = letStatement.strip().substring(3).strip();
            int eqIdx = binding.indexOf('=');
            String name = binding.substring(0, eqIdx).strip();
            letBindingNames.add(name);
            parsedBindings.add(new String[] { name, binding.substring(eqIdx + 1).strip() });
        }

        // Second pass: rewrite each subquery body, leaving LET subquery name references unchanged.
        StringBuilder result = new StringBuilder();
        for (String[] parsedBinding : parsedBindings) {
            String bodyWithParens = parsedBinding[1];
            String innerBody = bodyWithParens.startsWith("(") && bodyWithParens.endsWith(")")
                ? bodyWithParens.substring(1, bodyWithParens.length() - 1)
                : bodyWithParens;
            String rewrittenBody = convertSubqueryToRemoteIndices(innerBody, bothClusterIndices, letBindingNames);
            result.append("LET ").append(parsedBinding[0]).append(" = (").append(rewrittenBody).append(");\n");
        }

        // Rewrite the main query, treating LET subquery names as non-indices.
        if (mainQuery.isEmpty() == false) {
            result.append(convertSubqueryToRemoteIndices(mainQuery, bothClusterIndices, letBindingNames));
        }
        return result.toString();
    }

    private static String convertSubqueryToRemoteIndices(String testQuery, Set<String> bothClusterIndices, Set<String> letBindingNames) {
        String query = testQuery;
        // find the main source command, ignoring pipes inside subqueries
        List<String> mainFromCommandAndTheRest = splitIgnoringParentheses(query, "|");
        String mainFrom = mainFromCommandAndTheRest.get(0).strip();
        // Strip any leading SET statements (e.g. "SET unmapped_fields=\"nullify\";") so that the
        // source command (FROM/TS) is correctly detected. The original SET prefix is re-prepended
        // to the rewritten source command to preserve the original query semantics.
        var setMatcher = SET_SPLIT_PATTERN.matcher(mainFrom);
        String setStatements = "";
        if (setMatcher.find()) {
            setStatements = mainFrom.substring(0, setMatcher.end());
            mainFrom = mainFrom.substring(setMatcher.end()).strip();
        }
        // Detect whether the outer source command is FROM or TS so that we preserve the
        // command keyword when rebuilding. TS cannot host nested subqueries, but it may
        // appear as the body of a subquery passed recursively to this method.
        String sourceCommand = startsWithCommandKeyword(mainFrom, FROM_COMMAND_PATTERN) ? "FROM"
            : startsWithCommandKeyword(mainFrom, TS_COMMAND_PATTERN) ? "TS"
            : "FROM";
        // check for metadata in the main from command, and re-append after we rewrite the sources
        List<String> mainFromCommandWithMetadata = splitIgnoringParentheses(mainFrom, "metadata");
        mainFrom = mainFromCommandWithMetadata.get(0).strip();
        // if there is metadata, we need to add it back later
        String metadata = mainFromCommandWithMetadata.size() > 1 ? " metadata " + mainFromCommandWithMetadata.get(1) : "";
        // Subqueries whose outer command is ROW (rather than FROM) still contain commas as part of ROW
        // syntax — those must never be interpreted as UNION-of-sources branches nor rewritten into a FROM.
        // Example: ROW emp_no = 99999, languages = 99
        // The ROW source itself has no index to rewrite, but pipe segments that follow (e.g. WHERE IN)
        // may contain FROM subqueries that do need rewriting.
        if (startsWithCommandKeyword(mainFrom, ROW_COMMAND_PATTERN)) {
            for (int i = 1; i < mainFromCommandAndTheRest.size(); i++) {
                mainFromCommandAndTheRest.set(
                    i,
                    rewriteSubqueriesInExpression(mainFromCommandAndTheRest.get(i), bothClusterIndices, letBindingNames)
                );
            }
            return String.join(" | ", mainFromCommandAndTheRest);
        }
        // the main from command could be a comma separated list of index patterns, and subqueries
        List<String> indexPatternsAndSubqueries = splitIgnoringParentheses(mainFrom, ",");
        // Idempotency guard: if any plain (non-subquery) source already has been rewritten to a
        // remote index pattern, skip conversion. This protects against double-rewriting when
        // the same testcase instance is reused across @Repeat iterations.
        boolean alreadyConverted = indexPatternsAndSubqueries.stream().anyMatch(s -> isSubquery(s) == false && s.contains("*:"));
        if (alreadyConverted) {
            return query;
        }
        List<String> transformed = new ArrayList<>();
        for (String indexPatternOrSubquery : indexPatternsAndSubqueries) {
            // remove the FROM or TS keyword if it's there
            indexPatternOrSubquery = indexPatternOrSubquery.strip();
            if (startsWithCommandKeyword(indexPatternOrSubquery, FROM_COMMAND_PATTERN)) {
                indexPatternOrSubquery = indexPatternOrSubquery.substring(4).strip();
            } else if (startsWithCommandKeyword(indexPatternOrSubquery, TS_COMMAND_PATTERN)) {
                indexPatternOrSubquery = indexPatternOrSubquery.substring(2).strip();
            }
            // substitute the index patterns or subquery with remote index patterns
            if (isSubquery(indexPatternOrSubquery)) {
                // it's a subquery, we need to process it recursively
                String subquery = indexPatternOrSubquery.strip().substring(1, indexPatternOrSubquery.length() - 1);
                String transformedSubquery = convertSubqueryToRemoteIndices(subquery, bothClusterIndices, letBindingNames);
                transformed.add("(" + transformedSubquery + ")");
            } else if (letBindingNames.contains(unquoteIndexName(indexPatternOrSubquery))) {
                // This source is a LET subquery name, not a real ES index — leave it unchanged.
                transformed.add(indexPatternOrSubquery);
            } else {
                // Indices that live on both clusters (enrich source / lookup indices) must become
                // remote-only (*:index) to avoid double-counting; everything else uses *:index,index.
                boolean remoteOnly = bothClusterIndices.contains(unquoteIndexName(indexPatternOrSubquery));
                transformed.add(unquoteAndRequoteAsRemote(indexPatternOrSubquery, remoteOnly));
            }
        }
        // rebuild source command from transformed index patterns and subqueries, prepending any SET statements
        String transformedFrom = setStatements + sourceCommand + " " + String.join(", ", transformed) + metadata;
        // Rewrite any WHERE x IN (FROM ...) / NOT IN (...) subqueries in the pipeline segments
        // that follow the source command. Non-subquery parenthesised groups (value lists, function
        // arguments, boolean groupings) are left structurally unchanged.
        for (int i = 1; i < mainFromCommandAndTheRest.size(); i++) {
            mainFromCommandAndTheRest.set(
                i,
                rewriteSubqueriesInExpression(mainFromCommandAndTheRest.get(i), bothClusterIndices, letBindingNames)
            );
        }
        // rebuild the whole query
        mainFromCommandAndTheRest.set(0, transformedFrom);
        testQuery = String.join(" | ", mainFromCommandAndTheRest);

        LOGGER.trace("Transform query: \nFROM: {}\nTO:   {}", query, testQuery);
        return testQuery;
    }

    /**
     * Rewrites any {@code (FROM ...)}, {@code (TS ...)}, or {@code (ROW ...)} subquery bodies
     * found inside an expression segment (e.g. a {@code WHERE} or {@code EVAL} clause) by
     * recursively descending into every top-level parenthesised group.
     *
     * <p>Non-subquery parenthesised content — value lists such as {@code IN ("a","b")}, function
     * arguments such as {@code COUNT(*)}, and boolean groupings such as
     * {@code (a AND emp_no IN (FROM ...))} — is recursed to surface any nested subquery within,
     * but the surrounding structure is otherwise left unchanged.
     *
     * <p>Like {@link #splitIgnoringParentheses}, this method is not string-literal-aware.
     *
     * @param bothClusterIndices see {@link #convertSubqueryToRemoteIndices(String, Set)}.
     * @param letBindingNames    LET subquery names, which are not real indices and must not be rewritten.
     */
    private static String rewriteSubqueriesInExpression(String segment, Set<String> bothClusterIndices, Set<String> letBindingNames) {
        StringBuilder result = new StringBuilder();
        int i = 0;
        while (i < segment.length()) {
            char c = segment.charAt(i);
            if (c == '(') {
                // find the matching close paren by scanning forward tracking depth
                int depth = 1;
                int contentStart = i + 1;
                int j = contentStart;
                while (j < segment.length() && depth > 0) {
                    char d = segment.charAt(j);
                    if (d == '(') depth++;
                    else if (d == ')') depth--;
                    j++;
                }
                // segment[contentStart .. j-1] is the content inside the parens; j is past the ')'
                String content = segment.substring(contentStart, j - 1);
                String strippedContent = content.strip();
                String rewrittenGroup;
                if (startsWithCommandKeyword(strippedContent, FROM_COMMAND_PATTERN)
                    || startsWithCommandKeyword(strippedContent, TS_COMMAND_PATTERN)
                    || startsWithCommandKeyword(strippedContent, ROW_COMMAND_PATTERN)) {
                    // This group is a subquery body — rewrite it recursively.
                    // ROW bodies are returned unchanged by convertSubqueryToRemoteIndices.
                    rewrittenGroup = "(" + convertSubqueryToRemoteIndices(strippedContent, bothClusterIndices, letBindingNames) + ")";
                } else {
                    // Not a direct subquery body (value list, function args, boolean grouping, …).
                    // Recurse into the raw content to catch any nested subquery inside it.
                    rewrittenGroup = "(" + rewriteSubqueriesInExpression(content, bothClusterIndices, letBindingNames) + ")";
                }
                result.append(rewrittenGroup);
                i = j;
            } else {
                result.append(c);
                i++;
            }
        }
        return result.toString();
    }

    private static final Pattern FROM_COMMAND_PATTERN = commandPattern("from");
    private static final Pattern TS_COMMAND_PATTERN = commandPattern("ts");
    private static final Pattern ROW_COMMAND_PATTERN = commandPattern("row");
    private static final Pattern EQL_COMMAND_PATTERN = commandPattern("eql");
    private static final Pattern LET_COMMAND_PATTERN = commandPattern("let");
    private static final Pattern SET_COMMAND_PATTERN = commandPattern("set");

    private static Pattern commandPattern(String keyword) {
        return Pattern.compile(Pattern.quote(keyword) + "\\p{javaWhitespace}", Pattern.CASE_INSENSITIVE);
    }

    /**
     * Returns true if the given input begins with the command keyword represented by {@code commandPattern}
     * (case-insensitive) followed by whitespace. Useful for detecting source commands such as
     * {@code FROM}, {@code TS}, or {@code ROW}.
     */
    private static boolean startsWithCommandKeyword(String input, Pattern commandPattern) {
        return commandPattern.matcher(input.strip()).lookingAt();
    }

    /**
     * Checks if the given string is a subquery (enclosed in parentheses).
     */
    private static boolean isSubquery(String indexPatternOrSubquery) {
        String trimmed = indexPatternOrSubquery.strip();
        return trimmed.startsWith("(") && trimmed.endsWith(")");
    }

    /**
     * Splits the input string by the given delimiter, ignoring delimiters inside parentheses.
     */
    public static List<String> splitIgnoringParentheses(String input, String delimiter) {
        List<String> results = new ArrayList<>();
        if (input == null || input.isEmpty()) return results;

        int depth = 0; // parentheses nesting
        int lastSplit = 0;
        int delimiterLength = delimiter.length();

        for (int i = 0; i <= input.length() - delimiterLength; i++) {
            char c = input.charAt(i);

            if (c == '(') {
                depth++;
            } else if (c == ')') {
                if (depth > 0) depth--;
            }

            // check delimiter only outside parentheses
            if (depth == 0) {
                boolean match;
                if (delimiter.length() == 1) {
                    match = c == delimiter.charAt(0);
                } else {
                    match = input.regionMatches(true, i, delimiter, 0, delimiterLength);
                }

                if (match) {
                    results.add(input.substring(lastSplit, i).trim());
                    lastSplit = i + delimiterLength;
                    i += delimiterLength - 1; // skip the delimiter
                }
            }
        }
        // add remaining part
        results.add(input.substring(lastSplit).trim());

        return results;
    }
}
