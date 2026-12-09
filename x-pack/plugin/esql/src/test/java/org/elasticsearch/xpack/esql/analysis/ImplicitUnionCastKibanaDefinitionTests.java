/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.analysis;

import org.elasticsearch.common.Strings;
import org.elasticsearch.core.PathUtils;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.json.JsonXContent;
import org.elasticsearch.xpack.esql.TestAnalyzer;
import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.esql.VersionMode;
import org.elasticsearch.xpack.esql.action.ColumnInfoImpl;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.UnsupportedAttribute;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.DateEsField;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.core.type.InvalidMappedField;
import org.elasticsearch.xpack.esql.core.type.UnionTypeEsField;
import org.elasticsearch.xpack.esql.expression.function.DocsV3Support;
import org.elasticsearch.xpack.esql.expression.function.EsqlFunctionRegistry;
import org.elasticsearch.xpack.esql.expression.function.FunctionDefinition;
import org.elasticsearch.xpack.esql.expression.function.FunctionType;
import org.elasticsearch.xpack.esql.index.EsIndex;
import org.elasticsearch.xpack.esql.index.IndexProperties;
import org.elasticsearch.xpack.esql.index.IndexResolution;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.EnumSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

import static org.elasticsearch.xpack.esql.core.type.DataType.AGGREGATE_METRIC_DOUBLE;
import static org.elasticsearch.xpack.esql.core.type.DataType.DOUBLE;
import static org.elasticsearch.xpack.esql.core.type.DataType.INTEGER;
import static org.elasticsearch.xpack.esql.core.type.DataType.KEYWORD;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.not;

/**
 * Generates the Kibana definition file describing the implicit union casts applied by the
 * {@code ImplicitCastAggregateMetricDoubles} analyzer rule: when a field is mapped as {@code aggregate_metric_double}
 * in some indices and as a numeric in the others (the shape raw-versus-downsampled indices produce), each listed
 * function or operator reads the field as {@code unionType}, so the query runs even though field discovery reports
 * the column as {@code unsupported}. Kibana uses this file to type-check those functions against the union type
 * instead of rejecting the field.
 * <p>
 * The rule has no list of functions: it converts the field under any unary or time-series aggregate, and whether
 * the query then resolves is up to the rest of the analyzer. So the aggregates are found by running the analyzer
 * over every registry aggregate. The comparisons the rule lists explicitly; the type each function reads the field
 * as is taken from the union fields the rule builds in the analyzed plan.
 * <p>
 * Run with:
 * <pre>
 * ./gradlew :x-pack:plugin:esql:test --tests "org.elasticsearch.xpack.esql.analysis.ImplicitUnionCastKibanaDefinitionTests"
 * </pre>
 */
public class ImplicitUnionCastKibanaDefinitionTests extends AnalyzerTestCase {

    private record Conversion(String function, DataType inputType, DataType unionType) {}

    /** The comparisons the rule converts, which it lists explicitly, with their operators. */
    private static final Map<String, String> COMPARISONS = new TreeMap<>(
        Map.of(
            "equals",
            "==",
            "not_equals",
            "!=",
            "greater_than",
            ">",
            "greater_than_or_equal",
            ">=",
            "less_than",
            "<",
            "less_than_or_equal",
            "<="
        )
    );

    /** Every registry aggregate, called on {@code metric} with a literal for each required trailing argument. */
    private static final Map<String, String> AGGREGATE_CALLS = aggregateCalls();

    /** The numeric types the rule accepts next to {@code aggregate_metric_double}, as discovery reports them. */
    private static final List<String> NUMERIC_TYPES = Arrays.stream(DataType.values())
        .filter(DataType::isNumeric)
        .map(DataType::typeName)
        .toList();

    public ImplicitUnionCastKibanaDefinitionTests(VersionMode versionMode) {
        super(versionMode);
    }

    /**
     * The conversions the {@code ImplicitCastAggregateMetricDoubles} rule applies: every registry aggregate and
     * comparison that resolves over an {@code aggregate_metric_double}/{@code double} conflict wherever it resolves
     * over a plain {@code double}.
     */
    private List<Conversion> implicitConversions() {
        List<String> functions = new ArrayList<>(AGGREGATE_CALLS.keySet());
        functions.addAll(COMPARISONS.keySet());
        List<Conversion> conversions = new ArrayList<>();
        for (String function : functions) {
            DataType unionType = unionType(function);
            if (unionType != null) {
                conversions.add(new Conversion(function, AGGREGATE_METRIC_DOUBLE, unionType));
            }
        }
        return conversions;
    }

    /**
     * The type the analyzer reads the conflicted field as under {@code function}: {@code integer} where every union
     * field the rule builds is {@code integer} (the value count), otherwise {@code double}. Taken from {@code FROM}
     * where {@code function} resolves there, since after {@code TS} the field may be read through an implicit
     * {@code last_over_time} instead. {@code null} where {@code function} is rejected over the conflict somewhere it
     * resolves over a plain {@code double}, or resolves nowhere.
     */
    private DataType unionType(String function) {
        Set<DataType> read = null;
        for (IndexMode mode : new IndexMode[] { IndexMode.STANDARD, IndexMode.TIME_SERIES }) {
            String query = query(mode, function);
            if (analyze(index(plainField(DOUBLE), mode), query) == null) {
                continue;
            }
            LogicalPlan plan = analyze(index(typeConflict(DOUBLE), mode), query);
            if (plan == null) {
                return null;
            }
            if (read == null) {
                read = EnumSet.noneOf(DataType.class);
                Set<DataType> types = read;
                plan.forEachExpressionDown(FieldAttribute.class, fa -> {
                    if (fa.field() instanceof UnionTypeEsField) {
                        types.add(fa.dataType());
                    }
                });
                assertThat("expected " + query + " to read the conflict through a union field", read, not(empty()));
            }
        }
        if (read == null) {
            return null;
        }
        return read.equals(Set.of(INTEGER)) ? INTEGER : DOUBLE;
    }

    public void testImplicitConversions() {
        List<Conversion> conversions = implicitConversions();
        // the conversions from the issue: a downsampled field averages as double, and count sums the value counts
        assertThat(conversions, hasItem(new Conversion("avg", AGGREGATE_METRIC_DOUBLE, DOUBLE)));
        assertThat(conversions, hasItem(new Conversion("count", AGGREGATE_METRIC_DOUBLE, INTEGER)));
        assertThat(conversions, hasItem(new Conversion("std_dev", AGGREGATE_METRIC_DOUBLE, DOUBLE)));
        assertThat(conversions, hasItem(new Conversion("greater_than", AGGREGATE_METRIC_DOUBLE, DOUBLE)));
    }

    /**
     * Kibana type-checks each published function as if the field were {@code unionType}, so over every
     * {@code aggregate_metric_double}/numeric conflict the function must resolve wherever it resolves over a plain
     * {@code unionType} field, and return the same type.
     */
    public void testPublishedConversionsMatchAnalyzer() {
        List<Conversion> conversions = implicitConversions();
        List<String> mismatches = new ArrayList<>();
        for (IndexMode mode : new IndexMode[] { IndexMode.STANDARD, IndexMode.TIME_SERIES }) {
            for (DataType numeric : DataType.values()) {
                if (numeric.isNumeric() == false) {
                    continue;
                }
                for (Conversion conversion : conversions) {
                    String query = query(mode, conversion.function());
                    String context = query + " over [" + numeric.typeName() + ", aggregate_metric_double]";
                    String conflicted = result(index(typeConflict(numeric), mode), query);
                    String converted = result(index(plainField(conversion.unionType()), mode), query);
                    if (conflicted.equals(converted) == false) {
                        mismatches.add(context + ": " + conflicted + ", over " + conversion.unionType().typeName() + ": " + converted);
                    }
                }
            }
        }
        assertThat(mismatches, empty());
    }

    /**
     * The rule converts the field only when every type besides {@code aggregate_metric_double} is numeric, as the
     * published condition says, so a conflict that also has a {@code keyword} stays unsupported under every function.
     */
    public void testConflictWithNonNumericTypeIsRejected() {
        List<String> resolved = new ArrayList<>();
        for (IndexMode mode : new IndexMode[] { IndexMode.STANDARD, IndexMode.TIME_SERIES }) {
            for (Conversion conversion : implicitConversions()) {
                String query = query(mode, conversion.function());
                if (analyze(index(typeConflict(DOUBLE, KEYWORD), mode), query) != null) {
                    resolved.add(query);
                }
            }
        }
        assertThat(resolved, empty());
    }

    /** Kibana reads the definition for the current version, so only that mode writes it. */
    public void testGenerateKibanaDefinition() throws Exception {
        assumeTrue("written for the current version", versionMode == VersionMode.CURRENT);
        String rendered;
        try (XContentBuilder builder = JsonXContent.contentBuilder().prettyPrint().lfAtEnd().startObject()) {
            builder.field(
                "comment",
                "This is generated by ESQL's ImplicitUnionCastKibanaDefinitionTests. "
                    + "Do not edit it. See docs/reference/query-languages/esql/README.md for how to regenerate it. "
                    + "An entry applies when its function is called on a field whose original types are inputType "
                    + "(aggregate_metric_double) and one or more of "
                    + String.join(", ", NUMERIC_TYPES)
                    + ", and nothing else; the field is then read as unionType."
            );
            builder.startArray("conversions");
            for (Conversion conversion : implicitConversions()) {
                builder.startObject();
                builder.field("function", conversion.function());
                builder.field("inputType", conversion.inputType().esNameIfPossible());
                builder.field("unionType", conversion.unionType().esNameIfPossible());
                builder.endObject();
            }
            builder.endArray();
            rendered = Strings.toString(builder.endObject());
        }
        DocsV3Support.Callbacks callbacks = DocsV3Support.callbacksFromSystemProperty();
        Path dir = PathUtils.get(System.getProperty("java.io.tmpdir")).resolve("esql").resolve("kibana").resolve("definition");
        callbacks.write(dir, "implicit_union_casts", "json", rendered, true);
    }

    public void testDiscoveryLeavesTypeConflictUnsupported() throws IOException {
        List<String> originalTypes = discoveredOriginalTypes(typeConflictedTsdb(), "metric");
        assertThat(originalTypes, containsInAnyOrder(DOUBLE.typeName(), AGGREGATE_METRIC_DOUBLE.typeName()));
        assertThat(columnJson("metric", originalTypes), containsString("\"suggested_cast\":\"aggregate_metric_double\""));
    }

    private static String source(IndexMode mode) {
        return mode == IndexMode.TIME_SERIES ? "TS idx" : "FROM idx";
    }

    private static String query(IndexMode mode, String function) {
        String operator = COMPARISONS.get(function);
        return operator == null
            ? source(mode) + " | STATS r = " + AGGREGATE_CALLS.get(function) + " | LIMIT 10"
            : source(mode) + " | EVAL r = metric " + operator + " 0 | KEEP r | LIMIT 10";
    }

    private static Map<String, String> aggregateCalls() {
        Map<String, String> calls = new TreeMap<>();
        for (FunctionDefinition def : new EsqlFunctionRegistry().listFunctions()) {
            EsqlFunctionRegistry.FunctionDescription description = EsqlFunctionRegistry.description(def);
            if (description.type() == FunctionType.AGGREGATE || description.type() == FunctionType.TIME_SERIES_AGGREGATE) {
                calls.put(def.name(), call(def.name(), description.args()));
            }
        }
        return calls;
    }

    /** {@code function(metric, ...)} with a literal for each required trailing argument. */
    private static String call(String function, List<EsqlFunctionRegistry.ArgSignature> args) {
        StringBuilder call = new StringBuilder(function).append("(metric");
        for (EsqlFunctionRegistry.ArgSignature arg : args.subList(1, args.size())) {
            if (arg.optional() || arg.variadic()) {
                break;
            }
            call.append(", ").append(literal(function, arg));
        }
        return call.append(")").toString();
    }

    private static String literal(String function, EsqlFunctionRegistry.ArgSignature arg) {
        if (arg.hint() != null && arg.hint().allowedValues() != null && arg.hint().allowedValues().isEmpty() == false) {
            return "\"" + arg.hint().allowedValues().getFirst() + "\"";
        }
        return switch (arg.type()[0]) {
            case "integer", "long" -> "1";
            case "double" -> "1.0";
            case "keyword", "text" -> "\"a\"";
            case "boolean" -> "true";
            case "time_duration" -> "1 hour";
            case "date", "date_nanos" -> "@timestamp";
            default -> throw new AssertionError("no literal for argument [" + arg.name() + "] of [" + function + "]");
        };
    }

    /** The analyzed plan, or {@code null} where the analyzer rejects {@code query}. */
    private static LogicalPlan analyze(TestAnalyzer analyzer, String query) {
        try {
            LogicalPlan plan = analyzer.query(query);
            return plan.resolved() ? plan : null;
        } catch (VerificationException e) {
            return null;
        }
    }

    /** The type of the first output column, or {@code rejected}. */
    private static String result(TestAnalyzer analyzer, String query) {
        LogicalPlan plan = analyze(analyzer, query);
        return plan == null ? "rejected" : plan.output().getFirst().dataType().typeName();
    }

    private TestAnalyzer typeConflictedTsdb() {
        return index(typeConflict(DOUBLE), IndexMode.TIME_SERIES);
    }

    /** {@code metric} mapped as {@code aggregate_metric_double} in {@code idx-b} and as {@code others} in the rest. */
    private static EsField typeConflict(DataType numeric, DataType... others) {
        LinkedHashMap<String, Set<String>> typesToIndices = new LinkedHashMap<>();
        typesToIndices.put(numeric.typeName(), Set.of("idx-a"));
        typesToIndices.put(AGGREGATE_METRIC_DOUBLE.typeName(), Set.of("idx-b"));
        for (DataType other : others) {
            typesToIndices.put(other.typeName(), Set.of("idx-c"));
        }
        return new InvalidMappedField("metric", typesToIndices);
    }

    private static EsField plainField(DataType type) {
        return new EsField("metric", type, Map.of(), true, EsField.TimeSeriesFieldType.METRIC);
    }

    private TestAnalyzer index(EsField field, IndexMode mode) {
        EsField timestamp = DateEsField.dateEsField("@timestamp", Map.of(), true, EsField.TimeSeriesFieldType.NONE);
        EsIndex index = new EsIndex(
            "idx",
            Map.of(field.getName(), field, "@timestamp", timestamp),
            Map.of("idx-a", new IndexProperties(mode, 1), "idx-b", new IndexProperties(mode, 1), "idx-c", new IndexProperties(mode, 1)),
            Map.of(),
            Map.of()
        );
        return analyzer().addIndex(IndexResolution.valid(index));
    }

    private static List<String> discoveredOriginalTypes(TestAnalyzer analyzer, String field) {
        LogicalPlan plan = analyzer.query("TS idx | LIMIT 0");
        List<UnsupportedAttribute> found = new ArrayList<>();
        plan.forEachExpressionDown(UnsupportedAttribute.class, ua -> {
            if (ua.name().equals(field)) {
                found.add(ua);
            }
        });
        assertThat("expected [" + field + "] to surface as unsupported", found, not(empty()));
        return found.getLast().field().getOriginalTypes();
    }

    private static String columnJson(String name, List<String> originalTypes) throws IOException {
        try (var builder = JsonXContent.contentBuilder()) {
            new ColumnInfoImpl(name, DataType.UNSUPPORTED, originalTypes).toXContent(builder, null);
            return Strings.toString(builder);
        }
    }
}
