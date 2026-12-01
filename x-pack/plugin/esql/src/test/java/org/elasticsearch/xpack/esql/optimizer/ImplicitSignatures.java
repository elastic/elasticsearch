/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer;

import org.elasticsearch.common.Strings;
import org.elasticsearch.core.PathUtils;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.json.JsonXContent;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.function.Function;
import org.elasticsearch.xpack.esql.core.expression.predicate.Negatable;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.TypeConflictedField;
import org.elasticsearch.xpack.esql.expression.function.DocsV3Support;
import org.elasticsearch.xpack.esql.expression.function.EsqlFunctionRegistry;
import org.elasticsearch.xpack.esql.expression.function.TimestampAware;
import org.elasticsearch.xpack.esql.expression.function.aggregate.AggregateFunction;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Not;
import org.elasticsearch.xpack.esql.plan.logical.Aggregate;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.plan.logical.TimeSeriesAggregate;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

/**
 * Signatures the analyzer accepts beyond the ones declared on the functions, captured from the plan before and after a rule
 * that a golden test declares with {@link GoldenTestCase.TestBuilder#expectRewriteRule}, and exported for Kibana.
 * <p>
 * Before the rule, a call takes a field whose original types conflict, which no declared signature accepts. The rule replaces
 * that field with one the call runs on, and may replace the call itself too: {@code AVG(x)} becomes {@code SUM(x) / COUNT(x)}.
 * It keeps the {@link Source} of the field reference and of the call, so both are matched by their {@link Source} across the
 * two plans. Where in the query the call is becomes the signature's {@code when} condition over the keys of {@link Context}.
 */
final class ImplicitSignatures {
    private static final EsqlFunctionRegistry REGISTRY = new EsqlFunctionRegistry();

    /** What every golden test of the running class captured, written by {@link #export}. */
    private static final Set<Signature> CAPTURED = new HashSet<>();

    private ImplicitSignatures() {}

    /**
     * Where in a query a call is. Kibana computes the same keys for the cursor position, see {@code contexts.json}.
     * @param source the source command: {@code from} or {@code ts}
     * @param command the processing command the call is in: {@code eval}, {@code stats} or {@code where}
     * @param aggregation the aggregation the call is an argument of: {@code none}, {@code standard} or {@code time_series}
     */
    record Context(String source, String command, String aggregation) implements Comparable<Context> {
        String condition() {
            return Strings.format("aggregation == '%s' && command == '%s' && source == '%s'", aggregation, command, source);
        }

        @Override
        public int compareTo(Context other) {
            return condition().compareTo(other.condition());
        }
    }

    /** A parameter of a call; {@code originalTypes} is non-empty for a field whose original types conflict. */
    record Param(String name, DataType type, List<DataType> originalTypes) {}

    /** A call the rule made valid: {@code kind} is the definition folder, {@code functions} or {@code operators}. */
    record Signature(String kind, String name, List<Param> params, DataType returnType, Context context) {}

    /** The signatures of the calls the rule rewrote between {@code before} and {@code after}. */
    static List<Signature> capture(LogicalPlan before, LogicalPlan after) {
        Set<Source> resolvedFields = new HashSet<>();
        after.forEachDown(plan -> plan.forEachExpressionDown(FieldAttribute.class, field -> {
            if (field.field() instanceof TypeConflictedField == false) {
                resolvedFields.add(field.source());
            }
        }));
        String source = before.anyMatch(p -> p instanceof EsRelation relation && relation.indexMode() == IndexMode.TIME_SERIES)
            ? "ts"
            : "from";
        List<Signature> signatures = new ArrayList<>();
        before.forEachDown(plan -> {
            if (plan instanceof Project) {
                // a projection only references the calls of the commands below it
                return;
            }
            // calls with the Source of the call they are in, which the parser or an earlier rule wrote for that call
            Set<Expression> nested = Collections.newSetFromMap(new IdentityHashMap<>());
            plan.forEachExpressionDown(Function.class, call -> {
                for (Expression child : call.children()) {
                    if (child instanceof Function && child.source().equals(call.source())) {
                        nested.add(child);
                    }
                }
                if (nested.contains(call)) {
                    return;
                }
                // the parser writes a != b as NOT(a == b): the arguments are those of a == b, the call its negation
                Function written = call instanceof Not not && nested.contains(not.field()) ? (Function) not.field() : call;
                Function named = written != call && written instanceof Negatable<?> negatable ? (Function) negatable.negate() : call;
                List<Expression> args = arguments(written);
                boolean rewritten = false;
                List<String> names = argumentNames(named);
                List<Param> params = new ArrayList<>(args.size());
                for (int i = 0; i < args.size(); i++) {
                    Expression arg = args.get(i);
                    FieldAttribute field = conflictedField(arg);
                    if (field == null || field.source().equals(call.source())) {
                        params.add(new Param(names.get(i), arg.dataType(), List.of()));
                        continue;
                    }
                    rewritten |= resolvedFields.contains(field.source());
                    TypeConflictedField conflicted = (TypeConflictedField) field.field();
                    List<DataType> originalTypes = conflicted.types()
                        .stream()
                        .sorted(Comparator.comparing(DataType::esNameIfPossible))
                        .toList();
                    params.add(new Param(names.get(i), field.dataType(), originalTypes));
                }
                if (rewritten) {
                    String kind = REGISTRY.functionExists(named.getClass()) ? "functions" : "operators";
                    signatures.add(new Signature(kind, name(named), params, returnType(after, call.source()), context(plan, source)));
                }
            });
        });
        return signatures;
    }

    /**
     * The field whose original types conflict that {@code arg} reads: the field itself, or a call an earlier rule wrapped it in,
     * which has the field's Source, for example the implicit {@code last_over_time} after {@code TS}. Null for anything else.
     */
    private static FieldAttribute conflictedField(Expression arg) {
        if (arg instanceof FieldAttribute field && field.field() instanceof TypeConflictedField) {
            return field;
        }
        if (arg instanceof Function wrapper) {
            for (Expression child : wrapper.children()) {
                FieldAttribute field = conflictedField(child);
                if (field != null && field.source().equals(wrapper.source())) {
                    return field;
                }
            }
        }
        return null;
    }

    /**
     * The arguments a user writes, in order: aggregations also hold their filter and window as children, and time-series
     * aggregations the implicit {@code @timestamp}.
     */
    private static List<Expression> arguments(Function call) {
        if (call instanceof AggregateFunction aggregate) {
            List<Expression> args = new ArrayList<>(aggregate.fields());
            if (aggregate instanceof TimestampAware timestampAware) {
                args.remove(timestampAware.timestamp());
            }
            args.addAll(aggregate.parameters());
            return args.subList(0, Math.min(args.size(), argumentNames(call).size()));
        }
        return call.children();
    }

    private static List<String> argumentNames(Function call) {
        if (REGISTRY.functionExists(call.getClass())) {
            return EsqlFunctionRegistry.description(REGISTRY.resolveFunction(REGISTRY.functionName(call.getClass()))).argNames();
        }
        // operators, named as in their definition
        return List.of("lhs", "rhs");
    }

    private static String name(Function call) {
        if (REGISTRY.functionExists(call.getClass())) {
            return REGISTRY.functionName(call.getClass());
        }
        // GreaterThanOrEqual -> greater_than_or_equal, as the operator definitions are named
        return call.getClass().getSimpleName().replaceAll("([a-z])([A-Z])", "$1_$2").toLowerCase(Locale.ROOT);
    }

    /** The type of what the call became: the outermost expression of {@code after} that has the call's {@link Source}. */
    private static DataType returnType(LogicalPlan after, Source call) {
        List<DataType> types = new ArrayList<>();
        after.forEachDown(plan -> plan.forEachExpressionDown(Expression.class, expression -> {
            if (types.isEmpty() && expression.source().equals(call)) {
                types.add(expression.dataType());
            }
        }));
        if (types.isEmpty()) {
            throw new AssertionError("the rewritten plan has no expression for [" + call.text() + "]");
        }
        return types.getFirst();
    }

    private static Context context(LogicalPlan plan, String source) {
        return switch (plan) {
            case TimeSeriesAggregate aggregate -> new Context(source, "stats", "time_series");
            case Aggregate aggregate -> new Context(source, "stats", "standard");
            case Filter filter -> new Context(source, "where", "none");
            case Eval eval -> new Context(source, "eval", "none");
            default -> throw new AssertionError("no context for a call in [" + plan.nodeName() + "]");
        };
    }

    static synchronized void add(Collection<Signature> signatures) {
        CAPTURED.addAll(signatures);
    }

    /**
     * Writes one file per function the running class captured signatures of, under {@code definition/implicit/functions} or
     * {@code definition/implicit/operators}, and the keys of the {@code when} conditions as {@code definition/implicit/contexts.json}.
     */
    static synchronized void export() throws IOException {
        if (CAPTURED.isEmpty()) {
            return;
        }
        // kind/name -> signature without its context -> every context the signature was captured in
        Map<String, Map<Signature, Set<Context>>> byFunction = new TreeMap<>();
        for (Signature signature : CAPTURED) {
            Signature anywhere = new Signature(signature.kind(), signature.name(), signature.params(), signature.returnType(), null);
            byFunction.computeIfAbsent(signature.kind() + "/" + signature.name(), k -> new TreeMap<>(BY_PARAMS))
                .computeIfAbsent(anywhere, k -> new TreeSet<>())
                .add(signature.context());
        }
        CAPTURED.clear();
        DocsV3Support.Callbacks callbacks = DocsV3Support.callbacksFromSystemProperty();
        Path dir = PathUtils.get(System.getProperty("java.io.tmpdir"))
            .resolve("esql")
            .resolve("kibana")
            .resolve("definition")
            .resolve("implicit");
        for (Map.Entry<String, Map<Signature, Set<Context>>> function : byFunction.entrySet()) {
            String[] kindAndName = function.getKey().split("/");
            callbacks.write(dir.resolve(kindAndName[0]), kindAndName[1], "json", render(kindAndName[1], function.getValue()), true);
        }
        callbacks.write(dir, "contexts", "json", renderContexts(), true);
    }

    private static final Comparator<Signature> BY_PARAMS = Comparator.comparing(
        s -> s.params().stream().map(p -> p.type().esNameIfPossible() + p.originalTypes()).toList() + s.returnType().esNameIfPossible()
    );

    private static String render(String name, Map<Signature, Set<Context>> signatures) throws IOException {
        try (XContentBuilder builder = JsonXContent.contentBuilder().prettyPrint().lfAtEnd().startObject()) {
            builder.field("comment", COMMENT);
            builder.field("name", name);
            builder.startArray("signatures");
            for (Map.Entry<Signature, Set<Context>> signature : signatures.entrySet()) {
                builder.startObject();
                builder.startArray("params");
                for (Param param : signature.getKey().params()) {
                    builder.startObject();
                    builder.field("name", param.name());
                    builder.field("type", param.type().esNameIfPossible());
                    if (param.originalTypes().isEmpty() == false) {
                        builder.field("originalTypes", param.originalTypes().stream().map(DataType::esNameIfPossible).toList());
                    }
                    builder.endObject();
                }
                builder.endArray();
                builder.field("returnType", signature.getKey().returnType().esNameIfPossible());
                List<String> conditions = signature.getValue().stream().map(Context::condition).toList();
                builder.field("when", conditions.size() == 1 ? conditions.getFirst() : "(" + String.join(") || (", conditions) + ")");
                builder.endObject();
            }
            builder.endArray();
            return Strings.toString(builder.endObject());
        }
    }

    private static String renderContexts() throws IOException {
        try (XContentBuilder builder = JsonXContent.contentBuilder().prettyPrint().lfAtEnd().startObject()) {
            builder.field("comment", COMMENT);
            builder.field(
                "description",
                "Keys of the `when` condition on implicit signatures. `when` is a boolean expression: `key == 'value'`, "
                    + "joined with `&&` and `||`, with parentheses."
            );
            builder.startObject("keys");
            key(
                builder,
                "aggregation",
                "The aggregation the call is an argument of. The first STATS after TS is a time-series aggregation.",
                "none",
                "Not inside a STATS command.",
                "standard",
                "Inside a STATS that is not a time-series aggregation: any STATS after FROM, or a STATS after TS that follows "
                    + "another aggregation.",
                "time_series",
                "Inside the first STATS after TS."
            );
            key(builder, "command", "The processing command the call is in.", "eval", "EVAL", "stats", "STATS", "where", "WHERE");
            key(builder, "source", "The source command of the query.", "from", "FROM", "ts", "TS");
            builder.endObject();
            return Strings.toString(builder.endObject());
        }
    }

    private static void key(XContentBuilder builder, String name, String description, String... values) throws IOException {
        builder.startObject(name);
        builder.field("description", description);
        builder.startObject("values");
        for (int i = 0; i < values.length; i += 2) {
            builder.field(values[i], values[i + 1]);
        }
        builder.endObject();
        builder.endObject();
    }

    private static final String COMMENT = "This is generated by ESQL's golden tests that declare expectRewriteRule. Do not edit it. "
        + "See docs/reference/query-languages/esql/README.md for how to regenerate it.";
}
