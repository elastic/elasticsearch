/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.logical.promql;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.AttributeSet;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Expressions;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.MetadataAttribute;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.expression.UnresolvedAttribute;
import org.elasticsearch.xpack.esql.core.tree.Node;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.function.grouping.TimeSeriesWithout;
import org.elasticsearch.xpack.esql.expression.function.scalar.conditional.Case;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToString;
import org.elasticsearch.xpack.esql.expression.function.scalar.nulls.Coalesce;
import org.elasticsearch.xpack.esql.expression.function.scalar.timeseries.AbstractTimeSeriesMetadataFunction;
import org.elasticsearch.xpack.esql.expression.function.scalar.timeseries.TimeSeriesMetadataFilter;
import org.elasticsearch.xpack.esql.expression.function.scalar.timeseries.TimeSeriesMetadataPath;
import org.elasticsearch.xpack.esql.expression.function.scalar.timeseries.TimeSeriesMetadataSet;
import org.elasticsearch.xpack.esql.expression.promql.function.HashOffset;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.TemporaryNameGenerator;
import org.elasticsearch.xpack.esql.plan.logical.Aggregate;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.PackDims;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.plan.logical.TimeSeriesAggregate;
import org.elasticsearch.xpack.esql.plan.logical.TopNBy;
import org.elasticsearch.xpack.esql.plan.logical.UnaryPlan;
import org.elasticsearch.xpack.esql.plan.logical.UnionAll;
import org.elasticsearch.xpack.esql.plan.logical.UnpackDims;
import org.elasticsearch.xpack.esql.plan.logical.join.HashJoin;
import org.elasticsearch.xpack.esql.plan.logical.promql.PromqlLabels;
import org.elasticsearch.xpack.esql.plan.logical.promql.TranslationContext;
import org.elasticsearch.xpack.esql.rule.Rule;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;

/**
 * The PromQL translation threads the labels of a series through the plan as one keyword label container, {@code _timeseries},
 * the JSON object of the series' dimensions, and reads a label out of it with {@link TimeSeriesMetadataPath}, which parses the
 * container row by row. This rule replaces such a read with the value it reads, when that value is in the plan already: a
 * dimension field of the source, a value a {@link TimeSeriesMetadataSet} wrote, or nothing. A read it cannot replace stays and
 * stays correct, so the rule is an optimization only.
 * <p>
 * It follows what engines do with a read of a field of a struct or a JSON column:
 * <ul>
 *     <li>A read of what a function just built is folded, as Spark's {@code SimplifyExtractValueOps} folds a field of a struct
 *     and LLVM folds {@code extractvalue} of {@code insertvalue}: a read of a written label is the written value, of a label a
 *     {@link TimeSeriesMetadataFilter} leaves out is null, of any other label is a read of the container below.</li>
 *     <li>A read of an attribute follows the attribute to its definition, which a {@code NameId} identifies alone, as a load is
 *     forwarded to the store it reads. Only a read that ends at a value the plan has is replaced.</li>
 *     <li>A read of the container the time-series aggregate groups by is the source's dimension field, which the aggregate
 *     groups by too: the series determines its dimensions, so the groups stay, and the aggregate reads a dimension once per
 *     series, whole, as it reads a label the query groups by. The fields of a column of semi-structured data are read the
 *     same way in Sinew and JSON Tiles. A label the container leaves out, or that no field holds, is null. The container
 *     is loaded from {@code _source} and the field from its doc values, so a label of several values reads sorted and
 *     without repeats, and a normalized one normalized, as a label grouped by {@code by(...)} reads; {@code PromQL} labels
 *     have one value and no normalizer, so they read the same. Only keyword dimensions are read: the source text of any
 *     other type, such as {@code 1.0} coerced into a {@code long}, is not in its doc values.</li>
 *     <li>A key of the time-series aggregate keeping labels of the container is a read of their names, and is lowered to the
 *     fields: the aggregate groups by them, the column a label read defines is the field it reads, and the key goes where nothing
 *     else reads it. The {@code _timeseries} key is not added, removed or renamed.</li>
 *     <li>The value gets a temporary name where it is defined and goes up to the read as Trino's dereference pushdown carries
 *     a field: a {@link Project} on the way projects it, a node that keeps its input's output passes it, and either side of a
 *     {@link HashJoin} passes it, the temporary name keeping it apart from the other side's labels. A join that keeps a left
 *     row no right row matches gives that row null right columns, so a label written as a literal on its right side is not
 *     followed through it: the container there is null, and so is the read. An aggregate keyed by a
 *     {@link PackDims} of the container passes it as one more input of that pack and output of its {@link UnpackDims}: the
 *     container determines the label, so the groups stay, and no pack is added. Any other {@link Aggregate} stops it, as a
 *     key of several values would split the aggregate's rows; so does any other node.</li>
 *     <li>A read of a {@link UnionAll}'s container is a read of each branch's container at the same position, as a projection
 *     commutes with a union (the commuting conversions of query normalisation, Spark's projection pushdown through a union):
 *     when every branch has the value, the union outputs it as one more column, which its branches give under its name.</li>
 * </ul>
 * A container that is still used as a whole - a key of an aggregate, a join or a pack, or the output - stays as it is. Where
 * nothing uses it anymore, column pruning removes it.
 * <p>
 * Only labels named by literals are followed: a label named by anything else may be any label, as LLVM folds only constant
 * indices. A written literal is its value unless it is empty, which removes the label, or holds several values, which may hold
 * an empty one. A written attribute is its value: the translation writes a label column, which holds a label's values as the
 * translation reads them from a dimension field, or a computed label, whose empty value it turns into null. A written
 * {@link Coalesce} of such values, as {@code group_left} copies a label of the one side or else the metric's name, is that
 * {@link Coalesce} of their values. A label of a container a {@link Case} picks, as a write of the metric's name where no
 * name is stored picks the written container or the stored one, is the same pick of the label's value in each container,
 * or that value when every container has the same.
 */
public final class ScalarizeTimeSeriesMetadataPaths extends Rule<LogicalPlan, LogicalPlan> {

    @Override
    public LogicalPlan apply(LogicalPlan plan) {
        if (plan.anyMatch(
            node -> node.expressions().stream().anyMatch(e -> e.anyMatch(AbstractTimeSeriesMetadataFunction.class::isInstance))
        )) {
            return unshadowed(series(Run.written(new Run().apply(plan))));
        }
        return plan;
    }

    /** A series key a collapse predating the label container functions keeps, as nothing replaced it, is the series' container. */
    private static LogicalPlan series(LogicalPlan plan) {
        Set<NameId> kept = new HashSet<>();
        plan.forEachDown(TimeSeriesAggregate.class, aggregate -> aggregate.groupings().forEach(g -> {
            if (g instanceof Alias alias && alias.name().equals(TranslationContext.SERIES_BELOW_FUNCTIONS)) {
                kept.add(alias.id());
            }
        }));
        if (kept.isEmpty()) {
            return plan;
        }
        return plan.transformExpressionsUp(
            NamedExpression.class,
            named -> kept.contains(named.id()) == false ? named
                : named instanceof Alias alias ? new Alias(alias.source(), MetadataAttribute.TIMESERIES, alias.child(), alias.id())
                : named instanceof Attribute attribute ? attribute.withName(MetadataAttribute.TIMESERIES)
                : named
        );
    }

    /**
     * A label the command declares as a field of the source has the field's id, which the field keeps below, where the plan
     * reads it: a value written for the label is written under an id of its own and takes the declared one back at the
     * projection above it, so no id is defined twice.
     */
    private static LogicalPlan unshadowed(LogicalPlan plan) {
        Set<NameId> fields = new HashSet<>();
        plan.forEachDown(EsRelation.class, relation -> relation.output().forEach(a -> {
            if (a instanceof FieldAttribute) {
                fields.add(a.id());
            }
        }));
        Map<NameId, Attribute> renamed = new HashMap<>();
        // a projection built while the plan was unresolved names the label instead
        Map<String, Alias> declared = new HashMap<>();
        Set<LogicalPlan> writes = Collections.newSetFromMap(new IdentityHashMap<>());
        return plan.transformUp(node -> {
            if (node instanceof Eval eval) {
                List<Alias> written = new ArrayList<>();
                for (Alias field : eval.fields()) {
                    if (fields.contains(field.id()) && (field.child() instanceof Attribute a && a.id().equals(field.id())) == false) {
                        Alias own = new Alias(
                            field.source(),
                            TemporaryNameGenerator.locallyUniqueTemporaryName(field.name()),
                            field.child()
                        );
                        renamed.put(field.id(), own.toAttribute());
                        declared.put(field.name(), field);
                        written.add(own);
                    } else {
                        written.add(field);
                    }
                }
                if (written.equals(eval.fields())) {
                    return eval;
                }
                Eval rewritten = new Eval(eval.source(), eval.child(), written);
                writes.add(rewritten);
                return rewritten;
            }
            if (renamed.isEmpty() || node.children().stream().noneMatch(child -> child.anyMatch(writes::contains))) {
                return node;
            }
            if (node instanceof Project project) {
                List<NamedExpression> projections = new ArrayList<>();
                for (NamedExpression projection : project.projections()) {
                    if (projection instanceof UnresolvedAttribute named && declared.containsKey(named.name())) {
                        Alias field = declared.get(named.name());
                        projections.add(new Alias(named.source(), field.name(), renamed.get(field.id()), field.id()));
                    } else if (projection instanceof Attribute a && renamed.containsKey(a.id())) {
                        projections.add(new Alias(a.source(), a.name(), renamed.get(a.id()), a.id()));
                    } else {
                        projections.add(projection);
                    }
                }
                renamed.clear();
                declared.clear();
                return project.withProjections(projections);
            }
            return node.transformExpressionsOnly(Attribute.class, a -> renamed.getOrDefault(a.id(), a));
        });
    }

    /** The pack of the signature a join's build side matches on, below the projection and the ranking of the side; or null. */
    private static PackDims buildKey(HashJoin join) {
        LogicalPlan chain = join.right();
        while ((chain instanceof Project || chain instanceof TopNBy) && chain.children().size() == 1) {
            chain = chain.children().getFirst();
        }
        return chain instanceof PackDims pack && isSignature(pack) ? pack : null;
    }

    private static boolean isSignature(PackDims pack) {
        return pack.dims().size() == 1 && pack.dims().getFirst().name().equals(TranslationContext.SIGNATURE);
    }

    /**
     * One run: first, from the root down and changing nothing, each read is followed to its value; then, from the leaves up,
     * the plan is rebuilt with the reads replaced and the values carried up to them. The nodes are the ones of the plan the
     * run started with, by identity.
     */
    private static class Run {
        /** The value of each read that has one, by the read. */
        private final Map<Expression, Expression> values = new IdentityHashMap<>();
        /** The dimension fields each time-series aggregate groups by in addition. */
        private final Map<LogicalPlan, List<Attribute>> keys = new IdentityHashMap<>();
        /** The temporary names to give values right above the node whose output holds them, by node, then by value. */
        private final Map<LogicalPlan, Map<Expression, Alias>> names = new IdentityHashMap<>();
        /** The values each projection projects, or each join adds of its right side, in addition. */
        private final Map<LogicalPlan, List<Attribute>> carried = new IdentityHashMap<>();
        /** The columns each union outputs in addition, by the position and label they read. */
        private final Map<LogicalPlan, Map<String, Attribute>> columns = new IdentityHashMap<>();
        /** The value each branch of a union gives each of the union's added columns, in their order. */
        private final Map<LogicalPlan, List<Expression>> branches = new IdentityHashMap<>();
        /** The values each pack packs, and its unpack returns, in addition. */
        private final Map<LogicalPlan, List<Attribute>> packed = new IdentityHashMap<>();
        /** The reads of the labels of the container a sample is keyed by, by sample. */
        private final Map<Expression, List<Literal>> samples = new IdentityHashMap<>();
        /** The reads of the labels of a key keeping them that a ranking partitions by, by the key's id. */
        private final Map<NameId, List<Literal>> partitions = new HashMap<>();
        /** The reads of the labels of the signature a pack of a join matches on, in the order of the labels, by pack. */
        private final Map<PackDims, List<Literal>> signatures = new IdentityHashMap<>();
        /** The keys of aggregates that group by the columns of their labels instead, by id. */
        private final Set<NameId> grouped = new HashSet<>();
        /** The columns that read a label of a container, by the container's id and the label. */
        private final Map<String, Attribute> columnsRead = new HashMap<>();
        /** The fields that columns read off them are named by, by id. */
        private final Set<NameId> named = new HashSet<>();

        /** The nodes crossed while following the current read, from the read down; committed only when the read has a value. */
        private List<LogicalPlan> crossed;
        /** The time-series aggregate the current read groups by a field, null when it reads none. */
        private Aggregate aggregate;
        /** The node whose output holds the value of the current read. */
        private LogicalPlan origin;

        LogicalPlan apply(LogicalPlan plan) {
            plan.forEachDown(Eval.class, eval -> eval.fields().forEach(field -> {
                if (field.child() instanceof TimeSeriesMetadataPath read
                    && read.children().getFirst() instanceof Attribute container
                    && name(read.keys().getFirst()) instanceof String label) {
                    columnsRead.put(container.id() + "/" + label, field.toAttribute());
                }
            }));
            plan.forEachDown(Aggregate.class, this::group);
            plan.forEachDown(this::follow);
            plan.forEachDown(this::sign);
            plan.forEachDown(this::partition);
            plan.forEachDown(this::sample);
            if (values.isEmpty() && keys.isEmpty()) {
                return plan;
            }
            // The values carried up show in the output of the nodes they cross; a projection keeps the plan's own.
            LogicalPlan rewritten = withoutUnreadContainers(rewrite(plan));
            if (named.isEmpty() == false) {
                // a node reads the field in place of the column named by it when its input outputs the field
                rewritten = rewritten.transformUp(node -> {
                    Map<NameId, Attribute> inputs = new HashMap<>();
                    for (LogicalPlan child : node.children()) {
                        for (Attribute output : child.output()) {
                            if (output instanceof FieldAttribute && named.contains(output.id())) {
                                inputs.put(output.id(), output);
                            }
                        }
                    }
                    return inputs.isEmpty() ? node : node.transformExpressionsOnly(Attribute.class, a -> inputs.getOrDefault(a.id(), a));
                });
            }
            // the same columns, a column read off a field as that field
            boolean same = rewritten.output()
                .stream()
                .map(Attribute::id)
                .toList()
                .equals(plan.output().stream().map(Attribute::id).toList());
            return same ? rewritten : new Project(plan.source(), rewritten, plan.output());
        }

        /**
         * A key of a time-series aggregate keeping labels of the series' container is no value a node evaluates: the series'
         * container is the time-series aggregate's own grouping. A key read whole is that grouping leaving out every other
         * dimension of the source instead.
         */
        private static LogicalPlan written(LogicalPlan plan) {
            return plan.transformUp(TimeSeriesAggregate.class, aggregate -> {
                List<Expression> groupings = new ArrayList<>(aggregate.groupings());
                for (int i = 0; i < groupings.size(); i++) {
                    if (groupings.get(i) instanceof Alias alias
                        && alias.child() instanceof TimeSeriesMetadataFilter filter
                        && filter.exclude() == false
                        && filter.children().getFirst() instanceof TimeSeriesWithout without
                        && filter.keys().stream().allMatch(l -> name(l) != null)) {
                        Set<String> kept = filter.keys().stream().map(Run::name).collect(Collectors.toSet());
                        List<Expression> excluded = new ArrayList<>(without.children());
                        for (EsRelation relation : aggregate.child().collect(EsRelation.class)) {
                            for (Attribute field : relation.output()) {
                                if (field instanceof FieldAttribute dimension
                                    && dimension.isDimension()
                                    && kept.contains(PromqlLabels.labelName(dimension)) == false
                                    && excluded.contains(dimension) == false) {
                                    excluded.add(dimension);
                                }
                            }
                        }
                        groupings.set(i, alias.replaceChild(new TimeSeriesWithout(without.source(), excluded)));
                    }
                }
                return groupings.equals(aggregate.groupings())
                    ? aggregate
                    : aggregate.with(aggregate.child(), groupings, aggregate.aggregates());
            });
        }

        /**
         * A key of an aggregate that is a container of a known set of labels groups by the labels: the aggregate groups by their
         * columns, whatever else reads the key, so that the groups stay those of the labels and the key goes where nothing
         * reads it whole. A key of labels a column holds no value of stays.
         */
        private void group(Aggregate keyed) {
            for (Expression grouping : keyed.groupings()) {
                if (grouping instanceof Alias alias && labelsOf(alias.child(), keyed) instanceof Set<String> held) {
                    List<Attribute> columns = new ArrayList<>();
                    for (String label : held) {
                        crossed = new ArrayList<>();
                        aggregate = null;
                        origin = null;
                        Expression value = definition(keyed, TranslationContext.container(alias), label);
                        if (value == null) {
                            columns = null;
                            break;
                        }
                        if (value instanceof Attribute column) {
                            columns.add(column);
                        }
                    }
                    if (columns != null) {
                        List<Attribute> added = keys.computeIfAbsent(keyed, k -> new ArrayList<>());
                        columns.stream().filter(c -> added.contains(c) == false).forEach(added::add);
                        grouped.add(alias.id());
                    }
                }
            }
        }

        /**
         * A pack of a signature of a known set of labels packs the labels, in the order of their names, each followed to its
         * value as a read of the container is. The two sides a join matches pack the labels either side holds, a label a side
         * lacks being null in its key, or neither packs.
         */
        private void sign(LogicalPlan node) {
            List<PackDims> sides = node instanceof HashJoin join
                && join.left() instanceof PackDims left
                && buildKey(join) instanceof PackDims build
                ? List.of(left, build)
                : node instanceof PackDims pack && signatures.containsKey(pack) == false ? List.of(pack)
                : List.of();
            Set<String> labels = new TreeSet<>();
            for (PackDims side : sides) {
                Set<String> held = isSignature(side) ? labelsOf(side.dims().getFirst(), side) : null;
                if (held == null) {
                    return;
                }
                labels.addAll(held);
            }
            List<Runnable> found = new ArrayList<>();
            for (PackDims side : sides) {
                List<Literal> reads = new ArrayList<>();
                for (String label : labels) {
                    crossed = new ArrayList<>();
                    aggregate = null;
                    origin = null;
                    Expression value = valueOf(side.dims().getFirst(), label, side);
                    if (value == null) {
                        return;
                    }
                    Literal read = Literal.keyword(side.source(), label);
                    reads.add(read);
                    List<LogicalPlan> path = crossed;
                    Aggregate keyed = aggregate;
                    LogicalPlan from = origin;
                    found.add(() -> {
                        crossed = path;
                        aggregate = keyed;
                        origin = from;
                        values.put(read, value instanceof Literal ? value : carry(value, read));
                    });
                }
                found.add(() -> signatures.put(side, reads));
            }
            found.forEach(Runnable::run);
        }

        /**
         * A ranking within a key of a known set of labels ranks within the labels, each followed to its value as a read of the
         * key is: the key is the tuple of the labels' columns.
         */
        private void partition(LogicalPlan node) {
            if (node instanceof TopNBy ranked && ranked.child() instanceof Eval keyed) {
                for (Expression grouping : ranked.groupings()) {
                    for (Alias field : keyed.fields()) {
                        if (grouping instanceof Attribute key
                            && field.id().equals(key.id())
                            && field.child() instanceof TimeSeriesMetadataFilter
                            && labelsOf(field.child(), keyed) instanceof Set<String> held) {
                            List<Literal> reads = new ArrayList<>();
                            for (String label : held) {
                                crossed = new ArrayList<>();
                                aggregate = null;
                                origin = null;
                                Expression value = valueOf(field.child(), label, keyed);
                                if (value == null) {
                                    return;
                                }
                                Literal read = Literal.keyword(field.source(), label);
                                values.put(read, value instanceof Literal ? value : carry(value, read));
                                reads.add(read);
                            }
                            partitions.put(key.id(), reads);
                        }
                    }
                }
            }
        }

        /**
         * A sample keyed by a container of a known set of labels is keyed by the labels' values, in the order of the labels'
         * names, each followed to its value as a read of the container is.
         */
        private void sample(LogicalPlan node) {
            node.forEachExpression(HashOffset.class, hash -> {
                if (hash.children().size() == 1 && hash.children().getFirst() instanceof Attribute container) {
                    Set<String> held = labelsOf(container, node);
                    if (held == null) {
                        return;
                    }
                    // the offset hashes the labels in the order of their names, whatever order a key lists them in
                    Set<String> labels = new TreeSet<>(held);
                    List<Literal> reads = new ArrayList<>();
                    for (String label : labels) {
                        crossed = new ArrayList<>();
                        aggregate = null;
                        origin = null;
                        Expression value = valueOf(container, label, node);
                        if (value == null) {
                            return;
                        }
                        Literal read = Literal.keyword(container.source(), label);
                        values.put(read, value instanceof Literal ? value : carry(value, read));
                        reads.add(read);
                    }
                    samples.put(hash, reads);
                }
            });
        }

        /** The labels of {@code container}, an expression of {@code scope}: null when it may hold any other. */
        private static Set<String> labelsOf(Expression container, LogicalPlan scope) {
            switch (container) {
                case TimeSeriesMetadataFilter filter -> {
                    if (filter.keys().stream().anyMatch(l -> name(l) == null)) {
                        return null;
                    }
                    Set<String> listed = filter.keys().stream().map(Run::name).collect(Collectors.toCollection(LinkedHashSet::new));
                    if (filter.exclude() == false) {
                        return listed;
                    }
                    Set<String> kept = labelsOf(filter.children().getFirst(), scope);
                    if (kept != null) {
                        kept = new LinkedHashSet<>(kept);
                        kept.removeAll(listed);
                    }
                    return kept;
                }
                case TimeSeriesMetadataSet set -> {
                    Set<String> held = labelsOf(set.children().getFirst(), scope);
                    String written = name(set.key());
                    if (held == null || written == null) {
                        return null;
                    }
                    held = new LinkedHashSet<>(held);
                    held.add(written);
                    return held;
                }
                case Literal literal when literal.value() instanceof BytesRef bytes && bytes.utf8ToString().equals("{}") -> {
                    return Set.of();
                }
                case Case written -> {
                    // the labels of any container it picks
                    Set<String> held = new TreeSet<>();
                    List<Expression> children = written.children();
                    List<Expression> containers = new ArrayList<>();
                    for (int i = 1; i < children.size(); i += 2) {
                        containers.add(children.get(i));
                    }
                    if (children.size() % 2 == 1) {
                        containers.add(children.getLast());
                    }
                    for (Expression branch : containers) {
                        Set<String> picked = labelsOf(branch, scope);
                        if (picked == null) {
                            return null;
                        }
                        held.addAll(picked);
                    }
                    return held;
                }
                case Attribute attribute -> {
                    for (LogicalPlan input : scope.children()) {
                        if (input.outputSet().contains(attribute)) {
                            return labelsDefinedBy(input, attribute);
                        }
                    }
                    return null;
                }
                default -> {
                    return null;
                }
            }
        }

        /** The labels of the container {@code attribute}, which {@code node} outputs. */
        private static Set<String> labelsDefinedBy(LogicalPlan node, Attribute attribute) {
            switch (node) {
                case TimeSeriesAggregate aggregate -> {
                    for (Expression grouping : aggregate.groupings()) {
                        if (grouping instanceof Alias alias && alias.id().equals(attribute.id())) {
                            return alias.child() instanceof TimeSeriesMetadataFilter filter && filter.exclude() == false
                                ? labelsOf(alias.child(), aggregate)
                                : null;
                        }
                    }
                    return null;
                }
                case Aggregate aggregate -> {
                    for (Expression grouping : aggregate.groupings()) {
                        if (grouping instanceof Alias alias && alias.id().equals(attribute.id())) {
                            return labelsOf(alias.child(), aggregate);
                        }
                    }
                    return null;
                }
                case Eval eval -> {
                    for (Alias field : eval.fields()) {
                        if (field.id().equals(attribute.id())) {
                            return labelsOf(field.child(), eval);
                        }
                    }
                    return labelsDefinedBy(eval.child(), attribute);
                }
                case Project project -> {
                    for (NamedExpression projection : project.projections()) {
                        if (projection.id().equals(attribute.id())) {
                            return projection instanceof Alias alias
                                ? labelsOf(alias.child(), project)
                                : labelsDefinedBy(project.child(), attribute);
                        }
                    }
                    return null;
                }
                case HashJoin join -> {
                    return labelsDefinedBy(join.left().outputSet().contains(attribute) ? join.left() : join.right(), attribute);
                }
                case UnionAll union -> {
                    // the labels of every branch's container at the position
                    int position = union.output().stream().map(Attribute::id).toList().indexOf(attribute.id());
                    Set<String> held = new LinkedHashSet<>();
                    for (LogicalPlan branch : union.children()) {
                        Set<String> labels = position < 0 ? null : labelsDefinedBy(branch, branch.output().get(position));
                        if (labels == null) {
                            return null;
                        }
                        held.addAll(labels);
                    }
                    return held;
                }
                case UnaryPlan unary when unary.child().outputSet().contains(attribute) -> {
                    return labelsDefinedBy(unary.child(), attribute);
                }
                default -> {
                    return null;
                }
            }
        }

        /** Whether {@code read} defines the column {@code field}, in an {@link Eval} of the plan. */
        private static boolean defines(LogicalPlan node, TimeSeriesMetadataPath read, Attribute field) {
            return node instanceof Eval eval && eval.fields().stream().anyMatch(f -> f.child() == read && f.id().equals(field.id()));
        }

        /** Follows each read of {@code node} to its value. */
        private void follow(LogicalPlan node) {
            for (Expression expression : node.expressions()) {
                expression.forEachDown(TimeSeriesMetadataPath.class, read -> {
                    String label = name(read.keys().getFirst());
                    if (label == null || values.containsKey(read)) {
                        // a read inside a written value may have been followed with the read of the written label
                        return;
                    }
                    crossed = new ArrayList<>();
                    aggregate = null;
                    origin = null;
                    Expression value = valueOf(read.children().getFirst(), label, node);
                    if (value != null) {
                        if (aggregate != null && value instanceof Attribute column && defines(node, read, column)) {
                            // a column named by the column it reads is that column: the aggregate groups by it, and it goes up to
                            // the read under its own name
                            if (column instanceof FieldAttribute) {
                                named.add(column.id());
                            }
                            values.put(read, carry(value, Literal.keyword(read.source(), label)));
                        } else {
                            commit(read, value);
                        }
                    }
                });
            }
        }

        /**
         * The value of label {@code label} of {@code container}, an expression of {@code scope}; null when it has none. An
         * {@link Eval} sees the aliases it defines, so a container one of them defines is followed there.
         */
        private Expression valueOf(Expression container, String label, LogicalPlan scope) {
            switch (container) {
                case TimeSeriesMetadataSet set -> {
                    String written = name(set.key());
                    if (written == null) {
                        // a label named by anything but a literal may be this one
                        return null;
                    }
                    if (label.equals(written) == false) {
                        return valueOf(set.children().getFirst(), label, scope);
                    }
                    Expression value = set.value();
                    if (value instanceof TimeSeriesMetadataPath read) {
                        // a label copied from another container is that container's label
                        String copied = name(read.keys().getFirst());
                        return copied == null ? null : valueOf(read.children().getFirst(), copied, scope);
                    }
                    if (value instanceof Literal literal) {
                        // the write leaves an empty value out; several values may hold one
                        if (literal.value() == null || (literal.value() instanceof BytesRef bytes && bytes.length == 0)) {
                            return nothing(container);
                        }
                        return literal.value() instanceof BytesRef ? literal : null;
                    }
                    if (value instanceof Coalesce coalesce) {
                        return coalesced(coalesce, scope);
                    }
                    if (isColumn(value, scope)) {
                        origin = scope.children().getFirst();
                        return value;
                    }
                    return null;
                }
                case Case written -> {
                    return cased(written, label, scope);
                }
                case TimeSeriesMetadataFilter filter -> {
                    if (filter.keys().stream().anyMatch(l -> name(l) == null)) {
                        return null;
                    }
                    boolean named = filter.keys().stream().anyMatch(l -> label.equals(name(l)));
                    return named == filter.exclude() ? nothing(container) : valueOf(filter.children().getFirst(), label, scope);
                }
                case Literal literal when literal.value() instanceof BytesRef bytes && bytes.utf8ToString().equals("{}") -> {
                    return nothing(container);
                }
                case Attribute attribute -> {
                    if (scope instanceof Eval eval) {
                        for (Alias field : eval.fields()) {
                            if (field.id().equals(attribute.id())) {
                                return valueOf(field.child(), label, eval);
                            }
                        }
                    }
                    for (LogicalPlan input : scope.children()) {
                        if (input.outputSet().contains(attribute)) {
                            return definition(input, attribute, label);
                        }
                    }
                    return null;
                }
                default -> {
                    return null;
                }
            }
        }

        /**
         * Whether a write of {@code value}, an expression of {@code scope}, keeps it whole: a column of the input, or the text
         * of a column that isn't a string, which is never empty.
         */
        private static boolean isColumn(Expression value, LogicalPlan scope) {
            Expression column = value instanceof ToString text && isNeverEmptyText(text.field().dataType()) ? text.field() : value;
            return column instanceof Attribute attribute
                && scope.children().size() == 1
                && scope.children().getFirst().outputSet().contains(attribute);
        }

        /**
         * The value a write of {@code coalesce}, an expression of {@code scope}, keeps: the first of its values that isn't
         * null, as {@code group_left} copies a label of the one side or else the metric's name. Each value is a column the
         * write keeps whole, a literal that isn't empty, or a read of a label, followed to its value here. Null when any is
         * something else.
         */
        private Expression coalesced(Coalesce coalesce, LogicalPlan scope) {
            List<Expression> kept = new ArrayList<>();
            for (Expression child : coalesce.children()) {
                Expression value = switch (child) {
                    case TimeSeriesMetadataPath read -> nested(read, scope);
                    case Literal literal when literal.value() == null || (literal.value() instanceof BytesRef bytes && bytes.length > 0) ->
                        literal;
                    default -> isColumn(child, scope) ? child : null;
                };
                if (value == null) {
                    return null;
                }
                kept.add(value);
            }
            origin = scope.children().getFirst();
            return new Coalesce(coalesce.source(), kept.getFirst(), kept.subList(1, kept.size()));
        }

        /**
         * The value of {@code read}, a read inside a value written in {@code scope}, recorded as the value of that read: a
         * literal, or a temporary name carried up to the input of {@code scope}. Null when it has none. It is followed as any
         * read, apart from the read of the written label being followed.
         */
        private Expression nested(TimeSeriesMetadataPath read, LogicalPlan scope) {
            String label = name(read.keys().getFirst());
            if (label != null && values.containsKey(read) == false) {
                Expression value = resolved(read.children().getFirst(), label, scope, read);
                if (value != null) {
                    values.put(read, value);
                }
            }
            return values.get(read);
        }

        /**
         * The value of label {@code label} of {@code container}, an expression of {@code scope}, followed apart from the read
         * being followed: a literal, or a temporary name carried up to the input of {@code scope}. Null when it has none.
         */
        private Expression resolved(Expression container, String label, LogicalPlan scope, Node<?> at) {
            if (scope.children().size() != 1) {
                return null;
            }
            List<LogicalPlan> above = crossed;
            Aggregate keyed = aggregate;
            LogicalPlan from = origin;
            crossed = new ArrayList<>();
            aggregate = null;
            origin = null;
            Expression value = valueOf(container, label, scope);
            Expression result = value == null || value instanceof Literal ? value : carry(value, at);
            crossed = above;
            aggregate = keyed;
            origin = from;
            return result;
        }

        /**
         * The value of label {@code label} of a container that {@code written}, an expression of {@code scope}, picks: the
         * same pick of the label's value in each container, as a write of the metric's name where no name is stored picks
         * the written container or the stored one. When every container has the same value, that value, whatever the pick.
         * The conditions keep their columns and have their reads of labels followed. Null when a value or a condition is
         * something else.
         */
        private Expression cased(Case written, String label, LogicalPlan scope) {
            List<Expression> children = written.children();
            List<Expression> picked = new ArrayList<>();
            for (int i = 1; i < children.size(); i += 2) {
                picked.add(resolved(children.get(i), label, scope, written));
            }
            picked.add(children.size() % 2 == 1 ? resolved(children.getLast(), label, scope, written) : nothing(written));
            if (picked.contains(null)) {
                return null;
            }
            if (picked.stream().distinct().count() == 1) {
                // the value of one container
                origin = scope.children().getFirst();
                return picked.getFirst();
            }
            List<Expression> rewritten = new ArrayList<>();
            for (int i = 0; i + 1 < children.size(); i += 2) {
                Expression condition = condition(children.get(i), scope);
                if (condition == null) {
                    return null;
                }
                rewritten.add(condition);
                rewritten.add(picked.get(i / 2));
            }
            rewritten.add(picked.getLast());
            origin = scope.children().getFirst();
            return new Case(written.source(), rewritten.getFirst(), rewritten.subList(1, rewritten.size()));
        }

        /**
         * {@code condition}, an expression of {@code scope}, with its reads of labels followed, when what it reads besides is
         * a column of the input; null otherwise.
         */
        private Expression condition(Expression condition, LogicalPlan scope) {
            AttributeSet input = scope.children().getFirst().outputSet();
            boolean[] followed = { true };
            Expression rewritten = condition.transformUp(TimeSeriesMetadataPath.class, read -> {
                Expression value = nested(read, scope);
                followed[0] &= value != null;
                return value == null ? read : value;
            });
            if (followed[0] == false) {
                return null;
            }
            return condition.references().stream().allMatch(input::contains) ? rewritten : null;
        }

        /** The value of label {@code label} of container {@code attribute}, which {@code node} outputs. */
        private Expression definition(LogicalPlan node, Attribute attribute, String label) {
            crossed.add(node);
            switch (node) {
                case TimeSeriesAggregate timeSeriesAggregate -> {
                    for (Expression grouping : timeSeriesAggregate.groupings()) {
                        if (grouping instanceof Alias alias && alias.id().equals(attribute.id())) {
                            if (alias.child() instanceof TimeSeriesWithout without) {
                                return dimension(timeSeriesAggregate, without, label, alias);
                            }
                            // a key keeping or leaving out labels of the series' container: a read of a label it keeps is
                            // a read of the container, of any other label is null
                            if (alias.child() instanceof TimeSeriesMetadataFilter filter
                                && filter.children().getFirst() instanceof TimeSeriesWithout without
                                && filter.keys().stream().allMatch(l -> name(l) != null)) {
                                boolean named = filter.keys().stream().anyMatch(l -> label.equals(name(l)));
                                return named == filter.exclude() ? nothing(alias) : dimension(timeSeriesAggregate, without, label, alias);
                            }
                        }
                    }
                    return null;
                }
                case Aggregate keyed -> {
                    // a key of the container of its input, or keeping or leaving out labels of it: the aggregate groups by the
                    // columns of the labels it keeps
                    for (Expression grouping : keyed.groupings()) {
                        if (grouping instanceof Alias alias && alias.id().equals(attribute.id())) {
                            Expression container = alias.child();
                            if (container instanceof TimeSeriesMetadataFilter filter
                                && filter.keys().stream().allMatch(l -> name(l) != null)) {
                                if (filter.keys().stream().anyMatch(l -> label.equals(name(l))) == filter.exclude()) {
                                    crossed.removeLast();
                                    return nothing(alias);
                                }
                                container = filter.children().getFirst();
                            }
                            if (container instanceof Attribute read
                                && columnsRead.get(read.id() + "/" + label) instanceof Attribute column
                                && keyed.child().outputSet().contains(column)) {
                                // the input reads the label into a column already
                                crossed.removeLast();
                                aggregate = keyed;
                                origin = keyed;
                                return column;
                            }
                            List<LogicalPlan> above = crossed;
                            crossed = new ArrayList<>();
                            aggregate = null;
                            origin = null;
                            Expression value = valueOf(container, label, keyed);
                            if (value instanceof Attribute == false) {
                                crossed = above;
                                return value instanceof Literal ? value : null;
                            }
                            Attribute column = carry(value, Literal.keyword(keyed.source(), label));
                            crossed = above;
                            crossed.removeLast();
                            aggregate = keyed;
                            origin = keyed;
                            return column;
                        }
                    }
                    return null;
                }
                case Eval eval -> {
                    crossed.removeLast();
                    for (Alias field : eval.fields()) {
                        if (field.id().equals(attribute.id())) {
                            return valueOf(field.child(), label, eval);
                        }
                    }
                    return definition(eval.child(), attribute, label);
                }
                case Project project -> {
                    for (NamedExpression projection : project.projections()) {
                        if (projection.id().equals(attribute.id())) {
                            Expression projected = projection instanceof Alias alias ? alias.child() : projection;
                            return valueOf(projected, label, project);
                        }
                    }
                    return null;
                }
                case UnpackDims unpack -> {
                    crossed.removeLast();
                    return unpack.dims().stream().anyMatch(d -> d.id().equals(attribute.id()))
                        ? unpacked(unpack, attribute, label)
                        : definition(unpack.child(), attribute, label);
                }
                case UnionAll union -> {
                    crossed.removeLast();
                    for (int position = 0; position < union.output().size(); position++) {
                        if (union.output().get(position).id().equals(attribute.id())) {
                            return column(union, position, label);
                        }
                    }
                    return null;
                }
                case HashJoin join -> {
                    if (join.left().outputSet().contains(attribute)) {
                        crossed.removeLast();
                        return definition(join.left(), attribute, label);
                    }
                    if (join.right().outputSet().contains(attribute) == false) {
                        return null;
                    }
                    // the join adds what it names of its right side
                    Expression value = definition(join.right(), attribute, label);
                    // a row the join keeps without a match has a null container, so a read of it is null, not what was written
                    return value instanceof Literal literal && literal.value() != null && keepsUnmatched(join) ? null : value;
                }
                case UnaryPlan unary when unary.child().outputSet().contains(attribute) -> {
                    crossed.removeLast();
                    return definition(unary.child(), attribute, label);
                }
                default -> {
                    return null;
                }
            }
        }

        /**
         * The value of label {@code label} of the container {@code aggregate} groups by: the source's keyword dimension field of
         * that label, null when the container leaves the label out or no field holds it.
         */
        private Expression dimension(TimeSeriesAggregate timeSeriesAggregate, TimeSeriesWithout without, String label, Alias container) {
            crossed.removeLast();
            for (Expression excluded : without.children()) {
                if (excluded instanceof Attribute field && label.equals(PromqlLabels.labelName(field))) {
                    return nothing(container);
                }
            }
            // A passthrough object's fields also show under their names below it, as remote write's labels.pod does as pod. Those
            // root aliases are not fields of the source, so the longest name holding the label is the one, as the translation's
            // label paths and by(...) labels take it.
            FieldAttribute dimension = null;
            for (Attribute field : timeSeriesAggregate.child().output()) {
                if (label.equals(PromqlLabels.labelName(field))) {
                    if (field instanceof FieldAttribute == false) {
                        return null;
                    }
                    FieldAttribute candidate = (FieldAttribute) field;
                    if (dimension == null) {
                        dimension = candidate;
                        continue;
                    }
                    int longer = Integer.compare(candidate.fieldName().string().length(), dimension.fieldName().string().length());
                    if (longer == 0) {
                        return null;
                    }
                    if (longer > 0) {
                        dimension = candidate;
                    }
                }
            }
            if (dimension == null) {
                boolean held = timeSeriesAggregate.child()
                    .collect(EsRelation.class)
                    .stream()
                    .anyMatch(relation -> relation.output().stream().anyMatch(field -> label.equals(PromqlLabels.labelName(field))));
                return held ? null : nothing(container);
            }
            if (dimension.isMetric()) {
                // a metric is no label of the series
                return nothing(container);
            }
            if (dimension.isDimension() == false || dimension.dataType() != DataType.KEYWORD) {
                return null;
            }
            aggregate = timeSeriesAggregate;
            origin = timeSeriesAggregate;
            return dimension;
        }

        /**
         * The value of label {@code label} of the container {@code union} outputs at {@code position}: a column the union
         * outputs in addition, which each branch gives the value of the label of its container at that position. A projection
         * of a union is the union of the projections of its branches; a branch that has no value leaves the union without one.
         */
        private Expression column(UnionAll union, int position, String label) {
            String key = position + ":" + label;
            Attribute known = columns.getOrDefault(union, Map.of()).get(key);
            if (known == null) {
                List<LogicalPlan> above = crossed;
                List<Expression> found = new ArrayList<>();
                List<List<LogicalPlan>> paths = new ArrayList<>();
                List<LogicalPlan> origins = new ArrayList<>();
                List<Aggregate> aggregates = new ArrayList<>();
                for (LogicalPlan branch : union.children()) {
                    crossed = new ArrayList<>();
                    aggregate = null;
                    origin = null;
                    Expression value = definition(branch, branch.output().get(position), label);
                    if (value == null) {
                        crossed = above;
                        return null;
                    }
                    found.add(value);
                    paths.add(crossed);
                    origins.add(origin);
                    aggregates.add(aggregate);
                }
                for (int i = 0; i < found.size(); i++) {
                    crossed = paths.get(i);
                    origin = origins.get(i);
                    aggregate = aggregates.get(i);
                    Expression value = found.get(i) instanceof Literal ? found.get(i) : carry(found.get(i), union);
                    branches.computeIfAbsent(union.children().get(i), k -> new ArrayList<>()).add(value);
                }
                known = new ReferenceAttribute(
                    union.source(),
                    null,
                    Attribute.rawTemporaryName("promql_label", label, String.valueOf(count())),
                    DataType.KEYWORD
                );
                columns.computeIfAbsent(union, k -> new LinkedHashMap<>()).put(key, known);
                crossed = above;
            }
            aggregate = null;
            origin = union;
            return known;
        }

        /**
         * The value of label {@code label} of {@code container}, which {@code unpack} returns from the key of the aggregate below
         * it, packed by the pack below that: one more input of the pack and output of the unpack. The container determines the
         * label, so the groups stay, and the pack keys a label of several values whole; no pack is added.
         */
        private Expression unpacked(UnpackDims unpack, Attribute container, String label) {
            if (unpack.child() instanceof Aggregate keyed
                && keyed.child() instanceof PackDims pack
                && pack.dims().stream().anyMatch(d -> d.id().equals(container.id()))
                && keyed.groupings()
                    .stream()
                    .anyMatch(g -> Alias.unwrap(g) instanceof Attribute key && key.id().equals(pack.packed().id()))) {
                List<LogicalPlan> above = crossed;
                crossed = new ArrayList<>();
                aggregate = null;
                origin = null;
                Expression value = definition(pack.child(), container, label);
                if (value == null || value instanceof Literal) {
                    crossed = above;
                    return value;
                }
                Attribute carried = carry(value, unpack);
                for (LogicalPlan node : List.of(pack, unpack)) {
                    List<Attribute> added = packed.computeIfAbsent(node, k -> new ArrayList<>());
                    if (added.contains(carried) == false) {
                        added.add(carried);
                    }
                }
                crossed = above;
                aggregate = null;
                origin = unpack;
                return carried;
            }
            return null;
        }

        /** Records the value of {@code read}: a literal as it is, any other value under a temporary name carried up to the read. */
        private void commit(TimeSeriesMetadataPath read, Expression value) {
            values.put(read, value instanceof Literal ? value : carry(value, read));
        }

        /**
         * {@code value} under a temporary name given right above the node whose output holds what it reads, carried up through
         * the nodes crossed to reach it. A column a union adds has a name of its own already, and so does a column a key reads
         * below the node keying by it, a ranking or a pack, and a field the aggregate groups by that no join crosses.
         */
        private Attribute carry(Expression value, Node<?> at) {
            if (aggregate != null) {
                List<Attribute> added = keys.computeIfAbsent(aggregate, k -> new ArrayList<>());
                if (added.contains(value) == false) {
                    added.add((Attribute) value);
                }
            }
            boolean field = aggregate != null && value instanceof FieldAttribute && crossed.stream().noneMatch(HashJoin.class::isInstance);
            Attribute named = (origin instanceof UnionAll || origin instanceof UnpackDims || at instanceof Literal || field)
                && value instanceof Attribute attribute
                    ? attribute
                    : names.computeIfAbsent(origin, k -> new LinkedHashMap<>())
                        .computeIfAbsent(
                            value,
                            v -> new Alias(
                                at.source(),
                                Attribute.rawTemporaryName("promql_label", Expressions.name(v), String.valueOf(count())),
                                v
                            )
                        )
                        .toAttribute();
            for (LogicalPlan node : crossed) {
                if (node != origin) {
                    List<Attribute> added = carried.computeIfAbsent(node, k -> new ArrayList<>());
                    if (added.contains(named) == false) {
                        added.add(named);
                    }
                }
            }
            return named;
        }

        private int count() {
            return names.values().stream().mapToInt(Map::size).sum() + columns.values().stream().mapToInt(Map::size).sum();
        }

        /**
         * {@code plan} without the label containers nothing reads any more: the keys keeping labels of the series' container, whose
         * reads became the fields, and the containers a node wrote, whose reads became their values. A node passing a container
         * on, as a projection, an aggregate or a join adding it, reads nothing; a container used whole, as a key or the output,
         * stays.
         */
        private LogicalPlan withoutUnreadContainers(LogicalPlan plan) {
            Map<NameId, Alias> unread = new HashMap<>();
            plan.forEachDown(node -> {
                for (Expression expression : node.expressions()) {
                    if (node instanceof Aggregate aggregate && aggregate.groupings().contains(expression)) {
                        // a key goes only where the aggregate groups by its labels instead, or where nothing reads the series a
                        // node predating the label container functions collapses by
                        if (expression instanceof Alias alias
                            && (grouped.contains(alias.id())
                                || alias.name().equals(TranslationContext.SERIES_BELOW_FUNCTIONS)
                                    && aggregate.groupings().stream().anyMatch(FieldAttribute.class::isInstance))) {
                            unread.put(alias.id(), alias);
                        }
                        continue;
                    }
                    if (expression instanceof Alias alias
                        && (alias.child() instanceof TimeSeriesMetadataSet
                            || alias.child() instanceof Literal literal
                                && literal.value() instanceof BytesRef bytes
                                && bytes.utf8ToString().equals("{}")
                            || alias.child() instanceof TimeSeriesMetadataFilter filter
                                && (node instanceof TimeSeriesAggregate == false
                                    || filter.children().getFirst() instanceof TimeSeriesWithout))) {
                        unread.put(alias.id(), alias);
                    }
                }
            });
            // a container under another name is one too, but a key of an aggregate it groups by
            Set<NameId> keys = new HashSet<>();
            plan.forEachDown(Aggregate.class, a -> a.groupings().forEach(g -> {
                if (g instanceof Alias alias && grouped.contains(alias.id()) == false) {
                    keys.add(alias.id());
                }
            }));
            for (int size = -1; size != unread.size();) {
                size = unread.size();
                plan.forEachDown(node -> {
                    for (Expression expression : node.expressions()) {
                        if (expression instanceof Alias alias
                            && keys.contains(alias.id()) == false
                            && alias.child() instanceof Attribute source
                            && unread.containsKey(source.id())) {
                            unread.put(alias.id(), alias);
                        }
                    }
                });
            }
            plan.outputSet().forEach(output -> unread.remove(output.id()));
            // a column of a union every branch gives an unread container of
            Set<NameId> unionColumns = new HashSet<>();
            plan.forEachDown(UnionAll.class, union -> {
                for (int position = 0; position < union.output().size(); position++) {
                    int at = position;
                    if (union.children().stream().allMatch(branch -> unread.containsKey(branch.output().get(at).id()))) {
                        unionColumns.add(union.output().get(at).id());
                    }
                }
            });
            boolean changed = true;
            while (changed && unread.isEmpty() == false) {
                Set<NameId> read = new HashSet<>();
                plan.forEachDown(node -> {
                    for (Expression expression : node.expressions()) {
                        boolean passes = expression instanceof Attribute
                            && (node instanceof Project
                                || node instanceof Aggregate
                                || node instanceof HashJoin
                                || node instanceof UnionAll);
                        boolean unreadDefinition = expression instanceof Alias alias && unread.containsKey(alias.id());
                        if (passes == false && unreadDefinition == false) {
                            expression.forEachDown(Attribute.class, attribute -> read.add(attribute.id()));
                        }
                    }
                    if (node instanceof HashJoin join) {
                        join.leftFields().forEach(field -> read.add(field.id()));
                        join.rightFields().forEach(field -> read.add(field.id()));
                    }
                    if (node instanceof PackDims pack) {
                        // a pack keys by the container whole
                        pack.dims().forEach(dim -> read.add(dim.id()));
                    }
                    if (node instanceof UnionAll union) {
                        // a union lines its branches up by position: a column of it that is read reads every branch's
                        for (int position = 0; position < union.output().size(); position++) {
                            if (unionColumns.contains(union.output().get(position).id()) == false) {
                                int at = position;
                                union.children().forEach(branch -> read.add(branch.output().get(at).id()));
                            }
                        }
                    }
                });
                // an attribute not bound yet reads its column by name
                plan.forEachExpressionDown(
                    UnresolvedAttribute.class,
                    unbound -> unread.values().removeIf(alias -> alias.name().equals(unbound.name()))
                );
                changed = unread.keySet().removeAll(read) | unionColumns.removeAll(read);
                // a union column whose branches give a container read anywhere is read
                plan.forEachDown(UnionAll.class, union -> {
                    for (int position = 0; position < union.output().size(); position++) {
                        int at = position;
                        if (union.children().stream().anyMatch(branch -> unread.containsKey(branch.output().get(at).id()) == false)) {
                            unionColumns.remove(union.output().get(at).id());
                        }
                    }
                });
            }
            if (unread.isEmpty()) {
                return plan;
            }
            Set<NameId> dead = new HashSet<>(unread.keySet());
            dead.addAll(unionColumns);
            return plan.transformUp(node -> switch (node) {
                case UnionAll union when union.output().stream().anyMatch(o -> dead.contains(o.id())) ->
                    // its branches left the column out already
                    union.replaceSubPlansAndOutput(
                        union.children(),
                        union.output().stream().filter(o -> dead.contains(o.id()) == false).toList()
                    );
                case TimeSeriesAggregate aggregate -> {
                    List<Expression> groupings = aggregate.groupings()
                        .stream()
                        .filter(g -> (g instanceof NamedExpression ne && dead.contains(ne.id())) == false)
                        .toList();
                    boolean series = aggregate.groupings()
                        .stream()
                        .anyMatch(
                            g -> g instanceof Alias a && a.name().equals(TranslationContext.SERIES_BELOW_FUNCTIONS) && dead.contains(a.id())
                        );
                    if (series) {
                        // the labels in place of the series, in the order of their names, as before the label container functions
                        List<Expression> labels = groupings.stream()
                            .filter(FieldAttribute.class::isInstance)
                            .sorted(Comparator.comparing(g -> ((FieldAttribute) g).name()))
                            .toList();
                        List<Expression> ordered = new ArrayList<>();
                        int next = 0;
                        for (Expression grouping : groupings) {
                            ordered.add(grouping instanceof FieldAttribute ? labels.get(next++) : grouping);
                        }
                        groupings = ordered;
                    }
                    yield aggregate.with(groupings, aggregate.aggregates().stream().filter(a -> dead.contains(a.id()) == false).toList());
                }
                case Aggregate aggregate -> aggregate.with(
                    aggregate.child(),
                    aggregate.groupings()
                        .stream()
                        .filter(g -> (g instanceof NamedExpression ne && dead.contains(ne.id())) == false)
                        .toList(),
                    aggregate.aggregates().stream().filter(a -> dead.contains(a.id()) == false).toList()
                );
                case Project project -> project.withProjections(
                    project.projections()
                        .stream()
                        .filter(
                            p -> dead.contains(p.id()) == false
                                && (p instanceof Alias alias
                                    && alias.child() instanceof Attribute source
                                    && dead.contains(source.id())) == false
                        )
                        .toList()
                );
                case Eval eval -> {
                    List<Alias> fields = eval.fields().stream().filter(f -> dead.contains(f.id()) == false).toList();
                    yield fields.isEmpty() ? eval.child()
                        : fields.size() == eval.fields().size() ? eval
                        : new Eval(eval.source(), eval.child(), fields);
                }
                case HashJoin join -> new HashJoin(
                    join.source(),
                    join.left(),
                    join.right(),
                    join.leftFields(),
                    join.rightFields(),
                    join.addedFields().stream().filter(f -> dead.contains(f.id()) == false).toList(),
                    join.kind()
                );
                default -> node;
            });
        }

        /** Rebuilds {@code node} from the leaves up. */
        /**
         * Whether an aggregate grouping by label columns packs them: one that is no time-series aggregate, keyed by a container
         * leaving labels out or of labels not known, whose columns a multivalued label would split.
         */
        private static boolean packs(LogicalPlan node) {
            return node instanceof Aggregate keyed
                && keyed instanceof TimeSeriesAggregate == false
                && keyed.groupings()
                    .stream()
                    .anyMatch(
                        g -> g instanceof Alias alias
                            && (alias.child() instanceof TimeSeriesMetadataFilter filter && filter.exclude()
                                || labelsOf(alias.child(), keyed) == null)
                    );
        }

        /**
         * {@code keyed} grouped by the label columns {@code labels} as well, packed into one key: a multivalued label is one value
         * of the key, as of the container key the columns stand for, and the columns are unpacked again above.
         */
        private static LogicalPlan packed(Aggregate keyed, List<Attribute> labels) {
            Source source = keyed.source();
            Attribute packedAttribute = PackDims.newPackedAttribute(source);
            Alias packedGrouping = PackDims.newPackedGrouping(source, packedAttribute);
            List<Expression> groupings = new ArrayList<>(keyed.groupings());
            groupings.add(packedGrouping);
            List<NamedExpression> aggregates = new ArrayList<>(keyed.aggregates());
            aggregates.add(packedGrouping.toAttribute());
            Aggregate aggregate = keyed.with(new PackDims(source, keyed.child(), labels, packedAttribute), groupings, aggregates);
            List<Attribute> unpacked = labels.stream()
                .<Attribute>map(
                    l -> new ReferenceAttribute(l.source(), null, l.name(), l.dataType().noText(), Nullability.TRUE, l.id(), false)
                )
                .toList();
            List<NamedExpression> projections = new ArrayList<NamedExpression>(keyed.output());
            projections.addAll(unpacked);
            return new Project(source, new UnpackDims(source, aggregate, packedGrouping.toAttribute(), unpacked), projections);
        }

        private LogicalPlan rewrite(LogicalPlan node) {
            List<LogicalPlan> children = node.children().stream().map(this::rewrite).toList();
            LogicalPlan rewritten = children.equals(node.children()) ? node : node.replaceChildrenSameSize(children);
            Map<String, Attribute> unionColumns = columns.get(node);
            if (unionColumns != null) {
                // each branch gives its values after its own output, under the names of the union's columns, which a union
                // pairs with its branches' columns by
                UnionAll union = (UnionAll) rewritten;
                List<Attribute> added = List.copyOf(unionColumns.values());
                List<LogicalPlan> subPlans = new ArrayList<>();
                for (int i = 0; i < union.children().size(); i++) {
                    LogicalPlan branch = node.children().get(i);
                    List<Alias> given = new ArrayList<>();
                    for (Expression value : branches.get(branch)) {
                        given.add(new Alias(value.source(), added.get(given.size()).name(), value));
                    }
                    List<NamedExpression> output = new ArrayList<>(branch.output());
                    given.forEach(alias -> output.add(alias.toAttribute()));
                    subPlans.add(new Project(branch.source(), new Eval(branch.source(), union.children().get(i), given), output));
                }
                List<Attribute> output = new ArrayList<>(union.output());
                output.addAll(unionColumns.values());
                rewritten = union.replaceSubPlansAndOutput(subPlans, output);
            }
            List<Attribute> packs = packed.get(node);
            if (packs != null) {
                if (rewritten instanceof PackDims pack) {
                    List<Attribute> dims = new ArrayList<>(pack.dims());
                    dims.addAll(packs);
                    rewritten = new PackDims(pack.source(), pack.child(), dims, pack.packed());
                } else {
                    UnpackDims unpack = (UnpackDims) rewritten;
                    List<Attribute> dims = new ArrayList<>(unpack.dims());
                    dims.addAll(packs);
                    rewritten = new UnpackDims(unpack.source(), unpack.child(), unpack.packed(), dims);
                }
            }
            if (rewritten instanceof TopNBy ranked
                && ranked.groupings().stream().anyMatch(g -> g instanceof Attribute a && partitions.containsKey(a.id()))) {
                List<Expression> groupings = new ArrayList<>();
                for (Expression grouping : ranked.groupings()) {
                    if (grouping instanceof Attribute key && partitions.containsKey(key.id())) {
                        // a label no series holds is the same null for every row, which partitions nothing
                        partitions.get(key.id()).stream().map(values::get).filter(Attribute.class::isInstance).forEach(groupings::add);
                    } else {
                        groupings.add(grouping);
                    }
                }
                rewritten = new TopNBy(ranked.source(), ranked.child(), ranked.order(), ranked.limitPerGroup(), groupings);
            }
            List<Literal> signature = signatures.get(node);
            if (signature != null) {
                PackDims pack = (PackDims) rewritten;
                List<Alias> nulls = new ArrayList<>();
                List<Attribute> dims = new ArrayList<>();
                for (Literal key : signature) {
                    if (values.get(key) instanceof Attribute label) {
                        dims.add(label);
                    } else {
                        Alias none = new Alias(pack.source(), name(key), values.get(key));
                        nulls.add(none);
                        dims.add(none.toAttribute());
                    }
                }
                rewritten = new PackDims(
                    pack.source(),
                    nulls.isEmpty() ? pack.child() : new Eval(pack.source(), pack.child(), nulls),
                    dims,
                    pack.packed()
                );
            }
            List<Attribute> grouped = keys.get(node);
            boolean packing = grouped != null && grouped.isEmpty() == false && packs(node);
            if (grouped != null && packing == false) {
                // a time-series aggregate packs the labels it groups by itself, multivalued ones whole; any other aggregate
                // keeping listed labels groups by their columns
                Aggregate keyed = (Aggregate) rewritten;
                List<Expression> groupings = new ArrayList<>(keyed.groupings());
                List<NamedExpression> aggregates = new ArrayList<>(keyed.aggregates());
                for (Attribute field : grouped) {
                    if (groupings.contains(field) == false) {
                        groupings.add(field);
                    }
                    if (aggregates.contains(field) == false) {
                        aggregates.add(field);
                    }
                }
                rewritten = keyed.with(keyed.child(), groupings, aggregates);
            }
            List<Attribute> carriedUp = carried.get(node);
            if (carriedUp != null) {
                switch (rewritten) {
                    case Project project -> {
                        List<NamedExpression> projections = new ArrayList<>(project.projections());
                        projections.addAll(carriedUp);
                        rewritten = project.withProjections(projections);
                    }
                    case HashJoin join -> {
                        List<Attribute> added = new ArrayList<>(join.addedFields());
                        added.addAll(carriedUp);
                        rewritten = new HashJoin(
                            join.source(),
                            join.left(),
                            join.right(),
                            join.leftFields(),
                            join.rightFields(),
                            added,
                            join.kind()
                        );
                    }
                    default -> throw new IllegalStateException("cannot carry a value through [" + rewritten.nodeName() + "]");
                }
            }
            rewritten = rewritten.transformExpressionsOnly(TimeSeriesMetadataPath.class, read -> values.getOrDefault(read, read));
            rewritten = rewritten.transformExpressionsOnly(
                HashOffset.class,
                hash -> samples.containsKey(hash)
                    ? new HashOffset(
                        hash.source(),
                        samples.get(hash).stream().map(values::get).filter(Attribute.class::isInstance).toList()
                    )
                    : hash
            );
            if (packing) {
                rewritten = packed((Aggregate) rewritten, grouped);
            }
            if (rewritten instanceof Eval eval
                && eval.fields().stream().anyMatch(f -> f.child() instanceof Attribute a && a.id().equals(f.id()))) {
                List<Alias> kept = eval.fields()
                    .stream()
                    .filter(f -> (f.child() instanceof Attribute a && a.id().equals(f.id())) == false)
                    .toList();
                rewritten = kept.isEmpty() ? eval.child() : new Eval(eval.source(), eval.child(), kept);
            }
            Map<Expression, Alias> named = names.get(node);
            if (named != null) {
                rewritten = new Eval(node.source(), rewritten, List.copyOf(named.values()));
            }
            return rewritten;
        }

        /** Whether {@code join} keeps a row of its left side that no row of its right side matches, with null right columns. */
        private static boolean keepsUnmatched(HashJoin join) {
            return switch (join.kind()) {
                case PROMQL_MANY_TO_ONE_OUTER, ESQL_LEFT_OUTER_JOIN -> true;
                case PROMQL_ONE_TO_ONE, PROMQL_MANY_TO_ONE, ESQL_INNER_JOIN -> false;
            };
        }

        /** Whether the text of every value of {@code type} has a character, as a write keeps only such text. */
        private static boolean isNeverEmptyText(DataType type) {
            return type.isNumeric()
                || type == DataType.BOOLEAN
                || type == DataType.IP
                || type == DataType.DATETIME
                || type == DataType.DATE_NANOS;
        }

        private static Literal nothing(Expression at) {
            return new Literal(at.source(), null, DataType.KEYWORD);
        }

        /** The label a literal names, null when it isn't a literal. */
        private static String name(Expression label) {
            return label.foldable() && label instanceof Literal literal && literal.value() instanceof BytesRef bytes
                ? bytes.utf8ToString()
                : null;
        }
    }
}
