/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.logical.promql;

import org.elasticsearch.common.lucene.BytesRefs;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.MetadataAttribute;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.NodeInfo;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.function.scalar.conditional.Case;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToString;
import org.elasticsearch.xpack.esql.expression.function.scalar.nulls.Coalesce;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.Concat;
import org.elasticsearch.xpack.esql.expression.function.scalar.timeseries.TimeSeriesMetadataSet;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.Equals;
import org.elasticsearch.xpack.esql.expression.promql.function.FunctionType;
import org.elasticsearch.xpack.esql.expression.promql.function.PromqlBuiltinFunctionDefinitions;
import org.elasticsearch.xpack.esql.expression.promql.function.PromqlFunctionDefinition;
import org.elasticsearch.xpack.esql.expression.promql.function.RegexExpand;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.TemporaryNameGenerator;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.plan.logical.promql.TranslationContext.IntermediateResult;
import org.elasticsearch.xpack.esql.plan.logical.promql.TranslationContext.IntermediateResult.Kind;
import org.elasticsearch.xpack.esql.plan.logical.promql.selector.LabelMatcher;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;

import static org.elasticsearch.xpack.esql.plan.logical.promql.TranslationSchema.finite;
import static org.elasticsearch.xpack.esql.plan.logical.promql.TranslationSchema.union;

/**
 * Dedicated logical node for the PromQL label-manipulation functions {@code label_replace} and {@code label_join}.
 * <p>
 * Both operate purely on a series' labels/identity - never on its sample values - deriving a destination label from one
 * or more source labels and returning an instant vector with the same cardinality as the input. Unlike the other PromQL
 * function families, these are not lowered through the generic function builder: the derivation is wired directly during
 * translation (see {@link #translate}). The {@code parameters()} carried by this node are the
 * keyword-literal arguments after the child instant vector:
 * <ul>
 *     <li>{@code label_replace}: {@code [dst_label, replacement, src_label, regex]}</li>
 *     <li>{@code label_join}: {@code [dst_label, separator, src_label_1, ... src_label_N]}</li>
 * </ul>
 * <p>
 * The destination label may be a new label or may overwrite a stored label (a dimension or {@code __name__}). To let an
 * enclosing {@code by(dst)} bind to the derived value exactly like a stored label, the node mints a stable
 * {@link #destination()} attribute once (following the {@code Grok}/{@code Dissect} generated-attribute pattern) and
 * threads it unchanged through the node's lifecycle. Analysis adds that attribute to the PromQL resolution scope of
 * enclosing nodes, shadowing a stored label of the same name for references that consume the relabeled vector (see
 * {@code Analyzer#resolvePromql} for the positional, subtree-scoped shadowing rules), so the derived identity flows
 * through the aggregate output and the command output contract, and translation materializes the derived column under
 * that same id.
 */
public final class MetadataManipulationFunction extends PromqlFunctionCall {

    private final Attribute destination;

    public MetadataManipulationFunction(
        Source source,
        LogicalPlan child,
        PromqlFunctionDefinition definition,
        List<Expression> parameters
    ) {
        this(source, child, definition, parameters, new ReferenceAttribute(source, null, destinationName(parameters), DataType.KEYWORD));
    }

    private MetadataManipulationFunction(
        Source source,
        LogicalPlan child,
        PromqlFunctionDefinition definition,
        List<Expression> parameters,
        Attribute destination
    ) {
        super(source, child, definition, parameters);
        this.destination = destination;
    }

    /**
     * The derived destination label as a stable attribute. Its {@code NameId} is minted once and preserved across the
     * node's lifecycle, so the analyzer, the aggregate/command output contract, and the translated column all refer to
     * the one identity - the derived label thus behaves exactly like a stored label end to end.
     */
    public Attribute destination() {
        return destination;
    }

    /**
     * The labels the derivation reads, which the operand must expose as columns: {@code label_replace}'s source label,
     * {@code label_join}'s source labels, plus the destination itself - {@code label_replace} falls back to its existing
     * value on no-match, and exposing it lets the derived column shadow a stored label of the same name.
     */
    public List<String> sourceLabels() {
        List<Expression> params = parameters();
        List<String> labels = new ArrayList<>();
        if (definition() == PromqlBuiltinFunctionDefinitions.LABEL_REPLACE) {
            labels.add(literalString(params.get(2)));
        } else {
            for (int i = 2; i < params.size(); i++) {
                labels.add(literalString(params.get(i)));
            }
        }
        labels.add(PromqlLabels.labelName(destination));
        // An empty label name names no label: its value reads as the empty string.
        labels.removeIf(String::isEmpty);
        return labels;
    }

    /** The destination label name, taken from the first keyword-literal argument ({@code dst}). */
    private static String destinationName(List<Expression> parameters) {
        return literalString(parameters.getFirst());
    }

    /** The string value of a keyword-literal argument. */
    private static String literalString(Expression literal) {
        return BytesRefs.toString(((Literal) literal).value());
    }

    @Override
    protected NodeInfo<PromqlFunctionCall> info() {
        return NodeInfo.create(this, MetadataManipulationFunction::new, child(), definition(), parameters(), destination);
    }

    @Override
    public MetadataManipulationFunction replaceChild(LogicalPlan newChild) {
        return new MetadataManipulationFunction(source(), newChild, definition(), parameters(), destination);
    }

    @Override
    public List<Attribute> output() {
        // The destination label is materialized during translation as a derived column, so the label set is the child's
        // with the destination shadowing a same-named label or appended as a new one. An enclosing by(...) aggregation
        // ignores this and exposes its own groupings; it matters for a consumer that keeps the child's identity - a
        // reduction, or the command's own output contract when the relabel is the outermost node.
        List<Attribute> childOutput = child().output();
        List<Attribute> labels = new ArrayList<>(childOutput.size() + 1);
        boolean shadowed = false;
        // Shadowing compares PromQL label names so a `labels.`-prefixed destination shadows the bare label and vice versa.
        String destinationLabel = PromqlLabels.labelName(destination);
        for (Attribute label : childOutput) {
            if (PromqlLabels.labelName(label).equals(destinationLabel)) {
                labels.add(destination);
                shadowed = true;
            } else {
                labels.add(label);
            }
        }
        if (shadowed == false) {
            labels.add(destination);
        }
        return labels;
    }

    @Override
    public FunctionType functionType() {
        return FunctionType.METADATA_MANIPULATION;
    }

    @Override
    public boolean isIdentityTransparent() {
        // A relabel passes series identity through unchanged, so a nested relabel is consumed by the same enclosing
        // consumer as this one.
        return true;
    }

    /**
     * Translates a {@code label_replace}/{@code label_join} into a derived label column.
     * <p>
     * The child is first collapsed to one row per series (forcing the initial aggregate when it has not happened yet), so
     * the source labels are materialized as columns to derive from. The destination value is then computed with an
     * {@link Eval} under the destination's stable id and declared as a label of the result, so the enclosing
     * {@code by(...)} aggregation groups on it exactly as it would on a stored label. The derived label shadows a stored
     * label of the same name: any such stored column is projected away so a lookup by name binds to the derived one.
     * <p>
     * Because ES|QL treats {@code null} and {@code ""} as distinct grouping keys while Prometheus treats an absent label
     * and an empty label value alike, every "label absent" outcome is normalized to {@code ""}: an absent source is
     * coalesced to {@code ""} before matching, and {@code label_replace}'s no-match ({@code null}) is coalesced back to
     * {@code ""}. The destination then reads an empty value as absent, a {@code null}, as Prometheus removes a label set to
     * an empty value. All such series therefore fall into the same group, matching Prometheus.
     */
    @Override
    public IntermediateResult translate(TranslationContext context) {
        // The child must expose the labels the derivation reads, on top of whatever the enclosing translation requires, and
        // every label of raw series too: a table of the required labels alone holds one row for all the series sharing them,
        // which loses the ones with equal samples, where the label container keeps a row per series.
        TranslationSchema childRequired = union(
            context.required(),
            finite(sourceLabels().stream().filter(label -> namesLabel(context, label)).toList())
        );
        boolean concrete = child().output().stream().noneMatch(a -> MetadataAttribute.isTimeSeriesAttributeName(a.name()));
        String name = TranslationContext.mapFinite(destination());
        // The destination may name a label the series hold: one the child outputs, a relabel below included, a stored one, or
        // one a node below wrote into the label container that a without(...) above it carries on unnamed. The metric name of
        // a union of different metrics is one too, where no source stores it: each branch writes its own.
        boolean overwrites = child().output().stream().anyMatch(label -> TranslationContext.mapFinite(label).equals(name))
            || LabelMatcher.NAME.equals(name) && PromqlCommand.holdsUnionOfMetrics(child())
            || concrete == false
                && (context.cmd().child().output().stream().anyMatch(field -> PromqlLabels.labelName(field).equals(name))
                    || PromqlCommand.mayPackLabel(child(), name));
        // A destination written with the prefix of the stored labels or below a passthrough object, as labels.pod or
        // attributes.cpu, names the stored pod or cpu here, while Prometheus writes a label of its own beside it. Where the
        // enclosing translation reads no such label, as a by(...) that leaves it out, that label changes nothing Prometheus
        // answers, so the relabel is left out instead of overwriting the stored one.
        String label = context.labelName(name);
        if (context.enableTsMetaFunctions()
            && (overwrites || context.cmd().storesLabel(label))
            && destination().name().equals(label) == false
            && context.required().holds(label) == false
            && context.required().labels().stream().noneMatch(required -> context.labelName(required).equals(label))) {
            return context.translate(child());
        }
        if (context.enableTsMetaFunctions() && concrete == false) {
            childRequired = union(childRequired, TranslationSchema.open());
        }
        IntermediateResult child = context.withRequired(childRequired).translate(child());
        if (child.kind().constant) {
            return child;
        }

        // Collapse to one row per series so the source labels exist as columns; this mirrors the seam in
        // translateIntermediate that forces the initial per-series aggregate for a not-yet-aggregated subtree.
        IntermediateResult aggregated = child.kind().afterInitialAggregation
            ? child
            : context.collapse(child, child.schema(), child.value());

        Source source = source();
        Attribute destination = destination();
        // The value once, under a column of its own the destination reads: an empty value removes the label, as in
        // Prometheus, so the destination reads as absent, like a label never set.
        Alias computed = new Alias(
            source,
            TemporaryNameGenerator.locallyUniqueTemporaryName(destination.name()),
            definition() == PromqlBuiltinFunctionDefinitions.LABEL_REPLACE
                ? labelReplaceValue(context, source, aggregated)
                : labelJoinValue(context, source, aggregated)
        );
        Attribute value = computed.toAttribute();
        Expression empty = new Equals(source, value, Literal.keyword(source, ""));
        Expression destinationValue = new Case(source, empty, List.of(new Literal(source, null, DataType.KEYWORD), value));

        Alias derived = new Alias(source, destination.name(), destinationValue, destination.id());
        LogicalPlan plan = new Eval(context.cmd().source(), aggregated.plan(), List.of(computed, derived));
        boolean opaque = aggregated.schema().isOpen();
        if (context.enableTsMetaFunctions() && opaque) {
            // The label is written into the table's label container, its finest packing, when it holds the label, so the
            // series' identity is the relabeled one; every coarser packing derives from it.
            Set<String> finest = aggregated.schema().finestSkip();
            if (finest.contains(name) == false) {
                Attribute packing = context.packed(aggregated, finest);
                var written = new TimeSeriesMetadataSet(
                    source,
                    packing,
                    Literal.keyword(source, context.labelName(name)),
                    derived.toAttribute(),
                    context.labelPath(name),
                    context.roots()
                );
                plan = new Eval(context.cmd().source(), plan, List.of(new Alias(source, packing.name(), written)));
            }
        }
        var unshadowed = new ArrayList<NamedExpression>();
        for (Attribute attribute : plan.output()) {
            if (attribute.id().equals(computed.id())) {
                continue;
            }
            if (attribute.id().equals(derived.id()) || TranslationContext.mapFinite(attribute).equals(name) == false) {
                unshadowed.add(attribute);
            }
        }
        if (unshadowed.size() < plan.output().size()) {
            plan = new Project(context.cmd().source(), plan, unshadowed);
        }
        TranslationSchema schema = union(aggregated.schema(), finite(List.of(name)));
        var relabeled = new IntermediateResult(
            plan,
            schema,
            aggregated.value(),
            aggregated.step(),
            aggregated.pendingFilter(),
            Kind.AFTER_INITIAL_AGGREGATE
        );
        // A relabel that may overwrite a label can leave two series with one label set, which Prometheus fails.
        return context.enableTsMetaFunctions() && overwrites ? context.unique(relabeled) : relabeled;
    }

    /**
     * The {@code label_replace} destination value:
     * {@code COALESCE(RegexExpand(COALESCE(src, ""), regex, repl), existingDst)}.
     * The inner coalesce feeds the empty string when the source label is absent (so the regex matches against {@code ""}
     * like Prometheus). The outer coalesce implements Prometheus's no-match semantics: a no-match ({@code null}) leaves
     * the destination label unchanged, so it falls back to the destination's existing value - the stored label when the
     * destination overwrites one, or {@code ""} (the "absent" grouping key) when the destination is a new label. A match
     * with an empty expansion (the delete sentinel) resolves to {@code ""}, joining that same "absent" group.
     */
    private Expression labelReplaceValue(TranslationContext context, Source source, IntermediateResult table) {
        List<Expression> params = parameters();
        String srcLabel = literalString(params.get(2));
        Expression regex = params.get(3);
        Expression replacement = params.get(1);
        Expression src = sourceLabelValue(context, source, table, srcLabel);
        Expression extracted = new RegexExpand(source, src, regex, replacement);
        Expression existingDst = sourceLabelValue(context, source, table, TranslationContext.mapFinite(destination()));
        return new Coalesce(source, extracted, List.of(existingDst));
    }

    /**
     * The {@code label_join} destination value: the source label values coalesced to {@code ""} and joined by the
     * separator. With no source labels the result is {@code ""} - the same "absent" grouping key produced by
     * {@code label_replace}; a single source label is copied verbatim (no separator). With two or more source labels the
     * separator is inserted between every value, so even all-empty sources yield the separator run (for example a
     * {@code "-"} separator over two absent labels produces {@code "-"}), matching Prometheus.
     */
    private Expression labelJoinValue(TranslationContext context, Source source, IntermediateResult table) {
        List<Expression> params = parameters();
        Literal separator = Literal.keyword(source, literalString(params.get(1)));

        List<Expression> parts = new ArrayList<>(2 * params.size() + 1);
        for (int i = 2; i < params.size(); i++) {
            if (parts.isEmpty() == false) {
                parts.add(separator);
            }
            parts.add(sourceLabelValue(context, source, table, literalString(params.get(i))));
        }

        return switch (parts.size()) {
            case 0 -> Literal.keyword(source, "");
            case 1 -> parts.getFirst();
            default -> new Concat(source, parts.getFirst(), parts.subList(1, parts.size()));
        };
    }

    /**
     * Whether {@code label} names a label the operand may hold. With the label container functions the name of a column the
     * command keeps for itself - the step, the value, the label container, a key derived from it - names a label only where
     * the operand outputs one or the source stores one: otherwise no series holds it, and reading the column in its place
     * would hand out the step, the sample or the container as a label value.
     */
    private boolean namesLabel(TranslationContext context, String label) {
        PromqlCommand cmd = context.cmd();
        boolean column = label.equals(cmd.stepColumnName()) || label.equals(cmd.valueColumnName()) || TranslationContext.isReserved(label);
        if (context.enableTsMetaFunctions() == false || column == false) {
            return true;
        }
        return cmd.storesLabel(label)
            || child().output()
                .stream()
                .anyMatch(a -> MetadataAttribute.isTimeSeriesAttribute(a) == false && TranslationContext.mapFinite(a).equals(label));
    }

    /**
     * The value of a source label as a non-null string: {@code COALESCE(ToString(label), "")}, or {@code ""} if the
     * table does not carry the label. The lookup reads the table's plan, so it sees stored labels only: a destination an
     * enclosing {@code by(dst)} requires is a name in the schema, never a column here, and cannot resolve to itself. A
     * metric name a node below dropped reads as absent, whether the source stores it or a relabel below wrote it.
     */
    private Expression sourceLabelValue(TranslationContext context, Source source, IntermediateResult table, String labelName) {
        Attribute label = namesLabel(context, labelName) ? context.carrier(table, labelName) : null;
        if (label == null) {
            return Literal.keyword(source, "");
        }
        Expression stringValue = DataType.isString(label.dataType()) ? label : new ToString(source, label, context.configuration());
        return new Coalesce(source, stringValue, List.of(Literal.keyword(source, "")));
    }

}
