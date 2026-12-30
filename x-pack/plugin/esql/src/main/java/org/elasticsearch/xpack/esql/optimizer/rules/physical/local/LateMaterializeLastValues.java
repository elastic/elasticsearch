/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.physical.local;

import org.elasticsearch.compute.aggregation.AggregatorMode;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Expressions;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.expression.NonDeterministic;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.FunctionEsField;
import org.elasticsearch.xpack.esql.core.type.UnionTypeEsField;
import org.elasticsearch.xpack.esql.expression.function.aggregate.AggregateFunction;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Last;
import org.elasticsearch.xpack.esql.expression.function.aggregate.LastDocId;
import org.elasticsearch.xpack.esql.expression.predicate.nulls.IsNotNull;
import org.elasticsearch.xpack.esql.optimizer.LocalPhysicalOptimizerContext;
import org.elasticsearch.xpack.esql.optimizer.PhysicalOptimizerRules;
import org.elasticsearch.xpack.esql.plan.physical.AggregateExec;
import org.elasticsearch.xpack.esql.plan.physical.EvalExec;
import org.elasticsearch.xpack.esql.plan.physical.FieldExtractExec;
import org.elasticsearch.xpack.esql.plan.physical.FilterExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.plan.physical.ProjectExec;
import org.elasticsearch.xpack.esql.plan.physical.TimeSeriesAggregateExec;
import org.elasticsearch.xpack.esql.planner.AggregateMapper;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * In the phase of a grouped {@code STATS} that reads rows on the data node, reads the fields of {@code LAST(field, sort)}
 * for the winning document of each group after the aggregation, instead of for every row.
 * <p>
 * {@code LAST} picks its row from the sort value only, so every {@code LAST} over one sort keeps the same row, and one
 * {@link LastDocId} keeps its document. The fields are extracted for those documents after the aggregation, and the
 * result is renamed back to the intermediate state of the {@code LAST}s, so the later phases do not change:
 * </p>
 * <pre>{@code
 * STATS a = LAST(f1, s), b = LAST(f2, s) BY g
 * }</pre>
 * becomes
 * <pre>{@code
 * STATS d = LAST_DOC_ID(_doc, s) BY g
 * | EXTRACT_FIELDS(f1, f2) FROM d
 * | EVAL a$observed = d$observed, ..., a$values = f1, b$observed = d$observed, ..., b$values = f2
 * | KEEP g, a$observed, ..., b$values
 * }</pre>
 * <p>
 * It only applies to a keyword field that nothing but these {@code LAST}s and {@code IS NOT NULL} checks reads per row.
 * A field read per row anyway is left alone, as reading it again for the winners would only add work. The checks only
 * ask whether the field has a value, which the field load can answer without the value. The field must also come from
 * the documents the aggregation reads, not from another index, as after a {@code LOOKUP JOIN}.
 * </p>
 */
public class LateMaterializeLastValues extends PhysicalOptimizerRules.ParameterizedOptimizerRule<
    AggregateExec,
    LocalPhysicalOptimizerContext> {

    @Override
    protected PhysicalPlan rule(AggregateExec aggregate, LocalPhysicalOptimizerContext context) {
        if (aggregate.getMode() != AggregatorMode.INITIAL
            || aggregate instanceof TimeSeriesAggregateExec
            || aggregate.groupings().isEmpty()) {
            return aggregate;
        }
        Attribute doc = FieldExtractExec.extractSourceAttributesFrom(aggregate.child());
        if (doc == null) {
            return aggregate;
        }
        Set<NameId> lateFields = lateFields(aggregate, doc);
        if (lateFields.isEmpty() || context.configuration().pragmas().optimizeLastAggregations() == false) {
            return aggregate;
        }

        List<Attribute> oldIntermediates = aggregate.intermediateAttributes();
        List<Attribute> newIntermediates = new ArrayList<>(oldIntermediates.subList(0, aggregate.groupings().size()));
        List<NamedExpression> newAggregates = new ArrayList<>();
        Map<NameId, PerSort> bySort = new LinkedHashMap<>();
        Map<AggregateFunction, List<Attribute>> keptStates = new HashMap<>();
        List<Alias> renames = new ArrayList<>();
        int offset = aggregate.groupings().size();
        for (NamedExpression agg : aggregate.aggregates()) {
            if (Alias.unwrap(agg) instanceof AggregateFunction af) {
                int size = AggregateMapper.intermediateStateDesc(af, true).size();
                List<Attribute> state = oldIntermediates.subList(offset, offset + size);
                offset += size;
                Last late = af instanceof Last last && lateFields.contains(lateField(last)) ? last : null;
                if (late != null) {
                    PerSort perSort = bySort.computeIfAbsent(
                        ((Attribute) late.sort()).id(),
                        id -> new PerSort(aggregate.source(), doc, (Attribute) late.sort())
                    );
                    perSort.add(state, (FieldAttribute) late.field());
                    continue;
                }
                // Local optimization can collapse distinct aggregates (e.g. two missing fields) into equal functions;
                // compute once and alias the duplicate state back in the EvalExec already emitted below.
                List<Attribute> existing = af.anyMatch(NonDeterministic.class::isInstance) ? null : keptStates.putIfAbsent(af, state);
                if (existing != null) {
                    for (int i = 0; i < size; i++) {
                        renames.add(alias(state.get(i), existing.get(i)));
                    }
                    continue;
                }
                newIntermediates.addAll(state);
            }
            newAggregates.add(agg);
        }
        assert offset == oldIntermediates.size()
            : "intermediate attributes " + oldIntermediates + " do not match aggregates " + aggregate.aggregates();
        for (PerSort perSort : bySort.values()) {
            newAggregates.add(perSort.lastDocId);
            newIntermediates.addAll(perSort.state);
        }

        PhysicalPlan plan = new AggregateExec(
            aggregate.source(),
            aggregate.child(),
            aggregate.groupings(),
            newAggregates,
            aggregate.getMode(),
            newIntermediates,
            aggregate.estimatedRowSize()
        );
        Set<String> usedNames = HashSet.newHashSet(newIntermediates.size());
        for (Attribute attr : newIntermediates) {
            usedNames.add(attr.name());
        }
        for (PerSort perSort : bySort.values()) {
            List<Attribute> fieldsToExtract = perSort.bindExtractions(usedNames, renames);
            plan = new FieldExtractExec(
                aggregate.source(),
                plan,
                fieldsToExtract,
                perSort.doc(),
                context.configuration().pragmas().fieldExtractPreference()
            );
        }
        plan = new EvalExec(aggregate.source(), plan, renames);
        return new ProjectExec(aggregate.source(), plan, oldIntermediates);
    }

    private static Alias alias(Attribute target, Attribute value) {
        return new Alias(target.source(), target.name(), value, target.id());
    }

    /**
     * The {@link LastDocId} of one sort, its intermediate state, and the fields read for its documents.
     */
    private static final class PerSort {
        private final Attribute sort;
        private final Alias lastDocId;
        /** observed, timestamps present, timestamps and the document. */
        private final List<Attribute> state;
        private final List<LateLast> lasts = new ArrayList<>();

        private record LateLast(List<Attribute> lastState, FieldAttribute field) {}

        PerSort(Source source, Attribute doc, Attribute sort) {
            this.sort = sort;
            this.lastDocId = new Alias(source, "$$last_doc$" + sort.name(), new LastDocId(source, doc, sort));
            this.state = Expressions.asAttributes(AggregateMapper.mapGrouping(List.of(lastDocId)));
        }

        Attribute doc() {
            return state.get(3);
        }

        void add(List<Attribute> lastState, FieldAttribute field) {
            lasts.add(new LateLast(lastState, field));
        }

        /**
         * Returns the attributes to extract for this sort and appends aliases mapping this sort's state and extracted
         * fields back to each {@code LAST(field, sort)}'s intermediate state. Uses a fresh synthetic
         * {@link FieldAttribute} when {@code field.name()} is already present in the plan output so extractions across
         * sorts can stack without duplicate output attributes.
         */
        List<Attribute> bindExtractions(Set<String> usedNames, List<Alias> renames) {
            Map<NameId, FieldAttribute> extractedByField = new LinkedHashMap<>();
            for (LateLast lateLast : lasts) {
                FieldAttribute field = lateLast.field();
                FieldAttribute extracted = extractedByField.computeIfAbsent(field.id(), id -> {
                    if (usedNames.add(field.name())) {
                        return field;
                    }
                    String baseName = "$$" + field.name() + "$" + sort.name() + "$" + sort.id();
                    String name = baseName;
                    for (int suffix = 1; usedNames.add(name) == false; suffix++) {
                        name = baseName + "$" + suffix;
                    }
                    // Legacy PotentiallyUnmappedKeywordEsField from older coordinators stores the full dotted path
                    // in field.getName() while also carrying parentName; omit parentName so fieldName() isn't doubled.
                    String parentName = field.field().getName().equals(field.fieldName().string()) ? null : field.parentName();
                    FieldAttribute fresh = new FieldAttribute(
                        field.source(),
                        parentName,
                        field.qualifier(),
                        name,
                        field.field(),
                        field.nullable(),
                        null,
                        true
                    );
                    assert fresh.fieldName().equals(field.fieldName());
                    return fresh;
                });
                for (int i = 0; i < 3; i++) {
                    renames.add(alias(lateLast.lastState().get(i), state.get(i)));
                }
                renames.add(alias(lateLast.lastState().get(3), extracted));
            }
            return List.copyOf(extractedByField.values());
        }
    }

    /**
     * The keyword fields of the documents of {@code doc} that only qualifying {@code LAST}s and {@code IS NOT NULL}
     * checks read per row.
     */
    private static Set<NameId> lateFields(AggregateExec aggregate, Attribute doc) {
        Map<NameId, Integer> lastReads = new HashMap<>();
        for (NamedExpression ne : aggregate.aggregates()) {
            if (Alias.unwrap(ne) instanceof Last last && qualifies(last)) {
                lastReads.merge(((FieldAttribute) last.field()).id(), 1, Integer::sum);
            }
        }
        if (lastReads.isEmpty()) {
            return Set.of();
        }
        Map<NameId, Integer> reads = fieldReadsPerRow(aggregate);
        Set<NameId> late = new HashSet<>();
        lastReads.forEach((field, count) -> {
            if (count.equals(reads.get(field))) {
                late.add(field);
            }
        });
        late.removeAll(fieldsNotFrom(doc, aggregate.child()));
        return late;
    }

    /**
     * The fields some node of {@code plan} adds from anywhere but the documents of {@code doc}, such as the fields of
     * another index that a {@code LOOKUP JOIN} adds. Those can't be read from {@code doc} after the aggregation.
     */
    private static Set<NameId> fieldsNotFrom(Attribute doc, PhysicalPlan plan) {
        Set<NameId> fields = new HashSet<>();
        plan.forEachDown(node -> {
            if (node instanceof FieldExtractExec extract
                && extract.sourceAttribute() != null
                && extract.sourceAttribute().id().equals(doc.id())) {
                return;
            }
            Set<NameId> fromChildren = new HashSet<>();
            for (PhysicalPlan child : node.children()) {
                for (Attribute attribute : child.output()) {
                    fromChildren.add(attribute.id());
                }
            }
            for (Attribute attribute : node.output()) {
                if (attribute instanceof FieldAttribute && fromChildren.contains(attribute.id()) == false) {
                    fields.add(attribute.id());
                }
            }
        });
        return fields;
    }

    /** The field of a {@code LAST} that may be read late, or {@code null}. */
    private static NameId lateField(Last last) {
        return qualifies(last) ? ((FieldAttribute) last.field()).id() : null;
    }

    private static boolean qualifies(Last last) {
        if (last.hasFilter() || last.hasWindow() || last.field() instanceof FieldAttribute == false) {
            return false;
        }
        FieldAttribute field = (FieldAttribute) last.field();
        if (field.dataType() != DataType.KEYWORD || field.field() instanceof UnionTypeEsField || field.field() instanceof FunctionEsField) {
            return false;
        }
        DataType sortType = last.sort().dataType();
        return last.sort() instanceof Attribute
            && (sortType == DataType.LONG || sortType == DataType.DATETIME || sortType == DataType.DATE_NANOS);
    }

    /**
     * How many times each field is read per row in {@code plan}. A {@code field IS NOT NULL} outside a filter does
     * not count: it only asks whether the field has a value.
     */
    private static Map<NameId, Integer> fieldReadsPerRow(PhysicalPlan plan) {
        Map<NameId, Integer> reads = new HashMap<>();
        plan.forEachDown(node -> {
            boolean presenceIsEnough = node instanceof FilterExec == false;
            for (Expression expression : node.expressions()) {
                countReads(expression, presenceIsEnough, reads);
            }
        });
        return reads;
    }

    private static void countReads(Expression expression, boolean presenceIsEnough, Map<NameId, Integer> reads) {
        if (presenceIsEnough && expression instanceof IsNotNull isNotNull && isNotNull.field() instanceof FieldAttribute) {
            return;
        }
        if (expression instanceof FieldAttribute field) {
            reads.merge(field.id(), 1, Integer::sum);
            return;
        }
        for (Expression child : expression.children()) {
            countReads(child, presenceIsEnough, reads);
        }
    }
}
