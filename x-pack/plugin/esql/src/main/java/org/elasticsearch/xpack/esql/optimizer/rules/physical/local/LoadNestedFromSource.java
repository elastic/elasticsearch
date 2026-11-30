/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.physical.local;

import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.NestedCarrierField;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.NestedPredicate;
import org.elasticsearch.xpack.esql.optimizer.PhysicalOptimizerRules;
import org.elasticsearch.xpack.esql.plan.physical.EsQueryExec;
import org.elasticsearch.xpack.esql.plan.physical.ExternalSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.LookupJoinExec;
import org.elasticsearch.xpack.esql.plan.physical.NestedExpandExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.plan.physical.ProjectExec;
import org.elasticsearch.xpack.esql.plan.physical.UnaryExec;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * Nested reads need what their scan reads the children through: an index's parent {@code _doc}, or the element columns a
 * dataset's scan carries ({@link NestedCarrierField}). This keeps them through the projections below a
 * {@code NESTED_EXPAND} or a {@code NESTED_ANY} predicate, which would otherwise drop them as unused, and through the
 * commands that would replace {@code _doc} with a column of the query also named {@code _doc}. A dataset's scan reads
 * no element columns until asked, so for one this also adds them to the scan.
 */
public final class LoadNestedFromSource extends PhysicalOptimizerRules.OptimizerRule<PhysicalPlan> {
    /** The name for {@code _doc} where a column of the query takes its own, made unique by {@link #carriedName}. */
    private static final String CARRIED_DOC = Attribute.rawTemporaryName("nested_expand", EsQueryExec.DOC_ID_FIELD.getName());

    @Override
    protected PhysicalPlan rule(PhysicalPlan plan) {
        if (plan instanceof NestedExpandExec expand) {
            Kept kept = expand.child().anyMatch(ExternalSourceExec.class::isInstance)
                ? new ElementColumns(expand, plan)
                : new Doc(carriedName(plan, CARRIED_DOC));
            PhysicalPlan child = keep(expand.child(), kept);
            return child == expand.child() ? plan : expand.replaceChild(child);
        }
        if (plan instanceof UnaryExec unary && NestedPredicate.usedBy(unary)) {
            PhysicalPlan child = keep(unary.child(), new Doc(carriedName(plan, CARRIED_DOC)));
            if (child == unary.child()) {
                return plan;
            }
            PhysicalPlan replaced = unary.replaceChild(child);
            // The predicate reads _doc from its input page. The operator's output is that page, so drop _doc above it.
            if (Doc.doc(replaced) == null) {
                return replaced;
            }
            List<NamedExpression> projections = new ArrayList<>();
            for (Attribute attribute : replaced.output()) {
                if (EsQueryExec.isDocAttribute(attribute) == false) {
                    projections.add(attribute);
                }
            }
            return new ProjectExec(replaced.source(), replaced, projections);
        }
        return plan;
    }

    /** Whether {@code attribute} is an element column a dataset's scan carries for a {@code NESTED_EXPAND}. */
    static boolean isElementColumn(Attribute attribute) {
        return NestedCarrierField.of(attribute) != null;
    }

    /**
     * A name starting with {@code base} that no column in {@code plan} has. Commands merge their output by name, so a
     * column of the query with the carried name would replace what is carried, and the {@code $$} prefix does not keep a
     * query from using it.
     */
    private static String carriedName(PhysicalPlan plan, String base) {
        Set<String> names = new HashSet<>();
        plan.forEachDown(node -> node.output().forEach(attribute -> names.add(attribute.name())));
        String name = base;
        for (int suffix = 1; names.contains(name); suffix++) {
            name = base + "$" + suffix;
        }
        return name;
    }

    /** What is kept through the plan below one nested read. */
    private interface Kept {
        /** The kept attributes in {@code plan}'s output, or {@code null} when they are not all there. */
        List<Attribute> in(PhysicalPlan plan);

        /** {@code plan}, which has no child to keep them through, made to output them, or as it is when it cannot. */
        PhysicalPlan atLeaf(PhysicalPlan plan);

        /** How a projection whose own output is {@code projected} keeps {@code kept}. */
        NamedExpression project(Attribute kept, List<Attribute> projected);

        /** How a projection added below a command that would replace {@code kept} by name keeps it. */
        NamedExpression carried(Attribute kept);
    }

    private static PhysicalPlan keep(PhysicalPlan plan, Kept kept) {
        if (kept.in(plan) != null) {
            return plan;
        }
        if (plan.children().isEmpty()) {
            return kept.atLeaf(plan);
        }
        if (plan instanceof LookupJoinExec join) {
            PhysicalPlan left = keep(join.left(), kept);
            List<Attribute> found = kept.in(left);
            if (found == null) {
                return plan;
            }
            PhysicalPlan replaced = join.replaceChildren(left, join.right());
            if (kept.in(replaced) == null) {
                replaced = join.replaceChildren(carry(left, found, kept), join.right());
            }
            return kept.in(replaced) == null ? plan : replaced;
        }
        if (plan instanceof UnaryExec == false) {
            return plan;
        }
        UnaryExec unary = (UnaryExec) plan;
        PhysicalPlan child = keep(unary.child(), kept);
        List<Attribute> found = kept.in(child);
        if (found == null) {
            return plan;
        }
        if (unary instanceof ProjectExec project) {
            List<NamedExpression> projections = new ArrayList<>(project.projections());
            for (Attribute attribute : found) {
                projections.add(kept.project(attribute, project.output()));
            }
            return new ProjectExec(project.source(), child, projections);
        }
        PhysicalPlan replaced = unary.replaceChild(child);
        if (kept.in(replaced) == null) {
            replaced = unary.replaceChild(carry(child, found, kept));
        }
        return kept.in(replaced) == null ? plan : replaced;
    }

    /** Adds {@code found} to the output of {@code plan} under names no column above it has. */
    private static PhysicalPlan carry(PhysicalPlan plan, List<Attribute> found, Kept kept) {
        List<NamedExpression> projections = new ArrayList<>(plan.output());
        for (Attribute attribute : found) {
            projections.add(kept.carried(attribute));
        }
        return new ProjectExec(found.getFirst().source(), plan, projections);
    }

    /** An index's {@code _doc}, read by the scan, kept under {@code carriedName} where a column of the query is {@code _doc}. */
    private record Doc(String carriedName) implements Kept {
        @Override
        public List<Attribute> in(PhysicalPlan plan) {
            Attribute doc = doc(plan);
            return doc == null ? null : List.of(doc);
        }

        @Override
        public PhysicalPlan atLeaf(PhysicalPlan plan) {
            return plan;
        }

        @Override
        public NamedExpression project(Attribute doc, List<Attribute> projected) {
            String docName = EsQueryExec.DOC_ID_FIELD.getName();
            return projected.stream().anyMatch(attribute -> attribute.name().equals(docName))
                ? new Alias(doc.source(), carriedName, doc, null, true)
                : doc;
        }

        @Override
        public NamedExpression carried(Attribute doc) {
            return new Alias(doc.source(), carriedName, doc, null, true);
        }

        static Attribute doc(PhysicalPlan plan) {
            return plan.output().stream().filter(EsQueryExec::isDocAttribute).findFirst().orElse(null);
        }
    }

    /**
     * The element columns of {@code expand}'s collection, which its dataset scan adds when asked: the element counts,
     * then a values and a counts column per leaf, in the order the reader emits their blocks. They are found by their
     * collection, so a plan already carrying them is left as it is, and made only at the scan. Their names are unique in
     * the plan, so nothing above replaces them and they need no alias.
     */
    private static final class ElementColumns implements Kept {
        private final NestedExpandExec expand;
        private final PhysicalPlan plan;

        ElementColumns(NestedExpandExec expand, PhysicalPlan plan) {
            this.expand = expand;
            this.plan = plan;
        }

        @Override
        public List<Attribute> in(PhysicalPlan node) {
            List<Attribute> found = expand.elementColumns(node.output());
            return found.size() == 1 + 2 * expand.paths().size() ? found : null;
        }

        @Override
        public PhysicalPlan atLeaf(PhysicalPlan node) {
            if (node instanceof ExternalSourceExec scan) {
                List<Attribute> attributes = new ArrayList<>(scan.output());
                attributes.addAll(columns());
                return scan.withAttributes(attributes);
            }
            return node;
        }

        /**
         * The columns, under names no column of the plan has. A values name ends in {@code $values} and a counts name in
         * {@code $counts}, so no leaf's name can make one column's name another's.
         */
        private List<Attribute> columns() {
            Set<String> taken = new HashSet<>();
            plan.forEachDown(node -> node.output().forEach(attribute -> taken.add(attribute.name())));
            String path = expand.path();
            String prefix = Attribute.rawTemporaryName("nested_expand", path);
            for (int suffix = 0;; suffix++) {
                String base = suffix == 0 ? prefix : prefix + "$" + suffix;
                List<Attribute> columns = new ArrayList<>();
                columns.add(column(base, DataType.INTEGER, path, null, NestedCarrierField.Role.ELEMENTS));
                for (int l = 0; l < expand.paths().size(); l++) {
                    String leaf = expand.paths().get(l);
                    DataType type = expand.expanded().get(l).dataType();
                    columns.add(column(base + "." + leaf + "$values", type, path, leaf, NestedCarrierField.Role.VALUES));
                    columns.add(column(base + "." + leaf + "$counts", DataType.INTEGER, path, leaf, NestedCarrierField.Role.COUNTS));
                }
                if (columns.stream().noneMatch(column -> taken.contains(column.name()))) {
                    return columns;
                }
            }
        }

        private static Attribute column(String name, DataType type, String path, String leaf, NestedCarrierField.Role role) {
            return new FieldAttribute(Source.EMPTY, name, new NestedCarrierField(name, type, path, leaf, role));
        }

        @Override
        public NamedExpression project(Attribute column, List<Attribute> projected) {
            return column;
        }

        @Override
        public NamedExpression carried(Attribute column) {
            return column;
        }
    }
}
