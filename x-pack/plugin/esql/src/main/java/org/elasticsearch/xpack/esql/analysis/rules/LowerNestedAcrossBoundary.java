/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.analysis.rules;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.esql.analysis.AnalyzerContext;
import org.elasticsearch.xpack.esql.common.Failure;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.NestedContainerField;
import org.elasticsearch.xpack.esql.core.type.NestedScopeField;
import org.elasticsearch.xpack.esql.core.type.UnionTypeEsField;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.NestedPredicate;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.ExecutesOn;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.Limit;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.MergePlan;
import org.elasticsearch.xpack.esql.plan.logical.NestedExpand;
import org.elasticsearch.xpack.esql.plan.logical.PipelineBreaker;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.plan.logical.TopN;
import org.elasticsearch.xpack.esql.plan.logical.UnaryPlan;
import org.elasticsearch.xpack.esql.plan.logical.join.Join;
import org.elasticsearch.xpack.esql.rule.ParameterizedRule;

import java.util.ArrayList;
import java.util.List;

/**
 * {@code NESTED_EXPAND} and {@code NESTED_ANY} read the child documents of a row through the row's {@code _doc}, and only the data
 * nodes can do that. When a command that runs on the coordinator comes between the rows and the reader, such as the cut of a
 * {@code SORT} and {@code LIMIT} or an {@code ENRICH _coordinator}, the reader would run where there are no documents to read.
 * This gives the collection a column the relation outputs, a {@link NestedContainerField}, which the data nodes fill from the
 * row's child documents where they read the row's other fields, and makes the reader read that column instead.
 * <p>
 * A reader with nothing but streaming commands between it and the relation keeps reading through {@code _doc}, which costs no
 * extra column.
 */
public final class LowerNestedAcrossBoundary extends ParameterizedRule<LogicalPlan, LogicalPlan, AnalyzerContext> {
    @Override
    public LogicalPlan apply(LogicalPlan plan, AnalyzerContext context) {
        LogicalPlan current = plan;
        Reader reader;
        while ((reader = firstReaderAcrossABoundary(current)) != null) {
            LogicalPlan lowered = lower(current, reader, context);
            if (lowered == current) {
                throw new IllegalStateException("could not lower [" + reader.node().sourceText() + "] to read a container");
            }
            current = lowered;
        }
        return current;
    }

    /** A reader of a collection through {@code _doc}: a {@code NESTED_EXPAND}, or the predicates of a {@code WHERE} or an {@code EVAL}. */
    private record Reader(UnaryPlan node, @Nullable NestedPredicate predicate, LogicalPlan boundary) {
        String command() {
            return predicate == null ? "NESTED_EXPAND" : "NESTED_ANY";
        }
    }

    @Nullable
    private static Reader firstReaderAcrossABoundary(LogicalPlan plan) {
        Reader[] found = new Reader[1];
        plan.forEachDown(UnaryPlan.class, node -> {
            if (found[0] != null) {
                return;
            }
            if (node instanceof NestedExpand expand && expand.bound() && expand.container() == null) {
                LogicalPlan boundary = boundaryBelow(expand.child());
                if (boundary != null) {
                    found[0] = new Reader(expand, null, boundary);
                }
            } else if (node instanceof Filter || node instanceof Eval) {
                node.forEachExpression(NestedPredicate.class, predicate -> {
                    if (found[0] == null && predicate.container() == null) {
                        LogicalPlan boundary = boundaryBelow(node.child());
                        if (boundary != null) {
                            found[0] = new Reader(node, predicate, boundary);
                        }
                    }
                });
            }
        });
        return found[0];
    }

    /** The command nearest to the reader that does not run on the data nodes with the relation, or {@code null} if there is none. */
    @Nullable
    private static LogicalPlan boundaryBelow(LogicalPlan input) {
        LogicalPlan plan = input;
        while (plan instanceof EsRelation == false) {
            if (isBoundary(plan)) {
                return plan;
            }
            if (plan instanceof UnaryPlan unary) {
                plan = unary.child();
            } else if (plan instanceof Join join) {
                plan = join.left();
            } else {
                return null;
            }
        }
        return null;
    }

    private static boolean isBoundary(LogicalPlan plan) {
        if (plan instanceof Limit limit && limit.local() || plan instanceof TopN topN && topN.local()) {
            return false;
        }
        return plan instanceof PipelineBreaker
            || plan instanceof ExecutesOn executes && executes.executesOn() == ExecutesOn.ExecuteLocation.COORDINATOR;
    }

    private static LogicalPlan lower(LogicalPlan plan, Reader reader, AnalyzerContext context) {
        String path = reader.predicate() == null ? ((NestedExpand) reader.node()).path() : reader.predicate().path();
        if (context.minimumVersion().supports(NestedContainerField.VERSION) == false) {
            throw error(
                reader.node(),
                reader.command()
                    + " cannot follow ["
                    + reader.boundary().sourceText()
                    + "] while a node of the cluster cannot read nested containers"
            );
        }
        List<String> paths;
        List<DataType> types;
        if (reader.predicate() == null) {
            NestedExpand expand = (NestedExpand) reader.node();
            rejectConvertedChildren(reader, expand.expanded());
            paths = expand.paths();
            types = expand.expanded().stream().map(Attribute::dataType).toList();
        } else {
            rejectConvertedChildren(reader, reader.predicate().inputs());
            paths = reader.predicate().relativePaths();
            types = reader.predicate().inputs().stream().map(Attribute::dataType).toList();
        }
        String handle = NestedScopeField.PREFIX + path;
        rejectChildrenOfAnotherType(reader, handle, paths, types);
        FieldAttribute container = NestedRowChecks.newContainer(reader.node().source(), path, paths, types);
        LogicalPlan input = reader.node().child().transformUp(node -> carry(node, handle, container));
        UnaryPlan lowered;
        if (reader.predicate() == null) {
            NestedExpand expand = (NestedExpand) reader.node();
            lowered = new NestedExpand(expand.source(), input, null, expand.path(), expand.expanded(), expand.paths(), container);
        } else {
            lowered = readThroughContainer(reader.node(), input, reader.predicate(), container);
        }
        UnaryPlan replacement = lowered;
        return plan.transformDown(UnaryPlan.class, node -> node == reader.node() ? replacement : node);
    }

    private static UnaryPlan readThroughContainer(UnaryPlan node, LogicalPlan input, NestedPredicate predicate, FieldAttribute container) {
        UnaryPlan withInput = node.replaceChild(input);
        return (UnaryPlan) withInput.transformExpressionsOnly(
            NestedPredicate.class,
            candidate -> candidate == predicate || candidate.equals(predicate)
                ? new NestedPredicate(
                    candidate.source(),
                    candidate.path(),
                    candidate.body(),
                    candidate.inputs(),
                    candidate.relativePaths(),
                    null,
                    container,
                    candidate.configuration()
                )
                : candidate
        );
    }

    /**
     * Adds the container to the relation that owns the collection, to every projection between that relation and the reader, and to
     * the output of the merges between them, so the rows that reach the reader carry it.
     */
    private static LogicalPlan carry(LogicalPlan node, String handle, FieldAttribute container) {
        if (node instanceof EsRelation relation) {
            if (ownsCollection(relation, handle)) {
                List<Attribute> attributes = new ArrayList<>(relation.output());
                attributes.add(container);
                return relation.withAttributes(attributes);
            }
            return node;
        }
        if (node instanceof MergePlan merge && merge.children().stream().anyMatch(branch -> branch.outputSet().contains(container))) {
            List<Attribute> output = new ArrayList<>(merge.output());
            output.add(container);
            return merge.replaceSubPlansAndOutput(merge.children(), output);
        }
        if (node instanceof Project project && project.child().outputSet().contains(container)) {
            if (project.projections().stream().noneMatch(p -> p.id().equals(container.id()))) {
                List<NamedExpression> projections = new ArrayList<>(project.projections());
                projections.add(container);
                return project.withProjections(projections);
            }
        }
        return node;
    }

    /**
     * A container is read with the types of the command's columns, which come from the first of the relations that own the
     * collection when they sit under a merge. A relation that maps a child as another type would be read wrongly.
     */
    private static void rejectChildrenOfAnotherType(Reader reader, String handle, List<String> paths, List<DataType> types) {
        reader.node().child().forEachDown(EsRelation.class, relation -> {
            if (ownsCollection(relation, handle) == false) {
                return;
            }
            for (Attribute attribute : relation.output()) {
                if (attribute instanceof FieldAttribute field && field.field() instanceof NestedScopeField scope && scope.leaf() != null) {
                    int index = paths.indexOf(field.name().substring(Math.min(field.name().length(), handle.length() + 1)));
                    if (index >= 0 && scope.leaf().getDataType() != types.get(index)) {
                        throw error(
                            reader.node(),
                            reader.command()
                                + " cannot read ["
                                + handle.substring(NestedScopeField.PREFIX.length())
                                + "."
                                + paths.get(index)
                                + "] after ["
                                + reader.boundary().sourceText()
                                + "]: its type differs between branches"
                        );
                    }
                }
            }
        });
    }

    private static boolean ownsCollection(EsRelation relation, String handle) {
        return relation.output()
            .stream()
            .anyMatch(
                a -> a instanceof FieldAttribute field
                    && field.name().equals(handle)
                    && field.field() instanceof NestedScopeField scope
                    && scope.kind() == NestedScopeField.Kind.COLLECTION
            );
    }

    private static void rejectConvertedChildren(Reader reader, List<? extends Expression> children) {
        for (Expression child : children) {
            if (child instanceof FieldAttribute field && field.field() instanceof UnionTypeEsField) {
                throw error(
                    reader.node(),
                    reader.command()
                        + " cannot read ["
                        + field.name()
                        + "] after ["
                        + reader.boundary().sourceText()
                        + "]: its type differs between indices"
                );
            }
        }
    }

    private static VerificationException error(LogicalPlan node, String message) {
        return new VerificationException(List.of(Failure.fail(node, message)));
    }
}
