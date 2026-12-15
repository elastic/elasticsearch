/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.physical.local;

import org.elasticsearch.index.mapper.MappedFieldType;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.AttributeSet;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.function.aggregate.SpatialAggregateFunction;
import org.elasticsearch.xpack.esql.expression.function.scalar.spatial.BinarySpatialFunction;
import org.elasticsearch.xpack.esql.expression.function.scalar.spatial.BinarySpatialGeometryFunction;
import org.elasticsearch.xpack.esql.expression.function.scalar.spatial.SpatialDocValuesFunction;
import org.elasticsearch.xpack.esql.expression.function.scalar.spatial.SpatialRelatesFunction;
import org.elasticsearch.xpack.esql.optimizer.LocalPhysicalOptimizerContext;
import org.elasticsearch.xpack.esql.optimizer.PhysicalOptimizerRules;
import org.elasticsearch.xpack.esql.plan.physical.AggregateExec;
import org.elasticsearch.xpack.esql.plan.physical.EvalExec;
import org.elasticsearch.xpack.esql.plan.physical.FieldExtractExec;
import org.elasticsearch.xpack.esql.plan.physical.FilterExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.plan.physical.TopNByExec;
import org.elasticsearch.xpack.esql.plan.physical.TopNExec;
import org.elasticsearch.xpack.esql.plan.physical.UnaryExec;
import org.elasticsearch.xpack.esql.stats.SearchStats;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * This rule is responsible for marking spatial fields to be extracted from doc-values instead of source values.
 * Normally spatial fields are extracted from source values because this maintains original precision but is very slow.
 * Loading from doc-values loses precision, and older shape doc-values only store a triangle tree, which loses the original
 * geometry. Shape doc-values in newer indices can reconstruct the geometry at index precision
 * (see {@code supportsGeometryDocValueReconstruction}).
 * For this reason we only consider loading from doc values under very specific conditions:
 * <ul>
 *     <li>The spatial data is consumed by a spatial aggregation of points (eg. <code>ST_CENTROID_AGG</code>), or by spatial
 *     functions in <code>EVAL</code> commands that tolerate the reduced precision.</li>
 *     <li>These are planned to run on the data node, so the doc-values Blocks are never transmitted to the coordinator node.</li>
 *     <li>The data node index in question has doc-values stored for the field in question, and for shapes, can reconstruct
 *     the geometry from them.</li>
 * </ul>
 * While we do not support transmitting spatial doc-values to the coordinator node, it is still important on the data node to ensure
 * that all spatial functions that will receive these doc-values are aware of this fact. For this reason, if the above conditions are met,
 * we need to make four edits to the local physical plan to consistently support spatial doc-values:
 * <ul>
 *     <li>The spatial aggregation function itself is marked using <code>withDocValues()</code> to enable its
 *     <code>toEvaluator()</code> method to produce the correct doc-values aware <code>Evaluator</code> functions.</li>
 *     <li>Any spatial functions called within <code>EVAL</code> commands before the doc-values are consumed by the aggregation
 *     also need to be marked using <code>withDocValues()</code> so their evaluators are correct. Only point fields change
 *     their block type when loaded from doc-values, since reconstructed shapes are still loaded as WKB, so only functions on
 *     points are marked.</li>
 *     <li>Any spatial functions used within filters, <code>WHERE</code> commands, are similarly marked for the same reason.</li>
 *     <li>The <code>FieldExtractExec</code> that will extract the field is marked with <code>withDocValuesAttributes(...)</code>
 *     so that it calls the <code>FieldType.blockReader()</code> method with the correct <code>FieldExtractPreference</code></li>
 * </ul>
 * The question has been raised why the spatial functions need to know if they are using doc-values or not. At first glance one might
 * perceive ES|QL functions as being logical planning only constructs, reflecting only the intent of the user. This, however, is not true.
 * The ES|QL functions all contain the runtime implementation of the function's behaviour, in the form of one or more static methods,
 * as well as a <code>toEvaluator()</code> instance method that is used to generates Block traversal code to call these runtime
 * implementations, based on some internal state of the instance of the function. In most cases this internal state contains information
 * determined during the logical planning phase, such as the field name and type, and whether it is a literal and can be folded.
 * In the case of spatial functions, the internal state also contains information about whether the function is using doc-values or not.
 * This knowledge is determined in the class being described here and is only determined during local physical planning on each data
 * node. This is because the decision to use doc-values is based on the local data node's index configuration, and the local physical plan
 * is the only place where this information is available. This also means that the knowledge of the usage of doc-values does not need
 * to be serialized between nodes and is only used locally.
 */
public class SpatialDocValuesExtraction extends PhysicalOptimizerRules.ParameterizedOptimizerRule<
    UnaryExec,
    LocalPhysicalOptimizerContext> {
    private static final Logger logger = LogManager.getLogger(SpatialDocValuesExtraction.class);

    @Override
    protected PhysicalPlan rule(UnaryExec planNode, LocalPhysicalOptimizerContext ctx) {
        var foundAttributes = findAttributesFromAggregatesAndEvals(planNode, ctx);
        if (foundAttributes.isEmpty()) {
            return planNode;
        }
        logger.debug("Updating plan to mark [{}] for doc-values field extraction", foundAttributes);

        return planNode.transformDown(UnaryExec.class, exec -> {
            if (exec instanceof AggregateExec agg) {
                var orderedAggregates = new ArrayList<NamedExpression>();
                var changedAggregates = false;
                for (NamedExpression aggExpr : agg.aggregates()) {
                    if (aggExpr instanceof Alias as && as.child() instanceof SpatialAggregateFunction af) {
                        // Shapes can be marked by other functions, but spatial aggregations only read point doc-values
                        if (af.field() instanceof FieldAttribute fieldAttribute
                            && DataType.isSpatialPoint(fieldAttribute.dataType())
                            && foundAttributes.contains(fieldAttribute)) {
                            // We need to both mark the field to load differently and change the spatial function to know to use it
                            changedAggregates = true;
                            orderedAggregates.add(
                                as.replaceChild(af.withFieldExtractPreference(MappedFieldType.FieldExtractPreference.DOC_VALUES))
                            );
                        } else {
                            orderedAggregates.add(aggExpr);
                        }
                    } else {
                        orderedAggregates.add(aggExpr);
                    }
                }
                if (changedAggregates) {
                    exec = agg.withAggregates(orderedAggregates);
                }
            }
            if (exec instanceof EvalExec evalExec) {
                List<Alias> fields = evalExec.fields();
                List<Alias> changed = fields.stream()
                    .map(
                        f -> (Alias) f.transformDown(BinarySpatialFunction.class, s -> withDocValues(s, foundAttributes))
                            .transformDown(BinarySpatialGeometryFunction.class, s -> withDocValues(s, foundAttributes))
                            .transformDown(SpatialDocValuesFunction.class, s -> withDocValues(s, foundAttributes))
                    )
                    .toList();
                if (changed.equals(fields) == false) {
                    exec = new EvalExec(exec.source(), exec.child(), changed);
                }
            }
            if (exec instanceof FilterExec filterExec) {
                // Note that ST_CENTROID does not support shapes, but SpatialRelatesFunction does, so when we extend the centroid
                // to support shapes, we need to consider loading shape doc-values for both centroid and relates (ST_INTERSECTS)
                var condition = filterExec.condition()
                    .transformDown(BinarySpatialFunction.class, s -> withDocValues(s, foundAttributes))
                    .transformDown(BinarySpatialGeometryFunction.class, s -> withDocValues(s, foundAttributes))
                    .transformDown(SpatialDocValuesFunction.class, s -> withDocValues(s, foundAttributes));
                if (filterExec.condition().equals(condition) == false) {
                    exec = new FilterExec(filterExec.source(), filterExec.child(), condition);
                }
            }
            if (exec instanceof FieldExtractExec fieldExtractExec) {
                // Tell the field extractor that it should extract the field from doc-values instead of source values
                var attributesToExtract = fieldExtractExec.attributesToExtract();
                Set<Attribute> docValuesAttributes = new HashSet<>();
                for (Attribute found : foundAttributes) {
                    if (attributesToExtract.contains(found)) {
                        docValuesAttributes.add(found);
                    }
                }
                if (docValuesAttributes.isEmpty() == false) {
                    exec = fieldExtractExec.withDocValuesAttributes(docValuesAttributes);
                }
            }
            if (exec instanceof TopNExec topNExec) {
                exec = topNExec.withDocValuesAttributes(new HashSet<>(foundAttributes));
            }
            if (exec instanceof TopNByExec topNExec) {
                exec = topNExec.withDocValuesAttributes(new HashSet<>(foundAttributes));
            }
            return exec;
        });
    }

    private Set<FieldAttribute> findAttributesFromAggregatesAndEvals(UnaryExec exec, LocalPhysicalOptimizerContext ctx) {
        var foundAttributes = new HashSet<FieldAttribute>();
        // Search for STATS with spatial aggregations (shapes not allowed here; handled by SpatialShapeBoundsExtraction)
        exec.forEachDown(AggregateExec.class, agg -> {
            for (NamedExpression aggExpr : agg.aggregates()) {
                if (aggExpr instanceof Alias as && as.child() instanceof SpatialAggregateFunction af) {
                    logger.debug("Checking spatial aggregation [{}] for applicable attributes", af);
                    if (af.field() instanceof FieldAttribute fieldAttribute
                        && allowedForDocValues(fieldAttribute, ctx.searchStats(), agg, foundAttributes, false)) {
                        foundAttributes.add(fieldAttribute);
                        logger.debug(
                            "Found attribute [{}] in spatial aggregation [{}] for doc-values extraction consideration",
                            fieldAttribute,
                            af
                        );
                    }
                }
            }
        });
        // Search in EVALs for functions that can take doc values, such as ST_GEOHASH, ST_NPOINTS, ST_SIMPLIFY and ST_BUFFER.
        // Shapes are allowed here when the field supports geometry reconstruction from doc-values. Only a field the EVAL reads
        // from its input is extracted beside it; an expression can read other fields, such as the child fields a NESTED_ANY
        // predicate loads from the nested documents itself.
        exec.forEachDown(EvalExec.class, evalExec -> {
            AttributeSet read = evalExec.references();
            for (Alias field : evalExec.fields()) {
                field.forEachDown(SpatialDocValuesFunction.class, spatialFunction -> {
                    logger.debug("Checking spatial function [{}] for applicable attributes", spatialFunction);
                    if (spatialFunction.spatialField() instanceof FieldAttribute fieldAttribute
                        && read.contains(fieldAttribute)
                        && spatialFunction.prefersDocValuesExtraction()
                        && allowedForDocValues(fieldAttribute, ctx.searchStats(), exec, foundAttributes, true)) {
                        foundAttributes.add(fieldAttribute);
                        logger.debug(
                            "Found attribute [{}] in spatial function [{}] for doc-values extraction consideration",
                            fieldAttribute,
                            spatialFunction
                        );
                    }
                });
                field.forEachDown(BinarySpatialGeometryFunction.class, spatialFunction -> {
                    if (spatialFunction.left() instanceof FieldAttribute leftField
                        && read.contains(leftField)
                        && allowedForDocValues(leftField, ctx.searchStats(), exec, foundAttributes, false)) {
                        foundAttributes.add(leftField);
                    }
                    if (spatialFunction.right() instanceof FieldAttribute rightField
                        && read.contains(rightField)
                        && allowedForDocValues(rightField, ctx.searchStats(), exec, foundAttributes, false)) {
                        foundAttributes.add(rightField);
                    }
                });
            }
        });
        // Remove any fields that will be returned to the coordinator, since we must use source for those
        exec.output().forEach(attribute -> {
            if (attribute instanceof FieldAttribute fieldAttribute) {
                // Any field that will be returned to the coordinator cannot be loaded from doc-values
                if (foundAttributes.contains(fieldAttribute)) {
                    foundAttributes.remove(fieldAttribute);
                    logger.debug("Removed output table attribute [{}] from doc-values extraction consideration", fieldAttribute);
                }
            }
        });
        // Remove any fields that appear in EVAL or WHERE expressions that cannot handle doc-values.
        // Functions like TO_STRING expect a BytesRefBlock (WKB from source) but would receive a LongBlock
        // (doc-values encoding) after the optimization — causing a ClassCastException at runtime.
        // Spatial functions that support doc-values (SpatialDocValuesFunction, BinarySpatialFunction,
        // BinarySpatialGeometryFunction) safely consume their spatial field as a Long, so we skip those.
        exec.forEachDown(EvalExec.class, evalExec -> {
            for (Alias alias : evalExec.fields()) {
                foundAttributes.removeAll(findUnsafeDocValuesRefs(alias.child(), foundAttributes));
            }
        });
        exec.forEachDown(FilterExec.class, filterExec -> {
            foundAttributes.removeAll(findUnsafeDocValuesRefs(filterExec.condition(), foundAttributes));
        });
        return foundAttributes;
    }

    /**
     * Returns the subset of {@code candidates} that are referenced in {@code expr} in a context that
     * cannot handle doc-values ({@code LongBlock}) inputs.
     * <p>
     * Spatial functions that support doc-values — {@link SpatialDocValuesFunction},
     * {@link BinarySpatialFunction}, and {@link BinarySpatialGeometryFunction} — safely consume their
     * spatial field argument as a {@code Long}, so those references are not considered unsafe. Any other
     * occurrence of a candidate {@link FieldAttribute} (for example, inside {@code TO_STRING}) is
     * considered unsafe because the evaluator expects a {@code BytesRefBlock} (WKB) rather than the
     * {@code LongBlock} produced by doc-values extraction.
     */
    private Set<FieldAttribute> findUnsafeDocValuesRefs(Expression expr, Set<FieldAttribute> candidates) {
        if (candidates.isEmpty()) {
            return Set.of();
        }
        Set<FieldAttribute> unsafe = new HashSet<>();
        collectUnsafeDocValuesRefs(expr, candidates, unsafe);
        return unsafe;
    }

    private void collectUnsafeDocValuesRefs(Expression expr, Set<FieldAttribute> candidates, Set<FieldAttribute> unsafe) {
        if (expr instanceof FieldAttribute fa && candidates.contains(fa)) {
            // This field is referenced outside any doc-values-safe spatial function.
            unsafe.add(fa);
            return;
        }
        if (expr instanceof SpatialDocValuesFunction sdf) {
            // The spatial field is safely consumed by this function via withDocValues(); skip it.
            // Traverse all other children (e.g. literal zoom-level parameters) normally.
            Expression spatialField = sdf.spatialField();
            boolean spatialFieldIsCandidate = foundField(spatialField, candidates);
            for (Expression child : sdf.children()) {
                if (spatialFieldIsCandidate && child == spatialField) {
                    continue; // Safely consumed by the spatial function
                }
                collectUnsafeDocValuesRefs(child, candidates, unsafe);
            }
            return;
        }
        if (expr instanceof BinarySpatialFunction bf) {
            // left() and right() FieldAttributes in candidates are safely consumed via withDocValues()
            if (foundField(bf.left(), candidates) == false) {
                collectUnsafeDocValuesRefs(bf.left(), candidates, unsafe);
            }
            if (foundField(bf.right(), candidates) == false) {
                collectUnsafeDocValuesRefs(bf.right(), candidates, unsafe);
            }
            return;
        }
        if (expr instanceof BinarySpatialGeometryFunction bf) {
            // left() and right() FieldAttributes in candidates are safely consumed via withDocValues()
            if (foundField(bf.left(), candidates) == false) {
                collectUnsafeDocValuesRefs(bf.left(), candidates, unsafe);
            }
            if (foundField(bf.right(), candidates) == false) {
                collectUnsafeDocValuesRefs(bf.right(), candidates, unsafe);
            }
            return;
        }
        // For all other expressions, recursively check all children
        for (Expression child : expr.children()) {
            collectUnsafeDocValuesRefs(child, candidates, unsafe);
        }
    }

    private BinarySpatialFunction withDocValues(BinarySpatialFunction spatial, Set<FieldAttribute> foundAttributes) {
        // Only update the docValues flags if the field is found in the attributes
        boolean foundLeft = foundPointField(spatial.left(), foundAttributes);
        boolean foundRight = foundPointField(spatial.right(), foundAttributes);
        return foundLeft || foundRight ? spatial.withDocValues(foundLeft, foundRight) : spatial;
    }

    private BinarySpatialGeometryFunction withDocValues(BinarySpatialGeometryFunction spatial, Set<FieldAttribute> foundAttributes) {
        boolean foundLeft = foundPointField(spatial.left(), foundAttributes);
        boolean foundRight = foundPointField(spatial.right(), foundAttributes);
        return foundLeft || foundRight ? spatial.withDocValues(foundLeft, foundRight) : spatial;
    }

    private SpatialDocValuesFunction withDocValues(SpatialDocValuesFunction spatial, Set<FieldAttribute> foundAttributes) {
        // Only update the docValues flags if the field is found in the attributes
        boolean found = foundPointField(spatial.spatialField(), foundAttributes);
        return found ? spatial.withDocValues(found) : spatial;
    }

    /**
     * Only point fields change their block type when loaded from doc-values (encoded longs instead of WKB), so only
     * functions consuming point fields need their doc-values flag set. Shape fields reconstructed from doc-values are
     * still loaded as WKB, which the functions already read as if loaded from source.
     */
    private boolean foundPointField(Expression expression, Set<FieldAttribute> foundAttributes) {
        return foundField(expression, foundAttributes) && DataType.isSpatialPoint(expression.dataType());
    }

    private boolean hasFieldAttribute(BinarySpatialFunction spatial, Set<FieldAttribute> foundAttributes) {
        return foundField(spatial.left(), foundAttributes) || foundField(spatial.right(), foundAttributes);
    }

    private boolean foundField(Expression expression, Set<FieldAttribute> foundAttributes) {
        return expression instanceof FieldAttribute field && foundAttributes.contains(field);
    }

    /**
     * This function disallows the use of more than one field for doc-values extraction in the same spatial relation function.
     * This is because comparing two doc-values fields is not supported in the current implementation.
     * For point geometries, doc-values are always allowed. For shape geometries (geo_shape, cartesian_shape),
     * doc-values are only allowed when {@code allowShapes} is true and the field's index supports geometry
     * reconstruction from doc-values (V2 format).
     */
    private boolean allowedForDocValues(
        FieldAttribute fieldAttribute,
        SearchStats stats,
        UnaryExec exec,
        Set<FieldAttribute> foundAttributes,
        boolean allowShapes
    ) {
        logger.debug("Considering [{}]", fieldAttribute);
        if (stats.hasDocValues(fieldAttribute.fieldName()) == false) {
            return false;
        }
        if (fieldAttribute.dataType() == DataType.GEO_SHAPE || fieldAttribute.dataType() == DataType.CARTESIAN_SHAPE) {
            if (allowShapes == false || stats.supportsGeometryDocValueReconstruction(fieldAttribute.fieldName()) == false) {
                logger.debug("Attribute [{}] does not support geometry reconstruction from doc-values", fieldAttribute);
                return false;
            }
        }
        var candidateDocValuesAttributes = new HashSet<>(foundAttributes);
        candidateDocValuesAttributes.add(fieldAttribute);
        var spatialRelatesAttributes = new HashSet<FieldAttribute>();
        exec.forEachExpressionDown(SpatialRelatesFunction.class, relatesFunction -> {
            candidateDocValuesAttributes.forEach(candidate -> {
                if (hasFieldAttribute(relatesFunction, Set.of(candidate))) {
                    spatialRelatesAttributes.add(candidate);
                }
            });
        });
        // Disallow more than one spatial field to be extracted using doc-values (for now)
        return spatialRelatesAttributes.size() < 2;
    }
}
