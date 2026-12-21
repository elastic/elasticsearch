/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.physical.local;

import org.elasticsearch.geometry.Geometry;
import org.elasticsearch.geometry.Point;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.AttributeMap;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.MetadataAttribute;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.Foldables;
import org.elasticsearch.xpack.esql.expression.Order;
import org.elasticsearch.xpack.esql.expression.function.scalar.spatial.BinarySpatialFunction;
import org.elasticsearch.xpack.esql.expression.function.scalar.spatial.SpatialRelatesUtils;
import org.elasticsearch.xpack.esql.expression.function.scalar.spatial.StDistance;
import org.elasticsearch.xpack.esql.optimizer.LocalPhysicalOptimizerContext;
import org.elasticsearch.xpack.esql.optimizer.PhysicalOptimizerRules;
import org.elasticsearch.xpack.esql.plan.physical.EsQueryExec;
import org.elasticsearch.xpack.esql.plan.physical.EvalExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.plan.physical.TopNExec;
import org.elasticsearch.xpack.esql.planner.PlannerSettings;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.function.BiFunction;

/**
 * We handle four main scenarios here:
 * <ol>
 *     <li>
 *         Queries like `FROM index | SORT field` will be pushed to the source if the field is an indexed field.
 *     </li>
 *     <li>
 *         Queries like `FROM index | EVAL ref = ... | SORT ref` will be pushed to the source if the reference function is pushable,
 *         which can happen under two conditions:
 *         <ul>
 *             <li>
 *                 The reference refers linearly to an indexed field.
 *                 For example: `FROM index | EVAL ref = field | SORT ref`
 *             </li>
 *             <li>
 *                 The reference refers to a distance function that refers to an indexed field and a constant expression.
 *                 For example `FROM index | EVAL distance = ST_DISTANCE(field, POINT(0, 0)) | SORT distance`.
 *                 As with the previous condition, both the attribute and the constant can be further aliased.
 *             </li>
 *         </ul>
 *     </li>
 *     <li>
 *         Queries like `FROM index | EVAL ref = ... | SORT field, ref` where only the first sort keys can be pushed, as above,
 *         push those keys and the limit to the source and keep the TopN, which sorts by all the keys. The source also returns
 *         the documents that tie with the last of its top N on the pushed keys (see {@link EsQueryExec#keepSortTies()}),
 *         because the TopN orders the documents that tie on the pushed keys by its other keys, so any of them can be part of
 *         the result.
 *     </li>
 *     <li>
 *         Queries like `FROM index | SORT field, other` where `other` is a field that Lucene can not sort on, such as a text
 *         field with no keyword subfield, are handled the same way: the first keys and the limit are pushed, the source
 *         keeps the ties and the TopN stays.
 *     </li>
 * </ol>
 */
public class PushTopNToSource extends PhysicalOptimizerRules.ParameterizedOptimizerRule<TopNExec, LocalPhysicalOptimizerContext> {

    @Override
    protected PhysicalPlan rule(TopNExec topNExec, LocalPhysicalOptimizerContext ctx) {
        Pushable pushable = evaluatePushable(
            ctx.plannerSettings(),
            ctx.foldCtx(),
            topNExec,
            LucenePushdownPredicates.from(ctx.searchStats(), ctx.flags()),
            resolveMaxKeywordSortFields(ctx)
        );
        return pushable.rewrite(topNExec);
    }

    /**
     * Multiple scenarios for pushing down TopN to Lucene source. Each involve checking a combination of conditions and then
     * performing an associated rewrite specific to that scenario. This interface should be extended by each scenario, and
     * include the appropriate rewrite logic.
     */
    interface Pushable {
        PhysicalPlan rewrite(TopNExec topNExec);
    }

    private static final Pushable NO_OP = new NoOpPushable();

    record NoOpPushable() implements Pushable {
        public PhysicalPlan rewrite(TopNExec topNExec) {
            return topNExec;
        }
    }

    record PushableQueryExec(EsQueryExec queryExec) implements Pushable {
        public PhysicalPlan rewrite(TopNExec topNExec) {
            var sorts = buildFieldSorts(topNExec.order());
            var limit = topNExec.limit();
            return queryExec.withSorts(sorts).withLimit(limit);
        }
    }

    record PushableGeoDistance(FieldAttribute fieldAttribute, Order order, Point point) {
        private EsQueryExec.Sort sort() {
            return new EsQueryExec.GeoDistanceSort(fieldAttribute.exactAttribute(), order.direction(), point.getLat(), point.getLon());
        }

        private static PushableGeoDistance from(FoldContext ctx, StDistance distance, Order order) {
            if (distance.left() instanceof Attribute attr && distance.right().foldable()) {
                return from(ctx, attr, distance.right(), order);
            } else if (distance.right() instanceof Attribute attr && distance.left().foldable()) {
                return from(ctx, attr, distance.left(), order);
            }
            return null;
        }

        private static PushableGeoDistance from(FoldContext ctx, Attribute attr, Expression foldable, Order order) {
            if (attr instanceof FieldAttribute fieldAttribute) {
                Geometry geometry = SpatialRelatesUtils.makeGeometryFromLiteral(ctx, foldable);
                if (geometry instanceof Point point) {
                    return new PushableGeoDistance(fieldAttribute, order, point);
                }
            }
            return null;
        }
    }

    record PushableCompoundExec(EvalExec evalExec, EsQueryExec queryExec, List<EsQueryExec.Sort> pushableSorts) implements Pushable {
        public PhysicalPlan rewrite(TopNExec topNExec) {
            // We need to keep the EVAL in place because the coordinator will have its own TopNExec so we need to keep the distance
            return evalExec.replaceChild(queryExec.withSorts(pushableSorts).withLimit(topNExec.limit()));
        }
    }

    /**
     * Only the first sort keys are pushed, so the source returns its top N on them plus the documents that tie with the
     * last of them, and the TopN stays to sort by all the keys.
     */
    record PushablePrefixExec(EvalExec evalExec, EsQueryExec queryExec, List<EsQueryExec.Sort> pushableSorts) implements Pushable {
        public PhysicalPlan rewrite(TopNExec topNExec) {
            return topNExec.replaceChild(evalExec.replaceChild(queryExec.withSortPrefix(pushableSorts).withLimit(topNExec.limit())));
        }
    }

    /**
     * As {@link PushablePrefixExec}, for a TopN directly over the source: one of its sort keys is a field that Lucene
     * can not sort on.
     */
    record PushableSourcePrefixExec(EsQueryExec queryExec, List<EsQueryExec.Sort> pushableSorts) implements Pushable {
        public PhysicalPlan rewrite(TopNExec topNExec) {
            return topNExec.replaceChild(queryExec.withSortPrefix(pushableSorts).withLimit(topNExec.limit()));
        }
    }

    private static Pushable evaluatePushable(
        PlannerSettings plannerSettings,
        FoldContext ctx,
        TopNExec topNExec,
        LucenePushdownPredicates lucenePushdownPredicates,
        int maxKeywordSortFields
    ) {
        PhysicalPlan child = topNExec.child();
        if (child instanceof EsQueryExec queryExec
            && queryExec.canPushSorts()
            && canPushDownOrders(topNExec.order(), lucenePushdownPredicates)
            && canPushLimit(topNExec, plannerSettings)
            && tooManyKeywordSortFields(topNExec.order(), maxKeywordSortFields) == false) {
            // With the simplest case of `FROM index | SORT ...` we only allow pushing down if the sort is on a field
            return new PushableQueryExec(queryExec);
        }
        if (child instanceof EsQueryExec queryExec && queryExec.canPushSorts() && canPushLimit(topNExec, plannerSettings)) {
            // `FROM index | SORT field, other` where only the first sort keys are fields that Lucene can sort on. The source
            // sorts on those and keeps the ties, and the TopN stays to sort by all the keys, as with an EVAL below.
            List<EsQueryExec.Sort> pushableSorts = new ArrayList<>();
            for (Order order : topNExec.order()) {
                if (lucenePushdownPredicates.isPushableFieldAttribute(order.child()) == false) {
                    break;
                }
                pushableSorts.add(
                    new EsQueryExec.FieldSort(((FieldAttribute) order.child()).exactAttribute(), order.direction(), order.nullsPosition())
                );
            }
            // If every key is a pushable field then the sort was not pushed as a whole for some other reason, and that
            // reason holds for its first keys too.
            if (pushableSorts.size() < topNExec.order().size()
                && tooManyKeywordFieldSorts(pushableSorts, maxKeywordSortFields) == false
                && canPushSortPrefix(queryExec, pushableSorts)) {
                return new PushableSourcePrefixExec(queryExec, pushableSorts);
            }
            return NO_OP;
        }
        if (child instanceof EvalExec evalExec
            && evalExec.child() instanceof EsQueryExec queryExec
            && queryExec.canPushSorts()
            && canPushLimit(topNExec, plannerSettings)) {
            // When we have an EVAL between the FROM and the SORT, we consider pushing down if the sort is on a field and/or
            // a distance function defined in the EVAL. We also move the EVAL to after the SORT.
            List<Order> orders = topNExec.order();
            List<Alias> fields = evalExec.fields();
            LinkedHashMap<NameId, StDistance> distances = new LinkedHashMap<>();
            AttributeMap.Builder<Attribute> aliasReplacedByBuilder = AttributeMap.builder();
            fields.forEach(alias -> {
                // TODO: can we support CARTESIAN also?
                if (alias.child() instanceof StDistance distance && distance.crsType() == BinarySpatialFunction.SpatialCrsType.GEO) {
                    distances.put(alias.id(), distance);
                } else if (alias.child() instanceof Attribute attr) {
                    aliasReplacedByBuilder.put(alias.toAttribute(), attr.toAttribute());
                }
            });
            AttributeMap<Attribute> aliasReplacedBy = aliasReplacedByBuilder.build();

            List<EsQueryExec.Sort> pushableSorts = new ArrayList<>();
            for (Order order : orders) {
                if (lucenePushdownPredicates.isPushableFieldAttribute(order.child())) {
                    pushableSorts.add(
                        new EsQueryExec.FieldSort(
                            ((FieldAttribute) order.child()).exactAttribute(),
                            order.direction(),
                            order.nullsPosition()
                        )
                    );
                } else if (MetadataAttribute.isScoreAttribute(order.child())) {
                    pushableSorts.add(new EsQueryExec.ScoreSort(order.direction()));
                } else if (order.child() instanceof ReferenceAttribute referenceAttribute) {
                    Attribute resolvedAttribute = aliasReplacedBy.resolve(referenceAttribute, referenceAttribute);
                    if (distances.containsKey(resolvedAttribute.id())) {
                        StDistance distance = distances.get(resolvedAttribute.id());
                        StDistance d = (StDistance) distance.transformDown(ReferenceAttribute.class, r -> aliasReplacedBy.resolve(r, r));
                        PushableGeoDistance pushableGeoDistance = PushableGeoDistance.from(ctx, d, order);
                        if (pushableGeoDistance != null) {
                            pushableSorts.add(pushableGeoDistance.sort());
                        } else {
                            // As soon as we see a non-pushable sort, we know we need a final SORT command
                            break;
                        }
                    } else if (aliasReplacedBy.resolve(referenceAttribute, referenceAttribute) instanceof FieldAttribute fieldAttribute
                        && lucenePushdownPredicates.isPushableFieldAttribute(fieldAttribute)) {
                            // If the SORT refers to a reference to a pushable field, we can push it down
                            pushableSorts.add(
                                new EsQueryExec.FieldSort(fieldAttribute.exactAttribute(), order.direction(), order.nullsPosition())
                            );
                        } else {
                            // If the SORT refers to a non-pushable reference function, the EVAL must remain before the SORT,
                            // and we can no longer push down anything
                            break;
                        }
                } else {
                    // As soon as we see a non-pushable sort, we know we need a final SORT command
                    break;
                }
            }
            if (tooManyKeywordFieldSorts(pushableSorts, maxKeywordSortFields)) {
                return NO_OP;
            }
            if (pushableSorts.size() == orders.size()) {
                return new PushableCompoundExec(evalExec, queryExec, pushableSorts);
            }
            // Only the first sort keys are pushable. Lucene's own top N on them would cut the documents that tie with its last
            // one at the limit, though the remaining keys could rank any of them into the top N (e.g. a non-pushable trailing
            // key such as `SORT score, ABS(x) | LIMIT n`). So the source has to return those ties too, and the TopN stays in
            // the plan to sort by all the keys.
            if (canPushSortPrefix(queryExec, pushableSorts)) {
                return new PushablePrefixExec(evalExec, queryExec, pushableSorts);
            }
        }
        return NO_OP;
    }

    /**
     * Whether the first sort keys of a TopN can be pushed to the source on their own, with the rest left to the TopN.
     */
    private static boolean canPushSortPrefix(EsQueryExec queryExec, List<EsQueryExec.Sort> pushableSorts) {
        if (pushableSorts.isEmpty()) {
            return false;
        }
        // The TopN stays in the plan, so this rule sees it again with the sorts it has already pushed
        if (queryExec.sorts() != null && queryExec.sorts().isEmpty() == false) {
            return false;
        }
        // The source keeps the score of a document as one more sort key next to its doc id, and no two documents tie on those
        if (queryExec.hasScoring()) {
            return false;
        }
        for (EsQueryExec.Sort sort : pushableSorts) {
            if (sort instanceof EsQueryExec.ScoreSort) {
                return false;
            }
        }
        return true;
    }

    private static boolean canPushDownOrders(List<Order> orders, LucenePushdownPredicates lucenePushdownPredicates) {
        // allow only exact FieldAttributes (no expressions) for sorting
        BiFunction<Expression, LucenePushdownPredicates, Boolean> isSortableAttribute = (exp, lpp) -> lpp.isPushableFieldAttribute(exp)
            // TODO: https://github.com/elastic/elasticsearch/issues/120219
            || MetadataAttribute.isScoreAttribute(exp);
        return orders.stream().allMatch(o -> isSortableAttribute.apply(o.child(), lucenePushdownPredicates));
    }

    private static boolean canPushLimit(TopNExec topn, PlannerSettings plannerSettings) {
        return Foldables.limitValue(topn.limit(), topn.sourceText()) <= plannerSettings.luceneTopNLimit();
    }

    private static List<EsQueryExec.Sort> buildFieldSorts(List<Order> orders) {
        List<EsQueryExec.Sort> sorts = new ArrayList<>(orders.size());
        for (Order o : orders) {
            if (o.child() instanceof FieldAttribute fa) {
                sorts.add(new EsQueryExec.FieldSort(fa.exactAttribute(), o.direction(), o.nullsPosition()));
            } else if (MetadataAttribute.isScoreAttribute(o.child())) {
                sorts.add(new EsQueryExec.ScoreSort(o.direction()));
            } else {
                assert false : "unexpected ordering on expression type " + o.child().getClass();
            }
        }
        return sorts;
    }

    /**
     * Resolves the effective maximum number of keyword sort fields for Lucene pushdown.
     * The query-level pragma takes precedence when set to a non-negative value;
     * otherwise the cluster-level planner setting is used.
     */
    private static int resolveMaxKeywordSortFields(LocalPhysicalOptimizerContext ctx) {
        int pragmaValue = ctx.configuration().pragmas().maxKeywordSortFields();
        return pragmaValue >= 0 ? pragmaValue : ctx.plannerSettings().maxKeywordSortFields();
    }

    /**
     * Returns {@code true} if the number of keyword {@link FieldAttribute} sort fields in the given orders
     * exceeds {@code maxKeywordSortFields}. Used on the simple pushdown path where orders reference
     * field attributes directly.
     */
    private static boolean tooManyKeywordSortFields(List<Order> orders, int maxKeywordSortFields) {
        int count = 0;
        for (Order order : orders) {
            if (order.child() instanceof FieldAttribute fa && fa.dataType() == DataType.KEYWORD) {
                if (++count > maxKeywordSortFields) {
                    return true;
                }
            }
        }
        return false;
    }

    /**
     * Returns {@code true} if the number of keyword {@link EsQueryExec.FieldSort} entries in the given sorts
     * exceeds {@code maxKeywordSortFields}. Used on the compound pushdown path.
     */
    private static boolean tooManyKeywordFieldSorts(List<EsQueryExec.Sort> sorts, int maxKeywordSortFields) {
        int count = 0;
        for (EsQueryExec.Sort sort : sorts) {
            if (sort instanceof EsQueryExec.FieldSort fs && fs.resulType() == DataType.KEYWORD) {
                if (++count > maxKeywordSortFields) {
                    return true;
                }
            }
        }
        return false;
    }

}
