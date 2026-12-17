/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.physical.local;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.xpack.esql.capabilities.TranslationAware.FinishedTranslatable;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.AttributeMap;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.expression.predicate.operator.comparison.BinaryComparison;
import org.elasticsearch.xpack.esql.core.querydsl.query.Query;
import org.elasticsearch.xpack.esql.core.util.CollectionUtils;
import org.elasticsearch.xpack.esql.core.util.Queries;
import org.elasticsearch.xpack.esql.datasources.FilterEvaluationOrderEstimator;
import org.elasticsearch.xpack.esql.datasources.FormatReaderRegistry;
import org.elasticsearch.xpack.esql.datasources.PhysicalNames;
import org.elasticsearch.xpack.esql.datasources.pushdown.PatternPrefixBound;
import org.elasticsearch.xpack.esql.datasources.spi.ErrorPolicy;
import org.elasticsearch.xpack.esql.datasources.spi.FilterPushdownSupport;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.NestedPredicateFilter;
import org.elasticsearch.xpack.esql.expression.function.scalar.multivalue.MvInRange;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.NestedPredicate;
import org.elasticsearch.xpack.esql.expression.predicate.Predicates;
import org.elasticsearch.xpack.esql.expression.predicate.Range;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.EsqlBinaryComparison;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThan;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThanOrEqual;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.LessThan;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.LessThanOrEqual;
import org.elasticsearch.xpack.esql.optimizer.LocalPhysicalOptimizerContext;
import org.elasticsearch.xpack.esql.optimizer.PhysicalOptimizerRules;
import org.elasticsearch.xpack.esql.plan.physical.EsQueryExec;
import org.elasticsearch.xpack.esql.plan.physical.EvalExec;
import org.elasticsearch.xpack.esql.plan.physical.ExternalSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.FilterExec;
import org.elasticsearch.xpack.esql.plan.physical.ParameterizedQueryExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.plan.physical.ProjectExec;
import org.elasticsearch.xpack.esql.querydsl.query.BestEffortQueryBuilder;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static java.util.Arrays.asList;
import static org.elasticsearch.xpack.esql.capabilities.TranslationAware.translatable;
import static org.elasticsearch.xpack.esql.expression.predicate.Predicates.splitAnd;
import static org.elasticsearch.xpack.esql.planner.TranslatorHandler.TRANSLATOR_HANDLER;

public class PushFiltersToSource extends PhysicalOptimizerRules.ParameterizedOptimizerRule<FilterExec, LocalPhysicalOptimizerContext> {

    @Override
    protected PhysicalPlan rule(FilterExec filterExec, LocalPhysicalOptimizerContext ctx) {
        PhysicalPlan plan = filterExec;
        if (filterExec.child() instanceof EsQueryExec queryExec) {
            plan = planFilterExec(filterExec, queryExec, ctx);
        } else if (filterExec.child() instanceof EvalExec evalExec && evalExec.child() instanceof EsQueryExec queryExec) {
            plan = planFilterExec(filterExec, evalExec, queryExec, ctx);
        } else if (filterExec.child() instanceof ExternalSourceExec externalExec) {
            plan = planFilterExecForExternalSource(filterExec, externalExec, ctx);
        } else if (filterExec.child() instanceof EvalExec evalExec && evalExec.child() instanceof ParameterizedQueryExec pqExec) {
            plan = planFilterExec(filterExec, evalExec, pqExec, ctx);
        } else if (filterExec.child() instanceof ParameterizedQueryExec pqExec) {
            plan = planFilterExec(filterExec, pqExec, ctx);
        }
        return plan;
    }

    private static PhysicalPlan planFilterExec(FilterExec filterExec, EsQueryExec queryExec, LocalPhysicalOptimizerContext ctx) {
        LucenePushdownPredicates pushdownPredicates = LucenePushdownPredicates.from(ctx.searchStats(), ctx.flags());
        PushdownClassification classified = classifyFilters(
            filterExec.condition(),
            pushdownPredicates,
            AttributeMap.emptyAttributeMap(),
            pushdownPredicates.bestEffort()
        );
        return rewrite(pushdownPredicates, filterExec, queryExec, classified, List.of());
    }

    private static PhysicalPlan planFilterExec(
        FilterExec filterExec,
        EvalExec evalExec,
        EsQueryExec queryExec,
        LocalPhysicalOptimizerContext ctx
    ) {
        LucenePushdownPredicates pushdownPredicates = LucenePushdownPredicates.from(ctx.searchStats(), ctx.flags());
        AttributeMap<Attribute> aliasReplacedBy = getAliasReplacedBy(evalExec);
        PushdownClassification classified = classifyFilters(
            filterExec.condition(),
            pushdownPredicates,
            aliasReplacedBy,
            pushdownPredicates.bestEffort()
        );
        classified.pushable.replaceAll(e -> e.transformDown(ReferenceAttribute.class, r -> aliasReplacedBy.resolve(r, r)));
        return rewrite(pushdownPredicates, filterExec, queryExec, classified, evalExec.fields());
    }

    static AttributeMap<Attribute> getAliasReplacedBy(EvalExec evalExec) {
        AttributeMap.Builder<Attribute> aliasReplacedByBuilder = AttributeMap.builder();
        evalExec.fields().forEach(alias -> {
            if (alias.child() instanceof Attribute attr) {
                aliasReplacedByBuilder.put(alias.toAttribute(), attr);
            }
        });
        return aliasReplacedByBuilder.build();
    }

    static AttributeMap<Attribute> getAliasReplacedBy(ProjectExec projectExec) {
        AttributeMap.Builder<Attribute> aliasReplacedByBuilder = AttributeMap.builder();
        for (NamedExpression ne : projectExec.projections()) {
            if (ne instanceof Alias alias && alias.child() instanceof Attribute attr) {
                aliasReplacedByBuilder.put(alias.toAttribute(), attr);
            }
        }
        return aliasReplacedByBuilder.build();
    }

    private static PhysicalPlan rewrite(
        LucenePushdownPredicates pushdownPredicates,
        FilterExec filterExec,
        EsQueryExec queryExec,
        PushdownClassification classified,
        List<Alias> evalFields
    ) {
        List<Expression> nonPushable = classified.nonPushable;
        // Combine GT, GTE, LT and LTE in pushable to Range if possible
        List<Expression> newPushable = combineEligiblePushableToRange(classified.pushable);
        if (newPushable.size() > 0 || classified.bestEffort.isEmpty() == false) { // update the executable with pushable conditions
            List<QueryBuilder> queries = new ArrayList<>();
            queries.add(queryExec.query());
            if (newPushable.isEmpty() == false) {
                Query queryDSL = TRANSLATOR_HANDLER.asQuery(pushdownPredicates, Predicates.combineAnd(newPushable));
                queries.add(queryDSL.toQueryBuilder());
            }
            queries.addAll(classified.bestEffort);
            Queries.Clause combiningQueryClauseType = queryExec.hasScoring() ? Queries.Clause.MUST : Queries.Clause.FILTER;
            var query = Queries.combine(combiningQueryClauseType, queries);
            queryExec = queryExec.passIdentityTo(
                new EsQueryExec(
                    queryExec.source(),
                    queryExec.indexPattern(),
                    queryExec.indexMode(),
                    queryExec.output(),
                    queryExec.limit(),
                    queryExec.sorts(),
                    queryExec.estimatedRowSize(),
                    List.of(new EsQueryExec.QueryBuilderAndTags(query, List.of()))
                )
            );
            // If the eval contains other aliases, not just field attributes, we need to keep them in the plan
            PhysicalPlan plan = evalFields.isEmpty() ? queryExec : new EvalExec(filterExec.source(), queryExec, evalFields);
            if (nonPushable.size() > 0) {
                // update filter with remaining non-pushable conditions
                return new FilterExec(filterExec.source(), plan, Predicates.combineAnd(nonPushable));
            } else {
                // prune Filter entirely
                return plan;
            }
        } // else: nothing changes
        return filterExec;
    }

    private static List<Expression> combineEligiblePushableToRange(List<Expression> pushable) {
        List<EsqlBinaryComparison> bcs = new ArrayList<>();
        List<Range> ranges = new ArrayList<>();
        List<Expression> others = new ArrayList<>();
        boolean changed = false;

        pushable.forEach(e -> {
            if (e instanceof GreaterThan || e instanceof GreaterThanOrEqual || e instanceof LessThan || e instanceof LessThanOrEqual) {
                if (((EsqlBinaryComparison) e).right().foldable()) {
                    bcs.add((EsqlBinaryComparison) e);
                } else {
                    others.add(e);
                }
            } else {
                others.add(e);
            }
        });

        for (int i = 0, step = 1; i < bcs.size() - 1; i += step, step = 1) {
            BinaryComparison main = bcs.get(i);
            for (int j = i + 1; j < bcs.size(); j++) {
                BinaryComparison other = bcs.get(j);
                if (main.left().semanticEquals(other.left())) {
                    // >/>= AND </<=
                    if ((main instanceof GreaterThan || main instanceof GreaterThanOrEqual)
                        && (other instanceof LessThan || other instanceof LessThanOrEqual)) {
                        bcs.remove(j);
                        bcs.remove(i);

                        ranges.add(
                            new Range(
                                main.source(),
                                main.left(),
                                main.right(),
                                main instanceof GreaterThanOrEqual,
                                other.right(),
                                other instanceof LessThanOrEqual,
                                main.zoneId()
                            )
                        );

                        changed = true;
                        step = 0;
                        break;
                    }
                    // </<= AND >/>=
                    else if ((other instanceof GreaterThan || other instanceof GreaterThanOrEqual)
                        && (main instanceof LessThan || main instanceof LessThanOrEqual)) {
                            bcs.remove(j);
                            bcs.remove(i);

                            ranges.add(
                                new Range(
                                    main.source(),
                                    main.left(),
                                    other.right(),
                                    other instanceof GreaterThanOrEqual,
                                    main.right(),
                                    main instanceof LessThanOrEqual,
                                    main.zoneId()
                                )
                            );

                            changed = true;
                            step = 0;
                            break;
                        }
                }
            }
        }
        return changed ? CollectionUtils.combine(others, bcs, ranges) : pushable;
    }

    /**
     * Push filters to external source using the SPI-based FilterPushdownSupport.
     * <p>
     * Resolves pushdown support via {@link FormatReader#filterPushdownSupport()} through
     * the {@link FormatReaderRegistry}. The pushdown support converts ESQL expressions to
     * source-specific filters (e.g., ORC SearchArgument, Parquet FilterPredicate).
     * <p>
     * The pushed filter is stored as an opaque Object in {@link ExternalSourceExec#pushedFilter()}.
     * It is built locally during physical plan optimization and consumed by the operator factory
     * in the same JVM — it is never part of the wire protocol.
     *
     * @param filterExec the filter execution node
     * @param externalExec the external source execution node
     * @param ctx the optimizer context (provides registries for pushdown lookup)
     * @return the optimized plan
     */
    private static PhysicalPlan planFilterExecForExternalSource(
        FilterExec filterExec,
        ExternalSourceExec externalExec,
        LocalPhysicalOptimizerContext ctx
    ) {
        PhysicalPlan planned = pushFiltersToExternalSource(filterExec, externalExec, ctx);
        checkNestedPredicatesRun(filterExec, externalExec, planned, ctx);
        return planned;
    }

    /**
     * A bound {@code NESTED_ANY} over a dataset runs nowhere but in the reader, so one this {@code FilterExec} keeps because
     * the source did not take it, or one it drops without reaching a reader that runs it, is refused rather than left to
     * return every row. Only a {@code FilterExec} directly over the source is seen here, the one shape this rule plans.
     */
    private static void checkNestedPredicatesRun(
        FilterExec filterExec,
        ExternalSourceExec externalExec,
        PhysicalPlan planned,
        LocalPhysicalOptimizerContext ctx
    ) {
        List<Expression> nested = splitAnd(filterExec.condition()).stream()
            .filter(conjunct -> conjunct.anyMatch(NestedPredicate.class::isInstance))
            .toList();
        if (nested.isEmpty()) {
            return;
        }
        List<Expression> kept = planned instanceof FilterExec filter ? splitAnd(filter.condition()) : List.of();
        for (Expression conjunct : nested) {
            if (kept.contains(conjunct)) {
                throw new IllegalArgumentException(
                    "NESTED_ANY over ["
                        + pathOf(conjunct)
                        + "] cannot be pushed to the ["
                        + externalExec.sourceType()
                        + "] source: it runs nowhere else, so the whole predicate has to be one the source answers"
                );
            }
        }
        FormatReader formatReader = resolveFormatReader(externalExec.sourceType(), ctx);
        if (formatReader == null || formatReader.appliesNestedPredicates() == false) {
            throw new IllegalArgumentException(
                "the [" + externalExec.sourceType() + "] source does not run the predicates its pushdown took"
            );
        }
        // A filter does not carry a predicate it was not given, so the count has to reach the number dropped.
        if (nestedPredicateCount(plannedSource(planned)) < nested.size()) {
            throw new IllegalArgumentException(
                "the ["
                    + externalExec.sourceType()
                    + "] pushdown dropped NESTED_ANY over ["
                    + pathOf(nested.getFirst())
                    + "] from the plan without putting it on its filter"
            );
        }
    }

    @Nullable
    private static ExternalSourceExec plannedSource(PhysicalPlan planned) {
        if (planned instanceof ExternalSourceExec source) {
            return source;
        }
        return planned instanceof FilterExec filter && filter.child() instanceof ExternalSourceExec source ? source : null;
    }

    private static int nestedPredicateCount(@Nullable ExternalSourceExec source) {
        if (source != null && source.pushedFilter() instanceof NestedPredicateFilter nestedFilter) {
            return nestedFilter.nestedPredicateCount();
        }
        return 0;
    }

    private static String pathOf(Expression conjunct) {
        List<String> paths = new ArrayList<>(1);
        conjunct.forEachDown(NestedPredicate.class, predicate -> paths.add(predicate.path()));
        return paths.getFirst();
    }

    private static PhysicalPlan pushFiltersToExternalSource(
        FilterExec filterExec,
        ExternalSourceExec externalExec,
        LocalPhysicalOptimizerContext ctx
    ) {
        // If the external source already has a pushed filter, don't push again.
        // With RECHECK semantics the FilterExec remains in the plan for row-level
        // correctness, so the rule would see the same FilterExec -> ExternalSourceExec
        // pattern on every iteration. Without this guard, the optimizer loops until
        // the rule execution limit is reached.
        if (externalExec.pushedFilter() != null) {
            return filterExec;
        }

        FormatReader formatReader = resolveFormatReader(externalExec.sourceType(), ctx);
        FilterPushdownSupport pushdownSupport = formatReader != null ? formatReader.filterPushdownSupport() : null;
        if (pushdownSupport == null) {
            return filterExec;
        }

        // Withhold pushdown when the reader cannot honour skip_row on its filtered decode path: a reader whose
        // late materialization emits pages without the row-drop compaction would silently null the cell of a
        // coercion failure and keep the row -- null_field semantics for a skip_row read. Leaving the predicate in
        // the FilterExec above the source costs the row-group and page-index skipping but keeps results correct on
        // both counts: the filter still runs, and every batch goes through the decode path that drops rows.
        //
        // This must happen here, at the mint, rather than at the operator factory. The pushed filter is the only
        // signal the reader keys late materialization off, and by the time the factory sees the plan the FilterExec
        // for a Pushability.YES conjunct has already been dropped -- so the factory can neither suppress the filter
        // (rows would leak unfiltered) nor undo the late-mat decision it implies.
        if (formatReader.dropsRowsUnderPushedFilter() == false
            && externalExec.declaredReadSpec().dropsRowsOnCoercionFailure(ErrorPolicy.forReader(externalExec.config(), formatReader))) {
            return filterExec;
        }

        // Split filter condition by AND and reorder by estimated selectivity
        List<Expression> filters = splitAnd(filterExec.condition());

        // Conjuncts that reference partition columns are evaluated against the constant blocks
        // injected by VirtualColumnIterator (and used as L1 pruning hints in FileSplitProvider).
        // They must NOT be minted into the format-reader predicate: partition columns are path-derived
        // and absent from the file payload. A RECHECK conjunct (==, IN, range) would be re-corrected by
        // the retained FilterExec, but a YES-pushed conjunct (the LIKE family — see
        // ParquetFilterPushdownSupport) is dropped from the FilterExec entirely and never re-checked, so
        // every row survives and the query silently returns rows from every partition. Hold these
        // conjuncts in the FilterExec on every node. The names come from the serialized stamp via the
        // node-safe accessor — never the coordinator-only fileList, which is UNRESOLVED on a data node
        // (reading it there returned an empty set and pushed the partition conjunct: the bug this fixes).
        //
        // Conjuncts on a column that some file on this node stores at another type than the query's (a
        // union_by_name widening, e.g. int64 in one file and string in another reconciled to keyword) are
        // pushed AND kept. The reader still evaluates them exactly on the files that store the column at
        // the query's type, but on a widened file the cast runs above the reader (SchemaAdaptingIterator),
        // so the reader's evaluator sees the file's block type, cannot answer the predicate, and lets every
        // row through. A YES conjunct would then never be re-checked and the query would keep every row of
        // the widened file; retaining it in the FilterExec re-checks it on the cast page. RECHECK and NO
        // conjuncts already end up in the remainder, so this only adds the YES ones.
        Set<String> partitionColumnNames = externalExec.partitionColumnNames();
        Set<String> castColumnNames = externalExec.reconciliationCastColumnNames(referencedColumnNames(filters, partitionColumnNames));
        List<Expression> partitionConjuncts = new ArrayList<>();
        List<Expression> castConjuncts = new ArrayList<>();
        List<Expression> pushableCandidates = new ArrayList<>();
        if (partitionColumnNames.isEmpty() && castColumnNames.isEmpty()) {
            pushableCandidates = filters;
        } else {
            for (Expression filter : filters) {
                if (referencesAnyColumn(filter, partitionColumnNames)) {
                    partitionConjuncts.add(filter);
                } else {
                    pushableCandidates.add(filter);
                    if (referencesAnyColumn(filter, castColumnNames)) {
                        castConjuncts.add(filter);
                    }
                }
            }
        }

        var effectiveStats = externalExec.effectiveSplitStats();
        pushableCandidates = FilterEvaluationOrderEstimator.orderByEstimatedCost(pushableCandidates, effectiveStats);

        // A declared `path` rename lives in logical space in the plan, but the opaque per-format predicate the SPI
        // mints must reference the file's PHYSICAL columns. Physicalize only the conjuncts handed to the mint; map the
        // returned pushed/remainder expressions back to logical (via inverse, NameId-preserving) so the plan's FilterExec
        // and reconciliation stay logical. No-op when the dataset declares no rename.
        Map<String, String> renames = externalExec.declaredReadSpec().renames();
        Map<String, String> toLogical = PhysicalNames.inverse(renames);
        List<Expression> mintInput = PhysicalNames.translateExpressionNames(pushableCandidates, renames);
        // Invariant: no logical rename-source name may survive into the opaque predicate the reader receives. This is the
        // correctness-critical surface (a mistranslated pushed predicate silently drops/keeps the wrong rows), so make it
        // an explicit tripwire rather than trusting the translation blindly.
        assert PhysicalNames.noLogicalNamesRemain(
            mintInput.stream().flatMap(e -> e.references().stream()).map(Attribute::name).toList(),
            renames
        ) : "logical rename-source name leaked into the pushed filter: " + mintInput;

        // A prefix-bearing mv_like / mv_rlike has no statistics form, but the range it implies does: offer that range
        // beside it. Only top-level conjuncts get one -- under a NOT the implied superset would turn into an under-match.
        // The range is implied by its pattern, which stays wherever the SPI puts it, so it is never kept in the FilterExec.
        Set<Expression> derivedBounds = Collections.newSetFromMap(new IdentityHashMap<>());
        List<Expression> mintInputWithBounds = new ArrayList<>(mintInput.size());
        for (Expression conjunct : mintInput) {
            MvInRange bound = PatternPrefixBound.of(conjunct);
            if (bound != null) {
                derivedBounds.add(bound);
                mintInputWithBounds.add(bound);
            }
            mintInputWithBounds.add(conjunct);
        }

        // Use the SPI to push filters
        FilterPushdownSupport.PushdownResult result = pushableCandidates.isEmpty()
            ? FilterPushdownSupport.PushdownResult.none(List.of())
            : pushdownSupport.pushFilters(mintInputWithBounds);

        if (result.hasPushedFilter()) {
            // Create new ExternalSourceExec with the (physical) pushed filter and the pushed ESQL expressions in logical space
            ExternalSourceExec newExternalExec = externalExec.withPushedFilterAndExpressions(
                result.pushedFilter(),
                PhysicalNames.translateExpressionNames(result.pushedExpressions(), toLogical)
            );

            // Combine partition conjuncts (always kept) with the SPI's remainder (mapped back to logical), if any,
            // and the conjuncts over reconciliation-cast columns the SPI did not already hand back.
            List<Expression> remainder = new ArrayList<>(partitionConjuncts);
            if (result.hasRemainder()) {
                List<Expression> spiRemainder = result.remainder().stream().filter(e -> derivedBounds.contains(e) == false).toList();
                remainder.addAll(PhysicalNames.translateExpressionNames(spiRemainder, toLogical));
            }
            for (Expression castConjunct : castConjuncts) {
                if (remainder.contains(castConjunct) == false) {
                    remainder.add(castConjunct);
                }
            }
            if (remainder.isEmpty()) {
                return newExternalExec;
            }
            return new FilterExec(filterExec.source(), newExternalExec, Predicates.combineAnd(remainder));
        }

        // No pushable filters - return original plan
        return filterExec;
    }

    static boolean referencesAnyColumn(Expression expr, Set<String> columnNames) {
        return expr.references().stream().anyMatch(a -> columnNames.contains(a.name()));
    }

    /**
     * Names of the columns {@code filters} read, minus {@code excluded} (the partition columns, which are held back
     * on their own and are path-derived rather than file-typed). Bounds the per-split schema walk in
     * {@link ExternalSourceExec#reconciliationCastColumnNames} to the columns a conjunct can actually reference.
     */
    static Set<String> referencedColumnNames(List<Expression> filters, Set<String> excluded) {
        Set<String> names = new HashSet<>();
        for (Expression filter : filters) {
            for (Attribute attribute : filter.references()) {
                if (excluded.contains(attribute.name()) == false) {
                    names.add(attribute.name());
                }
            }
        }
        return names;
    }

    /**
     * Resolves the configured reader for the given format, or {@code null} when the rule has no way to look one up
     * (no external context, no registry, format unregistered). Callers read both
     * {@link FormatReader#filterPushdownSupport()} and {@link FormatReader#dropsRowsUnderPushedFilter()} off it, so
     * it returns the reader rather than the support object alone.
     * Keys on {@link org.elasticsearch.xpack.esql.plan.physical.ExternalSourceExec#sourceType()}, the same
     * origin as {@code InsertExternalFieldExtraction} / {@code PushStatsToExternalSource} — not a last-dot of
     * {@code sourcePath()}, which would mis-read a compressed text file as {@code gz}.
     */
    static FormatReader resolveFormatReader(String formatName, LocalPhysicalOptimizerContext ctx) {
        FormatReaderRegistry formatReaderRegistry = ctx == null || ctx.external() == null ? null : ctx.external().formatReaderRegistry();
        return formatReaderRegistry != null ? formatReaderRegistry.findByName(formatName) : null;
    }

    private static PhysicalPlan planFilterExec(FilterExec filterExec, ParameterizedQueryExec pqExec, LocalPhysicalOptimizerContext ctx) {
        LucenePushdownPredicates pushdownPredicates = LucenePushdownPredicates.from(ctx.searchStats(), ctx.flags());
        PushdownClassification classified = classifyFilters(filterExec.condition(), pushdownPredicates);
        return rewrite(pushdownPredicates, filterExec, pqExec, classified.pushable, classified.nonPushable, List.of());
    }

    private static PhysicalPlan planFilterExec(
        FilterExec filterExec,
        EvalExec evalExec,
        ParameterizedQueryExec pqExec,
        LocalPhysicalOptimizerContext ctx
    ) {
        LucenePushdownPredicates pushdownPredicates = LucenePushdownPredicates.from(ctx.searchStats(), ctx.flags());
        AttributeMap<Attribute> aliasReplacedBy = getAliasReplacedBy(evalExec);
        PushdownClassification classified = classifyFilters(filterExec.condition(), pushdownPredicates, aliasReplacedBy);
        classified.pushable.replaceAll(e -> e.transformDown(ReferenceAttribute.class, r -> aliasReplacedBy.resolve(r, r)));
        return rewrite(pushdownPredicates, filterExec, pqExec, classified.pushable, classified.nonPushable, evalExec.fields());
    }

    private static PhysicalPlan rewrite(
        LucenePushdownPredicates pushdownPredicates,
        FilterExec filterExec,
        ParameterizedQueryExec pqExec,
        List<Expression> pushable,
        List<Expression> nonPushable,
        List<Alias> evalFields
    ) {
        // Combine GT, GTE, LT and LTE in pushable to Range if possible
        List<Expression> newPushable = combineEligiblePushableToRange(pushable);
        if (newPushable.size() > 0) { // update the executable with pushable conditions
            Query queryDSL = TRANSLATOR_HANDLER.asQuery(pushdownPredicates, Predicates.combineAnd(newPushable));
            QueryBuilder planQuery = queryDSL.toQueryBuilder();
            QueryBuilder query = Queries.combine(Queries.Clause.FILTER, asList(pqExec.query(), planQuery));
            PhysicalPlan plan = pqExec.withQuery(query);
            plan = evalFields.isEmpty() ? plan : new EvalExec(filterExec.source(), plan, evalFields);
            if (nonPushable.size() > 0) {
                // update filter with remaining non-pushable conditions
                return new FilterExec(filterExec.source(), plan, Predicates.combineAnd(nonPushable));
            } else {
                // prune Filter entirely
                return plan;
            }
        } // else: nothing changes
        return filterExec;
    }

    /**
     * @param bestEffort the queries of the filters every shard runs as well as it can (see {@link BestEffortQueryBuilder}), which
     *                   also stay in {@code nonPushable}
     */
    private record PushdownClassification(List<Expression> pushable, List<Expression> nonPushable, List<QueryBuilder> bestEffort) {}

    private static PushdownClassification classifyFilters(Expression condition, LucenePushdownPredicates pushdownPredicates) {
        return classifyFilters(condition, pushdownPredicates, AttributeMap.emptyAttributeMap());
    }

    private static PushdownClassification classifyFilters(
        Expression condition,
        LucenePushdownPredicates pushdownPredicates,
        AttributeMap<Attribute> aliasReplacedBy
    ) {
        return classifyFilters(condition, pushdownPredicates, aliasReplacedBy, null);
    }

    /**
     * Classifies filter expressions into pushable and non-pushable lists.
     * When {@code aliasReplacedBy} is non-empty, alias resolution is applied before
     * the translatability check, but the original (unresolved) expressions are stored
     * so that non-pushable filters still reference the EvalExec output attributes.
     *
     * @param bestEffortPredicates the predicates to push a filter that some shards here cannot query to every shard anyway,
     *                             see {@link LucenePushdownPredicates#bestEffort()}; {@code null} to push only what every shard can query
     */
    private static PushdownClassification classifyFilters(
        Expression condition,
        LucenePushdownPredicates pushdownPredicates,
        AttributeMap<Attribute> aliasReplacedBy,
        @Nullable LucenePushdownPredicates bestEffortPredicates
    ) {
        List<Expression> conjuncts = splitAnd(condition);

        List<Expression> pushable = new ArrayList<>();
        List<Expression> nonPushable = new ArrayList<>();
        List<QueryBuilder> bestEffort = new ArrayList<>();
        for (Expression exp : conjuncts) {
            Expression resExp = aliasReplacedBy.isEmpty()
                ? exp
                : exp.transformUp(ReferenceAttribute.class, r -> aliasReplacedBy.resolve(r, r));
            switch (translatable(resExp, pushdownPredicates).finish()) {
                case NO -> {
                    if (bestEffortPredicates != null && translatable(resExp, bestEffortPredicates).finish() != FinishedTranslatable.NO) {
                        bestEffort.add(bestEffortQuery(resExp, bestEffortPredicates));
                    }
                    nonPushable.add(exp);
                }
                case YES -> pushable.add(exp);
                case RECHECK -> {
                    pushable.add(exp);
                    nonPushable.add(exp);
                }
            }
        }
        return new PushdownClassification(pushable, nonPushable, bestEffort);
    }

    /**
     * The query of {@code filter} that each shard runs if it can query every field the filter reads, and replaces with a match of
     * every document otherwise.
     */
    private static QueryBuilder bestEffortQuery(Expression filter, LucenePushdownPredicates bestEffortPredicates) {
        List<BestEffortQueryBuilder.Field> fields = new ArrayList<>();
        filter.forEachDown(FieldAttribute.class, fa -> {
            FieldAttribute queried = fa.getExactInfo().hasExact() ? fa.exactAttribute() : fa;
            fields.add(new BestEffortQueryBuilder.Field(queried.fieldName().string(), queried.dataType(), fa.isPotentiallyUnmapped()));
        });
        Query query = TRANSLATOR_HANDLER.asQuery(bestEffortPredicates, filter);
        return new BestEffortQueryBuilder(query.toQueryBuilder(), fields.stream().distinct().toList());
    }
}
