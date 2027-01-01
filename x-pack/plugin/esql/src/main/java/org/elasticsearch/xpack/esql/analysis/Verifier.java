/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.analysis;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.Strings;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.analysis.AnalysisRegistry;
import org.elasticsearch.index.mapper.flattened.FlattenedFieldMapper;
import org.elasticsearch.license.XPackLicenseState;
import org.elasticsearch.xpack.esql.LicenseAware;
import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.analysis.rules.ReplaceAnyParams;
import org.elasticsearch.xpack.esql.analysis.rules.ViewUtils;
import org.elasticsearch.xpack.esql.capabilities.ConfigurationAware;
import org.elasticsearch.xpack.esql.capabilities.PostAnalysisPlanVerificationAware;
import org.elasticsearch.xpack.esql.capabilities.PostAnalysisVerificationAware;
import org.elasticsearch.xpack.esql.capabilities.TelemetryAware;
import org.elasticsearch.xpack.esql.common.Failure;
import org.elasticsearch.xpack.esql.common.Failures;
import org.elasticsearch.xpack.esql.core.capabilities.Unresolvable;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.MetadataAttribute;
import org.elasticsearch.xpack.esql.core.expression.TypeResolutions;
import org.elasticsearch.xpack.esql.core.expression.UnresolvedTimestamp;
import org.elasticsearch.xpack.esql.core.expression.UnsupportedAttribute;
import org.elasticsearch.xpack.esql.core.expression.function.Function;
import org.elasticsearch.xpack.esql.core.expression.predicate.operator.comparison.BinaryComparison;
import org.elasticsearch.xpack.esql.core.tree.Node;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.PotentiallyUnmappedKeywordEsField;
import org.elasticsearch.xpack.esql.core.type.TextEsField;
import org.elasticsearch.xpack.esql.core.type.UnsupportedEsField;
import org.elasticsearch.xpack.esql.core.util.Holder;
import org.elasticsearch.xpack.esql.expression.AnyParam;
import org.elasticsearch.xpack.esql.expression.function.TimestampAware;
import org.elasticsearch.xpack.esql.expression.function.UnresolvedFunction;
import org.elasticsearch.xpack.esql.expression.function.grouping.Bucket;
import org.elasticsearch.xpack.esql.expression.function.grouping.GroupingFunction;
import org.elasticsearch.xpack.esql.expression.function.grouping.TBucket;
import org.elasticsearch.xpack.esql.expression.function.grouping.TStep;
import org.elasticsearch.xpack.esql.expression.function.grouping.TimeSeriesWithout;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ConvertFunction;
import org.elasticsearch.xpack.esql.expression.function.scalar.date.TRange;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.AbstractNestedPredicate;
import org.elasticsearch.xpack.esql.expression.predicate.operator.arithmetic.Neg;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.Equals;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.EsqlBinaryComparison;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.NotEquals;
import org.elasticsearch.xpack.esql.into.IntoDestinationMapping;
import org.elasticsearch.xpack.esql.into.IntoMappingCheck;
import org.elasticsearch.xpack.esql.plan.QuerySettings;
import org.elasticsearch.xpack.esql.plan.logical.Aggregate;
import org.elasticsearch.xpack.esql.plan.logical.BranchPlan;
import org.elasticsearch.xpack.esql.plan.logical.ChangePoint;
import org.elasticsearch.xpack.esql.plan.logical.CompoundOutputEval;
import org.elasticsearch.xpack.esql.plan.logical.Dedup;
import org.elasticsearch.xpack.esql.plan.logical.Dissect;
import org.elasticsearch.xpack.esql.plan.logical.Drop;
import org.elasticsearch.xpack.esql.plan.logical.Enrich;
import org.elasticsearch.xpack.esql.plan.logical.EqlRelation;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.ExternalRelation;
import org.elasticsearch.xpack.esql.plan.logical.FillNull;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.Fork;
import org.elasticsearch.xpack.esql.plan.logical.Grok;
import org.elasticsearch.xpack.esql.plan.logical.Highlight;
import org.elasticsearch.xpack.esql.plan.logical.InlineStats;
import org.elasticsearch.xpack.esql.plan.logical.Into;
import org.elasticsearch.xpack.esql.plan.logical.Keep;
import org.elasticsearch.xpack.esql.plan.logical.Limit;
import org.elasticsearch.xpack.esql.plan.logical.LimitBy;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.Lookup;
import org.elasticsearch.xpack.esql.plan.logical.MMR;
import org.elasticsearch.xpack.esql.plan.logical.MetricsInfo;
import org.elasticsearch.xpack.esql.plan.logical.MvExpand;
import org.elasticsearch.xpack.esql.plan.logical.OrderBy;
import org.elasticsearch.xpack.esql.plan.logical.PackDims;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.plan.logical.Rename;
import org.elasticsearch.xpack.esql.plan.logical.Row;
import org.elasticsearch.xpack.esql.plan.logical.Sample;
import org.elasticsearch.xpack.esql.plan.logical.Subquery;
import org.elasticsearch.xpack.esql.plan.logical.TimeSeriesAggregate;
import org.elasticsearch.xpack.esql.plan.logical.TimeSeriesCollapse;
import org.elasticsearch.xpack.esql.plan.logical.TsInfo;
import org.elasticsearch.xpack.esql.plan.logical.UnionAll;
import org.elasticsearch.xpack.esql.plan.logical.UnpackDims;
import org.elasticsearch.xpack.esql.plan.logical.ViewSubquery;
import org.elasticsearch.xpack.esql.plan.logical.fuse.Fuse;
import org.elasticsearch.xpack.esql.plan.logical.fuse.FuseScoreEval;
import org.elasticsearch.xpack.esql.plan.logical.inference.Completion;
import org.elasticsearch.xpack.esql.plan.logical.inference.Decision;
import org.elasticsearch.xpack.esql.plan.logical.inference.DenseVector;
import org.elasticsearch.xpack.esql.plan.logical.inference.Rerank;
import org.elasticsearch.xpack.esql.plan.logical.join.AbstractInSubqueryJoin;
import org.elasticsearch.xpack.esql.plan.logical.join.IndependentSubqueryJoin;
import org.elasticsearch.xpack.esql.plan.logical.join.LookupJoin;
import org.elasticsearch.xpack.esql.plan.logical.join.SubqueryJoin;
import org.elasticsearch.xpack.esql.plugin.EsqlFlags;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;
import org.elasticsearch.xpack.esql.session.FieldNameUtils;
import org.elasticsearch.xpack.esql.telemetry.FeatureMetric;
import org.elasticsearch.xpack.esql.telemetry.FillNullMetric;
import org.elasticsearch.xpack.esql.telemetry.Metrics;
import org.elasticsearch.xpack.esql.view.ViewQuerySettings;

import java.util.ArrayList;
import java.util.BitSet;
import java.util.Collection;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Set;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.stream.Stream;

import static org.elasticsearch.xpack.esql.common.Failure.fail;
import static org.elasticsearch.xpack.esql.core.expression.TypeResolutions.ParamOrdinal.FIRST;
import static org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.EsqlBinaryComparison.areTypesCompatible;
import static org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.EsqlBinaryComparison.formatIncompatibleTypesMessage;

/**
 * This class is part of the planner. Responsible for failing impossible queries with a human-readable error message.  In particular, this
 * step does type resolution and fails queries based on invalid type expressions.
 */
public class Verifier {

    static final String UNBOUNDED_SORT_WITHOUT_LIMIT = "SORT [{}] without a LIMIT is not supported by [_query/stream] with [store] set to "
        + "[none]: add a LIMIT after the SORT, or remove the SORT";

    static final String UNMAPPED_TIMESTAMP_SUFFIX = "; the [unmapped_fields] setting does not apply to the implicit @timestamp reference";

    /**
     * Extra plan verification checks defined in plugins.
     */
    private final List<BiConsumer<LogicalPlan, Failures>> extraCheckers;
    private final Metrics metrics;
    private final XPackLicenseState licenseState;

    public Verifier(Metrics metrics, XPackLicenseState licenseState) {
        this(metrics, licenseState, Collections.emptyList());
    }

    public Verifier(Metrics metrics, XPackLicenseState licenseState, List<BiConsumer<LogicalPlan, Failures>> extraCheckers) {
        this.metrics = metrics;
        this.licenseState = licenseState;
        this.extraCheckers = extraCheckers;
    }

    /**
     * A copy of this verifier that runs every check but records no feature or function telemetry. Diagnostic analyses —
     * such as the analyze-only pass that validates a view definition — must not count the plans they walk as feature usage.
     */
    public Verifier withoutMetrics() {
        return new Verifier(null, licenseState, extraCheckers);
    }

    /**
     * Verify that a {@link LogicalPlan} can be executed.
     *
     * @param plan The logical plan to be verified
     * @param partialMetrics A bitset indicating a certain command (or "telemetry feature") is present in the query
     * @param context The analyzer context.
     * @return A collection of verification failures; empty if and only if the plan is valid
     */
    Collection<Failure> verify(LogicalPlan plan, BitSet partialMetrics, AnalyzerContext context) {
        assert partialMetrics != null;
        UnmappedResolution unmappedResolution = context.unmappedResolution();

        Failures failures = new Failures();

        boolean unmappedTimestampHandled = unmappedResolution != UnmappedResolution.DEFAULT
            && isTimestampUnmappedInAllIndices(plan, failures);

        // quick verification for unresolved attributes
        checkUnresolvedAttributes(plan, failures, unmappedTimestampHandled);

        ConfigurationAware.verifyNoMarkerConfiguration(plan, failures);

        // in case of failures bail-out as all other checks will be redundant
        if (failures.hasFailures()) {
            return failures.failures();
        }

        // A view's own SET unmapped_fields decides these checks inside its branch. The caller's mode does not.
        checkLoadRestrictions(plan, unmappedResolution, context, failures, false);

        if (unmappedResolution.loadsAllUnmappedFields()) {
            checkLoadAllModeSupportedCommands(plan, failures);
        }

        checkUnboundedSortWithUnlimitedResults(plan, context, failures);
        checkTStepIncompatibleWithTRange(plan, failures);
        checkTimeSeriesCollapseSupported(plan, failures, context.minimumVersion());
        checkHighlightSupported(plan, failures, context.minimumVersion());
        checkHighlightAnalyzersAgree(plan, failures, context.minimumVersion());
        checkDenseVectorSupported(plan, failures, context.minimumVersion());
        checkDecisionSupported(plan, failures, context.minimumVersion());
        checkFillNullFieldCount(plan, failures, context.flags().maxFillNullFields());
        checkNestedAnyNotOverDataset(plan, failures);

        // collect plan checkers
        QueryPragmas pragmas = context.configuration() == null ? QueryPragmas.EMPTY : context.configuration().pragmas();
        Consumer<String> warnings = context.deferredHeaderWarnings()::add;
        var planCheckers = planCheckers(plan, context.analysisRegistry(), warnings, pragmas, context.flags());
        planCheckers.addAll(extraCheckers);

        // Concrete verifications
        plan.forEachDown(p -> {
            // if the children are unresolved, so will this node; counting it will only add noise
            if (p.childrenResolved() == false) {
                return;
            }

            planCheckers.forEach(c -> c.accept(p, failures));
            checkLenientConversions(p, failures, warnings, context.minimumVersion());
            p.forEachExpression(e -> {
                if (e instanceof PostAnalysisVerificationAware va) {
                    va.postAnalysisVerification(context.analysisRegistry(), warnings, failures);
                }
            });

            checkOperationsOnUnsignedLong(p, failures);
            checkBinaryComparison(p, failures);
            checkUnsupportedAttributeRenaming(p, failures);
            checkLimitBeforeInlineStats(p, failures);
            checkTimeSeriesWithoutOnlyInTimeSeriesAggregate(p, failures);
            checkBucketIncludeEmptyBucketsIsGrouping(p, failures);
            checkBucketIncludeEmptyBucketsNotInInlineStats(p, failures);
        });

        checkIntoMapping(plan, context, failures, warnings);

        if (failures.hasFailures() == false) {
            licenseCheck(plan, failures);
        }

        // gather metrics
        if (metrics != null && failures.hasFailures() == false) {
            gatherMetrics(plan, partialMetrics);
        }

        return failures.failures();
    }

    /**
     * A conversion that resolved without converting its input is {@code null} for every row. That is only valid when every node that
     * takes part in the query supports it ({@link ConvertFunction#LENIENT_CAST}), as older data nodes fail when asked to evaluate it.
     * Otherwise the query fails with the error it always had. This is checked on the final plan, so a conversion that analysis
     * replaced, like the one of a union field, doesn't count.
     */
    private static void checkLenientConversions(
        LogicalPlan plan,
        Failures failures,
        Consumer<String> warnings,
        TransportVersion minimumVersion
    ) {
        plan.forEachExpression(Expression.class, e -> {
            if (e instanceof ConvertFunction convert && e.resolved() && convert.convertsInput() == false) {
                if (minimumVersion.supports(ConvertFunction.LENIENT_CAST)) {
                    DataType inputType = convert.field().dataType();
                    warnings.accept(
                        Strings.format(
                            "[%s] of type [%s] cannot be converted to [%s] and will be null.",
                            convert.field().sourceText(),
                            inputType.typeName(),
                            convert.dataType().nameUpper()
                        )
                    );
                } else {
                    failures.add(fail(e, "{}", convert.strictTypeResolution().message()));
                }
            }
        });
    }

    /**
     * Checks the columns {@code INTO} writes against the destination's mapping in the coordinator's cluster metadata, so that a
     * query the destination could never take fails before writing anything. A destination whose mapping cannot be known yet,
     * such as a missing index that no template matches, is left to the destination.
     */
    private static void checkIntoMapping(LogicalPlan plan, AnalyzerContext context, Failures failures, Consumer<String> warnings) {
        if (context.projectMetadata() == null) {
            return;
        }
        plan.forEachDown(Into.class, into -> {
            IntoDestinationMapping mapping = IntoDestinationMapping.resolve(context.projectMetadata(), into.destination());
            if (mapping != null) {
                IntoMappingCheck.check(into, mapping, failures, warnings);
            }
        });
    }

    /**
     * Rejects a query whose {@code FILLNULL} commands fill more columns than {@link EsqlFlags#ESQL_MAX_FILLNULL_FIELDS} allows. It must run
     * before optimization rewrites each FILLNULL into a Project over an Eval. Columns a command cannot fill do not count. The failure is a
     * {@link FillNullLimitFailure}, which is how the query is counted as rejected once it fails for good, see
     * {@code EsqlSession#analyzeWithRetry}: this check runs for every analysis attempt of a query.
     */
    private void checkFillNullFieldCount(LogicalPlan plan, Failures failures, int maxFields) {
        Holder<Long> total = new Holder<>(0L);
        Holder<FillNull> overflowing = new Holder<>();
        countFillNullFields(plan, failures, maxFields, total, overflowing);
        if (overflowing.get() != null) {
            failures.add(
                new FillNullLimitFailure(
                    overflowing.get(),
                    "FILLNULL would fill {} columns in this query, counting each FORK branch and view reference that runs one, exceeding"
                        + " the limit of {} set by the [{}] cluster setting. Name only the columns that need filling instead of matching"
                        + " them with [*] or a pattern, or narrow the input with KEEP or DROP before the FILLNULL.",
                    total.get(),
                    maxFields,
                    EsqlFlags.ESQL_MAX_FILLNULL_FIELDS.getKey()
                )
            );
        }
    }

    // Children first, so the failure points at the first-written command that crosses the cap. An IN subquery runs as a query of its
    // own, so it gets a cap of its own, as UnionAll#checkNestedSubqueryLimits does for branches.
    private void countFillNullFields(LogicalPlan plan, Failures failures, int maxFields, Holder<Long> total, Holder<FillNull> overflowing) {
        if (plan instanceof IndependentSubqueryJoin subqueryJoin) {
            countFillNullFields(subqueryJoin.left(), failures, maxFields, total, overflowing);
            checkFillNullFieldCount(subqueryJoin.right(), failures, maxFields);
            return;
        }
        for (LogicalPlan child : plan.children()) {
            countFillNullFields(child, failures, maxFields, total, overflowing);
        }
        if (plan instanceof FillNull fillNull) {
            total.set(total.get() + fillNull.fillAliases().size());
            if (total.get() > maxFields) {
                overflowing.setIfAbsent(fillNull);
            }
        }
    }

    /**
     * Records finer-grained FILLNULL usage from the pre-analysis plan, where a target pattern is still told apart from an explicit name:
     * analysis resolves both to plain attributes. Call once per query, after verification succeeds, so only valid queries are counted -
     * the way {@link #gatherMetrics} counts the coarse feature. Each label is counted at most once per query, however many FILLNULL
     * commands contribute it. A no-op for a {@link #withoutMetrics()} verifier, whose diagnostic walks must not count as usage.
     */
    public void recordFillNullUsage(LogicalPlan preAnalysisPlan) {
        if (metrics == null) {
            return;
        }
        EnumSet<FillNullMetric> used = EnumSet.noneOf(FillNullMetric.class);
        preAnalysisPlan.forEachDown(p -> {
            if (p instanceof FillNull fillNull) {
                used.addAll(FillNullMetric.usageOf(fillNull));
            }
        });
        used.forEach(metrics::incFillNull);
    }

    /**
     * Counts, once, a query that the {@code esql.query.max_fillnull_fields} cap rejected, as it fails for good. Called from
     * {@code EsqlSession#analyzeWithRetry} rather than from the cap check in {@link #verify}: the verifier runs for every analysis
     * attempt, and a query with an index filter is analyzed again without it, so counting at the check would count it once per attempt.
     * A no-op for a {@link #withoutMetrics()} verifier, whose diagnostic walks - the analyze-only view-definition pass - must not count
     * as usage, just as {@link #recordFillNullUsage} is.
     */
    public void recordFillNullRejection(VerificationException failure) {
        if (metrics != null && failure.failures().stream().anyMatch(FillNullLimitFailure.class::isInstance)) {
            metrics.incFillNull(FillNullMetric.REJECTED);
        }
    }

    /**
     * A dataset cannot run a bound {@code NESTED_ANY} yet. This is the only place that refuses it, so enabling it removes one
     * check. A predicate over an index is not refused because a dataset sits elsewhere in the plan: only the rows the predicate
     * reads count, not the right side of a subquery.
     */
    private static void checkNestedAnyNotOverDataset(LogicalPlan plan, Failures failures) {
        plan.forEachDown(node -> {
            if (AbstractNestedPredicate.usedBy(node)
                && node.children()
                    .stream()
                    .anyMatch(child -> IndependentSubqueryJoin.anyMatchInMainScope(child, ExternalRelation.class::isInstance))) {
                node.forEachExpression(
                    AbstractNestedPredicate.class,
                    predicate -> failures.add(fail(predicate, "NESTED_ANY is not supported over a dataset"))
                );
            }
        });
    }

    /** Fails fast with a 4xx so older recipients never see the node and 5xx on deserialization. */
    private static void checkTimeSeriesCollapseSupported(LogicalPlan plan, Failures failures, TransportVersion minimumVersion) {
        if (minimumVersion.supports(TimeSeriesCollapse.TS_COLLAPSE)) {
            return;
        }
        plan.forEachDown(
            TimeSeriesCollapse.class,
            tsc -> failures.add(
                fail(
                    tsc,
                    "TS_COLLAPSE is not supported on every participating node; "
                        + "rolling upgrade in progress, or a remote cluster is on an older version"
                )
            )
        );
    }

    /** Fails fast with a 4xx so older recipients never see the node and 5xx on deserialization. */
    private static void checkHighlightSupported(LogicalPlan plan, Failures failures, TransportVersion minimumVersion) {
        plan.forEachDown(Highlight.class, highlight -> {
            if (minimumVersion.supports(Highlight.ESQL_HIGHLIGHT) == false) {
                failures.add(
                    fail(
                        highlight,
                        "HIGHLIGHT is not supported on every participating node; "
                            + "rolling upgrade in progress, or a remote cluster is on an older version"
                    )
                );
                return;
            }
            if ((highlight.implicitQuery() || highlight.derivedFields())
                && minimumVersion.supports(Highlight.ESQL_HIGHLIGHT_IMPLICIT_QUERY_AND_FIELDS) == false) {
                failures.add(
                    fail(
                        highlight,
                        "HIGHLIGHT with a derived query or field list is not supported on every participating node; "
                            + "rolling upgrade in progress, or a remote cluster is on an older version"
                    )
                );
            }
        });
    }

    /**
     * An older node cannot route rows by index, so until every node can, analyzer mismatches that routing would resolve
     * keep the {@code standard} fallback and its warning.
     */
    private static void checkHighlightAnalyzersAgree(LogicalPlan plan, Failures failures, TransportVersion minimumVersion) {
        if (minimumVersion.supports(TextEsField.TEXT_FIELD_ANALYZER)) {
            plan.forEachDown(Highlight.class, highlight -> highlight.verifyAnalyzersAgree(failures));
        }
    }

    /** Fails fast with a 4xx so older recipients never see the node and 5xx on deserialization. */
    private static void checkDenseVectorSupported(LogicalPlan plan, Failures failures, TransportVersion minimumVersion) {
        if (minimumVersion.supports(DenseVector.ESQL_DENSE_VECTOR_COMMAND_MIN_VERSION)) {
            return;
        }
        plan.forEachDown(
            DenseVector.class,
            denseVector -> failures.add(
                fail(
                    denseVector,
                    "DENSE_VECTOR is not supported on every participating node; "
                        + "rolling upgrade in progress, or a remote cluster is on an older version"
                )
            )
        );
    }

    /** Fails fast with a 4xx so older recipients never see the node and 5xx on deserialization. */
    private static void checkDecisionSupported(LogicalPlan plan, Failures failures, TransportVersion minimumVersion) {
        if (minimumVersion.supports(Decision.ESQL_DECISION_COMMAND)) {
            return;
        }
        plan.forEachDown(
            Decision.class,
            decision -> failures.add(
                fail(
                    decision,
                    "DECISION is not supported on every participating node; "
                        + "rolling upgrade in progress, or a remote cluster is on an older version"
                )
            )
        );
    }

    /**
     * A stream with store=none sends the pages to the client as they are produced and is bounded by its own max_rows and max_bytes,
     * so no implicit limit is added, and a SORT with no LIMIT after it has nothing to bound it. This is a failure of the verification
     * and not an exception of the analysis, so that unresolved attributes and the other failures are reported first or with it.
     * A SORT before an inference command (RERANK, COMPLETION, ...) is bounded by that command's row limit, so it is accepted.
     * A SORT whose input is capped by a LIMIT was already given a LIMIT above it by {@code AddImplicitLimit}.
     * INTO reports its own failure for an unbounded SORT.
     * With {@code SET exemplars} the analyzed metrics query is not executed and its result order is discarded: it is replaced by the
     * exemplars query, which is never built with an unbounded SORT. So the check does not apply to either analysis pass.
     */
    private static void checkUnboundedSortWithUnlimitedResults(LogicalPlan plan, AnalyzerContext context, Failures failures) {
        if (context.configuration() == null || context.configuration().unlimitedResults() == false || plan instanceof Into) {
            return;
        }
        if (QuerySettings.EXEMPLARS.get(context.configuration().resolvedSettings()).enabled()) {
            return;
        }
        OrderBy sort = Into.unboundedSort(plan);
        if (sort != null) {
            failures.add(fail(sort, UNBOUNDED_SORT_WITHOUT_LIMIT, sort.sourceText()));
        }
    }

    private static void checkTStepIncompatibleWithTRange(LogicalPlan plan, Failures failures) {
        var hasTRange = new Holder<>(false);
        plan.forEachUp(p -> p.forEachExpression(TRange.class, tr -> hasTRange.set(true)));
        if (hasTRange.get() == false) {
            return;
        }
        var reported = new Holder<>(false);
        plan.forEachUp(p -> p.forEachExpression(TStep.class, tstep -> {
            if (reported.get() == false) {
                failures.add(
                    fail(
                        tstep,
                        "[{}] cannot be used together with TRANGE; use a `@timestamp` range in the request query filter instead",
                        tstep.sourceText()
                    )
                );
                reported.set(true);
            }
        }));
    }

    private static void checkUnresolvedAttributes(LogicalPlan plan, Failures failures, boolean skipUnresolvedTimestamp) {
        /*
         * The "Any" parameters of a condition that is replaced with true as soon as its other operands resolve, or of a function
         * that doesn't exist. They are still in the plan only because of what else is unresolved, which is what the query has to
         * be told about.
         */
        WaitingAnyParams waitingForOthers = new WaitingAnyParams();
        int failuresBefore = failures.failures().size();
        checkUnresolvedAttributes(plan, failures, skipUnresolvedTimestamp, waitingForOthers);
        if (failures.failures().size() == failuresBefore) {
            // Nothing else explains why the plan is unresolved: that the parameter stays is what has to be reported.
            waitingForOthers.markers.forEach(any -> failures.add(fail(any, any.unresolvedMessage())));
        }
    }

    /**
     * The markers that are waiting, in the order they were found. A marker is the same one however many times the traversal of the
     * plan finds it, so they are told apart by identity, which keeps looking them up from growing with their number.
     */
    private static final class WaitingAnyParams {
        private final Set<AnyParam> seen = Collections.newSetFromMap(new IdentityHashMap<>());
        private final List<AnyParam> markers = new ArrayList<>();

        void add(AnyParam marker) {
            if (seen.add(marker)) {
                markers.add(marker);
            }
        }

        boolean contains(Expression e) {
            return seen.contains(e);
        }
    }

    private static void checkUnresolvedAttributes(
        LogicalPlan plan,
        Failures failures,
        boolean skipUnresolvedTimestamp,
        WaitingAnyParams waitingForOthers
    ) {
        plan.forEachUp(p -> {
            // if the children are unresolved, so will this node; counting it will only add noise
            if (p.childrenResolved() == false) {
                return;
            }

            if (p instanceof Unresolvable u) {
                failures.add(fail(p, u.unresolvedMessage()));
            }
            // p is resolved, skip
            else if (p.resolved()) {
                return;
            }

            Consumer<Expression> unresolvedExpressions = e -> {
                // everything is fine, skip expression
                if (e.resolved()) {
                    return;
                }

                // An unknown function says nothing about what its arguments would be, so it's the error, not the "Any" argument.
                e.forEachDown(operation -> {
                    if (ReplaceAnyParams.isSupportedCondition(operation) || operation instanceof UnresolvedFunction) {
                        for (Expression operand : operation.children()) {
                            if (operand instanceof AnyParam any && any.reason() == null) {
                                waitingForOthers.add(any);
                            }
                        }
                    }
                });

                e.forEachUp(ae -> {
                    if (ae instanceof AnyParam any && waitingForOthers.contains(any)) {
                        return;
                    }
                    // UnsupportedAttribute can pass through a Project unchanged.
                    // Renaming is checked separately in #checkUnsupportedAttributeRenaming.
                    if (p instanceof Project && ae instanceof UnsupportedAttribute) {
                        return;
                    }

                    // Do not fail multiple times in case the children are already unresolved. The exception is an unknown function whose
                    // only unresolved arguments are "Any" markers: the markers are not the reason that it is unresolved, and it has to
                    // be reported as unknown. For any other node, asking its type with a marker as a child would fail.
                    boolean onlyWaitingAnyParamsUnresolved = ae instanceof UnresolvedFunction
                        && ae.children().stream().allMatch(c -> c.resolved() || waitingForOthers.contains(c));
                    if (ae.childrenResolved() == false && onlyWaitingAnyParamsUnresolved == false) {
                        return;
                    }

                    if (skipUnresolvedTimestamp && ae instanceof UnresolvedTimestamp) {
                        return;
                    }
                    if (ae instanceof Unresolvable u) {
                        failures.add(fail(ae, u.unresolvedMessage()));
                    }
                    if (ae.typeResolved().unresolved()) {
                        failures.add(fail(ae, ae.typeResolved().message()));
                    }
                });
            };

            // aggregates duplicate grouping inside aggs - to avoid potentially confusing messages, we only check the aggregates
            if (p instanceof Aggregate agg) {
                // do groupings first
                var groupings = agg.groupings();
                groupings.forEach(unresolvedExpressions);

                // We don't count _timeseries which is added implicitly to grouping but not to a list of aggs
                boolean hasGroupByAll = false;
                for (Expression grouping : groupings) {
                    if (MetadataAttribute.isTimeSeriesAttribute(grouping)) {
                        hasGroupByAll = true;
                        break;
                    }
                }
                int groupingSize = hasGroupByAll ? groupings.size() - 1 : groupings.size();

                // followed by just the aggregates (to avoid going through the groups again)
                var aggs = agg.aggregates();
                int size = aggs.size() - groupingSize;
                aggs.subList(0, size).forEach(unresolvedExpressions);
            }
            // similar approach for Lookup
            else if (p instanceof Lookup lookup) {
                // first check the table
                var tableName = lookup.tableName();
                if (tableName instanceof Unresolvable u) {
                    failures.add(fail(tableName, u.unresolvedMessage()));
                }
                // only after that check the match fields
                else {
                    lookup.matchFields().forEach(unresolvedExpressions);
                }
            } else {
                p.forEachExpression(unresolvedExpressions);
            }
        });
    }

    /**
     * Build a list of checkers based on the components in the plan.
     */
    private static List<BiConsumer<LogicalPlan, Failures>> planCheckers(
        LogicalPlan plan,
        AnalysisRegistry analysisRegistry,
        Consumer<String> warnings,
        QueryPragmas pragmas,
        EsqlFlags flags
    ) {
        List<BiConsumer<LogicalPlan, Failures>> planCheckers = new ArrayList<>();
        Consumer<? super Node<?>> collectPlanCheckers = p -> {
            if (p instanceof PostAnalysisPlanVerificationAware pva) {
                planCheckers.add(pva.postAnalysisPlanVerification(analysisRegistry, pragmas, flags));
            }
        };
        plan.forEachDown(p -> {
            collectPlanCheckers.accept(p);
            p.forEachExpression(collectPlanCheckers);

            if (p instanceof PostAnalysisVerificationAware va) {
                planCheckers.add((lp, failures) -> {
                    if (lp.getClass().equals(va.getClass())) {
                        va.postAnalysisVerification(analysisRegistry, warnings, failures);
                    }
                });
            }
        });
        return planCheckers;
    }

    /**
     * This validates only the negation operator, the rest of the validation is performed in
     * {@link Verifier#validateBinaryComparison(BinaryComparison)}
     * and
     * {@link EsqlBinaryComparison#areTypesCompatible(DataType, DataType)}
     */
    private static void checkOperationsOnUnsignedLong(LogicalPlan p, Failures failures) {
        p.forEachExpression(Neg.class, neg -> {
            Failure f = validateUnsignedLongNegation(neg);
            if (f != null) {
                failures.add(f);
            }
        });
    }

    /**
     * {@code include_empty_buckets} can only be honored when the bucketing grouping function is a top-level grouping key: the operator
     * fills gaps by enumerating the bucket boundaries and reading the raw bucket column off the grouping. Nested inside another
     * expression (e.g. {@code STATS ... BY SIN(BUCKET(..., {"include_empty_buckets": true}))}) that column is not available as a
     * grouping, and non-injective wrappers make "one row per empty bucket" ambiguous. So it's rejected here.
     * <p>
     * This covers both {@code BUCKET} and the not-yet-rewritten {@code TBUCKET} (surrogated to {@code BUCKET} later, in the optimizer):
     * the Verifier runs at analysis time, so both forms can still carry the option here and must be checked.
     */
    private static void checkBucketIncludeEmptyBucketsIsGrouping(LogicalPlan p, Failures failures) {
        if (p instanceof Aggregate aggregate) {
            Set<GroupingFunction> topLevelGroupingFunctions = new HashSet<>();
            for (Expression grouping : aggregate.groupings()) {
                if (Alias.unwrap(grouping) instanceof GroupingFunction groupingFunction) {
                    topLevelGroupingFunctions.add(groupingFunction);
                }
            }
            aggregate.forEachExpression(GroupingFunction.class, groupingFunction -> {
                if (topLevelGroupingFunctions.contains(groupingFunction)) {
                    return;
                }
                if (groupingFunction instanceof Bucket bucket && bucket.includeEmptyBuckets()) {
                    failures.add(
                        fail(
                            groupingFunction,
                            "[{}] is only supported when [BUCKET] is used directly as a grouping key",
                            Bucket.INCLUDE_EMPTY_BUCKETS
                        )
                    );
                }
                if (groupingFunction instanceof TBucket tBucket && tBucket.includeEmptyBuckets()) {
                    failures.add(
                        fail(
                            groupingFunction,
                            "[{}] is only supported when [TBUCKET] is used directly as a grouping key",
                            Bucket.INCLUDE_EMPTY_BUCKETS
                        )
                    );
                }
            });
        }
    }

    /**
     * {@code include_empty_buckets} fills missing histogram rows after aggregation. That does not fit {@link InlineStats},
     * which left-joins aggregate results back onto the input rows: synthesizing empty buckets would invent join keys that
     * have no matching input rows (or change join cardinality in surprising ways). Reject the option on INLINE STATS.
     */
    private static void checkBucketIncludeEmptyBucketsNotInInlineStats(LogicalPlan p, Failures failures) {
        if (p instanceof InlineStats inlineStats) {
            inlineStats.aggregate().forEachExpression(e -> {
                if (e instanceof Bucket bucket && bucket.includeEmptyBuckets()) {
                    failures.add(fail(bucket, "[{}] is not supported with [INLINE STATS]", Bucket.INCLUDE_EMPTY_BUCKETS));
                }
                if (e instanceof TBucket tBucket && tBucket.includeEmptyBuckets()) {
                    failures.add(fail(tBucket, "[{}] is not supported with [INLINE STATS]", Bucket.INCLUDE_EMPTY_BUCKETS));
                }
            });
        }
    }

    private static void checkBinaryComparison(LogicalPlan p, Failures failures) {
        p.forEachExpression(BinaryComparison.class, bc -> {
            Failure f = validateBinaryComparison(bc);
            if (f != null) {
                failures.add(f);
            }
        });
    }

    /**
     * Check that UnsupportedAttribute is not renamed via Alias in a Project.
     * UnsupportedAttribute can pass through a Project unchanged, but renaming is not allowed.
     * This check runs unconditionally (not gated by {@link LogicalPlan#resolved()}) because
     * {@link Project#expressionsResolved()} treats UnsupportedAttribute as resolved to allow pass-through.
     */
    private static void checkUnsupportedAttributeRenaming(LogicalPlan p, Failures failures) {
        if (p instanceof Project) {
            p.forEachExpression(Alias.class, alias -> {
                if (alias.child() instanceof UnsupportedAttribute ua) {
                    failures.add(fail(alias, ua.unresolvedMessage()));
                }
            });
        }
    }

    /*
     * This is a rudimentary check to prevent INLINE STATS after LIMIT. A LIMIT command can be added by other commands by default,
     * the best example being FORK. A more robust solution would be to track the commands that add LIMIT and prevent them from doing so
     * if INLINE STATS is present in the plan. However, this would require authors of new such commands to be aware of this limitation and
     * implement the necessary checks, which is error-prone.
     */
    private static void checkLimitBeforeInlineStats(LogicalPlan plan, Failures failures) {
        if (plan instanceof InlineStats is) {
            var firstLimit = findLimitSkippingSubqueryJoins(is);
            if (firstLimit != null) {
                var isString = is.sourceText().length() > Node.TO_STRING_MAX_WIDTH
                    ? is.sourceText().substring(0, Node.TO_STRING_MAX_WIDTH) + "..."
                    : is.sourceText();
                var limitString = firstLimit.sourceText().length() > Node.TO_STRING_MAX_WIDTH
                    ? firstLimit.sourceText().substring(0, Node.TO_STRING_MAX_WIDTH) + "..."
                    : firstLimit.sourceText();
                failures.add(
                    fail(
                        is,
                        "INLINE STATS cannot be used after an explicit or implicit LIMIT command, but was [{}] after [{}] [{}]",
                        isString,
                        limitString,
                        firstLimit.source().source().toString()
                    )
                );
            }
        }
    }

    /**
     * Pre-order search for the first {@link Limit}/{@link LimitBy} below {@code plan}, skipping the right branch of any
     * {@link IndependentSubqueryJoin}: a LIMIT inside an IN subquery only bounds the independently executed subquery result, not the main
     * stream feeding INLINE STATS. Returns {@code null} when no LIMIT is found.
     */
    private static LogicalPlan findLimitSkippingSubqueryJoins(LogicalPlan plan) {
        if (plan instanceof Limit || plan instanceof LimitBy) {
            return plan;
        }
        for (LogicalPlan child : IndependentSubqueryJoin.mainScopeChildren(plan)) {
            LogicalPlan limit = findLimitSkippingSubqueryJoins(child);
            if (limit != null) {
                return limit;
            }
        }
        return null;
    }

    /**
     * {@code WITHOUT(...)} is only supported on the time-series {@link TimeSeriesAggregate} path for now; relax when non-TS support lands.
     */
    private static void checkTimeSeriesWithoutOnlyInTimeSeriesAggregate(LogicalPlan p, Failures failures) {
        if (p instanceof Aggregate agg && (p instanceof TimeSeriesAggregate) == false) {
            for (Expression g : agg.groupings()) {
                if (Alias.unwrap(g) instanceof TimeSeriesWithout) {
                    failures.add(fail(g, "WITHOUT is only supported in time-series queries (i.e. TS | ...) at the moment"));
                }
            }
        }
    }

    /**
     * The {@code unmapped_fields} setting does not apply to the implicit {@code @timestamp} reference ({@link TimestampAware} functions).
     * Only emits the specific message when {@code @timestamp} is truly absent from all source index mappings;
     * if the field was present but dropped/renamed by the query, the generic unresolved-attribute message is more appropriate.
     * See https://github.com/elastic/elasticsearch/issues/142127
     */
    private static boolean isTimestampUnmappedInAllIndices(LogicalPlan plan, Failures failures) {
        if (plan.anyMatch(p -> p instanceof EsRelation r && r.indexMode() != IndexMode.LOOKUP && hasTimestamp(r))) {
            return false;
        }
        plan.forEachDown(p -> {
            if (p instanceof TimestampAware ta && ta.timestamp() instanceof UnresolvedTimestamp) {
                failures.add(fail(p, "[{}] " + UnresolvedTimestamp.UNRESOLVED_SUFFIX + UNMAPPED_TIMESTAMP_SUFFIX, p.sourceText()));
            }
            p.forEachExpression(Expression.class, e -> {
                if (e instanceof TimestampAware ta && ta.timestamp() instanceof UnresolvedTimestamp) {
                    failures.add(fail(e, "[{}] " + UnresolvedTimestamp.UNRESOLVED_SUFFIX + UNMAPPED_TIMESTAMP_SUFFIX, e.sourceText()));
                }
            });
        });
        return true;
    }

    private static boolean hasTimestamp(EsRelation relation) {
        for (Attribute attr : relation.output()) {
            if (MetadataAttribute.TIMESTAMP_FIELD.equals(attr.name())) {
                return true;
            }
        }
        return false;
    }

    /**
     * Applies the loading-mode restrictions to one scope, then to each nested view under that view's own mode.
     * A view branch is not inspected as part of the enclosing scope.
     * <p>
     * Neither loading mode yet supports PROMQL. This is checked separately from
     * {@link #checkLoadAllModeSupportedCommands}, which the PROMQL command escapes: it is rewritten into a {@code TS}
     * before verification runs, so only its {@link TimeSeriesAggregate.Origin} still tells the two apart. The command
     * is gone by then and can translate to several time-series pipelines (one per vector-match operand), so
     * {@code promqlReported} records one PROMQL failure per scope, not one per pipeline.
     *
     * @return whether this scope has already reported a PROMQL failure
     */
    private static boolean checkLoadRestrictions(
        LogicalPlan plan,
        UnmappedResolution resolution,
        AnalyzerContext context,
        Failures failures,
        boolean promqlReported
    ) {
        if (plan instanceof BranchPlan branchPlan) {
            List<LogicalPlan> children = branchPlan.children();
            for (int i = 0; i < children.size(); i++) {
                if (branchPlan.isViewBranch(i)) {
                    UnmappedResolution viewResolution = ViewQuerySettings.forView(
                        branchPlan.branchIdentity(i).settingsViewName(),
                        context.viewSettings()
                    ).unmappedFields();
                    checkLoadRestrictions(children.get(i), viewResolution, context, failures, false);
                } else {
                    promqlReported = checkLoadRestrictions(children.get(i), resolution, context, failures, promqlReported);
                }
            }
            return promqlReported;
        }
        if (resolution.loadsUnmappedFields()) {
            if (promqlReported == false
                && plan instanceof TimeSeriesAggregate ts
                && ts.origin() == TimeSeriesAggregate.Origin.PROMQL_COMMAND) {
                failures.add(fail(ts, "PROMQL is not supported with unmapped_fields=\"{}\"", resolution.settingValue()));
                promqlReported = true;
            }
            // Where a name under a flattened field is its key, each shard reads that key
            if (context.configuration().flattenedKeys(context.minimumVersion()) == false) {
                checkFlattenedSubFieldLoad(plan, failures, resolution);
            }
        }
        for (LogicalPlan child : plan.children()) {
            promqlReported = checkLoadRestrictions(child, resolution, context, failures, promqlReported);
        }
        return promqlReported;
    }

    /**
     * Temporary MVP guardrail for {@code unmapped_fields="LOAD_ALL"} until the interaction of all commands with
     * {@code _unmapped_fields} is designed and implemented.
     * <p>
     * The caller's setting does not reach into a view, which cannot set {@code LOAD_ALL} itself, so view bodies are not checked.
     */
    private static void checkLoadAllModeSupportedCommands(LogicalPlan plan, Failures failures) {
        ViewUtils.forEachOutsideViews(plan, p -> {
            if (supportedInLoadAllMode(p) == false) {
                String command = p instanceof EsRelation esr && esr.indexMode().isTsdb() ? "TS"
                    : p instanceof BranchPlan ? "BranchPlan"
                    : p instanceof ViewSubquery ? "ViewSubquery"
                    : p instanceof EqlRelation ? "EQL"
                    : p instanceof TelemetryAware ta ? ta.telemetryLabel()
                    : p.nodeName();
                failures.add(fail(p, loadAllUnsupportedCommandMessage(command)));
            }
        });
    }

    static String loadAllUnsupportedCommandMessage(String command) {
        return "unmapped_fields=\"LOAD_ALL\" only supports the FROM, ROW, KEEP, DROP, RENAME, EVAL, GROK, DISSECT, IP_LOCATION, "
            + (EsqlCapabilities.Cap.FILLNULL.isEnabled() ? "FILLNULL, " : "")
            + "REGISTERED_DOMAIN, URI_PARTS, USER_AGENT, MV_EXPAND, SAMPLE, CHANGE_POINT, DEDUP, WHERE, SORT, LIMIT, "
            + "LIMIT BY, STATS, INLINE STATS, LOOKUP JOIN, ENRICH, COMPLETION, "
            + (EsqlCapabilities.Cap.DECISION_COMMAND.isEnabled() ? "DECISION, " : "")
            + "DENSE_VECTOR, RERANK, FUSE, HIGHLIGHT, MMR, "
            + "TS, METRICS_INFO, TS_INFO, FORK and subquery commands; ["
            + command
            + "] is not supported yet";
    }

    private static boolean supportedInLoadAllMode(LogicalPlan plan) {
        return plan instanceof EsRelation || plan instanceof Project || plan instanceof Row
        // Keep/Drop/Rename may still be present, or already resolved to Project, by the time verification runs.
            || plan instanceof Keep
            || plan instanceof Drop
            || plan instanceof Rename
            || plan instanceof Eval
            || plan instanceof FillNull
            || plan instanceof Grok
            || plan instanceof Dissect
            || plan instanceof MvExpand
            || plan instanceof Sample
            || plan instanceof ChangePoint
            || plan instanceof CompoundOutputEval
            || plan instanceof LimitBy
            || plan instanceof Dedup
            || plan instanceof Filter
            || plan instanceof OrderBy
            || plan instanceof Limit
            || plan instanceof Aggregate
            // InlineStats must be listed explicitly because forEachDown visits it; allowing Aggregate (STATS) only covers its child.
            || plan instanceof InlineStats
            // LookupJoin (not Join) because verification runs on the analyzed plan, before SurrogateLogicalPlan expansion,
            // so a LOOKUP JOIN is still a LookupJoin node here and other Join subclasses (InlineJoin etc.) are not admitted.
            || plan instanceof LookupJoin
            || plan instanceof Enrich
            || plan instanceof Fork
            // Every subquery union is a BranchPlan, view branches included: a view is a boundary the setting does not reach into,
            // so nothing is loaded from _source inside it. It has no _unmapped_fields column; unions null-fill it where a sibling has one.
            || plan instanceof BranchPlan
            || (plan instanceof UnionAll && plan instanceof BranchPlan == false)
            || (plan instanceof Subquery && plan instanceof ViewSubquery == false)
            // These commands read or add columns of their own and pass the rest through, so the _unmapped_fields column survives them.
            // FUSE groups its input, so, like STATS, it does not return the column.
            || plan instanceof Completion
            || plan instanceof Decision
            || plan instanceof DenseVector
            || plan instanceof Rerank
            || plan instanceof Fuse
            || plan instanceof FuseScoreEval
            || plan instanceof Highlight
            || plan instanceof MMR
            || plan instanceof AbstractInSubqueryJoin
            // The subquery's unmapped fields are not returned: _unmapped_fields comes from the left side only.
            || plan instanceof SubqueryJoin
            // The time-series commands. PackDims and UnpackDims pack and unpack the dimension columns that a time-series aggregation groups
            // by. METRICS_INFO and TS_INFO replace the columns of their input with their own, so, like STATS, they do not return the
            // _unmapped_fields column.
            || plan instanceof PackDims
            || plan instanceof UnpackDims
            || plan instanceof MetricsInfo
            || plan instanceof TsInfo;
    }

    /**
     * Reject loading sub-fields of flattened fields in either loading mode, by checking if any
     * {@link PotentiallyUnmappedKeywordEsField} is a sub-field of a parent field whose original type is flattened. The reason is that
     * flattened subfields resolution may eventually differ from what happens when unmapped fields are loaded from {@code _source}.
     */
    private static void checkFlattenedSubFieldLoad(LogicalPlan plan, Failures failures, UnmappedResolution unmappedResolution) {
        if (plan instanceof EsRelation == false) {
            return;
        }
        EsRelation esRelation = (EsRelation) plan;
        Set<String> flattenedFieldNames = flattenedFieldNames(esRelation.output());

        if (flattenedFieldNames.isEmpty()) {
            return;
        }

        for (Attribute attr : esRelation.output()) {
            if (!(attr instanceof FieldAttribute fa && fa.field() instanceof PotentiallyUnmappedKeywordEsField)) {
                continue;
            }

            String name = fa.name();
            List<String> prefixes = FieldNameUtils.parentPrefixes(name);
            for (String parent : prefixes) {
                if (flattenedFieldNames.contains(parent)) {
                    // It is sufficient to find "a" flattened field with a name matching the parent's.
                    Failure failure = fail(
                        fa,
                        "Loading subfield [{}] when parent [{}] is of flattened field type is not supported with "
                            + "unmapped_fields=\"{}\"",
                        name,
                        parent,
                        unmappedResolution.settingValue()
                    );
                    failures.add(failure);
                    break;
                }
            }
        }
    }

    private static Set<String> flattenedFieldNames(List<Attribute> attributes) {
        Set<String> names = new HashSet<>();

        for (Attribute attribute : attributes) {
            if (attribute instanceof FieldAttribute fa) {
                if (fa.field() instanceof UnsupportedEsField uef && uef.getOriginalTypes().contains(FlattenedFieldMapper.CONTENT_TYPE)) {
                    names.add(fa.name());
                } else if (fa.dataType() == DataType.FLATTENED) {
                    names.add(fa.name());
                }
            }
        }

        return names;
    }

    private void licenseCheck(LogicalPlan plan, Failures failures) {
        Consumer<Node<?>> licenseCheck = n -> {
            if (n instanceof LicenseAware la && la.licenseCheck(licenseState) == false) {
                failures.add(fail(n, "current license is non-compliant for [{}]", n.sourceText()));
            }
        };
        plan.forEachDown(p -> {
            licenseCheck.accept(p);
            p.forEachExpression(Expression.class, licenseCheck);
        });
    }

    private void gatherMetrics(LogicalPlan plan, BitSet b) {
        plan.forEachDown(p -> FeatureMetric.set(p, b));
        for (int i = b.nextSetBit(0); i >= 0; i = b.nextSetBit(i + 1)) {
            metrics.inc(FeatureMetric.values()[i]);
        }
        Set<Class<?>> functions = new HashSet<>();
        plan.forEachExpressionDown(Function.class, p -> functions.add(p.getClass()));
        functions.forEach(f -> metrics.incFunctionMetric(f));
    }

    public XPackLicenseState licenseState() {
        return licenseState;
    }

    /**
     * Limit QL's comparisons to types we support.  This should agree with
     * {@link EsqlBinaryComparison}'s checkCompatibility method
     *
     * @return null if the given binary comparison has valid input types,
     *         otherwise a failure message suitable to return to the user.
     */
    public static Failure validateBinaryComparison(BinaryComparison bc) {
        if (areTypesCompatible(bc.left().dataType(), bc.right().dataType())) {
            return null;
        }

        Failure typeCheckFailure = checkBinaryComparisonLeftOperandType(bc);
        if (typeCheckFailure != null) {
            return typeCheckFailure;
        }

        return fail(bc, formatIncompatibleTypesMessage(bc.left().dataType(), bc.right().dataType(), bc.sourceText()));
    }

    /**
     * Check that the left operand of a binary comparison is of an allowed type.
     * This validates that the comparison operation is supported for the given data types.
     *
     * @return a Failure if the left operand type is not allowed, null otherwise
     */
    private static Failure checkBinaryComparisonLeftOperandType(BinaryComparison bc) {
        List<DataType> allowed = new ArrayList<>();
        allowed.add(DataType.KEYWORD);
        allowed.add(DataType.TEXT);
        allowed.add(DataType.IP);
        allowed.add(DataType.DATETIME);
        allowed.add(DataType.DATE_NANOS);
        allowed.add(DataType.VERSION);
        allowed.add(DataType.GEO_POINT);
        allowed.add(DataType.GEO_SHAPE);
        allowed.add(DataType.CARTESIAN_POINT);
        allowed.add(DataType.CARTESIAN_SHAPE);
        allowed.add(DataType.GEOHASH);
        allowed.add(DataType.GEOTILE);
        allowed.add(DataType.GEOHEX);
        if (bc instanceof Equals || bc instanceof NotEquals) {
            allowed.add(DataType.BOOLEAN);
        }
        Expression.TypeResolution r = TypeResolutions.isType(
            bc.left(),
            allowed::contains,
            bc.sourceText(),
            FIRST,
            Stream.concat(Stream.of("numeric"), allowed.stream().map(DataType::typeName)).toArray(String[]::new)
        );
        if (false == r.resolved()) {
            return fail(bc, r.message());
        }
        return null;
    }

    /**
     * Negating an unsigned long is invalid.
     */
    private static Failure validateUnsignedLongNegation(Neg neg) {
        DataType childExpressionType = neg.field().dataType();
        if (childExpressionType.equals(DataType.UNSIGNED_LONG)) {
            return fail(
                neg,
                "negation unsupported for arguments of type [{}] in expression [{}]",
                childExpressionType.typeName(),
                neg.sourceText()
            );
        }
        return null;
    }
}
