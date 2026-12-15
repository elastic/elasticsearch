/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.action.IndicesRequest;
import org.elasticsearch.action.support.IndicesOptions;
import org.elasticsearch.cluster.metadata.Dataset;
import org.elasticsearch.cluster.metadata.DatasetMetadata;
import org.elasticsearch.cluster.metadata.IndexAbstraction;
import org.elasticsearch.cluster.metadata.IndexAbstractionResolver;
import org.elasticsearch.cluster.metadata.IndexNameExpressionResolver;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.regex.Regex;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.transport.RemoteClusterAware;
import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.datasources.dataset.DatasetDefinitionValidator.BoundDataset;
import org.elasticsearch.xpack.esql.datasources.metadata.DataSource;
import org.elasticsearch.xpack.esql.datasources.metadata.DataSourceMetadata;
import org.elasticsearch.xpack.esql.datasources.metadata.DataSourceSetting;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReader;
import org.elasticsearch.xpack.esql.plan.IndexPattern;
import org.elasticsearch.xpack.esql.plan.LinkedIndexPattern;
import org.elasticsearch.xpack.esql.plan.logical.BranchIdentity;
import org.elasticsearch.xpack.esql.plan.logical.BranchPlan;
import org.elasticsearch.xpack.esql.plan.logical.DatasetShadowRelation;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.UnresolvedExternalRelation;
import org.elasticsearch.xpack.esql.plan.logical.UnresolvedRelation;
import org.elasticsearch.xpack.esql.plugin.EsqlFlags;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;
import org.elasticsearch.xpack.esql.session.IndexResolver;
import org.elasticsearch.xpack.esql.view.ViewBoundaryPreservation;
import org.elasticsearch.xpack.esql.view.ViewQuerySettings;
import org.elasticsearch.xpack.esql.view.ViewQuerySettings.WildcardsStop;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.BiConsumer;

/**
 * Rewrites {@code FROM <dataset>} into an {@link UnresolvedExternalRelation}, which the external source resolver and the
 * analyzer then resolve.
 * Runs once on the parsed plan before pre-analysis.
 *
 * <p>Pattern expansion (wildcards, exclusions, date math, hidden flag) is <b>not</b> done here. It happens in the
 * authorization engine: {@link DatasetResolver} dispatches each relation's raw FROM patterns to
 * {@link org.elasticsearch.xpack.esql.action.EsqlResolveDatasetAction}, whose body calls {@link #resolve} to expand
 * the patterns against the caller's authorized abstractions (wildcard expansion lands where authorization lives, not
 * client-side). {@link #resolve} returns, per relation, the authorized concrete dataset names plus whether the
 * relation also targets non-dataset abstractions. {@link #rewrite}/{@link #rewriteOne} then consume that
 * {@link DatasetResolution} to build the plan — they no longer resolve, expand, or gate on authorization.
 *
 * <p>Whether a wildcard may resolve to a dataset is governed by the {@code wildcards_match_datasets} query setting, resolved
 * on the coordinator and threaded in by the caller: when it is off (the default) a dataset is reachable only by an
 * exact name, so a wildcard resolves exactly as it did before datasets existed. Index expressions are
 * otherwise untouched.
 */
public final class DatasetRewriter {

    /**
     * {@link IndexResolver#DEFAULT_OPTIONS} (which carries {@code ALLOW_UNAVAILABLE_TARGETS}) plus
     * {@code resolveDatasets(true)}. Shared with
     * {@link org.elasticsearch.xpack.esql.action.EsqlResolveDatasetAction.Request}, so the security filter silently
     * narrows an unauthorized concrete dataset name to nothing rather than throwing a {@code 403} — a {@code 403} on an
     * explicit name would be an existence oracle ("this dataset exists but you can't read it"). Existence-hiding is
     * completed in {@link #rewriteOne}, which surfaces an explicitly-named-but-unauthorized dataset as the same
     * {@code Unknown index} ({@code 400}) a missing index gives — see {@link #resolve}.
     */
    public static final IndicesOptions RESOLVER_OPTIONS = IndicesOptions.builder(IndexResolver.DEFAULT_OPTIONS)
        .indexAbstractionOptions(IndicesOptions.IndexAbstractionOptions.builder().resolveDatasets(true).resolveViews(false).build())
        .build();

    private DatasetRewriter() {}

    /**
     * Per-relation engine-side resolution, run from the {@code EsqlResolveDatasetAction} body. Returns the authorized
     * dataset names, the concrete non-dataset names resolved from the same pattern (used in heterogeneous-FROM
     * {@link BranchPlan} building), and the explicitly-named-but-unauthorized datasets — which {@link #rewriteOne}
     * surfaces as {@code Unknown index} (400), the same error a missing index gives, so an unauthorized dataset
     * can't be told apart from a missing name.
     *
     * @param wildcardsMatchDatasets the resolved {@code wildcards_match_datasets} query setting. When {@code false} (the default)
     *                         a dataset is kept only if it was named exactly; a wildcard that also matched it drops it,
     *                         so a wildcard does not match a dataset; what else it matches is unaffected.
     */
    public static DatasetResolution resolve(
        String[] authorizedIndices,
        String[] rawPatterns,
        ProjectMetadata projectMetadata,
        IndexNameExpressionResolver iner,
        boolean wildcardsMatchDatasets
    ) {
        // (a) resolved external datasets: request.indices(), which the security filter already narrowed to the
        // read-privileged subset on a secured cluster (and equals rawPatterns without security). Empty short-circuits,
        // else an empty list would normalize to "_all" and re-expand to every dataset.
        Set<String> resolvedExternalDatasets = authorizedIndices.length == 0
            ? new LinkedHashSet<>()
            : new LinkedHashSet<>(iner.datasets(projectMetadata, RESOLVER_OPTIONS, indicesRequestOf(authorizedIndices)));

        // (b) classify the raw (un-narrowed) patterns into dataset vs non-dataset under an open predicate.
        IndexAbstractionResolver resolver = new IndexAbstractionResolver(iner);
        Map<String, IndexAbstraction> indicesLookup = projectMetadata.getIndicesLookup();
        List<String> localNames = resolver.resolveIndexAbstractions(
            Arrays.asList(rawPatterns),
            RESOLVER_OPTIONS,
            projectMetadata,
            componentSelector -> indicesLookup.keySet(),
            (name, selector) -> true,
            true
        ).getLocalIndicesList();

        Set<String> nonDatasetNames = new LinkedHashSet<>();
        Set<String> rawDatasetNames = new LinkedHashSet<>();
        for (String name : localNames) {
            IndexAbstraction abs = indicesLookup.get(name);
            if (abs == null) {
                continue; // synthesized name (date math) — neither; skipping is safe for the non-dataset set
            }
            if (abs.getType() == IndexAbstraction.Type.DATASET) {
                rawDatasetNames.add(name);
            } else {
                nonDatasetNames.add(name);
            }
        }

        // The exact (non-wildcard) FROM names, date-math resolved: the only names that reach a dataset when
        // wildcard-dataset matching is off, and the set an explicitly-named dataset must come from to be flagged
        // unauthorized. Computed once and shared by both uses below.
        Set<String> exact = exactNames(Arrays.asList(rawPatterns));

        // Explicitly-named datasets absent from the authorized set — rewriteOne rejects these as Unknown index rather
        // than silently dropping them from a multi-target FROM.
        Set<String> explicitUnauthorized = new LinkedHashSet<>();
        for (String name : exact) {
            if (rawDatasetNames.contains(name) && resolvedExternalDatasets.contains(name) == false) {
                explicitUnauthorized.add(name);
            }
        }

        Set<String> result = new LinkedHashSet<>(rawDatasetNames);
        result.retainAll(resolvedExternalDatasets);
        // Enforce the one thing wildcards_match_datasets controls: with it off, a dataset survives only if it was named
        // exactly. The security filter replaces indices() but keeps rawPatterns, so the exact names computed above are
        // the user's explicit set even on a secured cluster where wildcards were already expanded to concrete names.
        if (wildcardsMatchDatasets == false) {
            result.retainAll(exact);
        }
        return new DatasetResolution(result, nonDatasetNames, explicitUnauthorized);
    }

    /** Minimal {@link IndicesRequest} carrier so {@link IndexNameExpressionResolver#datasets} can read the names. */
    private static IndicesRequest indicesRequestOf(String[] indices) {
        return new IndicesRequest() {
            @Override
            public String[] indices() {
                return indices;
            }

            @Override
            public IndicesOptions indicesOptions() {
                return RESOLVER_OPTIONS;
            }
        };
    }

    /**
     * Convenience entry for an unsecured context (security disabled, or tests): resolves every dataset-candidate
     * relation with the full authorized set and {@link #rewrite}s — the in-process equivalent of
     * {@link DatasetResolver}'s dispatch, minus the {@code EsqlResolveDatasetAction} round-trip. {@code null} or
     * dataset-free project is a no-op.
     *
     * @param pragmas the request query pragmas. A set {@code max_branch_count_per_merge} pragma overrides {@code flags}.
     * @param flags the coordinator's live {@link EsqlFlags}, including {@code esql.query.max_branch_count_per_merge}.
     */
    public static LogicalPlan rewriteUnsecured(
        LogicalPlan parsed,
        ProjectMetadata projectMetadata,
        IndexNameExpressionResolver iner,
        boolean wildcardsMatchDatasets,
        Map<String, ViewQuerySettings> viewSettings,
        QueryPragmas pragmas,
        EsqlFlags flags
    ) {
        return rewriteUnsecured(
            parsed,
            projectMetadata,
            iner,
            wildcardsMatchDatasets,
            viewSettings,
            maxBranchCountPerMerge(pragmas, flags),
            maxBranchCountPerMergeSource(pragmas)
        );
    }

    static LogicalPlan rewriteUnsecured(
        LogicalPlan parsed,
        ProjectMetadata projectMetadata,
        IndexNameExpressionResolver iner,
        boolean wildcardsMatchDatasets,
        Map<String, ViewQuerySettings> viewSettings,
        int maxBranchCountPerMerge,
        String maxBranchCountPerMergeSource
    ) {
        if (projectMetadata == null) {
            return parsed;
        }
        Set<String> datasetNames = DatasetMetadata.get(projectMetadata).datasets().keySet();
        if (datasetNames.isEmpty()) {
            return parsed;
        }
        Map<UnresolvedRelation, DatasetResolution> resolutions = new IdentityHashMap<>();
        forEachRelation(parsed, wildcardsMatchDatasets, viewSettings, (r, relationWildcards) -> {
            if (resolutions.containsKey(r)) {
                return;
            }
            List<String> patterns = patternsOf(r);
            if (hasRemotePattern(patterns) || anyPatternCouldMatchDataset(patterns, datasetNames, relationWildcards) == false) {
                return;
            }
            // Unsecured: the (un-narrowed) raw patterns are the authorized indices — every registered dataset matched
            // by the pattern is authorized, so resolve() returns it.
            String[] raw = patterns.toArray(String[]::new);
            resolutions.put(r, resolve(raw, raw, projectMetadata, iner, relationWildcards));
        });
        // Unsecured/test path runs without CPS (single local project): never preserve a wildcard for remote resolution.
        return rewrite(parsed, projectMetadata, resolutions, false, maxBranchCountPerMerge, maxBranchCountPerMergeSource);
    }

    /**
     * Visits every {@link UnresolvedRelation} in {@code plan} together with its effective {@code wildcards_match_datasets}:
     * the caller's setting, except inside a view body, where only the view definition's own {@code SET} enables it — the
     * caller's SET must not change which sources a stored view definition resolves to. A dataset named exactly inside a
     * view body is unaffected — exact reachability is not what the setting controls.
     * <p>
     * A view body is a view branch of a {@link BranchPlan}. Every view is one while the setting is on anywhere (the
     * caller's SET or a view definition's), because {@code EsqlSession} then resolves views with
     * {@link ViewBoundaryPreservation#KEEP_VIEW_IDENTITY}: otherwise a pass-through view's relation could merge with a
     * sibling relation of the caller, and nothing in the merged relation would tell the view's patterns apart from the
     * caller's. A nested view branch is its own scope, governed by its own definition, exactly like the caller's scope.
     */
    static void forEachRelation(
        LogicalPlan plan,
        boolean wildcardsMatchDatasets,
        Map<String, ViewQuerySettings> viewSettings,
        BiConsumer<UnresolvedRelation, Boolean> action
    ) {
        forEachRelation(plan, wildcardsMatchDatasets, null, null, viewSettings, (relation, wildcards, stop) -> {
            action.accept(relation, wildcards);
        });
    }

    /** Receives a relation from {@link #forEachRelation}. */
    @FunctionalInterface
    interface ScopedRelationVisitor {
        /**
         * @param wildcardsMatchDatasets the relation's effective {@code wildcards_match_datasets}
         * @param stop where the enclosing scope's {@code true} stopped for this relation, or {@code null} if it was not stopped
         */
        void accept(UnresolvedRelation relation, boolean wildcardsMatchDatasets, @Nullable WildcardsStop stop);
    }

    /**
     * Like {@link #forEachRelation(LogicalPlan, boolean, Map, BiConsumer)}, also telling the visitor where, if anywhere, the
     * enclosing scope's {@code wildcards_match_datasets=true} stopped before reaching the relation. {@code settingView} is the
     * view whose definition {@code SET} {@code wildcardsMatchDatasets}, or {@code null} for the caller's query.
     */
    static void forEachRelation(
        LogicalPlan plan,
        boolean wildcardsMatchDatasets,
        @Nullable String settingView,
        @Nullable WildcardsStop stop,
        Map<String, ViewQuerySettings> viewSettings,
        ScopedRelationVisitor visitor
    ) {
        if (plan instanceof UnresolvedRelation relation) {
            visitor.accept(relation, wildcardsMatchDatasets, stop);
        }
        List<LogicalPlan> children = plan.children();
        for (int i = 0; i < children.size(); i++) {
            boolean effective = wildcardsMatchDatasets;
            String childSettingView = settingView;
            WildcardsStop childStop = stop;
            if (plan instanceof BranchPlan branchPlan && branchPlan.isViewBranch(i)) {
                String viewName = branchPlan.branchIdentity(i).settingsViewName();
                effective = ViewQuerySettings.forView(viewName, viewSettings).wildcardsMatchDatasets();
                childSettingView = effective ? viewName : null;
                childStop = wildcardsMatchDatasets && effective == false ? new WildcardsStop(settingView, viewName) : null;
            }
            forEachRelation(children.get(i), effective, childSettingView, childStop, viewSettings, visitor);
        }
    }

    static boolean hasRemotePattern(List<String> patterns) {
        for (String pattern : patterns) {
            if (RemoteClusterAware.isRemoteIndexName(pattern)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Walks {@code parsed} and rewrites every {@link UnresolvedRelation} that resolved to external dataset(s) into
     * {@link UnresolvedExternalRelation} (single dataset) or a {@link BranchPlan} of such (multi) carrying a
     * {@link BranchIdentity} per branch, using the per-relation {@link DatasetResolution} computed engine-side by
     * {@link #resolve}. All other relations are left untouched. The {@code projectMetadata == null} /
     * no-datasets-registered short-circuits avoid touching the common path.
     *
     * <p>Throws {@link VerificationException} for: non-{@code STANDARD} {@link IndexMode} on a dataset, or
     * branch-cap exceeded. Designed
     * to run once on the parsed plan before pre-analysis, so the analyzer sees {@code UnresolvedExternalRelation} leaves.
     *
     * @param resolutions per-relation resolution keyed by relation identity (see {@link DatasetResolver}). A relation
     *                    absent from the map (e.g. remote-prefixed, or no pattern could match a dataset name) is left
     *                    unchanged.
     * @param crossProjectEnabled whether cross-project search (CPS) is active; when {@code true}, a wildcard that
     *                    matched a dataset is kept alongside the dataset so the remote (linked-project) half still
     *                    resolves — see {@link #rewriteOne}.
     * @param pragmas the request query pragmas. A set {@code max_branch_count_per_merge} pragma overrides {@code flags}.
     * @param flags the coordinator's live {@link EsqlFlags}, including {@code esql.query.max_branch_count_per_merge}.
     */
    public static LogicalPlan rewrite(
        LogicalPlan parsed,
        ProjectMetadata projectMetadata,
        Map<UnresolvedRelation, DatasetResolution> resolutions,
        boolean crossProjectEnabled,
        QueryPragmas pragmas,
        EsqlFlags flags
    ) {
        return rewrite(
            parsed,
            projectMetadata,
            resolutions,
            crossProjectEnabled,
            maxBranchCountPerMerge(pragmas, flags),
            maxBranchCountPerMergeSource(pragmas)
        );
    }

    static LogicalPlan rewrite(
        LogicalPlan parsed,
        ProjectMetadata projectMetadata,
        Map<UnresolvedRelation, DatasetResolution> resolutions,
        boolean crossProjectEnabled,
        int maxBranchCountPerMerge,
        String maxBranchCountPerMergeSource
    ) {
        if (projectMetadata == null) {
            return parsed;
        }
        DatasetMetadata datasetMetadata = DatasetMetadata.get(projectMetadata);
        if (datasetMetadata.datasets().isEmpty()) {
            return parsed;
        }
        DataSourceMetadata dataSourceMetadata = DataSourceMetadata.get(projectMetadata);
        return parsed.transformUp(UnresolvedRelation.class, r -> {
            DatasetResolution resolution = resolutions.get(r);
            if (resolution == null) {
                return r;
            }
            return rewriteOne(
                r,
                datasetMetadata,
                dataSourceMetadata,
                resolution,
                crossProjectEnabled,
                maxBranchCountPerMerge,
                maxBranchCountPerMergeSource
            );
        });
    }

    /** Resolved {@code max_branch_count_per_merge}: a set query pragma overrides {@link EsqlFlags#maxBranchCountPerMerge()}. */
    private static int maxBranchCountPerMerge(QueryPragmas pragmas, EsqlFlags flags) {
        return pragmas.maxBranchCountPerMerge(flags.maxBranchCountPerMerge());
    }

    /** Label for whichever knob supplied {@link #maxBranchCountPerMerge(QueryPragmas, EsqlFlags)}. */
    private static String maxBranchCountPerMergeSource(QueryPragmas pragmas) {
        return pragmas.maxBranchCountPerMergeLimitSource(EsqlFlags.ESQL_MAX_BRANCH_COUNT_PER_MERGE.getKey());
    }

    private static LogicalPlan rewriteOne(
        UnresolvedRelation relation,
        DatasetMetadata datasets,
        DataSourceMetadata dataSources,
        DatasetResolution resolution,
        boolean crossProjectEnabled,
        int maxBranchCountPerMerge,
        String maxBranchCountPerMergeSource
    ) {
        if (resolution.explicitUnauthorized().isEmpty() == false) {
            // An explicitly-named dataset the caller can't read — same error (and 400) a missing index gives, so an
            // unauthorized dataset is indistinguishable from a nonexistent name. No existence oracle.
            throw new VerificationException("Unknown index [" + resolution.explicitUnauthorized().iterator().next() + "]");
        }

        // A closed dataset, or one whose data source is closed, is refused when the FROM names it, and silently skipped when only
        // a wildcard reaches it, as a closed index is. The refusal is not a cluster block, so it is not the error a closed index gives.
        Set<String> namedInRelation = exactNames(patternsOf(relation));
        List<String> datasetNames = new ArrayList<>();
        for (String name : resolution.resolvedExternalDatasets()) {
            if (datasets.get(name) == null) {
                // Resolved from the cluster state at resolution time, but created after this query took its snapshot. A wildcard
                // skips it, as if it had been created a moment later. A name the query gave cannot be dropped silently: the
                // other targets would answer alone, so it fails as an unknown index, like a lone FROM <name> does.
                if (namedInRelation.contains(name)) {
                    throw new VerificationException("Unknown index [" + name + "]");
                }
                continue;
            }
            if (isClosed(name, datasets, dataSources) == false) {
                datasetNames.add(name);
            } else if (namedInRelation.contains(name)) {
                throw new DatasetClosedException(name);
            }
        }

        if (datasetNames.isEmpty()) {
            // Nothing resolved here: the relation flows through to index resolution unchanged. Note this
            // path is reached even when the relation has non-dataset targets — an ordinary FROM <index> looks exactly
            // like this and must not be rejected as a "mix".
            return relation;
        }
        if (relation.indexMode() != null && relation.indexMode() != IndexMode.STANDARD) {
            String message = switch (relation.indexMode()) {
                case TIME_SERIES -> "TS command is not supported for datasets; dataset(s) requested: " + datasetNames;
                case LOOKUP -> "LOOKUP JOIN against a dataset is not supported; dataset(s) requested: " + datasetNames;
                case LOGSDB -> "LOGSDB index mode on FROM <dataset> is not supported; dataset(s) requested: " + datasetNames;
                default -> "FROM <dataset> with index mode ["
                    + relation.indexMode().getName()
                    + "] is not supported; dataset(s) requested: "
                    + datasetNames;
            };
            throw new VerificationException(message);
        }
        Set<String> nonDatasetNamesList = resolution.nonDatasetNames();

        // One rail for every FROM shape — dataset-only and heterogeneous (index + dataset). The non-remotable-abstraction
        // CPS rule (a remote view is invisible, a remote dataset is invisible, and a remote index of the same name reads) must
        // hold uniformly, so the cross-project siblings below are appended regardless of whether the FROM also names
        // local indices. Keeping the two shapes on one path is what stops them drifting.
        LinkedHashMap<String, LogicalPlan> branches = new LinkedHashMap<>();
        LinkedHashMap<String, BranchIdentity> identities = new LinkedHashMap<>();
        for (String name : datasetNames) {
            branches.put(name, buildDatasetBranch(name, datasets, dataSources, relation.source(), relation.metadataFields()));
            identities.put(name, BranchIdentity.dataset(name));
        }

        // Index branch: the concrete local non-dataset names plus, under cross-project, any preserved positive
        // wildcards — joined into one UnresolvedRelation so the resolver dedups a local index matched by both a
        // concrete name and a wildcard (no double read) and the wildcard's remote half reaches field-caps (closing
        // #151977's dropped-remote-wildcard gap). A remote view the wildcard matches is ignored; a remote dataset
        // is not matched at all. METADATA fields ride along so _index/_id resolve on the index rows.
        List<String> indexBranch = new ArrayList<>(nonDatasetNamesList);
        if (crossProjectEnabled) {
            indexBranch.addAll(crossProjectPatternsToPreserve(patternsOf(relation)));
        }
        if (indexBranch.isEmpty() == false) {
            // The null key marks the bare-plan branch, matching the ViewResolver/ViewCompaction convention.
            branches.put(
                null,
                new UnresolvedRelation(
                    relation.source(),
                    new IndexPattern(relation.source(), String.join(",", indexBranch)),
                    relation.frozen(),
                    relation.metadataFields(),
                    relation.indexMode(),
                    relation.unresolvedMessage()
                )
            );
            identities.put(null, BranchIdentity.INDEX);
        }

        // Cap the real-read branches (datasets + the index branch) here, BEFORE the speculative shadows. A shadow
        // strips when its name has no remote namesake, so it must not consume the rewrite-time budget; a matched
        // shadow is a real read bounded by logical verifier.
        if (branches.size() > maxBranchCountPerMerge) {
            throw new VerificationException(
                "FROM ["
                    + relation.indexPattern().indexPattern()
                    + "] resolved to "
                    + branches.size()
                    + " branches, exceeding the limit of "
                    + maxBranchCountPerMerge
                    + " set by the "
                    + maxBranchCountPerMergeSource
                    + ". Narrow the pattern, exclude some datasets, or split into multiple queries."
            );
        }

        // CPS: an exact (non-wildcard) dataset name has no wildcard to re-emit, so its remote half rides a
        // DatasetShadowRelation — a remote index of the same name federates in, a remote view of the same name is ignored,
        // and a remote dataset of the same name is invisible. See DatasetShadowRelation for the full lifecycle. This
        // stays inert until datasets exist: datasetNames is non-empty only once datasets are registered, which dataset
        // registration gating controls (see Federation) — this method enforces no flag check of its own.
        if (crossProjectEnabled) {
            for (DatasetShadowRelation shadow : crossProjectExactNameShadows(relation, datasetNames)) {
                // A shadow's name is its dataset's name, which already keys the dataset branch — uniquify. A resolved
                // shadow is a plain remote-index read, so it carries INDEX identity, like ViewResolver's view shadows.
                branches.put(uniqueKey(branches, shadow.datasetName()), shadow);
            }
        }

        if (branches.size() == 1) {
            return branches.values().iterator().next();
        }
        return new BranchPlan(relation.source(), branches, identities, List.of());
    }

    /** Uniquifies {@code key} against the branch map ({@code "ds"} → {@code "ds~2"}), like {@code ViewCompaction.makeUniqueKey}. */
    private static String uniqueKey(Map<String, LogicalPlan> branches, String key) {
        String candidate = key;
        int counter = 2;
        while (branches.containsKey(candidate)) {
            candidate = key + "~" + counter++;
        }
        return candidate;
    }

    /**
     * Returns {@code true} if any positive part of {@code patterns} could match a registered dataset
     * name. False positives are fine (slow path runs); false negatives would miss datasets, so this
     * must be at least as permissive as the full resolver.
     */
    static boolean anyPatternCouldMatchDataset(List<String> patterns, Set<String> datasetNames, boolean wildcardsMatchDatasets) {
        if (datasetNames.isEmpty()) {
            return false;
        }
        if (wildcardsMatchDatasets == false) {
            // Datasets match only exact names — reuse the same exact-name notion resolve() applies (single source of
            // truth), so the pre-check and the real resolution can't drift.
            for (String name : exactNames(patterns)) {
                if (datasetNames.contains(name)) {
                    return true;
                }
            }
            return false;
        }
        for (String pattern : patterns) {
            if (pattern.isEmpty() || pattern.charAt(0) == '-') {
                continue;
            }
            // Date math (e.g. <logs-{now/d}>) needs the resolver's evaluator — fall through.
            if (pattern.charAt(0) == '<') {
                return true;
            }
            for (String dataset : datasetNames) {
                if (Regex.simpleMatch(pattern, dataset)) {
                    return true;
                }
            }
        }
        return false;
    }

    /** The exact (non-wildcard, non-exclusion) names in {@code patterns}, with date math evaluated. */
    static Set<String> exactNames(List<String> patterns) {
        Set<String> exact = new LinkedHashSet<>();
        for (String pattern : patterns) {
            if (isWildcardOrExclusion(pattern)) {
                continue;
            }
            exact.add(IndexNameExpressionResolver.resolveDateMathExpression(pattern));
        }
        return exact;
    }

    /**
     * The FROM parts that name something exactly — no wildcard, no exclusion — in their original text, date math
     * left unresolved so the resolver and the security filter evaluate it as they would for any other request.
     * <p>
     * With {@code wildcards_match_datasets} off these are the only parts that can reach a dataset, so they are also the
     * only parts that should reach the security filter: expanding a wildcard there lets
     * {@code ViewAndDatasetDlsFlsRequestInterceptor} reject the whole request over a DLS/FLS dataset this request
     * will never read.
     */
    public static String[] exactPatterns(String[] patterns) {
        List<String> exact = new ArrayList<>(patterns.length);
        for (String pattern : patterns) {
            if (isWildcardOrExclusion(pattern) == false) {
                exact.add(pattern);
            }
        }
        return exact.toArray(String[]::new);
    }

    /** A FROM part that contributes no exact name: empty, an exclusion ({@code -x}), or a wildcard. */
    private static boolean isWildcardOrExclusion(String pattern) {
        return pattern.isEmpty() || pattern.charAt(0) == '-' || Regex.isSimpleMatchPattern(pattern);
    }

    /** Splits a relation's FROM pattern string into its comma-separated parts. */
    static List<String> patternsOf(UnresolvedRelation relation) {
        return Arrays.asList(Strings.splitStringByCommaToArray(relation.indexPattern().indexPattern()));
    }

    /**
     * The patterns to re-emit as an {@link UnresolvedRelation} so cross-project (CPS) resolution can reach indices in
     * linked projects that a wildcard also matched. Positive wildcards are preserved — an exact dataset name is fully
     * handled by its external relation and needs no remote pass; exclusions ride along so they still apply to the
     * remote half. Returns empty when no positive wildcard is present (an exclusion-only relation has nothing to
     * match). Mirrors the wildcard pass-through in {@code ViewResolver.buildOrderedSubqueries}.
     */
    static List<String> crossProjectPatternsToPreserve(List<String> patterns) {
        List<String> preserved = new ArrayList<>();
        boolean hasPositiveWildcard = false;
        for (String pattern : patterns) {
            if (pattern.isEmpty()) {
                continue;
            }
            if (pattern.charAt(0) == '-') {
                preserved.add(pattern);
            } else if (Regex.isSimpleMatchPattern(pattern)) {
                preserved.add(pattern);
                hasPositiveWildcard = true;
            }
        }
        return hasPositiveWildcard ? preserved : List.of();
    }

    /**
     * Whether an admin closed {@code name}, or its data source. A dataset whose data source is not registered is not closed:
     * {@link #buildDatasetBranch} reports that state. This is the one definition of "closed" for queries, for the view warning
     * and for the {@code effective_state} of the dataset GET, so they cannot disagree.
     */
    public static boolean isClosed(String name, DatasetMetadata datasets, DataSourceMetadata dataSources) {
        Dataset dataset = datasets.get(name);
        if (dataset == null) {
            return false;
        }
        return isClosed(dataset, dataSources.get(dataset.dataSource().getName()));
    }

    /** The same answer for a dataset already bound to its data source, as one written in the query is. */
    public static boolean isClosed(Dataset dataset, @Nullable DataSource parent) {
        return dataset.enabled() == false || (parent != null && parent.enabled() == false);
    }

    private static LogicalPlan buildDatasetBranch(
        String name,
        DatasetMetadata datasets,
        DataSourceMetadata dataSources,
        Source source,
        List<NamedExpression> metadataFields
    ) {
        Dataset dataset = datasets.get(name);
        DataSource parent = dataSources.get(dataset.dataSource().getName());
        // DataSourceService.deleteDataSources rejects (409) on orphans, so a null parent here
        // means a broken-invariant state (e.g. corrupt cluster-state restore) — throw with context.
        if (parent == null) {
            throw new IllegalStateException(
                "dataset [" + name + "] references unknown data source [" + dataset.dataSource().getName() + "]"
            );
        }
        return datasetRelation(source, parent, dataset, name, metadataFields);
    }

    /**
     * The relation a definition that was never registered is read through. It names no dataset: the definition was
     * validated as a registration, which requires a name, so its {@code Dataset} carries a placeholder that this
     * keeps out of the relation and its config.
     */
    public static UnresolvedExternalRelation inlineRelation(Source source, BoundDataset bound, List<NamedExpression> metadataFields) {
        return datasetRelation(source, bound.dataSource(), bound.dataset(), null, metadataFields);
    }

    /**
     * The relation a dataset is read through, whether it was registered or written in the query: its resource as the
     * path, the config {@link #datasetConfig(DataSource, Dataset, String)} builds, and its declared mapping.
     *
     * @param datasetName the registered dataset's name, or {@code null} for a read with no dataset name
     */
    private static UnresolvedExternalRelation datasetRelation(
        Source source,
        DataSource parent,
        Dataset dataset,
        @Nullable String datasetName,
        List<NamedExpression> metadataFields
    ) {
        Literal path = Literal.keyword(source, dataset.resource());
        Map<String, Object> config = datasetConfig(parent, dataset, datasetName);
        return new UnresolvedExternalRelation(source, path, config, metadataFields, datasetName, dataset.mapping());
    }

    /**
     * The query-time config a dataset is read under: its own settings, its data source's settings under
     * {@link ExternalSourceResolver#DATASOURCE_CONFIG_KEY}, the dataset context, and the
     * {@link DefinitionVersion} of the two definitions. Built once, on the coordinator, and carried in the plan;
     * the executing node reads it as carried. For a registered dataset only: it names the read by
     * {@code dataset.name()}, which for a definition read inline is a placeholder.
     */
    public static Map<String, Object> datasetConfig(DataSource parent, Dataset dataset) {
        return datasetConfig(parent, dataset, dataset.name());
    }

    /**
     * The same config, told what to call the read.
     *
     * @param datasetName the name a diagnostic and a telemetry label report, or {@code null} when there is no
     *                    registered dataset to name
     */
    static Map<String, Object> datasetConfig(DataSource parent, Dataset dataset, @Nullable String datasetName) {
        Map<String, Object> merged = mergeSettings(parent, dataset, datasetName);
        // Everything cached about this dataset's files is derived from these two definitions, so it is
        // addressed by a version of them. An edit to either takes the derived entries out of reach
        // without anything having to notice the edit and invalidate them.
        merged.put(DefinitionVersion.CONFIG_KEY, DefinitionVersion.of(dataset, parent));
        return merged;
    }

    /**
     * Builds a {@link DatasetShadowRelation} for each exact (non-wildcard, flat) dataset name in {@code datasetNames}
     * that the relation named with a concrete pattern, so the remote half of that name reaches the lenient linked pass.
     * Mirrors {@code ViewResolver}'s OPTIONAL-shadow branch: each shadow's pattern is the exact name followed by the
     * relation's trailing exclusions, so the remote resolution honors the same exclusions the local FROM did.
     * <p>
     * Only exact names produce shadows here — wildcards are already handled by {@link #crossProjectPatternsToPreserve}
     * (re-emitted as an {@link UnresolvedRelation}, which the strict main pass resolves). A remote-prefixed FROM never
     * reaches {@code rewriteOne} (see {@link #hasRemotePattern}), so every pattern here is flat.
     */
    static List<DatasetShadowRelation> crossProjectExactNameShadows(UnresolvedRelation relation, List<String> datasetNames) {
        List<String> patterns = patternsOf(relation);
        Set<String> datasetNameSet = new LinkedHashSet<>(datasetNames);
        List<DatasetShadowRelation> shadows = new ArrayList<>();
        Set<String> seen = new LinkedHashSet<>();
        for (int i = 0; i < patterns.size(); i++) {
            String pattern = patterns.get(i);
            if (isWildcardOrExclusion(pattern)) {
                continue;
            }
            // Resolve date-math so a literal-named dataset with a date suffix matches its authorized name.
            String name = IndexNameExpressionResolver.resolveDateMathExpression(pattern);
            if (datasetNameSet.contains(name) == false || seen.add(name) == false) {
                continue;
            }
            // Exclusions are positional (ES applies them left-to-right): only those appearing AFTER this name narrow it.
            // Mirrors ViewResolver.collectExclusionsAfterPosition.
            List<String> shadowPattern = new ArrayList<>();
            shadowPattern.add(name);
            for (int p = i + 1; p < patterns.size(); p++) {
                String later = patterns.get(p);
                if (later.isEmpty() == false && later.charAt(0) == '-') {
                    shadowPattern.add(later);
                }
            }
            shadows.add(
                new DatasetShadowRelation(relation.source(), name, LinkedIndexPattern.Kind.OPTIONAL, String.join(",", shadowPattern))
            );
        }
        return shadows;
    }

    /**
     * Dataset format settings at the top level; data-source auth/connection settings stored under
     * {@link ExternalSourceResolver#DATASOURCE_CONFIG_KEY} so they are kept separate from format
     * options. {@link ExternalSourceResolver#storageConfig} flattens the sub-map before passing
     * settings to a storage provider; {@link ExternalSourceResolver#planConfig} strips it before
     * embedding config in plan nodes (avoiding serialization of credential objects). A secret forwards
     * its raw value — an encrypted secret carries an {@code EncryptedData} the data-node decryption step
     * recognizes by type.
     * <p>
     * {@link RemovedParquetDatasetSettings} keys are dropped from the dataset map so a stored
     * document from before those kill-switches were removed still plans; PUT and WITH reject them.
     * {@code region} is stripped from the {@code _datasource} sub-map before merging — it is a
     * dataset-level key and must not be inherited from the parent data source. The strip is
     * hardcoded here rather than driven by {@code FileDataSourceValidator.additionalDatasetKeys}
     * because {@code DatasetRewriter} has no access to plugin validators; making it plugin-driven
     * would require either threading a {@code Function<type, nonInheritedKeys>} through the static
     * call chain or storing the keys on {@code DataSource} in cluster state. {@code region} is
     * the only such key today, and retiring it from the data-source vocabulary entirely is not
     * planned, so the hardcoded strip is intentional.
     */
    private static Map<String, Object> mergeSettings(DataSource parent, Dataset dataset, @Nullable String datasetName) {
        Map<String, Object> merged = new HashMap<>();
        merged.putAll(dataset.settings());
        merged.keySet().removeAll(RemovedParquetDatasetSettings.KEYS);
        // Legacy stored documents omit schema_resolution. Hydrate union_by_name on the query config
        // only so those lakes keep extra columns / widening. Do not write cluster state.
        if (merged.get(ExternalSourceResolver.CONFIG_SCHEMA_RESOLUTION) == null) {
            merged.put(ExternalSourceResolver.CONFIG_SCHEMA_RESOLUTION, FormatReader.SchemaResolution.UNION_BY_NAME.configName());
        }
        if (parent.settings().isEmpty() == false) {
            Map<String, Object> dsSettings = new HashMap<>();
            for (Map.Entry<String, DataSourceSetting> e : parent.settings()) {
                dsSettings.put(e.getKey(), e.getValue().secret() ? e.getValue().rawValue() : e.getValue().nonSecretValue());
            }
            // region is a dataset-level key; a data-source-level value is never inherited.
            dsSettings.remove("region");
            merged.put(ExternalSourceResolver.DATASOURCE_CONFIG_KEY, dsSettings);
        }
        // Attach dataset context so operators can annotate classified failures without the full path.
        // Stripped from storageConfig() before reaching any provider; never sent to the object store.
        Map<String, Object> context = new HashMap<>();
        if (datasetName != null) {
            context.put("dataset", datasetName);
        }
        context.put("datasource", parent.name());
        context.put("type", parent.type());
        merged.put(ExternalSourceResolver.DATASET_CONTEXT_KEY, Map.copyOf(context));
        return merged;
    }

    /**
     * Per-relation result of {@link #resolve}: the external dataset names the relation resolved to (security-filtered
     * to those the caller may read), the concrete non-dataset names resolved from the same pattern (drives
     * heterogeneous-FROM {@link BranchPlan} building), and the explicitly-named datasets absent from the resolved set
     * (surfaced by {@link #rewriteOne} as {@code Unknown index}).
     */
    public record DatasetResolution(Set<String> resolvedExternalDatasets, Set<String> nonDatasetNames, Set<String> explicitUnauthorized) {}
}
