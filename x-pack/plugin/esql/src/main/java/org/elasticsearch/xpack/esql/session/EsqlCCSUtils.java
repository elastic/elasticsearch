/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.session;

import org.elasticsearch.ElasticsearchSecurityException;
import org.elasticsearch.ElasticsearchStatusException;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.fieldcaps.FieldCapabilitiesFailure;
import org.elasticsearch.action.fieldcaps.RemoteDatasetNotSupportedException;
import org.elasticsearch.action.fieldcaps.RemoteResourceNotSupportedException;
import org.elasticsearch.action.fieldcaps.RemoteViewNotSupportedException;
import org.elasticsearch.action.search.ShardSearchFailure;
import org.elasticsearch.action.support.IndexComponentSelector;
import org.elasticsearch.action.support.IndicesOptions;
import org.elasticsearch.cluster.metadata.IndexNameExpressionResolver;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.regex.Regex;
import org.elasticsearch.compute.operator.DriverCompletionInfo;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Tuple;
import org.elasticsearch.index.IndexNotFoundException;
import org.elasticsearch.indices.IndicesExpressionGrouper;
import org.elasticsearch.license.XPackLicenseState;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.transport.ConnectTransportException;
import org.elasticsearch.transport.NoSuchRemoteClusterException;
import org.elasticsearch.transport.RemoteClusterAware;
import org.elasticsearch.transport.RemoteTransportException;
import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.esql.action.EsqlExecutionInfo;
import org.elasticsearch.xpack.esql.action.EsqlExecutionInfo.Cluster;
import org.elasticsearch.xpack.esql.analysis.Analyzer;
import org.elasticsearch.xpack.esql.index.IndexResolution;
import org.elasticsearch.xpack.esql.plan.IndexPattern;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

import static java.util.stream.Collectors.joining;
import static java.util.stream.Collectors.toSet;

public class EsqlCCSUtils {

    private EsqlCCSUtils() {}

    static Map<String, List<FieldCapabilitiesFailure>> groupFailuresPerCluster(List<FieldCapabilitiesFailure> failures) {
        Map<String, List<FieldCapabilitiesFailure>> perCluster = new HashMap<>();
        for (FieldCapabilitiesFailure failure : failures) {
            String cluster = RemoteClusterAware.splitIndexName(failure.getIndices()[0]).getClusterGroupingKey();
            perCluster.computeIfAbsent(cluster, k -> new ArrayList<>()).add(failure);
        }
        return perCluster;
    }

    static Map<String, FieldCapabilitiesFailure> determineUnavailableRemoteClusters(Map<String, List<FieldCapabilitiesFailure>> failures) {
        Map<String, FieldCapabilitiesFailure> unavailableRemotes = new HashMap<>(failures.size());
        for (var e : failures.entrySet()) {
            if (RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY.equals(e.getKey())) {
                continue;
            }
            if (e.getValue().stream().allMatch(f -> ExceptionsHelper.isRemoteUnavailableException(f.getException()))) {
                unavailableRemotes.put(e.getKey(), e.getValue().get(0));
            }
        }
        return unavailableRemotes;
    }

    /**
     * ActionListener that receives LogicalPlan or error from logical planning.
     * Any Exception sent to onFailure stops processing, but not all are fatal (return a 4xx or 5xx), so
     * the onFailure handler determines whether to return an empty successful result or a 4xx/5xx error.
     */
    abstract static class CssPartialErrorsActionListener implements ActionListener<Versioned<LogicalPlan>> {
        private final Configuration configuration;
        private final EsqlExecutionInfo executionInfo;
        private final ActionListener<Versioned<Result>> listener;

        CssPartialErrorsActionListener(
            Configuration configuration,
            EsqlExecutionInfo executionInfo,
            ActionListener<Versioned<Result>> listener
        ) {
            this.configuration = configuration;
            this.executionInfo = executionInfo;
            this.listener = listener;
        }

        @Override
        public void onFailure(Exception e) {
            if (returnSuccessWithEmptyResult(executionInfo, e)) {
                updateExecutionInfoToReturnEmptyResult(executionInfo, e);
                listener.onResponse(
                    new Versioned<>(
                        new Result(Analyzer.NO_FIELDS, List.of(), Map.of(), configuration, DriverCompletionInfo.EMPTY, executionInfo),
                        TransportVersion.current()
                    )
                );
            } else {
                listener.onFailure(e);
            }
        }
    }

    /**
     * Whether to return an empty result (HTTP status 200) for a CCS rather than a top level 4xx/5xx error.
     * <p>
     * For cases where field-caps had no indices to search and the remotes were unavailable, we
     * return an empty successful response (200) if all remotes are marked with skip_unavailable=true.
     * <p>
     * Note: a follow-on PR will expand this logic to handle cases where no indices could be found to match
     * on any of the requested clusters.
     */
    static boolean returnSuccessWithEmptyResult(EsqlExecutionInfo executionInfo, Exception e) {
        if (executionInfo.isCrossClusterSearch() == false) {
            return false;
        }

        if (e instanceof NoClustersToSearchException || ExceptionsHelper.isRemoteUnavailableException(e)) {
            for (String clusterAlias : executionInfo.clusterAliases()) {
                // Check if we have any remotes that can't be skipped on failure.
                if (clusterAlias.equals(RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY) == false
                    && executionInfo.shouldSkipOnFailure(clusterAlias) == false) {
                    return false;
                }
            }
            return true;
        }
        return false;
    }

    static void updateExecutionInfoToReturnEmptyResult(EsqlExecutionInfo executionInfo, Exception e) {
        // This applies even for subplans - if we had an error and have to skip a cluster, then it will remain skipped.
        executionInfo.markEndQuery();
        Exception exceptionForResponse;
        if (e instanceof ConnectTransportException) {
            // when field-caps has no field info (since no clusters could be connected to or had matching indices)
            // it just throws the first exception in its list, so this odd special handling is here is to avoid
            // having one specific remote alias name in all failure lists in the metadata response
            exceptionForResponse = new RemoteTransportException("connect_transport_exception - unable to connect to remote cluster", null);
        } else {
            exceptionForResponse = e;
        }
        for (String clusterAlias : executionInfo.clusterAliases()) {
            executionInfo.swapCluster(clusterAlias, (k, v) -> {
                EsqlExecutionInfo.Cluster.Builder builder = new EsqlExecutionInfo.Cluster.Builder(v).setTook(executionInfo.overallTook())
                    .setTotalShards(0)
                    .setSuccessfulShards(0)
                    .setSkippedShards(0)
                    .setFailedShards(0);
                if (RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY.equals(clusterAlias)) {
                    // never mark local cluster as skipped
                    builder.setStatus(EsqlExecutionInfo.Cluster.Status.SUCCESSFUL);
                } else {
                    builder.setStatus(EsqlExecutionInfo.Cluster.Status.SKIPPED);
                    // add this exception to the failures list only if there is no failure already recorded there
                    if (v.getFailures().isEmpty()) {
                        builder.addFailures(List.of(new ShardSearchFailure(exceptionForResponse)));
                    }
                }
                return builder.build();
            });
        }
    }

    static String createQualifiedLookupIndexExpressionFromAvailableClusters(Set<String> lookupIndexScope, String localPattern) {
        return lookupIndexScope.stream()
            .map(clusterAlias -> RemoteClusterAware.buildRemoteIndexName(clusterAlias, localPattern))
            .collect(joining(","));
    }

    static Set<String> onlyRunning(EsqlExecutionInfo executionInfo, Set<String> clusterAliases) {
        if (executionInfo.getClusters().isEmpty()) {
            return Set.of(RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY);// Happens when joining to ROW
        }
        // Use a LinkedHashSet so the local cluster (added below) is always iterated last, giving a deterministic qualified lookup
        // expression (e.g. "cluster-a:idx,idx" rather than a hash-ordered variant) for error messages.
        Set<String> running = new LinkedHashSet<>(
            executionInfo.getRunningClusterAliases().filter(clusterAliases::contains).collect(toSet())
        );
        // This is validated by CrossClusterSubqueryIT.testSubqueryWithRowAndLookupIndicesMissingOnClustersReferencedBySubquery
        // It happens when lookup join is in the main query, and the subqueries have ROW and remote index patterns, the remote cluster
        // presents in executionInfo
        if (clusterAliases.contains(RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY)) {
            running.add(RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY);
        }
        return running;
    }

    static void updateExecutionInfoWithUnavailableClusters(
        EsqlExecutionInfo execInfo,
        Map<String, List<FieldCapabilitiesFailure>> failures
    ) {
        Map<String, FieldCapabilitiesFailure> unavailable = determineUnavailableRemoteClusters(failures);
        for (Map.Entry<String, FieldCapabilitiesFailure> entry : unavailable.entrySet()) {
            String clusterAlias = entry.getKey();
            boolean skipUnavailable = execInfo.getCluster(clusterAlias).isSkipUnavailable();
            RemoteTransportException e = new RemoteTransportException(
                Strings.format("Remote cluster [%s] (with setting skip_unavailable=%s) is not available", clusterAlias, skipUnavailable),
                entry.getValue().getException()
            );
            if (skipUnavailable) {
                markClusterWithFinalStateAndNoShards(execInfo, clusterAlias, EsqlExecutionInfo.Cluster.Status.SKIPPED, e);
            } else {
                throw e;
            }
        }
    }

    /**
     * Check per-cluster failures for remote non-remotable-abstraction errors — views and datasets — thrown by remote
     * clusters during field resolution. Neither is supported across clusters (views never; datasets not yet, in TP), so
     * any such error must fail the entire query regardless of whether other clusters succeeded.
     * <p>
     * Both kinds are collected in a single pass and reported together via one {@link RemoteResourceNotSupportedException},
     * so a query that matches a remote view on one cluster and a remote dataset on another surfaces both at once rather
     * than whichever kind happened to be checked first.
     */
    static void checkForRemoteResourceErrors(Map<String, List<FieldCapabilitiesFailure>> failures) {
        List<String> views = new ArrayList<>();
        List<String> datasets = new ArrayList<>();
        for (var entry : failures.entrySet()) {
            for (FieldCapabilitiesFailure failure : entry.getValue()) {
                Throwable cause = ExceptionsHelper.unwrapCause(failure.getException());
                // A remote that hosts both kinds already combined them into RemoteResourceNotSupportedException; a remote
                // with a single kind reports the per-kind exception. Collect from whichever shape arrived.
                if (cause instanceof RemoteResourceNotSupportedException resourceEx) {
                    views.addAll(resourceEx.views());
                    datasets.addAll(resourceEx.datasets());
                } else if (cause instanceof RemoteViewNotSupportedException viewEx) {
                    views.addAll(viewEx.views());
                } else if (cause instanceof RemoteDatasetNotSupportedException datasetEx) {
                    datasets.addAll(datasetEx.datasets());
                }
            }
        }
        if (views.isEmpty() == false || datasets.isEmpty() == false) {
            throw new RemoteResourceNotSupportedException(views, datasets);
        }
    }

    /**
     * Update the state for clusters that returned zero matching indices — fail the query, mark the cluster as skipped, or mark it as done.
     * @param executionInfo - The per-cluster CCS state
     * @param indexResolutions - The collection of IndexResolution objects produced by field-caps
     * @param usedFilter - Whether the query had a request-level filter.
     */
    static void updateExecutionInfoWithClustersWithNoMatchingIndices(
        EsqlExecutionInfo executionInfo,
        Collection<IndexResolution> indexResolutions,
        Collection<IndexResolution> linkedResolution,
        boolean usedFilter
    ) {
        if (executionInfo.clusterInfo.isEmpty()) {
            return;
        }
        // Get the clusters which are still running, and we will check whether they have any matching indices.
        // NOTE: we assume that updateExecutionInfoWithUnavailableClusters() was already run and took care of unavailable clusters.
        final Set<String> clustersWithNoMatchingIndices = executionInfo.getRunningClusterAliases().collect(toSet());
        for (IndexResolution indexResolution : indexResolutions) {
            for (String indexName : indexResolution.resolvedIndices()) {
                clustersWithNoMatchingIndices.remove(RemoteClusterAware.splitIndexName(indexName).getClusterGroupingKey());
            }
        }
        for (IndexResolution indexResolution : linkedResolution) {
            for (String indexName : indexResolution.resolvedIndices()) {
                clustersWithNoMatchingIndices.remove(RemoteClusterAware.splitIndexName(indexName).getClusterGroupingKey());
            }
        }
        /*
         * Rules enforced at planning time around non-matching indices
         * 1. fail query if no matching indices on any cluster (VerificationException) - that is handled elsewhere
         * 2. fail query if a cluster has no matching indices *and* a concrete index was specified - handled here
         */
        StringBuilder fatalErrorMessage = null;
        /*
         * These are clusters in the original request that are not present in the field-caps response. They were
         * specified with an index expression that matched no indices, so the search on that cluster is done.
         * Mark it as SKIPPED with 0 shards searched and took=0.
         */
        for (String c : clustersWithNoMatchingIndices) {
            var cluster = executionInfo.getCluster(c);
            if (concreteIndexRequested(executionInfo.getIndexExpressions(c))) {
                String error = Strings.format("Unknown index [%s]", cluster.getQualifiedIndexExpression());
                if (executionInfo.shouldSkipOnFailure(c) == false || usedFilter) {
                    if (fatalErrorMessage == null) {
                        fatalErrorMessage = new StringBuilder(error);
                    } else {
                        fatalErrorMessage.append("; ").append(error);
                    }
                }
                if (usedFilter == false) {
                    // A filter can cause field-caps to return zero indices for a pattern that actually exists. If so, we don't want to
                    // prematurely fail — we'll retry without the filter.
                    markClusterWithFinalStateAndNoShards(
                        executionInfo,
                        c,
                        executionInfo.shouldSkipOnFailure(c) ? Cluster.Status.SKIPPED : Cluster.Status.FAILED,
                        new VerificationException(error)
                    );
                }
            } else {
                markClusterWithNoMatchingIndices(executionInfo, c, indexResolutions);
            }
        }
        // When views split a query into multiple branches, each branch gets its own IndexResolution. A branch for an unauthorized
        // concrete index will have an empty resolution that the per-cluster check above misses. Detect these individually.
        for (IndexResolution indexResolution : indexResolutions) {
            if (indexResolution.isValid()
                && indexResolution.resolvedIndices().isEmpty()
                && concreteIndexRequested(indexResolution.get().name())) {
                String clusterAlias = RemoteClusterAware.splitIndexName(indexResolution.get().name()).getClusterGroupingKey();
                // Already handled
                if (clustersWithNoMatchingIndices.contains(clusterAlias) || executionInfo.getCluster(clusterAlias) == null) {
                    continue;
                }
                if (executionInfo.shouldSkipOnFailure(clusterAlias) == false || usedFilter) {
                    String error = Strings.format("Unknown index [%s]", indexResolution.get().name());
                    if (fatalErrorMessage == null) {
                        fatalErrorMessage = new StringBuilder(error);
                    } else {
                        fatalErrorMessage.append("; ").append(error);
                    }
                }
            }
        }

        if (fatalErrorMessage != null) {
            throw new VerificationException(fatalErrorMessage.toString());
        }
    }

    /**
     * A wildcard cluster that matched no indices. Several resolutions can name the same cluster, one per
     * {@link IndexPattern}. A resolution that did not query the cluster has an empty failure list, and marking from
     * each resolution in turn would let that empty list overwrite a real field-caps failure.
     */
    private static void markClusterWithNoMatchingIndices(
        EsqlExecutionInfo executionInfo,
        String clusterAlias,
        Collection<IndexResolution> indexResolutions
    ) {
        boolean sawValid = false;
        boolean sawFailure = false;
        Exception nonIndexNotFound = null;
        for (IndexResolution indexResolution : indexResolutions) {
            if (indexResolution.isValid() == false) {
                continue;
            }
            sawValid = true;
            for (FieldCapabilitiesFailure failure : indexResolution.failures().getOrDefault(clusterAlias, List.of())) {
                sawFailure = true;
                if (nonIndexNotFound == null && ExceptionsHelper.unwrap(failure.getException(), IndexNotFoundException.class) == null) {
                    nonIndexNotFound = failure.getException();
                }
            }
        }
        if (sawValid == false) {
            return;
        }
        if (sawFailure == false) {
            // No matching indices, no concrete index requested, and no error in field-caps; just mark as done.
            markClusterWithFinalStateAndNoShards(executionInfo, clusterAlias, Cluster.Status.SUCCESSFUL, null);
        } else {
            // skip reporting index_not_found exceptions to avoid spamming users with such errors
            // when queries use a remote cluster wildcard, e.g., `*:my-logs*`.
            markClusterWithFinalStateAndNoShards(executionInfo, clusterAlias, Cluster.Status.SKIPPED, nonIndexNotFound);
        }
    }

    /**
     * Whether any of the expressions, each the part of one source pattern, requests a concrete index.
     * See {@link #concreteIndexRequested(String)}.
     */
    static boolean concreteIndexRequested(List<String> indexExpressions) {
        for (String indexExpression : indexExpressions) {
            if (concreteIndexRequested(indexExpression)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether the expression names at least one concrete (non-wildcard) index that must exist, so that resolving
     * it to nothing is an "Unknown index" error rather than an empty result. Exclusions only ever remove names, so
     * they are never requests on their own, and a concrete inclusion stops counting once a later exclusion removes
     * it, mirroring the ordered evaluation in {@code IndexNameExpressionResolver}: {@code index-1,-index-1} and
     * {@code index-1,-index*} request nothing, while {@code index-1,index-2,-index-2} still requests {@code index-1}.
     * <p>
     * As in the resolver, an exclusion only removes names on its own cluster ({@code -*} is local, {@code remote:-*}
     * is remote) and with its own selector (no selector means {@code ::data}). The expression must be a single
     * source pattern: exclusions never reach across from one pattern to another.
     */
    // visible for testing
    static boolean concreteIndexRequested(String indexExpression) {
        if (Strings.isNullOrBlank(indexExpression)) {
            return false;
        }
        Set<ConcreteName> concreteInclusions = new HashSet<>();
        for (String expr : indexExpression.split(",")) {
            if (expr.isEmpty() || expr.startsWith("<") || expr.startsWith("-<")) {
                // skip empty segments and date math expressions
                continue;
            }
            boolean exclusion = expr.startsWith("-");
            RemoteClusterAware.QualifiedIndexExpression qualified = RemoteClusterAware.splitIndexName(exclusion ? expr.substring(1) : expr);
            String local = qualified.indexExpression();
            if (exclusion == false && qualified.clusterAlias() != null && local.startsWith("-")) {
                exclusion = true;
                local = local.substring(1);
            }
            if (local.startsWith("<")) {
                // skip remote date math expressions
                continue;
            }
            Tuple<String, String> resourceAndSelector = IndexNameExpressionResolver.splitSelectorExpression(local);
            String resource = resourceAndSelector.v1();
            String selector = resourceAndSelector.v2() == null ? IndexComponentSelector.DATA.getKey() : resourceAndSelector.v2();
            if (exclusion) {
                excludeFrom(concreteInclusions, qualified.clusterAlias(), resource, selector);
            } else if (expr.indexOf('*') < 0) {
                concreteInclusions.add(new ConcreteName(qualified.getClusterGroupingKey(), resource, selector));
            }
        }
        return concreteInclusions.isEmpty() == false;
    }

    /**
     * Removes the concrete inclusions an exclusion cancels. An exact name on a known cluster is a set lookup, so a long
     * pattern of names and exclusions stays linear. Wildcards are matched one exclusion at a time, as the resolver does,
     * rather than combined into one automaton, whose determinization can exceed Lucene's limit for several complex wildcards.
     * <p>
     * Index resolution does not expand wildcards to hidden indices, except that a wildcard starting with {@code .} matches
     * those whose name starts with {@code .}. Whether an index is hidden is not known here, so a name starting with
     * {@code .} is taken to be hidden: {@code .logs,-*} still requests {@code .logs}, and {@code .logs,-.*} does not.
     * An exact exclusion is not a wildcard and always applies.
     */
    private static void excludeFrom(Set<ConcreteName> concreteInclusions, @Nullable String clusterAlias, String resource, String selector) {
        if (concreteInclusions.isEmpty()) {
            return;
        }
        if (Regex.isSimpleMatchPattern(resource) == false && (clusterAlias == null || Regex.isSimpleMatchPattern(clusterAlias) == false)) {
            String cluster = clusterAlias == null ? RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY : clusterAlias;
            concreteInclusions.remove(new ConcreteName(cluster, resource, selector));
            return;
        }
        ExclusionScope scope = new ExclusionScope(clusterAlias, selector);
        boolean wildcard = Regex.isSimpleMatchPattern(resource);
        boolean matchesHidden = resource.startsWith(".");
        concreteInclusions.removeIf(name -> {
            if (scope.contains(name) == false) {
                return false;
            }
            if (wildcard && matchesHidden == false && name.resource().startsWith(".")) {
                return false;
            }
            return Regex.simpleMatch(resource, name.resource());
        });
    }

    /**
     * A concrete inclusion: the cluster grouping key, the index, alias, view or data stream name, and its selector.
     */
    private record ConcreteName(String cluster, String resource, String selector) {}

    /**
     * Where an exclusion applies: the cluster alias or alias pattern it was qualified with ({@code null} for the local
     * cluster), and its selector.
     */
    private record ExclusionScope(@Nullable String clusterPattern, String selector) {
        boolean contains(ConcreteName name) {
            if (selector.equals(name.selector()) == false) {
                return false;
            }
            boolean local = RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY.equals(name.cluster());
            return clusterPattern == null ? local : local == false && Regex.simpleMatch(clusterPattern, name.cluster());
        }
    }

    // visible for testing
    static void updateExecutionInfoAtEndOfPlanning(EsqlExecutionInfo execInfo) {
        // TODO: this logic assumes a single phase execution model, so it may need to altered once INLINE STATS is made CCS compatible
        execInfo.queryProfile().planning().stop();
        if (execInfo.isCrossClusterSearch() || execInfo.includeExecutionMetadata() == EsqlExecutionInfo.IncludeExecutionMetadata.ALWAYS) {
            for (String clusterAlias : execInfo.clusterAliases()) {
                EsqlExecutionInfo.Cluster cluster = execInfo.getCluster(clusterAlias);
                if (cluster.getStatus() == EsqlExecutionInfo.Cluster.Status.SKIPPED) {
                    execInfo.swapCluster(
                        clusterAlias,
                        (k, v) -> new EsqlExecutionInfo.Cluster.Builder(v).setTook(execInfo.queryProfile().planning().timeTook())
                            .setTotalShards(0)
                            .setSuccessfulShards(0)
                            .setSkippedShards(0)
                            .setFailedShards(0)
                            .build()
                    );
                }
            }
        }
    }

    /**
     * Checks the index expression for the presence of remote clusters.
     * If found, it will ensure that the caller has a valid Enterprise (or Trial) license on the querying cluster
     * as well as initialize the corresponding cluster state in execution info.
     * @throws org.elasticsearch.ElasticsearchStatusException if the license is not valid (or present) for ES|QL CCS search.
     */
    public static void initCrossClusterState(
        IndicesExpressionGrouper indicesGrouper,
        XPackLicenseState licenseState,
        Set<IndexPattern> indexPatterns,
        EsqlExecutionInfo executionInfo
    ) throws ElasticsearchStatusException {
        if (indexPatterns.isEmpty()) {
            return;
        }
        try {
            for (IndexPattern indexPattern : indexPatterns) {
                var groupedIndices = indicesGrouper.groupIndices(
                    IndicesOptions.DEFAULT,
                    Strings.splitStringByCommaToArray(indexPattern.indexPattern()),
                    false
                );

                executionInfo.clusterInfoInitializing(true);
                // initialize the cluster entries in EsqlExecutionInfo before throwing the invalid license error
                // so that the CCS telemetry handler can recognize that this error is CCS-related
                try {
                    groupedIndices.forEach((clusterAlias, indices) -> {
                        executionInfo.initCluster(
                            clusterAlias,
                            EsqlExecutionInfo.LOCAL_CLUSTER_NAME_REPRESENTATION,
                            Strings.arrayToCommaDelimitedString(indices.indices())
                        );
                    });
                } finally {
                    executionInfo.clusterInfoInitializing(false);
                }
            }

            validateCcsLicense(licenseState, executionInfo);
        } catch (NoSuchRemoteClusterException e) {
            if (EsqlLicenseChecker.isCcsAllowed(licenseState)) {
                throw e;
            } else {
                throw EsqlLicenseChecker.invalidLicenseForCcsException(licenseState);
            }
        }
    }

    public static void validateCcsLicense(XPackLicenseState licenseState, EsqlExecutionInfo executionInfo) {
        if (executionInfo.isCrossClusterSearch() && EsqlLicenseChecker.isCcsAllowed(licenseState) == false) {
            throw EsqlLicenseChecker.invalidLicenseForCcsException(licenseState);
        }
    }

    public static void initCrossClusterState(IndexResolution resolution, EsqlExecutionInfo executionInfo) {
        resolution.get().originalIndices().forEach((clusterAlias, indices) -> {
            executionInfo.initCluster(
                clusterAlias,
                EsqlExecutionInfo.ORIGIN_CLUSTER_NAME_REPRESENTATION,
                Strings.collectionToCommaDelimitedString(indices)
            );
        });
        resolution.failures().forEach((clusterAlias, failures) -> {
            executionInfo.initCluster(clusterAlias, EsqlExecutionInfo.ORIGIN_CLUSTER_NAME_REPRESENTATION, "");
        });
    }

    /**
     * Finalize remote clusters that were only involved in sub-plan execution (e.g. an IN-subquery running on a remote cluster while
     * the outer FROM is local). During sub-plan execution, {@code ClusterComputeHandler.updateExecutionInfo} accumulates shard counts
     * and took time but never advances a cluster's status past {@code RUNNING} because {@code isMainPlan()} is {@code false}. After the
     * main plan completes, any cluster still in {@code RUNNING} state was not touched by the main plan; set its final status based on
     * accumulated failures from the sub-plan (PARTIAL if there were failures, SUCCESSFUL otherwise).
     */
    public static void finalizeSubPlanOnlyRemoteClusters(EsqlExecutionInfo executionInfo) {
        for (String clusterAlias : executionInfo.clusterAliases()) {
            if (RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY.equals(clusterAlias)) {
                continue;
            }
            Cluster cluster = executionInfo.getCluster(clusterAlias);
            if (cluster.getStatus() == Cluster.Status.RUNNING) {
                Cluster.Status finalStatus = (Objects.requireNonNullElse(cluster.getFailedShards(), 0) > 0
                    || cluster.getFailures().isEmpty() == false) ? Cluster.Status.PARTIAL : Cluster.Status.SUCCESSFUL;
                executionInfo.swapCluster(clusterAlias, (k, v) -> new Cluster.Builder(v).setStatus(finalStatus).build());
            }
        }
    }

    /**
     * Mark cluster with a final status (success or failure).
     * Most metrics are set to 0 if not set yet, except for "took" which is set to the total time taken so far.
     * The status must be the final status of the cluster, not RUNNING.
     */
    public static void markClusterWithFinalStateAndNoShards(
        EsqlExecutionInfo executionInfo,
        String clusterAlias,
        Cluster.Status status,
        @Nullable Exception ex
    ) {
        assert status != Cluster.Status.RUNNING : "status must be a final state, not RUNNING";
        executionInfo.swapCluster(clusterAlias, (k, v) -> {
            Cluster.Builder builder = new Cluster.Builder(v).setStatus(status)
                .setTook(executionInfo.queryProfile().total().timeSinceStarted())
                .setTotalShards(Objects.requireNonNullElse(v.getTotalShards(), 0))
                .setSuccessfulShards(Objects.requireNonNullElse(v.getSuccessfulShards(), 0))
                .setSkippedShards(Objects.requireNonNullElse(v.getSkippedShards(), 0))
                .setFailedShards(Objects.requireNonNullElse(v.getFailedShards(), 0));
            if (ex != null) {
                builder.addFailures(List.of(new ShardSearchFailure(ex)));
            }
            return builder.build();
        });
    }

    /**
     * Check whether this exception can be tolerated when partial results are on, or should be treated as fatal.
     * @return true if the exception can be tolerated, false if it should be treated as fatal.
     */
    public static boolean canAllowPartial(Exception e) {
        Throwable unwrapped = ExceptionsHelper.unwrapCause(e);
        if (unwrapped instanceof IndexNotFoundException
            || unwrapped instanceof ElasticsearchSecurityException
            || unwrapped instanceof TaskCancelledException) {
            return false;
        }
        return true;
    }

    public static String inClusterName(String clusterAlias) {
        if (RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY.equals(clusterAlias)) {
            return "in local cluster";
        } else {
            return "in remote cluster [" + clusterAlias + "]";
        }
    }
}
