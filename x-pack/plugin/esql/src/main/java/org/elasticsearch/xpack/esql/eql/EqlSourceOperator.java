/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.eql;

import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.search.ShardSearchFailure;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.DriverEarlyTerminationException;
import org.elasticsearch.compute.operator.IsBlockedResult;
import org.elasticsearch.compute.operator.SourceOperator;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Strings;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.transport.RemoteClusterAware;
import org.elasticsearch.xpack.eql.EqlClientException;
import org.elasticsearch.xpack.eql.action.EqlClusterShards;
import org.elasticsearch.xpack.eql.action.EqlSearchAction;
import org.elasticsearch.xpack.eql.action.EqlSearchRequest;
import org.elasticsearch.xpack.eql.action.EqlSearchResponse;
import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.esql.action.EsqlExecutionInfo;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.plan.logical.EqlRelation;
import org.elasticsearch.xpack.esql.plugin.ComputeService;
import org.elasticsearch.xpack.ql.ParsingException;
import org.elasticsearch.xpack.ql.QlClientException;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/**
 * Coordinator-local source operator that delegates to the EQL engine: on first poll it issues a single
 * {@code EqlSearchAction} asynchronously, and once the (bounded) response arrives it holds it and converts its rows
 * into {@link Page}s under the {@code EQL} command's fixed schema, one page per poll. The request runs in the caller's
 * security context, so the user's privileges on the EQL target indices apply.
 *
 * <p>It never blocks a compute thread — while the search is in flight {@link #isBlocked()} returns a listener the
 * driver waits on, and the async action is tracked on the {@link DriverContext} so the driver is not considered
 * finished prematurely.
 */
public class EqlSourceOperator extends SourceOperator {

    public record Factory(
        Client client,
        @Nullable EqlSearchRequest request,
        Set<String> searchedClusters,
        EqlRelation.Mode mode,
        List<Attribute> schema,
        int maxPageRows,
        long maxPageBytes,
        Source source,
        boolean warnOnDefaultSize,
        boolean accumulateShardCounts,
        EsqlExecutionInfo executionInfo,
        String description
    ) implements SourceOperatorFactory {
        // The description is taken at planning time: security rewrites the request's indices in place once the search runs
        // (IndicesRequest.Replaceable), while _tasks and the profile keep reading the description.
        public Factory(
            Client client,
            @Nullable EqlSearchRequest request,
            Set<String> searchedClusters,
            EqlRelation.Mode mode,
            List<Attribute> schema,
            int maxPageRows,
            long maxPageBytes,
            Source source,
            boolean warnOnDefaultSize,
            boolean accumulateShardCounts,
            EsqlExecutionInfo executionInfo
        ) {
            this(
                client,
                request,
                searchedClusters,
                mode,
                schema,
                maxPageRows,
                maxPageBytes,
                source,
                warnOnDefaultSize,
                accumulateShardCounts,
                executionInfo,
                EqlSourceOperator.describe(mode, request)
            );
        }

        @Override
        public String describe() {
            return description;
        }

        @Override
        public SourceOperator get(DriverContext driverContext) {
            return new EqlSourceOperator(
                driverContext,
                client,
                request,
                searchedClusters,
                mode,
                schema,
                maxPageRows,
                maxPageBytes,
                source,
                warnOnDefaultSize,
                accumulateShardCounts,
                executionInfo,
                description
            );
        }
    }

    private static final int MAX_REPORTED_FAILURES = 5;
    private static final String LOCAL_CLUSTER = RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY;
    private static final Pattern FOUND_PROBLEMS = Pattern.compile("Found \\d+ problems?\\R");
    private static final Pattern PROBLEM_START = Pattern.compile("^(?=line -?\\d{1,9}:-?\\d{1,9}: )", Pattern.MULTILINE);
    private static final Pattern LEADING_POSITION = Pattern.compile("line (-?\\d{1,9}):(-?\\d{1,9}): ");
    private static final Pattern EQL_POSITION = Pattern.compile("line (\\d+):(\\d+):");

    private final DriverContext driverContext;
    private final Client client;
    private final EqlSearchRequest request;
    private final Set<String> searchedClusters;
    private final EqlRelation.Mode mode;
    private final List<Attribute> schema;
    private final int maxPageRows;
    private final long maxPageBytes;
    private final Source source;
    private final boolean warnOnDefaultSize;
    private final boolean accumulateShardCounts;
    private final EsqlExecutionInfo executionInfo;
    private final String description;
    private final List<String> indices;
    private final int size;
    private final boolean fieldCapsReused;

    private volatile EqlSourceOperatorStatus.Search search;
    private volatile long processNanos;
    private volatile int pagesEmitted;
    private volatile long rowsEmitted;
    private volatile String failureMessage;

    private boolean requested;
    private boolean finished;
    private SubscribableListener<Void> blocked;
    // The held response keeps its fetch charge on the request breaker until the last page is built or the operator stops.
    private EqlSearchResponse response;
    private volatile EqlPageConverter converter;
    private volatile Exception failure;
    // Guards the close()-vs-response-callback race: Driver.drainAndCloseOperators runs before waitForAsyncActions,
    // so close() can fire while the EQL search is still in flight. Mutations of response/converter/closed are synchronized(this).
    private boolean closed;
    private final Set<String> recordedClusters = ConcurrentHashMap.newKeySet();

    private EqlSourceOperator(
        DriverContext driverContext,
        Client client,
        EqlSearchRequest request,
        Set<String> searchedClusters,
        EqlRelation.Mode mode,
        List<Attribute> schema,
        int maxPageRows,
        long maxPageBytes,
        Source source,
        boolean warnOnDefaultSize,
        boolean accumulateShardCounts,
        EsqlExecutionInfo executionInfo,
        String description
    ) {
        this.driverContext = driverContext;
        this.client = client;
        this.request = request;
        this.searchedClusters = searchedClusters;
        this.mode = mode;
        this.schema = schema;
        this.maxPageRows = maxPageRows;
        this.maxPageBytes = maxPageBytes;
        this.source = source;
        this.warnOnDefaultSize = warnOnDefaultSize;
        this.accumulateShardCounts = accumulateShardCounts;
        this.executionInfo = executionInfo;
        this.description = description;
        this.indices = request == null ? List.of() : List.of(request.indices());
        this.size = request == null ? 0 : request.size();
        this.fieldCapsReused = request != null && request.reusesPreResolvedFieldCaps();
    }

    private void ensureRequested() {
        if (requested) {
            return;
        }
        requested = true;
        blocked = new SubscribableListener<>();
        if (request == null) {
            blocked.onResponse(null);
            return;
        }
        driverContext.addAsyncAction();
        // client.execute delivers every outcome — including a synchronous registration failure such as a
        // TaskCancelledException when the parent task is already banned — through the listener, never by throwing
        // (NodeClient.doExecute forwards those to onFailure), so the async action is always released below.
        client.execute(EqlSearchAction.INSTANCE, request, ActionListener.wrap(eqlResponse -> {
            try {
                search = new EqlSourceOperatorStatus.Search(
                    matches(eqlResponse),
                    eqlResponse.took(),
                    eqlResponse.isTimeout(),
                    eqlResponse.shardFailures().size()
                );
                // isPartial() only flags a still-running async response; a completed one reports lost shards in shardFailures().
                recordPartialResults(eqlResponse);
                recordClusterResults(eqlResponse);
                EqlPageConverter pageConverter = new EqlPageConverter(eqlResponse, mode, schema);
                boolean lostRows;
                synchronized (this) {
                    if (closed) {
                        lostRows = pageConverter.remainingRows() > 0 && executionInfo.isStopped();
                    } else {
                        lostRows = false;
                        if (pageConverter.remainingRows() > 0) {
                            // The EQL transport action releases its own reference once this listener returns.
                            eqlResponse.mustIncRef();
                            response = eqlResponse;
                            converter = pageConverter;
                        }
                    }
                }
                if (lostRows) {
                    markUndeliveredStopPartial();
                }
            } catch (Exception e) {
                failure = e;
                failureMessage = message(e);
            } finally {
                driverContext.removeAsyncAction();
                blocked.onResponse(null);
            }
        }, e -> {
            try {
                if (skipUnavailableClusters(e) == false) {
                    failure = located(e);
                    failureMessage = message(failure);
                }
            } catch (Exception skipFailure) {
                e.addSuppressed(skipFailure);
                failure = e;
                failureMessage = message(e);
            } finally {
                driverContext.removeAsyncAction();
                blocked.onResponse(null);
            }
        }));
        maybeWarnDefaultSize();
    }

    @Override
    public IsBlockedResult isBlocked() {
        ensureRequested();
        return blocked.isDone() ? NOT_BLOCKED : new IsBlockedResult(blocked, "eql");
    }

    @Override
    public Page getOutput() {
        ensureRequested();
        if (blocked.isDone() == false) {
            return null;
        }
        if (failure != null) {
            Exception e = failure;
            failure = null;
            throw ExceptionsHelper.convertToRuntime(e);
        }
        EqlPageConverter pageConverter = converter;
        if (finished || pageConverter == null) {
            finished = true;
            releaseResponse();
            return null;
        }
        long start = System.nanoTime();
        Page page;
        try {
            page = pageConverter.nextPage(driverContext.blockFactory(), maxPageRows, maxPageBytes);
        } catch (Exception e) {
            failureMessage = message(e);
            throw e;
        } finally {
            processNanos += System.nanoTime() - start;
        }
        pagesEmitted++;
        rowsEmitted += page.getPositionCount();
        if (pageConverter.remainingRows() == 0) {
            finished = true;
            releaseResponse();
        }
        return page;
    }

    private synchronized void releaseResponse() {
        converter = null;
        if (response != null) {
            response.decRef();
            response = null;
        }
    }

    private static String message(Exception e) {
        return Objects.requireNonNullElse(e.getMessage(), e.getClass().getSimpleName());
    }

    private long matches(EqlSearchResponse response) {
        List<?> found = mode == EqlRelation.Mode.EVENT ? response.hits().events() : response.hits().sequences();
        return found == null ? 0 : found.size();
    }

    private Exception located(Exception e) {
        if (!(ExceptionsHelper.unwrapCause(e) instanceof QlClientException cause)) {
            return e;
        }
        List<String> problems = problems(cause);
        String location = source.viewName() == null
            ? Strings.format("line %s:%s: ", source.lineNumber(), source.columnNumber())
            : Strings.format("line %s:%s (in view [%s]): ", source.lineNumber(), source.columnNumber(), source.viewName());
        // Clients such as Kibana read every "line L:C:" as a position in the ES|QL query, so EQL's own must not keep that form.
        problems = problems.stream().map(p -> EQL_POSITION.matcher(p).replaceAll("line $1:$2 of the EQL query:")).toList();
        String reason = problems.size() == 1
            ? ": " + problems.getFirst()
            : problems.stream()
                .map(p -> "\n    " + p.replace("\n", "\n    "))
                .collect(Collectors.joining("", " with " + problems.size() + " problems:", ""));
        VerificationException locatedFailure = new VerificationException(location + "EQL query failed" + reason);
        locatedFailure.addSuppressed(cause);
        return locatedFailure;
    }

    private static List<String> problems(QlClientException cause) {
        return switch (cause) {
            case EqlClientException eql when eql.problems().isEmpty() == false -> eql.problems()
                .stream()
                .map(problem -> inEqlQuery(problem.line(), problem.column(), problem.message()))
                .toList();
            case org.elasticsearch.xpack.eql.parser.ParsingException p -> List.of(
                inEqlQuery(p.getLineNumber(), p.getColumnNumber(), p.getErrorMessage())
            );
            case ParsingException p -> List.of(inEqlQuery(p.getLineNumber(), p.getColumnNumber(), p.getErrorMessage()));
            case QlClientException other -> problemsFromText(Objects.requireNonNullElse(other.getMessage(), ""));
        };
    }

    private static List<String> problemsFromText(String text) {
        Matcher header = FOUND_PROBLEMS.matcher(text);
        if (header.lookingAt() == false) {
            return List.of(problemFromText(text));
        }
        // A problem's message can span lines, so only a line that starts with a position starts the next problem.
        return Arrays.stream(PROBLEM_START.split(text.substring(header.end())))
            .map(problem -> problemFromText(problem.stripTrailing()))
            .toList();
    }

    private static String problemFromText(String problem) {
        Matcher position = LEADING_POSITION.matcher(problem);
        if (position.lookingAt() == false) {
            return problem;
        }
        return inEqlQuery(Integer.parseInt(position.group(1)), Integer.parseInt(position.group(2)), problem.substring(position.end()));
    }

    private static String inEqlQuery(int line, int column, String message) {
        return line > 0 ? "line " + line + ":" + column + " of the EQL query: " + message : message;
    }

    private void maybeWarnDefaultSize() {
        if (warnOnDefaultSize) {
            driverContext.createOnlyWarnings(source)
                .registerWarningWithoutSourceText(
                    "EQL query used the default size of [" + request.size() + "] matches. Set WITH {\"size\": n} to return more."
                );
        }
    }

    private void recordPartialResults(EqlSearchResponse response) {
        String unnamedCluster = searchedClusters.size() == 1 ? searchedClusters.iterator().next() : LOCAL_CLUSTER;
        recordShardCounts(response, unnamedCluster);
        if (response.isTimeout()) {
            executionInfo.markPartial();
        }
        List<ShardSearchFailure> failures = response.shardFailures();
        if (failures.isEmpty()) {
            return;
        }
        executionInfo.markPartial();
        Map<String, List<ShardSearchFailure>> failuresByCluster = new HashMap<>();
        for (ShardSearchFailure failure : failures) {
            failuresByCluster.computeIfAbsent(failureCluster(failure, unnamedCluster), k -> new ArrayList<>()).add(failure);
        }
        boolean mainPlan = executionInfo.isMainPlan();
        failuresByCluster.forEach((cluster, clusterFailures) -> {
            if (executionInfo.getCluster(cluster) != null) {
                executionInfo.swapCluster(cluster, (alias, current) -> withFailures(current, clusterFailures, mainPlan));
            }
        });
    }

    private static EsqlExecutionInfo.Cluster withFailures(
        EsqlExecutionInfo.Cluster cluster,
        List<ShardSearchFailure> failures,
        boolean mainPlan
    ) {
        Set<String> listed = new HashSet<>();
        for (ShardSearchFailure failure : cluster.getFailures()) {
            listed.add(failedShard(failure));
        }
        List<ShardSearchFailure> added = new ArrayList<>();
        for (ShardSearchFailure failure : failures) {
            if (added.size() < MAX_REPORTED_FAILURES && listed.add(failedShard(failure))) {
                added.add(failure);
            }
        }
        EsqlExecutionInfo.Cluster.Builder builder = new EsqlExecutionInfo.Cluster.Builder(cluster).addFailures(added);
        // The main plan only searches a remote cluster that is still RUNNING, so a subplan leaves a remote cluster's status to it.
        boolean local = RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY.equals(cluster.getClusterAlias());
        if ((mainPlan || local)
            && (cluster.getStatus() == EsqlExecutionInfo.Cluster.Status.RUNNING
                || cluster.getStatus() == EsqlExecutionInfo.Cluster.Status.SUCCESSFUL)) {
            builder.setStatus(EsqlExecutionInfo.Cluster.Status.PARTIAL);
        }
        return builder.build();
    }

    private void recordShardCounts(EqlSearchResponse response, String unnamedCluster) {
        List<EqlClusterShards> shards = response.clusterShards();
        if (shards.isEmpty()) {
            return;
        }
        boolean recordCounts = executionInfo.isMainPlan() || executionInfo.isSubqueryJoinSubPlan();
        TimeValue took = TimeValue.timeValueMillis(response.took());
        Set<String> withEvents = response.skippedClusters().isEmpty() ? Set.of() : clustersWithEvents(response);
        for (EqlClusterShards counts : shards) {
            if (counts.total() == 0 && counts.successful() == 0 && counts.skipped() == 0 && counts.failed() == 0) {
                continue;
            }
            String cluster = counts.clusterAlias();
            if (executionInfo.getCluster(cluster) == null) {
                continue;
            }
            // Counts taken before a later search skipped the cluster would show it whole, so recordClusterResults settles it instead;
            // only events it returned before the skip can be lost to a STOP.
            if (LOCAL_CLUSTER.equals(cluster) == false && response.skippedClusters().containsKey(cluster)) {
                if (withEvents.contains(cluster)) {
                    recordedClusters.add(cluster);
                }
                continue;
            }
            executionInfo.swapCluster(cluster, (alias, current) -> {
                recordedClusters.add(alias);
                EsqlExecutionInfo.Cluster.Builder builder = new EsqlExecutionInfo.Cluster.Builder(current);
                boolean local = RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY.equals(alias);
                boolean reportsStatus = executionInfo.isMainPlan() || local;
                if (recordCounts) {
                    EsqlExecutionInfo.applyShardCounts(
                        builder,
                        current,
                        counts.total(),
                        counts.successful(),
                        counts.skipped(),
                        counts.failed(),
                        accumulateShardCounts
                    );
                    if (reportsStatus) {
                        boolean failed = counts.failed() > 0
                            || (current.getFailedShards() != null && current.getFailedShards() > 0)
                            || current.getFailures().isEmpty() == false;
                        ComputeService.applyClusterStatusAfterBranch(builder, current, failed, true);
                    }
                }
                if (current.getTook() != null && executionInfo.clusterReportsSearchTook(alias)) {
                    builder.setTook(TimeValue.timeValueNanos(current.getTook().nanos() + took.nanos()));
                } else {
                    builder.setTook(took);
                }
                if (counts.failed() > 0
                    && current.getFailures().isEmpty()
                    && listedForCluster(response.shardFailures(), alias, unnamedCluster) == false) {
                    builder.addFailures(
                        List.of(new ShardSearchFailure(new ElasticsearchException("[" + counts.failed() + "] shards failed")))
                    );
                    if (reportsStatus
                        && (current.getStatus() == EsqlExecutionInfo.Cluster.Status.RUNNING
                            || current.getStatus() == EsqlExecutionInfo.Cluster.Status.SUCCESSFUL)) {
                        builder.setStatus(EsqlExecutionInfo.Cluster.Status.PARTIAL);
                    }
                }
                executionInfo.markClusterSearchTook(alias);
                return builder.build();
            });
            if (counts.failed() > 0) {
                executionInfo.markPartial();
            }
        }
    }

    private static String failureCluster(ShardSearchFailure failure, String unnamedCluster) {
        return failure.shard() == null || failure.shard().getClusterAlias() == null ? unnamedCluster : failure.shard().getClusterAlias();
    }

    private static boolean listedForCluster(List<ShardSearchFailure> failures, String clusterAlias, String unnamedCluster) {
        for (ShardSearchFailure failure : failures) {
            if (clusterAlias.equals(failureCluster(failure, unnamedCluster))) {
                return true;
            }
        }
        return false;
    }

    // EQL lists a shard once per search that lost it, and a FORK runs the search once per branch.
    private static String failedShard(ShardSearchFailure failure) {
        return failure.shard() == null ? failure.reason() : failure.shard().getShardId().toString();
    }

    private void recordClusterResults(EqlSearchResponse response) {
        Set<String> clustersWithEvents = clustersWithEvents(response);
        boolean settleRemoteStatus = executionInfo.isMainPlan();
        for (String cluster : clustersWithEvents) {
            if (LOCAL_CLUSTER.equals(cluster) || settleRemoteStatus == false) {
                continue;
            }
            executionInfo.noteClusterReturnedEvents(cluster);
            if (executionInfo.getCluster(cluster) == null) {
                continue;
            }
            executionInfo.swapCluster(cluster, (alias, current) -> {
                if (current == null || current.getStatus() != EsqlExecutionInfo.Cluster.Status.SKIPPED) {
                    return current;
                }
                return new EsqlExecutionInfo.Cluster.Builder(current).setStatus(EsqlExecutionInfo.Cluster.Status.PARTIAL).build();
            });
        }
        if (response.skippedClusters().isEmpty()) {
            return;
        }
        response.skippedClusters().forEach((cluster, failures) -> {
            if (LOCAL_CLUSTER.equals(cluster)) {
                return;
            }
            executionInfo.markPartial();
            if (executionInfo.getCluster(cluster) != null) {
                List<ShardSearchFailure> listed = failures.subList(0, Math.min(failures.size(), MAX_REPORTED_FAILURES));
                boolean returnedEvents = settleRemoteStatus && clustersWithEvents.contains(cluster);
                ComputeService.markClusterAfterRuntimeBranchFailure(executionInfo, cluster, returnedEvents, listed);
            }
        });
    }

    // A sequence can hold events a remote cluster returned before a later search skipped it.
    private static Set<String> clustersWithEvents(EqlSearchResponse response) {
        List<EqlSearchResponse.Event> events = new ArrayList<>();
        if (response.hits().events() != null) {
            events.addAll(response.hits().events());
        }
        if (response.hits().sequences() != null) {
            response.hits().sequences().forEach(sequence -> events.addAll(sequence.events()));
        }
        Set<String> clusters = new HashSet<>();
        for (EqlSearchResponse.Event event : events) {
            if (event.missing() == false && event.index() != null) {
                clusters.add(RemoteClusterAware.splitIndexName(event.index()).getClusterGroupingKey());
            }
        }
        return clusters;
    }

    private boolean skipUnavailableClusters(Exception e) {
        if (ExceptionsHelper.isTopLevelRemoteUnavailableException(e) == false) {
            return false;
        }
        List<String> remotes = new ArrayList<>();
        for (String cluster : searchedClusters) {
            EsqlExecutionInfo.Cluster info = executionInfo.getCluster(cluster);
            if (LOCAL_CLUSTER.equals(cluster) && info != null && info.getStatus() == EsqlExecutionInfo.Cluster.Status.SKIPPED) {
                continue;
            }
            if (info == null || executionInfo.shouldSkipOnFailure(cluster) == false) {
                return false;
            }
            remotes.add(cluster);
        }
        if (remotes.isEmpty()) {
            return false;
        }
        List<ShardSearchFailure> failures = List.of(new ShardSearchFailure(e));
        for (String cluster : remotes) {
            ComputeService.markClusterAfterRuntimeBranchFailure(
                executionInfo,
                cluster,
                executionInfo.isMainPlan() && executionInfo.clusterReturnedEvents(cluster),
                failures
            );
        }
        return true;
    }

    @Override
    public boolean tracksDiscardedOutput() {
        return true;
    }

    @Override
    public void outputDiscarded(Page droppedPage) {
        if (droppedPage.getPositionCount() > 0 && executionInfo.isStopped()) {
            markUndeliveredStopPartial();
        }
    }

    @Override
    public boolean isFinished() {
        // Stay "not finished" while a failure is pending so the driver calls getOutput() and the exception propagates.
        return finished && failure == null;
    }

    @Override
    public void finish() {
        finished = true;
    }

    @Override
    public String toString() {
        return description;
    }

    @Override
    public EqlSourceOperatorStatus status() {
        return new EqlSourceOperatorStatus(
            EqlSourceOperatorStatus.modeName(mode),
            indices,
            size,
            fieldCapsReused,
            search,
            processNanos,
            pagesEmitted,
            rowsEmitted,
            failureMessage
        );
    }

    private static String describe(EqlRelation.Mode mode, @Nullable EqlSearchRequest request) {
        String indices = request == null ? "" : String.join(",", request.indices());
        return "EqlSourceOperator[mode=" + mode + ", indices=" + indices + "]";
    }

    @Override
    public boolean finalStatusAfterAsyncActions() {
        return true;
    }

    @Override
    public void close() {
        boolean lostRows;
        synchronized (this) {
            closed = true;
            lostRows = converter != null && converter.remainingRows() > 0 && executionInfo.isStopped() && driverEndedEarly();
            releaseResponse();
        }
        if (lostRows) {
            markUndeliveredStopPartial();
        }
    }

    // The driver also closes this source with rows left once a later operator in it finishes, which drops nothing STOP cut.
    private boolean driverEndedEarly() {
        try {
            driverContext.checkForEarlyTermination();
            return false;
        } catch (DriverEarlyTerminationException | TaskCancelledException e) {
            return true;
        }
    }

    private void markUndeliveredStopPartial() {
        executionInfo.markPartial();
        // A transformed page has no cluster provenance; only a single-cluster search can attribute its lost rows.
        if (recordedClusters.size() != 1) {
            return;
        }
        String cluster = recordedClusters.iterator().next();
        if (executionInfo.getCluster(cluster) == null) {
            return;
        }
        executionInfo.swapCluster(cluster, (alias, current) -> {
            boolean local = RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY.equals(alias);
            if (executionInfo.isMainPlan() == false && local == false) {
                return current;
            }
            EsqlExecutionInfo.Cluster.Builder builder = new EsqlExecutionInfo.Cluster.Builder(current);
            ComputeService.applyClusterStatusAfterBranch(builder, current, true, true);
            return builder.build();
        });
    }
}
