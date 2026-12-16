/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.Build;
import org.elasticsearch.action.ActionRequestValidationException;
import org.elasticsearch.action.CompositeIndicesRequest;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.UUIDs;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.tasks.CancellableTask;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.xpack.core.async.AsyncExecutionId;
import org.elasticsearch.xpack.esql.Column;
import org.elasticsearch.xpack.esql.inference.InferenceSettings;
import org.elasticsearch.xpack.esql.parser.EsqlParser;
import org.elasticsearch.xpack.esql.parser.QueryParams;
import org.elasticsearch.xpack.esql.plan.EsqlStatement;
import org.elasticsearch.xpack.esql.plan.QuerySettingDef;
import org.elasticsearch.xpack.esql.plan.QuerySettings;
import org.elasticsearch.xpack.esql.plan.ResolvedSettings;
import org.elasticsearch.xpack.esql.plan.SettingsValidationContext;
import org.elasticsearch.xpack.esql.plugin.EsqlFlags;
import org.elasticsearch.xpack.esql.plugin.EsqlQueryStatus;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;
import org.elasticsearch.xpack.esql.telemetry.DirectClient;
import org.elasticsearch.xpack.esql.view.ViewQuerySettings;

import java.io.IOException;
import java.util.HashMap;
import java.util.Iterator;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;

import static org.elasticsearch.action.ValidateActions.addValidationError;

public class EsqlQueryRequest extends org.elasticsearch.xpack.core.esql.action.EsqlQueryRequest implements CompositeIndicesRequest {

    public static final TimeValue DEFAULT_KEEP_ALIVE = TimeValue.timeValueDays(5);
    public static TimeValue DEFAULT_WAIT_FOR_COMPLETION = TimeValue.timeValueSeconds(1);
    /** The {@link #deadlineNanos()} of a query that has no timeout. */
    public static final long NO_DEADLINE = Long.MIN_VALUE;

    private boolean async;
    private DirectClient directClient = DirectClient.NONE;

    private String query;
    private boolean columnar;
    private boolean profile;
    private Boolean includeCCSMetadata;
    private Boolean includeExecutionMetadata;
    private Locale locale;
    private QueryBuilder filter;
    private QueryPragmas pragmas = new QueryPragmas(Settings.EMPTY);
    private QueryParams params = new QueryParams();
    private TimeValue waitForCompletionTimeout = DEFAULT_WAIT_FOR_COMPLETION;
    @Nullable
    private TimeValue keepAlive = null;
    private boolean keepOnCompletion;
    /**
     * How long the query may take, from when the request arrives, as the request asked. {@code null} if it did not ask, which leaves
     * it to the cluster default. Not the same as {@link #keepAlive}, which is how long the results are kept.
     */
    @Nullable
    private TimeValue timeout = null;
    /**
     * When the query times out, in the relative time of the thread pool, or {@link #NO_DEADLINE} if it has no timeout.
     * Runtime-only state of the node that runs the query: it is not serialized, and it is set when the request arrives.
     */
    private transient long deadlineNanos = NO_DEADLINE;
    private boolean onSnapshotBuild = Build.current().isSnapshot();
    private boolean acceptedPragmaRisks = false;
    private Boolean allowPartialResults = null;
    private boolean allowPartialResultsDefaulted;

    private final Map<QuerySettingDef<?>, Object> requestSettings = new HashMap<>();
    /**
     * The settings the query resolved to, if it got far enough to resolve them.
     * Runtime-only state of the node that runs the query: it is not serialized.
     */
    private transient ResolvedSettings resolvedSettings;
    /**
     * The settings each resolved view's definition applies to its own body, by view name, once views are resolved.
     * Runtime-only state of the node that runs the query: it is not serialized.
     */
    private transient Map<String, ViewQuerySettings> viewSettings = Map.of();
    /**
     * The {@code @timestamp} range the query asks for, once the query has got far enough to extract it.
     * Runtime-only state of the node that runs the query: it is not serialized, and kept when the query fails.
     */
    private transient RequestedTimeRange requestedTimeRange;
    /**
     * Values from the canonical {@code settings.{}} block; merged into {@link #requestSettings} by
     * {@link #applyCanonicalRequestSettings()}. A setting that also has a legacy top-level body field
     * must be supplied in exactly one place — see that method.
     */
    private final Map<QuerySettingDef<?>, Object> canonicalRequestSettings = new HashMap<>();

    /**
     * "Tables" provided in the request for use with things like {@code LOOKUP}.
     */
    private final Map<String, Map<String, Column>> tables = new TreeMap<>();

    public static EsqlQueryRequest syncEsqlQueryRequest(String query) {
        return new EsqlQueryRequest(false, query);
    }

    public static EsqlQueryRequest asyncEsqlQueryRequest(String query) {
        return new EsqlQueryRequest(true, query);
    }

    EsqlQueryRequest(boolean async, String query) {
        this.async = async;
        this.query = query;
    }

    /**
     * Copy constructor. Copies all fields from {@code source}. Subclasses that need to override
     * specific fields (e.g. {@link PreparedEsqlQueryRequest} overrides {@code query}) should do
     * so after calling this constructor. If a new field is added to this class, it must also be
     * added here.
     */
    EsqlQueryRequest(EsqlQueryRequest source) {
        this.async = source.async;
        this.directClient = source.directClient;
        this.query = source.query;
        this.columnar = source.columnar;
        this.profile = source.profile;
        this.includeCCSMetadata = source.includeCCSMetadata;
        this.includeExecutionMetadata = source.includeExecutionMetadata;
        this.locale = source.locale;
        this.filter = source.filter;
        this.pragmas = source.pragmas;
        this.params = source.params;
        this.waitForCompletionTimeout = source.waitForCompletionTimeout;
        this.keepAlive = source.keepAlive;
        this.keepOnCompletion = source.keepOnCompletion;
        this.timeout = source.timeout;
        this.deadlineNanos = source.deadlineNanos;
        this.onSnapshotBuild = source.onSnapshotBuild;
        this.acceptedPragmaRisks = source.acceptedPragmaRisks;
        this.allowPartialResults = source.allowPartialResults;
        this.allowPartialResultsDefaulted = source.allowPartialResultsDefaulted;
        this.requestSettings.putAll(source.requestSettings);
        this.canonicalRequestSettings.putAll(source.canonicalRequestSettings);
        this.tables.putAll(source.tables);
    }

    /**
     * Whether the query returns every row it produces, with no default limit added and no cap on an explicit one. Only a request that
     * streams its pages out without holding them asks for this, so it is never set from a request body or sent to another node.
     */
    public boolean unlimitedResults() {
        return false;
    }

    /**
     * Copies {@code source}, except that the copy is synchronous or asynchronous as given.
     */
    EsqlQueryRequest(EsqlQueryRequest source, boolean async) {
        this(source);
        this.async = async;
    }

    public EsqlQueryRequest() {}

    public EsqlQueryRequest(StreamInput in) throws IOException {
        super(in);
    }

    @Override
    public ActionRequestValidationException validate() {
        ActionRequestValidationException validationException = validateQuery();
        if (onSnapshotBuild == false) {
            if (pragmas.isEmpty() == false && acceptedPragmaRisks == false) {
                validationException = addValidationError(
                    "[" + RequestXContent.PRAGMA_FIELD + "] only allowed in snapshot builds",
                    validationException
                );
            }
            if (tables.isEmpty() == false) {
                validationException = addValidationError(
                    "[" + RequestXContent.TABLES_FIELD + "] only allowed in snapshot builds",
                    validationException
                );
            }
        }
        return validationException;
    }

    protected ActionRequestValidationException validateQuery() {
        if (Strings.hasText(query) == false) {
            return addValidationError("[" + RequestXContent.QUERY_FIELD + "] is required", null);
        }
        return null;
    }

    public EsqlQueryRequest query(String query) {
        this.query = query;
        return this;
    }

    @Override
    @Nullable
    public String query() {
        return query;
    }

    /**
     * Returns a non-null human-readable description of the query for logging, task descriptions, and error messages.
     * For regular requests this is the same as {@link #query()}. Overridden by {@link PreparedEsqlQueryRequest}
     * to return a display string when there is no query text.
     */
    public String queryDescription() {
        return query();
    }

    /**
     * Parses the query string into an {@link EsqlStatement} and validates its settings.
     * Overridden by {@link PreparedEsqlQueryRequest} to return a pre-built statement directly.
     */
    public EsqlStatement parse(
        EsqlParser parser,
        SettingsValidationContext settingsValidationCtx,
        InferenceSettings inferenceSettings,
        EsqlFlags flags
    ) {
        EsqlStatement statement = parser.parse(query(), params(), inferenceSettings, pragmas(), flags, requestSettings());
        QuerySettings.validate(statement, settingsValidationCtx);
        return statement;
    }

    public boolean async() {
        return async;
    }

    /**
     * The client that sent this query, for usage telemetry. It is not serialized.
     */
    public DirectClient directClient() {
        return directClient;
    }

    /**
     * Sets the client that sent this query. It is not serialized, so only the REST handlers set it; any other request keeps
     * {@link DirectClient#NONE}.
     */
    public EsqlQueryRequest setDirectClient(DirectClient directClient) {
        this.directClient = Objects.requireNonNull(directClient);
        return this;
    }

    /**
     * Whether execution stops once the query is analyzed. Such a request returns the analyzed columns and no rows, and does not
     * count towards query logs or metrics. Only {@link PreparedEsqlQueryRequest} can request this.
     */
    public boolean analyzeOnly() {
        return false;
    }

    public EsqlQueryRequest columnar(boolean columnar) {
        this.columnar = columnar;
        return this;
    }

    public boolean columnar() {
        return columnar;
    }

    /**
     * Enable profiling, sacrificing performance to return information about
     * what operations are taking the most time.
     */
    public EsqlQueryRequest profile(boolean profile) {
        this.profile = profile;
        return this;
    }

    public EsqlQueryRequest includeCCSMetadata(Boolean include) {
        this.includeCCSMetadata = include;
        return this;
    }

    public Boolean includeCCSMetadata() {
        return includeCCSMetadata;
    }

    public EsqlQueryRequest includeExecutionMetadata(Boolean include) {
        this.includeExecutionMetadata = include;
        return this;
    }

    public Boolean includeExecutionMetadata() {
        return includeExecutionMetadata;
    }

    /**
     * Is profiling enabled?
     */
    public boolean profile() {
        return profile;
    }

    public void locale(Locale locale) {
        this.locale = locale;
    }

    public Locale locale() {
        return locale;
    }

    public EsqlQueryRequest filter(QueryBuilder filter) {
        this.filter = filter;
        return this;
    }

    @Override
    public QueryBuilder filter() {
        return filter;
    }

    public EsqlQueryRequest pragmas(QueryPragmas pragmas) {
        this.pragmas = pragmas;
        return this;
    }

    public QueryPragmas pragmas() {
        return pragmas;
    }

    public QueryParams params() {
        return params;
    }

    public void params(QueryParams params) {
        this.params = params;
    }

    public TimeValue waitForCompletionTimeout() {
        return waitForCompletionTimeout;
    }

    public EsqlQueryRequest waitForCompletionTimeout(TimeValue waitForCompletionTimeout) {
        this.waitForCompletionTimeout = waitForCompletionTimeout;
        return this;
    }

    @Nullable
    public TimeValue keepAlive() {
        return keepAlive;
    }

    public EsqlQueryRequest keepAlive(@Nullable TimeValue keepAlive) {
        this.keepAlive = keepAlive;
        return this;
    }

    /**
     * How long the query may take, from when the request arrives, or {@code null} if the request did not ask, which leaves it to the
     * cluster default. A negative value asks for no limit.
     */
    @Nullable
    public TimeValue timeout() {
        return timeout;
    }

    public EsqlQueryRequest timeout(@Nullable TimeValue timeout) {
        this.timeout = timeout;
        return this;
    }

    /**
     * When the query times out, in the relative time of the thread pool ({@code ThreadPool#relativeTimeInNanos}), or
     * {@link #NO_DEADLINE}. It is set once, when the timeout starts: for a stream query when the request arrives, so the time the query
     * waits to start counts against it, and for any other query when it starts on its search thread.
     */
    public long deadlineNanos() {
        return deadlineNanos;
    }

    public void deadlineNanos(long deadlineNanos) {
        this.deadlineNanos = deadlineNanos;
    }

    public boolean keepOnCompletion() {
        return keepOnCompletion;
    }

    public EsqlQueryRequest keepOnCompletion(boolean keepOnCompletion) {
        this.keepOnCompletion = keepOnCompletion;
        return this;
    }

    /**
     * Add a "table" to the request for use with things like {@code LOOKUP}.
     */
    public void addTable(String name, Map<String, Column> columns) {
        for (Column c : columns.values()) {
            if (false == c.values().blockFactory().breaker() instanceof NoopCircuitBreaker) {
                throw new AssertionError("block tracking not supported on tables parameter");
            }
        }
        Iterator<Column> itr = columns.values().iterator();
        if (itr.hasNext()) {
            int firstSize = itr.next().values().getPositionCount();
            while (itr.hasNext()) {
                int size = itr.next().values().getPositionCount();
                if (size != firstSize) {
                    throw new IllegalArgumentException("mismatched column lengths: was [" + size + "] but expected [" + firstSize + "]");
                }
            }
        }
        var prev = tables.put(name, columns);
        if (prev != null) {
            Releasables.close(prev.values());
            throw new IllegalArgumentException("duplicate table for [" + name + "]");
        }
    }

    public Map<String, Map<String, Column>> tables() {
        return tables;
    }

    public Boolean allowPartialResults() {
        return allowPartialResults;
    }

    public EsqlQueryRequest allowPartialResults(boolean allowPartialResults) {
        this.allowPartialResults = allowPartialResults;
        this.allowPartialResultsDefaulted = false;
        return this;
    }

    /** Applies the cluster default, for a request that did not set {@code allow_partial_results}. */
    public EsqlQueryRequest defaultAllowPartialResults(boolean allowPartialResults) {
        this.allowPartialResults = allowPartialResults;
        this.allowPartialResultsDefaulted = true;
        return this;
    }

    /** Whether the request itself asked for partial results, as opposed to getting them from the cluster default. */
    public boolean allowPartialResultsRequested() {
        return Boolean.TRUE.equals(allowPartialResults) && allowPartialResultsDefaulted == false;
    }

    @Override
    public Task createTask(TaskId taskId, String type, String action, TaskId parentTaskId, Map<String, String> headers) {
        return new EsqlQueryRequestTask(queryDescription(), taskId.getId(), type, action, parentTaskId, headers, newTaskStatus(taskId));
    }

    /**
     * The status of the task of this request, which is what the tasks API and the list of running queries show for it. Every task
     * of an ES|QL query has this status, so that the list of running queries can read it off any of them.
     */
    protected final EsqlQueryStatus newTaskStatus(TaskId taskId) {
        return new EsqlQueryStatus(new AsyncExecutionId(UUIDs.randomBase64UUID(), taskId), keepAlive);
    }

    private static class EsqlQueryRequestTask extends CancellableTask {
        private final Status status;

        EsqlQueryRequestTask(
            String query,
            long id,
            String type,
            String action,
            TaskId parentTaskId,
            Map<String, String> headers,
            EsqlQueryStatus status
        ) {
            // Pass the query as the description
            super(id, type, action, query, parentTaskId, headers);
            this.status = status;
        }

        @Override
        public Status getStatus() {
            return status;
        }
    }

    // Setter for tests
    void onSnapshotBuild(boolean onSnapshotBuild) {
        this.onSnapshotBuild = onSnapshotBuild;
    }

    public EsqlQueryRequest acceptedPragmaRisks(boolean accepted) {
        this.acceptedPragmaRisks = accepted;
        return this;
    }

    public <T> EsqlQueryRequest set(QuerySettingDef<T> def, T value) {
        if (value == null) {
            requestSettings.remove(def);
        } else {
            requestSettings.put(def, value);
        }
        return this;
    }

    /**
     * Body-supplied value with registry-default fallback. Pre-resolution; for the merged value use the
     * {@code ResolvedSettings} from {@link QuerySettings#resolve}.
     */
    @SuppressWarnings("unchecked")
    public <T> T get(QuerySettingDef<T> def) {
        T value = (T) requestSettings.get(def);
        return value != null ? value : def.defaultValue();
    }

    public Map<QuerySettingDef<?>, Object> requestSettings() {
        // Immutable snapshot: callers read (resolve, telemetry) but must go through set() to mutate (it enforces null-removes).
        return Map.copyOf(requestSettings);
    }

    /** Records the settings the query resolved to. Not serialized. */
    public void setResolvedSettings(ResolvedSettings resolvedSettings) {
        this.resolvedSettings = resolvedSettings;
    }

    /** The settings the query resolved to, or {@code null} if it has not resolved them (yet) */
    @Nullable
    public ResolvedSettings resolvedSettings() {
        return resolvedSettings;
    }

    /** Records the settings each resolved view's definition applies to its own body. Not serialized. */
    public void setViewSettings(Map<String, ViewQuerySettings> viewSettings) {
        this.viewSettings = Map.copyOf(viewSettings);
    }

    /** The settings each resolved view's definition applies, by view name; empty if the query resolved no views (yet). */
    public Map<String, ViewQuerySettings> viewSettings() {
        return viewSettings;
    }

    /** Records the {@code @timestamp} range the query asks for. Not serialized. */
    public void setRequestedTimeRange(@Nullable RequestedTimeRange requestedTimeRange) {
        this.requestedTimeRange = requestedTimeRange;
    }

    /**
     * The {@code @timestamp} range the query asks for, see {@link RequestedTimeRange}, or {@code null} if neither the request filter
     * nor the query bounds {@code @timestamp} or the query failed before it was extracted. It is extracted once the query's now is
     * fixed, after parsing and view resolution, so a query that fails before that has none.
     */
    @Nullable
    public RequestedTimeRange requestedTimeRange() {
        return requestedTimeRange;
    }

    Map<QuerySettingDef<?>, Object> canonicalRequestSettings() {
        return canonicalRequestSettings;
    }

    /**
     * Folds the canonical {@code settings.{}} block into {@link #requestSettings}. A setting with a legacy
     * top-level body field (e.g. {@code time_zone}) may be supplied at the top level, under {@code settings.{}},
     * or in both — as long as the two agree. Supplying it in both places with <em>different</em> values is a
     * 400: we won't silently pick a winner. Supplying the <em>same</em> value in both is harmless, so we accept
     * it rather than nitpick a redundant duplicate. The check runs after the whole body is parsed, so it is
     * independent of JSON field order. In-query {@code SET} still overrides a body value — that precedence is
     * intentional and unaffected here, because {@code SET} is reconciled later, off the request settings.
     */
    void applyCanonicalRequestSettings() {
        for (Map.Entry<QuerySettingDef<?>, Object> e : canonicalRequestSettings.entrySet()) {
            QuerySettingDef<?> def = e.getKey();
            if (requestSettings.containsKey(def) && Objects.equals(requestSettings.get(def), e.getValue()) == false) {
                throw new IllegalArgumentException(
                    "Setting ["
                        + def.name()
                        + "] has conflicting values at the top level of the request body and under ["
                        + RequestXContent.SETTINGS_FIELD.getPreferredName()
                        + "]; specify it in only one place, or with the same value in both."
                );
            }
            if (e.getValue() == null) {
                requestSettings.remove(def);
            } else {
                requestSettings.put(def, e.getValue());
            }
        }
        canonicalRequestSettings.clear();
    }
}
