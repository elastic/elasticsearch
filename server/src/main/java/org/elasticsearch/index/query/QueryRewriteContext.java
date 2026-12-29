/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.index.query;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ResolvedIndices;
import org.elasticsearch.action.search.SearchPhaseFailure;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.client.internal.ParentTaskAssigningClient;
import org.elasticsearch.cluster.metadata.DataStream;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.routing.allocation.DataTier;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.collect.Iterators;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.regex.Regex;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.CountDown;
import org.elasticsearch.common.util.concurrent.ThrottledIterator;
import org.elasticsearch.common.xcontent.ParsedContentReservation;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Predicates;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.SliceIndexing;
import org.elasticsearch.index.analysis.IndexAnalyzers;
import org.elasticsearch.index.mapper.ConstantFieldType;
import org.elasticsearch.index.mapper.DateFieldMapper;
import org.elasticsearch.index.mapper.DynamicFieldType;
import org.elasticsearch.index.mapper.MappedFieldType;
import org.elasticsearch.index.mapper.MapperBuilderContext;
import org.elasticsearch.index.mapper.MapperService;
import org.elasticsearch.index.mapper.MappingLookup;
import org.elasticsearch.index.mapper.MetadataFieldMapper;
import org.elasticsearch.index.mapper.RoutingFieldMapper;
import org.elasticsearch.index.mapper.RuntimeField;
import org.elasticsearch.index.mapper.TextFieldMapper;
import org.elasticsearch.plugins.internal.rewriter.QueryRewriteInterceptor;
import org.elasticsearch.script.ScriptCompiler;
import org.elasticsearch.search.aggregations.support.ValuesSourceRegistry;
import org.elasticsearch.search.builder.PointInTimeBuilder;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.RemoteClusterAware;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentParserConfiguration;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.BiConsumer;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.LongSupplier;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import static org.elasticsearch.search.SearchService.DEFAULT_ALLOW_PARTIAL_SEARCH_RESULTS;

/**
 * Context object used to rewrite {@link QueryBuilder} instances into simplified version.
 */
public class QueryRewriteContext {

    /** At most this many actions that fetch a document run at a time, see {@link #executeAsyncActions}. */
    static final int MAX_CONCURRENT_FETCHES = 4;

    protected final MapperService mapperService;
    protected final MappingLookup mappingLookup;
    protected final Map<String, MappedFieldType> runtimeMappings;
    protected final IndexSettings indexSettings;
    private final TransportVersion minTransportVersion;
    private final String localClusterAlias;
    protected final Index fullyQualifiedIndex;
    protected final Predicate<String> indexNameMatcher;
    protected final NamedWriteableRegistry writeableRegistry;
    protected final ValuesSourceRegistry valuesSourceRegistry;
    protected final BooleanSupplier allowExpensiveQueries;
    protected final ScriptCompiler scriptService;
    private final XContentParserConfiguration parserConfiguration;
    protected final Client client;
    protected final LongSupplier nowInMillis;
    private final List<BiConsumer<Client, ActionListener<?>>> asyncActions = new ArrayList<>();
    // Added to from the responses of searches that run during the rewrite, which complete on arbitrary threads.
    private final List<SearchPhaseFailure> phaseFailures = new CopyOnWriteArrayList<>();
    protected final Map<QueryRewriteAsyncAction<?, ?>, List<Consumer<?>>> uniqueAsyncActions = new HashMap<>();
    // Read and created from rewrites and from async actions, which complete on arbitrary threads.
    private final Map<Class<?>, Object> sharedState = new ConcurrentHashMap<>();
    protected boolean allowUnmappedFields;
    protected boolean mapUnmappedFieldAsString;
    protected Predicate<String> allowedFields;
    protected Predicate<String> fieldVisibilityPredicate = Predicates.always();
    private final ResolvedIndices resolvedIndices;
    private final PointInTimeBuilder pit;
    private QueryRewriteInterceptor queryRewriteInterceptor;
    private final Boolean ccsMinimizeRoundTrips;
    private final boolean isExplain;
    private final boolean isProfile;
    private Long timeRangeFilterFromMillis;
    private boolean trackTimeRangeFilterFrom = true;
    @Nullable
    private Boolean hasAnyLocalInferenceFields;
    private Set<String> requestRuntimeFields = Set.of();
    private final boolean allowPartialSearchResults;
    @Nullable
    private TaskId parentTaskId;
    private Runnable cancellationCheck = () -> {};
    @Nullable
    private LookupReservation lookupReservation;

    public QueryRewriteContext(
        final XContentParserConfiguration parserConfiguration,
        final Client client,
        final LongSupplier nowInMillis,
        final MapperService mapperService,
        final MappingLookup mappingLookup,
        final Map<String, MappedFieldType> runtimeMappings,
        final IndexSettings indexSettings,
        final TransportVersion minTransportVersion,
        final String localClusterAlias,
        final Index fullyQualifiedIndex,
        final Predicate<String> indexNameMatcher,
        final NamedWriteableRegistry namedWriteableRegistry,
        final ValuesSourceRegistry valuesSourceRegistry,
        final BooleanSupplier allowExpensiveQueries,
        final ScriptCompiler scriptService,
        final ResolvedIndices resolvedIndices,
        final PointInTimeBuilder pit,
        final QueryRewriteInterceptor queryRewriteInterceptor,
        final Boolean ccsMinimizeRoundTrips,
        final boolean isExplain,
        final boolean isProfile,
        final boolean allowPartialSearchResults
    ) {
        this.parserConfiguration = parserConfiguration;
        this.client = client;
        this.nowInMillis = nowInMillis;
        this.mapperService = mapperService;
        this.mappingLookup = Objects.requireNonNull(mappingLookup);
        this.allowUnmappedFields = indexSettings == null || indexSettings.isDefaultAllowUnmappedFields();
        this.runtimeMappings = runtimeMappings;
        this.indexSettings = indexSettings;
        this.minTransportVersion = minTransportVersion;
        this.localClusterAlias = localClusterAlias;
        this.fullyQualifiedIndex = fullyQualifiedIndex;
        this.indexNameMatcher = indexNameMatcher;
        this.writeableRegistry = namedWriteableRegistry;
        this.valuesSourceRegistry = valuesSourceRegistry;
        this.allowExpensiveQueries = allowExpensiveQueries;
        this.scriptService = scriptService;
        this.resolvedIndices = resolvedIndices;
        this.pit = pit;
        this.queryRewriteInterceptor = queryRewriteInterceptor;
        this.ccsMinimizeRoundTrips = ccsMinimizeRoundTrips;
        this.isExplain = isExplain;
        this.isProfile = isProfile;
        this.allowPartialSearchResults = allowPartialSearchResults;
    }

    public QueryRewriteContext(
        final XContentParserConfiguration parserConfiguration,
        final Client client,
        final LongSupplier nowInMillis,
        final MapperService mapperService,
        final MappingLookup mappingLookup,
        final Map<String, MappedFieldType> runtimeMappings,
        final IndexSettings indexSettings,
        final TransportVersion minTransportVersion,
        final String localClusterAlias,
        final Index fullyQualifiedIndex,
        final Predicate<String> indexNameMatcher,
        final NamedWriteableRegistry namedWriteableRegistry,
        final ValuesSourceRegistry valuesSourceRegistry,
        final BooleanSupplier allowExpensiveQueries,
        final ScriptCompiler scriptService,
        final ResolvedIndices resolvedIndices,
        final PointInTimeBuilder pit,
        final QueryRewriteInterceptor queryRewriteInterceptor,
        final Boolean ccsMinimizeRoundTrips,
        final boolean isExplain,
        final boolean isProfile
    ) {
        this(
            parserConfiguration,
            client,
            nowInMillis,
            mapperService,
            Objects.requireNonNull(mappingLookup),
            runtimeMappings,
            indexSettings,
            minTransportVersion,
            localClusterAlias,
            fullyQualifiedIndex,
            indexNameMatcher,
            namedWriteableRegistry,
            valuesSourceRegistry,
            allowExpensiveQueries,
            scriptService,
            resolvedIndices,
            pit,
            queryRewriteInterceptor,
            ccsMinimizeRoundTrips,
            isExplain,
            isProfile,
            DEFAULT_ALLOW_PARTIAL_SEARCH_RESULTS
        );
    }

    public QueryRewriteContext(final XContentParserConfiguration parserConfiguration, final Client client, final LongSupplier nowInMillis) {
        this(
            parserConfiguration,
            client,
            nowInMillis,
            null,
            MappingLookup.EMPTY,
            Collections.emptyMap(),
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            false,
            false,
            DEFAULT_ALLOW_PARTIAL_SEARCH_RESULTS
        );
    }

    public QueryRewriteContext(
        final XContentParserConfiguration parserConfiguration,
        final Client client,
        final LongSupplier nowInMillis,
        final TransportVersion minTransportVersion,
        final String localClusterAlias,
        final ResolvedIndices resolvedIndices,
        final PointInTimeBuilder pit,
        final QueryRewriteInterceptor queryRewriteInterceptor,
        final Boolean ccsMinimizeRoundTrips
    ) {
        this(
            parserConfiguration,
            client,
            nowInMillis,
            minTransportVersion,
            localClusterAlias,
            resolvedIndices,
            pit,
            queryRewriteInterceptor,
            ccsMinimizeRoundTrips,
            false,
            false,
            DEFAULT_ALLOW_PARTIAL_SEARCH_RESULTS
        );
    }

    public QueryRewriteContext(
        final XContentParserConfiguration parserConfiguration,
        final Client client,
        final LongSupplier nowInMillis,
        final TransportVersion minTransportVersion,
        final String localClusterAlias,
        final ResolvedIndices resolvedIndices,
        final PointInTimeBuilder pit,
        final QueryRewriteInterceptor queryRewriteInterceptor,
        final Boolean ccsMinimizeRoundTrips,
        final boolean isExplain,
        final boolean isProfile,
        final boolean allowPartialSearchResults
    ) {
        this(
            parserConfiguration,
            client,
            nowInMillis,
            null,
            MappingLookup.EMPTY,
            Collections.emptyMap(),
            null,
            minTransportVersion,
            localClusterAlias,
            null,
            null,
            null,
            null,
            null,
            null,
            resolvedIndices,
            pit,
            queryRewriteInterceptor,
            ccsMinimizeRoundTrips,
            isExplain,
            isProfile,
            allowPartialSearchResults
        );
    }

    public QueryRewriteContext(
        final XContentParserConfiguration parserConfiguration,
        final Client client,
        final LongSupplier nowInMillis,
        final TransportVersion minTransportVersion,
        final String localClusterAlias,
        final ResolvedIndices resolvedIndices,
        final PointInTimeBuilder pit,
        final QueryRewriteInterceptor queryRewriteInterceptor,
        final Boolean ccsMinimizeRoundTrips,
        final boolean isExplain,
        final boolean isProfile
    ) {
        this(
            parserConfiguration,
            client,
            nowInMillis,
            null,
            MappingLookup.EMPTY,
            Collections.emptyMap(),
            null,
            minTransportVersion,
            localClusterAlias,
            null,
            null,
            null,
            null,
            null,
            null,
            resolvedIndices,
            pit,
            queryRewriteInterceptor,
            ccsMinimizeRoundTrips,
            isExplain,
            isProfile,
            DEFAULT_ALLOW_PARTIAL_SEARCH_RESULTS
        );
    }

    /**
     * The registry used to build new {@link XContentParser}s. Contains registered named parsers needed to parse the query.
     *
     * Used by WrapperQueryBuilder
     */
    public XContentParserConfiguration getParserConfig() {
        return parserConfiguration;
    }

    /**
     * Returns a parser for content the rewrite parses that the request's own parsers never read, such as the query inside a {@code wrapper}
     * query. It is checked against the breaker of the REST request this rewrite runs for, and charged only until it closes, see
     * {@link ParsedContentReservation#trackWhileParsing(XContentParser)}. Away from the REST request, such as on a data node, it is checked
     * against {@link #parsedContentBreaker()} instead, if there is one.
     */
    public XContentParser trackParsedContent(XContentParser parser) {
        final ThreadPool threadPool = client == null ? null : client.threadPool();
        final ParsedContentReservation reservation = threadPool == null
            ? null
            : threadPool.getThreadContext().getTransient(ParsedContentReservation.TRANSIENT_NAME);
        if (reservation != null) {
            return reservation.trackWhileParsing(parser);
        }
        final CircuitBreaker breaker = parsedContentBreaker();
        return breaker == null ? parser : ParsedContentReservation.trackWhileParsing(breaker, parser);
    }

    /**
     * The breaker that content this rewrite parses away from a REST request is checked against, or {@code null} for none.
     */
    @Nullable
    protected CircuitBreaker parsedContentBreaker() {
        return null;
    }

    /**
     * Returns the time in milliseconds that is shared across all resources involved. Even across shards and nodes.
     *
     * Used in date field query rewriting
     */
    public long nowInMillis() {
        return nowInMillis.getAsLong();
    }

    /**
     * Returns an instance of {@link SearchExecutionContext} if available or null otherwise
     */
    public SearchExecutionContext convertToSearchExecutionContext() {
        return null;
    }

    /**
     * Returns an instance of {@link CoordinatorRewriteContext} if available or null otherwise
     */
    public CoordinatorRewriteContext convertToCoordinatorRewriteContext() {
        return null;
    }

    /**
     * @return an {@link QueryRewriteContext} instance that is aware of the mapping and other index metadata or <code>null</code> otherwise.
     */
    public QueryRewriteContext convertToIndexMetadataContext() {
        return mapperService != null ? this : null;
    }

    /**
     * Returns an instance of {@link DataRewriteContext} if available or null otherwise
     */
    public DataRewriteContext convertToDataRewriteContext() {
        return null;
    }

    public InnerHitsRewriteContext convertToInnerHitsRewriteContext() {
        return null;
    }

    /**
     * Whether the rewritten query is turned into a Lucene query on the spot and never stored on the request, so it can contain
     * {@link TransientQueryBuilder}s.
     */
    public boolean allowsTransientQueries() {
        return false;
    }

    /**
     * Returns the {@link MappedFieldType} for the provided field name.
     * If the field is not mapped, the behaviour depends on the index.query.parse.allow_unmapped_fields setting, which defaults to true.
     * In case unmapped fields are allowed, null is returned when the field is not mapped.
     * In case unmapped fields are not allowed, either an exception is thrown or the field is automatically mapped as a text field.
     * @throws QueryShardException if unmapped fields are not allowed and automatically mapping unmapped fields as text is disabled.
     * @see QueryRewriteContext#setAllowUnmappedFields(boolean)
     * @see QueryRewriteContext#setMapUnmappedFieldAsString(boolean)
     */
    public MappedFieldType getFieldType(String name) {
        return failIfFieldMappingNotFound(name, fieldType(name));
    }

    protected MappedFieldType fieldType(String name) {
        // If the field is not allowed, behave as if it is not mapped
        if (allowedFields != null && false == allowedFields.test(name)) {
            return null;
        }
        if (isInternalSliceField(name)) {
            return null;
        }
        final String fieldName = resolveSliceAlias(name);
        MappedFieldType fieldType = runtimeMappings.get(fieldName);
        if (fieldType == null) {
            fieldType = mappingLookup.getFieldType(fieldName);
        }

        // if this field is a constant_keyword, and the user's role has FLS rules targeting this field, ensure these are respected
        if (fieldType instanceof ConstantFieldType constantFieldType) {
            return constantFieldType.applyFieldVisibility(isFieldVisibleInFieldCaps(fieldType.name()));
        }
        return fieldType;
    }

    private String resolveSliceAlias(String fieldName) {
        return isSliceFieldAlias(fieldName) ? RoutingFieldMapper.NAME : fieldName;
    }

    public IndexAnalyzers getIndexAnalyzers() {
        if (mapperService == null) {
            return IndexAnalyzers.of(Collections.emptyMap());
        }
        return mapperService.getIndexAnalyzers();
    }

    /**
     * @return a supplier that can be used to check whether loading field data from _id field's inverted index is allowed.
     */
    public BooleanSupplier idFieldDataEnabled() {
        return mapperService.getIdFieldDataEnabled();
    }

    MappedFieldType failIfFieldMappingNotFound(String name, MappedFieldType fieldMapping) {
        if (fieldMapping != null || allowUnmappedFields) {
            return fieldMapping;
        } else if (mapUnmappedFieldAsString) {
            TextFieldMapper.Builder builder = new TextFieldMapper.Builder(name, indexSettings, getIndexAnalyzers(), false);
            return builder.build(MapperBuilderContext.root(false, false)).fieldType();
        } else {
            throw new QueryShardException(this, "No field mapping can be found for the field with name [{}]", name);
        }
    }

    public void setAllowUnmappedFields(boolean allowUnmappedFields) {
        this.allowUnmappedFields = allowUnmappedFields;
    }

    /**
     * Sets the field visibility predicate for this context.
     * The default value allows all fields, so contexts requiring restricted visibility must set this before resolving fields.
     */
    public void setFieldVisibilityPredicate(Predicate<String> fieldVisibilityPredicate) {
        this.fieldVisibilityPredicate = fieldVisibilityPredicate;
    }

    /** Whether field caps can expose this resolved mapper name. For a field alias, pass its target's name. */
    public boolean isFieldVisibleInFieldCaps(String concreteName) {
        return (mapperService != null && mapperService.isMetadataField(concreteName)) || fieldVisibilityPredicate.test(concreteName);
    }

    public void setMapUnmappedFieldAsString(boolean mapUnmappedFieldAsString) {
        this.mapUnmappedFieldAsString = mapUnmappedFieldAsString;
    }

    /**
     * Returns the CCS minimize round-trips setting. Returns null if the value of the setting is unknown.
     */
    public Boolean isCcsMinimizeRoundTrips() {
        return ccsMinimizeRoundTrips;
    }

    public boolean isExplain() {
        return this.isExplain;
    }

    public boolean isProfile() {
        return this.isProfile;
    }

    public boolean allowPartialSearchResults() {
        return this.allowPartialSearchResults;
    }

    public NamedWriteableRegistry getWriteableRegistry() {
        return writeableRegistry;
    }

    public ValuesSourceRegistry getValuesSourceRegistry() {
        return valuesSourceRegistry;
    }

    public boolean allowExpensiveQueries() {
        assert allowExpensiveQueries != null;
        return allowExpensiveQueries.getAsBoolean();
    }

    /**
     * Sets the task that owns this rewrite. Requests sent by the registered async actions become child tasks of it,
     * so cancelling the owning task (for instance when the client of a search disconnects) also cancels them.
     */
    public void setParentTask(TaskId parentTaskId) {
        this.parentTaskId = parentTaskId;
    }

    /**
     * Sets the check that work done as part of this rewrite, for example combining the results of a compound retriever, calls
     * periodically so that it stops early once the owning task is cancelled. The check throws if the task was cancelled.
     */
    public void setCancellationCheck(Runnable cancellationCheck) {
        this.cancellationCheck = Objects.requireNonNull(cancellationCheck);
    }

    public Runnable getCancellationCheck() {
        return cancellationCheck;
    }

    /**
     * Sets the reservation that charges the values that the lookups of this rewrite keep in the rewritten query.
     */
    public void setLookupReservation(LookupReservation lookupReservation) {
        this.lookupReservation = Objects.requireNonNull(lookupReservation);
    }

    /**
     * The reservation that charges the values that the lookups of this rewrite keep in the rewritten query, or {@code null} if this
     * context does not charge them.
     */
    @Nullable
    public LookupReservation lookupReservation() {
        return lookupReservation;
    }

    /**
     * Returns {@code listener} wrapped to keep the values that the lookups of this rewrite resolve charged until it completes, for a
     * caller that keeps using the rewritten query after the rewrite, such as to send it to the shards. Has to be called before the
     * rewrite starts, since the rewrite releases the charge once it completes unless something else holds it.
     */
    public <T> ActionListener<T> holdLookupsUntilCompleted(ActionListener<T> listener) {
        return lookupReservation == null ? listener : ActionListener.releaseBefore(lookupReservation.hold(), listener);
    }

    /**
     * Records failures of search phases that ran as part of this rewrite, for example a reranker that failed in a search run by a
     * compound retriever. They did not fail the search, and are added to the final search response by the coordinating node.
     */
    public void addPhaseFailures(List<SearchPhaseFailure> failures) {
        phaseFailures.addAll(failures);
    }

    public List<SearchPhaseFailure> phaseFailures() {
        return phaseFailures;
    }

    /**
     * Registers an async action that must be executed before the next rewrite round in order to make progress.
     * This should be used if a rewriteable needs to fetch some external resources in order to be executed ie. a document
     * from an index.
     */
    public void registerAsyncAction(BiConsumer<Client, ActionListener<?>> asyncAction) {
        asyncActions.add(asyncAction);
    }

    /**
     * Returns <code>true</code> if there are any registered async actions.
     */
    public boolean hasAsyncActions() {
        return asyncActions.isEmpty() == false || uniqueAsyncActions.isEmpty() == false;
    }

    /**
     * Executes all registered async actions and notifies the listener once it's done. The value that is passed to the listener is always
     * <code>null</code>. The list of registered actions is cleared once this method returns.
     *
     * <p>The actions run all at once, except those that {@linkplain QueryRewriteAsyncAction#fetchesDocument() fetch a document}, of
     * which at most {@value #MAX_CONCURRENT_FETCHES} run at a time. A fetched document is on the heap from when it is read from its
     * shard until the action has taken what it needs from it, and nothing bounds how many documents wait at that point: on a node that
     * holds the shards, the get thread pool reads the documents of every fetch it has queued before it hands the first of them back.
     * Running a few fetches at a time bounds how many documents are on the heap, however many a request fetches, and lets the fetches
     * of a request overlap.
     */
    public void executeAsyncActions(ActionListener<Void> listener) {
        if (hasAsyncActions() == false) {
            listener.onResponse(null);
        } else {
            final int actionCount = asyncActions.size() + uniqueAsyncActions.size();

            CountDown countDown = new CountDown(actionCount);
            ActionListener<?> internalListener = new ActionListener<>() {
                @Override
                public void onResponse(Object o) {
                    if (countDown.countDown()) {
                        listener.onResponse(null);
                    }
                }

                @Override
                public void onFailure(Exception e) {
                    if (countDown.fastForward()) {
                        listener.onFailure(e);
                    }
                }
            };

            final Client actionClient = parentTaskId == null ? client : new ParentTaskAssigningClient(client, parentTaskId);
            // make a copy to prevent concurrent modification exception
            List<BiConsumer<Client, ActionListener<?>>> biConsumers = new ArrayList<>(asyncActions);
            asyncActions.clear();
            for (BiConsumer<Client, ActionListener<?>> action : biConsumers) {
                action.accept(actionClient, internalListener);
            }

            var copyUniqueAsyncActions = new HashMap<>(uniqueAsyncActions);
            uniqueAsyncActions.clear();
            final List<QueryRewriteAsyncAction<?, ?>> documentFetches = new ArrayList<>();
            for (var entry : copyUniqueAsyncActions.keySet()) {
                if (entry.fetchesDocument()) {
                    documentFetches.add(entry);
                } else {
                    entry.execute(actionClient, internalListener, copyUniqueAsyncActions.get(entry));
                }
            }
            ThrottledIterator.run(documentFetches.iterator(), (releasable, fetch) -> {
                if (countDown.isCountedDown()) {
                    // an action has already failed the round, so nothing would use the document
                    releasable.close();
                } else {
                    ActionListener.run(ActionListener.releaseAfter(internalListener, releasable), l -> {
                        cancellationCheck.run();
                        fetch.execute(actionClient, l, copyUniqueAsyncActions.get(fetch));
                    });
                }
            }, MAX_CONCURRENT_FETCHES, () -> {});
        }
    }

    /**
     * Returns the local cluster alias.
     */
    public String getLocalClusterAlias() {
        return localClusterAlias != null ? localClusterAlias : RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY;
    }

    /**
     * Returns the minimum {@link TransportVersion} for intra-cluster node-to-node communications. Returns null if it is unknown.
     */
    public TransportVersion getMinTransportVersion() {
        return minTransportVersion;
    }

    /**
     * Returns the fully qualified index including a remote cluster alias if applicable, and the index uuid
     */
    public Index getFullyQualifiedIndex() {
        return fullyQualifiedIndex;
    }

    /**
     * Returns the index settings for this context. This might return null if the
     * context has not index scope.
     */
    public IndexSettings getIndexSettings() {
        return indexSettings;
    }

    /**
     * Returns the MappingLookup for the queried index.
     */
    public MappingLookup getMappingLookup() {
        return mappingLookup;
    }

    /**
     *  Given an index pattern, checks whether it matches against the current shard. The pattern
     *  may represent a fully qualified index name if the search targets remote shards.
     */
    public boolean indexMatches(String pattern) {
        assert indexNameMatcher != null;
        return indexNameMatcher.test(pattern);
    }

    /**
     * Returns the names of all mapped fields that match a given pattern
     *
     * All names returned by this method are guaranteed to resolve to a
     * MappedFieldType if passed to {@link #getFieldType(String)}
     *
     * @param pattern the field name pattern
     */
    public Set<String> getMatchingFieldNames(String pattern) {
        if (isSliceFieldAlias(pattern)) {
            return Set.of(SliceIndexing.FIELD_NAME);
        }
        if (isRoutingHiddenBySlice(pattern) || isInternalSliceField(pattern)) {
            // A slice-enabled index hides _routing from field retrieval (it is fetched as _slice instead) and never
            // exposes its internal sort key and hash fields.
            return Set.of();
        }
        Set<String> matches;
        if (runtimeMappings.isEmpty()) {
            matches = mappingLookup.getMatchingFieldNames(pattern);
        } else {
            matches = new HashSet<>(mappingLookup.getMatchingFieldNames(pattern));
            if ("*".equals(pattern)) {
                matches.addAll(runtimeMappings.keySet());
            } else if (Regex.isSimpleMatchPattern(pattern) == false) {
                // no wildcard
                if (runtimeMappings.containsKey(pattern)) {
                    matches.add(pattern);
                }
            } else {
                for (String name : runtimeMappings.keySet()) {
                    if (Regex.simpleMatch(pattern, name)) {
                        matches.add(name);
                    }
                }
            }
        }
        if (isSliceFieldAliasEnabled()
            && (matches.contains(SliceIndexing.SLICE_KEY_FIELD_NAME) || matches.contains(SliceIndexing.SLICE_HASH_FIELD_NAME))) {
            matches = new HashSet<>(matches);
            matches.remove(SliceIndexing.SLICE_KEY_FIELD_NAME);
            matches.remove(SliceIndexing.SLICE_HASH_FIELD_NAME);
        }
        // If the field is not allowed, behave as if it is not mapped
        return allowedFields == null ? matches : matches.stream().filter(allowedFields).collect(Collectors.toSet());
    }

    protected final boolean isSliceFieldAlias(String fieldName) {
        return isSliceFieldAliasEnabled() && SliceIndexing.FIELD_NAME.equals(fieldName);
    }

    /**
     * A slice-enabled index keeps routing and slicing non-overlapping: {@code _routing} is not retrievable by name (it is
     * surfaced as {@code _slice} instead). Its {@link #getFieldType} stays resolvable so slice routing filters still work.
     */
    protected final boolean isRoutingHiddenBySlice(String fieldName) {
        return isSliceFieldAliasEnabled() && RoutingFieldMapper.NAME.equals(fieldName);
    }

    /**
     * {@code _slice_key} exists only for the slice layout (the index sort) and {@code _slice_hash} is a reserved name.
     * Their encoded values mean nothing to users, so they are never resolvable by name on a slice-enabled index.
     */
    protected final boolean isInternalSliceField(String fieldName) {
        return isSliceFieldAliasEnabled()
            && (SliceIndexing.SLICE_KEY_FIELD_NAME.equals(fieldName) || SliceIndexing.SLICE_HASH_FIELD_NAME.equals(fieldName));
    }

    private boolean isSliceFieldAliasEnabled() {
        return indexSettings != null && indexSettings.isSliceEnabled();
    }

    /**
     * @return An {@link Iterable} with key the field name and value the MappedFieldType
     */
    public Iterable<Map.Entry<String, MappedFieldType>> getAllFields() {
        Map<String, MappedFieldType> allFromMapping = mappingLookup.getFullNameToFieldType();
        Set<Map.Entry<String, MappedFieldType>> allEntrySet = allowedFields == null
            ? allFromMapping.entrySet()
            : allFromMapping.entrySet().stream().filter(entry -> allowedFields.test(entry.getKey())).collect(Collectors.toSet());
        if (runtimeMappings.isEmpty()) {
            return allEntrySet;
        }
        Set<Map.Entry<String, MappedFieldType>> runtimeEntrySet = allowedFields == null
            ? runtimeMappings.entrySet()
            : runtimeMappings.entrySet().stream().filter(entry -> allowedFields.test(entry.getKey())).collect(Collectors.toSet());
        // runtime mappings and non-runtime fields don't overlap, so we can simply concatenate the iterables here
        return () -> Iterators.concat(allEntrySet.iterator(), runtimeEntrySet.iterator());
    }

    /**
     * Returns {@code true} if {@code name} is a concrete mapped field in this index — either an
     * explicitly mapped field, a runtime field, or a dynamically-resolved sub-field of a
     * {@link MetadataFieldMapper} — and is permitted by the {@link #allowedFields} predicate when set.
     * <p>
     *     Unlike {@link SearchExecutionContext#isFieldMapped}, this does <em>not</em>
     *     include fields that are only dynamically resolved, such as sub-keys of
     *     {@code flattened} fields. Those sub-keys are not visible to the coordinator
     *     via field caps and using them in a block loader would cause element-type
     *     mismatches at runtime. Sub-fields of {@link MetadataFieldMapper} instances
     *     (e.g. {@code _project._alias}) are allowed because they are registered
     *     metadata mappers and are reported by field caps.
     * </p>
     * <p>
     *      This is <strong>mostly</strong> used by ESQL because it exposes flattened
     *      sub-fields using its own machinery.
     * </p>
     */
    public boolean isMappedField(String name) {
        if (allowedFields != null && false == allowedFields.test(name)) {
            return false;
        }
        String fieldName = resolveSliceAlias(name);
        if (mappingLookup.getFullNameToFieldType().containsKey(fieldName) || runtimeMappings.containsKey(fieldName)) {
            return true;
        }
        int dotIndex = fieldName.indexOf('.');
        if (dotIndex > 0) {
            return mappingLookup.getMapper(fieldName.substring(0, dotIndex)) instanceof MetadataFieldMapper metaMapper
                && metaMapper.fieldType() instanceof DynamicFieldType dft
                && dft.getChildFieldType(fieldName.substring(dotIndex + 1)) != null;
        }
        return false;
    }

    public ResolvedIndices getResolvedIndices() {
        return resolvedIndices;
    }

    /** A coordinator needs only the names to exclude request-shadowed fields from mapping-based rewrites. */
    public void setRequestRuntimeMappings(Map<String, Object> mappings) {
        if (mappings.isEmpty()) {
            requestRuntimeFields = Set.of();
        } else {
            Set<String> names = new HashSet<>();
            RuntimeField.forEachDeclaredFieldName(mappings, names::add);
            requestRuntimeFields = Set.copyOf(names);
        }
    }

    public Set<String> requestRuntimeFields() {
        return requestRuntimeFields;
    }

    /**
     * Creates a request-level coordinator context for a subset of this request's indices. Inference-field discovery is scoped to
     * those indices, while async work remains owned by this context so it can be deduplicated with other queries and executed with
     * the same parent task. The lookup reservation and shared state stay with this context too, so the limits they place on the whole
     * request also cover the scope. The interceptor and cached inference-field presence remain local to the scope. Shard and can-match
     * contexts must retain their specialised mapping and rewrite behaviour.
     */
    public QueryRewriteContext withResolvedIndices(ResolvedIndices indices) {
        if (mappingLookup != MappingLookup.EMPTY || getClass() != QueryRewriteContext.class) {
            throw new IllegalStateException("Only a request-level coordinator rewrite context can be scoped to indices");
        }
        QueryRewriteContext owner = this;
        QueryRewriteContext scoped = new QueryRewriteContext(
            parserConfiguration,
            client,
            nowInMillis,
            minTransportVersion,
            localClusterAlias,
            indices,
            pit,
            queryRewriteInterceptor,
            ccsMinimizeRoundTrips,
            isExplain,
            isProfile,
            allowPartialSearchResults
        ) {
            @Override
            public void registerAsyncAction(BiConsumer<Client, ActionListener<?>> action) {
                owner.registerAsyncAction(action);
            }

            @Override
            public <T, U extends QueryRewriteAsyncAction<T, U>> void registerUniqueAsyncAction(
                QueryRewriteAsyncAction<T, U> action,
                Consumer<T> consumer
            ) {
                owner.registerUniqueAsyncAction(action, consumer);
            }

            @Override
            public boolean hasAsyncActions() {
                return owner.hasAsyncActions();
            }

            @Override
            public void executeAsyncActions(ActionListener<Void> listener) {
                owner.executeAsyncActions(listener);
            }

            @Override
            public Runnable getCancellationCheck() {
                return owner.getCancellationCheck();
            }

            @Override
            public void setCancellationCheck(Runnable check) {
                owner.setCancellationCheck(check);
            }

            @Override
            public void setParentTask(TaskId task) {
                owner.setParentTask(task);
            }

            @Override
            public void addPhaseFailures(List<SearchPhaseFailure> failures) {
                owner.addPhaseFailures(failures);
            }

            @Override
            public List<SearchPhaseFailure> phaseFailures() {
                return owner.phaseFailures();
            }

            @Override
            public void setLookupReservation(LookupReservation lookupReservation) {
                owner.setLookupReservation(lookupReservation);
            }

            @Override
            @Nullable
            public LookupReservation lookupReservation() {
                return owner.lookupReservation();
            }

            @Override
            public <T> ActionListener<T> holdLookupsUntilCompleted(ActionListener<T> listener) {
                return owner.holdLookupsUntilCompleted(listener);
            }

            @Override
            public <T> T getOrCreateSharedState(Class<T> type, Supplier<T> factory) {
                return owner.getOrCreateSharedState(type, factory);
            }
        };
        scoped.requestRuntimeFields = requestRuntimeFields;
        return scoped;
    }

    /**
     * Returns whether concrete local indices include any inference fields. Returns {@code null} if unknown.
     */
    @Nullable
    public Boolean getHasAnyLocalInferenceFields() {
        return hasAnyLocalInferenceFields;
    }

    /**
     * Sets whether concrete local indices include any inference fields.
     */
    public void setHasAnyLocalInferenceFields(boolean hasAnyLocalInferenceFields) {
        // we don't expect this to ever change during the lifetime of the context
        assert this.hasAnyLocalInferenceFields == null || this.hasAnyLocalInferenceFields == hasAnyLocalInferenceFields;
        this.hasAnyLocalInferenceFields = hasAnyLocalInferenceFields;
    }

    /**
     * Returns the {@link PointInTimeBuilder} used by the search request, or null if not specified.
     */
    @Nullable
    public PointInTimeBuilder getPointInTimeBuilder() {
        return pit;
    }

    /**
     * Retrieve the first tier preference from the index setting. If the setting is not
     * present, then return null.
     */
    @Nullable
    public String getTierPreference() {
        return getFirstTierPreference(getIndexSettings().getSettings(), null);
    }

    public static String getFirstTierPreference(Settings settings, String defaultTierPreference) {
        String value = DataTier.TIER_PREFERENCE_SETTING.get(settings);
        if (Strings.hasText(value) == false) {
            return defaultTierPreference;
        }
        // Tier preference can be a comma-delimited list of tiers, ordered by preference
        // It was decided we should only test the first of these potentially multiple preferences.
        int separatorPosition = value.indexOf(',');
        return (separatorPosition != -1 ? value.substring(0, separatorPosition) : value).trim();
    }

    public QueryRewriteInterceptor getQueryRewriteInterceptor() {
        return queryRewriteInterceptor;
    }

    public void setQueryRewriteInterceptor(QueryRewriteInterceptor queryRewriteInterceptor) {
        this.queryRewriteInterceptor = queryRewriteInterceptor;
    }

    /**
     * Returns the minimum lower bound across the time ranges filters against the @timestamp field included in the query
     */
    public Long getTimeRangeFilterFromMillis() {
        return timeRangeFilterFromMillis;
    }

    /**
     * Optionally records the lower bound of a time range filter included in the query. For telemetry purposes.
     */
    public void setTimeRangeFilterFromMillis(String fieldName, long timeRangeFilterFromMillis, DateFieldMapper.Resolution resolution) {
        if (trackTimeRangeFilterFrom) {
            if (DataStream.TIMESTAMP_FIELD_NAME.equals(fieldName) || IndexMetadata.EVENT_INGESTED_FIELD_NAME.equals(fieldName)) {
                // if we got a timestamp with nanoseconds precision, round it down to millis
                if (resolution == DateFieldMapper.Resolution.NANOSECONDS) {
                    timeRangeFilterFromMillis = timeRangeFilterFromMillis / 1_000_000;
                }
                if (this.timeRangeFilterFromMillis == null) {
                    this.timeRangeFilterFromMillis = timeRangeFilterFromMillis;
                } else {
                    // if there's more range filters on timestamp, we'll take the lowest of the lower bounds
                    this.timeRangeFilterFromMillis = Math.min(timeRangeFilterFromMillis, this.timeRangeFilterFromMillis);
                }
            }
        }
    }

    /**
     * Records the lower bound of a time range filter included in the query. For telemetry purposes.
     * Similar to {@link #setTimeRangeFilterFromMillis(String, long, DateFieldMapper.Resolution)} but used to copy the value from
     * another instance of the context, that had its value previously set.
     */
    public void setTimeRangeFilterFromMillis(long timeRangeFilterFromMillis) {
        this.timeRangeFilterFromMillis = timeRangeFilterFromMillis;
    }

    /**
     * Enables or disables the tracking of the lower bound for time range filters against the @timestamp field,
     * done via {@link #setTimeRangeFilterFromMillis(String, long, DateFieldMapper.Resolution)}. Tracking is enabled by default,
     * and explicitly disabled to ensure we don't record the bound for range queries within should and must_not clauses.
     */
    public void setTrackTimeRangeFilterFrom(boolean trackTimeRangeFilterFrom) {
        this.trackTimeRangeFilterFrom = trackTimeRangeFilterFrom;
    }

    public boolean isTrackTimeRangeFilterFrom() {
        return trackTimeRangeFilterFrom;
    }

    /**
     * Registers an async action that must be executed only once before the next rewrite round.
     * A {@link Consumer} argument is also required.
     * When an async action is registered multiple times, we simply collect all the consumers associated with it.
     * After the async action is executed, all consumers associated with it will be executed and receive as argument
     * the result of the async action.
     */
    public <T, U extends QueryRewriteAsyncAction<T, U>> void registerUniqueAsyncAction(
        QueryRewriteAsyncAction<T, U> action,
        Consumer<T> consumer
    ) {
        uniqueAsyncActions.computeIfAbsent(action, k -> new ArrayList<>()).add(consumer);
    }

    /**
     * Returns the state of the given type that every rewrite round using this context shares, creating it with {@code factory} the
     * first time it is asked for.
     * <p>
     * Async actions are registered and run one rewrite round at a time, and parts of a request, such as a retriever and the
     * aggregations, are rewritten in different rounds. A rewriteable that must limit what all its instances in a request do together,
     * such as the memory the results of their async actions retain, keeps that limit here, where every round sees it.
     */
    public <T> T getOrCreateSharedState(Class<T> type, Supplier<T> factory) {
        return type.cast(sharedState.computeIfAbsent(type, k -> factory.get()));
    }
}
