/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.common.util.concurrent;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.lucene.util.Accountable;
import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.action.support.ContextPreservingActionListener;
import org.elasticsearch.client.internal.OriginSettingClient;
import org.elasticsearch.common.ReferenceDocs;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Setting.Property;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.Maps;
import org.elasticsearch.common.util.set.Sets;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Tuple;
import org.elasticsearch.http.HttpTransportSettings;
import org.elasticsearch.rest.RestController;
import org.elasticsearch.rest.RestRequest;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.tasks.TaskContext;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.function.Supplier;

import static org.elasticsearch.http.HttpTransportSettings.SETTING_HTTP_MAX_WARNING_HEADER_COUNT;
import static org.elasticsearch.http.HttpTransportSettings.SETTING_HTTP_MAX_WARNING_HEADER_SIZE;
import static org.elasticsearch.tasks.Task.HEADERS_TO_COPY;

/**
 * A ThreadContext is a map of string headers and a transient map of keyed objects that are associated with
 * a thread. It allows to store and retrieve header information across method calls, network calls as well as threads spawned from a
 * thread that has a {@link ThreadContext} associated with. Threads spawned from a {@link org.elasticsearch.threadpool.ThreadPool}
 * have out of the box support for {@link ThreadContext} and all threads spawned will inherit the {@link ThreadContext} from the thread
 * that it is forking from.". Network calls will also preserve the senders headers automatically.
 * <p>
 * Consumers of ThreadContext usually don't need to interact with adding or stashing contexts. Every elasticsearch thread is managed by
 * a thread pool or executor being responsible for stashing and restoring the threads context. For instance if a network request is
 * received, all headers are deserialized from the network and directly added as the headers of the threads {@link ThreadContext}
 * (see {@link #readHeaders(StreamInput)}. In order to not modify the context that is currently active on this thread the network code
 * uses a try/with pattern to stash it's current context, read headers into a fresh one and once the request is handled or a handler thread
 * is forked (which in turn inherits the context) it restores the previous context. For instance:
 * </p>
 * <pre>
 *     // current context is stashed and replaced with a default context
 *     try (StoredContext context = threadContext.stashContext()) {
 *         threadContext.readHeaders(in); // read headers into current context
 *         if (fork) {
 *             threadPool.execute(() -&gt; request.handle()); // inherits context
 *         } else {
 *             request.handle();
 *         }
 *     }
 *     // previous context is restored on StoredContext#close()
 * </pre>
 *
 */
public final class ThreadContext implements Writeable {

    public static final String PREFIX = "request.headers";
    public static final Setting<Settings> DEFAULT_HEADERS_SETTING = Setting.groupSetting(PREFIX + ".", Property.NodeScope);

    public enum HeadersFor {
        LOCAL_CLUSTER,
        REMOTE_CLUSTER
    }

    /**
     * Name for the {@link #stashWithOrigin origin} attribute.
     */
    public static final String ACTION_ORIGIN_TRANSIENT_NAME = "action.origin";

    private static final Logger logger = LogManager.getLogger(ThreadContext.class);
    private static final ThreadContextStruct DEFAULT_CONTEXT = new ThreadContextStruct();
    private final Map<String, String> defaultHeader;
    private final ThreadLocal<ThreadContextStruct> threadLocal;
    private final int maxWarningHeaderCount;
    private final long maxWarningHeaderSize;
    @Nullable
    private volatile TaskContextListener taskContextListener;

    /**
     * Creates a new ThreadContext instance
     * @param settings the settings to read the default request headers from
     */
    public ThreadContext(Settings settings) {
        this.defaultHeader = buildDefaultHeaders(settings);
        this.threadLocal = ThreadLocal.withInitial(() -> DEFAULT_CONTEXT);
        this.maxWarningHeaderCount = SETTING_HTTP_MAX_WARNING_HEADER_COUNT.get(settings);
        this.maxWarningHeaderSize = SETTING_HTTP_MAX_WARNING_HEADER_SIZE.get(settings).getBytes();
    }

    /**
     * Listener for changes of the task the current thread works on behalf of, see {@link #setTaskContextListener}.
     */
    @FunctionalInterface
    public interface TaskContextListener {
        /**
         * Called on the thread whose task changed, after the change was applied. Implementations must be cheap and must not
         * modify this thread context.
         *
         * @param task the task the thread now works on behalf of, or {@code null} if none
         */
        void onTaskContextChanged(@Nullable TaskContext task);
    }

    /**
     * Registers a listener that is notified on the executing thread whenever the task it works on behalf of changes: when a task is
     * registered, when a context is stashed or restored, or when a preserved context is restored on a thread pool thread. This makes
     * it possible to attribute work done on a thread to a task, e.g. for profiling. Only one listener can be registered.
     */
    public void setTaskContextListener(@Nullable TaskContextListener listener) {
        this.taskContextListener = listener;
    }

    private void setThreadContextStruct(ThreadContextStruct newContext) {
        final TaskContextListener listener = taskContextListener;
        if (listener == null) {
            threadLocal.set(newContext);
            return;
        }
        final TaskContext previousTask = threadLocal.get().effectiveTask();
        threadLocal.set(newContext);
        final TaskContext task = newContext.effectiveTask();
        if (previousTask != task) {
            listener.onTaskContextChanged(task);
        }
    }

    /**
     * Removes the current context and resets a default context except for headers involved in task tracing and project awareness.
     * The removed context can be restored by closing the returned {@link StoredContext}.
     * @return a stored context that will restore the current context to its state at the point this method was called
     */
    public StoredContext stashContext() {
        return stashContextPreservingRequestHeaders(HeadersFor.LOCAL_CLUSTER, Collections.emptySet());
    }

    /**
     * Just like {@link #stashContext()} but also preserves request headers specified via {@code requestHeaders},
     * if these exist in the context before stashing.
     */
    public StoredContext stashContextPreservingRequestHeaders(HeadersFor headersFor, Set<String> requestHeaders) {
        final ThreadContextStruct context = threadLocal.get();

        /*
         * When the context is stashed, it should be empty, except for headers that were specified to be preserved via `requestHeaders`
         * and a set of default headers such as X-Opaque-ID, which are always copied (specified via `Task.HEADERS_TO_COPY`).
         *
         * X-Opaque-ID should be preserved in a threadContext in order to propagate this across threads.
         * This is needed so the DeprecationLogger in another thread can see the value of X-Opaque-ID provided by a user.
         * The same is applied to Task.TRACE_ID and other values specified in `Task.HEADERS_TO_COPY`.
         */
        final Set<String> requestHeadersToCopy = getRequestHeadersToCopy(headersFor, requestHeaders);
        boolean hasHeadersToCopy = false;
        if (context.requestHeaders.isEmpty() == false) {
            for (String header : requestHeadersToCopy) {
                if (context.requestHeaders.containsKey(header)) {
                    hasHeadersToCopy = true;
                    break;
                }
            }
        }

        boolean hasTransientHeadersToCopy = context.transientHeaders.containsKey(Task.APM_TRACE_CONTEXT);

        ThreadContextStruct threadContextStruct = DEFAULT_CONTEXT;
        if (hasHeadersToCopy) {
            Map<String, String> copiedHeaders = getHeadersPresentInContext(context, requestHeadersToCopy);
            threadContextStruct = DEFAULT_CONTEXT.putHeaders(copiedHeaders);
        }
        if (hasTransientHeadersToCopy) {
            threadContextStruct = threadContextStruct.putTransient(
                Task.APM_TRACE_CONTEXT,
                context.transientHeaders.get(Task.APM_TRACE_CONTEXT)
            );
        }
        // work done in a stashed context (e.g. internal requests on behalf of a user request) still belongs to the task
        final Object task = context.transientHeaders.get(Task.TASK_CONTEXT);
        if (task != null) {
            threadContextStruct = threadContextStruct.putTransient(Task.TASK_CONTEXT, task);
        }
        final Object parentTask = context.transientHeaders.get(Task.PARENT_TASK_CONTEXT);
        if (parentTask != null) {
            threadContextStruct = threadContextStruct.putTransient(Task.PARENT_TASK_CONTEXT, parentTask);
        }
        final Object restOrigin = context.transientHeaders.get(Task.REST_ORIGIN);
        if (restOrigin != null) {
            threadContextStruct = threadContextStruct.putTransient(Task.REST_ORIGIN, restOrigin);
        }
        setThreadContextStruct(threadContextStruct);

        // If the node and thus the threadLocal get closed while this task is still executing, we don't want this runnable to fail with an
        // uncaught exception
        return storedOriginalContext(context);
    }

    public StoredContext stashContextPreservingRequestHeaders(HeadersFor headersFor, final String... requestHeaders) {
        return stashContextPreservingRequestHeaders(headersFor, Set.of(requestHeaders));
    }

    /**
     * Removes the current context and replaces it with a completely empty default context, detaching execution entirely from the calling
     * context. The calling context can be restored by closing the returned {@link StoredContext}. Similar to {@link #stashContext()} except
     * that this method does not even preserve tracing-related headers.
     */
    public StoredContext newEmptyContext() {
        final var callingContext = threadLocal.get();
        setThreadContextStruct(DEFAULT_CONTEXT);
        return storedOriginalContext(callingContext);
    }

    /**
     * Removes the current context and replaces it with a completely empty system context, detaching execution entirely from the calling
     * context. The calling context can be restored by closing the returned {@link StoredContext}. Similar to {@link #stashContext()} except
     * that this method does not even preserve tracing-related headers.
     */
    public StoredContext newEmptySystemContext() {
        final var callingContext = threadLocal.get();
        setThreadContextStruct(DEFAULT_CONTEXT.setSystemContext());
        return storedOriginalContext(callingContext);
    }

    /**
     * When using a {@link org.elasticsearch.telemetry.tracing.Tracer} to capture activity in Elasticsearch, when a parent span is already
     * in progress, it is necessary to start a new context before beginning a child span. This method creates a context,
     * moving tracing-related fields to different names so that a new child span can be started. This child span will pick up
     * the moved fields and use them to establish the parent-child relationship.
     *
     * Response headers will be propagated. If no parent span is in progress (meaning there's no trace context), this will behave exactly
     * the same way as {@link #newStoredContextPreservingResponseHeaders}.
     *
     * @return a stored context, which can be restored when this context is no longer needed.
     */
    public StoredContext newTraceContext() {
        final ThreadContextStruct originalContext = threadLocal.get();

        final ThreadContextStruct traceContext;

        final var requestHeaders = originalContext.requestHeaders;
        final var transientHeaders = originalContext.transientHeaders;

        final boolean hasTraceHeaders = requestHeaders.containsKey(Task.TRACE_PARENT_HTTP_HEADER)
            || requestHeaders.containsKey(Task.TRACE_STATE)
            || transientHeaders.containsKey(Task.APM_TRACE_CONTEXT);

        if (hasTraceHeaders == false) {
            final boolean hasParentTraceHeaders = (transientHeaders.containsKey(Task.PARENT_TRACE_PARENT_HEADER)
                || transientHeaders.containsKey(Task.PARENT_TRACE_STATE)
                || transientHeaders.containsKey(Task.PARENT_APM_TRACE_CONTEXT));

            if (hasParentTraceHeaders == false) {
                // no need to copy if no trace headers are present
                traceContext = originalContext;
            } else {
                // tracing was stopped (e.g. after reaching max spans);
                // remove parent trace headers to not attempt creating any further, immediately discarded spans
                final Map<String, Object> newTransientHeaders = new HashMap<>(transientHeaders);
                newTransientHeaders.remove(Task.PARENT_TRACE_PARENT_HEADER);
                newTransientHeaders.remove(Task.PARENT_TRACE_STATE);
                newTransientHeaders.remove(Task.PARENT_APM_TRACE_CONTEXT);

                traceContext = new ThreadContextStruct(
                    requestHeaders,
                    originalContext.responseHeaders,
                    newTransientHeaders,
                    originalContext.isSystemContext,
                    originalContext.warningHeadersSize
                );
            }
        } else {
            final Map<String, String> newRequestHeaders = new HashMap<>(requestHeaders);
            final Map<String, Object> newTransientHeaders = new HashMap<>(transientHeaders);

            final String previousTraceParent = newRequestHeaders.remove(Task.TRACE_PARENT_HTTP_HEADER);
            if (previousTraceParent != null) {
                newTransientHeaders.put(Task.PARENT_TRACE_PARENT_HEADER, previousTraceParent);
            }

            final String previousTraceState = newRequestHeaders.remove(Task.TRACE_STATE);
            if (previousTraceState != null) {
                newTransientHeaders.put(Task.PARENT_TRACE_STATE, previousTraceState);
            }

            final Object previousTraceContext = newTransientHeaders.remove(Task.APM_TRACE_CONTEXT);
            if (previousTraceContext != null) {
                newTransientHeaders.put(Task.PARENT_APM_TRACE_CONTEXT, previousTraceContext);
                // Remove the trace start time override for a previous context if such a context already exists.
                // If kept, all spans would contain the same start time.
                newTransientHeaders.remove(Task.TRACE_START_TIME);
            }

            traceContext = new ThreadContextStruct(
                newRequestHeaders,
                originalContext.responseHeaders,
                newTransientHeaders,
                originalContext.isSystemContext,
                originalContext.warningHeadersSize
            );
        }
        // this is the context when this method returns
        final ThreadContextStruct newContext = traceContext.withTaskAsParent();
        if (newContext != originalContext) {
            setThreadContextStruct(newContext);
        }
        // Tracing shouldn't interrupt the propagation of response headers, so in the same as
        // #newStoredContextPreservingResponseHeaders(), pass on any potential changes to the response headers.
        return () -> {
            var found = threadLocal.get();
            if (found != newContext) {
                setThreadContextStruct(originalContext.putResponseHeaders(found.responseHeaders));
            } else {
                setThreadContextStruct(originalContext);
            }
        };
    }

    public boolean hasApmTraceContext() {
        return threadLocal.get().hasApmTraceContext();
    }

    public boolean hasParentApmTraceContext() {
        return threadLocal.get().hasParentApmTraceContext();
    }

    /**
     * When using a {@link org.elasticsearch.telemetry.tracing.Tracer}, sometimes you need to start a span completely unrelated
     * to any current span. In order to avoid any parent/child relationship being created, this method creates a new
     * context that clears all the tracing fields.
     *
     * @return a stored context, which can be restored when this context is no longer needed.
     */
    public StoredContext clearTraceContext() {
        final ThreadContextStruct context = threadLocal.get();
        final Map<String, String> newRequestHeaders = new HashMap<>(context.requestHeaders);
        final Map<String, Object> newTransientHeaders = new HashMap<>(context.transientHeaders);

        newRequestHeaders.remove(Task.TRACE_PARENT_HTTP_HEADER);
        newRequestHeaders.remove(Task.TRACE_STATE);

        newTransientHeaders.remove(Task.PARENT_TRACE_PARENT_HEADER);
        newTransientHeaders.remove(Task.PARENT_TRACE_STATE);
        newTransientHeaders.remove(Task.APM_TRACE_CONTEXT);
        newTransientHeaders.remove(Task.PARENT_APM_TRACE_CONTEXT);

        setThreadContextStruct(
            new ThreadContextStruct(
                newRequestHeaders,
                context.responseHeaders,
                newTransientHeaders,
                context.isSystemContext,
                context.warningHeadersSize
            )
        );
        return storedOriginalContext(context);
    }

    private StoredContext storedOriginalContext(ThreadContextStruct originalContext) {
        return () -> setThreadContextStruct(originalContext);
    }

    private static Set<String> getRequestHeadersToCopy(HeadersFor headersFor, Set<String> requestHeaders) {
        if (requestHeaders.isEmpty() && headersFor == HeadersFor.LOCAL_CLUSTER) {
            return HEADERS_TO_COPY;
        }
        final Set<String> allRequestHeadersToCopy = new HashSet<>(HEADERS_TO_COPY);
        if (headersFor == HeadersFor.REMOTE_CLUSTER) {
            // Don't send the current project id to a remote cluster/project
            allRequestHeadersToCopy.remove(Task.X_ELASTIC_PROJECT_ID_HTTP_HEADER);
        }
        allRequestHeadersToCopy.addAll(requestHeaders);
        return Set.copyOf(allRequestHeadersToCopy);
    }

    private static Map<String, String> getHeadersPresentInContext(ThreadContextStruct context, Set<String> headers) {
        Map<String, String> map = Maps.newMapWithExpectedSize(headers.size());
        for (String header : headers) {
            final String value = context.requestHeaders.get(header);
            if (value != null) {
                map.put(header, value);
            }
        }
        return map;
    }

    /**
     * Captures the current thread context as writeable, allowing it to be serialized out later
     */
    public Writeable captureAsWriteable() {
        final ThreadContextStruct context = threadLocal.get();
        return out -> context.writeTo(out, defaultHeader);
    }

    /**
     * Removes the current context and resets a default context marked with as
     * originating from the supplied string. The removed context can be
     * restored by closing the returned {@link StoredContext}. Callers should
     * be careful to save the current context before calling this method and
     * restore it any listeners, likely with
     * {@link ContextPreservingActionListener}. Use {@link OriginSettingClient}
     * which can be used to do this automatically.
     * <p>
     * Without security the origin is ignored, but security uses it to authorize
     * actions that are made up of many sub-actions. These actions call
     * {@link #stashWithOrigin} before performing on behalf of a user that
     * should be allowed even if the user doesn't have permission to perform
     * those actions on their own.
     * <p>
     * For example, a user might not have permission to GET from the tasks index
     * but the tasks API will perform a get on their behalf using this method
     * if it can't find the task in memory.
     */
    public StoredContext stashWithOrigin(String origin) {
        final ThreadContext.StoredContext storedContext = stashContext();
        putTransient(ACTION_ORIGIN_TRANSIENT_NAME, origin);
        return storedContext;
    }

    /**
     * Removes the current context and resets a new context that contains a merge of the current headers and the given headers.
     * The removed context can be restored when closing the returned {@link StoredContext}. The merge strategy is that headers
     * that are already existing are preserved unless they are defaults.
     */
    public StoredContext stashAndMergeHeaders(Map<String, String> headers) {
        final ThreadContextStruct context = threadLocal.get();
        Map<String, String> newHeader = new HashMap<>(headers);
        newHeader.putAll(context.requestHeaders);
        setThreadContextStruct(DEFAULT_CONTEXT.putHeaders(newHeader));
        return storedOriginalContext(context);
    }

    /**
     * Just like {@link #stashContext()} but no default context is set and the response headers of the restore thread will be preserved.
     */
    public StoredContext newStoredContextPreservingResponseHeaders() {
        final ThreadContextStruct originalContext = threadLocal.get();
        return () -> {
            var found = threadLocal.get();
            if (found != originalContext) {
                setThreadContextStruct(originalContext.putResponseHeaders(found.responseHeaders));
            }
        };
    }

    /**
     * Capture the current context and then restore the given context, returning a {@link StoredContext} that reverts back to the current
     * context again. Equivalent to using {@link #newStoredContext()} and then calling {@code existingContext.restore()}.
     */
    public StoredContext restoreExistingContext(StoredContext existingContext) {
        final var originalContext = threadLocal.get();
        existingContext.restore();
        return storedOriginalContext(originalContext);
    }

    /**
     * Just like {@link #stashContext()} but no default context is set.
     */
    public StoredContext newStoredContext() {
        final ThreadContextStruct originalContext = threadLocal.get();
        return storedOriginalContext(originalContext);
    }

    /**
     * Just like {@link #stashContext()} but no default context is set. Instead, the {@code transientHeadersToClear} argument can be used
     * to clear specific transient headers in the new context and {@code requestHeadersToClear} can be used to clear specific request
     * headers. All original headers (without the {@code responseHeaders}) are restored by closing the returned {@link StoredContext}.
     */
    public StoredContext newStoredContext(Collection<String> transientHeadersToClear, Collection<String> requestHeadersToClear) {
        return newStoredContext(false, transientHeadersToClear, requestHeadersToClear);
    }

    /**
     * Just like {@link #newStoredContext(Collection, Collection)} but all headers are restored to original,
     * except of {@code responseHeaders} which will be preserved from the restore thread.
     */
    public StoredContext newStoredContextPreservingResponseHeaders(
        Collection<String> transientHeadersToClear,
        Collection<String> requestHeadersToClear
    ) {
        return newStoredContext(true, transientHeadersToClear, requestHeadersToClear);
    }

    private StoredContext newStoredContext(
        boolean preserveResponseHeaders,
        Collection<String> transientHeadersToClear,
        Collection<String> requestHeadersToClear
    ) {
        final ThreadContextStruct originalContext = threadLocal.get();
        // clear specific transient headers from the current context
        Map<String, Object> newTransientHeaders = null;
        for (String transientHeaderToClear : transientHeadersToClear) {
            if (originalContext.transientHeaders.containsKey(transientHeaderToClear)) {
                if (newTransientHeaders == null) {
                    newTransientHeaders = new HashMap<>(originalContext.transientHeaders);
                }
                newTransientHeaders.remove(transientHeaderToClear);
            }
        }
        Map<String, String> newRequestHeaders = null;
        for (String requestHeaderToClear : requestHeadersToClear) {
            if (originalContext.requestHeaders.containsKey(requestHeaderToClear)) {
                if (newRequestHeaders == null) {
                    newRequestHeaders = new HashMap<>(originalContext.requestHeaders);
                }
                newRequestHeaders.remove(requestHeaderToClear);
            }
        }
        if (newTransientHeaders != null || newRequestHeaders != null) {
            ThreadContextStruct threadContextStruct = new ThreadContextStruct(
                newRequestHeaders != null ? newRequestHeaders : originalContext.requestHeaders,
                originalContext.responseHeaders,
                newTransientHeaders != null ? newTransientHeaders : originalContext.transientHeaders,
                originalContext.isSystemContext,
                originalContext.warningHeadersSize
            );
            setThreadContextStruct(threadContextStruct);
        }
        // this is the context when this method returns
        final ThreadContextStruct newContext = threadLocal.get();
        return () -> {
            if (preserveResponseHeaders && threadLocal.get() != newContext) {
                setThreadContextStruct(originalContext.putResponseHeaders(threadLocal.get().responseHeaders));
            } else {
                setThreadContextStruct(originalContext);
            }
        };
    }

    /**
     * Returns a supplier that gathers a {@link #newStoredContextPreservingResponseHeaders()} and restores it once the
     * returned supplier is invoked. The context returned from the supplier is a stored version of the
     * suppliers callers context that should be restored once the originally gathered context is not needed anymore.
     * For instance this method should be used like this:
     *
     * <pre>
     *     Supplier&lt;ThreadContext.StoredContext&gt; restorable = context.newRestorableContext(true);
     *     new Thread() {
     *         public void run() {
     *             try (ThreadContext.StoredContext ctx = restorable.get()) {
     *                 // execute with the parents context and restore the threads context afterwards
     *             }
     *         }
     *
     *     }.start();
     * </pre>
     *
     * @param preserveResponseHeaders if set to <code>true</code> the response headers of the restore thread will be preserved.
     * @return a restorable context supplier
     */
    public Supplier<StoredContext> newRestorableContext(boolean preserveResponseHeaders) {
        return wrapRestorable(preserveResponseHeaders ? newStoredContextPreservingResponseHeaders() : newStoredContext());
    }

    /**
     * Same as {@link #newRestorableContext(boolean)} but wraps an existing context to restore.
     * @param storedContext the context to restore
     */
    public Supplier<StoredContext> wrapRestorable(StoredContext storedContext) {
        return () -> {
            StoredContext context = newStoredContext();
            storedContext.restore();
            return context;
        };
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        threadLocal.get().writeTo(out, defaultHeader);
    }

    /**
     * Reads the headers from the stream into the current context
     */
    public void readHeaders(StreamInput in) throws IOException {
        setHeaders(readHeadersFromStream(in));
    }

    public void setHeaders(Tuple<Map<String, String>, Map<String, Set<String>>> headerTuple) {
        final Map<String, String> requestHeaders = headerTuple.v1();
        final Map<String, Set<String>> responseHeaders = headerTuple.v2();
        final ThreadContextStruct struct;
        if (requestHeaders.isEmpty() && responseHeaders.isEmpty()) {
            struct = ThreadContextStruct.EMPTY;
        } else {
            struct = new ThreadContextStruct(requestHeaders, responseHeaders, Collections.emptyMap(), false);
        }
        setThreadContextStruct(struct);
    }

    public static Tuple<Map<String, String>, Map<String, Set<String>>> readHeadersFromStream(StreamInput in) throws IOException {
        final Map<String, String> requestHeaders = in.readMap(StreamInput::readString);
        final Map<String, Set<String>> responseHeaders = in.readMap(input -> {
            final int size = input.readVInt();
            if (size == 0) {
                return Collections.emptySet();
            } else if (size == 1) {
                return Collections.singleton(input.readString());
            } else {
                // use a linked hash set to preserve order
                final LinkedHashSet<String> values = Sets.newLinkedHashSetWithExpectedSize(size);
                for (int i = 0; i < size; i++) {
                    final String value = input.readString();
                    final boolean added = values.add(value);
                    assert added : value;
                }
                return values;
            }
        });
        return new Tuple<>(requestHeaders, responseHeaders);
    }

    /**
     * Returns the header for the given key or <code>null</code> if not present
     */
    public String getHeader(String key) {
        String value = threadLocal.get().requestHeaders.get(key);
        if (value == null) {
            return defaultHeader.get(key);
        }
        return value;
    }

    /**
     * Returns the header for the given key or defaultValue if not present
     */
    public String getHeaderOrDefault(String key, String defaultValue) {
        String value = getHeader(key);
        if (value == null) {
            return defaultValue;
        }
        return value;
    }

    /**
     * Returns all of the request headers from the thread's context.<br>
     * <b>Be advised, headers might contain credentials.</b>
     * In order to avoid storing, and erroneously exposing, such headers,
     * it is recommended to instead store security headers that prove
     * the credentials have been verified successfully, and which are
     * internal to the system, in the sense that they cannot be sent
     * by the clients.
     */
    public Map<String, String> getHeaders() {
        HashMap<String, String> map = new HashMap<>(defaultHeader);
        map.putAll(threadLocal.get().requestHeaders);
        return Collections.unmodifiableMap(map);
    }

    /**
     * Returns the request headers, without the default headers
     */
    public Map<String, String> getRequestHeadersOnly() {
        return Collections.unmodifiableMap(new HashMap<>(threadLocal.get().requestHeaders));
    }

    /**
     * Get a copy of all <em>response</em> headers.
     *
     * @return Never {@code null}.
     */
    public Map<String, List<String>> getResponseHeaders() {
        Map<String, Set<String>> responseHeaders = threadLocal.get().responseHeaders;
        Map<String, List<String>> map = Maps.newMapWithExpectedSize(responseHeaders.size());

        for (Map.Entry<String, Set<String>> entry : responseHeaders.entrySet()) {
            map.put(entry.getKey(), List.copyOf(entry.getValue()));
        }

        return Collections.unmodifiableMap(map);
    }

    /**
     * Copies all header key, value pairs into the current context
     */
    public void copyHeaders(Iterable<Map.Entry<String, String>> headers) {
        setThreadContextStruct(threadLocal.get().copyHeaders(headers));
    }

    /**
     * Puts a header into the context
     */
    public void putHeader(String key, String value) {
        setThreadContextStruct(threadLocal.get().putRequest(key, value));
    }

    /**
     * Puts all of the given headers into this context
     */
    public void putHeader(Map<String, String> header) {
        setThreadContextStruct(threadLocal.get().putHeaders(header));
    }

    public void setErrorTraceTransportHeader(RestRequest r) {
        // set whether data nodes should send back stack trace based on the `error_trace` query parameter
        if (r.paramAsBoolean(RestController.ERROR_TRACE_PARAM, RestController.ERROR_TRACE_DEFAULT)) {
            // We only set it if error_trace is true (defaults to false) to avoid sending useless bytes
            putHeader(RestController.ERROR_TRACE_PARAM, "true");
        }
    }

    /**
     * Puts a transient header object into this context
     */
    public void putTransient(String key, Object value) {
        setThreadContextStruct(threadLocal.get().putTransient(key, value));
    }

    /**
     * Returns a transient header object or <code>null</code> if there is no header for the given key
     */
    @SuppressWarnings("unchecked") // (T)object
    public <T> T getTransient(String key) {
        return (T) threadLocal.get().transientHeaders.get(key);
    }

    public boolean hasTransient(Collection<String> keys) {
        return threadLocal.get().transientHeaders.keySet().containsAll(keys);
    }

    /**
     * Returns unmodifiable copy of all transient headers.
     */
    public Map<String, Object> getTransientHeaders() {
        return Collections.unmodifiableMap(threadLocal.get().transientHeaders);
    }

    /**
     * Estimates the heap retained by the current request context: its request headers plus any transient header values that
     * implement {@link Accountable}. Header strings are sized as Latin-1 compact strings, which holds for the ASCII headers
     * Elasticsearch puts on the wire. Transient values that do not implement {@link Accountable} are not counted, and neither is
     * one that fails to report its size.
     */
    public long estimatedRequestContextBytes() {
        final ThreadContextStruct context = threadLocal.get();
        long bytes = 0;
        for (Map.Entry<String, String> header : context.requestHeaders.entrySet()) {
            bytes += sizeOfLatin1String(header.getKey()) + sizeOfLatin1String(header.getValue());
        }
        for (Object value : context.transientHeaders.values()) {
            if (value instanceof Accountable accountable) {
                bytes += ramBytesUsedOrZero(accountable);
            }
        }
        return bytes;
    }

    private static long ramBytesUsedOrZero(Accountable accountable) {
        try {
            return accountable.ramBytesUsed();
        } catch (Exception e) {
            // an estimate must never fail the request it is made for, and on a replica a failure would fail the shard copy
            logger.debug(
                () -> Strings.format(
                    "failed to estimate the size of a request context value of type [%s], counting it as zero",
                    accountable.getClass().getName()
                ),
                e
            );
            return 0;
        }
    }

    private static final long STRING_SHALLOW_SIZE = RamUsageEstimator.shallowSizeOfInstance(String.class);

    private static long sizeOfLatin1String(String string) {
        if (string == null) {
            // putHeader accepts null values, and an estimate must never fail the request it is made for
            return 0;
        }
        return STRING_SHALLOW_SIZE + RamUsageEstimator.alignObjectSize(RamUsageEstimator.NUM_BYTES_ARRAY_HEADER + string.length());
    }

    /**
     * Add the {@code value} for the specified {@code key}. Any duplicate {@code value} is ignored.
     *
     * @param key         the header name
     * @param value       the header value
     */
    public void addResponseHeader(final String key, final String value) {
        addResponseHeader(key, value, v -> v);
    }

    /**
     * Add the {@code value} for the specified {@code key} with the specified {@code uniqueValue} used for de-duplication. Any duplicate
     * {@code value} after applying {@code uniqueValue} is ignored.
     *
     * @param key         the header name
     * @param value       the header value
     * @param uniqueValue the function that produces de-duplication values
     */
    public void addResponseHeader(final String key, final String value, final Function<String, String> uniqueValue) {
        setThreadContextStruct(threadLocal.get().putResponse(key, value, uniqueValue, maxWarningHeaderCount, maxWarningHeaderSize));
    }

    /**
     * Atomically removes all values for the specified response-header {@code key} from the current
     * context and returns them. After this call, {@link #getResponseHeaders()} will not contain
     * {@code key}. You can still add new values via {@link #addResponseHeader}.
     *
     * <p>
     *     We use this in the transport protocol backwards compatibility branches to "take" warnings
     *     out of the thread context and move them into non-spooky-action-at-a-distance variables.
     *     Without this it's possible that the warnings would still be forwarded over the http response.
     * </p>
     *
     * <h4>Stash / stored-context interactions — overwriting restores</h4>
     * <p>
     *     {@link #stashContext()} and friends store a <strong>copy</strong> the context then,
     *     run some code, and then restore the copy. If you run {@code take} inside
     * </p>
     * <ol>
     *     <li>Store a <strong>copy</strong> of the context</li>
     *     <li>Run some code</li>
     *     <li>Restore the copy</li>
     * </ol>
     * <p>
     *     If you {@code take} in step 2, nothing changes in the copy. So:
     * </p>
     * {@snippet lang=java :
     *      try (StoredContext snap = threadContext.stashContext()) {
     *          threadContext.takeResponseHeaders("Warnings");
     *          logger.warn("warnings are gone {}", threadContext.getResponseHeaders().get("Warnings"));
     *      }
     *      logger.warn("warnings are back! {}", threadContext.getResponseHeaders().get("Warnings"));
     * }
     *
     * <h4>Stash / stored-context interactions — merging restores</h4>
     * <p>
     *     {@link #newStoredContextPreservingResponseHeaders()} and friends store a copy
     *     as above but they also <strong>merge</strong> changes from the called code. So:
     * </p>
     * {@snippet lang=java :
     *      try (StoredContext snap = threadContext.newStoredContextPreservingResponseHeaders()) {
     *          threadContext.takeResponseHeaders("Warnings");
     *          logger.warn("warnings are gone {}", threadContext.getResponseHeaders().get("Warnings"));
     *          threadContext.addResponseHeader("Warnings", "some new ones");
     *          logger.warn("just the new ones {}", threadContext.getResponseHeaders().get("Warnings"));
     *      }
     *      logger.warn("warnings contain both! {}", threadContext.getResponseHeaders().get("Warnings"));
     * }
     *
     * <h4>{@code warningHeadersSize} accounting</h4>
     * <p>
     *     When {@code key} is {@code "Warning"}, the {@code warningHeadersSize} counter
     *     is reset to zero, so the count/size throttle restarts.
     * </p>
     *
     * @param key the response header name whose values should be removed and returned
     * @return the values that were associated with {@code key}, preserving insertion order,
     *         or an empty list if none were present
     */
    public List<String> takeResponseHeaders(String key) {
        ThreadContextStruct current = threadLocal.get();
        Set<String> existing = current.responseHeaders.get(key);
        if (existing == null || existing.isEmpty()) {
            return List.of();
        }
        Map<String, Set<String>> newResponseHeaders = new HashMap<>(current.responseHeaders);
        newResponseHeaders.remove(key);
        long newWarningHeadersSize = key.equals("Warning") ? 0L : current.warningHeadersSize;
        setThreadContextStruct(
            new ThreadContextStruct(
                current.requestHeaders,
                newResponseHeaders,
                current.transientHeaders,
                current.isSystemContext,
                newWarningHeadersSize
            )
        );
        return List.copyOf(existing);
    }

    /**
     * Saves the current thread context and wraps command in a Runnable that restores that context before running command. If
     * <code>command</code> has already been passed through this method then it is returned unaltered rather than wrapped twice.
     */
    public Runnable preserveContext(Runnable command) {
        return doPreserveContext(command, false);
    }

    /**
     * Saves the current thread context and wraps command in a Runnable that restores that context before running command. Also
     * starts a new tracing context durin executing. If <code>command</code> has already been wrapped then it is returned unaltered.
     */
    public Runnable preserveContextWithTracing(Runnable command) {
        return doPreserveContext(command, true);
    }

    private Runnable doPreserveContext(Runnable command, boolean preserveContext) {
        if (command instanceof ContextPreservingAbstractRunnable) {
            return command;
        }
        if (command instanceof ContextPreservingRunnable) {
            return command;
        }
        if (command instanceof AbstractRunnable abstractRunnable) {
            return new ContextPreservingAbstractRunnable(abstractRunnable, preserveContext);
        }
        return new ContextPreservingRunnable(command);
    }

    /**
     * Unwraps a command that was previously wrapped by {@link #preserveContext(Runnable)}.
     */
    public static Runnable unwrap(Runnable command) {
        if (command instanceof WrappedRunnable) {
            return ((WrappedRunnable) command).unwrap();
        }
        return command;
    }

    /**
     * Returns true if the current context is the default context.
     */
    public boolean isDefaultContext() {
        return threadLocal.get() == DEFAULT_CONTEXT;
    }

    /**
     * Marks this thread context as an internal system context. This signals that actions in this context are issued
     * by the system itself rather than by a user action.
     */
    public void markAsSystemContext() {
        setThreadContextStruct(threadLocal.get().setSystemContext());
    }

    /**
     * Returns <code>true</code> iff this context is a system context
     */
    public boolean isSystemContext() {
        return threadLocal.get().isSystemContext;
    }

    /**
     * Remove unwanted and unneeded headers from the thread context. Does not store prior context.
     */
    public void sanitizeHeaders() {
        final ThreadContextStruct originalContext = threadLocal.get();
        final Map<String, String> newRequestHeaders = new HashMap<>(originalContext.requestHeaders);

        newRequestHeaders.entrySet()
            .removeIf(
                entry -> entry.getKey().equalsIgnoreCase("authorization")
                    || entry.getKey().equalsIgnoreCase("es-secondary-authorization")
                    || entry.getKey().equalsIgnoreCase("es-secondary-x-client-authentication")
                    || entry.getKey().equalsIgnoreCase("ES-Client-Authentication")
                    || entry.getKey().equalsIgnoreCase("X-Client-Authentication")
            );

        final ThreadContextStruct newContext = new ThreadContextStruct(
            newRequestHeaders,
            originalContext.responseHeaders,
            originalContext.transientHeaders,
            originalContext.isSystemContext,
            originalContext.warningHeadersSize
        );
        setThreadContextStruct(newContext);
        // intentionally not storing prior context to avoid restoring unwanted headers
    }

    @FunctionalInterface
    public interface StoredContext extends AutoCloseable, Releasable {
        default void restore() {
            close();
        }
    }

    public static Map<String, String> buildDefaultHeaders(Settings settings) {
        Settings headers = DEFAULT_HEADERS_SETTING.get(settings);
        if (headers == null) {
            return Map.of();
        } else {
            Map<String, String> defaultHeader = new HashMap<>();
            for (String key : headers.names()) {
                defaultHeader.put(key, headers.get(key));
            }
            return Map.copyOf(defaultHeader);
        }
    }

    private static final class ThreadContextStruct {

        private static final ThreadContextStruct EMPTY = new ThreadContextStruct(
            Collections.emptyMap(),
            Collections.emptyMap(),
            Collections.emptyMap(),
            false
        );

        private final Map<String, String> requestHeaders;
        private final Map<String, Object> transientHeaders;
        private final Map<String, Set<String>> responseHeaders;
        private final boolean isSystemContext;
        // saving current warning headers' size not to recalculate the size with every new warning header
        private final long warningHeadersSize;

        private ThreadContextStruct setSystemContext() {
            if (isSystemContext) {
                return this;
            }
            return new ThreadContextStruct(requestHeaders, responseHeaders, transientHeaders, true);
        }

        private ThreadContextStruct(
            Map<String, String> requestHeaders,
            Map<String, Set<String>> responseHeaders,
            Map<String, Object> transientHeaders,
            boolean isSystemContext
        ) {
            this(requestHeaders, responseHeaders, transientHeaders, isSystemContext, 0L);
        }

        private ThreadContextStruct(
            Map<String, String> requestHeaders,
            Map<String, Set<String>> responseHeaders,
            Map<String, Object> transientHeaders,
            boolean isSystemContext,
            long warningHeadersSize
        ) {
            this.requestHeaders = requestHeaders;
            this.responseHeaders = responseHeaders;
            this.transientHeaders = transientHeaders;
            this.isSystemContext = isSystemContext;
            this.warningHeadersSize = warningHeadersSize;
        }

        /**
         * This represents the default context and it should only ever be called by {@link #DEFAULT_CONTEXT}.
         */
        private ThreadContextStruct() {
            this(Collections.emptyMap(), Collections.emptyMap(), Collections.emptyMap(), false);
        }

        private ThreadContextStruct putRequest(String key, String value) {
            Map<String, String> newRequestHeaders = new HashMap<>(this.requestHeaders);
            putSingleHeader(key, value, newRequestHeaders);
            return new ThreadContextStruct(newRequestHeaders, responseHeaders, transientHeaders, isSystemContext);
        }

        private static <T> void putSingleHeader(String key, T value, Map<String, T> newHeaders) {
            if (newHeaders.putIfAbsent(key, value) != null) {
                throw new IllegalArgumentException("value for key [" + key + "] already present");
            }
        }

        private ThreadContextStruct putHeaders(Map<String, String> headers) {
            if (headers.isEmpty()) {
                return this;
            } else {
                final Map<String, String> newHeaders = new HashMap<>(this.requestHeaders);
                for (Map.Entry<String, String> entry : headers.entrySet()) {
                    putSingleHeader(entry.getKey(), entry.getValue(), newHeaders);
                }
                return new ThreadContextStruct(newHeaders, responseHeaders, transientHeaders, isSystemContext);
            }
        }

        private ThreadContextStruct putResponseHeaders(Map<String, Set<String>> headers) {
            assert headers != null;
            if (headers.isEmpty()) {
                return this;
            }
            final Map<String, Set<String>> newResponseHeaders = new HashMap<>(this.responseHeaders);
            for (Map.Entry<String, Set<String>> entry : headers.entrySet()) {
                newResponseHeaders.merge(entry.getKey(), entry.getValue(), (existing, added) -> {
                    final Set<String> updated = new LinkedHashSet<>(added);
                    updated.addAll(existing);
                    return Collections.unmodifiableSet(updated);
                });
            }
            return new ThreadContextStruct(requestHeaders, newResponseHeaders, transientHeaders, isSystemContext);
        }

        private void logWarningHeaderThresholdExceeded(long threshold, Setting<?> thresholdSetting) {
            // If available, log some selected headers to help identifying the source of the request.
            // Note: Only Task.HEADERS_TO_COPY are guaranteed to be preserved at this point.
            Map<String, String> selectedHeaders = new HashMap<>(requestHeaders);
            selectedHeaders.keySet().retainAll(List.of(Task.X_OPAQUE_ID_HTTP_HEADER, Task.X_ELASTIC_PRODUCT_ORIGIN_HTTP_HEADER));

            boolean sizeExceeded = HttpTransportSettings.SETTING_HTTP_MAX_WARNING_HEADER_SIZE.equals(thresholdSetting);

            StringBuilder message = new StringBuilder().append("Dropping a warning header");
            if (selectedHeaders.isEmpty() == false) {
                message.append(" for request [").append(selectedHeaders).append("]");
            }
            message.append(", as their total").append(sizeExceeded ? " size" : " count");
            message.append(" reached the maximum allowed of [").append(threshold).append("]").append(sizeExceeded ? " bytes" : "");
            message.append(" set in [").append(thresholdSetting.getKey()).append("]!");

            if (selectedHeaders.containsKey(Task.X_OPAQUE_ID_HTTP_HEADER) == false) {
                message.append(" Add X-Opaque-Id headers to identify the source of this warning");
                message.append(", see ").append(ReferenceDocs.X_OPAQUE_ID).append(" for more information.");
            }

            logger.warn(message);
        }

        private ThreadContextStruct putResponse(
            final String key,
            final String value,
            final Function<String, String> uniqueValue,
            final int maxWarningHeaderCount,
            final long maxWarningHeaderSize
        ) {
            assert value != null;
            long newWarningHeaderSize = warningHeadersSize;
            // check if we can add another warning header - if max size within limits
            if (key.equals("Warning") && (maxWarningHeaderSize != -1)) { // if size is NOT unbounded, check its limits
                if (warningHeadersSize > maxWarningHeaderSize) { // if max size has already been reached before
                    logWarningHeaderThresholdExceeded(maxWarningHeaderSize, HttpTransportSettings.SETTING_HTTP_MAX_WARNING_HEADER_SIZE);
                    return this;
                }
                newWarningHeaderSize += "Warning".getBytes(StandardCharsets.UTF_8).length + value.getBytes(StandardCharsets.UTF_8).length;
                if (newWarningHeaderSize > maxWarningHeaderSize) {
                    logWarningHeaderThresholdExceeded(maxWarningHeaderSize, HttpTransportSettings.SETTING_HTTP_MAX_WARNING_HEADER_SIZE);
                    return new ThreadContextStruct(
                        requestHeaders,
                        responseHeaders,
                        transientHeaders,
                        isSystemContext,
                        newWarningHeaderSize
                    );
                }
            }

            final Map<String, Set<String>> newResponseHeaders;
            final Set<String> existingValues = responseHeaders.get(key);
            if (existingValues != null && existingValues.contains(uniqueValue.apply(value))) {
                return this;
            }
            newResponseHeaders = new HashMap<>(responseHeaders);
            if (existingValues != null) {
                // preserve insertion order
                final Set<String> newValues = new LinkedHashSet<>(existingValues);
                newValues.add(value);
                newResponseHeaders.put(key, Collections.unmodifiableSet(newValues));
            } else {
                newResponseHeaders.put(key, Collections.singleton(value));
            }

            // check if we can add another warning header - if max count within limits
            if ((key.equals("Warning")) && (maxWarningHeaderCount != -1)) { // if count is NOT unbounded, check its limits
                final int warningHeaderCount = newResponseHeaders.containsKey("Warning") ? newResponseHeaders.get("Warning").size() : 0;
                if (warningHeaderCount > maxWarningHeaderCount) {
                    logWarningHeaderThresholdExceeded(maxWarningHeaderCount, HttpTransportSettings.SETTING_HTTP_MAX_WARNING_HEADER_COUNT);
                    return this;
                }
            }
            return new ThreadContextStruct(requestHeaders, newResponseHeaders, transientHeaders, isSystemContext, newWarningHeaderSize);
        }

        private boolean hasApmTraceContext() {
            return transientHeaders.containsKey(Task.APM_TRACE_CONTEXT);
        }

        private boolean hasParentApmTraceContext() {
            return transientHeaders.containsKey(Task.PARENT_APM_TRACE_CONTEXT);
        }

        /**
         * The task work on this thread belongs to. Between {@link ThreadContext#newTraceContext()} and the registration of a child
         * task (or if no child task is registered), that is still the parent task.
         */
        @Nullable
        private TaskContext effectiveTask() {
            final Object task = transientHeaders.get(Task.TASK_CONTEXT);
            return (TaskContext) (task != null ? task : transientHeaders.get(Task.PARENT_TASK_CONTEXT));
        }

        /**
         * Like the trace context, the current task becomes the parent of a task registered in the new context.
         */
        private ThreadContextStruct withTaskAsParent() {
            final Object task = transientHeaders.get(Task.TASK_CONTEXT);
            if (task == null) {
                return this;
            }
            final Map<String, Object> newTransientHeaders = new HashMap<>(transientHeaders);
            newTransientHeaders.remove(Task.TASK_CONTEXT);
            newTransientHeaders.put(Task.PARENT_TASK_CONTEXT, task);
            return new ThreadContextStruct(requestHeaders, responseHeaders, newTransientHeaders, isSystemContext, warningHeadersSize);
        }

        private ThreadContextStruct putTransient(String key, Object value) {
            assert key != Task.TRACE_START_TIME || (hasApmTraceContext() || hasParentApmTraceContext()) == false
                : "trace.starttime cannot be set after a trace context is present";

            Map<String, Object> newTransient = new HashMap<>(this.transientHeaders);
            putSingleHeader(key, value, newTransient);
            return new ThreadContextStruct(requestHeaders, responseHeaders, newTransient, isSystemContext);
        }

        private ThreadContextStruct copyHeaders(Iterable<Map.Entry<String, String>> headers) {
            Map<String, String> newHeaders = new HashMap<>();
            for (Map.Entry<String, String> header : headers) {
                newHeaders.put(header.getKey(), header.getValue());
            }
            return putHeaders(newHeaders);
        }

        private void writeTo(StreamOutput out, Map<String, String> defaultHeaders) throws IOException {
            final Map<String, String> requestHeaders;
            if (defaultHeaders.isEmpty()) {
                requestHeaders = this.requestHeaders;
            } else {
                requestHeaders = new HashMap<>(defaultHeaders);
                requestHeaders.putAll(this.requestHeaders);
            }

            out.writeMap(requestHeaders, StreamOutput::writeString);
            out.writeMap(responseHeaders, StreamOutput::writeStringCollection);
        }
    }

    /**
     * Wraps a Runnable to preserve the thread context.
     */
    private class ContextPreservingRunnable implements WrappedRunnable {
        private final Runnable in;
        private final ThreadContext.StoredContext ctx;

        private ContextPreservingRunnable(Runnable in) {
            this.ctx = newStoredContext();
            this.in = in;
        }

        @Override
        public void run() {
            try (var ignore = restoreExistingContext(ctx)) {
                in.run();
            }
        }

        @Override
        public String toString() {
            return in.toString();
        }

        @Override
        public Runnable unwrap() {
            return in;
        }
    }

    /**
     * Wraps an AbstractRunnable to preserve the thread context, optionally creating a new trace context before
     * executing.
     */
    private class ContextPreservingAbstractRunnable extends AbstractRunnable implements WrappedRunnable {
        private final AbstractRunnable in;
        private final ThreadContext.StoredContext creatorsContext;
        private final boolean useNewTraceContext;

        private ThreadContext.StoredContext threadsOriginalContext = null;

        private ContextPreservingAbstractRunnable(AbstractRunnable in, boolean useNewTraceContext) {
            creatorsContext = newStoredContext();
            this.in = in;
            this.useNewTraceContext = useNewTraceContext;
        }

        @Override
        public boolean isForceExecution() {
            return in.isForceExecution();
        }

        @Override
        public void onAfter() {
            try {
                in.onAfter();
            } finally {
                if (threadsOriginalContext != null) {
                    threadsOriginalContext.restore();
                }
            }
        }

        @Override
        public void onFailure(Exception e) {
            in.onFailure(e);
        }

        @Override
        public void onRejection(Exception e) {
            in.onRejection(e);
        }

        @Override
        protected void doRun() throws Exception {
            threadsOriginalContext = stashContext();
            creatorsContext.restore();
            if (useNewTraceContext) {
                // Discard the return value - we'll restore threadsOriginalContext in `onAfter()`.
                // noinspection resource
                newTraceContext();
            }
            in.doRun();
        }

        @Override
        public String toString() {
            return in.toString();
        }

        @Override
        public AbstractRunnable unwrap() {
            return in;
        }
    }

}
