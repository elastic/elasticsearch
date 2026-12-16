/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.fetch;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.search.SearchTransportService;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.node.DiscoveryNodes;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.compute.data.DocBlock;
import org.elasticsearch.compute.data.DocOrigin;
import org.elasticsearch.compute.data.DocOrigins;
import org.elasticsearch.compute.data.DocVector;
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.IsBlockedResult;
import org.elasticsearch.compute.operator.exchange.ExchangeSink;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.search.internal.ShardSearchContextId;
import org.elasticsearch.transport.RemoteClusterAware;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Set;
import java.util.function.Consumer;
import java.util.function.Supplier;

/**
 * The fetch contexts that the data nodes keep for one execution of a query. A data node keeps the contexts that the
 * origins of a page that left it name, and the coordinator records them from the pages that reach it ({@link #track}). The
 * tracker frees them the way {@code _search} frees the contexts of its query phase:
 * <ol>
 *     <li>once the cut ended, the contexts that no row of the cut reads ({@link #cutEnded}),</li>
 *     <li>a node frees a context itself with the last fetch request that reads it, and the tracker forgets it then
 *     ({@link #freedByTheirNode}),</li>
 *     <li>once the fetch ended, or the execution failed or was cancelled, every context left ({@link #close}).</li>
 * </ol>
 * A context that arrives after the tracker stopped holding it is freed at once.
 * <p>
 * The fetch after the merge of a {@code FORK} reads the documents of every branch, and only the cut after the merge ends
 * ({@link #cutEnded}). So the {@code FORK} has one tracker, and each branch has one of its own ({@link #newBranch}). The
 * tracker of a branch records the contexts that the rows leaving the branch read ({@link #leavingThrough}). Once the branch
 * ended, it frees the others and hands these to the tracker of the {@code FORK} ({@link #branchEnded}). So the contexts
 * that only the losers of a branch read go once the branch ended, not once the fetch ended.
 * <p>
 * It frees each context with the free action of {@code _search}, one request per context, as the user who ran the query,
 * also when an administrator cancels it. It doesn't wait for the requests. A request that fails, or a node that left,
 * leaves the context to the reaper of its node, which frees it once its keep-alive passed. So does a page that left its
 * node but never reaches the coordinator. A data node frees the contexts of the pages its sink discards itself.
 * <p>
 * The fetch phase reads the local cluster only, so the tracker frees the contexts of local nodes only. It is thread-safe:
 * the exchange and the fetch operator call it from their own threads.
 */
public final class FetchContextTracker implements Releasable {
    private static final Logger logger = LogManager.getLogger(FetchContextTracker.class);

    private final SearchTransportService searchTransportService;
    private final ClusterService clusterService;
    private final Supplier<ThreadContext.StoredContext> ownerContext;
    /**
     * The tracker of the {@code FORK} that this tracker is a branch of. It takes the contexts of the rows that left the
     * branch once the branch ended. {@code null} for the tracker of an execution or of a {@code FORK}.
     */
    @Nullable
    private final FetchContextTracker fork;
    private final Set<DocOrigin> held = new HashSet<>();
    /**
     * The contexts that the tracker let go: it or their node freed them, or the branch handed them to its {@code FORK}.
     * Pages of the same context can keep arriving, and one free is enough.
     */
    private final Set<DocOrigin> letGo = new HashSet<>();
    /**
     * The contexts that the rows that left the branch read. Only the tracker of a branch records them.
     */
    private final Set<ShardSearchContextId> readByLeavingRows = new HashSet<>();
    /**
     * The contexts the rows of the cut read, once the cut ended.
     */
    @Nullable
    private Set<ShardSearchContextId> read;
    private boolean closed;

    /**
     * Captures the thread context of the caller, the user who runs the query, to free the contexts as that user.
     */
    public FetchContextTracker(SearchTransportService searchTransportService, ClusterService clusterService) {
        this(
            searchTransportService,
            clusterService,
            searchTransportService.transportService().getThreadPool().getThreadContext().newRestorableContext(false),
            null
        );
    }

    private FetchContextTracker(
        SearchTransportService searchTransportService,
        ClusterService clusterService,
        Supplier<ThreadContext.StoredContext> ownerContext,
        @Nullable FetchContextTracker fork
    ) {
        this.searchTransportService = searchTransportService;
        this.clusterService = clusterService;
        this.ownerContext = ownerContext;
        this.fork = fork;
    }

    /**
     * A tracker for one branch of the {@code FORK} of this tracker. It frees as the user of the query too, whatever thread
     * starts the branch. The caller ends it with {@link #branchEnded} once the branch succeeded, and closes it otherwise.
     */
    public FetchContextTracker newBranch() {
        assert fork == null : "a branch has no branches";
        return new FetchContextTracker(searchTransportService, clusterService, ownerContext, this);
    }

    /**
     * Records the contexts that the origins of the documents of {@code page} name, whether or not a row of the page reads
     * them. Called for every page that reaches the coordinator, before the exchange buffers it, so it never throws.
     */
    public void track(Page page) {
        List<DocOrigin> origins = new ArrayList<>();
        for (int b = 0; b < page.getBlockCount(); b++) {
            if (page.getBlock(b) instanceof DocBlock doc && doc.asVector().origins() != null) {
                DocOrigins docOrigins = doc.asVector().origins();
                for (int o = 0; o < docOrigins.size(); o++) {
                    origins.add(docOrigins.get(o));
                }
            }
        }
        hold(origins);
    }

    /**
     * Holds {@code origins} until the tracker frees them, or frees them at once when it no longer reads them.
     */
    private void hold(List<DocOrigin> origins) {
        List<DocOrigin> toFree = new ArrayList<>();
        synchronized (this) {
            for (DocOrigin origin : origins) {
                if (letGo.contains(origin)) {
                    continue;
                }
                if (closed == false && reads(origin.contextId())) {
                    held.add(origin);
                } else {
                    letGo.add(origin);
                    // the execution ended, or stopped reading the context, before its page arrived or its branch ended
                    toFree.add(origin);
                }
            }
        }
        free(toFree);
    }

    /**
     * The cut ended, and its rows read only the contexts in {@code read}. Frees the others, before the fetch loads the
     * documents of the rows.
     */
    public void cutEnded(Set<ShardSearchContextId> read) {
        assert fork == null : "a branch of a FORK hands its contexts over, the cut after the merge ends";
        List<DocOrigin> unread = new ArrayList<>();
        synchronized (this) {
            // a second cut would free the contexts that the rows of the first one read
            assert this.read == null : "an execution has one cut";
            this.read = Set.copyOf(read);
            Iterator<DocOrigin> origins = held.iterator();
            while (origins.hasNext()) {
                DocOrigin origin = origins.next();
                if (reads(origin.contextId()) == false) {
                    unread.add(origin);
                    origins.remove();
                }
            }
            letGo.addAll(unread);
        }
        free(unread);
    }

    /**
     * The sink of the rows that leave this branch for the merge of its {@code FORK}. It records the contexts that the rows
     * read, for {@link #branchEnded}.
     */
    public ExchangeSink leavingThrough(ExchangeSink sink) {
        assert fork != null : "only the rows of a branch leave for a merge";
        return new LeavingRowsSink(sink);
    }

    /**
     * Records the contexts that the rows of {@code page} read. The origins of a page can name contexts that none of its rows
     * read, so the rows decide.
     */
    private void leaving(Page page) {
        List<ShardSearchContextId> readByPage = new ArrayList<>();
        for (int b = 0; b < page.getBlockCount(); b++) {
            if (page.getBlock(b) instanceof DocBlock doc && doc.asVector().origins() != null) {
                DocVector documents = doc.asVector();
                DocOrigins origins = documents.origins();
                IntVector ordinals = documents.shards();
                boolean[] recorded = new boolean[origins.size()];
                for (int p = 0; p < page.getPositionCount(); p++) {
                    int ordinal = ordinals.getInt(p);
                    if (recorded[ordinal] == false) {
                        recorded[ordinal] = true;
                        readByPage.add(origins.get(ordinal).contextId());
                    }
                }
            }
        }
        synchronized (this) {
            readByLeavingRows.addAll(readByPage);
        }
    }

    /**
     * The branch succeeded, and every row it sent to the merge left through {@link #leavingThrough}. Frees the contexts that
     * none of these rows read, and hands the others to the tracker of the {@code FORK}. That one frees them once its cut and
     * its fetch no longer read them. A page that arrives later is freed at once, since none of its rows left.
     */
    public void branchEnded() {
        assert fork != null : "only a branch of a FORK ends";
        List<DocOrigin> unread = new ArrayList<>();
        List<DocOrigin> readByTheFork = new ArrayList<>();
        synchronized (this) {
            if (closed) {
                return;
            }
            closed = true;
            for (DocOrigin origin : held) {
                if (readByLeavingRows.contains(origin.contextId())) {
                    readByTheFork.add(origin);
                } else {
                    unread.add(origin);
                }
            }
            letGo.addAll(held);
            held.clear();
        }
        free(unread);
        fork.hold(readByTheFork);
    }

    /**
     * Their nodes freed the contexts {@code ids} themselves, once they answered the fetch request that read them for the last
     * time. The tracker forgets them, so it doesn't free them again.
     */
    public void freedByTheirNode(Collection<ShardSearchContextId> ids) {
        if (ids.isEmpty()) {
            return;
        }
        synchronized (this) {
            Iterator<DocOrigin> origins = held.iterator();
            while (origins.hasNext()) {
                DocOrigin origin = origins.next();
                if (ids.contains(origin.contextId())) {
                    letGo.add(origin);
                    origins.remove();
                }
            }
        }
    }

    /**
     * Frees every context left, once the fetch ended, or the execution failed or was cancelled. Closing twice does nothing.
     */
    @Override
    public void close() {
        List<DocOrigin> left;
        synchronized (this) {
            if (closed) {
                return;
            }
            closed = true;
            left = new ArrayList<>(held);
            letGo.addAll(held);
            held.clear();
        }
        free(left);
    }

    private boolean reads(ShardSearchContextId id) {
        return read == null || read.contains(id);
    }

    /**
     * Frees {@code origins} as the user who ran the query. Called without the lock. Never throws.
     */
    private void free(List<DocOrigin> origins) {
        if (origins.isEmpty()) {
            return;
        }
        try (ThreadContext.StoredContext ignored = ownerContext.get()) {
            DiscoveryNodes nodes = clusterService.state().nodes();
            for (DocOrigin origin : origins) {
                free(nodes, origin);
            }
        }
    }

    private void free(DiscoveryNodes nodes, DocOrigin origin) {
        if (RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY.equals(origin.clusterAlias()) == false) {
            logger.debug("can't free fetch context [{}] of the remote cluster [{}]", origin.contextId(), origin.clusterAlias());
            return;
        }
        DiscoveryNode node = nodes.get(origin.nodeId());
        if (node == null) {
            // the node left the cluster, and took its contexts with it
            logger.debug("can't free fetch context [{}], node [{}] left the cluster", origin.contextId(), origin.nodeId());
            return;
        }
        try {
            searchTransportService.sendFreeContext(
                searchTransportService.transportService().getConnection(node),
                origin.contextId(),
                ActionListener.wrap(
                    ignored -> {},
                    e -> logger.debug(() -> Strings.format("failed to free fetch context [%s] on [%s]", origin.contextId(), node), e)
                )
            );
        } catch (Exception e) {
            logger.debug(() -> Strings.format("failed to free fetch context [%s] on [%s]", origin.contextId(), node), e);
        }
    }

    /**
     * Records the contexts that the rows of each page read, then passes the page on. The merge owns a page once it took
     * it, so the sink reads the rows before.
     */
    private final class LeavingRowsSink implements ExchangeSink {
        private final ExchangeSink sink;

        LeavingRowsSink(ExchangeSink sink) {
            this.sink = sink;
        }

        @Override
        public void addPage(Page page) {
            leaving(page);
            sink.addPage(page);
        }

        @Override
        public void finish() {
            sink.finish();
        }

        @Override
        public boolean isFinished() {
            return sink.isFinished();
        }

        @Override
        public void addCompletionListener(ActionListener<Void> listener) {
            sink.addCompletionListener(listener);
        }

        @Override
        public IsBlockedResult waitForWriting() {
            return sink.waitForWriting();
        }

        @Override
        public void setOnPageDiscarded(Consumer<Page> onPageDiscarded) {
            sink.setOnPageDiscarded(onPageDiscarded);
        }
    }
}
