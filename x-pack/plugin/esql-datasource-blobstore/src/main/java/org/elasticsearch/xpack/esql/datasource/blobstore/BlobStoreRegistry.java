/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.blobstore;

import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.metadata.RepositoryMetadata;
import org.elasticsearch.common.blobstore.BlobStore;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.core.IOUtils;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.repositories.RepositoriesService;
import org.elasticsearch.repositories.Repository;
import org.elasticsearch.repositories.blobstore.BlobStoreRepository;
import org.elasticsearch.threadpool.ThreadPool;

import java.io.Closeable;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;

/**
 * Node-wide cache of open blob stores, keyed by the synthetic repository's name (which encodes its settings).
 *
 * <p>Stores are opened once and closed only when the node closes the plugin. Closing an S3 blob store clears every
 * cached S3 client of its project, including the clients registered snapshot repositories use, so a store must not
 * follow the five-minute idle lifetime of an ES|QL storage provider. Providers borrow stores from here and never close
 * them. Unbounded for the proof of concept.
 */
final class BlobStoreRegistry implements Closeable {

    private static final Logger logger = LogManager.getLogger(BlobStoreRegistry.class);

    private final RepositoriesService repositoriesService;
    private final ThreadPool threadPool;
    private final Map<String, CompletableFuture<Opened>> opened = new HashMap<>();
    private boolean closed;

    private record Opened(Repository repository, BlobStore store) {}

    BlobStoreRegistry(RepositoriesService repositoriesService, ThreadPool threadPool) {
        this.repositoriesService = repositoriesService;
        this.threadPool = threadPool;
    }

    /**
     * Returns the store for {@code metadata}, opening it on first use. The first caller for a name opens it outside the
     * monitor; concurrent callers for the same name wait for that open rather than holding the monitor across the hop to
     * the generic pool. A failed open is forgotten so a later call tries again.
     */
    BlobStore store(RepositoryMetadata metadata) {
        final CompletableFuture<Opened> future;
        final boolean opener;
        synchronized (this) {
            if (closed) {
                throw new IllegalStateException("blob store registry is closed");
            }
            CompletableFuture<Opened> existing = opened.get(metadata.name());
            opener = existing == null;
            future = opener ? new CompletableFuture<>() : existing;
            if (opener) {
                opened.put(metadata.name(), future);
            }
        }
        if (opener) {
            try {
                Opened result = open(metadata);
                boolean kept;
                synchronized (this) {
                    // Completing under the monitor means close() either sees this store done and closes it, or ran
                    // first and this caller closes it; never neither.
                    kept = closed == false && future.complete(result);
                }
                if (kept == false) {
                    IOUtils.closeWhileHandlingException(result.repository());
                    throw new IllegalStateException("blob store registry is closed");
                }
            } catch (Throwable t) {
                // Throwable, not RuntimeException: an Error left uncompleted would hang every later caller for this name.
                synchronized (this) {
                    opened.remove(metadata.name(), future);
                }
                future.completeExceptionally(t);
                throw t;
            }
        }
        try {
            return future.get().store();
        } catch (ExecutionException e) {
            throw e.getCause() instanceof Exception cause
                ? ExceptionsHelper.convertToRuntime(cause)
                : new IllegalStateException("failed to open a blob store", e.getCause());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted while opening a blob store", e);
        }
    }

    private Opened open(RepositoryMetadata metadata) {
        // BlobStoreRepository#blobStore asserts it runs on a snapshot, generic or stateless pool, and creating the
        // repository is cheap but not free, so both happen once per store, on the generic pool.
        Repository repository = onGeneric(() -> repositoriesService.createRepository(ProjectId.DEFAULT, metadata));
        try {
            if (repository instanceof BlobStoreRepository blobStoreRepository) {
                BlobStore store = onGeneric(blobStoreRepository::blobStore);
                logger.debug("opened blob store [{}] of type [{}] for ES|QL", metadata.name(), metadata.type());
                return new Opened(repository, store);
            }
            throw new IllegalArgumentException(
                "repository type [" + metadata.type() + "] is not backed by a blob store and cannot serve ES|QL reads"
            );
        } catch (RuntimeException e) {
            IOUtils.closeWhileHandlingException(repository);
            throw e;
        }
    }

    private <T> T onGeneric(Callable<T> task) {
        try {
            if (ThreadPool.Names.GENERIC.equals(EsExecutors.executorName(Thread.currentThread()))) {
                return task.call();
            }
            Future<T> future = threadPool.generic().submit(task);
            return future.get();
        } catch (ExecutionException e) {
            if (e.getCause() instanceof Exception cause) {
                throw ExceptionsHelper.convertToRuntime(cause);
            }
            throw new IllegalStateException("failed to open a blob store", e.getCause());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted while opening a blob store", e);
        } catch (Exception e) {
            throw ExceptionsHelper.convertToRuntime(e);
        }
    }

    @Override
    public void close() {
        List<Repository> toClose = new ArrayList<>();
        synchronized (this) {
            closed = true;
            for (CompletableFuture<Opened> future : opened.values()) {
                // An open still in flight sees closed and closes its own repository; its waiters see it fail.
                if (future.isDone() && future.isCompletedExceptionally() == false) {
                    toClose.add(future.join().repository());
                }
            }
            opened.clear();
        }
        IOUtils.closeWhileHandlingException(toClose);
    }
}
