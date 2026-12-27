/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.gpu.codec;

import com.nvidia.cuvs.CagraIndexParams;
import com.nvidia.cuvs.CuVSMatrix;
import com.nvidia.cuvs.CuVSResources;
import com.nvidia.cuvs.spi.CuVSProvider;

import org.elasticsearch.core.Strings;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;

import java.io.IOException;
import java.nio.file.Path;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/**
 * A manager of {@link com.nvidia.cuvs.CuVSResources}. There is one manager per GPU.
 *
 * <p>All access to GPU resources is mediated through a manager. A manager helps coordinate usage threads to:
 * <ul>
 *     <li>ensure single-threaded access to any particular resource at a time</li>
 *     <li>Control the total number of concurrent operations that may be performed on a GPU</li>
 *     <li>Pool resources, to avoid frequent creation and destruction, which are expensive operations. </li>
 * </ul>
 *
 * <p> Fundamentally, a resource is used in compute and memory bound operations. The former occurs prior to the latter, e.g.
 * index build (compute), followed by a copy/process of the newly built index (memory). The manager allows the resource
 * user to indicate that compute is complete before releasing the resources. This can help improve parallelism of compute
 * on the GPU - allowing the next compute operation to proceed before releasing the resources.
 *
 */
public interface CuVSResourceManager {
    /** A multiplier on input data to account for intermediate and output data size required while processing it */
    double GPU_COMPUTATION_MEMORY_FACTOR = 2.0;

    /**
     * Acquires a resource from the manager.
     *
     * <p>A manager can use the given parameters, numVectors and dims, to estimate the potential
     * effect on GPU memory and compute usage to determine whether to give out
     * another resource or wait for a resources to be returned before giving out another.
     *
     * @throws GPUGraphBuildException if the estimated memory exceeds the GPU total memory, so waiting can't help
     */
    ManagedCuVSResources acquire(int numVectors, int dims, CuVSMatrix.DataType dataType, CagraIndexParams cagraIndexParams, String reason)
        throws InterruptedException, IOException;

    /**
     * Tries to acquire a resource from the manager.
     *
     * <p> Non-blocking variant of {@link #acquire}. Returns a locked resource immediately if
     * one is available and there is sufficient GPU memory, or {@code null} if the GPU is busy.
     *
     * @throws GPUGraphBuildException if the estimated memory exceeds the GPU total memory
     */
    ManagedCuVSResources tryAcquire(
        int numVectors,
        int dims,
        CuVSMatrix.DataType dataType,
        CagraIndexParams cagraIndexParams,
        String reason
    ) throws IOException;

    /** Marks the resources as finished with regard to compute. */
    void finishedComputation(ManagedCuVSResources resources);

    /** Returns the given resource to the manager. */
    void release(ManagedCuVSResources resources);

    /** Shuts down the manager, releasing all open resources. */
    void shutdown();

    /**
     * Estimates the required GPU memory for building an index using the NN_DESCENT algorithm.
     *
     * @param numVectors the number of vectors
     * @param dims the dimensionality of vectors
     * @param dataType the data type of the vectors
     * @return the estimated memory in bytes needed for NN_DESCENT
     */
    static long estimateNNDescentMemory(int numVectors, int dims, CuVSMatrix.DataType dataType) {
        int elementTypeBytes = switch (dataType) {
            case FLOAT -> Float.BYTES;
            case HALF -> Short.BYTES; // fp16
            case INT, UINT -> Integer.BYTES;
            case BYTE -> Byte.BYTES;
        };
        return (long) (GPU_COMPUTATION_MEMORY_FACTOR * (long) numVectors * dims * elementTypeBytes);
    }

    /** Returns the system-wide pooling manager. */
    static CuVSResourceManager pooling() {
        return PoolingCuVSResourceManager.Holder.INSTANCE;
    }

    /**
     * A manager that maintains a pool of resources.
     */
    class PoolingCuVSResourceManager implements CuVSResourceManager {

        static final Logger logger = LogManager.getLogger(CuVSResourceManager.class);
        static final int MAX_RESOURCES = 4;

        static class Holder {
            static final PoolingCuVSResourceManager INSTANCE = new PoolingCuVSResourceManager(
                MAX_RESOURCES,
                new RealGPUMemoryService(CuVSProvider.provider().gpuInfoProvider())
            );
        }

        private final ManagedCuVSResources[] pool;
        private final int capacity;
        private final GPUMemoryService gpuMemoryService;
        private int createdCount;

        ReentrantLock lock = new ReentrantLock();
        Condition enoughResourcesCondition = lock.newCondition();

        PoolingCuVSResourceManager(int capacity, GPUMemoryService gpuMemoryService) {
            if (capacity < 1 || capacity > MAX_RESOURCES) {
                throw new IllegalArgumentException("Resource count must be between 1 and " + MAX_RESOURCES);
            }
            this.capacity = capacity;
            this.gpuMemoryService = gpuMemoryService;
            this.pool = new ManagedCuVSResources[MAX_RESOURCES];
        }

        private ManagedCuVSResources getResourceFromPool() {
            for (int i = 0; i < createdCount; ++i) {
                var res = pool[i];
                if (res.isLocked() == false) {
                    return res;
                }
            }
            if (createdCount < capacity) {
                var delegate = createNew();
                if (delegate == null) {
                    logger.warn("Failed to create new GPU resource, will wait for an existing one");
                    return null;
                }
                var res = new ManagedCuVSResources(delegate);
                pool[createdCount++] = res;
                return res;
            }
            return null;
        }

        private int numLockedResources() {
            int lockedResources = 0;
            for (int i = 0; i < createdCount; ++i) {
                var res = pool[i];
                if (res.isLocked()) {
                    lockedResources++;
                }
            }
            return lockedResources;
        }

        @Override
        public ManagedCuVSResources acquire(
            int numVectors,
            int dims,
            CuVSMatrix.DataType dataType,
            CagraIndexParams cagraIndexParams,
            String reason
        ) throws InterruptedException, IOException {
            return doAcquire(numVectors, dims, dataType, cagraIndexParams, false, reason);
        }

        @Override
        public ManagedCuVSResources tryAcquire(
            int numVectors,
            int dims,
            CuVSMatrix.DataType dataType,
            CagraIndexParams cagraIndexParams,
            String reason
        ) throws IOException {
            try {
                return doAcquire(numVectors, dims, dataType, cagraIndexParams, true, reason);
            } catch (InterruptedException e) {
                throw new AssertionError("non-blocking acquire should never block", e);
            }
        }

        /**
         * Shared implementation for {@link #acquire} and {@link #tryAcquire}.
         *
         * @param nonBlocking if {@code true}, returns {@code null} instead of waiting when no
         *                    resource or memory is available (tryAcquire semantics); if {@code false},
         *                    blocks until a resource becomes available (acquire semantics).
         */
        private ManagedCuVSResources doAcquire(
            int numVectors,
            int dims,
            CuVSMatrix.DataType dataType,
            CagraIndexParams cagraIndexParams,
            boolean nonBlocking,
            String reason
        ) throws InterruptedException, IOException {
            var started = System.nanoTime();
            lock.lock();
            try {
                long requiredMemoryInBytes = estimateRequiredMemory(numVectors, dims, dataType, cagraIndexParams);
                logAcquireAttempt(reason, nonBlocking, numVectors, dims, dataType, requiredMemoryInBytes);

                boolean allConditionsMet = false;
                ManagedCuVSResources res = null;

                while (allConditionsMet == false) {
                    res = getResourceFromPool();

                    final boolean enoughMemory;
                    if (res != null) {
                        // Check immutable constraints
                        long totalMemoryInBytes = gpuMemoryService.totalMemoryInBytes(res);
                        long availableMemoryInBytes = gpuMemoryService.availableMemoryInBytes(res);
                        enoughMemory = requiredMemoryInBytes <= availableMemoryInBytes;
                        logMemoryCheck(availableMemoryInBytes, totalMemoryInBytes, requiredMemoryInBytes, enoughMemory);

                        if (requiredMemoryInBytes > totalMemoryInBytes) {
                            throw memoryExceededError(numVectors, dims, requiredMemoryInBytes, totalMemoryInBytes);
                        }

                        // If no resource in the pool is locked, we must proceed to avoid livelock
                        if (enoughMemory == false && numLockedResources() == 0) {
                            logLivelockBypass(availableMemoryInBytes, requiredMemoryInBytes);
                            break;
                        }
                    } else {
                        if (nonBlocking == false && createdCount == 0) {
                            throw new IOException("No GPU resources available and unable to create new ones");
                        }
                        logger.debug("No resources available in pool");
                        enoughMemory = false;
                    }

                    allConditionsMet = enoughMemory;
                    if (allConditionsMet == false) {
                        if (nonBlocking) {
                            return null;
                        }
                        logger.debug("Waiting for GPU resources for [{}]", reason);
                        enoughResourcesCondition.await();
                    }
                }
                logAcquired(reason, started, requiredMemoryInBytes);
                gpuMemoryService.reserveMemory(requiredMemoryInBytes);
                res.lock(() -> gpuMemoryService.releaseMemory(requiredMemoryInBytes));
                return res;
            } finally {
                lock.unlock();
            }
        }

        private long estimateRequiredMemory(int numVectors, int dims, CuVSMatrix.DataType dataType, CagraIndexParams cagraIndexParams) {
            if (cagraIndexParams.getCagraGraphBuildAlgo() == CagraIndexParams.CagraGraphBuildAlgo.IVF_PQ
                && cagraIndexParams.getCuVSIvfPqParams() != null
                && cagraIndexParams.getCuVSIvfPqParams().getIndexParams() != null
                && cagraIndexParams.getCuVSIvfPqParams().getIndexParams().getPqDim() != 0) {
                // See https://docs.rapids.ai/api/cuvs/nightly/neighbors/ivfpq/#index-device-memory
                int elementTypeBytes = switch (dataType) {
                    case FLOAT -> Float.BYTES;
                    case HALF -> Short.BYTES; // fp16
                    case INT, UINT -> Integer.BYTES;
                    case BYTE -> Byte.BYTES;
                };
                var pqDim = cagraIndexParams.getCuVSIvfPqParams().getIndexParams().getPqDim();
                var pqBits = cagraIndexParams.getCuVSIvfPqParams().getIndexParams().getPqBits();
                var numClusters = cagraIndexParams.getCuVSIvfPqParams().getIndexParams().getnLists();
                var approximatedIvfBytes = numVectors * (pqDim * (pqBits / 8.0) + elementTypeBytes) + (long) numClusters * Integer.BYTES;
                return (long) (GPU_COMPUTATION_MEMORY_FACTOR * approximatedIvfBytes);
            }

            return CuVSResourceManager.estimateNNDescentMemory(numVectors, dims, dataType);
        }

        // visible for testing
        /** Returns a resources if supported, otherwise null. */
        protected CuVSResources createNew() {
            try {
                return CuVSResources.create();
            } catch (UnsupportedOperationException uoe) {
                String msg = "";
                if (uoe.getMessage() == null) {
                    msg = "Runtime Java version: " + Runtime.version().feature();
                } else {
                    msg = ": " + uoe.getMessage();
                }
                logger.warn("GPU based vector indexing is not supported on this platform or java version; " + msg);
            } catch (Throwable t) {
                if (t instanceof ExceptionInInitializerError ex) {
                    t = ex.getCause();
                }
                logger.warn("Exception occurred during creation of cuvs resources", t);
            }
            return null;
        }

        @Override
        public void finishedComputation(ManagedCuVSResources resources) {
            logger.debug("Computation finished");
            // currently does nothing, but could allow acquire to return possibly blocked resources
            // enoughResourcesCondition.signalAll()
        }

        @Override
        public void release(ManagedCuVSResources resources) {
            logger.debug("Releasing resources to pool");
            try {
                lock.lock();
                assert resources.isLocked();
                resources.unlock();
                enoughResourcesCondition.signalAll();
            } finally {
                lock.unlock();
            }
        }

        @Override
        public void shutdown() {
            for (int i = 0; i < createdCount; ++i) {
                var res = pool[i];
                assert res != null;
                res.delegate.close();
            }
        }

        private GPUGraphBuildException memoryExceededError(int numVectors, int dims, long requiredMemoryInBytes, long totalMemoryInBytes) {
            String message = Strings.format(
                "Estimated GPU memory [%d B] for [%d] vectors, [%d] dims is greater than the GPU total memory [%d B]",
                requiredMemoryInBytes,
                numVectors,
                dims,
                totalMemoryInBytes
            );
            logger.debug(message);
            return new GPUGraphBuildException(message);
        }

        private void logAcquireAttempt(
            String reason,
            boolean nonBlocking,
            int numVectors,
            int dims,
            CuVSMatrix.DataType dataType,
            long requiredMemoryInBytes
        ) {
            logger.debug(
                "[{}] Try acquire(nonBlocking={}): [{}] vectors, dims={} type={}, estimated={}B, state:([{}] created, [{}] locked)",
                reason,
                nonBlocking,
                numVectors,
                dims,
                dataType.name(),
                requiredMemoryInBytes,
                createdCount,
                numLockedResources()
            );
        }

        private void logMemoryCheck(long available, long total, long required, boolean enough) {
            logger.debug("Memory check: available={}B, total={}B, required={}B, enough={}", available, total, required, enough);
        }

        private void logLivelockBypass(long available, long required) {
            logger.warn(
                "Insufficient GPU memory ({}B available, {}B required) but no locked resources; proceeding to avoid livelock",
                available,
                required
            );
        }

        private void logAcquired(String reason, long startedNanos, long reservedBytes) {
            logger.debug(
                "[{}] acquired in {}ms, reserving {}B, state:([{}] created, [{}] locked)",
                reason,
                (System.nanoTime() - startedNanos) / 1_000_000.0,
                reservedBytes,
                createdCount,
                numLockedResources() + 1
            );
        }
    }

    /** A managed resource. Cannot be closed. */
    final class ManagedCuVSResources implements CuVSResources {

        private final CuVSResources delegate;
        private static final Runnable NOT_LOCKED = () -> {};
        private Runnable unlockAction = NOT_LOCKED;

        ManagedCuVSResources(CuVSResources resources) {
            this.delegate = resources;
        }

        @Override
        public ScopedAccess access() {
            return delegate.access();
        }

        @Override
        public int deviceId() {
            return delegate.deviceId();
        }

        @Override
        public void close() {
            throw new UnsupportedOperationException("this resource is managed, cannot be closed by clients");
        }

        @Override
        public Path tempDirectory() {
            return null;
        }

        @Override
        public void setWorkspacePool(long initialSizeBytes) {
            delegate.setWorkspacePool(initialSizeBytes);
        }

        @Override
        public String toString() {
            return "ManagedCuVSResources[delegate=" + delegate + "]";
        }

        void lock(Runnable unlockAction) {
            this.unlockAction = unlockAction;
        }

        void unlock() {
            unlockAction.run();
            unlockAction = NOT_LOCKED;
        }

        boolean isLocked() {
            return unlockAction != NOT_LOCKED;
        }
    }
}
