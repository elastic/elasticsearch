/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.external.http;

import org.apache.hc.core5.pool.PoolStats;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.telemetry.metric.LongAsyncGauge;
import org.elasticsearch.telemetry.metric.LongHistogram;
import org.elasticsearch.telemetry.metric.MeterRegistry;

import java.util.EnumMap;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.IntSupplier;
import java.util.function.Supplier;
import java.util.function.ToLongFunction;

/**
 * Publishes the state of the inference HTTP connection pools, so that requests queuing for a pooled connection are visible in
 * telemetry. A pool leases at most {@link HttpClientManager#MAX_ROUTE_CONNECTIONS} connections to a single host and requests beyond
 * that wait in the pool with no timeout, which is invisible to the upstream service: it only sees the requests that got a connection.
 * <p>
 * Two kinds of metrics are published, because they fail in different ways:
 * <ul>
 *     <li>gauges for the leased, pending and available connections and the two configured limits. They are sampled once per export
 *     interval, so a queue that builds up and drains between two exports is missed;</li>
 *     <li>a histogram of the time each request waited for a connection, which records every lease.</li>
 * </ul>
 * There is one instance per node that all the pools register with, because a metric name can only be registered once with the
 * {@link MeterRegistry}. Pools are told apart by the {@link #POOL_ATTRIBUTE} attribute. There is deliberately no per-host
 * attribute: the external pool has one route per provider host and custom services make that unbounded.
 */
public class HttpConnectionPoolMetrics implements Releasable {

    public static final String LEASED_CONNECTIONS = "es.inference.http.connections.leased.current";
    public static final String PENDING_CONNECTIONS = "es.inference.http.connections.pending.current";
    public static final String AVAILABLE_CONNECTIONS = "es.inference.http.connections.available.current";
    public static final String MAX_TOTAL_CONNECTIONS = "es.inference.http.connections.max_total.size";
    public static final String MAX_ROUTE_CONNECTIONS = "es.inference.http.connections.max_route.size";
    public static final String LEASE_TIME = "es.inference.http.connections.lease.time";

    public static final String POOL_ATTRIBUTE = "es_inference_http_pool";
    public static final String LEASE_OUTCOME_ATTRIBUTE = "es_inference_http_lease_outcome";

    /** The pool used for requests to third party providers. */
    public static final String EXTERNAL_POOL = "external";
    /** The pool used for requests to the Elastic Inference Service. */
    public static final String EIS_POOL = "eis";

    /**
     * How a request for a pooled connection ended.
     */
    public enum LeaseOutcome {
        /** The pool assigned a connection to the request. */
        LEASED,
        /** The pool failed the request, for example because it was shut down. */
        FAILED,
        /** The request was cancelled while it was waiting, for example because the caller timed out. */
        CANCELLED;

        /** The value of {@link #LEASE_OUTCOME_ATTRIBUTE} for this outcome. */
        @Override
        public String toString() {
            return name().toLowerCase(Locale.ROOT);
        }
    }

    /** Records how long a request waited for a pooled connection. */
    @FunctionalInterface
    public interface LeaseTimeRecorder {
        void record(LeaseOutcome outcome, long elapsedMillis);
    }

    /**
     * The handle of a registered pool. Records the pool's lease times, and closing it stops the gauges from reporting the pool.
     */
    public interface PoolRegistration extends LeaseTimeRecorder, Releasable {}

    private record Pool(Map<String, Object> attributes, Supplier<PoolStats> stats, IntSupplier maxTotal, IntSupplier maxPerRoute) {}

    private final Map<String, Object> constantAttributes;
    private final Map<String, Pool> pools = new ConcurrentHashMap<>();
    private final LongHistogram leaseTime;
    private final List<LongAsyncGauge> gauges;
    private final AtomicBoolean isClosed = new AtomicBoolean(false);

    /**
     * @param meterRegistry      the registry to publish the metrics to
     * @param constantAttributes attributes included with every measurement, such as the node's stack version
     */
    public HttpConnectionPoolMetrics(MeterRegistry meterRegistry, Map<String, Object> constantAttributes) {
        this.constantAttributes = Map.copyOf(constantAttributes);
        this.leaseTime = meterRegistry.registerLongHistogram(LEASE_TIME, "Time a request waited for a pooled connection", "ms");
        this.gauges = List.of(
            registerGauge(meterRegistry, LEASED_CONNECTIONS, "Connections executing a request", pool -> pool.stats().get().getLeased()),
            registerGauge(meterRegistry, PENDING_CONNECTIONS, "Requests waiting for a connection", pool -> pool.stats().get().getPending()),
            registerGauge(meterRegistry, AVAILABLE_CONNECTIONS, "Idle connections in the pool", pool -> pool.stats().get().getAvailable()),
            registerGauge(meterRegistry, MAX_TOTAL_CONNECTIONS, "Connection limit across all hosts", pool -> pool.maxTotal().getAsInt()),
            registerGauge(meterRegistry, MAX_ROUTE_CONNECTIONS, "Connection limit per host", pool -> pool.maxPerRoute().getAsInt())
        );
    }

    private LongAsyncGauge registerGauge(MeterRegistry meterRegistry, String name, String description, ToLongFunction<Pool> value) {
        return meterRegistry.registerLongAsyncGauge(name, description, "count", measurement -> {
            for (var pool : pools.values()) {
                measurement.record(value.applyAsLong(pool), pool.attributes());
            }
        });
    }

    /**
     * Starts reporting a connection pool. The suppliers are called on every metrics export until the returned registration is closed.
     *
     * @param poolName    the value of {@link #POOL_ATTRIBUTE} for the pool's measurements, must be unique
     * @param stats       the pool's current totals
     * @param maxTotal    the pool's current limit across all hosts
     * @param maxPerRoute the pool's current limit per host
     * @return the registration to record the pool's lease times with and to close together with the pool
     */
    public PoolRegistration register(String poolName, Supplier<PoolStats> stats, IntSupplier maxTotal, IntSupplier maxPerRoute) {
        Objects.requireNonNull(poolName);
        // The attribute maps are built once here because lease times are recorded for every request
        var poolAttributes = withAttribute(constantAttributes, POOL_ATTRIBUTE, poolName);
        var leaseAttributes = new EnumMap<LeaseOutcome, Map<String, Object>>(LeaseOutcome.class);
        for (var outcome : LeaseOutcome.values()) {
            leaseAttributes.put(outcome, withAttribute(poolAttributes, LEASE_OUTCOME_ATTRIBUTE, outcome.toString()));
        }

        var pool = new Pool(
            poolAttributes,
            Objects.requireNonNull(stats),
            Objects.requireNonNull(maxTotal),
            Objects.requireNonNull(maxPerRoute)
        );
        if (pools.putIfAbsent(poolName, pool) != null) {
            throw new IllegalStateException("Connection pool [" + poolName + "] is already registered");
        }

        return new PoolRegistration() {
            @Override
            public void record(LeaseOutcome outcome, long elapsedMillis) {
                leaseTime.record(elapsedMillis, leaseAttributes.get(outcome));
            }

            @Override
            public void close() {
                pools.remove(poolName, pool);
            }
        };
    }

    private static Map<String, Object> withAttribute(Map<String, Object> attributes, String name, Object value) {
        var copy = new HashMap<>(attributes);
        copy.put(name, value);
        return Map.copyOf(copy);
    }

    /**
     * Removes the gauges from the registry. The gauges belong to this instance and not to the pools, so this is called once when
     * the node shuts down.
     */
    @Override
    public void close() {
        if (isClosed.compareAndSet(false, true)) {
            pools.clear();
            gauges.forEach(LongAsyncGauge::close);
        }
    }
}
