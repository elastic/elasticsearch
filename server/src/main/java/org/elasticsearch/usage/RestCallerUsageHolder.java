/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.usage;

import java.util.EnumMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.LongAdder;

/**
 * Counts, per REST handler, the requests it served by {@link RestOrigin} and by {@link DirectClient}, and how many of them failed.
 * Requests from {@link RestOrigin#KIBANA} are not counted by client, because Kibana is already told apart by its origin.
 */
public final class RestCallerUsageHolder {

    private static final String REST_ORIGINS = "rest_origins";
    private static final String DIRECT_CLIENTS = "direct_clients";
    private static final String TOTAL = "total";
    private static final String FAILED = "failed";

    private final ConcurrentHashMap<String, HandlerCounters> handlers = new ConcurrentHashMap<>();

    /**
     * Counts one request served by {@code handlerName}.
     */
    public void record(String handlerName, RestOrigin origin, DirectClient client, boolean failed) {
        HandlerCounters counters = handlers.computeIfAbsent(handlerName, name -> new HandlerCounters());
        counters.origins.get(origin).add(failed);
        if (countsClient(origin)) {
            counters.clients.get(client).add(failed);
        }
    }

    /**
     * Whether a request of {@code origin} is counted by its client. Requests from Kibana are not.
     */
    private static boolean countsClient(RestOrigin origin) {
        return origin != RestOrigin.KIBANA;
    }

    /**
     * The counts per handler name, as {@code rest_origins} and {@code direct_clients} maps of label to {@code total} and {@code failed}.
     * Labels that have not been seen are left out.
     */
    public Map<String, Object> snapshot() {
        Map<String, Object> result = new LinkedHashMap<>();
        handlers.forEach((handlerName, counters) -> {
            Map<String, Object> origins = snapshotOf(counters.origins);
            if (origins.isEmpty() == false) {
                Map<String, Object> callers = new LinkedHashMap<>();
                callers.put(REST_ORIGINS, origins);
                callers.put(DIRECT_CLIENTS, snapshotOf(counters.clients));
                result.put(handlerName, callers);
            }
        });
        return result;
    }

    private static <E extends Enum<E>> Map<String, Object> snapshotOf(EnumMap<E, Outcomes> counters) {
        Map<String, Object> result = new LinkedHashMap<>();
        counters.forEach((label, outcomes) -> {
            long failed = outcomes.failed.sum();
            long total = outcomes.total.sum();
            if (total > 0) {
                Map<String, Object> counts = new LinkedHashMap<>();
                counts.put(TOTAL, total);
                counts.put(FAILED, failed);
                result.put(label.toString(), counts);
            }
        });
        return result;
    }

    private static final class Outcomes {
        private final LongAdder total = new LongAdder();
        private final LongAdder failed = new LongAdder();

        void add(boolean wasFailure) {
            total.increment();
            if (wasFailure) {
                failed.increment();
            }
        }
    }

    private static final class HandlerCounters {
        private final EnumMap<RestOrigin, Outcomes> origins = newCounters(RestOrigin.class);
        private final EnumMap<DirectClient, Outcomes> clients = newCounters(DirectClient.class);

        private static <E extends Enum<E>> EnumMap<E, Outcomes> newCounters(Class<E> type) {
            EnumMap<E, Outcomes> counters = new EnumMap<>(type);
            for (E constant : type.getEnumConstants()) {
                counters.put(constant, new Outcomes());
            }
            return counters;
        }
    }
}
