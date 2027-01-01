/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.common.document;

import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.common.lucene.RamUsageEstimates;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.LinkedList;
import java.util.Map;
import java.util.TreeMap;
import java.util.TreeSet;

/**
 * Conservative upper-bound estimator for the retained heap of a {@link DocumentField}, including
 * its values, ignored values, and lookup fields. Adds the JDK container overhead that
 * {@link RamUsageEstimator#shallowSizeOf(Object)} misses so the fetch-phase circuit breaker never
 * under-counts. Traversal is bounded by {@link #MAX_ESTIMATE_DEPTH}.
 */
public final class DocumentFieldRamUsageEstimator {

    private static final long DOCUMENT_FIELD_SHALLOW_SIZE = RamUsageEstimator.shallowSizeOfInstance(DocumentField.class);

    private static final int MAX_ESTIMATE_DEPTH = 20;

    private static final long DEPTH_CAP_PENALTY_BYTES = 1L << 20;

    private static final int REF_BYTES = RamUsageEstimator.NUM_BYTES_OBJECT_REF;
    private static final int ARRAY_HEADER_BYTES = RamUsageEstimator.NUM_BYTES_ARRAY_HEADER;
    private static final int OBJECT_HEADER_BYTES = RamUsageEstimator.NUM_BYTES_OBJECT_HEADER;

    private static final long HASH_MAP_ENTRY_BYTES = RamUsageEstimates.HASH_MAP_NODE_SIZE;
    private static final long LINKED_HASH_MAP_ENTRY_BYTES = RamUsageEstimates.LINKED_HASH_MAP_NODE_SIZE;
    private static final long TREE_MAP_ENTRY_BYTES = RamUsageEstimates.TREE_MAP_NODE_SIZE;
    private static final long LINKED_LIST_NODE_BYTES = RamUsageEstimator.alignObjectSize(OBJECT_HEADER_BYTES + 3L * REF_BYTES);

    private DocumentFieldRamUsageEstimator() {}

    /**
     * Returns a conservative upper bound on the retained heap of {@code field}.
     */
    public static long estimate(DocumentField field) {
        return estimate(field, false);
    }

    /**
     * Like {@link #estimate}, but counts a string value at one byte per character if it is stored that way, at any depth. Use it when the
     * serialized bytes of the field are charged at the same time, since counting two bytes would reject what fits.
     */
    public static long estimateWithExactStrings(DocumentField field) {
        return estimate(field, true);
    }

    private static long estimate(DocumentField field, boolean exactStrings) {
        return DOCUMENT_FIELD_SHALLOW_SIZE + RamUsageEstimator.sizeOf(field.getName()) + estimateContainer(field.getValues(), exactStrings)
            + estimateContainer(field.getIgnoredValues(), exactStrings) + estimateContainer(field.getLookupFields(), exactStrings);
    }

    private static long estimateLeaf(Object value, boolean exactStrings) {
        long size = RamUsageEstimator.sizeOfObject(value);
        return exactStrings && value instanceof String s && isLatin1(s) ? size - s.length() : size;
    }

    private static boolean isLatin1(String s) {
        for (int i = 0; i < s.length(); i++) {
            if (s.charAt(i) > 0xFF) {
                return false;
            }
        }
        return true;
    }

    private static long estimateContainer(Collection<?> collection, boolean exactStrings) {
        if (collection == null) {
            return 0L;
        }
        return estimateCollection(collection, 0, exactStrings);
    }

    private static long estimateValue(Object value, int depth, boolean exactStrings) {
        if (value == null) {
            return 0L;
        }
        if (depth >= MAX_ESTIMATE_DEPTH) {
            if (value instanceof Map<?, ?> || value instanceof Collection<?> || value instanceof Object[]) {
                return DEPTH_CAP_PENALTY_BYTES;
            }
            return estimateLeaf(value, exactStrings);
        }
        if (value instanceof Map<?, ?> map) {
            return estimateMap(map, depth, exactStrings);
        }
        if (value instanceof Collection<?> collection) {
            return estimateCollection(collection, depth, exactStrings);
        }
        if (value instanceof Object[] array) {
            return estimateObjectArray(array, depth, exactStrings);
        }
        return estimateLeaf(value, exactStrings);
    }

    private static long estimateMap(Map<?, ?> map, int depth, boolean exactStrings) {
        long size = RamUsageEstimates.shallowSizeOf(map);
        int entries = map.size();
        if (entries == 0) {
            return size;
        }

        if (map instanceof HashMap<?, ?>) {
            size += ARRAY_HEADER_BYTES + hashTableCapacity(entries) * (long) REF_BYTES;
        }

        size += entries * perEntryBytesFor(map);

        for (Map.Entry<?, ?> entry : map.entrySet()) {
            size += estimateValue(entry.getKey(), depth + 1, exactStrings);
            size += estimateValue(entry.getValue(), depth + 1, exactStrings);
        }
        return size;
    }

    private static long perEntryBytesFor(Map<?, ?> map) {
        if (map instanceof LinkedHashMap<?, ?>) {
            return LINKED_HASH_MAP_ENTRY_BYTES;
        }
        if (map instanceof HashMap<?, ?>) {
            return HASH_MAP_ENTRY_BYTES;
        }
        if (map instanceof TreeMap<?, ?>) {
            return TREE_MAP_ENTRY_BYTES;
        }
        return Math.max(LINKED_HASH_MAP_ENTRY_BYTES, TREE_MAP_ENTRY_BYTES);
    }

    private static long hashTableCapacity(int size) {
        return Math.max(16L, RamUsageEstimates.hashTableSlots(size));
    }

    private static long estimateCollection(Collection<?> collection, int depth, boolean exactStrings) {
        long size = RamUsageEstimates.shallowSizeOf(collection);
        int n = collection.size();

        if (collection instanceof LinkedList<?>) {
            size += n * LINKED_LIST_NODE_BYTES;
        } else if (collection instanceof ArrayList<?>) {
            // Over-approximate ArrayList backing array: JDK grows by ~50% so ceil(n * 1.5) is always >= actual
            long capacity = Math.max(10L, (long) Math.ceil(n * 1.5));
            size += ARRAY_HEADER_BYTES + capacity * REF_BYTES;
        } else if (collection instanceof ArrayDeque<?>) {
            long capacity = Math.max(16L, Long.highestOneBit((long) n * 2L - 1L) << 1);
            size += ARRAY_HEADER_BYTES + capacity * REF_BYTES;
        } else if (collection instanceof HashSet<?> || collection instanceof LinkedHashSet<?>) {
            size += collection instanceof LinkedHashSet<?>
                ? RamUsageEstimates.LINKED_HASH_MAP_SHALLOW_SIZE
                : RamUsageEstimates.HASH_MAP_SHALLOW_SIZE;
            size += ARRAY_HEADER_BYTES + hashTableCapacity(n) * (long) REF_BYTES;
            size += n * (collection instanceof LinkedHashSet<?> ? LINKED_HASH_MAP_ENTRY_BYTES : HASH_MAP_ENTRY_BYTES);
        } else if (collection instanceof TreeSet<?>) {
            size += RamUsageEstimates.TREE_MAP_SHALLOW_SIZE;
            size += n * TREE_MAP_ENTRY_BYTES;
        } else if (n > 0) {
            long capacity = Math.max(10L, (long) Math.ceil(n * 1.5));
            size += ARRAY_HEADER_BYTES + capacity * REF_BYTES;
        }

        for (Object o : collection) {
            size += estimateValue(o, depth + 1, exactStrings);
        }
        return size;
    }

    private static long estimateObjectArray(Object[] array, int depth, boolean exactStrings) {
        long size = RamUsageEstimator.alignObjectSize(ARRAY_HEADER_BYTES + (long) array.length * REF_BYTES);
        for (Object o : array) {
            size += estimateValue(o, depth + 1, exactStrings);
        }
        return size;
    }
}
