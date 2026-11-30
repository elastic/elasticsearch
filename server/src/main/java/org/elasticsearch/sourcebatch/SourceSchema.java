/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.sourcebatch;

import com.carrotsearch.hppc.ObjectIntHashMap;
import com.carrotsearch.hppc.ObjectIntMap;

import org.apache.lucene.util.UnicodeUtil;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.IntPredicate;

/**
 * The field schema shared by every row in a {@link SourceBatch}, independent of the physical layout
 * (row-major or column-major) the batch is stored in.
 *
 * <p>Uses a parent-pointer structure with two levels:
 * <ul>
 *   <li><b>Non-leaf fields</b> (objects/containers) form a tree. Index 0 is always the root.</li>
 *   <li><b>Leaf fields</b> (columns in the batch) each point to a parent non-leaf field.</li>
 * </ul>
 *
 * <p>Example for {@code {"user": {"name": "alice"}, "status": "active"}}:
 * <pre>
 * Non-leaf: [root(parent:-1), "user"(parent:0)]
 * Leaf:     ["name"(parent:1), "status"(parent:0)]
 * </pre>
 */
public final class SourceSchema {

    private static final int INITIAL_CAPACITY = 8;
    /** Maximum number of fields per level, constrained by u16 encoding in the batch header. */
    static final int MAX_FIELDS = 65535;

    private final FieldLevel nonLeaves;
    private final FieldLevel leaves;

    /**
     * Registers the fields of a structured value, such as a histogram object, on a schema and returns a handle holding their
     * resolved indices. This lets writers of a field type resolve its layout once per schema rather than once per value.
     * Factories are cache keys by identity, see {@link #getSubSchema}, so implementations should be singletons.
     *
     * @param <T> the handle holding the resolved indices
     */
    @FunctionalInterface
    public interface SubSchemaFactory<T> {
        /** Registers the fields of the value named {@code name} under the non-leaf field {@code parentIdx} of {@code schema}. */
        T create(SourceSchema schema, int parentIdx, String name);
    }

    private record SubSchemaKey(int parentIdx, String name, SubSchemaFactory<?> factory) {}

    private Map<SubSchemaKey, Object> subSchemas;

    /**
     * Creates a new schema with root automatically added as non-leaf index 0.
     */
    public SourceSchema() {
        this.nonLeaves = new FieldLevel(INITIAL_CAPACITY);
        this.leaves = new FieldLevel(INITIAL_CAPACITY);

        // Add root at index 0, self-referential parent
        nonLeaves.append("", 0);
    }

    /**
     * Constructor for reading: builds from pre-parsed non-leaf and leaf arrays.
     */
    public SourceSchema(List<String> nonLeafNames, int[] nonLeafParents, List<String> leafNames, int[] leafParents) {
        this.nonLeaves = new FieldLevel(nonLeafNames, nonLeafParents);
        this.leaves = new FieldLevel(leafNames, leafParents);
    }

    public int nonLeafCount() {
        return nonLeaves.count();
    }

    public String getNonLeafName(int idx) {
        return nonLeaves.getName(idx);
    }

    public int getNonLeafParent(int idx) {
        return nonLeaves.getParent(idx);
    }

    /**
     * Finds a non-leaf field by name and parent index. Returns -1 if not found.
     */
    public int findNonLeaf(String name, int parentIdx) {
        return nonLeaves.find(name, parentIdx);
    }

    /**
     * Appends a non-leaf field if not already present. Idempotent.
     */
    public int appendNonLeaf(String name, int parentIdx) {
        return nonLeaves.append(name, parentIdx);
    }

    /**
     * Like {@link #appendNonLeaf(String, int)}, but first checks whether the field is {@code predictedIdx}, which skips the
     * lookup by name. A wrong prediction only costs the lookup. See {@link #appendLeaf(String, int, int)}.
     */
    public int appendNonLeaf(String name, int parentIdx, int predictedIdx) {
        return nonLeaves.append(name, parentIdx, predictedIdx);
    }

    /**
     * Returns the number of leaf fields (columns).
     */
    public int leafCount() {
        return leaves.count();
    }

    public String getLeafName(int idx) {
        return leaves.getName(idx);
    }

    public int getLeafParent(int idx) {
        return leaves.getParent(idx);
    }

    /**
     * Finds a leaf field by name and parent non-leaf index. Returns -1 if not found.
     */
    public int findLeaf(String name, int parentIdx) {
        return leaves.find(name, parentIdx);
    }

    /**
     * Appends a leaf field if not already present. Idempotent.
     */
    public int appendLeaf(String name, int parentIdx) {
        return leaves.append(name, parentIdx);
    }

    /**
     * Like {@link #appendLeaf(String, int)}, but first checks whether the field is at the
     * given {@code predictedIdx}, which skips the lookup by name. A wrong prediction only
     * costs the lookup; the result is the same either way.
     *
     * <p> Rows of the same shape commonly add their fields in the order the schema first saw
     * them, so the best guess is the index right after the field the caller resolved last.
     */
    public int appendLeaf(String name, int parentIdx, int predictedIdx) {
        return leaves.append(name, parentIdx, predictedIdx);
    }

    /**
     * Returns the sub-schema {@code factory} registers for the value named {@code name} under the non-leaf field
     * {@code parentIdx}. The fields are registered on first use; later calls with the same arguments return the same handle.
     */
    public <T> T getSubSchema(int parentIdx, String name, SubSchemaFactory<T> factory) {
        if (subSchemas == null) {
            subSchemas = new HashMap<>();
        }
        SubSchemaKey key = new SubSchemaKey(parentIdx, name, factory);
        // a key only ever maps to the value its own factory created, so the value is a T
        @SuppressWarnings("unchecked")
        T subSchema = (T) subSchemas.get(key);
        if (subSchema == null) {
            // not computeIfAbsent: a factory may resolve nested sub-schemas, which modifies the map
            subSchema = factory.create(this, parentIdx, name);
            subSchemas.put(key, subSchema);
        }
        return subSchema;
    }

    /**
     * Reconstructs the full dot-separated path for a leaf field by walking parent pointers.
     * For a leaf "name" under non-leaf "user" under root, returns "user.name".
     * For a leaf "status" directly under root, returns "status".
     */
    public String getFullPath(int leafIdx) {
        // TODO: Could consider caching this in some type of field name object.
        String leafName = leaves.getName(leafIdx);
        int parentIdx = leaves.getParent(leafIdx);

        if (parentIdx == 0) {
            return leafName;
        }

        StringBuilder sb = new StringBuilder();
        buildNonLeafPath(sb, parentIdx);
        sb.append('.').append(leafName);
        return sb.toString();
    }

    private void buildNonLeafPath(StringBuilder sb, int nonLeafIdx) {
        if (nonLeafIdx == 0) {
            return;
        }
        int parent = nonLeaves.getParent(nonLeafIdx);
        buildNonLeafPath(sb, parent);
        if (sb.isEmpty() == false) {
            sb.append('.');
        }
        sb.append(nonLeaves.getName(nonLeafIdx));
    }

    /**
     * Returns a new schema with only the leaves that {@code keep} accepts, in the same order, and only the non-leaf fields above them.
     */
    public SourceSchema filterLeaves(IntPredicate keep) {
        final int nonLeafCount = nonLeaves.count();
        final boolean[] usedNonLeaves = new boolean[nonLeafCount];
        usedNonLeaves[0] = true;
        final List<String> leafNames = new ArrayList<>();
        final int[] leafParents = new int[leaves.count()];
        for (int leaf = 0; leaf < leaves.count(); leaf++) {
            if (keep.test(leaf)) {
                leafParents[leafNames.size()] = leaves.getParent(leaf);
                leafNames.add(leaves.getName(leaf));
                // the root is used, which ends the walk
                for (int nonLeaf = leaves.getParent(leaf); usedNonLeaves[nonLeaf] == false; nonLeaf = nonLeaves.getParent(nonLeaf)) {
                    usedNonLeaves[nonLeaf] = true;
                }
            }
        }
        final int[] newNonLeafIndexes = new int[nonLeafCount];
        final List<String> nonLeafNames = new ArrayList<>();
        for (int nonLeaf = 0; nonLeaf < nonLeafCount; nonLeaf++) {
            if (usedNonLeaves[nonLeaf]) {
                newNonLeafIndexes[nonLeaf] = nonLeafNames.size();
                nonLeafNames.add(nonLeaves.getName(nonLeaf));
            }
        }
        final int[] nonLeafParents = new int[nonLeafNames.size()];
        for (int nonLeaf = 0; nonLeaf < nonLeafCount; nonLeaf++) {
            if (usedNonLeaves[nonLeaf]) {
                nonLeafParents[newNonLeafIndexes[nonLeaf]] = newNonLeafIndexes[nonLeaves.getParent(nonLeaf)];
            }
        }
        for (int leaf = 0; leaf < leafNames.size(); leaf++) {
            leafParents[leaf] = newNonLeafIndexes[leafParents[leaf]];
        }
        return new SourceSchema(nonLeafNames, nonLeafParents, leafNames, leafParents);
    }

    /**
     * Returns the chain of non-leaf indices from root to the given non-leaf index (inclusive).
     * Root (index 0) is excluded from the result.
     */
    int[] getNonLeafChain(int nonLeafIdx) {
        if (nonLeafIdx == 0) {
            return new int[0];
        }
        int depth = 0;
        int idx = nonLeafIdx;
        while (idx != 0) {
            depth++;
            idx = nonLeaves.getParent(idx);
        }
        int[] chain = new int[depth];
        idx = nonLeafIdx;
        for (int i = depth - 1; i >= 0; i--) {
            chain[i] = idx;
            idx = nonLeaves.getParent(idx);
        }
        return chain;
    }

    private record FieldKey(int parentIdx, String name) {}

    /**
     * Holds a parallel name list, parent array, and lookup map for one level of schema fields.
     */
    private static final class FieldLevel {
        public static final int MISSING = -1;
        private final List<String> names;
        private int[] parents;
        private final ObjectIntMap<FieldKey> lookup;

        FieldLevel(int initialCapacity) {
            this.names = new ArrayList<>();
            this.parents = new int[initialCapacity];
            this.lookup = new ObjectIntHashMap<>(initialCapacity);
        }

        FieldLevel(List<String> names, int[] parents) {
            this.names = new ArrayList<>(names);
            this.parents = Arrays.copyOf(parents, names.size());
            this.lookup = new ObjectIntHashMap<>(names.size());
            for (int i = 0; i < names.size(); i++) {
                lookup.put(new FieldKey(parents[i], names.get(i)), i);
            }
        }

        int count() {
            return names.size();
        }

        String getName(int idx) {
            return names.get(idx);
        }

        int getParent(int idx) {
            return parents[idx];
        }

        int find(String name, int parentIdx) {
            return lookup.getOrDefault(new FieldKey(parentIdx, name), MISSING);
        }

        int append(String name, int parentIdx, int predictedIdx) {
            assert predictedIdx >= 0;
            if (predictedIdx < names.size() && parents[predictedIdx] == parentIdx) {
                String predicted = names.get(predictedIdx);
                // Field names usually come from the same cached instance, so check identity before comparing contents.
                if (predicted == name || predicted.equals(name)) {
                    return predictedIdx;
                }
            }
            return append(name, parentIdx);
        }

        int append(String name, int parentIdx) {
            // Use a transient key for the lookup so it never escapes this method and stays eligible for scalar
            // replacement on the common hit path.
            int existing = lookup.getOrDefault(new FieldKey(parentIdx, name), MISSING);
            if (existing != MISSING) {
                return existing;
            }
            int index = names.size();
            if (index >= MAX_FIELDS) {
                throw new IllegalStateException("Schema field count exceeds maximum of " + MAX_FIELDS);
            }
            if (UnicodeUtil.calcUTF16toUTF8Length(name, 0, name.length()) > MAX_FIELDS) {
                throw new IllegalStateException("Schema field name exceeds maximum of " + MAX_FIELDS + " bytes: " + name);
            }
            names.add(name);
            if (index >= parents.length) {
                parents = Arrays.copyOf(parents, parents.length << 1);
            }
            parents[index] = parentIdx;
            lookup.put(new FieldKey(parentIdx, name), index);
            return index;
        }
    }
}
