/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.mapper;

import com.carrotsearch.hppc.IntArrayList;

import org.elasticsearch.sourcebatch.SourceSchema;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;

/**
 * Resolves schema leaves owned by a {@link FieldMapper#resolvesColumnGroup() group mapper} — a mapper (such as
 * {@link org.elasticsearch.index.mapper.flattened.FlattenedFieldMapper}) whose source value is an object that the ESCF
 * encoder explodes into one dotted leaf per key. No mapper exists at those descendant paths, so the group mapper claims
 * them en masse instead of resolving them leaf-by-leaf.
 *
 * <p>Resolution walks the leaf's dotted ancestors most-specific first and stops at the first one with a
 * {@link Mapper}, yielding one of the three {@link ColumnGroupLookup} outcomes.
 *
 * <p>The walk uses the flattened dotted path, which is the same for {@code {"h.values":[1]}} and {@code {"h":{"values":[1]}}}.
 * The row path does not treat the two alike, though: a mapper such as {@code histogram} parses one source object at its own
 * path, and only the second spelling has one. With subobjects enabled, {@code DotExpandingXContentParser} expands each dotted
 * key into a separate object; with subobjects disabled, {@code h.values} is a field name of its own. Callers therefore also
 * {@link #locate} each leaf and fall back when it is not reached from an object at the owner's path, and, for a
 * {@link FieldMapper.ColumnGroup#SINGLE_OBJECT} mapper, when the group does not come from one such object. Below that object, the
 * leaf's {@link SubFieldPath} keeps the source's field names, so that the mapper reads dotted names within its value the way its
 * row parser does.
 *
 * <p>Two columns in one group can share a joined relative path ({@code {"flat":{"a.b":1}}} and {@code {"flat":{"a":{"b":2}}}}
 * both join to {@code a.b}), including within a single document. That is safe here because a group mapper receives all of
 * its columns at once in {@link FieldMapper#mapColumnGroupBatch} and merges them into one output per document, exactly
 * as the row path does. Per-leaf columns get no such treatment — {@code ShardBatchMapper#resolveMappers} falls back when
 * two leaves bound to a per-leaf mapper share a full path.
 */
public final class ColumnGroupResolver {

    private ColumnGroupResolver() {}

    /** The outcome of walking a leaf's dotted ancestors in {@link #findColumnGroup}. */
    public sealed interface ColumnGroupLookup {

        /** Singleton {@link NotOwned} outcome. */
        ColumnGroupLookup NOT_OWNED = new NotOwned();

        /**
         * The nearest mapped ancestor is a group mapper, which owns this leaf.
         *
         * @param ownerPath the mapper's full dotted path, used as the group key in {@link Builder}
         */
        record Owned(FieldMapper mapper, String ownerPath) implements ColumnGroupLookup {}

        /**
         * The nearest mapped ancestor is a plain field mapper, i.e. the document nests values beneath a leaf field.
         * The sequential path rejects this as a document parsing error or, with subobjects disabled, flattens the object into
         * dotted fields, so callers must fall back to it rather than treat the leaf as unmapped, which could silently drop the value.
         *
         * @param ownerPath the conflicting mapper's full dotted path
         */
        record Conflict(FieldMapper mapper, String ownerPath) implements ColumnGroupLookup {}

        /** No mapped ancestor, so the leaf is resolved on its own as either a mapped or an unmapped field. */
        record NotOwned() implements ColumnGroupLookup {}
    }

    /**
     * One group mapper together with the schema leaves it owns, in schema order. Leaf indexes are stable across chunk
     * slices — {@code EscfBatch#slicer} rebuilds the column array positionally — so a resolution computed once per batch
     * is reused for every chunk.
     *
     * @param leafIndexes   indexes into the batch's column array, in schema order
     * @param relativePaths the relative path of each leaf, parallel to {@code leafIndexes}
     */
    public record ColumnGroupResolution(FieldMapper mapper, int[] leafIndexes, SubFieldPath[] relativePaths) {}

    static final ColumnGroupResolution[] EMPTY = new ColumnGroupResolution[0];

    /**
     * Classifies {@code leafPath} against the nearest mapped ancestor on its dotted path.
     *
     * <p>Callers handle a leaf that has its own mapper as a normal leaf and never pass it here, so a sibling mapper
     * declared at a group-key path needs no special treatment.
     */
    public static ColumnGroupLookup findColumnGroup(String leafPath, MappingLookup lookup) {
        int dot = leafPath.lastIndexOf('.');
        while (dot > 0) {
            final String ancestorPath = leafPath.substring(0, dot);
            final Mapper ancestor = lookup.getMapper(ancestorPath);
            if (ancestor instanceof FieldMapper fieldMapper) {
                return fieldMapper.resolvesColumnGroup() != FieldMapper.ColumnGroup.NONE
                    ? new ColumnGroupLookup.Owned(fieldMapper, ancestorPath)
                    : new ColumnGroupLookup.Conflict(fieldMapper, ancestorPath);
            }
            dot = leafPath.lastIndexOf('.', dot - 1);
        }
        return ColumnGroupLookup.NOT_OWNED;
    }

    /**
     * Where a leaf sits below its group owner in the source, as found by {@link #locate}.
     *
     * @param relativePath the leaf's path below the owner
     * @param ownerObject  the schema object at the owner's path that the leaf is reached from, or {@code -1} if a source name spans
     *                     the owner's path, so that there is no such object
     */
    public record GroupLeaf(SubFieldPath relativePath, int ownerObject) {}

    /**
     * Locates {@code leaf} below the group owner at {@code ownerPath}. For an owner at {@code h}, {@code {"h":{"values":[1]}}} has the
     * relative path {@code [values]} and {@code {"h":{"zero":{"count":1}}}} has {@code [zero, count]}, both from the object at
     * {@code h}. {@code {"h.values":[1]}} has {@code [values]} too, but no object at {@code h}, as its parent is the root. Dots above
     * the owner do not matter, so for an owner at {@code a.h} both {@code {"a.h":{"values":[1]}}} and {@code {"a":{"h":{"values":[1]}}}}
     * have one. The two are still different objects, which callers that need a single object must check themselves.
     *
     * @param leafPathLength the length of the leaf's {@link SourceSchema#getFullPath}, which callers have already built. Knowing it,
     *                       this walks the parents only up to the owner rather than to the root.
     * @param ownerPath      the group owner's full path, a dotted prefix of the leaf's {@link SourceSchema#getFullPath}, or empty to
     *                       locate the leaf below the root
     */
    public static GroupLeaf locate(SourceSchema schema, int leaf, int leafPathLength, String ownerPath) {
        assert ownerPath.isEmpty() || schema.getFullPath(leaf).startsWith(ownerPath + ".")
            : schema.getFullPath(leaf) + " is not under " + ownerPath;
        assert leafPathLength == schema.getFullPath(leaf).length() : leafPathLength + " is not the length of " + schema.getFullPath(leaf);
        // Consume the relative path from its end, one schema name at a time.
        int remaining = ownerPath.isEmpty() ? leafPathLength : leafPathLength - ownerPath.length() - 1;
        final List<String> pathNames = new ArrayList<>();
        String name = schema.getLeafName(leaf);
        int object = schema.getLeafParent(leaf);
        while (true) {
            if (name.length() > remaining) {
                pathNames.add(name.substring(name.length() - remaining));
                return new GroupLeaf(new SubFieldPath(pathNames.reversed()), -1);
            }
            pathNames.add(name);
            remaining -= name.length();
            if (remaining == 0) {
                return new GroupLeaf(new SubFieldPath(pathNames.reversed()), object);
            }
            assert object != 0 : "[" + schema.getFullPath(leaf) + "] ends at the root before reaching [" + ownerPath + "]";
            // the dot between this name and its parent's
            remaining--;
            name = schema.getNonLeafName(object);
            object = schema.getNonLeafParent(object);
        }
    }

    /**
     * Accumulates schema leaves per group owner, in first-seen order. Use one {@code Builder} per batch resolution;
     * its state is not thread-safe.
     */
    public static final class Builder {

        /**
         * owner path → accumulator. Insertion order is not required for correctness: distinct groups own distinct
         * mappers, whose output field names are disjoint, so their dispatch order does not affect what is emitted.
         * It is kept so the resulting column layout follows first-seen document order, which makes batches easier to
         * read and compare.
         */
        private final LinkedHashMap<String, GroupEntry> groups = new LinkedHashMap<>();

        public void add(ColumnGroupLookup.Owned owned, int leafIndex, SubFieldPath relativePath) {
            groups.computeIfAbsent(owned.ownerPath(), k -> new GroupEntry(owned.mapper())).add(leafIndex, relativePath);
        }

        public boolean isEmpty() {
            return groups.isEmpty();
        }

        public ColumnGroupResolution[] build() {
            if (groups.isEmpty()) {
                return EMPTY;
            }
            final ColumnGroupResolution[] result = new ColumnGroupResolution[groups.size()];
            int i = 0;
            for (GroupEntry entry : groups.values()) {
                result[i++] = new ColumnGroupResolution(entry.mapper, entry.leafIndexes(), entry.relativePaths());
            }
            return result;
        }

        private static final class GroupEntry {
            private final FieldMapper mapper;
            private final IntArrayList leafIndexList = new IntArrayList();
            private final List<SubFieldPath> relativePathList = new ArrayList<>();

            GroupEntry(FieldMapper mapper) {
                this.mapper = mapper;
            }

            void add(int leafIndex, SubFieldPath relativePath) {
                leafIndexList.add(leafIndex);
                relativePathList.add(relativePath);
            }

            int[] leafIndexes() {
                final int[] arr = new int[leafIndexList.size()];
                for (int i = 0; i < arr.length; i++) {
                    arr[i] = leafIndexList.get(i);
                }
                return arr;
            }

            SubFieldPath[] relativePaths() {
                return relativePathList.toArray(SubFieldPath[]::new);
            }
        }
    }
}
