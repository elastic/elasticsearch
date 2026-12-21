/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.index;

import org.elasticsearch.common.Strings;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.core.type.KeywordEsField;
import org.elasticsearch.xpack.esql.core.type.NestedScopeField;
import org.elasticsearch.xpack.esql.core.type.PotentiallyUnmappedKeywordEsField;
import org.elasticsearch.xpack.esql.core.type.UnsupportedEsField;

import java.util.ArrayList;
import java.util.BitSet;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Coordinator-only index metadata recording {@code flattened} parent fields (ordinary and nested-scoped)
 * so analysis can synthesize flattened key fields on demand per scope instead of eagerly scanning the query AST.
 */
public final class FlattenedParents {
    public static final FlattenedParents EMPTY = new FlattenedParents(0, false, Map.of(), Map.of(), Map.of());

    /**
     * An ordinary (non-nested) {@code flattened} parent field.
     *
     * @param aggregatable whether every index mapping this parent as {@code flattened} reports it aggregatable
     * @param mappedIndexOrdinals bit set of concrete index ordinals where this parent is mapped as {@code flattened}
     */
    public record OrdinaryParent(boolean aggregatable, BitSet mappedIndexOrdinals) {}

    /**
     * A {@code flattened} parent field mapped under a {@code nested} collection.
     *
     * @param collectionPath the owning nested collection path in {@code firstIndex}
     * @param firstIndex the lexicographically earliest index name that maps this parent in nested scope
     * @param conflict precomputed conflict message on this parent or its nested path, if any
     * @param aggregatable whether every index mapping this parent as {@code flattened} in nested scope reports it aggregatable
     */
    public record NestedParent(String collectionPath, String firstIndex, @Nullable String conflict, boolean aggregatable) {}

    private final int totalIndices;
    private final boolean trackUnmapped;
    private final Map<String, OrdinaryParent> ordinary;
    private final Map<String, NestedParent> nested;
    private final Map<String, UnsupportedEsField> unsupportedFields;

    public FlattenedParents(
        int totalIndices,
        boolean trackUnmapped,
        Map<String, OrdinaryParent> ordinary,
        Map<String, NestedParent> nested,
        Map<String, UnsupportedEsField> unsupportedFields
    ) {
        this.totalIndices = totalIndices;
        this.trackUnmapped = trackUnmapped;
        this.ordinary = Map.copyOf(ordinary);
        this.nested = Map.copyOf(nested);
        this.unsupportedFields = Map.copyOf(unsupportedFields);
    }

    public boolean isEmpty() {
        return ordinary.isEmpty() && nested.isEmpty();
    }

    public boolean hasOrdinary() {
        return ordinary.isEmpty() == false;
    }

    public boolean hasNested() {
        return nested.isEmpty() == false;
    }

    public Map<String, OrdinaryParent> ordinary() {
        return ordinary;
    }

    public Map<String, NestedParent> nested() {
        return nested;
    }

    /**
     * Resolves {@code fullName} as a key under an ordinary {@code flattened} parent, or returns {@code null}
     * when no ordinary {@code flattened} parent is a dot-separated prefix of {@code fullName}.
     */
    @Nullable
    public EsField resolveOrdinaryKey(String fullName) {
        if (ordinary.isEmpty() || fullName.indexOf('.') <= 0) {
            return null;
        }
        boolean matched = false;
        boolean aggregatable = true;
        BitSet mappedOrdinals = null;
        UnsupportedEsField firstUnsupported = null;

        for (int dot = fullName.indexOf('.'); dot > 0; dot = fullName.indexOf('.', dot + 1)) {
            String prefix = fullName.substring(0, dot);
            if (firstUnsupported == null) {
                firstUnsupported = unsupportedFields.get(prefix);
            }
            OrdinaryParent parent = ordinary.get(prefix);
            if (parent != null) {
                matched = true;
                aggregatable &= parent.aggregatable();
                if (trackUnmapped) {
                    if (mappedOrdinals == null) {
                        mappedOrdinals = (BitSet) parent.mappedIndexOrdinals().clone();
                    } else {
                        mappedOrdinals.or(parent.mappedIndexOrdinals());
                    }
                }
            }
        }
        if (matched == false) {
            return null;
        }
        if (firstUnsupported != null) {
            return new UnsupportedEsField(fullName, firstUnsupported.getOriginalTypes(), firstUnsupported.getName(), Map.of());
        }
        String leafName = fullName.substring(fullName.lastIndexOf('.') + 1);
        if (trackUnmapped && mappedOrdinals != null && mappedOrdinals.cardinality() < totalIndices) {
            return new PotentiallyUnmappedKeywordEsField(leafName);
        }
        return keywordKey(leafName, aggregatable);
    }

    /**
     * Resolves {@code fullName} as a key under a nested-scoped {@code flattened} parent, or returns {@code null}
     * when no nested-scoped {@code flattened} parent is a dot-separated prefix of {@code fullName} (or, when
     * {@code requiredCollectionPath} is non-null, when no matching parent belongs to that collection).
     */
    @Nullable
    public NestedScopeField resolveNestedKey(String fullName, @Nullable String requiredCollectionPath) {
        if (nested.isEmpty() || fullName.indexOf('.') <= 0) {
            return null;
        }
        List<NestedParent> matches = null;
        for (int dot = fullName.indexOf('.'); dot > 0; dot = fullName.indexOf('.', dot + 1)) {
            NestedParent parent = nested.get(fullName.substring(0, dot));
            if (parent != null) {
                if (matches == null) {
                    matches = new ArrayList<>(2);
                }
                matches.add(parent);
            }
        }
        if (matches == null) {
            return null;
        }
        if (requiredCollectionPath != null) {
            boolean anyInRequired = false;
            for (NestedParent match : matches) {
                if (requiredCollectionPath.equals(match.collectionPath())) {
                    anyInRequired = true;
                    break;
                }
            }
            if (anyInRequired == false) {
                return null;
            }
        }
        if (matches.size() > 1) {
            matches.sort(Comparator.comparing(NestedParent::firstIndex));
        }
        NestedParent first = matches.getFirst();
        String firstPath = first.collectionPath();
        String conflict = first.conflict();
        boolean aggregatable = first.aggregatable();
        for (int i = 1; i < matches.size(); i++) {
            NestedParent next = matches.get(i);
            aggregatable &= next.aggregatable();
            if (conflict == null) {
                if (firstPath.equals(next.collectionPath()) == false) {
                    conflict = Strings.format(
                        "its nested path is [%s] in [%s] but [%s] in [%s]",
                        firstPath,
                        first.firstIndex(),
                        next.collectionPath(),
                        next.firstIndex()
                    );
                } else if (next.conflict() != null) {
                    conflict = next.conflict();
                }
            }
        }
        String leafName = fullName.substring(fullName.lastIndexOf('.') + 1);
        EsField leaf = keywordKey(leafName, aggregatable);
        return new NestedScopeField(leafName, DataType.KEYWORD, Map.of(), firstPath, NestedScopeField.Kind.VALUE, conflict, leaf);
    }

    private static KeywordEsField keywordKey(String leafName, boolean aggregatable) {
        return new KeywordEsField(leafName, Map.of(), aggregatable, Short.MAX_VALUE, false, false, EsField.TimeSeriesFieldType.NONE, false);
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }
        if (obj instanceof FlattenedParents other) {
            return totalIndices == other.totalIndices
                && trackUnmapped == other.trackUnmapped
                && ordinary.equals(other.ordinary)
                && nested.equals(other.nested)
                && unsupportedFields.equals(other.unsupportedFields);
        }
        return false;
    }

    @Override
    public int hashCode() {
        return Objects.hash(totalIndices, trackUnmapped, ordinary, nested, unsupportedFields);
    }
}
