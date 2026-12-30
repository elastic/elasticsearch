/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.into;

import org.elasticsearch.index.mapper.DocCountFieldMapper;
import org.elasticsearch.index.mapper.IdFieldMapper;
import org.elasticsearch.indices.IndicesModule;
import org.elasticsearch.xpack.esql.common.Failures;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.MetadataAttribute;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.into.IntoDestinationMapping.DynamicScope;
import org.elasticsearch.xpack.esql.plan.logical.Into;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;

import static org.elasticsearch.xpack.esql.common.Failure.fail;

/**
 * Checks the columns {@code INTO} writes against the destination's mapping while the query is planned, so that a query that
 * could never be written fails before it writes anything. Planning errors are not row refusals, so {@code keep_going} does
 * not apply to them.
 * <p>
 * Only what is certain without knowing how a mapper parses its values is checked: a column that an object with
 * {@code dynamic: strict} (the root included) does not map, and a column that is not an object written to an object. Whether a
 * value fits its field, or a data stream gets its timestamp, is left to the destination.
 */
public final class IntoMappingCheck {
    private IntoMappingCheck() {}

    private static final Set<String> DROPPED_METADATA_COLUMNS = droppedMetadataColumns();

    private static Set<String> droppedMetadataColumns() {
        Set<String> names = new HashSet<>(IndicesModule.getBuiltInMetadataFields());
        names.addAll(MetadataAttribute.ATTRIBUTES_MAP.keySet());
        // _id names the document and _doc_count is a built-in field, so both are written
        names.remove(IdFieldMapper.NAME);
        names.remove(DocCountFieldMapper.NAME);
        return Set.copyOf(names);
    }

    public static boolean isMetadataColumn(String name) {
        return DROPPED_METADATA_COLUMNS.contains(name);
    }

    /**
     * Adds a failure to {@code failures} for each column of {@code into} that {@code mapping} rejects, and one warning for the
     * columns that {@code mapping} does not map and leaves out of the fields it indexes.
     */
    public static void check(Into into, IntoDestinationMapping mapping, Failures failures, Consumer<String> warnings) {
        check(into, into.child().output(), mapping, failures, warnings);
    }

    /**
     * As {@link #check(Into, IntoDestinationMapping, Failures, Consumer)}, for {@code columns} only: the columns that {@code into}
     * writes and that were not checked yet, such as those that the plan got after it was analyzed.
     */
    public static void check(
        Into into,
        List<Attribute> columns,
        IntoDestinationMapping mapping,
        Failures failures,
        Consumer<String> warnings
    ) {
        // The columns that are left out, by the object whose dynamic: false leaves them out
        Map<String, List<String>> unindexed = new LinkedHashMap<>();
        for (Attribute column : columns) {
            checkColumn(into, column, mapping, failures, unindexed);
        }
        unindexed.forEach((object, unmapped) -> warnings.accept(unindexedWarning(into, object, unmapped)));
    }

    /** Such a column holds only nulls, which the writer omits, so the destination never sees it. */
    private static boolean holdsOnlyNulls(Attribute column) {
        return column.dataType() == DataType.NULL || column.dataType() == DataType.UNSUPPORTED || column.isAlwaysNull();
    }

    private static String unindexedWarning(Into into, String object, List<String> columns) {
        String subject = columns.size() == 1 ? "column [" + columns.getFirst() + "] is" : "columns " + columns + " are";
        String owner = object.isEmpty() ? "[" + into.destination() + "]" : "the object [" + object + "]";
        return "INTO "
            + subject
            + " not mapped in ["
            + into.destination()
            + "] and will not be indexed, as "
            + owner
            + " is configured with [dynamic: false]";
    }

    /**
     * Adds to {@code failures} the column that an object with {@code dynamic: strict} does not map, or to {@code unindexed}
     * the name of one that an object with {@code dynamic: false} does not map and will not index.
     */
    private static void checkColumn(
        Into into,
        Attribute column,
        IntoDestinationMapping mapping,
        Failures failures,
        Map<String, List<String>> unindexed
    ) {
        String name = column.name();
        // _id names the document and _doc_count is a built-in field, so neither is a field of the mapping
        if (IdFieldMapper.NAME.equals(name) || DocCountFieldMapper.NAME.equals(name) || holdsOnlyNulls(column)) {
            return;
        }
        if (mapping.isObject(name)) {
            // An object takes an object: a SOURCE column, or one of a type that is written as an object, such as a geo_point into
            // the object that the destination mapped it as when it was first written
            if (PageToEscfBatch.writesObjects(column.dataType()) == false) {
                Attribute at = column.withLocation(into.source());
                failures.add(fail(at, CANNOT_WRITE_TO_OBJECT, name, column.dataType().typeName(), name, into.destination()));
            }
            return;
        }
        if (mapping.isMapped(name)) {
            return;
        }
        DynamicScope scope = mapping.dynamicFor(name);
        switch (scope.dynamic()) {
            case STRICT -> {
                // Failures are deduplicated by node, so a column's failure is attached to a copy located at the INTO command.
                Attribute at = column.withLocation(into.source());
                failures.add(
                    scope.object().isEmpty()
                        ? fail(at, STRICT_UNMAPPED_IN_ROOT, name, into.destination())
                        : fail(at, STRICT_UNMAPPED_IN_OBJECT, name, into.destination(), scope.object())
                );
            }
            case FALSE -> unindexed.computeIfAbsent(scope.object(), object -> new ArrayList<>()).add(name);
            case TRUE, RUNTIME, FLATTENED -> {
                // The destination adds a mapping for the column on its first write, or stores it in its flattened field.
            }
        }
    }

    private static final String CANNOT_WRITE_TO_OBJECT = "INTO cannot write column [{}] of type [{}] to object field [{}] in [{}]";
    private static final String STRICT_UNMAPPED_IN_ROOT =
        "INTO cannot write column [{}]: [{}] does not map it and its root object is [dynamic: strict]";
    private static final String STRICT_UNMAPPED_IN_OBJECT =
        "INTO cannot write column [{}]: [{}] does not map it and its object [{}] is [dynamic: strict]";
}
