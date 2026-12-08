/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.into;

import org.elasticsearch.index.mapper.DataStreamTimestampFieldMapper;
import org.elasticsearch.index.mapper.DocCountFieldMapper;
import org.elasticsearch.index.mapper.IdFieldMapper;
import org.elasticsearch.indices.IndicesModule;
import org.elasticsearch.xpack.esql.common.Failures;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.MetadataAttribute;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.into.IntoDestinationMapping.DynamicScope;
import org.elasticsearch.xpack.esql.plan.logical.Into;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.elasticsearch.xpack.esql.common.Failure.fail;

/**
 * Checks the columns {@code INTO} writes against the destination's mapping while the query is planned, so that a query that
 * could never be written fails before it writes anything. Planning errors are not row refusals, so {@code keep_going} does
 * not apply to them.
 * <p>
 * Only what is certain without knowing how a mapper parses its values is checked: a column that an object with
 * {@code dynamic: strict} (the root included) does not map, a column that is not an object written to an object, and the
 * timestamp of a data stream. Whether a value fits its field is left to the destination.
 */
public final class IntoMappingCheck {
    private IntoMappingCheck() {}

    private static final Set<String> DROPPED_METADATA_COLUMNS = Stream.concat(
        IndicesModule.getBuiltInMetadataFields().stream(),
        MetadataAttribute.ATTRIBUTES_MAP.keySet().stream()
    )
        .filter(name -> name.equals(DocCountFieldMapper.NAME) == false && name.equals(IdFieldMapper.NAME) == false)
        .collect(Collectors.toUnmodifiableSet());

    public static boolean isMetadataColumn(String name) {
        return DROPPED_METADATA_COLUMNS.contains(name);
    }

    /**
     * Adds a failure to {@code failures} for each column of {@code into} that {@code mapping} rejects, and one warning for the
     * columns that {@code mapping} does not map and leaves out of the fields it indexes.
     */
    public static void check(Into into, IntoDestinationMapping mapping, Failures failures, Consumer<String> warnings) {
        List<String> unindexed = new ArrayList<>();
        for (Attribute column : into.child().output()) {
            checkColumn(into, column, mapping, failures, unindexed);
        }
        if (unindexed.isEmpty() == false) {
            warnings.accept(unindexedWarning(into, unindexed));
        }
        if (mapping.dataStream()) {
            checkTimestamp(into, failures);
        }
    }

    /** A data stream rejects a document without a timestamp, and the writer leaves out a column of nulls. */
    private static void checkTimestamp(Into into, Failures failures) {
        Optional<Attribute> timestamp = into.child()
            .output()
            .stream()
            .filter(column -> column.name().equals(DataStreamTimestampFieldMapper.DEFAULT_PATH))
            .findFirst();
        if (timestamp.filter(column -> holdsOnlyNulls(column) == false).isPresent()) {
            return;
        }
        // Failures are deduplicated by node, so this one is attached to a node of its own rather than to the command.
        Attribute at = new ReferenceAttribute(into.source(), DataStreamTimestampFieldMapper.DEFAULT_PATH, DataType.DATETIME);
        String message = timestamp.isPresent() ? TIMESTAMP_IS_NULL : TIMESTAMP_IS_MISSING;
        failures.add(fail(at, message, into.destination(), DataStreamTimestampFieldMapper.DEFAULT_PATH));
    }

    /** Such a column holds only nulls, which the writer omits, so the destination never sees it. */
    private static boolean holdsOnlyNulls(Attribute column) {
        return column.dataType() == DataType.NULL || column.dataType() == DataType.UNSUPPORTED;
    }

    private static String unindexedWarning(Into into, List<String> columns) {
        String subject = columns.size() == 1 ? "column [" + columns.getFirst() + "] is" : "columns " + columns + " are";
        return "INTO " + subject + " not mapped in [" + into.destination() + "] and will not be indexed";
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
        List<String> unindexed
    ) {
        String name = column.name();
        // _id names the document and _doc_count is a built-in field, so neither is a field of the mapping
        if (IdFieldMapper.NAME.equals(name) || DocCountFieldMapper.NAME.equals(name) || holdsOnlyNulls(column)) {
            return;
        }
        if (column.dataType() != DataType.SOURCE && mapping.isObject(name)) {
            Attribute at = column.withLocation(into.source());
            failures.add(fail(at, CANNOT_WRITE_TO_OBJECT, name, column.dataType().typeName(), name, into.destination()));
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
            case FALSE -> unindexed.add(name);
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
    private static final String TIMESTAMP_IS_MISSING = "INTO destination [{}] is a data stream and needs a [{}] column";
    private static final String TIMESTAMP_IS_NULL = TIMESTAMP_IS_MISSING + " that is not null";
}
