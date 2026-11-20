/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.into;

import org.elasticsearch.common.time.DateFormatter;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.mapper.DataStreamTimestampFieldMapper;
import org.elasticsearch.index.mapper.IdFieldMapper;
import org.elasticsearch.xpack.esql.common.Failures;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.MetadataAttribute;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.into.IntoDestinationMapping.Dynamic;
import org.elasticsearch.xpack.esql.into.IntoDestinationMapping.MappedField;
import org.elasticsearch.xpack.esql.plan.logical.Into;

import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;

import static java.util.Map.entry;
import static org.elasticsearch.xpack.esql.common.Failure.fail;
import static org.elasticsearch.xpack.esql.type.EsqlDataTypeConverter.dateTimeToString;
import static org.elasticsearch.xpack.esql.type.EsqlDataTypeConverter.nanoTimeToString;

/**
 * Checks the columns {@code INTO} writes against the destination's mapping while the query is planned, so that a query
 * whose rows the destination could never take, or would take only by silently losing data, fails before it writes
 * anything. Planning errors are not row refusals, so {@code keep_going} does not apply to them.
 * <p>
 * Pairs whose outcome depends on the value, such as a {@code long} column into an {@code integer} field, are left to the
 * destination at runtime. The outcome of a pair is keyed on the {@link IntoValueKind} the writer sends, since that wire
 * value is all the mapper ever sees, and refined by the column's {@link DataType} only where that changes the answer.
 */
public final class IntoMappingCheck {
    private IntoMappingCheck() {}

    /** How a column of some type fares in a field of some mapping type. */
    public enum Outcome {
        /** Every value is written. */
        OK,
        /** Allowed at planning, but the destination may refuse some values. */
        RUNTIME,
        /** Rejected at planning: the destination would take the values but lose data that an explicit cast keeps. */
        LOSSY,
        /** Rejected at planning: the destination can never take the values. */
        INCOMPATIBLE
    }

    /**
     * The {@link Outcome} of a pair and, for a {@link Outcome#LOSSY} one, the ES|QL function that converts the column first.
     */
    public record Compatibility(Outcome outcome, @Nullable String cast) {
        static final Compatibility OK = new Compatibility(Outcome.OK, null);
        static final Compatibility RUNTIME = new Compatibility(Outcome.RUNTIME, null);
        static final Compatibility INCOMPATIBLE = new Compatibility(Outcome.INCOMPATIBLE, null);

        static Compatibility lossy(String cast) {
            return new Compatibility(Outcome.LOSSY, cast);
        }

        boolean rejected() {
            return outcome == Outcome.LOSSY || outcome == Outcome.INCOMPATIBLE;
        }
    }

    /** Mapping types grouped by how they parse the values {@code INTO} sends. */
    private enum Family {
        KEYWORD,
        CONSTANT_KEYWORD,
        TEXT,
        LONG,
        INTEGER,
        SMALL_INTEGER,
        UNSIGNED_LONG,
        DOUBLE,
        FLOAT,
        HALF_FLOAT,
        BOOLEAN,
        DATE,
        DATE_NANOS,
        IP,
        VERSION,
        GEO_POINT,
        GEO_SHAPE,
        POINT,
        SHAPE,
        DENSE_VECTOR,
        FLATTENED,
        BINARY,
        COMPLETION,
        IP_RANGE,
        /** Types that take only structured values, such as metrics, histograms and ranges, and types nothing can write. */
        UNWRITABLE
    }

    private static final Map<String, Family> FAMILIES = Map.ofEntries(
        entry("keyword", Family.KEYWORD),
        entry("wildcard", Family.KEYWORD),
        entry("constant_keyword", Family.CONSTANT_KEYWORD),
        entry("text", Family.TEXT),
        entry("match_only_text", Family.TEXT),
        entry("semantic_text", Family.TEXT),
        entry("annotated_text", Family.TEXT),
        entry("search_as_you_type", Family.TEXT),
        entry("long", Family.LONG),
        entry("integer", Family.INTEGER),
        entry("short", Family.SMALL_INTEGER),
        entry("byte", Family.SMALL_INTEGER),
        entry("unsigned_long", Family.UNSIGNED_LONG),
        entry("double", Family.DOUBLE),
        entry("float", Family.FLOAT),
        entry("scaled_float", Family.FLOAT),
        entry("half_float", Family.HALF_FLOAT),
        entry("boolean", Family.BOOLEAN),
        entry("date", Family.DATE),
        entry("date_nanos", Family.DATE_NANOS),
        entry("ip", Family.IP),
        entry("version", Family.VERSION),
        entry("geo_point", Family.GEO_POINT),
        entry("geo_shape", Family.GEO_SHAPE),
        entry("point", Family.POINT),
        entry("shape", Family.SHAPE),
        entry("dense_vector", Family.DENSE_VECTOR),
        entry("flattened", Family.FLATTENED),
        entry("binary", Family.BINARY),
        entry("completion", Family.COMPLETION),
        entry("ip_range", Family.IP_RANGE)
    );

    /** A fixed instant to render the way the writer renders dates, to try against a custom {@code format}. */
    private static final long SAMPLE_EPOCH_MILLIS = 1768480496789L;
    private static final long SAMPLE_EPOCH_NANOS = SAMPLE_EPOCH_MILLIS * 1_000_000L + 123_456L;

    /**
     * Adds a failure to {@code failures} for each column of {@code into} that {@code mapping} rejects, and a warning for each
     * column that {@code mapping} will keep only in {@code _source}.
     */
    public static void check(Into into, IntoDestinationMapping mapping, Failures failures, Consumer<String> warnings) {
        boolean hasTimestamp = false;
        for (Attribute column : into.child().output()) {
            hasTimestamp |= column.name().equals(DataStreamTimestampFieldMapper.DEFAULT_PATH);
            checkColumn(into, column, mapping, failures, warnings);
        }
        if (mapping.dataStream() && hasTimestamp == false) {
            failures.add(
                fail(
                    into,
                    "INTO destination [{}] is a data stream and needs a [{}] column",
                    into.destination(),
                    DataStreamTimestampFieldMapper.DEFAULT_PATH
                )
            );
        }
    }

    private static void checkColumn(
        Into into,
        Attribute column,
        IntoDestinationMapping mapping,
        Failures failures,
        Consumer<String> warnings
    ) {
        // Failures are deduplicated per node, so each column's failure is attached to the column, located at the INTO command.
        Attribute at = column.withLocation(into.source());
        String name = column.name();
        DataType type = column.dataType();
        if (IdFieldMapper.NAME.equals(name)) {
            // It names the document and is not a field of it. Into checks its type.
            return;
        }
        if (MetadataAttribute.isSupported(name)) {
            failures.add(fail(at, "INTO cannot write metadata column [{}]; DROP or RENAME it", name));
            return;
        }
        if (type == DataType.NULL || type == DataType.UNSUPPORTED) {
            // Such a column holds only nulls, which the writer omits, so the destination never sees it.
            return;
        }
        if (IntoValueKind.forType(type) == null) {
            failures.add(fail(at, "INTO cannot write column [{}] of type [{}]", name, type.typeName()));
            return;
        }
        MappedField field = mapping.field(name);
        if (field != null) {
            checkMappedField(into, at, column, field, failures);
            return;
        }
        if (mapping.isMultiField(name)) {
            String parent = IntoDestinationMapping.parentOf(name);
            failures.add(
                fail(
                    at,
                    "INTO cannot write column [{}]: it is a multi-field of [{}] in [{}], which derives it from [{}]; DROP it",
                    name,
                    parent,
                    into.destination(),
                    parent
                )
            );
            return;
        }
        if (mapping.isObject(name)) {
            if (IntoValueKind.forType(type) != IntoValueKind.SOURCE) {
                failures.add(
                    fail(
                        at,
                        "INTO cannot write column [{}] of type [{}] to object field [{}] in [{}]",
                        name,
                        type.typeName(),
                        name,
                        into.destination()
                    )
                );
            }
            return;
        }
        for (String parent = IntoDestinationMapping.parentOf(name); parent != null && parent.isEmpty() == false; parent =
            IntoDestinationMapping.parentOf(parent)) {
            MappedField leaf = mapping.field(parent);
            if (leaf == null) {
                continue;
            }
            if (Family.FLATTENED != FAMILIES.get(leaf.type())) {
                failures.add(
                    fail(
                        at,
                        "INTO cannot write column [{}]: field [{}] of type [{}] in [{}] cannot hold sub-fields",
                        name,
                        parent,
                        leaf.type(),
                        into.destination()
                    )
                );
            }
            // A flattened field takes any key below it.
            return;
        }
        checkUnmapped(into, at, name, mapping.dynamicFor(name), failures, warnings);
    }

    private static void checkMappedField(Into into, Attribute at, Attribute column, MappedField field, Failures failures) {
        Compatibility compatibility = compatibility(column.dataType(), field);
        String name = column.name();
        String typeName = column.dataType().typeName();
        switch (compatibility.outcome()) {
            case OK, RUNTIME -> checkDateFormat(into, at, column, field, failures);
            case LOSSY -> failures.add(
                fail(
                    at,
                    "INTO cannot write column [{}] of type [{}] to field [{}] of type [{}] in [{}] without losing data;"
                        + " use {}({}) to convert it explicitly",
                    name,
                    typeName,
                    name,
                    field.type(),
                    into.destination(),
                    compatibility.cast(),
                    name
                )
            );
            case INCOMPATIBLE -> failures.add(
                fail(
                    at,
                    "INTO cannot write column [{}] of type [{}] to field [{}] of type [{}] in [{}]",
                    name,
                    typeName,
                    name,
                    field.type(),
                    into.destination()
                )
            );
        }
    }

    /**
     * A date column is written formatted as ISO 8601, so a field with a custom {@code format} must be able to parse that.
     * Other columns are strings whose value decides, which is left to the destination.
     */
    private static void checkDateFormat(Into into, Attribute at, Attribute column, MappedField field, Failures failures) {
        Object format = field.params().get("format");
        if (format == null) {
            return;
        }
        String sample;
        if (column.dataType() == DataType.DATETIME) {
            sample = dateTimeToString(SAMPLE_EPOCH_MILLIS);
        } else if (column.dataType() == DataType.DATE_NANOS) {
            sample = nanoTimeToString(SAMPLE_EPOCH_NANOS);
        } else {
            return;
        }
        try {
            DateFormatter.forPattern(format.toString()).parse(sample);
        } catch (IllegalArgumentException e) {
            failures.add(
                fail(
                    at,
                    "INTO cannot write column [{}] of type [{}] to field [{}] of type [{}] in [{}]: its format [{}] cannot parse"
                        + " dates written as [{}]",
                    column.name(),
                    column.dataType().typeName(),
                    column.name(),
                    field.type(),
                    into.destination(),
                    format,
                    sample
                )
            );
        }
    }

    private static void checkUnmapped(Into into, Attribute at, String name, Dynamic dynamic, Failures failures, Consumer<String> warnings) {
        switch (dynamic) {
            case STRICT -> failures.add(
                fail(
                    at,
                    "INTO cannot write column [{}]: [{}] does not map it and its mapping is [dynamic: strict]",
                    name,
                    into.destination()
                )
            );
            case FALSE -> warnings.accept(
                "INTO column [" + name + "] is not mapped in [" + into.destination() + "] and will be stored in _source only"
            );
            case TRUE, RUNTIME -> {
                // The destination adds a mapping for the column on its first write.
            }
        }
    }

    /** The outcome of writing a column of {@code type} into {@code field}. {@code type} must be writable. */
    static Compatibility compatibility(DataType type, MappedField field) {
        IntoValueKind kind = IntoValueKind.of(type);
        Family family = FAMILIES.getOrDefault(field.type(), Family.UNWRITABLE);
        return switch (family) {
            case KEYWORD, TEXT -> kind == IntoValueKind.SOURCE ? Compatibility.INCOMPATIBLE : Compatibility.OK;
            // The field takes only its constant, which any scalar might render to.
            case CONSTANT_KEYWORD -> kind == IntoValueKind.SOURCE ? Compatibility.INCOMPATIBLE : Compatibility.RUNTIME;
            case LONG -> switch (kind) {
                case INT, LONG -> Compatibility.OK;
                case UNSIGNED_LONG, KEYWORD -> Compatibility.RUNTIME;
                case DOUBLE -> Compatibility.lossy("TO_LONG");
                case DENSE_VECTOR, BOOLEAN, SOURCE, STRINGIFIED -> Compatibility.INCOMPATIBLE;
            };
            case INTEGER -> switch (kind) {
                case INT -> Compatibility.OK;
                case LONG, UNSIGNED_LONG, KEYWORD -> Compatibility.RUNTIME;
                case DOUBLE -> Compatibility.lossy("TO_INTEGER");
                case DENSE_VECTOR, BOOLEAN, SOURCE, STRINGIFIED -> Compatibility.INCOMPATIBLE;
            };
            case SMALL_INTEGER -> switch (kind) {
                case INT, LONG, UNSIGNED_LONG, KEYWORD -> Compatibility.RUNTIME;
                case DOUBLE -> Compatibility.lossy("TO_INTEGER");
                case DENSE_VECTOR, BOOLEAN, SOURCE, STRINGIFIED -> Compatibility.INCOMPATIBLE;
            };
            case UNSIGNED_LONG -> switch (kind) {
                case UNSIGNED_LONG -> Compatibility.OK;
                case INT, LONG, KEYWORD -> Compatibility.RUNTIME;
                case DOUBLE -> Compatibility.lossy("TO_UNSIGNED_LONG");
                case DENSE_VECTOR, BOOLEAN, SOURCE, STRINGIFIED -> Compatibility.INCOMPATIBLE;
            };
            case DOUBLE -> switch (kind) {
                case INT, DOUBLE, DENSE_VECTOR -> Compatibility.OK;
                case KEYWORD -> Compatibility.RUNTIME;
                // Above 2^53 a long loses its low bits as a double.
                case LONG, UNSIGNED_LONG -> Compatibility.lossy("TO_DOUBLE");
                case BOOLEAN, SOURCE, STRINGIFIED -> Compatibility.INCOMPATIBLE;
            };
            // ES|QL has no narrower floating point type to cast to, so the narrowing is the user's choice of mapping.
            case FLOAT -> switch (kind) {
                case INT, LONG, UNSIGNED_LONG, DOUBLE, DENSE_VECTOR -> Compatibility.OK;
                case KEYWORD -> Compatibility.RUNTIME;
                case BOOLEAN, SOURCE, STRINGIFIED -> Compatibility.INCOMPATIBLE;
            };
            // A half_float refuses values above 65504.
            case HALF_FLOAT -> switch (kind) {
                case INT, LONG, UNSIGNED_LONG, DOUBLE, DENSE_VECTOR, KEYWORD -> Compatibility.RUNTIME;
                case BOOLEAN, SOURCE, STRINGIFIED -> Compatibility.INCOMPATIBLE;
            };
            case BOOLEAN -> switch (kind) {
                case BOOLEAN -> Compatibility.OK;
                case KEYWORD -> Compatibility.RUNTIME;
                case INT, LONG, UNSIGNED_LONG, DOUBLE, DENSE_VECTOR, SOURCE, STRINGIFIED -> Compatibility.INCOMPATIBLE;
            };
            // A number is read as epoch milliseconds, which is ambiguous for a column that holds something else.
            case DATE -> switch (kind) {
                case KEYWORD -> Compatibility.RUNTIME;
                case STRINGIFIED -> type == DataType.DATE_NANOS
                    ? Compatibility.lossy("TO_DATETIME")
                    : parsedFrom(type, Set.of(DataType.DATETIME), Set.of());
                case INT, LONG, UNSIGNED_LONG, DOUBLE, DENSE_VECTOR, BOOLEAN, SOURCE -> Compatibility.INCOMPATIBLE;
            };
            case DATE_NANOS -> switch (kind) {
                case KEYWORD -> Compatibility.RUNTIME;
                // date_nanos covers only 1970 to 2262.
                case STRINGIFIED -> parsedFrom(type, Set.of(DataType.DATE_NANOS), Set.of(DataType.DATETIME));
                case INT, LONG, UNSIGNED_LONG, DOUBLE, DENSE_VECTOR, BOOLEAN, SOURCE -> Compatibility.INCOMPATIBLE;
            };
            case IP -> stringTarget(kind, parsedFrom(type, Set.of(DataType.IP), Set.of()));
            // A version field keeps a string that is not a valid version as is, so only very large numbers are refused.
            case VERSION -> switch (kind) {
                case KEYWORD, BOOLEAN, STRINGIFIED -> Compatibility.OK;
                case INT, LONG, UNSIGNED_LONG, DOUBLE, DENSE_VECTOR -> Compatibility.RUNTIME;
                case SOURCE -> Compatibility.INCOMPATIBLE;
            };
            // A geo_point also parses a geohash, and an array of numbers as [lon, lat] or [lon, lat, z].
            // Cartesian coordinates may be out of the latitude and longitude range.
            case GEO_POINT -> kind == IntoValueKind.DENSE_VECTOR
                ? Compatibility.RUNTIME
                : stringTarget(
                    kind,
                    parsedFrom(type, Set.of(DataType.GEO_POINT, DataType.GEOHASH, DataType.GEOHEX), Set.of(DataType.CARTESIAN_POINT))
                );
            case GEO_SHAPE -> stringTarget(
                kind,
                parsedFrom(type, Set.of(DataType.GEO_POINT, DataType.GEO_SHAPE), Set.of(DataType.CARTESIAN_POINT, DataType.CARTESIAN_SHAPE))
            );
            case POINT -> kind == IntoValueKind.DENSE_VECTOR
                ? Compatibility.RUNTIME
                : stringTarget(kind, parsedFrom(type, Set.of(DataType.GEO_POINT, DataType.CARTESIAN_POINT), Set.of()));
            case SHAPE -> stringTarget(
                kind,
                parsedFrom(
                    type,
                    Set.of(DataType.GEO_POINT, DataType.GEO_SHAPE, DataType.CARTESIAN_POINT, DataType.CARTESIAN_SHAPE),
                    Set.of()
                )
            );
            // The number of dimensions must match, and a string must be a base64 encoded vector.
            case DENSE_VECTOR -> switch (kind) {
                case DENSE_VECTOR, KEYWORD -> Compatibility.RUNTIME;
                case INT, LONG, UNSIGNED_LONG, DOUBLE, BOOLEAN, SOURCE, STRINGIFIED -> Compatibility.INCOMPATIBLE;
            };
            case FLATTENED -> kind == IntoValueKind.SOURCE ? Compatibility.OK : Compatibility.INCOMPATIBLE;
            // A binary field without doc values or store keeps any value without parsing it; otherwise it must be base64.
            case BINARY -> kind == IntoValueKind.SOURCE ? Compatibility.INCOMPATIBLE : Compatibility.RUNTIME;
            case COMPLETION -> switch (kind) {
                case KEYWORD, STRINGIFIED -> Compatibility.OK;
                case INT, LONG, UNSIGNED_LONG, DOUBLE, DENSE_VECTOR, BOOLEAN, SOURCE -> Compatibility.INCOMPATIBLE;
            };
            // An ip_range parses a CIDR string.
            case IP_RANGE -> kind == IntoValueKind.KEYWORD ? Compatibility.RUNTIME : Compatibility.INCOMPATIBLE;
            case UNWRITABLE -> Compatibility.INCOMPATIBLE;
        };
    }

    /** The outcome of a formatted column in a field that parses strings in {@code always} formats, and {@code sometimes}. */
    private static Compatibility parsedFrom(DataType type, Set<DataType> always, Set<DataType> sometimes) {
        if (always.contains(type)) {
            return Compatibility.OK;
        }
        return sometimes.contains(type) ? Compatibility.RUNTIME : Compatibility.INCOMPATIBLE;
    }

    /**
     * A field that parses strings: a plain string may parse, and a formatted column is decided by {@code stringified},
     * since its format parses either always or never. Anything else is never a valid value.
     */
    private static Compatibility stringTarget(IntoValueKind kind, Compatibility stringified) {
        return switch (kind) {
            case KEYWORD -> Compatibility.RUNTIME;
            case STRINGIFIED -> stringified;
            case INT, LONG, UNSIGNED_LONG, DOUBLE, DENSE_VECTOR, BOOLEAN, SOURCE -> Compatibility.INCOMPATIBLE;
        };
    }
}
