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
import org.elasticsearch.index.mapper.DocCountFieldMapper;
import org.elasticsearch.index.mapper.IdFieldMapper;
import org.elasticsearch.indices.IndicesModule;
import org.elasticsearch.xpack.esql.common.Failure;
import org.elasticsearch.xpack.esql.common.Failures;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.MetadataAttribute;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.into.IntoDestinationMapping.Dynamic;
import org.elasticsearch.xpack.esql.into.IntoDestinationMapping.MappedField;
import org.elasticsearch.xpack.esql.parser.ParserUtils;
import org.elasticsearch.xpack.esql.plan.logical.Into;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static java.util.Map.entry;
import static org.elasticsearch.xpack.esql.common.Failure.fail;
import static org.elasticsearch.xpack.esql.type.EsqlDataTypeConverter.dateTimeToString;

/**
 * Checks the columns {@code INTO} writes against the destination's mapping while the query is planned, so that a query
 * whose rows the destination could never take, or would take only by silently losing data, fails before it writes
 * anything. Planning errors are not row refusals, so {@code keep_going} does not apply to them.
 * <p>
 * Pairs whose outcome depends on the value, such as a {@code long} column into an {@code integer} field, are left to the
 * destination at runtime. The outcome of a pair is keyed on the {@link IntoValueKind} the writer sends, since that wire
 * value is all the mapper ever sees, and refined by the column's {@link DataType} only where that changes the answer.
 * <p>
 * The compatibility table is a policy more than a transcript of the mapper. A pair is {@link Outcome#INCOMPATIBLE} only when
 * the mapper refuses every value, and {@link Outcome#LOSSY} only when the mapper accepts the values but loses data that an
 * explicit cast keeps; the lossy pairs are decided by reasoning about ES|QL's types rather than read off the mapper. Notably a
 * {@code long} into a {@code double} field is lossy, since above 2^53 it loses its low bits and {@code TO_DOUBLE} makes that
 * explicit, while a {@code long} into a {@code float} field is accepted, as ES|QL has no narrower floating point type to
 * cast to. A mapping type the check does not know, such as one a plugin adds, is left to the mapper at runtime.
 * <p>
 * Information disclosure: the failures and warnings reveal whether the destination exists, whether it is a data stream, the
 * names and types of its fields, its {@code dynamic} settings and the mapping of the template that would create it. This
 * check must therefore run only after write access to the destination has been authorized, which
 * {@code EsqlSession#authorizeIntoDestinations} does before the analyzer runs.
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
        /** Types that parse an object, such as metrics, histograms and ranges, and so take a {@code SOURCE} column and nothing else. */
        OBJECT_VALUED,
        /** Types that no document can set, such as a field alias. */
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
        entry("ip_range", Family.IP_RANGE),
        entry("aggregate_metric_double", Family.OBJECT_VALUED),
        entry("histogram", Family.OBJECT_VALUED),
        entry("exponential_histogram", Family.OBJECT_VALUED),
        entry("tdigest", Family.OBJECT_VALUED),
        entry("date_range", Family.OBJECT_VALUED),
        entry("long_range", Family.OBJECT_VALUED),
        entry("integer_range", Family.OBJECT_VALUED),
        entry("float_range", Family.OBJECT_VALUED),
        entry("double_range", Family.OBJECT_VALUED),
        entry("alias", Family.UNWRITABLE),
        entry("sparse_vector", Family.OBJECT_VALUED),
        entry("rank_features", Family.OBJECT_VALUED),
        entry("percolator", Family.OBJECT_VALUED)
    );

    /**
     * The names of metadata fields, other than {@code _id}, which names the document. Both the mapper's built-in names, which a
     * document cannot set, and ES|QL's metadata attributes are included, so {@code _source}, {@code _index} and {@code _score} are.
     * {@code _doc_count} is excluded because a document does set it.
     */
    private static final Set<String> METADATA_COLUMNS = Stream.concat(
        IndicesModule.getBuiltInMetadataFields().stream(),
        MetadataAttribute.ATTRIBUTES_MAP.keySet().stream()
    )
        .filter(name -> name.equals(DocCountFieldMapper.NAME) == false && name.equals(IdFieldMapper.NAME) == false)
        .collect(Collectors.toUnmodifiableSet());

    /** Whether {@code name} is a metadata column, which INTO drops from the rows it writes. */
    public static boolean isMetadataColumn(String name) {
        return METADATA_COLUMNS.contains(name);
    }

    /** A field name that ES|QL parses without quoting. */
    private static final Pattern PLAIN_IDENTIFIER = Pattern.compile("[A-Za-z_@][A-Za-z0-9_]*(\\.[A-Za-z_@][A-Za-z0-9_]*)*");

    /** A fixed instant to render the way the writer renders a datetime, to try against a custom {@code format}. */
    private static final long SAMPLE_EPOCH_MILLIS = 1768480496789L;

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
        Attribute timestamp = into.child()
            .output()
            .stream()
            .filter(column -> column.name().equals(DataStreamTimestampFieldMapper.DEFAULT_PATH))
            .findFirst()
            .orElse(null);
        if (timestamp != null && holdsOnlyNulls(timestamp) == false) {
            return;
        }
        // Failures are deduplicated by node, so this one is attached to a node of its own rather than to the command.
        Attribute at = new ReferenceAttribute(into.source(), DataStreamTimestampFieldMapper.DEFAULT_PATH, DataType.DATETIME);
        failures.add(
            fail(
                at,
                "INTO destination [{}] is a data stream and needs a [{}] column" + (timestamp != null ? " that is not null" : ""),
                into.destination(),
                DataStreamTimestampFieldMapper.DEFAULT_PATH
            )
        );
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
     * Adds to {@code failures} what makes {@code mapping} unable to take {@code column}, or to {@code unindexed} the name of a
     * column that {@code mapping} does not map and will not index. It never throws. The first of these decides: the {@code _id}
     * column, a column of nulls, a type that cannot be written, a disabled object, a mapped field, a multi-field, an object, a
     * runtime field, a sub-field of a leaf, and last a field the mapping does not know, which its {@code dynamic} decides.
     */
    private static void checkColumn(
        Into into,
        Attribute column,
        IntoDestinationMapping mapping,
        Failures failures,
        List<String> unindexed
    ) {
        // Failures are deduplicated by node, so each column's failure is attached to a copy of the column located at the INTO
        // command: columns have distinct names, so their failures never collapse into one another.
        Attribute at = column.withLocation(into.source());
        String name = column.name();
        DataType type = column.dataType();
        if (IdFieldMapper.NAME.equals(name)) {
            // It names the document and is not a field of it. Into checks its type.
            return;
        }
        if (DocCountFieldMapper.NAME.equals(name)) {
            // A built-in field that the mapper accepts whatever the mapping says, so the mapping never lists it.
            return;
        }
        if (holdsOnlyNulls(column)) {
            return;
        }
        if (IntoValueKind.forType(type) == null) {
            failures.add(fail(at, "INTO cannot write column [{}] of type [{}]", name, type.typeName()));
            return;
        }
        if (mapping.isInDisabledObject(name)) {
            // A disabled object keeps what it is given in _source without parsing it, so it takes any value.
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
        if (mapping.isRuntimeField(name)) {
            // A runtime field is computed at search time, and a document may carry a value for it whatever the dynamic setting.
            return;
        }
        for (String parent = IntoDestinationMapping.parentOf(name); parent != null && parent.isEmpty() == false; parent =
            IntoDestinationMapping.parentOf(parent)) {
            MappedField leaf = mapping.field(parent);
            if (leaf == null || mapping.hasSubobjects(parent) == false) {
                // Without subobjects a leaf and a leaf below its dotted name can coexist.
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
        checkUnmapped(into, at, name, mapping.dynamicFor(name), failures, unindexed);
    }

    private static void checkMappedField(Into into, Attribute at, Attribute column, MappedField field, Failures failures) {
        Compatibility compatibility = compatibility(column.dataType(), field);
        switch (compatibility.outcome()) {
            case OK, RUNTIME -> checkDateFormat(into, at, column, field, failures);
            case LOSSY -> failures.add(
                cannotWriteToField(
                    into,
                    at,
                    column,
                    field,
                    " without losing data; use {}({}) to convert it explicitly",
                    compatibility.cast(),
                    identifier(column.name())
                )
            );
            case INCOMPATIBLE -> failures.add(cannotWriteToField(into, at, column, field, ""));
        }
    }

    /** A failure to write {@code column} to {@code field}, whose {@code detail} formats {@code detailArgs} after what they share. */
    private static Failure cannotWriteToField(
        Into into,
        Attribute at,
        Attribute column,
        MappedField field,
        String detail,
        Object... detailArgs
    ) {
        Object[] args = Stream.concat(
            Stream.of(column.name(), column.dataType().typeName(), column.name(), field.type(), into.destination()),
            Stream.of(detailArgs)
        ).toArray();
        return fail(at, "INTO cannot write column [{}] of type [{}] to field [{}] of type [{}] in [{}]" + detail, args);
    }

    /** {@code name} as ES|QL needs it written to refer to the column. */
    private static String identifier(String name) {
        return PLAIN_IDENTIFIER.matcher(name).matches() ? name : ParserUtils.quoteIdString(name);
    }

    /**
     * A datetime column is written as ISO 8601 with three fractional digits, whatever the value, so a field with a custom
     * {@code format} that cannot parse that rejects every value. A nanos column is written with as many fractional digits as the
     * value needs, and the other columns are strings, so which values a format parses depends on the values, which is left to the
     * destination.
     */
    private static void checkDateFormat(Into into, Attribute at, Attribute column, MappedField field, Failures failures) {
        Object format = field.params().get("format");
        if (format == null) {
            return;
        }
        if (column.dataType() != DataType.DATETIME) {
            return;
        }
        String sample = dateTimeToString(SAMPLE_EPOCH_MILLIS);
        try {
            DateFormatter.forPattern(format.toString()).parse(sample);
        } catch (IllegalArgumentException e) {
            failures.add(
                cannotWriteToField(
                    into,
                    at,
                    column,
                    field,
                    ": its format [{}] cannot parse dates written as [{}]{}",
                    format,
                    sample,
                    epochHint(column, format.toString())
                )
            );
        }
    }

    /** For a field whose format reads numbers, how to write the column as one: the destination takes a number there. */
    private static String epochHint(Attribute column, String format) {
        String name = identifier(column.name());
        boolean millis = format.contains("epoch_millis");
        boolean seconds = format.contains("epoch_second");
        if (millis == false && seconds == false) {
            return "";
        }
        String asMillis = "TO_LONG(" + name + ")";
        return millis
            ? "; use " + asMillis + " to write it as epoch milliseconds"
            : "; use " + asMillis + " / 1000 to write it as epoch seconds";
    }

    private static void checkUnmapped(Into into, Attribute at, String name, Dynamic dynamic, Failures failures, List<String> unindexed) {
        switch (dynamic) {
            case STRICT -> failures.add(
                fail(
                    at,
                    "INTO cannot write column [{}]: [{}] does not map it and its mapping is [dynamic: strict]",
                    name,
                    into.destination()
                )
            );
            case FALSE -> unindexed.add(name);
            case TRUE, RUNTIME, FLATTENED -> {
                // The destination adds a mapping for the column on its first write, or stores it in its flattened field.
            }
        }
    }

    /**
     * Whether a string can never become a number in {@code field}: a numeric field parses a string only when it coerces, unless
     * it ignores the values that it cannot parse, which it then drops.
     */
    private static boolean neverParsesStrings(Family family, MappedField field) {
        return switch (family) {
            case LONG, INTEGER, SMALL_INTEGER, UNSIGNED_LONG, DOUBLE, FLOAT, HALF_FLOAT -> isFalse(field.params().get("coerce"))
                && isTrue(field.params().get("ignore_malformed")) == false;
            case KEYWORD, TEXT, CONSTANT_KEYWORD, BOOLEAN, DATE, DATE_NANOS, IP, VERSION, GEO_POINT, GEO_SHAPE, POINT, SHAPE, DENSE_VECTOR,
                FLATTENED, BINARY, COMPLETION, IP_RANGE, OBJECT_VALUED, UNWRITABLE -> false;
        };
    }

    private static boolean isFalse(Object setting) {
        return Boolean.FALSE.equals(setting) || "false".equals(setting);
    }

    private static boolean isTrue(Object setting) {
        return Boolean.TRUE.equals(setting) || "true".equals(setting);
    }

    /**
     * The outcome of writing a column of {@code type} into {@code field}. {@code type} must be writable. A field that ignores
     * malformed values accepts a value it cannot parse, so such a pair is left to the destination.
     */
    static Compatibility compatibility(DataType type, MappedField field) {
        Compatibility compatibility = compatibilityIfMalformedValuesFail(type, field);
        boolean ignoresMalformed = isTrue(field.params().get("ignore_malformed")) && IntoValueKind.of(type) != IntoValueKind.SOURCE;
        return ignoresMalformed && compatibility.outcome() == Outcome.INCOMPATIBLE ? Compatibility.RUNTIME : compatibility;
    }

    private static Compatibility compatibilityIfMalformedValuesFail(DataType type, MappedField field) {
        IntoValueKind kind = IntoValueKind.of(type);
        Family family = FAMILIES.get(field.type());
        if (family != null && (kind == IntoValueKind.KEYWORD || type == DataType.VERSION) && neverParsesStrings(family, field)) {
            return Compatibility.INCOMPATIBLE;
        }
        if (family == null) {
            // A type this check does not know, such as a plugin's, may take any of the values, so the mapper decides.
            return Compatibility.RUNTIME;
        }
        return switch (family) {
            case KEYWORD, TEXT -> kind == IntoValueKind.SOURCE ? Compatibility.INCOMPATIBLE : Compatibility.OK;
            // The field takes only its constant, which any scalar might render to.
            case CONSTANT_KEYWORD -> kind == IntoValueKind.SOURCE ? Compatibility.INCOMPATIBLE : Compatibility.RUNTIME;
            case LONG -> switch (kind) {
                case INT, LONG -> Compatibility.OK;
                case UNSIGNED_LONG, KEYWORD -> Compatibility.RUNTIME;
                case DOUBLE -> Compatibility.lossy("TO_LONG");
                // A vector is written as an array of numbers, which the field may take.
                case DENSE_VECTOR -> Compatibility.RUNTIME;
                case STRINGIFIED -> numberFromFormatted(type);
                case BOOLEAN, SOURCE -> Compatibility.INCOMPATIBLE;
            };
            case INTEGER -> switch (kind) {
                case INT -> Compatibility.OK;
                case LONG, UNSIGNED_LONG, KEYWORD -> Compatibility.RUNTIME;
                case DOUBLE -> Compatibility.lossy("TO_INTEGER");
                // A vector is written as an array of numbers, which the field may take.
                case DENSE_VECTOR -> Compatibility.RUNTIME;
                case STRINGIFIED -> numberFromFormatted(type);
                case BOOLEAN, SOURCE -> Compatibility.INCOMPATIBLE;
            };
            case SMALL_INTEGER -> switch (kind) {
                case INT, LONG, UNSIGNED_LONG, KEYWORD -> Compatibility.RUNTIME;
                case DOUBLE -> Compatibility.lossy("TO_INTEGER");
                // A vector is written as an array of numbers, which the field may take.
                case DENSE_VECTOR -> Compatibility.RUNTIME;
                case STRINGIFIED -> numberFromFormatted(type);
                case BOOLEAN, SOURCE -> Compatibility.INCOMPATIBLE;
            };
            case UNSIGNED_LONG -> switch (kind) {
                case UNSIGNED_LONG -> Compatibility.OK;
                // The mapper refuses a fractional double rather than truncating it.
                case INT, LONG, DOUBLE, KEYWORD -> Compatibility.RUNTIME;
                // A vector is written as an array of numbers, which the field may take.
                case DENSE_VECTOR -> Compatibility.RUNTIME;
                case STRINGIFIED -> numberFromFormatted(type);
                case BOOLEAN, SOURCE -> Compatibility.INCOMPATIBLE;
            };
            case DOUBLE -> switch (kind) {
                case INT, DOUBLE, DENSE_VECTOR -> Compatibility.OK;
                case KEYWORD -> Compatibility.RUNTIME;
                // Above 2^53 a long loses its low bits as a double.
                case LONG, UNSIGNED_LONG -> Compatibility.lossy("TO_DOUBLE");
                case STRINGIFIED -> numberFromFormatted(type);
                case BOOLEAN, SOURCE -> Compatibility.INCOMPATIBLE;
            };
            // ES|QL has no narrower floating point type to cast to, so the narrowing is the user's choice of mapping.
            case FLOAT -> switch (kind) {
                case INT, LONG, UNSIGNED_LONG, DOUBLE, DENSE_VECTOR -> Compatibility.OK;
                case KEYWORD -> Compatibility.RUNTIME;
                case STRINGIFIED -> numberFromFormatted(type);
                case BOOLEAN, SOURCE -> Compatibility.INCOMPATIBLE;
            };
            // A half_float refuses values above 65504.
            case HALF_FLOAT -> switch (kind) {
                case INT, LONG, UNSIGNED_LONG, DOUBLE, DENSE_VECTOR, KEYWORD -> Compatibility.RUNTIME;
                case STRINGIFIED -> numberFromFormatted(type);
                case BOOLEAN, SOURCE -> Compatibility.INCOMPATIBLE;
            };
            case BOOLEAN -> switch (kind) {
                case BOOLEAN -> Compatibility.OK;
                case KEYWORD -> Compatibility.RUNTIME;
                case INT, LONG, UNSIGNED_LONG, DOUBLE, DENSE_VECTOR, SOURCE, STRINGIFIED -> Compatibility.INCOMPATIBLE;
            };
            // A number is read as epoch milliseconds, or as the field's numeric format, and which numbers are valid is up to it.
            case DATE -> switch (kind) {
                case KEYWORD, INT, LONG, UNSIGNED_LONG, DOUBLE, DENSE_VECTOR -> Compatibility.RUNTIME;
                case STRINGIFIED -> type == DataType.DATE_NANOS
                    ? Compatibility.lossy("TO_DATETIME")
                    : parsedFrom(type, Set.of(DataType.DATETIME), Set.of());
                case BOOLEAN, SOURCE -> Compatibility.INCOMPATIBLE;
            };
            case DATE_NANOS -> switch (kind) {
                case KEYWORD, INT, LONG, UNSIGNED_LONG, DOUBLE, DENSE_VECTOR -> Compatibility.RUNTIME;
                // date_nanos covers only 1970 to 2262.
                case STRINGIFIED -> parsedFrom(type, Set.of(DataType.DATE_NANOS), Set.of(DataType.DATETIME));
                case BOOLEAN, SOURCE -> Compatibility.INCOMPATIBLE;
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
            case GEO_POINT -> isNumeric(kind)
                ? Compatibility.RUNTIME
                : stringTarget(
                    kind,
                    parsedFrom(type, Set.of(DataType.GEO_POINT, DataType.GEOHASH, DataType.GEOHEX), Set.of(DataType.CARTESIAN_POINT))
                );
            case GEO_SHAPE -> stringTarget(
                kind,
                parsedFrom(type, Set.of(DataType.GEO_POINT, DataType.GEO_SHAPE), Set.of(DataType.CARTESIAN_POINT, DataType.CARTESIAN_SHAPE))
            );
            case POINT -> isNumeric(kind)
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
            // The number of dimensions must match, and a string must be a base64 encoded vector. A multi-valued numeric column is
            // written as the array of numbers that the field reads.
            case DENSE_VECTOR -> switch (kind) {
                case INT, LONG, UNSIGNED_LONG, DOUBLE, DENSE_VECTOR, KEYWORD -> Compatibility.RUNTIME;
                case BOOLEAN, SOURCE, STRINGIFIED -> Compatibility.INCOMPATIBLE;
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
            // The object of a SOURCE column is what these fields parse, and the members decide. Nothing else is an object.
            case OBJECT_VALUED -> kind == IntoValueKind.SOURCE ? Compatibility.RUNTIME : Compatibility.INCOMPATIBLE;
            case UNWRITABLE -> Compatibility.INCOMPATIBLE;
        };
    }

    /** Of the formatted types only a version can look like a number, such as {@code 1.2}, and which values do is up to the values. */
    private static Compatibility numberFromFormatted(DataType type) {
        return type == DataType.VERSION ? Compatibility.RUNTIME : Compatibility.INCOMPATIBLE;
    }

    /** Whether a column of {@code kind} is written as a number, or as an array of numbers when it is multi-valued. */
    private static boolean isNumeric(IntoValueKind kind) {
        return switch (kind) {
            case INT, LONG, UNSIGNED_LONG, DOUBLE, DENSE_VECTOR -> true;
            case BOOLEAN, KEYWORD, SOURCE, STRINGIFIED -> false;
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
