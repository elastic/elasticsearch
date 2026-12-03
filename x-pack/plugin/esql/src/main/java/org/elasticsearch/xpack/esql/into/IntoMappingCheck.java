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
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Consumer;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static java.util.Map.entry;
import static org.elasticsearch.xpack.esql.common.Failure.fail;
import static org.elasticsearch.xpack.esql.into.IntoDestinationMapping.isExplicitlyFalse;
import static org.elasticsearch.xpack.esql.into.IntoDestinationMapping.isExplicitlyTrue;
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
 */
public final class IntoMappingCheck {
    private IntoMappingCheck() {}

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

    /** The {@link Outcome} of a pair and, for a {@link Outcome#LOSSY} one, the ES|QL function that converts the column first. */
    public record Compatibility(Outcome outcome, @Nullable String cast) {
        public Compatibility {
            if ((cast != null) != (outcome == Outcome.LOSSY)) {
                throw new IllegalArgumentException(
                    "A cast should only be given for a lossy outcome, but got [" + cast + "] for [" + outcome + "]"
                );
            }
        }

        static final Compatibility OK = new Compatibility(Outcome.OK, null);
        static final Compatibility RUNTIME = new Compatibility(Outcome.RUNTIME, null);
        static final Compatibility INCOMPATIBLE = new Compatibility(Outcome.INCOMPATIBLE, null);

        static Compatibility lossy(String cast) {
            return new Compatibility(Outcome.LOSSY, cast);
        }
    }

    /** Mapping types grouped by how they parse the values {@code INTO} sends. */
    private enum Family {
        KEYWORD("wildcard"),
        CONSTANT_KEYWORD,
        TEXT("match_only_text", "semantic_text", "annotated_text", "search_as_you_type"),
        LONG,
        INTEGER,
        SHORT("byte"),
        UNSIGNED_LONG,
        DOUBLE,
        FLOAT("scaled_float"),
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
        OBJECT_VALUED(
            "aggregate_metric_double",
            "histogram",
            "exponential_histogram",
            "tdigest",
            "date_range",
            "long_range",
            "integer_range",
            "float_range",
            "double_range",
            "sparse_vector",
            "rank_features",
            "percolator"
        ),
        /** A field alias, which no document can set. */
        ALIAS;

        private final List<String> mappingTypes;

        /** A family covers the mapping type named like it, and the {@code otherMappingTypes}. */
        Family(String... otherMappingTypes) {
            this.mappingTypes = Stream.concat(Stream.of(name().toLowerCase(Locale.ROOT)), Stream.of(otherMappingTypes)).toList();
        }
    }

    private static final Map<String, Family> FAMILIES = Arrays.stream(Family.values())
        .flatMap(family -> family.mappingTypes.stream().map(type -> entry(type, family)))
        .collect(Collectors.toUnmodifiableMap(Map.Entry::getKey, Map.Entry::getValue));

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
     * Adds to {@code failures} what makes {@code mapping} unable to take {@code column}, or to {@code unindexed} the name of a
     * column that {@code mapping} does not map and will not index.
     */
    private static void checkColumn(
        Into into,
        Attribute column,
        IntoDestinationMapping mapping,
        Failures failures,
        List<String> unindexed
    ) {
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
        // Failures are deduplicated by node, so each column's failure is attached to a copy of the column located at the INTO
        // command: columns have distinct names, so their failures never collapse into one another.
        Attribute at = column.withLocation(into.source());
        if (IntoValueKind.forType(type) == null) {
            failures.add(fail(at, CANNOT_WRITE_COLUMN, name, type.typeName()));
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
            failures.add(fail(at, MULTI_FIELD, name, parent, into.destination(), parent));
            return;
        }
        if (mapping.isObject(name)) {
            if (IntoValueKind.forType(type) != IntoValueKind.SOURCE) {
                failures.add(fail(at, CANNOT_WRITE_TO_OBJECT, name, type.typeName(), name, into.destination()));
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
                failures.add(fail(at, SUB_FIELD, name, parent, leaf.type(), into.destination()));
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
                cannotWriteToField(into, at, column, field, LOSSY_DETAIL, compatibility.cast(), identifier(column.name()))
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
        return fail(at, CANNOT_WRITE_TO_FIELD + detail, args);
    }

    private static final Pattern PLAIN_IDENTIFIER = Pattern.compile("[A-Za-z_@][A-Za-z0-9_]*(\\.[A-Za-z_@][A-Za-z0-9_]*)*");

    private static String identifier(String name) {
        return PLAIN_IDENTIFIER.matcher(name).matches() ? name : ParserUtils.quoteIdString(name);
    }

    /** A fixed instant to render the way the writer renders a datetime, to try against a custom {@code format}. */
    private static final long SAMPLE_EPOCH_MILLIS = 1768480496789L;

    /**
     * A datetime column is always written as an ISO 8601 string with three fractional digits, so a field whose custom
     * {@code format} cannot parse such a string rejects every value. For the other column types, which values the format
     * parses depends on the values, so that is left to the destination.
     */
    private static void checkDateFormat(Into into, Attribute at, Attribute column, MappedField field, Failures failures) {
        Object format = field.params().get("format");
        if (format == null || column.dataType() != DataType.DATETIME || ignoresMalformed(field)) {
            // A field that ignores malformed values accepts a date its format cannot parse, and drops it.
            return;
        }
        String sample = dateTimeToString(SAMPLE_EPOCH_MILLIS);
        try {
            DateFormatter.forPattern(format.toString()).parse(sample);
        } catch (IllegalArgumentException e) {
            failures.add(
                cannotWriteToField(into, at, column, field, DATE_FORMAT_DETAIL, format, sample, epochHint(column, format.toString()))
            );
        }
    }

    /** For a format that reads epoch numbers, the hint on how to write the column as a number. */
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
            case STRICT -> failures.add(fail(at, STRICT_UNMAPPED, name, into.destination()));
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
            case LONG, INTEGER, SHORT, DOUBLE, FLOAT, HALF_FLOAT -> isExplicitlyFalse(field.params().get("coerce"))
                && ignoresMalformed(field) == false;
            case KEYWORD, TEXT, CONSTANT_KEYWORD, BOOLEAN, DATE, DATE_NANOS, IP, VERSION, GEO_POINT, GEO_SHAPE, POINT, SHAPE, DENSE_VECTOR,
                UNSIGNED_LONG, FLATTENED, BINARY, COMPLETION, IP_RANGE, OBJECT_VALUED, ALIAS -> false;
        };
    }

    /**
     * Whether {@code field} drops a value it cannot parse. Only the types that parse a value have the parameter, which the index
     * may default.
     */
    private static boolean ignoresMalformed(MappedField field) {
        Family family = FAMILIES.get(field.type());
        boolean parses = switch (family) {
            case LONG, INTEGER, SHORT, UNSIGNED_LONG, DOUBLE, FLOAT, HALF_FLOAT, BOOLEAN, DATE, DATE_NANOS, IP, GEO_POINT, GEO_SHAPE, POINT,
                SHAPE -> true;
            case null -> false;
            case KEYWORD, TEXT, CONSTANT_KEYWORD, VERSION, DENSE_VECTOR, FLATTENED, BINARY, COMPLETION, IP_RANGE, OBJECT_VALUED, ALIAS ->
                false;
        };
        return parses && isExplicitlyTrue(field.params().get("ignore_malformed"));
    }

    /** A boolean field with no index, doc values or store has nothing to parse a scalar for, and leaves it in {@code _source}. */
    private static boolean keepsValuesWithoutParsing(MappedField field) {
        return FAMILIES.get(field.type()) == Family.BOOLEAN
            && isExplicitlyFalse(field.params().get("index"))
            && isExplicitlyFalse(field.params().get("doc_values"))
            && isExplicitlyTrue(field.params().get("store")) == false;
    }

    /**
     * The outcome of writing a column of {@code type} into {@code field}. {@code type} must be writable. A field that ignores
     * malformed values accepts a value it cannot parse, so such a pair is left to the destination.
     */
    static Compatibility compatibility(DataType type, MappedField field) {
        if (keepsValuesWithoutParsing(field)) {
            // An object is flattened into mapped sub-fields or left unread by the mapper, which only the destination knows
            return IntoValueKind.of(type) == IntoValueKind.SOURCE ? Compatibility.RUNTIME : Compatibility.OK;
        }
        Compatibility compatibility = compatibilityIfMalformedValuesFail(type, field);
        boolean dropsMalformed = ignoresMalformed(field) && IntoValueKind.of(type) != IntoValueKind.SOURCE;
        return dropsMalformed && compatibility.outcome() == Outcome.INCOMPATIBLE ? Compatibility.RUNTIME : compatibility;
    }

    private static Compatibility compatibilityIfMalformedValuesFail(DataType type, MappedField field) {
        Family family = FAMILIES.get(field.type());
        if (family == null) {
            // A type this check does not know, such as a plugin's, may take any of the values, so the mapper decides.
            return Compatibility.RUNTIME;
        }
        IntoValueKind kind = IntoValueKind.of(type);
        if ((kind == IntoValueKind.KEYWORD || type == DataType.VERSION) && neverParsesStrings(family, field)) {
            return Compatibility.INCOMPATIBLE;
        }
        return switch (family) {
            case KEYWORD, TEXT -> kind == IntoValueKind.SOURCE ? Compatibility.INCOMPATIBLE : Compatibility.OK;
            // The field takes only its constant, which any scalar might render to.
            case CONSTANT_KEYWORD -> kind == IntoValueKind.SOURCE ? Compatibility.INCOMPATIBLE : Compatibility.RUNTIME;
            case LONG -> switch (kind) {
                case INT, LONG -> Compatibility.OK;
                case UNSIGNED_LONG, KEYWORD -> Compatibility.RUNTIME;
                case DOUBLE -> Compatibility.lossy("TO_LONG");
                case DENSE_VECTOR, STRINGIFIED, BOOLEAN, SOURCE -> notANumber(kind, type);
            };
            case INTEGER -> switch (kind) {
                case INT -> Compatibility.OK;
                case LONG, UNSIGNED_LONG, KEYWORD -> Compatibility.RUNTIME;
                case DOUBLE -> Compatibility.lossy("TO_INTEGER");
                case DENSE_VECTOR, STRINGIFIED, BOOLEAN, SOURCE -> notANumber(kind, type);
            };
            case SHORT -> switch (kind) {
                case INT, LONG, UNSIGNED_LONG, KEYWORD -> Compatibility.RUNTIME;
                case DOUBLE -> Compatibility.lossy("TO_INTEGER");
                case DENSE_VECTOR, STRINGIFIED, BOOLEAN, SOURCE -> notANumber(kind, type);
            };
            case UNSIGNED_LONG -> switch (kind) {
                case UNSIGNED_LONG -> Compatibility.OK;
                // The mapper refuses a fractional double rather than truncating it.
                case INT, LONG, DOUBLE, KEYWORD -> Compatibility.RUNTIME;
                case DENSE_VECTOR, STRINGIFIED, BOOLEAN, SOURCE -> notANumber(kind, type);
            };
            case DOUBLE -> switch (kind) {
                case INT, DOUBLE, DENSE_VECTOR -> Compatibility.OK;
                case KEYWORD -> Compatibility.RUNTIME;
                // Above 2^53 a long loses its low bits as a double.
                case LONG, UNSIGNED_LONG -> Compatibility.lossy("TO_DOUBLE");
                case STRINGIFIED, BOOLEAN, SOURCE -> notANumber(kind, type);
            };
            // ES|QL has no narrower floating point type to cast to, so the narrowing is the user's choice of mapping.
            case FLOAT -> switch (kind) {
                case INT, LONG, UNSIGNED_LONG, DOUBLE, DENSE_VECTOR -> Compatibility.OK;
                case KEYWORD -> Compatibility.RUNTIME;
                case STRINGIFIED, BOOLEAN, SOURCE -> notANumber(kind, type);
            };
            // A half_float refuses values above 65504.
            case HALF_FLOAT -> switch (kind) {
                case INT, LONG, UNSIGNED_LONG, DOUBLE, DENSE_VECTOR, KEYWORD -> Compatibility.RUNTIME;
                case STRINGIFIED, BOOLEAN, SOURCE -> notANumber(kind, type);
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
                : stringOrObjectTarget(
                    kind,
                    parsedFrom(type, Set.of(DataType.GEO_POINT, DataType.GEOHASH, DataType.GEOHEX), Set.of(DataType.CARTESIAN_POINT))
                );
            case GEO_SHAPE -> stringOrObjectTarget(
                kind,
                parsedFrom(type, Set.of(DataType.GEO_POINT, DataType.GEO_SHAPE), Set.of(DataType.CARTESIAN_POINT, DataType.CARTESIAN_SHAPE))
            );
            case POINT -> isNumeric(kind)
                ? Compatibility.RUNTIME
                : stringOrObjectTarget(kind, parsedFrom(type, Set.of(DataType.GEO_POINT, DataType.CARTESIAN_POINT), Set.of()));
            case SHAPE -> stringOrObjectTarget(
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
            // A completion field also parses an object with its input, weight and contexts.
            case COMPLETION -> switch (kind) {
                case KEYWORD, STRINGIFIED -> Compatibility.OK;
                case SOURCE -> Compatibility.RUNTIME;
                case INT, LONG, UNSIGNED_LONG, DOUBLE, DENSE_VECTOR, BOOLEAN -> Compatibility.INCOMPATIBLE;
            };
            // An ip_range parses a CIDR string, or an object with its bounds.
            case IP_RANGE -> kind == IntoValueKind.KEYWORD || kind == IntoValueKind.SOURCE
                ? Compatibility.RUNTIME
                : Compatibility.INCOMPATIBLE;
            // The object of a SOURCE column is what these fields parse, and the members decide. Nothing else is an object.
            case OBJECT_VALUED -> kind == IntoValueKind.SOURCE ? Compatibility.RUNTIME : Compatibility.INCOMPATIBLE;
            case ALIAS -> Compatibility.INCOMPATIBLE;
        };
    }

    /**
     * The outcome of a column that is not a number in a numeric field. A vector is written as an array of numbers, which the field
     * may take, and so may a version such as {@code 1.2}, depending on its value. No other formatted type, boolean or object
     * can be a number.
     */
    private static Compatibility notANumber(IntoValueKind kind, DataType type) {
        return switch (kind) {
            case DENSE_VECTOR -> Compatibility.RUNTIME;
            case STRINGIFIED -> type == DataType.VERSION ? Compatibility.RUNTIME : Compatibility.INCOMPATIBLE;
            case BOOLEAN, SOURCE -> Compatibility.INCOMPATIBLE;
            case INT, LONG, UNSIGNED_LONG, DOUBLE, KEYWORD -> throw new IllegalArgumentException("[" + kind + "] is a number or a string");
        };
    }

    private static boolean isNumeric(IntoValueKind kind) {
        return switch (kind) {
            case INT, LONG, UNSIGNED_LONG, DOUBLE, DENSE_VECTOR -> true;
            case BOOLEAN, KEYWORD, SOURCE, STRINGIFIED -> false;
        };
    }

    private static Compatibility parsedFrom(DataType type, Set<DataType> always, Set<DataType> sometimes) {
        if (always.contains(type)) {
            return Compatibility.OK;
        }
        // A version keeps the string it was made from, which may be anything, such as 1 or 1.2.3.4.
        return sometimes.contains(type) || type == DataType.VERSION ? Compatibility.RUNTIME : Compatibility.INCOMPATIBLE;
    }

    /** Like {@link #stringTarget}, for a field that also parses an object, which is what a {@code SOURCE} column is. */
    private static Compatibility stringOrObjectTarget(IntoValueKind kind, Compatibility stringified) {
        return kind == IntoValueKind.SOURCE ? Compatibility.RUNTIME : stringTarget(kind, stringified);
    }

    private static Compatibility stringTarget(IntoValueKind kind, Compatibility stringified) {
        return switch (kind) {
            case KEYWORD -> Compatibility.RUNTIME;
            case STRINGIFIED -> stringified;
            case INT, LONG, UNSIGNED_LONG, DOUBLE, DENSE_VECTOR, BOOLEAN, SOURCE -> Compatibility.INCOMPATIBLE;
        };
    }

    private static final String CANNOT_WRITE_COLUMN = "INTO cannot write column [{}] of type [{}]";
    private static final String CANNOT_WRITE_TO_FIELD = CANNOT_WRITE_COLUMN + " to field [{}] of type [{}] in [{}]";
    private static final String CANNOT_WRITE_TO_OBJECT = CANNOT_WRITE_COLUMN + " to object field [{}] in [{}]";
    private static final String MULTI_FIELD = "INTO cannot write column [{}]: it is a multi-field of [{}] in [{}], which derives it from"
        + " [{}]; DROP it";
    private static final String SUB_FIELD = "INTO cannot write column [{}]: field [{}] of type [{}] in [{}] cannot hold sub-fields";
    private static final String STRICT_UNMAPPED =
        "INTO cannot write column [{}]: [{}] does not map it and its mapping is [dynamic: strict]";
    private static final String LOSSY_DETAIL = " without losing data; use {}({}) to convert it explicitly";
    private static final String DATE_FORMAT_DETAIL = ": its format [{}] cannot parse dates written as [{}]{}";
    private static final String TIMESTAMP_IS_MISSING = "INTO destination [{}] is a data stream and needs a [{}] column";
    private static final String TIMESTAMP_IS_NULL = TIMESTAMP_IS_MISSING + " that is not null";
}
