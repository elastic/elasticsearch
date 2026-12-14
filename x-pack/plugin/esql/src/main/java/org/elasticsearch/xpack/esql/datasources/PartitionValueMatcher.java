/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.automaton.ByteRunAutomaton;
import org.elasticsearch.common.lucene.BytesRefs;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.core.InvalidArgumentException;
import org.elasticsearch.xpack.esql.core.expression.predicate.regex.WildcardPattern;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.PartitionFilterHintExtractor.Operator;
import org.elasticsearch.xpack.esql.datasources.PartitionFilterHintExtractor.PartitionFilterHint;
import org.elasticsearch.xpack.esql.datasources.spi.DeclaredTypeCoercions;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.AutomataMatch;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * The one comparison of a storage value against a filter literal, shared by the layers that prune by it:
 * {@link FileSplitProvider} (files) and the listing walk in {@code GlobExpander} (folders, and {@code _file.*}
 * columns). A folder or file skipped at listing time is unrecoverable downstream, so where the layers cannot be
 * proven to agree, the walk must not prune. Sharing this comparator removes one source of divergence, but the
 * literal may still differ between the layers: the analyzer implicitly casts string literals for some column types
 * (boolean among them), so the read layer compares a cast value where a pre-resolution hint still holds the raw
 * string. The kind guard bridges this gap: a hint whose literal's kind (number/boolean/text) differs from the
 * typed value's is undecidable, never an exclusion. Evaluation is three-valued, and "cannot decide" (a null value,
 * a kind mismatch) always means keep. {@link #matchesFolders} answers for folders; {@link #matches} is what the
 * {@code _file.*} arms call.
 */
public final class PartitionValueMatcher {

    private PartitionValueMatcher() {}

    /**
     * Which folders of one {@code key=value} listing level a set of hints keeps, by typed value ({@code values} are
     * the decoded folder values of one key across the level, {@code null} for the NULL partition).
     *
     * <p>The read layer types a column over the FINAL glob-matched files, which the walk cannot know yet: a sibling
     * like {@code month=abc/} holding only non-matching files widens the level's type to keyword while contributing
     * nothing to the final list. So a folder is dropped only when a hint excludes it under BOTH the level-wide
     * typing and the value's own typing in isolation — {@code month == 6} keeps {@code month=06} (integer 6
     * matches) yet prunes {@code month=abc} (excluded either way). Keeping too much is always safe.
     */
    public static boolean[] matchesFolders(List<String> values, List<PartitionFilterHint> hints) {
        return matchesFolders(values, hints, null);
    }

    /**
     * {@link #matchesFolders(List, List)} for a column whose type the dataset may declare. A {@code declared} type is
     * the read layer's type whatever the siblings hold, so a folder is typed under it alone; a value it cannot hold
     * reads null and is kept, like the NULL partition.
     * <p>
     * An {@linkplain PartitionFilterHint#identityBind identity} hint compares the physical file column. A declared
     * {@code double} governs the virtual column only when it is not that file value: an integer the double rounds,
     * or a fractional token a parquet {@code FLOAT} would widen differently ({@code (double) 0.1f} is greater than
     * {@code 0.1d}, so {@code reading > 0.1} must not drop {@code code=0.1}).
     */
    public static boolean[] matchesFolders(List<String> values, List<PartitionFilterHint> hints, @Nullable DataType declared) {
        DataType levelType = declared != null ? declared : HivePartitionDetector.inferType(values);
        boolean[] keep = new boolean[values.size()];
        for (int i = 0; i < values.size(); i++) {
            String raw = values.get(i);
            keep[i] = true;
            if (raw == null) {
                continue; // a NULL partition compares unknown against every hint — never pruned
            }
            Object levelTyped = PartitionMetadata.under(raw, levelType);
            DataType aloneType = declared != null ? declared : HivePartitionDetector.inferType(List.of(raw));
            Object aloneTyped = aloneType == levelType ? levelTyped : HivePartitionDetector.castValue(raw, aloneType);
            boolean lossyDouble = declared == DataType.DOUBLE && identityHolds(raw) == false;
            for (PartitionFilterHint hint : hints) {
                if (hint.identityBind() && lossyDouble) {
                    continue;
                }
                if (excludes(levelTyped, hint) && (aloneType == levelType || excludes(aloneTyped, hint))) {
                    keep[i] = false;
                    break;
                }
            }
        }
        return keep;
    }

    /**
     * Whether {@code raw} is the declared double. An integral token the double rounds onto a neighbour is not:
     * that neighbour is not the file long. A fractional token is that double, so the virtual column compares as
     * one. The double's exact value decides the integral case. Its shortest decimal form does not, because past
     * 2^53 that form can name a different integer ({@code 36028797018963970} prints back as itself while the
     * double is {@code 36028797018963968}). Identity binds use {@link #identityHolds}: a file column may be a
     * narrower float.
     */
    static boolean doubleHolds(@Nullable String raw) {
        if (raw == null) {
            return false;
        }
        Object cast;
        try {
            cast = HivePartitionDetector.castValue(raw, DataType.DOUBLE);
        } catch (RuntimeException e) {
            return false;
        }
        if (cast instanceof Double d && Double.isFinite(d)) {
            try {
                BigDecimal text = plainDecimal(raw.trim());
                if (text.compareTo(new BigDecimal(d)) == 0) {
                    return true;
                }
                return integral(text) == false;
            } catch (NumberFormatException e) {
                return false;
            }
        }
        return false;
    }

    /**
     * Whether a declared double of {@code raw} may stand in for the bound file column. The column may be a parquet
     * {@code FLOAT}, which is read by widening, not by parsing the folder text. {@code 0.1} is the double, but
     * {@code (double) 0.1f} is greater, so the bind must stay unknown: listing does not know which width the file
     * used. A token is safe only when that widening equals the double (a float column and a double column then
     * compare the same) and {@link #doubleHolds} says the double did not round an integer onto a neighbour.
     */
    static boolean identityHolds(@Nullable String raw) {
        if (doubleHolds(raw) == false) {
            return false;
        }
        try {
            float widened = Float.parseFloat(raw.trim());
            if (Float.isFinite(widened) == false) {
                return false;
            }
            Object cast = HivePartitionDetector.castValue(raw, DataType.DOUBLE);
            return cast instanceof Double d && (double) widened == d;
        } catch (NumberFormatException e) {
            return false;
        }
    }

    /** Whether {@code value} is a whole number, so {@code 1.0} and {@code 1e1} are and {@code 0.1} is not. */
    private static boolean integral(BigDecimal value) {
        return value.stripTrailingZeros().scale() <= 0;
    }

    /** {@code raw} as an exact decimal, including a plain {@code e} exponent {@link BigDecimal} does not parse. */
    private static BigDecimal plainDecimal(String text) {
        int e = text.indexOf('e');
        if (e < 0) {
            e = text.indexOf('E');
        }
        if (e < 0) {
            return new BigDecimal(text);
        }
        return new BigDecimal(text.substring(0, e)).scaleByPowerOfTen(Integer.parseInt(text.substring(e + 1).trim()));
    }

    /**
     * Whether one decoded folder value survives {@code hints} when typed alone, or as {@code declared}. {@code null} (the Hive NULL
     * partition) and an undecidable comparison are kept. Sibling folders are not consulted: the flat listing
     * decides per file, so a discovery cap counts only files that remain. Level-wide typing stays with
     * {@link #matchesFolders}, which the walk can afford because it already buffered the directory.
     */
    public static boolean keepsIsolated(@Nullable String raw, List<PartitionFilterHint> hints, @Nullable DataType declared) {
        if (raw == null || hints.isEmpty()) {
            return true;
        }
        return matchesFolders(List.of(raw), hints, declared)[0];
    }

    /** Whether {@code hint} definitively excludes this typed value; unknown is not exclusion. */
    private static boolean excludes(Object typed, PartitionFilterHint hint) {
        Boolean matches = matches(typed, hint);
        return matches != null && matches == false;
    }

    /**
     * Whether a typed value satisfies one hint, three-valued: {@code null} (a null value, a malformed hint, or a
     * literal whose kind differs from the value's) means the caller must not prune. The kind guard is what keeps a
     * raw string hint from disagreeing with the read layer's implicitly-cast literal: {@code WHERE flag IN ("True",
     * "false")} reaches the walk as text against a boolean-typed folder value, and text-vs-boolean must be "cannot
     * decide", not {@code "true".equals("True")}. {@code LIKE} is undecidable here so the folder walk does not
     * recompile an automaton per value; listing uses {@link #matchesLike} with a once-compiled run. Mirrors
     * {@link FileSplitProvider#evaluateFilter} for the kinds it can decide.
     */
    @Nullable
    public static Boolean matches(@Nullable Object partitionValue, PartitionFilterHint hint) {
        if (partitionValue == null || hint.values().isEmpty()) {
            return null;
        }
        Kind valueKind = kindOf(partitionValue);
        if (valueKind == Kind.OTHER) {
            return null;
        }
        if (hint.operator() == PartitionFilterHintExtractor.Operator.IN) {
            // compareEquals equates the zeros where the engine's IN does not, so a true here only keeps more than the
            // engine needs. That is safe because the extractor emits no hint under NOT; a negated IN hint would need
            // the unknown answer FileSplitProvider gives an opposite-sign zero pair.
            boolean undecidable = false;
            for (Object candidate : hint.values()) {
                if (candidate == null || kindOf(candidate) != valueKind) {
                    undecidable = true;
                    continue;
                }
                if (compareEquals(partitionValue, candidate)) {
                    return true;
                }
            }
            return undecidable ? null : false;
        }
        Object literal = hint.values().get(0);
        if (literal == null || kindOf(literal) != valueKind) {
            return null;
        }
        return switch (hint.operator()) {
            case EQUALS -> compareEquals(partitionValue, literal);
            case NOT_EQUALS -> compareEquals(partitionValue, literal) == false;
            case GREATER_THAN -> compareValues(partitionValue, literal) > 0;
            case GREATER_THAN_OR_EQUAL -> compareValues(partitionValue, literal) >= 0;
            case LESS_THAN -> compareValues(partitionValue, literal) < 0;
            case LESS_THAN_OR_EQUAL -> compareValues(partitionValue, literal) <= 0;
            // File listing compiles LIKE once in FileMetadataFilter. Folder walk must not recompile per value.
            case LIKE -> null;
            case RANGE -> null; // FolderRangePredicate tests each branch; a folder is not a single bound.
            case IN -> null; // handled above
        };
    }

    /**
     * Case-sensitive {@code LIKE} against {@code partitionValue}, using the same automaton as the row
     * filter. {@code compiled} is the listing-scoped automaton when the caller compiled once; {@code null}
     * compiles here. A pattern that cannot be compiled is undecidable — keep — never a silent drop.
     */
    @Nullable
    public static Boolean matchesLike(Object partitionValue, Object patternLiteral, @Nullable ByteRunAutomaton compiled) {
        if (partitionValue == null || patternLiteral == null) {
            return null;
        }
        if (kindOf(partitionValue) != Kind.TEXT || kindOf(patternLiteral) != Kind.TEXT) {
            return null;
        }
        ByteRunAutomaton run = compiled != null ? compiled : compileLike(patternLiteral);
        if (run == null) {
            return null;
        }
        BytesRef input = partitionValue instanceof BytesRef bytesRef ? bytesRef : new BytesRef(stringOf(partitionValue));
        return AutomataMatch.matches(input, run);
    }

    /**
     * UTF-8 automaton for a {@link Operator#LIKE} hint, or {@code null} when the pattern cannot be
     * compiled. The listing compiles once per hint and reuses the result for every file.
     */
    @Nullable
    public static ByteRunAutomaton compileLike(PartitionFilterHint hint) {
        if (hint.operator() != Operator.LIKE || hint.values().isEmpty() || hint.values().get(0) == null) {
            return null;
        }
        return compileLike(hint.values().get(0));
    }

    @Nullable
    private static ByteRunAutomaton compileLike(Object patternLiteral) {
        if (kindOf(patternLiteral) != Kind.TEXT) {
            return null;
        }
        try {
            return AutomataMatch.compile(new WildcardPattern(stringOf(patternLiteral)).createAutomaton(false));
        } catch (InvalidArgumentException | IllegalArgumentException e) {
            return null;
        }
    }

    /** The comparison classes a folder value or hint literal can belong to; only equal kinds are comparable. */
    private enum Kind {
        NUMBER,
        BOOLEAN,
        TEXT,
        OTHER
    }

    private static Kind kindOf(Object value) {
        if (value instanceof Number) {
            return Kind.NUMBER;
        }
        if (value instanceof Boolean) {
            return Kind.BOOLEAN;
        }
        if (value instanceof String || value instanceof BytesRef) {
            return Kind.TEXT;
        }
        return Kind.OTHER;
    }

    /**
     * The partition key a {@code key=value} folder name binds — {@code null} when not partition-shaped. Shares
     * {@link HivePartitionDetector#segmentKey}'s grammar, on which the walk's soundness depends. Reserved keys
     * surface under their renamed form ({@link ReservedPartitionNames}), the name a query's filter refers to.
     */
    @Nullable
    public static String folderKey(String folderName) {
        String key = HivePartitionDetector.segmentKey(folderName);
        return key == null ? null : ReservedPartitionNames.surface(key);
    }

    /**
     * The decoded value of a {@code key=value} folder name — {@code null} for the NULL-partition sentinel. Only
     * meaningful when {@link #folderKey} accepted the name.
     */
    @Nullable
    public static String folderValue(String folderName) {
        return HivePartitionDetector.segmentValue(folderName);
    }

    /**
     * First-wins {@code key=value} bindings of directory segments. Same skip-if-already-bound fill as
     * {@link HivePartitionDetector#fillPartitions}; keys use {@link #folderKey}, including reserved-name
     * surfacing. Never binds a deeper repeated key.
     */
    public static Map<String, String> pathBindings(String path) {
        LinkedHashMap<String, String> into = new LinkedHashMap<>();
        for (String segment : HivePartitionDetector.directorySegments(path)) {
            String key = folderKey(segment);
            if (key == null || into.containsKey(key)) {
                continue;
            }
            into.put(key, folderValue(segment));
        }
        return into;
    }

    /** The hints naming {@code column}. */
    public static List<PartitionFilterHint> hintsFor(String column, List<PartitionFilterHint> hints) {
        List<PartitionFilterHint> matching = new ArrayList<>();
        for (PartitionFilterHint hint : hints) {
            if (hint.columnName().equals(column)) {
                matching.add(hint);
            }
        }
        return matching;
    }

    /**
     * String form of a partition value or filter literal. Keyword partition values arrive as Java {@code String}
     * (from {@code HivePartitionDetector.castValue}) while an ES|QL keyword literal is a Lucene {@code BytesRef}
     * whose {@code toString()} is a hex dump — so a raw {@code toString()} comparison of the two never matches.
     * {@link BytesRefs#toString(Object)} UTF8-decodes a {@code BytesRef} and falls back to {@code toString()}
     * otherwise, so both sides normalize to the same text before any string compare or numeric parse.
     */
    private static String stringOf(Object value) {
        return BytesRefs.toString(value);
    }

    static boolean compareEquals(Object a, Object b) {
        if (a == null || b == null) {
            return false;
        }
        if (a instanceof Number na && b instanceof Number nb) {
            return compareNumbers(na, nb) == 0;
        }
        return stringOf(a).equals(stringOf(b));
    }

    /**
     * Three-valued equality for the split matcher. A kind mismatch or {@link Kind#OTHER} (an
     * {@link java.time.Instant} from a date column) is unknown — keep — rather than string-comparing
     * {@code Instant.toString()} to a keyword folder. {@link #compareEquals} stays two-valued;
     * {@link #matches} kind-guards before calling it.
     */
    @Nullable
    static Boolean equalIfComparable(Object a, Object b) {
        Kind ka = kindOf(a);
        Kind kb = kindOf(b);
        if (ka != kb || ka == Kind.OTHER) {
            return null;
        }
        return compareEquals(a, b);
    }

    /**
     * Ordered comparison for the split matcher. A kind mismatch or {@link Kind#OTHER} (an {@link java.time.Instant}
     * from a date column, for example) is undecidable — keep the file — rather than ordering {@code Instant.toString()}
     * against a keyword folder. {@link #compareValues} itself still coerces number-vs-text for callers that already
     * know both sides are comparable.
     */
    @Nullable
    static Integer orderedCompare(Object a, Object b) {
        Kind ka = kindOf(a);
        Kind kb = kindOf(b);
        if (ka != kb || ka == Kind.OTHER) {
            return null;
        }
        return compareValues(a, b);
    }

    static int compareValues(Object a, Object b) {
        if (a == null || b == null) {
            throw new IllegalArgumentException("Cannot compare null partition values");
        }
        if (a instanceof Number na && b instanceof Number nb) {
            return compareNumbers(na, nb);
        }
        // Coerce mixed Number/text cases: a partition value may be stored as "2024" (String) while the literal from
        // the filter is Integer 2024, or vice versa. Only when exactly one side is already a Number — two text values
        // are compared as text, so a KEYWORD partition never has "0123" and "123" collapse into the same value.
        if (a instanceof Number na) {
            Number nb = parseNumber(stringOf(b));
            return nb != null ? compareNumbers(na, nb) : keywordCompare(a, b);
        }
        if (b instanceof Number nb) {
            Number na = parseNumber(stringOf(a));
            return na != null ? compareNumbers(na, nb) : keywordCompare(a, b);
        }
        return keywordCompare(a, b);
    }

    /**
     * Orders two numeric values. Integral types are compared as {@code long}, never as {@code double}: above
     * 2^53 a {@code double} cannot separate adjacent longs, so an epoch-micros or snowflake-id partition value
     * would compare <em>equal</em> to its neighbour. That is not a rounding nit — it makes the matcher return a
     * confident {@code false} for {@code ts != <adjacent>} and prune a file whose every row matches the filter.
     */
    private static int compareNumbers(Number a, Number b) {
        if (isIntegral(a) && isIntegral(b)) {
            return Long.compare(a.longValue(), b.longValue());
        }
        double da = a.doubleValue();
        double db = b.doubleValue();
        // The query's own evaluators compare primitives, where IEEE 754 equates -0.0 and 0.0; Double.compare orders
        // -0.0 first. The matcher answers for files it drops unread, so it must agree with the evaluator or a file
        // whose every row matches is pruned. NaN, the other place the two disagree, cannot arrive: the partition
        // detector's parseDouble rejects it and types that column as a keyword. IN is the one evaluator that orders
        // doubles with Double.compare instead; FileSplitProvider leaves an IN over opposite-sign zeros unknown.
        if (da == 0.0 && db == 0.0) {
            return 0;
        }
        return Double.compare(da, db);
    }

    private static boolean isIntegral(Number n) {
        return n instanceof Long || n instanceof Integer || n instanceof Short || n instanceof Byte;
    }

    /** The text parsed as a number, or {@code null} if it is not numeric. */
    private static Number parseNumber(String text) {
        if (DeclaredTypeCoercions.isPlainNumberText(text) == false) {
            return null;
        }
        try {
            return Long.valueOf(text);
        } catch (NumberFormatException notALong) {
            try {
                return Double.valueOf(text);
            } catch (NumberFormatException notANumber) {
                return null;
            }
        }
    }

    /**
     * Orders two non-numeric values the way ES|QL orders keywords: by UTF-8 bytes, which is code-point order.
     * {@link String#compareTo} would order by UTF-16 code units instead, and the two disagree whenever one side is a
     * supplementary-plane character (a folder named {@code region=<emoji>}) and the other sits in {@code U+E000..U+FFFF}
     * — the surrogate compares low, the engine compares it high, and a range predicate would prune a matching file.
     */
    private static int keywordCompare(Object a, Object b) {
        return new BytesRef(stringOf(a)).compareTo(new BytesRef(stringOf(b)));
    }
}
