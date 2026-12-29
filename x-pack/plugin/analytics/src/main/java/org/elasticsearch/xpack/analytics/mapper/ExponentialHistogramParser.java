/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.analytics.mapper;

import org.elasticsearch.escf.EscfColumn;
import org.elasticsearch.escf.EscfColumnCursor;
import org.elasticsearch.escf.EscfLongArrayIterator;
import org.elasticsearch.escf.EscfNumbers;
import org.elasticsearch.exponentialhistogram.ExponentialHistogram;
import org.elasticsearch.exponentialhistogram.ExponentialHistogramXContent;
import org.elasticsearch.exponentialhistogram.ZeroBucket;
import org.elasticsearch.index.mapper.DocumentParsingException;
import org.elasticsearch.index.mapper.SubFieldPath;
import org.elasticsearch.sourcebatch.SourceValueType;
import org.elasticsearch.xcontent.ParseField;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentParser;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.function.ObjIntConsumer;
import java.util.stream.Collectors;

import static org.elasticsearch.common.xcontent.XContentParserUtils.ensureExpectedToken;

/**
 *
 * A Parser for the XContent representation of an ExponentialHistogram.
 * Implements the inverse of {@link ExponentialHistogramXContent#serialize(XContentBuilder, ExponentialHistogram)}.
 *
 * <p>Example for full exponential histogram JSON:
 * <pre><code>{
 *   "my_histo": {
 *     "scale": 12,
 *     "sum": 1234,
 *     "min": -123.456,
 *     "max": 456.456,
 *     "zero": {
 *       "threshold": 0.123456,
 *       "count": 42
 *     },
 *     "positive": {
 *       "indices": [-1000000, -10, 25, 26, 99999999],
 *       "counts": [1, 2, 3, 4, 5]
 *     },
 *     "negative": {
 *       "indices": [-123, 0, 12345],
 *       "counts": [20, 30, 40]
 *     }
 *    }
 * </code></pre>
 */
public class ExponentialHistogramParser {

    /**
     * Every leaf of a histogram object that {@link #parse} accepts, one path name per object. {@link #parse} takes no dotted
     * field names, so neither does {@link #parseColumns}: {@code [zero, count]} is a sub-field, {@code [zero.count]} is not.
     */
    private enum SubField {
        SCALE(ExponentialHistogramXContent.SCALE_FIELD),
        SUM(ExponentialHistogramXContent.SUM_FIELD),
        MIN(ExponentialHistogramXContent.MIN_FIELD),
        MAX(ExponentialHistogramXContent.MAX_FIELD),
        /** The sub-objects themselves, which only an empty sub-object has a leaf at. */
        ZERO(ExponentialHistogramXContent.ZERO_FIELD),
        POSITIVE(ExponentialHistogramXContent.POSITIVE_FIELD),
        NEGATIVE(ExponentialHistogramXContent.NEGATIVE_FIELD),
        ZERO_COUNT(ExponentialHistogramXContent.ZERO_FIELD, ExponentialHistogramXContent.ZERO_COUNT_FIELD),
        ZERO_THRESHOLD(ExponentialHistogramXContent.ZERO_FIELD, ExponentialHistogramXContent.ZERO_THRESHOLD_FIELD),
        POSITIVE_INDICES(ExponentialHistogramXContent.POSITIVE_FIELD, ExponentialHistogramXContent.BUCKET_INDICES_FIELD),
        POSITIVE_COUNTS(ExponentialHistogramXContent.POSITIVE_FIELD, ExponentialHistogramXContent.BUCKET_COUNTS_FIELD),
        NEGATIVE_INDICES(ExponentialHistogramXContent.NEGATIVE_FIELD, ExponentialHistogramXContent.BUCKET_INDICES_FIELD),
        NEGATIVE_COUNTS(ExponentialHistogramXContent.NEGATIVE_FIELD, ExponentialHistogramXContent.BUCKET_COUNTS_FIELD);

        private final SubFieldPath path;
        /** The last path name of {@link #path}, the field name {@link #parse} matches within the enclosing object. */
        private final ParseField parseField;

        SubField(String... pathNames) {
            this.path = SubFieldPath.of(pathNames);
            this.parseField = new ParseField(pathNames[pathNames.length - 1]);
        }

        /** Whether this sub-field sits directly in the histogram object rather than in one of its sub-objects. */
        boolean isRoot() {
            return path.pathNames().size() == 1;
        }

        boolean leafNameMatches(String fieldName) {
            return fieldName.equals(parseField.getPreferredName());
        }

        /** How error messages name this sub-field. */
        String key() {
            return path.joined();
        }
    }

    private static final Set<String> ROOT_FIELD_NAMES = Arrays.stream(SubField.values())
        .filter(SubField::isRoot)
        .map(subField -> subField.parseField.getPreferredName())
        .collect(Collectors.toUnmodifiableSet());

    private static final Map<SubFieldPath, SubField> SUB_FIELDS_BY_PATH = Arrays.stream(SubField.values())
        .collect(Collectors.toUnmodifiableMap(subField -> subField.path, subField -> subField));

    /** The sub-field paths {@link #parseColumns} reads. */
    public static final Set<SubFieldPath> COLUMN_PATHS = SUB_FIELDS_BY_PATH.keySet();

    /** The one sub-field every histogram object needs, see {@link #parse}. */
    public static final SubFieldPath SCALE_PATH = SubField.SCALE.path;

    public static boolean isExponentialHistogramSubFieldName(String subFieldName) {
        return ROOT_FIELD_NAMES.contains(subFieldName);
    }

    /**
     * Represents a parsed exponential histogram.
     * The values are validated, excepted for {@link #sum()}, {@link #min()} and {@link #max()}.
     *
     * @param scale see {@link ExponentialHistogram#scale()}
     * @param zeroThreshold see {@link ZeroBucket#zeroThreshold()}
     * @param zeroCount see {@link ZeroBucket#count()}
     * @param negativeBuckets see {@link ExponentialHistogram#negativeBuckets()}
     * @param positiveBuckets see {@link ExponentialHistogram#positiveBuckets()}
     * @param sum see {@link ExponentialHistogram#sum()}, not validated. Might be null if not provided
     * @param min see {@link ExponentialHistogram#min()}, not validated. Might be null if not provided
     * @param max see {@link ExponentialHistogram#max()}, not validated. Might be null if not provided
     */
    public record ParsedExponentialHistogram(
        int scale,
        double zeroThreshold,
        long zeroCount,
        List<IndexWithCount> negativeBuckets,
        List<IndexWithCount> positiveBuckets,
        Double sum,
        Double min,
        Double max
    ) {}

    private record ParsedZeroBucket(long count, double threshold) {
        static final ParsedZeroBucket DEFAULT = new ParsedZeroBucket(0, 0);
    }

    /**
     * Parses an XContent object into an exponential histogram.
     * The parser is expected to point at the next token after {@link XContentParser.Token#START_OBJECT}.
     *
     * @param mappedFieldName the name of the field being parsed, used for error messages
     * @param parser the parser to use
     * @return the parsed histogram
     */
    public static ParsedExponentialHistogram parse(String mappedFieldName, XContentParser parser) throws IOException {
        Double sum = null;
        Double min = null;
        Double max = null;
        Integer scale = null;
        ParsedZeroBucket zeroBucket = ParsedZeroBucket.DEFAULT;
        List<IndexWithCount> negativeBuckets = Collections.emptyList();
        List<IndexWithCount> positiveBuckets = Collections.emptyList();

        XContentParser.Token token = parser.currentToken();
        while (token != XContentParser.Token.END_OBJECT) {

            ensureExpectedToken(XContentParser.Token.FIELD_NAME, token, parser);
            String fieldName = parser.currentName();
            if (SubField.SCALE.leafNameMatches(fieldName)) {
                token = parser.nextToken();

                ensureExpectedToken(XContentParser.Token.VALUE_NUMBER, token, parser);
                scale = parser.intValue();
                if (scale > ExponentialHistogram.MAX_SCALE || scale < ExponentialHistogram.MIN_SCALE) {
                    throw new DocumentParsingException(parser.getTokenLocation(), scaleOutOfRangeMessage(mappedFieldName, scale));
                }
            } else if (SubField.SUM.leafNameMatches(fieldName)) {
                sum = parseDoubleAllowingInfinity(mappedFieldName, parser);
            } else if (SubField.MIN.leafNameMatches(fieldName)) {
                min = parseDoubleAllowingInfinity(mappedFieldName, parser);
            } else if (SubField.MAX.leafNameMatches(fieldName)) {
                max = parseDoubleAllowingInfinity(mappedFieldName, parser);
            } else if (SubField.ZERO.leafNameMatches(fieldName)) {
                zeroBucket = parseZeroBucket(mappedFieldName, parser);
            } else if (SubField.POSITIVE.leafNameMatches(fieldName)) {
                positiveBuckets = readAndValidateBuckets(
                    mappedFieldName,
                    SubField.POSITIVE,
                    SubField.POSITIVE_INDICES,
                    SubField.POSITIVE_COUNTS,
                    parser
                );
            } else if (SubField.NEGATIVE.leafNameMatches(fieldName)) {
                negativeBuckets = readAndValidateBuckets(
                    mappedFieldName,
                    SubField.NEGATIVE,
                    SubField.NEGATIVE_INDICES,
                    SubField.NEGATIVE_COUNTS,
                    parser
                );
            } else {
                throw new DocumentParsingException(
                    parser.getTokenLocation(),
                    "error parsing field [" + mappedFieldName + "], with unknown parameter [" + fieldName + "]"
                );
            }
            token = parser.nextToken();
        }
        if (scale == null) {
            throw new DocumentParsingException(parser.getTokenLocation(), missingScaleMessage(mappedFieldName));
        }

        return new ParsedExponentialHistogram(
            scale,
            zeroBucket.threshold(),
            zeroBucket.count(),
            negativeBuckets,
            positiveBuckets,
            sum,
            min,
            max
        );
    }

    private static double parseDoubleAllowingInfinity(String mappedFieldName, XContentParser parser) throws IOException {
        XContentParser.Token token = parser.nextToken();
        boolean isValidNumber = token == XContentParser.Token.VALUE_NUMBER;
        if (token == XContentParser.Token.VALUE_STRING) {
            String text = parser.text();
            if (text.equals("-Infinity") || text.equals("Infinity")) {
                isValidNumber = true;
            }
        }
        if (isValidNumber) {
            return parser.doubleValue();
        }
        throw new DocumentParsingException(
            parser.getTokenLocation(),
            "error parsing field [" + mappedFieldName + "], expected a number but got " + token
        );
    }

    private static ParsedZeroBucket parseZeroBucket(String mappedFieldName, XContentParser subParser) throws IOException {
        long zeroCount = ParsedZeroBucket.DEFAULT.count();
        double zeroThreshold = ParsedZeroBucket.DEFAULT.threshold();

        XContentParser.Token token = subParser.nextToken();
        ensureExpectedToken(XContentParser.Token.START_OBJECT, token, subParser);
        token = subParser.nextToken();
        while (token != XContentParser.Token.END_OBJECT) {
            ensureExpectedToken(XContentParser.Token.FIELD_NAME, token, subParser);
            String fieldName = subParser.currentName();
            if (SubField.ZERO_THRESHOLD.leafNameMatches(fieldName)) {
                token = subParser.nextToken();
                ensureExpectedToken(XContentParser.Token.VALUE_NUMBER, token, subParser);
                zeroThreshold = subParser.doubleValue();
                if (zeroThreshold < 0.0 || Double.isFinite(zeroThreshold) == false) {
                    throw new DocumentParsingException(
                        subParser.getTokenLocation(),
                        invalidZeroThresholdMessage(mappedFieldName, zeroThreshold)
                    );
                }
            } else if (SubField.ZERO_COUNT.leafNameMatches(fieldName)) {
                token = subParser.nextToken();
                ensureExpectedToken(XContentParser.Token.VALUE_NUMBER, token, subParser);
                zeroCount = subParser.longValue();
                if (zeroCount < 0) {
                    throw new DocumentParsingException(subParser.getTokenLocation(), negativeZeroCountMessage(mappedFieldName, zeroCount));
                }
            } else {
                throw new DocumentParsingException(
                    subParser.getTokenLocation(),
                    "error parsing field [" + mappedFieldName + "], with unknown parameter for zero sub-object [" + fieldName + "]"
                );
            }
            token = subParser.nextToken();
        }
        return new ParsedZeroBucket(zeroCount, zeroThreshold);
    }

    private static List<IndexWithCount> readAndValidateBuckets(
        String mappedFieldName,
        SubField container,
        SubField indicesField,
        SubField countsField,
        XContentParser parser
    ) throws IOException {
        final String indicesKey = indicesField.key();
        final String countsKey = countsField.key();
        XContentParser.Token token = parser.nextToken();
        ensureExpectedToken(XContentParser.Token.START_OBJECT, token, parser);
        token = parser.nextToken();

        List<Long> indices = Collections.emptyList();
        List<Long> counts = Collections.emptyList();

        while (token != XContentParser.Token.END_OBJECT) {
            ensureExpectedToken(XContentParser.Token.FIELD_NAME, token, parser);
            String fieldName = parser.currentName();
            if (indicesField.leafNameMatches(fieldName)) {
                indices = new ArrayList<>();
                token = parser.nextToken();
                // should be an array
                ensureExpectedToken(XContentParser.Token.START_ARRAY, token, parser);
                token = parser.nextToken();
                while (token != XContentParser.Token.END_ARRAY) {
                    ensureExpectedToken(XContentParser.Token.VALUE_NUMBER, token, parser);
                    long index = parser.longValue();
                    if (index < ExponentialHistogram.MIN_INDEX || index > ExponentialHistogram.MAX_INDEX) {
                        throw new DocumentParsingException(
                            parser.getTokenLocation(),
                            indexOutOfRangeMessage(mappedFieldName, indicesKey, index)
                        );
                    }
                    indices.add(index);
                    token = parser.nextToken();
                }
            } else if (countsField.leafNameMatches(fieldName)) {
                counts = new ArrayList<>();
                token = parser.nextToken();
                // should be an array
                ensureExpectedToken(XContentParser.Token.START_ARRAY, token, parser);
                token = parser.nextToken();
                while (token != XContentParser.Token.END_ARRAY) {
                    ensureExpectedToken(XContentParser.Token.VALUE_NUMBER, token, parser);
                    long count = parser.longValue();
                    if (count <= 0) {
                        throw new DocumentParsingException(
                            parser.getTokenLocation(),
                            nonPositiveCountMessage(mappedFieldName, countsKey, count)
                        );
                    }
                    counts.add(count);
                    token = parser.nextToken();
                }
            } else {
                throw new DocumentParsingException(
                    parser.getTokenLocation(),
                    "error parsing field ["
                        + mappedFieldName
                        + "], with unknown parameter for "
                        + container.key()
                        + " sub-object ["
                        + fieldName
                        + "]"
                );
            }
            token = parser.nextToken();
        }

        if (indices.size() != counts.size()) {
            throw new DocumentParsingException(
                parser.getTokenLocation(),
                lengthMismatchMessage(mappedFieldName, indicesKey, countsKey, indices.size(), counts.size())
            );
        }

        List<IndexWithCount> results = new ArrayList<>(indices.size());
        for (int i = 0; i < indices.size(); i++) {
            results.add(new IndexWithCount(indices.get(i), counts.get(i)));
        }
        results.sort(Comparator.comparingLong(IndexWithCount::index));

        for (int i = 1; i < results.size(); i++) {
            long index = results.get(i).index();
            if (index == results.get(i - 1).index()) {
                throw new DocumentParsingException(parser.getTokenLocation(), duplicateIndexMessage(mappedFieldName, indicesKey, index));
            }
        }
        return results;
    }

    private static String missingScaleMessage(String mappedFieldName) {
        return "error parsing field [" + mappedFieldName + "], expected field called [" + SubField.SCALE.key() + "]";
    }

    private static String scaleOutOfRangeMessage(String mappedFieldName, long scale) {
        return "error parsing field ["
            + mappedFieldName
            + "], scale field must be in range ["
            + ExponentialHistogram.MIN_SCALE
            + ", "
            + ExponentialHistogram.MAX_SCALE
            + "] but got "
            + scale;
    }

    private static String invalidZeroThresholdMessage(String mappedFieldName, double zeroThreshold) {
        return "error parsing field ["
            + mappedFieldName
            + "], zero.threshold field must be a non-negative, finite number but got "
            + zeroThreshold;
    }

    private static String negativeZeroCountMessage(String mappedFieldName, long zeroCount) {
        return "error parsing field [" + mappedFieldName + "], zero.count field must be a non-negative number but got " + zeroCount;
    }

    private static String indexOutOfRangeMessage(String mappedFieldName, String indicesKey, long index) {
        return "error parsing field ["
            + mappedFieldName
            + "], "
            + indicesKey
            + " values must all be in range ["
            + ExponentialHistogram.MIN_INDEX
            + ", "
            + ExponentialHistogram.MAX_INDEX
            + "] but got "
            + index;
    }

    private static String nonPositiveCountMessage(String mappedFieldName, String countsKey, long count) {
        return "error parsing field [" + mappedFieldName + "], " + countsKey + " values must all be greater than zero but got " + count;
    }

    private static String lengthMismatchMessage(String mappedFieldName, String indicesKey, String countsKey, int indices, int counts) {
        return "error parsing field ["
            + mappedFieldName
            + "], expected same length from ["
            + indicesKey
            + "] and ["
            + countsKey
            + "] but got ["
            + indices
            + " != "
            + counts
            + "]";
    }

    private static String duplicateIndexMessage(String mappedFieldName, String indicesKey, long index) {
        return "error parsing field ["
            + mappedFieldName
            + "], expected entries of ["
            + indicesKey
            + "] to be unique, but got "
            + index
            + " multiple times";
    }

    /**
     * The columnar counterpart of {@link #parse}: reads the columns the encoder produces for a batch of histogram objects,
     * yielding the parsed histogram of each document that has one, in document order. Wherever {@link #parse} would fail,
     * this throws what {@code onUnsupported} builds, so that the caller can hand the batch to the row path instead. Where
     * {@link #parse} rejects a value, the message is the same; type errors are worded by {@link EscfNumbers} and the
     * array iterators.
     *
     * <p>A batch with a path outside {@link #COLUMN_PATHS}, or whose histogram is spread over more than one object, falls
     * back before reaching this, so the path checks here only guard against callers that skip those checks.
     *
     * @param mappedFieldName the name of the field being parsed, used for error messages
     */
    public static void parseColumns(
        String mappedFieldName,
        EscfColumn[] columns,
        SubFieldPath[] relativePaths,
        Function<String, ? extends RuntimeException> onUnsupported,
        ObjIntConsumer<ParsedExponentialHistogram> consumer
    ) {
        assert columns.length == relativePaths.length : columns.length + " columns vs " + relativePaths.length + " paths";
        final EnumMap<SubField, EscfColumn> columnsBySubField = new EnumMap<>(SubField.class);
        // One cursor per column, each moved from one of its present rows to the next; the bucket columns are read by their own
        // iterators, so their cursors only tell whether a document has the histogram.
        final EnumMap<SubField, EscfColumnCursor> cursorsBySubField = new EnumMap<>(SubField.class);
        for (int k = 0; k < relativePaths.length; k++) {
            final SubField subField = SUB_FIELDS_BY_PATH.get(relativePaths[k]);
            if (subField == null) {
                throw onUnsupported.apply("column group has unexpected sub-field path " + relativePaths[k]);
            }
            if (columnsBySubField.put(subField, columns[k]) != null) {
                throw onUnsupported.apply("column group has duplicate [" + subField.key() + "] key");
            }
            cursorsBySubField.put(subField, columns[k].cursor());
        }
        if (columns.length == 0) {
            return;
        }
        final EscfColumnCursor scale = cursorsBySubField.get(SubField.SCALE);
        final EscfColumnCursor sum = cursorsBySubField.get(SubField.SUM);
        final EscfColumnCursor min = cursorsBySubField.get(SubField.MIN);
        final EscfColumnCursor max = cursorsBySubField.get(SubField.MAX);
        final EscfColumnCursor zeroObject = cursorsBySubField.get(SubField.ZERO);
        final EscfColumnCursor positiveObject = cursorsBySubField.get(SubField.POSITIVE);
        final EscfColumnCursor negativeObject = cursorsBySubField.get(SubField.NEGATIVE);
        final EscfColumnCursor zeroCount = cursorsBySubField.get(SubField.ZERO_COUNT);
        final EscfColumnCursor zeroThreshold = cursorsBySubField.get(SubField.ZERO_THRESHOLD);
        final ColumnBuckets positive = new ColumnBuckets(
            mappedFieldName,
            SubField.POSITIVE_INDICES.key(),
            columnsBySubField.get(SubField.POSITIVE_INDICES),
            SubField.POSITIVE_COUNTS.key(),
            columnsBySubField.get(SubField.POSITIVE_COUNTS),
            onUnsupported
        );
        final ColumnBuckets negative = new ColumnBuckets(
            mappedFieldName,
            SubField.NEGATIVE_INDICES.key(),
            columnsBySubField.get(SubField.NEGATIVE_INDICES),
            SubField.NEGATIVE_COUNTS.key(),
            columnsBySubField.get(SubField.NEGATIVE_COUNTS),
            onUnsupported
        );
        final Function<String, RuntimeException> scaleErrors = keyedErrorHandler(SubField.SCALE.key(), onUnsupported);
        final Function<String, RuntimeException> zeroThresholdErrors = keyedErrorHandler(SubField.ZERO_THRESHOLD.key(), onUnsupported);
        final Function<String, RuntimeException> zeroCountErrors = keyedErrorHandler(SubField.ZERO_COUNT.key(), onUnsupported);
        final Function<String, RuntimeException> sumErrors = keyedErrorHandler(SubField.SUM.key(), onUnsupported);
        final Function<String, RuntimeException> minErrors = keyedErrorHandler(SubField.MIN.key(), onUnsupported);
        final Function<String, RuntimeException> maxErrors = keyedErrorHandler(SubField.MAX.key(), onUnsupported);
        final Function<String, RuntimeException> zeroObjectErrors = keyedErrorHandler(SubField.ZERO.key(), onUnsupported);
        final Function<String, RuntimeException> positiveObjectErrors = keyedErrorHandler(SubField.POSITIVE.key(), onUnsupported);
        final Function<String, RuntimeException> negativeObjectErrors = keyedErrorHandler(SubField.NEGATIVE.key(), onUnsupported);
        final int docCount = columns[0].docCount();
        final Collection<EscfColumnCursor> cursors = cursorsBySubField.values();
        for (int row = nextPresentRow(cursors, -1, docCount); row < docCount; row = nextPresentRow(cursors, row, docCount)) {
            if (scale == null || scale.row() != row) {
                throw onUnsupported.apply(missingScaleMessage(mappedFieldName));
            }
            final long scaleValue = EscfNumbers.longValue(scale, scaleErrors);
            if (scaleValue > ExponentialHistogram.MAX_SCALE || scaleValue < ExponentialHistogram.MIN_SCALE) {
                throw onUnsupported.apply(scaleOutOfRangeMessage(mappedFieldName, scaleValue));
            }
            ensureEmptyObjectIfPresent(zeroObject, row, zeroObjectErrors);
            ensureEmptyObjectIfPresent(positiveObject, row, positiveObjectErrors);
            ensureEmptyObjectIfPresent(negativeObject, row, negativeObjectErrors);
            final double threshold = zeroThreshold != null && zeroThreshold.row() == row
                ? EscfNumbers.doubleValue(zeroThreshold, zeroThresholdErrors)
                : ParsedZeroBucket.DEFAULT.threshold();
            if (threshold < 0.0 || Double.isFinite(threshold) == false) {
                throw onUnsupported.apply(invalidZeroThresholdMessage(mappedFieldName, threshold));
            }
            final long zeroCountValue = zeroCount != null && zeroCount.row() == row
                ? EscfNumbers.longValue(zeroCount, zeroCountErrors)
                : ParsedZeroBucket.DEFAULT.count();
            if (zeroCountValue < 0) {
                throw onUnsupported.apply(negativeZeroCountMessage(mappedFieldName, zeroCountValue));
            }
            consumer.accept(
                new ParsedExponentialHistogram(
                    (int) scaleValue,
                    threshold,
                    zeroCountValue,
                    negative.read(row),
                    positive.read(row),
                    doubleAllowingInfinity(sum, row, sumErrors),
                    doubleAllowingInfinity(min, row, minErrors),
                    doubleAllowingInfinity(max, row, maxErrors)
                ),
                row
            );
        }
    }

    /**
     * Moves the cursors that are on {@code row} to their next present row, and returns the lowest row any cursor is on: the next
     * row that has a value in some column, or {@code docCount} once every cursor is past the end. Cursors only ever stop on present
     * rows, so a cursor on the returned row has a value there and the others do not.
     */
    private static int nextPresentRow(Collection<EscfColumnCursor> cursors, int row, int docCount) {
        int next = docCount;
        for (EscfColumnCursor cursor : cursors) {
            if (cursor.row() == row) {
                cursor.nextPresent();
            }
            next = Math.min(next, cursor.row());
        }
        return next;
    }

    /**
     * A leaf at a sub-object's own key, which the encoder only produces for an empty object or a value that is no object at all.
     * {@link #parse} reads an empty sub-object as an absent one and rejects anything else that is not an object.
     */
    private static void ensureEmptyObjectIfPresent(
        EscfColumnCursor cursor,
        int row,
        Function<String, ? extends RuntimeException> onUnsupported
    ) {
        if (cursor == null || cursor.row() != row) {
            return;
        }
        final byte type = cursor.typeByte();
        if (type != SourceValueType.KEY_VALUE || cursor.keyValue().next()) {
            throw onUnsupported.apply(
                "value in document [" + cursor.row() + "] is [" + SourceValueType.name(type) + "], not an empty object"
            );
        }
    }

    /** Prefixes the messages of {@code onUnsupported} with the relative key they are about. */
    private static Function<String, RuntimeException> keyedErrorHandler(
        String key,
        Function<String, ? extends RuntimeException> onUnsupported
    ) {
        return message -> onUnsupported.apply("[" + key + "] " + message);
    }

    /** The columnar counterpart of {@link #parseDoubleAllowingInfinity}, or {@code null} where the document has no value. */
    private static Double doubleAllowingInfinity(
        EscfColumnCursor cursor,
        int row,
        Function<String, ? extends RuntimeException> onUnsupported
    ) {
        if (cursor == null || cursor.row() != row) {
            return null;
        }
        if (cursor.typeByte() == SourceValueType.STRING) {
            final String text = cursor.stringValue().string();
            if (text.equals("Infinity")) {
                return Double.POSITIVE_INFINITY;
            }
            if (text.equals("-Infinity")) {
                return Double.NEGATIVE_INFINITY;
            }
        }
        return EscfNumbers.doubleValue(cursor, onUnsupported);
    }

    /**
     * One bucket range's {@code indices} and {@code counts} columns, read and checked as {@link #readAndValidateBuckets} does.
     * Either column may be missing from the batch or from a document, which {@link #parse} reads as an empty array.
     */
    private static final class ColumnBuckets {
        private final String mappedFieldName;
        private final String indicesKey;
        private final String countsKey;
        private final RowCursor indices;
        private final RowCursor counts;
        private final Function<String, ? extends RuntimeException> onUnsupported;
        private int lastRow = -1;

        ColumnBuckets(
            String mappedFieldName,
            String indicesKey,
            EscfColumn indices,
            String countsKey,
            EscfColumn counts,
            Function<String, ? extends RuntimeException> onUnsupported
        ) {
            this.mappedFieldName = mappedFieldName;
            this.indicesKey = indicesKey;
            this.countsKey = countsKey;
            this.onUnsupported = onUnsupported;
            this.indices = indices == null ? null : new RowCursor(indices, indicesKey, onUnsupported);
            this.counts = counts == null ? null : new RowCursor(counts, countsKey, onUnsupported);
        }

        /** The sorted buckets of document {@code row}; rows must be read in increasing order. */
        List<IndexWithCount> read(int row) {
            assert row > lastRow : "read row [" + row + "] after row [" + lastRow + "]";
            lastRow = row;
            final boolean hasIndices = indices != null && indices.advanceTo(row);
            final boolean hasCounts = counts != null && counts.advanceTo(row);
            if (hasIndices == false && hasCounts == false) {
                return Collections.emptyList();
            }
            final List<IndexWithCount> results = new ArrayList<>();
            // Both arrays are read to their end, checking every element, so that a length mismatch reports both lengths.
            boolean indicesLeft = hasIndices;
            boolean countsLeft = hasCounts;
            int indexCount = 0;
            int countCount = 0;
            while (true) {
                indicesLeft = indicesLeft && indices.values.nextArrayEntry();
                countsLeft = countsLeft && counts.values.nextArrayEntry();
                if (indicesLeft == false && countsLeft == false) {
                    break;
                }
                long index = 0;
                if (indicesLeft) {
                    indexCount++;
                    index = indices.values.value();
                    if (index < ExponentialHistogram.MIN_INDEX || index > ExponentialHistogram.MAX_INDEX) {
                        throw onUnsupported.apply(indexOutOfRangeMessage(mappedFieldName, indicesKey, index));
                    }
                }
                long count = 0;
                if (countsLeft) {
                    countCount++;
                    count = counts.values.value();
                    if (count <= 0) {
                        throw onUnsupported.apply(nonPositiveCountMessage(mappedFieldName, countsKey, count));
                    }
                }
                if (indicesLeft && countsLeft) {
                    results.add(new IndexWithCount(index, count));
                }
            }
            if (indexCount != countCount) {
                throw onUnsupported.apply(lengthMismatchMessage(mappedFieldName, indicesKey, countsKey, indexCount, countCount));
            }
            results.sort(Comparator.comparingLong(IndexWithCount::index));
            for (int i = 1; i < results.size(); i++) {
                if (results.get(i).index() == results.get(i - 1).index()) {
                    throw onUnsupported.apply(duplicateIndexMessage(mappedFieldName, indicesKey, results.get(i).index()));
                }
            }
            return results;
        }
    }

    /** An {@link EscfLongArrayIterator} that can be positioned on a given row, for columns read alongside others. */
    private static final class RowCursor {
        private final EscfLongArrayIterator values;
        private int row = -1;

        RowCursor(EscfColumn column, String key, Function<String, ? extends RuntimeException> onUnsupported) {
            this.values = EscfLongArrayIterator.of(column, keyedErrorHandler(key, onUnsupported));
        }

        /** Whether {@code target} has a value in this column, positioning on it if so. Targets must not decrease. */
        boolean advanceTo(int target) {
            while (row < target) {
                row = values.nextRow();
            }
            return row == target;
        }
    }
}
