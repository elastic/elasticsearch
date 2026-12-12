/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.ndjson;

import com.fasterxml.jackson.core.JsonParseException;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonToken;
import com.fasterxml.jackson.core.exc.StreamConstraintsException;

import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.logging.LoggerMessageFormat;
import org.elasticsearch.common.time.DateFormatter;
import org.elasticsearch.core.CheckedSupplier;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.ExternalSourceSettings;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalClientException;
import org.elasticsearch.xpack.esql.datasources.spi.HeapEstimates;
import org.elasticsearch.xpack.esql.datasources.spi.SegmentableFormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.TemporalInference;
import org.elasticsearch.xpack.esql.datasources.spi.TypeWidening;

import java.io.IOException;
import java.io.InputStream;
import java.time.temporal.TemporalAccessor;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.Deque;
import java.util.EnumSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Infers schema from NDJSON files by reading the first N lines.
 * - Flattens nested objects using dot notation
 * - Detects arrays as multi-value fields
 * - Marks fields as nullable when null or missing values are encountered
 *
 * Types: KEYWORD, INTEGER, LONG, DOUBLE, BOOLEAN, DATETIME, DATE_NANOS.
 *
 * <p>A timestamp is inferred DATE_NANOS only when it carries a non-zero sub-millisecond component,
 * which DATETIME would silently drop; see {@link TemporalInference}.
 *
 * <p>Column names are always flat dotted names, whichever way the file spells them: the two spellings of a dotted
 * column are one path through the field tree ({@link #childFor}), so mixing them across records infers one column.
 */
public class NdJsonSchemaInferrer {

    // Known issue: missing field in structures in nested arrays will not be marked as nullable.
    // In this example, "events.page" will not be nullable:
    // {"events": [{"type": "click", "page": 1}, {"type": "view", "page": 2}]}
    // {"events": [{"type": "click", "page": 3}, {"type": "view"}]}
    //
    // Accurately detecting this would require a more costly null/missing algorithm, and nulls are
    // not supported in arrays anyway.

    // The default format for date fields in ES is "strict_date_optional_time||epoch_millis".
    // Use the string part of this default for schema inference (we cannot assume that a number
    // is a date)
    public static final DateFormatter STRICT_DATE_OPTIONAL_TIME = DateFormatter.forPattern("strict_date_optional_time");

    private static final Logger logger = LogManager.getLogger(NdJsonSchemaInferrer.class);

    // Fields that we've actually seen in the current json document
    private final BitSet fieldsSeen = new BitSet();
    private final List<FieldInfo> fields = new ArrayList<>();
    private int lineCount = 0;

    /**
     * Allowance for one {@link FieldInfo}: the object, its {@link EnumSet}, and its slot in {@link #fields} and in the
     * parent's children map. The field name is charged on top. Not a measured deep size.
     */
    static final long FIELD_INFO_BYTES = 256L;

    /** Set once at the start of {@link #doInferSchema}; {@link FieldInfo#addType} reports into it directly. */
    private List<Widening> widenings;

    /** Label the inference charges are made under, so a trip names the work that was refused. */
    static final String BREAKER_LABEL = "ndjson_schema_inference";

    private final int maxFields;
    /** Whether a sample over the cap means the file itself is too wide to read; see {@link #fieldCapMessage}. */
    private final boolean fileTooWide;
    private final DateFormatter dateFormatter;
    private final CircuitBreaker breaker;
    private long reservedBytes = 0;

    private final int maxRecordBytes;

    private NdJsonSchemaInferrer(
        int maxFields,
        boolean fileTooWide,
        DateFormatter dateFormatter,
        CircuitBreaker breaker,
        int maxRecordBytes
    ) {
        this.maxFields = maxFields;
        this.fileTooWide = fileTooWide;
        this.maxRecordBytes = maxRecordBytes;
        this.dateFormatter = dateFormatter != null ? dateFormatter : STRICT_DATE_OPTIONAL_TIME;
        this.breaker = breaker;
    }

    /**
     * One within-file widen worth reporting: a field whose inferred type moved because its sampled
     * values disagree — a fold to {@link DataType#KEYWORD}, or a {@code long}/{@code double} merge.
     * Mirrors {@code CsvSchemaInferrer.Widening}, feeding the same warning channel
     * ({@code NdJsonFormatReader}) and the same {@link org.elasticsearch.xpack.esql.datasources.spi.SourceMetadata#widenedColumns()}.
     *
     * @param row 1-based record number, within the inference sample, that carried {@code value}
     */
    public record Widening(String columnName, DataType fromType, DataType toType, String value, int row) {}

    /**
     * Infers schema from an NDJSON input stream, reading up to maxLines.
     * When {@code datetimeFormatter} is null, falls back to {@link #STRICT_DATE_OPTIONAL_TIME}.
     * <p>
     * The field tree and the column list built from it are charged to {@code breaker} while they exist, and released
     * before returning, so the breaker bounds a schema while it is built. The returned attributes belong to the caller,
     * and whether they stay charged after that is the caller's choice: the multi-file gather and the schema interner
     * charge what they keep, as does a streaming data-node read for the schema it binds, while a single-file resolve keeps
     * it uncharged. A flattened nested field is named by its whole dotted path, so the column list can be orders of
     * magnitude larger than the input that produced it. A {@code CircuitBreakingException} propagates unchanged and stops
     * inference. It is not a malformed line, so it must never be caught as one.
     * <p>
     * More than {@code maxFields} fields, objects and leaves alike, fails inference with an {@code ExternalClientException} (400) naming
     * {@code schema_max_fields}. Like the breaker, that is not a malformed line: it stops inference at once. Fields are
     * counted as a line is parsed, so the line that crosses the cap is read to its end first, and if it turns out to be
     * malformed it is skipped like any other and its fields are discarded.
     */
    public static List<DatasetField> inferSchema(
        InputStream inputStream,
        int maxLines,
        int maxFields,
        DateFormatter datetimeFormatter,
        CircuitBreaker breaker
    ) throws IOException {
        return inferSchema(inputStream, maxLines, maxFields, datetimeFormatter, breaker, new ArrayList<>());
    }

    /** As above, reporting every within-sample widen worth surfacing to the user into {@code widenings}. */
    public static List<DatasetField> inferSchema(
        InputStream inputStream,
        int maxLines,
        int maxFields,
        DateFormatter datetimeFormatter,
        CircuitBreaker breaker,
        List<Widening> widenings
    ) throws IOException {
        return inferSampledSchema(inputStream, maxLines, maxFields, datetimeFormatter, breaker, widenings).schema();
    }

    /** Schema plus how many records the sample actually consumed. */
    public record SampledSchema(List<DatasetField> schema, int sampleRows) {}

    public static SampledSchema inferSampledSchema(
        InputStream inputStream,
        int maxLines,
        int maxFields,
        DateFormatter datetimeFormatter,
        CircuitBreaker breaker
    ) throws IOException {
        return inferSampledSchema(inputStream, maxLines, maxFields, datetimeFormatter, breaker, new ArrayList<>());
    }

    /**
     * As above, reporting every within-sample widen worth surfacing to the user into {@code widenings}. Lines are held to
     * the default record limit. Planning-time inference uses this form, because the query's {@code external_max_record_size}
     * is not known there, so with a non-default limit it can skip or keep different lines than the read does.
     */
    public static SampledSchema inferSampledSchema(
        InputStream inputStream,
        int maxLines,
        int maxFields,
        DateFormatter datetimeFormatter,
        CircuitBreaker breaker,
        List<Widening> widenings
    ) throws IOException {
        return inferSampledSchema(
            inputStream,
            maxLines,
            maxFields,
            datetimeFormatter,
            breaker,
            widenings,
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES
        );
    }

    /**
     * As above, with the record limit the read honours ({@code external_max_record_size}). A line over it is skipped, as
     * the read skips or refuses it, and the lines after it are still sampled.
     */
    public static SampledSchema inferSampledSchema(
        InputStream inputStream,
        int maxLines,
        int maxFields,
        DateFormatter datetimeFormatter,
        CircuitBreaker breaker,
        List<Widening> widenings,
        int maxRecordBytes
    ) throws IOException {
        return inferSampledSchema(inputStream, maxLines, maxFields, false, datetimeFormatter, breaker, widenings, maxRecordBytes);
    }

    /**
     * As above, where {@code fileTooWide} says whether a sample over the cap means the file itself is too wide to read,
     * whatever schema is declared, as when it resolves the file's whole schema under a settled one, rather than only
     * that inference hit the cap. That changes only the refusal's wording; see {@link #fieldCapMessage}.
     */
    public static SampledSchema inferSampledSchema(
        InputStream inputStream,
        int maxLines,
        int maxFields,
        boolean fileTooWide,
        DateFormatter datetimeFormatter,
        CircuitBreaker breaker,
        List<Widening> widenings,
        int maxRecordBytes
    ) throws IOException {
        NdJsonSchemaInferrer inferrer = new NdJsonSchemaInferrer(maxFields, fileTooWide, datetimeFormatter, breaker, maxRecordBytes);
        try {
            List<DatasetField> schema = inferrer.doInferSchema(inputStream, maxLines, widenings);
            return new SampledSchema(schema, inferrer.lineCount);
        } finally {
            inferrer.breaker.addWithoutBreaking(-inferrer.reservedBytes);
        }
    }

    private void charge(long bytes) {
        breaker.addEstimateBytesAndMaybeBreak(bytes, BREAKER_LABEL);
        reservedBytes += bytes;
    }

    private List<DatasetField> doInferSchema(InputStream inputStream, int maxLines, List<Widening> widenings) throws IOException {
        this.widenings = widenings;
        FieldInfo root = new FieldInfo(null, null);
        LineReader lines = new LineReader(inputStream);
        // One line is one record, parsed from its own first byte, as the decoder does after a failure. A line that
        // fails, or does not hold exactly one record, therefore cannot reach the line after it.
        while (lineCount < maxLines && lines.next()) {
            if (lines.tooLong) {
                logger.debug("NDJSON line over the record limit [{}] skipped at line {}", maxRecordBytes, lineCount);
                continue;
            }
            if (lines.isBlank()) {
                continue;
            }
            boolean accepted = false;
            try (JsonParser parser = NdJsonUtils.JSON_FACTORY.createParser(lines.line, 0, lines.length)) {
                try {
                    parser.nextToken();
                } catch (JsonParseException | StreamConstraintsException e) {
                    // Schema inference is a best-effort sampling pass: malformed lines here are
                    // safe to skip because every such line will be re-encountered during the
                    // actual slice read (see NdJsonPageIterator), where the configured
                    // ErrorPolicy decides whether to log/fail. Logging at debug avoids noisy
                    // duplicate reports of the same issue. A StreamConstraintsException (an
                    // over-long number or field name, nesting past the depth cap) is the same
                    // scanner-level whole-line failure and defers to the slice read identically;
                    // failing inference on it would deny the read's error_mode a say. A record that
                    // names one field twice (NdJsonUtils.JSON_FACTORY enables Jackson's duplicate
                    // detection) arrives here as a JsonParseException and defers for the same reason:
                    // the fields it introduced are discarded, so it contributes no columns to the sample,
                    // and the slice read is where it either fails the query or drops with a warning.
                    logger.debug("Malformed NDJSON at line {}: {}", lineCount, e);
                    continue;
                }

                int lineStart = fields.size();
                beginRecord();
                try {
                    inferObjectSchema(parser, root);
                    if (parser.nextToken() == null) {
                        lineCount++;
                        accepted = true;
                    } else {
                        // Another value follows the record on its line. The slice read drops the whole line, so the
                        // sample must not keep the columns of its first record either.
                        logger.debug("Mis-framed NDJSON at line {}: more than one value on a line", lineCount);
                        rollbackRecord(lineStart);
                    }
                } catch (JsonParseException | StreamConstraintsException e) {
                    // See comment above: deferred to the slice read for policy-driven handling.
                    logger.debug("Malformed NDJSON at line {}: {}", lineCount, e);
                    rollbackRecord(lineStart);
                } catch (FieldCapExceeded e) {
                    // Fields are created while the line is still being parsed, so the line that crossed the cap may
                    // yet turn out to be malformed or mis-framed. Only a well-formed, well-framed line fails
                    // inference; any other is skipped like it is by the read, without its fields counting toward the cap.
                    if (restOfRecordParses(parser) && endsTheLine(parser)) {
                        // A deterministic limit, so a 400; typed rather than an IllegalArgumentException so that every
                        // rail keeps the message, and the same refusal CSV, TSV and Parquet give.
                        throw ExternalClientException.schemaTooWide(fieldCapMessage(maxFields, fileTooWide));
                    }
                    logger.debug("Malformed or mis-framed NDJSON at line {} past the field cap", lineCount);
                    rollbackRecord(lineStart);
                }
            }

            // Only an accepted line makes the fields it lacks nullable: a rejected line is not a row of the read.
            if (accepted) {
                for (int i = 0; i < fields.size(); i++) {
                    if (fieldsSeen.get(i) == false) {
                        fields.get(i).nullable = true;
                    }
                }
            }
            fieldsSeen.clear();
        }

        // Convert FieldInfo map to a field list
        List<DatasetField> attributes = new ArrayList<>();
        buildSchema(root, attributes);
        return attributes;
    }

    /** Whether nothing but end of input follows the parser's current token. */
    private static boolean endsTheLine(JsonParser parser) throws IOException {
        try {
            return parser.nextToken() == null;
        } catch (JsonParseException | StreamConstraintsException e) {
            return false;
        }
    }

    /**
     * Reads one line at a time. A line ends at {@code '\n'}, {@code '\r'} or {@code "\r\n"}, as it does for the splitter
     * and the decoder. The blanks around a record are dropped, because the decoder measures a record from just after
     * its opening brace to its closing one, so blanks outside it do not count towards the limit, and the same lines are
     * excluded here. The line buffer is charged to the breaker as it grows. A line over the record limit is not
     * buffered: it is drained to its terminator and flagged {@link #tooLong}, so the lines after it are still read.
     */
    private final class LineReader {
        private final InputStream in;
        private final byte[] chunk = new byte[8 * 1024];
        private int pos;
        private int limit;
        private boolean eof;
        private boolean skipLf;
        // One more than the limit, for the opening brace the decoder does not count.
        private final int maxLineBytes = (int) Math.min(maxRecordBytes + 1L, Integer.MAX_VALUE - 8L);
        private byte[] line = new byte[0];
        private int length;
        /** End of the record in {@link #line}: the blanks after it are buffered but not part of it. */
        private int contentEnd;
        /** A run of blanks outgrew the limit, so nothing but the end of the line can follow it in a record. */
        private boolean blankOverflow;
        private boolean tooLong;

        LineReader(InputStream in) {
            this.in = in;
        }

        private boolean fill() throws IOException {
            while (pos == limit) {
                if (eof) {
                    return false;
                }
                int n = in.read(chunk, 0, chunk.length);
                if (n < 0) {
                    eof = true;
                    return false;
                }
                pos = 0;
                limit = n;
            }
            return true;
        }

        /** Loads the next line into {@link #line}, or returns false when the input is exhausted. */
        boolean next() throws IOException {
            length = 0;
            contentEnd = 0;
            blankOverflow = false;
            tooLong = false;
            if (skipLf) {
                skipLf = false;
                if (fill() && chunk[pos] == '\n') {
                    pos++;
                }
            }
            if (fill() == false) {
                return false;
            }
            while (fill()) {
                int start = pos;
                while (pos < limit && chunk[pos] != '\n' && chunk[pos] != '\r') {
                    pos++;
                }
                append(start, pos - start);
                if (pos < limit) {
                    skipLf = chunk[pos++] == '\r';
                    length = contentEnd;
                    return true;
                }
            }
            length = contentEnd;
            return true;
        }

        private void append(int from, int count) {
            for (int i = from; i < from + count && tooLong == false; i++) {
                byte b = chunk[i];
                boolean blank = b == ' ' || b == '\t';
                if (blank && (length == 0 || blankOverflow)) {
                    continue;
                }
                // Blanks are buffered as they were, so one that is followed by more of the record is copied as it was: a
                // raw tab inside a string must still be rejected by the parser. A run that no longer leaves room for
                // another byte of the record within the limit is not buffered: only the end of the line may follow it,
                // and the blanks before that are not part of the record.
                if (length + 1L > maxLineBytes) {
                    if (blank) {
                        blankOverflow = true;
                    } else {
                        tooLong = true;
                        length = 0;
                        contentEnd = 0;
                    }
                    continue;
                }
                if (blank == false && blankOverflow) {
                    tooLong = true;
                    length = 0;
                    contentEnd = 0;
                    continue;
                }
                if (length + 1 > line.length) {
                    int grown = (int) Math.min(Math.max(256L, line.length * 2L), maxLineBytes);
                    charge(grown - line.length);
                    line = Arrays.copyOf(line, grown);
                }
                line[length++] = b;
                if (blank == false) {
                    contentEnd = length;
                }
            }
        }

        boolean isBlank() {
            return length == 0;
        }
    }

    /** A field's state before the current record first changed it, so a rejected record can be undone. */
    private record FieldSnapshot(
        FieldInfo field,
        EnumSet<DataType> types,
        boolean isArray,
        boolean nullable,
        DataType runningType,
        boolean sawPrecisionLosingLong
    ) {
        void restore() {
            field.types.clear();
            field.types.addAll(types);
            field.isArray = isArray;
            field.nullable = nullable;
            field.runningType = runningType;
            field.sawPrecisionLosingLong = sawPrecisionLosingLong;
        }
    }

    private final List<FieldSnapshot> journal = new ArrayList<>();
    private int recordEpoch;
    private int wideningsAtRecordStart;

    private void beginRecord() {
        recordEpoch++;
        journal.clear();
        wideningsAtRecordStart = widenings.size();
    }

    /**
     * Undoes the current record: what it did to columns that already existed, the widenings it reported, and the
     * columns it created. A record the read drops must leave no trace in the sample.
     */
    private void rollbackRecord(int lineStart) {
        for (int i = journal.size() - 1; i >= 0; i--) {
            journal.get(i).restore();
        }
        journal.clear();
        if (widenings.size() > wideningsAtRecordStart) {
            widenings.subList(wideningsAtRecordStart, widenings.size()).clear();
        }
        discardFieldsFrom(lineStart);
    }

    /**
     * Removes the fields created since {@code start}, children before their parents, and releases their charges. A
     * malformed line's partial record must not leave columns behind.
     */
    private void discardFieldsFrom(int start) {
        for (int i = fields.size() - 1; i >= start; i--) {
            FieldInfo field = fields.remove(i);
            field.parent.children.remove(field.name);
            if (field.parent.children.isEmpty()) {
                // getChild only creates the map to add a child, so an empty one was created by this line.
                field.parent.children = null;
            }
            long bytes = fieldBytes(field.name);
            breaker.addWithoutBreaking(-bytes);
            reservedBytes -= bytes;
        }
    }

    /**
     * Reads the rest of the current record without building fields, to tell whether the line that crossed the field cap
     * is well formed. A record cut short at the end of the stream counts as malformed.
     */
    private static boolean restOfRecordParses(JsonParser parser) throws IOException {
        try {
            while (parser.getParsingContext().inRoot() == false) {
                if (parser.nextToken() == null) {
                    return false;
                }
            }
            return true;
        } catch (JsonParseException | StreamConstraintsException e) {
            return false;
        }
    }

    /**
     * The refusal for a width over {@code maxFields}. Below the ceiling only a read resolving its own schema can reach
     * it, and raising the cap is the remedy. At the ceiling raising it is rejected too. A sample resolving an unpinned
     * schema hits a limit of inference, so that refusal states what inference found and offers no remedy. A sample
     * resolving the file's whole schema under a settled one ({@code fileTooWide}) is bounded by
     * {@code NdJsonFormatReader.MAX_SETTLED_SCHEMA_FIELDS}, which no setting raises, so that refusal states the file's
     * width.
     */
    static String fieldCapMessage(int maxFields, boolean fileTooWide) {
        if (maxFields >= ExternalSourceSettings.MAX_SCHEMA_MAX_FIELDS) {
            if (fileTooWide) {
                return LoggerMessageFormat.format("the file has more than [{}] fields, the most that can be read", maxFields);
            }
            return LoggerMessageFormat.format(
                "NDJSON schema inference found more than [{}] fields, the most [{}] allows",
                maxFields,
                NdJsonFormatReader.CONFIG_SCHEMA_MAX_FIELDS
            );
        }
        return LoggerMessageFormat.format(
            "NDJSON schema inference found more than [{}] fields; raise [esql.external.schema_max_fields] or the dataset's [{}] "
                + "to infer a wider schema",
            maxFields,
            NdJsonFormatReader.CONFIG_SCHEMA_MAX_FIELDS
        );
    }

    private static long fieldBytes(String name) {
        return FIELD_INFO_BYTES + HeapEstimates.stringBytes(name);
    }

    private void inferObjectSchema(JsonParser parser, FieldInfo object) throws IOException {
        JsonToken token = parser.currentToken();
        if (token != JsonToken.START_OBJECT) {
            throw new NdJsonParseException(parser, "Expected JSON object");
        }
        while ((token = parser.nextToken()) != JsonToken.END_OBJECT) {
            if (token != JsonToken.FIELD_NAME) {
                throw new NdJsonParseException(parser, "Expected field name in object");
            }
            var child = childFor(object, parser.getCurrentName());
            parser.nextToken();
            inferValueSchema(parser, child);
        }
    }

    /**
     * The node a field name addresses within {@code object}. A dotted name is a path, so both spellings of a dotted
     * column ({@code {"a.b":1}} and {@code {"a":{"b":1}}}) land on one node and a file that mixes them infers one
     * column rather than two attributes with the same name.
     */
    private static FieldInfo childFor(FieldInfo object, String fieldName) {
        if (NdJsonUtils.isFieldPath(fieldName) == false) {
            return object.getChild(fieldName);
        }
        FieldInfo node = object;
        int start = 0;
        int dot;
        while ((dot = fieldName.indexOf('.', start)) >= 0) {
            node = node.getChild(fieldName.substring(start, dot));
            start = dot + 1;
        }
        return node.getChild(fieldName.substring(start));
    }

    private void inferValueSchema(JsonParser parser, FieldInfo field) throws IOException {
        switch (parser.currentToken()) {
            case START_ARRAY -> {
                field.journal();
                field.isArray = true;
                while (parser.nextToken() != JsonToken.END_ARRAY) {
                    inferValueSchema(parser, field);
                }
            }
            case START_OBJECT -> inferObjectSchema(parser, field);
            case VALUE_STRING -> inferStringType(field, parser.getText());
            case VALUE_NUMBER_INT -> {
                switch (parser.getNumberType()) {
                    case INT:
                        field.addType(DataType.INTEGER, lineCount + 1, parser::getText);
                        return;
                    case LONG:
                        field.addLongType(lineCount + 1, parser.getLongValue(), parser::getText);
                        return;
                    case BIG_INTEGER: {
                        field.addType(DataType.DOUBLE, lineCount + 1, parser::getText);
                        var location = parser.getTokenLocation();
                        logger.debug(
                            "Big integers are not supported, falling back to double [{}, line: {}, column: {}]",
                            parser.getText(),
                            location.getLineNr(),
                            location.getColumnNr()
                        );
                    }
                }
            } // conservative size
            case VALUE_NUMBER_FLOAT -> field.addType(DataType.DOUBLE, lineCount + 1, parser::getText); // conservative size
            case VALUE_TRUE, VALUE_FALSE -> field.addType(DataType.BOOLEAN, lineCount + 1, parser::getText);
            case VALUE_NULL -> {
                field.journal();
                field.nullable = true;
            }
            // Ignore all other events
        }
    }

    /**
     * Build the list of fields by walking the FieldInfo tree depth first. A dotted key is split into one node per
     * segment, which the parser's nesting cap does not bound, so the walk keeps its own stack rather than recursing and
     * spells the dotted path in one shared buffer rather than building a string per ancestor. Only a column's own name
     * is materialized, and it is charged from its length before it is built, so a refusal never follows the allocation
     * it was meant to prevent. Each stack frame is covered by its node's {@link #FIELD_INFO_BYTES}.
     */
    private void buildSchema(FieldInfo root, List<DatasetField> attributes) {
        if (root.children == null) {
            // No children were ever observed. Happens when every sampled line was malformed (so
            // {@link FieldInfo#getChild} was never called). Nothing to contribute to the schema.
            return;
        }
        StringBuilder path = new StringBuilder();
        int chargedPathLength = 0;
        Deque<SchemaFrame> stack = new ArrayDeque<>();
        stack.push(new SchemaFrame(root.children.entrySet().iterator(), NO_PARENT_PATH));
        while (stack.isEmpty() == false) {
            SchemaFrame frame = stack.peek();
            if (frame.children().hasNext() == false) {
                stack.pop();
                continue;
            }
            Map.Entry<String, FieldInfo> entry = frame.children().next();
            String name = entry.getKey();
            FieldInfo info = entry.getValue();
            int pathLength = frame.pathLength() == NO_PARENT_PATH ? name.length() : frame.pathLength() + 1 + name.length();
            if (pathLength > chargedPathLength) {
                // Two bytes per character also covers the builder's doubling growth for Latin-1 names.
                charge((pathLength - chargedPathLength) * (long) Character.BYTES);
                chargedPathLength = pathLength;
            }
            path.setLength(Math.max(frame.pathLength(), 0));
            if (frame.pathLength() != NO_PARENT_PATH) {
                path.append('.');
            }
            path.append(name);

            DataType dataType = info.resolveType();
            if (dataType != DataType.UNSUPPORTED) {
                // Unsupported is used for nested object properties
                charge(HeapEstimates.columnBytes(pathLength));
                attributes.add(attribute(path.toString(), dataType, info.nullable));
            }

            if (info.children != null) {
                stack.push(new SchemaFrame(info.children.entrySet().iterator(), pathLength));
            }
        }
    }

    /**
     * Path length of the root's children's parent. Distinct from 0 because an empty segment is a real parent whose
     * children are still separated from it by a dot.
     */
    private static final int NO_PARENT_PATH = -1;

    /** One level of {@link #buildSchema}'s walk: the children still to visit and the length of their parent's path. */
    private record SchemaFrame(Iterator<Map.Entry<String, FieldInfo>> children, int pathLength) {}

    public static DatasetField attribute(String name, DataType type, boolean nullable) {
        return DatasetField.value(name, type, nullable);
    }

    /**
     * Thrown when a line would create more than {@code maxFields} fields. Not a client error yet: {@link #doInferSchema}
     * first checks whether the line is malformed, which defers to the slice read instead. Carries no stack trace, since
     * it never leaves this class.
     */
    private static final class FieldCapExceeded extends RuntimeException {
        FieldCapExceeded() {
            super(null, null, false, false);
        }
    }

    /**
     * Field type information collected during schema inference.
     */
    private class FieldInfo {
        final EnumSet<DataType> types = EnumSet.noneOf(DataType.class);
        boolean isArray = false;
        boolean nullable = false;
        Map<String, FieldInfo> children = null;
        final int idx;
        final FieldInfo parent;
        final String name;
        /**
         * The single type that represents every value seen for this field so far, folded in arrival order —
         * unlike {@link #types} (an unordered set, resolved only at the end by {@link #resolveType}), this is
         * updated incrementally so {@link #addType} can tell exactly which value moved it and to what, the
         * same question {@code CsvSchemaInferrer.narrowCandidate} answers for CSV. {@code null} until the
         * first non-null value.
         */
        DataType runningType;
        /**
         * Whether a long-shaped value outside the range a double represents exactly has been seen for
         * this field. Gates a reported long/double merge so an ordinary field mixing whole numbers and
         * decimals (e.g. {@code 1}, {@code 2}, {@code 1.5}) is not flagged — nothing is actually lost
         * there, since every value round-trips through double exactly. See {@link #addLongType}.
         */
        boolean sawPrecisionLosingLong;
        private int journaledEpoch = -1;

        /** Saves this field's state the first time the current record changes it. */
        void journal() {
            if (journaledEpoch != recordEpoch) {
                journaledEpoch = recordEpoch;
                journal.add(new FieldSnapshot(this, EnumSet.copyOf(types), isArray, nullable, runningType, sawPrecisionLosingLong));
            }
        }

        FieldInfo(FieldInfo parent, String name) {
            // fields holds the root too, so this admits exactly maxFields fields below it.
            if (fields.size() > maxFields) {
                throw new FieldCapExceeded();
            }
            charge(fieldBytes(name));
            this.parent = parent;
            this.name = name;
            this.idx = fields.size();
            fields.add(this);
            if (lineCount > 0) {
                // Field appearing after the first lines.
                nullable = true;
            }
        }

        FieldInfo getChild(String name) {
            if (children == null) {
                children = new LinkedHashMap<>();
            }
            return children.computeIfAbsent(name, (n) -> new FieldInfo(this, n));
        }

        /**
         * Dotted path from the root, or {@code null} for the root itself; labels a reported {@link Widening}.
         * Walks {@link #parent} on demand rather than being cached per node: a widen is rare, so paying the
         * walk only then (and iteratively, not recursively, so a pathologically deep chain can't overflow the
         * stack either) beats charging every node — including ones that never widen — the O(path length)
         * string it would take to cache this eagerly.
         */
        String fullName() {
            if (parent == null) {
                return null;
            }
            Deque<String> segments = new ArrayDeque<>();
            for (FieldInfo node = this; node.parent != null; node = node.parent) {
                segments.push(node.name);
            }
            StringBuilder path = new StringBuilder();
            for (String segment : segments) {
                if (path.isEmpty() == false) {
                    path.append('.');
                }
                path.append(segment);
            }
            return path.toString();
        }

        /**
         * Records one sampled value's type, updating the running fold and reporting a {@link Widening} the
         * moment it moves to {@link DataType#KEYWORD} — gated exactly like {@code SchemaReconciliation}'s
         * cross-file {@code emitKeywordFallbackWarnings}: a lossless promotion (e.g. {@code integer ->
         * long}) stays silent. The first value a field ever sees never widens anything (there is nothing
         * yet to move away from), matching {@code CsvSchemaInferrer.narrowCandidate}'s treatment of an
         * unconfirmed column. A {@code long}/{@code double} merge is handled by {@link #addLongType}
         * instead (for a {@code LONG} value) or below (for a {@code DOUBLE} value arriving after a
         * {@code LONG} already settled the field) — see that method's javadoc for why the two are split.
         * <p>
         * A type already contributing to the fold changes nothing if seen again — {@code join} is
         * idempotent — so re-seeing it is skipped before the join, both as an optimization and because
         * {@code updated != previous} below only ever holds on a genuinely new type: {@code previous}
         * already absorbed every type seen so far, so joining it with one of those again is a no-op.
         * {@code value} is a {@link CheckedSupplier} rather than a plain {@code String} so the caller (a scalar
         * token in the hot inference loop) only pays for materializing it when a {@link Widening} is
         * actually about to be built — rare, since most values confirm a field's already-settled type.
         * Safe to resolve synchronously here (never stored past this call): the backing
         * {@code JsonParser} stays positioned on the current token for the whole call.
         */
        void addType(DataType type, int row, CheckedSupplier<String, IOException> value) throws IOException {
            journal();
            fieldsSeen.set(idx);
            if (types.add(type) == false) {
                return;
            }
            DataType previous = runningType;
            DataType updated = previous == null ? type : TypeWidening.join(previous, type);
            if (previous != null) {
                boolean becameKeyword = updated == DataType.KEYWORD && updated != previous;
                // Only the DOUBLE side of a long/double merge reaches here — see addLongType for the
                // LONG side, including the repeat-value case this method's types.add-gated shape can't see.
                boolean becameLongDoubleMerge = updated == DataType.DOUBLE
                    && type == DataType.DOUBLE
                    && types.contains(DataType.LONG)
                    && sawPrecisionLosingLong;
                if (becameKeyword) {
                    widenings.add(new Widening(fullName(), previous, updated, value.get(), row));
                } else if (becameLongDoubleMerge) {
                    widenings.add(new Widening(fullName(), previous, updated, value.get(), row));
                }
            }
            runningType = updated;
        }

        /**
         * Like {@link #addType}, but for a {@code LONG}-typed value, which is the only type that needs
         * to track precision-loss risk: whether any long-shaped value's magnitude exceeds what a
         * {@code double} represents exactly (see {@link #sawPrecisionLosingLong}). Takes the primitive
         * {@code longValue} Jackson has already parsed, rather than text, because that check must run on
         * every {@code LONG} value — including a repeat one, when {@code type} is already a member of
         * {@link #types} and {@link #addType}'s {@code types.add}-gated shape would otherwise never look
         * at it again — and a primitive comparison costs nothing there the common case needs to pay for
         * with a materialized string.
         * <p>
         * A merge is only reported when {@link #sawPrecisionLosingLong} is true: a field mixing whole
         * numbers and decimals entirely within the range a double represents exactly (e.g. {@code 1},
         * {@code 2}, {@code 1.5}) must not be flagged, since nothing is actually lost there. The merge
         * usually surfaces on the call that adds {@code LONG} to {@link #types} for the first time, with
         * {@code DOUBLE} already a member (the symmetric case — {@code DOUBLE} arriving after
         * {@code LONG} — is {@link #addType}'s). But membership alone isn't the whole story: the latch
         * can flip on a call whose type is already a member — a second, larger {@code LONG} crossing
         * 2^53 after a smaller one already settled the field on {@code LONG} — and {@code types.add}
         * returning {@code false} for that call would otherwise hide the merge behind the early return.
         * Handled there explicitly, reporting {@code LONG} as both the shape of this value and the
         * field's prior committed type, since a repeat {@code LONG} call can only be reached once the
         * field is already settled on {@code LONG}.
         */
        void addLongType(int row, long longValue, CheckedSupplier<String, IOException> value) throws IOException {
            journal();
            fieldsSeen.set(idx);
            boolean precisionLatchJustSet = false;
            if (sawPrecisionLosingLong == false) {
                sawPrecisionLosingLong = longValue > MAX_SAFE_DOUBLE_INTEGER || longValue < -MAX_SAFE_DOUBLE_INTEGER;
                precisionLatchJustSet = sawPrecisionLosingLong;
            }
            if (types.add(DataType.LONG) == false) {
                if (precisionLatchJustSet && types.contains(DataType.DOUBLE)) {
                    widenings.add(new Widening(fullName(), DataType.LONG, DataType.DOUBLE, value.get(), row));
                }
                return;
            }
            DataType previous = runningType;
            DataType updated = previous == null ? DataType.LONG : TypeWidening.join(previous, DataType.LONG);
            if (previous != null) {
                boolean becameKeyword = updated == DataType.KEYWORD && updated != previous;
                boolean becameLongDoubleMerge = updated == DataType.DOUBLE && types.contains(DataType.DOUBLE) && sawPrecisionLosingLong;
                if (becameKeyword) {
                    widenings.add(new Widening(fullName(), previous, updated, value.get(), row));
                } else if (becameLongDoubleMerge) {
                    // previous can equal updated here (field already DOUBLE from a genuine decimal,
                    // now seeing its first — precision-losing — LONG): report LONG, this value's own
                    // shape, rather than previous, since fromType == toType == DOUBLE says nothing.
                    DataType fromType = previous == updated ? DataType.LONG : previous;
                    widenings.add(new Widening(fullName(), fromType, updated, value.get(), row));
                }
            }
            runningType = updated;
        }

        DataType resolveType() {
            return resolveObservedTypes(types);
        }
    }

    /** Every {@code long} at or below this magnitude round-trips through {@code double} exactly. */
    private static final long MAX_SAFE_DOUBLE_INTEGER = 1L << 53;

    /**
     * The single type that represents everything observed for one field.
     * <p>
     * The rule is {@link TypeWidening}'s, folded over the observed set: this rail decides which types
     * it saw, not what they combine to, and the combining is the same question reconciliation answers
     * when two files disagree. Folding in any order is safe because the lattice is a join-semilattice,
     * which matters here — a JSON field's types arrive in whatever order the file happens to list them.
     * <p>
     * An empty set means the field was only ever an object or an always-empty array, which is not a
     * scalar column at all; that is this method's answer to give because the lattice has no bottom
     * element to represent "nothing observed".
     */
    static DataType resolveObservedTypes(EnumSet<DataType> observed) {
        if (observed.isEmpty()) {
            // Can happen with parent and always-empty array
            return DataType.UNSUPPORTED;
        }
        DataType resolved = null;
        for (DataType type : observed) {
            resolved = resolved == null ? type : TypeWidening.join(resolved, type);
        }
        return resolved;
    }

    /**
     * Types one string value.
     * <p>
     * Kept out of {@link #inferValueSchema} deliberately. That method carries the per-value token
     * switch for every field of every sampled line, and it is small enough for the JIT to inline;
     * growing it with this body measurably slowed the whole switch, including the string field that
     * never reaches the date parse at all.
     * <p>
     * The KEYWORD short-circuit is what keeps a string field cheap: once a field is known to hold
     * strings, no later value pays a date parse. Without it every sampled value of a keyword column
     * would be parsed as a date and the result thrown away.
     */
    private void inferStringType(FieldInfo field, String text) throws IOException {
        if (field.types.contains(DataType.KEYWORD)) {
            field.addType(DataType.KEYWORD, lineCount + 1, () -> text);
            return;
        }
        TemporalAccessor parsed = tryParseDateTime(text);
        DataType type = parsed == null ? DataType.KEYWORD : forcesDateNanos(parsed) ? DataType.DATE_NANOS : DataType.DATETIME;
        field.addType(type, lineCount + 1, () -> text);
    }

    /**
     * Parses a string as a datetime, returning the parse result so the caller can tell millisecond
     * timestamps from nanosecond ones without paying a second parse. Returns null when the string is
     * not a datetime at all. We filter out 4-digit years accepted by strict_date_optional_time
     * and other Iso8601 parsers where {@code MONTH_OF_YEAR} is optional. These are the only 4-digit values they
     * accept, and we don't want to treat an all-4-digit column as DATETIME.
     */
    private TemporalAccessor tryParseDateTime(String text) {
        if (dateFormatter == STRICT_DATE_OPTIONAL_TIME) {
            if (text.length() == 4 && text.chars().allMatch(Character::isDigit)) {
                return null;
            }
        }
        return dateFormatter.tryParse(text);
    }

    /**
     * Whether a parsed timestamp must be read as {@code date_nanos} to survive intact.
     * <p>
     * Only asked on the default ISO rail, mirroring the 4-digit-year filter above: when the file
     * declares its own {@code datetime_format} the user has expressed intent about how their
     * timestamps are written, and declaring the schema is the way to ask for nanoseconds. It also
     * keeps us from flipping a column onto a decode rail that the custom pattern may not parse.
     */
    private boolean forcesDateNanos(TemporalAccessor parsed) {
        return dateFormatter == STRICT_DATE_OPTIONAL_TIME && TemporalInference.forcesDateNanos(parsed);
    }
}
