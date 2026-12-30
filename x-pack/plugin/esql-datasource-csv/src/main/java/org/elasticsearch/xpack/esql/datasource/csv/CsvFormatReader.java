/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.csv;

import com.fasterxml.jackson.core.JsonToken;
import com.fasterxml.jackson.core.StreamReadConstraints;
import com.fasterxml.jackson.core.io.NumberInput;
import com.fasterxml.jackson.databind.MappingIterator;
import com.fasterxml.jackson.dataformat.csv.CsvMapper;
import com.fasterxml.jackson.dataformat.csv.CsvParser;
import com.fasterxml.jackson.dataformat.csv.CsvSchema;

import org.apache.lucene.document.InetAddressPoint;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.UnicodeUtil;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.logging.HeaderWarning;
import org.elasticsearch.common.network.InetAddresses;
import org.elasticsearch.common.time.DateFormatter;
import org.elasticsearch.common.time.DateFormatters;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BlockUtils;
import org.elasticsearch.compute.data.BooleanBlock;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.DoubleBlock;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.data.Utf8Sanitizer;
import org.elasticsearch.compute.operator.CloseableIterator;
import org.elasticsearch.core.Booleans;
import org.elasticsearch.core.IOUtils;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.xpack.esql.EsqlIllegalArgumentException;
import org.elasticsearch.xpack.esql.core.InvalidArgumentException;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.util.Check;
import org.elasticsearch.xpack.esql.core.util.DateUtils;
import org.elasticsearch.xpack.esql.datasources.ExternalSourceSettings;
import org.elasticsearch.xpack.esql.datasources.SchemaSampleStream;
import org.elasticsearch.xpack.esql.datasources.SourceStatisticsSerializer;
import org.elasticsearch.xpack.esql.datasources.SyntheticColumns;
import org.elasticsearch.xpack.esql.datasources.TextAggregatePushdownSupport;
import org.elasticsearch.xpack.esql.datasources.cache.ColumnStatsAccumulator;
import org.elasticsearch.xpack.esql.datasources.cache.CountingInputStream;
import org.elasticsearch.xpack.esql.datasources.cache.ExternalStats;
import org.elasticsearch.xpack.esql.datasources.cache.ExternalStatsCapture;
import org.elasticsearch.xpack.esql.datasources.cache.StripeStatsHarvester;
import org.elasticsearch.xpack.esql.datasources.cache.TextFormatStats;
import org.elasticsearch.xpack.esql.datasources.spi.AggregatePushdownSupport;
import org.elasticsearch.xpack.esql.datasources.spi.BufferingPageIterator;
import org.elasticsearch.xpack.esql.datasources.spi.ByteRegionInputStream;
import org.elasticsearch.xpack.esql.datasources.spi.Configured;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.DeclaredTypeCoercions;
import org.elasticsearch.xpack.esql.datasources.spi.ErrorExcerpts;
import org.elasticsearch.xpack.esql.datasources.spi.ErrorPolicy;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalClientException;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalException;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalFailures;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReadCounters;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.HeapEstimates;
import org.elasticsearch.xpack.esql.datasources.spi.PassThroughRowPositionStrategy;
import org.elasticsearch.xpack.esql.datasources.spi.RecordSplitter;
import org.elasticsearch.xpack.esql.datasources.spi.RowPositionStrategy;
import org.elasticsearch.xpack.esql.datasources.spi.SegmentableFormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.SimpleSourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.SkipWarnings;
import org.elasticsearch.xpack.esql.datasources.spi.SourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.SourceStatistics;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.datasources.spi.StripeColumnScope;
import org.elasticsearch.xpack.esql.datasources.spi.StripeStatsSink;
import org.elasticsearch.xpack.esql.datasources.spi.TextObjectCheck;
import org.elasticsearch.xpack.esql.datasources.spi.WidenedColumn;
import org.elasticsearch.xpack.esql.datasources.spi.WithinFileWideningWarnings;
import org.elasticsearch.xpack.esql.type.EsqlDataTypeConverter;

import java.io.BufferedReader;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.PushbackInputStream;
import java.io.Reader;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.time.DateTimeException;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.time.temporal.TemporalAccessor;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.StringJoiner;
import java.util.function.Consumer;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * CSV/TSV format reader for external datasources.
 *
 * <h2>File format</h2>
 * <ul>
 *   <li>First non-comment line: schema — {@code column:type} pairs separated by the delimiter
 *   <li>Subsequent lines: data rows
 *   <li>A present but empty field ({@code a,,c}) reads as {@code null} on every type — unless the column is
 *       {@code keyword}/{@code text} in a schema the dataset <em>declares strictly</em> ({@code mappings} with
 *       {@code dynamic: false}, the only form the resolver treats as a declaration), in which case it reads as
 *       the empty string. So a blank cell means the same thing whatever the other rows of its column happen to
 *       hold, and the empty string is only produced where someone asked for a string column. Setting
 *       {@code null_value} to the empty string forces {@code null} even there. A missing field (row shorter
 *       than the schema) is always {@code null}
 *   <li>Lines starting with the comment prefix (default {@code //}) are skipped
 * </ul>
 *
 * <h2>Supported types</h2>
 * {@code integer} ({@code int}, {@code i}), {@code long} ({@code l}),
 * {@code double} ({@code d}), {@code keyword} ({@code k}, {@code string}, {@code s}),
 * {@code text} ({@code txt}), {@code boolean} ({@code bool}),
 * {@code datetime} ({@code date}, {@code dt}), {@code date_nanos} ({@code dn}),
 * {@code ip}, {@code version} ({@code v}), {@code null} ({@code n}).
 *
 * <h2>Configurable options</h2>
 * All options are set via the {@code WITH} clause and parsed by {@link #withConfig(Map)}.
 *
 * <table>
 *   <caption>CSV options</caption>
 *   <tr><th>ES/ESQL key</th><th>Default</th><th>Description</th></tr>
 *   <tr><td>{@code delimiter}</td><td>{@code ,}</td><td>Field separator character</td></tr>
 *   <tr><td>{@code mode}</td><td>{@code quoted} ({@code .csv}) / {@code plain} ({@code .tsv})</td>
 *       <td>Named preset for how a separator-that-is-data is written: {@code quoted} (fields wrap in
 *           the quote character, RFC 4180), {@code escaped} (backslash sequences, {@code \N} null —
 *           database text exports), or {@code plain} (every byte literal). A preset over
 *           the {@code quote}/{@code escape} knobs; see the override matrix below.</td></tr>
 *   <tr><td>{@code quote}</td><td>{@code "}</td><td>Quoting character; setting it turns quoting on
 *           regardless of {@code mode}, the literal {@code none} turns it off (overrides the preset)</td></tr>
 *   <tr><td>{@code escape}</td><td>{@code \}</td><td>Escape character; setting it turns escaping on
 *           regardless of {@code mode}, the literal {@code none} turns it off (overrides the preset)</td></tr>
 *   <tr><td>{@code comment}</td><td>{@code //}</td><td>Line comment prefix</td></tr>
 *   <tr><td>{@code null_value}</td><td>(unset)</td><td>Token whose exact match reads as {@code null}. Unset by
 *           default, which installs no such token. The empty string is a legal value for it: it is how a blank
 *           cell is forced to {@code null} on a {@code keyword}/{@code text} column of a strictly declared
 *           schema (blank cells already read as {@code null} everywhere else)</td></tr>
 *   <tr><td>{@code encoding}</td><td>{@code UTF-8}</td><td>Character encoding</td></tr>
 *   <tr><td>{@code datetime_format}</td><td>ISO-8601 / epoch</td><td>Custom datetime pattern</td></tr>
 *   <tr><td>{@code max_field_size}</td><td>10 MB</td><td>OOM protection; max bytes per field</td></tr>
 *   <tr><td>{@code multi_value_syntax}</td><td>{@code none}</td>
 *       <td>Multi-value field syntax; see "Bracket multi-value syntax" below for the
 *           {@code brackets} opt-in and the element-splitter rules (always comma, even for TSV).</td></tr>
 *   <tr><td>{@code schema_sample_size}</td><td>40,000</td><td>Number of rows to sample for type inference</td></tr>
 *   <tr><td>{@code header_row}</td><td>{@code true}</td>
 *       <td>When {@code true} (default), the first non-comment, non-blank record after
 *           {@code skip_rows} names the columns. When {@code false}, no header row is read;
 *           column names are synthesized from {@code column_prefix} and types are inferred
 *           from the sample.</td></tr>
 *   <tr><td>{@code skip_rows}</td><td>{@code 0}</td>
 *       <td>Number of leading <em>content</em> records to discard on the first split of each
 *           file, after gzip unwrap. Blank and comment-prefix records do not count toward N.
 *           Applied before {@code header_row}. Default {@code 0}; maximum {@code 1000}.</td></tr>
 *   <tr><td>{@code column_prefix}</td><td>{@code col}</td>
 *       <td>Prefix for synthesized column names when {@code header_row} is {@code false};
 *           a 0-based counter is appended (e.g. {@code col0, col1, col2, ...}). Ignored when
 *           {@code header_row} is {@code true}. An empty prefix yields purely numeric names
 *           ({@code 0, 1, 2, ...}) which must be backtick-quoted in ES|QL queries.</td></tr>
 *   <tr><td>{@code trim_spaces}</td><td>{@code false}</td>
 *       <td>When {@code true}, surrounding ASCII whitespace is trimmed from field values. Default
 *           {@code false} keeps values verbatim (RFC 4180 — spaces are part of a field). Applies to
 *           string content only; typed columns tolerate padding regardless.</td></tr>
 *   <tr><td>{@code pad_short_rows}</td><td>{@code false}</td>
 *       <td>When {@code true}, a row that stops before the file's width is read with its missing trailing fields
 *           as {@code null}, and padded rows are reported by warnings, up to the warning cap. Default {@code false}: such a row is a
 *           row error like a wider one, which {@code error_mode} then decides the fate of — a padded
 *           {@code null} cannot be told from one the file carries, so padding is the user's to ask for.</td></tr>
 * </table>
 *
 * <h2>Mode, quote and escape — the override matrix</h2>
 * {@code mode} is a named preset over two independent knobs: <em>quoting</em> (may a field be wrapped
 * in the quote character?) and <em>escaping</em> (is the escape character consulted?). Explicit
 * {@code quote}/{@code escape} keys always override the preset, so any combination is reachable. There
 * is no coherence check — an override that produces a wrong read is the user's to own.
 * <table>
 *   <caption>Resolved (quoting, escaping) and what each combination does</caption>
 *   <tr><th>{@code (quoting, escaping)}</th><th>Reached by</th><th>Behavior</th></tr>
 *   <tr><td>{@code (true, true)}</td><td>{@code mode: quoted} (default for {@code .csv})</td>
 *       <td>RFC 4180 quoting; backslash escapes inside quoted fields (spreadsheet / enclosed-and-escaped)</td></tr>
 *   <tr><td>{@code (false, true)}</td><td>{@code mode: escaped}</td>
 *       <td>No quoting; escape + delimiter stays in one field; C-style value decode
 *       ({@code \t \n \\}, {@code \N} → null; database text exports)</td></tr>
 *   <tr><td>{@code (false, false)}</td><td>{@code mode: plain} (default for {@code .tsv})</td>
 *       <td>No quoting, no escaping; every byte literal — a field cannot contain the delimiter or a
 *           newline. Never silently corrupts input.</td></tr>
 *   <tr><td>{@code (true, false)}</td><td>{@code mode: quoted, escape: none} (no preset name)</td>
 *       <td>Pure RFC 4180: quoting with embedded-quote doubling only, backslash left as data
 *           (a Windows path inside quotes survives intact)</td></tr>
 * </table>
 * Examples of overrides: {@code mode: plain, quote: "\""} turns quoting on for an otherwise-plain
 * file; {@code mode: escaped, quote: "\""} adds quoting to backslash-escaped data (which then parses as
 * {@code (true, true)} — the C-style decode no longer runs).
 * <p>
 * The two knobs are independent: an override touches only its own knob and leaves the other at the
 * mode's preset. So {@code quote: none} on a {@code .csv} yields {@code (false, true)} — no quoting,
 * but escaping stays on (harmless on data without backslash sequences; for fully-literal reading use
 * {@code mode: plain}, or also pass {@code escape: none}).
 * <p>
 * Two client-facing notices (the channel the query author actually sees, not a DEBUG log) guard the
 * escape-decode foot-guns. (1) When decoding is off and a sampled value is the whole-field {@code \N}
 * null marker — {@code plain}, or {@code quoted} with {@code escape: none}, where the marker reaches
 * the sample literally — a data-driven hint on {@link SourceMetadata#warnings()} nudges toward
 * {@code mode: escaped}. (2) When {@code mode: escaped} is combined with a {@code quote} override
 * (resolving to {@code (true, true)}, which hands the escape char to Jackson so {@code \N} is
 * rewritten before the sample exists and the data scan can't see it), a deterministic notice on
 * {@link #configWarnings()} states that the decode was disabled. Both are decided off the request
 * thread, so the resolver buffers them onto the resolution instead of writing headers here.
 *
 * <h2>Bracket multi-value syntax</h2>
 * When {@code multi_value_syntax} is {@code brackets}, array-like values support:
 * <ul>
 *   <li>{@code [a,b,c]} — unquoted elements</li>
 *   <li>{@code ["a","b","c"]} — quoted elements (quotes stripped)</li>
 *   <li>{@code [a,"b,c"]} — mixed; commas inside quotes are literal</li>
 * </ul>
 * <p>With comma delimiter, a cell like {@code [hello,world]} is treated as one column:
 * commas inside {@code [...]} are not column delimiters.
 *
 * <h2>Error handling</h2>
 * Controlled by {@link ErrorPolicy} and its {@link ErrorPolicy.Mode}:
 * <table>
 *   <caption>Error modes</caption>
 *   <tr><th>ES/ESQL key</th><th>Behaviour</th></tr>
 *   <tr><td>{@code fail_fast}</td><td>Abort on first error (default)</td></tr>
 *   <tr><td>{@code skip_row}</td><td>Drop the entire bad row</td></tr>
 *   <tr><td>{@code null_field}</td><td>Null-fill unparseable fields, keep the row; structural failures
 *       (tokeniser error, row-shape mismatch, field over {@code max_field_size}) still drop the row</td></tr>
 * </table>
 *
 * <h2>Examples</h2>
 * A dataset is read with {@code FROM <dataset>}; the settings below are dataset configuration, not query syntax.
 * <ul>
 *   <li>A tab-separated export that tolerates bad rows: {@code delimiter=\t}, {@code error_mode=skip_row},
 *       {@code max_errors=100}</li>
 *   <li>A column holding {@code [a,b,c]} arrays: {@code multi_value_syntax=brackets}</li>
 *   <li>A gzipped file with no header line: {@code header_row=false}</li>
 *   <li>Two prose lines then a header: {@code skip_rows=2}, {@code header_row=true}</li>
 * </ul>
 *
 * <p>Works with any {@link org.elasticsearch.xpack.esql.datasources.spi.StorageProvider}
 * (HTTP, S3, local filesystem).
 */
public class CsvFormatReader implements SegmentableFormatReader {

    /**
     * The schema-sampling default this reader applies when the setting is absent, surfaced from
     * {@link CsvSchemaInferrer} so the registration-time bound on {@code schema_sample_size} can be pinned against
     * it. The bound must never sit below any reader's default, or the validator forbids the very value the reader
     * uses when the user says nothing.
     */
    public static final int DEFAULT_SCHEMA_SAMPLE_SIZE = CsvSchemaInferrer.DEFAULT_SAMPLE_SIZE;

    private static final Logger logger = LogManager.getLogger(CsvFormatReader.class);

    private static final int READER_BUFFER_SIZE = 64 * 1024;

    /** Sentinel passed to {@link CsvBatchIterator#onRowError} when the offending row could not be tokenised. */
    private static final String[] EMPTY_ROW = new String[0];

    /**
     * Shared empty {@link BytesRef} stored for a present-but-empty string cell. Safe to share across
     * rows and blocks because block builders copy the bytes on append; nothing mutates this instance.
     */
    private static final BytesRef EMPTY_STRING = new BytesRef(BytesRef.EMPTY_BYTES);

    /**
     * Value for an empty ELEMENT of a bracket multi-value cell ({@code [a,,c]}, {@code [a,"",c]}): the empty string
     * on {@code KEYWORD}/{@code TEXT}, {@code null} on every other type (which has no empty representation).
     * <p>Deliberately NOT subject to the whole-cell rule in {@link CsvBatchIterator#presentEmptyCell}: an element
     * is one entry of a list whose length the user can observe, so turning it into {@code null} would change the
     * cell's cardinality (a multi-value block cannot hold a null entry), not just a value's spelling.
     */
    private static Object presentEmptyElement(DataType dataType) {
        return DataType.isString(dataType) ? EMPTY_STRING : null;
    }

    /**
     * Reused {@link DateFormatter} that delegates to ES's hand-rolled
     * {@code Iso8601DateTimeParser}: covers the {@code YYYY-MM-DDTHH:MM:SS[.fff][Z|+HH:MM]} family
     * (plus date-only inputs like {@code YYYY-MM-DD}) without the {@link DateTimeFormatter}
     * {@code Parsed} HashMap allocation and copy that dominates {@code tryParseDatetime} on
     * datetime-heavy queries. Space-separated {@code YYYY-MM-DD HH:MM:SS} inputs are NOT
     * accepted by this parser and are handled separately by
     * {@link #tryParseSpaceSeparatedDatetimeMillis(String)}.
     * <p>
     * Note: deliberately not chained with {@code .withZone(UTC)} (unlike
     * {@code DateUtils.UTC_DATE_TIME_FORMATTER}). The downstream {@code DateFormatters.from} call
     * already defaults to {@link ZoneOffset#UTC} when the parsed accessor carries no zone, so the
     * extra {@code withZone} call would only allocate a second {@link DateFormatter} for no
     * behavioural difference on this hot path. A zoned formatter also declines every
     * {@link DateFormatter#tryParseMillis}, which would turn {@link #tryParseIsoDate} off.
     */
    private static final DateFormatter ISO_DATETIME_FAST_FORMATTER = DateFormatter.forPattern("strict_date_optional_time");

    /**
     * Sentinel returned by {@link #tryParseSpaceSeparatedDatetimeMillis(String)} when the input
     * does not match the supported space-separated template. {@link Long#MIN_VALUE} is chosen
     * because it cannot be produced by a legal {@code YYYY-MM-DD HH:MM:SS} value (the
     * {@link LocalDateTime} range tops out billions of years before that millisecond).
     */
    static final long FAST_PATH_MISS = Long.MIN_VALUE;

    /**
     * Hand-rolled fast parser for {@code YYYY-MM-DD HH:MM:SS} (length 19) and
     * {@code YYYY-MM-DD HH:MM:SS.fff} (length 23). Returns the epoch millisecond value, or
     * {@link #FAST_PATH_MISS} if {@code value} does not match the supported template (caller
     * then falls through to the general-purpose parser).
     * <p>
     * This is the documented hot path on datetime-heavy queries that filter, sort or group by
     * a space-separated DATETIME column: the JDK {@link DateTimeFormatter} builds a {@code Parsed}
     * intermediate (HashMap keyed by {@code TemporalField}) and copies it during resolve,
     * accounting for ~16% of CPU on profiled CSV scans even though the input is fixed-width and
     * can be parsed in a constant number of digit comparisons.
     * <p>
     * Only inputs that yield the same epoch milliseconds as
     * {@link DateUtils#asDateTime(String)} are accepted; any rejected input still goes through
     * the original parser, preserving the existing surface contract.
     */
    static long tryParseSpaceSeparatedDatetimeMillis(String value) {
        int len = value.length();
        if (len != 19 && len != 23) {
            return FAST_PATH_MISS;
        }
        if (value.charAt(4) != '-'
            || value.charAt(7) != '-'
            || value.charAt(10) != ' '
            || value.charAt(13) != ':'
            || value.charAt(16) != ':') {
            return FAST_PATH_MISS;
        }
        int year = parseFixedDigits(value, 0, 4);
        int month = parseFixedDigits(value, 5, 2);
        int day = parseFixedDigits(value, 8, 2);
        int hour = parseFixedDigits(value, 11, 2);
        int minute = parseFixedDigits(value, 14, 2);
        int second = parseFixedDigits(value, 17, 2);
        if ((year | month | day | hour | minute | second) < 0) {
            return FAST_PATH_MISS;
        }
        int millis = 0;
        if (len == 23) {
            if (value.charAt(19) != '.') {
                return FAST_PATH_MISS;
            }
            millis = parseFixedDigits(value, 20, 3);
            if (millis < 0) {
                return FAST_PATH_MISS;
            }
        }
        // LocalDateTime.of validates calendar bounds (month 1..12, day-of-month per month, leap
        // years etc.). Trapping the DateTimeException here keeps the fast path side-effect-free on
        // invalid dates: the caller falls through to the general-purpose Stage 3 parser, which
        // preserves the existing DateUtils.asDateTime semantics (including the user-facing
        // "Failed to parse" error message it produces for genuinely invalid inputs).
        try {
            LocalDateTime ldt = LocalDateTime.of(year, month, day, hour, minute, second);
            return ldt.toInstant(ZoneOffset.UTC).toEpochMilli() + millis;
        } catch (DateTimeException e) {
            return FAST_PATH_MISS;
        }
    }

    /**
     * Parses {@code count} consecutive ASCII decimal digits starting at {@code offset} and
     * returns the integer value, or {@code -1} if any character is outside {@code '0'..'9'}.
     * Used by the datetime fast path so a non-digit triggers a fall-through instead of an
     * exception.
     */
    private static int parseFixedDigits(String value, int offset, int count) {
        int result = 0;
        for (int i = 0; i < count; i++) {
            char c = value.charAt(offset + i);
            if (c < '0' || c > '9') {
                return -1;
            }
            result = result * 10 + (c - '0');
        }
        return result;
    }

    /** Longest cell {@link #tryParseIsoDate} takes: {@code YYYY-MM-DDTHH:MM:SS.fffffffff+HH:MM}. */
    private static final int MAX_ISO_DATE_LENGTH = 35;

    /**
     * Allocation-free parse of a UTF-8 ISO-8601 date cell to the epoch millis or nanos the String path
     * ({@code tryParseDatetime} / {@code tryParseDateNanos}) yields for a column without a format;
     * {@link DateFormatter#DECLINED} defers to that path.
     * Millis also take the {@link #tryParseSpaceSeparatedDatetimeMillis} shapes, with the space in {@code b} swapped
     * for a {@code T} during the parse only.
     */
    static long tryParseIsoDate(byte[] b, int len, boolean nanos) {
        if (nanos) {
            return EsqlDataTypeConverter.DEFAULT_DATE_NANOS_FORMATTER.tryParseNanos(b, 0, len);
        }
        boolean space = (len == 19 || (len == 23 && b[19] == '.' && b[22] >= '0' && b[22] <= '9')) && b[10] == ' ';
        if (space) {
            b[10] = 'T';
        }
        long millis = ISO_DATETIME_FAST_FORMATTER.tryParseMillis(b, 0, len);
        if (space) {
            b[10] = ' ';
        }
        return millis;
    }

    /** Cheap necessary condition for {@link #tryParseIsoDate} to take a cell; one failing it is spared the UTF-8 copy. */
    static boolean isIsoDateShaped(char[] buf, int start, int len, boolean nanos) {
        return len >= 10
            && len <= MAX_ISO_DATE_LENGTH
            && buf[start + 4] == '-'
            && (len == 10
                || (len >= 19 && (buf[start + 10] == 'T' || (nanos == false && buf[start + 10] == ' ' && (len == 19 || len == 23)))));
    }

    static final String CONFIG_DELIMITER = "delimiter";
    static final String CONFIG_MODE = "mode";
    static final String CONFIG_QUOTE = "quote";
    static final String CONFIG_ESCAPE = "escape";
    static final String CONFIG_COMMENT = "comment";
    static final String CONFIG_NULL_VALUE = "null_value";
    static final String CONFIG_ENCODING = "encoding";
    static final String CONFIG_DATETIME_FORMAT = "datetime_format";
    static final String CONFIG_MAX_FIELD_SIZE = "max_field_size";
    static final String CONFIG_MULTI_VALUE_SYNTAX = "multi_value_syntax";
    static final String CONFIG_HEADER_ROW = "header_row";
    static final String CONFIG_COLUMN_PREFIX = "column_prefix";
    static final String CONFIG_TRIM_SPACES = "trim_spaces";
    static final String CONFIG_SCHEMA_SAMPLE_SIZE = "schema_sample_size";
    static final String CONFIG_SKIP_ROWS = "skip_rows";
    static final String CONFIG_SCHEMA_MAX_FIELDS = "schema_max_fields";
    static final String CONFIG_MULTILINE_FIELDS = "multiline_fields";
    static final String CONFIG_PAD_SHORT_ROWS = "pad_short_rows";

    /** Context prefix {@link ExternalFailures#surface} puts on an I/O failure of the record iterator. */
    static final String READ_RECORD_FAILURE = "Failed to read CSV record";

    /**
     * The start of Jackson's {@code StreamReadConstraints.maxStringLength} violation message. Jackson formats the numbers
     * with the default locale, hence {@code \p{Nd}}; {@link Integer#parseInt} reads any Unicode decimal digits.
     */
    private static final Pattern JACKSON_FIELD_TOO_LONG = Pattern.compile(
        "String value length \\((\\p{Nd}+)\\) exceeds the maximum allowed \\((\\p{Nd}+),"
    );

    /**
     * Jackson's reference to the constraint that tripped, such as {@code , from `StreamReadConstraints.getMaxStringLength()`}.
     * {@link #rowErrorReason} strips it from any message {@link #JACKSON_FIELD_TOO_LONG} does not match, so a reworded
     * Jackson message still does not name a Jackson class.
     */
    private static final Pattern JACKSON_CONSTRAINT_REFERENCE = Pattern.compile(",?\\s*from\\s+`?StreamReadConstraints[\\w.()]*`?");

    /**
     * What a row narrower than the file's width is called, in the error that rejects it and in the warning that
     * reports it padded. One constant so the two cannot drift apart, and so a test can pin either by naming the
     * fault rather than by quoting a sentence.
     */
    static final String MISSING_TRAILING_FIELDS = "missing trailing fields";

    /** Mode [escaped] plus an explicit [quote]: the PUT-time error and the read-time warning say the same thing. */
    static final String ESCAPED_WITH_QUOTE_MESSAGE =
        "[quote] turns off the [escaped] mode's \\N and \\t decoding; remove [quote] to decode them";

    /** Bracketed multi-values are quoted cells that can span lines, so a promise that nothing does cannot hold. */
    static final String MULTILINE_FALSE_WITH_BRACKETS_MESSAGE =
        "[multiline_fields] [false] can't be combined with multi_value_syntax [brackets]: bracketed cells can span lines";

    /**
     * A plain dialect (no quoting, no escaping) has no syntax that could carry a line break inside a field, so declaring
     * {@code multiline_fields: true} on one changes nothing: the file is still cut and read line by line. Worth a notice,
     * since the user likely expects multi-line values to come through and they will instead surface as extra rows.
     */
    static final String PAD_SHORT_ROWS_HEADERLESS_MESSAGE =
        "[pad_short_rows] [true] has no effect without a header row: a headerless file states no width, so no row of it is short";

    static final String MULTILINE_TRUE_WITH_PLAIN_MESSAGE =
        "[multiline_fields] [true] has no effect without quoting or escaping: no field of a plain file can span lines";

    /**
     * Upper bound on {@code skip_rows}. Preambles are a handful of lines; a larger cap would
     * outrun a 64MB first split and leak leftover preamble into split 1. Must stay equal to
     * the PUT-time cap in {@code FileDataSourceValidator}.
     */
    public static final int SKIP_ROWS_MAX = 1000;

    /** Keys recognised by {@link #withConfigTrackingConsumedKeys(Map)}. */
    static final Set<String> RECOGNIZED_KEYS = Set.of(
        CONFIG_DELIMITER,
        CONFIG_MODE,
        CONFIG_QUOTE,
        CONFIG_ESCAPE,
        CONFIG_COMMENT,
        CONFIG_NULL_VALUE,
        CONFIG_ENCODING,
        CONFIG_DATETIME_FORMAT,
        CONFIG_MAX_FIELD_SIZE,
        CONFIG_MULTI_VALUE_SYNTAX,
        CONFIG_HEADER_ROW,
        CONFIG_COLUMN_PREFIX,
        CONFIG_TRIM_SPACES,
        CONFIG_SCHEMA_SAMPLE_SIZE,
        CONFIG_SKIP_ROWS,
        CONFIG_SCHEMA_MAX_FIELDS,
        CONFIG_MULTILINE_FIELDS,
        CONFIG_PAD_SHORT_ROWS
    );

    private final BlockFactory blockFactory;
    private final CsvMapper sharedCsvMapper;
    private final CsvFormatOptions options;
    /**
     * The dataset's {@code multiline_fields}: whether a quoted field or an escaped line break may span lines. Unset is
     * {@code false}, a contract that no record spans a raw newline; what follows from it is derived from this flag and
     * {@link #options} on demand, see {@link #newlineSplitting()}.
     */
    private final boolean multilineFields;
    private final String format;
    private final List<String> extensions;
    private final List<DatasetField> resolvedSchema;
    private final int schemaSampleSize;
    private final long schemaSampleBytes;
    private final int schemaMaxFields;
    /**
     * Notices this reader can raise about its own {@code WITH} options ({@code mode: escaped} with a {@code quote}
     * override, which switches the escaped decode off; {@code multiline_fields} set where it conflicts with the
     * multi-value syntax or has no effect). They are known when the options are parsed, but
     * parsing runs on the resolver's executor and again on every data node, and neither can reach the client. So they
     * are kept here and handed out through {@link #configWarnings()}, which the resolver reads once per path on every
     * resolve; they describe the options, not a file, so they never enter the per-file metadata or its cache. Empty
     * when the options raise nothing.
     */
    private final List<String> configWarnings;
    /**
     * ErrorPolicy used by the planning-time {@link #metadata} call (which has no per-query
     * {@link FormatReadContext}). Resolved from the {@code WITH} options in {@link #withConfig}
     * so a dataset configured with {@code error_mode=skip_row} also applies it to schema
     * sampling — matching common database readers' error-tolerance semantics.
     * Defaults to {@link #defaultErrorPolicy()} (FAIL_FAST), so unset implies "fail at planning
     * if the file cannot be sampled cleanly", consistent with the rest of the system.
     */
    private final ErrorPolicy effectivePolicy;
    /**
     * Node-stable identity of the row-interpretation-affecting {@code WITH} config, as produced by
     * {@link Configured#identityOf}. Used as the external-stats cache fingerprint. It is
     * deliberately derived from the canonical config rather than the parsed options or the resolved
     * schema: a data node reads only the query's projected columns and an instance-local options
     * object, so a projection/options-derived fingerprint would differ from the coordinator's and the
     * coordinator would reject the data node's shipped-back stats — silently disabling the warm
     * short-circuit in any real (coordinator != data node) cluster. Empty until {@link #withConfig} runs.
     */
    private final String canonicalConfig;
    /**
     * Identity of how the file currently being read is interpreted (see {@code ReadConfigFingerprint}), or empty when
     * the producing path had no coordinator-minted read schema. Per FILE, so it is set at the per-file seam via
     * {@link #withReadConfig} rather than at config time like {@link #canonicalConfig}. Opaque here.
     */
    private final String readConfig;
    /**
     * Per-column declared date parse-patterns, keyed by <b>physical</b> (file) column name (the caller applied any
     * {@code path} rename). Set via {@link #withDeclaredDateFormats}; empty when no column declares a {@code format}.
     * A {@link CsvBatchIterator} turns this into a per-projected-column {@link DateFormatter} array and parses those
     * columns' timestamps with the ES {@link DateFormatter} (zone-aware) instead of the ISO / file-level path.
     */
    private final Map<String, String> declaredDateFormats;
    /**
     * True when the pinned schema's provenance is {@code DECLARED} (set by {@code FileSourceFactory} from
     * {@link org.elasticsearch.xpack.esql.datasources.SchemaProvenance#DECLARED}), see
     * {@link org.elasticsearch.xpack.esql.datasources.spi.FormatReader#withDeclaredProvenanceBinding}. It decides only how
     * a HEADERLESS file binds a pinned schema: a declared one by {@code col<N>} name, with no row-width bound either
     * way -- such a file states no width, and the columns a mapping names are the positions to read rather than a
     * count of the fields a row carries -- an inferred one by position, bounded from above by the schema's width. A
     * headered file binds by its own header whatever the provenance.
     */
    private final boolean declaredProvenanceBinding;
    /**
     * True while a node that predates {@code esql_external_text_header_every_split} may read a sibling split of the same
     * query, see {@link org.elasticsearch.xpack.esql.datasources.spi.FormatReader#withHeaderBindingByProvenance}. A
     * headered file then binds as that node does: a declared schema by the header's names, an inferred one by position.
     */
    private final boolean headerBindingByProvenance;

    /**
     * When {@code true} (default), eligible non-bracket reads use the direct-to-block path that parses
     * logical records straight into typed {@code Block} builders: plain (unquoted) reads take the
     * simplest walk, and RFC 4180 quoted reads (with or without backslash escapes) take the
     * quote/escape-aware walk. Controlled by the node setting {@code esql.external.csv.direct_block.enabled}
     * via {@link #withDirectBlockEnabled(boolean)}; turning it off forces the byte-equivalent Jackson
     * bulk path everywhere.
     */
    private final boolean directBlockEnabled;

    public CsvFormatReader(BlockFactory blockFactory) {
        this(
            blockFactory,
            CsvFormatOptions.DEFAULT,
            "csv",
            List.of(".csv", ".tsv"),
            null,
            CsvSchemaInferrer.DEFAULT_SAMPLE_SIZE,
            ExternalSourceSettings.DEFAULT_SCHEMA_SAMPLE_BYTES.getBytes(),
            ExternalSourceSettings.DEFAULT_SCHEMA_MAX_FIELDS,
            ErrorPolicy.STRICT,
            "",
            "",
            true,
            Map.of(),
            false,
            false,
            List.of(),
            false
        );
    }

    public CsvFormatReader(BlockFactory blockFactory, String format, List<String> extensions) {
        this(
            blockFactory,
            CsvFormatOptions.DEFAULT,
            format,
            extensions,
            null,
            CsvSchemaInferrer.DEFAULT_SAMPLE_SIZE,
            ExternalSourceSettings.DEFAULT_SCHEMA_SAMPLE_BYTES.getBytes(),
            ExternalSourceSettings.DEFAULT_SCHEMA_MAX_FIELDS,
            ErrorPolicy.STRICT,
            "",
            "",
            true,
            Map.of(),
            false,
            false,
            List.of(),
            false
        );
    }

    public CsvFormatReader(BlockFactory blockFactory, CsvFormatOptions options, String format, List<String> extensions) {
        this(
            blockFactory,
            options,
            format,
            extensions,
            null,
            CsvSchemaInferrer.DEFAULT_SAMPLE_SIZE,
            ExternalSourceSettings.DEFAULT_SCHEMA_SAMPLE_BYTES.getBytes(),
            ExternalSourceSettings.DEFAULT_SCHEMA_MAX_FIELDS,
            ErrorPolicy.STRICT,
            "",
            "",
            true,
            Map.of(),
            false,
            false,
            List.of(),
            false
        );
    }

    private CsvFormatReader(
        BlockFactory blockFactory,
        CsvFormatOptions options,
        String format,
        List<String> extensions,
        List<DatasetField> resolvedSchema,
        int schemaSampleSize,
        long schemaSampleBytes,
        int schemaMaxFields,
        ErrorPolicy effectivePolicy,
        String canonicalConfig,
        String readConfig,
        boolean directBlockEnabled,
        Map<String, String> declaredDateFormats,
        boolean declaredProvenanceBinding,
        boolean headerBindingByProvenance,
        List<String> configWarnings,
        boolean multilineFields
    ) {
        this(
            blockFactory,
            options,
            format,
            extensions,
            resolvedSchema,
            schemaSampleSize,
            schemaSampleBytes,
            schemaMaxFields,
            effectivePolicy,
            canonicalConfig,
            readConfig,
            directBlockEnabled,
            declaredDateFormats,
            declaredProvenanceBinding,
            headerBindingByProvenance,
            configWarnings,
            multilineFields,
            createMapper(options)
        );
    }

    /**
     * Same as the options-derived constructor, but keeps {@code sharedCsvMapper}. Use when the copy
     * does not change {@link #options}: {@link #createMapper} is not cheap, and after the per-query
     * factory is never the node factory, {@link #withBlockFactory} would otherwise rebuild the mapper
     * on every file/split.
     */
    private CsvFormatReader(
        BlockFactory blockFactory,
        CsvFormatOptions options,
        String format,
        List<String> extensions,
        List<DatasetField> resolvedSchema,
        int schemaSampleSize,
        long schemaSampleBytes,
        int schemaMaxFields,
        ErrorPolicy effectivePolicy,
        String canonicalConfig,
        String readConfig,
        boolean directBlockEnabled,
        Map<String, String> declaredDateFormats,
        boolean declaredProvenanceBinding,
        boolean headerBindingByProvenance,
        List<String> configWarnings,
        boolean multilineFields,
        CsvMapper sharedCsvMapper
    ) {
        this.multilineFields = multilineFields;
        this.blockFactory = blockFactory;
        this.options = options;
        this.format = format;
        this.extensions = extensions;
        this.resolvedSchema = resolvedSchema;
        this.schemaSampleSize = schemaSampleSize;
        this.schemaSampleBytes = schemaSampleBytes;
        this.schemaMaxFields = schemaMaxFields;
        this.effectivePolicy = effectivePolicy;
        this.canonicalConfig = canonicalConfig;
        this.readConfig = readConfig == null ? "" : readConfig;
        this.directBlockEnabled = directBlockEnabled;
        this.declaredDateFormats = declaredDateFormats != null ? Map.copyOf(declaredDateFormats) : Map.of();
        this.declaredProvenanceBinding = declaredProvenanceBinding;
        this.headerBindingByProvenance = headerBindingByProvenance;
        this.configWarnings = List.copyOf(configWarnings);
        this.sharedCsvMapper = sharedCsvMapper;
    }

    /** Visible for tests. Copies that do not change {@link #options} reuse this mapper. */
    CsvMapper sharedCsvMapper() {
        return sharedCsvMapper;
    }

    /**
     * Returns a copy of this reader with the direct-to-block read path toggled. Threaded from the
     * {@code esql.external.csv.direct_block.enabled} node setting at reader-construction time.
     */
    public CsvFormatReader withDirectBlockEnabled(boolean enabled) {
        if (enabled == directBlockEnabled) {
            return this;
        }
        return new CsvFormatReader(
            blockFactory,
            options,
            format,
            extensions,
            resolvedSchema,
            schemaSampleSize,
            schemaSampleBytes,
            schemaMaxFields,
            effectivePolicy,
            canonicalConfig,
            readConfig,
            enabled,
            declaredDateFormats,
            declaredProvenanceBinding,
            headerBindingByProvenance,
            configWarnings,
            multilineFields
        );
    }

    /**
     * Single source of truth for "may Jackson tokenize a record?". Jackson's CSV grammar coincides with
     * the direct-to-block walkers (and the house {@link #splitRecordFields}) only when {@code trim_spaces}
     * is on: with it off, (1) padding before a quote makes Jackson treat the field as unquoted — literal
     * quotes and a column-count explosion for {@code 1, "a,b"} — and (2) {@code SKIP_EMPTY_LINES} eats the
     * first column's leading whitespace on every row, independent of the quote char. Under trim both
     * quirks are masked (the trim would have removed that whitespace anyway and quote detection is
     * restored), so Jackson's tokenization is safe.
     *
     * <p>Escaped mode (quoting off, escaping on) uses the house {@link #splitRecordFieldsEscaped} path
     * even under trim: Jackson's escape both protects and decodes, so installing the escape char would
     * drop the slash before {@link #decodeFieldValue} and lose whole-field {@code \N} and C-style
     * {@code \b}/{@code \f}. The house scan is protect-only; decode stays in {@code decodeFieldValue}.
     * Direct walkers exclude escaped mode ({@code decodeFieldValue} is non-identity and there is
     * no escaped walker to mirror).
     *
     * <p>Escaped no-trim therefore uses the house grammar, which preserves first-column leading
     * whitespace (unlike Jackson {@code SKIP_EMPTY_LINES}).
     */
    private boolean jacksonGrammarApplies() {
        // Every read of a newline-splitting reader goes through the record reader, the one place that sees a quoted line
        // break and fails on it (see CsvLogicalRecordReader#failOnLineSpan); Jackson would silently parse the multi-line
        // field.
        return options.trimSpaces() && options.decodesEscapes() == false && newlineSplitting() == false;
    }

    private static CsvMapper createMapper(CsvFormatOptions opts) {
        CsvMapper mapper = new CsvMapper();
        if (opts.trimSpaces()) {
            // TRIM_SPACES is gated on so mode:plain (and any opt-out) keeps field bytes verbatim; typed
            // columns tolerate padding independently (see tryConvertValue). This mapper is only consulted
            // when jacksonGrammarApplies() (trim on, not escaped): under no-trim Jackson's grammar
            // diverges from the walkers — it mis-splits padded quotes AND SKIP_EMPTY_LINES eats the first
            // column's leading whitespace on every row — so the record paths tokenize with
            // splitRecordFields instead and this mapper is not used for them.
            mapper.enable(CsvParser.Feature.TRIM_SPACES);
        }
        mapper.enable(CsvParser.Feature.SKIP_EMPTY_LINES);
        mapper.enable(CsvParser.Feature.WRAP_AS_ARRAY);
        if (opts.maxFieldSize() > 0) {
            mapper.getFactory().setStreamReadConstraints(StreamReadConstraints.builder().maxStringLength(opts.maxFieldSize()).build());
        }
        return mapper;
    }

    /**
     * What a dataset's {@code WITH} options resolve to: the parsed {@link CsvFormatOptions} ({@code null} when nothing
     * differs from the baseline), the user's {@code multiline_fields} decision ({@code null} when unset) and any notices
     * about those options worth telling the user.
     */
    private record ParsedOptions(@Nullable CsvFormatOptions options, @Nullable Boolean multilineFields, List<String> configWarnings) {}

    /**
     * Validates format-specific settings by running the same parser used at query time.
     * Throws {@link IllegalArgumentException} on any invalid value, giving message parity with the query path.
     * Called at dataset registration time via {@link CsvDataSourcePlugin}'s
     * {@link org.elasticsearch.xpack.esql.datasources.spi.FormatSpec.FormatConfigValidator}.
     *
     * <p>This method is stricter than the query path in two ways: multi-character values for
     * {@code delimiter}, {@code quote}, and {@code escape} are rejected here but truncated to their first
     * character at query time (see {@link #parseChar}); and {@code mode: escaped} combined with an explicit
     * {@code quote} is rejected here but only recorded as a config notice at query time. In both cases datasets
     * stored before this gate existed keep reading exactly as they did.
     *
     * @param baseline the format's default options ({@link CsvFormatOptions#DEFAULT} for csv,
     *                 {@link CsvFormatOptions#TSV} for tsv)
     */
    static void validateConfig(Map<String, Object> config, CsvFormatOptions baseline) {
        if (config == null || config.isEmpty()) {
            return;
        }
        parseOptionsFromConfig(config, baseline, true);
        ExternalSourceSettings.parseDatasetSchemaMaxFields(
            config.get(CONFIG_SCHEMA_MAX_FIELDS),
            CONFIG_SCHEMA_MAX_FIELDS,
            ExternalSourceSettings.DEFAULT_SCHEMA_MAX_FIELDS
        );
    }

    /**
     * Merge {@code WITH} options into {@code baseline} (the reader's current {@link CsvFormatOptions}).
     * Absent keys keep baseline values so e.g. TSV's tab delimiter is preserved when only {@code header_row}
     * is overridden.
     *
     * @param strict the PUT-time gate ({@code true}): a multi-character {@code delimiter}/{@code quote}/{@code escape}
     *               and the {@code mode: escaped} + {@code quote} conflict are rejected. The query path ({@code false})
     *               truncates the character (see {@link #parseChar} for why) and records the conflict as a config
     *               notice, so datasets stored before the gate keep reading.
     */
    private static ParsedOptions parseOptionsFromConfig(Map<String, Object> config, CsvFormatOptions baseline, boolean strict) {
        List<String> configWarnings = new ArrayList<>();
        // `mode` is a named preset over the (quoting, escaping) pair; explicit quote/escape keys then
        // override whatever the preset (or the extension baseline) chose. Overrides always win — we no
        // longer reject an "incoherent" combination, so a resulting silent misread is the user's to own.
        // The one structural rule that survives is bracket multi-values, which need a quote-aware scan.
        CsvFormatOptions.MultiValueSyntax multiValueSyntax = parseMultiValueSyntax(
            config.get(CONFIG_MULTI_VALUE_SYNTAX),
            baseline.multiValueSyntax()
        );
        CsvFormatOptions.Mode parsedMode = CsvFormatOptions.Mode.parse(
            config.get(CONFIG_MODE) == null ? null : config.get(CONFIG_MODE).toString()
        );
        if (parsedMode == null && multiValueSyntax == CsvFormatOptions.MultiValueSyntax.BRACKETS) {
            // Bracket cells carry quoted elements, so bare brackets selects QUOTED even on the
            // no-quote .tsv baseline. An explicit no-quote mode + brackets is rejected below.
            parsedMode = CsvFormatOptions.Mode.QUOTED;
        }

        boolean quoting;
        boolean escaping;
        char quoteChar;
        char escapeChar;
        if (parsedMode != null) {
            quoting = parsedMode.usesQuote();
            escaping = parsedMode.usesEscape();
            quoteChar = CsvFormatOptions.DEFAULT_QUOTE;
            escapeChar = CsvFormatOptions.DEFAULT_ESCAPE;
        } else {
            quoting = baseline.quoting();
            escaping = baseline.escaping();
            quoteChar = baseline.quoteChar();
            escapeChar = baseline.escapeChar();
        }
        // Explicit quote/escape override the preset. A bare character turns the knob on with that
        // character; the literal "none" turns it off (so e.g. `mode: quoted, escape: none` is pure
        // RFC 4180 with no backslash escape, and `mode: escaped, quote: "\""` quotes backslash-escaped data).
        Object quoteValue = config.get(CONFIG_QUOTE);
        if (isExplicitlySet(quoteValue)) {
            if (isNone(quoteValue)) {
                quoting = false;
            } else {
                quoting = true;
                quoteChar = parseChar(quoteValue, CONFIG_QUOTE, quoteChar, strict);
            }
        }
        Object escapeValue = config.get(CONFIG_ESCAPE);
        if (isExplicitlySet(escapeValue)) {
            if (isNone(escapeValue)) {
                escaping = false;
            } else {
                escaping = true;
                escapeChar = parseChar(escapeValue, CONFIG_ESCAPE, escapeChar, strict);
            }
        }
        if (multiValueSyntax == CsvFormatOptions.MultiValueSyntax.BRACKETS && quoting == false) {
            throw new IllegalArgumentException(
                "multi_value_syntax [brackets] requires quoting (mode [quoted] or an explicit quote character); "
                    + "the bracket scanner honors quoted fields"
            );
        }
        Boolean multilineFields = parseMultilineFields(config);
        if (multiValueSyntax == CsvFormatOptions.MultiValueSyntax.BRACKETS && Boolean.FALSE.equals(multilineFields)) {
            // Same split as the escaped-with-quote conflict below: rejected when the dataset is stored, a notice (and the
            // proven walk) when a stored one is read.
            if (strict) {
                throw new IllegalArgumentException(MULTILINE_FALSE_WITH_BRACKETS_MESSAGE);
            }
            configWarnings.add(MULTILINE_FALSE_WITH_BRACKETS_MESSAGE);
        }
        if (Boolean.TRUE.equals(multilineFields) && quoting == false && escaping == false) {
            // Not a conflict, so not rejected at PUT time: the flag is simply inert on this dialect. The notice tells
            // the user why their multi-line values still read as separate rows.
            configWarnings.add(MULTILINE_TRUE_WITH_PLAIN_MESSAGE);
        }
        if (parsedMode == CsvFormatOptions.Mode.ESCAPED && quoting) {
            // mode=escaped asks for the C-style decode (\N to null, \t to tab), but setting a quote turns quoting
            // on, and the quoting parser does not decode escapes. So the user gets neither what they asked for nor a
            // hint from the data: the sample-based \N notice cannot fire because that parser has already rewritten
            // \N to N by the time the sample exists. This is the one place the conflict is visible. The PUT-time gate
            // rejects it so the broken config is never stored; a stored one keeps reading and the notice is recorded,
            // not emitted (see configWarnings).
            if (strict) {
                throw new IllegalArgumentException(ESCAPED_WITH_QUOTE_MESSAGE);
            }
            configWarnings.add(ESCAPED_WITH_QUOTE_MESSAGE);
        }

        Object delimiterValue = config.get(CONFIG_DELIMITER);
        char delimiter = isExplicitlySet(delimiterValue)
            ? parseChar(delimiterValue, CONFIG_DELIMITER, baseline.delimiter(), strict)
            : baseline.delimiter();
        String commentPrefix = parseString(config.get(CONFIG_COMMENT), baseline.commentPrefix());
        String nullValue = parseString(config.get(CONFIG_NULL_VALUE), baseline.nullValue());
        Charset encoding = parseEncoding(config.get(CONFIG_ENCODING), baseline.encoding());
        DateFormatter datetimeFormatter = parseDatetimeFormat(config.get(CONFIG_DATETIME_FORMAT), baseline.datetimeFormatter());
        int maxFieldSize = parseInt(CONFIG_MAX_FIELD_SIZE, config.get(CONFIG_MAX_FIELD_SIZE), baseline.maxFieldSize());
        if (maxFieldSize < 0) {
            throw new IllegalArgumentException(CONFIG_MAX_FIELD_SIZE + ": maxFieldSize must be non-negative, got: " + maxFieldSize);
        }
        boolean headerRow = parseBooleanOption(CONFIG_HEADER_ROW, config.get(CONFIG_HEADER_ROW), baseline.headerRow());
        String columnPrefix = parseString(config.get(CONFIG_COLUMN_PREFIX), baseline.columnPrefix());
        boolean trimSpaces = parseBooleanOption(CONFIG_TRIM_SPACES, config.get(CONFIG_TRIM_SPACES), baseline.trimSpaces());
        int skipRows = parseInt(CONFIG_SKIP_ROWS, config.get(CONFIG_SKIP_ROWS), baseline.skipRows());
        Check.clientError(skipRows >= 0, CONFIG_SKIP_ROWS + " must be non-negative, got: {}", skipRows);
        Check.clientError(skipRows <= SKIP_ROWS_MAX, CONFIG_SKIP_ROWS + " must be at most {}, got: {}", SKIP_ROWS_MAX, skipRows);
        boolean padShortRows = parseBooleanOption(CONFIG_PAD_SHORT_ROWS, config.get(CONFIG_PAD_SHORT_ROWS), baseline.padShortRows());
        if (padShortRows && headerRow == false) {
            // Inert rather than conflicting, like multiline_fields on a plain dialect: accepted, and reported so the
            // user does not take it for what keeps a headerless file's missing columns null.
            configWarnings.add(PAD_SHORT_ROWS_HEADERLESS_MESSAGE);
        }

        CsvFormatOptions merged = new CsvFormatOptions(
            delimiter,
            quoteChar,
            escapeChar,
            commentPrefix,
            nullValue,
            encoding,
            datetimeFormatter,
            maxFieldSize,
            multiValueSyntax,
            headerRow,
            columnPrefix,
            quoting,
            escaping,
            trimSpaces,
            skipRows,
            padShortRows
        );
        return new ParsedOptions(merged.equals(baseline) ? null : merged, multilineFields, configWarnings);
    }

    /**
     * A {@code quote}/{@code escape} override counts as user-supplied only when present AND non-empty (empty
     * string = "use the default"), since neither knob has a meaningful empty value. This is NOT a reader-wide
     * convention: {@code null_value} reads its own key directly, so that it can be set to the empty string to
     * name a blank cell as the null token.
     */
    private static boolean isExplicitlySet(Object value) {
        return value != null && value.toString().isEmpty() == false;
    }

    /** The literal {@code "none"} (case-insensitive) turns a quoting/escaping knob off via an override. */
    private static boolean isNone(Object value) {
        return value != null && "none".equalsIgnoreCase(value.toString().trim());
    }

    private static CsvFormatOptions.MultiValueSyntax parseMultiValueSyntax(Object value, CsvFormatOptions.MultiValueSyntax baseline) {
        if (value == null || value.toString().isEmpty()) {
            return baseline;
        }
        String s = value.toString().trim().toLowerCase(Locale.ROOT);
        if ("none".equals(s)) {
            return CsvFormatOptions.MultiValueSyntax.NONE;
        }
        if ("brackets".equals(s)) {
            return CsvFormatOptions.MultiValueSyntax.BRACKETS;
        }
        throw new IllegalArgumentException("Invalid multi_value_syntax [" + value + "]. Accepted values: \"none\", \"brackets\"");
    }

    /**
     * The user's {@code multiline_fields} decision, or {@code null} when unset, which is treated as {@code false}.
     * {@code false} promises that no quoted field or escape spans a line break, so the file may be cut on plain newlines.
     * The parser's fallback is unreachable (unset is handled first) and set to the same {@code false} so it cannot
     * contradict that reading if the guard above ever changes.
     */
    private static Boolean parseMultilineFields(Map<String, Object> config) {
        Object value = config.get(CONFIG_MULTILINE_FIELDS);
        if (value == null || value.toString().trim().isEmpty()) {
            return null;
        }
        return parseBooleanOption(CONFIG_MULTILINE_FIELDS, value, false);
    }

    /**
     * A multi-character value beyond the two escapes is rejected only when {@code strict} (the PUT-time
     * validator): datasets registered before that gate existed carry values like {@code delimiter: "||"}
     * and read today by truncating to the first character, so the query path must keep truncating —
     * an upgrade cannot turn a working (if misconfigured) dataset into a query-time error. New
     * registrations of such values are stopped at PUT, where the user can act on them.
     */
    private static char parseChar(Object value, String settingName, char defaultValue, boolean strict) {
        if (value == null) {
            return defaultValue;
        }
        String s = value.toString();
        if (s.isEmpty()) {
            return defaultValue;
        }
        if (s.length() == 1) {
            return s.charAt(0);
        }
        if ("\\t".equals(s)) {
            return '\t';
        }
        if ("\\\\".equals(s)) {
            return '\\';
        }
        if (strict == false) {
            return s.charAt(0);
        }
        throw new IllegalArgumentException(
            "Invalid character value for [" + settingName + "] [" + value + "]: expected a single character or one of \\t, \\\\"
        );
    }

    private static String parseString(Object value, String defaultValue) {
        if (value == null) {
            return defaultValue;
        }
        return value.toString();
    }

    private static int parseInt(String settingName, Object value, int defaultValue) {
        if (value == null) {
            return defaultValue;
        }
        try {
            return Integer.parseInt(value.toString());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Invalid integer value [" + value + "] for option [" + settingName + "]", e);
        }
    }

    /**
     * Parse a configuration boolean option leniently:
     * <ul>
     *   <li>{@code null} → {@code defaultValue} (option absent).</li>
     *   <li>Native {@link Boolean} (e.g. JSON {@code true}/{@code false}) is returned as-is.</li>
     *   <li>String values are {@link String#trim() trimmed} (so {@code " true "} is accepted) and
     *       lowercased, then delegated to {@link Booleans#parseBoolean(String)}, which itself
     *       accepts only {@code "true"} or {@code "false"}; the lowercase normalization here is
     *       what gives us case-insensitive matching ({@code "TRUE"}, {@code "False"}, ...).</li>
     *   <li>An empty/whitespace-only string falls back to {@code defaultValue} so users can write
     *       {@code "header_row": ""} to explicitly request the default.</li>
     * </ul>
     * Anything else throws {@link IllegalArgumentException} naming the offending option key.
     */
    private static boolean parseBooleanOption(String key, Object value, boolean defaultValue) {
        if (value == null) {
            return defaultValue;
        }
        if (value instanceof Boolean b) {
            return b;
        }
        String s = value.toString().trim();
        if (s.isEmpty()) {
            return defaultValue;
        }
        try {
            return Booleans.parseBoolean(s.toLowerCase(Locale.ROOT));
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("Invalid boolean value [" + value + "] for option [" + key + "]", e);
        }
    }

    private static Charset parseEncoding(Object value, Charset baseline) {
        if (value == null || value.toString().isEmpty()) {
            return baseline;
        }
        try {
            return Charset.forName(value.toString());
        } catch (Exception e) {
            throw new IllegalArgumentException("Invalid encoding [" + value + "]", e);
        }
    }

    /**
     * Compiles the file-level {@code datetime_format} option into an ES {@link DateFormatter} — the same engine the
     * per-column declared {@code format} ({@link #withDeclaredDateFormats}), the NDJSON reader's identically-named
     * option and the date field mapper all parse with. One option name must not mean two pattern dialects.
     */
    private static DateFormatter parseDatetimeFormat(Object value, DateFormatter baseline) {
        if (value == null || value.toString().isEmpty()) {
            return baseline;
        }
        try {
            return DateFormatter.forPattern(value.toString());
        } catch (Exception e) {
            // The pattern is already named in this message, and DateFormatter's own wrapper repeats it
            // ("Invalid format: [<pattern>]: <reason>"), so take the root cause's reason rather than its message.
            // Bounded and cycle-guarded: a self-referential or deeply nested cause must not hang the read.
            Throwable root = e;
            for (int depth = 0; depth < 10 && root.getCause() != null && root.getCause() != root; depth++) {
                root = root.getCause();
            }
            String reason = root.getMessage() != null ? root.getMessage() : root.getClass().getSimpleName();
            throw new IllegalArgumentException("Invalid datetime format [" + value + "]: " + reason, e);
        }
    }

    /**
     * Returns a copy of this reader whose schema inference refuses a file with more than {@code maxFields} columns.
     * Threaded from the {@code esql.external.schema_max_fields} node setting at reader-construction time; a dataset's
     * {@code schema_max_fields} then overrides it in {@link #withConfigTrackingConsumedKeys}.
     */
    public CsvFormatReader withSchemaMaxFields(int maxFields) {
        if (maxFields == schemaMaxFields) {
            return this;
        }
        return new CsvFormatReader(
            blockFactory,
            options,
            format,
            extensions,
            resolvedSchema,
            schemaSampleSize,
            schemaSampleBytes,
            maxFields,
            effectivePolicy,
            canonicalConfig,
            readConfig,
            directBlockEnabled,
            declaredDateFormats,
            declaredProvenanceBinding,
            headerBindingByProvenance,
            configWarnings,
            multilineFields
        );
    }

    public CsvFormatReader withOptions(CsvFormatOptions newOptions) {
        return new CsvFormatReader(
            blockFactory,
            newOptions,
            format,
            extensions,
            resolvedSchema,
            schemaSampleSize,
            schemaSampleBytes,
            schemaMaxFields,
            effectivePolicy,
            canonicalConfig,
            readConfig,
            directBlockEnabled,
            declaredDateFormats,
            declaredProvenanceBinding,
            headerBindingByProvenance,
            configWarnings,
            multilineFields
        );
    }

    @Override
    public CsvFormatReader withSchema(List<DatasetField> schema) {
        return new CsvFormatReader(
            blockFactory,
            options,
            format,
            extensions,
            schema,
            schemaSampleSize,
            schemaSampleBytes,
            schemaMaxFields,
            effectivePolicy,
            canonicalConfig,
            readConfig,
            directBlockEnabled,
            declaredDateFormats,
            declaredProvenanceBinding,
            headerBindingByProvenance,
            configWarnings,
            multilineFields
        );
    }

    @Override
    public CsvFormatReader withDeclaredProvenanceBinding(boolean binding) {
        if (binding == declaredProvenanceBinding) {
            return this;
        }
        return new CsvFormatReader(
            blockFactory,
            options,
            format,
            extensions,
            resolvedSchema,
            schemaSampleSize,
            schemaSampleBytes,
            schemaMaxFields,
            effectivePolicy,
            canonicalConfig,
            readConfig,
            directBlockEnabled,
            declaredDateFormats,
            binding,
            headerBindingByProvenance,
            configWarnings,
            multilineFields
        );
    }

    @Override
    public CsvFormatReader withHeaderBindingByProvenance(boolean byProvenance) {
        if (byProvenance == headerBindingByProvenance) {
            return this;
        }
        return new CsvFormatReader(
            blockFactory,
            options,
            format,
            extensions,
            resolvedSchema,
            schemaSampleSize,
            schemaSampleBytes,
            schemaMaxFields,
            effectivePolicy,
            canonicalConfig,
            readConfig,
            directBlockEnabled,
            declaredDateFormats,
            declaredProvenanceBinding,
            byProvenance,
            configWarnings,
            multilineFields
        );
    }

    /**
     * How a pinned schema binds to ONE file: by name, as the raw field index per schema column ({@link #ABSENT_FIELD}
     * where the file lacks it), and the widest row the file may carry. {@link #fileWidthOnly} carries the width with no
     * index at all, where the schema reads by position and only the file's width is known.
     *
     * <p>They travel together because a route that supplied the index without the width would silently disable
     * row-width validation — the defect this type exists to make unrepresentable.
     *
     * @param maxRowWidth a headered file's header width, or {@link #NO_FILE_WIDTH} for a headerless file
     */
    private record HeaderBinding(@Nullable int[] fieldIndex, int maxRowWidth) {
        /**
         * A headerless file's names ARE positions ({@code col4} -> field 4), so it states no width at all -- neither
         * a bound on rows from above, nor one from below, see {@link CsvBatchIterator#fileStatedRowWidth}.
         */
        static final int NO_FILE_WIDTH = Integer.MAX_VALUE;

        static HeaderBinding withoutFileWidth(int[] fieldIndex) {
            return new HeaderBinding(fieldIndex, NO_FILE_WIDTH);
        }

        /**
         * The file's header width with no names bound: an inferred schema over a HEADERED file reads by position,
         * so it binds no names, but the file's header still states how wide its rows are. That width has to come
         * from this file rather than from the pinned schema, which cross-file resolution may have taken from a
         * wider sibling -- {@code first_file_wins} over a three-column anchor would otherwise make every complete
         * row of a two-column sibling fall short.
         */
        static HeaderBinding fileWidthOnly(int maxRowWidth) {
            return new HeaderBinding(null, maxRowWidth);
        }
    }

    /**
     * What kind of fault dropped a row. It fixes two things at once, which is why it is one value and not two
     * booleans: the way out the {@code fail_fast} error names, and whether the drop depends on the query's
     * projection (the discriminator the statistics publish gate reads — see {@code projectionDependentDrop}).
     */
    private enum RowFault {
        /**
         * A tokeniser fault or a row wider than the file: unreadable whatever is projected, and {@code skip_row} is
         * the way to keep reading.
         */
        STRUCTURAL("; set [error_mode] to [skip_row] to skip the row instead"),
        /**
         * A row narrower than the file: structural in the same way, with a second way out — {@code pad_short_rows}
         * reads the fields it stops short of as null and keeps the row.
         */
        SHORT_ROW(
            "; set [error_mode] to [skip_row] to skip the row instead, or ["
                + CONFIG_PAD_SHORT_ROWS
                + "] to read its missing fields as null"
        ),
        /** A projected column's value that will not coerce: {@code null_field} keeps the row with that cell null. */
        FIELD("; set [error_mode] to [null_field] to return null instead");

        private final String hint;

        RowFault(String hint) {
            this.hint = hint;
        }

        /** What a {@code fail_fast} error tells the user to set to read this file anyway. */
        String hint() {
            return hint;
        }

        /**
         * Whether the surviving row set is independent of the query's projection. Only {@link #FIELD} is not: it is
         * a failure to read a column this query happened to ask for.
         */
        boolean projectionIndependent() {
            return this != FIELD;
        }
    }

    /**
     * A row the width rule refuses: why, in the user's words, and which way out the {@code fail_fast} error offers.
     * One value, because the two are decided together and the call sites only relay them.
     */
    private record RowWidthFault(String message, RowFault fault) {}

    /**
     * Maps each position of a pinned schema to the raw field index it reads, so each column binds the file column it
     * names regardless of its position. Returns {@code null} only when no schema is pinned.
     * <p>
     * Headerless files self-bind: the physical name IS the position ({@code col4} -> field 4), so no file content is
     * needed and binding stays content-independent. Only a declared headerless schema binds this way; an inferred one
     * is read by position. Headered files bind against {@code headerFields}, which the caller has already read off the
     * file, whatever the schema's provenance.
     *
     * @param headerFields the file's header names, or {@code null} for a headerless file
     */
    private int[] fieldIndexes(List<DatasetField> readSchema, String[] headerFields, StorageObject object) {
        if (readSchema == null) {
            return null;
        }
        int[] bound = new int[readSchema.size()];
        for (int i = 0; i < bound.length; i++) {
            String physical = readSchema.get(i).name();
            bound[i] = headerFields == null ? headerlessFieldIndex(physical, object) : headerFieldIndex(physical, headerFields, object);
        }
        return bound;
    }

    /** Sentinel raw field index for a schema column the file does not supply: the slot null-fills (see the emit paths). */
    static final int ABSENT_FIELD = -1;

    /** Largest headerless {@code col<N>} index that binds; a higher one is {@link #ABSENT_FIELD}. Bounds projection sizing. */
    static final int MAX_HEADERLESS_COLUMN_INDEX = 1_000_000;

    /** Digit-length ceiling for a headerless index — longer names are {@link #ABSENT_FIELD}, which also guards parse overflow. */
    private static final int MAX_HEADERLESS_INDEX_DIGITS = 7;

    /**
     * Emit one client-visible warning per schema column the file did not supply (bound to {@link #ABSENT_FIELD}).
     * The message carries NO file path or split, so a column absent from many files of a glob — or re-bound on every
     * headerless split — collapses to a single response warning through the identical-string dedup of the warning
     * layer, rather than flooding one per file.
     */
    private static void warnAbsentColumns(HeaderBinding binding, List<DatasetField> readSchema, Consumer<String> warningSink) {
        if (binding == null || warningSink == null) {
            return;
        }
        int[] schemaFieldIndex = binding.fieldIndex();
        if (schemaFieldIndex == null) {
            // A binding carrying only the file's width (HeaderBinding#fileWidthOnly) bound no names, so no column of
            // the schema can be absent from the file BY NAME -- there is nothing here to warn about.
            return;
        }
        for (int i = 0; i < schemaFieldIndex.length; i++) {
            if (schemaFieldIndex[i] == ABSENT_FIELD) {
                String name = readSchema.get(i).name();
                warningSink.accept(SkipWarnings.absentColumnMessage(name));
            }
        }
    }

    /**
     * The raw field index a headerless physical name denotes: {@code <columnPrefix><N>} -> N. No file read. A name is
     * {@link #ABSENT_FIELD} (null + warning) — the file supplies no such column — when it is not of that form, is
     * NON-CANONICAL ({@code col007} is not how the file names field 7; inference produces exactly {@code col7}), or
     * names an index beyond {@link #MAX_HEADERLESS_COLUMN_INDEX}. The cap keeps a pathological declaration
     * ({@code col500000000}) from sizing a multi-gigabyte projection array or overflowing the bound; a real
     * {@code col<N>} beyond a row's trailing edge null-fills, a headerless file stating no width for the row to
     * fall short of (see {@link CsvBatchIterator#fileStatedRowWidth}).
     */
    private int headerlessFieldIndex(String physical, StorageObject object) {
        String prefix = options.columnPrefix();
        String digits = physical != null && physical.startsWith(prefix) ? physical.substring(prefix.length()) : null;
        if (digits == null
            || digits.isEmpty()
            || digits.chars().allMatch(c -> c >= '0' && c <= '9') == false
            || (digits.length() > 1 && digits.charAt(0) == '0') // non-canonical leading zero (col007 != col7)
            || digits.length() > MAX_HEADERLESS_INDEX_DIGITS) {  // longer than any capped index; also guards parse overflow
            return ABSENT_FIELD;
        }
        int index = Integer.parseInt(digits);
        return index <= MAX_HEADERLESS_COLUMN_INDEX ? index : ABSENT_FIELD;
    }

    /**
     * A duplicate header name makes by-name binding ambiguous — a schema column could resolve to either file column.
     * The inference path rejects duplicate header names, so binding does too, rather than silently binding the first.
     * This is a genuine error (a malformed file), not the absent-column null-fill case.
     */
    private void rejectDuplicateHeaderNames(String[] headerNames, StorageObject object) {
        Set<String> seen = new HashSet<>(headerNames.length);
        for (String name : headerNames) {
            if (seen.add(name) == false) {
                throw new IllegalArgumentException(
                    "the header of ["
                        + object.path().objectName()
                        + "] has duplicate column name ["
                        + ErrorExcerpts.summarize(name)
                        + "]; columns cannot bind by name"
                );
            }
        }
    }

    /**
     * The raw field index a headered physical name denotes, looked up in the file's own header line, or
     * {@link #ABSENT_FIELD} when the header does not carry that name — a schema column the file does not supply, which
     * reads null with a warning rather than failing.
     */
    private int headerFieldIndex(String physical, String[] headerFields, StorageObject object) {
        for (int i = 0; i < headerFields.length; i++) {
            if (headerFields[i].equals(physical)) {
                return i;
            }
        }
        return ABSENT_FIELD;
    }

    @Override
    public CsvFormatReader withDeclaredDateFormats(Map<String, String> physicalNameToPattern) {
        if (physicalNameToPattern == null || physicalNameToPattern.isEmpty()) {
            return this;
        }
        return new CsvFormatReader(
            blockFactory,
            options,
            format,
            extensions,
            resolvedSchema,
            schemaSampleSize,
            schemaSampleBytes,
            schemaMaxFields,
            effectivePolicy,
            canonicalConfig,
            readConfig,
            directBlockEnabled,
            physicalNameToPattern,
            declaredProvenanceBinding,
            headerBindingByProvenance,
            configWarnings,
            multilineFields
        );
    }

    @Override
    public CsvFormatReader withReadConfig(String newReadConfig) {
        if (newReadConfig == null || newReadConfig.equals(readConfig)) {
            return this;
        }
        return new CsvFormatReader(
            blockFactory,
            options,
            format,
            extensions,
            resolvedSchema,
            schemaSampleSize,
            schemaSampleBytes,
            schemaMaxFields,
            effectivePolicy,
            canonicalConfig,
            newReadConfig,
            directBlockEnabled,
            declaredDateFormats,
            declaredProvenanceBinding,
            headerBindingByProvenance,
            configWarnings,
            multilineFields,
            sharedCsvMapper
        );
    }

    @Override
    public CsvFormatReader withBlockFactory(@Nullable BlockFactory factory) {
        if (factory == null || factory == blockFactory) {
            return this;
        }
        return new CsvFormatReader(
            factory,
            options,
            format,
            extensions,
            resolvedSchema,
            schemaSampleSize,
            schemaSampleBytes,
            schemaMaxFields,
            effectivePolicy,
            canonicalConfig,
            readConfig,
            directBlockEnabled,
            declaredDateFormats,
            declaredProvenanceBinding,
            headerBindingByProvenance,
            configWarnings,
            multilineFields,
            sharedCsvMapper
        );
    }

    @Override
    public CsvFormatReader withSchemaSampleShare(int files) {
        int sharedRows = FormatReader.sharedSchemaSampleSize(schemaSampleSize, files);
        // The schema-cache key is the effective row count. Divide the byte cap only when that count
        // actually moves, so two listings that share a key also share the byte budget they inferred under.
        long sharedBytes = sharedRows == schemaSampleSize
            ? schemaSampleBytes
            : FormatReader.sharedSchemaSampleBytes(schemaSampleBytes, files);
        if (sharedRows == schemaSampleSize && sharedBytes == schemaSampleBytes) {
            return this;
        }
        // canonicalConfig is kept: it is the harvest fingerprint, and the data node reads with the unshared sample.
        return new CsvFormatReader(
            blockFactory,
            options,
            format,
            extensions,
            resolvedSchema,
            sharedRows,
            sharedBytes,
            schemaMaxFields,
            effectivePolicy,
            canonicalConfig,
            readConfig,
            directBlockEnabled,
            declaredDateFormats,
            declaredProvenanceBinding,
            headerBindingByProvenance,
            configWarnings,
            multilineFields
        );
    }

    /**
     * Test wither: pins a decoded-byte sample cap without a dataset key. Production always uses
     * {@link ExternalSourceSettings#DEFAULT_SCHEMA_SAMPLE_BYTES}, shared via {@link #withSchemaSampleShare}.
     */
    public CsvFormatReader withSchemaSampleBytes(long bytes) {
        Check.clientError(bytes > 0, "schema sample bytes must be positive, got: {}", bytes);
        if (bytes == schemaSampleBytes) {
            return this;
        }
        return new CsvFormatReader(
            blockFactory,
            options,
            format,
            extensions,
            resolvedSchema,
            schemaSampleSize,
            bytes,
            schemaMaxFields,
            effectivePolicy,
            canonicalConfig,
            readConfig,
            directBlockEnabled,
            declaredDateFormats,
            declaredProvenanceBinding,
            headerBindingByProvenance,
            configWarnings,
            multilineFields
        );
    }

    /**
     * Whether a quoting or escaping dialect is cut at plain newlines, which avoids proving record boundaries by walking the
     * file: unless {@code multiline_fields} is {@code true}, on the contract that no record spans a raw newline. A quoting
     * read stays quote-aware and fails on a record that breaks the contract, see {@link CsvLogicalRecordReader#failOnLineSpan()};
     * Jackson cannot apply that guard, see {@link #jacksonGrammarApplies()}. {@code mode: escaped} (escaping on, quoting off)
     * is cut here too when the flag is unset, but a raw newline already ends its records: an in-field newline is the two
     * bytes {@code \}+{@code n}, so the flag does not change the rows. Bracketed multi-values can span lines by design, so
     * they keep the quote-aware walk whatever the flag ({@link #parseOptionsFromConfig} rejects an explicit {@code false}
     * with them, and only an explicit one: unset is {@code false} everywhere else, but here it is simply the walk the
     * brackets need). A plain dialect (no quoting, no escaping) is cut at newlines regardless, as no record of it can span
     * one; it is not this case.
     */
    private boolean newlineSplitting() {
        return multilineFields == false
            && (options.quoting() || options.escaping())
            && options.multiValueSyntax() != CsvFormatOptions.MultiValueSyntax.BRACKETS;
    }

    @Override
    public int schemaSampleSize() {
        return schemaSampleSize;
    }

    @Override
    public long schemaSampleBytes() {
        return schemaSampleBytes;
    }

    @Override
    public Configured<FormatReader> withConfigTrackingConsumedKeys(Map<String, Object> config) {
        if (config == null || config.isEmpty()) {
            return Configured.empty(this);
        }
        // Lenient (multi-char values truncate, as they always have): stored datasets may carry such values from
        // before the PUT-time gate; see parseChar.
        ParsedOptions parsedOptions = parseOptionsFromConfig(config, options, false);
        CsvFormatOptions parsed = parsedOptions.options();
        int newSampleSize = parseInt(CONFIG_SCHEMA_SAMPLE_SIZE, config.get(CONFIG_SCHEMA_SAMPLE_SIZE), schemaSampleSize);
        Check.clientError(newSampleSize > 0, CONFIG_SCHEMA_SAMPLE_SIZE + " must be positive, got: {}", newSampleSize);
        int newMaxFields = ExternalSourceSettings.parseDatasetSchemaMaxFields(
            config.get(CONFIG_SCHEMA_MAX_FIELDS),
            CONFIG_SCHEMA_MAX_FIELDS,
            schemaMaxFields
        );
        ErrorPolicy resolvedPolicy = ErrorPolicy.fromConfig(config, effectivePolicy);
        CsvFormatReader result = parsed != null ? withOptions(parsed) : this;
        // Pin the node-stable config identity from THIS query's WITH config. identityOf filters
        // to format-affecting params (dropping credentials, split keys, and any per-node augmentation),
        // so a coordinator and a data node configured from the same logical query derive the same value.
        //
        // The resolved error policy is folded in because it decides which rows survive: a skip_row scan's committed
        // count is a survivor count and its column statistics describe null-filled cells, so they are a different
        // measurement of the same bytes than a fail_fast read makes. Without this the two share a harvest
        // fingerprint, and since a contribution is matched to an entry on path, mtime and that fingerprint alone,
        // a lenient scan's count enriches a strict entry whose own scan aborts.
        String canon = Configured.fold(Configured.identityOf(config, RECOGNIZED_KEYS), resolvedPolicy.readIdentity());
        // multiline_fields is a contract, not a guess from the data: unless the user sets it to true, no quoted field or
        // escaped line break is assumed to span lines, see newlineSplitting(). Absent, it keeps the baseline like every
        // other option.
        boolean newMultilineFields = parsedOptions.multilineFields() != null ? parsedOptions.multilineFields() : multilineFields;
        result = new CsvFormatReader(
            result.blockFactory,
            result.options,
            result.format,
            result.extensions,
            result.resolvedSchema,
            newSampleSize,
            schemaSampleBytes,
            newMaxFields,
            resolvedPolicy,
            canon,
            result.readConfig,
            result.directBlockEnabled,
            result.declaredDateFormats,
            result.declaredProvenanceBinding,
            result.headerBindingByProvenance,
            parsedOptions.configWarnings(),
            newMultilineFields
        );
        // The vended identity IS canon — the same string this reader stamps on a harvest. The coordinator seeds a
        // cache entry with the former and the data node stamps the latter, and the reconcile gate enriches the entry
        // only when they compare equal, so deriving them apart silently stops a strict dataset warming.
        return Configured.fromKnownSubsetWithIdentity(result, config, RECOGNIZED_KEYS, canon);
    }

    @Override
    public List<String> configWarnings() {
        return configWarnings;
    }

    @Override
    public SourceMetadata metadata(StorageObject object) throws IOException {
        List<String> warnings = new ArrayList<>();
        List<WidenedColumn> widenedColumns = new ArrayList<>();
        InferredSchema inferred = readSchema(object, warnings::add, widenedColumns::add);
        List<DatasetField> schema = inferred.schema();
        String location = object.path().objectName();
        // mtime required for cache participation; sizeInBytes best-effort (stream-only sources throw from length()).
        long mtimeMillis;
        try {
            Instant mtime = object.lastModified();
            if (mtime == null) {
                return new SimpleSourceMetadata(
                    schema,
                    formatName(),
                    location,
                    null,
                    null,
                    SourceMetadata.withSample(Map.of(), inferred.sampleBytes(), inferred.sampleRows()),
                    null
                ).withWarnings(warnings).withWidenedColumns(widenedColumns);
            }
            mtimeMillis = mtime.toEpochMilli();
        } catch (IOException e) {
            // The throwable stays out: a store's own message can quote the signed URL back.
            logger.debug(
                "no last-modified for [{}]; statistics for this read are uncacheable: {}",
                ExternalFailures.redactHttpUrl(object.path().toString()),
                e.getClass().getSimpleName()
            );
            return new SimpleSourceMetadata(
                schema,
                formatName(),
                location,
                null,
                null,
                SourceMetadata.withSample(Map.of(), inferred.sampleBytes(), inferred.sampleRows()),
                null
            ).withWarnings(warnings).withWidenedColumns(widenedColumns);
        }
        OptionalLong cachedSize;
        try {
            cachedSize = OptionalLong.of(object.length());
        } catch (IOException | UnsupportedOperationException e) {
            cachedSize = OptionalLong.empty();
        }
        final OptionalLong sizeInBytes = cachedSize;
        String configFingerprint = computeConfigFingerprint();
        // Cold resolution publishes only the file size + identity (mtime, fingerprint); row/column
        // stats arrive later via the data-node capture → coordinator reconcile into SchemaCacheEntry.
        // No cached stats, so this publishes no columns and the extremum width is never read.
        SourceStatistics stats = TextFormatStats.build(Optional.empty(), sizeInBytes, schema, FormatReadContext.DEFAULT_MAX_EXTREMUM_BYTES);
        Map<String, Object> baseSourceMetadata = Map.of(
            ExternalStats.MTIME_MILLIS_KEY,
            mtimeMillis,
            ExternalStats.CONFIG_FINGERPRINT_KEY,
            configFingerprint
        );
        Map<String, Object> sourceMetadata = SourceMetadata.withSample(
            SourceStatisticsSerializer.embedStatistics(baseSourceMetadata, stats),
            inferred.sampleBytes(),
            inferred.sampleRows()
        );
        return new SimpleSourceMetadata(schema, formatName(), location, stats, null, sourceMetadata, null).withWarnings(warnings)
            .withWidenedColumns(widenedColumns);
    }

    /**
     * Node-stable identity of the row-interpretation-affecting {@code WITH} config — the same
     * canonical string this reader derives from its own recognised keys, so a data
     * node's shipped-back contribution and the coordinator's cache entry compare equal across JVMs.
     */
    private String computeConfigFingerprint() {
        return canonicalConfig;
    }

    /**
     * The harvest fingerprint this reader stamps, for tests that must assert over the value production derives rather
     * than a literal. Distinct from the {@link Configured#identity()} the reader vends: that names the reader's
     * recognised keys, this additionally carries the resolved error policy, and it is this one that decides whether a
     * contribution may enrich an entry.
     */
    String harvestFingerprintForTests() {
        return canonicalConfig;
    }

    private InferredSchema readSchema(StorageObject object, Consumer<String> warningSink, Consumer<WidenedColumn> widenedColumnSink)
        throws IOException {
        String sourceLocation = object.path().objectName();
        InputStream stream = SchemaSampleStream.open(object, schemaSampleBytes);
        // A finished sample drains a short tail so the connection can return to the pool. A leftover
        // past the pool threshold is dropped. A typed header, and a failed sample, abort.
        boolean drain = false;
        try {
            // Before anything is taken for a header: an object that is not text is reported as such, not as bad data.
            InputStream checked = requireText(stream, object, schemaSampleBytes);
            CsvLogicalRecordReader recordReader = openLeadingRecords(checked);
            if (options.headerRow() == false) {
                InferredSchema inferred = inferSchemaWithSyntheticNames(recordReader, sourceLocation, warningSink, widenedColumnSink);
                drain = true;
                return inferred;
            }
            String headerLine = consumeHeaderLine(recordReader);
            if (headerLine == null) {
                // Names the format the user asked for, not the reader's class. This reader serves tsv as well as
                // csv, so a hard-coded "CSV" told someone querying a .tsv about a format they never mentioned.
                // Includes the object name when known so the user can identify which file in a glob caused the error.
                String objectPart = sourceLocation.isEmpty() ? "" : " [" + sourceLocation + "]";
                throw new IOException(
                    format.toUpperCase(Locale.ROOT)
                        + " file"
                        + objectPart
                        + " has no schema line: the object is empty or contains only comments"
                );
            }
            List<DatasetField> typedSchema = parseSchema(headerLine);
            if (typedSchema != null) {
                checkUniqueAttributeNames(typedSchema);
                return new InferredSchema(typedSchema, 0L, 0);
            }
            InferredSchema inferred = inferSchemaFromSample(headerLine, recordReader, sourceLocation, warningSink, widenedColumnSink);
            checkUniqueAttributeNames(inferred.schema());
            drain = true;
            return inferred;
        } finally {
            SchemaSampleStream.release(stream, drain);
        }
    }

    private InferredSchema inferSchemaFromSample(
        String headerLine,
        CsvLogicalRecordReader recordReader,
        String sourceLocation,
        Consumer<String> warningSink,
        Consumer<WidenedColumn> widenedColumnSink
    ) throws IOException {
        // The names (and the attributes built from them, which columnBytes also covers) are charged while the header is
        // split and held until the schema is built.
        try (HeaderBudget budget = newHeaderBudget()) {
            return inferSchemaFromSample(headerLine, recordReader, sourceLocation, warningSink, widenedColumnSink, budget);
        }
    }

    /**
     * Whether a row short of the file's header width never becomes a row of the result: dropped under a lenient
     * policy, fatal under {@code fail_fast}. Padding fills such a row out and keeps it, so under padding it is data.
     * This is the condition under which its vote on a column's type is withheld.
     */
    private boolean shortRowIsNotData() {
        return options.headerRow() && options.padShortRows() == false;
    }

    /**
     * The sampled rows type inference may read: the ones the reader goes on to keep. A row narrower than the file's
     * header is not a row of that file (see {@link CsvBatchIterator#fileStatedRowWidth}), so where it never becomes
     * data its values must not decide a column's type -- one short row would otherwise widen a numeric column to
     * {@code keyword} and fail an aggregation over a file in which no surviving value is text. Under
     * {@code fail_fast} that failure arrives before the read that would have refused the row: the query is rejected
     * at analysis over the widened type, so the error naming the row and the two widths is never reached.
     *
     * <p>Only the VOTE is withheld, never the row: the sample is replayed as data unchanged, so a short row is still
     * reported and still charged to the error budget. Padding keeps such rows, so under it they keep their vote. A
     * sample whose every row is short leaves every column without a vote, which types it {@code keyword} as any
     * column with no evidence is: a type taken from rows the read will refuse would null or drop the rows it keeps.
     */
    private static List<String[]> typeInferenceRows(List<String[]> rows, int fileWidth, boolean shortRowIsNotData) {
        if (shortRowIsNotData == false) {
            return rows;
        }
        // A zero-length row holds no value for any column, so standing in for a short row withholds that row's vote
        // while leaving the rows after it at the sample positions the widening warnings name.
        String[] noVote = Strings.EMPTY_ARRAY;
        List<String[]> voting = null;
        for (int i = 0; i < rows.size(); i++) {
            if (rows.get(i).length < fileWidth) {
                if (voting == null) {
                    voting = new ArrayList<>(rows);
                }
                voting.set(i, noVote);
            }
        }
        return voting == null ? rows : voting;
    }

    private InferredSchema inferSchemaFromSample(
        String headerLine,
        CsvLogicalRecordReader recordReader,
        String sourceLocation,
        Consumer<String> warningSink,
        Consumer<WidenedColumn> widenedColumnSink,
        HeaderBudget budget
    ) throws IOException {
        String[] columnNames = splitFieldsForOptions(headerLine, options, effectiveMaxFields(), budget);
        if (options.quoting()) {
            // No type annotations on this path, so the fields are bare names — unwrap RFC 4180 quoting.
            unquoteHeaderNames(columnNames, options.quoteChar());
        }
        recordReader = sampleRecordReader(recordReader);
        Iterator<List<?>> csvIterator = newCsvIterator(recordReader);
        CircuitBreaker breaker = blockFactory.breaker();
        boolean shortRowIsNotData = shortRowIsNotData();
        List<CsvSchemaInferrer.Widening> widenings = new ArrayList<>();
        CsvSchemaInferrer.RowAccumulator accumulator = new CsvSchemaInferrer.RowAccumulator(
            columnNames.length,
            options.datetimeFormatter(),
            widenings
        );
        long stateBytes = (long) columnNames.length * CsvSchemaInferrer.RowAccumulator.BYTES_PER_COLUMN;
        if (stateBytes > 0) {
            breaker.addEstimateBytesAndMaybeBreak(stateBytes, "csv_schema_inference");
        }
        long[] diagnosticCharge = { 0L };
        try {
            StreamedSample sample = streamSampleRows(
                csvIterator,
                options.commentPrefix(),
                schemaSampleSize,
                breaker,
                effectivePolicy,
                recordReader,
                schemaSampleBytes,
                sourceLocation,
                warningSink,
                row -> {
                    int wideningsBefore = widenings.size();
                    accumulator.accept(shortRowIsNotData && row.length < columnNames.length ? Strings.EMPTY_ARRAY : row);
                    chargeNewWidenings(widenings, wideningsBefore, breaker, diagnosticCharge);
                }
            );
            List<DatasetField> schema = accumulator.build(columnNames);
            reportWidenings(widenings, columnNames, sourceLocation, warningSink).forEach(widenedColumnSink);
            return new InferredSchema(schema, sample.sampleBytes(), sample.sampleRows());
        } finally {
            long release = stateBytes + diagnosticCharge[0];
            if (release > 0) {
                breaker.addWithoutBreaking(-release);
            }
        }
    }

    private InferredSchema inferSchemaWithSyntheticNames(
        CsvLogicalRecordReader recordReader,
        String sourceLocation,
        Consumer<String> warningSink,
        Consumer<WidenedColumn> widenedColumnSink
    ) throws IOException {
        recordReader = sampleRecordReader(recordReader);
        Iterator<List<?>> csvIterator = newCsvIterator(recordReader);
        CircuitBreaker breaker = blockFactory.breaker();
        int maxFields = effectiveMaxFields();
        int prefixLength = options.columnPrefix().length();
        long perColumnBytes = HeapEstimates.columnBytes(prefixLength + SYNTHETIC_INDEX_DIGITS)
            + CsvSchemaInferrer.RowAccumulator.BYTES_PER_COLUMN;
        List<CsvSchemaInferrer.Widening> widenings = new ArrayList<>();
        CsvSchemaInferrer.RowAccumulator accumulator = new CsvSchemaInferrer.RowAccumulator(0, options.datetimeFormatter(), widenings);
        long[] syntheticCharge = { 0L };
        long[] diagnosticCharge = { 0L };
        try {
            StreamedSample sample = streamSampleRows(
                csvIterator,
                options.commentPrefix(),
                schemaSampleSize,
                breaker,
                effectivePolicy,
                recordReader,
                schemaSampleBytes,
                sourceLocation,
                warningSink,
                row -> {
                    int currentColumns = accumulator.columnCount();
                    if (row.length > currentColumns) {
                        checkColumnCap(row.length, maxFields);
                        long delta = (long) (row.length - currentColumns) * perColumnBytes;
                        breaker.addEstimateBytesAndMaybeBreak(delta, HeaderBudget.LABEL);
                        syntheticCharge[0] += delta;
                        accumulator.growTo(row.length);
                    }
                    int wideningsBefore = widenings.size();
                    accumulator.accept(row);
                    chargeNewWidenings(widenings, wideningsBefore, breaker, diagnosticCharge);
                }
            );
            if (sample.sampleRows() == 0) {
                throw new IOException("CSV file has no data rows");
            }
            String[] columnNames = synthesizeColumnNames(accumulator.columnCount(), options.columnPrefix());
            List<DatasetField> schema = accumulator.build(columnNames);
            reportWidenings(widenings, columnNames, sourceLocation, warningSink).forEach(widenedColumnSink);
            return new InferredSchema(schema, sample.sampleBytes(), sample.sampleRows());
        } finally {
            long release = syntheticCharge[0] + diagnosticCharge[0];
            if (release > 0) {
                breaker.addWithoutBreaking(-release);
            }
        }
    }

    private static void chargeNewWidenings(
        List<CsvSchemaInferrer.Widening> widenings,
        int fromIndex,
        CircuitBreaker breaker,
        long[] diagnosticCharge
    ) {
        for (int i = fromIndex; i < widenings.size(); i++) {
            CsvSchemaInferrer.Widening widening = widenings.get(i);
            int len = widening.value() != null ? widening.value().length() : 0;
            long bytes = 64L + 40L + (long) len * 2L;
            breaker.addEstimateBytesAndMaybeBreak(bytes, "csv_schema_inference");
            diagnosticCharge[0] += bytes;
        }
    }

    /**
     * Resolves raw {@link CsvSchemaInferrer.Widening}s (column index) into {@link WidenedColumn}s (column
     * name), and emits a user-facing warning for each. Reuses the vocabulary
     * {@code SchemaReconciliation}'s cross-file emitters ({@code emitKeywordFallbackWarnings} /
     * {@code emitPrecisionLossWarnings}) use for the same shape of retype, so a within-file and a
     * cross-file widen read alike. Returns the resolved list so the planning path can also attach it to
     * {@link SourceMetadata#widenedColumns()} — the structured record {@code schema_resolution: strict}
     * needs to refuse a widen even on a single-file dataset, where cross-file reconciliation otherwise
     * has nothing to compare against.
     */
    private static List<WidenedColumn> reportWidenings(
        List<CsvSchemaInferrer.Widening> widenings,
        String[] columnNames,
        String sourceLocation,
        Consumer<String> warningSink
    ) {
        if (widenings.isEmpty()) {
            return List.of();
        }
        List<WidenedColumn> resolved = new ArrayList<>(widenings.size());
        for (CsvSchemaInferrer.Widening widening : widenings) {
            String name = columnNames[widening.column()].trim();
            // Cap before either consumer: value is unbounded user data, and both the warning text and
            // the WidenedColumn (cached, and replayed into a schema_resolution: strict exception) must
            // not carry it through verbatim. See WidenedColumn.MAX_VALUE_LENGTH.
            String value = Strings.cleanTruncate(widening.value(), WidenedColumn.MAX_VALUE_LENGTH);
            resolved.add(new WidenedColumn(name, widening.fromType(), widening.toType(), value, widening.row()));
        }
        WithinFileWideningWarnings.report(resolved, sourceLocation, "column", "row", warningSink);
        return resolved;
    }

    /**
     * Visibility for the escape-decode foot-guns of the independent-knobs model: whenever C-style
     * decoding is OFF ({@link CsvFormatOptions#decodesEscapes()} is false — i.e. any mode except
     * {@code escaped}: {@code plain}, {@code quoted}, or {@code quoted} with {@code escape: none}) but
     * the sample carries the whole-field {@code \N} null marker, the data is almost certainly a
     * database text export read under a mode that won't decode it — {@code \N} stays the
     * literal two characters instead of null. This catches both the safe {@code plain} default and the
     * {@code mode: escaped, quote: …} case (which resolves to quoted, dropping the decode).
     * <p>
     * Surfaced as a client-facing warning rather than a log line, because the audience is the query author, who
     * reads the response and not the node's DEBUG log. It goes to {@code warningSink}: at resolve time that is the
     * metadata's warning list (see {@link SourceMetadata#warnings()}), at read time the read context's sink (or, for a
     * context without one, the same {@code HeaderWarning} fallback {@link SkipWarnings} uses). Never {@code HeaderWarning}
     * directly from here, because both paths run off the request thread. Within one response, identical
     * messages are collapsed to a single line regardless of how many inference paths fire; every run gets it.
     * Scanned only over the already-materialized sample (bounded by {@code schema_sample_size}), so
     * there is no per-row hot-path cost, and the trigger is the whole-field {@code \N} marker rather
     * than any backslash sequence, so a literal Windows path like {@code C:\temp} never produces a
     * false nudge. Returns on the first match.
     */
    private void maybeHintUndecodedNullMarker(List<String[]> sampleRows, String sourceLocation, Consumer<String> warningSink) {
        if (options.decodesEscapes()) {
            return;
        }
        for (int r = 0; r < sampleRows.size(); r++) {
            int col = findBackslashNullMarkerColumn(sampleRows.get(r));
            if (col >= 0) {
                emitUndecodedNullMarkerHint(r, col, sourceLocation, warningSink);
                return;
            }
        }
    }

    private static int findBackslashNullMarkerColumn(String[] row) {
        if (row == null) {
            return -1;
        }
        for (int c = 0; c < row.length; c++) {
            if (isBackslashNullMarker(row[c])) {
                return c;
            }
        }
        return -1;
    }

    private void emitUndecodedNullMarkerHint(int rowIndex, int colIndex, String sourceLocation, Consumer<String> warningSink) {
        warningSink.accept(
            "[\\N] at sample row ["
                + (rowIndex + 1)
                + "], column ["
                + (colIndex + 1)
                + "] of ["
                + sourceLocation
                + "] is read as text; "
                + (options.escaping() ? "remove [quote]" : "set [mode] to [escaped]")
                + " to read it as null"
        );
    }

    /** Whether a sampled cell is exactly the two-character {@code \N} — the universal DB-export null marker. */
    private static boolean isBackslashNullMarker(String cell) {
        return cell != null && cell.length() == 2 && cell.charAt(0) == '\\' && cell.charAt(1) == 'N';
    }

    /**
     * Build a schema for a headerless CSV: count the widest sample row, synthesize names from
     * {@code prefix}, and run type inference. Pure on its inputs — does not touch the circuit
     * breaker. Both call sites must guarantee {@code sampleRows} is non-empty (and surface the
     * user-facing "CSV file has no data rows" {@link IOException} themselves); the assertion is
     * just a programmer-error guard.
     */
    /**
     * A headerless sample has as many columns as its widest row, not as its first — rows are copied at
     * their native width, so a ragged file has both. Anything sized per column must use this, or it is
     * an {@code ArrayIndexOutOfBoundsException} at planning time on a file with a short first row.
     */
    static int syntheticColumnCount(List<String[]> sampleRows) {
        int columnCount = 0;
        for (String[] row : sampleRows) {
            if (row.length > columnCount) {
                columnCount = row.length;
            }
        }
        return columnCount;
    }

    /**
     * Infers a schema for a headerless sample, naming columns from {@code prefix}. Both call sites must
     * guarantee {@code sampleRows} is non-empty.
     */
    static List<DatasetField> inferSyntheticSchema(
        List<String[]> sampleRows,
        String prefix,
        @Nullable DateFormatter datetimeFormatter,
        boolean[] sawUndecodableTemporal,
        List<CsvSchemaInferrer.Widening> widenings
    ) {
        assert sampleRows.isEmpty() == false : "sampleRows must be non-empty for synthetic schema inference";
        int columnCount = syntheticColumnCount(sampleRows);
        String[] columnNames = synthesizeColumnNames(columnCount, prefix);
        return CsvSchemaInferrer.inferSchema(columnNames, sampleRows, datetimeFormatter, sawUndecodableTemporal, widenings);
    }

    static String[] synthesizeColumnNames(int count, String prefix) {
        String[] names = new String[count];
        for (int i = 0; i < count; i++) {
            names[i] = prefix + i;
        }
        return names;
    }

    /**
     * Throws an {@link ExternalClientException} when the inferred or typed header has duplicate column names.
     * Without this guard the optimizer's {@code PlanConsistencyChecker} would later 500 with a
     * "duplicate output attribute" error that is hard to map back to the CSV input.
     */
    private static void checkUniqueAttributeNames(List<DatasetField> attributes) {
        Set<String> seen = new HashSet<>(attributes.size());
        LinkedHashSet<String> duplicates = null;
        for (DatasetField a : attributes) {
            if (seen.add(a.name()) == false) {
                if (duplicates == null) {
                    duplicates = new LinkedHashSet<>();
                }
                duplicates.add(a.name());
            }
        }
        if (duplicates != null) {
            // Render as ['a', '', 'b'] so empty-string names (a common cause via leading double commas)
            // are visible instead of collapsing to [].
            StringJoiner rendered = new StringJoiner(", ", "[", "]");
            for (String dup : duplicates) {
                rendered.add("'" + dup + "'");
            }
            ExternalClientException headerEx = new ExternalClientException(
                ExternalException.Condition.MALFORMED_DATA,
                StoragePath.NONE,
                "",
                ""
            );
            headerEx.setDetail(
                "CSV header has duplicate column names "
                    + ErrorExcerpts.summarize(rendered.toString())
                    + "; if the file has no header row, set header_row=false"
            );
            throw headerEx;
        }
    }

    /**
     * Per-record iterator used for schema reading, sampling, and bootstrap paths where each record is
     * materialized into a {@link String} before being tokenized ({@link CsvRecordIterator#parseRecord}
     * tokenizes with Jackson when {@link #jacksonGrammarApplies()}, else with the house
     * {@link #splitRecordFields}). Cost is bounded by {@link #schemaSampleSize} on inference paths. When
     * Jackson's grammar applies the bulk read loop swaps over to {@link #newJacksonBulkIterator} after
     * schema resolution so the per-row hot path stays on Jackson's direct bulk char-buffer tokenization;
     * under no-trim (Jackson's grammar does not apply) the data path stays on this per-record iterator so
     * every record is tokenized by the house grammar, matching the direct-to-block walkers.
     */
    private Iterator<List<?>> newCsvIterator(CsvLogicalRecordReader recordReader) throws IOException {
        return new CsvRecordIterator(recordReader, newCsvSchema());
    }

    /**
     * A record that spans lines while {@code multiline_fields} is not {@code true} is not a bad row: it breaks the contract
     * the file is read and split on, so no {@code error_mode} may count it as a skipped row and carry on with the tail of
     * the value.
     */
    private static void rethrowIfLineSpanningRecord(RuntimeException e) {
        if (ExceptionsHelper.unwrap(e, CsvLogicalRecordReader.LineSpanningRecordException.class) != null) {
            throw e;
        }
    }

    /**
     * True when the failure chain carries a {@link CsvRecordTooLargeException} — an over-{@code external_max_record_size}
     * record dropped by the record-reader path and laundered into an unchecked wrapper by
     * {@link #surfaceReadFailure} (see {@link CsvRecordIterator#hasNext}). Detected by cause-walk so the
     * pragma-dependent survivor loss can safe-miss the stats publish, matching the bracket path's typed catch.
     */
    private static boolean isRecordCapDrop(Throwable e) {
        return ExceptionsHelper.unwrap(e, CsvRecordTooLargeException.class) != null;
    }

    /**
     * {@link ExternalFailures#surface} drops the cause chain, but {@link #isRecordCapDrop} needs the
     * {@link CsvRecordTooLargeException} in it. That exception is ours and names no storage location, so it is
     * kept as the cause; any other failure goes through {@code surface}.
     */
    private static RuntimeException surfaceReadFailure(IOException e, String context) {
        CsvRecordTooLargeException cap = (CsvRecordTooLargeException) ExceptionsHelper.unwrap(e, CsvRecordTooLargeException.class);
        if (cap != null) {
            return ExternalFailures.rowError(cap, context + ": " + cap.getMessage());
        }
        return ExternalFailures.surface(e, context);
    }

    /**
     * Bulk-path iterator: hands the raw {@link Reader} straight to Jackson's {@link CsvParser} so the
     * per-row hot loop tokenizes characters in Jackson's internal char buffer instead of re-materializing
     * each logical record into a {@link StringBuilder} for a follow-up Jackson parse. The byte-level
     * {@code external_max_record_size} cap is enforced upstream by {@link CsvRecordCappingInputStream}, so this
     * path no longer needs the per-char accounting that {@link CsvLogicalRecordReader#readRecord} added.
     * Used after schema resolution / sampling, where every subsequent record flows through this iterator —
     * but only when {@link #jacksonGrammarApplies()} (trim on and not escaped). Under no-trim or escaped
     * mode the data path routes to the per-record {@link #newCsvIterator} + house {@link #splitRecordFields}
     * instead, so Jackson's diverging no-trim grammar (padded-quote mis-split, col-0 whitespace eating)
     * is not used, and escaped mode keeps the protect-only house scan.
     */
    @SuppressWarnings({ "rawtypes", "unchecked" })
    private Iterator<List<?>> newJacksonBulkIterator(Reader reader) throws IOException {
        return (Iterator) sharedCsvMapper.readerFor(List.class).with(newCsvSchema()).readValues(reader);
    }

    /**
     * The Jackson schema shared by both read paths. Quoting is the authoritative knob: when it is off
     * (PLAIN / ESCAPED) the schema calls {@code withoutQuoteChar()} so a {@code "} byte is data, not a
     * field wrapper — without this a field-leading quote opens a region Jackson scans across newlines,
     * gluing records (the original ClickBench failure). On the no-quote path the escape character is
     * withheld too: Jackson's escape is "next char is literal" (so {@code \t} would become {@code t}),
     * not the C-style sequences the escaped mode needs; the backslash must reach
     * {@link #decodeFieldValue} untouched. When quoting is on, the escape character is installed only
     * if escaping is also on (enclosed-and-escaped style); pure RFC 4180 (escaping off) leaves the backslash
     * as data so e.g. a Windows path inside quotes survives intact.
     */
    private CsvSchema newCsvSchema() {
        CsvSchema schema = CsvSchema.emptySchema().withColumnSeparator(options.delimiter());
        // A configured null_value installs a Jackson null token; an unset one (the default) must not, or the
        // empty-vs-null decision could no longer be made per column in tryConvertValue / presentEmptyCell —
        // Jackson would collapse empty to null before the value is ever seen, hiding present-empty string cells
        // on string columns. Note that the empty string IS a configurable token here (nullValue is
        // null when unset, precisely so it stays distinguishable from ""), and naming it is how a user asks for
        // a blank cell to be null even on any string column.
        if (options.nullValue() != null) {
            schema = schema.withNullValue(options.nullValue());
        }
        if (options.quoting() == false) {
            return schema.withoutQuoteChar();
        }
        schema = schema.withQuoteChar(options.quoteChar());
        return options.escaping() ? schema.withEscapeChar(options.escapeChar()) : schema;
    }

    /**
     * Holds sample rows collected for schema inference together with the number of bytes
     * reserved on the circuit breaker. Callers must release {@link #reservedBytes} via
     * {@link CircuitBreaker#addWithoutBreaking(long)} when the rows are no longer needed.
     * <p>
     * {@link #rowStartBytes} carries each row's file-relative byte offset when the caller passed
     * a non-null {@code recordReader} to {@link #collectSampleRows}. Planning-time {@code metadata()}
     * now passes the record reader so the decoded-byte sample cap can see bytes consumed; the
     * offsets it also captures are unused there and discarded with the sample.
     */
    record SchemaSample(List<String[]> rows, long reservedBytes, long[] rowStartBytes, boolean recordCapDropped) {}

    /** Schema plus the sample width used to size LIMIT cuts. */
    private record InferredSchema(List<DatasetField> schema, long sampleBytes, int sampleRows) {}

    /** Accumulated sample metrics produced by {@link #streamSampleRows} without retaining rows. */
    private record StreamedSample(long sampleBytes, int sampleRows) {}

    /** The bracket elements {@code null_field} dropped from one cell, held until the row's width is accepted. */
    private record DroppedElements(List<String> messages, String value, DatasetField attr) {}

    /** Hard cap on consecutive parse failures during schema sampling, applied INDEPENDENTLY of
     *  the user's {@link ErrorPolicy}. Jackson's stream-based CSV parser cannot guarantee
     *  resync after a malformed record (the tokeniser may have consumed bytes mid-field), so
     *  even a generous {@code max_errors} budget cannot make progress past a permanently
     *  confused parser state. Native C++ readers don't need this guard because their
     *  parsers can resync reliably. */
    static final int MAX_CONSECUTIVE_SAMPLING_FAILURES = 16;

    /** Maximum number of distinct error excerpts captured for the failure message. Keeps the
     *  eventual {@link ExternalClientException} small. */
    private static final int MAX_CAPTURED_SAMPLING_ERRORS = 3;

    /**
     * Streams sample rows through {@code rowConsumer} without buffering them, charging only the
     * single row currently being inspected to {@code breaker} so peak breaker usage is
     * {@code O(columns)} rather than {@code O(sampleSize * columns)}. Mirrors
     * {@link #collectSampleRows} error-policy, comment-filtering, and byte-budget semantics.
     */
    private StreamedSample streamSampleRows(
        Iterator<List<?>> csvIterator,
        String commentPrefix,
        int sampleSize,
        CircuitBreaker breaker,
        ErrorPolicy policy,
        CsvLogicalRecordReader recordReader,
        long maxSampleBytes,
        String sourceLocation,
        Consumer<String> warningSink,
        Consumer<String[]> rowConsumer
    ) {
        int sampledRows = 0;
        long sampleBytes = 0;
        List<String> capturedErrors = null;
        Throwable firstCause = null;
        long errorCount = 0;
        long totalRowCount = 0;
        int consecutiveFailures = 0;
        boolean failFast = policy.mode() == ErrorPolicy.Mode.FAIL_FAST;
        boolean hasCommentFilter = commentPrefix != null && commentPrefix.isEmpty() == false;
        boolean checkNullMarkerHint = options.decodesEscapes() == false;
        int hintRow = -1;
        int hintCol = -1;
        while (sampledRows < sampleSize) {
            if (recordReader != null && sampledRows > 0 && recordReader.bytesRead() >= maxSampleBytes) {
                break;
            }
            int sampledBefore = sampledRows;
            String[] row;
            long rowBytes;
            try {
                if (csvIterator.hasNext() == false) {
                    break;
                }
                List<?> rowList = csvIterator.next();
                totalRowCount++;
                row = new String[rowList.size()];
                for (int i = 0; i < rowList.size(); i++) {
                    Object val = rowList.get(i);
                    row[i] = val != null ? val.toString() : null;
                }
                if (hasCommentFilter && row.length > 0 && row[0] != null) {
                    if (row[0].trim().startsWith(commentPrefix)) {
                        continue;
                    }
                }
                rowBytes = estimateRowBytes(row);
                breaker.addEstimateBytesAndMaybeBreak(rowBytes, "csv_schema_inference");
                consecutiveFailures = 0;
            } catch (CircuitBreakingException e) {
                throw e;
            } catch (RuntimeException e) {
                rethrowIfLineSpanningRecord(e);
                totalRowCount++;
                errorCount++;
                if (failFast) {
                    throw failFastSamplingError(totalRowCount, e);
                }
                consecutiveFailures++;
                if (firstCause == null) {
                    firstCause = e;
                }
                if (capturedErrors == null) {
                    capturedErrors = new ArrayList<>(MAX_CAPTURED_SAMPLING_ERRORS);
                }
                if (capturedErrors.size() < MAX_CAPTURED_SAMPLING_ERRORS) {
                    capturedErrors.add(rowErrorReason(e.getMessage()));
                }
                if (policy.isBudgetExceeded(errorCount, totalRowCount)) {
                    throw budgetExceededSamplingError(errorCount, totalRowCount, policy, capturedErrors, firstCause);
                }
                if (consecutiveFailures >= MAX_CONSECUTIVE_SAMPLING_FAILURES) {
                    break;
                }
                continue;
            }
            // Outside the row-parse catch so schema-width refusals and column-state breaker trips
            // are not counted as malformed CSV rows.
            try {
                if (checkNullMarkerHint && hintRow < 0) {
                    int col = findBackslashNullMarkerColumn(row);
                    if (col >= 0) {
                        hintRow = sampledRows;
                        hintCol = col;
                    }
                }
                rowConsumer.accept(row);
                sampleBytes += rowBytes;
                sampledRows++;
            } finally {
                breaker.addWithoutBreaking(-rowBytes);
            }
            if (recordReader != null && sampledBefore == 0 && sampledRows == 1) {
                Check.clientError(
                    recordReader.lastRecordBytes() <= maxSampleBytes,
                    "schema inference reached the decoded-byte sample limit [{}] before reading a complete record; declare a schema",
                    ByteSizeValue.ofBytes(maxSampleBytes)
                );
            }
        }
        if (sampledRows == 0 && capturedErrors != null) {
            throw zeroRowsSamplingError(capturedErrors, firstCause);
        }
        // Defer emitting until sampling completes cleanly so a later FAIL_FAST or budget error
        // does not leave a stale warning behind.
        if (hintRow >= 0) {
            emitUndecodedNullMarkerHint(hintRow, hintCol, sourceLocation, warningSink);
        }
        return new StreamedSample(sampleBytes, sampledRows);
    }

    /**
     * Samples rows for schema inference, honouring the given {@link ErrorPolicy} the same way
     * the data-row path does:
     * <ul>
     *   <li>{@code FAIL_FAST}: throw {@link ExternalClientException} (HTTP 400) on the first malformed
     *       row, with a capped row excerpt and a hint pointing at {@code skip_row}.</li>
     *   <li>{@code SKIP_ROW} / {@code NULL_FIELD}: skip bad rows, continue sampling, throw if
     *       the budget ({@code max_errors} / {@code max_error_ratio}) is exceeded.</li>
     * </ul>
     * A {@link CircuitBreakingException} raised while reserving a sampled row is never a sampling error: it
     * propagates unchanged regardless of the policy and is neither counted nor suppressed.
     * Independent of the policy, sampling bails after
     * {@link #MAX_CONSECUTIVE_SAMPLING_FAILURES} consecutive failures (Jackson resync guard),
     * and throws if zero rows could be collected.
     *
     * <p>Aligning sampling with the runtime policy matches common database readers'
     * error-tolerance semantics (one budget covering both phases) and
     * means a dataset configured with {@code error_mode=skip_row} is honoured at planning time
     * too — not just once data starts flowing.
     */
    static SchemaSample collectSampleRows(
        Iterator<List<?>> csvIterator,
        String commentPrefix,
        int sampleSize,
        CircuitBreaker breaker,
        ErrorPolicy policy
    ) {
        return collectSampleRows(csvIterator, commentPrefix, sampleSize, breaker, policy, null, 0L, Long.MAX_VALUE);
    }

    /**
     * Variant that additionally records the file-relative byte offset of each sampled row (split
     * start byte added by the caller) and stops once {@code maxSampleBytes} of the source have been
     * consumed. The first sampled record is still fully read; if that record itself is larger than
     * {@code maxSampleBytes}, sampling refuses so a declared schema is required — matching NDJSON.
     * Used by the data-path sampling sites so the prefetched rows can replay with their original
     * {@code _rowPosition} value attached. {@code recordReader} must be the source reader feeding
     * {@code csvIterator}; pass {@code null} to skip offset capture and the byte budget (the 5-arg
     * overload used by unit tests).
     */
    static SchemaSample collectSampleRows(
        Iterator<List<?>> csvIterator,
        String commentPrefix,
        int sampleSize,
        CircuitBreaker breaker,
        ErrorPolicy policy,
        CsvLogicalRecordReader recordReader,
        long splitStartByte,
        long maxSampleBytes
    ) {
        List<String[]> sampleRows = new ArrayList<>();
        boolean trackOffsets = recordReader != null;
        // Backed by a List<Long> so it grows with sampleRows without pre-allocating sampleSize
        // slots (sampling can short-circuit on consecutive failures well before sampleSize is hit).
        List<Long> rowStartBytesList = trackOffsets ? new ArrayList<>() : null;
        long reservedBytes = 0;
        boolean success = false;
        boolean capDropped = false;
        List<String> capturedErrors = null;
        Throwable firstCause = null;
        long errorCount = 0;
        long totalRowCount = 0;
        int consecutiveFailures = 0;
        boolean failFast = policy.mode() == ErrorPolicy.Mode.FAIL_FAST;
        try {
            boolean hasCommentFilter = commentPrefix != null && commentPrefix.isEmpty() == false;
            while (sampleRows.size() < sampleSize) {
                if (recordReader != null && sampleRows.isEmpty() == false && recordReader.bytesRead() >= maxSampleBytes) {
                    break;
                }
                int sampledBefore = sampleRows.size();
                try {
                    if (csvIterator.hasNext() == false) {
                        break;
                    }
                    List<?> rowList = csvIterator.next();
                    totalRowCount++;
                    String[] row = new String[rowList.size()];
                    for (int i = 0; i < rowList.size(); i++) {
                        Object val = rowList.get(i);
                        row[i] = val != null ? val.toString() : null;
                    }
                    if (hasCommentFilter && row.length > 0 && row[0] != null) {
                        if (row[0].trim().startsWith(commentPrefix)) {
                            continue;
                        }
                    }
                    long rowBytes = estimateRowBytes(row);
                    breaker.addEstimateBytesAndMaybeBreak(rowBytes, "csv_schema_inference");
                    reservedBytes += rowBytes;
                    if (trackOffsets) {
                        // Anchored to the just-returned record. bytesRead is cumulative across all
                        // record reads including any skipped blank/comment lines, so the difference
                        // gives the file-relative start byte of THIS row's first character.
                        long rowStartByte = splitStartByte + recordReader.bytesRead() - recordReader.lastRecordBytes();
                        rowStartBytesList.add(rowStartByte);
                    }
                    sampleRows.add(row);
                    consecutiveFailures = 0;
                } catch (CircuitBreakingException e) {
                    // Out of memory is a resource failure, not a malformed row: it must not be counted against the
                    // error budget, reported as bad data, or end the sample early. Propagate it (HTTP 429).
                    throw e;
                } catch (RuntimeException e) {
                    rethrowIfLineSpanningRecord(e);
                    totalRowCount++;
                    errorCount++;
                    if (isRecordCapDrop(e)) {
                        // A cap-dropped row within the sampling window is a pragma-dependent survivor loss that
                        // would replay N-1 into the batch and publish with recordCapDropped still false; propagate
                        // so the caller safe-misses the stats publish. (FAIL_FAST throws below and never publishes.)
                        capDropped = true;
                    }
                    if (failFast) {
                        // Single point of truth for FAIL_FAST: same exception type and hint as
                        // the data-row path so users see consistent error messages whether
                        // sampling or reading actually tripped the failure.
                        throw failFastSamplingError(totalRowCount, e);
                    }
                    consecutiveFailures++;
                    if (firstCause == null) {
                        firstCause = e;
                    }
                    if (capturedErrors == null) {
                        capturedErrors = new ArrayList<>(MAX_CAPTURED_SAMPLING_ERRORS);
                    }
                    if (capturedErrors.size() < MAX_CAPTURED_SAMPLING_ERRORS) {
                        capturedErrors.add(rowErrorReason(e.getMessage()));
                    }
                    if (policy.isBudgetExceeded(errorCount, totalRowCount)) {
                        throw budgetExceededSamplingError(errorCount, totalRowCount, policy, capturedErrors, firstCause);
                    }
                    if (consecutiveFailures >= MAX_CONSECUTIVE_SAMPLING_FAILURES) {
                        // Jackson cannot resync; bail with whatever we have. If we have at least
                        // one row this is a successful (partial) sample; otherwise the empty
                        // check below converts it to an ExternalClientException.
                        break;
                    }
                }
                // Outside the row-parse catch: an oversized first record is a sample-budget
                // refusal, not a skippable malformed row. CSV still fully reads that record
                // (truncating it would look like FAIL_FAST malformed data).
                if (recordReader != null && sampledBefore == 0 && sampleRows.size() == 1) {
                    Check.clientError(
                        recordReader.lastRecordBytes() <= maxSampleBytes,
                        "schema inference reached the decoded-byte sample limit [{}] before reading a complete record; declare a schema",
                        ByteSizeValue.ofBytes(maxSampleBytes)
                    );
                }
            }
            if (sampleRows.isEmpty() && capturedErrors != null) {
                throw zeroRowsSamplingError(capturedErrors, firstCause);
            }
            success = true;
            long[] offsets = null;
            if (trackOffsets) {
                offsets = new long[rowStartBytesList.size()];
                for (int i = 0; i < offsets.length; i++) {
                    offsets[i] = rowStartBytesList.get(i);
                }
            }
            return new SchemaSample(sampleRows, reservedBytes, offsets, capDropped);
        } finally {
            if (success == false) {
                breaker.addWithoutBreaking(-reservedBytes);
            }
        }
    }

    private static ExternalClientException failFastSamplingError(long row, Throwable cause) {
        Exception e = cause instanceof Exception ex ? ex : null;
        ExternalClientException result = new ExternalClientException(
            ExternalException.Condition.MALFORMED_DATA,
            StoragePath.NONE,
            "",
            "",
            e
        );
        result.setDetail(
            "CSV schema sampling failed at row ["
                + row
                + "]: "
                + rowErrorReason(cause != null ? cause.getMessage() : "(no message)")
                + "; set [error_mode] to [skip_row] to skip the row instead"
        );
        return result;
    }

    private static ExternalClientException budgetExceededSamplingError(
        long errorCount,
        long rowCount,
        ErrorPolicy policy,
        List<String> capturedErrors,
        Throwable firstCause
    ) {
        Exception cause = firstCause instanceof Exception ex ? ex : null;
        StringBuilder details = new StringBuilder("schema sampling: [").append(errorCount)
            .append("] errors in [")
            .append(rowCount)
            .append("] rows, ")
            .append(policy.trippedLimit(errorCount))
            .append("; first errors: ");
        appendCapturedErrors(details, capturedErrors);
        ExternalClientException budgetEx = new ExternalClientException(
            ExternalException.Condition.MALFORMED_DATA,
            StoragePath.NONE,
            "",
            "",
            cause
        );
        budgetEx.setDetail(details.toString());
        return budgetEx;
    }

    /**
     * The reason clause of a row the reader could not parse: the cause message without the
     * {@link #READ_RECORD_FAILURE} prefix the record iterator adds, capped by {@link ErrorExcerpts#summarize}.
     * Jackson's over-{@code max_field_size} message is rendered as {@link #fieldSizeExceededDetail}, so the
     * Jackson arm and the house tokenizer report an over-long field in the same words. Any other message loses its
     * {@link #JACKSON_CONSTRAINT_REFERENCE}.
     */
    static String rowErrorReason(String message) {
        String prefix = READ_RECORD_FAILURE + ": ";
        String reason = message != null && message.startsWith(prefix) ? message.substring(prefix.length()) : message;
        if (reason != null) {
            Matcher tooLong = JACKSON_FIELD_TOO_LONG.matcher(reason);
            if (tooLong.lookingAt()) {
                return fieldSizeExceededDetail(Integer.parseInt(tooLong.group(1)), Integer.parseInt(tooLong.group(2)));
            }
            reason = JACKSON_CONSTRAINT_REFERENCE.matcher(reason).replaceAll("");
        }
        return ErrorExcerpts.summarize(reason);
    }

    /** The reason for a value that does not fit its column's type. */
    static String cannotRead(String value, DataType type) {
        return "cannot read [" + ErrorExcerpts.summarize(value) + "] as [" + type.typeName() + "]";
    }

    private static ExternalClientException zeroRowsSamplingError(List<String> capturedErrors, Throwable firstCause) {
        Exception cause = firstCause instanceof Exception ex ? ex : null;
        StringBuilder details = new StringBuilder("CSV schema inference failed: no rows could be parsed; first errors: ");
        appendCapturedErrors(details, capturedErrors);
        ExternalClientException zeroEx = new ExternalClientException(
            ExternalException.Condition.MALFORMED_DATA,
            StoragePath.NONE,
            "",
            "",
            cause
        );
        zeroEx.setDetail(details.toString());
        return zeroEx;
    }

    private static void appendCapturedErrors(StringBuilder details, List<String> capturedErrors) {
        for (int i = 0; i < capturedErrors.size(); i++) {
            if (i > 0) {
                details.append("; ");
            }
            details.append('[').append(capturedErrors.get(i)).append(']');
            if (details.length() >= CsvErrorMessages.MAX_MESSAGE_CHARS) {
                break;
            }
        }
    }

    /**
     * Estimates heap usage for a {@code String[]} row: array header + reference slots +
     * per-string overhead (object header, fields, char storage).
     */
    static long estimateRowBytes(String[] row) {
        long bytes = 16L + (long) row.length * 8;
        for (String s : row) {
            if (s != null) {
                bytes += 40L + (long) s.length() * 2;
            }
        }
        return bytes;
    }

    @Override
    public CloseableIterator<Page> read(StorageObject object, FormatReadContext context) throws IOException {
        InputStream rawStream = object.newStream();
        boolean useBracketAware = options.multiValueSyntax() == CsvFormatOptions.MultiValueSyntax.BRACKETS && options.delimiter() == ',';
        boolean rowPositionProjected = SyntheticColumns.rowPositionIndexInNames(context.projectedColumns()) >= 0;
        boolean directEligible = directBlockEnabled
            && useBracketAware == false
            && rowPositionProjected == false
            && options.multiValueSyntax() == CsvFormatOptions.MultiValueSyntax.NONE
            && options.decodesEscapes() == false
            && context.statsColumnScope() != StripeColumnScope.ALL;
        boolean useDirectBlockPlain = directEligible && options.quoting() == false;
        boolean useDirectBlockQuoted = directEligible && options.quoting();
        boolean useDirectBlock = useDirectBlockPlain || useDirectBlockQuoted;
        boolean readsLeadingRecordsHere = context.firstSplit() && context.readSchema() != null && options.headerRow();
        boolean leadingPass = readsLeadingRecordsHere && headerBindingByProvenance == false;
        boolean recordEscapeAware = options.quoting()
            && options.escaping()
            && useBracketAware == false
            && (useDirectBlockQuoted || rowPositionProjected || jacksonGrammarApplies() == false);

        // Validated UTF-8 byte[] fast path for record-aligned ByteRegionInputStream chunks.
        // Inspect ByteRegionInputStream BEFORE wrapping rawStream in CountingInputStream.
        if (directEligible
            && context.recordAligned()
            && context.readSchema() != null
            && leadingPass == false
            && (context.firstSplit() == false || (options.skipRows() == 0 && options.headerRow() == false))
            && rawStream instanceof ByteRegionInputStream bris
            && CsvByteRecordReader.isEligible(options)) {
            byte[] chunkBuf = bris.array();
            int chunkOff = bris.position();
            int chunkLim = bris.limit();
            int rawOff = chunkOff;
            int bomBytes = 0;
            if (context.firstSplit()
                && chunkLim - chunkOff >= 3
                && (chunkBuf[chunkOff] & 0xFF) == 0xEF
                && (chunkBuf[chunkOff + 1] & 0xFF) == 0xBB
                && (chunkBuf[chunkOff + 2] & 0xFF) == 0xBF) {
                chunkOff += 3;
                bomBytes = 3;
            }
            if (Utf8Sanitizer.isWellFormed(chunkBuf, chunkOff, chunkLim - chunkOff)) {
                // Run the same first-split text probe as checkedFirstSplit on the raw bytes (including any BOM)
                // without wrapping or advancing bris.
                if (context.firstSplit()) {
                    try {
                        requireText(new ByteArrayInputStream(chunkBuf, rawOff, chunkLim - rawOff), object, TextObjectCheck.PROBE_BYTES);
                    } catch (IOException | RuntimeException e) {
                        abortRead(rawStream, e);
                        throw e;
                    }
                }
                CsvByteRecordReader byteReader = new CsvByteRecordReader(
                    chunkBuf,
                    chunkOff,
                    chunkLim,
                    options.quoteChar(),
                    options.delimiter(),
                    options.escapeChar(),
                    context.maxRecordBytes(),
                    options.quoting(),
                    recordEscapeAware
                );
                if (bomBytes > 0) {
                    byteReader.setInitialByteOffset(bomBytes);
                }
                if (newlineSplitting()) {
                    byteReader.failOnLineSpan();
                }
                ErrorPolicy effective = context.errorPolicy() != null ? context.errorPolicy() : effectivePolicy;
                List<DatasetField> readSchema = context.readSchema();
                HeaderBinding headerBinding = null;
                boolean headeredByName = options.headerRow() && (headerBindingByProvenance == false || declaredProvenanceBinding);
                try {
                    if (headeredByName && readSchema != null) {
                        headerBinding = bindHeaderedColumns(context.fileHeaderColumns(), context, object);
                    } else if (options.headerRow() == false && declaredProvenanceBinding && readSchema != null) {
                        headerBinding = HeaderBinding.withoutFileWidth(fieldIndexes(readSchema, null, object));
                    } else if (options.headerRow() && readSchema != null) {
                        List<String> fileHeader = context.fileHeaderColumns();
                        if (fileHeader != null) {
                            headerBinding = HeaderBinding.fileWidthOnly(fileHeader.size());
                        }
                    }
                } catch (Exception e) {
                    abortRead(rawStream, e);
                    throw e;
                }
                if (headeredByName
                    && context.firstSplit() == false
                    && context.fileHeaderColumns() != null
                    && context.fileHeaderColumns().isEmpty()) {
                    return closeAndReturnEmpty(rawStream);
                }
                warnAbsentColumns(headerBinding, readSchema, context.informationalWarningSink());
                boolean cacheable = context.statsColumnScope() != StripeColumnScope.NONE;
                long pinnedMtimeMillis = -1L;
                if (cacheable) {
                    try {
                        Instant openMtime = object.lastModified();
                        if (openMtime != null) {
                            pinnedMtimeMillis = openMtime.toEpochMilli();
                        } else {
                            cacheable = false;
                        }
                    } catch (IOException e) {
                        logger.debug(
                            "no last-modified for [{}]; statistics for this read are uncacheable: {}",
                            ExternalFailures.redactHttpUrl(object.path().toString()),
                            e.getClass().getSimpleName()
                        );
                        cacheable = false;
                    }
                }
                return new CsvBatchIterator(
                    null,
                    null,
                    byteReader,
                    rawStream,
                    context.projectedColumns(),
                    context.batchSize(),
                    readSchema,
                    headerBinding,
                    readSchema != null,
                    effective,
                    object.path().toString(),
                    object.path(),
                    cacheable ? object : null,
                    null,
                    pinnedMtimeMillis,
                    true,
                    context.readCounters() instanceof CsvReaderCounters c ? c : null,
                    useDirectBlockPlain,
                    useDirectBlockQuoted,
                    context.splitStartByte(),
                    cacheable ? context.statsStripeSize() : -1L,
                    context.statsFileFinal(),
                    context.statsColumnScope(),
                    context.statsMaxExtremumBytes(),
                    context.statsStripeSink(),
                    context.informationalWarningSink()
                );
            }
        }

        // CountingInputStream tracks decompressed-byte consumption for stream-only sources whose
        // length() throws UnsupportedOperationException. The byte count flows through {@link
        // ExternalStats} as sizeInBytes when the file lacks a publishable length.
        CountingInputStream stream = new CountingInputStream(checkedFirstSplit(rawStream, object, context));
        // Scope the byte-level cap wrap to the Jackson bulk path. Bracket-aware parsing relies on
        // CsvLogicalRecordReader.addBytes for a recoverable per-record cap; wrapping the underlying
        // stream would let the cap fire mid-{@link BufferedReader#fill}, leaving the reader at an
        // undefined offset and turning a per-row recovery into a stream-fatal abort. When bracket
        // mode is enabled the data path goes through CsvLogicalRecordReader and never reaches the
        // Jackson bulk iterator, so the wrap brings no defense-in-depth there either.
        // The recordReader-backed path (bracket mode, _rowPosition projection, or the no-trim reroute onto
        // the house per-record tokenizer) and the direct-to-block path all enforce the per-record cap via
        // CsvLogicalRecordReader.addBytes, so none carry the byte-level cap wrap (wrapping the underlying
        // stream would let the cap fire mid-fill, leaving the reader at an undefined offset). The no-trim
        // disjunct mirrors the routing below (rowPositionSlot >= 0 || jacksonGrammarApplies() == false):
        // when Jackson's grammar does not apply and the read is not direct-eligible, the data path runs
        // through newCsvIterator(recordReader), so it must skip the wrap exactly like the _rowPosition path.
        boolean useRecordReaderPath = useBracketAware
            || rowPositionProjected
            || (useDirectBlock == false && jacksonGrammarApplies() == false);
        // Strip a leading UTF-8 BOM between CountingInputStream and CsvRecordCappingInputStream so
        // that: (a) CountingInputStream counts all N file bytes including the 3 BOM bytes, keeping
        // byteCounter.getBytesRead() == N; (b) CsvRecordCappingInputStream never sees the BOM bytes,
        // so a BufferedReader fill cannot trip the per-record cap before the first real record; and
        // (c) after seeding recordReader.bytesRead() at 3, inferredEndOffset == splitStartByte +
        // chunkBytes and the stripe-capture tripwire does not fire.
        // For non-BOM files the probed bytes are restored via PushbackInputStream so the downstream
        // parse receives the complete stream content. Only UTF-8 is handled: the BOM is exactly 3
        // bytes (EF BB BF). Non-UTF-8 encodings either have no BOM or a different byte width.
        int bomBytesConsumed = 0;
        InputStream streamAfterBom = stream;
        if (context.firstSplit() && StandardCharsets.UTF_8.name().equals(options.encoding().name())) {
            byte[] probe = new byte[3];
            int n = stream.readNBytes(probe, 0, 3);
            if (n == 3 && (probe[0] & 0xFF) == 0xEF && (probe[1] & 0xFF) == 0xBB && (probe[2] & 0xFF) == 0xBF) {
                bomBytesConsumed = 3;
            } else if (n > 0) {
                PushbackInputStream pb = new PushbackInputStream(stream, n);
                pb.unread(probe, 0, n);
                streamAfterBom = pb;
            }
        }
        // A headerless file's names are positions and need no header read.
        // Under headerBindingByProvenance the first split reads its header through the escape-aware data reader, as main does
        // (see the header step in the schema block below), so the leading pass is only for the default gate.
        InputStream capped = (useRecordReaderPath || useDirectBlock)
            ? streamAfterBom
            : new CsvRecordCappingInputStream(streamAfterBom, context.maxRecordBytes());
        BufferedReader reader = new BufferedReader(new InputStreamReader(capped, options.encoding()), READER_BUFFER_SIZE);
        CsvLogicalRecordReader recordReader = recordEscapeAware
            ? new CsvLogicalRecordReader(
                reader,
                options.quoteChar(),
                options.delimiter(),
                options.escapeChar(),
                context.maxRecordBytes(),
                options.encoding(),
                options.quoting(),
                true
            )
            : new CsvLogicalRecordReader(
                reader,
                options.quoteChar(),
                options.delimiter(),
                context.maxRecordBytes(),
                options.encoding(),
                options.quoting()
            );
        // Under the default gate, the read that owns a headered file's start steps over its skip_rows and header with the reader
        // fileHeaderColumns uses for every later split, and names the columns from that same pass. The two cannot then disagree
        // on where the header ends, which the data reader would when it is escape-aware and this one is not (an escaped quote
        // before a line break), and every split binds the same names. That reader reads one character at a time, so the data
        // reader below resumes exactly after
        // the header, and nothing is buffered however many comment or skipped lines come first. With headerBindingByProvenance
        // set, the header is read on the data reader instead, as main does; see the header step in the schema block.
        List<String> leadingColumns = null;
        long leadingBytes = bomBytesConsumed;
        if (leadingPass) {
            try {
                CsvLogicalRecordReader leading = leadingRecordReader(reader);
                leading.setInitialByteOffset(bomBytesConsumed);
                skipLeadingContentRows(leading, options.skipRows(), options.commentPrefix());
                leadingColumns = leadingColumns(leading);
                leadingBytes = leading.bytesRead();
            } catch (Exception e) {
                abortRead(rawStream, e);
                throw e;
            }
        }
        if (leadingBytes > 0) {
            recordReader.setInitialByteOffset(leadingBytes);
        }
        // Armed on every read, cut or not, so the file fails the same way whatever its size and however it is read; the
        // schema sample applies the same guard, see leadingRecordReader.
        if (newlineSplitting()) {
            recordReader.failOnLineSpan();
        }
        // Bulk read-ahead is safe when this reader owns the stream end to end: the direct-to-block
        // path, and the house per-record path (useRecordReaderPath). The Jackson bulk path skips the
        // header through this reader then resumes on the same underlying BufferedReader, so it must
        // stay non-buffered (no read-ahead) to avoid swallowing bytes Jackson still needs.
        if (useDirectBlock || useRecordReaderPath) {
            recordReader.enableBulkBuffering();
        }
        // _rowPosition byte-axis invariant: context.splitStartByte() and recordReader.bytesRead()
        // must both be decompressed-byte offsets, or the composed file-global offset is garbage.
        // Every current dispatch path honors this; a future compressed macro-split (bzip2 /
        // zstd-indexed) would pass a compressed splitStartByte and MUST translate it first.
        //
        // Falls back to effectivePolicy (resolved from the dataset config in withConfig) so an
        // error_mode=skip_row dataset also applies it to the data path when no
        // upstream caller has built a FormatReadContext with an explicit policy. The planner
        // path always sets context.errorPolicy() explicitly.
        ErrorPolicy effective = context.errorPolicy() != null ? context.errorPolicy() : effectivePolicy;
        List<DatasetField> effectiveSchema;
        List<DatasetField> readSchema = context.readSchema();
        // Raw field index per schema column, or null for the positional contract. Set for a headered file that has columns
        // to bind, and for a headerless file under a DECLARED schema; see fieldIndexes.
        HeaderBinding headerBinding = null;
        if (logger.isDebugEnabled()) {
            logger.debug(
                "CSV read [{}]: readSchema={}, firstSplit={}, recordAligned={}, projection={}",
                ExternalFailures.redactHttpUrl(object.path().toString()),
                readSchema == null ? "null" : "present(" + readSchema.size() + ")",
                context.firstSplit(),
                context.recordAligned(),
                context.projectedColumns() == null ? "null" : context.projectedColumns().size()
            );
        }
        if (context.firstSplit() && options.skipRows() > 0 && leadingPass == false) {
            try {
                skipLeadingContentRows(recordReader, options.skipRows(), options.commentPrefix());
            } catch (Exception e) {
                abortRead(rawStream, e);
                throw e;
            }
        }
        if (readSchema != null) {
            // While an older node may read a sibling split, an inferred schema binds a headered file by position, as that
            // node does; see headerBindingByProvenance.
            boolean headeredByName = options.headerRow() && (headerBindingByProvenance == false || declaredProvenanceBinding);
            // Runs before ownership of the stream chain transfers to the returned iterator, so a failure must release the
            // stream here or the file handle leaks (caught by LeakFS in CI). It is aborted rather than closed: a failure
            // such as a duplicate header name says nothing about the rest of the file, which a close may drain.
            try {
                if (context.firstSplit() == false && context.recordAligned() == false) {
                    // Byte-range split (bzip2 / zstd-indexed): its leading partial record was emitted by the prior split,
                    // headered or not.
                    skipLeadingPartialRecord(recordReader, effective);
                }
                if (context.firstSplit() && options.headerRow() && leadingPass == false) {
                    // Main's step and names: the escape-aware data reader consumes the header and names the columns, so an
                    // inferred headered first split steps over it too, and a declared one binds the same names main does.
                    leadingColumns = leadingColumns(recordReader);
                }
                if (headeredByName) {
                    headerBinding = bindHeaderedColumns(
                        context.firstSplit() ? leadingColumns : context.fileHeaderColumns(),
                        context,
                        object
                    );
                } else if (options.headerRow() == false && declaredProvenanceBinding) {
                    // A headerless file's physical names ARE positions (col4 -> field 4), so binding needs no file content
                    // and runs on EVERY split. Such a file states no width, so its rows are bounded neither from above
                    // nor from below -- a mapping over it declares which positions to read, not how many fields a row has.
                    headerBinding = HeaderBinding.withoutFileWidth(fieldIndexes(readSchema, null, object));
                } else if (options.headerRow()) {
                    // An inferred schema over a HEADERED file binds by position under headerBindingByProvenance, so
                    // no names bind. The file's own header still states its width, which is the floor; the schema's
                    // width stays the limit.
                    List<String> fileHeader = context.firstSplit() ? leadingColumns : context.fileHeaderColumns();
                    if (fileHeader != null) {
                        headerBinding = HeaderBinding.fileWidthOnly(fileHeader.size());
                    }
                }
                // An inferred headerless schema binds positionally: no binding, and no width either way.
            } catch (Exception e) {
                abortRead(rawStream, e);
                throw e;
            }
            if (headeredByName && context.firstSplit() == false && context.fileHeaderColumns() != null) {
                if (context.fileHeaderColumns().isEmpty()) {
                    // The file has no header record anywhere, so it has no rows to bind and this split holds only the
                    // comment, blank or skipped lines that precede one. Reading them positionally would emit them as rows.
                    return closeAndReturnEmpty(rawStream);
                }
            }
            warnAbsentColumns(headerBinding, readSchema, context.informationalWarningSink());
            effectiveSchema = readSchema;
        } else if (context.firstSplit()) {
            // resolvedSchema from withSchema(...) is the projected output, not the file's column
            // layout — using it as positional schema would mis-align columns. Only trust it when
            // recordAligned=true (streaming-parallel pre-bound the FULL file schema from chunk 0).
            if (context.recordAligned() && resolvedSchema != null) {
                if (options.headerRow()) {
                    consumeHeaderLine(recordReader);
                }
                effectiveSchema = resolvedSchema;
            } else {
                effectiveSchema = null;
            }
        } else if (context.recordAligned()) {
            // Streaming-parallel chunk sliced on a record boundary; no partial line, no header.
            effectiveSchema = resolvedSchema;
        } else {
            // Byte-range macro-split (bzip2 / zstd-indexed); leading partial record was emitted by
            // the prior split.
            try {
                skipLeadingPartialRecord(recordReader, effective);
            } catch (Exception e) {
                abortRead(rawStream, e);
                throw e;
            }
            effectiveSchema = resolvedSchema;
        }
        // mtime is pinned here at open-time so a mid-scan file replacement cannot pair a new
        // mtime with old data. Two cacheable shapes:
        // - wholeFileRead: first + last split, no parallel slicing — iterator publishes a full
        // SourceStatistics for the file.
        // - parallel-parsing chunk (recordAligned=true): iterator publishes a partial keyed by
        // the file path; the ParallelParsingCoordinator publishes a finalize marker at clean
        // whole-file completion. Coordinator-side reconciliation only commits the merge when
        // the finalize marker is present.
        boolean wholeFileRead = context.firstSplit() && context.recordAligned() == false && context.lastSplit();
        boolean chunkMode = context.recordAligned();
        // Under NONE nothing is harvested, so take no cacheable identity: that skips the mtime probe below.
        boolean cacheable = (wholeFileRead || chunkMode) && context.statsColumnScope() != StripeColumnScope.NONE;
        long pinnedMtimeMillis = -1L;
        if (cacheable) {
            try {
                Instant openMtime = object.lastModified();
                if (openMtime != null) {
                    pinnedMtimeMillis = openMtime.toEpochMilli();
                } else {
                    cacheable = false;
                    wholeFileRead = false;
                    chunkMode = false;
                }
            } catch (IOException e) {
                // The throwable stays out: a store's own message can quote the signed URL back.
                logger.debug(
                    "no last-modified for [{}]; statistics for this read are uncacheable: {}",
                    ExternalFailures.redactHttpUrl(object.path().toString()),
                    e.getClass().getSimpleName()
                );
                cacheable = false;
                wholeFileRead = false;
                chunkMode = false;
            }
        }
        // Fingerprint is computed lazily in CsvBatchIterator.close() once the schema is resolved
        // (effectiveSchema is often null here for the firstSplit cold-resolve path).
        return new CsvBatchIterator(
            reader,
            recordReader,
            null,
            stream,
            context.projectedColumns(),
            context.batchSize(),
            effectiveSchema,
            headerBinding,
            readSchema != null,
            effective,
            object.path().toString(),
            object.path(),
            cacheable ? object : null,
            cacheable ? stream : null,
            pinnedMtimeMillis,
            chunkMode,
            context.readCounters() instanceof CsvReaderCounters c ? c : null,
            useDirectBlockPlain,
            useDirectBlockQuoted,
            context.splitStartByte(),
            cacheable && chunkMode ? context.statsStripeSize() : -1L,
            context.statsFileFinal(),
            context.statsColumnScope(),
            context.statsMaxExtremumBytes(),
            context.statsStripeSink(),
            context.informationalWarningSink()
        );
    }

    /** Closes {@code rawStream} best-effort and returns an empty page iterator for a headerless sibling split. */
    private static CloseableIterator<Page> closeAndReturnEmpty(InputStream rawStream) {
        try {
            rawStream.close();
        } catch (IOException e) {
            logger.debug("failed to abort the stream of a split of a file without columns", e);
        }
        return new CloseableIterator<>() {
            @Override
            public boolean hasNext() {
                return false;
            }

            @Override
            public Page next() {
                throw new NoSuchElementException();
            }

            @Override
            public void close() {}
        };
    }

    /** Discards the leading partial record of a byte-range split; an oversized one fails only a strict read. */
    private void skipLeadingPartialRecord(CsvLogicalRecordReader recordReader, ErrorPolicy effective) throws IOException {
        try {
            recordReader.discardLeadingPartialRecord(
                options.multiValueSyntax() == CsvFormatOptions.MultiValueSyntax.BRACKETS && options.delimiter() == ','
            );
        } catch (CsvRecordTooLargeException e) {
            if (effective.isStrict()) {
                throw e;
            }
        }
    }

    @Override
    public FormatReadCounters newReadCounters() {
        return new CsvReaderCounters(format);
    }

    @Override
    public RecordSplitter recordSplitter() {
        return recordSplitter(SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES);
    }

    @Override
    public RecordSplitter recordSplitter(int maxRecordBytes) {
        // Splitter chosen once, from the (quoting, escaping) pair and multiline_fields - never a per-byte
        // branch. Plain data (no quoting, no escaping: every byte literal) has raw line terminators that are
        // always record boundaries, so it can use the cheap strided terminator scan. When quoting is on, a raw
        // newline can sit inside a quoted field and a backslash can escape one; boundary detection then needs the
        // quote/escape state machine and must be driven sequentially from a known record start. The exception is a
        // dataset not declared multiline_fields: true (newlineSplitting): its newlines are presumed to be boundaries,
        // so it is cut by the cheap scan too, and a quoting read fails loudly, via CsvLogicalRecordReader#failOnLineSpan,
        // on a record that proves the presumption wrong. mode=escaped (escaping on, quoting off) is cut the same way
        // when the flag is unset, but a raw newline already ends its records, so the rows do not change.
        if ((options.quoting() == false && options.escaping() == false) || newlineSplitting()) {
            return new NewlineRecordSplitter(maxRecordBytes);
        }
        return new CsvRecordSplitter(options, maxRecordBytes);
    }

    static boolean isAsciiCsvFieldLeadingWhitespace(int ib) {
        return ib == ' ' || ib == '\t' || ib == '\f';
    }

    @Override
    public String formatName() {
        return format;
    }

    @Override
    public List<String> fileExtensions() {
        return extensions;
    }

    @Override
    public AggregatePushdownSupport aggregatePushdownSupport() {
        return new TextAggregatePushdownSupport();
    }

    @Override
    public RowPositionStrategy rowPositionStrategy() {
        // CSV's per-batch CsvBatchIterator fills the {@code _rowPosition} slot natively from the
        // file-global byte offset computed at record-read time (see {@link CsvBatchIterator#rowStartBytes}).
        return PassThroughRowPositionStrategy.INSTANCE;
    }

    @Override
    public void close() throws IOException {}

    /**
     * Consumes one header line from {@code reader}, skipping over leading empty lines and
     * comment lines, and returns it ({@code null} when the input has no non-comment line).
     * Used by {@link #read} when a schema is already bound but the input split still starts
     * with the file header. Blank/comment classification is the same predicate as {@link #skipLeadingContentRows}.
     */
    private String consumeHeaderLine(CsvLogicalRecordReader recordReader) throws IOException {
        String record;
        while ((record = recordReader.readRecord(false)) != null) {
            if (isLeadingBlankOrCommentRecord(record, options.commentPrefix())) {
                continue;
            }
            return record;
        }
        return null;
    }

    /**
     * Whole-record blank/comment used by the leading skip and the header hunt. A record is blank
     * when {@link String#trim()} is empty, and a comment when the trimmed record starts with a
     * non-empty comment prefix. Differs from the data-path {@link #isBlankOrComment} delimiter
     * quirk: {@code \t\t} in TSV is blank here, matching today's header hunt.
     */
    static boolean isLeadingBlankOrCommentRecord(String record, String commentPrefix) {
        String trimmed = record.trim();
        if (trimmed.isEmpty()) {
            return true;
        }
        return commentPrefix != null && commentPrefix.isEmpty() == false && trimmed.startsWith(commentPrefix);
    }

    /**
     * Discards the first {@code n} content records from the start of {@code recordReader}. Blank
     * and comment-prefix records do not count toward {@code n}. Remaining skip is a no-op at EOF.
     */
    static void skipLeadingContentRows(CsvLogicalRecordReader recordReader, int n, String commentPrefix) throws IOException {
        if (n <= 0) {
            return;
        }
        int skipped = 0;
        String record;
        while (skipped < n && (record = recordReader.readRecord(false)) != null) {
            if (isLeadingBlankOrCommentRecord(record, commentPrefix)) {
                continue;
            }
            skipped++;
        }
    }

    /**
     * Binds a pinned schema to a file's columns by name, given the header column names rather than the
     * header line itself. Used by a read that cannot see the header — a chunk after the first — where the
     * names were read once from the file's start and passed down. Identical binding to the first-chunk path,
     * including duplicate-header rejection, so the two cannot drift apart.
     */
    private HeaderBinding bindToHeaderNames(String[] headerNames, List<DatasetField> readSchema, StorageObject object) {
        // Normalise here rather than trusting the caller: a read that owns the file's start derives these names
        // from the header line, while a later chunk gets them from whoever read the header for it, and a producer
        // that trimmed surrounding whitespace differently would bind a header cell of [" value "] on the first chunk
        // and null-fill it on every other one — the same column, read two ways, in one file.
        String[] normalised = new String[headerNames.length];
        for (int i = 0; i < headerNames.length; i++) {
            normalised[i] = headerNames[i] == null ? null : headerNames[i].trim();
        }
        rejectDuplicateHeaderNames(normalised, object);
        // headerNames IS the file's header, so its length is the file's width — the binding and the bound are derived
        // from the same array here, and cannot disagree.
        return new HeaderBinding(fieldIndexes(readSchema, normalised, object), normalised.length);
    }

    /**
     * The first split owns the object's first bytes, so it is where a declared-mapping read, which never sampled the body,
     * learns that the object is not text. Later splits can start inside a multi-byte sequence and are not checked.
     * The stream is released here when the check fails.
     */
    private InputStream checkedFirstSplit(InputStream rawStream, StorageObject object, FormatReadContext context) throws IOException {
        if (context.firstSplit() == false) {
            return rawStream;
        }
        try {
            return requireText(rawStream, object, TextObjectCheck.PROBE_BYTES);
        } catch (IOException | RuntimeException e) {
            abortRead(rawStream, e);
            throw e;
        }
    }

    /**
     * Refuses an object whose leading bytes are not text, naming the object rather than the data. The configured delimiter,
     * quote and escape characters are part of the text even when they are control characters, and a control delimiter is the
     * Hive convention, whose nested collection and map separators are the control characters {@code \u0001} to
     * {@code \u0008}.
     */
    private InputStream requireText(InputStream stream, StorageObject object, long maxProbeBytes) throws IOException {
        return TextObjectCheck.require(
            stream,
            options.encoding(),
            object.path(),
            format.toUpperCase(Locale.ROOT),
            maxProbeBytes,
            allowedControls(),
            true
        );
    }

    private String allowedControls() {
        String configured = new String(new char[] { options.delimiter(), options.quoteChar(), options.escapeChar() });
        boolean hive = options.delimiter() >= 0x01 && options.delimiter() <= 0x08;
        return hive ? configured + "\u0001\u0002\u0003\u0004\u0005\u0006\u0007\u0008" : configured;
    }

    /**
     * Releases a read's stream after it failed before the returned iterator took ownership of it.
     * Does not close the file-level {@link StorageObject}: a split parse error must not cancel
     * sibling GETs. The leaf decides drain vs drop on stream close.
     */
    private static void abortRead(InputStream rawStream, Exception cause) {
        try {
            rawStream.close();
        } catch (IOException suppressed) {
            cause.addSuppressed(suppressed);
        }
    }

    /**
     * Binds a pinned schema to one split of a HEADERED file: the file's columns are read by the read that owns the
     * file's start, else passed down. Each column binds by header name, and the header's width bounds every row. A
     * later split handed no columns fails loudly rather than bind by position, which would shift every column.
     * <p>
     * An empty list on a later split never reaches this method: {@link #read} returns no rows for it, since a file with no
     * header record has no rows to bind.
     *
     * @param fileColumns the header's names; empty for a file with no header line, {@code null} when none were supplied
     * @return the binding, or {@code null} for the first split of a file without columns — nothing to bind, and nothing to read
     */
    private HeaderBinding bindHeaderedColumns(@Nullable List<String> fileColumns, FormatReadContext context, StorageObject object) {
        if (fileColumns != null && fileColumns.isEmpty()) {
            return null;
        }
        if (fileColumns == null) {
            if (context.firstSplit()) {
                return null;
            }
            throw new IllegalStateException(
                "headered read of ["
                    + object.path().objectName()
                    + "] reached a non-first split without the file's header columns; cannot bind the schema by name"
            );
        }
        // The names are charged by whoever holds them; this charges the binding's own scratch, which a declared read
        // does not cap by the file's width.
        try (Releasable charged = chargeHeaderBinding(fileColumns.size())) {
            return bindToHeaderNames(fileColumns.toArray(new String[0]), context.readSchema(), object);
        }
    }

    @Override
    public boolean readsHeaderLine() {
        return options.headerRow();
    }

    /**
     * The header's own column names via {@link #leadingColumns}, as the read that owns the file's start derives them;
     * {@code null} for a headerless file, which has no header to read.
     * <p>
     * A header record that runs into the end of {@code file} without a line terminator reads as no header (an empty
     * list): {@code file} may be a range or chunk that cut it short, and its names would then be a prefix of the real
     * ones. A whole file ending in such a header has no rows to bind either.
     * <p>
     * Aborts the stream rather than closing it: providers like S3 drain the remaining bytes on close() to reuse the
     * connection, which on a multi-GB file would block for the full transfer.
     */
    @Override
    public List<String> fileHeaderColumns(StorageObject file) throws IOException {
        if (options.headerRow() == false) {
            return null;
        }
        InputStream stream = file.newStream();
        try (stream) {
            CsvLogicalRecordReader leading = openLeadingRecords(requireText(stream, file, TextObjectCheck.PROBE_BYTES));
            List<String> columns = leadingColumns(leading);
            return columns.isEmpty() || leading.lastRecordTerminated() ? columns : List.of();
        }
    }

    /**
     * Opens a file's leading records, past a byte-order mark and {@code skip_rows}, the one way {@link #readSchema} and
     * {@link #fileHeaderColumns} read them, so schema inference and the header columns handed to every split agree on
     * where the header ends: the header record ends where the dialect's quoting says, never escape-aware, and a record
     * is capped at {@link SegmentableFormatReader#DEFAULT_MAX_RECORD_BYTES}. An escaped quote therefore does not move
     * the header boundary. Sampled data rows of a quoting and escaping dialect are read escape-aware afterwards, see
     * {@link #sampleRecordReader}.
     * <p>
     * The data path of a read is not the same reader: for a quoting and escaping dialect it is escape-aware, and it caps
     * records at the query's {@code maxRecordBytes}. So the read that owns a headered file's start steps over these
     * records with {@link #leadingRecordReader} too, and only then hands the stream to its data reader: the names must be
     * those inference resolved the schema from, and the header must end where those names were read.
     */
    private CsvLogicalRecordReader openLeadingRecords(InputStream stream) throws IOException {
        BufferedReader reader = new BufferedReader(new InputStreamReader(stream, options.encoding()), READER_BUFFER_SIZE);
        stripLeadingBomFromReader(reader);
        CsvLogicalRecordReader recordReader = leadingRecordReader(reader);
        skipLeadingContentRows(recordReader, options.skipRows(), options.commentPrefix());
        return recordReader;
    }

    /**
     * The reader of a file's leading records: never escape-aware, records capped at
     * {@link SegmentableFormatReader#DEFAULT_MAX_RECORD_BYTES}, and without read-ahead, so a caller sharing {@code reader}
     * resumes exactly after the last record it returned. Under {@link #newlineSplitting()} it fails on a record that spans
     * lines, as every data read does, so a header that breaks the contract is reported at planning rather than by the
     * first split read. It stays unaware of escapes so a backslash before a closing quote does not move where the header
     * ends; sampled data rows are the escape-aware reader, see {@link #sampleRecordReader}. A cut inside a multi-line
     * value whose tail is read without the split that owns the value's start goes unnoticed, hence the contract rather
     * than a proof.
     */
    private CsvLogicalRecordReader leadingRecordReader(BufferedReader reader) {
        CsvLogicalRecordReader leading = new CsvLogicalRecordReader(
            reader,
            options.quoteChar(),
            options.delimiter(),
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
            options.encoding(),
            options.quoting()
        );
        return newlineSplitting() ? leading.failOnLineSpan() : leading;
    }

    /**
     * The reader of rows sampled for schema inference, continuing on the stream {@code leading} has positioned.
     * The header itself stays on {@code leading}, which is not escape-aware. Under {@link #newlineSplitting()} on a
     * quoting and escaping dialect the sample is: a backslash-escaped newline is in-field content for the data read
     * and fails the line-span contract, so the sample must fail the same way rather than as two short rows. Escaped
     * mode (quoting off) is not this case — a raw newline already ends its records.
     */
    private CsvLogicalRecordReader sampleRecordReader(CsvLogicalRecordReader leading) {
        if (newlineSplitting() == false || options.quoting() == false || options.escaping() == false) {
            return leading;
        }
        CsvLogicalRecordReader sample = new CsvLogicalRecordReader(
            leading.source(),
            options.quoteChar(),
            options.delimiter(),
            options.escapeChar(),
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
            options.encoding(),
            true,
            true
        );
        sample.setInitialByteOffset(leading.bytesRead());
        return sample.failOnLineSpan();
    }

    /**
     * A headered file's column names: its header's.
     *
     * @return the names in file order, or an empty list when the file has no header line
     */
    private List<String> leadingColumns(CsvLogicalRecordReader recordReader) throws IOException {
        String headerLine = consumeHeaderLine(recordReader);
        if (headerLine == null) {
            return List.of();
        }
        // The breaker bounds the names as they are split, so a header of millions of columns trips part-way rather than
        // after it is allocated; the cap counts only non-empty names, so a header of bare delimiters is bounded by the
        // breaker alone. A declared schema is not capped by the file's width, only charged (see effectiveMaxFields).
        try (HeaderBudget budget = newHeaderBudget()) {
            return List.of(headerColumnNames(headerLine, splitFieldsForOptions(headerLine, options, effectiveMaxFields(), budget)));
        }
    }

    /**
     * The header's column NAMES, derived exactly the way the inference path derives them: a typed header
     * ({@code emp_no:integer}) contributes {@code emp_no}, and a bare header is unquoted per the dialect. Routing both
     * through the same derivation is what lets a declared {@code path} name the same column that {@code dynamic:true}
     * would expose — any divergence here would recreate the strict-vs-dynamic split this binding exists to close.
     *
     * @param fields the already-split header fields, parallel to the returned names
     */
    private String[] headerColumnNames(String headerLine, String[] fields) {
        List<DatasetField> typed = parseSchema(headerLine); // non-null iff the header carries type annotations
        String[] names = new String[fields.length];
        for (int i = 0; i < fields.length; i++) {
            if (typed != null && i < typed.size()) {
                names[i] = typed.get(i).name();
            } else {
                names[i] = options.quoting() ? unquoteHeaderName(fields[i], options.quoteChar()).trim() : fields[i].trim();
            }
        }
        return names;
    }

    private List<DatasetField> parseSchema(String schemaLine) {
        try (HeaderBudget budget = newHeaderBudget()) {
            String[] columns = splitFieldsForOptions(schemaLine, options, effectiveMaxFields(), budget);
            if (hasTypeAnnotations(columns)) {
                return parseTypedSchema(columns);
            }
            return null;
        }
    }

    private boolean hasTypeAnnotations(String[] columns) {
        char quote = options.quoteChar();
        for (String column : columns) {
            String trimmed = column.trim();
            if (trimmed.length() >= 2 && trimmed.charAt(0) == quote && trimmed.charAt(trimmed.length() - 1) == quote) {
                continue;
            }
            if (trimmed.contains(":")) {
                return true;
            }
        }
        return false;
    }

    private List<DatasetField> parseTypedSchema(String[] columns) {
        List<DatasetField> attributes = new ArrayList<>(columns.length);
        for (String column : columns) {
            String trimmedColumn = column.trim();
            String[] parts = trimmedColumn.split(":");
            if (parts.length != 2) {
                ExternalClientException schemaEx = new ExternalClientException(
                    ExternalException.Condition.MALFORMED_DATA,
                    StoragePath.NONE,
                    "",
                    ""
                );
                schemaEx.setDetail("Invalid CSV schema format: [" + ErrorExcerpts.summarize(column) + "]. Expected 'name:type'");
                throw schemaEx;
            }
            String name = options.quoting() ? unquoteHeaderName(parts[0], options.quoteChar()) : parts[0].trim();
            String trimmedType = parts[1].trim();
            String typeName = trimmedType.toUpperCase(Locale.ROOT);
            DataType dataType = parseDataType(typeName);
            attributes.add(DatasetField.value(name, dataType, true));
        }
        return attributes;
    }

    /**
     * Parse CSV type names to ESQL DataType. Small numeric types (SHORT, BYTE, FLOAT, etc.)
     * are widened to INTEGER/DOUBLE since the planner expects widened types.
     * Typed-schema aliases TEXT and TXT map to KEYWORD (same string family as KEYWORD/STRING).
     */
    private DataType parseDataType(String typeName) {
        String upper = typeName.toUpperCase(Locale.ROOT);
        return switch (upper) {
            // Widened to INTEGER/DOUBLE: ESQL's compute engine lacks native blocks for these small numeric types.
            // Remove widening once https://github.com/elastic/elasticsearch/issues/112691 lands.
            case "SHORT", "BYTE" -> DataType.INTEGER;
            case "INTEGER", "INT", "I" -> DataType.INTEGER;
            case "LONG", "L" -> DataType.LONG;
            case "UNSIGNED_LONG", "UL" -> DataType.UNSIGNED_LONG;
            case "FLOAT", "F", "HALF_FLOAT", "SCALED_FLOAT" -> DataType.DOUBLE;
            case "DOUBLE", "D" -> DataType.DOUBLE;
            case "KEYWORD", "K", "STRING", "S", "TEXT", "TXT" -> DataType.KEYWORD;
            case "BOOLEAN", "BOOL" -> DataType.BOOLEAN;
            case "DATETIME", "DATE", "DT" -> DataType.DATETIME;
            case "DATE_NANOS", "DN" -> DataType.DATE_NANOS;
            case "IP" -> DataType.IP;
            case "VERSION", "V" -> DataType.VERSION;
            case "NULL", "N" -> DataType.NULL;
            default -> {
                ExternalClientException dtEx = new ExternalClientException(
                    ExternalException.Condition.MALFORMED_DATA,
                    StoragePath.NONE,
                    "",
                    ""
                );
                dtEx.setDetail("illegal data type [" + ErrorExcerpts.summarize(typeName) + "]");
                throw dtEx;
            }
        };
    }

    /**
     * Whether {@code current} contains only whitespace — treated like an empty field prefix so a following {@code [}
     * still opens bracket MVC parsing (mirrors parallel record-boundary scanning).
     */
    private static boolean isWhitespaceOnlyFieldPrefix(StringBuilder current) {
        for (int k = 0; k < current.length(); k++) {
            if (Character.isWhitespace(current.charAt(k)) == false) {
                return false;
            }
        }
        return true;
    }

    /**
     * Returns true when {@code line} is blank or is a comment. A line is blank when it is non-empty
     * and every character is ASCII whitespace ({@code ≤ ' '}) with at least one non-delimiter
     * character — a row that consists solely of the delimiter (e.g. {@code \t\t} in TSV) has N+1
     * null/empty fields and is data, not whitespace filler; a row mixing other whitespace with the
     * delimiter (e.g. {@code "  \t  "} with TAB delimiter) is blank. The empty line is also blank.
     * A line is a comment when its first non-whitespace sequence matches {@code commentPrefix}, using
     * the same first-cell rule as {@link #isBlankOrCommentFirstCell}: a delimiter seen before the
     * first non-whitespace character means the prefix is in a subsequent cell, not a comment.
     */
    static boolean isBlankOrComment(String line, String commentPrefix, char delim) {
        int len = line.length();
        int pos = 0;
        boolean seenNonDelimWs = len == 0; // empty line is blank
        boolean seenDelim = false;
        while (pos < len) {
            char c = line.charAt(pos);
            if (c > ' ') {
                break; // non-whitespace: check comment prefix below
            }
            if (c == delim) {
                seenDelim = true;
            } else {
                seenNonDelimWs = true;
            }
            pos++;
        }
        if (pos == len) {
            // All characters were ASCII whitespace: blank iff at least one was not the delimiter.
            return seenNonDelimWs;
        }
        if (seenDelim || line.charAt(pos) == delim || commentPrefix == null || commentPrefix.isEmpty()) {
            return false;
        }
        return pos + commentPrefix.length() <= len && line.regionMatches(pos, commentPrefix, 0, commentPrefix.length());
    }

    /**
     * Blank/comment classification for the direct-to-block path. A span is blank when every character
     * is ASCII whitespace AND NOT every character is the delimiter — e.g. {@code "  \t  "} with TAB
     * delimiter is blank, but {@code "\t\t"} (only TABs) is data. Comment detection is bounded to the
     * first cell (before the first delimiter), mirroring Jackson's first-parsed-cell rule: a leading
     * delimiter that makes the first cell empty (e.g. {@code "\t// c"} in TSV) is data, not a comment.
     *
     * <p>One rare case is not matched here: a quoted or escaped first cell whose decoded content
     * begins with the prefix (for example {@code "//x",a}). Detecting that needs field decoding, so
     * the quoted direct path handles it separately via {@code decodedFirstCellIsComment} (guarded by
     * {@code firstCellMayDecodeToComment} so the common, decode-insensitive first cell stays on this
     * cheap raw check).
     */
    static boolean isBlankOrCommentFirstCell(char[] buf, int from, int to, String commentPrefix, char delim) {
        int pos = from;
        boolean seenNonDelimWs = pos == to; // empty span is blank
        boolean seenDelim = false;
        while (pos < to) {
            char c = buf[pos];
            if (c > ' ') {
                break; // non-whitespace: check comment prefix below
            }
            if (c == delim) {
                seenDelim = true;
            } else {
                seenNonDelimWs = true;
            }
            pos++;
        }
        if (pos == to) {
            return seenNonDelimWs;
        }
        // Non-whitespace found. Only check for a comment when still in the first cell — a delimiter
        // seen inside the whitespace run OR the first non-whitespace being the delimiter (non-ASCII-ws
        // delimiter, e.g. '#') both mean we're in a subsequent cell (Jackson's first-cell rule).
        if (seenDelim || buf[pos] == delim || commentPrefix == null || commentPrefix.isEmpty()) {
            return false;
        }
        int cellEnd = to;
        for (int k = pos + 1; k < to; k++) {
            if (buf[k] == delim) {
                cellEnd = k;
                break;
            }
        }
        int prefixLen = commentPrefix.length();
        if (pos + prefixLen > cellEnd) {
            return false;
        }
        return regionEquals(buf, pos, commentPrefix);
    }

    /** True if {@code buf[start, start+s.length())} equals {@code s} (case-sensitive). Callers ensure the range fits. */
    static boolean regionEquals(char[] buf, int start, String s) {
        for (int k = 0; k < s.length(); k++) {
            if (buf[start + k] != s.charAt(k)) {
                return false;
            }
        }
        return true;
    }

    /**
     * Reads a single logical CSV record from {@code reader}, tracking quote and bracket state so
     * that {@code \r} and {@code \n} inside quoted fields or bracket-MVC cells are preserved
     * verbatim as field content. Only {@code \n} (or {@code \r\n}) <em>outside</em> quoted/bracket
     * context terminates the record — lone {@code \r} outside quotes also terminates (for
     * {@code \r}-only line-ending files) but is not included in the returned string.
     *
     * <p>Mirrors the quoting contract of {@link CsvRecordSplitter}.
     *
     * <p>Uses the same ASCII-only whitespace predicate ({@code ' '}, {@code '\t'}, {@code '\f'}) as
     * the boundary scanners for field-start detection, via {@link #isAsciiCsvFieldLeadingWhitespace}.
     *
     * @return the logical record (without trailing line terminator), or {@code null} at EOF
     */
    static String readCsvRecord(Reader reader, char quoteChar, char delimiter, boolean bracketAware) throws IOException {
        return readCsvRecord(reader, quoteChar, delimiter, bracketAware, CsvFormatOptions.DEFAULT.encoding());
    }

    static String readCsvRecord(Reader reader, char quoteChar, char delimiter, boolean bracketAware, Charset encoding) throws IOException {
        return new CsvLogicalRecordReader(reader, quoteChar, delimiter, SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES, encoding)
            .readRecord(bracketAware);
    }

    /**
     * Converts accumulated field content to a string. When {@code trimSpaces} is set, surrounding
     * whitespace is trimmed, with a fast path that skips {@link String#trim()} when the first and last
     * characters are already non-whitespace (the common case for clean CSV data); when it is not set the
     * content is returned verbatim (the default — RFC 4180 keeps surrounding spaces).
     */
    static String emitField(StringBuilder current, boolean trimSpaces) {
        String s = current.toString();
        if (trimSpaces == false) {
            return s;
        }
        int len = s.length();
        if (len == 0 || (s.charAt(0) > ' ' && s.charAt(len - 1) > ' ')) {
            return s;
        }
        return s.trim();
    }

    /**
     * Whether {@code line} starting at {@code openBracketIndex} contains a balanced bracket suffix that closes the
     * MVC cell. Only {@code [} and {@code ]} adjust depth — quote/escape/delimiter characters inside the bracket
     * cell are treated as literal data (matching the splitter's {@code bracketDepth > 0} branch). A stray {@code "}
     * or {@code \} inside the cell is data, not a quote toggle — otherwise real-world rows like
     * {@code [text",1,2013-...,38,-12345]} would look unclosed here, the splitter would treat the leading {@code [}
     * as literal, and the inner commas would become delimiters, yielding extra columns and the
     * {@code "[N+k] columns, the header has [N]"} failure.
     */
    private static boolean hasMvcBracketClose(String line, int openBracketIndex) {
        if (openBracketIndex < 0 || openBracketIndex >= line.length() || line.charAt(openBracketIndex) != '[') {
            return false;
        }
        int depth = 0;
        for (int j = openBracketIndex; j < line.length(); j++) {
            char c = line.charAt(j);
            if (c == '[') {
                depth++;
            } else if (c == ']') {
                depth--;
                if (depth == 0) {
                    return true;
                }
            }
        }
        return false;
    }

    /**
     * Splits a <strong>header</strong> line into fields. A quoting dialect (CSV) tokenizes the header by the
     * same delimiter/quote/escape awareness as data cells — so a quoted name, a quoted field containing the
     * delimiter, and RFC 4180 {@code ""} all round-trip the way they do for data — while <em>preserving the
     * original substring</em> of each field, quotes included: header fields like {@code "host:port"} keep their
     * quotes so {@link #hasTypeAnnotations} can tell a quoted name from a {@code name:type} annotation (the
     * name is unquoted later, once that decision has been made). A non-quoting dialect ({@code mode: plain} /
     * {@code escaped}) treats a quote as literal data, so the raw delimiter split is correct there.
     */
    private static String[] splitFieldsForOptions(String line, CsvFormatOptions options, int maxFields, @Nullable HeaderBudget budget) {
        // A BOM on a header line that is not the file's first character (e.g. after a comment block)
        // is not removed at the stream level; strip it here before splitting into field names.
        line = stripLeadingBom(line);
        if (options.quoting()) {
            return splitHeaderQuoteAware(
                line,
                options.delimiter(),
                options.quoteChar(),
                options.escapeChar(),
                options.escaping(),
                options.multiValueSyntax() == CsvFormatOptions.MultiValueSyntax.BRACKETS,
                maxFields,
                budget
            );
        }
        // Escape-aware split (no quoting): an escape char protects any following character,
        // so an escaped delimiter is not treated as a field boundary. Quotes are literal data.
        // Matches splitHeaderQuoteAware for the escape handling; trailing empty fields are dropped
        // to match String.split's default (limit 0).
        return splitFieldsEscapeAware(line, options.delimiter(), options.escapeChar(), options.escaping(), maxFields, budget);
    }

    private static void addHeaderField(List<String> entries, String field, int maxFields, @Nullable HeaderBudget budget) {
        // Trailing empty fields are dropped by the callers, so only a non-empty one can push the width over the cap.
        if (field.isEmpty() == false) {
            checkColumnCap(entries.size() + 1, maxFields);
        }
        if (budget != null) {
            budget.add(field);
        }
        entries.add(field);
    }

    /**
     * The cap on a file's columns for this reader. A declared schema names the columns it reads, so it is not capped
     * by how many the file has; its header is bounded by the breaker through {@link HeaderBudget} instead.
     */
    private int effectiveMaxFields() {
        return declaredProvenanceBinding ? Integer.MAX_VALUE : schemaMaxFields;
    }

    /**
     * Charges the circuit breaker for the names and attributes a headerless file's schema synthesizes, one per column of
     * the widest sampled row. The callers cap them at {@link #effectiveMaxFields}, so a declared dataset, which is not
     * capped by the file's width, is bounded by this charge alone. Release the result once the schema is built.
     */
    private Releasable chargeSyntheticColumns(int columns) {
        long bytes = (long) columns * HeapEstimates.columnBytes(options.columnPrefix().length() + SYNTHETIC_INDEX_DIGITS);
        CircuitBreaker breaker = blockFactory.breaker();
        breaker.addEstimateBytesAndMaybeBreak(bytes, HeaderBudget.LABEL);
        return () -> breaker.addWithoutBreaking(-bytes);
    }

    /**
     * Charges the circuit breaker for the scratch a split builds to bind a pinned schema against the {@code columns} header
     * names, read from the file's start or passed down from chunk 0: two arrays of the names and the duplicate-name set.
     * The names themselves are charged by whoever holds them. A declared read is not capped by the file's width, so this
     * is all that bounds the binding. Release the result once the binding is built.
     */
    private Releasable chargeHeaderBinding(int columns) {
        long bytes = (long) columns * (2 * Long.BYTES + HeaderBudget.SET_ENTRY_BYTES);
        CircuitBreaker breaker = blockFactory.breaker();
        breaker.addEstimateBytesAndMaybeBreak(bytes, HeaderBudget.LABEL);
        return () -> breaker.addWithoutBreaking(-bytes);
    }

    /** Allowance for the digits of a synthesized column name, such as the {@code 12345} in {@code column_12345}. */
    private static final int SYNTHETIC_INDEX_DIGITS = 6;

    private HeaderBudget newHeaderBudget() {
        return new HeaderBudget(blockFactory.breaker());
    }

    /**
     * Charges the circuit breaker for a header's column names as they are split, in batches, so a header with millions
     * of columns trips the breaker part-way through the split rather than after it has been allocated. Each name is
     * charged {@link HeapEstimates#columnBytes} (an attribute shell plus the name, which also covers the attribute list
     * inference builds from it) and a further {@link #SET_ENTRY_BYTES} for the duplicate-name set a declared binding
     * keeps. Closing releases everything charged. An allowance, not a measured size.
     */
    static final class HeaderBudget implements Releasable {
        static final String LABEL = "csv_header_columns";
        /** Allowance for one entry of the {@code HashSet} that rejects duplicate header names. */
        static final long SET_ENTRY_BYTES = 64L;
        private static final long BATCH_BYTES = 64 * 1024;

        private final CircuitBreaker breaker;
        private long reserved;
        private long pending;

        HeaderBudget(CircuitBreaker breaker) {
            this.breaker = breaker;
        }

        void add(String name) {
            pending += HeapEstimates.columnBytes(name.length()) + SET_ENTRY_BYTES;
            if (pending >= BATCH_BYTES) {
                flush();
            }
        }

        private void flush() {
            long bytes = pending;
            pending = 0;
            breaker.addEstimateBytesAndMaybeBreak(bytes, LABEL);
            reserved += bytes;
        }

        @Override
        public void close() {
            if (reserved > 0) {
                breaker.addWithoutBreaking(-reserved);
                reserved = 0;
            }
            pending = 0;
        }
    }

    /**
     * Refuses a schema wider than {@code maxFields} columns. A small file can name far more columns than it has
     * bytes, and the resolved schema is built on the coordinating node during planning, so the width is bounded
     * while the header is split, before any per-column allocation. A 400, since retrying cannot help, but an
     * {@link ExternalClientException} rather than an {@link IllegalArgumentException}: the file is not malformed, and
     * {@code error_mode}, which treats an {@code IllegalArgumentException} as a bad row, must not suppress it.
     * {@code columns} counts the columns seen so far, so this trips at the first column over the cap.
     */
    static void checkColumnCap(int columns, int maxFields) {
        if (columns > maxFields) {
            throw ExternalClientException.schemaTooWide(columnCapMessage(maxFields));
        }
    }

    /**
     * The refusal for a schema over {@code maxFields}. Below the ceiling the user can raise the cap. At the ceiling
     * raising it is rejected too, so suggest declaring the columns, which lifts the cap.
     */
    static String columnCapMessage(int maxFields) {
        if (maxFields >= ExternalSourceSettings.MAX_SCHEMA_MAX_FIELDS) {
            return "schema inference found more than ["
                + maxFields
                + "] columns, the most ["
                + CONFIG_SCHEMA_MAX_FIELDS
                + "] allows; declare the dataset's columns with [dynamic: false] to skip inference";
        }
        return "schema inference found more than ["
            + maxFields
            + "] columns; raise [esql.external.schema_max_fields] or the dataset's ["
            + CONFIG_SCHEMA_MAX_FIELDS
            + "] to infer a wider schema";
    }

    /**
     * Escape-aware field split for a non-quoting dialect ({@code mode: plain} / {@code escaped}).
     * Quotes are treated as literal data. When {@code escapeAware}, an escape character protects any
     * following character (matching the data scanner's unquoted branch), so an escaped delimiter is
     * not a field boundary. Fields are trimmed; trailing empty fields are dropped to match
     * {@code String.split}'s default (limit 0), consistent with {@link #splitHeaderQuoteAware}.
     */
    private static String[] splitFieldsEscapeAware(
        String line,
        char delim,
        char esc,
        boolean escapeAware,
        int maxFields,
        @Nullable HeaderBudget budget
    ) {
        List<String> entries = new ArrayList<>();
        int start = 0;
        for (int i = 0; i < line.length(); i++) {
            char c = line.charAt(i);
            if (escapeAware && c == esc && i + 1 < line.length()) {
                i++;
                continue;
            }
            if (c == delim) {
                addHeaderField(entries, line.substring(start, i).trim(), maxFields, budget);
                start = i + 1;
            }
        }
        addHeaderField(entries, line.substring(start).trim(), maxFields, budget);
        int last = entries.size();
        while (last > 0 && entries.get(last - 1).isEmpty()) {
            last--;
        }
        return entries.subList(0, last).toArray(String[]::new);
    }

    /**
     * Header-only variant of {@link #splitCommaDelimiterBracketAwareFields}: tracks the same quote/escape
     * (and, when {@code bracketsMode}, bracket) state machine but emits the raw substring between delimiters
     * instead of accumulating into a {@link StringBuilder} that strips quotes — the caller unquotes the
     * resolved names after {@link #hasTypeAnnotations} has run. Used by schema discovery / inference for any
     * delimiter (comma for CSV, tab for TSV).
     */
    private static String[] splitHeaderQuoteAware(
        String line,
        char delim,
        char quote,
        char esc,
        boolean escapeAware,
        boolean bracketsMode,
        int maxFields,
        @Nullable HeaderBudget budget
    ) {
        List<String> entries = new ArrayList<>();
        int start = 0;
        boolean inQuotes = false;
        int bracketDepth = 0;
        boolean fieldHasNonWhitespace = false;
        for (int i = 0; i < line.length(); i++) {
            char c = line.charAt(i);
            if (inQuotes) {
                if (c == quote) {
                    if (i + 1 < line.length() && line.charAt(i + 1) == quote) {
                        i++;
                        continue;
                    }
                    inQuotes = false;
                } else if (escapeAware && c == esc && i + 1 < line.length()) {
                    i++; // skip the escaped char (whatever it is), matching the outside-quotes and kernel escape handling
                }
                continue;
            }
            if (bracketDepth > 0) {
                if (c == '[') {
                    bracketDepth++;
                } else if (c == ']') {
                    bracketDepth--;
                }
                continue;
            }
            // An escape character outside quotes protects the next character (whatever it is), exactly
            // as the data scanner's unquoted branch does (it advances past esc+char unconditionally).
            // Quoting ("a,b") is the RFC 4180 way to carry a delimiter in a header name and is handled
            // above.
            if (escapeAware && c == esc && i + 1 < line.length()) {
                i++;
                fieldHasNonWhitespace = true;
                continue;
            }
            if (c == delim) {
                addHeaderField(entries, line.substring(start, i).trim(), maxFields, budget);
                start = i + 1;
                fieldHasNonWhitespace = false;
                continue;
            }
            if (c == quote && fieldHasNonWhitespace == false) {
                inQuotes = true;
                continue;
            }
            if (bracketsMode && c == '[' && fieldHasNonWhitespace == false && hasMvcBracketClose(line, i)) {
                bracketDepth = 1;
                continue;
            }
            if (Character.isWhitespace(c) == false) {
                fieldHasNonWhitespace = true;
            }
        }
        addHeaderField(entries, line.substring(start).trim(), maxFields, budget);
        // Match String.split's default (limit 0), which the plain/escaped header path still uses: drop
        // trailing empty fields so a trailing delimiter ("a,b,") yields the same column count everywhere,
        // not a spurious empty-named last column.
        int last = entries.size();
        while (last > 0 && entries.get(last - 1).isEmpty()) {
            last--;
        }
        return entries.subList(0, last).toArray(String[]::new);
    }

    /** Leading UTF-8 byte-order mark; decoded to this char by the {@link InputStreamReader} before it reaches us. */
    private static final char BOM = '\uFEFF';

    /**
     * Strips a leading UTF-8 byte-order mark from {@code line} if present. Called for any header line
     * that may carry a BOM — either at the file's start (covered upstream by {@link
     * #stripLeadingBomFromReader}) or on a header line further in (after comments).
     */
    private static String stripLeadingBom(String line) {
        return line != null && line.isEmpty() == false && line.charAt(0) == BOM ? line.substring(1) : line;
    }

    /**
     * Reads and discards a leading UTF-8 byte-order mark from {@code reader} if one is present.
     * The {@link InputStreamReader} has already decoded the stream, so only a decoded {@code U+FEFF}
     * character is stripped — non-BOM bytes are always restored via {@link java.io.Reader#mark}/{@link
     * java.io.Reader#reset}. Called from {@code readSchema}; the data-read path strips the BOM at
     * byte level before {@link CsvRecordCappingInputStream} to avoid tripping the cap on a
     * {@link BufferedReader} fill.
     */
    private static boolean stripLeadingBomFromReader(BufferedReader reader) throws IOException {
        reader.mark(1);
        int first = reader.read();
        if (first == BOM) {
            return true;
        }
        reader.reset();
        return false;
    }

    /**
     * Strips one layer of surrounding {@code quote} characters from a resolved header name and unescapes RFC
     * 4180 doubled quotes ({@code ""} -> {@code "}), so an unquoted {@code id} and a quoted {@code "id"} both
     * resolve to {@code id}. A name that is not fully quoted is returned trimmed and otherwise unchanged.
     * Only meaningful for a quoting dialect; the caller does not invoke it for {@code plain}/{@code escaped},
     * where a quote is literal name data.
     */
    private static String unquoteHeaderName(String name, char quote) {
        String trimmed = name.trim();
        if (trimmed.length() >= 2 && trimmed.charAt(0) == quote && trimmed.charAt(trimmed.length() - 1) == quote) {
            String inner = trimmed.substring(1, trimmed.length() - 1);
            return inner.replace(String.valueOf(quote) + quote, String.valueOf(quote));
        }
        return trimmed;
    }

    /** Applies {@link #unquoteHeaderName} to each name in place; called on the inference path when quoting. */
    private static void unquoteHeaderNames(String[] names, char quote) {
        for (int i = 0; i < names.length; i++) {
            names[i] = unquoteHeaderName(names[i], quote);
        }
    }

    /**
     * Bracket- and quote-aware comma split; must stay aligned with {@link CsvBatchIterator#splitLineBracketAware}.
     * A row ending in a bare delimiter yields a present empty last field, unconditionally — the field count is a
     * property of the line, not of any schema.
     */
    private static String[] splitCommaDelimiterBracketAwareFields(String line, char quote, char esc, boolean trimSpaces) {
        final char delim = ',';
        List<String> entries = new ArrayList<>();
        StringBuilder current = new StringBuilder();
        boolean inQuotes = false;
        // Mirrors splitAndConvertProjected: true once the current (last) field has been started by
        // content, an opening quote, or an opening bracket. It distinguishes a trailing field that was
        // opened but yielded no text (a quoted empty `""`, a present empty field) from a genuinely
        // absent field, so both bracket routes agree at end of line.
        boolean trailingFieldHasContent = false;
        int bracketDepth = 0;
        // Remember where the parser entered the unclosed state so error messages can anchor on
        // the actual fault site instead of head/tail-truncating a long line and hiding it.
        int quoteOpenAt = -1;
        int bracketOpenAt = -1;
        int i = 0;
        while (i < line.length()) {
            char c = line.charAt(i);
            if (inQuotes) {
                if (c == quote) {
                    if (i + 1 < line.length() && line.charAt(i + 1) == quote) {
                        current.append(quote);
                        i += 2;
                        continue;
                    }
                    inQuotes = false;
                    // Trailing whitespace between the closing quote and the delimiter/EOL is not part of the value
                    // (matches the direct quoted walker), so skip it; otherwise no-trim bracket mode keeps it
                    // ("y"+ws -> value+ws) while the quoted grammar drops it. Non-whitespace after the closing
                    // quote is still concatenated; bracket mode is lenient there by design.
                    int j = i + 1;
                    while (j < line.length() && line.charAt(j) <= ' ') {
                        j++;
                    }
                    if (j == line.length() || line.charAt(j) == delim) {
                        i = j;
                        continue;
                    }
                } else if (c == esc && i + 1 < line.length() && line.charAt(i + 1) == delim) {
                    current.append(delim);
                    i += 2;
                    continue;
                } else {
                    current.append(c);
                }
                i++;
            } else if (bracketDepth > 0) {
                // Inside an MVC cell: only `[` and `]` adjust depth; quotes and the field delimiter are literal.
                // When `]` brings depth back to zero we deliberately keep `current` and fall through to the regular
                // text-accumulation branch on subsequent iterations: real-world rows like `[37] Title text,...`
                // mean "[37] Title text" is one field. Closing the cell here would split off the trailing text
                // into a phantom extra column, which is exactly the "row has [N+1] columns" failure.
                trailingFieldHasContent = true;
                current.append(c);
                if (c == '[') {
                    bracketDepth++;
                } else if (c == ']') {
                    bracketDepth--;
                }
                i++;
            } else if (c == quote && (current.length() == 0 || isWhitespaceOnlyFieldPrefix(current))) {
                trailingFieldHasContent = true;
                // Drop any whitespace-only prefix accumulated before the opening quote so ` "y"` yields
                // `y`, matching the direct quoted walker (splitAndConvertQuoted skips outer whitespace before
                // quote detection). Behavior-neutral under trim_spaces (emitField would have trimmed it).
                current.setLength(0);
                inQuotes = true;
                quoteOpenAt = i;
                i++;
            } else if (c == '[' && (current.length() == 0 || isWhitespaceOnlyFieldPrefix(current))) {
                trailingFieldHasContent = true;
                if (hasMvcBracketClose(line, i)) {
                    bracketDepth = 1;
                    bracketOpenAt = i;
                }
                current.append(c);
                i++;
            } else if (c == delim) {
                if (i > 0 && line.charAt(i - 1) == esc) {
                    current.append(c);
                } else {
                    entries.add(emitField(current, trimSpaces));
                    current = new StringBuilder();
                    trailingFieldHasContent = false;
                }
                i++;
            } else {
                trailingFieldHasContent = true;
                current.append(c);
                i++;
            }
        }
        if (inQuotes) {
            throw MalformedRowException.unclosedQuotedField(line, quoteOpenAt);
        }
        if (bracketDepth > 0) {
            throw MalformedRowException.unclosedBracketCell(line, bracketOpenAt);
        }
        if (current.length() > 0) {
            entries.add(emitField(current, trimSpaces));
        } else if (trailingFieldHasContent) {
            // The trailing field was opened but yielded no text (e.g. a quoted empty `""`): a present empty
            // field. An over-count is caught by column-count validation downstream, matching the fused walker.
            entries.add("");
        } else if (entries.isEmpty() == false) {
            // The line ended on a field-closing delimiter (e.g. `a,b,`): a present empty trailing field. Counted
            // whatever the schema says, so the row's width is the same number for every reader of this file.
            // The emptiness guard is defensive: reaching here with no entries needs a line that produced no fields
            // at all, and blank lines are filtered by isBlankOrComment before tokenization.
            entries.add("");
        }
        return entries.toArray(String[]::new);
    }

    /**
     * The reason for an over-max-field-size row. Shared by the direct-block walker
     * ({@link CsvBatchIterator#rejectFieldTooLarge}) and the house record tokenizer ({@link #splitRecordFields},
     * which throws it as a {@link MalformedRowException}), so both arms emit the same message. ASCII digits on
     * purpose (locale-independent).
     */
    static String fieldSizeExceededDetail(int valueLen, int maxFieldChars) {
        return "field of [" + valueLen + "] characters exceeds [" + maxFieldChars + "]";
    }

    /**
     * House record tokenizer. For QUOTED and PLAIN it produces the same field values <em>and</em> field
     * counts as the direct-to-block walkers ({@link CsvBatchIterator#splitAndConvertPlain} /
     * {@link CsvBatchIterator#splitAndConvertQuoted}), so a record materialized through this splitter
     * agrees byte-for-byte with a direct read of the same file. Escaped mode has no walker twin: it
     * uses {@link #splitRecordFieldsEscaped} (protect-only scan, raw emit) and {@link #decodeFieldValue}
     * afterwards.
     *
     * <p>Used in place of Jackson whenever {@link #jacksonGrammarApplies()} is false. Jackson's
     * tokenization only coincides with the walkers under {@code trim_spaces} (see that method), and
     * escaped mode must not hand Jackson the escape char. Under no-trim the walkers are the QUOTED /
     * PLAIN grammar and this splitter mirrors them for the record-materialized paths (per-record
     * iterator, inference sampling, {@code _rowPosition} reads, bulk fallback).
     *
     * <p>Values are returned raw: an empty field is {@code ""} (not {@code null}) — downstream
     * {@code tryConvertValue} maps empty / {@code null-marker} to null identically for both arms, so the
     * split stays a pure tokenizer. Per field the same {@code maxFieldChars} cap the walkers enforce is
     * applied, throwing a {@link MalformedRowException} whose message equals
     * {@link #fieldSizeExceededDetail} so the error policy sees identical text on both arms.
     */
    static String[] splitRecordFields(String record, CsvFormatOptions options, int maxFieldChars) {
        if (options.decodesEscapes()) {
            return splitRecordFieldsEscaped(record, options, maxFieldChars);
        }
        return options.quoting()
            ? splitRecordFieldsQuoted(record, options, maxFieldChars)
            : splitRecordFieldsPlain(record, options, maxFieldChars);
    }

    /**
     * PLAIN (unquoted) split: walk on the delimiter, emitting one field per delimiter and one for the
     * trailing segment (so a trailing delimiter yields an empty last field, exactly like
     * {@link CsvBatchIterator#splitAndConvertPlain}'s {@code from..to} inclusive scan). A quote byte is
     * literal data. No first-column whitespace is eaten (the col-0 fix for PLAIN dialects).
     */
    private static String[] splitRecordFieldsPlain(String record, CsvFormatOptions options, int maxFieldChars) {
        final char delim = options.delimiter();
        final boolean trimSpaces = options.trimSpaces();
        final int len = record.length();
        List<String> fields = new ArrayList<>();
        int start = 0;
        for (int i = 0; i <= len; i++) {
            if (i == len || record.charAt(i) == delim) {
                fields.add(emitPlainSplitField(record, start, i, trimSpaces, maxFieldChars));
                start = i + 1;
            }
        }
        return fields.toArray(String[]::new);
    }

    /**
     * Extracts the value of a simple (unquoted, unescaped) field {@code record[start, end)}, mirroring
     * {@link CsvBatchIterator#emitPlainField}'s whitespace and cap semantics: under {@code trim_spaces} the
     * value is trimmed and the cap governs the trimmed length; otherwise the raw span is kept verbatim and
     * the cap governs the raw length. Type-specific trimming (a typed column always parses trimmed) is left
     * to the shared {@code tryConvertValue} downstream, so this stays type-agnostic.
     */
    private static String emitPlainSplitField(String record, int start, int end, boolean trimSpaces, int maxFieldChars) {
        if (trimSpaces) {
            while (start < end && record.charAt(start) <= ' ') {
                start++;
            }
            while (end > start && record.charAt(end - 1) <= ' ') {
                end--;
            }
        }
        int fieldLen = end - start;
        if (fieldLen > maxFieldChars) {
            throw new MalformedRowException(fieldSizeExceededDetail(fieldLen, maxFieldChars));
        }
        return record.substring(start, end);
    }

    /**
     * Escaped (quoting off, escaping on) split: protect-only scan so {@code escape + delimiter} is
     * not a field boundary, then a raw emit. {@link #decodeFieldValue} performs the C-style decode
     * afterwards. Trailing empty fields are kept (data-row rule). A field-leading quote is data.
     */
    private static String[] splitRecordFieldsEscaped(String record, CsvFormatOptions options, int maxFieldChars) {
        final char delim = options.delimiter();
        final char esc = options.escapeChar();
        final boolean trimSpaces = options.trimSpaces();
        final int len = record.length();
        List<String> fields = new ArrayList<>();
        int i = 0;
        while (true) {
            long scan = CsvTokenizerKernel.scanUnquotedField(record, i, len, delim, esc, true);
            int fieldEnd = CsvTokenizerKernel.scanFieldEnd(scan);
            fields.add(
                emitEscapedSplitField(record, i, fieldEnd, delim, esc, trimSpaces, CsvTokenizerKernel.scanHasEscape(scan), maxFieldChars)
            );
            if (fieldEnd >= len) {
                break;
            }
            i = fieldEnd + 1;
        }
        return fields.toArray(String[]::new);
    }

    /**
     * Raw substring of an escaped-mode field {@code record[start, end)}. Under {@code trim_spaces},
     * unescaped {@code c <= ' '} is stripped from both ends (except the delimiter itself). An
     * unescaped escape char is not padding when it still has a following byte to protect, so a
     * whitespace escape char (legal in {@link CsvFormatOptions}) is not eaten from the front of a
     * pair; a trailing lone whitespace escape is padding. When the scan saw no escape the walk is
     * a two-pointer trim of unescaped {@code c <= ' '} (except the delimiter); otherwise one
     * forward pass tracks pairing so a long escape-run followed by spaces is linear. The cap
     * governs the emitted length. C-style decode is left to {@link #decodeFieldValue}.
     */
    private static String emitEscapedSplitField(
        String record,
        int start,
        int end,
        char delim,
        char esc,
        boolean trimSpaces,
        boolean hasEscape,
        int maxFieldChars
    ) {
        if (trimSpaces) {
            if (hasEscape) {
                boolean inEscape = false;
                int firstKeep = -1;
                int lastKeep = -1;
                for (int i = start; i < end; i++) {
                    char c = record.charAt(i);
                    boolean escaped = inEscape;
                    if (inEscape) {
                        inEscape = false;
                    } else if (c == esc) {
                        inEscape = true;
                    }
                    boolean padding = c <= ' ' && c != delim && escaped == false && (c != esc || i + 1 >= end);
                    if (padding == false) {
                        if (firstKeep < 0) {
                            firstKeep = i;
                        }
                        lastKeep = i;
                    }
                }
                if (firstKeep < 0) {
                    end = start;
                } else {
                    start = firstKeep;
                    end = lastKeep + 1;
                }
            } else {
                while (start < end && record.charAt(start) <= ' ' && record.charAt(start) != delim) {
                    start++;
                }
                while (end > start && record.charAt(end - 1) <= ' ' && record.charAt(end - 1) != delim) {
                    end--;
                }
            }
        }
        int fieldLen = end - start;
        if (fieldLen > maxFieldChars) {
            throw new MalformedRowException(fieldSizeExceededDetail(fieldLen, maxFieldChars));
        }
        return record.substring(start, end);
    }

    /**
     * QUOTED (RFC 4180, optional backslash escapes) split — the string-domain twin of
     * {@link CsvBatchIterator#splitAndConvertQuoted}. A field-leading quote (after optional outer
     * whitespace, never the delimiter itself even when it is a whitespace byte such as TAB) opens a quoted
     * region where {@code ""} is a literal quote and, when escaping is on, {@code \}+char is decoded with Jackson's quoted-escape rule;
     * quoted content (including inner whitespace) is kept verbatim, an empty quoted field is {@code ""}
     * (downstream null), and only whitespace may follow a closing quote before the delimiter. Unquoted
     * fields are extracted by {@link #emitPlainSplitField} (no escape) or {@link #emitUnquotedEscapedSplitField}
     * (escape present). An unclosed quote throws {@link MalformedRowException#unclosedQuotedField}.
     */
    private static String[] splitRecordFieldsQuoted(String record, CsvFormatOptions options, int maxFieldChars) {
        final char delim = options.delimiter();
        final char quote = options.quoteChar();
        final char esc = options.escapeChar();
        final boolean escapeAware = options.escaping();
        final boolean trimSpaces = options.trimSpaces();
        final int len = record.length();
        List<String> fields = new ArrayList<>();
        int i = 0;
        while (true) {
            // Skip leading outer whitespace to decide quoted vs unquoted. The delimiter is never skipped
            // even when it is itself a whitespace byte (a TAB in TSV), so an empty field before a quoted
            // field is not mistaken for the quoted field. The unquoted branch re-scans from i (not p) so
            // that leading whitespace stays part of an unquoted field.
            int p = i;
            while (p < len && record.charAt(p) <= ' ' && record.charAt(p) != delim) {
                p++;
            }
            boolean lastField;
            int next;
            if (p < len && record.charAt(p) == quote) {
                StringBuilder value = new StringBuilder();
                long qr = CsvTokenizerKernel.decodeQuotedBody(record, p + 1, len, quote, esc, escapeAware, value);
                if (qr == CsvTokenizerKernel.UNCLOSED_QUOTED_FIELD) {
                    throw MalformedRowException.unclosedQuotedField(record, p);
                }
                // Jackson checks maxStringLength on the aggregated value right after the closing quote,
                // before inspecting trailing content, so the cap precedes the content-after-quote check.
                int decodedLen = CsvTokenizerKernel.quotedBodyDecodedLen(qr);
                if (decodedLen > maxFieldChars) {
                    throw new MalformedRowException(fieldSizeExceededDetail(decodedLen, maxFieldChars));
                }
                int r = CsvTokenizerKernel.quotedBodyEndPos(qr);
                while (r < len && record.charAt(r) <= ' ' && record.charAt(r) != delim) {
                    r++;
                }
                if (r < len && record.charAt(r) != delim) {
                    throw new MalformedRowException("unexpected content after a closing quote");
                }
                fields.add(value.toString());
                lastField = r >= len;
                next = r + 1;
            } else {
                long scan = CsvTokenizerKernel.scanUnquotedField(record, i, len, delim, esc, escapeAware);
                boolean hasEsc = CsvTokenizerKernel.scanHasEscape(scan);
                int fieldEnd = CsvTokenizerKernel.scanFieldEnd(scan);
                fields.add(
                    hasEsc
                        ? emitUnquotedEscapedSplitField(record, i, fieldEnd, options, maxFieldChars)
                        : emitPlainSplitField(record, i, fieldEnd, trimSpaces, maxFieldChars)
                );
                lastField = fieldEnd >= len;
                next = fieldEnd + 1;
            }
            if (lastField) {
                break;
            }
            i = next;
        }
        return fields.toArray(String[]::new);
    }

    /**
     * Extracts an unquoted field {@code record[start, end)} that contains the escape character, the
     * string-domain twin of {@link CsvBatchIterator#emitUnquotedEscapedField}. Under {@code trim_spaces}
     * the raw leading whitespace is stripped before the decode loop and trailing decoded whitespace after
     * it (Jackson's TRIM_SPACES order), with the cap on the trimmed length. Under no-trim the whole span is
     * decoded verbatim and the cap governs the full decoded length; type-specific trimming for a typed
     * column is left to {@code tryConvertValue}. A trailing lone escape (no following char) is dropped.
     */
    private static String emitUnquotedEscapedSplitField(String record, int start, int end, CsvFormatOptions options, int maxFieldChars) {
        final char esc = options.escapeChar();
        final boolean trimSpaces = options.trimSpaces();
        StringBuilder value = new StringBuilder(end - start);
        int trimmedLen = CsvTokenizerKernel.decodeUnquotedEscapedBody(record, start, end, esc, trimSpaces, value);
        if (trimmedLen > maxFieldChars) {
            throw new MalformedRowException(fieldSizeExceededDetail(trimmedLen, maxFieldChars));
        }
        return trimmedLen == value.length() ? value.toString() : value.substring(0, trimmedLen);
    }

    private class CsvRecordIterator implements Iterator<List<?>> {
        private final CsvLogicalRecordReader recordReader;
        private final CsvSchema csvSchema;
        private List<?> next;
        private boolean eof;

        CsvRecordIterator(CsvLogicalRecordReader recordReader, CsvSchema csvSchema) {
            this.recordReader = recordReader;
            this.csvSchema = csvSchema;
        }

        @Override
        public boolean hasNext() {
            if (next != null) {
                return true;
            }
            if (eof) {
                return false;
            }
            try {
                next = readNextParsedRecord();
                eof = next == null;
                return eof == false;
            } catch (IOException e) {
                throw surfaceReadFailure(e, READ_RECORD_FAILURE);
            }
        }

        @Override
        public List<?> next() {
            if (hasNext() == false) {
                throw new NoSuchElementException();
            }
            List<?> result = next;
            next = null;
            return result;
        }

        private List<?> readNextParsedRecord() throws IOException {
            String record;
            while ((record = recordReader.readRecord(false)) != null) {
                List<?> row = parseRecord(record);
                if (row != null) {
                    return row;
                }
            }
            return null;
        }

        private List<String> parseRecord(String record) throws IOException {
            // SKIP_EMPTY_LINES does not skip whitespace-only records in the per-record parse context;
            // apply the blank check once here so neither parse path sees blank rows.
            if (isBlankOrComment(record, null, options.delimiter())) {
                return null;
            }
            if (jacksonGrammarApplies() == false) {
                // House tokenizer: QUOTED / PLAIN under no-trim (walker twin) and escaped mode (protect-only
                // scan). Comments are filtered by the callers on the first cell, so they are not dropped
                // here. decodeFieldValue is identity for QUOTED / PLAIN and C-style for escaped.
                int maxFieldChars = options.maxFieldSize() > 0 ? options.maxFieldSize() : Integer.MAX_VALUE;
                String[] fields = splitRecordFields(record, options, maxFieldChars);
                // A configured null marker maps to null here, mirroring what Jackson's withNullValue did at
                // tokenization on the pre-B1 path and what the direct walkers' emitPlainField / tryConvertValue
                // do (exact equality, gated on a non-empty marker, all fields incl. quoted — splitRecordFields
                // strips quotes just as Jackson nulled a quoted "NA"). Without this the raw marker would reach
                // CsvSchemaInferrer, which only knows empty / "null", and flip the inferred type. An unset
                // marker stays untouched: an empty cell is classified per column downstream.
                boolean hasCustomNullValue = options.nullValue() != null;
                String nullValueStr = options.nullValue();
                List<String> row = new ArrayList<>(fields.length);
                for (String field : fields) {
                    String decoded = decodeFieldValue(field);
                    row.add(hasCustomNullValue && nullValueStr.equals(decoded) ? null : decoded);
                }
                return row.isEmpty() ? null : row;
            }
            try (CsvParser parser = sharedCsvMapper.getFactory().createParser(record)) {
                parser.setSchema(csvSchema);
                List<String> row = new ArrayList<>();
                JsonToken token;
                while ((token = parser.nextToken()) != null) {
                    if (token == JsonToken.VALUE_NULL) {
                        row.add(null);
                    } else if (token.isScalarValue()) {
                        row.add(decodeFieldValue(parser.getValueAsString()));
                    } else if (token != JsonToken.START_ARRAY && token != JsonToken.END_ARRAY) {
                        throw new IOException("Unexpected CSV token [" + token + "] while parsing record");
                    }
                }
                return row.isEmpty() ? null : row;
            }
        }
    }

    /**
     * Value decode for the {@code escaped} mode (C-style backslash text semantics): a whole-field {@code \N} is null
     * and {@code \}-sequences un-escape C-style — the named cases {@code \t \n \r \0 \b \f} are
     * the standard C-style output escape set, and any other {@code \c} is {@code c} (its parse
     * rule). Runs only when {@link CsvFormatOptions#decodesEscapes()} (escaping on, quoting off);
     * identity otherwise, and lazy — a field without the escape character (the overwhelmingly common
     * case) is returned as-is, so the decode stays off the hot path. Named escapes ({@code \t},
     * {@code \n}) never put a raw terminator byte in a field, so record bounds stay unambiguous.
     * Escape + delimiter is kept in one field by {@link #splitRecordFieldsEscaped} before this runs.
     */
    private String decodeFieldValue(String value) {
        if (options.decodesEscapes() == false || value == null) {
            return value;
        }
        char esc = options.escapeChar();
        int firstEscape = value.indexOf(esc);
        if (firstEscape < 0) {
            return value;
        }
        if (value.length() == 2 && firstEscape == 0 && value.charAt(1) == 'N') {
            return null; // \N — the DB-export null representation
        }
        StringBuilder sb = new StringBuilder(value.length());
        sb.append(value, 0, firstEscape);
        for (int i = firstEscape; i < value.length(); i++) {
            char c = value.charAt(i);
            if (c != esc || i + 1 == value.length()) {
                sb.append(c);
                continue;
            }
            char next = value.charAt(++i);
            sb.append(decodeEscapeChar(next));
        }
        return sb.toString();
    }

    /**
     * C-style escape decode: maps {@code \t}, {@code \n}, {@code \r}, {@code \0}, {@code \b},
     * {@code \f} to their control-character equivalents; any other {@code \c} decodes to {@code c}.
     * This is the {@code mode: escaped} (quoting off) semantics, used by {@link #decodeFieldValue}.
     * The QUOTED + escaping dialect uses {@link #decodeQuotedEscapeChar} instead — that dialect follows
     * Jackson's CSV escape, which is a strictly smaller control set.
     */
    static char decodeEscapeChar(char next) {
        return switch (next) {
            case 't' -> '\t';
            case 'n' -> '\n';
            case 'r' -> '\r';
            case '0' -> '\0';
            case 'b' -> '\b';
            case 'f' -> '\f';
            // Any other \c is c — including \\ and \' — matching the C-style parse rule.
            default -> next;
        };
    }

    /**
     * Escape decode for the QUOTED dialect with escaping on ({@code quote}/{@code escape} both live),
     * matching Jackson's {@code CsvDecoder}: only {@code \t}, {@code \n}, {@code \r}, {@code \0} are
     * control escapes; every other {@code \c} — including {@code \b} and {@code \f} — is the literal
     * {@code c} (the escape merely protects the next character). This is a strict subset of the C-style
     * {@link #decodeEscapeChar} set, which additionally maps {@code \b}/{@code \f} to control chars; that
     * fuller set stays confined to {@code mode: escaped}, which decodes via {@link #decodeFieldValue}.
     */
    static char decodeQuotedEscapeChar(char next) {
        return switch (next) {
            case 't' -> '\t';
            case 'n' -> '\n';
            case 'r' -> '\r';
            case '0' -> '\0';
            // Everything else — including \b, \f, \\ and \' — is the literal next character (Jackson's CSV rule).
            default -> next;
        };
    }

    private class CsvBatchIterator extends BufferingPageIterator {
        private final BufferedReader reader;
        private final CsvLogicalRecordReader recordReader;
        @Nullable
        private final CsvByteRecordReader byteReader;
        private final InputStream stream;
        private final List<String> projectedColumns;
        private final int batchSize;
        private final List<DatasetField> preResolvedSchema;
        /**
         * Whether the schema was pinned by the plan rather than read off this file's own header. It is what a
         * missing binding means: with no pinned schema the schema IS that header, so its size states this file's
         * width; with one, a split that bound nothing was never told this file's width. See
         * {@link #fileStatedRowWidth}.
         */
        private final boolean pinnedSchema;
        private final ErrorPolicy errorPolicy;
        private final int modeOrdinal;
        private final boolean logErrors;
        private final boolean hasCommentFilter;
        private final boolean hasCustomNullValue;
        @Nullable
        private final String nullValueStr;
        /**
         * True when a blank string cell earns {@code ""} rather than {@code null}: set when {@code null_value}
         * is NOT the empty string (its default is absent, which is also not {@code ""}). Setting
         * {@code null_value: ""} is the one opt-out: it names the blank as the null token and forces
         * {@code null} even on string columns. Any other {@code null_value} (or none at all) leaves this true.
         * <p>The flag is decided once before any row is read.
         */
        private final boolean emptyCellIsEmptyString;
        private final DateFormatter datetimeFormatter;
        private final boolean bracketMultiValues;
        /** The dataset's {@code pad_short_rows}; read per row, hence hoisted off {@link #options}. */
        private final boolean padShortRows;
        private final String sourceLocation;
        /**
         * Object name (last path segment) used in user-facing messages; avoids leaking bucket/prefix for
         * object-store sources.
         */
        private final String messageLocation;
        private final SkipWarnings skipWarnings;
        /**
         * The channel the padded short rows are reported on, or {@link SkipWarnings#NOOP} when padding is off.
         * Deliberately NOT {@link SkipWarnings#of}, which vends {@code NOOP} for the strict policy: padding is
         * orthogonal to {@code error_mode}, and a padded row has to be visible under {@code fail_fast} too — that
         * is the mode where the user asked for nothing to be invented. Its cap, summary and overflow marker are
         * the same machinery {@link #skipWarnings} uses, so a file of short rows cannot flood the response.
         */
        private final SkipWarnings padWarnings;

        /**
         * The pad notice this row staged, or {@code null} when it needed none. Staged rather than emitted at the
         * width check because a short row is not yet a kept row: one of the fields it DOES carry can still fail
         * conversion and drop it under {@code skip_row}, and a notice saying its missing fields were read as null
         * would then describe a row the reader never returned. {@link #flushPadNotice()} emits it where the row is
         * committed; the next width check overwrites it, so a dropped row's notice never reaches a later row.
         */
        private String pendingPadNotice;
        /** The read context's informational sink; the read-time null-marker hint goes here. */
        @Nullable
        private final Consumer<String> warningSink;
        private List<DatasetField> schema;
        /**
         * Raw field index per pinned-schema position, or {@code null} when schema position and file position coincide:
         * no schema is pinned and the reader's own inference is the schema, or the pinned schema was inferred for a
         * headerless file and binds positionally. Lets a column read the file column it names rather than the column
         * that happens to sit at its schema position.
         */
        @Nullable
        private final int[] schemaFieldIndex;
        private int[] projectedIdx;
        /**
         * Widest row this schema accepts before it reads as drift — for a headered file always the FILE's own header
         * width, never the schema's, so naming 5 columns of a 105-column file still bounds rows at 105. Positional
         * binding (an inferred headerless schema) takes {@code schema.size()}; by-name binding takes
         * {@link #bindingMaxRowWidth}, which is {@link HeaderBinding#NO_FILE_WIDTH} for a declared headerless schema.
         * A row narrower than the file's width is {@link #rowWidthFloor}'s concern, not this field's.
         */
        private int rowWidthLimit;
        /** The floor for a file that states no width: every row clears it, so none of them is ever short. */
        private static final int NO_ROW_WIDTH_FLOOR = 0;

        /**
         * Narrowest row this file accepts: the width the file states, which a row has to fill. Only a header states
         * one, so this is the FILE's own header width wherever the file has a header, and {@link #NO_ROW_WIDTH_FLOOR}
         * for a headerless file, whatever schema is pinned over it -- see {@link #fileStatedRowWidth}.
         *
         * <p>It is a field of its own rather than {@link #rowWidthLimit} read the other way, because the two are not
         * the same number on every path: a headerless file bounded from above by its inferred schema's width still
         * has no floor, that schema being a bound on what the sample saw rather than a width the file declares.
         *
         * <p>Set even when {@code pad_short_rows} turns the rejection off, because the padding warning names it.
         */
        private int rowWidthFloor;
        /**
         * Whether {@link #rowWidthLimit} is a width the FILE states rather than the pinned schema's own, which is what
         * a width message names it after. {@link #rowWidthFloor} needs no such field: it is only ever a width the file
         * states, see {@link #fileStatedRowWidth}.
         */
        private boolean rowWidthLimitIsFileStated;
        /**
         * Whether this split has reached a record of the width its file states. Taken as evidence that it is past
         * the value a cut at its start could have landed inside -- evidence, not proof, since an inner line of such
         * a value can carry that many delimiters itself. {@link #cutQuotedValueClause()} is the only reader, and
         * weighs that against what the alternative costs.
         */
        private boolean pastCutTail;
        /** The binding's widest row, or {@link HeaderBinding#NO_FILE_WIDTH}; resolves {@link #rowWidthLimit}. Unused when no binding. */
        private final int bindingMaxRowWidth;
        /**
         * One past the widest raw field index any projected column binds — the addressable length of
         * {@link #sourceToBufferIndex}. Equals the schema size under positional binding; a by-name column
         * can push it beyond that (bind {@code col100} of a 105-column file) or leave it short of the file's width.
         */
        private int sourceIndexBound;
        private DataType[] projectedTypes;
        private DatasetField[] projectedAttrs;
        /**
         * Per-projected-column declared date formatter, or {@code null} for a column with no declared {@code format}.
         * {@code null} array when no column declares one. Resolved ONCE in {@link #initProjection} (never per row) from
         * the reader's physical-keyed {@code declaredDateFormats}, aligned to {@link #projectedAttrs}.
         */
        private DateFormatter[] declaredFormatters;
        /**
         * Projection slots backed by a {@code KEYWORD}/{@code TEXT} source column: the only columns
         * that receive a byte-size hint when building blocks (see {@link #convertRowsToPage}).
         * Precomputed once here so the per-batch hint pass iterates only string columns rather than
         * scanning every projected column for every row (which would add an O(rows x columns) walk
         * even for purely numeric projections).
         */
        private int[] byteHintColumns;
        /**
         * Inverse of {@link #byteHintColumns}: maps a projected column index to its byte-hint slot, or
         * {@code -1} for columns that are not byte-hinted. Lets the direct-block batch loop decide, per
         * column, whether to append straight to the builder or retain the value so the builder can be
         * sized up-front (see {@link #convertDirectBatchToPage}).
         */
        private int[] columnToByteHintSlot;
        // Per-batch retain buffers for the direct-block byte-hint pass, one entry per byte-hint column.
        // The direct path streams records, so a keyword column's total byte size is unknown until the
        // whole batch is parsed. Rather than let the BytesRefArray regrow (and to match the byte-hinted
        // Jackson path), keyword/text values are retained here while the batch is parsed, then replayed
        // into a builder sized with the exact total. The arrays are reused across batches (grown, never
        // shrunk) so the steady state allocates nothing.
        private byte[][] kwRetainData;
        private int[] kwRetainDataLen;
        private int[][] kwRetainValueLen;
        private int kwRetainRows;
        private int columnCount;
        /** Total number of columns in the file schema (not just projected). */
        private int schemaColumnCount;
        /** Which source-column indices are projected (for skipping non-projected fields during splitting). */
        private BitSet projectedFieldSet;
        /** Maps a source-column index to its slot in {@link #rowBuffer} / {@link #projectedTypes}; -1 if not projected. */
        private int[] sourceToBufferIndex;
        private Object[] rowBuffer;
        /**
         * Projection slot of the synthetic {@code _rowPosition} column, or {@code -1} when not
         * requested. Not a CSV source column — filled from {@link #rowStartBytes}, the per-record
         * file-global byte offset (split start byte plus bytes consumed up to the record's first
         * character), so the value is identical for the same physical record across any split
         * layout. Matches the NDJSON {@code recordFileOffset} shape.
         */
        private int rowPositionSlot = -1;
        /**
         * Parallel to {@link #projectedIdx}: the {@link SyntheticColumns.Kind} at slots whose
         * {@code projectedIdx[i] < 0} (i.e. slots with no backing CSV source column), {@code null}
         * elsewhere.
         */
        private SyntheticColumns.Kind[] syntheticKinds;
        /**
         * Parallel to the currently-batched rows: byte offset of each row's first character within
         * the file, computed as {@code splitStartByte + (bytesRead - lastRecordBytes)} at the moment
         * the row was emitted by {@link CsvLogicalRecordReader#readRecord}. Emitted into the
         * {@code _rowPosition} slot during conversion. Sized to the current batch and re-allocated
         * per batch; entries align positionally with {@code rows} / {@code lines}.
         */
        private long[] rowStartBytes;
        /**
         * Parallel to {@link #prefetchedRows}: byte offsets captured at sampling time so that when
         * the prefetched rows are replayed into the data path their {@code _rowPosition} values
         * stay anchored to where they sat in the file.
         */
        private long[] prefetchedRowStartBytes;
        private Iterator<List<?>> csvIterator;
        /**
         * Which value contract the live {@link #csvIterator} carries — the two record sources disagree, and the
         * batch loop must decode exactly once. {@link CsvRecordIterator} (via {@code parseRecord}) already applied
         * {@link #decodeFieldValue}; the Jackson bulk iterators deliver raw values because {@link #newCsvSchema}
         * withholds the escape char in the no-quote modes. Always assigned together with {@link #csvIterator}
         * through {@link #routeCsvIterator}.
         */
        private boolean csvIteratorDeliversDecoded;
        private List<String[]> prefetchedRows;
        private long prefetchedRowsBytes;
        /** Breaker bytes charged for the rows or lines of the batch being read; see {@link #chargeScratch}. */
        private long batchScratchBytes;
        /** Estimated bytes of the batch's rows or lines read so far; the part of {@link #batchScratchBytes} in use. */
        private long batchScratchUsed;
        private static final long SCRATCH_RESERVE_CHUNK_BYTES = 32 * 1024;
        /** Breaker bytes charged for the reused direct-path keyword buffers; released on close. */
        private long retainChargedBytes;
        // Inner close flag: gates hasNext() short-circuit after close and the one-shot teardown below. The base
        // BufferingPageIterator separately gates close()/closeInternal() re-entry; this one also stops iteration.
        private boolean closed = false;
        private long errorCount = 0;
        private long totalRowCount = 0;
        private String lastFieldError;
        /**
         * Errors of the bracket elements {@code null_field} dropped from the cell just converted, which kept its
         * remaining elements or, with none left, reads null (see {@link #tryConvertMultiValue}). Every caller of
         * {@link #tryConvertValue} drains it right after the call: reporting the drops, deferring them with the row's
         * other errors, or discarding them.
         */
        private final List<String> droppedElementErrors = new ArrayList<>();
        /** Non-null iff the iterator is eligible to populate {@link ExternalStats} on close (whole-file read). */
        private final StorageObject cacheableObject;
        /** Non-null iff stats capture is enabled. Wraps the underlying stream so bytesRead is available at close. */
        private final CountingInputStream byteCounter;
        private long rowsEmittedForCache = 0;
        /** True only when {@link #hasNext()} returned false from natural exhaustion (not from close or an exception). */
        private boolean naturallyExhausted = false;
        /** Lazily built once the schema and projection are known. {@code null} until the first batch resolves them. */
        private ColumnStatsAccumulator columnStats;
        /**
         * ALL-scope, non-stripe (whole-file) accumulator over the FULL file schema, fed from the raw parsed
         * record (every file column, including unprojected). {@code null} unless scope is ALL on the
         * whole-file path. Snapshotted at close alongside {@link #columnStats} — its superset wins per column.
         */
        private ColumnStatsAccumulator allFileColumnStats;
        /** True when the direct path feeds {@link #columnStats} inline (gridless PROJECTED cacheable read, tracked columns). */
        private boolean accumulateDirectStats;
        /** True when the most recent batch already accumulated stats inline, so {@link #captureBlockStats} must skip it. */
        private boolean lastBatchAccumulatedStats;

        /** Pinned at iterator open; closes the open-vs-close mtime-race window for the cache key. */
        private final long pinnedMtimeMillis;
        /** True for parallel-parsing chunks — close-time publish carries the partial-chunk marker. */
        private final boolean chunkMode;

        @Nullable
        private final CsvReaderCounters counters;

        /** True when the direct-to-block plain (unquoted) path is eligible (decided once in {@link #read}). */
        private final boolean directBlockPlain;
        /** True when the direct-to-block quoted (RFC 4180) path is eligible (decided once in {@link #read}). */
        private final boolean directBlockQuoted;
        /** Per-projected-column reusable UTF-8 scratch for keyword/text and date fields; null until first use. */
        private BytesRef[] keywordScratch;
        /** Reusable accumulator for quoted/escaped field content on the direct quoted path. */
        private StringBuilder quotedBuf;
        /**
         * Effective per-field value-length cap for the direct-to-block path, in characters. Mirrors
         * Jackson's {@code StreamReadConstraints.maxStringLength} (which {@link #read} wires from
         * {@code maxFieldSize}). {@code maxFieldSize == 0} means "no limit", normalised here to
         * {@link Integer#MAX_VALUE} so the hot-path comparison never fires.
         */
        private final int maxFieldChars;

        // Typed per-row staging for the direct-to-block path. A row is parsed into these typed slots
        // and only flushed to the block builders once it is accepted in full (all-or-nothing), so a
        // mid-row rejection never leaves a partial row in the builders. Using primitive arrays instead
        // of an Object[] keeps longs/ints/doubles/booleans off the heap: no per-cell boxing. Each
        // column writes only the slot matching its element type ({@link #directElements}).
        private ElementType[] directElements;
        private long[] stageLong;
        private int[] stageInt;
        private double[] stageDouble;
        private boolean[] stageBool;
        private BytesRef[] stageRef;
        private boolean[] stageNull;

        // Current direct-path record view (a range into the record reader's reusable char[]), captured so
        // the cold error/warning paths can lazily materialize the raw row String without allocating one
        // on the accepted hot path. Set at the top of splitAndConvertDirect for each row.
        private char[] directRecBuf;
        private int directRecFrom;
        private int directRecTo;

        // Number of data records (blank/comment/cap-skipped records excluded) consumed by the most recent
        // convertDirectBatchToPage call. Zero distinguishes end of stream from an all-skipped lenient batch.
        private int directBatchRecordsRead;

        // advanceDirectRecord outcomes: a usable data record, a record to skip (blank/comment/over-cap), end of stream.
        private static final int DIRECT_DATA = 0;
        private static final int DIRECT_SKIP = 1;
        private static final int DIRECT_EOF = 2;

        /**
         * File-global byte offset of this split's first byte. Combined with the recordReader's
         * cumulative byte count to produce a split-invariant {@code _rowPosition} for every
         * emitted record. Same role as NDJSON's {@code recordOffsetBase}.
         */
        private final long splitStartByte;

        /** Canonical-stripe grid in bytes for per-stripe stats capture; {@code <= 0} disables it. */
        private final long statsStripeSize;
        private final int statsMaxExtremumBytes;
        /**
         * How much per-stripe statistics this read harvests. {@link StripeColumnScope#NONE} harvests nothing;
         * {@link StripeColumnScope#COUNT} the per-stripe row count only; {@link StripeColumnScope#PROJECTED}
         * row count plus min/max/null for the projected columns; {@link StripeColumnScope#ALL} adds min/max/null
         * for EVERY file column — harvested by {@link #harvestAllColumns} straight from the raw parsed record
         * (the output page only carries the projected columns), so ALL's committed set is a strict superset of
         * PROJECTED's. Row count is harvested in every mode except {@code NONE} — including a zero-projection
         * {@code COUNT(*)} read.
         */
        private final StripeColumnScope statsColumnScope;
        /** Whether this read reaches the file's true end — only then may its last stripe be terminal. */
        private final boolean statsFileFinal;
        /**
         * Shared canonical-stripe harvester (byte-range cover model). Non-null only when stripe capture is
         * active ({@code statsStripeSize > 0}); owns the per-stripe accumulators and the close-time emit loop.
         */
        private final StripeStatsHarvester stripeHarvester;
        /**
         * Set when per-stripe capture must safe-miss — row/page misalignment during accumulation, or a
         * setup-time offset gap. Only meaningful in chunk mode ({@code statsStripeSize > 0}): once set,
         * accumulation stops and the close hook emits no stripe fragments (the file re-scans warm). The
         * non-chunk whole-file publish does not consult it — stripe attribution is irrelevant there.
         */
        private boolean stripeCaptureDisabled = false;
        /**
         * Set when the error policy RECOVERED an over-{@code external_max_record_size} record by dropping it (the
         * bracket/record-reader path). Unlike a normal SKIP_ROW drop, that survivor loss is determined by the
         * {@code external_max_record_size} query PRAGMA, which is NOT in the cache fingerprint -- so a warm query under a
         * larger cap would serve this scan's under-count instead of its own N. Suppress the whole publish
         * (safe-miss, re-scan) rather than cache a pragma-dependent count. Rare (pathological oversized records).
         */
        private boolean recordCapDropped = false;

        /**
         * Set when SKIP_ROW dropped a row because a PROJECTED column's value failed coercion. Which columns are
         * coerced is decided by the query's projection, and the projection is not in the cache identity (path +
         * mtime + config fingerprint + read configuration): a COUNT(*) over the same dataset coerces nothing,
         * drops nothing, and answers N where this scan measured N-1. So the whole publish is suppressed -- the row
         * count AND every column family, since a co-projected column's statistics are computed over the same
         * projection-dependent survivor set. Structural drops (width and tokeniser faults) are decided before the
         * projection and still commit; NULL_FIELD nulls the cell and drops nothing.
         */
        private boolean projectionDependentDrop = false;
        /**
         * The byte offsets of the rows that SURVIVED into the current page, in page order. {@link #rowStartBytes}
         * holds an offset for every PARSED row (including ones later dropped by a structural/field error during
         * {@link #convertRowsToPage}); this array holds only the accepted rows, so it stays length-aligned with
         * the emitted page and per-stripe capture keeps working across a row drop. {@code null} when offsets are
         * not tracked.
         */
        private long[] acceptedRowStartBytes;
        /**
         * Maps the Jackson bulk path's per-row char offset to a file-global byte offset without
         * re-decoding. {@code null} on the per-record reader path (already byte-exact) and when stripe
         * capture is off or the encoding is not UTF-8 (then stripe capture safe-misses).
         */
        private ByteOffsetTrackingReader bulkByteTracker;
        /** The Jackson bulk mapping iterator, retained to read each row's start char offset. */
        private MappingIterator<List<?>> bulkRows;
        /** Last bulk-path char offset queried, to enforce the tracker's non-decreasing contract / detect anomalies. */
        private long bulkLastCharOffset = 0L;
        /** Byte-path scratch and pre-encoded option bytes (initialized only when {@link #byteReader} != null). */
        @Nullable
        private final byte[] nullValueUtf8;
        @Nullable
        private final byte[] commentPrefixUtf8;
        private final boolean structuralFastPathAllowed;
        private byte[] dateScratch;
        private char[] asciiScratch;
        private byte[] directByteRecBuf;
        private int directByteRecFrom;
        private int directByteRecTo;
        private int maxProjectedColumnIndex = -1;
        private int directStopAfterFieldIndex = Integer.MAX_VALUE;
        private int directKnownTotalFields = -1;
        private BytesRef[] quotedByteScratch;

        CsvBatchIterator(
            BufferedReader reader,
            CsvLogicalRecordReader recordReader,
            @Nullable CsvByteRecordReader byteReader,
            InputStream stream,
            List<String> projectedColumns,
            int batchSize,
            List<DatasetField> preResolvedSchema,
            @Nullable HeaderBinding headerBinding,
            boolean pinnedSchema,
            ErrorPolicy errorPolicy,
            String sourceLocation,
            StoragePath objectPath,
            StorageObject cacheableObject,
            CountingInputStream byteCounter,
            long pinnedMtimeMillis,
            boolean chunkMode,
            CsvReaderCounters counters,
            boolean directBlockPlain,
            boolean directBlockQuoted,
            long splitStartByte,
            long statsStripeSize,
            boolean statsFileFinal,
            StripeColumnScope statsColumnScope,
            int statsMaxExtremumBytes,
            @Nullable StripeStatsSink statsStripeSink,
            @Nullable Consumer<String> warningSink
        ) {
            this.reader = reader;
            this.recordReader = recordReader;
            this.byteReader = byteReader;
            this.stream = stream;
            this.projectedColumns = projectedColumns;
            this.batchSize = batchSize;
            this.preResolvedSchema = preResolvedSchema;
            this.schemaFieldIndex = headerBinding == null ? null : headerBinding.fieldIndex();
            this.bindingMaxRowWidth = headerBinding == null ? HeaderBinding.NO_FILE_WIDTH : headerBinding.maxRowWidth();
            this.pinnedSchema = pinnedSchema;
            this.errorPolicy = errorPolicy;
            this.modeOrdinal = errorPolicy.mode().ordinal();
            this.logErrors = errorPolicy.logErrors();
            this.hasCommentFilter = options.commentPrefix().isEmpty() == false;
            this.commentPrefixUtf8 = hasCommentFilter ? options.commentPrefix().getBytes(StandardCharsets.UTF_8) : null;
            this.hasCustomNullValue = options.nullValue() != null;
            this.nullValueStr = options.nullValue();
            this.nullValueUtf8 = hasCustomNullValue ? nullValueStr.getBytes(StandardCharsets.UTF_8) : null;
            this.structuralFastPathAllowed = options.quoting() == false || options.quoteChar() > ' ';
            this.emptyCellIsEmptyString = "".equals(options.nullValue()) == false;
            this.datetimeFormatter = options.datetimeFormatter();
            this.bracketMultiValues = options.multiValueSyntax() == CsvFormatOptions.MultiValueSyntax.BRACKETS;
            this.padShortRows = options.padShortRows();
            this.sourceLocation = sourceLocation;
            this.messageLocation = objectPath.objectName();
            this.cacheableObject = cacheableObject;
            this.byteCounter = byteCounter;
            this.pinnedMtimeMillis = pinnedMtimeMillis;
            this.chunkMode = chunkMode;
            this.counters = counters;
            this.directBlockPlain = directBlockPlain;
            this.directBlockQuoted = directBlockQuoted;
            this.maxFieldChars = options.maxFieldSize() > 0 ? options.maxFieldSize() : Integer.MAX_VALUE;
            this.splitStartByte = splitStartByte;
            this.statsStripeSize = statsStripeSize;
            this.statsMaxExtremumBytes = statsMaxExtremumBytes;
            this.statsColumnScope = statsColumnScope != null ? statsColumnScope : StripeColumnScope.PROJECTED;
            this.statsFileFinal = statsFileFinal;
            this.stripeHarvester = statsStripeSize > 0
                ? new StripeStatsHarvester(statsStripeSize, statsFileFinal, statsStripeSink, statsMaxExtremumBytes)
                : null;
            // Same fallback as SkipWarnings, so a read context without a sink (tests, benchmarks) does not silence one
            // read-time channel while the other still reaches HeaderWarning. Production read paths always supply one.
            this.warningSink = warningSink != null ? warningSink : message -> HeaderWarning.addWarning(message);
            this.skipWarnings = SkipWarnings.of(
                errorPolicy,
                errorPolicy.mode() == ErrorPolicy.Mode.NULL_FIELD
                    ? "Some values in [" + messageLocation + "] cannot be read; returning null, and skipping rows that cannot be parsed"
                    : "Some rows in [" + messageLocation + "] cannot be read; skipping them",
                "Some values in [" + messageLocation + "] cannot be read; " + SkipWarnings.REMOVED_FROM_MULTI_VALUE_OUTCOME,
                this.warningSink
            );
            this.padWarnings = options.padShortRows()
                ? new SkipWarnings(
                    "Some rows in [" + messageLocation + "] are " + MISSING_TRAILING_FIELDS + "; reading those fields as null",
                    this.warningSink
                )
                : SkipWarnings.NOOP;
        }

        @Override
        public boolean hasNext() {
            if (closed) {
                return false;
            }
            if (nextPage != null) {
                return true;
            }
            long startTotal = totalRowCount;
            long startError = errorCount;
            try {
                nextPage = readNextBatch();
                if (nextPage == null) {
                    naturallyExhausted = true;
                    return false;
                }
                return true;
            } catch (IOException e) {
                throw surfaceReadFailure(e, "Failed to read CSV batch");
            } finally {
                long deltaTotal = totalRowCount - startTotal;
                long deltaErrors = errorCount - startError;
                if (counters != null) {
                    counters.addRowsEmitted(deltaTotal - deltaErrors);
                    counters.addParseErrors(deltaErrors);
                }
            }
        }

        @Override
        public Page next() {
            if (hasNext() == false) {
                throw new NoSuchElementException();
            }
            Page result = nextPage;
            nextPage = null;
            rowsEmittedForCache += result.getPositionCount();
            captureBlockStats(result);
            return result;
        }

        private void captureBlockStats(Page page) {
            // NONE: harvest nothing. Otherwise we harvest at minimum the per-stripe row count — including for a
            // zero-projection COUNT(*) read (columnCount == 0), the regression this scope gate fixes: the old
            // `columnCount == 0` early-return killed all harvest, so a warm COUNT(*) re-scanned the whole file.
            if (cacheableObject == null || projectedAttrs == null || statsColumnScope == StripeColumnScope.NONE) {
                return;
            }
            // The projected-column harvest below feeds from the output page (the query's projected columns;
            // zero blocks for COUNT(*)). ALL's UNPROJECTED file columns are harvested separately, straight
            // from the raw parsed record, in {@link #harvestAllColumns} during conversion — there is no block
            // here for a column the query never projected.
            if (statsStripeSize > 0) {
                // Chunk-parallel read: per-stripe fragments are the only cacheable contribution. Accumulate
                // while capture stays aligned; once disabled it is a permanent safe-miss, so stop — the
                // whole-chunk harvest below would feed a doomed PARTIAL the coordinator just discards.
                if (rowStartBytes != null && stripeCaptureDisabled == false) {
                    accumulateStripes(page);
                }
                return;
            }
            // Non-stripe whole-file path. Only PROJECTED harvests the projected columns here; COUNT harvests
            // none (the close hook still publishes rowsEmittedForCache) and ALL harvests EVERY file column
            // straight from the raw record in harvestAllColumns (a strict superset), so the projected
            // re-harvest is skipped — mirrors NDJSON.
            if (statsColumnScope != StripeColumnScope.PROJECTED || columnCount == 0) {
                return;
            }
            // The direct path already accumulated this page's stats inline during parsing (see
            // appendStagedRow); re-walking the blocks here would double count.
            if (lastBatchAccumulatedStats) {
                return;
            }
            if (columnStats == null) {
                columnStats = ColumnStatsAccumulator.forProjectedAttributes(projectedAttrs);
            }
            for (int i = 0; i < columnCount; i++) {
                columnStats.acceptBlockAt(i, page.getBlock(i));
            }
        }

        /**
         * Per-stripe accumulation: attribute each row in {@code page} to its canonical stripe by its own
         * file-global byte start ({@link #rowStartBytes}), summing rows + per-column min/max/null per stripe.
         * A page that stays within one stripe (the common case) is folded whole with no per-position
         * filtering. If the page's positions don't line up with the captured offsets, capture safe-misses
         * for the whole file rather than risk misattribution. Byte ranges / cover anchors are NOT tracked
         * here — they are derived from the chunk's byte geometry in {@link #emitPerStripe}.
         */
        private void accumulateStripes(Page page) {
            int n = page.getPositionCount();
            // Attribute by the SURVIVING rows' offsets (page-aligned): a row dropped during convertRowsToPage is
            // absent from both the page and this array. The shared run-walk owns the offset/page alignment invariant
            // (fail-loud assert + safe-miss); this consumer only folds the projected columns + row count per run.
            // COUNT scope harvests rows only (no column accumulator). Only PROJECTED builds a per-stripe
            // projected-column accumulator (when there are any — a zero-projection COUNT(*) read has none).
            // Under ALL, every file column (incl. the projected ones) is accumulated in harvestAllColumns
            // (acc.allCols) from the raw record — a strict superset that shadows acc.cols at emit — so the
            // projected accumulator is skipped, mirroring NDJSON.
            long[] offsets = acceptedRowStartBytes;
            boolean aligned = stripeHarvester.forEachRun(offsets, offsets == null ? -1 : offsets.length, n, (ordinal, acc, from, to) -> {
                if (acc.cols == null && statsColumnScope == StripeColumnScope.PROJECTED && projectedAttrs.length > 0) {
                    acc.cols = ColumnStatsAccumulator.forProjectedAttributes(projectedAttrs);
                }
                if (acc.cols != null) {
                    if (from == 0 && to == n) {
                        for (int b = 0; b < columnCount; b++) {
                            acc.cols.acceptBlockAt(b, page.getBlock(b));
                        }
                    } else {
                        int[] positions = new int[to - from];
                        for (int p = 0; p < positions.length; p++) {
                            positions[p] = from + p;
                        }
                        for (int b = 0; b < columnCount; b++) {
                            var filtered = page.getBlock(b).filter(false, positions);
                            try {
                                acc.cols.acceptBlockAt(b, filtered);
                            } finally {
                                filtered.close();
                            }
                        }
                    }
                }
                acc.rows += (to - from);
            });
            if (aligned == false) {
                stripeCaptureDisabled = true; // alignment lost — safe miss
            }
        }

        /**
         * Emits one stripe-addressed fragment for every stripe this chunk's byte range
         * {@code [splitStartByte, chunkAbsEnd)} overlaps — including stripes with no records (a stripe whose
         * grid line falls inside a record of the lower stripe, so its first record lands in the next chunk;
         * this chunk still owns that stripe's left edge and must anchor it). Cover anchors are pure
         * byte-range-overlap predicates: anchored-at-start iff this chunk covers the stripe's left grid line
         * ({@code splitStartByte <= ordinal*B}), complete-on-the-right iff it covers the right grid line
         * ({@code chunkAbsEnd >= (ordinal+1)*B}) or this is the file-final chunk. Record attribution is by
         * each record's own start, so per-stripe row counts are scan-invariant; the coordinator folds
         * fragments per ordinal by interval-cover, and misaligned sibling tilings collapse to one answer.
         */
        private void emitPerStripe() {
            // chunkAbsEnd is in the same (decompressed) coordinate as the per-record offsets: compression is
            // a delegating layer (DecompressingStorageObject), so byteCounter counts decompressed bytes. The
            // byte-range cover loop itself lives in the shared StripeStatsHarvester.
            long chunkBytes = byteReader != null ? byteReader.bytesRead() : (byteCounter != null ? byteCounter.getBytesRead() : -1L);
            // Byte-exactness tripwire for the tracked-Jackson path. The tracker INFERS byte widths from
            // decoded chars, which assumes well-formed UTF-8: a malformed sequence the decoder replaced with
            // U+FFFD is counted at the replacement's width, skewing every subsequent record offset -- and
            // differently-chunked scans of the same file would then attribute boundary records to DIFFERENT
            // stripes (a chunk starting after the bad bytes restarts byte-exact), interleaving into a wrong
            // warm count under a "complete" cover. This emit only runs after a clean full drain, where the
            // inferred end must equal the actual bytes consumed; a mismatch means the offsets are not
            // byte-exact -- safe-miss the whole chunk rather than commit mis-attributed stripes. Data
            // condition, not a bug: no assert.
            // Both offset sources INFER byte widths from decoded chars: the bulk Jackson path via
            // bulkByteTracker, the record-reader path (bracket / _rowPosition projected) via
            // CsvLogicalRecordReader's own per-char accounting (recordReader.bytesRead()). On the bulk path
            // the tracker read the body (recordReader only consumed the header); on the record-reader path the
            // recordReader read everything, so its bytesRead() is the whole chunk's inferred end. Either way,
            // after this clean full drain the inferred end must equal the actual bytes the CountingInputStream
            // saw; a mismatch means malformed UTF-8 skewed the offsets -- safe-miss.
            long inferredEndOffset = byteReader != null
                ? splitStartByte + byteReader.bytesRead()
                : (bulkByteTracker != null ? bulkByteTracker.inferredEndOffset() : splitStartByte + recordReader.bytesRead());
            if (chunkBytes >= 0 && inferredEndOffset != splitStartByte + chunkBytes) {
                stripeCaptureDisabled = true;
                return;
            }
            stripeHarvester.emit(
                sourceLocation,
                splitStartByte,
                chunkBytes,
                pinnedMtimeMillis,
                computeConfigFingerprint(),
                readConfig,
                errorPolicy.isStrict(),
                schema
            );
        }

        /**
         * Bulk Jackson iterator that also tracks per-record byte offsets via {@link ByteOffsetTrackingReader},
         * so canonical-stripe attribution works on the fast path without dropping onto the per-record reader.
         * Live only when {@link #jacksonGrammarApplies()} (trim on, not escaped) and the encoding is
         * UTF-8; under no-trim or escaped mode the read routes through the per-record recordReader path
         * instead (which supplies byte-exact offsets for any encoding), so this tracked bulk path stays
         * idle there.
         */
        @SuppressWarnings({ "rawtypes", "unchecked" })
        private Iterator<List<?>> newTrackedJacksonBulkIterator() throws IOException {
            // The header row and any schema-inference sample were already consumed from `reader` through
            // recordReader, so the tracker's first character sits at splitStartByte + recordReader.bytesRead(),
            // not at splitStartByte. Basing it at splitStartByte would skew every first-split row offset by the
            // header's byte length — and asymmetrically, since non-first splits skip no header — so the same
            // file read with different chunkings would attribute boundary records to different stripes and the
            // sibling tilings would fold to disagreeing per-stripe counts (a silently wrong cached aggregate).
            bulkByteTracker = new ByteOffsetTrackingReader(reader, splitStartByte + recordReader.bytesRead());
            bulkRows = sharedCsvMapper.readerFor(List.class).with(newCsvSchema()).readValues(bulkByteTracker);
            return (Iterator) bulkRows;
        }

        @Override
        protected void closeInternal() throws IOException {
            if (closed == false) {
                closed = true;
                releaseScratch();
                if (retainChargedBytes > 0) {
                    blockFactory.breaker().addWithoutBreaking(-retainChargedBytes);
                    retainChargedBytes = 0;
                }
                if (prefetchedRowsBytes > 0) {
                    blockFactory.breaker().addWithoutBreaking(-prefetchedRowsBytes);
                    prefetchedRowsBytes = 0;
                    prefetchedRows = null;
                }
                // Close the reader/stream even if a stats publish throws — the publish is best-effort
                // caching, the close is not.
                try {
                    if (modeOrdinal != ErrorPolicy.Mode.FAIL_FAST.ordinal() && errorCount > 0) {
                        logger.info(
                            "CSV parsing completed with [{}] errors out of [{}] rows (policy: {})",
                            errorCount,
                            totalRowCount,
                            errorPolicy.mode()
                        );
                    }
                    // Which rows survive is a function of four things: the file bytes, the error policy (pinned by
                    // the cache fingerprint), the resolved read configuration (stamped beside it -- a declared type
                    // or date pattern decides which values coerce, so it decides which rows drop), and the
                    // PROJECTION, because only projected columns are coerced at all.
                    //
                    // The first three are in the identity, so a dropped row does not make these stats wrong for this
                    // read: they are committed as this configuration's measurement and the cache refuses to serve
                    // them to a read configured differently. The fourth is not, and cannot be -- projection is
                    // per-query, and the coordinator and a data node see different ones. So a drop DECIDED BY the
                    // projection -- a projected column's value failing coercion under skip_row, see
                    // projectionDependentDrop -- suppresses the whole publish, because no identity downstream can
                    // separate this scan's N-1 from a COUNT(*) scan's N over the same file. Structural drops are
                    // projection-independent (they drop whatever is projected) and commit; null_field does not
                    // drop at all. Suppressing on any dropped row instead of on this one would be over-broad, and
                    // would take the other two with it.
                    //
                    // FAIL_FAST aborts before EOF, so naturallyExhausted gates it out. NONE scope suppresses all
                    // publishing. (A scan cut short mid-way -- LIMIT, cancellation, a chunk exceeding its error
                    // budget -- leaves naturallyExhausted false or an uncovered stripe, so it safe-misses rather
                    // than serving; the coordinator's whole-file poison covers the non-clean-close case.)
                    if (cacheableObject != null
                        && naturallyExhausted
                        && pinnedMtimeMillis >= 0
                        && schema != null
                        && recordCapDropped == false
                        && projectionDependentDrop == false
                        && statsColumnScope != StripeColumnScope.NONE) {
                        if (statsStripeSize > 0) {
                            assert columnStats == null : "the inline column fold must stay disarmed under a stripe grid";
                            // Chunk-parallel read: only per-stripe fragments are cacheable. Emit one
                            // stripe-addressed fragment per stripe this chunk touched (the coordinator
                            // interval-covers and folds them) if capture stayed aligned and non-empty;
                            // otherwise safe-miss. A whole-chunk publish here would be an un-addressable
                            // PARTIAL the coordinator just discards — wasted work. Mirrors NDJSON.
                            if (stripeCaptureDisabled == false && stripeHarvester.isEmpty() == false) {
                                emitPerStripe();
                            }
                        } else {
                            // Non-chunk whole-file read. Only PROJECTED builds columnStats; COUNT and ALL
                            // build none. ALL commits allFileColumnStats instead (every file column), a strict
                            // superset of PROJECTED's set.
                            Map<String, ExternalStats.ColumnStats> cols = StripeStatsHarvester.mergeColumnStats(
                                columnStats,
                                allFileColumnStats
                            );
                            OptionalLong bytesRead = byteReader != null
                                ? OptionalLong.of(byteReader.bytesRead())
                                : (byteCounter == null ? OptionalLong.empty() : OptionalLong.of(byteCounter.getBytesRead()));
                            String fingerprint = computeConfigFingerprint();
                            ExternalStats.Stats statsRecord = new ExternalStats.Stats(rowsEmittedForCache, bytesRead, cols);
                            // Whole-file publishes carry no partial marker; per-chunk publishes carry one, and
                            // the ParallelParsingCoordinator publishes a finalize marker at clean whole-file
                            // completion so the coordinator's reconciler only commits the merge then.
                            publishToCaptureSink(
                                sourceLocation,
                                pinnedMtimeMillis,
                                fingerprint,
                                statsRecord,
                                schema,
                                sizeInBytesFromLength()
                            );
                        }
                    }
                } finally {
                    IOUtils.close(reader, stream);
                }
            }
        }

        /** Returns the file's length-derived size when known by the cacheable storage object, else empty. */
        private OptionalLong sizeInBytesFromLength() {
            if (cacheableObject == null) {
                return OptionalLong.empty();
            }
            try {
                return OptionalLong.of(cacheableObject.length());
            } catch (IOException | UnsupportedOperationException e) {
                return OptionalLong.empty();
            }
        }

        private void publishToCaptureSink(
            String filePath,
            long mtimeMillis,
            String fingerprint,
            ExternalStats.Stats stats,
            List<DatasetField> resolvedSchema,
            OptionalLong lengthSize
        ) {
            SourceStatistics sourceStats = TextFormatStats.build(Optional.of(stats), lengthSize, resolvedSchema, statsMaxExtremumBytes);
            Map<String, Object> base = new HashMap<>();
            base.put(ExternalStats.MTIME_MILLIS_KEY, mtimeMillis);
            base.put(ExternalStats.CONFIG_FINGERPRINT_KEY, fingerprint);
            // Absent means UNKNOWN — see ExternalStats#READ_CONFIG_FINGERPRINT_KEY. Never stamp an empty string:
            // absence and "" would then be indistinguishable to a comparator.
            if (readConfig.isEmpty() == false) {
                base.put(ExternalStats.READ_CONFIG_FINGERPRINT_KEY, readConfig);
            }
            // Only FAIL_FAST licenses this count to cross resolved read configurations: any structural mismatch aborts before publish,
            // so a committed count is the physical record count for every declaration. Under the lenient policies dropped rows make a
            // committed count a survivor count for this read, not the file's physical record count.
            if (errorPolicy.isStrict()) {
                base.put(ExternalStats.ROW_COUNT_READ_CONFIG_INDEPENDENT_KEY, ExternalStats.ROW_COUNT_LICENCE);
            }
            if (chunkMode) {
                base.put(ExternalStats.PARTIAL_CHUNK_KEY, Boolean.TRUE);
            }
            Map<String, Object> flat = SourceStatisticsSerializer.embedStatistics(base, sourceStats);
            ExternalStatsCapture.record(filePath, flat);
        }

        private Page readNextBatch() throws IOException {
            // Reset per batch; only the direct path sets it true (in convertDirectBatchToPage) so that
            // the sample/boxed page paths still capture stats via the block walk in captureBlockStats.
            lastBatchAccumulatedStats = false;
            boolean useDirectBlock = directBlockPlain || directBlockQuoted;
            if (schema == null) {
                if (preResolvedSchema != null) {
                    schema = preResolvedSchema;
                } else if (options.headerRow() == false) {
                    schema = inferSchemaHeaderlessFromBatchReader();
                    if (schema == null) {
                        return null;
                    }
                } else {
                    String headerLine = null;
                    String record;
                    while ((record = recordReader.readRecord(false)) != null) {
                        if (isLeadingBlankOrCommentRecord(record, options.commentPrefix())) {
                            continue;
                        }
                        headerLine = record;
                        break;
                    }
                    if (headerLine == null) {
                        return null;
                    }
                    if (counters != null) {
                        counters.markHeaderDetected();
                    }
                    schema = parseSchema(headerLine);
                    if (schema == null) {
                        schema = inferSchemaFromBatchReader(headerLine);
                    }
                    if (schema == null) {
                        return null;
                    }
                }
                initProjection();

                boolean useBracketAwareParsing = bracketMultiValues && options.delimiter() == ',';
                if (useBracketAwareParsing == false && useDirectBlock == false && csvIterator == null) {
                    // Hot data path: Jackson reads directly from the BufferedReader and tokenizes records in its
                    // own bulk char buffer. The per-record byte cap is enforced upstream by the wrapping
                    // CsvRecordCappingInputStream, so we don't need CsvLogicalRecordReader's per-char loop here.
                    //
                    // Two exceptions route through the recordReader-backed per-record iterator instead of the
                    // Jackson bulk path. read() suppresses the byte-level cap wrap on both to match (see
                    // useRecordReaderPath):
                    // 1. _rowPosition projected (rowPositionSlot >= 0, i.e. _file.record_ref): each
                    // record must advance CsvLogicalRecordReader's byte accounting so the offset
                    // (splitStartByte + bytesRead - lastRecordBytes) stays exact; the Jackson bulk path
                    // bypasses recordReader and would pin every data row at the header boundary.
                    // 2. Jackson's grammar does not apply (no-trim, or escaped; see
                    // jacksonGrammarApplies): under no-trim Jackson mis-splits padded-quoted fields and
                    // eats first-column leading whitespace, and escaped mode uses the house protect-only
                    // scan. The record path tokenizes with splitRecordFields (parseRecord). Stripe capture
                    // still composes: recordReader supplies byte-exact per-record offsets (the
                    // bulkByteTracker == null branch below), validated by the emit-time tripwire, so
                    // capture is NOT disabled here even for non-UTF-8 — recordReader counts bytes per
                    // options.encoding().
                    if (rowPositionSlot >= 0 || jacksonGrammarApplies() == false) {
                        // parseRecord already applied decodeFieldValue. QUOTED / PLAIN decode is identity;
                        // escaped decode is C-style. The iterator contract is DECODED.
                        routeCsvIterator(newCsvIterator(recordReader), true);
                    } else if (statsStripeSize > 0 && StandardCharsets.UTF_8.equals(options.encoding())) {
                        // Stripe capture on the bulk path: wrap the reader so each row's char offset maps to a
                        // file-global byte offset (record-canonical stripe attribution) without leaving the fast
                        // Jackson path or re-decoding. Non-UTF-8 falls through and stripe capture safe-misses.
                        routeCsvIterator(newTrackedJacksonBulkIterator(), false);
                    } else {
                        // Plain Jackson bulk path: neither a byte tracker (set only on the UTF-8 stripe path
                        // above) nor the record-reader path (rowPositionSlot >= 0) is active, so recordReader is
                        // never advanced. Any per-row offset would be derived from its frozen byte accounting and
                        // collapse every row onto one stripe — a wrong warm count/min/max. If stripe capture would
                        // otherwise be attempted here (e.g. ALL scope on a non-UTF-8 input), disable it so the read
                        // safe-misses and a warm aggregate re-scans rather than serving fabricated per-stripe stats.
                        if (statsStripeSize > 0) {
                            stripeCaptureDisabled = true;
                        }
                        routeCsvIterator(newJacksonBulkIterator(reader), false);
                    }
                }
            }
            // Direct-block fast path (elastic/elasticsearch#152300): drain the schema-sample's prefetched rows
            // through the shared String[] conversion so the row sequence (parity) is identical regardless of
            // path, then run the direct-block batch loop. Stripe capture composes on this path: nextRecord()
            // commits byte-exact per-record accounting, so convertDirectBatchToPage attributes each record to its
            // canonical stripe by its own file-global byte start (COUNT/PROJECTED); ALL scope, which needs the
            // raw String[] for every file column, routes to the non-direct harvest path (directEligible excludes
            // it). The emit-time byte-exactness tripwire safe-misses on any skew — never a wrong value.
            if (useDirectBlock && prefetchedRows != null) {
                List<String[]> rows = new ArrayList<>(prefetchedRows);
                // Stripe capture: the sampled rows carry their own file-global byte offsets (captured at
                // sampling time, parallel to prefetchedRows). Hand them to convertRowsToPage via rowStartBytes so
                // the prefetched rows are stripe-attributed exactly like the direct loop's records, then null the
                // parallel arrays so the next batch (the direct loop) re-derives offsets from the record reader.
                if (statsStripeSize > 0 && cacheableObject != null && stripeCaptureDisabled == false) {
                    rowStartBytes = prefetchedRowStartBytes;
                }
                prefetchedRows = null;
                prefetchedRowStartBytes = null;
                blockFactory.breaker().addWithoutBreaking(-prefetchedRowsBytes);
                prefetchedRowsBytes = 0;
                Page page = convertRowsToPage(rows);
                if (page != null) {
                    return page;
                }
                // No accepted rows in the sample under a lenient policy: fall through to the direct loop.
            }
            if (useDirectBlock) {
                while (true) {
                    Page page = convertDirectBatchToPage(batchSize);
                    if (directBatchRecordsRead == 0) {
                        return null;
                    }
                    if (page != null || modeOrdinal == ErrorPolicy.Mode.FAIL_FAST.ordinal()) {
                        return page;
                    }
                }
            }
            boolean bracketAware = csvIterator == null && bracketMultiValues && options.delimiter() == ',';
            // ALL scope must observe every file column, including unprojected ones; the fused bracket
            // conversion ({@link #splitAndConvertProjected}) walks a line once and materialises ONLY the
            // projected fields, so it cannot feed the all-column accumulator. Route ALL through the
            // full-split {@code readRowsBracketAware} path instead (one String[] of every field per row) —
            // the opt-in cost of the broad mode. Narrower scopes keep the fused fast path.
            boolean useFusedBracketPath = bracketAware && statsColumnScope != StripeColumnScope.ALL;
            // Capture per-row offsets when _rowPosition is projected (record-reader path), when the bulk
            // path is tracking byte offsets for stripe capture, or — for ANY scope, not just ALL — whenever
            // stripe capture is active and a record-advancing path can supply real offsets; otherwise it is
            // dead work. Without this last disjunct the bracket-aware path (multi_value_syntax: brackets) with
            // scope PROJECTED/COUNT and no _rowPosition would harvest NOTHING on every chunked read — a silent
            // permanent warm miss for a whole configuration, diverging from NDJSON and CSV's own bulk path.
            // The disjunct is gated on stripeCaptureDisabled == false: on the plain Jackson bulk path (no byte
            // tracker, no record-reader) recordReader is never advanced, so the only offset we could compute
            // (splitStartByte + recordReader.bytesRead() - lastRecordBytes) is frozen and would collapse every
            // row onto one stripe. That path sets stripeCaptureDisabled = true during schema setup; mirroring
            // the flag here keeps the offset capture (and the downstream harvest) from doing fabricated work
            // once capture is off. Byte exactness on the record-reader/bracket path is still enforced at emit
            // by the inferred-vs-actual tripwire, so a skewed offset safe-misses rather than serving wrong.
            final boolean trackOffsets = rowPositionSlot >= 0
                || bulkByteTracker != null
                || (statsStripeSize > 0 && cacheableObject != null && stripeCaptureDisabled == false);
            while (true) {
                if (useFusedBracketPath && prefetchedRows == null && columnCount > 0) {
                    Page page;
                    try {
                        List<String> lines = new ArrayList<>();
                        List<Long> lineStartBytes = trackOffsets ? new ArrayList<>() : null;
                        readLogicalLinesBracketAware(lines, lineStartBytes, batchSize);
                        if (lines.isEmpty()) {
                            return null;
                        }
                        rowStartBytes = trackOffsets ? toLongArray(lineStartBytes) : null;
                        trimScratchSlack();
                        page = convertLinesToPage(lines);
                    } finally {
                        releaseScratch();
                    }
                    if (page != null || modeOrdinal == ErrorPolicy.Mode.FAIL_FAST.ordinal()) {
                        return page;
                    }
                } else {
                    Page page;
                    try {
                        List<String[]> rows = new ArrayList<>();
                        List<Long> rowStartBytesList = trackOffsets ? new ArrayList<>() : null;
                        if (prefetchedRows != null) {
                            // Replay the schema-sample rows with the offsets captured during sampling.
                            rows.addAll(prefetchedRows);
                            if (trackOffsets && prefetchedRowStartBytes != null) {
                                for (long offset : prefetchedRowStartBytes) {
                                    rowStartBytesList.add(offset);
                                }
                            }
                            prefetchedRows = null;
                            prefetchedRowStartBytes = null;
                            // The replayed rows stay on the heap until the batch is converted: hand their charge to the batch.
                            batchScratchBytes += prefetchedRowsBytes;
                            batchScratchUsed += prefetchedRowsBytes;
                            prefetchedRowsBytes = 0;
                        }
                        if (bracketAware) {
                            readRowsBracketAware(rows, rowStartBytesList, batchSize - rows.size());
                        } else {
                            while (rows.size() < batchSize) {
                                try {
                                    if (csvIterator.hasNext() == false) {
                                        break;
                                    }
                                    // Bulk path: read the row's start byte from the parser's char offset BEFORE
                                    // next() advances it. Record-reader path: capture AFTER next(), when bytesRead /
                                    // lastRecordBytes reflect the just-returned record (cumulative across any
                                    // blank/comment lines this next() consumed on the way to it).
                                    long rowStartByte = 0L;
                                    if (bulkByteTracker != null) {
                                        // The parser's current-token char offset is the row's first char (its
                                        // location reports char offsets for CSV; byte offsets are always -1). If it
                                        // is unavailable (-1) or non-monotonic, we cannot map this record to a byte
                                        // offset, so disable stripe capture for the file — a safe miss; the query
                                        // still runs and a warm query simply re-scans rather than serving stale stats.
                                        long charOff = bulkRows.getParser().currentTokenLocation().getCharOffset();
                                        if (charOff < 0 || charOff < bulkLastCharOffset) {
                                            stripeCaptureDisabled = true;
                                        } else {
                                            bulkLastCharOffset = charOff;
                                            rowStartByte = bulkByteTracker.byteOffsetAtChar(charOff);
                                        }
                                    }
                                    List<?> rowList = csvIterator.next();
                                    if (bulkByteTracker == null && trackOffsets) {
                                        rowStartByte = splitStartByte + recordReader.bytesRead() - recordReader.lastRecordBytes();
                                    }
                                    String[] row = new String[rowList.size()];
                                    for (int i = 0; i < rowList.size(); i++) {
                                        Object val = rowList.get(i);
                                        // decodeFieldValue must run exactly once per field. Jackson bulk iterators
                                        // deliver RAW values; CsvRecordIterator.parseRecord (house path, including
                                        // escaped) already decoded. This seam therefore decodes only the raw arm.
                                        // Decoding both would un-escape \t \n \\ twice and collapse a whole-field \N.
                                        String value = val != null ? val.toString() : null;
                                        row[i] = csvIteratorDeliversDecoded ? value : decodeFieldValue(value);
                                    }
                                    if (hasCommentFilter && row.length > 0 && row[0] != null) {
                                        String trimmedFirstCell = row[0].trim();
                                        if (trimmedFirstCell.startsWith(options.commentPrefix())) {
                                            continue;
                                        }
                                    }
                                    chargeScratch(estimateRowBytes(row));
                                    rows.add(row);
                                    if (trackOffsets) {
                                        rowStartBytesList.add(rowStartByte);
                                    }
                                } catch (CircuitBreakingException e) {
                                    // A breaker rejection is a resource failure, not a malformed row the error policy may skip.
                                    throw e;
                                } catch (RuntimeException e) {
                                    rethrowIfLineSpanningRecord(e);
                                    totalRowCount++;
                                    if (isRecordCapDrop(e)) {
                                        // An over-external_max_record_size record dropped by the record-reader path
                                        // (rowPositionSlot >= 0): CsvRecordIterator.hasNext launders the typed
                                        // CsvRecordTooLargeException through surfaceReadFailure, so it arrives
                                        // here as the cause of an unchecked wrapper. Same survivor loss as
                                        // readBracketAwareRecord's typed catch: the cap is a query pragma outside the
                                        // cache fingerprint, so the whole publish must safe-miss rather than cache a
                                        // pragma-dependent count.
                                        recordCapDropped = true;
                                    }
                                    onRowError(rowErrorReason(e.getMessage()), e, EMPTY_ROW, RowFault.STRUCTURAL);
                                }
                            }
                        }

                        if (rows.isEmpty()) {
                            return null;
                        }

                        rowStartBytes = trackOffsets ? toLongArray(rowStartBytesList) : null;
                        trimScratchSlack();
                        page = convertRowsToPage(rows);
                    } finally {
                        releaseScratch();
                    }
                    if (page != null || modeOrdinal == ErrorPolicy.Mode.FAIL_FAST.ordinal()) {
                        return page;
                    }
                }
            }
        }

        /**
         * Charges one retained row or line of a non-direct batch to the request breaker as it is read, so a large page of
         * wide records trips the breaker before the whole batch is on the heap. The rows' size grows with the batch size,
         * which the {@code page_size} pragma controls. Pair every batch read with {@link #releaseScratch} in a
         * {@code finally}.
         */
        private void chargeScratch(long bytes) {
            batchScratchUsed += bytes;
            if (batchScratchUsed > batchScratchBytes) {
                // Reserve in chunks so a narrow row does not reach the breaker (and its parent check) on its own, while a
                // batch that outgrows the breaker still fails within one chunk of the limit.
                long needed = batchScratchUsed - batchScratchBytes;
                long reserve = Math.max(SCRATCH_RESERVE_CHUNK_BYTES, needed);
                try {
                    blockFactory.breaker().addEstimateBytesAndMaybeBreak(reserve, "csv_batch_rows");
                } catch (CircuitBreakingException e) {
                    if (reserve == needed) {
                        throw e;
                    }
                    // Near the limit the chunk's slack must not reject a batch whose rows fit: reserve just what they need.
                    reserve = needed;
                    blockFactory.breaker().addEstimateBytesAndMaybeBreak(reserve, "csv_batch_rows");
                }
                batchScratchBytes += reserve;
            }
        }

        /**
         * Returns the unused part of the last chunk reservation before the batch is converted into blocks, so the slack is
         * not held (and cannot make the blocks' own reservation fail) while the output is allocated.
         */
        private void trimScratchSlack() {
            long slack = batchScratchBytes - batchScratchUsed;
            if (slack > 0) {
                blockFactory.breaker().addWithoutBreaking(-slack);
                batchScratchBytes = batchScratchUsed;
            }
        }

        private void releaseScratch() {
            if (batchScratchBytes > 0) {
                blockFactory.breaker().addWithoutBreaking(-batchScratchBytes);
            }
            batchScratchBytes = 0;
            batchScratchUsed = 0;
        }

        /**
         * Charges a replacement of the direct path's retained keyword buffer in full, before it is allocated, because the old
         * array is still live while it is copied. The charge for the new array stays until {@link #closeInternal}; the
         * old array's charge is returned by {@link #releaseRetained} once the copy has succeeded.
         */
        private void chargeRetainGrowth(long bytes) {
            blockFactory.breaker().addEstimateBytesAndMaybeBreak(bytes, "csv_retained_values");
            retainChargedBytes += bytes;
        }

        private void releaseRetained(long bytes) {
            if (bytes > 0) {
                blockFactory.breaker().addWithoutBreaking(-bytes);
                retainChargedBytes -= bytes;
            }
        }

        /** Charges the direct path's per-batch stripe-offset arrays up front; returns the bytes to release. */
        private long reserveBatchBytes(long bytes) {
            if (bytes > 0) {
                blockFactory.breaker().addEstimateBytesAndMaybeBreak(bytes, "csv_batch_rows");
            }
            return bytes;
        }

        private void releaseBatchBytes(long bytes) {
            if (bytes > 0) {
                blockFactory.breaker().addWithoutBreaking(-bytes);
            }
        }

        /** Copies a {@code List<Long>} accumulator to a primitive {@code long[]} for the per-batch row-offset array. */
        private static long[] toLongArray(List<Long> values) {
            long[] result = new long[values.size()];
            for (int i = 0; i < values.size(); i++) {
                result[i] = values.get(i);
            }
            return result;
        }

        /**
         * Reads CSV rows using bracket-aware parsing. When a cell starts with {@code [} after a comma
         * and ends with {@code ]} before a comma, commas inside are not column delimiters.
         * The cell value is kept as {@code [a,b,c]} so multi-value conversion can parse it.
         * Supports multi-line quoted fields.
         * <p>
         * Per-line {@code splitLineBracketAware} failures are routed through the error policy so a
         * single malformed line does not abort the batch. {@link IOException}s from the underlying
         * reader are propagated since they signal an unrecoverable I/O fault.
         */
        private String readBracketAwareRecord() throws IOException {
            try {
                return recordReader.readRecord(true);
            } catch (CsvRecordTooLargeException e) {
                totalRowCount++;
                // A cap-determined drop: the external_max_record_size pragma is not fingerprinted, so this survivor
                // loss is not reproducible from the cache key. Mark the scan uncacheable (safe-miss) so a warm
                // query under a different cap re-scans rather than serving this pragma-dependent count.
                recordCapDropped = true;
                onRowError(e.getMessage(), e, EMPTY_ROW, RowFault.STRUCTURAL);
                return "";
            }
        }

        private void readRowsBracketAware(List<String[]> rows, List<Long> rowStartBytesList, int batchSize) throws IOException {
            String record;
            final boolean trackOffsets = rowStartBytesList != null;
            while (rows.size() < batchSize && (record = readBracketAwareRecord()) != null) {
                if (isBlankOrComment(record, options.commentPrefix(), options.delimiter())) {
                    continue;
                }
                // Snapshot offset BEFORE splitLineBracketAware so a tokenizer throw still leaves
                // the offset list aligned with rows: a thrown row is not added, no offset added.
                long rowStartByte = trackOffsets ? splitStartByte + recordReader.bytesRead() - recordReader.lastRecordBytes() : 0L;
                try {
                    String[] row = splitLineBracketAware(record);
                    chargeScratch(estimateRowBytes(row));
                    rows.add(row);
                    if (trackOffsets) {
                        rowStartBytesList.add(rowStartByte);
                    }
                } catch (MalformedRowException e) {
                    totalRowCount++;
                    onRowError(e.getMessage(), e, EMPTY_ROW, RowFault.STRUCTURAL);
                }
            }
        }

        /**
         * Splits a CSV line by delimiter, treating quoted fields and {@code [..,..,..]} as single cells.
         * Nested brackets ({@code [[37]]}) stay one cell: closing happens when MVC bracket depth returns to zero.
         * Commas inside quotes or brackets are not delimiters. Escaped commas ({@code \,}) are skipped.
         */
        private String[] splitLineBracketAware(String line) {
            return splitCommaDelimiterBracketAwareFields(line, options.quoteChar(), options.escapeChar(), options.trimSpaces());
        }

        /**
         * The single seam that installs a record source. Binding the iterator and its value contract together —
         * rather than letting a call site set one and forget the other — is what keeps {@code decodeFieldValue}
         * running exactly once per field: a new record source cannot be introduced without declaring whether it
         * already decoded. {@code deliversDecoded} is true only for {@link CsvRecordIterator}, whose
         * {@code parseRecord} decodes at tokenization.
         */
        private void routeCsvIterator(Iterator<List<?>> iterator, boolean deliversDecoded) {
            csvIterator = iterator;
            csvIteratorDeliversDecoded = deliversDecoded;
        }

        /** Drops the sampling iterator so {@link #readNextBatch}'s routing re-selects (and re-declares) a source. */
        private void clearCsvIterator() {
            routeCsvIterator(null, false);
        }

        private List<DatasetField> inferSchemaFromBatchReader(String headerLine) throws IOException {
            try (HeaderBudget budget = newHeaderBudget()) {
                return inferSchemaFromBatchReader(headerLine, budget);
            }
        }

        private List<DatasetField> inferSchemaFromBatchReader(String headerLine, HeaderBudget budget) throws IOException {
            String[] columnNames = splitFieldsForOptions(headerLine, options, effectiveMaxFields(), budget);
            if (options.quoting()) {
                // No type annotations on this path, so the fields are bare names — unwrap RFC 4180 quoting.
                unquoteHeaderNames(columnNames, options.quoteChar());
            }
            routeCsvIterator(newCsvIterator(recordReader), true);
            SchemaSample sample = collectSampleRows(
                csvIterator,
                options.commentPrefix(),
                schemaSampleSize,
                blockFactory.breaker(),
                errorPolicy,
                recordReader,
                splitStartByte,
                schemaSampleBytes
            );
            // Drop the per-record sampling iterator so the bulk Jackson path can pick up where the
            // sample left off. Without this reset, inferred-schema reads stay on the slow per-record
            // CsvLogicalRecordReader path for the remainder of the file.
            clearCsvIterator();
            if (sample.rows().isEmpty()) {
                blockFactory.breaker().addWithoutBreaking(-sample.reservedBytes());
                return null;
            }
            prefetchSample(sample);
            maybeHintUndecodedNullMarker(sample.rows(), messageLocation, warningSink);
            boolean[] sawUndecodableTemporal = new boolean[columnNames.length];
            List<CsvSchemaInferrer.Widening> widenings = new ArrayList<>();
            List<DatasetField> schema = CsvSchemaInferrer.inferSchema(
                columnNames,
                typeInferenceRows(sample.rows(), columnNames.length, shortRowIsNotData()),
                options.datetimeFormatter(),
                sawUndecodableTemporal,
                widenings
            );
            reportWidenings(widenings, columnNames, messageLocation, warningSink);
            return schema;
        }

        private List<DatasetField> inferSchemaHeaderlessFromBatchReader() throws IOException {
            routeCsvIterator(newCsvIterator(recordReader), true);
            SchemaSample sample = collectSampleRows(
                csvIterator,
                options.commentPrefix(),
                schemaSampleSize,
                blockFactory.breaker(),
                errorPolicy,
                recordReader,
                splitStartByte,
                schemaSampleBytes
            );
            clearCsvIterator();
            if (sample.rows().isEmpty()) {
                blockFactory.breaker().addWithoutBreaking(-sample.reservedBytes());
                return null;
            }
            prefetchSample(sample);
            maybeHintUndecodedNullMarker(sample.rows(), messageLocation, warningSink);
            int columns = syntheticColumnCount(sample.rows());
            checkColumnCap(columns, effectiveMaxFields());
            try (Releasable charge = chargeSyntheticColumns(columns)) {
                boolean[] sawUndecodableTemporal = new boolean[columns];
                List<CsvSchemaInferrer.Widening> widenings = new ArrayList<>();
                List<DatasetField> schema = inferSyntheticSchema(
                    sample.rows(),
                    options.columnPrefix(),
                    options.datetimeFormatter(),
                    sawUndecodableTemporal,
                    widenings
                );
                String[] columnNames = synthesizeColumnNames(columns, options.columnPrefix());
                reportWidenings(widenings, columnNames, messageLocation, warningSink);
                return schema;
            }
        }

        /**
         * Sets up the prefetch state ({@code prefetchedRows}, {@code prefetchedRowStartBytes},
         * {@code prefetchedRowsBytes}) from the schema sample, so its rows are replayed as the file's
         * actual first rows of data rather than discarded after inference.
         */
        private void prefetchSample(SchemaSample sample) {
            if (sample.recordCapDropped()) {
                recordCapDropped = true; // cap-determined survivor loss during sampling — publish must safe-miss
            }
            prefetchedRows = sample.rows();
            prefetchedRowStartBytes = sample.rowStartBytes();
            prefetchedRowsBytes = sample.reservedBytes();
        }

        /**
         * The width clause every width message carries: the row's own width, and the width it was measured against,
         * named by where that width comes from -- the file's {@code header}, or the pinned {@code schema}.
         *
         * <p>The caller states which, because the two bounds do not always share a source: under a width-only
         * binding ({@link HeaderBinding#fileWidthOnly}) the floor is the file's header while the limit is the
         * pinned schema's own width, so a single test on the binding would mislabel one of them. A bound this
         * class derived from the file's header is the header's however it reached it, including where no binding
         * was made at all and the schema was inferred from that very header.
         */
        private String rowWidthClause(int actualFields, int expectedFields, boolean fileStated) {
            return "[" + actualFields + "] columns, the " + (fileStated ? "header" : "schema") + " has [" + expectedFields + "]";
        }

        /**
         * The other thing a short row can be, where the file was cut at a plain newline: not a row that ends early,
         * but the tail of a quoted value the cut landed inside, which {@code multiline_fields: true} would have read
         * whole. The split that OWNS such a value's start does report the broken contract itself, see
         * {@link CsvLogicalRecordReader#failOnLineSpan()} -- but a split that BEGINS inside the value reaches its own
         * first record first, and nothing in that record distinguishes the two, so the message names both.
         *
         * <p>Empty unless this split could STILL be holding one. Its start has to be a quote-blind cut, which is a
         * quoting dialect read under {@link #newlineSplitting()} from somewhere other than the file's first byte --
         * an escaping dialect is excluded with it, no record of one spanning a raw newline -- and it has to be
         * before {@link #pastCutTail}, the first record of the file's own width.
         *
         * <p>That second half is a heuristic, and so is its absence: a split reading blind to quotes cannot know
         * where a value ends, which is what {@code multiline_fields: false} means. Both directions of the error
         * exist. Without it, EVERY short row of every non-first split carries the clause, so row 500 of a perfectly
         * well-formed split is sent after a setting that will not help it -- and most splits of a large file start
         * after byte 0, so that is the ordinary case rather than a corner. With it, a cut value whose inner lines
         * happen to carry exactly the file's delimiter count ends the clause early, and a genuinely cut row after
         * one loses it. The first costs every reader of a ragged file wrong advice; the second costs a coincidence
         * one hint, while the row is still refused, still named, and the split that OWNS the value's start still
         * reports the broken contract through {@link CsvLogicalRecordReader#failOnLineSpan()}, whose own javadoc
         * concedes the same limit. So it errs toward silence, which is the cheaper way to be wrong here.
         */
        private String cutQuotedValueClause() {
            return pastCutTail == false && newlineSplitting() && options.quoting() && splitStartByte > 0
                ? "; or a quoted value spans several lines while [multiline_fields] is not [true] and this split begins "
                    + "inside one, in which case set [multiline_fields] to [true]"
                : "";
        }

        /** The raw field index a pinned-schema position reads; the identity under positional binding. */
        private int rawFieldIndex(int schemaPosition) {
            return schemaFieldIndex == null ? schemaPosition : schemaFieldIndex[schemaPosition];
        }

        /**
         * The width this file states, which every row of it has to fill — {@link #rowWidthFloor}. Only the file's
         * own header states one: its field count, which is also the number {@link #rowWidthLimit} bounds rows by from
         * above, except under a width-only binding, where that limit stays a pinned schema's own size. So a row of a
         * headered file must be exactly that wide unless such a pin is narrower, in which case no row can pass.
         * It reaches this either as the schema's size, when an inferred schema was read off that header, or as the
         * binding's width, when a pinned schema binds to it by name.
         *
         * <p>The width is always THIS file's, never the pinned schema's: cross-file resolution can take the schema
         * from a wider sibling, and a complete row of a narrower file is not a short row.
         *
         * <p>A headerless file states no width and so gets no floor, whatever schema is pinned over it. A mapping
         * is deliberately NOT an authority here: the reader is told only that the schema's provenance is
         * {@code DECLARED}, which {@code ExternalSourceResolver} sets both for a {@code dynamic: false} mapping and
         * for a non-strict overlay that appends the columns an inferred sample never reached. Those appended
         * columns are contractually absent-and-null-filled rather than required, and nothing reaching this class
         * tells the two apart -- so a floor taken from the bound columns would make one dataset's optional trailing
         * column another's mandatory one. Being a function of the file alone also keeps the floor out of the
         * read-configuration fingerprint: two datasets declaring different columns over one file still agree about
         * which of its rows are well-formed.
         */
        private int fileStatedRowWidth(int schemaSize) {
            if (bindingMaxRowWidth != HeaderBinding.NO_FILE_WIDTH) {
                return bindingMaxRowWidth;
            }
            // Nothing bound. With no pinned schema the schema IS this file's header, read off it by this very read,
            // so its size is that header's width. With one, this split was told neither the file's header nor its
            // width: the width-only branch builds no binding where a later split arrives without the file's header
            // columns, and the pinned schema's size is then a SIBLING's width under cross-file resolution, which no
            // row of this file has to fill. So that file states no width here, and its rows keep the null-filling
            // they had before this rule -- rather than being measured against a number that is not the file's and
            // told it is the header's. A headerless file states none either way.
            return pinnedSchema == false && schemaFieldIndex == null && options.headerRow() ? schemaSize : NO_ROW_WIDTH_FLOOR;
        }

        private void initProjection() {
            int schemaSize = schema.size();
            schemaColumnCount = schemaSize;
            rowWidthLimit = schemaFieldIndex == null ? schemaSize : bindingMaxRowWidth;
            // Where that number came from, which is what a width message names it after. Where names bound it is the
            // binding's file width. Where they did not it is the schema's own size, which is this file's header only
            // when the schema was read off that header -- that is, when nothing bound AND nothing was pinned. A
            // width-only binding is the case this separates: its floor is the file's header while its limit is a
            // pinned schema's.
            rowWidthLimitIsFileStated = schemaFieldIndex != null
                ? bindingMaxRowWidth != HeaderBinding.NO_FILE_WIDTH
                : bindingMaxRowWidth == HeaderBinding.NO_FILE_WIDTH && options.headerRow() && pinnedSchema == false;
            rowWidthFloor = fileStatedRowWidth(schemaSize);
            // Schema position per projected slot, tracked alongside projectedIdx because by-name binding makes the
            // two diverge: projectedIdx is the RAW FIELD INDEX to read out of the record, schemaPos names the
            // schema attribute. Where schemaFieldIndex is null (no pinned schema, or an inferred headerless one)
            // rawFieldIndex() is the identity, and the two arrays are equal.
            int[] schemaPos;
            if (projectedColumns == null) {
                // Identity projection — every slot maps 1:1 to a source column; no synthetic kinds.
                columnCount = schemaSize;
                projectedIdx = new int[schemaSize];
                schemaPos = new int[schemaSize];
                syntheticKinds = new SyntheticColumns.Kind[schemaSize];
                for (int i = 0; i < schemaSize; i++) {
                    schemaPos[i] = i;
                    projectedIdx[i] = rawFieldIndex(i);
                }
            } else if (projectedColumns.isEmpty()) {
                columnCount = 0;
                projectedIdx = new int[0];
                schemaPos = new int[0];
                syntheticKinds = new SyntheticColumns.Kind[0];
            } else {
                columnCount = projectedColumns.size();
                projectedIdx = new int[columnCount];
                schemaPos = new int[columnCount];
                Arrays.fill(schemaPos, -1);
                syntheticKinds = new SyntheticColumns.Kind[columnCount];
                for (int c = 0; c < columnCount; c++) {
                    String colName = projectedColumns.get(c);
                    SyntheticColumns.Kind kind = SyntheticColumns.kindOf(colName);
                    if (kind != null) {
                        // No backing CSV source column; the convert paths fill this slot from a
                        // per-kind value source. projectedIdx stays as the kind-agnostic "no
                        // source column here" sentinel; syntheticKinds carries the discriminator.
                        projectedIdx[c] = -1;
                        syntheticKinds[c] = kind;
                        if (kind == SyntheticColumns.Kind.ROW_POSITION) {
                            rowPositionSlot = c;
                        }
                        continue;
                    }
                    int index = -1;
                    for (int i = 0; i < schemaSize; i++) {
                        if (schema.get(i).name().equals(colName)) {
                            index = i;
                            break;
                        }
                    }
                    if (index == -1) {
                        throw new EsqlIllegalArgumentException("Column not found in CSV schema: [{}]", colName);
                    }
                    schemaPos[c] = index;
                    projectedIdx[c] = rawFieldIndex(index);
                }
            }
            projectedTypes = new DataType[columnCount];
            projectedAttrs = new DatasetField[columnCount];
            for (int i = 0; i < columnCount; i++) {
                SyntheticColumns.Kind kind = syntheticKinds[i];
                if (kind != null) {
                    // Registry-driven: the Kind carries its own attribute shape, so a new member
                    // works here without a per-kind dispatch arm.
                    projectedTypes[i] = kind.dataType();
                    projectedAttrs[i] = SyntheticColumns.newAttribute(kind);
                    continue;
                }
                DatasetField attr = schema.get(schemaPos[i]);
                projectedAttrs[i] = attr;
                projectedTypes[i] = attr.dataType();
            }
            // Resolve declared per-column date formatters ONCE (never per row). declaredDateFormats is physical-keyed
            // and projectedAttrs carry physical (post-rename) names, so they line up by name. A column with no declared
            // format keeps a null slot and follows today's ISO/file-level path unchanged.
            if (declaredDateFormats.isEmpty() == false) {
                declaredFormatters = new DateFormatter[columnCount];
                for (int i = 0; i < columnCount; i++) {
                    DatasetField attr = projectedAttrs[i];
                    String pattern = attr != null ? declaredDateFormats.get(attr.name()) : null;
                    if (pattern != null) {
                        declaredFormatters[i] = DateFormatter.forPattern(pattern);
                    }
                }
            }
            int[] stringSlots = new int[columnCount];
            int stringColumns = 0;
            for (int i = 0; i < columnCount; i++) {
                if (DataType.isString(projectedTypes[i])) {
                    stringSlots[stringColumns++] = i;
                }
            }
            byteHintColumns = Arrays.copyOf(stringSlots, stringColumns);
            columnToByteHintSlot = new int[columnCount];
            Arrays.fill(columnToByteHintSlot, -1);
            for (int slot = 0; slot < byteHintColumns.length; slot++) {
                columnToByteHintSlot[byteHintColumns[slot]] = slot;
            }
            rowBuffer = new Object[columnCount];

            // A declared path may bind a raw index at or beyond the schema's own size (declare 5 columns of a
            // 105-column file with path: "col100"), so size by the widest bound index rather than by schemaSize.
            sourceIndexBound = schemaSize;
            for (int i = 0; i < columnCount; i++) {
                if (projectedIdx[i] >= sourceIndexBound) {
                    sourceIndexBound = projectedIdx[i] + 1;
                }
            }
            projectedFieldSet = new BitSet(sourceIndexBound);
            sourceToBufferIndex = new int[sourceIndexBound];
            Arrays.fill(sourceToBufferIndex, -1);
            int maxProj = -1;
            for (int i = 0; i < columnCount; i++) {
                if (projectedIdx[i] < 0) {
                    continue;
                }
                projectedFieldSet.set(projectedIdx[i]);
                sourceToBufferIndex[projectedIdx[i]] = i;
                if (projectedIdx[i] > maxProj) {
                    maxProj = projectedIdx[i];
                }
            }
            maxProjectedColumnIndex = maxProj;
            if ((directBlockPlain || directBlockQuoted) && columnCount > 0) {
                keywordScratch = new BytesRef[columnCount];
                if (byteReader != null) {
                    quotedByteScratch = new BytesRef[columnCount];
                    dateScratch = new byte[MAX_ISO_DATE_LENGTH];
                    asciiScratch = new char[64];
                }
                directElements = new ElementType[columnCount];
                for (int i = 0; i < columnCount; i++) {
                    directElements[i] = DeclaredTypeCoercions.elementTypeFor(projectedTypes[i]);
                }
                stageLong = new long[columnCount];
                stageInt = new int[columnCount];
                stageDouble = new double[columnCount];
                stageBool = new boolean[columnCount];
                stageRef = new BytesRef[columnCount];
                stageNull = new boolean[columnCount];
                // A gridless PROJECTED read is the only one that publishes this accumulator, so it is the only
                // one that builds it. Folding per-column null/min/max into the parse loop (see appendStagedRow)
                // beats re-walking every built block; captureBlockStats then skips direct-produced pages
                // (lastBatchAccumulatedStats) to avoid double counting.
                if (cacheableObject != null && statsColumnScope == StripeColumnScope.PROJECTED && statsStripeSize <= 0) {
                    columnStats = ColumnStatsAccumulator.forProjectedAttributes(projectedAttrs);
                    accumulateDirectStats = columnStats.isEmpty() == false;
                }
            }
        }

        private Page convertRowsToPage(List<String[]> rows) {
            int schemaSize = schema.size();
            // COUNT(*) fast path: no columns projected, so skip builder allocation and type conversion
            // and emit a row-count-only Page. We still apply the column-count validation that the
            // regular path uses so structural errors are routed through the policy consistently.
            if (columnCount == 0) {
                int acceptedRows = 0;
                SurvivorOffsets survivors = SurvivorOffsets.of(rowStartBytes, rows.size());
                for (int rowIdx = 0; rowIdx < rows.size(); rowIdx++) {
                    String[] row = rows.get(rowIdx);
                    totalRowCount++;
                    RowWidthFault widthFault = checkRowWidth(row.length);
                    if (widthFault != null) {
                        onRowError(widthFault.message(), null, row, widthFault.fault());
                        continue;
                    }
                    // ALL scope: COUNT(*) projects zero columns, so the page carries no blocks — harvest
                    // every file column's min/max/null straight from the raw record here. rowIdx indexes
                    // rowStartBytes (built parallel to rows) so the stripe attribution is exact.
                    flushPadNotice();
                    harvestAllColumns(row, rowIdx);
                    survivors.accept(rowIdx);
                    acceptedRows++;
                }
                acceptedRowStartBytes = survivors.finish();
                return acceptedRows == 0 ? null : new Page(acceptedRows);
            }
            BlockUtils.BuilderWrapper[] builders = new BlockUtils.BuilderWrapper[columnCount];
            try {
                // Only KEYWORD/TEXT get a byte-size hint: their stored bytes are the source string's UTF-8 bytes
                // verbatim, so the column's byte size is knowable here and lets BytesRefArray size its buffer once.
                // Fixed-width types are already sized by the position count; IP and VERSION map to BYTES_REF but
                // store encoded bytes unrelated to the source length, so they stay unhinted. byteHintColumns is
                // precomputed to the string slots only, so the hint pass is skipped entirely for numeric
                // projections and never walks non-string columns.
                long[] byteHints = new long[columnCount];
                if (byteHintColumns.length > 0) {
                    for (String[] row : rows) {
                        for (int slot : byteHintColumns) {
                            String value = fieldOrNull(row, projectedIdx[slot]);
                            if (value != null) {
                                byteHints[slot] += UnicodeUtil.calcUTF16toUTF8Length(value, 0, value.length());
                            }
                        }
                    }
                }
                for (int i = 0; i < columnCount; i++) {
                    builders[i] = BlockUtils.wrapperFor(
                        blockFactory,
                        DeclaredTypeCoercions.elementTypeFor(projectedTypes[i]),
                        rows.size(),
                        byteHints[i]
                    );
                }
                int acceptedRows = 0;
                SurvivorOffsets survivors = SurvivorOffsets.of(rowStartBytes, rows.size());
                for (int rowIdx = 0; rowIdx < rows.size(); rowIdx++) {
                    String[] row = rows.get(rowIdx);
                    totalRowCount++;
                    RowWidthFault widthFault = checkRowWidth(row.length);
                    if (widthFault != null) {
                        onRowError(widthFault.message(), null, row, widthFault.fault());
                        continue;
                    }
                    if (convertRowInPlace(row, rowIdx)) {
                        flushPadNotice();
                        for (int i = 0; i < columnCount; i++) {
                            builders[i].append().accept(rowBuffer[i]);
                        }
                        // ALL scope: harvest every file column (incl. unprojected) from the raw record.
                        harvestAllColumns(row, rowIdx);
                        survivors.accept(rowIdx);
                        acceptedRows++;
                    }
                }
                acceptedRowStartBytes = survivors.finish();
                if (acceptedRows == 0) {
                    return null;
                }
                Block[] blocks = new Block[columnCount];
                for (int i = 0; i < columnCount; i++) {
                    blocks[i] = builders[i].builder().build();
                }
                return new Page(acceptedRows, blocks);
            } finally {
                Releasables.closeExpectNoException(builders);
            }
        }

        private boolean convertRowInPlace(String[] row, int rowIdx) {
            int mode = this.modeOrdinal;
            // Emit the file-global byte offset captured at record-read time so the value is stable
            // for the same physical record regardless of which split surfaced it.
            if (rowPositionSlot >= 0) {
                rowBuffer[rowPositionSlot] = rowStartBytes[rowIdx];
            }
            for (int i = 0; i < columnCount; i++) {
                if (i == rowPositionSlot) {
                    continue;
                }
                int si = projectedIdx[i];
                String value = fieldOrNull(row, si);
                Object result = tryConvertValue(value, projectedTypes[i], i);
                if (lastFieldError != null) {
                    if (mode == ErrorPolicy.Mode.NULL_FIELD.ordinal()) {
                        rowBuffer[i] = null;
                        onFieldError(lastFieldError, value, projectedAttrs[i]);
                        lastFieldError = null;
                    } else {
                        String err = lastFieldError;
                        lastFieldError = null;
                        onRowError(err, null, row, RowFault.FIELD);
                        return false;
                    }
                } else {
                    rowBuffer[i] = result;
                    if (droppedElementErrors.isEmpty() == false) {
                        onDroppedElements(List.copyOf(droppedElementErrors), value, projectedAttrs[i]);
                        droppedElementErrors.clear();
                    }
                }
            }
            return true;
        }

        /**
         * ALL-scope side-pass: harvest min/max/null for EVERY file column from the raw parsed record,
         * independently of projection. The output page (built by the projected paths) only carries the
         * query's columns, so this reads the raw {@code String[]} — which always holds every field — and
         * type-converts each field against the FULL file schema, feeding the per-column accumulator. On the
         * stripe path the row is attributed to its own stripe (by {@link #rowStartBytes}); off the stripe
         * path it folds into the single whole-file accumulator. A convert failure for an unprojected column
         * contributes a null (never poisons the row or the projected error policy — {@link #lastFieldError}
         * is saved and restored). No-op unless scope is ALL and stats capture is live.
         */
        private void harvestAllColumns(String[] row, int rowIdx) {
            if (statsColumnScope != StripeColumnScope.ALL || cacheableObject == null || schema == null) {
                return;
            }
            ColumnStatsAccumulator acc;
            if (statsStripeSize > 0) {
                if (rowStartBytes == null || stripeCaptureDisabled || rowIdx >= rowStartBytes.length) {
                    return; // stripe attribution unavailable -> safe miss (a warm aggregate re-scans)
                }
                long ordinal = stripeHarvester.ordinalOf(rowStartBytes[rowIdx]);
                StripeStatsHarvester.StripeAccum stripe = stripeHarvester.getOrCreate(ordinal);
                if (stripe.allCols == null) {
                    stripe.allCols = ColumnStatsAccumulator.forSchema(schema);
                }
                acc = stripe.allCols;
            } else {
                if (allFileColumnStats == null) {
                    allFileColumnStats = ColumnStatsAccumulator.forSchema(schema);
                }
                acc = allFileColumnStats;
            }
            if (acc.isEmpty()) {
                return;
            }
            int n = schemaColumnCount;
            String savedError = lastFieldError;
            for (int si = 0; si < n; si++) {
                // Read the raw field this schema position BINDS (a declared path makes the two differ), so the value
                // is attributed to the column it belongs to rather than the column sitting at its position.
                int fi = rawFieldIndex(si);
                String value = fieldOrNull(row, fi);
                // Stats-harvest accumulator over the full schema (S4 seam): declaredFormatters is projected-aligned, so
                // the schema index si would misindex it. Pass -1 so this path uses the default datetime parse (no declared
                // formatter). Full S4 fix (decline harvesting declared-format/retyped columns outright) lands separately.
                Object converted = tryConvertValue(value, schema.get(si).dataType(), -1);
                if (lastFieldError != null) {
                    lastFieldError = null; // an unparseable file column contributes a null; never poisons the harvest
                    converted = null;
                }
                // The projected read reports dropped elements; the harvest only gathers stats.
                droppedElementErrors.clear();
                acc.acceptValueAt(si, converted);
            }
            lastFieldError = savedError;
        }

        /**
         * Collects logical lines from the bracket-aware CSV reader, handling multi-line quoted
         * fields. Blank/comment lines are skipped. Collected lines are not yet split or
         * type-converted — that work is deferred to {@link #splitAndConvertProjected}.
         */
        private void readLogicalLinesBracketAware(List<String> lines, List<Long> lineStartBytes, int batchSize) throws IOException {
            String record;
            final boolean trackOffsets = lineStartBytes != null;
            while (lines.size() < batchSize && (record = readBracketAwareRecord()) != null) {
                if (isBlankOrComment(record, options.commentPrefix(), options.delimiter())) {
                    continue;
                }
                chargeScratch(40L + (long) record.length() * 2);
                lines.add(record);
                if (trackOffsets) {
                    lineStartBytes.add(splitStartByte + recordReader.bytesRead() - recordReader.lastRecordBytes());
                }
            }
        }

        /**
         * Converts raw logical CSV lines to a {@link Page} using the fused
         * {@link #splitAndConvertProjected} path: splitting, projection filtering, and typed
         * conversion happen in a single character walk per line.
         */
        private Page convertLinesToPage(List<String> lines) {
            BlockUtils.BuilderWrapper[] builders = new BlockUtils.BuilderWrapper[columnCount];
            try {
                for (int i = 0; i < columnCount; i++) {
                    builders[i] = BlockUtils.wrapperFor(
                        blockFactory,
                        DeclaredTypeCoercions.elementTypeFor(projectedTypes[i]),
                        lines.size()
                    );
                }
                int acceptedRows = 0;
                // Same survivor-offset rebuild as convertRowsToPage (via the shared SurvivorOffsets): a dropped
                // line must not desync rowStartBytes from the emitted page, or accumulateStripes safe-misses or
                // mis-attributes. This bracket-aware path drops rows too, so it feeds the same primitive.
                SurvivorOffsets survivors = SurvivorOffsets.of(rowStartBytes, lines.size());
                for (int lineIdx = 0; lineIdx < lines.size(); lineIdx++) {
                    String line = lines.get(lineIdx);
                    totalRowCount++;
                    try {
                        if (splitAndConvertProjected(line, lineIdx)) {
                            for (int i = 0; i < columnCount; i++) {
                                builders[i].append().accept(rowBuffer[i]);
                            }
                            survivors.accept(lineIdx);
                            acceptedRows++;
                        }
                    } catch (MalformedRowException e) {
                        onRowError(e.getMessage(), e, line, RowFault.STRUCTURAL);
                    }
                }
                acceptedRowStartBytes = survivors.finish();
                if (acceptedRows == 0) {
                    return null;
                }
                Block[] blocks = new Block[columnCount];
                for (int i = 0; i < columnCount; i++) {
                    blocks[i] = builders[i].builder().build();
                }
                return new Page(acceptedRows, blocks);
            } finally {
                Releasables.closeExpectNoException(builders);
            }
        }

        /**
         * Advances {@link #recordReader} to the next direct-path data record, returning a status that
         * tells the batch loop whether to consume, skip, or stop. Blank and comment records are
         * {@link #DIRECT_SKIP}ped (Jackson-compatible, first-cell-bounded comment detection on the raw
         * {@code char[]}, no row String); a per-record size-cap violation is routed through the error
         * policy and also skipped, mirroring the recovery contract of the String path. The record, when
         * {@link #DIRECT_DATA}, is exposed via {@code recordReader.recordBuffer()/recordLength()}.
         */
        private int advanceDirectRecord() throws IOException {
            try {
                if (recordReader.nextRecord() == false) {
                    return DIRECT_EOF;
                }
            } catch (CsvRecordTooLargeException e) {
                totalRowCount++;
                onRowError(e.getMessage(), e, EMPTY_ROW, RowFault.STRUCTURAL);
                // Cap-determined survivor loss on the direct path — the harvested stats now under-count, so the
                // whole-file/stripe publish must safe-miss (matches the bracket, Jackson-bulk, and sampling
                // catch sites; the publish gate at closeInternal checks recordCapDropped == false).
                recordCapDropped = true;
                return DIRECT_SKIP;
            }
            char[] recBuf = recordReader.recordBuffer();
            int recLen = recordReader.recordLength();
            if (isBlankOrCommentFirstCell(recBuf, 0, recLen, options.commentPrefix(), options.delimiter())) {
                return DIRECT_SKIP;
            }
            // The raw first-cell comment check above is exact unless decoding could move the first
            // cell's leading bytes: a field-leading quote (the quote is stripped) or, with escapes
            // active, an escape that rewrites the prefix region. On the quoted path those records are
            // re-checked against the decoded, trimmed first cell so a quoted/escaped comment (for
            // example {@code "//x",a}) is skipped exactly as the Jackson bulk filter skips it.
            if (directBlockQuoted
                && hasCommentFilter
                && firstCellMayDecodeToComment(recBuf, recLen)
                && decodedFirstCellIsComment(recBuf, recLen)) {
                return DIRECT_SKIP;
            }
            return DIRECT_DATA;
        }

        /**
         * Cheap guard for {@link #decodedFirstCellIsComment}: returns {@code true} only when decoding
         * the first cell could change whether it starts with the comment prefix, i.e. the first
         * non-whitespace char is the quote (a field-leading quote is stripped on decode) or, when
         * escapes are active, an escape occurs in the first cell (it can rewrite the leading bytes).
         * For the common first cell (a plain id/keyword with no leading quote or escape) the raw check
         * in {@link #advanceDirectRecord} is exact and the decode is skipped.
         */
        private boolean firstCellMayDecodeToComment(char[] buf, int to) {
            final char delim = options.delimiter();
            int p = 0;
            while (p < to && buf[p] <= ' ' && buf[p] != delim) {
                p++;
            }
            if (p >= to) {
                return false;
            }
            if (buf[p] == options.quoteChar()) {
                return true;
            }
            if (options.escaping()) {
                final char esc = options.escapeChar();
                for (int k = p; k < to && buf[k] != delim; k++) {
                    if (buf[k] == esc) {
                        return true;
                    }
                }
            }
            return false;
        }

        /**
         * Whether the record's first cell, decoded and trimmed as Jackson parses it, starts with the
         * comment prefix. Mirrors the Jackson bulk filter ({@code row[0].trim().startsWith(prefix)}) by
         * decoding the first cell with the same quoted/escaped rules as {@link #splitAndConvertQuoted}
         * into the reusable {@link #quotedBuf}, then trimming (chars {@code <= ' '}) before the prefix
         * test. Only invoked on the quoted path for first cells {@link #firstCellMayDecodeToComment}
         * flags, so it is off the common hot path.
         */
        private boolean decodedFirstCellIsComment(char[] buf, int to) {
            final String prefix = options.commentPrefix();
            final char delim = options.delimiter();
            final char quote = options.quoteChar();
            final char esc = options.escapeChar();
            final boolean escapeAware = options.escaping();
            StringBuilder cell = resetQuotedBuf();
            int p = 0;
            while (p < to && buf[p] <= ' ' && buf[p] != delim) {
                p++;
            }
            if (p < to && buf[p] == quote) {
                int q = p + 1;
                while (q < to) {
                    char c = buf[q];
                    if (c == quote) {
                        if (q + 1 < to && buf[q + 1] == quote) {
                            cell.append(quote);
                            q += 2;
                            continue;
                        }
                        break;
                    }
                    if (escapeAware && c == esc) {
                        if (q + 1 < to) {
                            cell.append(decodeQuotedEscapeChar(buf[q + 1]));
                            q += 2;
                        } else {
                            q++;
                        }
                        continue;
                    }
                    cell.append(c);
                    q++;
                }
            } else {
                int j = p;
                while (j < to && buf[j] != delim) {
                    char c = buf[j];
                    if (escapeAware && c == esc) {
                        if (j + 1 < to) {
                            cell.append(decodeQuotedEscapeChar(buf[j + 1]));
                            j += 2;
                        } else {
                            j++;
                        }
                        continue;
                    }
                    cell.append(c);
                    j++;
                }
            }
            int s = 0;
            int e = cell.length();
            while (s < e && cell.charAt(s) <= ' ') {
                s++;
            }
            while (e > s && cell.charAt(e - 1) <= ' ') {
                e--;
            }
            if (e - s < prefix.length()) {
                return false;
            }
            for (int k = 0; k < prefix.length(); k++) {
                if (cell.charAt(s + k) != prefix.charAt(k)) {
                    return false;
                }
            }
            return true;
        }

        /**
         * Reads and converts one direct-block batch into a {@link Page}, fusing record reading and field
         * parsing so each record is walked straight out of {@link #recordReader}'s reusable {@code char[]}
         * with no per-row {@link String}. Walkers ({@link #splitAndConvertPlain} / {@link #splitAndConvertQuoted})
         * write typed values into the staging slots, flushed to the block builders without boxing (see
         * {@link #appendStagedRow}). COUNT(*) (no projected columns) takes the row-count-only fast path.
         *
         * <p>{@link #directBatchRecordsRead} is set to the number of data records consumed this batch so
         * the caller can distinguish end of stream (zero) from an all-skipped lenient batch.
         *
         * @return the page, or {@code null} when no rows were accepted (end of stream or all rows dropped)
         */
        private Page convertDirectBatchToPage(int batchSize) throws IOException {
            final boolean captureStripeOffsets = statsStripeSize > 0 && cacheableObject != null && stripeCaptureDisabled == false;
            long offsetBytes = reserveBatchBytes(captureStripeOffsets ? (long) batchSize * (Long.BYTES + 1) : 0L);
            try {
                return convertDirectBatchToPage(batchSize, captureStripeOffsets);
            } finally {
                releaseBatchBytes(offsetBytes);
            }
        }

        private Page convertDirectBatchToPage(int batchSize, boolean captureStripeOffsets) throws IOException {
            if (byteReader != null) {
                return convertDirectByteBatchToPage(batchSize, captureStripeOffsets);
            }
            directBatchRecordsRead = 0;
            lastBatchAccumulatedStats = accumulateDirectStats;
            // Stripe capture on the direct path: record each data record's file-global byte start (the same
            // splitStartByte + bytesRead - lastRecordBytes axis the record-reader path uses, now byte-exact on
            // the bulk reader once nextRecord() commits byte accounting), then hand the SURVIVING rows' offsets to
            // captureBlockStats->accumulateStripes via rowStartBytes/acceptedRowStartBytes. The emit-time
            // byte-exactness tripwire safe-misses on any skew, so a misattribution never serves a wrong value.
            final long[] directOffsets = captureStripeOffsets ? new long[batchSize] : null;
            final boolean[] directSurvived = captureStripeOffsets ? new boolean[batchSize] : null;
            if (columnCount == 0) {
                int acceptedRows = 0;
                while (directBatchRecordsRead < batchSize) {
                    int status = advanceDirectRecord();
                    if (status == DIRECT_EOF) {
                        break;
                    }
                    if (status == DIRECT_SKIP) {
                        continue;
                    }
                    int dataIdx = directBatchRecordsRead;
                    directBatchRecordsRead++;
                    totalRowCount++;
                    if (captureStripeOffsets) {
                        directOffsets[dataIdx] = splitStartByte + recordReader.bytesRead() - recordReader.lastRecordBytes();
                    }
                    if (splitAndConvertDirect(recordReader.recordBuffer(), 0, recordReader.recordLength())) {
                        if (captureStripeOffsets) {
                            directSurvived[dataIdx] = true;
                        }
                        acceptedRows++;
                    }
                }
                if (captureStripeOffsets) {
                    setDirectStripeOffsets(directOffsets, directSurvived, directBatchRecordsRead);
                }
                return acceptedRows == 0 ? null : new Page(acceptedRows);
            }
            final boolean useByteHint = byteHintColumns.length > 0;
            BlockUtils.BuilderWrapper[] builders = new BlockUtils.BuilderWrapper[columnCount];
            try {
                // Non-byte-hinted columns are sized by position count and filled as the batch is parsed.
                // Byte-hinted (KEYWORD/TEXT) columns are left null here: the direct path streams records, so
                // a string column's total byte size is unknown until the whole batch is parsed. Their values
                // are retained while parsing, then replayed into a builder sized with the exact byte total so
                // the BytesRefArray byte storage is allocated once instead of regrowing, matching the
                // byte-hinted Jackson path in convertRowsToPage (see buildRetainedByteHintColumns).
                for (int i = 0; i < columnCount; i++) {
                    if (useByteHint && columnToByteHintSlot[i] >= 0) {
                        continue;
                    }
                    builders[i] = BlockUtils.wrapperFor(blockFactory, DeclaredTypeCoercions.elementTypeFor(projectedTypes[i]), batchSize);
                }
                if (useByteHint) {
                    resetByteHintRetain();
                }
                int acceptedRows = 0;
                while (directBatchRecordsRead < batchSize) {
                    int status = advanceDirectRecord();
                    if (status == DIRECT_EOF) {
                        break;
                    }
                    if (status == DIRECT_SKIP) {
                        continue;
                    }
                    int dataIdx = directBatchRecordsRead;
                    directBatchRecordsRead++;
                    totalRowCount++;
                    if (captureStripeOffsets) {
                        directOffsets[dataIdx] = splitStartByte + recordReader.bytesRead() - recordReader.lastRecordBytes();
                    }
                    if (splitAndConvertDirect(recordReader.recordBuffer(), 0, recordReader.recordLength())) {
                        if (useByteHint) {
                            appendStagedRowDeferringByteHint(builders);
                        } else {
                            appendStagedRow(builders);
                        }
                        if (captureStripeOffsets) {
                            directSurvived[dataIdx] = true;
                        }
                        acceptedRows++;
                    }
                }
                if (captureStripeOffsets) {
                    setDirectStripeOffsets(directOffsets, directSurvived, directBatchRecordsRead);
                }
                if (acceptedRows == 0) {
                    return null;
                }
                if (useByteHint) {
                    buildRetainedByteHintColumns(builders, acceptedRows);
                }
                Block[] blocks = new Block[columnCount];
                for (int i = 0; i < columnCount; i++) {
                    blocks[i] = builders[i].builder().build();
                }
                return new Page(acceptedRows, blocks);
            } finally {
                Releasables.closeExpectNoException(builders);
            }
        }

        /**
         * Publishes the direct path's per-record stripe offsets: {@link #rowStartBytes} (every data record, in
         * read order) gates the {@link #captureBlockStats} -> {@link #accumulateStripes} branch, and
         * {@link #acceptedRowStartBytes} (page-aligned survivors, via the shared {@link SurvivorOffsets}) is what
         * accumulateStripes attributes by — exactly as {@link #convertRowsToPage} builds them on the non-direct
         * path. A record dropped by the error policy is absent from both the page and the survivor offsets.
         */
        private void setDirectStripeOffsets(long[] offsets, boolean[] survived, int dataRecords) {
            rowStartBytes = Arrays.copyOf(offsets, dataRecords);
            SurvivorOffsets survivors = SurvivorOffsets.of(rowStartBytes, dataRecords);
            for (int i = 0; i < dataRecords; i++) {
                if (survived[i]) {
                    survivors.accept(i);
                }
            }
            acceptedRowStartBytes = survivors.finish();
        }

        /** Resets the per-batch byte-hint retain buffers, allocating them on first use and reusing them after. */
        private void resetByteHintRetain() {
            if (kwRetainData == null) {
                int slots = byteHintColumns.length;
                kwRetainData = new byte[slots][];
                kwRetainDataLen = new int[slots];
                kwRetainValueLen = new int[slots][];
            }
            kwRetainRows = 0;
            Arrays.fill(kwRetainDataLen, 0);
        }

        /**
         * Like {@link #appendStagedRow} but retains byte-hinted (KEYWORD/TEXT) columns into the per-batch
         * buffers instead of appending them, so their builders can be sized up-front once the batch's exact
         * byte total is known (see {@link #buildRetainedByteHintColumns}). Non-hinted columns append
         * immediately, exactly as on the {@link #appendStagedRow} path. Column stats, when enabled, are fed
         * here for retained columns so the result is identical regardless of which path runs.
         */
        private void appendStagedRowDeferringByteHint(BlockUtils.BuilderWrapper[] builders) {
            final boolean stats = accumulateDirectStats;
            final int row = kwRetainRows;
            for (int i = 0; i < columnCount; i++) {
                int slot = columnToByteHintSlot[i];
                if (slot < 0) {
                    appendStagedColumn(builders, i);
                    continue;
                }
                int[] valueLen = kwRetainValueLen[slot];
                if (valueLen == null || row >= valueLen.length) {
                    int newLen = valueLen == null ? Math.max(16, row + 1) : Math.max(row + 1, valueLen.length * 2);
                    long oldLenBytes = valueLen == null ? 0L : (long) valueLen.length * Integer.BYTES;
                    chargeRetainGrowth((long) newLen * Integer.BYTES);
                    valueLen = valueLen == null ? new int[newLen] : Arrays.copyOf(valueLen, newLen);
                    releaseRetained(oldLenBytes);
                    kwRetainValueLen[slot] = valueLen;
                }
                if (stageNull[i]) {
                    valueLen[row] = -1;
                    if (stats) {
                        columnStats.acceptNullAt(i);
                    }
                } else {
                    BytesRef v = stageRef[i];
                    byte[] data = kwRetainData[slot];
                    int used = kwRetainDataLen[slot];
                    int need = used + v.length;
                    if (data == null || need > data.length) {
                        int newCap = data == null ? Math.max(64, need) : Math.max(need, data.length * 2);
                        long oldDataBytes = data == null ? 0L : data.length;
                        chargeRetainGrowth(newCap);
                        data = data == null ? new byte[newCap] : Arrays.copyOf(data, newCap);
                        releaseRetained(oldDataBytes);
                        kwRetainData[slot] = data;
                    }
                    System.arraycopy(v.bytes, v.offset, data, used, v.length);
                    valueLen[row] = v.length;
                    kwRetainDataLen[slot] = need;
                    if (stats) {
                        columnStats.acceptBytesRefAt(i, v);
                    }
                }
            }
            kwRetainRows++;
        }

        /**
         * Creates the byte-hinted column builders deferred during the batch parse and replays their retained
         * values in row order. Each builder is sized with the exact retained byte total so its byte storage
         * is allocated once. The created wrappers are stored back into {@code builders} so the caller's
         * assembly loop builds them and its {@code finally} releases them on any failure.
         */
        private void buildRetainedByteHintColumns(BlockUtils.BuilderWrapper[] builders, int acceptedRows) {
            for (int slot = 0; slot < byteHintColumns.length; slot++) {
                int col = byteHintColumns[slot];
                BlockUtils.BuilderWrapper wrapper = BlockUtils.wrapperFor(
                    blockFactory,
                    ElementType.BYTES_REF,
                    acceptedRows,
                    kwRetainDataLen[slot]
                );
                builders[col] = wrapper;
                BytesRefBlock.Builder builder = (BytesRefBlock.Builder) wrapper.builder();
                byte[] data = kwRetainData[slot];
                int[] valueLen = kwRetainValueLen[slot];
                BytesRef scratch = new BytesRef();
                int offset = 0;
                for (int row = 0; row < acceptedRows; row++) {
                    int len = valueLen[row];
                    if (len < 0) {
                        builder.appendNull();
                    } else {
                        // data is non-null whenever any row contributed bytes (len >= 0 below implies a
                        // non-null value was retained, so the column's byte buffer was allocated).
                        scratch.bytes = data;
                        scratch.offset = offset;
                        scratch.length = len;
                        builder.appendBytesRef(scratch);
                        offset += len;
                    }
                }
            }
        }

        /**
         * Flushes the typed staging slots of one accepted row into the block builders. Each primitive
         * element type appends straight from its typed array (no boxing).
         */
        private void appendStagedRow(BlockUtils.BuilderWrapper[] builders) {
            for (int i = 0; i < columnCount; i++) {
                appendStagedColumn(builders, i);
            }
        }

        /** Flushes one column's staged value into its builder (no boxing); feeds column stats when enabled. */
        private void appendStagedColumn(BlockUtils.BuilderWrapper[] builders, int i) {
            final boolean stats = accumulateDirectStats;
            Block.Builder builder = builders[i].builder();
            if (stageNull[i]) {
                builder.appendNull();
                if (stats) {
                    columnStats.acceptNullAt(i);
                }
                return;
            }
            switch (directElements[i]) {
                case LONG -> {
                    ((LongBlock.Builder) builder).appendLong(stageLong[i]);
                    if (stats) {
                        columnStats.acceptLongAt(i, stageLong[i]);
                    }
                }
                case INT -> {
                    ((IntBlock.Builder) builder).appendInt(stageInt[i]);
                    if (stats) {
                        columnStats.acceptIntAt(i, stageInt[i]);
                    }
                }
                case DOUBLE -> {
                    ((DoubleBlock.Builder) builder).appendDouble(stageDouble[i]);
                    if (stats) {
                        columnStats.acceptDoubleAt(i, stageDouble[i]);
                    }
                }
                case BOOLEAN -> {
                    ((BooleanBlock.Builder) builder).appendBoolean(stageBool[i]);
                    if (stats) {
                        columnStats.acceptBooleanAt(i, stageBool[i]);
                    }
                }
                case BYTES_REF -> {
                    ((BytesRefBlock.Builder) builder).appendBytesRef(stageRef[i]);
                    if (stats) {
                        columnStats.acceptBytesRefAt(i, stageRef[i]);
                    }
                }
                default -> throw new IllegalStateException("Unexpected element type in direct-block staging: " + directElements[i]);
            }
        }

        private void stageNullValue(int bufIdx) {
            stageNull[bufIdx] = true;
        }

        private void stageLongValue(int bufIdx, long value) {
            stageLong[bufIdx] = value;
            stageNull[bufIdx] = false;
        }

        private void stageIntValue(int bufIdx, int value) {
            stageInt[bufIdx] = value;
            stageNull[bufIdx] = false;
        }

        private void stageDoubleValue(int bufIdx, double value) {
            stageDouble[bufIdx] = value;
            stageNull[bufIdx] = false;
        }

        private void stageRefValue(int bufIdx, BytesRef value) {
            stageRef[bufIdx] = value;
            stageNull[bufIdx] = false;
        }

        /**
         * Coercion errors seen while walking the current row, held until the row's WIDTH has been accepted.
         *
         * <p>The direct walkers tokenize and convert in one pass, so without this a bad value in a SURPLUS field
         * reports before the width guard is reached: the caller sees a coercion error naming a cell that belongs to
         * no logical column of the file, and under NULL_FIELD the row is charged twice against the error budget.
         * Deferring reproduces the batch path's order — tokenize, check width, then convert — without a second walk.
         * Structural errors (field cap, unclosed quote, malformed row) stay immediate: those are tokenization
         * failures, and they beat everything on the batch path too.
         */
        private final List<String> pendingFieldErrors = new ArrayList<>();
        private final List<String> pendingFieldValues = new ArrayList<>();
        private final List<DatasetField> pendingFieldAttrs = new ArrayList<>();
        /** Bracket cells {@code null_field} dropped elements from; see {@link #onDroppedElements}. */
        private final List<DroppedElements> pendingDroppedElements = new ArrayList<>();
        /** First coercion error on a row under SKIP_ROW/FAIL_FAST; the row is doomed, but the walk finishes to count it. */
        private String pendingRowError;
        private boolean hasPendingErrors;

        /** Drops anything held from a previous row. Cheap no-op unless the previous row actually erred. */
        private void clearPendingErrors() {
            if (hasPendingErrors) {
                pendingFieldErrors.clear();
                pendingFieldValues.clear();
                pendingFieldAttrs.clear();
                pendingDroppedElements.clear();
                pendingRowError = null;
                hasPendingErrors = false;
            }
        }

        /**
         * Reports the row's held coercion errors now that its width has been accepted. Returns false when the row
         * must be dropped. A row that failed BOTH its width and a conversion never reaches here: the width guard
         * clears the pending state and reports the structural error, which is the one the caller needs.
         *
         * @param rawLine the record text a row-level rejection hands on as its excerpt, or {@code null} from a caller
         *                whose error mode has no reader for one. Only the row-error branch passes it on at all, and
         *                only {@code FAIL_FAST} goes on to read it -- see {@link #rowExcerptIfRead()}.
         */
        private boolean flushPendingErrors(String rawLine) {
            if (hasPendingErrors == false) {
                return true;
            }
            String rowError = pendingRowError;
            if (rowError != null) {
                clearPendingErrors();
                onRowError(rowError, null, rawLine, RowFault.FIELD);
                return false;
            }
            for (int i = 0; i < pendingFieldErrors.size(); i++) {
                onFieldError(pendingFieldErrors.get(i), pendingFieldValues.get(i), pendingFieldAttrs.get(i));
            }
            for (DroppedElements dropped : pendingDroppedElements) {
                onDroppedElements(dropped.messages(), dropped.value(), dropped.attr());
            }
            clearPendingErrors();
            return true;
        }

        /** Holds the elements {@code null_field} dropped from the cell just converted, if any, like {@link #deferFieldError}. */
        private void deferDroppedElements(String value, int bufIdx) {
            if (droppedElementErrors.isEmpty() == false) {
                hasPendingErrors = true;
                pendingDroppedElements.add(new DroppedElements(List.copyOf(droppedElementErrors), value, projectedAttrs[bufIdx]));
                droppedElementErrors.clear();
            }
        }

        /** Holds a coercion error until {@link #flushPendingErrors}; returns true so the walk finishes the field count. */
        private boolean deferFieldError(String message, String value, int bufIdx) {
            hasPendingErrors = true;
            if (modeOrdinal == ErrorPolicy.Mode.NULL_FIELD.ordinal()) {
                pendingFieldErrors.add(message);
                pendingFieldValues.add(value);
                pendingFieldAttrs.add(projectedAttrs[bufIdx]);
            } else if (pendingRowError == null) {
                // SKIP_ROW / FAIL_FAST stop at the first failing column on the batch path; mirror that.
                pendingRowError = message;
            }
            return true;
        }

        /**
         * Converts a field for the direct path and stages the boxed value in the matching typed slot, so
         * {@link #appendStagedRow} can append it without a second boxing. Mirrors {@link #emitConvertedStringField}
         * but targets the direct path's typed staging rather than the shared {@code rowBuffer}.
         *
         * @return always {@code true}: a coercion failure is held for {@link #flushPendingErrors}, not raised here
         */
        private boolean emitConvertedStageField(String value, int bufIdx, DataType dt) {
            // bufIdx is the projected-column slot, so a declared per-column date format is honored on the
            // direct-to-block path exactly as on the Jackson path (both funnel through tryConvertValue).
            Object result = tryConvertValue(value, dt, bufIdx);
            if (lastFieldError != null) {
                String err = lastFieldError;
                lastFieldError = null;
                stageNullValue(bufIdx);
                return deferFieldError(err, value, bufIdx);
            }
            stageConvertedValue(bufIdx, result);
            deferDroppedElements(value, bufIdx);
            return true;
        }

        /** Routes a converted value into the typed staging slot matching the column's element type. */
        private void stageConvertedValue(int bufIdx, Object result) {
            if (result == null) {
                stageNullValue(bufIdx);
                return;
            }
            switch (directElements[bufIdx]) {
                case LONG -> stageLongValue(bufIdx, (Long) result);
                case INT -> stageIntValue(bufIdx, (Integer) result);
                case DOUBLE -> stageDoubleValue(bufIdx, (Double) result);
                case BOOLEAN -> {
                    stageBool[bufIdx] = (Boolean) result;
                    stageNull[bufIdx] = false;
                }
                case BYTES_REF -> stageRefValue(bufIdx, (BytesRef) result);
                default -> throw new IllegalStateException("Unexpected element type in direct-block staging: " + directElements[bufIdx]);
            }
        }

        /**
         * Routes an over-long field through the error policy with the same message the Jackson arm reports for a
         * {@code StreamReadConstraints.maxStringLength} violation (see {@link #read}, which wires {@code maxFieldSize}
         * into that constraint, and {@link #rowErrorReason}, which renders Jackson's message). The fault is structural
         * and unparsed, so it carries the {@code EMPTY_ROW} excerpt ({@code <unparsed>}) exactly as the Jackson bulk
         * path does.
         *
         * @param valueLen the field's value length in characters (trimmed for unquoted fields, decoded for
         *                 quoted fields), matching the length Jackson reports
         * @return always {@code false}, so callers can {@code return rejectFieldTooLarge(len)} to drop the row
         */
        private boolean rejectFieldTooLarge(int valueLen) {
            onRowError(fieldSizeExceededDetail(valueLen, maxFieldChars), null, EMPTY_ROW, RowFault.STRUCTURAL);
            return false;
        }

        /**
         * Dispatches to the plain or quoted walker, routing an unclosed-quote fault through the policy.
         * The record is a {@code [from, to)} range into the reader's reusable {@code char[]}; it is
         * captured into {@link #directRecBuf}/{@link #directRecFrom}/{@link #directRecTo} so error paths
         * can lazily build the raw row String without allocating one when the row is accepted.
         */
        private boolean splitAndConvertDirect(char[] buf, int from, int to) {
            directByteRecBuf = null;
            directRecBuf = buf;
            directRecFrom = from;
            directRecTo = to;
            if (directBlockQuoted) {
                return splitAndConvertOptimisticQuoted(buf, from, to);
            }
            return splitAndConvertPlain(buf, from, to);
        }

        /**
         * Single-pass optimistic dispatcher for the quoted-dialect direct path. Walks
         * {@code [from, to)} with the same delimiter scan as {@link #splitAndConvertPlain},
         * but concurrently watches for two signals that mandate the full quoted walker:
         * <ul>
         *   <li>a {@link CsvFormatOptions#quoteChar()} at field-start (after optional outer
         *       whitespace, matching {@link #splitAndConvertQuoted}'s field-open rule), and
         *   <li>a {@link CsvFormatOptions#escapeChar()} anywhere in an unquoted field (when
         *       {@link CsvFormatOptions#escaping()} is active).
         * </ul>
         * On either detection the whole row is handed off to {@link #splitAndConvertQuoted}.
         * Staging slots already written for earlier fields in the same row are plain array
         * cells that the restart overwrites with identical values — safe and correct.
         * <p>
         * In the common case (no quotes, no escapes) this is a single pass over the record
         * buffer, avoiding the extra pre-scan pass that the prior two-step approach required.
         */
        private boolean splitAndConvertOptimisticQuoted(char[] buf, int from, int to) {
            clearPendingErrors();
            final char delim = options.delimiter();
            final char quote = options.quoteChar();
            final boolean escaping = options.escaping();
            final char esc = escaping ? options.escapeChar() : 0;

            int fieldIndex = 0;
            int fieldStart = from;
            for (int i = from; i <= to; i++) {
                if (i < to && buf[i] != delim) {
                    if (escaping && buf[i] == esc) {
                        // Escape char mid-field: hand off the whole row to the full quoted walker.
                        try {
                            return splitAndConvertQuoted(buf, from, to);
                        } catch (MalformedRowException e) {
                            onRowError(rowErrorReason(e.getMessage()), e, EMPTY_ROW, RowFault.STRUCTURAL);
                            return false;
                        }
                    }
                    continue;
                }
                // Field boundary: end-of-record (i == to) or delimiter.
                // Skip outer whitespace to locate a potential field-leading quote,
                // matching splitAndConvertQuoted's field-open detection rule.
                int p = fieldStart;
                while (p < i && buf[p] <= ' ' && buf[p] != delim) {
                    p++;
                }
                if (p < i && buf[p] == quote) {
                    // Field-leading quote: hand off the whole row to the full quoted walker.
                    try {
                        return splitAndConvertQuoted(buf, from, to);
                    } catch (MalformedRowException e) {
                        onRowError(rowErrorReason(e.getMessage()), e, EMPTY_ROW, RowFault.STRUCTURAL);
                        return false;
                    }
                }
                // No special chars detected: emit field directly, same as splitAndConvertPlain.
                if (fieldIndex < sourceIndexBound && projectedFieldSet.get(fieldIndex)) {
                    int bufIdx = sourceToBufferIndex[fieldIndex];
                    if (emitPlainField(buf, fieldStart, i, bufIdx, projectedTypes[bufIdx]) == false) {
                        return false;
                    }
                } else if (checkUnprojectedFieldCap(buf, fieldStart, i) == false) {
                    return false;
                }
                fieldIndex++;
                fieldStart = i + 1;
            }
            int totalFields = fieldIndex;
            return finishDirectRow(totalFields);
        }

        /** Lazily materializes the current direct-path record as a String, for cold error/warning paths only. */
        private String directRawLine() {
            if (directByteRecBuf != null) {
                return new String(directByteRecBuf, directByteRecFrom, directByteRecTo - directByteRecFrom, StandardCharsets.UTF_8);
            }
            return new String(directRecBuf, directRecFrom, directRecTo - directRecFrom);
        }

        /**
         * Whether anything goes on to read a row error's excerpt.
         *
         * <p>{@link #onRowErrorImpl} reads it in one place, the {@code FAIL_FAST} throw. Every other mode falls
         * through to a warning and a log line carrying {@code message} alone -- {@code null_field} included, which
         * reaches that branch for a width rejection even though a failed conversion never becomes a row error.
         * Both {@code onRowError} overloads consult this before summarizing, so no caller can make a message out of
         * an excerpt nobody reads.
         */
        private boolean excerptIsRead() {
            return modeOrdinal == ErrorPolicy.Mode.FAIL_FAST.ordinal();
        }

        /**
         * Whether anything goes on to read a row error's MESSAGE: the {@code FAIL_FAST} throw, the per-row line
         * {@code log_errors} writes, or a warning the collector is still taking details for
         * ({@link SkipWarnings#acceptsDetail()}). False past all three, where {@link #onRowErrorImpl} hands the
         * message to an {@code add} that discards its argument -- so a caller that BUILDS one per row can skip the
         * formatting, as {@link #excerptIsRead} already lets it skip the excerpt. It answers about the message and
         * never about the row: the row is still refused, still counted and still charged to the error budget.
         *
         * <p>It earns its place on the width path because a short row is the ordinary row of a ragged file rather
         * than the rarity a wide row is, and {@code max_error_ratio} admits a budget that covers every row of it.
         */
        private boolean messageIsRead() {
            return modeOrdinal == ErrorPolicy.Mode.FAIL_FAST.ordinal() || logErrors || skipWarnings.acceptsDetail();
        }

        /**
         * The record text for a row error on the direct path, or {@code null} where nothing reads one.
         *
         * <p>The consumers above already decline to summarize an unread excerpt; this declines to BUILD one. The
         * direct walkers hold their record as a range of a reused buffer, so {@link #directRawLine()} is a copy of
         * the whole record, and under {@code null_field} every row with a failed conversion would pay for it. The
         * fused bracket walker needs none of this: it already holds its line, so passing it costs nothing.
         */
        private String rowExcerptIfRead() {
            return excerptIsRead() ? directRawLine() : null;
        }

        /**
         * The whole row-width rule, and the only place either bound is compared: why a row of {@code actualFields}
         * fields is rejected, or {@code null} when its width is acceptable. A row is measured against the width the
         * file states (see {@link #fileStatedRowWidth}) and is a structural fault either side of it — too many
         * fields, or too few, which is the same drift seen from below and a null the reader invented rather than one
         * the file carries.
         *
         * <p>A short row is instead kept, null-padded, when the dataset sets {@code pad_short_rows}; this reports
         * each such row on {@link #padWarnings}, up to that collector's cap, after which one overflow line says more were
         * suppressed; so padding is never silent, though past the cap it is no longer itemised.
         *
         * <p>It decides only that. A caller that gets a message still raises the error itself, because what a
         * rejection costs differs: the materialized path has nothing staged to discard and moves to the next row,
         * while a walker has to abandon the row it was midway through converting.
         */
        @Nullable
        private RowWidthFault checkRowWidth(int actualFields) {
            pendingPadNotice = null;
            if (actualFields > rowWidthLimit) {
                return new RowWidthFault(
                    messageIsRead() ? rowWidthClause(actualFields, rowWidthLimit, rowWidthLimitIsFileStated) : "",
                    RowFault.STRUCTURAL
                );
            }
            if (actualFields < rowWidthFloor) {
                if (padShortRows == false) {
                    // Composed only while something still reads it, like the pad notice below and for the same
                    // reason -- the difference being that the rejection spends the error budget, so what this
                    // bounds is a ratio limit wide enough to carry a whole ragged file rather than an unbounded run.
                    return new RowWidthFault(
                        messageIsRead()
                            ? MISSING_TRAILING_FIELDS + ": " + rowWidthClause(actualFields, rowWidthFloor, true) + cutQuotedValueClause()
                            : "",
                        RowFault.SHORT_ROW
                    );
                }
                // Composed only while the collector would still deliver it. Padding keeps its rows without spending
                // the error budget, so unlike a skip this runs on every short row of the file however many there
                // are, long after the warning cap is gone -- and every one of those notices would be built to be
                // dropped. It is the formatting that is skipped, not the padding, which is unconditional.
                if (padWarnings.acceptsDetail()) {
                    // Padding does not change what the row might be, only what happens to it: a split that begins
                    // inside a quoted value reaches the same fragment here, and padding it hides the cut behind a
                    // row of nulls rather than refusing it. So the reading that would have carried the hint is the
                    // one that most needs it, and it is the same clause on the same terms.
                    pendingPadNotice = "row ["
                        + totalRowCount
                        + "]: "
                        + MISSING_TRAILING_FIELDS
                        + ", read as null: "
                        + rowWidthClause(actualFields, rowWidthFloor, true)
                        + cutQuotedValueClause();
                }
            } else if (pastCutTail == false) {
                // A record of the width the file states, taken as evidence that whatever cut this split's start is
                // behind it -- evidence rather than proof, since an inner line of a cut value can carry that many
                // delimiters itself. What it costs either way is weighed in cutQuotedValueClause.
                pastCutTail = true;
            }
            return null;
        }

        /** Emits the notice {@link #checkRowWidth} staged, at the point the row it describes is kept. */
        private void flushPadNotice() {
            if (pendingPadNotice != null) {
                padWarnings.add(pendingPadNotice);
                pendingPadNotice = null;
            }
        }

        /**
         * The field a raw index addresses in a materialized row, or {@code null} where there is none.
         *
         * <p>Two distinct absences return the same {@code null}: a negative index, which is {@link #ABSENT_FIELD}
         * for a schema column this file does not carry, and an index past the row's trailing edge, which is a row
         * the width rule let through narrower than the file ({@code pad_short_rows}), or one whose binding states
         * no width to fill. Both arms are reachable -- a by-name binding produces the negative one -- so they are
         * guards rather than defensive habit. A caller that only needs to know whether the field is there asks for
         * the value and compares it to {@code null}.
         */
        private static String fieldOrNull(String[] row, int idx) {
            return idx >= 0 && idx < row.length ? row[idx] : null;
        }

        /**
         * Closes out a direct-path row once its last field is consumed, which is the first moment the row is whole:
         * enforce the width rule, surface any field errors the walk staged, then null-fill every projected column the
         * row has no field for -- {@link #ABSENT_FIELD} because the file lacks that column, or past its trailing edge,
         * which the width rule only lets through under {@code pad_short_rows} or where no width is stated.
         *
         * <p>The three direct walkers share this -- plain, and the quoted dialect's optimistic and full walkers. The
         * fused projected walker does not, because it interleaves trailing-field handling with its own fill.
         *
         * <p>Allocation-sensitive: {@link #directRawLine()} materializes the record as a {@link String}, which only
         * {@code fail_fast} goes on to read. {@link #rowExcerptIfRead()} is what keeps the other modes from building
         * one, and the {@code hasPendingErrors} short-circuit keeps a clean row out of the call entirely.
         *
         * @param totalFields the number of fields the walker counted in this record
         * @return {@code true} if the row was accepted, {@code false} if the error policy rejected it
         */
        private boolean finishDirectRow(int totalFields) {
            RowWidthFault widthFault = checkRowWidth(totalFields);
            if (widthFault != null) {
                // The structural error wins: a row of the wrong width has no meaningful columns to report field
                // errors about.
                clearPendingErrors();
                onRowError(widthFault.message(), null, rowExcerptIfRead(), widthFault.fault());
                return false;
            }
            // hasPendingErrors keeps a clean row out of the call; rowExcerptIfRead() keeps every lenient mode from
            // building a copy the flush will not read. Under null_field this row is reported and kept.
            if (hasPendingErrors && flushPendingErrors(rowExcerptIfRead()) == false) {
                return false;
            }
            flushPadNotice();
            // Null-fill projected columns whose source index falls past the row's trailing edge.
            for (int c = 0; c < columnCount; c++) {
                if (projectedIdx[c] < 0 || projectedIdx[c] >= totalFields) {
                    stageNullValue(c);
                }
            }
            return true;
        }

        /**
         * Direct-to-block field splitting and typed conversion for the plain (unquoted, unescaped,
         * non-bracket) path. Walks the record range {@code [from, to)} once, splitting on the delimiter,
         * and converts each projected field straight from its character range into the typed staging
         * slots, with no per-cell {@link String} for integers, longs, doubles, ISO-8601 dates, or keyword/text values.
         *
         * @return {@code true} if the row was accepted, {@code false} if rejected by the error policy
         */
        private boolean splitAndConvertPlain(char[] buf, int from, int to) {
            clearPendingErrors();
            final char delim = options.delimiter();
            int fieldIndex = 0;
            int fieldStart = from;
            for (int i = from; i <= to; i++) {
                if (i == to || buf[i] == delim) {
                    if (fieldIndex < sourceIndexBound && projectedFieldSet.get(fieldIndex)) {
                        int bufIdx = sourceToBufferIndex[fieldIndex];
                        if (emitPlainField(buf, fieldStart, i, bufIdx, projectedTypes[bufIdx]) == false) {
                            return false;
                        }
                    } else if (checkUnprojectedFieldCap(buf, fieldStart, i) == false) {
                        // Jackson tokenizes every field, so a too-long non-projected (or beyond-schema)
                        // field trips maxStringLength even though we never materialize its value.
                        return false;
                    }
                    fieldIndex++;
                    fieldStart = i + 1;
                }
            }
            int totalFields = fieldIndex;
            return finishDirectRow(totalFields);
        }

        /**
         * Stages a present-but-empty field on the direct-to-block path, applying the same rule as
         * {@link #presentEmptyCell}: the empty string on a {@code KEYWORD}/{@code TEXT} column unless
         * {@code null_value: ""} opted out, {@code null} otherwise. Kept as a separate method (rather than
         * staging what {@code presentEmptyCell} returns) so this path stays off the boxed {@code rowBuffer}.
         * A MISSING field (row shorter than the schema) is always {@code null} and is handled by the trailing
         * null-fill, not this method.
         * <p>The gate lives here rather than at the call sites because an empty span reaches this method
         * unconditionally — {@link #emitPlainField} checks {@code len == 0} BEFORE it compares against a
         * configured null marker, so a {@code null_value} of {@code ""} would never be seen otherwise.
         */
        private void stagePresentEmptyValue(int bufIdx, DataType dt) {
            if (emptyCellIsEmptyString && DataType.isString(dt)) {
                stageRefValue(bufIdx, EMPTY_STRING);
            } else {
                stageNullValue(bufIdx);
            }
        }

        /**
         * Converts the character range {@code [start, end)} of {@code line} for the given target type
         * and stores the result in the typed staging slot {@code bufIdx} (see {@link #appendStagedRow}).
         * The hot numeric, double, keyword, and ISO-8601 date types are parsed directly from the character range; the
         * remaining types and cells fall back to the shared {@link #emitConvertedStageField} path on a (cold)
         * substring so error handling and value semantics stay identical to the Jackson path.
         *
         * @return {@code true} if the field was accepted, {@code false} if a row-level error was
         *         raised (SKIP_ROW / FAIL_FAST)
         */
        private boolean emitPlainField(char[] buf, int start, int end, int bufIdx, DataType dt) {
            // Whitespace mirrors the Jackson path: a typed column is always trimmed (it parses, like
            // tryConvertValue); a string column keeps its bytes unless trim_spaces is set. The cap
            // (Jackson's maxStringLength) governs the value AS TOKENIZED — trimmed only when trim_spaces is
            // set, regardless of ES type — so a typed no-trim field caps the RAW token, then trims to parse.
            // This keeps the cap decision identical to the Jackson arm and the unprojected cap check, so
            // projection can never change whether a row survives. On the hot no-trim string path both
            // branches skip the loops, so it never costs more than the old unconditional trim.
            final boolean trimSpaces = options.trimSpaces();
            if (trimSpaces) {
                while (start < end && buf[start] <= ' ') {
                    start++;
                }
                while (end > start && buf[end - 1] <= ' ') {
                    end--;
                }
                if (end - start > maxFieldChars) {
                    return rejectFieldTooLarge(end - start);
                }
            } else {
                if (end - start > maxFieldChars) {
                    return rejectFieldTooLarge(end - start);
                }
                if (DataType.isString(dt) == false) {
                    // Mirror tryConvertValue's raw-first null-marker check: a whitespace-bearing null_value
                    // (e.g. " 0 ") must match the UNTRIMMED value, else a typed column trims it away and misses
                    // it while the house arm (which compares the raw field) nulls it — a silent divergence.
                    if (hasCustomNullValue && end - start == nullValueStr.length() && regionEquals(buf, start, nullValueStr)) {
                        stageNullValue(bufIdx);
                        return true;
                    }
                    while (start < end && buf[start] <= ' ') {
                        start++;
                    }
                    while (end > start && buf[end - 1] <= ' ') {
                        end--;
                    }
                }
            }
            // maxFieldChars was already enforced against end-start in both trim branches above; trimming
            // only shrinks the range, so len here is always within the cap and needs no re-check.
            int len = end - start;
            // Null classification mirrors tryConvertValue: a present-but-empty field is handed to
            // stagePresentEmptyValue, which applies the emptyCellIsEmptyString rule (the empty string on any
            // string column unless null_value: "" opts out, null everywhere else); the literal "null" (any case) is a null marker
            // only for non-string columns, since KEYWORD/TEXT must be able to hold the string "null"; the
            // configured null marker always becomes null.
            // The empty branch is tested FIRST, so the configured marker below never sees a blank -- with
            // null_value: "" the blank is nulled inside the decider instead, on every column type.
            if (len == 0) {
                stagePresentEmptyValue(bufIdx, dt);
                return true;
            }
            if (DataType.isString(dt) == false && len == 4 && regionEqualsIgnoreCase(buf, start, "null")) {
                stageNullValue(bufIdx);
                return true;
            }
            if (hasCustomNullValue && len == nullValueStr.length() && regionEquals(buf, start, nullValueStr)) {
                stageNullValue(bufIdx);
                return true;
            }
            switch (dt) {
                case LONG -> {
                    int p = start;
                    boolean neg = buf[p] == '-';
                    if (neg) p++;
                    long acc = parseUnsignedDecimal(buf, p, end);
                    if (acc >= 0) {
                        stageLongValue(bufIdx, neg ? -acc : acc);
                        return true;
                    }
                    return emitConvertedStageField(new String(buf, start, len), bufIdx, dt);
                }
                case INTEGER -> {
                    int p = start;
                    boolean neg = buf[p] == '-';
                    if (neg) p++;
                    long acc = parseUnsignedDecimal(buf, p, end);
                    if (acc >= 0) {
                        long val = neg ? -acc : acc;
                        if (val >= Integer.MIN_VALUE && val <= Integer.MAX_VALUE) {
                            stageIntValue(bufIdx, (int) val);
                            return true;
                        }
                    }
                    return emitConvertedStageField(new String(buf, start, len), bufIdx, dt);
                }
                case KEYWORD, TEXT -> {
                    stageRefValue(bufIdx, keywordRef(bufIdx, buf, start, len));
                    return true;
                }
                case DOUBLE -> {
                    // Parse the double straight from the record's char range, skipping the substring.
                    // jackson-core's fast parser is bit-identical to Double.parseDouble on accepted
                    // inputs. Text outside the plain number grammar (type suffix, hex float, non-ASCII) and any
                    // rejection go to the shared conversion path, which refuses or parses it by the same rule.
                    if (DeclaredTypeCoercions.isPlainNumberText(buf, start, len) == false) {
                        return emitConvertedStageField(new String(buf, start, len), bufIdx, dt);
                    }
                    try {
                        stageDoubleValue(bufIdx, NumberInput.parseDouble(buf, start, len, true));
                        return true;
                    } catch (NumberFormatException e) {
                        return emitConvertedStageField(new String(buf, start, len), bufIdx, dt);
                    }
                }
                case DATETIME, DATE_NANOS -> {
                    // An ISO-8601 cell of a column without a format parses with no String; the rest keeps the String path.
                    boolean nanos = dt == DataType.DATE_NANOS;
                    if (datetimeFormatter == null
                        && (declaredFormatters == null || declaredFormatters[bufIdx] == null)
                        && isIsoDateShaped(buf, start, len, nanos)) {
                        BytesRef utf8 = keywordRef(bufIdx, buf, start, len);
                        long epoch = tryParseIsoDate(utf8.bytes, utf8.length, nanos);
                        if (epoch != DateFormatter.DECLINED) {
                            stageLongValue(bufIdx, epoch);
                            return true;
                        }
                    }
                    return emitConvertedStageField(new String(buf, start, len), bufIdx, dt);
                }
                // UNSIGNED_LONG must stay on this cold path: the LONG fast arm above accumulates a raw signed
                // value and can neither sign-flip nor represent anything above Long.MAX_VALUE, so routing
                // unsigned_long through it would silently corrupt exactly the (2^63, 2^64) values it exists for.
                case UNSIGNED_LONG, BOOLEAN, IP, VERSION, NULL -> {
                    return emitConvertedStageField(new String(buf, start, len), bufIdx, dt);
                }
                default -> throw new IllegalArgumentException("Unsupported data type: " + dt);
            }
        }

        /**
         * Parses unsigned decimal digits from {@code buf[p, end)} into a non-negative long. Returns
         * the parsed value on success, or {@code Long.MIN_VALUE} (as a sentinel) if the range is empty,
         * contains a non-digit, or the value overflows {@code Long.MAX_VALUE}. Callers pass {@code p}
         * already advanced past any leading sign character.
         */
        private static long parseUnsignedDecimal(char[] buf, int p, int end) {
            if (p == end) {
                return Long.MIN_VALUE;
            }
            long acc = 0;
            for (; p < end; p++) {
                char c = buf[p];
                if (c < '0' || c > '9') {
                    return Long.MIN_VALUE;
                }
                long nv = acc * 10 + (c - '0');
                if (acc != 0 && nv / 10 != acc) {
                    return Long.MIN_VALUE;
                }
                acc = nv;
            }
            return acc;
        }

        /**
         * Case-insensitive variant of {@link CsvFormatReader#regionEquals}, used for the literal {@code null} marker.
         * Mirrors {@link String#regionMatches(boolean, int, String, int, int)} with {@code ignoreCase=true}
         * (upper- then lower-case fold) so classification matches the Jackson conversion path exactly.
         */
        private static boolean regionEqualsIgnoreCase(char[] buf, int start, String s) {
            for (int k = 0; k < s.length(); k++) {
                char a = buf[start + k];
                char b = s.charAt(k);
                if (a == b) {
                    continue;
                }
                char ua = Character.toUpperCase(a);
                char ub = Character.toUpperCase(b);
                if (ua == ub || Character.toLowerCase(ua) == Character.toLowerCase(ub)) {
                    continue;
                }
                return false;
            }
            return true;
        }

        /**
         * Enforces the per-field length cap for a non-projected unquoted field {@code line[start, end)}.
         * The raw span is an upper bound on the trimmed value length Jackson counts, so the trim work is
         * only paid when the span itself already exceeds the cap.
         *
         * @return {@code true} if within the cap, {@code false} if it was rejected (and the row dropped)
         */
        private boolean checkUnprojectedFieldCap(char[] buf, int start, int end) {
            if (end - start <= maxFieldChars) {
                return true;
            }
            // Only whitespace trimming can bring an over-cap field back under, and only when trim_spaces is
            // set (otherwise the raw bytes are the stored value, so the raw length is what the cap governs).
            if (options.trimSpaces()) {
                while (start < end && buf[start] <= ' ') {
                    start++;
                }
                while (end > start && buf[end - 1] <= ' ') {
                    end--;
                }
            }
            if (end - start > maxFieldChars) {
                return rejectFieldTooLarge(end - start);
            }
            return true;
        }

        /**
         * Encodes {@code buf[start, start+len)} as UTF-8 into the reusable per-column scratch
         * {@link BytesRef} and returns it. The caller stages the reference in a typed staging slot and
         * the page builder copies the bytes synchronously on append, so reusing one scratch per column
         * across rows is safe (a distinct scratch per column avoids in-row aliasing between two
         * keyword columns). A date column only parses the bytes, right away.
         */
        private BytesRef keywordRef(int bufIdx, char[] buf, int start, int len) {
            BytesRef ref = keywordScratch[bufIdx];
            if (ref == null) {
                ref = new BytesRef();
                keywordScratch[bufIdx] = ref;
            }
            int maxBytes = UnicodeUtil.maxUTF8Length(len);
            if (ref.bytes.length < maxBytes) {
                ref.bytes = new byte[maxBytes];
            }
            ref.offset = 0;
            ref.length = UnicodeUtil.UTF16toUTF8(buf, start, len, ref.bytes);
            return ref;
        }

        /**
         * Direct-to-block field splitting and typed conversion for the quoted (RFC 4180) path,
         * including optional backslash escapes. Matches Jackson's {@code TRIM_SPACES} <em>whitespace and
         * quote</em> grammar (field boundaries, outer-whitespace trimming, {@code ""} quote doubling)
         * <em>and</em> its escape decoding: {@link #decodeQuotedEscapeChar} reproduces Jackson's quoted-escape
         * rule ({@code \t \n \r \0} control, every other {@code \c} literal). Under no-trim this walker
         * (and its string-domain twin {@link #splitRecordFields}) IS the grammar and Jackson is not used,
         * because Jackson's no-trim tokenization diverges (padded quotes mis-split, first-column leading
         * whitespace is eaten). A field-leading quote (after optional outer whitespace)
         * opens a quoted region where {@code ""} is a literal quote and, when escaping is on, {@code \}+char
         * is decoded with Jackson's quoted-escape rule; quoted content (including inner whitespace and embedded newlines) is preserved
         * verbatim, while unquoted fields are trimmed only for typed columns (a keyword keeps its bytes
         * unless trim_spaces). Non-whitespace after a closing quote is a row error, and an empty quoted field
         * ({@code ""}) is a present-but-empty field, read exactly like an unquoted blank cell -- see
         * {@link #presentEmptyCell}, which decides both. Simple
         * unquoted fields (no escape) take the same char-range fast path as
         * {@link #splitAndConvertPlain}; quoted or escaped fields are assembled into a reused buffer.
         *
         * @return {@code true} if the row was accepted, {@code false} if rejected by the error policy
         * @throws MalformedRowException if a quoted field is never closed before end of record
         */
        private boolean splitAndConvertQuoted(char[] buf, int from, int to) {
            clearPendingErrors();
            final char delim = options.delimiter();
            final char quote = options.quoteChar();
            final char esc = options.escapeChar();
            final boolean escapeAware = options.escaping();
            final int len = to;

            int fieldIndex = 0;
            int i = from;
            while (true) {
                boolean projected = fieldIndex < sourceIndexBound && projectedFieldSet.get(fieldIndex);
                int bufIdx = projected ? sourceToBufferIndex[fieldIndex] : -1;
                DataType dt = projected ? projectedTypes[bufIdx] : null;

                // Skip leading outer whitespace to decide quoted vs unquoted. The delimiter is never
                // skipped even when it is itself a whitespace byte (e.g. a TAB in TSV), so an empty
                // field before a quoted field is not mistaken for the quoted field.
                int p = i;
                while (p < len && buf[p] <= ' ' && buf[p] != delim) {
                    p++;
                }

                int next;
                boolean lastField;
                if (p < len && buf[p] == quote) {
                    StringBuilder value = projected ? resetQuotedBuf() : null;
                    // Decoded value length is tracked even when unprojected (value == null) so the
                    // field-size cap is enforced on every field exactly as Jackson does during tokenization.
                    long qr = CsvTokenizerKernel.decodeQuotedBody(buf, p + 1, len, quote, esc, escapeAware, value);
                    if (qr == CsvTokenizerKernel.UNCLOSED_QUOTED_FIELD) {
                        throw MalformedRowException.unclosedQuotedField(directRawLine(), p - from);
                    }
                    // Jackson checks maxStringLength on the aggregated value right after the closing quote,
                    // before inspecting any trailing content, so the cap precedes the content-after-quote check.
                    int decodedLen = CsvTokenizerKernel.quotedBodyDecodedLen(qr);
                    if (decodedLen > maxFieldChars) {
                        return rejectFieldTooLarge(decodedLen);
                    }
                    // After the closing quote only trailing whitespace may precede the delimiter.
                    // The delimiter itself is never consumed here even when it is a whitespace byte
                    // (e.g. a TAB in TSV), otherwise the field boundary would be lost.
                    int r = CsvTokenizerKernel.quotedBodyEndPos(qr);
                    while (r < len && buf[r] <= ' ' && buf[r] != delim) {
                        r++;
                    }
                    if (r < len && buf[r] != delim) {
                        onRowError("unexpected content after a closing quote", null, EMPTY_ROW, RowFault.STRUCTURAL);
                        return false;
                    }
                    if (projected) {
                        if (value.length() == 0) {
                            // Empty quoted field ("") is a present-but-empty field, decided by the same
                            // emptyCellIsEmptyString rule as an unquoted blank (matches the fused/split
                            // bracket routes, which is what keeps quoting from changing the reading).
                            stagePresentEmptyValue(bufIdx, dt);
                        } else if (emitConvertedStageField(value.toString(), bufIdx, dt) == false) {
                            return false;
                        }
                    }
                    lastField = r >= len;
                    next = r + 1;
                } else {
                    // Unquoted field: scan to the next unescaped delimiter, noting whether it has an escape.
                    long scan = CsvTokenizerKernel.scanUnquotedField(buf, i, len, delim, esc, escapeAware);
                    boolean hasEsc = CsvTokenizerKernel.scanHasEscape(scan);
                    int fieldEnd = CsvTokenizerKernel.scanFieldEnd(scan);
                    if (projected) {
                        if (hasEsc) {
                            if (emitUnquotedEscapedField(buf, i, fieldEnd, bufIdx, dt) == false) {
                                return false;
                            }
                        } else if (emitPlainField(buf, i, fieldEnd, bufIdx, dt) == false) {
                            return false;
                        }
                    } else {
                        // Non-projected field is still tokenized by Jackson, so it counts against the cap.
                        boolean within = hasEsc
                            ? checkUnprojectedEscapedFieldCap(buf, i, fieldEnd)
                            : checkUnprojectedFieldCap(buf, i, fieldEnd);
                        if (within == false) {
                            return false;
                        }
                    }
                    lastField = fieldEnd >= len;
                    next = fieldEnd + 1;
                }

                fieldIndex++;
                if (lastField) {
                    break;
                }
                i = next;
            }

            int totalFields = fieldIndex;
            return finishDirectRow(totalFields);
        }

        /**
         * Converts an unquoted field that contains the escape character: decodes {@code \}-escapes via
         * {@link #decodeQuotedEscapeChar} (Jackson's quoted-escape semantics) into the reused buffer.
         * Whitespace trimming is gated on {@code trim_spaces} only (leading raw, then decoded-trailing),
         * mirroring the house peer {@link #emitUnquotedEscapedSplitField}; the typed trim is deferred to
         * {@code tryConvertValue}. Under the no-trim default this method trims nothing and IS the house
         * grammar (Jackson is not used). A trailing lone escape (no following char) is dropped.
         *
         * <p>When trimming (i.e. {@code trim_spaces}), the order raw-leading, decode, decoded-trailing
         * matches Jackson's: it skips raw leading whitespace before its escape-decode loop, then trims
         * trailing whitespace from the collected (already-decoded) value. Trimming raw trailing whitespace
         * before decoding would differ when the raw span ends with {@code \ }+whitespace, since the escape
         * decodes that pair to whitespace which is then removed, whereas a raw trim stops at {@code \} and
         * leaves a lone escape (dropped).
         */
        private boolean emitUnquotedEscapedField(char[] buf, int start, int end, int bufIdx, DataType dt) {
            final char esc = options.escapeChar();
            final boolean trimSpaces = options.trimSpaces();
            // Strip raw leading whitespace before allocating the decode buffer: if the field is
            // all whitespace, we can short-circuit here without touching the shared quotedBuf.
            // The kernel also strips leading whitespace on entry (no-op at this point), but this
            // caller-side strip is load-bearing — it is the only path to the early return before
            // resetQuotedBuf() is called.
            if (trimSpaces) {
                while (start < end && buf[start] <= ' ') {
                    start++;
                }
                if (start == end) {
                    stagePresentEmptyValue(bufIdx, dt);
                    return true;
                }
            }
            StringBuilder value = resetQuotedBuf();
            int trimmedLen = CsvTokenizerKernel.decodeUnquotedEscapedBody(buf, start, end, esc, trimSpaces, value);
            if (trimmedLen == 0) {
                // Decoded to empty: field was whitespace-only under trim_spaces, a genuinely empty
                // range, or a lone trailing escape that produced nothing. quotedBuf may hold decoded
                // characters; reset before returning to keep the shared buffer clean.
                resetQuotedBuf();
                stagePresentEmptyValue(bufIdx, dt);
                return true;
            }
            // Cap on the tokenized value (full decoded length under no-trim, trimmed under trim_spaces).
            if (trimmedLen > maxFieldChars) {
                return rejectFieldTooLarge(trimmedLen);
            }
            return emitConvertedStageField(trimmedLen == value.length() ? value.toString() : value.substring(0, trimmedLen), bufIdx, dt);
        }

        /**
         * Enforces the field-size cap for a non-projected unquoted field that contains escapes. Escapes
         * only shrink the value, so the raw span is an upper bound on the trimmed decoded length; the
         * decode walk is only paid when the raw span already exceeds the cap. The cap governs the
         * tokenized value — trimmed only under {@code trim_spaces} (raw-leading, decode, decoded-trailing),
         * matching {@link #emitUnquotedEscapedField} — so projection cannot change whether a row survives.
         *
         * @return {@code true} if within the cap, {@code false} if it was rejected (and the row dropped)
         */
        private boolean checkUnprojectedEscapedFieldCap(char[] buf, int start, int end) {
            if (end - start <= maxFieldChars) {
                return true;
            }
            // Escapes only shrink the decoded value, so the raw span is an upper bound on the trimmed
            // decoded length; the decode walk is only paid when the raw span already exceeds the cap.
            int trimmedLen = CsvTokenizerKernel.decodeUnquotedEscapedBody(
                buf,
                start,
                end,
                options.escapeChar(),
                options.trimSpaces(),
                null
            );
            if (trimmedLen > maxFieldChars) {
                return rejectFieldTooLarge(trimmedLen);
            }
            return true;
        }

        private StringBuilder resetQuotedBuf() {
            if (quotedBuf == null) {
                quotedBuf = new StringBuilder(64);
            } else {
                quotedBuf.setLength(0);
            }
            return quotedBuf;
        }

        // -----------------------------------------------------------------------------------------
        // Validated UTF-8 byte[] direct-to-block path
        // -----------------------------------------------------------------------------------------

        private Page convertDirectByteBatchToPage(int batchSize, boolean captureStripeOffsets) throws IOException {
            directBatchRecordsRead = 0;
            lastBatchAccumulatedStats = accumulateDirectStats;
            final long[] directOffsets = captureStripeOffsets ? new long[batchSize] : null;
            final boolean[] directSurvived = captureStripeOffsets ? new boolean[batchSize] : null;
            final boolean allowStructSkip = structuralFastPathAllowed && maxFieldChars == Integer.MAX_VALUE;
            if (columnCount == 0) {
                int acceptedRows = 0;
                while (directBatchRecordsRead < batchSize) {
                    int status = advanceDirectByteRecord();
                    if (status == DIRECT_EOF) {
                        break;
                    }
                    if (status == DIRECT_SKIP) {
                        continue;
                    }
                    int dataIdx = directBatchRecordsRead;
                    directBatchRecordsRead++;
                    totalRowCount++;
                    if (captureStripeOffsets) {
                        directOffsets[dataIdx] = splitStartByte + byteReader.bytesRead() - byteReader.lastRecordBytes();
                    }
                    int recFrom = byteReader.recordStart();
                    int recTo = byteReader.recordEnd();
                    boolean withinRecordCap = allowStructSkip || (recTo - recFrom) <= maxFieldChars;
                    boolean accepted;
                    if (structuralFastPathAllowed && withinRecordCap && byteReader.isStructurallySimple()) {
                        accepted = finishDirectByteCountRow(byteReader.buffer(), recFrom, recTo, byteReader.fieldCount());
                    } else {
                        accepted = splitAndConvertDirectBytes(byteReader.buffer(), recFrom, recTo);
                    }
                    if (accepted) {
                        if (captureStripeOffsets) {
                            directSurvived[dataIdx] = true;
                        }
                        acceptedRows++;
                    }
                }
                if (captureStripeOffsets) {
                    setDirectStripeOffsets(directOffsets, directSurvived, directBatchRecordsRead);
                }
                return acceptedRows == 0 ? null : new Page(acceptedRows);
            }
            final boolean useByteHint = byteHintColumns.length > 0;
            BlockUtils.BuilderWrapper[] builders = new BlockUtils.BuilderWrapper[columnCount];
            try {
                for (int i = 0; i < columnCount; i++) {
                    if (useByteHint && columnToByteHintSlot[i] >= 0) {
                        continue;
                    }
                    builders[i] = BlockUtils.wrapperFor(blockFactory, DeclaredTypeCoercions.elementTypeFor(projectedTypes[i]), batchSize);
                }
                if (useByteHint) {
                    resetByteHintRetain();
                }
                int acceptedRows = 0;
                while (directBatchRecordsRead < batchSize) {
                    int status = advanceDirectByteRecord();
                    if (status == DIRECT_EOF) {
                        break;
                    }
                    if (status == DIRECT_SKIP) {
                        continue;
                    }
                    int dataIdx = directBatchRecordsRead;
                    directBatchRecordsRead++;
                    totalRowCount++;
                    if (captureStripeOffsets) {
                        directOffsets[dataIdx] = splitStartByte + byteReader.bytesRead() - byteReader.lastRecordBytes();
                    }
                    int recFrom = byteReader.recordStart();
                    int recTo = byteReader.recordEnd();
                    boolean withinRecordCap = allowStructSkip || (recTo - recFrom) <= maxFieldChars;
                    if (structuralFastPathAllowed && withinRecordCap && byteReader.isStructurallySimple()) {
                        directStopAfterFieldIndex = maxProjectedColumnIndex;
                        directKnownTotalFields = byteReader.fieldCount();
                    } else {
                        directStopAfterFieldIndex = Integer.MAX_VALUE;
                        directKnownTotalFields = -1;
                    }
                    if (splitAndConvertDirectBytes(byteReader.buffer(), recFrom, recTo)) {
                        if (useByteHint) {
                            appendStagedRowDeferringByteHint(builders);
                        } else {
                            appendStagedRow(builders);
                        }
                        if (captureStripeOffsets) {
                            directSurvived[dataIdx] = true;
                        }
                        acceptedRows++;
                    }
                }
                if (captureStripeOffsets) {
                    setDirectStripeOffsets(directOffsets, directSurvived, directBatchRecordsRead);
                }
                if (acceptedRows == 0) {
                    return null;
                }
                if (useByteHint) {
                    buildRetainedByteHintColumns(builders, acceptedRows);
                }
                Block[] blocks = new Block[columnCount];
                for (int i = 0; i < columnCount; i++) {
                    blocks[i] = builders[i].builder().build();
                }
                return new Page(acceptedRows, blocks);
            } finally {
                directStopAfterFieldIndex = Integer.MAX_VALUE;
                directKnownTotalFields = -1;
                Releasables.closeExpectNoException(builders);
            }
        }

        private int advanceDirectByteRecord() throws IOException {
            try {
                if (byteReader.nextRecord() == false) {
                    return DIRECT_EOF;
                }
            } catch (CsvRecordTooLargeException e) {
                totalRowCount++;
                onRowError(e.getMessage(), e, EMPTY_ROW, RowFault.STRUCTURAL);
                recordCapDropped = true;
                return DIRECT_SKIP;
            }
            byte[] recBuf = byteReader.buffer();
            int from = byteReader.recordStart();
            int to = byteReader.recordEnd();
            if (isBlankOrCommentFirstCellBytes(recBuf, from, to, commentPrefixUtf8, (byte) options.delimiter())) {
                return DIRECT_SKIP;
            }
            if (directBlockQuoted && hasCommentFilter && firstCellMayDecodeToCommentBytes(recBuf, from, to)) {
                char[] recChars = new String(recBuf, from, to - from, StandardCharsets.UTF_8).toCharArray();
                if (decodedFirstCellIsComment(recChars, recChars.length)) {
                    return DIRECT_SKIP;
                }
            }
            return DIRECT_DATA;
        }

        private boolean firstCellMayDecodeToCommentBytes(byte[] buf, int from, int to) {
            final int delim = options.delimiter() & 0xFF;
            final int quote = options.quoteChar() & 0xFF;
            int p = from;
            while (p < to && (buf[p] & 0xFF) <= ' ' && (buf[p] & 0xFF) != delim) {
                p++;
            }
            if (p >= to) {
                return false;
            }
            if ((buf[p] & 0xFF) == quote) {
                return true;
            }
            if (options.escaping()) {
                final int esc = options.escapeChar() & 0xFF;
                for (int k = p; k < to && (buf[k] & 0xFF) != delim; k++) {
                    if ((buf[k] & 0xFF) == esc) {
                        return true;
                    }
                }
            }
            return false;
        }

        private boolean finishDirectByteCountRow(byte[] buf, int from, int to, int totalFields) {
            directByteRecBuf = buf;
            directByteRecFrom = from;
            directByteRecTo = to;
            clearPendingErrors();
            RowWidthFault widthFault = checkRowWidth(totalFields);
            if (widthFault != null) {
                onRowError(widthFault.message(), null, rowExcerptIfRead(), widthFault.fault());
                return false;
            }
            flushPadNotice();
            return true;
        }

        private boolean splitAndConvertDirectBytes(byte[] buf, int from, int to) {
            directByteRecBuf = buf;
            directByteRecFrom = from;
            directByteRecTo = to;
            if (directBlockQuoted) {
                return splitAndConvertOptimisticQuotedBytes(buf, from, to);
            }
            return splitAndConvertPlainBytes(buf, from, to);
        }

        private boolean splitAndConvertOptimisticQuotedBytes(byte[] buf, int from, int to) {
            clearPendingErrors();
            final int delim = options.delimiter() & 0xFF;
            final int quote = options.quoteChar() & 0xFF;
            final boolean escaping = options.escaping();
            final int esc = escaping ? (options.escapeChar() & 0xFF) : -1;
            final int stopAfter = directStopAfterFieldIndex;
            final int knownTotal = directKnownTotalFields;

            int fieldIndex = 0;
            int fieldStart = from;
            for (int i = from; i <= to; i++) {
                if (i < to) {
                    int b = buf[i] & 0xFF;
                    if (b != delim) {
                        if (escaping && b == esc) {
                            directStopAfterFieldIndex = Integer.MAX_VALUE;
                            directKnownTotalFields = -1;
                            try {
                                return splitAndConvertQuotedBytes(buf, from, to);
                            } catch (MalformedRowException e) {
                                onRowError(rowErrorReason(e.getMessage()), e, EMPTY_ROW, RowFault.STRUCTURAL);
                                return false;
                            }
                        }
                        continue;
                    }
                }
                int p = fieldStart;
                while (p < i && (buf[p] & 0xFF) <= ' ' && (buf[p] & 0xFF) != delim) {
                    p++;
                }
                if (p < i && (buf[p] & 0xFF) == quote) {
                    if (knownTotal >= 0) {
                        try {
                            return splitAndConvertQuotedBytes(buf, from, to);
                        } catch (MalformedRowException e) {
                            onRowError(rowErrorReason(e.getMessage()), e, EMPTY_ROW, RowFault.STRUCTURAL);
                            return false;
                        }
                    }
                    directStopAfterFieldIndex = Integer.MAX_VALUE;
                    directKnownTotalFields = -1;
                    try {
                        return splitAndConvertQuotedBytes(buf, from, to);
                    } catch (MalformedRowException e) {
                        onRowError(rowErrorReason(e.getMessage()), e, EMPTY_ROW, RowFault.STRUCTURAL);
                        return false;
                    }
                }
                if (fieldIndex < sourceIndexBound && projectedFieldSet.get(fieldIndex)) {
                    int bufIdx = sourceToBufferIndex[fieldIndex];
                    if (emitPlainByteField(buf, fieldStart, i, bufIdx, projectedTypes[bufIdx]) == false) {
                        return false;
                    }
                } else if (checkUnprojectedByteFieldCap(buf, fieldStart, i) == false) {
                    return false;
                }
                if (fieldIndex >= stopAfter && knownTotal >= 0) {
                    return finishDirectRow(knownTotal);
                }
                fieldIndex++;
                fieldStart = i + 1;
            }
            return finishDirectRow(fieldIndex);
        }

        private boolean splitAndConvertPlainBytes(byte[] buf, int from, int to) {
            clearPendingErrors();
            final int delim = options.delimiter() & 0xFF;
            final int stopAfter = directStopAfterFieldIndex;
            final int knownTotal = directKnownTotalFields;
            int fieldIndex = 0;
            int fieldStart = from;
            for (int i = from; i <= to; i++) {
                if (i == to || (buf[i] & 0xFF) == delim) {
                    if (fieldIndex < sourceIndexBound && projectedFieldSet.get(fieldIndex)) {
                        int bufIdx = sourceToBufferIndex[fieldIndex];
                        if (emitPlainByteField(buf, fieldStart, i, bufIdx, projectedTypes[bufIdx]) == false) {
                            return false;
                        }
                    } else if (checkUnprojectedByteFieldCap(buf, fieldStart, i) == false) {
                        return false;
                    }
                    if (fieldIndex >= stopAfter && knownTotal >= 0) {
                        return finishDirectRow(knownTotal);
                    }
                    fieldIndex++;
                    fieldStart = i + 1;
                }
            }
            return finishDirectRow(fieldIndex);
        }

        private boolean splitAndConvertQuotedBytes(byte[] buf, int from, int to) {
            clearPendingErrors();
            final byte delimByte = (byte) options.delimiter();
            final int delimInt = delimByte & 0xFF;
            final byte quoteByte = (byte) options.quoteChar();
            final int quoteInt = quoteByte & 0xFF;
            final byte escByte = (byte) options.escapeChar();
            final long quoteB = CsvSwar.broadcast(quoteByte);
            final long escB = CsvSwar.broadcast(escByte);
            final boolean escapeAware = options.escaping();
            final boolean bytesBoundCap = (to - from) <= maxFieldChars;
            final int stopAfter = directStopAfterFieldIndex;
            final int knownTotal = directKnownTotalFields;

            int fieldIndex = 0;
            int i = from;
            while (true) {
                boolean projected = fieldIndex < sourceIndexBound && projectedFieldSet.get(fieldIndex);
                int bufIdx = projected ? sourceToBufferIndex[fieldIndex] : -1;
                DataType dt = projected ? projectedTypes[bufIdx] : null;

                int p = i;
                while (p < to && (buf[p] & 0xFF) <= ' ' && (buf[p] & 0xFF) != delimInt) {
                    p++;
                }

                int next;
                boolean lastField;
                if (p < to && (buf[p] & 0xFF) == quoteInt) {
                    int cleanLen = -1;
                    BytesRef value = null;
                    int r;
                    if (projected || bytesBoundCap) {
                        long sr = CsvTokenizerKernel.scanQuotedBody(buf, p + 1, to, quoteByte, escByte, escapeAware, quoteB, escB);
                        if (sr == CsvTokenizerKernel.UNCLOSED_QUOTED_FIELD) {
                            throw MalformedRowException.unclosedQuotedField(
                                directRawLine(),
                                CsvTokenizerKernel.countUtf16Chars(buf, from, p, -1)
                            );
                        }
                        int endPos = CsvTokenizerKernel.quotedBodyEndPos(sr);
                        if (projected == false) {
                            r = endPos;
                        } else if ((sr & CsvTokenizerKernel.QUOTED_DIRTY) == 0) {
                            int start = p + 1;
                            cleanLen = endPos - 1 - start;
                            if (cleanLen > maxFieldChars) {
                                int charLen = CsvTokenizerKernel.countUtf16Chars(buf, start, start + cleanLen, maxFieldChars);
                                if (charLen > maxFieldChars) {
                                    return rejectFieldTooLarge(charLen);
                                }
                            }
                            r = endPos;
                        } else {
                            value = resetQuotedByteRef(bufIdx);
                            long qr = CsvTokenizerKernel.decodeQuotedBody(buf, p + 1, to, quoteByte, escByte, escapeAware, value);
                            int decodedLen = CsvTokenizerKernel.quotedBodyDecodedLen(qr);
                            if (decodedLen > maxFieldChars) {
                                return rejectFieldTooLarge(decodedLen);
                            }
                            r = CsvTokenizerKernel.quotedBodyEndPos(qr);
                        }
                    } else {
                        long qr = CsvTokenizerKernel.decodeQuotedBody(buf, p + 1, to, quoteByte, escByte, escapeAware, null);
                        if (qr == CsvTokenizerKernel.UNCLOSED_QUOTED_FIELD) {
                            throw MalformedRowException.unclosedQuotedField(
                                directRawLine(),
                                CsvTokenizerKernel.countUtf16Chars(buf, from, p, -1)
                            );
                        }
                        int decodedLen = CsvTokenizerKernel.quotedBodyDecodedLen(qr);
                        if (decodedLen > maxFieldChars) {
                            return rejectFieldTooLarge(decodedLen);
                        }
                        r = CsvTokenizerKernel.quotedBodyEndPos(qr);
                    }
                    while (r < to && (buf[r] & 0xFF) <= ' ' && (buf[r] & 0xFF) != delimInt) {
                        r++;
                    }
                    if (r < to && (buf[r] & 0xFF) != delimInt) {
                        onRowError("unexpected content after a closing quote", null, EMPTY_ROW, RowFault.STRUCTURAL);
                        return false;
                    }
                    if (projected) {
                        if (cleanLen >= 0) {
                            int start = p + 1;
                            if (cleanLen == 0) {
                                stagePresentEmptyValue(bufIdx, dt);
                            } else if (dt == DataType.KEYWORD || dt == DataType.TEXT) {
                                if (hasCustomNullValue
                                    && cleanLen == nullValueUtf8.length
                                    && regionEqualsBytes(buf, start, nullValueUtf8)) {
                                    stageNullValue(bufIdx);
                                } else {
                                    stageRefValue(bufIdx, byteSliceRef(bufIdx, buf, start, cleanLen));
                                }
                            } else if (emitConvertedStageField(
                                new String(buf, start, cleanLen, StandardCharsets.UTF_8),
                                bufIdx,
                                dt
                            ) == false) {
                                return false;
                            }
                        } else if (value.length == 0) {
                            stagePresentEmptyValue(bufIdx, dt);
                        } else if (dt == DataType.KEYWORD || dt == DataType.TEXT) {
                            if (hasCustomNullValue
                                && value.length == nullValueUtf8.length
                                && regionEqualsBytes(value.bytes, 0, nullValueUtf8)) {
                                stageNullValue(bufIdx);
                            } else {
                                stageRefValue(bufIdx, value);
                            }
                        } else if (emitConvertedStageField(value.utf8ToString(), bufIdx, dt) == false) {
                            return false;
                        }
                    }
                    lastField = r >= to;
                    next = r + 1;
                } else {
                    long scan = CsvTokenizerKernel.scanUnquotedField(buf, i, to, delimByte, escByte, escapeAware);
                    boolean hasEsc = CsvTokenizerKernel.scanHasEscape(scan);
                    int fieldEnd = CsvTokenizerKernel.scanFieldEnd(scan);
                    if (projected) {
                        if (hasEsc) {
                            if (emitUnquotedEscapedByteField(buf, i, fieldEnd, bufIdx, dt) == false) {
                                return false;
                            }
                        } else if (emitPlainByteField(buf, i, fieldEnd, bufIdx, dt) == false) {
                            return false;
                        }
                    } else {
                        boolean within = hasEsc
                            ? checkUnprojectedEscapedByteFieldCap(buf, i, fieldEnd)
                            : checkUnprojectedByteFieldCap(buf, i, fieldEnd);
                        if (within == false) {
                            return false;
                        }
                    }
                    lastField = fieldEnd >= to;
                    next = fieldEnd + 1;
                }

                if (fieldIndex >= stopAfter && knownTotal >= 0) {
                    return finishDirectRow(knownTotal);
                }
                fieldIndex++;
                if (lastField) {
                    break;
                }
                i = next;
            }
            return finishDirectRow(fieldIndex);
        }

        private boolean emitPlainByteField(byte[] buf, int start, int end, int bufIdx, DataType dt) {
            final boolean trimSpaces = options.trimSpaces();
            if (trimSpaces) {
                while (start < end && (buf[start] & 0xFF) <= ' ') {
                    start++;
                }
                while (end > start && (buf[end - 1] & 0xFF) <= ' ') {
                    end--;
                }
                if (end - start > maxFieldChars) {
                    int charLen = CsvTokenizerKernel.countUtf16Chars(buf, start, end, maxFieldChars);
                    if (charLen > maxFieldChars) {
                        return rejectFieldTooLarge(charLen);
                    }
                }
            } else {
                if (end - start > maxFieldChars) {
                    int charLen = CsvTokenizerKernel.countUtf16Chars(buf, start, end, maxFieldChars);
                    if (charLen > maxFieldChars) {
                        return rejectFieldTooLarge(charLen);
                    }
                }
                if (DataType.isString(dt) == false) {
                    if (hasCustomNullValue && end - start == nullValueUtf8.length && regionEqualsBytes(buf, start, nullValueUtf8)) {
                        stageNullValue(bufIdx);
                        return true;
                    }
                    while (start < end && (buf[start] & 0xFF) <= ' ') {
                        start++;
                    }
                    while (end > start && (buf[end - 1] & 0xFF) <= ' ') {
                        end--;
                    }
                }
            }
            int len = end - start;
            if (len == 0) {
                stagePresentEmptyValue(bufIdx, dt);
                return true;
            }
            if (DataType.isString(dt) == false && len == 4 && regionEqualsIgnoreCaseAscii(buf, start, "null")) {
                stageNullValue(bufIdx);
                return true;
            }
            if (hasCustomNullValue && len == nullValueUtf8.length && regionEqualsBytes(buf, start, nullValueUtf8)) {
                stageNullValue(bufIdx);
                return true;
            }
            switch (dt) {
                case LONG -> {
                    int p = start;
                    boolean neg = buf[p] == '-';
                    if (neg) p++;
                    long acc = parseUnsignedDecimalBytes(buf, p, end);
                    if (acc >= 0) {
                        stageLongValue(bufIdx, neg ? -acc : acc);
                        return true;
                    }
                    return emitConvertedStageField(new String(buf, start, len, StandardCharsets.UTF_8), bufIdx, dt);
                }
                case INTEGER -> {
                    int p = start;
                    boolean neg = buf[p] == '-';
                    if (neg) p++;
                    long acc = parseUnsignedDecimalBytes(buf, p, end);
                    if (acc >= 0) {
                        long val = neg ? -acc : acc;
                        if (val >= Integer.MIN_VALUE && val <= Integer.MAX_VALUE) {
                            stageIntValue(bufIdx, (int) val);
                            return true;
                        }
                    }
                    return emitConvertedStageField(new String(buf, start, len, StandardCharsets.UTF_8), bufIdx, dt);
                }
                case KEYWORD, TEXT -> {
                    stageRefValue(bufIdx, byteSliceRef(bufIdx, buf, start, len));
                    return true;
                }
                case DOUBLE -> {
                    if (widenAsciiIfAllAscii(buf, start, len) == false
                        || DeclaredTypeCoercions.isPlainNumberText(asciiScratch, 0, len) == false) {
                        return emitConvertedStageField(new String(buf, start, len, StandardCharsets.UTF_8), bufIdx, dt);
                    }
                    try {
                        stageDoubleValue(bufIdx, NumberInput.parseDouble(asciiScratch, 0, len, true));
                        return true;
                    } catch (NumberFormatException e) {
                        return emitConvertedStageField(new String(buf, start, len, StandardCharsets.UTF_8), bufIdx, dt);
                    }
                }
                case DATETIME, DATE_NANOS -> {
                    boolean nanos = dt == DataType.DATE_NANOS;
                    if (datetimeFormatter == null
                        && (declaredFormatters == null || declaredFormatters[bufIdx] == null)
                        && len >= 10
                        && len <= MAX_ISO_DATE_LENGTH
                        && widenAsciiIfAllAscii(buf, start, len)
                        && isIsoDateShaped(asciiScratch, 0, len, nanos)) {
                        System.arraycopy(buf, start, dateScratch, 0, len);
                        long epoch = tryParseIsoDate(dateScratch, len, nanos);
                        if (epoch != DateFormatter.DECLINED) {
                            stageLongValue(bufIdx, epoch);
                            return true;
                        }
                    }
                    return emitConvertedStageField(new String(buf, start, len, StandardCharsets.UTF_8), bufIdx, dt);
                }
                case UNSIGNED_LONG, BOOLEAN, IP, VERSION, NULL -> {
                    return emitConvertedStageField(new String(buf, start, len, StandardCharsets.UTF_8), bufIdx, dt);
                }
                default -> throw new IllegalArgumentException("Unsupported data type: " + dt);
            }
        }

        private boolean emitUnquotedEscapedByteField(byte[] buf, int start, int end, int bufIdx, DataType dt) {
            final byte esc = (byte) options.escapeChar();
            final boolean trimSpaces = options.trimSpaces();
            if (trimSpaces) {
                while (start < end && (buf[start] & 0xFF) <= ' ') {
                    start++;
                }
                if (start == end) {
                    stagePresentEmptyValue(bufIdx, dt);
                    return true;
                }
            }
            BytesRef value = resetQuotedByteRef(bufIdx);
            int trimmedChars = CsvTokenizerKernel.decodeUnquotedEscapedBody(buf, start, end, esc, trimSpaces, value);
            if (trimmedChars == 0) {
                stagePresentEmptyValue(bufIdx, dt);
                return true;
            }
            if (trimmedChars > maxFieldChars) {
                return rejectFieldTooLarge(trimmedChars);
            }
            if (dt == DataType.KEYWORD || dt == DataType.TEXT) {
                if (hasCustomNullValue && value.length == nullValueUtf8.length && regionEqualsBytes(value.bytes, 0, nullValueUtf8)) {
                    stageNullValue(bufIdx);
                    return true;
                }
                stageRefValue(bufIdx, value);
                return true;
            }
            return emitConvertedStageField(value.utf8ToString(), bufIdx, dt);
        }

        private boolean checkUnprojectedByteFieldCap(byte[] buf, int start, int end) {
            if (end - start <= maxFieldChars) {
                return true;
            }
            if (options.trimSpaces()) {
                while (start < end && (buf[start] & 0xFF) <= ' ') {
                    start++;
                }
                while (end > start && (buf[end - 1] & 0xFF) <= ' ') {
                    end--;
                }
            }
            int charLen = CsvTokenizerKernel.countUtf16Chars(buf, start, end, maxFieldChars);
            if (charLen > maxFieldChars) {
                return rejectFieldTooLarge(charLen);
            }
            return true;
        }

        private boolean checkUnprojectedEscapedByteFieldCap(byte[] buf, int start, int end) {
            if (end - start <= maxFieldChars) {
                return true;
            }
            int trimmedChars = CsvTokenizerKernel.decodeUnquotedEscapedBody(
                buf,
                start,
                end,
                (byte) options.escapeChar(),
                options.trimSpaces(),
                null
            );
            if (trimmedChars > maxFieldChars) {
                return rejectFieldTooLarge(trimmedChars);
            }
            return true;
        }

        private BytesRef byteSliceRef(int bufIdx, byte[] buf, int start, int len) {
            BytesRef ref = keywordScratch[bufIdx];
            if (ref == null) {
                ref = new BytesRef();
                keywordScratch[bufIdx] = ref;
            }
            ref.bytes = buf;
            ref.offset = start;
            ref.length = len;
            return ref;
        }

        private BytesRef resetQuotedByteRef(int bufIdx) {
            BytesRef ref = quotedByteScratch[bufIdx];
            if (ref == null) {
                ref = new BytesRef(64);
                quotedByteScratch[bufIdx] = ref;
            }
            ref.offset = 0;
            ref.length = 0;
            return ref;
        }

        private boolean widenAsciiIfAllAscii(byte[] buf, int start, int len) {
            if (asciiScratch.length < len) {
                asciiScratch = new char[Math.max(len, asciiScratch.length * 2)];
            }
            for (int i = 0; i < len; i++) {
                byte b = buf[start + i];
                if (b < 0) {
                    return false;
                }
                asciiScratch[i] = (char) b;
            }
            return true;
        }

        private static long parseUnsignedDecimalBytes(byte[] buf, int p, int end) {
            if (p == end) {
                return Long.MIN_VALUE;
            }
            long acc = 0;
            for (; p < end; p++) {
                int c = buf[p] & 0xFF;
                if (c < '0' || c > '9') {
                    return Long.MIN_VALUE;
                }
                long nv = acc * 10 + (c - '0');
                if (acc != 0 && nv / 10 != acc) {
                    return Long.MIN_VALUE;
                }
                acc = nv;
            }
            return acc;
        }

        private static boolean regionEqualsBytes(byte[] buf, int start, byte[] target) {
            for (int k = 0; k < target.length; k++) {
                if (buf[start + k] != target[k]) {
                    return false;
                }
            }
            return true;
        }

        private static boolean regionEqualsIgnoreCaseAscii(byte[] buf, int start, String asciiTarget) {
            for (int k = 0; k < asciiTarget.length(); k++) {
                int a = buf[start + k] & 0xFF;
                int b = asciiTarget.charAt(k);
                if (a != b && (a < 'A' || a > 'Z' || a + 32 != b)) {
                    return false;
                }
            }
            return true;
        }

        private static boolean isBlankOrCommentFirstCellBytes(byte[] buf, int from, int to, @Nullable byte[] commentPrefix, byte delim) {
            final int delimInt = delim & 0xFF;
            int pos = from;
            boolean seenNonDelimWs = pos == to; // empty span is blank
            boolean seenDelim = false;
            while (pos < to) {
                int b = buf[pos] & 0xFF;
                if (b > ' ') {
                    break;
                }
                if (b == delimInt) {
                    seenDelim = true;
                } else {
                    seenNonDelimWs = true;
                }
                pos++;
            }
            if (pos == to) {
                return seenNonDelimWs;
            }
            if (seenDelim || (buf[pos] & 0xFF) == delimInt || commentPrefix == null || commentPrefix.length == 0) {
                return false;
            }
            int cellEnd = to;
            for (int k = pos + 1; k < to; k++) {
                if ((buf[k] & 0xFF) == delimInt) {
                    cellEnd = k;
                    break;
                }
            }
            if (pos + commentPrefix.length > cellEnd) {
                return false;
            }
            return regionEqualsBytes(buf, pos, commentPrefix);
        }

        /**
         * Fused field-splitting and typed conversion for the bracket-aware CSV path. Walks the
         * line character-by-character, maintaining the same quote/bracket/escape state machine as
         * {@link CsvFormatReader#splitCommaDelimiterBracketAwareFields}, but skips
         * {@link StringBuilder} accumulation for non-projected fields and inlines integer/long
         * parsing to avoid a second character walk via {@code Long.parseLong}.
         *
         * @return {@code true} if the row was accepted, {@code false} if it was rejected
         */
        private boolean splitAndConvertProjected(String line, int lineIdx) {
            clearPendingErrors();
            // Emit the file-global byte offset captured at line-read time; the _rowPosition slot
            // maps to no source field, so the field walk below never overwrites it.
            if (rowPositionSlot >= 0) {
                rowBuffer[rowPositionSlot] = rowStartBytes[lineIdx];
            }
            final char delim = ',';
            final char quote = options.quoteChar();
            final char esc = options.escapeChar();

            StringBuilder current = new StringBuilder();
            boolean inQuotes = false;
            int bracketDepth = 0;
            // Remember where the parser entered the unclosed state so error messages can anchor on
            // the actual fault site instead of head/tail-truncating a long line and hiding it.
            // Mirrors the offset tracking in splitCommaDelimiterBracketAwareFields.
            int quoteOpenAt = -1;
            int bracketOpenAt = -1;
            int fieldIndex = 0;
            boolean fieldHasNonWhitespace = false;
            boolean trailingFieldHasContent = false;

            boolean isProjected = fieldIndex < sourceIndexBound && projectedFieldSet.get(fieldIndex);
            int bufIdx = isProjected ? sourceToBufferIndex[fieldIndex] : -1;
            DataType dt = isProjected ? projectedTypes[bufIdx] : null;
            boolean tryNumeric = isProjected && (dt == DataType.INTEGER || dt == DataType.LONG);

            long numAcc = 0;
            boolean negative = false;
            boolean numericValid = tryNumeric;
            boolean numStarted = false;

            int i = 0;
            while (i < line.length()) {
                char c = line.charAt(i);

                if (inQuotes) {
                    trailingFieldHasContent = true;
                    if (c == quote) {
                        if (i + 1 < line.length() && line.charAt(i + 1) == quote) {
                            if (isProjected) current.append(quote);
                            numericValid = false;
                            i += 2;
                            continue;
                        }
                        inQuotes = false;
                        // Trailing whitespace between the closing quote and the delimiter/EOL is not part of
                        // the value (matches the direct quoted walker and splitCommaDelimiterBracketAwareFields);
                        // skip it so no-trim bracket mode agrees. Non-whitespace is still concatenated.
                        int j = i + 1;
                        while (j < line.length() && line.charAt(j) <= ' ') {
                            j++;
                        }
                        if (j == line.length() || line.charAt(j) == delim) {
                            i = j;
                            continue;
                        }
                    } else if (c == esc && i + 1 < line.length() && line.charAt(i + 1) == delim) {
                        if (isProjected) current.append(delim);
                        numericValid = false;
                        i += 2;
                        continue;
                    } else {
                        if (isProjected) current.append(c);
                        numericValid = false;
                    }
                    i++;
                } else if (bracketDepth > 0) {
                    trailingFieldHasContent = true;
                    if (isProjected) current.append(c);
                    numericValid = false;
                    if (c == '[') {
                        bracketDepth++;
                    } else if (c == ']') {
                        bracketDepth--;
                    }
                    i++;
                } else if (c == quote && fieldHasNonWhitespace == false) {
                    // Drop any whitespace-only prefix accumulated before the opening quote so ` "y"` yields
                    // `y`, matching the direct quoted walker and staying aligned with
                    // splitCommaDelimiterBracketAwareFields. Behavior-neutral under trim_spaces.
                    if (isProjected) {
                        current.setLength(0);
                    }
                    trailingFieldHasContent = true;
                    inQuotes = true;
                    quoteOpenAt = i;
                    numericValid = false;
                    i++;
                } else if (c == '[' && fieldHasNonWhitespace == false) {
                    trailingFieldHasContent = true;
                    if (hasMvcBracketClose(line, i)) {
                        bracketDepth = 1;
                        bracketOpenAt = i;
                    }
                    if (isProjected) current.append(c);
                    numericValid = false;
                    i++;
                } else if (c == delim) {
                    if (i > 0 && line.charAt(i - 1) == esc) {
                        trailingFieldHasContent = true;
                        if (isProjected) current.append(c);
                        numericValid = false;
                    } else {
                        if (isProjected) {
                            if (current.length() > 0) {
                                emitConvertedField(current, bufIdx, dt, numericValid, numAcc, negative, numStarted);
                            } else {
                                // Present-but-empty field (a delimiter closed it).
                                rowBuffer[bufIdx] = presentEmptyCell(dt);
                            }
                            current.setLength(0);
                        }
                        fieldIndex++;
                        fieldHasNonWhitespace = false;
                        trailingFieldHasContent = false;
                        isProjected = fieldIndex < sourceIndexBound && projectedFieldSet.get(fieldIndex);
                        bufIdx = isProjected ? sourceToBufferIndex[fieldIndex] : -1;
                        dt = isProjected ? projectedTypes[bufIdx] : null;
                        tryNumeric = isProjected && (dt == DataType.INTEGER || dt == DataType.LONG);
                        numAcc = 0;
                        negative = false;
                        numericValid = tryNumeric;
                        numStarted = false;
                    }
                    i++;
                } else {
                    trailingFieldHasContent = true;
                    if (Character.isWhitespace(c) == false) {
                        fieldHasNonWhitespace = true;
                    }
                    if (isProjected) {
                        current.append(c);
                        if (numericValid) {
                            if (c >= '0' && c <= '9') {
                                long newAcc = numAcc * 10 + (c - '0');
                                if (numAcc != 0 && newAcc / 10 != numAcc) {
                                    numericValid = false;
                                } else {
                                    numAcc = newAcc;
                                    numStarted = true;
                                }
                            } else if (c == '-' && numStarted == false && negative == false) {
                                negative = true;
                            } else if (c <= ' ') {
                                if (numStarted) {
                                    numericValid = false;
                                }
                            } else {
                                numericValid = false;
                            }
                        }
                    }
                    i++;
                }
            }

            if (inQuotes) {
                throw MalformedRowException.unclosedQuotedField(line, quoteOpenAt);
            }
            if (bracketDepth > 0) {
                throw MalformedRowException.unclosedBracketCell(line, bracketOpenAt);
            }

            // An unquoted trailing empty field (a row-ending delimiter, e.g. `a,b,`) leaves
            // trailingFieldHasContent false. It is still a PRESENT empty field when it falls inside the
            // schema, so count it and fill it like any other present-empty field. Beyond the schema a
            // lone trailing delimiter on a full-width row is not an extra column and does not error.
            // A row ending in a bare delimiter carries a present empty last field. That is a property of the LINE,
            // so it is counted whether or not anything reads it — the count must not depend on the schema, or the same
            // row is a different width under different declarations. fieldIndex > 0
            // excludes a tokenization that produced no fields at all; blank lines are skipped before tokenization.
            boolean presentTrailingEmpty = fieldIndex > 0;
            int totalFields = (trailingFieldHasContent || presentTrailingEmpty) ? fieldIndex + 1 : fieldIndex;
            RowWidthFault widthFault = checkRowWidth(totalFields);
            if (widthFault != null) {
                // The structural error wins: a row of the wrong width has no meaningful columns to report field
                // errors about.
                clearPendingErrors();
                onRowError(widthFault.message(), null, line, widthFault.fault());
                return false;
            }

            if (isProjected) {
                if (trailingFieldHasContent) {
                    if (current.length() > 0) {
                        emitConvertedField(current, bufIdx, dt, numericValid, numAcc, negative, numStarted);
                    } else {
                        // Present-but-empty trailing field with the content flag set (e.g. a quoted
                        // empty `,""`).
                        rowBuffer[bufIdx] = presentEmptyCell(dt);
                    }
                } else if (presentTrailingEmpty) {
                    rowBuffer[bufIdx] = presentEmptyCell(dt);
                }
            }

            // After the trailing field, so a coercion failure there joins the same ordering as the rest of the row.
            if (flushPendingErrors(line) == false) {
                return false;
            }
            flushPadNotice();

            for (int c = 0; c < columnCount; c++) {
                int si = projectedIdx[c];
                if (si >= totalFields) {
                    rowBuffer[c] = null;
                }
            }

            return true;
        }

        /**
         * Emits a converted field value into {@link #rowBuffer}. For INTEGER/LONG fields that
         * were successfully parsed inline (all digits, no overflow), the numeric value is used
         * directly; otherwise falls back to the standard string conversion path.
         *
         * @return always {@code true}: a coercion failure is held for {@link #flushPendingErrors}, not raised here
         */
        private boolean emitConvertedField(
            StringBuilder current,
            int bufIdx,
            DataType dt,
            boolean numericValid,
            long numAcc,
            boolean negative,
            boolean numStarted
        ) {
            if (numericValid && numStarted) {
                long val = negative ? -numAcc : numAcc;
                if (dt == DataType.INTEGER) {
                    if (val >= Integer.MIN_VALUE && val <= Integer.MAX_VALUE) {
                        rowBuffer[bufIdx] = (int) val;
                        return true;
                    }
                } else {
                    rowBuffer[bufIdx] = val;
                    return true;
                }
            }
            return emitConvertedStringField(emitField(current, options.trimSpaces()), bufIdx, dt);
        }

        /**
         * Converts a string field value (trimmed only when {@code trim_spaces} is set) and stores it in
         * {@link #rowBuffer}, holding any parse error for {@link #flushPendingErrors} once the row's width is known.
         *
         * @return always {@code true}: a coercion failure is held, not raised here
         */
        private boolean emitConvertedStringField(String value, int bufIdx, DataType dt) {
            Object result = tryConvertValue(value, dt, bufIdx);
            if (lastFieldError != null) {
                String err = lastFieldError;
                lastFieldError = null;
                rowBuffer[bufIdx] = null;
                return deferFieldError(err, value, bufIdx);
            }
            rowBuffer[bufIdx] = result;
            deferDroppedElements(value, bufIdx);
            return true;
        }

        /**
         * Value for a cell that is present in the row but has empty text: the empty string on a
         * {@code KEYWORD}/{@code TEXT} column (unless {@code null_value: ""} opted out), {@code null} on every
         * other type. Applies identically for inferred and declared reads — see {@link #emptyCellIsEmptyString}.
         * A MISSING field (row shorter than the schema) is always {@code null} and is handled by the callers,
         * independent of this method.
         * <p>An empty ELEMENT of a bracket cell takes {@link CsvFormatReader#presentEmptyElement} instead.
         */
        private Object presentEmptyCell(DataType dataType) {
            return emptyCellIsEmptyString && DataType.isString(dataType) ? EMPTY_STRING : null;
        }

        private Object tryConvertValue(String value, DataType dataType, int columnIndex) {
            if (value == null) {
                // A field the parser already resolved to null: a missing field (row shorter than the
                // schema), or a tokenizer/decode null (custom null_value token / escaped \N). Null on every type.
                return null;
            }
            if (hasCustomNullValue && value.equals(nullValueStr)) {
                return null;
            }
            if (value.isEmpty()) {
                return presentEmptyCell(dataType);
            }
            if (DataType.isString(dataType) == false && value.equalsIgnoreCase("null")) {
                // The literal "null" (any case) is a null marker only for non-string columns; KEYWORD/TEXT
                // hold the string "null" verbatim.
                return null;
            }
            if (bracketMultiValues) {
                // Bracket syntax is structural: a padded " [1,2] " is the same multi-value cell, so the
                // detection probe is whitespace-insensitive regardless of the trim_spaces setting.
                String probe = value.trim();
                if (probe.startsWith("[") && probe.endsWith("]")) {
                    return tryConvertMultiValue(probe, dataType, columnIndex);
                }
            }
            if (DataType.isString(dataType) == false) {
                // Typed parses mirror CsvSchemaInferrer, which trims before type detection: a value the
                // sampler classified as INTEGER (etc.) must convert as that type regardless of surrounding
                // whitespace or quoting. A now-empty or "null" cell is null (as the sampler treats it —
                // null/empty are compatible with every type); a padded custom null_value is null too, to
                // match the top-of-method sentinel check. KEYWORD/TEXT keep their bytes verbatim — that
                // fidelity is the trim_spaces axis, not this one.
                value = value.trim();
                if (value.isEmpty() || value.equalsIgnoreCase("null") || (hasCustomNullValue && value.equals(nullValueStr))) {
                    return null;
                }
            }
            return switch (dataType) {
                case INTEGER -> tryParseInt(value);
                case LONG -> tryParseLong(value);
                case UNSIGNED_LONG -> tryParseUnsignedLong(value);
                case DOUBLE -> tryParseDouble(value);
                case KEYWORD, TEXT -> new BytesRef(value);
                case BOOLEAN -> tryParseBoolean(value);
                case DATETIME -> tryParseDatetime(value, columnIndex);
                case DATE_NANOS -> tryParseDateNanos(value, columnIndex);
                case IP -> tryParseIp(value);
                case VERSION -> tryParseVersion(value);
                case NULL -> null;
                default -> {
                    lastFieldError = cannotRead(value, dataType);
                    yield null;
                }
            };
        }

        private Object tryConvertMultiValue(String value, DataType dataType, int columnIndex) {
            // Element extraction honors trim_spaces exactly like the scalar path (emitField): with trimming
            // off, per-element whitespace in a string multi-value ([ a , b ] on a keyword column) is kept.
            String inner = value.substring(1, value.length() - 1);
            String content = options.trimSpaces() ? inner.trim() : inner;
            if (content.isEmpty()) {
                return null;
            }
            List<String> parts = splitBracketContent(content);
            List<Object> result = new ArrayList<>(parts.size());
            for (String part : parts) {
                Object elem = parseElement(part, dataType, columnIndex);
                if (lastFieldError != null) {
                    if (modeOrdinal != ErrorPolicy.Mode.NULL_FIELD.ordinal()) {
                        return null;
                    }
                    // null_field drops the failing element and keeps the rest, as the columnar readers do; a cell
                    // left with none reads null. The caller reports the drops.
                    droppedElementErrors.add(lastFieldError);
                    lastFieldError = null;
                    continue;
                }
                if (elem != null) {
                    result.add(elem);
                }
            }
            return result.isEmpty() ? null : result;
        }

        private List<String> splitBracketContent(String content) {
            List<String> result = new ArrayList<>();
            StringBuilder current = new StringBuilder();
            char esc = options.escapeChar();
            char quote = options.quoteChar();
            boolean trimSpaces = options.trimSpaces();
            boolean inQuotes = false;
            int i = 0;
            while (i < content.length()) {
                char c = content.charAt(i);
                if (c == quote) {
                    if (inQuotes) {
                        if (i + 1 < content.length() && content.charAt(i + 1) == quote) {
                            current.append(quote);
                            i += 2;
                            continue;
                        }
                        inQuotes = false;
                    } else {
                        inQuotes = true;
                    }
                    i++;
                } else if (c == ',' && inQuotes == false) {
                    result.add(trimSpaces ? current.toString().trim() : current.toString());
                    current = new StringBuilder();
                    i++;
                } else if (c == esc && inQuotes == false && i + 1 < content.length() && content.charAt(i + 1) == ',') {
                    current.append(',');
                    i += 2;
                } else {
                    current.append(c);
                    i++;
                }
            }
            result.add(trimSpaces ? current.toString().trim() : current.toString());
            return result;
        }

        private Object parseElement(String value, DataType dataType, int columnIndex) {
            if (value == null) {
                return null;
            }
            if (value.isEmpty()) {
                // Present-but-empty element (e.g. the middle of [a,,c]): empty string on string columns,
                // null otherwise — an element keeps this per-type rule even where a whole empty cell would
                // now read null, since nulling it would drop an entry from the list.
                //
                // Tested BEFORE the null-token check, which is why null_value: "" does not reach here: that
                // token names a blank CELL, and letting it name a blank element too would collapse [a,,c]
                // to two values. A non-empty token cannot match an empty element, so the order is otherwise
                // immaterial.
                return presentEmptyElement(dataType);
            }
            if (hasCustomNullValue && value.equals(nullValueStr)) {
                return null;
            }
            if (DataType.isString(dataType) == false && value.equalsIgnoreCase("null")) {
                // Same string-type gate as tryConvertValue: a bracket element that is "null" stays the
                // literal string on KEYWORD/TEXT.
                return null;
            }
            value = unquoteElement(value);
            if (value.isEmpty()) {
                // Present-but-empty quoted element (e.g. [a,"",c]).
                return presentEmptyElement(dataType);
            }
            if (DataType.isString(dataType) == false) {
                // Same typed-parse leniency as tryConvertValue: a quoted, padded numeric element (e.g.
                // [" 5 ", 6]) converts by its inferred/declared type; padded null-sentinels become null.
                value = value.trim();
                if (value.isEmpty() || value.equalsIgnoreCase("null") || (hasCustomNullValue && value.equals(nullValueStr))) {
                    return null;
                }
            }
            return switch (dataType) {
                case INTEGER -> tryParseInt(value);
                case LONG -> tryParseLong(value);
                case UNSIGNED_LONG -> tryParseUnsignedLong(value);
                case DOUBLE -> tryParseDouble(value);
                case KEYWORD, TEXT -> new BytesRef(value);
                case BOOLEAN -> tryParseBoolean(value);
                case DATETIME -> tryParseDatetime(value, columnIndex);
                case DATE_NANOS -> tryParseDateNanos(value, columnIndex);
                case IP -> tryParseIp(value);
                case VERSION -> tryParseVersion(value);
                case NULL -> null;
                default -> {
                    lastFieldError = cannotRead(value, dataType);
                    yield null;
                }
            };
        }

        /**
         * Unquotes an element that is wrapped in the configured quote character.
         * Removes leading/trailing quotes and replaces {@code ""} with {@code "} in the inner content.
         */
        private String unquoteElement(String value) {
            char quote = options.quoteChar();
            if (value.length() >= 2 && value.charAt(0) == quote && value.charAt(value.length() - 1) == quote) {
                String inner = value.substring(1, value.length() - 1);
                return inner.replace(String.valueOf(quote) + quote, String.valueOf(quote));
            }
            return value;
        }

        // Whole-number parsers use DeclaredTypeCoercions.exactToInt/exactToLong/exactToUnsignedLong so a
        // declared CSV read reports what the file holds: a token must name a whole number exactly
        // ("2.0", "1e5" succeed; "1.9" fails). This deliberately diverges from ::integer/::long (which
        // round) and from coerceToUnsignedLong / ::unsigned_long (which truncate). The direct-block fast
        // path still parses clean ASCII-digit integers straight from the char buffer and only falls back
        // here for non-digit tokens, so the hot path is unchanged. A failure stays a per-field policy
        // error (lastFieldError + null), counted against the read's error budget.
        private Object tryParseInt(String value) {
            try {
                return DeclaredTypeCoercions.exactToInt(value);
            } catch (InvalidArgumentException e) {
                lastFieldError = cannotRead(value, DataType.INTEGER);
                return null;
            }
        }

        private Object tryParseLong(String value) {
            try {
                return DeclaredTypeCoercions.exactToLong(value);
            } catch (InvalidArgumentException e) {
                lastFieldError = cannotRead(value, DataType.LONG);
                return null;
            }
        }

        private Object tryParseDouble(String value) {
            // Double is NOT routed through the :: engine: it has no truncate-vs-round divergence, and
            // stringToDouble (StringUtils.parseDouble) rejects NaN/Infinity that the direct-block fast path
            // (NumberInput.parseDouble) accepts - routing here would break the direct-block parity contract.
            try {
                return DeclaredTypeCoercions.parseDoubleText(value);
            } catch (NumberFormatException e) {
                lastFieldError = cannotRead(value, DataType.DOUBLE);
                return null;
            }
        }

        private Object tryParseUnsignedLong(String value) {
            try {
                // Delegate to the single exact unsigned_long authority (DeclaredTypeCoercions.exactToUnsignedLong),
                // the same scalar the Parquet and ORC declared-read paths use. It parses whole numbers only,
                // range-checks [0, 2^64-1] and returns the sign-flip block encoding. Deliberately unlike
                // coerceToUnsignedLong / ::unsigned_long, which truncate toward zero.
                return DeclaredTypeCoercions.exactToUnsignedLong(value);
            } catch (InvalidArgumentException e) {
                lastFieldError = cannotRead(value, DataType.UNSIGNED_LONG);
                return null;
            }
        }

        private Object tryParseBoolean(String value) {
            try {
                // Delegate to the single strict-boolean authority (DeclaredTypeCoercions.strictParseBoolean)
                // so the CSV declared-boolean rule cannot drift from the columnar and NDJSON readers - they
                // all accept exactly true/false case-insensitively and reject everything else.
                return DeclaredTypeCoercions.strictParseBoolean(value);
            } catch (IllegalArgumentException | InvalidArgumentException e) {
                lastFieldError = cannotRead(value, DataType.BOOLEAN);
                return null;
            }
        }

        private Object tryParseDatetime(String value, int columnIndex) {
            // A column with a declared `format` parses strictly with that ES DateFormatter, overriding the numeric
            // epoch shortcut, the file-level datetime_format, and the ISO fast path — for THIS column only. The parse
            // goes through the shared DeclaredTypeCoercions.parseDatetimeMillis, the SAME string->datetime conversion
            // the columnar readers use for their string->date coercion, so identical bytes + declared format produce
            // the identical instant regardless of source format. Other columns keep today's behavior.
            if (columnIndex >= 0
                && declaredFormatters != null
                && columnIndex < declaredFormatters.length
                && declaredFormatters[columnIndex] != null) {
                try {
                    return DeclaredTypeCoercions.parseDatetimeMillis(value, declaredFormatters[columnIndex]);
                } catch (Exception e) {
                    lastFieldError = cannotRead(value, DataType.DATETIME);
                    return null;
                }
            }
            // The file-level datetime_format runs the same parse as the declared branch above, with the file-wide
            // formatter. It outranks the numeric-epoch shortcut whenever it actually matches the cell, so an
            // all-digit pattern (yyyyMMdd, basic_date, epoch_second) can win; tryParse asks that question without
            // paying an exception on a miss. A numeric cell the pattern does NOT match stays epoch millis, which
            // keeps an epoch column readable in a file whose other datetime columns use the pattern -- CSV's
            // stand-in for the JSON number token that bypasses NDJSON's string formatter. Catch Exception like the
            // declared branch: a single bad cell nulls out under the error policy, it never aborts the batch.
            if (datetimeFormatter != null) {
                if (looksNumeric(value) == false || datetimeFormatter.tryParse(value) != null) {
                    try {
                        return DeclaredTypeCoercions.parseDatetimeMillis(value, datetimeFormatter);
                    } catch (Exception e) {
                        lastFieldError = cannotRead(value, DataType.DATETIME);
                        return null;
                    }
                }
                Long epoch = parseEpoch(value);
                if (epoch == null) {
                    lastFieldError = cannotRead(value, DataType.DATETIME);
                }
                return epoch;
            }
            if (looksNumeric(value)) {
                Long epoch = parseEpoch(value);
                if (epoch != null) {
                    return epoch;
                }
                // Overflowed a long; fall through to the ISO stages, which will report the failure.
            }
            // Stage 1: ES's hand-rolled ISO-8601 parser (T-separator, date-only, zones, fractions)
            // avoids the DateTimeFormatter Parsed-HashMap allocation that dominates DateUtils.asDateTime.
            // tryParse returns null on mismatch so we don't pay an exception per missed input.
            // Iso8601Parser only checks loose bounds (month <= 12, day <= 31) and defers month-length
            // validation to LocalDate.of(...) inside DateFormatters.from(...). That call can throw two
            // distinct unchecked exceptions: a DateTimeException for calendar-invalid inputs like
            // 2021-02-30T10:00:00, and an IllegalArgumentException for the fallthrough branch in
            // DateFormatters.from when the parsed accessor cannot be converted to a zoned date-time.
            // Catch both and fall through so the slow Stage 3 path handles the input instead of
            // propagating an uncaught exception and aborting the batch.
            TemporalAccessor parsed = ISO_DATETIME_FAST_FORMATTER.tryParse(value);
            if (parsed != null) {
                try {
                    return DateFormatters.from(parsed).toInstant().toEpochMilli();
                } catch (DateTimeException | IllegalArgumentException e) {
                    // fall through to Stage 2 / 3
                }
            }
            // Stage 2: hot path for `YYYY-MM-DD HH:MM:SS[.fff]` (space-separated, no zone), which the
            // ISO parser does not accept. Returns FAST_PATH_MISS on any mismatch.
            long spaceMillis = tryParseSpaceSeparatedDatetimeMillis(value);
            if (spaceMillis != FAST_PATH_MISS) {
                return spaceMillis;
            }
            // Stage 3: full DateUtils.asDateTime fallback for the long tail (space-separated with zone,
            // lowercase `t`, non-millisecond fractional precision, etc.). Same exception-based path as
            // before — only reached when neither fast path matched.
            try {
                return DateUtils.asDateTime(value).toInstant().toEpochMilli();
            } catch (DateTimeParseException e) {
                lastFieldError = cannotRead(value, DataType.DATETIME);
                return null;
            }
        }

        private Object tryParseIp(String value) {
            try {
                return new BytesRef(InetAddressPoint.encode(InetAddresses.forString(value)));
            } catch (IllegalArgumentException e) {
                lastFieldError = cannotRead(value, DataType.IP);
                return null;
            }
        }

        private Object tryParseDateNanos(String value, int columnIndex) {
            // Mirrors tryParseDatetime exactly, one rail down: a column with a declared `format` parses strictly with
            // that ES DateFormatter, overriding the epoch shortcut and the file-level datetime_format, for THIS column
            // only. Every rail goes through EsqlDataTypeConverter.dateNanosToLong — the SAME string -> date_nanos
            // conversion the columnar declared coercion (DeclaredTypeCoercions.scalarCoercer, which threads the
            // declared format) and the NDJSON decode arm use — so identical bytes with an identical declared format
            // yield the same instant across every format. A bare numeric cell is epoch millis, exactly as under
            // datetime, widened to nanos (the unit rule; see DeclaredTypeCoercions).
            if (columnIndex >= 0
                && declaredFormatters != null
                && columnIndex < declaredFormatters.length
                && declaredFormatters[columnIndex] != null) {
                try {
                    return EsqlDataTypeConverter.dateNanosToLong(value, declaredFormatters[columnIndex]);
                } catch (Exception e) {
                    lastFieldError = cannotRead(value, DataType.DATE_NANOS);
                    return null;
                }
            }
            // See tryParseDatetime: the file-level pattern outranks the epoch shortcut when it matches the cell, and a
            // numeric cell it does not match stays epoch millis.
            if (datetimeFormatter != null) {
                if (looksNumeric(value) == false || datetimeFormatter.tryParse(value) != null) {
                    try {
                        return EsqlDataTypeConverter.dateNanosToLong(value, datetimeFormatter);
                    } catch (Exception e) {
                        lastFieldError = cannotRead(value, DataType.DATE_NANOS);
                        return null;
                    }
                }
                Long epoch = parseEpoch(value);
                Long nanos = epoch == null ? null : epochMillisToNanos(epoch);
                if (nanos == null) {
                    lastFieldError = cannotRead(value, DataType.DATE_NANOS);
                }
                return nanos;
            }
            if (looksNumeric(value)) {
                Long epoch = parseEpoch(value);
                if (epoch != null) {
                    Long nanos = epochMillisToNanos(epoch);
                    if (nanos == null) {
                        lastFieldError = cannotRead(value, DataType.DATE_NANOS);
                    }
                    return nanos;
                }
                // Overflowed a long; fall through to the ISO fallback, which will report the failure.
            }
            try {
                return EsqlDataTypeConverter.dateNanosToLong(value);
            } catch (IllegalArgumentException e) {
                lastFieldError = cannotRead(value, DataType.DATE_NANOS);
                return null;
            }
        }

        private Object tryParseVersion(String value) {
            try {
                return EsqlDataTypeConverter.stringToVersion(value);
            } catch (IllegalArgumentException e) {
                lastFieldError = cannotRead(value, DataType.VERSION);
                return null;
            }
        }

        /**
         * Single point of truth for what happens to a row that failed structural parsing or
         * row-shape validation.
         *
         * @param fault which fault dropped the row: it names the way out the {@code fail_fast} error suggests, and
         *              it is the discriminator the stats publish gate reads -- a {@link RowFault#FIELD} here is a
         *              projected column's coercion failure, which makes the surviving row set a function of the
         *              query's projection, so the publish is suppressed (see {@code projectionDependentDrop}).
         */
        private void onRowError(String message, Exception cause, String[] row, RowFault fault) {
            onRowErrorImpl(message, cause, excerptIsRead() ? CsvErrorMessages.summarizeRow(row) : null, fault);
        }

        /**
         * Overload for the fused bracket-aware path where the row has not been split into a
         * {@code String[]}. Uses the raw CSV line for the error excerpt instead.
         */
        private void onRowError(String message, Exception cause, String rawLine, RowFault fault) {
            onRowErrorImpl(message, cause, excerptIsRead() ? ErrorExcerpts.summarize(rawLine) : null, fault);
        }

        private void onRowErrorImpl(String message, Exception cause, String rowExcerpt, RowFault fault) {
            if (modeOrdinal == ErrorPolicy.Mode.FAIL_FAST.ordinal()) {
                assert rowExcerpt != null : "fail_fast quotes the row, so a caller must supply its excerpt";
                throw ExternalFailures.rowError(
                    cause,
                    "Row [" + totalRowCount + "] of [" + messageLocation + "]: " + message + "; row: " + rowExcerpt + fault.hint()
                );
            }
            if (fault.projectionIndependent() == false) {
                // Reached only under SKIP_ROW: NULL_FIELD routes coercion failures to onFieldError and keeps the
                // row, and FAIL_FAST threw above. A field row error is precisely a projected column's
                // coercion failure -- the projection-dependent drop the publish gate refuses to commit.
                projectionDependentDrop = true;
            }
            errorCount++;
            if (skipWarnings.acceptsDetail()) {
                skipWarnings.add("row [" + totalRowCount + "]: " + message);
            }
            if (logErrors) {
                logger.warn(
                    "Skipping malformed CSV row [{}] (error {}/{}): {}",
                    totalRowCount,
                    errorCount,
                    errorPolicy.maxErrors(),
                    message
                );
            }
            checkBudget(cause);
        }

        private void onFieldError(String message, String value, DatasetField attr) {
            errorCount++;
            String summarizedValue = ErrorExcerpts.summarize(value);
            skipWarnings.add("row [" + totalRowCount + "], column [" + attr.name() + "]: " + message);
            if (logErrors) {
                logger.warn(
                    "Null-filling unparseable field [{}] value [{}] in row [{}] (error {}/{}): {}",
                    attr.name(),
                    summarizedValue,
                    totalRowCount,
                    errorCount,
                    errorPolicy.maxErrors(),
                    message
                );
            }
            checkBudget(null);
        }

        /**
         * Reports the bracket elements {@code null_field} dropped from one cell, which keeps the rest or, with none
         * left, reads null. The cell costs the
         * error budget once, however many of its elements failed, as a cell nulled by {@link #onFieldError} does.
         */
        private void onDroppedElements(List<String> messages, String value, DatasetField attr) {
            errorCount++;
            for (String message : messages) {
                skipWarnings.addRemovedFromMultiValue("row [" + totalRowCount + "], column [" + attr.name() + "]: " + message);
            }
            if (logErrors) {
                logger.warn(
                    "Removing unparseable values from multi-valued field [{}] value [{}] in row [{}] (error {}/{}): {}",
                    attr.name(),
                    ErrorExcerpts.summarize(value),
                    totalRowCount,
                    errorCount,
                    errorPolicy.maxErrors(),
                    messages
                );
            }
            checkBudget(null);
        }

        private void checkBudget(Exception cause) {
            if (errorPolicy.isBudgetExceeded(errorCount, totalRowCount)) {
                // Budget exceeded is a client-data problem (the file has too many bad rows for the
                // user-configured tolerance), not a server bug — surface as HTTP 400.
                throw ExternalFailures.rowError(
                    cause,
                    "["
                        + errorCount
                        + "] errors in ["
                        + totalRowCount
                        + "] rows of ["
                        + messageLocation
                        + "]; "
                        + errorPolicy.trippedLimit(errorCount)
                );
            }
        }

        /**
         * Reads a {@link #looksNumeric} cell as a raw epoch value. Returns {@code null} when the digits overflow a
         * {@code long}; each caller decides what that means. Under a file-level format it is a hard field error —
         * nothing else will parse the cell. Without one it falls through to the ISO stages, which report the failure.
         */
        private static Long parseEpoch(String value) {
            try {
                return Long.parseLong(value);
            } catch (NumberFormatException e) {
                return null;
            }
        }

        /**
         * Widens a bare epoch-millis cell to a {@code date_nanos} value, or {@code null} when the instant is before the
         * epoch or after 2262 and so has no {@code date_nanos} representation (the {@code TO_DATE_NANOS} range rule).
         */
        private static Long epochMillisToNanos(long millis) {
            try {
                return org.elasticsearch.common.time.DateUtils.toNanoSeconds(millis);
            } catch (IllegalArgumentException e) {
                return null;
            }
        }

        private static boolean looksNumeric(String value) {
            if (value == null || value.isEmpty()) {
                return false;
            }
            int start = (value.charAt(0) == '-') ? 1 : 0;
            if (start >= value.length()) {
                return false;
            }
            for (int i = start; i < value.length(); i++) {
                if (value.charAt(i) < '0' || value.charAt(i) > '9') {
                    return false;
                }
            }
            return true;
        }
    }
}
