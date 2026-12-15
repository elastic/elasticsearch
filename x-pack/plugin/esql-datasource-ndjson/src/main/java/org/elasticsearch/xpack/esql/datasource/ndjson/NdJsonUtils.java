/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.ndjson;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonFactoryBuilder;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.StreamReadFeature;

class NdJsonUtils {
    /**
     * The {@link JsonFactory} NDJSON schema inference parses with, and the one {@link #DECODE_JSON_FACTORY} is derived
     * from. Tuned for high-throughput streaming reads.
     * <p>
     * We deliberately do <b>not</b> reuse {@code org.elasticsearch.xcontent.provider.json.ESJsonFactory}
     * from {@code libs/x-content/impl}: that factory lives in a JPMS package which the
     * {@code org.elasticsearch.xcontent.impl} module does not export, so it isn't reachable as a
     * type from this plugin, and its settings target full-document XContent parsing rather than
     * line-bounded NDJSON streamed in parallel. In particular {@code ALLOW_COMMENTS},
     * source-in-location bookkeeping, and the relaxed {@code streamReadConstraints} are correct for
     * that path but unnecessary or counter-productive here.
     * <ul>
     *   <li>{@link StreamReadFeature#STRICT_DUPLICATE_DETECTION} enabled - a record that names the
     *       same field twice within one object has no single interpretation, so it is rejected rather
     *       than silently merged. Indexing that record is an error: {@code JsonXContentImpl} enables
     *       this same feature, so ingest rejects the document with "Duplicate field", and a read must
     *       not answer over a record that could never have been indexed. A read rejects it through
     *       {@link NdJsonPageDecoder#onNdjsonLineParseError} as a whole-line failure: the line drops
     *       under both non-strict modes and fails the query under {@code FAIL_FAST}. The check covers
     *       every name in the record, including names inside subtrees the projection skips undecoded,
     *       so the outcome does not depend on what a query projects.
     *       <p>
     *       This polices one literal name repeated within one object, which is the whole of what
     *       makes a record ambiguous. Two <em>different</em> names that address the same column are
     *       unambiguous and still merge into a multivalue, as {@code {"a":{"b":1},"a.b":2}} does, and
     *       so do repeats across the elements of an array or across records.
     *       <p>
     *       Jackson's detector costs a per-name insert into a per-object seen-set. Schema inference
     *       pays that here; {@link NdJsonPageDecoder} reads through {@link #DECODE_JSON_FACTORY} and
     *       applies the same rule itself.</li>
     *   <li>{@link StreamReadFeature#AUTO_CLOSE_SOURCE} disabled - schema inference may call
     *       {@link JsonParser#close()} while recovering from malformed JSON; that must not close a
     *       wrapping codec stream (e.g. bzip2) that is still being read.</li>
     *   <li>{@link StreamReadFeature#USE_FAST_DOUBLE_PARSER} enabled - dispatches to FastDoubleParser
     *       for numeric columns; harmless when columns are not numeric.</li>
     *   <li>{@link StreamReadFeature#INCLUDE_SOURCE_IN_LOCATION} disabled - we never echo the source
     *       payload back via {@code JsonLocation.contentReference()}; skipping it avoids per-token
     *       book-keeping.</li>
     *   <li>{@link JsonFactory.Feature#INTERN_FIELD_NAMES} disabled - eliminates the global
     *       {@code String.intern()} synchronization point under parallel parsing. Field names live
     *       only as long as the column attribute lookup keys, so JVM-wide interning gains us
     *       nothing while serializing parser threads on the JVM string-table monitor. Disabling
     *       is safe because {@code JsonFactory.Feature#CANONICALIZE_FIELD_NAMES} (also default-on
     *       and kept on here) already returns stable {@code String} instances per name from the
     *       per-parser {@code ByteQuadsCanonicalizer} — that is what {@link NdJsonPageDecoder}'s
     *       identity-keyed field-name cache relies on. Equality-based lookups remain correct
     *       regardless.</li>
     * </ul>
     * <p>
     * The {@code StreamReadConstraints} defaults are deliberately left alone. Every limit that is enabled by
     * default is <em>line-attributable</em> — number length, name length, nesting depth and string length all
     * describe one record — which is what lets {@link NdJsonPageDecoder#onNdjsonLineParseError} treat a
     * violation as a whole-line failure and drop just that line. {@code maxDocumentLength} and
     * {@code maxTokenCount} are cumulative across the stream rather than per record, so enabling either here
     * would break that assumption twice over: the limit would trip on whichever innocent line happened to
     * cross the threshold, and the fresh parser created during recovery restarts the count, so the limit would
     * never actually bound anything. Bound the input with {@code max_record_size} instead.
     */
    static final JsonFactory JSON_FACTORY = new JsonFactoryBuilder().disable(StreamReadFeature.AUTO_CLOSE_SOURCE)
        .enable(StreamReadFeature.USE_FAST_DOUBLE_PARSER)
        .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
        .disable(StreamReadFeature.INCLUDE_SOURCE_IN_LOCATION)
        .disable(JsonFactory.Feature.INTERN_FIELD_NAMES)
        .build();

    /**
     * The factory {@link NdJsonPageDecoder} reads records with: {@link #JSON_FACTORY} without Jackson's
     * {@link StreamReadFeature#STRICT_DUPLICATE_DETECTION}. The decoder enforces the same rule itself, on every name it
     * reads, including the names inside subtrees it skips undecoded, and raises a {@link NdJsonDuplicateFieldException} with
     * the same message, so a record is rejected exactly when {@link #JSON_FACTORY} would reject it. Jackson's detector
     * allocates and fills a fresh {@code HashSet} for every object holding more than two names; the decoder
     * resolves the names of an object it decodes to per-node slots where it keeps one, so it can check repeats there
     * with one field read per name.
     * <p>
     * One thing differs. Jackson's detector fires as soon as a name is read, and the decoder's check runs once the
     * tokeniser has also read the start of that name's value. A line whose repeated name is followed by something the
     * tokeniser cannot read, {@code {"a":1,"a":tru}} say, is still rejected, but named for that second fault:
     * malformed, incomplete, or over a parser limit, the last of which also counts as a drop the projection decided.
     */
    static final JsonFactory DECODE_JSON_FACTORY = JSON_FACTORY.rebuild().disable(StreamReadFeature.STRICT_DUPLICATE_DETECTION).build();

    /**
     * Whether {@code name} addresses a path of nested field names rather than one literal name, which is to say
     * whether it holds a dot at all. {@link NdJsonSchemaInferrer} and {@link NdJsonPageDecoder} must agree on this: a
     * name the inferrer records as one literal column has to be the same name the decoder resolves as one literal
     * field, or the column would be inferred and then never filled.
     *
     * <p>A segment may be empty, because a JSON field name may be empty: {@code "a."} addresses {@code a → ""}, which
     * is how {@code {"a":{"":1}}} spells it, and {@code {"a.":1}} is the flat spelling of that same column. Both
     * resolve to the one node, exactly as they do when every segment is non-empty. This holds only because every walk
     * over these names steps segment by segment with {@code indexOf}/{@code substring}. {@code String#split} would
     * drop a trailing empty segment and turn {@code "a."} into the different column {@code "a"}, so it must not be
     * used on them.
     */
    static boolean isFieldPath(String name) {
        return name.indexOf('.') >= 0;
    }
}
