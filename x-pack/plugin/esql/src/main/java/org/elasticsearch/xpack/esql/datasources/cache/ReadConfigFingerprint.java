/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.cache;

import org.elasticsearch.common.hash.MurmurHash3;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.datasources.DeclaredReadSpec;
import org.elasticsearch.xpack.esql.datasources.PhysicalNames;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * The 128-bit fingerprint of a file's RESOLVED READ CONFIGURATION: the parameters that control how this query turns
 * that file's bytes into rows and values. Per column, which file column is bound, the type it is parsed into and any
 * declared date pattern; plus whether binding is by name or by position.
 * <p>
 * RESOLVED, not declared, and the distinction is the whole design. This is the configuration the reader will actually
 * run, not the settings a user wrote: declaring a column as exactly what inference already produced resolves to the
 * same configuration and must share the same cached statistics, while a {@code union_by_name} widening resolves to a
 * different one even though nobody configured anything. A fingerprint built from dataset settings would get both
 * cases wrong.
 * <p>
 * It sits beside the identity each format reader vends for its own configuration, which covers the other half of the same idea — the
 * format-affecting dataset settings. Two components rather than one is an accident of how they arrived; the end state is a single
 * read configuration owning both, so that a new parameter has one place it must be considered.
 * <p>
 * <b>Derived, never shipped.</b> Both sides compute it from artifacts the coordinator already minted and the wire
 * already carries: the per-file read schema (a split's {@code readSchema}, or the exec's unified schema on the
 * split-less single-file rails) and {@link DeclaredReadSpec}. Nothing new travels between nodes, so this needs no
 * transport version. The corollary is a hard constraint on what may be hashed: only what survives the wire
 * identically on both sides.
 *
 * <h2>What is hashed, and what deliberately is not</h2>
 * <ul>
 *   <li><b>Column name and type, in order</b> — the read schema is the effective (post-overlay) schema, so a declared
 *       retype is already visible in the type, and a positional format's binding IS the order.</li>
 *   <li><b>Per-column declared date pattern</b>, physicalized — it changes which values parse and therefore which
 *       rows survive under a lenient policy.</li>
 *   <li><b>Binding mode</b> — a DECLARED schema binds by name and reports absent columns; an INFERRED one binds by
 *       position. Same columns, different reads.</li>
 *   <li><b>The decode-semantics revision</b> ({@link #DECODE_SEMANTICS_REVISION}) — what the readers make of the
 *       same bytes under the same configuration is code, not configuration, and it can change between versions.</li>
 *   <li><b>NOT nullability</b> — {@code FileSplit} normalizes the planner-internal UNKNOWN to nullable on the wire,
 *       so a coordinator hashing its in-memory schema and a data node hashing the round-tripped one would disagree.
 *       An identity the two sides compute differently is worse than no identity: it matches nothing, silently.</li>
 *   <li><b>NOT the projection</b> — per-query, and the coordinator resolves the full schema while a data node reads a
 *       subset. Hashing it would fragment the cache per query shape and break cross-node matching.</li>
 *   <li><b>NOT renames</b> — harvested statistic keys are physical on every rail, so encoding logical names would
 *       split a renamed dataset off from its own harvests. Renames are normalized away by physicalizing here; a pure
 *       rename changes no value a statistic measures.</li>
 *   <li><b>NOT {@code declaredTypeColumns}</b> — it licenses a narrowing coercion only in the by-name columnar
 *       readers, and no columnar format stamps statistics. Should one ever start, this exclusion becomes a hole,
 *       and nothing enforces it today.</li>
 * </ul>
 *
 * <h2>Encoding</h2>
 * Every variable-length piece is length-prefixed ({@code len:bytes}). Column names are open vocabulary — an
 * {@code path} rename reaches arbitrary physical names, which may contain the delimiters — so a plain join would
 * let two different read configurations render identically and collide onto one cache entry. Equal encodings must genuinely mean
 * equal read configurations.
 * <p>
 * 128 bits for the same reason {@link org.elasticsearch.xpack.esql.datasources.FileSetFingerprint} uses 128: a
 * collision serves one read's measurement to a different read — a wrong answer, not a slow path. Non-cryptographic
 * (Murmur3, matching the listing-cache and file-set precedents): this guards accidental collision, not an adversary.
 */
public final class ReadConfigFingerprint {

    private ReadConfigFingerprint() {}

    /**
     * The sentinel for "this read's configuration is unknown". Returned when no coordinator-minted read schema is
     * available, which is a legitimate state (an older node, a source that computes no pin). It must never compare
     * equal to a real one: not knowing is not a licence to share, so an unknown configuration safe-misses to a scan.
     */
    public static final String UNKNOWN = "";

    /**
     * The sentinel for a fold over reads of DIFFERING resolved configurations (a {@code union_by_name} glob whose
     * files resolve to per-file-different read schemas, or a mixed stamped/unstamped input set). A real fingerprint
     * is exactly 32 hex characters and {@link #UNKNOWN} is empty, so this value can never compare equal to either:
     * the serve gate treats a MIXED-stamped map as known-and-never-matching and strips, where an ABSENT stamp would
     * take the deliberate columnar pass-through and serve the fold to a read no constituent measured.
     */
    public static final String MIXED = "mixed";

    /**
     * Hashed into every fingerprint. Bump it whenever a reader starts making something different of the same bytes
     * under an unchanged column name, type, date format and binding mode -- decoding a value differently, or keeping
     * a row it used to drop or dropping one it used to keep. No other hashed component moves then, so a statistic
     * harvested under the old reading would match a read under the new one. The window is a rolling upgrade, where a
     * data node on an older build that already computes this fingerprint contributes to an upgraded coordinator's
     * cache. It only separates statistics; the rows such a node reads still follow its own decode.
     *
     * <p>Revision 2: a CSV or TSV row short of the width its file states is a row error rather than being read with
     * its missing trailing fields as null, so an older node's row count for such a file no longer describes what
     * this one reads.
     */
    static final int DECODE_SEMANTICS_REVISION = 2;

    /**
     * Computes the fingerprint of one file's resolved read configuration. {@code readSchema} is the per-file effective schema the
     * reader will bind, in <b>logical</b> names as the resolution produced them; renames are applied here so both
     * sides agree on a physical-name encoding. Returns {@link #UNKNOWN} when there is no schema to describe.
     */
    public static String of(@Nullable List<DatasetField> readSchema, @Nullable DeclaredReadSpec spec) {
        if (readSchema == null || readSchema.isEmpty()) {
            return UNKNOWN;
        }
        MurmurHash3.Hash128 hash = hash128(readSchema, spec);
        return render(hash.h1, hash.h2);
    }

    /**
     * The two lanes, shared with {@link #of} so that a caller keying on them and the metadata entry describing
     * the same read can never disagree about what was hashed. {@code readSchema} must be non-empty - an empty one
     * has no configuration to describe, which is {@link #UNKNOWN}, and only {@link #of} can decide what to return
     * in its place.
     */
    private static MurmurHash3.Hash128 hash128(List<DatasetField> readSchema, @Nullable DeclaredReadSpec spec) {
        DeclaredReadSpec readSpec = spec == null ? DeclaredReadSpec.NONE : spec;
        Map<String, String> renames = readSpec.renames();
        Map<String, String> dateFormats = readSpec.dateFormats();

        StringBuilder encoded = new StringBuilder();
        appendLengthPrefixed(encoded, Integer.toString(DECODE_SEMANTICS_REVISION));
        for (DatasetField attribute : readSchema) {
            String logicalName = attribute.name();
            // Physicalize both the name and the date-format lookup with the same mapping the reader boundary uses
            // (FileSourceFactory#physicalDateFormats), so a rename shifts nothing in the encoding.
            appendLengthPrefixed(encoded, PhysicalNames.translate(logicalName, renames));
            appendLengthPrefixed(encoded, attribute.dataType().typeName());
            appendLengthPrefixed(encoded, dateFormats.getOrDefault(logicalName, ""));
        }
        appendLengthPrefixed(encoded, readSpec.provenance().name());

        byte[] bytes = encoded.toString().getBytes(StandardCharsets.UTF_8);
        return MurmurHash3.hash128(bytes, 0, bytes.length, 0, new MurmurHash3.Hash128());
    }

    /**
     * Zero-padded: {@code Long.toHexString} does not pad, so {@code (0x1, 0x23)} and {@code (0x12, 0x3)} would both
     * render {@code "123"} - a rendering collision in the one place the javadoc above argues a collision is a wrong
     * answer.
     */
    static String render(long high, long low) {
        return String.format(Locale.ROOT, "%016x%016x", high, low);
    }

    /** Length-prefixed so no user-controlled value can forge a field boundary. */
    private static void appendLengthPrefixed(StringBuilder out, String value) {
        out.append(value.length()).append(':').append(value);
    }
}
