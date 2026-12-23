/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.cache;

import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.unit.MemorySizeValue;
import org.elasticsearch.common.util.FeatureFlag;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.StripeColumnScope;

import java.util.Iterator;
import java.util.List;
import java.util.Map;

/**
 * Cluster settings for ESQL external source caching.
 * Everything here is restart-only (NodeScope) except the enabled flag, which is dynamic and wired to a
 * live consumer in {@code EsqlPlugin.createComponents}. A setting must not be declared Dynamic unless a
 * {@code ClusterSettings.addSettingsUpdateConsumer} actually observes updates — a Dynamic flag without a
 * consumer accepts runtime updates and silently ignores them.
 */
public final class ExternalSourceCacheSettings {

    private ExternalSourceCacheSettings() {}

    /**
     * Deprecated former key for {@link #CACHE_SIZE}, from before the external-dataset settings were unified
     * under {@code esql.external.*}. It shipped in released versions, so it stays registered — a node
     * carrying it in {@code elasticsearch.yml} would otherwise fail startup on an unregistered setting. It
     * emits a deprecation warning when set and is the fallback {@link #CACHE_SIZE} resolves through.
     */
    public static final Setting<ByteSizeValue> CACHE_SIZE_OLD = Setting.memorySizeSetting(
        "esql.source.cache.size",
        "0.5%",
        Setting.Property.DeprecatedWarning,
        Setting.Property.NodeScope
    );

    public static final Setting<ByteSizeValue> CACHE_SIZE = Setting.memorySizeSetting(
        "esql.external.cache.size",
        CACHE_SIZE_OLD,
        Setting.Property.NodeScope
    );

    /**
     * Deprecated former key for {@link #CACHE_ENABLED} — see {@link #CACHE_SIZE_OLD} for why it stays
     * registered. Deliberately NOT Dynamic: no consumer observes this key (the live consumer in
     * {@code EsqlPlugin.createComponents} is wired to {@link #CACHE_ENABLED}), so a dynamic update through
     * it is rejected with a clear error, pointing the operator at the new key, instead of being silently
     * ignored. Set in {@code elasticsearch.yml}, it still takes effect through the fallback resolution.
     */
    public static final Setting<Boolean> CACHE_ENABLED_OLD = Setting.boolSetting(
        "esql.source.cache.enabled",
        true,
        Setting.Property.DeprecatedWarning,
        Setting.Property.NodeScope
    );

    /**
     * Whether this node serves reads from the external-source cache. With it off, a read planned while it is off
     * neither reads the cache nor collects statistics for it in the formats that harvest them, and planning pays
     * more: the schema and file-metadata loaders run on every resolve, not only on a miss. A scan already
     * running keeps the scope it was built with, so turning this off does not stop its collection.
     * <p>
     * Off also clears the cache, so switching it back on leaves the node cold. Node-scoped, so a node left off
     * harvests nothing and the coordinator never warms for its files. The Parquet and ORC footer caches are
     * separate, with their own budgets: this setting neither clears nor bypasses them.
     */
    public static final Setting<Boolean> CACHE_ENABLED = Setting.boolSetting(
        "esql.external.cache.enabled",
        CACHE_ENABLED_OLD,
        Setting.Property.Dynamic,
        Setting.Property.NodeScope
    );

    /**
     * Deprecated no-op. The schema (per-file) and dataset-aggregate caches are invalidated by identity
     * (mtime / file-set fingerprint in the key) and bounded by CACHE_SIZE + LRU, with {@link #SCHEMA_TTL}
     * bounding the schema store and {@link #LISTING_TTL} the aggregate — see {@link ExternalSourceCacheService}. This setting formerly
     * capped the schema cache with a hard TTL; it is retained, registered, and ignored so a node that carries
     * it in {@code elasticsearch.yml} from
     * an earlier version still starts (removing a released node setting would fail startup). It is wired to
     * nothing and emits a deprecation warning when set.
     */
    public static final Setting<TimeValue> SCHEMA_TTL_OLD = Setting.positiveTimeSetting(
        "esql.source.cache.schema.ttl",
        TimeValue.timeValueMinutes(5),
        Setting.Property.DeprecatedWarning,
        Setting.Property.NodeScope
    );

    /**
     * Deprecated former key for {@link #LISTING_TTL} — see {@link #CACHE_SIZE_OLD} for why it stays
     * registered.
     */
    public static final Setting<TimeValue> LISTING_TTL_OLD = Setting.positiveTimeSetting(
        "esql.source.cache.listing.ttl",
        TimeValue.timeValueMinutes(5),
        Setting.Property.DeprecatedWarning,
        Setting.Property.NodeScope
    );

    // This is the only time-based REFRESH: the listing discovers file identity and has no per-file key to
    // invalidate on. The schema and dataset-aggregate caches invalidate by identity, and a clock bounds how long
    // each may serve -- SCHEMA_TTL the schema store, this one the aggregate -- which is a different question
    // from whether their inputs moved.
    // Default is five minutes after write (the deprecated key's default; this key falls back to it). A file
    // added or removed becomes visible on the next query once that elapses. Lower the setting for faster
    // visibility. Re-lists stay query-triggered. A file's length and mtime are cached under this same clock, so
    // this is also how long a single-file resolve can answer without asking the store anything.
    public static final Setting<TimeValue> LISTING_TTL = Setting.positiveTimeSetting(
        "esql.external.cache.listing.ttl",
        LISTING_TTL_OLD,
        TimeValue.timeValueMillis(0),
        Setting.Property.NodeScope
    );

    /**
     * How long a schema inferred from a file may be served before it is derived again. An upper bound on reuse,
     * not a freshness bound — the identity keys already miss when a file moves. A statistic measured from the
     * file is addressed separately and has no clock, so it is reused while its entry is held. {@code 0} is
     * unbounded. Unlike {@link #LISTING_TTL} it does not inherit its deprecated {@code esql.source.cache.*}
     * counterpart, which shipped documented as ignored.
     */
    public static final Setting<TimeValue> SCHEMA_TTL = Setting.timeSetting(
        "esql.external.cache.schema.ttl",
        TimeValue.timeValueMinutes(20),
        TimeValue.timeValueMillis(0),
        Setting.Property.NodeScope
    );

    /**
     * Canonical stripe size for row-format external-source statistics, in file/decompressed-stream
     * bytes. A stripe is a pure ADDRESSING grid over file content: the reader attributes each record to
     * stripe {@code floor(recordStartOffset / B)} as it parses, and stats are captured, deduplicated,
     * and cached per stripe (see {@code ExternalSourceCacheService}). It is orthogonal to partitioning
     * — chunk dispatch, macro-splits, and parallelism are unaffected; the grid only determines which
     * stripe a record's stats land in. The value participates in stripe identity, so it is restart-only
     * and cluster-uniform: changing it simply makes previously cached stripe entries unmatchable (a
     * clean invalidation, never a mixed grid).
     * <p>
     * Default 8 MB, derived (not arbitrary) from the ClickBench text-format file-size distribution
     * against the schema-cache budget: a representative ~1.8 GB shard yields ~231 stripes (ample
     * pruning resolution), and a 500-hot-file working set consumes ~11 MB. That was 42% of the ~26 MB
     * schema budget on a 32 GB heap when stripe state rode the schema record; it is charged to the
     * statistics slice now. Smaller grids (≤1 MB) overflow the budget on realistic working sets;
     * larger grids (≥32 MB) coarsen a representative shard to &lt;60 stripes, blunting per-stripe min/max
     * pruning. 8 MB is the knee.
     */
    public static final Setting<ByteSizeValue> STRIPE_SIZE = Setting.byteSizeSetting(
        "esql.external.cache.stripe.size",
        ByteSizeValue.ofMb(8),
        ByteSizeValue.ofKb(64),
        ByteSizeValue.ofGb(1),
        Setting.Property.NodeScope
    );

    /**
     * How much per-stripe statistics a row-format external read harvests while it scans. Orthogonal to
     * {@link #STRIPE_SIZE}: the grid size decides which stripe a record lands in, this scope decides what
     * is summarised per stripe. Modes ({@link StripeColumnScope}):
     * <ul>
     *   <li>{@code none} — harvest nothing; a warm aggregate always re-scans.</li>
     *   <li>{@code count} — per-stripe row count only (no per-column min/max/null). Enough to serve a warm
     *       {@code COUNT(*)}.</li>
     *   <li>{@code projected} — row count plus min/max/null for the query's projected columns. The default.</li>
     *   <li>{@code all} — row count plus min/max/null for every column in the file's schema (the reader
     *       materialises the unprojected columns for the stats pass).</li>
     * </ul>
     * Row count is harvested in {@code count}, {@code projected}, and {@code all} — everything except
     * {@code none}. This is what lets a {@code COUNT(*)} read (zero projected columns) still record each
     * stripe's row count.
     * <p>
     * Unlike {@link #STRIPE_SIZE}, this does NOT participate in stripe identity — it only changes how much
     * a fresh scan harvests, never which stripe a record belongs to — so it COULD safely become dynamic.
     * It is restart-only today because its one consumer ({@code FileSourceFactory}) reads it from the
     * node's startup {@code Settings}; declaring it Dynamic without a live settings consumer would accept
     * a runtime update and silently never observe it.
     */
    public static final Setting<StripeColumnScope> STRIPE_COLUMNS = Setting.enumSetting(
        StripeColumnScope.class,
        "esql.external.cache.stripe.columns",
        StripeColumnScope.PROJECTED,
        Setting.Property.NodeScope
    );

    /**
     * The widest text extremum a CSV, TSV or NDJSON read publishes, in bytes. A wider one is withheld: the
     * column keeps its counts and {@code MIN}/{@code MAX} over it scans.
     * <p>
     * Not part of stripe identity, so changing it invalidates no cached entry; what changes is what later
     * reads publish. Restart-only for the reason
     * {@link #STRIPE_COLUMNS} is: its consumer reads it from the node's startup {@code Settings}.
     */
    public static final Setting<ByteSizeValue> STATS_MAX_EXTREMUM_SIZE = Setting.byteSizeSetting(
        "esql.external.cache.stats.max_extremum_size",
        ByteSizeValue.ofBytes(FormatReadContext.DEFAULT_MAX_EXTREMUM_BYTES),
        ByteSizeValue.ZERO,
        ByteSizeValue.ofMb(1),
        Setting.Property.NodeScope
    );

    /**
     * Rejects a non-positive footer cache budget at settings-parse time. Both footer caches are
     * built lazily, when a format reader is first constructed, so without this the node would
     * accept {@code 0b}/{@code 0%} at startup and only fail on the first Parquet or ORC query.
     */
    private static final Setting.Validator<ByteSizeValue> FOOTER_CACHE_BUDGET_VALIDATOR = value -> {
        if (value.getBytes() <= 0) {
            throw new IllegalArgumentException("footer cache budget must be greater than 0, got [" + value + "]");
        }
    };

    /**
     * Byte budget for a columnar format reader's footer-byte cache ({@link FooterByteCache}): raw
     * footer/tail bytes reused across the resolution, split-discovery, and execution phases of a
     * query, and across back-to-back queries within {@link #FOOTER_CACHE_TTL}. The budget is per
     * reader instance (the Parquet and ORC readers each own one cache), so the node-wide worst
     * case is twice this value; absolute values are accepted.
     * <p>
     * This is a <em>working-set</em> LRU, not a function of
     * {@link org.elasticsearch.xpack.esql.datasources.ExternalSourceSettings#MAX_DISCOVERED_FILES}
     * (heap-derived default, up to 10M allowed). The
     * weigher is {@code byte[].length} only — a few KiB of uncounted object overhead per entry at
     * capacity is fine; do not size this so the cache would admit on the order of a million
     * entries. 0.5% of an 8 GB heap is ~41 MiB, enough for a typical working set of tiny-file
     * tails (~8k × 5 KiB) without growing the budget with the file cap. Keep the default at 0.5%.
     * <p>
     * Note that only files too large to be fetched whole reach this cache via the 4 MiB adapter
     * window. Parquet's 64 KiB footer prefetch {@code put}s {@code min(64KiB, fileLength)}, so a
     * tiny file's whole object can live here and serve a later coalesced data read. An adapter
     * whole-file fill is admitted on that same 64 KiB bound, so the data path can put back an
     * entry the prefetch already wrote; a larger one, up to the 4 MiB window, stays out so those
     * bodies cannot displace genuine footers.
     */
    public static final Setting<ByteSizeValue> FOOTER_CACHE_SIZE = new Setting<>(
        "esql.external.cache.footer.size",
        "0.5%",
        s -> MemorySizeValue.parseBytesSizeValueOrHeapRatio(s, "esql.external.cache.footer.size"),
        FOOTER_CACHE_BUDGET_VALIDATOR,
        Setting.Property.NodeScope
    );

    /**
     * Byte budget for a columnar format reader's parsed-footer cache ({@link ParsedFooterCache}):
     * deserialized footer structures (Parquet {@code ParquetMetadata}, ORC {@code OrcTail}),
     * weighed by a per-format structural estimate. Like {@link #FOOTER_CACHE_SIZE} the budget is
     * per reader instance, so the byte cache and the parsed cache together can hold twice this value.
     * Parquet also keeps a derived split-range cache of the same budget, which makes three.
     * <p>
     * A parsed footer costs several times its serialized form and scales with column count rather
     * than file size (at Parquet's estimate a single-row-group file weighs ~13 KiB at 15 columns
     * and ~55 KiB at 100), and files whose writer embeds a schema document in the footer's
     * key-value metadata (Spark, Iceberg and pandas all do) weigh more again. Doubling
     * {@link #FOOTER_CACHE_SIZE}'s ratio does not usually offset that, so for typical schemas this
     * cache holds fewer entries than the byte cache and is the one that evicts first.
     * <p>
     * That ordering is worth having rather than a shortcoming, because it keeps the common failure
     * mode cheap: when a footer is dropped here the raw bytes are often still cached, so the next
     * phase pays a re-parse (CPU) instead of a fresh network round trip. It is a tendency, not a
     * guarantee. Two cases invert it. A file within the footer prefetch is held whole in the byte
     * cache, so an eviction there loses the data pages too, not just a tail to re-read. And a file
     * carrying large per-column
     * statistics can have a serialized footer bigger than the structural estimate charged here.
     * In both, an eviction from this cache does cost a re-read. Deployments running wide schemas
     * over large file sets can raise this to buy back the re-parse; the cost is heap held for as long as
     * the working set keeps being read, and until a later cache operation prunes it once that stops.
     */
    public static final Setting<ByteSizeValue> FOOTER_PARSED_CACHE_SIZE = new Setting<>(
        "esql.external.cache.footer.parsed.size",
        "1%",
        s -> MemorySizeValue.parseBytesSizeValueOrHeapRatio(s, "esql.external.cache.footer.parsed.size"),
        FOOTER_CACHE_BUDGET_VALIDATOR,
        Setting.Property.NodeScope
    );

    /**
     * Expire-after-access TTL shared by both footer caches. It bounds how long an entry nobody is reading
     * stays eligible: a footer read at least once per interval keeps being served, and one that stops being
     * read becomes a miss an interval later. Expiry is lazy — {@link org.elasticsearch.common.cache.Cache}
     * reclaims an expired entry when a later operation prunes the LRU rather than on a timer — so on an idle
     * node the heap stays held until something touches the cache. Both caches take the same value, but they
     * no longer age out together: a reader that answers from the parsed cache does not read bytes, so a
     * parsed entry can be renewed while its bytes go cold.
     * <p>
     * It bounds memory, not staleness. The footer key carries the object's version (see {@link FooterByteCache}),
     * so a rewritten object is read through its new version, and its footer parsed afresh, whatever the TTL. Both
     * caches also carry a write cap of {@link FooterByteCache#WRITE_CAP_MULTIPLIER} times this TTL, so an entry that
     * keeps being read is still released at most {@code WRITE_CAP_MULTIPLIER × TTL} after it was written.
     * <p>
     * A query whose phases span a rewrite of a versioned object does not mix footers either: each phase reads the
     * version the listing pinned, and a read of the rewritten object fails with the object-changed error. An object
     * without a version is not footer-cached, so each phase reads it from storage.
     */
    public static final Setting<TimeValue> FOOTER_CACHE_TTL = Setting.positiveTimeSetting(
        "esql.external.cache.footer.ttl",
        TimeValue.timeValueMinutes(5),
        Setting.Property.NodeScope
    );

    /**
     * Kill switch for coalescing concurrent {@link ParsedFooterCache#getOrLoadAsync} loads. When
     * true (the default), concurrent queries over the same columnar file share one footer GET/parse.
     * Restart-only: the parsed-footer cache is built from node settings when the format reader is
     * first constructed. The raw {@link FooterByteCache} is unaffected.
     */
    public static final Setting<Boolean> FOOTER_COALESCE = Setting.boolSetting(
        "esql.external.cache.footer.coalesce",
        true,
        Setting.Property.NodeScope
    );

    /**
     * Tail prefetch size used to size internal warming byte budgets against {@link #WARMING_MAX_REQUESTS}.
     */
    public static final long FOOTER_TAIL_PREFETCH_BYTES = 64L * 1024L;

    /**
     * Feature flag gating background external dataset cache warming (snapshot-on, release-off).
     */
    public static final FeatureFlag WARMING_FEATURE_FLAG = new FeatureFlag("esql_external_cache_warming");

    /**
     * Enables background warming of external dataset listings, schemas, and columnar footers on
     * startup, first query use, and refreshed listings.
     */
    public static final Setting<Boolean> WARMING_ENABLED = Setting.boolSetting(
        "esql.external.cache.warming.enabled",
        false,
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    /**
     * Optional periodic polling interval for checking active recently-used datasets once their
     * listing TTL has elapsed ({@code 0s} disables polling).
     */
    public static final Setting<TimeValue> WARMING_POLL_INTERVAL = Setting.timeSetting(
        "esql.external.cache.warming.poll_interval",
        TimeValue.ZERO,
        TimeValue.ZERO,
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    /**
     * Maximum number of newest versioned files per dataset whose footers are warmed in one pass.
     */
    public static final Setting<Integer> WARMING_MAX_FILES_PER_DATASET = Setting.intSetting(
        "esql.external.cache.warming.max_files_per_dataset",
        128,
        1,
        10_000,
        Setting.Property.NodeScope
    );

    /**
     * Maximum number of storage requests a warming pass may issue before stopping.
     */
    public static final Setting<Integer> WARMING_MAX_REQUESTS = Setting.intSetting(
        "esql.external.cache.warming.max_requests",
        500,
        1,
        100_000,
        Setting.Property.NodeScope
    );

    /**
     * Enables the node-local SSD/disk {@link DiskSlabByteCache} backing {@link ExternalByteCache}
     * under {@code <data>/esql-cache}. When enabled with a positive {@link #DISK_CACHE_MAX_SIZE},
     * raw footer bytes are delegated off-heap so zero raw bytes are admitted to JVM heap.
     */
    public static final Setting<Boolean> DISK_CACHE_ENABLED = Setting.boolSetting(
        "esql.external.cache.disk.enabled",
        false,
        Setting.Property.NodeScope
    );

    /**
     * Maximum disk budget for {@link DiskSlabByteCache} under {@code <data>/esql-cache}
     * ({@code 0b} disables disk caching even if {@link #DISK_CACHE_ENABLED} is {@code true}).
     */
    public static final Setting<ByteSizeValue> DISK_CACHE_MAX_SIZE = Setting.byteSizeSetting(
        "esql.external.cache.disk.max_size",
        ByteSizeValue.ZERO,
        ByteSizeValue.ZERO,
        ByteSizeValue.ofTb(16),
        Setting.Property.NodeScope
    );

    /**
     * Whether {@link DiskSlabByteCache} also caches immutable, versioned remote range reads via
     * {@link CachingStorageProvider}. Disabling allows footers-only benchmarking on the same binary.
     */
    public static final Setting<Boolean> DISK_CACHE_RANGE_READS_ENABLED = Setting.boolSetting(
        "esql.external.cache.disk.range_reads.enabled",
        true,
        Setting.Property.NodeScope
    );

    /**
     * Admission policy for {@link DiskSlabByteCache.Kind#DATA} range reads: {@code "second_touch"}
     * (default, gated by the 256 KiB rotating Bloom doorkeeper) or {@code "always"}.
     */
    public static final Setting<String> DISK_CACHE_DATA_ADMISSION = Setting.simpleString(
        "esql.external.cache.disk.data_admission",
        "second_touch",
        value -> DiskSlabByteCache.DataAdmission.parse(value),
        Setting.Property.NodeScope
    );

    /**
     * Fixed block size for aligned {@link DiskSlabByteCache.Kind#DATA} caching. Must be a power of
     * two in {@code [1mb, 8mb]} (default {@code 2mb}).
     */
    public static final Setting<ByteSizeValue> DISK_CACHE_BLOCK_SIZE = new Setting<>(
        "esql.external.cache.disk.block_size",
        "2mb",
        raw -> DiskSlabByteCache.parseBlockSize(raw, "esql.external.cache.disk.block_size"),
        Setting.Property.NodeScope
    );

    /**
     * Maximum interior cached-hole byte length bridged into a single backing-store range GET on a
     * partial block hit ({@code 0b} disables bridging). Must be strictly less than
     * {@link #DISK_CACHE_BLOCK_SIZE}.
     */
    public static final Setting<ByteSizeValue> DISK_CACHE_MAX_CACHED_HOLE_SIZE = new Setting<>(
        "esql.external.cache.disk.max_cached_hole_size",
        "1mb",
        raw -> Setting.parseByteSize(
            raw,
            ByteSizeValue.ZERO,
            ByteSizeValue.ofBytes(DiskSlabByteCache.MAX_BLOCK_SIZE_BYTES),
            "esql.external.cache.disk.max_cached_hole_size"
        ),
        new Setting.Validator<>() {
            @Override
            public void validate(ByteSizeValue value) {}

            @Override
            public void validate(ByteSizeValue value, Map<Setting<?>, Object> settings) {
                ByteSizeValue blockSize = (ByteSizeValue) settings.get(DISK_CACHE_BLOCK_SIZE);
                if (blockSize != null && value.getBytes() >= blockSize.getBytes()) {
                    throw new IllegalArgumentException(
                        "esql.external.cache.disk.max_cached_hole_size ["
                            + value.getStringRep()
                            + "] must be strictly less than esql.external.cache.disk.block_size ["
                            + blockSize.getStringRep()
                            + "]"
                    );
                }
            }

            @Override
            public Iterator<Setting<?>> settings() {
                return List.<Setting<?>>of(DISK_CACHE_BLOCK_SIZE).iterator();
            }
        },
        Setting.Property.NodeScope
    );

    public static List<Setting<?>> settings() {
        return List.of(
            CACHE_SIZE,
            CACHE_SIZE_OLD,
            CACHE_ENABLED,
            CACHE_ENABLED_OLD,
            SCHEMA_TTL,
            SCHEMA_TTL_OLD,
            LISTING_TTL,
            LISTING_TTL_OLD,
            STRIPE_SIZE,
            STRIPE_COLUMNS,
            STATS_MAX_EXTREMUM_SIZE,
            FOOTER_CACHE_SIZE,
            FOOTER_PARSED_CACHE_SIZE,
            FOOTER_CACHE_TTL,
            FOOTER_COALESCE,
            WARMING_ENABLED,
            WARMING_POLL_INTERVAL,
            WARMING_MAX_FILES_PER_DATASET,
            WARMING_MAX_REQUESTS,
            DISK_CACHE_ENABLED,
            DISK_CACHE_MAX_SIZE,
            DISK_CACHE_RANGE_READS_ENABLED,
            DISK_CACHE_DATA_ADMISSION,
            DISK_CACHE_BLOCK_SIZE,
            DISK_CACHE_MAX_CACHED_HOLE_SIZE
        );
    }
}
