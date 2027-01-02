/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.apache.logging.log4j.Level;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.compute.operator.ThreadCpuTimer;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.MockLog;
import org.elasticsearch.test.junit.annotations.TestLogging;
import org.elasticsearch.xpack.esql.action.PlanningCpuTracker;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.ExternalMetadataAttribute;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.predicate.regex.WildcardPattern;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.glob.DiscoveredFilesLimitException;
import org.elasticsearch.xpack.esql.datasources.glob.ExclusionConfig;
import org.elasticsearch.xpack.esql.datasources.glob.FileOrderConfig;
import org.elasticsearch.xpack.esql.datasources.glob.FolderRangePredicate;
import org.elasticsearch.xpack.esql.datasources.glob.GlobExpander;
import org.elasticsearch.xpack.esql.datasources.glob.ListedObjectsLimitException;
import org.elasticsearch.xpack.esql.datasources.glob.ListingExtents;
import org.elasticsearch.xpack.esql.datasources.glob.ListingWalkHarness;
import org.elasticsearch.xpack.esql.datasources.glob.PlanningMemory;
import org.elasticsearch.xpack.esql.datasources.spi.AbstractTestStorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalException.Condition;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalUnavailableException;
import org.elasticsearch.xpack.esql.datasources.spi.FileList;
import org.elasticsearch.xpack.esql.datasources.spi.StorageChildren;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProvider;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.Contains;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.StartsWith;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.regex.WildcardLike;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.NoSuchFileException;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.hasItems;
import static org.hamcrest.Matchers.lessThan;
import static org.hamcrest.Matchers.lessThanOrEqualTo;
import static org.hamcrest.Matchers.not;

public class GlobExpanderTests extends ESTestCase {

    /** No partition settings: the default, which resolves to AUTO and behaves as Hive detection did. */
    private static final Map<String, Object> HIVE_ON = Map.of();

    /** Detection disabled via the canonical setting. */
    private static final Map<String, Object> HIVE_OFF = Map.of(PartitionConfig.CONFIG_PARTITIONING_DETECTION, "none");

    /** Two bare {@code *} directory levels: matches {@link #wideHiveTree}'s {@code year=/month=} files, naming neither key. */
    private static final String BARE_STAR_GLOB = "s3://bucket/data/*/*/*.parquet";

    private static final Map<String, Object> TEMPLATE_YEAR = Map.of(
        PartitionConfig.CONFIG_PARTITIONING_DETECTION,
        "template",
        PartitionConfig.CONFIG_PARTITIONING_PATH,
        "{year}"
    );
    private static final String AWS_LOGS_TEMPLATE = "AWSLogs/{account}/vpcflowlogs/{region}/{year}/{month}/{day}";
    private static final String AWS_LOGS_GLOB = "s3://bucket/AWSLogs/*/vpcflowlogs/*/*/*/*/*.log.gz";

    /** Detection disabled, and every exclusion off. Directory placeholder keys are still skipped regardless. */
    private static final Map<String, Object> NO_EXCLUSION = Map.of(
        PartitionConfig.CONFIG_PARTITIONING_DETECTION,
        "none",
        ExclusionConfig.CONFIG_FILE_EXCLUSIONS,
        List.of()
    );

    /** The settings map a PartitionConfig-shaped test intent resolves from. */
    private static Map<String, Object> configMapOf(PartitionConfig config) {
        Map<String, Object> settings = new HashMap<>();
        settings.put(PartitionConfig.CONFIG_PARTITIONING_DETECTION, config.strategy().name().toLowerCase(Locale.ROOT));
        if (config.pathTemplate() != null) {
            settings.put(PartitionConfig.CONFIG_PARTITIONING_PATH, config.pathTemplate());
        }
        return settings;
    }

    private static Map<String, Object> ffw(Object... kv) {
        Map<String, Object> settings = new HashMap<>();
        settings.put("schema_resolution", "first_file_wins");
        for (int i = 0; i < kv.length; i += 2) {
            settings.put((String) kv[i], kv[i + 1]);
        }
        return settings;
    }

    private static StubProvider literalProvider(String... paths) {
        StubProvider provider = new StubProvider(List.of());
        for (String path : paths) {
            provider.existingPaths.add(path);
        }
        return provider;
    }

    /** Literal {@code my_schema.parquet} plus a recursive events glob listing. Schema sits outside the glob prefix. */
    private static StubProvider schemaFileAndEventsProvider() {
        StubProvider provider = new StubProvider(
            List.of(entry("s3://bucket/events/2024/a.parquet", 100), entry("s3://bucket/events/2024/z.parquet", 200))
        );
        provider.existingPaths.add("s3://bucket/my_schema.parquet");
        return provider;
    }

    // -- isMultiFile --

    public void testIsMultiFileWithGlob() {
        assertTrue(GlobExpander.isMultiFile("s3://bucket/*.parquet"));
        assertTrue(GlobExpander.isMultiFile("s3://bucket/data?.csv"));
        assertTrue(GlobExpander.isMultiFile("s3://bucket/{a,b}.parquet"));
        assertTrue(GlobExpander.isMultiFile("s3://bucket/[abc].parquet"));
    }

    public void testIsMultiFileWithComma() {
        assertTrue(GlobExpander.isMultiFile("s3://bucket/a.parquet,s3://bucket/b.parquet"));
    }

    public void testIsMultiFileLiteral() {
        assertFalse(GlobExpander.isMultiFile("s3://bucket/data.parquet"));
        assertFalse(GlobExpander.isMultiFile(null));
    }

    /**
     * RFC 3986 §3.2.2 requires brackets around IPv6 host literals in URL authorities:
     *   http://[::1]:8080/path        s3://[fe80::1]/bucket/file.parquet
     * An IPv6 URL with no glob metacharacters in the PATH is a single concrete URL,
     * not a glob pattern.
     */
    public void testIsMultiFileIpv6HostIsNotAGlobPattern() {
        assertFalse(GlobExpander.isMultiFile("http://[::1]:8080/logs/data.parquet"));
        assertFalse(GlobExpander.isMultiFile("s3://[fe80::1]/bucket/hits.parquet"));
    }

    /**
     * When a real glob IS in the path, the URL is a glob pattern — but the IPv6 authority
     * brackets must not themselves count as glob characters. Only the path component is
     * inspected for glob metacharacters.
     */
    public void testIsMultiFileIpv6HostWithGlobInPath() {
        assertTrue(GlobExpander.isMultiFile("http://[::1]/logs/2026-*/data.parquet"));
    }

    /**
     * Presigned URLs carry a query string whose '?' is a URL structural delimiter, not a glob
     * metacharacter. An HTTP(S) URL must never be reclassified as a multi-file glob because of it.
     */
    public void testHttpQueryStringIsNotAGlob() {
        assertFalse(GlobExpander.isMultiFile("https://host/data.csv?v=1.2"));
        assertFalse(GlobExpander.isMultiFile("https://host/data.csv?X-Goog-Signature=abc"));
        assertFalse(GlobExpander.isMultiFile("https://host/data.csv#frag"));
        assertFalse(GlobExpander.isMultiFile("http://host/data.parquet?X-Amz-Signature=xyz"));
        // Other glob metacharacters in query strings must also be safe after the strip.
        assertFalse(GlobExpander.isMultiFile("https://host/data.csv?filter=*.csv"));
        assertFalse(GlobExpander.isMultiFile("https://host/data.csv?x={a,b}"));
        assertFalse(GlobExpander.isMultiFile("https://host/data.csv?x=[1-3]"));
    }

    public void testHttpQueryStringCommaIsNotAListSeparator() {
        // A comma inside an HTTP query string (e.g. ?fields=a,b) must not split the URL into a comma list.
        assertFalse(GlobExpander.isMultiFile("https://host/data.csv?fields=a,b"));
        assertFalse(GlobExpander.isMultiFile("http://host/data.parquet?x=a,b,c"));
    }

    // -- expandGlob --

    public void testExpandGlobLiteralReturnsUnresolved() throws IOException {
        StubProvider provider = new StubProvider(List.of());
        FileList result = GlobExpander.expandGlob("s3://bucket/data.parquet", provider);
        assertFalse(result.isResolved());
    }

    public void testExpandGlobMatchesFiles() throws IOException {
        List<StorageEntry> listing = List.of(
            entry("s3://bucket/data/file1.parquet", 100),
            entry("s3://bucket/data/file2.parquet", 200),
            entry("s3://bucket/data/file3.csv", 50)
        );
        StubProvider provider = new StubProvider(listing);

        FileList result = GlobExpander.expandGlob("s3://bucket/data/*.parquet", provider);
        assertTrue(result.isResolved());
        assertEquals(2, result.fileCount());
        assertEquals("s3://bucket/data/file1.parquet", result.path(0).toString());
        assertEquals("s3://bucket/data/file2.parquet", result.path(1).toString());
    }

    public void testExpandGlobNoMatchReturnsEmpty() throws IOException {
        List<StorageEntry> listing = List.of(entry("s3://bucket/data/file.csv", 50));
        StubProvider provider = new StubProvider(listing);

        FileList result = GlobExpander.expandGlob("s3://bucket/data/*.parquet", provider);
        assertTrue(result.isEmpty());
    }

    public void testExpandGlobPreservesPattern() throws IOException {
        List<StorageEntry> listing = List.of(entry("s3://bucket/data/f.parquet", 10));
        StubProvider provider = new StubProvider(listing);

        FileList result = GlobExpander.expandGlob("s3://bucket/data/*.parquet", provider);
        assertEquals("s3://bucket/data/*.parquet", result.originalPattern());
    }

    /**
     * When an EXTERNAL URL has an IPv6 host and a glob in the path, the authority brackets
     * must be passed through unchanged and must not be treated as a glob character class.
     * The glob expansion must match only on the path component.
     */
    public void testExpandGlobIpv6HostWithGlobInPath() throws IOException {
        List<StorageEntry> listing = List.of(
            entry("http://[::1]/logs/2026-05/data.parquet", 100),
            entry("http://[::1]/logs/2026-06/data.parquet", 200)
        );
        StubProvider provider = new StubProvider(listing);

        FileList result = GlobExpander.expandGlob("http://[::1]/logs/2026-*/data.parquet", provider);
        assertTrue(result.isResolved());
        assertEquals(2, result.fileCount());
        assertEquals("http://[::1]/logs/2026-05/data.parquet", result.path(0).toString());
        assertEquals("http://[::1]/logs/2026-06/data.parquet", result.path(1).toString());
    }

    // -- non-data object exclusion --

    /**
     * A Spark _SUCCESS marker at the same prefix level must not appear in the expansion result.
     * Hidden-file convention: objects whose name begins with '_' are excluded.
     */
    public void testExpandGlobExcludesUnderscorePrefixedMarker() throws IOException {
        List<StorageEntry> listing = List.of(
            entry("s3://bucket/data/_SUCCESS", 0),
            entry("s3://bucket/data/file1.parquet", 100),
            entry("s3://bucket/data/file2.parquet", 200)
        );
        StubProvider provider = new StubProvider(listing);

        FileList result = GlobExpander.expandGlob("s3://bucket/data/*", provider);
        assertTrue(result.isResolved());
        assertEquals(2, result.fileCount());
        assertEquals("s3://bucket/data/file1.parquet", result.path(0).toString());
        assertEquals("s3://bucket/data/file2.parquet", result.path(1).toString());

        assertEquals("the exclusion is logged, not carried on a listing with files", List.of(), result.listingWarnings());
    }

    /**
     * A .crc sidecar file must not appear in the expansion result.
     * Hidden-file convention: objects whose name begins with '.' are excluded.
     */
    public void testExpandGlobExcludesDotPrefixedSidecar() throws IOException {
        List<StorageEntry> listing = List.of(
            entry("s3://bucket/data/.part-r-00001.parquet.crc", 10),
            entry("s3://bucket/data/file1.parquet", 100)
        );
        StubProvider provider = new StubProvider(listing);

        FileList result = GlobExpander.expandGlob("s3://bucket/data/*", provider);
        assertTrue(result.isResolved());
        assertEquals(1, result.fileCount());
        assertEquals("s3://bucket/data/file1.parquet", result.path(0).toString());

        assertEquals("the exclusion is logged, not carried on a listing with files", List.of(), result.listingWarnings());
    }

    /**
     * A _metadata file must not appear in the expansion result.
     * Hidden-file convention: objects whose name begins with '_' are excluded.
     */
    public void testExpandGlobExcludesMetadataFile() throws IOException {
        List<StorageEntry> listing = List.of(entry("s3://bucket/data/_metadata", 512), entry("s3://bucket/data/file1.parquet", 100));
        StubProvider provider = new StubProvider(listing);

        FileList result = GlobExpander.expandGlob("s3://bucket/data/*", provider);
        assertTrue(result.isResolved());
        assertEquals(1, result.fileCount());
        assertEquals("s3://bucket/data/file1.parquet", result.path(0).toString());

        assertEquals("the exclusion is logged, not carried on a listing with files", List.of(), result.listingWarnings());
    }

    /**
     * A zero-byte directory placeholder key (ending in '/') must not appear in the expansion result.
     * Object stores create these when the S3 console creates a "folder".
     */
    @SuppressWarnings("RegexpMultiline")
    public void testExpandGlobExcludesZeroByteDirectoryPlaceholder() throws IOException {
        List<StorageEntry> listing = List.of(entry("s3://bucket/data/subdir/", 0), entry("s3://bucket/data/subdir/file.parquet", 100));
        StubProvider provider = new StubProvider(listing);

        FileList result = GlobExpander.expandGlob("s3://bucket/data/**", provider, null, HIVE_OFF);
        assertTrue(result.isResolved());
        assertEquals(1, result.fileCount());
        assertEquals("s3://bucket/data/subdir/file.parquet", result.path(0).toString());
    }

    /**
     * The placeholder for the listing prefix ITSELF. Listing `s3://bucket/data/*` returns the console-created
     * folder marker `s3://bucket/data/`, whose path relative to the prefix is the EMPTY string — it does not end
     * in a slash, and a `*` glob matches empty, so it survived both the placeholder skip and the name filter and
     * reached the reader, failing the query on an object the user never referenced.
     *
     * <p>The nested case ({@code data/subdir/}) was already covered; only the self-referential one was not.
     */
    public void testExpandGlobExcludesThePlaceholderForTheListingPrefixItself() throws IOException {
        List<StorageEntry> listing = List.of(entry("s3://bucket/data/", 0), entry("s3://bucket/data/part1.csv", 42));
        StubProvider provider = new StubProvider(listing);

        FileList result = GlobExpander.expandGlob("s3://bucket/data/*", provider, null, HIVE_OFF);
        assertTrue(result.isResolved());
        assertEquals("the prefix's own folder marker must not reach the reader", 1, result.fileCount());
        assertEquals("s3://bucket/data/part1.csv", result.path(0).toString());
    }

    /**
     * A Delta transaction log sits in a directory holding real data files, so no file-name rule can reach it. The default names the
     * directory instead, which covers the junk without the wildcard-over-directories shape that would also
     * swallow partition directories.
     */
    public void testDeltaLogContentIsExcludedByDefault() throws IOException {
        List<StorageEntry> listing = List.of(
            entry("s3://bucket/data/_delta_log/00000000000000000001.json", 100),
            entry("s3://bucket/data/file1.parquet", 200)
        );

        FileList result = GlobExpander.expandGlob("s3://bucket/data/**", new StubProvider(listing), null, HIVE_OFF);
        assertEquals("only the data file survives", 1, result.fileCount());
        assertEquals("s3://bucket/data/file1.parquet", result.path(0).toString());

        assertEquals("the exclusion is logged, not carried on a listing with files", List.of(), result.listingWarnings());
    }

    /**
     * A failed job's leftovers sits in a directory holding real data files, so no file-name rule can reach it. The default names the
     * directory instead, which covers the junk without the wildcard-over-directories shape that would also
     * swallow partition directories.
     */
    public void testTemporaryDirContentIsExcludedByDefault() throws IOException {
        List<StorageEntry> listing = List.of(
            entry("s3://bucket/data/_temporary/task_0/part.parquet", 100),
            entry("s3://bucket/data/file1.parquet", 200)
        );

        FileList result = GlobExpander.expandGlob("s3://bucket/data/**", new StubProvider(listing), null, HIVE_OFF);
        assertEquals("only the data file survives", 1, result.fileCount());
        assertEquals("s3://bucket/data/file1.parquet", result.path(0).toString());

        assertEquals("the exclusion is logged, not carried on a listing with files", List.of(), result.listingWarnings());
    }

    /**
     * Mixed non-data objects (_SUCCESS marker, .crc sidecars, zero-byte placeholder) alongside real
     * Parquet data files: only the data files must be returned, exactly as Hive/Spark/Trino behave
     * on the same prefix.
     */
    public void testExpandGlobExcludesAllNonDataObjectsFromCleanPrefix() throws IOException {
        List<StorageEntry> listing = List.of(
            entry("s3://bucket/data/_SUCCESS", 0),
            entry("s3://bucket/data/.part-r-00001.parquet.crc", 4),
            entry("s3://bucket/data/file1.parquet", 1000),
            entry("s3://bucket/data/file2.parquet", 2000)
        );
        StubProvider provider = new StubProvider(listing);

        FileList result = GlobExpander.expandGlob("s3://bucket/data/*", provider);
        assertTrue(result.isResolved());
        assertEquals(2, result.fileCount());
        assertEquals("s3://bucket/data/file1.parquet", result.path(0).toString());
        assertEquals("s3://bucket/data/file2.parquet", result.path(1).toString());

        assertEquals("the exclusion is logged, not carried on a listing with files", List.of(), result.listingWarnings());
    }

    /**
     * The brace-only fast path uses {@code exists()} to probe each candidate and applies no exclusion.
     * This is intentional: a brace pattern explicitly names every
     * alternative, so the caller is opting in — the same way a literal path would. This test locks in
     * that design so the asymmetry with wildcard expansion is visible and deliberate.
     */
    public void testBraceOnlyPathDoesNotFilterHiddenNames() throws IOException {
        StubProvider provider = new StubProvider(List.of());
        provider.existingPaths.add("s3://bucket/data/_SUCCESS");
        provider.existingPaths.add("s3://bucket/data/file.parquet");

        FileList result = GlobExpander.expandGlob("s3://bucket/data/{_SUCCESS,file.parquet}", provider);
        assertTrue(result.isResolved());
        assertEquals("brace-enumerated _SUCCESS must be returned: explicit opt-in, not wildcard discovery", 2, result.fileCount());
    }

    /**
     * A Hive partition directory whose name begins with '_' is NOT a hidden object: the convention exempts a
     * segment carrying a {@code key=value} spelling, so {@code _dept=alpha/} survives while a plain {@code _hidden/}
     * does not. Pinned here through the public expansion path — the predicate-level pin lives with the predicate,
     * but only this test proves the exemption reaches a real listing, which is what a partitioned dataset depends on.
     */
    public void testExpandGlobKeepsUnderscorePrefixedPartitionDirectory() throws IOException {
        List<StorageEntry> listing = List.of(
            entry("s3://bucket/data/_dept=alpha/part1.csv", 100),
            entry("s3://bucket/data/_dept=alpha/_SUCCESS", 0)
        );
        StubProvider provider = new StubProvider(listing);

        FileList result = GlobExpander.expandGlob("s3://bucket/data/**", provider);
        assertTrue(result.isResolved());
        assertEquals("the partition directory survives; only the marker inside it is dropped", 1, result.fileCount());
        assertEquals("s3://bucket/data/_dept=alpha/part1.csv", result.path(0).toString());

        assertEquals("the exclusion is logged, not carried on a listing with files", List.of(), result.listingWarnings());
    }

    /**
     * Exclusion applies to the listing the glob REWRITE produced, not only to an un-hinted one. A hint narrows
     * {@code year=*} to {@code year=2024} before the prefix is listed, and the marker inside that partition must
     * still be dropped — and dropping it must not be mistaken for "the rewrite narrowed to empty", which would
     * fire a second, full listing.
     */
    public void testNonDataExclusionAppliesToTheRewrittenListing() throws IOException {
        Map<String, List<StorageEntry>> tree = Map.of(
            "s3://bucket/logs/year=2024/",
            List.of(entry("s3://bucket/logs/year=2024/_SUCCESS", 0), entry("s3://bucket/logs/year=2024/part-0.parquet", 100))
        );
        PrefixAwareStubProvider provider = new PrefixAwareStubProvider(tree);
        var hints = List.of(hint("year", PartitionFilterHintExtractor.Operator.EQUALS, "2024"));

        FileList result = GlobExpander.expand("s3://bucket/logs/year=*/*", provider, hints, HIVE_ON, MAX, MAX);
        assertTrue(result.isResolved());
        assertEquals("the marker is excluded from the rewritten listing", 1, result.fileCount());
        assertEquals("s3://bucket/logs/year=2024/part-0.parquet", result.path(0).toString());
        assertEquals("a non-empty result must not trigger the rewrite fallback re-list", 1, provider.listCallCount);

        assertEquals("the exclusion is logged, not carried on a listing with files", List.of(), result.listingWarnings());
    }

    /**
     * Characterization of the defensive branch in the listing loop: when a provider returns an entry whose path
     * does not begin with the listing prefix, the relative path degrades to the object's leaf name, so a hidden
     * INTERMEDIATE directory is not seen and the entry survives. This documents today's behavior — the branch
     * carries a TODO to fix it upstream in the providers — so that a change to it is a deliberate one.
     */
    public void testHiddenIntermediateDirectoryIsMissedOnPrefixIncompatiblePaths() throws IOException {
        List<StorageEntry> listing = List.of(entry("s3://bucket/elsewhere/_hidden/x.parquet", 100));
        StubProvider provider = new StubProvider(listing);

        FileList result = GlobExpander.expandGlob("s3://bucket/data/*", provider);
        assertTrue(result.isResolved());
        assertEquals("leaf-only relative path hides the _hidden segment from the predicate", 1, result.fileCount());
        assertEquals("s3://bucket/elsewhere/_hidden/x.parquet", result.path(0).toString());
    }

    // -- expandCommaSeparated --

    public void testExpandCommaSeparatedMixedGlobAndLiteral() throws IOException {
        List<StorageEntry> listing = List.of(entry("s3://bucket/data/a.parquet", 100), entry("s3://bucket/data/b.parquet", 200));
        StubProvider provider = new StubProvider(listing);
        provider.existingPaths.add("s3://bucket/extra.parquet");

        FileList result = GlobExpander.expandCommaSeparated("s3://bucket/data/*.parquet, s3://bucket/extra.parquet", provider);
        assertTrue(result.isResolved());
        assertEquals(3, result.fileCount());
    }

    public void testExpandCommaSeparatedAllMissing() throws IOException {
        StubProvider provider = new StubProvider(List.of());
        FileList result = GlobExpander.expandCommaSeparated("s3://bucket/missing.parquet", provider);
        assertTrue(result.isEmpty());
    }

    /**
     * First-file-wins omitted knobs keep declaration order. {@code z,a} is the schema donor {@code z},
     * not the lex-smallest path — that was the previous FFW default, escaped with {@code file_sort_by: name}.
     */
    public void testFfwCommaOmittedKnobsKeepDeclarationOrder() throws IOException {
        StubProvider provider = literalProvider("s3://bucket/z.parquet", "s3://bucket/a.parquet");
        FileList omitted = GlobExpander.expandCommaSeparated("s3://bucket/z.parquet,s3://bucket/a.parquet", provider, null, ffw());
        assertEquals("s3://bucket/z.parquet", omitted.path(0).toString());
        FileList explicit = GlobExpander.expandCommaSeparated(
            "s3://bucket/z.parquet,s3://bucket/a.parquet",
            provider,
            null,
            ffw(FileOrderConfig.CONFIG_FILE_SORT_BY, "list", FileOrderConfig.CONFIG_FILE_ORDER, "asc")
        );
        assertEquals("s3://bucket/z.parquet", explicit.path(0).toString());
    }

    public void testFfwCommaListDescIsLastNamed() throws IOException {
        StubProvider provider = literalProvider("s3://bucket/z.parquet", "s3://bucket/a.parquet");
        FileList result = GlobExpander.expandCommaSeparated(
            "s3://bucket/z.parquet,s3://bucket/a.parquet",
            provider,
            null,
            ffw(FileOrderConfig.CONFIG_FILE_SORT_BY, "list", FileOrderConfig.CONFIG_FILE_ORDER, "desc")
        );
        assertEquals("s3://bucket/a.parquet", result.path(0).toString());
    }

    /**
     * {@code list}+{@code desc} on glob then literal: apply once on the concat, so the last named
     * file is the FFW donor. Double-applying (per glob then concat) still picks the literal here;
     * {@link #testFfwCommaTwoGlobsListDescReversesConcatOnce} is the discriminator.
     */
    public void testFfwCommaGlobThenLiteralListDescPicksLiteral() throws IOException {
        StubProvider provider = new StubProvider(
            List.of(entry("s3://bucket/events/a.parquet", 100), entry("s3://bucket/events/z.parquet", 200))
        );
        provider.existingPaths.add("s3://bucket/_schema.parquet");
        FileList result = GlobExpander.expandCommaSeparated(
            "s3://bucket/events/*.parquet,s3://bucket/_schema.parquet",
            provider,
            null,
            ffw(FileOrderConfig.CONFIG_FILE_SORT_BY, "list", FileOrderConfig.CONFIG_FILE_ORDER, "desc")
        );
        assertEquals("s3://bucket/_schema.parquet", result.path(0).toString());
    }

    /**
     * Dedicated schema file first, then a recursive glob. Omitted FFW knobs keep declaration order:
     * {@code my_schema.parquet} is the donor and the glob files are still listed.
     */
    public void testFfwCommaSchemaFileThenRecursiveGlobKeepsDeclarationOrder() throws IOException {
        StubProvider provider = schemaFileAndEventsProvider();
        FileList result = GlobExpander.expandCommaSeparated(
            "s3://bucket/my_schema.parquet,s3://bucket/events/" + "**/*.parquet",
            provider,
            null,
            ffw()
        );
        assertEquals("s3://bucket/my_schema.parquet", result.path(0).toString());
        assertEquals(3, result.fileCount());
        assertEquals("s3://bucket/events/2024/a.parquet", result.path(1).toString());
        assertEquals("s3://bucket/events/2024/z.parquet", result.path(2).toString());
    }

    /**
     * Recursive glob first, schema file last, {@code list}+{@code desc}: reverse the concat once so
     * {@code my_schema.parquet} is the FFW donor and the glob files remain in the listing.
     */
    public void testFfwCommaRecursiveGlobThenSchemaFileListDescPicksSchema() throws IOException {
        StubProvider provider = schemaFileAndEventsProvider();
        FileList result = GlobExpander.expandCommaSeparated(
            "s3://bucket/events/" + "**/*.parquet,s3://bucket/my_schema.parquet",
            provider,
            null,
            ffw(FileOrderConfig.CONFIG_FILE_SORT_BY, "list", FileOrderConfig.CONFIG_FILE_ORDER, "desc")
        );
        assertEquals("s3://bucket/my_schema.parquet", result.path(0).toString());
        assertEquals(3, result.fileCount());
        assertEquals("s3://bucket/events/2024/z.parquet", result.path(1).toString());
        assertEquals("s3://bucket/events/2024/a.parquet", result.path(2).toString());
    }

    /**
     * Two globs, {@code list}+{@code desc}: reverse the concatenated listing once. Distinct extensions
     * so the stub's prefix-less LIST cannot leak g2 files into g1 via {@code objectName()} fallback.
     * Double-apply would put {@code g2/c} first (last segment, original order); once puts {@code g2/d}.
     */
    public void testFfwCommaTwoGlobsListDescReversesConcatOnce() throws IOException {
        StubProvider provider = new StubProvider(
            List.of(
                entry("s3://bucket/g1/a.csv", 100),
                entry("s3://bucket/g1/b.csv", 200),
                entry("s3://bucket/g2/c.parquet", 300),
                entry("s3://bucket/g2/d.parquet", 400)
            )
        );
        FileList result = GlobExpander.expandCommaSeparated(
            "s3://bucket/g1/*.csv,s3://bucket/g2/*.parquet",
            provider,
            null,
            ffw(FileOrderConfig.CONFIG_FILE_SORT_BY, "list", FileOrderConfig.CONFIG_FILE_ORDER, "desc")
        );
        assertEquals("s3://bucket/g2/d.parquet", result.path(0).toString());
        assertEquals("s3://bucket/g2/c.parquet", result.path(1).toString());
        assertEquals("s3://bucket/g1/b.csv", result.path(2).toString());
        assertEquals("s3://bucket/g1/a.csv", result.path(3).toString());
    }

    public void testFfwCommaNameAscIsLexSmallest() throws IOException {
        StubProvider provider = literalProvider("s3://bucket/z.parquet", "s3://bucket/a.parquet");
        FileList result = GlobExpander.expandCommaSeparated(
            "s3://bucket/z.parquet,s3://bucket/a.parquet",
            provider,
            null,
            ffw(FileOrderConfig.CONFIG_FILE_SORT_BY, "name", FileOrderConfig.CONFIG_FILE_ORDER, "asc")
        );
        assertEquals("s3://bucket/a.parquet", result.path(0).toString());
    }

    /**
     * A mocked lex LIST (S3/Azure/GCS) under FFW omitted knobs matches {@code name}+{@code asc}:
     * provider order is already lexicographic, so {@code list} does not change the donor.
     */
    public void testFfwS3GlobOmittedKnobsMatchNameAscOnLexListing() throws IOException {
        List<StorageEntry> lex = List.of(
            entry("s3://bucket/data/a.parquet", 100),
            entry("s3://bucket/data/b.parquet", 200),
            entry("s3://bucket/data/c.parquet", 300)
        );
        StubProvider provider = new StubProvider(lex);
        FileList listAsc = GlobExpander.expandGlob("s3://bucket/data/*.parquet", provider, null, ffw());
        FileList nameAsc = GlobExpander.expandGlob(
            "s3://bucket/data/*.parquet",
            provider,
            null,
            ffw(FileOrderConfig.CONFIG_FILE_SORT_BY, "name", FileOrderConfig.CONFIG_FILE_ORDER, "asc")
        );
        assertEquals("s3://bucket/data/a.parquet", listAsc.path(0).toString());
        assertEquals(nameAsc.path(0).toString(), listAsc.path(0).toString());
    }

    public void testFfwGlobListKeepsProviderOrderWhenNotLex() throws IOException {
        List<StorageEntry> notLex = List.of(entry("s3://bucket/data/c.parquet", 300), entry("s3://bucket/data/a.parquet", 100));
        StubProvider provider = new StubProvider(notLex);
        FileList listAsc = GlobExpander.expandGlob("s3://bucket/data/*.parquet", provider, null, ffw());
        FileList nameAsc = GlobExpander.expandGlob(
            "s3://bucket/data/*.parquet",
            provider,
            null,
            ffw(FileOrderConfig.CONFIG_FILE_SORT_BY, "name")
        );
        assertEquals("s3://bucket/data/c.parquet", listAsc.path(0).toString());
        assertEquals("s3://bucket/data/a.parquet", nameAsc.path(0).toString());
    }

    public void testFfwNameDescPicksLastHiveDate() throws IOException {
        List<StorageEntry> listing = List.of(
            entry("s3://bucket/data/dt=2024-01-01/part.parquet", 100),
            entry("s3://bucket/data/dt=2026-09-04/part.parquet", 200)
        );
        FileList result = GlobExpander.expandGlob(
            "s3://bucket/data/dt=*/*.parquet",
            new StubProvider(listing),
            null,
            ffw(FileOrderConfig.CONFIG_FILE_SORT_BY, "name", FileOrderConfig.CONFIG_FILE_ORDER, "desc")
        );
        assertEquals("s3://bucket/data/dt=2026-09-04/part.parquet", result.path(0).toString());
    }

    public void testFfwMtimeTiesBreakByNameAsc() throws IOException {
        Instant same = Instant.ofEpochMilli(1_000);
        List<StorageEntry> listing = List.of(
            new StorageEntry(StoragePath.of("s3://bucket/data/z.parquet"), 100, same),
            new StorageEntry(StoragePath.of("s3://bucket/data/a.parquet"), 100, same)
        );
        FileList result = GlobExpander.expandGlob(
            "s3://bucket/data/*.parquet",
            new StubProvider(listing),
            null,
            ffw(FileOrderConfig.CONFIG_FILE_SORT_BY, "mtime", FileOrderConfig.CONFIG_FILE_ORDER, "desc")
        );
        assertEquals("s3://bucket/data/a.parquet", result.path(0).toString());
    }

    public void testFileSortByOnUnionByNameIsRejected() {
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> GlobExpander.expandGlob(
                "s3://bucket/data/*.parquet",
                new StubProvider(List.of(entry("s3://bucket/data/a.parquet", 100))),
                null,
                Map.of("schema_resolution", "union_by_name", FileOrderConfig.CONFIG_FILE_SORT_BY, "list")
            )
        );
        assertThat(e.getMessage(), containsString(FileOrderConfig.CONFIG_FILE_SORT_BY));
        assertThat(e.getMessage(), containsString(FileOrderConfig.CONFIG_FILE_ORDER));
        assertThat(e.getMessage(), containsString("first_file_wins"));
    }

    public void testDiscriminatorMovesWhenOnlyOrderFlips() {
        String pattern = "s3://bucket/data/*.parquet";
        Map<String, Object> asc = ffw(FileOrderConfig.CONFIG_FILE_SORT_BY, "list", FileOrderConfig.CONFIG_FILE_ORDER, "asc");
        Map<String, Object> desc = ffw(FileOrderConfig.CONFIG_FILE_SORT_BY, "list", FileOrderConfig.CONFIG_FILE_ORDER, "desc");
        assertNotEquals(
            "flipping order must miss the listing cache",
            GlobExpander.listingCacheDiscriminator(pattern, null, asc),
            GlobExpander.listingCacheDiscriminator(pattern, null, desc)
        );
    }

    public void testDiscriminatorSeparatesFfwDefaultFromUbn() {
        String pattern = "s3://bucket/data/*.parquet";
        assertNotEquals(
            "FFW list+asc and UBN name+asc must not share a listing-cache entry",
            GlobExpander.listingCacheDiscriminator(pattern, null, ffw()),
            GlobExpander.listingCacheDiscriminator(pattern, null, Map.of("schema_resolution", "union_by_name"))
        );
        assertEquals(
            "omitted schema_resolution is effective FFW list+asc, same listing as explicit FFW with no knobs",
            GlobExpander.listingCacheDiscriminator(pattern, null, ffw()),
            GlobExpander.listingCacheDiscriminator(pattern, null, Map.of())
        );
        assertNotEquals(
            "omitted config must not share UBN's name-asc listing key",
            GlobExpander.listingCacheDiscriminator(pattern, null, Map.of()),
            GlobExpander.listingCacheDiscriminator(pattern, null, Map.of("schema_resolution", "union_by_name"))
        );
    }

    // -- partition-aware glob rewriting --

    /** Integer {@code year == 2024} is one spelling ({@code 02024} is another). Leave {@code key=*}. */
    public void testRewriteGlobDoesNotSpliceIntegerEquals() {
        var hints = List.of(hint("year", PartitionFilterHintExtractor.Operator.EQUALS, 2024));
        String rewritten = GlobExpander.rewriteGlobWithHints("s3://bucket/year=*/*.parquet", hints);
        assertEquals("s3://bucket/year=*/*.parquet", rewritten);
    }

    /** An exact string folder name is the on-disk spelling and is spliced. */
    public void testRewriteGlobSplicesExactStringEquals() {
        var hints = List.of(hint("year", PartitionFilterHintExtractor.Operator.EQUALS, "2024"));
        String rewritten = GlobExpander.rewriteGlobWithHints("s3://bucket/year=*/*.parquet", hints);
        assertEquals("s3://bucket/year=2024/*.parquet", rewritten);
    }

    /**
     * A non-integral number is not spliced: {@code 1.5} is one spelling of a value that may be {@code 1.50} on disk,
     * and {@code 6.0} would miss {@code 6.00}. An empty value still splices. A value holding {@code *} does not.
     */
    public void testRewriteGlobDecimalEmptyAndMetacharacterValues() {
        assertEquals(
            "s3://bucket/price=*/*.parquet",
            GlobExpander.rewriteGlobWithHints(
                "s3://bucket/price=*/*.parquet",
                List.of(hint("price", PartitionFilterHintExtractor.Operator.EQUALS, 1.5))
            )
        );
        assertEquals(
            "s3://bucket/k=/*.parquet",
            GlobExpander.rewriteGlobWithHints(
                "s3://bucket/k=*/*.parquet",
                List.of(hint("k", PartitionFilterHintExtractor.Operator.EQUALS, ""))
            )
        );
        assertEquals(
            "s3://bucket/tag=*/*.parquet",
            GlobExpander.rewriteGlobWithHints(
                "s3://bucket/tag=*/*.parquet",
                List.of(hint("tag", PartitionFilterHintExtractor.Operator.EQUALS, "a*b"))
            )
        );
        assertEquals(
            "s3://bucket/flag=*/*.parquet",
            GlobExpander.rewriteGlobWithHints(
                "s3://bucket/flag=*/*.parquet",
                List.of(hint("flag", PartitionFilterHintExtractor.Operator.EQUALS, true))
            )
        );
        assertEquals(
            "s3://bucket/month=*/*.parquet",
            GlobExpander.rewriteGlobWithHints(
                "s3://bucket/month=*/*.parquet",
                List.of(hint("month", PartitionFilterHintExtractor.Operator.EQUALS, 6))
            )
        );
    }

    public void testRewriteGlobWithInHint() {
        var hints = List.of(hint("year", PartitionFilterHintExtractor.Operator.IN, 2023, 2024));
        String rewritten = GlobExpander.rewriteGlobWithHints("s3://bucket/year=*/*.parquet", hints);
        assertEquals("s3://bucket/year=*/*.parquet", rewritten);
    }

    /**
     * A {@code partition_spec} year-IN projection is a normal listing hint. A multi-value
     * hint leaves {@code key=*}; the expander does not invent a month IN list either.
     */
    public void testRewriteGlobWithProjectedYearInFromPartitionSpec() {
        PartitionSpec spec = PartitionSpec.parse("year(ts), month(ts), day(ts)");
        Instant start = Instant.parse("2024-03-15T00:00:00Z");
        Instant end = Instant.parse("2026-01-01T00:00:00Z");
        var hints = spec.projectListingHints(
            List.of(
                hint("ts", PartitionFilterHintExtractor.Operator.GREATER_THAN_OR_EQUAL, start),
                hint("ts", PartitionFilterHintExtractor.Operator.LESS_THAN, end)
            )
        );
        assertEquals(
            List.of(
                PartitionFilterHintExtractor.PartitionFilterHint.specProjected(
                    "year",
                    PartitionFilterHintExtractor.Operator.IN,
                    List.of(2024, 2025)
                )
            ),
            hints
        );
        String rewritten = GlobExpander.rewriteGlobWithHints("s3://bucket/year=*/month=*/*.parquet", hints);
        assertEquals("s3://bucket/year=*/month=*/*.parquet", rewritten);
    }

    public void testRewriteGlobWithIdentityRemapFromPartitionSpec() {
        PartitionSpec spec = PartitionSpec.parse("aws-region=region");
        var hints = spec.projectListingHints(List.of(hint("region", PartitionFilterHintExtractor.Operator.EQUALS, "eu")));
        String rewritten = GlobExpander.rewriteGlobWithHints("s3://bucket/aws-region=*/*.parquet", hints);
        assertEquals("s3://bucket/aws-region=eu/*.parquet", rewritten);
    }

    /**
     * A multi-value hint leaves {@code key=*}. Zero-padded folders ({@code month=06}) are kept by the value filter,
     * not by a brace of guessed spellings.
     */
    public void testRewriteGlobWithInHintEmitsZeroPaddedSpellings() {
        var hints = List.of(hint("month", PartitionFilterHintExtractor.Operator.IN, 6, 11));
        String rewritten = GlobExpander.rewriteGlobWithHints("s3://bucket/month=*/*.parquet", hints);
        assertEquals("s3://bucket/month=*/*.parquet", rewritten);
    }

    /**
     * An IN value that contains a brace delimiter stays on the wildcard, same as every other multi-value hint.
     * The value filter keeps the folder whose decoded value is {@code a,b}.
     */
    public void testRewriteGlobWithInHintVetoedWhenValueHoldsBraceDelimiter() {
        var hints = List.of(hint("region", PartitionFilterHintExtractor.Operator.IN, "a,b", "c"));
        String rewritten = GlobExpander.rewriteGlobWithHints("s3://bucket/region=*/*.parquet", hints);
        assertEquals("s3://bucket/region=*/*.parquet", rewritten);
    }

    /**
     * An IN value Hive percent-escapes in folder names does not rewrite the glob. The on-disk folder is
     * {@code category=ns%3Aclick}; the value filter matches the decoded value, not a guessed spelling.
     */
    public void testRewriteGlobWithInHintEmitsHiveEscapedSpellings() {
        var hints = List.of(hint("category", PartitionFilterHintExtractor.Operator.IN, "login", "ns:click"));
        String rewritten = GlobExpander.rewriteGlobWithHints("s3://bucket/category=*/*.parquet", hints);
        assertEquals("s3://bucket/category=*/*.parquet", rewritten);
    }

    /**
     * End-to-end: an IN over a Hive-escaped partition folder lists it. Folders `category=login/` and the escaped
     * `category=ns%3Aclick/` (Spark's on-disk spelling of value `ns:click`); `WHERE category IN ("login","ns:click")`
     * must list both, not silently drop the escaped one. Red before the escape-spelling fix.
     */
    public void testInListMatchesHiveEscapedFolder() throws IOException {
        PrefixAwareStubProvider provider = new PrefixAwareStubProvider(
            Map.of(
                "s3://bucket/data/",
                List.of(
                    entry("s3://bucket/data/category=login/a.parquet", 100),
                    entry("s3://bucket/data/category=ns%3Aclick/b.parquet", 200)
                )
            )
        );

        var hints = List.of(hint("category", PartitionFilterHintExtractor.Operator.IN, "login", "ns:click"));
        FileList result = GlobExpander.expand("s3://bucket/data/category=*/*.parquet", provider, hints, HIVE_ON, MAX, MAX);

        List<String> paths = new ArrayList<>();
        for (int i = 0; i < result.fileCount(); i++) {
            paths.add(result.path(i).toString());
        }
        assertEquals("the escaped category=ns%3Aclick folder must be listed alongside category=login", 2, result.fileCount());
        assertTrue(paths.contains("s3://bucket/data/category=ns%3Aclick/b.parquet"));
    }

    public void testRewriteGlobWithRangeHintNoRewrite() {
        var hints = List.of(hint("year", PartitionFilterHintExtractor.Operator.GREATER_THAN_OR_EQUAL, 2020));
        String rewritten = GlobExpander.rewriteGlobWithHints("s3://bucket/year=*/*.parquet", hints);
        assertEquals("s3://bucket/year=*/*.parquet", rewritten);
    }

    /**
     * A closed integral range does not become a brace. The brace is the integer literals, so {@code rating >= 1 AND
     * rating <= 3} would drop {@code rating=2.5}. The glob stays, and the listing drops folders afterwards.
     */
    public void testClosedRangeDoesNotRewriteTheGlob() {
        String day = "s3://bucket/year=*/month=*/day=*/*.parquet";
        assertEquals(
            day,
            GlobExpander.rewriteGlobWithHints(
                day,
                List.of(
                    hint("day", PartitionFilterHintExtractor.Operator.GREATER_THAN_OR_EQUAL, 13),
                    hint("day", PartitionFilterHintExtractor.Operator.LESS_THAN_OR_EQUAL, 15)
                )
            )
        );
        String month = "s3://bucket/month=*/*.parquet";
        assertEquals(
            month,
            GlobExpander.rewriteGlobWithHints(
                month,
                List.of(
                    hint("month", PartitionFilterHintExtractor.Operator.GREATER_THAN_OR_EQUAL, 6),
                    hint("month", PartitionFilterHintExtractor.Operator.LESS_THAN_OR_EQUAL, 8)
                )
            )
        );
        String wide = "s3://bucket/day=*/*.parquet";
        assertEquals(
            wide,
            GlobExpander.rewriteGlobWithHints(
                wide,
                List.of(
                    hint("day", PartitionFilterHintExtractor.Operator.GREATER_THAN, 12),
                    hint("day", PartitionFilterHintExtractor.Operator.LESS_THAN, 16),
                    hint("day", PartitionFilterHintExtractor.Operator.NOT_EQUALS, 14)
                )
            )
        );
        PartitionConfig template = new PartitionConfig(PartitionConfig.Strategy.TEMPLATE, "{year}");
        String templated = "s3://bucket/*/*.parquet";
        assertEquals(
            templated,
            GlobExpander.rewriteGlobWithHints(
                templated,
                List.of(
                    hint("year", PartitionFilterHintExtractor.Operator.GREATER_THAN_OR_EQUAL, 2024),
                    hint("year", PartitionFilterHintExtractor.Operator.LESS_THAN_OR_EQUAL, 2026)
                ),
                template
            )
        );
    }

    /**
     * Point, one-sided, contradictory, and non-integral bounds stay wildcards. They also do not filter the listing,
     * except a point range ({@code low == high}), which is a real inclusive span.
     */
    public void testRewriteGlobWithClosedRangeRefused() {
        String day = "s3://bucket/day=*/*.parquet";
        String year = "s3://bucket/year=*/*.parquet";
        assertEquals(
            year,
            GlobExpander.rewriteGlobWithHints(
                year,
                List.of(
                    hint("year", PartitionFilterHintExtractor.Operator.GREATER_THAN_OR_EQUAL, 2026),
                    hint("year", PartitionFilterHintExtractor.Operator.LESS_THAN_OR_EQUAL, 2026)
                )
            )
        );
        assertEquals(
            day,
            GlobExpander.rewriteGlobWithHints(day, List.of(hint("day", PartitionFilterHintExtractor.Operator.GREATER_THAN_OR_EQUAL, 13)))
        );
        assertEquals(
            day,
            GlobExpander.rewriteGlobWithHints(day, List.of(hint("day", PartitionFilterHintExtractor.Operator.GREATER_THAN, 10)))
        );
        assertEquals(
            day,
            GlobExpander.rewriteGlobWithHints(
                day,
                List.of(
                    hint("day", PartitionFilterHintExtractor.Operator.GREATER_THAN_OR_EQUAL, 15),
                    hint("day", PartitionFilterHintExtractor.Operator.LESS_THAN_OR_EQUAL, 10)
                )
            )
        );
        assertEquals(
            day,
            GlobExpander.rewriteGlobWithHints(
                day,
                List.of(
                    hint("day", PartitionFilterHintExtractor.Operator.GREATER_THAN_OR_EQUAL, 13.0),
                    hint("day", PartitionFilterHintExtractor.Operator.LESS_THAN_OR_EQUAL, 15.0)
                )
            )
        );
        assertEquals(
            "s3://bucket/region=*/*.parquet",
            GlobExpander.rewriteGlobWithHints(
                "s3://bucket/region=*/*.parquet",
                List.of(
                    hint("region", PartitionFilterHintExtractor.Operator.GREATER_THAN_OR_EQUAL, "M"),
                    hint("region", PartitionFilterHintExtractor.Operator.LESS_THAN_OR_EQUAL, "P")
                )
            )
        );
        assertEquals(
            "s3://bucket/flag=*/*.parquet",
            GlobExpander.rewriteGlobWithHints(
                "s3://bucket/flag=*/*.parquet",
                List.of(
                    hint("flag", PartitionFilterHintExtractor.Operator.GREATER_THAN_OR_EQUAL, false),
                    hint("flag", PartitionFilterHintExtractor.Operator.LESS_THAN_OR_EQUAL, true)
                )
            )
        );
    }

    /** An existing {@code EQUALS} or {@code IN} hint wins; the range is not intersected into it. */
    public void testRewriteGlobClosedRangeYieldsToEqualsOrIn() {
        String pattern = "s3://bucket/year=*/*.parquet";
        var equalsAndRange = List.of(
            hint("year", PartitionFilterHintExtractor.Operator.GREATER_THAN_OR_EQUAL, 2020),
            hint("year", PartitionFilterHintExtractor.Operator.LESS_THAN_OR_EQUAL, 2030),
            hint("year", PartitionFilterHintExtractor.Operator.EQUALS, "2019")
        );
        assertEquals("s3://bucket/year=2019/*.parquet", GlobExpander.rewriteGlobWithHints(pattern, equalsAndRange));

        var inAndRange = List.of(
            hint("year", PartitionFilterHintExtractor.Operator.GREATER_THAN_OR_EQUAL, 2020),
            hint("year", PartitionFilterHintExtractor.Operator.LESS_THAN_OR_EQUAL, 2026),
            hint("year", PartitionFilterHintExtractor.Operator.IN, 2018, 2019)
        );
        assertEquals("s3://bucket/year=*/*.parquet", GlobExpander.rewriteGlobWithHints(pattern, inAndRange));
    }

    /**
     * One list of the same prefix. Folders whose numeric value is outside the span are dropped.
     * {@code rating=2.5} is inside {@code [1, 3]} and stays; {@code rating=4} drops. The column types as double.
     */
    public void testClosedRangeKeepsDecimalHiveFolder() throws IOException {
        PrefixAwareStubProvider provider = new PrefixAwareStubProvider(
            Map.of(
                "s3://bucket/data/",
                List.of(
                    entry("s3://bucket/data/rating=1/a.parquet", 100),
                    entry("s3://bucket/data/rating=2/b.parquet", 100),
                    entry("s3://bucket/data/rating=2.5/c.parquet", 100),
                    entry("s3://bucket/data/rating=3/d.parquet", 100),
                    entry("s3://bucket/data/rating=4/e.parquet", 100)
                )
            )
        );
        var hints = List.of(
            hint("rating", PartitionFilterHintExtractor.Operator.GREATER_THAN_OR_EQUAL, 1),
            hint("rating", PartitionFilterHintExtractor.Operator.LESS_THAN_OR_EQUAL, 3)
        );

        FileList result = GlobExpander.expand("s3://bucket/data/rating=*/*.parquet", provider, hints, HIVE_ON, MAX, MAX);

        assertEquals(
            List.of(
                "s3://bucket/data/rating=1/a.parquet",
                "s3://bucket/data/rating=2/b.parquet",
                "s3://bucket/data/rating=2.5/c.parquet",
                "s3://bucket/data/rating=3/d.parquet"
            ),
            paths(result)
        );
        assertEquals(List.of("s3://bucket/data/"), provider.listedPrefixes);
        assertNotNull(result.partitionMetadata());
        assertEquals(DataType.DOUBLE, result.partitionMetadata().partitionColumns().get("rating"));
    }

    /**
     * The object name is {@code month=01} / {@code month=15}. A closed range must not treat that name as a partition
     * folder: {@code month=15} is outside {@code [1, 10]} and would be dropped if the filename were scanned.
     */
    public void testClosedRangeKeepsExtensionlessObjectName() throws IOException {
        PrefixAwareStubProvider provider = new PrefixAwareStubProvider(
            Map.of("s3://bucket/data/", List.of(entry("s3://bucket/data/month=01", 100), entry("s3://bucket/data/month=15", 100)))
        );
        var hints = List.of(
            hint("month", PartitionFilterHintExtractor.Operator.GREATER_THAN_OR_EQUAL, 1),
            hint("month", PartitionFilterHintExtractor.Operator.LESS_THAN_OR_EQUAL, 10)
        );

        FileList result = GlobExpander.expand("s3://bucket/data/*", provider, hints, HIVE_ON, MAX, MAX);

        assertEquals(List.of("s3://bucket/data/month=01", "s3://bucket/data/month=15"), paths(result));
    }

    /**
     * {@code IN (1.25, 6.0)} must not rewrite to spellings that miss {@code price=6.00}. Both folders stay.
     * {@code 6.00} is a keyword (the trailing zero is significant), so the typed filter does not drop it.
     */
    public void testInListKeepsAlternateDecimalSpellings() throws IOException {
        PrefixAwareStubProvider provider = new PrefixAwareStubProvider(
            Map.of(
                "s3://bucket/data/",
                List.of(entry("s3://bucket/data/price=1.25/a.parquet", 100), entry("s3://bucket/data/price=6.00/b.parquet", 100))
            )
        );
        var hints = List.of(hint("price", PartitionFilterHintExtractor.Operator.IN, 1.25, 6.0));

        FileList result = GlobExpander.expand("s3://bucket/data/price=*/*.parquet", provider, hints, HIVE_ON, MAX, MAX);

        assertEquals(List.of("s3://bucket/data/price=1.25/a.parquet", "s3://bucket/data/price=6.00/b.parquet"), paths(result));
    }

    /** A faithful double {@code IN} still drops a folder the numbers exclude. */
    public void testInListDropsDoubleOutsideTheList() throws IOException {
        PrefixAwareStubProvider provider = new PrefixAwareStubProvider(
            Map.of(
                "s3://bucket/data/",
                List.of(
                    entry("s3://bucket/data/price=1.5/a.parquet", 100),
                    entry("s3://bucket/data/price=2.5/b.parquet", 100),
                    entry("s3://bucket/data/price=9.0/c.parquet", 100)
                )
            )
        );
        var hints = List.of(hint("price", PartitionFilterHintExtractor.Operator.IN, 1.5, 2.5));

        FileList result = GlobExpander.expand("s3://bucket/data/price=*/*.parquet", provider, hints, HIVE_ON, MAX, MAX);

        assertEquals(List.of("s3://bucket/data/price=1.5/a.parquet", "s3://bucket/data/price=2.5/b.parquet"), paths(result));
    }

    /** Zero-padded spellings parse as the same integer. A span past 31 values still filters; there is no brace cap. */
    public void testClosedRangeKeepsPaddedSpellingsAndWideSpans() throws IOException {
        PrefixAwareStubProvider months = new PrefixAwareStubProvider(
            Map.of(
                "s3://bucket/data/",
                List.of(
                    entry("s3://bucket/data/month=5/a.parquet", 100),
                    entry("s3://bucket/data/month=6/b.parquet", 100),
                    entry("s3://bucket/data/month=06/c.parquet", 100),
                    entry("s3://bucket/data/month=006/d.parquet", 100),
                    entry("s3://bucket/data/month=9/e.parquet", 100)
                )
            )
        );
        var monthHints = List.of(
            hint("month", PartitionFilterHintExtractor.Operator.GREATER_THAN_OR_EQUAL, 6),
            hint("month", PartitionFilterHintExtractor.Operator.LESS_THAN_OR_EQUAL, 8)
        );
        FileList monthResult = GlobExpander.expand("s3://bucket/data/month=*/*.parquet", months, monthHints, HIVE_ON, MAX, MAX);
        assertEquals(
            List.of("s3://bucket/data/month=6/b.parquet", "s3://bucket/data/month=06/c.parquet", "s3://bucket/data/month=006/d.parquet"),
            paths(monthResult)
        );
        assertEquals(DataType.INTEGER, monthResult.partitionMetadata().partitionColumns().get("month"));

        PrefixAwareStubProvider days = new PrefixAwareStubProvider(
            Map.of(
                "s3://bucket/data/",
                List.of(
                    entry("s3://bucket/data/day=1/a.parquet", 100),
                    entry("s3://bucket/data/day=32/b.parquet", 100),
                    entry("s3://bucket/data/day=40/c.parquet", 100)
                )
            )
        );
        var dayHints = List.of(
            hint("day", PartitionFilterHintExtractor.Operator.GREATER_THAN_OR_EQUAL, 1),
            hint("day", PartitionFilterHintExtractor.Operator.LESS_THAN_OR_EQUAL, 32)
        );
        FileList dayResult = GlobExpander.expand("s3://bucket/data/day=*/*.parquet", days, dayHints, HIVE_ON, MAX, MAX);
        assertEquals(List.of("s3://bucket/data/day=1/a.parquet", "s3://bucket/data/day=32/b.parquet"), paths(dayResult));
    }

    /** {@code low == high} filters. {@code !=} excludes the named folder; the flat value filter applies it. */
    public void testClosedRangePointSpanAndNotEquals() throws IOException {
        PrefixAwareStubProvider years = new PrefixAwareStubProvider(
            Map.of(
                "s3://bucket/data/",
                List.of(
                    entry("s3://bucket/data/year=2025/a.parquet", 100),
                    entry("s3://bucket/data/year=2026/b.parquet", 100),
                    entry("s3://bucket/data/year=02026/c.parquet", 100)
                )
            )
        );
        var point = List.of(
            hint("year", PartitionFilterHintExtractor.Operator.GREATER_THAN_OR_EQUAL, 2026),
            hint("year", PartitionFilterHintExtractor.Operator.LESS_THAN_OR_EQUAL, 2026)
        );
        FileList pointResult = GlobExpander.expand("s3://bucket/data/year=*/*.parquet", years, point, HIVE_ON, MAX, MAX);
        assertEquals(List.of("s3://bucket/data/year=2026/b.parquet", "s3://bucket/data/year=02026/c.parquet"), paths(pointResult));

        PrefixAwareStubProvider days = new PrefixAwareStubProvider(
            Map.of(
                "s3://bucket/data/",
                List.of(
                    entry("s3://bucket/data/day=13/a.parquet", 100),
                    entry("s3://bucket/data/day=14/b.parquet", 100),
                    entry("s3://bucket/data/day=15/c.parquet", 100)
                )
            )
        );
        var withNotEquals = List.of(
            hint("day", PartitionFilterHintExtractor.Operator.GREATER_THAN_OR_EQUAL, 13),
            hint("day", PartitionFilterHintExtractor.Operator.LESS_THAN_OR_EQUAL, 15),
            hint("day", PartitionFilterHintExtractor.Operator.NOT_EQUALS, 14)
        );
        FileList kept = GlobExpander.expand("s3://bucket/data/day=*/*.parquet", days, withNotEquals, HIVE_ON, MAX, MAX);
        assertEquals(List.of("s3://bucket/data/day=13/a.parquet", "s3://bucket/data/day=15/c.parquet"), paths(kept));
    }

    /**
     * A keyword folder is typed alone, so an integer hint is undecidable and the folder stays. A sibling whose own
     * type is outside the span is dropped — the flat listing does not buffer the level to widen the type. One-sided
     * bounds exclude what they exclude. A filter that keeps nothing keeps one inference-anchor file so the resolver
     * can infer schema; the row filter yields zero rows. Detection off does not filter.
     */
    public void testClosedRangeDoesNotFilterUndecidableOrDisabled() throws IOException {
        PrefixAwareStubProvider mixed = new PrefixAwareStubProvider(
            Map.of(
                "s3://bucket/data/",
                List.of(
                    entry("s3://bucket/data/rating=1/a.parquet", 100),
                    entry("s3://bucket/data/rating=9/b.parquet", 100),
                    entry("s3://bucket/data/rating=abc/c.parquet", 100)
                )
            )
        );
        var range = List.of(
            hint("rating", PartitionFilterHintExtractor.Operator.GREATER_THAN_OR_EQUAL, 1),
            hint("rating", PartitionFilterHintExtractor.Operator.LESS_THAN_OR_EQUAL, 3)
        );
        FileList mixedResult = GlobExpander.expand("s3://bucket/data/rating=*/*.parquet", mixed, range, HIVE_ON, MAX, MAX);
        assertEquals(List.of("s3://bucket/data/rating=1/a.parquet", "s3://bucket/data/rating=abc/c.parquet"), paths(mixedResult));

        PrefixAwareStubProvider days = new PrefixAwareStubProvider(
            Map.of(
                "s3://bucket/data/",
                List.of(entry("s3://bucket/data/day=1/a.parquet", 100), entry("s3://bucket/data/day=99/b.parquet", 100))
            )
        );
        String pattern = "s3://bucket/data/day=*/*.parquet";
        assertEquals(
            List.of("s3://bucket/data/day=99/b.parquet"),
            paths(
                GlobExpander.expand(
                    pattern,
                    days,
                    List.of(hint("day", PartitionFilterHintExtractor.Operator.GREATER_THAN_OR_EQUAL, 13)),
                    HIVE_ON,
                    MAX,
                    MAX
                )
            )
        );
        assertEquals(
            "a span that keeps nothing keeps one inference-anchor file",
            1,
            GlobExpander.expand(
                pattern,
                days,
                List.of(
                    hint("day", PartitionFilterHintExtractor.Operator.GREATER_THAN_OR_EQUAL, 15),
                    hint("day", PartitionFilterHintExtractor.Operator.LESS_THAN_OR_EQUAL, 10)
                ),
                HIVE_ON,
                MAX,
                MAX
            ).fileCount()
        );
        assertEquals(
            "a non-integral span that keeps nothing keeps one inference-anchor file",
            1,
            GlobExpander.expand(
                pattern,
                days,
                List.of(
                    hint("day", PartitionFilterHintExtractor.Operator.GREATER_THAN_OR_EQUAL, 13.0),
                    hint("day", PartitionFilterHintExtractor.Operator.LESS_THAN_OR_EQUAL, 15.0)
                ),
                HIVE_ON,
                MAX,
                MAX
            ).fileCount()
        );
        assertEquals(
            2,
            GlobExpander.expand(
                pattern,
                days,
                List.of(
                    hint("day", PartitionFilterHintExtractor.Operator.GREATER_THAN_OR_EQUAL, 1),
                    hint("day", PartitionFilterHintExtractor.Operator.LESS_THAN_OR_EQUAL, 3)
                ),
                HIVE_OFF,
                MAX,
                MAX
            ).fileCount()
        );
    }

    /** {@code EQUALS} outside the range still lists that key. The range must not drop it afterwards. */
    public void testClosedRangeYieldsToEqualsInTheListing() throws IOException {
        PrefixAwareStubProvider provider = new PrefixAwareStubProvider(
            Map.of("s3://bucket/data/", List.of(entry("s3://bucket/data/year=2019/a.parquet", 100)))
        );
        var hints = List.of(
            hint("year", PartitionFilterHintExtractor.Operator.GREATER_THAN_OR_EQUAL, 2020),
            hint("year", PartitionFilterHintExtractor.Operator.LESS_THAN_OR_EQUAL, 2030),
            hint("year", PartitionFilterHintExtractor.Operator.EQUALS, 2019)
        );
        FileList result = GlobExpander.expand("s3://bucket/data/year=*/*.parquet", provider, hints, HIVE_ON, MAX, MAX);
        assertEquals(List.of("s3://bucket/data/year=2019/a.parquet"), paths(result));
    }

    /**
     * A template year can be {@code 2024.5}. That file stays, types the column double, and {@code 2023} is dropped.
     * The glob is not rewritten, so the list is still one prefix.
     */
    public void testClosedRangeOnTemplateKeepsDecimalYear() throws IOException {
        PrefixAwareStubProvider provider = new PrefixAwareStubProvider(
            Map.of(
                "s3://bucket/logs/",
                List.of(
                    entry("s3://bucket/logs/2023/a.parquet", 100),
                    entry("s3://bucket/logs/2024/b.parquet", 100),
                    entry("s3://bucket/logs/2024.5/c.parquet", 100),
                    entry("s3://bucket/logs/2026/d.parquet", 100)
                )
            )
        );
        var hints = List.of(
            hint("year", PartitionFilterHintExtractor.Operator.GREATER_THAN_OR_EQUAL, 2024),
            hint("year", PartitionFilterHintExtractor.Operator.LESS_THAN_OR_EQUAL, 2026)
        );
        Map<String, Object> templateSettings = Map.of(
            PartitionConfig.CONFIG_PARTITIONING_DETECTION,
            "template",
            PartitionConfig.CONFIG_PARTITIONING_PATH,
            "{year}"
        );

        FileList result = GlobExpander.expand("s3://bucket/logs/*/*.parquet", provider, hints, templateSettings, MAX, MAX);

        assertEquals(
            List.of("s3://bucket/logs/2024/b.parquet", "s3://bucket/logs/2024.5/c.parquet", "s3://bucket/logs/2026/d.parquet"),
            paths(result)
        );
        assertEquals(List.of("s3://bucket/logs/"), provider.listedPrefixes);
        assertEquals(DataType.DOUBLE, result.partitionMetadata().partitionColumns().get("year"));
    }

    /**
     * The glob is unchanged, so a range has to ride the listing identity or a filtered query poisons the unfiltered
     * cache. A keyed glob is walk-eligible, so a one-sided bound joins the key too.
     */
    public void testListingCacheDiscriminatorReflectsClosedIntegralRange() {
        String pattern = "s3://bucket/year=*/*.parquet";
        String unhinted = GlobExpander.listingCacheDiscriminator(pattern, null, HIVE_ON);
        var closed = List.of(
            hint("year", PartitionFilterHintExtractor.Operator.GREATER_THAN_OR_EQUAL, 2024),
            hint("year", PartitionFilterHintExtractor.Operator.LESS_THAN_OR_EQUAL, 2026)
        );
        String closedKey = GlobExpander.listingCacheDiscriminator(pattern, closed, HIVE_ON);
        assertNotEquals(unhinted, closedKey);
        assertThat(closedKey, containsString("year=*"));
        assertThat(closedKey, not(containsString("year={2024,2025,2026}")));
        assertThat(closedKey, containsString("GREATER_THAN_OR_EQUAL"));

        var open = List.of(hint("year", PartitionFilterHintExtractor.Operator.GREATER_THAN_OR_EQUAL, 2024));
        assertNotEquals(unhinted, GlobExpander.listingCacheDiscriminator(pattern, open, HIVE_ON));
        assertEquals(
            GlobExpander.listingCacheDiscriminator(pattern, null, HIVE_OFF),
            GlobExpander.listingCacheDiscriminator(pattern, closed, HIVE_OFF)
        );
    }

    public void testListingCacheDiscriminatorReflectsFolderRangePredicate() {
        String pattern = "s3://bucket/logs/" + "**/*.parquet";
        PartitionSpec spec = PartitionSpec.parse("year(@timestamp), month(@timestamp), day(@timestamp)");
        Instant morning = Instant.parse("2026-10-14T01:00:00Z");
        Instant afternoon = Instant.parse("2026-10-14T18:00:00Z");
        Instant nextDay = Instant.parse("2026-10-15T01:00:00Z");
        FolderRangePredicate sameDayA = spec.folderRangePredicate(
            List.of(hint("@timestamp", PartitionFilterHintExtractor.Operator.GREATER_THAN_OR_EQUAL, morning))
        );
        FolderRangePredicate sameDayB = spec.folderRangePredicate(
            List.of(hint("@timestamp", PartitionFilterHintExtractor.Operator.GREATER_THAN_OR_EQUAL, afternoon))
        );
        FolderRangePredicate next = spec.folderRangePredicate(
            List.of(hint("@timestamp", PartitionFilterHintExtractor.Operator.GREATER_THAN_OR_EQUAL, nextDay))
        );
        assertNotNull(sameDayA);
        String unhinted = GlobExpander.listingCacheDiscriminator(pattern, null, HIVE_ON);
        String a = GlobExpander.listingCacheDiscriminator(pattern, null, HIVE_ON, sameDayA);
        String b = GlobExpander.listingCacheDiscriminator(pattern, null, HIVE_ON, sameDayB);
        String c = GlobExpander.listingCacheDiscriminator(pattern, null, HIVE_ON, next);
        assertNotEquals("one-sided must not share the unfiltered listing", unhinted, a);
        assertEquals("same UTC day shares identity", a, b);
        assertNotEquals("next UTC day differs", a, c);

        Instant jan1 = Instant.parse("2024-01-01T00:00:00Z");
        Instant jun15 = Instant.parse("2024-06-15T00:00:00Z");
        Instant dec31 = Instant.parse("2024-12-31T00:00:00Z");
        FolderRangePredicate ends = spec.folderRangePredicate(
            List.of(hint("@timestamp", PartitionFilterHintExtractor.Operator.IN, jan1, dec31))
        );
        FolderRangePredicate withMid = spec.folderRangePredicate(
            List.of(hint("@timestamp", PartitionFilterHintExtractor.Operator.IN, jan1, jun15, dec31))
        );
        assertNotEquals(
            "IN lists that share a hull must not share a listing cache entry",
            GlobExpander.listingCacheDiscriminator(pattern, null, HIVE_ON, ends),
            GlobExpander.listingCacheDiscriminator(pattern, null, HIVE_ON, withMid)
        );
    }

    /**
     * A non-integral equality leaves {@code price=*} in place and drops folders afterwards. {@code price=*} is
     * walk-eligible, so that hint and a one-sided range each join the cache key. Sharing either with the unfiltered
     * listing, or with each other, would reuse a list that already dropped {@code price=1e5}.
     */
    public void testListingCacheDiscriminatorReflectsNonIntegralEquality() {
        String pattern = "s3://bucket/price=*/*.parquet";
        String unhinted = GlobExpander.listingCacheDiscriminator(pattern, null, HIVE_ON);
        var equals = List.of(hint("price", PartitionFilterHintExtractor.Operator.EQUALS, 1.5));
        var inList = List.of(hint("price", PartitionFilterHintExtractor.Operator.IN, 1.25, 6.0));
        var range = List.of(hint("price", PartitionFilterHintExtractor.Operator.GREATER_THAN_OR_EQUAL, 0.0));

        assertNotEquals(unhinted, GlobExpander.listingCacheDiscriminator(pattern, equals, HIVE_ON));
        assertNotEquals(
            GlobExpander.listingCacheDiscriminator(pattern, equals, HIVE_ON),
            GlobExpander.listingCacheDiscriminator(pattern, inList, HIVE_ON)
        );
        assertNotEquals(unhinted, GlobExpander.listingCacheDiscriminator(pattern, range, HIVE_ON));
        assertNotEquals(
            GlobExpander.listingCacheDiscriminator(pattern, equals, HIVE_ON),
            GlobExpander.listingCacheDiscriminator(pattern, range, HIVE_ON)
        );
    }

    /**
     * Integer {@code month == 6} leaves {@code month=*} on a glob the walk does not run. The post-filter
     * still drops other months, so the hint must join the cache key. A data-column equality must not.
     */
    public void testListingCacheDiscriminatorReflectsIntegerEqualsOnNonWalkableKeyedGlob() {
        String pattern = "s3://bucket/data/region=*-x/month=*/*.parquet";
        String unhinted = GlobExpander.listingCacheDiscriminator(pattern, null, HIVE_ON);
        var six = List.of(hint("month", PartitionFilterHintExtractor.Operator.EQUALS, 6));
        var seven = List.of(hint("month", PartitionFilterHintExtractor.Operator.EQUALS, 7));
        var user = List.of(hint("user_id", PartitionFilterHintExtractor.Operator.EQUALS, 42));
        var flagged = List.of(hint("flag", PartitionFilterHintExtractor.Operator.EQUALS, true));

        assertNotEquals(unhinted, GlobExpander.listingCacheDiscriminator(pattern, six, HIVE_ON));
        assertNotEquals(
            GlobExpander.listingCacheDiscriminator(pattern, six, HIVE_ON),
            GlobExpander.listingCacheDiscriminator(pattern, seven, HIVE_ON)
        );
        assertEquals(
            "a data-column hint cannot narrow this glob",
            unhinted,
            GlobExpander.listingCacheDiscriminator(pattern, user, HIVE_ON)
        );
        assertEquals(
            "a hive key absent from the glob cannot narrow this listing",
            unhinted,
            GlobExpander.listingCacheDiscriminator(pattern, flagged, HIVE_ON)
        );
    }

    /**
     * A bare {@code *} level matches {@code key=value} folders without naming the key, so a hint on any column may
     * narrow the listing and must join the cache key, in a comma list too. Without partition detection nothing narrows.
     */
    public void testListingCacheDiscriminatorReflectsHintsOnBareStarGlob() {
        var six = List.of(hint("month", PartitionFilterHintExtractor.Operator.EQUALS, 6));
        var seven = List.of(hint("month", PartitionFilterHintExtractor.Operator.EQUALS, 7));
        var user = List.of(hint("user_id", PartitionFilterHintExtractor.Operator.EQUALS, 42));
        String unhinted = GlobExpander.listingCacheDiscriminator(BARE_STAR_GLOB, null, HIVE_ON);
        String sixKey = GlobExpander.listingCacheDiscriminator(BARE_STAR_GLOB, six, HIVE_ON);
        String commaList = "s3://bucket/b/plain.parquet," + BARE_STAR_GLOB;

        assertNotEquals(unhinted, sixKey);
        assertNotEquals(sixKey, GlobExpander.listingCacheDiscriminator(BARE_STAR_GLOB, seven, HIVE_ON));
        assertNotEquals(
            "before the listing a data column cannot be told from a partition folder",
            unhinted,
            GlobExpander.listingCacheDiscriminator(BARE_STAR_GLOB, user, HIVE_ON)
        );
        assertNotEquals(
            GlobExpander.listingCacheDiscriminator(commaList, null, HIVE_ON),
            GlobExpander.listingCacheDiscriminator(commaList, six, HIVE_ON)
        );
        assertEquals(
            GlobExpander.listingCacheDiscriminator(BARE_STAR_GLOB, null, HIVE_OFF),
            GlobExpander.listingCacheDiscriminator(BARE_STAR_GLOB, six, HIVE_OFF)
        );
    }

    /**
     * A literal {@code month=prod} prefix is not a glob segment. Integer {@code month == 6} must not join
     * the cache key the way a {@code month=*} glob would.
     */
    public void testDiscriminatorIgnoresIntegerEqualsOnLiteralHivePrefix() {
        String pattern = "s3://bucket/month=prod/data/*.parquet";
        String unhinted = GlobExpander.listingCacheDiscriminator(pattern, null, HIVE_ON);
        var six = List.of(hint("month", PartitionFilterHintExtractor.Operator.EQUALS, 6));
        assertEquals(unhinted, GlobExpander.listingCacheDiscriminator(pattern, six, HIVE_ON));
    }

    /**
     * Integer {@code month == 6} leaves {@code month=*}, which is walk-eligible, so a deeper open range joins
     * the cache key. That walk keeps different days for {@code day > 5} and {@code day < 5}. Equal discriminators
     * would cache one listing for the other.
     */
    public void testRewrittenWalkableOriginalSeparatesDeeperRangeHints() throws IOException {
        String glob = "s3://bucket/data/month=*/*/*.parquet";
        List<StorageEntry> files = List.of(
            entry("s3://bucket/data/month=06/day=01/a.parquet", 100),
            entry("s3://bucket/data/month=06/day=10/b.parquet", 100)
        );
        var greater = List.of(
            hint("month", PartitionFilterHintExtractor.Operator.EQUALS, 6),
            hint("day", PartitionFilterHintExtractor.Operator.GREATER_THAN, 5)
        );
        var less = List.of(
            hint("month", PartitionFilterHintExtractor.Operator.EQUALS, 6),
            hint("day", PartitionFilterHintExtractor.Operator.LESS_THAN, 5)
        );

        String greaterKey = GlobExpander.listingCacheDiscriminator(glob, greater, HIVE_ON);
        String lessKey = GlobExpander.listingCacheDiscriminator(glob, less, HIVE_ON);
        assertNotEquals(greaterKey, lessKey);

        Map<String, List<String>> listingByDiscriminator = new HashMap<>();
        for (var hints : List.of(greater, less)) {
            String discriminator = GlobExpander.listingCacheDiscriminator(glob, hints, HIVE_ON);
            List<String> listed = paths(GlobExpander.expand(glob, new TreeStubProvider(files), hints, HIVE_ON, MAX, MAX));
            List<String> previous = listingByDiscriminator.putIfAbsent(discriminator, listed);
            if (previous != null) {
                assertEquals("same discriminator must mean the same listing", previous, listed);
            }
        }
        assertEquals(List.of("s3://bucket/data/month=06/day=10/b.parquet"), listingByDiscriminator.get(greaterKey));
        assertEquals(List.of("s3://bucket/data/month=06/day=01/a.parquet"), listingByDiscriminator.get(lessKey));
    }

    public void testRewriteGlobMultipleHints() {
        var hints = List.of(
            hint("year", PartitionFilterHintExtractor.Operator.EQUALS, 2024),
            hint("month", PartitionFilterHintExtractor.Operator.IN, 1, 2, 3)
        );
        String rewritten = GlobExpander.rewriteGlobWithHints("s3://bucket/year=*/month=*/*.parquet", hints);
        // Integer EQUALS and multi-value IN both leave key=*; the value filter keeps matching folders.
        assertEquals("s3://bucket/year=*/month=*/*.parquet", rewritten);
    }

    public void testRewriteGlobNonWildcardNotRewritten() {
        var hints = List.of(hint("year", PartitionFilterHintExtractor.Operator.EQUALS, 2024));
        String rewritten = GlobExpander.rewriteGlobWithHints("s3://bucket/year=2023/*.parquet", hints);
        assertEquals("s3://bucket/year=2023/*.parquet", rewritten);
    }

    public void testRewriteGlobNoHintsNoChange() {
        String rewritten = GlobExpander.rewriteGlobWithHints("s3://bucket/year=*/*.parquet", List.of());
        assertEquals("s3://bucket/year=*/*.parquet", rewritten);
    }

    public void testExpandGlobWithHivePartitionDetection() throws IOException {
        List<StorageEntry> listing = List.of(
            entry("s3://bucket/data/year=2024/file1.parquet", 100),
            entry("s3://bucket/data/year=2023/file2.parquet", 200)
        );
        StubProvider provider = new StubProvider(listing);

        FileList result = GlobExpander.expandGlob("s3://bucket/data/year=*/*.parquet", provider, null, HIVE_ON);
        assertTrue(result.isResolved());
        assertEquals(2, result.fileCount());
        assertNotNull(result.partitionMetadata());
        assertFalse(result.partitionMetadata().isEmpty());
        assertTrue(result.partitionMetadata().partitionColumns().containsKey("year"));
    }

    public void testExpandGlobWithHivePartitioningDisabled() throws IOException {
        List<StorageEntry> listing = List.of(
            entry("s3://bucket/data/year=2024/file1.parquet", 100),
            entry("s3://bucket/data/year=2023/file2.parquet", 200)
        );
        StubProvider provider = new StubProvider(listing);

        FileList result = GlobExpander.expandGlob("s3://bucket/data/year=*/*.parquet", provider, null, HIVE_OFF);
        assertTrue(result.isResolved());
        assertEquals(2, result.fileCount());
        assertNull(result.partitionMetadata());
    }

    public void testExpandGlobNonHivePathsNoPartitionMetadata() throws IOException {
        List<StorageEntry> listing = List.of(
            entry("s3://bucket/data/2024/file1.parquet", 100),
            entry("s3://bucket/data/2023/file2.parquet", 200)
        );
        StubProvider provider = new StubProvider(listing);

        @SuppressWarnings("RegexpMultiline")
        FileList result = GlobExpander.expandGlob("s3://bucket/data/" + "**/*.parquet", provider, null, HIVE_ON);
        assertTrue(result.isResolved());
        assertNull(result.partitionMetadata());
    }

    // -- template-based glob rewriting --

    public void testRewriteGlobWithTemplateHints() {
        var hints = List.of(hint("year", PartitionFilterHintExtractor.Operator.EQUALS, 2024));
        PartitionConfig config = new PartitionConfig(PartitionConfig.Strategy.TEMPLATE, "{year}/{month}");
        String rewritten = GlobExpander.rewriteGlobWithHints("s3://bucket/*/*/*.parquet", hints, config);
        // Integer 2024 is a typed value, not a folder name. Leave *; the typed filter keeps 2024 and 02024.
        assertEquals("s3://bucket/*/*/*.parquet", rewritten);
    }

    /** A string is the folder name itself, so a TEMPLATE placeholder splices it. */
    public void testRewriteGlobWithTemplateSplicesExactString() {
        var hints = List.of(hint("region", PartitionFilterHintExtractor.Operator.EQUALS, "us-east-1"));
        PartitionConfig config = new PartitionConfig(PartitionConfig.Strategy.TEMPLATE, "{account}/{region}");
        String rewritten = GlobExpander.rewriteGlobWithHints("s3://bucket/*/*/*.parquet", hints, config);
        assertEquals("s3://bucket/*/us-east-1/*.parquet", rewritten);
    }

    /** A leading-zero account string is the folder name; it is spliced as written, not as a number. */
    public void testRewriteGlobWithTemplateSplicesPaddedAccountString() {
        var hints = List.of(hint("account", PartitionFilterHintExtractor.Operator.EQUALS, "012345678901"));
        PartitionConfig config = new PartitionConfig(PartitionConfig.Strategy.TEMPLATE, "AWSLogs/{account}/vpcflowlogs/{region}");
        assertEquals(
            "s3://bucket/AWSLogs/012345678901/vpcflowlogs/*/*.log.gz",
            GlobExpander.rewriteGlobWithHints("s3://bucket/AWSLogs/*/vpcflowlogs/*/*.log.gz", hints, config)
        );
        var numeric = List.of(hint("account", PartitionFilterHintExtractor.Operator.EQUALS, 12345678901L));
        assertEquals(
            "s3://bucket/AWSLogs/*/vpcflowlogs/*/*.log.gz",
            GlobExpander.rewriteGlobWithHints("s3://bucket/AWSLogs/*/vpcflowlogs/*/*.log.gz", numeric, config)
        );
    }

    /** Boolean {@code true} is one spelling ({@code TRUE} is another). Leave the slot. */
    public void testRewriteGlobWithTemplateDoesNotSpliceBoolean() {
        var hints = List.of(hint("flag", PartitionFilterHintExtractor.Operator.EQUALS, true));
        PartitionConfig config = new PartitionConfig(PartitionConfig.Strategy.TEMPLATE, "{flag}");
        assertEquals("s3://bucket/*/*.parquet", GlobExpander.rewriteGlobWithHints("s3://bucket/*/*.parquet", hints, config));
    }

    public void testRewriteGlobWithTemplateInHints() {
        var hints = List.of(hint("month", PartitionFilterHintExtractor.Operator.IN, 1, 2));
        PartitionConfig config = new PartitionConfig(PartitionConfig.Strategy.TEMPLATE, "{year}/{month}");
        String rewritten = GlobExpander.rewriteGlobWithHints("s3://bucket/*/*/*.parquet", hints, config);
        // Multi-value IN leaves the template * slot. The flat value filter keeps both months.
        assertEquals("s3://bucket/*/*/*.parquet", rewritten);
    }

    public void testRewriteGlobWithTemplateRangeHintsNoRewrite() {
        var hints = List.of(hint("year", PartitionFilterHintExtractor.Operator.GREATER_THAN_OR_EQUAL, 2020));
        PartitionConfig config = new PartitionConfig(PartitionConfig.Strategy.TEMPLATE, "{year}/{month}");
        // A one-sided range is not a closed span, so the template slot stays a wildcard.
        String rewritten = GlobExpander.rewriteGlobWithHints("s3://bucket/*/*/*.parquet", hints, config);
        assertEquals("s3://bucket/*/*/*.parquet", rewritten);
    }

    public void testRewriteGlobWithTemplateNoMatchingHints() {
        var hints = List.of(hint("region", PartitionFilterHintExtractor.Operator.EQUALS, "us-east"));
        PartitionConfig config = new PartitionConfig(PartitionConfig.Strategy.TEMPLATE, "{year}/{month}");
        String rewritten = GlobExpander.rewriteGlobWithHints("s3://bucket/*/*/*.parquet", hints, config);
        // "region" not in template, so Hive rewriting also won't match → unchanged
        assertEquals("s3://bucket/*/*/*.parquet", rewritten);
    }

    public void testRewriteGlobWithTemplateThreeColumns() {
        var hints = List.of(
            hint("year", PartitionFilterHintExtractor.Operator.EQUALS, 2024),
            hint("day", PartitionFilterHintExtractor.Operator.EQUALS, 15)
        );
        PartitionConfig config = new PartitionConfig(PartitionConfig.Strategy.TEMPLATE, "{year}/{month}/{day}");
        String rewritten = GlobExpander.rewriteGlobWithHints("s3://bucket/*/*/*/*.parquet", hints, config);
        assertEquals("s3://bucket/*/*/*/*.parquet", rewritten);
    }

    public void testRewriteGlobLiteralIsPinned() {
        var hints = List.of(hint("year", PartitionFilterHintExtractor.Operator.EQUALS, 2024));
        PartitionConfig config = new PartitionConfig(PartitionConfig.Strategy.TEMPLATE, "{year}/junk/{month}");
        String rewritten = GlobExpander.rewriteGlobWithHints("s3://bucket/*/*/*/*.parquet", hints, config);
        assertEquals("s3://bucket/*/junk/*/*.parquet", rewritten);
    }

    public void testRewriteGlobSpelledLeadingLiteralStillRewrites() {
        var hints = List.of(hint("region", PartitionFilterHintExtractor.Operator.EQUALS, "us-east-1"));
        PartitionConfig config = new PartitionConfig(PartitionConfig.Strategy.TEMPLATE, "logs/{year}/{region}");
        String rewritten = GlobExpander.rewriteGlobWithHints("s3://bucket/logs/*/*/*.parquet", hints, config);
        assertEquals("s3://bucket/logs/*/us-east-1/*.parquet", rewritten);
    }

    public void testRewriteGlobDoesNotTreatALeadingStarAsALiteral() {
        var hints = List.of(hint("region", PartitionFilterHintExtractor.Operator.EQUALS, "us-east-1"));
        PartitionConfig config = new PartitionConfig(PartitionConfig.Strategy.TEMPLATE, "logs/{year}/{region}");
        String rewritten = GlobExpander.rewriteGlobWithHints("s3://bucket/*/logs/*/*/*.parquet", hints, config);
        assertEquals("s3://bucket/*/logs/*/us-east-1/*.parquet", rewritten);
    }

    public void testRewriteGlobDeclinesWhenTheBucketIsNotAPathSlot() {
        // A string that would splice when alignment works. Integer year never splices after exact-string
        // TEMPLATE, so it cannot prove the bucket-is-not-a-path-slot decline.
        var hints = List.of(hint("region", PartitionFilterHintExtractor.Operator.EQUALS, "us-east-1"));
        PartitionConfig config = new PartitionConfig(PartitionConfig.Strategy.TEMPLATE, "logs/{year}/{region}");
        String pattern = "s3://logs/*/*/*.parquet";
        assertEquals(pattern, GlobExpander.rewriteGlobWithHints(pattern, hints, config));
    }

    public void testExpandGlobWithPartitionConfig() throws IOException {
        List<StorageEntry> listing = List.of(
            entry("s3://bucket/data/2024/01/file1.parquet", 100),
            entry("s3://bucket/data/2023/12/file2.parquet", 200)
        );
        StubProvider provider = new StubProvider(listing);
        PartitionConfig config = new PartitionConfig(PartitionConfig.Strategy.TEMPLATE, "{year}/{month}");

        @SuppressWarnings("RegexpMultiline")
        FileList result = GlobExpander.expandGlob("s3://bucket/data/" + "**/*.parquet", provider, null, configMapOf(config));
        assertTrue(result.isResolved());
        assertEquals(2, result.fileCount());
        assertNotNull(result.partitionMetadata());
        assertTrue(result.partitionMetadata().partitionColumns().containsKey("year"));
        assertTrue(result.partitionMetadata().partitionColumns().containsKey("month"));
    }

    public void testExpandGlobWithNonePartitionConfig() throws IOException {
        List<StorageEntry> listing = List.of(
            entry("s3://bucket/data/year=2024/file1.parquet", 100),
            entry("s3://bucket/data/year=2023/file2.parquet", 200)
        );
        StubProvider provider = new StubProvider(listing);
        PartitionConfig config = new PartitionConfig(PartitionConfig.Strategy.NONE, null);

        FileList result = GlobExpander.expandGlob("s3://bucket/data/year=*/*.parquet", provider, null, configMapOf(config));
        assertTrue(result.isResolved());
        assertNull(result.partitionMetadata());
    }

    // -- max discovered files cap --

    public void testExpandGlobExceedsMaxDiscoveredFilesThrows() {
        List<StorageEntry> listing = new ArrayList<>();
        for (int i = 0; i < 50; i++) {
            listing.add(entry("s3://bucket/data/file" + i + ".parquet", 100));
        }
        StubProvider provider = new StubProvider(listing);

        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> GlobExpander.expandGlob("s3://bucket/data/*.parquet", provider, null, HIVE_ON, 10, Integer.MAX_VALUE)
        );
        assertThat(e.getMessage(), containsString("Glob pattern discovered too many files"));
        assertThat(e.getMessage(), containsString("limit 10"));
        assertThat(e.getMessage(), containsString("esql.external.max_discovered_files"));
    }

    public void testExpandGlobAtExactLimitSucceeds() throws IOException {
        List<StorageEntry> listing = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            listing.add(entry("s3://bucket/data/file" + i + ".parquet", 100));
        }
        StubProvider provider = new StubProvider(listing);

        FileList result = GlobExpander.expandGlob("s3://bucket/data/*.parquet", provider, null, HIVE_ON, 10, Integer.MAX_VALUE);
        assertTrue(result.isResolved());
        assertEquals(10, result.fileCount());
    }

    public void testExpandGlobBelowLimitSucceeds() throws IOException {
        List<StorageEntry> listing = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            listing.add(entry("s3://bucket/data/file" + i + ".parquet", 100));
        }
        StubProvider provider = new StubProvider(listing);

        FileList result = GlobExpander.expandGlob("s3://bucket/data/*.parquet", provider, null, HIVE_ON, 10, Integer.MAX_VALUE);
        assertTrue(result.isResolved());
        assertEquals(5, result.fileCount());
    }

    public void testExpandGlobFileMetadataFilterBeatsDiscoveredFilesCap() throws IOException {
        List<StorageEntry> listing = new ArrayList<>();
        for (int i = 0; i < 15; i++) {
            listing.add(entry("s3://bucket/data/file" + i + ".parquet", i >= 12 ? 1000 : 10));
        }
        StubProvider provider = new StubProvider(listing);
        var hints = List.of(hint(FileMetadataColumns.SIZE, PartitionFilterHintExtractor.Operator.GREATER_THAN, 100));

        FileList result = GlobExpander.expandGlob(
            "s3://bucket/data/*.parquet",
            provider,
            hints,
            HIVE_ON,
            10,
            Integer.MAX_VALUE,
            Integer.MAX_VALUE
        );
        assertTrue(result.isResolved());
        assertEquals(3, result.fileCount());
        List<String> paths = new ArrayList<>();
        for (int i = 0; i < result.fileCount(); i++) {
            paths.add(result.path(i).toString());
        }
        assertTrue(paths.contains("s3://bucket/data/file12.parquet"));
        assertTrue(paths.contains("s3://bucket/data/file13.parquet"));
        assertTrue(paths.contains("s3://bucket/data/file14.parquet"));
    }

    public void testExpandGlobFileNameLikeBeatsDiscoveredFilesCap() throws IOException {
        List<StorageEntry> listing = new ArrayList<>();
        for (int i = 0; i < 15; i++) {
            String hour = i >= 12 ? "14" : "15";
            listing.add(entry("s3://bucket/data/acct_vpcflowlogs_eu-west-1_fl_20261118T" + hour + "05Z_" + i + ".log.gz", 100));
        }
        StubProvider provider = new StubProvider(listing);
        var hints = List.of(hint(FileMetadataColumns.NAME, PartitionFilterHintExtractor.Operator.LIKE, "*_20261118T14*"));

        FileList result = GlobExpander.expandGlob(
            "s3://bucket/data/*.log.gz",
            provider,
            hints,
            HIVE_ON,
            10,
            Integer.MAX_VALUE,
            Integer.MAX_VALUE
        );
        assertTrue(result.isResolved());
        assertEquals(3, result.fileCount());
        for (int i = 0; i < result.fileCount(); i++) {
            assertThat(result.path(i).objectName(), containsString("_20261118T14"));
        }
    }

    public void testGlobstarFileNameLikeBeatsDiscoveredFilesCap() throws IOException {
        List<StorageEntry> tree = new ArrayList<>();
        tree.add(entry("s3://bucket/data/year=2024/old.parquet", 100));
        for (int i = 0; i < 15; i++) {
            String hour = i >= 12 ? "14" : "15";
            tree.add(entry("s3://bucket/data/year=2025/acct_fl_20261118T" + hour + "05Z_" + i + ".log.gz", 100));
        }
        var hints = List.of(
            hint("year", PartitionFilterHintExtractor.Operator.EQUALS, 2025),
            hint(FileMetadataColumns.NAME, PartitionFilterHintExtractor.Operator.LIKE, "*_20261118T14*")
        );
        TreeStubProvider provider = new TreeStubProvider(tree);
        FileList result = GlobExpander.expand("s3://bucket/data/**", provider, hints, HIVE_ON, 10, MAX);
        assertTrue(result.isResolved());
        assertEquals(3, result.fileCount());
        for (int i = 0; i < result.fileCount(); i++) {
            assertThat(result.path(i).objectName(), containsString("_20261118T14"));
        }
        for (String enumerated : provider.enumeratedFiles) {
            assertTrue("walk must not list the pruned year: " + enumerated, enumerated.contains("/year=2025/"));
        }
    }

    public void testGlobstarFileNameLikeStillHonorsMaxListedObjects() {
        List<StorageEntry> tree = new ArrayList<>();
        tree.add(entry("s3://bucket/data/year=2024/old.parquet", 100));
        for (int i = 0; i < 15; i++) {
            String hour = i >= 12 ? "14" : "15";
            tree.add(entry("s3://bucket/data/year=2025/acct_fl_20261118T" + hour + "05Z_" + i + ".log.gz", 100));
        }
        var hints = List.of(
            hint("year", PartitionFilterHintExtractor.Operator.EQUALS, 2025),
            hint(FileMetadataColumns.NAME, PartitionFilterHintExtractor.Operator.LIKE, "*_20261118T14*")
        );
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> GlobExpander.expand("s3://bucket/data/**", new TreeStubProvider(tree), hints, HIVE_ON, 100, MAX, 10)
        );
        assertThat(e.getMessage(), containsString("esql.external.max_listed_objects"));
        assertThat(e.getMessage(), not(containsString("esql.external.max_discovered_files")));
    }

    public void testGlobstarFileNameLikeAllMissKeepsSurvivingFolderStash() throws IOException {
        List<StorageEntry> tree = new ArrayList<>();
        tree.add(entry("s3://bucket/data/year=2024/old.parquet", 100));
        for (int i = 0; i < 15; i++) {
            tree.add(entry("s3://bucket/data/year=2025/acct_fl_20261118T1505Z_" + i + ".log.gz", 100));
        }
        var hints = List.of(
            hint("year", PartitionFilterHintExtractor.Operator.EQUALS, 2025),
            hint(FileMetadataColumns.NAME, PartitionFilterHintExtractor.Operator.LIKE, "*_20261118T14*")
        );
        FileList result = GlobExpander.expand("s3://bucket/data/**", new TreeStubProvider(tree), hints, HIVE_ON, 10, MAX);
        assertEquals(1, result.fileCount());
        assertFalse(result.isInferenceAnchor());
        assertTrue(result.path(0).toString().contains("year=2025"));
    }

    public void testExpandGlobFileModifiedHintPrunesAtListingWalk() throws IOException {
        Instant old = Instant.parse("2020-01-01T00:00:00Z");
        Instant mid = Instant.parse("2023-06-15T00:00:00Z");
        Instant newer = Instant.parse("2025-03-01T00:00:00Z");
        List<StorageEntry> listing = List.of(
            new StorageEntry(StoragePath.of("s3://bucket/data/old.parquet"), 100, old),
            new StorageEntry(StoragePath.of("s3://bucket/data/mid.parquet"), 100, mid),
            new StorageEntry(StoragePath.of("s3://bucket/data/new.parquet"), 100, newer)
        );
        StubProvider provider = new StubProvider(listing);
        var hints = List.of(hint(FileMetadataColumns.MODIFIED, PartitionFilterHintExtractor.Operator.GREATER_THAN, "2022-01-01T00:00:00Z"));

        FileList result = GlobExpander.expandGlob(
            "s3://bucket/data/*.parquet",
            provider,
            hints,
            HIVE_ON,
            Integer.MAX_VALUE,
            Integer.MAX_VALUE
        );

        assertEquals(2, result.fileCount());
        List<String> paths = new ArrayList<>();
        for (int i = 0; i < result.fileCount(); i++) {
            paths.add(result.path(i).toString());
        }
        assertFalse(paths.contains("s3://bucket/data/old.parquet"));
        assertTrue(paths.contains("s3://bucket/data/mid.parquet"));
        assertTrue(paths.contains("s3://bucket/data/new.parquet"));
    }

    public void testExpandGlobExceedsMaxDiscoveredFilesThrowsWithoutFileHints() {
        List<StorageEntry> listing = new ArrayList<>();
        for (int i = 0; i < 15; i++) {
            listing.add(entry("s3://bucket/data/file" + i + ".parquet", i >= 12 ? 1000 : 10));
        }
        StubProvider provider = new StubProvider(listing);

        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> GlobExpander.expandGlob("s3://bucket/data/*.parquet", provider, null, HIVE_ON, 10, Integer.MAX_VALUE)
        );
        assertThat(e.getMessage(), containsString("Glob pattern discovered too many files"));
        assertThat(e.getMessage(), containsString("limit 10"));
        assertThat(e.getMessage(), containsString("esql.external.max_discovered_files"));
        assertThat(e.getMessage(), not(containsString("esql.external.max_listed_objects")));
    }

    public void testExpandGlobExceedsMaxListedObjectsThrowsDistinctError() {
        List<StorageEntry> listing = new ArrayList<>();
        for (int i = 0; i < 15; i++) {
            listing.add(entry("s3://bucket/data/file" + i + ".parquet", i == 0 ? 1000 : 10));
        }
        StubProvider provider = new StubProvider(listing);
        var hints = List.of(hint(FileMetadataColumns.SIZE, PartitionFilterHintExtractor.Operator.GREATER_THAN, 100));

        // Walk cap is above the discovered cap so a broken _file.* filter would hit discovered first.
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> GlobExpander.expandGlob("s3://bucket/data/*.parquet", provider, hints, HIVE_ON, 3, Integer.MAX_VALUE, 10)
        );
        assertThat(e.getMessage(), containsString("listed too many objects"));
        assertThat(e.getMessage(), containsString("limit 10"));
        assertThat(e.getMessage(), containsString("esql.external.max_listed_objects"));
        assertThat(e.getMessage(), not(containsString("esql.external.max_discovered_files")));
        assertThat(e.getMessage(), not(containsString("folder walk")));
    }

    /**
     * A globstar walk that reaches a hinted key but prunes nothing still falls through to a flat listing.
     * When that listing then hits {@code max_listed_objects}, the error names the unfiltered key and the
     * hinted key that matched every folder.
     */
    public void testListedObjectsCapAfterWalkWithdrawNamesUnfilteredKeys() {
        assertListedObjectsCapAfterWalkWithdraw(false);
    }

    public void testListedObjectsCapAfterWalkWithdrawNamesUnfilteredKeysAsync() throws Exception {
        assertListedObjectsCapAfterWalkWithdraw(true);
    }

    private void assertListedObjectsCapAfterWalkWithdraw(boolean async) {
        TreeStubProvider provider = new TreeStubProvider(
            List.of(
                entry("s3://bucket/logs/account=a1/year=2024/a.parquet", 100),
                entry("s3://bucket/logs/account=a2/year=2024/b.parquet", 100)
            )
        );
        var hints = List.of(hint("year", PartitionFilterHintExtractor.Operator.EQUALS, 2024));

        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> {
            if (async) {
                expandSync("s3://bucket/logs/**", provider, hints, HIVE_ON, MAX, MAX, 1, Integer.MAX_VALUE, 4, () -> false);
            } else {
                GlobExpander.expand("s3://bucket/logs/**", provider, hints, HIVE_ON, MAX, MAX, 1);
            }
        });
        assertThat(e.getMessage(), containsString("listed too many objects"));
        assertThat(e.getMessage(), containsString("esql.external.max_listed_objects"));
        assertThat(e.getMessage(), containsString("nothing was pruned"));
        assertThat(e.getMessage(), containsString("No filter on [account]"));
        assertThat(e.getMessage(), containsString("[year] matched every folder"));
        assertThat(e.getMessage(), not(containsString("did not reach [year]")));
        assertThat(e.getMessage(), containsString("folder walk"));
        assertThat(e.getMessage(), not(containsString("did not bind to a folder")));
    }

    /**
     * Directory-ceiling withdraw, then a flat listing hits {@code max_listed_objects}. The error names the
     * ceiling and the keys the walk listed without a filter, so raising the object cap is not the only hint.
     */
    public void testListedObjectsCapAfterDirectoryCeilingNamesUnfilteredKeys() {
        List<StorageEntry> tree = new ArrayList<>();
        for (int a = 0; a < 5; a++) {
            for (int r = 0; r < 5; r++) {
                tree.add(entry("s3://bucket/logs/account=a" + a + "/region=r" + r + "/year=2024/f.parquet", 100));
                tree.add(entry("s3://bucket/logs/account=a" + a + "/region=r" + r + "/year=2025/f.parquet", 100));
            }
        }
        TreeStubProvider provider = new TreeStubProvider(tree);
        var hints = List.of(hint("year", PartitionFilterHintExtractor.Operator.EQUALS, 2024));

        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> GlobExpander.expand(
                "s3://bucket/logs/account=*/region=*/year=*/*.parquet",
                provider,
                hints,
                HIVE_ON,
                MAX,
                MAX,
                10,
                ListingExtents.UNBOUNDED,
                PlanningMemory.NONE,
                GlobExpander.NEVER_CANCELLED,
                null,
                8
            )
        );
        assertThat(e.getMessage(), containsString("listed too many objects"));
        assertThat(e.getMessage(), containsString("esql.external.max_listed_objects"));
        assertThat(e.getMessage(), containsString("esql.external.max_directory_listings"));
        assertThat(e.getMessage(), containsString("No filter on [account, region]"));
        assertThat(e.getMessage(), containsString("nothing was pruned"));
    }

    /**
     * A hinted key that keeps every folder does not prune. The later object-cap error names that key so
     * the user can add a tighter filter.
     */
    public void testListedObjectsCapNamesHintedKeyThatMatchedEveryFolder() {
        TreeStubProvider provider = new TreeStubProvider(
            List.of(entry("s3://bucket/data/year=2024/a.parquet", 100), entry("s3://bucket/data/year=2025/b.parquet", 100))
        );
        var hints = List.of(hint("year", PartitionFilterHintExtractor.Operator.IN, 2024, 2025));

        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> GlobExpander.expand("s3://bucket/data/**", provider, hints, HIVE_ON, MAX, MAX, 1)
        );
        assertThat(e.getMessage(), containsString("listed too many objects"));
        assertThat(e.getMessage(), containsString("[year] matched every folder"));
    }

    /**
     * A temporal folder-range is already a filter. The cap error must not tell the user to add one on
     * a key the range bound, and a broad IN plus a narrower range must not say the IN matched every folder.
     */
    public void testDiscoveredFilesCapDoesNotCallRangeBoundKeyUnfiltered() {
        TreeStubProvider provider = new TreeStubProvider(templateYearCapTree());
        FolderRangePredicate yearRange = yearEquals("2024");

        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> GlobExpander.expand(
                "s3://bucket/logs/*/*.parquet",
                provider,
                null,
                TEMPLATE_YEAR,
                1,
                MAX,
                MAX,
                ListingExtents.UNBOUNDED,
                PlanningMemory.NONE,
                GlobExpander.NEVER_CANCELLED,
                yearRange
            )
        );
        assertThat(e.getMessage(), containsString("folder walk"));
        assertThat(e.getMessage(), containsString("pruned [year]"));
        assertThat(e.getMessage(), not(containsString("No filter on [year]")));
        assertThat(e.getMessage(), not(containsString("matched every folder")));
    }

    public void testDiscoveredFilesCapDoesNotClaimRangePrunedKeyMatchedEveryFolder() {
        TreeStubProvider provider = new TreeStubProvider(templateYearCapTree());
        var hints = List.of(hint("year", PartitionFilterHintExtractor.Operator.IN, 2024, 2025));
        FolderRangePredicate yearRange = yearEquals("2024");

        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> GlobExpander.expand(
                "s3://bucket/logs/*/*.parquet",
                provider,
                hints,
                TEMPLATE_YEAR,
                1,
                MAX,
                MAX,
                ListingExtents.UNBOUNDED,
                PlanningMemory.NONE,
                GlobExpander.NEVER_CANCELLED,
                yearRange
            )
        );
        assertThat(e.getMessage(), containsString("pruned [year]"));
        assertThat(e.getMessage(), not(containsString("[year] matched every folder")));
    }

    /**
     * A deferred peek that {@code listChildren} cannot buffer is not a directory-budget miss.
     * The later object-cap error must say directories could not be listed, not the listing cap.
     */
    public void testListedObjectsCapAfterPeekTooWideDoesNotBlameDirectoryBudget() {
        ListingWalkHarness provider = new ListingWalkHarness(
            List.of(
                entry("s3://bucket/logs/account=a1/region=keep/year=2024/a.parquet", 100),
                entry("s3://bucket/logs/account=a1/region=drop/year=2024/b.parquet", 100),
                entry("s3://bucket/logs/account=a2/region=keep/year=2024/c.parquet", 100)
            )
        );
        provider.setNullListChildrenContaining("region=drop");
        var hints = List.of(
            hint("region", PartitionFilterHintExtractor.Operator.EQUALS, "keep"),
            hint("year", PartitionFilterHintExtractor.Operator.EQUALS, 2024)
        );

        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> GlobExpander.expand("s3://bucket/logs/account=*/region=*/year=*/*.parquet", provider, hints, HIVE_ON, MAX, MAX, 1)
        );
        assertThat(e.getMessage(), containsString("listed too many objects"));
        assertThat(e.getMessage(), containsString("could not list directories"));
        assertThat(e.getMessage(), not(containsString("max_directory_listings")));
    }

    /**
     * Last hinted key resolved with a next unlisted batch that would exceed the directory budget.
     * That batch is not requested, so a later object-cap error must not cite {@code max_directory_listings}.
     */
    public void testListedObjectsCapAfterLastHintDoesNotBlameUnusedDirectoryBudget() {
        TreeStubProvider provider = new TreeStubProvider(templateYearCapTree());
        var hints = List.of(hint("year", PartitionFilterHintExtractor.Operator.IN, 2024, 2025));

        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> GlobExpander.expand(
                "s3://bucket/logs/*/*.parquet",
                provider,
                hints,
                TEMPLATE_YEAR,
                MAX,
                MAX,
                1,
                ListingExtents.UNBOUNDED,
                PlanningMemory.NONE,
                GlobExpander.NEVER_CANCELLED,
                null,
                2
            )
        );
        assertThat(e.getMessage(), containsString("listed too many objects"));
        assertThat(e.getMessage(), not(containsString("max_directory_listings")));
    }

    private static List<StorageEntry> templateYearCapTree() {
        return List.of(
            entry("s3://bucket/logs/2024/a.parquet", 100),
            entry("s3://bucket/logs/2024/b.parquet", 100),
            entry("s3://bucket/logs/2025/c.parquet", 100)
        );
    }

    private static FolderRangePredicate yearEquals(String year) {
        return new FolderRangePredicate() {
            @Override
            public boolean mayContain(Map<String, String> boundKeyValues) {
                String value = boundKeyValues.get("year");
                return value == null || year.equals(value);
            }

            @Override
            public String identity() {
                return "year=" + year;
            }

            @Override
            public List<String> bindKeys() {
                return List.of("year");
            }
        };
    }

    @TestLogging(
        value = "org.elasticsearch.xpack.esql.datasources.glob.GlobExpander:DEBUG",
        reason = "withdraw without a cap still logs why the walk did not narrow"
    )
    public void testWalkWithdrawWithoutFailingLogsDiagnostics() throws IOException {
        TreeStubProvider provider = new TreeStubProvider(
            List.of(
                entry("s3://bucket/logs/account=a1/year=2024/a.parquet", 100),
                entry("s3://bucket/logs/account=a2/year=2024/b.parquet", 100)
            )
        );
        var hints = List.of(hint("year", PartitionFilterHintExtractor.Operator.EQUALS, 2024));
        try (MockLog mockLog = MockLog.capture(GlobExpander.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "withdraw",
                    GlobExpander.class.getCanonicalName(),
                    Level.DEBUG,
                    "withdrew: The folder walk stopped"
                )
            );
            FileList result = GlobExpander.expand("s3://bucket/logs/**", provider, hints, HIVE_ON, MAX, MAX);
            assertEquals(2, result.fileCount());
            mockLog.assertAllExpectationsMatched();
        }
    }

    public void testExpandGlobAtExactListedObjectsLimitSucceeds() throws IOException {
        List<StorageEntry> listing = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            listing.add(entry("s3://bucket/data/file" + i + ".parquet", 100));
        }
        StubProvider provider = new StubProvider(listing);

        FileList result = GlobExpander.expandGlob("s3://bucket/data/*.parquet", provider, null, HIVE_ON, 10, Integer.MAX_VALUE, 5);
        assertTrue(result.isResolved());
        assertEquals(5, result.fileCount());
    }

    public void testExpandCommaSeparatedGlobalCapAcrossSegments() {
        List<StorageEntry> listing = new ArrayList<>();
        for (int i = 0; i < 8; i++) {
            listing.add(entry("s3://bucket/data/file" + i + ".parquet", 100));
        }
        StubProvider provider = new StubProvider(listing);
        provider.existingPaths.add("s3://bucket/extra1.parquet");
        provider.existingPaths.add("s3://bucket/extra2.parquet");
        provider.existingPaths.add("s3://bucket/extra3.parquet");

        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> GlobExpander.expandCommaSeparated(
                "s3://bucket/data/*.parquet, s3://bucket/extra1.parquet, s3://bucket/extra2.parquet, s3://bucket/extra3.parquet",
                provider,
                null,
                HIVE_ON,
                9,
                Integer.MAX_VALUE
            )
        );
        assertThat(e.getMessage(), containsString("Glob pattern discovered too many files"));
    }

    // -- brace-only HeadObject discovery --

    public void testExpandGlobBraceOnlyUsesExists() throws IOException {
        StubProvider provider = new StubProvider(List.of());
        provider.existingPaths.add("s3://bucket/a.parquet");
        provider.existingPaths.add("s3://bucket/b.parquet");

        FileList result = GlobExpander.expandGlob("s3://bucket/{a,b}.parquet", provider, null, HIVE_ON);
        assertTrue(result.isResolved());
        assertEquals(2, result.fileCount());
        assertEquals("s3://bucket/a.parquet", result.path(0).toString());
        assertEquals("s3://bucket/b.parquet", result.path(1).toString());
    }

    /**
     * An object found by an existence probe, and so never read, is listed under the version the probe saw. A provider that
     * reports a version only from a read would list every probed file unversioned, and its footer would never be cached.
     */
    public void testEnumeratedGlobEntriesCarryTheProbedVersion() throws IOException {
        StubProvider provider = new StubProvider(List.of());
        provider.existingPaths.add("s3://bucket/a.parquet");
        provider.existingPaths.add("s3://bucket/b.parquet");
        provider.probedVersions.put("s3://bucket/a.parquet", "etag-a");
        provider.probedVersions.put("s3://bucket/b.parquet", "etag-b");

        FileList result = GlobExpander.expandGlob("s3://bucket/{a,b}.parquet", provider, null, HIVE_ON);
        assertEquals(2, result.fileCount());
        assertEquals("etag-a", result.version(0));
        assertEquals("etag-b", result.version(1));
    }

    public void testExpandGlobBraceOnlyMissingFileSkipped() throws IOException {
        StubProvider provider = new StubProvider(List.of());
        provider.existingPaths.add("s3://bucket/a.parquet");
        provider.existingPaths.add("s3://bucket/c.parquet");

        FileList result = GlobExpander.expandGlob("s3://bucket/{a,b,c}.parquet", provider, null, HIVE_ON);
        assertTrue(result.isResolved());
        assertEquals(2, result.fileCount());
    }

    public void testExpandGlobBraceOnlyAllMissingReturnsEmpty() throws IOException {
        StubProvider provider = new StubProvider(List.of());

        FileList result = GlobExpander.expandGlob("s3://bucket/{a,b}.parquet", provider, null, HIVE_ON);
        assertTrue(result.isEmpty());
    }

    public void testExpandGlobBraceWithWildcardFallsBackToListing() throws IOException {
        List<StorageEntry> listing = List.of(entry("s3://bucket/a/file.parquet", 100), entry("s3://bucket/b/file.parquet", 200));
        StubProvider provider = new StubProvider(listing);

        FileList result = GlobExpander.expandGlob("s3://bucket/{a,b}/*.parquet", provider, null, HIVE_ON);
        assertTrue(result.isResolved());
        assertEquals(2, result.fileCount());
    }

    public void testExpandGlobBraceExceedsCapFallsBackToListing() throws IOException {
        StringBuilder pattern = new StringBuilder("s3://bucket/{");
        List<StorageEntry> listing = new ArrayList<>();
        for (int i = 0; i < 200; i++) {
            if (i > 0) pattern.append(',');
            pattern.append("file").append(i);
            listing.add(entry("s3://bucket/file" + i + ".parquet", 100));
        }
        pattern.append("}.parquet");
        StubProvider provider = new StubProvider(listing);

        FileList result = GlobExpander.expandGlob(pattern.toString(), provider, null, HIVE_ON, 10000, 5);
        assertTrue(result.isResolved());
        assertEquals(200, result.fileCount());
    }

    public void testExpandGlobBraceOnlyWithHiveSegments() throws IOException {
        StubProvider provider = new StubProvider(List.of());
        provider.existingPaths.add("s3://bucket/year=2024/data.parquet");
        provider.existingPaths.add("s3://bucket/year=2025/data.parquet");

        FileList result = GlobExpander.expandGlob("s3://bucket/year={2024,2025}/data.parquet", provider, null, HIVE_ON);
        assertTrue(result.isResolved());
        assertEquals(2, result.fileCount());
    }

    // -- fully-resolved hint pattern --

    public void testExpandGlobFullyResolvedByHintsFindsFile() throws IOException {
        StubProvider provider = new StubProvider(List.of());
        provider.existingPaths.add("s3://bucket/year=2024/data.parquet");

        var hints = List.of(hint("year", PartitionFilterHintExtractor.Operator.EQUALS, "2024"));
        FileList result = GlobExpander.expandGlob("s3://bucket/year=*/data.parquet", provider, hints, HIVE_ON);
        assertTrue(result.isResolved());
        assertEquals(1, result.fileCount());
        assertEquals("s3://bucket/year=2024/data.parquet", result.path(0).toString());
    }

    public void testExpandGlobFullyResolvedByHintsFileMissing() throws IOException {
        StubProvider provider = new StubProvider(List.of());

        var hints = List.of(hint("year", PartitionFilterHintExtractor.Operator.EQUALS, "2024"));
        FileList result = GlobExpander.expandGlob("s3://bucket/year=*/data.parquet", provider, hints, HIVE_ON);
        assertTrue(result.isEmpty());
    }

    public void testExpandGlobFullyResolvedByHintsPreservesPartitionMetadata() throws IOException {
        StubProvider provider = new StubProvider(List.of());
        provider.existingPaths.add("s3://bucket/year=2024/data.parquet");

        var hints = List.of(hint("year", PartitionFilterHintExtractor.Operator.EQUALS, "2024"));
        FileList result = GlobExpander.expandGlob("s3://bucket/year=*/data.parquet", provider, hints, HIVE_ON);
        assertTrue(result.isResolved());
        assertNotNull(result.partitionMetadata());
        assertTrue(result.partitionMetadata().partitionColumns().containsKey("year"));
    }

    public void testExpandGlobLiteralWithoutHintsStillReturnsUnresolved() throws IOException {
        StubProvider provider = new StubProvider(List.of());
        FileList result = GlobExpander.expandGlob("s3://bucket/year=2024/data.parquet", provider, null, HIVE_ON);
        assertFalse(result.isResolved());
    }

    public void testExpandGlobPartiallyResolvedByHintsContinuesWithListing() throws IOException {
        List<StorageEntry> listing = List.of(
            entry("s3://bucket/year=2024/file1.parquet", 100),
            entry("s3://bucket/year=2024/file2.parquet", 200)
        );
        StubProvider provider = new StubProvider(listing);

        var hints = List.of(hint("year", PartitionFilterHintExtractor.Operator.EQUALS, 2024));
        FileList result = GlobExpander.expandGlob("s3://bucket/year=*/*.parquet", provider, hints, HIVE_ON);
        assertTrue(result.isResolved());
        assertEquals(2, result.fileCount());
    }

    // -- hints that prune every folder keep one inference-anchor file --

    /**
     * The rewritten glob names a folder that does not exist. One inference-anchor file is kept so the
     * resolver can infer schema; the row filter still yields zero rows. Three files at cap 2 must not throw.
     */
    public void testHintPruningListingToEmptyKeepsOneAnchor() throws IOException {
        PrefixAwareStubProvider provider = new PrefixAwareStubProvider(
            Map.of(
                "s3://bucket/data/",
                List.of(
                    entry("s3://bucket/data/year=2024/a.parquet", 100),
                    entry("s3://bucket/data/year=2024/b.parquet", 100),
                    entry("s3://bucket/data/year=2025/c.parquet", 100)
                )
            )
        );

        var hints = List.of(hint("year", PartitionFilterHintExtractor.Operator.EQUALS, 2099));
        FileList result = GlobExpander.expand("s3://bucket/data/year=*/*.parquet", provider, hints, HIVE_ON, 2, MAX);

        assertEquals(1, result.fileCount());
        assertTrue(result.isInferenceAnchor());
        assertEquals("s3://bucket/data/year=2024/a.parquet", result.path(0).toString());
    }

    /**
     * Integer {@code month == 6} leaves {@code month=*}. The typed filter keeps Hive's zero-padded
     * {@code month=06} instead of listing a guessed {@code month=6} folder that is empty.
     */
    public void testZeroPaddedFolderAgainstUnpaddedHintFallsBack() throws IOException {
        PrefixAwareStubProvider provider = new PrefixAwareStubProvider(
            Map.of("s3://bucket/data/", List.of(entry("s3://bucket/data/month=06/a.parquet", 100)))
        );

        var hints = List.of(hint("month", PartitionFilterHintExtractor.Operator.EQUALS, 6));
        FileList result = GlobExpander.expand("s3://bucket/data/month=*/*.parquet", provider, hints, HIVE_ON, MAX, MAX);

        assertEquals("the zero-padded folder must still be listed", 1, result.fileCount());
        assertEquals("s3://bucket/data/month=06/a.parquet", result.path(0).toString());
    }

    /**
     * Integer {@code year == 2099} leaves {@code year=*}. The parent is listed, the typed filter keeps nothing, and
     * one inference-anchor file is retained. Cap 2 must not throw.
     */
    public void testHintNarrowedPrefixThatThrowsKeepsOneAnchor() throws IOException {
        PrefixAwareStubProvider provider = new PrefixAwareStubProvider(
            Map.of(
                "s3://bucket/data/",
                List.of(
                    entry("s3://bucket/data/year=2024/a.parquet", 100),
                    entry("s3://bucket/data/year=2024/b.parquet", 100),
                    entry("s3://bucket/data/year=2025/c.parquet", 100)
                )
            )
        );
        provider.throwOnUnknownPrefix = true;

        var hints = List.of(hint("year", PartitionFilterHintExtractor.Operator.EQUALS, 2099));
        FileList result = GlobExpander.expand("s3://bucket/data/year=*/*.parquet", provider, hints, HIVE_ON, 2, MAX);

        assertEquals(1, result.fileCount());
        assertTrue(result.isInferenceAnchor());
    }

    /**
     * The {@code _file.*} filters are exact — an all-pruned result is genuinely zero rows, with no spelling to
     * disambiguate — so an all-pruned listing retains one file as a schema-inference anchor (the resolver needs
     * an anchor and the row filter still yields zero rows) rather than re-listed. The listing must not be
     * recomputed a second time.
     */
    public void testFileMetadataPruneToEmptyRetainsAnchorWithoutRelisting() throws IOException {
        PrefixAwareStubProvider provider = new PrefixAwareStubProvider(
            Map.of("s3://bucket/data/", List.of(entry("s3://bucket/data/a.parquet", 100), entry("s3://bucket/data/b.parquet", 200)))
        );

        var hints = List.of(hint(FileMetadataColumns.NAME, PartitionFilterHintExtractor.Operator.EQUALS, "nope.parquet"));
        FileList result = GlobExpander.expand("s3://bucket/data/*.parquet", provider, hints, HIVE_ON, MAX, MAX);

        assertEquals(1, result.fileCount());
        assertEquals("s3://bucket/data/a.parquet", result.path(0).toString());
        assertEquals("an exact _file.* prune is retained in one listing pass, not re-listed", 1, provider.listCallCount);
    }

    public void testFileMetadataLikePruneToEmptyRetainsAnchorWithoutRelisting() throws IOException {
        PrefixAwareStubProvider provider = new PrefixAwareStubProvider(
            Map.of("s3://bucket/data/", List.of(entry("s3://bucket/data/a.parquet", 100), entry("s3://bucket/data/b.parquet", 200)))
        );

        var hints = List.of(hint(FileMetadataColumns.NAME, PartitionFilterHintExtractor.Operator.LIKE, "*_20261118T14*"));
        FileList result = GlobExpander.expand("s3://bucket/data/*.parquet", provider, hints, HIVE_ON, MAX, MAX);

        assertEquals(1, result.fileCount());
        assertEquals("s3://bucket/data/a.parquet", result.path(0).toString());
        assertEquals("an all-filtered LIKE prune keeps one inference-anchor file in one listing pass", 1, provider.listCallCount);
    }

    /**
     * A rewrite that finds files, then {@code _file.*} prunes them all, must keep the one-file anchor and not
     * treat that emptiness as a spelling miss. The fallback would re-list the un-rewritten prefix.
     */
    public void testRewriteHitFileMetadataMissRetainsAnchorWithoutRelisting() throws IOException {
        PrefixAwareStubProvider provider = new PrefixAwareStubProvider(
            Map.of(
                "s3://bucket/data/year=2024/",
                List.of(entry("s3://bucket/data/year=2024/a.parquet", 100), entry("s3://bucket/data/year=2024/b.parquet", 200))
            )
        );

        var hints = List.of(
            hint("year", PartitionFilterHintExtractor.Operator.EQUALS, "2024"),
            hint(FileMetadataColumns.NAME, PartitionFilterHintExtractor.Operator.EQUALS, "nope.parquet")
        );
        FileList result = GlobExpander.expand("s3://bucket/data/year=*/*.parquet", provider, hints, HIVE_ON, MAX, MAX);

        assertEquals(1, result.fileCount());
        assertEquals("s3://bucket/data/year=2024/a.parquet", result.path(0).toString());
        assertEquals("a rewrite hit plus an exact _file.* miss must not re-list the un-rewritten glob", 1, provider.listCallCount);
    }

    /**
     * Once earlier comma segments have filled {@code max_discovered_files}, later globs must not expand.
     * A rewrite-hit {@code _file.*} miss on a remaining budget of 0 would otherwise look empty, fall back
     * to the un-rewritten prefix, keep a file from another partition, and throw {@code limit 0}.
     */
    public void testCommaSkipsLaterGlobsOnceDiscoveredCapIsFilled() throws IOException {
        PrefixAwareStubProvider provider = new PrefixAwareStubProvider(
            Map.of(
                "s3://bucket/a/",
                List.of(entry("s3://bucket/a/x.parquet", 1000)),
                "s3://bucket/b/year=2024/",
                List.of(entry("s3://bucket/b/year=2024/small.parquet", 10)),
                "s3://bucket/b/",
                List.of(entry("s3://bucket/b/year=2024/small.parquet", 10), entry("s3://bucket/b/year=2025/big.parquet", 2000))
            )
        );

        var hints = List.of(
            hint("year", PartitionFilterHintExtractor.Operator.EQUALS, 2024),
            hint(FileMetadataColumns.SIZE, PartitionFilterHintExtractor.Operator.GREATER_THAN, 100)
        );
        FileList result = GlobExpander.expand("s3://bucket/a/*.parquet,s3://bucket/b/year=*/*.parquet", provider, hints, HIVE_ON, 1, MAX);

        assertEquals(1, result.fileCount());
        assertEquals("s3://bucket/a/x.parquet", result.path(0).toString());
        assertEquals("the second glob must not be listed after the kept-files cap is full", 1, provider.listCallCount);
    }

    /**
     * A comma segment a rewrite narrows to empty must fall back on its own, not be masked by another segment that
     * still matches. Without per-segment fallback the {@code a/month=06} files are silently dropped while {@code b/}
     * keeps the aggregate non-empty.
     */
    public void testCommaSegmentRewrittenToEmptyFallsBackForThatSegment() throws IOException {
        PrefixAwareStubProvider provider = new PrefixAwareStubProvider(
            Map.of(
                "s3://bucket/a/",
                List.of(entry("s3://bucket/a/month=06/x.parquet", 100)),
                "s3://bucket/b/",
                List.of(entry("s3://bucket/b/y.parquet", 200))
            )
        );

        var hints = List.of(hint("month", PartitionFilterHintExtractor.Operator.EQUALS, 6));
        FileList result = GlobExpander.expand(
            "s3://bucket/a/month=*/*.parquet,s3://bucket/b/*.parquet",
            provider,
            hints,
            HIVE_ON,
            MAX,
            MAX
        );

        List<String> paths = new ArrayList<>();
        for (int i = 0; i < result.fileCount(); i++) {
            paths.add(result.path(i).toString());
        }
        assertEquals("the pruned segment's zero-padded file must survive alongside the other segment", 2, result.fileCount());
        assertTrue(paths.contains("s3://bucket/a/month=06/x.parquet"));
        assertTrue(paths.contains("s3://bucket/b/y.parquet"));
    }

    /**
     * A single glob with an IN-list mixing single- and multi-digit values on a zero-padded partition. `month=11`
     * matches the rewrite so the listing is non-empty and the empty-fallback never fires; without the zero-padded
     * spelling in the brace, `month=06` is silently dropped even though the row filter would keep it. (Same wrong-data
     * class as the human-reviewed comma bug, single-glob form.)
     */
    public void testInListMixedDigitValuesMatchZeroPaddedFolders() throws IOException {
        PrefixAwareStubProvider provider = new PrefixAwareStubProvider(
            Map.of(
                "s3://bucket/data/",
                List.of(entry("s3://bucket/data/month=06/a.parquet", 100), entry("s3://bucket/data/month=11/b.parquet", 200))
            )
        );

        var hints = List.of(hint("month", PartitionFilterHintExtractor.Operator.IN, 6, 11));
        FileList result = GlobExpander.expand("s3://bucket/data/month=*/*.parquet", provider, hints, HIVE_ON, MAX, MAX);

        List<String> paths = new ArrayList<>();
        for (int i = 0; i < result.fileCount(); i++) {
            paths.add(result.path(i).toString());
        }
        assertEquals("the zero-padded month=06 must be listed alongside month=11", 2, result.fileCount());
        assertTrue(paths.contains("s3://bucket/data/month=06/a.parquet"));
        assertTrue(paths.contains("s3://bucket/data/month=11/b.parquet"));
    }

    /** The local-filesystem flavor of the per-segment fallback: the rewritten segment prefix throws. */
    public void testCommaSegmentRewrittenPrefixThatThrowsFallsBack() throws IOException {
        PrefixAwareStubProvider provider = new PrefixAwareStubProvider(
            Map.of(
                "s3://bucket/a/",
                List.of(entry("s3://bucket/a/month=06/x.parquet", 100)),
                "s3://bucket/b/",
                List.of(entry("s3://bucket/b/y.parquet", 200))
            )
        );
        provider.throwOnUnknownPrefix = true;

        var hints = List.of(hint("month", PartitionFilterHintExtractor.Operator.EQUALS, 6));
        FileList result = GlobExpander.expand(
            "s3://bucket/a/month=*/*.parquet,s3://bucket/b/*.parquet",
            provider,
            hints,
            HIVE_ON,
            MAX,
            MAX
        );

        assertEquals(2, result.fileCount());
    }

    /**
     * Integer {@code month == 6} leaves {@code month=*}. The typed filter keeps {@code month=06} only.
     * {@code _file.size > 100} still drops the small file, and {@code month=07} stays out.
     */
    public void testRewriteFallbackKeepsFileMetadataFilter() throws IOException {
        PrefixAwareStubProvider provider = new PrefixAwareStubProvider(
            Map.of(
                "s3://bucket/data/",
                List.of(
                    entry("s3://bucket/data/month=06/big.parquet", 200),
                    entry("s3://bucket/data/month=06/small.parquet", 10),
                    entry("s3://bucket/data/month=07/other.parquet", 300)
                )
            )
        );

        var hints = List.of(
            hint("month", PartitionFilterHintExtractor.Operator.EQUALS, 6),
            hint(FileMetadataColumns.SIZE, PartitionFilterHintExtractor.Operator.GREATER_THAN, 100)
        );
        FileList result = GlobExpander.expand("s3://bucket/data/month=*/*.parquet", provider, hints, HIVE_ON, MAX, MAX);

        assertEquals(List.of("s3://bucket/data/month=06/big.parquet"), paths(result));
        assertEquals(List.of("s3://bucket/data/"), provider.listedPrefixes);
    }

    /**
     * Integer {@code month == 6} leaves {@code month=*}. Five files sit under the parent and the cap is 4, so an
     * unfiltered listing would throw. The typed filter keeps the two {@code month=06} files. The parent is listed
     * once; there is no splice of {@code month=6}.
     */
    public void testPaddedMonthUnderCapKeepsOnlyMatchingFiles() throws IOException {
        PrefixAwareStubProvider provider = paddedMonthTree();
        var hints = List.of(hint("month", PartitionFilterHintExtractor.Operator.EQUALS, 6));

        FileList result = GlobExpander.expand("s3://bucket/data/month=*/*.parquet", provider, hints, HIVE_ON, 4, MAX);

        assertEquals(List.of("s3://bucket/data/month=06/a.parquet", "s3://bucket/data/month=06/b.parquet"), paths(result));
        assertEquals(List.of("s3://bucket/data/"), provider.listedPrefixes);
    }

    /** A one-element {@code IN (6)} leaves {@code month=*} the same way as {@code == 6} and keeps the same two padded files. */
    public void testPaddedMonthUnderCapKeepsOnlyMatchingFilesForOneValueIn() throws IOException {
        PrefixAwareStubProvider provider = paddedMonthTree();
        var hints = List.of(hint("month", PartitionFilterHintExtractor.Operator.IN, 6));

        FileList result = GlobExpander.expand("s3://bucket/data/month=*/*.parquet", provider, hints, HIVE_ON, 4, MAX);

        assertEquals(List.of("s3://bucket/data/month=06/a.parquet", "s3://bucket/data/month=06/b.parquet"), paths(result));
        assertEquals(List.of("s3://bucket/data/"), provider.listedPrefixes);
    }

    /**
     * Leading {@code month=*} walks when the provider can list children. {@link PrefixAwareStubProvider} cannot, so
     * the cap tests above stay on the flat value filter. Integer {@code month == 6} leaves {@code month=*}, so the
     * walk keeps {@code month=06} by typed value without listing the dataset root. An empty walk would suppress the
     * value filter and flat-list the parent, enumerating {@code month=07} and tripping a cap of 4.
     */
    public void testPaddedMonthWalkKeepsTypedMatchUnderCap() throws IOException {
        assertPaddedMonthWalkKeepsTypedMatch(PartitionFilterHintExtractor.Operator.EQUALS);
    }

    /** A one-element {@code IN (6)} takes the same walk with {@code month=*} still in the glob. */
    public void testPaddedMonthWalkKeepsTypedMatchUnderCapForOneValueIn() throws IOException {
        assertPaddedMonthWalkKeepsTypedMatch(PartitionFilterHintExtractor.Operator.IN);
    }

    /**
     * First glob segment is {@code *}, so the walk does not run and {@code month == 6} does not splice.
     * The flat value filter still keeps the two padded files and a cap of 4 must not throw.
     */
    public void testNonWalkableKeyedGlobIntegerEqualsKeepsPaddedMonthUnderCap() throws IOException {
        PrefixAwareStubProvider provider = nestedPaddedMonthTree();
        var hints = List.of(hint("month", PartitionFilterHintExtractor.Operator.EQUALS, 6));

        FileList result = GlobExpander.expand("s3://bucket/data/*/month=*/*.parquet", provider, hints, HIVE_ON, 4, MAX);

        assertEquals(List.of("s3://bucket/data/x/month=06/a.parquet", "s3://bucket/data/x/month=06/b.parquet"), paths(result));
        assertEquals(List.of("s3://bucket/data/"), provider.listedPrefixes);
    }

    /** A one-element {@code IN (6)} on a non-leading {@code month=*} glob keeps the same two padded files under cap 4. */
    public void testNonWalkableKeyedGlobIntegerInKeepsPaddedMonthUnderCap() throws IOException {
        PrefixAwareStubProvider provider = nestedPaddedMonthTree();
        var hints = List.of(hint("month", PartitionFilterHintExtractor.Operator.IN, 6));

        FileList result = GlobExpander.expand("s3://bucket/data/*/month=*/*.parquet", provider, hints, HIVE_ON, 4, MAX);

        assertEquals(List.of("s3://bucket/data/x/month=06/a.parquet", "s3://bucket/data/x/month=06/b.parquet"), paths(result));
        assertEquals(List.of("s3://bucket/data/"), provider.listedPrefixes);
    }

    /**
     * {@code region=*-x} is Hive-keyed but not walkable. Integer {@code month == 6} must still drop
     * {@code month=07} rather than list every month, and before the cap of 1 counts it.
     */
    public void testNonWalkableGlobbedHiveValueIntegerEqualsKeepsPaddedMonth() throws IOException {
        PrefixAwareStubProvider provider = new PrefixAwareStubProvider(
            Map.of(
                "s3://bucket/data/",
                List.of(
                    entry("s3://bucket/data/region=us-x/month=06/a.parquet", 100),
                    entry("s3://bucket/data/region=eu-x/month=07/b.parquet", 100)
                )
            )
        );
        var hints = List.of(hint("month", PartitionFilterHintExtractor.Operator.EQUALS, 6));

        FileList result = GlobExpander.expand("s3://bucket/data/region=*-x/month=*/*.parquet", provider, hints, HIVE_ON, 1, MAX);

        assertEquals(List.of("s3://bucket/data/region=us-x/month=06/a.parquet"), paths(result));
    }

    /**
     * Boolean {@code flag == true} on a non-leading {@code flag=*} glob keeps {@code TRUE} and drops {@code FALSE}.
     */
    public void testNonWalkableKeyedGlobBooleanEqualsKeepsUppercaseFolder() throws IOException {
        PrefixAwareStubProvider provider = new PrefixAwareStubProvider(
            Map.of(
                "s3://bucket/data/",
                List.of(entry("s3://bucket/data/x/flag=TRUE/a.parquet", 100), entry("s3://bucket/data/x/flag=FALSE/b.parquet", 100))
            )
        );
        var hints = List.of(hint("flag", PartitionFilterHintExtractor.Operator.EQUALS, true));

        FileList result = GlobExpander.expand("s3://bucket/data/*/flag=*/*.parquet", provider, hints, HIVE_ON, MAX, MAX);

        assertEquals(List.of("s3://bucket/data/x/flag=TRUE/a.parquet"), paths(result));
    }

    /**
     * Matching partition itself over the cap on a non-leading {@code month=*}. Three {@code month=06} files,
     * cap 2, still throws. The typed filter cannot hide a partition that is too large.
     */
    public void testNonWalkableKeyedGlobMatchingPartitionOverCapStillThrows() {
        PrefixAwareStubProvider provider = new PrefixAwareStubProvider(
            Map.of(
                "s3://bucket/data/",
                List.of(
                    entry("s3://bucket/data/x/month=06/a.parquet", 100),
                    entry("s3://bucket/data/x/month=06/b.parquet", 100),
                    entry("s3://bucket/data/x/month=06/c.parquet", 100)
                )
            )
        );
        var hints = List.of(hint("month", PartitionFilterHintExtractor.Operator.EQUALS, 6));

        var e = expectThrows(
            IllegalArgumentException.class,
            () -> GlobExpander.expand("s3://bucket/data/*/month=*/*.parquet", provider, hints, HIVE_ON, 2, MAX)
        );
        assertThat(e.getMessage(), containsString("discovered too many files"));
    }

    /**
     * Declared {@code keyword}, an all-digit account is text: the listing prunes on its spelling and the leading zero
     * survives. Inferred, it is a number a text literal cannot decide against, so nothing is pruned.
     */
    public void testDeclaredKeywordAccountPrunesAndKeepsItsSpelling() throws IOException {
        List<StorageEntry> tree = List.of(
            ListingWalkHarness.entry("s3://bucket/logs/account=012345678901/year=2026/a.parquet"),
            ListingWalkHarness.entry("s3://bucket/logs/account=12345678901/year=2026/b.parquet")
        );
        var hints = List.of(hint("account", PartitionFilterHintExtractor.Operator.IN, "012345678901", "000000000000"));
        @SuppressWarnings("checkstyle:EmptyJavadoc") // the glob's '/**/' is misread as Javadoc
        String glob = "s3://bucket/logs/**/*.parquet";
        Map<String, Object> declared = Map.of(PartitionConfig.CONFIG_PARTITION_TYPES, "account:keyword");

        FileList result = GlobExpander.expand(glob, new ListingWalkHarness(tree), hints, declared, MAX, MAX);

        assertEquals(List.of("s3://bucket/logs/account=012345678901/year=2026/a.parquet"), paths(result));
        assertEquals(Map.of("account", DataType.KEYWORD, "year", DataType.INTEGER), result.partitionMetadata().partitionColumns());
        assertEquals("012345678901", result.partitionMetadata().getValue(0, "account"));
        assertEquals(2, GlobExpander.expand(glob, new ListingWalkHarness(tree), hints, HIVE_ON, MAX, MAX).fileCount());
    }

    /**
     * A declared non-keyword column compares typed, so a string literal is one of several spellings of its value
     * and must not be spliced into the glob as the only folder to list.
     */
    public void testStringLiteralIsNotSplicedIntoADeclaredNonKeywordColumn() throws IOException {
        List<StorageEntry> tree = List.of(
            ListingWalkHarness.entry("s3://bucket/t/flag=true/a.parquet"),
            ListingWalkHarness.entry("s3://bucket/t/flag=TRUE/b.parquet")
        );
        var hints = List.of(hint("flag", PartitionFilterHintExtractor.Operator.EQUALS, "true"));
        String glob = "s3://bucket/t/flag=*/*.parquet";
        Map<String, Object> declared = Map.of(PartitionConfig.CONFIG_PARTITION_TYPES, "flag:boolean");

        assertEquals(2, GlobExpander.expand(glob, new ListingWalkHarness(tree), hints, declared, MAX, MAX).fileCount());
        assertEquals(
            "s3://bucket/t/flag=*/*.parquet",
            GlobExpander.rewriteGlobWithHints(glob, hints, PartitionConfig.fromConfig(declared))
        );
        assertEquals("s3://bucket/t/flag=true/*.parquet", GlobExpander.rewriteGlobWithHints(glob, hints, PartitionConfig.DEFAULT));
    }

    /** The cached listing carries the partition types, so two declarations over one glob are two listings. */
    public void testDiscriminatorMovesWithDeclaredPartitionTypes() {
        String pattern = "s3://bucket/data/year=*/*.parquet";
        String keyword = GlobExpander.listingCacheDiscriminator(
            pattern,
            null,
            Map.of(PartitionConfig.CONFIG_PARTITION_TYPES, "a:keyword,b:long")
        );
        assertNotEquals(GlobExpander.listingCacheDiscriminator(pattern, null, Map.of()), keyword);
        assertNotEquals(
            GlobExpander.listingCacheDiscriminator(pattern, null, Map.of(PartitionConfig.CONFIG_PARTITION_TYPES, "a:long,b:long")),
            keyword
        );
        assertEquals(
            GlobExpander.listingCacheDiscriminator(pattern, null, Map.of(PartitionConfig.CONFIG_PARTITION_TYPES, "b:long, a:keyword")),
            keyword
        );
    }

    /**
     * A glob of bare {@code *} levels names no partition key, but the folders do. {@code month == 2} keeps the two
     * {@code month=02} files of four under a cap of 2, off one flat listing of the prefix.
     */
    public void testBareStarGlobIntegerEqualsKeepsMatchingFoldersUnderCap() throws IOException {
        TreeStubProvider provider = new TreeStubProvider(wideHiveTree(2, 2, 1));
        var hints = List.of(hint("month", PartitionFilterHintExtractor.Operator.EQUALS, 2));

        FileList result = GlobExpander.expand(BARE_STAR_GLOB, provider, hints, HIVE_ON, 2, MAX);

        assertEquals(
            List.of("s3://bucket/data/year=2020/month=02/f0000.parquet", "s3://bucket/data/year=2021/month=02/f0000.parquet"),
            paths(result)
        );
        assertEquals(List.of("s3://bucket/data/"), provider.listedPrefixes);
        assertEquals("a bare * level does not walk", List.of(), provider.childListedPrefixes);
    }

    /** The matching partition itself over the cap still throws on a bare {@code *} glob. */
    public void testBareStarGlobMatchingPartitionOverCapStillThrows() {
        var hints = List.of(hint("month", PartitionFilterHintExtractor.Operator.EQUALS, 2));

        var e = expectThrows(
            IllegalArgumentException.class,
            () -> GlobExpander.expand(BARE_STAR_GLOB, new TreeStubProvider(wideHiveTree(2, 2, 1)), hints, HIVE_ON, 1, MAX)
        );
        assertThat(e.getMessage(), containsString("discovered too many files"));
    }

    /** No folder matches {@code month == 5}: one inference anchor under a cap of 1, not a cap failure. */
    public void testBareStarGlobAllPrunedKeepsInferenceAnchor() throws IOException {
        var hints = List.of(hint("month", PartitionFilterHintExtractor.Operator.EQUALS, 5));
        assertAllPrunedBothModes(wideHiveTree(2, 2, 1), BARE_STAR_GLOB, hints, 1);
    }

    /** A glob match with no {@code month=} folder makes {@code month} file data, so the filter may drop nothing. */
    public void testBareStarGlobWithStrayKeepsFullListing() throws IOException {
        List<StorageEntry> tree = new ArrayList<>(wideHiveTree(2, 2, 1));
        tree.add(entry("s3://bucket/data/year=2020/misc/stray.parquet", 100));
        var hints = List.of(hint("month", PartitionFilterHintExtractor.Operator.EQUALS, 2));

        FileList result = GlobExpander.expand(BARE_STAR_GLOB, new TreeStubProvider(tree), hints, HIVE_ON, MAX, MAX);

        assertEquals("a stray file means month is not a partition column", 5, result.fileCount());
    }

    /** Plain folders bind no Hive columns, so a partition hint cannot narrow a bare-star listing. */
    public void testBareStarGlobOverPlainLayoutIgnoresPartitionHint() throws IOException {
        List<StorageEntry> tree = List.of(
            entry("s3://bucket/data/2020/06/a.parquet", 100),
            entry("s3://bucket/data/2025/07/b.parquet", 100)
        );
        var hints = List.of(hint("year", PartitionFilterHintExtractor.Operator.EQUALS, 2025));

        FileList result = GlobExpander.expand(BARE_STAR_GLOB, new TreeStubProvider(tree), hints, HIVE_ON, MAX, MAX);

        assertEquals(List.of("s3://bucket/data/2020/06/a.parquet", "s3://bucket/data/2025/07/b.parquet"), paths(result));
    }

    /**
     * Integer {@code month == 6} leaves {@code month=*}. Both {@code month=6} and {@code month=06} typed-match.
     */
    public void testUnpaddedAndPaddedMonthFoldersBothKept() throws IOException {
        ListingWalkHarness provider = new ListingWalkHarness(
            List.of(
                ListingWalkHarness.entry("s3://bucket/data/month=6/a.parquet"),
                ListingWalkHarness.entry("s3://bucket/data/month=06/b.parquet")
            )
        );
        var hints = List.of(hint("month", PartitionFilterHintExtractor.Operator.EQUALS, 6));

        FileList result = GlobExpander.expand("s3://bucket/data/month=*/*.parquet", provider, hints, HIVE_ON, MAX, MAX);

        assertEquals(List.of("s3://bucket/data/month=06/b.parquet", "s3://bucket/data/month=6/a.parquet"), paths(result));
        assertThat(provider.listedPrefixes(), not(hasItem("s3://bucket/")));
    }

    /**
     * Boolean {@code flag == true} leaves {@code flag=*}. Both {@code true} and {@code TRUE} typed-match.
     */
    public void testLiteralBooleanKeepsUppercaseSibling() throws IOException {
        ListingWalkHarness provider = new ListingWalkHarness(
            List.of(
                ListingWalkHarness.entry("s3://bucket/data/flag=true/a.parquet"),
                ListingWalkHarness.entry("s3://bucket/data/flag=TRUE/b.parquet")
            )
        );
        var hints = List.of(hint("flag", PartitionFilterHintExtractor.Operator.EQUALS, true));

        FileList result = GlobExpander.expand("s3://bucket/data/flag=*/*.parquet", provider, hints, HIVE_ON, MAX, MAX);

        assertEquals(List.of("s3://bucket/data/flag=TRUE/b.parquet", "s3://bucket/data/flag=true/a.parquet"), paths(result));
        assertThat(provider.listedPrefixes(), not(hasItem("s3://bucket/")));
    }

    /**
     * {@code city == "New York"} is a decoded value, so the glob stays {@code city=*}. Both the space folder and
     * the percent-encoded sibling typed-match.
     */
    public void testLiteralCityKeepsEncodedSibling() throws IOException {
        ListingWalkHarness provider = new ListingWalkHarness(
            List.of(
                ListingWalkHarness.entry("s3://bucket/data/city=New York/a.parquet"),
                ListingWalkHarness.entry("s3://bucket/data/city=New%20York/b.parquet")
            )
        );
        var hints = List.of(hint("city", PartitionFilterHintExtractor.Operator.EQUALS, "New York"));

        FileList result = GlobExpander.expand("s3://bucket/data/city=*/*.parquet", provider, hints, HIVE_ON, MAX, MAX);

        assertEquals(List.of("s3://bucket/data/city=New York/a.parquet", "s3://bucket/data/city=New%20York/b.parquet"), paths(result));
        assertThat(provider.listedPrefixes(), not(hasItem("s3://bucket/")));
    }

    /**
     * Integer {@code day == 1} leaves {@code day=*}. The parent is listed once and the typed filter keeps
     * {@code day=01}.
     */
    public void testDeepKeyIntegerDayListsParentOnce() throws IOException {
        PrefixAwareStubProvider provider = new PrefixAwareStubProvider(
            Map.of(
                "s3://bucket/data/",
                List.of(
                    entry("s3://bucket/data/year=2024/month=06/day=01/a.parquet", 100),
                    entry("s3://bucket/data/year=2024/month=06/day=13/b.parquet", 100)
                )
            )
        );
        var hints = List.of(hint("day", PartitionFilterHintExtractor.Operator.EQUALS, 1));

        FileList result = GlobExpander.expand("s3://bucket/data/year=*/month=*/day=*/*.parquet", provider, hints, HIVE_ON, MAX, MAX);

        assertEquals(List.of("s3://bucket/data/year=2024/month=06/day=01/a.parquet"), paths(result));
        assertEquals(List.of("s3://bucket/data/"), provider.listedPrefixes);
    }

    /**
     * The matching partition itself is over the cap. Three {@code month=06} files and no siblings, cap 2, still
     * throws. The typed filter cannot hide a partition that is too large.
     */
    public void testMatchingPaddedPartitionOverCapStillThrows() {
        PrefixAwareStubProvider provider = new PrefixAwareStubProvider(
            Map.of(
                "s3://bucket/data/",
                List.of(
                    entry("s3://bucket/data/month=06/a.parquet", 100),
                    entry("s3://bucket/data/month=06/b.parquet", 100),
                    entry("s3://bucket/data/month=06/c.parquet", 100)
                )
            )
        );
        var hints = List.of(hint("month", PartitionFilterHintExtractor.Operator.EQUALS, 6));

        var e = expectThrows(
            IllegalArgumentException.class,
            () -> GlobExpander.expand("s3://bucket/data/month=*/*.parquet", provider, hints, HIVE_ON, 2, MAX)
        );
        assertThat(e.getMessage(), containsString("discovered too many files"));
        assertEquals(List.of("s3://bucket/data/"), provider.listedPrefixes);
    }

    /**
     * {@code month=abc} is not a number, so the comparison is undecidable and the file is kept beside {@code month=06}.
     * {@code month=07} is a decidable miss and stays out, which an unfiltered retry would not do.
     */
    public void testMixedMonthTypeKeepsUndecidableFolder() throws IOException {
        PrefixAwareStubProvider provider = new PrefixAwareStubProvider(
            Map.of(
                "s3://bucket/data/",
                List.of(
                    entry("s3://bucket/data/month=06/a.parquet", 100),
                    entry("s3://bucket/data/month=abc/b.parquet", 100),
                    entry("s3://bucket/data/month=07/c.parquet", 100)
                )
            )
        );
        var hints = List.of(hint("month", PartitionFilterHintExtractor.Operator.EQUALS, 6));

        FileList result = GlobExpander.expand("s3://bucket/data/month=*/*.parquet", provider, hints, HIVE_ON, MAX, MAX);

        assertEquals(List.of("s3://bucket/data/month=06/a.parquet", "s3://bucket/data/month=abc/b.parquet"), paths(result));
        assertEquals(List.of("s3://bucket/data/"), provider.listedPrefixes);
    }

    /**
     * Only {@code flag=TRUE} matches. Boolean {@code flag == true} leaves {@code flag=*}; the typed filter keeps
     * the uppercase folder and drops {@code flag=FALSE}. The parent is listed once.
     */
    public void testBooleanSpellingMissKeepsUppercaseFolder() throws IOException {
        PrefixAwareStubProvider provider = new PrefixAwareStubProvider(
            Map.of(
                "s3://bucket/data/",
                List.of(entry("s3://bucket/data/flag=TRUE/a.parquet", 100), entry("s3://bucket/data/flag=FALSE/b.parquet", 100))
            )
        );
        var hints = List.of(hint("flag", PartitionFilterHintExtractor.Operator.EQUALS, true));

        FileList result = GlobExpander.expand("s3://bucket/data/flag=*/*.parquet", provider, hints, HIVE_ON, MAX, MAX);

        assertEquals(List.of("s3://bucket/data/flag=TRUE/a.parquet"), paths(result));
        assertEquals(List.of("s3://bucket/data/"), provider.listedPrefixes);
    }

    /**
     * Integer {@code month == 7} is not spliced. The walk lists {@code data/} children, keeps padded {@code 07},
     * and never lists the dataset root.
     */
    public void testTemplateSpellingMissKeepsPaddedSegment() throws IOException {
        List<StorageEntry> tree = List.of(
            ListingWalkHarness.entry("s3://bucket/data/07/a.parquet"),
            ListingWalkHarness.entry("s3://bucket/data/11/b.parquet")
        );
        ListingWalkHarness provider = new ListingWalkHarness(tree);
        var hints = List.of(hint("month", PartitionFilterHintExtractor.Operator.EQUALS, 7));

        FileList result = GlobExpander.expand("s3://bucket/data/*/*.parquet", provider, hints, templateMonth(), MAX, MAX);

        assertEquals(List.of("s3://bucket/data/07/a.parquet"), paths(result));
        assertEquals(typedTemplateMatches(tree, "{month}", hints), paths(result));
        assertThat(provider.childListedPrefixes(), hasItem("s3://bucket/data/"));
        assertThat(provider.listedPrefixes(), not(hasItem("s3://bucket/")));
        assertThat(provider.listedPrefixes(), not(hasItem("s3://bucket/data/11/")));
    }

    /**
     * Integer {@code month == 7} leaves {@code *}. Both {@code 7} and {@code 07} typed-match; neither is dropped.
     * Replaces the previous assertion that a hit on {@code 7} silently skipped {@code 07}.
     */
    public void testTemplateIntegerMonthKeepsUnpaddedAndPaddedFolders() throws IOException {
        List<StorageEntry> tree = List.of(
            ListingWalkHarness.entry("s3://bucket/data/7/a.parquet"),
            ListingWalkHarness.entry("s3://bucket/data/07/b.parquet")
        );
        ListingWalkHarness provider = new ListingWalkHarness(tree);
        var hints = List.of(hint("month", PartitionFilterHintExtractor.Operator.EQUALS, 7));

        FileList result = GlobExpander.expand("s3://bucket/data/*/*.parquet", provider, hints, templateMonth(), MAX, MAX);

        assertEquals(List.of("s3://bucket/data/07/b.parquet", "s3://bucket/data/7/a.parquet"), paths(result));
        assertEquals(typedTemplateMatches(tree, "{month}", hints), paths(result));
        assertEquals(List.of("s3://bucket/data/"), provider.listedPrefixes());
        assertThat(provider.listedPrefixes(), not(hasItem("s3://bucket/")));
    }

    /** Integer {@code hour == 7} keeps padded {@code 07} and does not list the dataset root. */
    public void testTemplateHourSevenKeepsPaddedFolder() throws IOException {
        List<StorageEntry> tree = List.of(
            ListingWalkHarness.entry("s3://bucket/data/07/a.parquet"),
            ListingWalkHarness.entry("s3://bucket/data/11/b.parquet")
        );
        ListingWalkHarness provider = new ListingWalkHarness(tree);
        var hints = List.of(hint("hour", PartitionFilterHintExtractor.Operator.EQUALS, 7));
        Map<String, Object> config = configMapOf(new PartitionConfig(PartitionConfig.Strategy.TEMPLATE, "{hour}"));

        FileList result = GlobExpander.expand("s3://bucket/data/*/*.parquet", provider, hints, config, MAX, MAX);

        assertEquals(List.of("s3://bucket/data/07/a.parquet"), paths(result));
        assertThat(provider.childListedPrefixes(), hasItem("s3://bucket/data/"));
        assertThat(provider.listedPrefixes(), not(hasItem("s3://bucket/")));
        assertThat(provider.listedPrefixes(), not(hasItem("s3://bucket/data/11/")));
    }

    /**
     * String account and region splice; integer month/day stay {@code *}. June 5 is kept, other days/months/regions
     * /accounts are not, and {@code AWSLogs/} is never listed.
     */
    public void testTemplateAwsLogsExactPrefixKeepsPaddedJuneDay() throws IOException {
        List<StorageEntry> tree = awsVpcTree();
        ListingWalkHarness provider = new ListingWalkHarness(tree);
        var hints = List.of(
            hint("account", PartitionFilterHintExtractor.Operator.EQUALS, "012345678901"),
            hint("region", PartitionFilterHintExtractor.Operator.EQUALS, "us-east-1"),
            hint("month", PartitionFilterHintExtractor.Operator.EQUALS, 6),
            hint("day", PartitionFilterHintExtractor.Operator.EQUALS, 5)
        );

        FileList result = GlobExpander.expand(AWS_LOGS_GLOB, provider, hints, templateAwsLogs(), MAX, MAX);

        assertEquals(
            "string account/region splice; integer year/month/day stay *",
            "s3://bucket/AWSLogs/012345678901/vpcflowlogs/us-east-1/*/*/*/*.log.gz",
            GlobExpander.rewriteGlobWithHints(
                AWS_LOGS_GLOB,
                hints,
                new PartitionConfig(PartitionConfig.Strategy.TEMPLATE, AWS_LOGS_TEMPLATE)
            )
        );
        assertEquals(List.of("s3://bucket/AWSLogs/012345678901/vpcflowlogs/us-east-1/2026/06/05/a.log.gz"), paths(result));
        assertThat(provider.childListedPrefixes(), hasItem("s3://bucket/AWSLogs/012345678901/vpcflowlogs/us-east-1/"));
        assertThat(provider.listedPrefixes(), not(hasItem("s3://bucket/AWSLogs/")));
        assertThat(provider.listedPrefixes(), not(hasItem("s3://bucket/")));
        assertThat(provider.listChildrenRequests(), lessThanOrEqualTo(10));
    }

    /**
     * Numeric account stays {@code *}; string region still splices. The walk must enumerate account folders
     * (padded and unpadded typed matches both kept) and never flat-list {@code AWSLogs/}. Splicing
     * {@code String.valueOf} of the long would miss the padded sibling.
     */
    public void testTemplateNumericAccountSplicedRegionWalks() throws IOException {
        List<StorageEntry> tree = new ArrayList<>(awsVpcTree());
        tree.add(ListingWalkHarness.entry("s3://bucket/AWSLogs/12345678901/vpcflowlogs/us-east-1/2026/06/05/unpadded.log.gz"));
        ListingWalkHarness provider = new ListingWalkHarness(tree);
        var hints = List.of(
            hint("account", PartitionFilterHintExtractor.Operator.EQUALS, 12345678901L),
            hint("region", PartitionFilterHintExtractor.Operator.EQUALS, "us-east-1"),
            hint("month", PartitionFilterHintExtractor.Operator.EQUALS, 6),
            hint("day", PartitionFilterHintExtractor.Operator.EQUALS, 5)
        );

        assertEquals(
            "numeric account stays *; string region splices",
            "s3://bucket/AWSLogs/*/vpcflowlogs/us-east-1/*/*/*/*.log.gz",
            GlobExpander.rewriteGlobWithHints(
                AWS_LOGS_GLOB,
                hints,
                new PartitionConfig(PartitionConfig.Strategy.TEMPLATE, AWS_LOGS_TEMPLATE)
            )
        );

        FileList result = GlobExpander.expand(AWS_LOGS_GLOB, provider, hints, templateAwsLogs(), MAX, MAX);

        assertEquals(
            List.of(
                "s3://bucket/AWSLogs/012345678901/vpcflowlogs/us-east-1/2026/06/05/a.log.gz",
                "s3://bucket/AWSLogs/12345678901/vpcflowlogs/us-east-1/2026/06/05/unpadded.log.gz"
            ),
            paths(result)
        );
        assertEquals(typedTemplateMatches(tree, AWS_LOGS_TEMPLATE, hints), paths(result));
        assertThat(provider.childListedPrefixes(), hasItem("s3://bucket/AWSLogs/"));
        assertThat(provider.listedPrefixes(), not(hasItem("s3://bucket/AWSLogs/")));
        assertThat(provider.listedPrefixes(), not(hasItem("s3://bucket/")));
    }

    /**
     * A missing exact region folder stays on the spliced account prefix. The retry must not drop account and
     * list {@code AWSLogs/}. The empty prefix still keeps one sibling file as a schema-inference anchor.
     */
    public void testTemplateEmptySpliceRetryKeepsExactAccountPrefix() throws IOException {
        ListingWalkHarness provider = new ListingWalkHarness(awsVpcTree());
        var hints = List.of(
            hint("account", PartitionFilterHintExtractor.Operator.EQUALS, "012345678901"),
            hint("region", PartitionFilterHintExtractor.Operator.EQUALS, "no-such-region")
        );

        FileList result = GlobExpander.expand(AWS_LOGS_GLOB, provider, hints, templateAwsLogs(), MAX, MAX);

        assertEquals(1, result.fileCount());
        assertTrue(result.isInferenceAnchor());
        assertEquals("s3://bucket/AWSLogs/012345678901/vpcflowlogs/us-east-1/2026/06/01/b.log.gz", result.path(0).toString());
        assertThat(provider.listedPrefixes(), hasItem("s3://bucket/AWSLogs/012345678901/vpcflowlogs/no-such-region/"));
        assertThat(provider.listedPrefixes(), not(hasItem("s3://bucket/AWSLogs/")));
        assertThat(provider.listedPrefixes(), not(hasItem("s3://bucket/")));
    }

    /**
     * {@code region == "eu-west-1"} on a us-east-1-only dataset must not throw “matched no files”: keep one
     * sibling file as a schema-inference anchor. The exact prefix is still listed first.
     */
    public void testTemplateEmptyExactRegionKeepsInferenceAnchor() throws Exception {
        assertTemplateEmptyExactRegionKeepsInferenceAnchor(false);
    }

    public void testTemplateEmptyExactRegionKeepsInferenceAnchorAsync() throws Exception {
        assertTemplateEmptyExactRegionKeepsInferenceAnchor(true);
    }

    private void assertTemplateEmptyExactRegionKeepsInferenceAnchor(boolean async) throws Exception {
        ListingWalkHarness provider = new ListingWalkHarness(List.of(ListingWalkHarness.entry("s3://bucket/logs/us-east-1/a.parquet")));
        var hints = List.of(hint("region", PartitionFilterHintExtractor.Operator.EQUALS, "eu-west-1"));
        PartitionConfig config = new PartitionConfig(PartitionConfig.Strategy.TEMPLATE, "{region}");

        FileList result = expandTemplate(async, "s3://bucket/logs/*/*.parquet", provider, hints, config);

        assertEquals(1, result.fileCount());
        assertTrue(result.isInferenceAnchor());
        assertEquals("s3://bucket/logs/us-east-1/a.parquet", result.path(0).toString());
        assertThat(provider.listedPrefixes(), hasItem("s3://bucket/logs/eu-west-1/"));
        assertThat(provider.listedPrefixes(), not(hasItem("s3://bucket/")));
    }

    /**
     * Region-only splice on the AWS template leaves {@code *} before the rewritten folder. The probe parent
     * clamps to {@code AWSLogs/} and must not list the bucket root.
     */
    public void testTemplateRegionOnlyMissDoesNotListBucketRoot() throws IOException {
        ListingWalkHarness provider = new ListingWalkHarness(awsVpcTree());
        var hints = List.of(hint("region", PartitionFilterHintExtractor.Operator.EQUALS, "no-such-region"));

        FileList result = GlobExpander.expand(AWS_LOGS_GLOB, provider, hints, templateAwsLogs(), MAX, MAX);

        assertEquals(1, result.fileCount());
        assertTrue(result.isInferenceAnchor());
        assertThat(provider.listedPrefixes(), not(hasItem("s3://bucket/")));
        assertThat(provider.listedPrefixes(), hasItem("s3://bucket/AWSLogs/"));
    }

    /**
     * Account-only miss: trailing {@code vpcflowlogs/} after the spliced folder must not pin the probe inside
     * the missing account. Parent is {@code AWSLogs/}.
     */
    public void testTemplateAccountOnlyMissProbesDatasetPrefix() throws IOException {
        ListingWalkHarness provider = new ListingWalkHarness(awsVpcTree());
        var hints = List.of(hint("account", PartitionFilterHintExtractor.Operator.EQUALS, "000000000000"));

        FileList result = GlobExpander.expand(AWS_LOGS_GLOB, provider, hints, templateAwsLogs(), MAX, MAX);

        assertEquals(1, result.fileCount());
        assertTrue(result.isInferenceAnchor());
        assertThat(provider.listedPrefixes(), hasItem("s3://bucket/AWSLogs/"));
        assertThat(provider.listedPrefixes(), not(hasItem("s3://bucket/")));
    }

    /**
     * TEMPLATE literal {@code events} must win over an earlier glob-matching {@code archive} sibling.
     */
    public void testTemplateAnchorKeepsLiteralFolder() throws IOException {
        ListingWalkHarness provider = new ListingWalkHarness(
            List.of(
                ListingWalkHarness.entry("s3://bucket/logs/us/2026/archive/a.parquet"),
                ListingWalkHarness.entry("s3://bucket/logs/us/2026/events/b.parquet")
            )
        );
        var hints = List.of(hint("region", PartitionFilterHintExtractor.Operator.EQUALS, "eu"));
        PartitionConfig config = new PartitionConfig(PartitionConfig.Strategy.TEMPLATE, "{region}/{year}/events");

        FileList result = GlobExpander.expand("s3://bucket/logs/*/*/*/*.parquet", provider, hints, configMapOf(config), MAX, MAX);

        assertEquals(1, result.fileCount());
        assertTrue(result.isInferenceAnchor());
        assertEquals("s3://bucket/logs/us/2026/events/b.parquet", result.path(0).toString());
    }

    /**
     * A 503 listing the inference-anchor parent is a store failure, not “matched no files”.
     */
    public void testTemplateAnchorParentUnavailableFailsClosed() {
        assertTemplateAnchorParentUnavailableFailsClosed(false);
    }

    public void testTemplateAnchorParentUnavailableFailsClosedAsync() {
        assertTemplateAnchorParentUnavailableFailsClosed(true);
    }

    private void assertTemplateAnchorParentUnavailableFailsClosed(boolean async) {
        PrefixAwareStubProvider provider = new PrefixAwareStubProvider(Map.of("s3://bucket/logs/eu-west-1/", List.of()));
        provider.throwOnUnknownPrefix = true;
        provider.unknownPrefixFailure = new IOException("connection reset");
        var hints = List.of(hint("region", PartitionFilterHintExtractor.Operator.EQUALS, "eu-west-1"));
        PartitionConfig config = new PartitionConfig(PartitionConfig.Strategy.TEMPLATE, "{region}");

        IOException thrown = expectThrows(
            IOException.class,
            () -> expandTemplate(async, "s3://bucket/logs/*/*.parquet", provider, hints, config)
        );
        assertThat(thrown.getMessage(), containsString("connection reset"));
    }

    private static FileList expandTemplate(
        boolean async,
        String pattern,
        StorageProvider provider,
        List<PartitionFilterHintExtractor.PartitionFilterHint> hints,
        PartitionConfig config
    ) throws Exception {
        if (async) {
            return expandSync(pattern, provider, hints, configMapOf(config), MAX, MAX, MAX, MAX, 4, () -> false);
        }
        return GlobExpander.expand(pattern, provider, hints, configMapOf(config), MAX, MAX);
    }

    /**
     * Hive rewrite of {@code region=us} that hits store IO must not retry the original glob and flatten
     * {@code logs/}.
     */
    public void testHiveRewrittenWalkFailureDoesNotFlattenOriginalGlob() throws Exception {
        assertHiveRewrittenWalkFailureDoesNotFlattenOriginalGlob(false);
    }

    public void testHiveRewrittenWalkFailureDoesNotFlattenOriginalGlobAsync() throws Exception {
        assertHiveRewrittenWalkFailureDoesNotFlattenOriginalGlob(true);
    }

    private void assertHiveRewrittenWalkFailureDoesNotFlattenOriginalGlob(boolean async) throws Exception {
        PrefixAwareStubProvider provider = new PrefixAwareStubProvider(
            Map.of(
                "s3://bucket/logs/",
                List.of(entry("s3://bucket/logs/region=us/a.parquet", 1), entry("s3://bucket/logs/region=eu/b.parquet", 1))
            )
        );
        provider.throwOnUnknownPrefix = true;
        provider.unknownPrefixFailure = new IOException("connection reset");
        var hints = List.of(hint("region", PartitionFilterHintExtractor.Operator.EQUALS, "us"));

        IOException thrown = expectThrows(IOException.class, () -> {
            if (async) {
                expandSync("s3://bucket/logs/region=*/*.parquet", provider, hints, HIVE_ON, MAX, MAX, MAX, MAX, 4, () -> false);
            } else {
                GlobExpander.expand("s3://bucket/logs/region=*/*.parquet", provider, hints, HIVE_ON, MAX, MAX);
            }
        });
        assertThat(thrown.getMessage(), containsString("connection reset"));
        assertThat(provider.listedPrefixes, not(hasItem("s3://bucket/logs/")));
    }

    /**
     * Last placeholder splice keeps the account prefix when a later template literal is the last
     * changed glob dir. A missing region must not probe every account under {@code logs/}.
     */
    public void testTemplateLaterLiteralDoesNotDropSplicedAccountPrefix() throws IOException {
        ListingWalkHarness provider = new ListingWalkHarness(
            List.of(
                ListingWalkHarness.entry("s3://bucket/logs/acme/us/2026/events/a.parquet"),
                ListingWalkHarness.entry("s3://bucket/logs/other/eu/2026/events/b.parquet")
            )
        );
        var hints = List.of(
            hint("account", PartitionFilterHintExtractor.Operator.EQUALS, "acme"),
            hint("region", PartitionFilterHintExtractor.Operator.EQUALS, "missing")
        );
        PartitionConfig config = new PartitionConfig(PartitionConfig.Strategy.TEMPLATE, "{account}/{region}/{year}/events");

        FileList result = GlobExpander.expand("s3://bucket/logs/*/*/*/*/*.parquet", provider, hints, configMapOf(config), MAX, MAX);

        assertEquals(1, result.fileCount());
        assertTrue(result.isInferenceAnchor());
        assertEquals("s3://bucket/logs/acme/us/2026/events/a.parquet", result.path(0).toString());
        assertThat(provider.listedPrefixes(), hasItem("s3://bucket/logs/acme/"));
        assertThat(provider.listedPrefixes(), not(hasItem("s3://bucket/logs/")));
        assertThat(provider.listedPrefixes(), not(hasItem("s3://bucket/")));
    }

    /**
     * Repeated slashes are a different S3 key. Probe {@code logs//daily/}, not {@code logs/daily/}.
     */
    public void testTemplateRepeatedSlashProbeKeepsEmptySegment() throws IOException {
        String file = "s3://bucket/logs//daily/us/a.parquet";
        PrefixAwareStubProvider provider = new PrefixAwareStubProvider(Map.of("s3://bucket/logs//daily/", List.of(entry(file, 1))));
        provider.throwOnUnknownPrefix = true;
        var hints = List.of(hint("region", PartitionFilterHintExtractor.Operator.EQUALS, "eu"));
        PartitionConfig config = new PartitionConfig(PartitionConfig.Strategy.TEMPLATE, "{region}");

        FileList result = GlobExpander.expand("s3://bucket/logs//daily/*/*.parquet", provider, hints, configMapOf(config), MAX, MAX);

        assertEquals(1, result.fileCount());
        assertTrue(result.isInferenceAnchor());
        assertEquals(file, result.path(0).toString());
        assertThat(provider.listedPrefixes, hasItem("s3://bucket/logs//daily/"));
        assertThat(provider.listedPrefixes, not(hasItem("s3://bucket/logs/daily/")));
    }

    /**
     * Empty dirs in the listing prefix must not shift TEMPLATE literals left. The glob keeps
     * an empty folder after logs, so the events file is a real glob match (same relative path
     * the flat listing uses). archive is skipped.
     */
    public void testTemplateAnchorRightAlignsLiteralsPastEmptyDirs() throws IOException {
        ListingWalkHarness provider = new ListingWalkHarness(
            List.of(
                ListingWalkHarness.entry("s3://bucket/logs//us/2026/archive/a.parquet"),
                ListingWalkHarness.entry("s3://bucket/logs//us/2026/events/b.parquet")
            )
        );
        var hints = List.of(hint("region", PartitionFilterHintExtractor.Operator.EQUALS, "eu"));
        PartitionConfig config = new PartitionConfig(PartitionConfig.Strategy.TEMPLATE, "{region}/{year}/events");

        FileList result = GlobExpander.expand("s3://bucket/logs//*/*/*/*.parquet", provider, hints, configMapOf(config), MAX, MAX);

        assertEquals(1, result.fileCount());
        assertTrue(result.isInferenceAnchor());
        assertEquals("s3://bucket/logs//us/2026/events/b.parquet", result.path(0).toString());
    }

    /**
     * Local filesystem throws {@link NoSuchFileException} on a missing directory where S3 lists empty. TEMPLATE
     * maps that throw to an inference-anchor probe of the parent prefix and still does not list {@code AWSLogs/}.
     */
    public void testTemplateMissingLocalPrefixIsEmptyNotOriginalGlob() throws IOException {
        List<StorageEntry> sibling = List.of(entry("s3://bucket/AWSLogs/012345678901/vpcflowlogs/us-east-1/2026/06/05/a.log.gz", 1));
        PrefixAwareStubProvider provider = new PrefixAwareStubProvider(
            Map.of(
                "s3://bucket/AWSLogs/",
                sibling,
                "s3://bucket/AWSLogs/012345678901/vpcflowlogs/us-east-1/",
                sibling,
                "s3://bucket/AWSLogs/012345678901/vpcflowlogs",
                sibling,
                "s3://bucket/AWSLogs/012345678901/vpcflowlogs/",
                sibling
            )
        );
        provider.throwOnUnknownPrefix = true;
        var hints = List.of(
            hint("account", PartitionFilterHintExtractor.Operator.EQUALS, "012345678901"),
            hint("region", PartitionFilterHintExtractor.Operator.EQUALS, "no-such-region")
        );

        FileList result = GlobExpander.expand(AWS_LOGS_GLOB, provider, hints, templateAwsLogs(), MAX, MAX);

        assertEquals(1, result.fileCount());
        assertTrue(result.isInferenceAnchor());
        assertEquals("s3://bucket/AWSLogs/012345678901/vpcflowlogs/us-east-1/2026/06/05/a.log.gz", result.path(0).toString());
        assertThat(provider.listedPrefixes, hasItem("s3://bucket/AWSLogs/012345678901/vpcflowlogs/no-such-region/"));
        assertThat(provider.listedPrefixes, not(hasItem("s3://bucket/AWSLogs/")));
    }

    /**
     * A missing prefix is empty. A connection reset (or any other listing IO) is still a failure, and still
     * must not flatten onto {@code AWSLogs/}.
     */
    public void testTemplateOtherListingIoStillFails() {
        PrefixAwareStubProvider provider = new PrefixAwareStubProvider(
            Map.of("s3://bucket/AWSLogs/", List.of(entry("s3://bucket/AWSLogs/012345678901/vpcflowlogs/us-east-1/2026/06/05/a.log.gz", 1)))
        );
        provider.throwOnUnknownPrefix = true;
        provider.unknownPrefixFailure = new IOException("connection reset");
        var hints = List.of(
            hint("account", PartitionFilterHintExtractor.Operator.EQUALS, "012345678901"),
            hint("region", PartitionFilterHintExtractor.Operator.EQUALS, "no-such-region")
        );

        IOException thrown = expectThrows(
            IOException.class,
            () -> GlobExpander.expand(AWS_LOGS_GLOB, provider, hints, templateAwsLogs(), MAX, MAX)
        );
        assertThat(thrown.getMessage(), containsString("connection reset"));
        assertEquals(List.of("s3://bucket/AWSLogs/012345678901/vpcflowlogs/no-such-region/"), provider.listedPrefixes);
        assertThat(provider.listedPrefixes, not(hasItem("s3://bucket/AWSLogs/")));
    }

    /**
     * A {@code _file.*} reject does not fill the bound: the drain of the exact spliced prefix keeps going to the
     * file the hint keeps. One pass over that prefix, no retry, and the parent is never listed.
     */
    public void testTemplateBoundSkipsFileHintRejectsOnTheExactPrefix() throws IOException {
        PrefixAwareStubProvider provider = new PrefixAwareStubProvider(
            Map.of(
                "s3://bucket/logs/us-east-1/",
                List.of(entry("s3://bucket/logs/us-east-1/small.parquet", 10), entry("s3://bucket/logs/us-east-1/big.parquet", 5000)),
                "s3://bucket/logs/",
                List.of(
                    entry("s3://bucket/logs/us-east-1/small.parquet", 10),
                    entry("s3://bucket/logs/us-east-1/big.parquet", 5000),
                    entry("s3://bucket/logs/eu-west-1/other.parquet", 5000)
                )
            )
        );
        var hints = List.of(
            hint("region", PartitionFilterHintExtractor.Operator.EQUALS, "us-east-1"),
            hint(FileMetadataColumns.SIZE, PartitionFilterHintExtractor.Operator.GREATER_THAN, 100)
        );
        Map<String, Object> config = configMapOf(new PartitionConfig(PartitionConfig.Strategy.TEMPLATE, "{region}"));

        FileList result = GlobExpander.expand(
            "s3://bucket/logs/*/*.parquet",
            provider,
            hints,
            config,
            MAX,
            MAX,
            MAX,
            new ListingExtents(1),
            PlanningMemory.NONE
        );

        assertEquals(List.of("s3://bucket/logs/us-east-1/big.parquet"), paths(result));
        assertTrue("the one survivor fills the bound of 1", result.isTruncated());
        assertEquals("one pass over the exact prefix", List.of("s3://bucket/logs/us-east-1/"), provider.listedPrefixes);
        assertThat(provider.listedPrefixes, not(hasItem("s3://bucket/logs/")));
    }

    /**
     * Decoded values of percent-escaped folders ({@code "a b"} of {@code a%20b/}, {@code "a+b"} of {@code a%2Bb/})
     * must not splice. The typed filter keeps the encoded match.
     */
    public void testTemplateDoesNotSplicePercentDecodedFolderName() throws IOException {
        PartitionConfig config = new PartitionConfig(PartitionConfig.Strategy.TEMPLATE, "{region}");
        String glob = "s3://bucket/data/*/*.parquet";
        var space = List.of(hint("region", PartitionFilterHintExtractor.Operator.EQUALS, "a b"));
        var plus = List.of(hint("region", PartitionFilterHintExtractor.Operator.EQUALS, "a+b"));
        assertEquals(glob, GlobExpander.rewriteGlobWithHints(glob, space, config));
        assertEquals(glob, GlobExpander.rewriteGlobWithHints(glob, plus, config));

        List<StorageEntry> tree = List.of(
            ListingWalkHarness.entry("s3://bucket/data/a%20b/f.parquet"),
            ListingWalkHarness.entry("s3://bucket/data/a%2Bb/g.parquet"),
            ListingWalkHarness.entry("s3://bucket/data/other/x.parquet")
        );
        ListingWalkHarness spaceProvider = new ListingWalkHarness(tree);
        assertEquals(
            List.of("s3://bucket/data/a%20b/f.parquet"),
            paths(GlobExpander.expand(glob, spaceProvider, space, configMapOf(config), MAX, MAX))
        );
        assertThat(spaceProvider.listedPrefixes(), not(hasItem("s3://bucket/data/a b/")));
        assertThat(spaceProvider.listedPrefixes(), not(hasItem("s3://bucket/")));

        ListingWalkHarness plusProvider = new ListingWalkHarness(tree);
        assertEquals(
            List.of("s3://bucket/data/a%2Bb/g.parquet"),
            paths(GlobExpander.expand(glob, plusProvider, plus, configMapOf(config), MAX, MAX))
        );
        assertThat(plusProvider.listedPrefixes(), not(hasItem("s3://bucket/data/a+b/")));
    }

    /**
     * A declared keyword is the decoded value, not one folder spelling. {@code code=%30123} decodes to
     * {@code 0123}, so splicing {@code code=0123} would drop it. The decoded matcher keeps both.
     */
    public void testDeclaredKeywordDoesNotSplicePercentEncodedSpelling() throws IOException {
        var hints = List.of(hint("code", PartitionFilterHintExtractor.Operator.EQUALS, "0123"));
        PartitionConfig config = new PartitionConfig(PartitionConfig.Strategy.HIVE, null, Map.of("code", DataType.KEYWORD));
        String glob = "s3://bucket/code=*/*.csv";
        assertEquals(glob, GlobExpander.rewriteGlobWithHints(glob, hints, config));

        Map<String, Object> settings = configMapOf(config);
        settings.put(PartitionConfig.CONFIG_PARTITION_TYPES, "code:keyword");
        ListingWalkHarness provider = new ListingWalkHarness(
            List.of(ListingWalkHarness.entry("s3://bucket/code=0123/a.csv"), ListingWalkHarness.entry("s3://bucket/code=%30123/b.csv"))
        );
        assertThat(
            paths(GlobExpander.expand(glob, provider, hints, settings, MAX, MAX)),
            containsInAnyOrder("s3://bucket/code=0123/a.csv", "s3://bucket/code=%30123/b.csv")
        );
    }

    /**
     * {@code region=*-x/code=*} is Hive-keyed but not walkable, and a declared keyword no longer splices {@code code=a}.
     * The flat filter must still drop other codes before they count toward {@code max_discovered_files}, and keep a
     * percent-decoded twin ({@code code=%61} is {@code "a"}).
     */
    public void testDeclaredKeywordEqualityFiltersNonWalkableKeyedGlobUnderCap() throws IOException {
        PrefixAwareStubProvider provider = new PrefixAwareStubProvider(
            Map.of(
                "s3://bucket/data/",
                List.of(
                    entry("s3://bucket/data/region=us-x/code=a/a.parquet", 100),
                    entry("s3://bucket/data/region=eu-x/code=b/b.parquet", 100),
                    entry("s3://bucket/data/region=ap-x/code=%61/c.parquet", 100)
                )
            )
        );
        var hints = List.of(hint("code", PartitionFilterHintExtractor.Operator.EQUALS, "a"));
        String glob = "s3://bucket/data/region=*-x/code=*/*.parquet";
        PartitionConfig config = new PartitionConfig(PartitionConfig.Strategy.HIVE, null, Map.of("code", DataType.KEYWORD));
        assertEquals(glob, GlobExpander.rewriteGlobWithHints(glob, hints, config));

        Map<String, Object> settings = configMapOf(config);
        settings.put(PartitionConfig.CONFIG_PARTITION_TYPES, "code:keyword");
        FileList result = GlobExpander.expand(glob, provider, hints, settings, 2, MAX);

        assertThat(
            paths(result),
            containsInAnyOrder("s3://bucket/data/region=us-x/code=a/a.parquet", "s3://bucket/data/region=ap-x/code=%61/c.parquet")
        );
    }

    /**
     * A declared double rounds {@code 9007199254740993} onto the bound, so a filter on the virtual column excludes the
     * folder. The same comparison projected from the file column must keep it: the file's long is still greater.
     * {@code code=1} is exact and stays excluded.
     */
    public void testIdentityBindKeepsFolderADeclaredDoubleCannotHold() throws IOException {
        long bound = 9007199254740992L;
        var hints = List.of(
            PartitionFilterHintExtractor.PartitionFilterHint.identityBind(
                "code",
                PartitionFilterHintExtractor.Operator.GREATER_THAN,
                List.of(bound)
            )
        );
        Map<String, Object> settings = new HashMap<>();
        settings.put(PartitionConfig.CONFIG_PARTITIONING_DETECTION, "hive");
        settings.put(PartitionConfig.CONFIG_PARTITION_TYPES, "code:double");
        ListingWalkHarness provider = new ListingWalkHarness(
            List.of(
                ListingWalkHarness.entry("s3://bucket/code=9007199254740993/a.parquet"),
                ListingWalkHarness.entry("s3://bucket/code=1/b.parquet")
            )
        );

        assertEquals(
            List.of("s3://bucket/code=9007199254740993/a.parquet"),
            paths(GlobExpander.expand("s3://bucket/code=*/*.parquet", provider, hints, settings, MAX, MAX))
        );
        var virtual = List.of(hint("code", PartitionFilterHintExtractor.Operator.GREATER_THAN, bound));
        assertNotEquals(
            "a virtual-column filter and an identity projection must not share a listing",
            GlobExpander.listingCacheDiscriminator("s3://bucket/code=*/*.parquet", virtual, settings),
            GlobExpander.listingCacheDiscriminator("s3://bucket/code=*/*.parquet", hints, settings)
        );
    }

    /**
     * A bound on the original glob (no splice) that hits a missing local directory is the storage's own error,
     * not a rewritten prefix we invented.
     */
    public void testTemplateBoundMissingPrefixWithoutRewriteStillThrows() {
        PrefixAwareStubProvider provider = new PrefixAwareStubProvider(Map.of());
        provider.throwOnUnknownPrefix = true;
        var hints = List.of(hint("year", PartitionFilterHintExtractor.Operator.EQUALS, 2024));
        expectThrows(
            NoSuchFileException.class,
            () -> GlobExpander.expand(
                "s3://bucket/data/*/*.parquet",
                provider,
                hints,
                TEMPLATE_YEAR,
                MAX,
                MAX,
                MAX,
                new ListingExtents(1),
                PlanningMemory.NONE
            )
        );
    }

    /** Async copy of {@link #testTemplateMissingLocalPrefixIsEmptyNotOriginalGlob}. */
    public void testTemplateMissingLocalPrefixIsEmptyAsync() throws Exception {
        List<StorageEntry> sibling = List.of(entry("s3://bucket/AWSLogs/012345678901/vpcflowlogs/us-east-1/2026/06/05/a.log.gz", 1));
        PrefixAwareStubProvider provider = new PrefixAwareStubProvider(
            Map.of(
                "s3://bucket/AWSLogs/",
                sibling,
                "s3://bucket/AWSLogs/012345678901/vpcflowlogs/us-east-1/",
                sibling,
                "s3://bucket/AWSLogs/012345678901/vpcflowlogs",
                sibling,
                "s3://bucket/AWSLogs/012345678901/vpcflowlogs/",
                sibling
            )
        );
        provider.throwOnUnknownPrefix = true;
        var hints = List.of(
            hint("account", PartitionFilterHintExtractor.Operator.EQUALS, "012345678901"),
            hint("region", PartitionFilterHintExtractor.Operator.EQUALS, "no-such-region")
        );

        FileList result = expandSync(AWS_LOGS_GLOB, provider, hints, templateAwsLogs(), MAX, MAX, MAX, MAX, 4, () -> false);

        assertEquals(1, result.fileCount());
        assertTrue(result.isInferenceAnchor());
        assertThat(provider.listedPrefixes, hasItem("s3://bucket/AWSLogs/012345678901/vpcflowlogs/no-such-region/"));
        assertThat(provider.listedPrefixes, not(hasItem("s3://bucket/AWSLogs/")));
    }

    /** Async copy of {@link #testTemplateOtherListingIoStillFails}. */
    public void testTemplateOtherListingIoStillFailsAsync() {
        PrefixAwareStubProvider provider = new PrefixAwareStubProvider(
            Map.of("s3://bucket/AWSLogs/", List.of(entry("s3://bucket/AWSLogs/012345678901/vpcflowlogs/us-east-1/2026/06/05/a.log.gz", 1)))
        );
        provider.throwOnUnknownPrefix = true;
        provider.unknownPrefixFailure = new IOException("connection reset");
        var hints = List.of(
            hint("account", PartitionFilterHintExtractor.Operator.EQUALS, "012345678901"),
            hint("region", PartitionFilterHintExtractor.Operator.EQUALS, "no-such-region")
        );

        IOException thrown = expectThrows(
            IOException.class,
            () -> expandSync(AWS_LOGS_GLOB, provider, hints, templateAwsLogs(), MAX, MAX, MAX, MAX, 4, () -> false)
        );
        assertThat(thrown.getMessage(), containsString("connection reset"));
        assertEquals(List.of("s3://bucket/AWSLogs/012345678901/vpcflowlogs/no-such-region/"), provider.listedPrefixes);
        assertThat(provider.listedPrefixes, not(hasItem("s3://bucket/AWSLogs/")));
    }

    /**
     * A query whose rewrite AND file filter both exclude everything still leaves an anchor: the rewrite fallback
     * re-lists {@code month=*}, the exact size filter prunes it to empty, and retention keeps the file so the
     * resolver never sees zero files (the row filter yields zero rows downstream).
     */
    public void testComposedPruneToEmptyRetainsAnchor() throws IOException {
        PrefixAwareStubProvider provider = new PrefixAwareStubProvider(
            Map.of("s3://bucket/data/", List.of(entry("s3://bucket/data/month=06/small.parquet", 10)))
        );

        var hints = List.of(
            hint("month", PartitionFilterHintExtractor.Operator.EQUALS, 6),
            hint(FileMetadataColumns.SIZE, PartitionFilterHintExtractor.Operator.GREATER_THAN, 1_000_000)
        );
        FileList result = GlobExpander.expand("s3://bucket/data/month=*/*.parquet", provider, hints, HIVE_ON, MAX, MAX);

        assertTrue(result.isResolved());
        assertEquals(1, result.fileCount());
        assertEquals("s3://bucket/data/month=06/small.parquet", result.path(0).toString());
    }

    /** A pattern that genuinely matches nothing still comes back empty — the caller's loud error is preserved. */
    public void testUnhintedListingAlsoEmptyStaysEmpty() throws IOException {
        PrefixAwareStubProvider provider = new PrefixAwareStubProvider(Map.of("s3://bucket/data/", List.of()));

        var hints = List.of(hint("year", PartitionFilterHintExtractor.Operator.EQUALS, 2099));
        FileList result = GlobExpander.expand("s3://bucket/data/year=*/*.parquet", provider, hints, HIVE_ON, MAX, MAX);

        assertTrue(result.isResolved());
        assertEquals(0, result.fileCount());
    }

    /** A hint that narrows nothing must not trigger a second listing pass. */
    public void testUnhintedEmptyListingIsNotRetried() throws IOException {
        PrefixAwareStubProvider provider = new PrefixAwareStubProvider(Map.of("s3://bucket/data/", List.of()));

        FileList result = GlobExpander.expand("s3://bucket/data/*.parquet", provider, null, HIVE_ON, MAX, MAX);

        assertEquals(0, result.fileCount());
        assertEquals("no hints, so no fallback listing", 1, provider.listCallCount);
    }

    /**
     * {@code year == 2099} matches no folder. The value filter keeps nothing; a trusted prune promotes one
     * inference-anchor file, so three files at cap 2 do not throw. A matching partition of three files still
     * throws at cap 2.
     */
    public void testAllPrunedFlatListingStaysUnderDiscoveryCap() throws IOException {
        PrefixAwareStubProvider provider = new PrefixAwareStubProvider(
            Map.of(
                "s3://bucket/data/",
                List.of(
                    entry("s3://bucket/data/year=2024/a.parquet", 100),
                    entry("s3://bucket/data/year=2024/b.parquet", 200),
                    entry("s3://bucket/data/year=2024/c.parquet", 300)
                )
            )
        );

        var hints = List.of(hint("year", PartitionFilterHintExtractor.Operator.EQUALS, 2099));
        FileList result = GlobExpander.expand("s3://bucket/data/year=*/*.parquet", provider, hints, HIVE_ON, 2, MAX);
        assertEquals(1, result.fileCount());
        assertTrue(result.isInferenceAnchor());
        assertEquals("integer year does not splice, so the parent is listed once", 1, provider.listCallCount);
    }

    /** A matching partition that itself exceeds the cap still throws with the typed filter applied. */
    public void testMatchingPartitionBeyondDiscoveryCapStillThrows() {
        PrefixAwareStubProvider provider = new PrefixAwareStubProvider(
            Map.of(
                "s3://bucket/data/year=2024/",
                List.of(
                    entry("s3://bucket/data/year=2024/a.parquet", 100),
                    entry("s3://bucket/data/year=2024/b.parquet", 200),
                    entry("s3://bucket/data/year=2024/c.parquet", 300)
                )
            )
        );

        var hints = List.of(hint("year", PartitionFilterHintExtractor.Operator.EQUALS, "2024"));
        var e = expectThrows(
            IllegalArgumentException.class,
            () -> GlobExpander.expand("s3://bucket/data/year=*/*.parquet", provider, hints, HIVE_ON, 2, MAX)
        );
        assertThat(e.getMessage(), containsString("discovered too many files"));
    }

    // -- splicing a partition value into a glob --

    /**
     * A partition value holding a glob metacharacter must not be spliced into the pattern. It used to be escaped,
     * by wrapping each metacharacter in a one-character class, which produced {@code [[]} for a literal bracket and
     * the matcher then refused to parse it: {@code WHERE dept == 'a[b'} on a Hive dataset failed the query outright.
     * Declining the rewrite lists a superset instead, which is always correct because the rewrite only narrows
     * which prefix is listed and the row filter still runs.
     */
    public void testPartitionValueHoldingAMetacharacterDeclinesTheRewrite() {
        for (String awkward : List.of("a[b", "a*b", "a?b", "a{b")) {
            var hints = List.of(hint("dept", PartitionFilterHintExtractor.Operator.EQUALS, awkward));
            String rewritten = GlobExpander.rewriteGlobWithHints("s3://bucket/dept=*/*.parquet", hints);
            assertEquals("the wildcard must survive for [" + awkward + "]", "s3://bucket/dept=*/*.parquet", rewritten);
        }
    }

    /** An ordinary value is still spliced, so declining is targeted rather than a blanket give-up. */
    public void testOrdinaryPartitionValueIsStillSpliced() {
        var hints = List.of(hint("dept", PartitionFilterHintExtractor.Operator.EQUALS, "alpha"));
        assertEquals("s3://bucket/dept=alpha/*.parquet", GlobExpander.rewriteGlobWithHints("s3://bucket/dept=*/*.parquet", hints));
    }

    /** The same veto covers the multi-value form, which leaves the wildcard. */
    public void testMultiValueRewriteDeclinesOnAMetacharacter() {
        var hints = List.of(hint("dept", PartitionFilterHintExtractor.Operator.IN, "alpha", "b[c"));
        assertEquals("s3://bucket/dept=*/*.parquet", GlobExpander.rewriteGlobWithHints("s3://bucket/dept=*/*.parquet", hints));
    }

    // -- entry-point characterization: expand() vs expandGlob() --

    /**
     * Brace alternation through the entry point datasets actually use. It used to be unreachable: {@code expand}
     * split on every comma before any brace parsing, so {@code s3://b/data/{a,b}.csv} was torn into
     * {@code s3://b/data/{a} and {@code b}.csv}, and the second fragment failed for having no scheme. The matcher
     * had always supported alternation; the entry point simply never let a pattern reach it intact.
     */
    public void testBraceAlternationResolvesThroughTheRealEntryPoint() throws IOException {
        StubProvider provider = new StubProvider(List.of());
        provider.existingPaths.add("s3://bucket/data/a.csv");
        provider.existingPaths.add("s3://bucket/data/b.csv");

        FileList result = GlobExpander.expand("s3://bucket/data/{a,b}.csv", provider, null, HIVE_OFF, MAX, MAX);
        assertTrue(result.isResolved());
        assertEquals(2, result.fileCount());
    }

    /** A comma outside braces still separates resources; a comma inside one belongs to the glob. */
    public void testTopLevelCommasStillSeparateResources() throws IOException {
        Map<String, List<StorageEntry>> tree = Map.of(
            "s3://bucket/a/",
            List.of(entry("s3://bucket/a/one.csv", 10)),
            "s3://bucket/b/",
            List.of(entry("s3://bucket/b/two.csv", 20))
        );
        FileList result = GlobExpander.expand(
            "s3://bucket/a/*.csv,s3://bucket/b/*.csv",
            new PrefixAwareStubProvider(tree),
            null,
            HIVE_OFF,
            MAX,
            MAX
        );
        assertEquals("both resources listed", 2, result.fileCount());
    }

    /** A numeric range has no comma, so it always survived the split; it must keep working unchanged. */
    public void testNumericRangeStillResolvesThroughTheRealEntryPoint() throws IOException {
        StubProvider provider = new StubProvider(List.of());
        provider.existingPaths.add("s3://bucket/data/1.csv");
        provider.existingPaths.add("s3://bucket/data/2.csv");

        FileList result = GlobExpander.expand("s3://bucket/data/{1..2}.csv", provider, null, HIVE_OFF, MAX, MAX);
        assertTrue(result.isResolved());
        assertEquals(2, result.fileCount());
    }

    // -- listing cache discriminator --

    /**
     * The property the listing cache key rests on: equal discriminators must mean equal listings. Hints reach the
     * listing through the glob rewrite, the {@code _file.*} filters, and a closed numeric range. This catches a new listing
     * channel added to the expansion but not the discriminator — <b>only for the hint shapes and configs below</b>,
     * so extend {@code hintSets} and {@code configs} whenever a new channel or hint kind is introduced, or it can
     * slip through.
     */
    public void testDiscriminatorDeterminesTheListing() throws IOException {
        // Each partition carries an excludable object as well as data, so crossing the exclusion configs below
        // actually changes the listings rather than producing the same file set under every config.
        Map<String, List<StorageEntry>> tree = Map.of(
            "s3://bucket/data/",
            List.of(entry("s3://bucket/data/year=2024/a.parquet", 100), entry("s3://bucket/data/year=2025/b.parquet", 200)),
            "s3://bucket/data/year=2024/",
            List.of(entry("s3://bucket/data/year=2024/a.parquet", 100), entry("s3://bucket/data/year=2024/_SUCCESS", 0)),
            "s3://bucket/data/year=2025/",
            List.of(entry("s3://bucket/data/year=2025/b.parquet", 200), entry("s3://bucket/data/year=2025/.b.crc", 4))
        );
        // The second glob names no key; its bare * level still binds the year= folders.
        List<String> patterns = List.of("s3://bucket/data/year=*/*.parquet", "s3://bucket/data/*/*.parquet");

        List<List<PartitionFilterHintExtractor.PartitionFilterHint>> hintSets = List.of(
            List.of(),
            List.of(hint("year", PartitionFilterHintExtractor.Operator.EQUALS, 2024)),
            List.of(hint("year", PartitionFilterHintExtractor.Operator.EQUALS, 2025)),
            List.of(
                hint("year", PartitionFilterHintExtractor.Operator.GREATER_THAN_OR_EQUAL, 2025),
                hint("year", PartitionFilterHintExtractor.Operator.LESS_THAN_OR_EQUAL, 2025)
            ),
            List.of(hint("region", PartitionFilterHintExtractor.Operator.EQUALS, "us")),
            List.of(hint("year", PartitionFilterHintExtractor.Operator.IN, 2024)),
            List.of(hint("year", PartitionFilterHintExtractor.Operator.IN, 2025)),
            List.of(hint(FileMetadataColumns.NAME, PartitionFilterHintExtractor.Operator.EQUALS, "a.parquet")),
            List.of(hint(FileMetadataColumns.SIZE, PartitionFilterHintExtractor.Operator.GREATER_THAN, 150)),
            List.of(hint(FileMetadataColumns.NAME, PartitionFilterHintExtractor.Operator.LIKE, "*_20261118T14*"))
        );

        // Crossing hive with the exclusion settings: the default (absent keys), the explicitly-spelled default
        // (which must resolve to — and therefore collide with — the absent case), an empty list, and a custom list.
        List<Map<String, Object>> configs = new ArrayList<>();
        for (Map<String, Object> hive : List.of(HIVE_ON, HIVE_OFF)) {
            configs.add(hive);
            configs.add(withExclusion(hive, ExclusionConfig.DEFAULT_FILE_EXCLUSIONS));
            configs.add(withExclusion(hive, List.of()));
            configs.add(withExclusion(hive, List.of("**/*.tmp")));
        }

        Map<String, List<String>> listingByDiscriminator = new HashMap<>();
        for (String pattern : patterns) {
            for (var hints : hintSets) {
                for (Map<String, Object> hive : configs) {
                    String discriminator = GlobExpander.listingCacheDiscriminator(pattern, hints, hive);
                    List<String> files = paths(GlobExpander.expand(pattern, new PrefixAwareStubProvider(tree), hints, hive, MAX, MAX));
                    List<String> previous = listingByDiscriminator.putIfAbsent(discriminator, files);
                    if (previous != null) {
                        assertEquals("same discriminator must mean the same listing", previous, files);
                    }
                }
            }
        }
    }

    /**
     * The exclusion settings are a listing channel — they change which entries survive the iterator loop — so they
     * must be part of the cache key. The pattern is a flat {@code *} so that {@code _SUCCESS} genuinely matches the
     * glob and the two configs produce different listings. It verifies both that the discriminator moves
     * (cache-safety) and that the expansions actually differ (the channel is wired in).
     */
    public void testDiscriminatorCoversExclusionConfigChannel() throws IOException {
        Map<String, List<StorageEntry>> tree = Map.of(
            "s3://bucket/data/",
            List.of(entry("s3://bucket/data/_SUCCESS", 0), entry("s3://bucket/data/file.parquet", 100))
        );
        String pattern = "s3://bucket/data/*";
        PrefixAwareStubProvider provider = new PrefixAwareStubProvider(tree);

        // The flag must produce different cache keys — a cached filtered listing must not be served to an
        // unfiltered request (or vice versa).
        String discriminatorOn = GlobExpander.listingCacheDiscriminator(pattern, null, HIVE_OFF);
        String discriminatorOff = GlobExpander.listingCacheDiscriminator(pattern, null, NO_EXCLUSION);
        assertNotEquals("the exclusion settings must move the discriminator", discriminatorOn, discriminatorOff);

        // The expansions must actually differ — _SUCCESS matches * but the default exclusions drop it.
        FileList withExclusion = GlobExpander.expand(pattern, provider, null, HIVE_OFF, MAX, MAX);
        FileList withoutExclusion = GlobExpander.expand(pattern, provider, null, NO_EXCLUSION, MAX, MAX);
        assertEquals("default exclusions: only the data file survives", 1, withExclusion.fileCount());
        assertEquals("empty exclusion list: _SUCCESS included", 2, withoutExclusion.fileCount());

        assertEquals("the exclusion is logged, not carried on a listing with files", List.of(), withExclusion.listingWarnings());
    }

    /**
     * An empty {@code file_exclusions} list turns name-based exclusion off, so the marker is listed again. It does
     * NOT restore the whole pre-exclusion listing: directory placeholder keys stay skipped unconditionally, because
     * that rule is listing normalization rather than exclusion policy. This also proves the default is resolved
     * from the settings rather than hard-wired inside the expansion.
     */
    public void testNonDataExclusionCanBeDisabled() throws IOException {
        List<StorageEntry> listing = List.of(entry("s3://bucket/data/_SUCCESS", 0), entry("s3://bucket/data/file.parquet", 100));
        StubProvider provider = new StubProvider(listing);

        FileList excluded = GlobExpander.expand("s3://bucket/data/*", provider, null, HIVE_OFF, MAX, MAX);
        assertEquals("default exclusions: _SUCCESS must be filtered out", 1, excluded.fileCount());

        FileList raw = GlobExpander.expand("s3://bucket/data/*", provider, null, NO_EXCLUSION, MAX, MAX);
        assertEquals("empty exclusion list: _SUCCESS must be present", 2, raw.fileCount());

        assertEquals("the exclusion is logged, not carried on a listing with files", List.of(), excluded.listingWarnings());
    }

    /**
     * Non-data exclusion must apply through the comma-separated path ({@code doExpandCommaSeparated}), not just the
     * single-glob path. Each comma segment independently expands with the rewrite fallback, which in turn calls
     * {@code doExpandGlob} where the filter lives — so the resolved config must be threaded all the way.
     */
    public void testNonDataExclusionAppliesToCommaSeparatedSegments() throws IOException {
        Map<String, List<StorageEntry>> tree = Map.of(
            "s3://bucket/a/",
            List.of(entry("s3://bucket/a/_SUCCESS", 0), entry("s3://bucket/a/file1.parquet", 100)),
            "s3://bucket/b/",
            List.of(entry("s3://bucket/b/.part-r-00001.parquet.crc", 10), entry("s3://bucket/b/file2.parquet", 200))
        );
        String paths = "s3://bucket/a/*,s3://bucket/b/*";

        FileList result = GlobExpander.expand(paths, new PrefixAwareStubProvider(tree), null, HIVE_OFF, MAX, MAX);
        assertEquals("both segments: only data files survive", 2, result.fileCount());
        List<String> names = new ArrayList<>();
        for (int i = 0; i < result.fileCount(); i++) {
            names.add(result.path(i).toString());
        }
        assertTrue(names.contains("s3://bucket/a/file1.parquet"));
        assertTrue(names.contains("s3://bucket/b/file2.parquet"));

        assertEquals("the exclusion is logged, not carried on a listing with files", List.of(), result.listingWarnings());
    }

    /**
     * The refactor from a fixed predicate to a resolved {@link ExclusionConfig} rewrote the discriminator's
     * encoding. Byte-stability is not required — the string never leaves the node, it only keys an in-process
     * cache — but the PARTITION must not move: exactly the requests that shared a listing before must share one
     * now, and exactly those that were separated must stay separated. The expected grouping was derived by
     * running this same grouping against the parent commit, not guessed.
     */
    public void testDiscriminatorPartitionUnchangedByExclusionRefactor() {
        String pattern = "s3://bucket/data/year=*/*.parquet";
        List<List<PartitionFilterHintExtractor.PartitionFilterHint>> hintSets = List.of(
            List.of(),
            List.of(hint("year", PartitionFilterHintExtractor.Operator.EQUALS, 2024)),
            List.of(hint("year", PartitionFilterHintExtractor.Operator.EQUALS, 2025)),
            List.of(hint("region", PartitionFilterHintExtractor.Operator.EQUALS, "us")),
            List.of(hint(FileMetadataColumns.NAME, PartitionFilterHintExtractor.Operator.EQUALS, "a.parquet")),
            List.of(hint(FileMetadataColumns.SIZE, PartitionFilterHintExtractor.Operator.GREATER_THAN, 150))
        );

        Map<String, List<Integer>> cellsByDiscriminator = new LinkedHashMap<>();
        int cell = 0;
        for (var hints : hintSets) {
            for (Map<String, Object> hive : List.of(HIVE_ON, HIVE_OFF)) {
                cellsByDiscriminator.computeIfAbsent(GlobExpander.listingCacheDiscriminator(pattern, hints, hive), k -> new ArrayList<>())
                    .add(cell);
                cell++;
            }
        }

        // Cells run hintSet-major: (no hint, year=2024, year=2025, region, _file.name, _file.size) x (HIVE_ON, HIVE_OFF).
        // year=* is walk-eligible, so a region hint joins the key even though this glob has no region=* segment.
        // [1,3,5,7]: with hive off there is no rewrite and no walk, so every non-_file hint collapses onto the un-hinted entry.
        List<List<Integer>> expected = List.of(
            List.of(0),
            List.of(1, 3, 5, 7),
            List.of(2),
            List.of(4),
            List.of(6),
            List.of(8),
            List.of(9),
            List.of(10),
            List.of(11)
        );
        assertEquals(
            "the listing-cache partition must survive the encoding change",
            expected,
            new ArrayList<>(cellsByDiscriminator.values())
        );
    }

    /**
     * A hint on an ordinary data column reaches neither channel, so it must leave the discriminator alone —
     * otherwise every distinct WHERE literal would get its own cache entry and the listing cache would stop
     * hitting for filtered queries.
     */
    public void testDiscriminatorIgnoresHintsThatCannotNarrowTheListing() {
        String pattern = "s3://bucket/data/*.parquet";
        String unhinted = GlobExpander.listingCacheDiscriminator(pattern, null, HIVE_ON);

        var dataColumnHint = List.of(hint("user_id", PartitionFilterHintExtractor.Operator.EQUALS, 42));
        assertEquals(unhinted, GlobExpander.listingCacheDiscriminator(pattern, dataColumnHint, HIVE_ON));

        // A `year=*` segment is absent from this pattern, so even a rewritable hint cannot narrow it.
        var absentPartitionHint = List.of(hint("year", PartitionFilterHintExtractor.Operator.EQUALS, 2024));
        assertEquals(unhinted, GlobExpander.listingCacheDiscriminator(pattern, absentPartitionHint, HIVE_ON));
    }

    /** Every input that changes the listing must change the discriminator. */
    public void testDiscriminatorSeparatesHintsThatNarrowTheListing() {
        String keyed = "s3://bucket/data/year=*/*.parquet";
        String plain = "s3://bucket/data/*.parquet";
        String unhintedKeyed = GlobExpander.listingCacheDiscriminator(keyed, null, HIVE_ON);

        var year2024 = List.of(hint("year", PartitionFilterHintExtractor.Operator.EQUALS, 2024));
        var year2025 = List.of(hint("year", PartitionFilterHintExtractor.Operator.EQUALS, 2025));
        assertNotEquals(unhintedKeyed, GlobExpander.listingCacheDiscriminator(keyed, year2024, HIVE_ON));
        assertNotEquals(
            GlobExpander.listingCacheDiscriminator(keyed, year2024, HIVE_ON),
            GlobExpander.listingCacheDiscriminator(keyed, year2025, HIVE_ON)
        );

        // partition_detection:none disables the rewrite and selects the partition metadata carried by the cached listing.
        assertNotEquals(unhintedKeyed, GlobExpander.listingCacheDiscriminator(keyed, null, HIVE_OFF));

        var fileName = List.of(hint(FileMetadataColumns.NAME, PartitionFilterHintExtractor.Operator.EQUALS, "a.parquet"));
        assertNotEquals(
            GlobExpander.listingCacheDiscriminator(plain, null, HIVE_ON),
            GlobExpander.listingCacheDiscriminator(plain, fileName, HIVE_ON)
        );

        // A value's type is part of its identity: _file.name == "6" and _file.name == 6 do not filter alike.
        var nameSix = List.of(hint(FileMetadataColumns.NAME, PartitionFilterHintExtractor.Operator.EQUALS, "6"));
        var nameSixInt = List.of(hint(FileMetadataColumns.NAME, PartitionFilterHintExtractor.Operator.EQUALS, 6));
        assertNotEquals(
            GlobExpander.listingCacheDiscriminator(plain, nameSix, HIVE_ON),
            GlobExpander.listingCacheDiscriminator(plain, nameSixInt, HIVE_ON)
        );

        var likeHour = List.of(hint(FileMetadataColumns.NAME, PartitionFilterHintExtractor.Operator.LIKE, "*_20261118T14*"));
        var likeNextHour = List.of(hint(FileMetadataColumns.NAME, PartitionFilterHintExtractor.Operator.LIKE, "*_20261118T15*"));
        assertNotEquals(
            GlobExpander.listingCacheDiscriminator(plain, null, HIVE_ON),
            GlobExpander.listingCacheDiscriminator(plain, likeHour, HIVE_ON)
        );
        assertNotEquals(
            GlobExpander.listingCacheDiscriminator(plain, likeHour, HIVE_ON),
            GlobExpander.listingCacheDiscriminator(plain, likeNextHour, HIVE_ON)
        );
        assertNotEquals(
            GlobExpander.listingCacheDiscriminator(plain, fileName, HIVE_ON),
            GlobExpander.listingCacheDiscriminator(plain, likeHour, HIVE_ON)
        );
    }

    /** In a comma-separated list only the pattern segments are rewritten, so only they may move the discriminator. */
    public void testDiscriminatorHandlesCommaSeparatedPaths() {
        String paths = "s3://bucket/a/year=*/*.parquet,s3://bucket/b/plain.parquet";
        var year2024 = List.of(hint("year", PartitionFilterHintExtractor.Operator.EQUALS, "2024"));

        String unhinted = GlobExpander.listingCacheDiscriminator(paths, null, HIVE_ON);
        String hinted = GlobExpander.listingCacheDiscriminator(paths, year2024, HIVE_ON);

        assertNotEquals(unhinted, hinted);
        assertThat(hinted, containsString("s3://bucket/a/year=2024/*.parquet"));
        assertThat(hinted, containsString("s3://bucket/b/plain.parquet"));
    }

    /**
     * Filter literals carry arbitrary characters, including whatever delimiters the encoding uses. Two distinct
     * filters must never encode to the same discriminator — a collision would serve one filter's narrowed listing to
     * the other. Exercises values holding the control characters a naive separator-joined encoding would break on.
     */
    public void testDiscriminatorDoesNotCollideOnValuesContainingDelimiters() {
        String pattern = "s3://bucket/data/*.parquet";

        // A single value that splices in what would be a second value under separator-joining.
        var oneSplicedValue = List.of(
            hint(FileMetadataColumns.NAME, PartitionFilterHintExtractor.Operator.IN, "a\u0001java.lang.String:b")
        );
        var twoValues = List.of(hint(FileMetadataColumns.NAME, PartitionFilterHintExtractor.Operator.IN, "a", "b"));
        assertNotEquals(
            GlobExpander.listingCacheDiscriminator(pattern, oneSplicedValue, HIVE_ON),
            GlobExpander.listingCacheDiscriminator(pattern, twoValues, HIVE_ON)
        );

        // A value carrying the top-level joiner must not fake the pattern/hints boundary.
        var nullByteValue = List.of(hint(FileMetadataColumns.NAME, PartitionFilterHintExtractor.Operator.EQUALS, "x\u0000y"));
        var plainValue = List.of(hint(FileMetadataColumns.NAME, PartitionFilterHintExtractor.Operator.EQUALS, "xy"));
        assertNotEquals(
            GlobExpander.listingCacheDiscriminator(pattern, nullByteValue, HIVE_ON),
            GlobExpander.listingCacheDiscriminator(pattern, plainValue, HIVE_ON)
        );
    }

    // -- helpers --

    private static final int MAX = Integer.MAX_VALUE;

    private static PartitionFilterHintExtractor.PartitionFilterHint hint(
        String column,
        PartitionFilterHintExtractor.Operator op,
        Object... values
    ) {
        return new PartitionFilterHintExtractor.PartitionFilterHint(column, op, List.of(values));
    }

    /** Parent listing for the padded-month cap tests: two {@code 06} files and three {@code 07} files. */
    private static PrefixAwareStubProvider paddedMonthTree() {
        return new PrefixAwareStubProvider(
            Map.of(
                "s3://bucket/data/",
                List.of(
                    entry("s3://bucket/data/month=06/a.parquet", 100),
                    entry("s3://bucket/data/month=06/b.parquet", 100),
                    entry("s3://bucket/data/month=07/c.parquet", 100),
                    entry("s3://bucket/data/month=07/d.parquet", 100),
                    entry("s3://bucket/data/month=07/e.parquet", 100)
                )
            )
        );
    }

    /** Same five files under {@code data/x/}, for a glob whose first segment is {@code *} rather than {@code key=*}. */
    private static PrefixAwareStubProvider nestedPaddedMonthTree() {
        return new PrefixAwareStubProvider(
            Map.of(
                "s3://bucket/data/",
                List.of(
                    entry("s3://bucket/data/x/month=06/a.parquet", 100),
                    entry("s3://bucket/data/x/month=06/b.parquet", 100),
                    entry("s3://bucket/data/x/month=07/c.parquet", 100),
                    entry("s3://bucket/data/x/month=07/d.parquet", 100),
                    entry("s3://bucket/data/x/month=07/e.parquet", 100)
                )
            )
        );
    }

    private static Map<String, Object> templateMonth() {
        return configMapOf(new PartitionConfig(PartitionConfig.Strategy.TEMPLATE, "{month}"));
    }

    private static Map<String, Object> templateAwsLogs() {
        return configMapOf(new PartitionConfig(PartitionConfig.Strategy.TEMPLATE, AWS_LOGS_TEMPLATE));
    }

    private static List<StorageEntry> awsVpcTree() {
        return List.of(
            ListingWalkHarness.entry("s3://bucket/AWSLogs/012345678901/vpcflowlogs/us-east-1/2026/06/05/a.log.gz"),
            ListingWalkHarness.entry("s3://bucket/AWSLogs/012345678901/vpcflowlogs/us-east-1/2026/06/01/b.log.gz"),
            ListingWalkHarness.entry("s3://bucket/AWSLogs/012345678901/vpcflowlogs/us-east-1/2026/07/05/c.log.gz"),
            ListingWalkHarness.entry("s3://bucket/AWSLogs/012345678901/vpcflowlogs/us-west-2/2026/06/05/d.log.gz"),
            ListingWalkHarness.entry("s3://bucket/AWSLogs/999999999999/vpcflowlogs/us-east-1/2026/06/05/e.log.gz")
        );
    }

    /**
     * Files whose template-extracted folder values survive {@link PartitionValueMatcher#keepsIsolated} for every
     * hint. The listing may only change cost; it must not drop a typed match.
     */
    private static List<String> typedTemplateMatches(
        List<StorageEntry> tree,
        String template,
        List<PartitionFilterHintExtractor.PartitionFilterHint> hints
    ) {
        Set<String> columns = new LinkedHashSet<>();
        for (PartitionFilterHintExtractor.PartitionFilterHint hint : hints) {
            columns.add(hint.columnName());
        }
        List<String> kept = new ArrayList<>();
        for (StorageEntry entry : tree) {
            boolean keep = true;
            for (String column : columns) {
                String raw = TemplatePartitionDetector.columnValue(entry.path().path(), column, template);
                if (raw == null) {
                    continue;
                }
                if (PartitionValueMatcher.keepsIsolated(raw, PartitionValueMatcher.hintsFor(column, hints), null) == false) {
                    keep = false;
                    break;
                }
            }
            if (keep) {
                kept.add(entry.path().toString());
            }
        }
        kept.sort(Comparator.naturalOrder());
        return kept;
    }

    /** Same tree as {@link #paddedMonthTree}, on a provider whose {@code listChildren} lets the walk run. */
    private static TreeStubProvider paddedMonthWalkTree() {
        return new TreeStubProvider(
            List.of(
                entry("s3://bucket/data/month=06/a.parquet", 100),
                entry("s3://bucket/data/month=06/b.parquet", 100),
                entry("s3://bucket/data/month=07/c.parquet", 100),
                entry("s3://bucket/data/month=07/d.parquet", 100),
                entry("s3://bucket/data/month=07/e.parquet", 100)
            )
        );
    }

    private static void assertPaddedMonthWalkKeepsTypedMatch(PartitionFilterHintExtractor.Operator op) throws IOException {
        TreeStubProvider provider = paddedMonthWalkTree();
        var hints = List.of(hint("month", op, 6));

        FileList result = GlobExpander.expand("s3://bucket/data/month=*/*.parquet", provider, hints, HIVE_ON, 4, MAX);

        assertEquals(List.of("s3://bucket/data/month=06/a.parquet", "s3://bucket/data/month=06/b.parquet"), paths(result));
        assertEquals(List.of("s3://bucket/data/month=06/"), provider.listedPrefixes);
        assertEquals(List.of("s3://bucket/data/"), provider.childListedPrefixes);
        assertFalse("month=07 must not be enumerated", provider.enumeratedFiles.stream().anyMatch(p -> p.contains("month=07")));
        assertFalse("an empty walk must not flat-list the parent", provider.listedPrefixes.contains("s3://bucket/data/"));
    }

    /**
     * A template-partitioned dataset narrows its glob from a filter hint. No such dataset could before: the
     * production listing paths passed no {@link PartitionConfig}, and the template rewrite needs one. Separately,
     * {@code effectivePattern} gated the rewrite on the Hive boolean, which is the wrong axis once a strategy
     * exists; it gates on {@code Strategy.NONE} now. Driven through the public entry point so it exercises the
     * boundary resolution, not just the rewrite helper.
     */
    public void testTemplateConfigNarrowsGlobWithHints() throws IOException {
        Map<String, List<StorageEntry>> tree = new HashMap<>();
        tree.put("s3://bucket/logs/", List.of(entry("s3://bucket/logs/2024/a.parquet", 1), entry("s3://bucket/logs/2025/b.parquet", 1)));
        tree.put("s3://bucket/logs/2024/", List.of(entry("s3://bucket/logs/2024/a.parquet", 1)));
        tree.put("s3://bucket/logs/2025/", List.of(entry("s3://bucket/logs/2025/b.parquet", 1)));

        List<PartitionFilterHintExtractor.PartitionFilterHint> hints = List.of(
            new PartitionFilterHintExtractor.PartitionFilterHint("year", PartitionFilterHintExtractor.Operator.EQUALS, List.of("2024"))
        );
        Map<String, Object> templateSettings = Map.of(
            PartitionConfig.CONFIG_PARTITIONING_DETECTION,
            "template",
            PartitionConfig.CONFIG_PARTITIONING_PATH,
            "{year}"
        );

        FileList result = GlobExpander.expand(
            "s3://bucket/logs/*/*.parquet",
            new PrefixAwareStubProvider(tree),
            hints,
            templateSettings,
            MAX,
            MAX
        );

        assertEquals(
            "the template partition column must be detected",
            Set.of("year"),
            result.partitionMetadata().partitionColumns().keySet()
        );
        for (int i = 0; i < result.fileCount(); i++) {
            assertThat("only the 2024 partition may survive the rewrite", result.path(i).toString(), containsString("/2024/"));
        }
    }

    /**
     * Two datasets on the same glob with the same strategy but different templates produce different partition
     * columns from an identical effective pattern. The cached {@code FileList} carries its {@code PartitionMetadata},
     * so if the identity bound only the strategy they would share one entry and one would be served the other's
     * columns. Covers the non-null-template arm of {@code ListingIdentity.encode}.
     */
    public void testListingIdentitySeparatesTemplatesWithinOneStrategy() {
        String glob = "s3://bucket/logs/*" + "/*.parquet";
        Map<String, Object> byYear = Map.of(
            PartitionConfig.CONFIG_PARTITIONING_DETECTION,
            "template",
            PartitionConfig.CONFIG_PARTITIONING_PATH,
            "{year}"
        );
        Map<String, Object> byRegion = Map.of(
            PartitionConfig.CONFIG_PARTITIONING_DETECTION,
            "template",
            PartitionConfig.CONFIG_PARTITIONING_PATH,
            "{region}"
        );

        assertNotEquals(
            "two templates under one strategy must not share a listing-cache entry",
            GlobExpander.listingCacheDiscriminator(glob, null, byYear),
            GlobExpander.listingCacheDiscriminator(glob, null, byRegion)
        );
        // A null template and an empty one stay distinct, which is what the null marker in encode() buys.
        assertNotEquals(
            "an absent template and an empty one must encode differently",
            GlobExpander.listingCacheDiscriminator(glob, null, Map.of(PartitionConfig.CONFIG_PARTITIONING_DETECTION, "hive")),
            GlobExpander.listingCacheDiscriminator(
                glob,
                null,
                Map.of(PartitionConfig.CONFIG_PARTITIONING_DETECTION, "hive", PartitionConfig.CONFIG_PARTITIONING_PATH, "")
            )
        );
    }

    /**
     * The template rewrite narrows a bare glob segment to the template's spelling of the value. That is only sound
     * under a TEMPLATE strategy: under HIVE the same rewrite would list a coincidental {@code data/2024/} folder
     * instead of the real {@code data/year=2024/}, and because that listing is non-empty the rewrite-to-empty
     * fallback never fires.
     */
    public void testRewriteGlobHiveStrategyIgnoresTemplate() {
        List<PartitionFilterHintExtractor.PartitionFilterHint> hints = List.of(
            new PartitionFilterHintExtractor.PartitionFilterHint("year", PartitionFilterHintExtractor.Operator.EQUALS, List.of("2024"))
        );
        String pattern = "s3://bucket/data/*" + "/*.parquet";

        assertEquals(
            "a hive strategy must not apply the path template to the glob",
            pattern,
            GlobExpander.rewriteGlobWithHints(pattern, hints, new PartitionConfig(PartitionConfig.Strategy.HIVE, "{year}"))
        );
        assertEquals(
            "auto may still resolve to hive at detect time, so it must not apply the template either",
            pattern,
            GlobExpander.rewriteGlobWithHints(pattern, hints, new PartitionConfig(PartitionConfig.Strategy.AUTO, "{year}"))
        );
    }

    /** The key=value segment rewrite is untouched by that gate — hive keeps the narrowing it always had. */
    public void testRewriteGlobHiveStrategyStillRewritesKeyValueSegments() {
        List<PartitionFilterHintExtractor.PartitionFilterHint> hints = List.of(
            new PartitionFilterHintExtractor.PartitionFilterHint("year", PartitionFilterHintExtractor.Operator.EQUALS, List.of("2024"))
        );

        assertEquals(
            "s3://bucket/data/year=2024/*.parquet",
            GlobExpander.rewriteGlobWithHints(
                "s3://bucket/data/year=*/*.parquet",
                hints,
                new PartitionConfig(PartitionConfig.Strategy.HIVE, "{year}")
            )
        );
    }

    /**
     * Under TEMPLATE the bound column value is the whole directory segment, so the key=value segment rewrite would
     * narrow on the wrong axis — spelling a template-bound {@code part=a} as the segment {@code part=part=a}. The
     * template rewrite is the only one whose spelling matches how the value was bound; when it declines, the pattern
     * must be left alone.
     */
    public void testRewriteGlobTemplateStrategyDoesNotFallBackToKeyValueRewrite() {
        List<PartitionFilterHintExtractor.PartitionFilterHint> hints = List.of(
            new PartitionFilterHintExtractor.PartitionFilterHint("part", PartitionFilterHintExtractor.Operator.EQUALS, List.of("part=a"))
        );
        String pattern = "s3://bucket/data/part=*/*.parquet";

        assertEquals(
            "a template strategy must not apply the key=value segment rewrite",
            pattern,
            GlobExpander.rewriteGlobWithHints(pattern, hints, new PartitionConfig(PartitionConfig.Strategy.TEMPLATE, "{part}"))
        );
    }

    public void testRewriteGlobWithTemplateCompositeLiteralPrefixSplice() {
        var yearHint = List.of(hint("year", PartitionFilterHintExtractor.Operator.EQUALS, 2026));
        PartitionConfig dtConfig = new PartitionConfig(PartitionConfig.Strategy.TEMPLATE, "dt={year}-{month}-{day}");
        assertEquals(
            "s3://bucket/data/dt=*/*.parquet",
            GlobExpander.rewriteGlobWithHints("s3://bucket/data/*/*.parquet", yearHint, dtConfig)
        );

        // Empty mandatory literal prefix leaves * unchanged (never exact-value splice).
        PartitionConfig bareComposite = new PartitionConfig(PartitionConfig.Strategy.TEMPLATE, "{year}-{month}-{day}");
        assertEquals(
            "s3://bucket/data/*/*.parquet",
            GlobExpander.rewriteGlobWithHints("s3://bucket/data/*/*.parquet", yearHint, bareComposite)
        );

        // Mixed whole + composite: unrelated region predicate leaves composite * unspliced (so null-bound folders
        // like us-east-1/_temporary/ survive); constraining a composite column splices its mandatory prefix.
        var regionHint = List.of(hint("region", PartitionFilterHintExtractor.Operator.EQUALS, "us-east-1"));
        PartitionConfig mixedConfig = new PartitionConfig(PartitionConfig.Strategy.TEMPLATE, "{region}/dt={year}-{month}-{day}");
        assertEquals(
            "s3://bucket/data/us-east-1/*/*.parquet",
            GlobExpander.rewriteGlobWithHints("s3://bucket/data/*/*/*.parquet", regionHint, mixedConfig)
        );
        var regionAndYearHints = List.of(
            hint("region", PartitionFilterHintExtractor.Operator.EQUALS, "us-east-1"),
            hint("year", PartitionFilterHintExtractor.Operator.EQUALS, 2026)
        );
        assertEquals(
            "s3://bucket/data/us-east-1/dt=*/*.parquet",
            GlobExpander.rewriteGlobWithHints("s3://bucket/data/*/*/*.parquet", regionAndYearHints, mixedConfig)
        );

        // y={year}/m={month}/d={day} splices only constrained segments.
        PartitionConfig ymdConfig = new PartitionConfig(PartitionConfig.Strategy.TEMPLATE, "y={year}/m={month}/d={day}");
        assertEquals(
            "s3://bucket/data/y=*/*/*/*.parquet",
            GlobExpander.rewriteGlobWithHints("s3://bucket/data/*/*/*/*.parquet", yearHint, ymdConfig)
        );
        var ymdHints = List.of(
            hint("year", PartitionFilterHintExtractor.Operator.EQUALS, 2026),
            hint("month", PartitionFilterHintExtractor.Operator.EQUALS, 8),
            hint("day", PartitionFilterHintExtractor.Operator.EQUALS, 29)
        );
        assertEquals(
            "s3://bucket/data/y=*/m=*/d=*/*.parquet",
            GlobExpander.rewriteGlobWithHints("s3://bucket/data/*/*/*/*.parquet", ymdHints, ymdConfig)
        );

        // Projected partition_spec hints do NOT prove a composite column is non-null, so they leave * unspliced.
        var specProjectedYear = List.of(
            PartitionFilterHintExtractor.PartitionFilterHint.specProjected("year", PartitionFilterHintExtractor.Operator.IN, List.of(2026))
        );
        assertEquals(
            "s3://bucket/data/*/*.parquet",
            GlobExpander.rewriteGlobWithHints("s3://bucket/data/*/*.parquet", specProjectedYear, dtConfig)
        );
        var identityYear = List.of(
            PartitionFilterHintExtractor.PartitionFilterHint.identityBind(
                "year",
                PartitionFilterHintExtractor.Operator.EQUALS,
                List.of(2026)
            )
        );
        assertEquals(
            "s3://bucket/data/*/*.parquet",
            GlobExpander.rewriteGlobWithHints("s3://bucket/data/*/*.parquet", identityYear, dtConfig)
        );
        // When both a specProjected hint and a direct partition-column hint exist on the same column, direct wins.
        var specAndDirect = List.of(specProjectedYear.getFirst(), yearHint.getFirst());
        assertEquals(
            "s3://bucket/data/dt=*/*.parquet",
            GlobExpander.rewriteGlobWithHints("s3://bucket/data/*/*.parquet", specAndDirect, dtConfig)
        );
    }

    public void testCompositeMismatchRemainsInferenceAnchorWhenAllFoldersPruned() throws IOException {
        ListingWalkHarness provider = new ListingWalkHarness(List.of(ListingWalkHarness.entry("s3://bucket/data/us/other/a.parquet")));
        Map<String, Object> config = Map.of(
            PartitionConfig.CONFIG_PARTITIONING_DETECTION,
            "template",
            PartitionConfig.CONFIG_PARTITIONING_PATH,
            "{region}/dt={year}-{month}",
            "file_exclusions",
            List.of()
        );
        List<PartitionFilterHintExtractor.PartitionFilterHint> euOnly = List.of(
            hint("region", PartitionFilterHintExtractor.Operator.EQUALS, "eu")
        );
        FileList listed = GlobExpander.expand("s3://bucket/data/*/*/*.parquet", provider, euOnly, config, MAX, MAX);
        assertTrue(listed.isInferenceAnchor());
        assertEquals(List.of("s3://bucket/data/us/other/a.parquet"), paths(listed));
    }

    public void testCompositePrefixOnlySpliceKeepsInferenceAnchor() throws IOException {
        ListingWalkHarness provider = new ListingWalkHarness(List.of(ListingWalkHarness.entry("s3://bucket/other/f.csv")));
        Map<String, Object> config = Map.of(
            PartitionConfig.CONFIG_PARTITIONING_DETECTION,
            "template",
            PartitionConfig.CONFIG_PARTITIONING_PATH,
            "loc={region}-{zone}",
            "file_exclusions",
            List.of()
        );
        List<PartitionFilterHintExtractor.PartitionFilterHint> usOnly = List.of(
            hint("region", PartitionFilterHintExtractor.Operator.EQUALS, "us")
        );
        FileList listed = GlobExpander.expand("s3://bucket/*/*.csv", provider, usOnly, config, MAX, MAX);
        assertTrue(listed.isInferenceAnchor());
        assertEquals(List.of("s3://bucket/other/f.csv"), paths(listed));
        assertNull(listed.partitionMetadata().getValue(0, "region"));
        assertNull(listed.partitionMetadata().getValue(0, "zone"));

        // Mixed case: exact placeholder splice {region} -> eu plus trailing composite prefix splice loc=*
        // must still keep the inference anchor from the parent of {region}.
        ListingWalkHarness mixedProvider = new ListingWalkHarness(List.of(ListingWalkHarness.entry("s3://bucket/data/us/other/f.csv")));
        Map<String, Object> mixedConfig = Map.of(
            PartitionConfig.CONFIG_PARTITIONING_DETECTION,
            "template",
            PartitionConfig.CONFIG_PARTITIONING_PATH,
            "{region}/loc={zone}-{az}",
            "file_exclusions",
            List.of()
        );
        List<PartitionFilterHintExtractor.PartitionFilterHint> mixedHints = List.of(
            hint("region", PartitionFilterHintExtractor.Operator.EQUALS, "eu"),
            hint("zone", PartitionFilterHintExtractor.Operator.EQUALS, "a")
        );
        FileList mixedListed = GlobExpander.expand("s3://bucket/data/*/*/*.csv", mixedProvider, mixedHints, mixedConfig, MAX, MAX);
        assertTrue(mixedListed.isInferenceAnchor());
        assertEquals(List.of("s3://bucket/data/us/other/f.csv"), paths(mixedListed));
    }

    public void testCompositeUnrelatedPredicatePreservesNullBoundRow() throws IOException {
        ListingWalkHarness provider = new ListingWalkHarness(
            List.of(
                ListingWalkHarness.entry("s3://bucket/data/us/dt=2026-08/a.parquet"),
                ListingWalkHarness.entry("s3://bucket/data/us/_temporary/b.parquet"),
                ListingWalkHarness.entry("s3://bucket/data/eu/dt=2026-08/c.parquet")
            )
        );
        Map<String, Object> config = Map.of(
            PartitionConfig.CONFIG_PARTITIONING_DETECTION,
            "template",
            PartitionConfig.CONFIG_PARTITIONING_PATH,
            "{region}/dt={year}-{month}",
            "file_exclusions",
            List.of()
        );
        List<PartitionFilterHintExtractor.PartitionFilterHint> regionOnly = List.of(
            hint("region", PartitionFilterHintExtractor.Operator.EQUALS, "us")
        );
        FileList listed = GlobExpander.expand("s3://bucket/data/*/*/*.parquet", provider, regionOnly, config, MAX, MAX);
        assertEquals(List.of("s3://bucket/data/us/_temporary/b.parquet", "s3://bucket/data/us/dt=2026-08/a.parquet"), paths(listed));
        assertEquals("us", listed.partitionMetadata().getValue(0, "region"));
        assertNull(listed.partitionMetadata().getValue(0, "year"));
        assertEquals(2026, listed.partitionMetadata().getValue(1, "year"));
    }

    public void testAutoMixedTemplateIsWalkableForHiveAndOverCapDegradesLeniently() throws IOException {
        ListingWalkHarness walkProvider = new ListingWalkHarness(
            List.of(
                ListingWalkHarness.entry("s3://bucket/data/region=us/dt=2026-08/a.parquet"),
                ListingWalkHarness.entry("s3://bucket/data/region=eu/dt=2026-09/b.parquet")
            )
        );
        List<PartitionFilterHintExtractor.PartitionFilterHint> hints = List.of(
            hint("region", PartitionFilterHintExtractor.Operator.EQUALS, "us")
        );
        Map<String, Object> autoMixed = Map.of(
            PartitionConfig.CONFIG_PARTITIONING_DETECTION,
            "auto",
            PartitionConfig.CONFIG_PARTITIONING_PATH,
            "{region}/dt={year}-{month}"
        );
        FileList result = GlobExpander.expand("s3://bucket/data/region=*/*/*.parquet", walkProvider, hints, autoMixed, MAX, MAX);
        assertEquals(Set.of("region", "dt"), result.partitionMetadata().partitionColumns().keySet());
        assertEquals(1, result.fileCount());
        assertFalse("mixed AUTO must walk Hive rather than flat-listing root", walkProvider.listedPrefixes().contains("s3://bucket/data/"));

        // Over-cap inline template degrades cleanly to Literal without throwing.
        Map<String, Object> overCap = Map.of(
            PartitionConfig.CONFIG_PARTITIONING_DETECTION,
            "template",
            PartitionConfig.CONFIG_PARTITIONING_PATH,
            "{a}-{b}-{c}-{d}-{e}-{f}-{g}-{h}-{i}"
        );
        ListingWalkHarness overCapProvider = new ListingWalkHarness(
            List.of(
                ListingWalkHarness.entry("s3://bucket/data/region=us/dt=2026-08/a.parquet"),
                ListingWalkHarness.entry("s3://bucket/data/region=eu/dt=2026-09/b.parquet")
            )
        );
        FileList overCapResult = GlobExpander.expand("s3://bucket/data/*/*/*.parquet", overCapProvider, null, overCap, MAX, MAX);
        assertEquals(Set.of("region", "dt"), overCapResult.partitionMetadata().partitionColumns().keySet());
    }

    /**
     * Lists only the entries under the requested prefix, as a real provider does. {@link StubProvider} returns its
     * whole listing whatever the prefix, which makes a glob narrowed onto a missing folder indistinguishable from an
     * un-narrowed one — the reason the listing layer's pruning bugs never surfaced in these tests.
     *
     * <p>{@code throwOnUnknownPrefix} models {@code LocalStorageProvider}, which throws
     * {@link NoSuchFileException} on a missing directory where an object store returns an empty listing.
     * {@code unknownPrefixFailure} overrides that exception so a test can pin other listing IO.
     */
    private static class PrefixAwareStubProvider implements StorageProvider {
        @Override
        public StorageChildren listChildren(StoragePath prefix, int limit) {
            return null; // directory-aware listing is irrelevant to this test double
        }

        private final Map<String, List<StorageEntry>> listingsByPrefix;
        final List<String> listedPrefixes = new ArrayList<>();
        boolean throwOnUnknownPrefix = false;
        IOException unknownPrefixFailure;
        int listCallCount = 0;

        PrefixAwareStubProvider(Map<String, List<StorageEntry>> listingsByPrefix) {
            this.listingsByPrefix = listingsByPrefix;
        }

        @Override
        public StorageObject newObject(StoragePath path) {
            return new StubStorageObject(path, 0, false);
        }

        @Override
        public StorageObject newObject(StoragePath path, long length) {
            return new StubStorageObject(path, length, true);
        }

        @Override
        public StorageObject newObject(StoragePath path, long length, Instant lastModified) {
            return new StubStorageObject(path, length, true);
        }

        @Override
        public StorageIterator listObjects(StoragePath prefix, boolean recursive) throws IOException {
            listCallCount++;
            listedPrefixes.add(prefix.toString());
            List<StorageEntry> entries = listingsByPrefix.get(prefix.toString());
            if (entries == null) {
                if (throwOnUnknownPrefix) {
                    if (unknownPrefixFailure != null) {
                        throw unknownPrefixFailure;
                    }
                    throw new NoSuchFileException(prefix.toString());
                }
                entries = List.of();
            }
            List<StorageEntry> snapshot = entries;
            return new StorageIterator() {
                private final Iterator<StorageEntry> it = snapshot.iterator();

                @Override
                public boolean hasNext() {
                    return it.hasNext();
                }

                @Override
                public StorageEntry next() {
                    if (it.hasNext() == false) {
                        throw new NoSuchElementException();
                    }
                    return it.next();
                }

                @Override
                public void close() {}
            };
        }

        @Override
        public boolean exists(StoragePath path) {
            return false;
        }

        @Override
        public List<String> supportedSchemes() {
            return List.of("s3");
        }

        @Override
        public void close() {}
    }

    private static Map<String, Object> withExclusion(Map<String, Object> base, List<String> exclusions) {
        Map<String, Object> config = new HashMap<>(base);
        config.put(ExclusionConfig.CONFIG_FILE_EXCLUSIONS, exclusions);
        return config;
    }

    /**
     * The extent is part of the listing's address. Sharing a bounded listing is only safe because of this: a query
     * that wants the whole pattern cannot be served a prefix of it, and two different bounds are two different
     * answers. Before the extent joined the key, a bound had to bypass the cache entirely for want of a way to say
     * which of the two values a holder had.
     */
    public void testTheListingCacheKeyDistinguishesTheExtentAsked() {
        String pattern = "s3://bucket/data/year=*/month=*/*.parquet";
        String unbounded = GlobExpander.listingCacheDiscriminator(pattern, null, HIVE_ON, ListingExtents.UNBOUNDED);
        String thousand = GlobExpander.listingCacheDiscriminator(pattern, null, HIVE_ON, new ListingExtents(1000));
        String ten = GlobExpander.listingCacheDiscriminator(pattern, null, HIVE_ON, new ListingExtents(10));

        assertNotEquals("a prefix of the pattern is not the pattern", unbounded, thousand);
        assertNotEquals("and two different prefixes are two different answers", thousand, ten);
        assertEquals(
            "while the same bound on the same pattern is the same question",
            thousand,
            GlobExpander.listingCacheDiscriminator(pattern, null, HIVE_ON, new ListingExtents(1000))
        );
        assertEquals(
            "and the no-extent overload means the unbounded ask",
            unbounded,
            GlobExpander.listingCacheDiscriminator(pattern, null, HIVE_ON)
        );
    }

    private static StorageEntry entry(String path, long length) {
        return new StorageEntry(StoragePath.of(path), length, Instant.EPOCH);
    }

    private static class StubProvider implements StorageProvider {
        @Override
        public StorageChildren listChildren(StoragePath prefix, int limit) {
            return null; // directory-aware listing is irrelevant to this test double
        }

        private final List<StorageEntry> listing;
        private final List<String> existingPaths = new ArrayList<>();
        /** The version each path's existence probe reports, by path string. Absent paths report none. */
        private final Map<String, String> probedVersions = new HashMap<>();

        StubProvider(List<StorageEntry> listing) {
            this.listing = listing;
        }

        @Override
        public StorageObject newObject(StoragePath path) {
            return new StubStorageObject(path, 0, existingPaths.contains(path.toString()), probedVersions.get(path.toString()));
        }

        @Override
        public StorageObject newObject(StoragePath path, long length) {
            return new StubStorageObject(path, length, true);
        }

        @Override
        public StorageObject newObject(StoragePath path, long length, Instant lastModified) {
            return new StubStorageObject(path, length, true);
        }

        @Override
        public StorageIterator listObjects(StoragePath prefix, boolean recursive) {
            return new StorageIterator() {
                private final Iterator<StorageEntry> it = listing.iterator();

                @Override
                public boolean hasNext() {
                    return it.hasNext();
                }

                @Override
                public StorageEntry next() {
                    if (it.hasNext() == false) {
                        throw new NoSuchElementException();
                    }
                    return it.next();
                }

                @Override
                public void close() {}
            };
        }

        @Override
        public boolean exists(StoragePath path) {
            return existingPaths.contains(path.toString());
        }

        @Override
        public List<String> supportedSchemes() {
            return List.of("s3");
        }

        @Override
        public void close() {}
    }

    private static class StubStorageObject extends AbstractTestStorageObject {
        private final StoragePath path;
        private final long length;
        private final boolean exists;
        private final String probedVersion;

        StubStorageObject(StoragePath path, long length, boolean exists) {
            this(path, length, exists, null);
        }

        StubStorageObject(StoragePath path, long length, boolean exists, String probedVersion) {
            this.path = path;
            this.length = length;
            this.exists = exists;
            this.probedVersion = probedVersion;
        }

        /** No pin is ever set here, so this is the only version the stub reports: the one its probe saw. */
        @Override
        public String probedVersion() {
            return probedVersion;
        }

        @Override
        public InputStream newStream() {
            return InputStream.nullInputStream();
        }

        @Override
        public InputStream newStream(long position, long length) {
            return InputStream.nullInputStream();
        }

        @Override
        public long length() {
            return length;
        }

        @Override
        public Instant lastModified() {
            return Instant.EPOCH;
        }

        @Override
        public boolean exists() {
            return exists;
        }

        @Override
        public StoragePath path() {
            return path;
        }
    }

    // -- applyFileMetadataFilters --

    public void testFileMetadataFilterByModifiedTime() {
        Instant cutoff = Instant.parse("2024-06-01T00:00:00Z");
        List<StorageEntry> entries = List.of(
            new StorageEntry(StoragePath.of("s3://b/old.parquet"), 100, Instant.parse("2024-01-15T00:00:00Z")),
            new StorageEntry(StoragePath.of("s3://b/new.parquet"), 200, Instant.parse("2024-07-15T00:00:00Z")),
            new StorageEntry(StoragePath.of("s3://b/newer.parquet"), 300, Instant.parse("2024-12-01T00:00:00Z"))
        );

        var hint = new PartitionFilterHintExtractor.PartitionFilterHint(
            "_file.modified",
            PartitionFilterHintExtractor.Operator.GREATER_THAN,
            List.of(cutoff.toEpochMilli())
        );

        List<StorageEntry> filtered = GlobExpander.applyFileMetadataFilters(entries, List.of(hint));
        assertEquals(2, filtered.size());
        assertEquals("s3://b/new.parquet", filtered.get(0).path().toString());
        assertEquals("s3://b/newer.parquet", filtered.get(1).path().toString());
    }

    public void testFileMetadataFilterBySize() {
        List<StorageEntry> entries = List.of(
            new StorageEntry(StoragePath.of("s3://b/tiny.parquet"), 10, Instant.EPOCH),
            new StorageEntry(StoragePath.of("s3://b/small.parquet"), 1000, Instant.EPOCH),
            new StorageEntry(StoragePath.of("s3://b/big.parquet"), 1000000, Instant.EPOCH)
        );

        var hint = new PartitionFilterHintExtractor.PartitionFilterHint(
            "_file.size",
            PartitionFilterHintExtractor.Operator.GREATER_THAN_OR_EQUAL,
            List.of(1000L)
        );

        List<StorageEntry> filtered = GlobExpander.applyFileMetadataFilters(entries, List.of(hint));
        assertEquals(2, filtered.size());
        assertEquals("s3://b/small.parquet", filtered.get(0).path().toString());
        assertEquals("s3://b/big.parquet", filtered.get(1).path().toString());
    }

    /**
     * {@code _file.record_ref} has no listing-time constant, so a hint on it prunes nothing.
     */
    public void testFileMetadataFilterByRecordRefPrunesNothing() {
        List<StorageEntry> entries = List.of(
            new StorageEntry(StoragePath.of("s3://b/a.parquet"), 10, Instant.EPOCH),
            new StorageEntry(StoragePath.of("s3://b/b.parquet"), 20, Instant.EPOCH)
        );
        var hint = new PartitionFilterHintExtractor.PartitionFilterHint(
            FileMetadataColumns.RECORD_REF,
            PartitionFilterHintExtractor.Operator.EQUALS,
            List.of(1L)
        );
        List<StorageEntry> filtered = GlobExpander.applyFileMetadataFilters(entries, List.of(hint));
        assertEquals(entries, filtered);
    }

    public void testFileMetadataFilterByName() {
        List<StorageEntry> entries = List.of(
            new StorageEntry(StoragePath.of("s3://b/events_2024.parquet"), 100, Instant.EPOCH),
            new StorageEntry(StoragePath.of("s3://b/events_2025.parquet"), 100, Instant.EPOCH),
            new StorageEntry(StoragePath.of("s3://b/other.parquet"), 100, Instant.EPOCH)
        );

        var hint = new PartitionFilterHintExtractor.PartitionFilterHint(
            "_file.name",
            PartitionFilterHintExtractor.Operator.EQUALS,
            List.of("events_2024.parquet")
        );

        List<StorageEntry> filtered = GlobExpander.applyFileMetadataFilters(entries, List.of(hint));
        assertEquals(1, filtered.size());
        assertEquals("s3://b/events_2024.parquet", filtered.get(0).path().toString());
    }

    public void testFileMetadataFilterByNamePrefixRange() {
        List<StorageEntry> entries = List.of(
            new StorageEntry(StoragePath.of("s3://b/2024-03-14-23"), 100, Instant.EPOCH),
            new StorageEntry(StoragePath.of("s3://b/2024-03-15-0"), 100, Instant.EPOCH),
            new StorageEntry(StoragePath.of("s3://b/2024-03-15-23"), 100, Instant.EPOCH),
            new StorageEntry(StoragePath.of("s3://b/2024-03-16-0"), 100, Instant.EPOCH)
        );
        var gte = hint("_file.name", PartitionFilterHintExtractor.Operator.GREATER_THAN_OR_EQUAL, "2024-03-15");
        var lt = hint("_file.name", PartitionFilterHintExtractor.Operator.LESS_THAN, "2024-03-16");
        List<StorageEntry> filtered = GlobExpander.applyFileMetadataFilters(entries, List.of(gte, lt));
        assertEquals(2, filtered.size());
        assertEquals("s3://b/2024-03-15-0", filtered.get(0).path().toString());
        assertEquals("s3://b/2024-03-15-23", filtered.get(1).path().toString());

        Expression startsWith = new StartsWith(
            Source.EMPTY,
            new ExternalMetadataAttribute(Source.EMPTY, FileMetadataColumns.NAME, DataType.KEYWORD),
            Literal.keyword(Source.EMPTY, "2024-03-15")
        );
        List<PartitionFilterHintExtractor.PartitionFilterHint> fromStartsWith = PartitionFilterHintExtractor.fromConjuncts(
            List.of(startsWith),
            Set.of(FileMetadataColumns.NAME),
            Set.of()
        );
        List<StorageEntry> fromExtractor = GlobExpander.applyFileMetadataFilters(entries, fromStartsWith);
        assertEquals(filtered, fromExtractor);
    }

    public void testFileMetadataFilterIgnoresNonFileHints() {
        List<StorageEntry> entries = List.of(new StorageEntry(StoragePath.of("s3://b/file.parquet"), 100, Instant.EPOCH));

        var hint = new PartitionFilterHintExtractor.PartitionFilterHint(
            "year",
            PartitionFilterHintExtractor.Operator.EQUALS,
            List.of(2024)
        );

        List<StorageEntry> filtered = GlobExpander.applyFileMetadataFilters(entries, List.of(hint));
        assertEquals(1, filtered.size());
    }

    public void testFileMetadataFilterNullTimestampIsConservative() {
        List<StorageEntry> entries = List.of(new StorageEntry(StoragePath.of("s3://b/file.parquet"), 100, null));

        var hint = new PartitionFilterHintExtractor.PartitionFilterHint(
            "_file.modified",
            PartitionFilterHintExtractor.Operator.GREATER_THAN,
            List.of(Instant.parse("2024-06-01T00:00:00Z").toEpochMilli())
        );

        // Null timestamp → conservative, don't filter
        List<StorageEntry> filtered = GlobExpander.applyFileMetadataFilters(entries, List.of(hint));
        assertEquals(1, filtered.size());
    }

    public void testFileMetadataFilterCombinesMultipleHints() {
        Instant cutoff = Instant.parse("2024-06-01T00:00:00Z");
        List<StorageEntry> entries = List.of(
            new StorageEntry(StoragePath.of("s3://b/old_small.parquet"), 10, Instant.parse("2024-01-01T00:00:00Z")),
            new StorageEntry(StoragePath.of("s3://b/old_big.parquet"), 1000000, Instant.parse("2024-01-01T00:00:00Z")),
            new StorageEntry(StoragePath.of("s3://b/new_small.parquet"), 10, Instant.parse("2024-07-01T00:00:00Z")),
            new StorageEntry(StoragePath.of("s3://b/new_big.parquet"), 1000000, Instant.parse("2024-07-01T00:00:00Z"))
        );

        var timeHint = new PartitionFilterHintExtractor.PartitionFilterHint(
            "_file.modified",
            PartitionFilterHintExtractor.Operator.GREATER_THAN,
            List.of(cutoff.toEpochMilli())
        );
        var sizeHint = new PartitionFilterHintExtractor.PartitionFilterHint(
            "_file.size",
            PartitionFilterHintExtractor.Operator.GREATER_THAN,
            List.of(100L)
        );

        // Both hints must match: modified > cutoff AND size > 100
        List<StorageEntry> filtered = GlobExpander.applyFileMetadataFilters(entries, List.of(timeHint, sizeHint));
        assertEquals(1, filtered.size());
        assertEquals("s3://b/new_big.parquet", filtered.get(0).path().toString());
    }

    public void testFileMetadataFilterByModifiedIn() {
        Instant t1 = Instant.parse("2024-01-15T00:00:00Z");
        Instant t2 = Instant.parse("2024-07-15T00:00:00Z");
        Instant t3 = Instant.parse("2024-12-01T00:00:00Z");
        List<StorageEntry> entries = List.of(
            new StorageEntry(StoragePath.of("s3://b/a.parquet"), 100, t1),
            new StorageEntry(StoragePath.of("s3://b/b.parquet"), 200, t2),
            new StorageEntry(StoragePath.of("s3://b/c.parquet"), 300, t3)
        );

        // IN with two timestamps — should match a.parquet (t1) and c.parquet (t3)
        var hint = new PartitionFilterHintExtractor.PartitionFilterHint(
            "_file.modified",
            PartitionFilterHintExtractor.Operator.IN,
            List.of(t1.toEpochMilli(), t3.toEpochMilli())
        );

        List<StorageEntry> filtered = GlobExpander.applyFileMetadataFilters(entries, List.of(hint));
        assertEquals(2, filtered.size());
        assertEquals("s3://b/a.parquet", filtered.get(0).path().toString());
        assertEquals("s3://b/c.parquet", filtered.get(1).path().toString());
    }

    public void testFileMetadataFilterBySizeIn() {
        List<StorageEntry> entries = List.of(
            new StorageEntry(StoragePath.of("s3://b/a.parquet"), 100, Instant.EPOCH),
            new StorageEntry(StoragePath.of("s3://b/b.parquet"), 200, Instant.EPOCH),
            new StorageEntry(StoragePath.of("s3://b/c.parquet"), 300, Instant.EPOCH)
        );

        var hint = new PartitionFilterHintExtractor.PartitionFilterHint(
            "_file.size",
            PartitionFilterHintExtractor.Operator.IN,
            List.of(100L, 300L)
        );

        List<StorageEntry> filtered = GlobExpander.applyFileMetadataFilters(entries, List.of(hint));
        assertEquals(2, filtered.size());
        assertEquals("s3://b/a.parquet", filtered.get(0).path().toString());
        assertEquals("s3://b/c.parquet", filtered.get(1).path().toString());
    }

    public void testFileMetadataFilterByNameIn() {
        List<StorageEntry> entries = List.of(
            new StorageEntry(StoragePath.of("s3://b/events.parquet"), 100, Instant.EPOCH),
            new StorageEntry(StoragePath.of("s3://b/logs.parquet"), 100, Instant.EPOCH),
            new StorageEntry(StoragePath.of("s3://b/metrics.parquet"), 100, Instant.EPOCH)
        );

        var hint = new PartitionFilterHintExtractor.PartitionFilterHint(
            "_file.name",
            PartitionFilterHintExtractor.Operator.IN,
            List.of("events.parquet", "metrics.parquet")
        );

        List<StorageEntry> filtered = GlobExpander.applyFileMetadataFilters(entries, List.of(hint));
        assertEquals(2, filtered.size());
        assertEquals("s3://b/events.parquet", filtered.get(0).path().toString());
        assertEquals("s3://b/metrics.parquet", filtered.get(1).path().toString());
    }

    /**
     * The parser builds {@code 99.5} as a {@code DOUBLE} literal and the hint carries it unchanged, so the size
     * comparison must be done in the wider type rather than truncating the bound onto the 99-byte file's size.
     */
    public void testFileMetadataFilterSizeAgainstFractionalBoundKeepsMatchingFile() {
        List<StorageEntry> entries = List.of(
            new StorageEntry(StoragePath.of("s3://b/ninetynine.parquet"), 99, Instant.EPOCH),
            new StorageEntry(StoragePath.of("s3://b/twohundred.parquet"), 200, Instant.EPOCH)
        );

        var hint = new PartitionFilterHintExtractor.PartitionFilterHint(
            "_file.size",
            PartitionFilterHintExtractor.Operator.LESS_THAN,
            List.of(99.5)
        );

        List<StorageEntry> filtered = GlobExpander.applyFileMetadataFilters(entries, List.of(hint));
        assertEquals(List.of("s3://b/ninetynine.parquet"), filtered.stream().map(e -> e.path().toString()).toList());
    }

    public void testFileMetadataFilterSizeNotEqualsFractionalKeepsEveryFile() {
        List<StorageEntry> entries = List.of(
            new StorageEntry(StoragePath.of("s3://b/six.parquet"), 6, Instant.EPOCH),
            new StorageEntry(StoragePath.of("s3://b/seven.parquet"), 7, Instant.EPOCH)
        );

        var hint = new PartitionFilterHintExtractor.PartitionFilterHint(
            "_file.size",
            PartitionFilterHintExtractor.Operator.NOT_EQUALS,
            List.of(6.5)
        );

        assertEquals(entries, GlobExpander.applyFileMetadataFilters(entries, List.of(hint)));
    }

    /**
     * ES|QL orders keywords by UTF-8 bytes (code-point order). A supplementary-plane name sorts above {@code U+E000}
     * in that order but below it in UTF-16 code-unit order.
     */
    public void testFileMetadataFilterNameOrdersLikeTheEngine() {
        String supplementary = "\uD83D\uDE00.parquet"; // U+1F600
        String privateUse = "\uE000";
        assertTrue(new BytesRef(supplementary).compareTo(new BytesRef(privateUse)) > 0);
        List<StorageEntry> entries = List.of(
            new StorageEntry(StoragePath.of("s3://b/" + supplementary), 100, Instant.EPOCH),
            new StorageEntry(StoragePath.of("s3://b/a.parquet"), 100, Instant.EPOCH)
        );

        var hint = new PartitionFilterHintExtractor.PartitionFilterHint(
            "_file.name",
            PartitionFilterHintExtractor.Operator.GREATER_THAN,
            List.of(privateUse)
        );

        List<StorageEntry> filtered = GlobExpander.applyFileMetadataFilters(entries, List.of(hint));
        assertEquals(List.of("s3://b/" + supplementary), filtered.stream().map(e -> e.path().toString()).toList());
    }

    /**
     * A literal the listing cannot parse as an instant decides nothing, under {@code IN} as under {@code ==}. Two
     * values, because the parser builds a one-item {@code IN} as an equality.
     */
    public void testFileMetadataFilterModifiedInWithUnparseableLiteralsKeepsEveryFile() {
        List<StorageEntry> entries = List.of(
            new StorageEntry(StoragePath.of("s3://b/a.parquet"), 100, Instant.parse("2024-01-01T00:00:00Z")),
            new StorageEntry(StoragePath.of("s3://b/b.parquet"), 100, Instant.parse("2030-06-01T00:00:00Z"))
        );

        var equals = new PartitionFilterHintExtractor.PartitionFilterHint(
            "_file.modified",
            PartitionFilterHintExtractor.Operator.EQUALS,
            List.of("2024-01-01")
        );
        var in = new PartitionFilterHintExtractor.PartitionFilterHint(
            "_file.modified",
            PartitionFilterHintExtractor.Operator.IN,
            List.of("2024-01-01", "2024-01-02")
        );

        assertEquals(entries, GlobExpander.applyFileMetadataFilters(entries, List.of(equals)));
        assertEquals(entries, GlobExpander.applyFileMetadataFilters(entries, List.of(in)));
    }

    public void testFileMetadataFilterModifiedInWithOneUnparseableLiteralKeepsTheFile() {
        List<StorageEntry> entries = List.of(
            new StorageEntry(StoragePath.of("s3://b/a.parquet"), 100, Instant.parse("2024-01-01T00:00:00Z"))
        );

        var in = new PartitionFilterHintExtractor.PartitionFilterHint(
            "_file.modified",
            PartitionFilterHintExtractor.Operator.IN,
            List.of("2024-01-01", "2024-01-02T00:00:00Z")
        );

        assertEquals(entries, GlobExpander.applyFileMetadataFilters(entries, List.of(in)));
    }

    /**
     * When every literal in the list parses, a file whose instant none of them names is still pruned.
     */
    public void testFileMetadataFilterModifiedInWithParseableLiteralsStillPrunes() {
        List<StorageEntry> entries = List.of(
            new StorageEntry(StoragePath.of("s3://b/a.parquet"), 100, Instant.parse("2024-01-01T00:00:00Z")),
            new StorageEntry(StoragePath.of("s3://b/b.parquet"), 100, Instant.parse("2030-06-01T00:00:00Z"))
        );

        var in = new PartitionFilterHintExtractor.PartitionFilterHint(
            "_file.modified",
            PartitionFilterHintExtractor.Operator.IN,
            List.of("2024-01-01T00:00:00Z", "2024-01-02T00:00:00Z")
        );

        List<StorageEntry> filtered = GlobExpander.applyFileMetadataFilters(entries, List.of(in));
        assertEquals(List.of("s3://b/a.parquet"), filtered.stream().map(e -> e.path().toString()).toList());
    }

    public void testFileMetadataFilterByNameLikeContainsTimestamp() {
        List<StorageEntry> entries = List.of(
            new StorageEntry(
                StoragePath.of("s3://b/108782077895_vpcflowlogs_eu-west-1_fl-0abc_20261118T1405Z_3f2a.log.gz"),
                100,
                Instant.EPOCH
            ),
            new StorageEntry(
                StoragePath.of("s3://b/108782077895_vpcflowlogs_eu-west-1_fl-0abc_20261118T1505Z_9c1d.log.gz"),
                100,
                Instant.EPOCH
            ),
            new StorageEntry(
                StoragePath.of("s3://b/108782077895_vpcflowlogs_eu-west-1_fl-0abc_20261119T1405Z_3f2a.log.gz"),
                100,
                Instant.EPOCH
            )
        );
        var hint = hint(FileMetadataColumns.NAME, PartitionFilterHintExtractor.Operator.LIKE, "*_20261118T14*");
        List<StorageEntry> filtered = GlobExpander.applyFileMetadataFilters(entries, List.of(hint));
        assertEquals(
            List.of("s3://b/108782077895_vpcflowlogs_eu-west-1_fl-0abc_20261118T1405Z_3f2a.log.gz"),
            filtered.stream().map(e -> e.path().toString()).toList()
        );

        Expression like = new WildcardLike(
            Source.EMPTY,
            new ExternalMetadataAttribute(Source.EMPTY, FileMetadataColumns.NAME, DataType.KEYWORD),
            new WildcardPattern("*_20261118T14*")
        );
        List<PartitionFilterHintExtractor.PartitionFilterHint> fromExtractor = PartitionFilterHintExtractor.fromConjuncts(
            List.of(like),
            Set.of(FileMetadataColumns.NAME),
            Set.of()
        );
        assertEquals(filtered, GlobExpander.applyFileMetadataFilters(entries, fromExtractor));
        assertEquals(
            Boolean.TRUE,
            FileSplitProvider.evaluateFilter(like, Map.of(FileMetadataColumns.NAME, new BytesRef(entries.get(0).path().objectName())))
        );
        assertEquals(
            Boolean.FALSE,
            FileSplitProvider.evaluateFilter(like, Map.of(FileMetadataColumns.NAME, new BytesRef(entries.get(1).path().objectName())))
        );
        assertEquals(
            Boolean.FALSE,
            FileSplitProvider.evaluateFilter(like, Map.of(FileMetadataColumns.NAME, new BytesRef(entries.get(2).path().objectName())))
        );

        Expression contains = new Contains(
            Source.EMPTY,
            new ExternalMetadataAttribute(Source.EMPTY, FileMetadataColumns.NAME, DataType.KEYWORD),
            Literal.keyword(Source.EMPTY, "_20261118T14")
        );
        List<PartitionFilterHintExtractor.PartitionFilterHint> fromContains = PartitionFilterHintExtractor.fromConjuncts(
            List.of(contains),
            Set.of(FileMetadataColumns.NAME),
            Set.of()
        );
        assertEquals(filtered, GlobExpander.applyFileMetadataFilters(entries, fromContains));
    }

    public void testFileMetadataFilterByNameLikeUnderscoreIsLiteral() {
        List<StorageEntry> entries = List.of(
            new StorageEntry(StoragePath.of("s3://b/file_1.parquet"), 100, Instant.EPOCH),
            new StorageEntry(StoragePath.of("s3://b/fileX1.parquet"), 100, Instant.EPOCH)
        );
        var hint = hint(FileMetadataColumns.NAME, PartitionFilterHintExtractor.Operator.LIKE, "file_*.parquet");
        List<StorageEntry> filtered = GlobExpander.applyFileMetadataFilters(entries, List.of(hint));
        assertEquals(List.of("s3://b/file_1.parquet"), filtered.stream().map(e -> e.path().toString()).toList());
    }

    public void testFileMetadataFilterByNameLikeSingleCharWildcard() {
        List<StorageEntry> entries = List.of(
            new StorageEntry(StoragePath.of("s3://b/fileA.parquet"), 100, Instant.EPOCH),
            new StorageEntry(StoragePath.of("s3://b/fileAB.parquet"), 100, Instant.EPOCH)
        );
        var hint = hint(FileMetadataColumns.NAME, PartitionFilterHintExtractor.Operator.LIKE, "file?.parquet");
        List<StorageEntry> filtered = GlobExpander.applyFileMetadataFilters(entries, List.of(hint));
        assertEquals(List.of("s3://b/fileA.parquet"), filtered.stream().map(e -> e.path().toString()).toList());
    }

    public void testFileMetadataFilterByNameLikeEscapedStar() {
        List<StorageEntry> entries = List.of(
            new StorageEntry(StoragePath.of("s3://b/file*.parquet"), 100, Instant.EPOCH),
            new StorageEntry(StoragePath.of("s3://b/fileX.parquet"), 100, Instant.EPOCH)
        );
        var hint = hint(FileMetadataColumns.NAME, PartitionFilterHintExtractor.Operator.LIKE, "file\\*.parquet");
        List<StorageEntry> filtered = GlobExpander.applyFileMetadataFilters(entries, List.of(hint));
        assertEquals(List.of("s3://b/file*.parquet"), filtered.stream().map(e -> e.path().toString()).toList());

        List<StorageEntry> question = List.of(
            new StorageEntry(StoragePath.of("s3://b/file?.parquet"), 100, Instant.EPOCH),
            new StorageEntry(StoragePath.of("s3://b/fileA.parquet"), 100, Instant.EPOCH)
        );
        var escapedQuestion = hint(FileMetadataColumns.NAME, PartitionFilterHintExtractor.Operator.LIKE, "file\\?.parquet");
        assertEquals(
            List.of("s3://b/file?.parquet"),
            GlobExpander.applyFileMetadataFilters(question, List.of(escapedQuestion)).stream().map(e -> e.path().toString()).toList()
        );
    }

    public void testFileMetadataFilterByPathLike() {
        List<StorageEntry> entries = List.of(
            new StorageEntry(StoragePath.of("s3://b/AWSLogs/acct/vpcflowlogs/eu-west-1/2026/11/18/a.log.gz"), 100, Instant.EPOCH),
            new StorageEntry(StoragePath.of("s3://b/AWSLogs/acct/vpcflowlogs/eu-west-1/2026/11/19/b.log.gz"), 100, Instant.EPOCH)
        );
        var hint = hint(FileMetadataColumns.PATH, PartitionFilterHintExtractor.Operator.LIKE, "*/2026/11/18/*");
        List<StorageEntry> filtered = GlobExpander.applyFileMetadataFilters(entries, List.of(hint));
        assertEquals(
            List.of("s3://b/AWSLogs/acct/vpcflowlogs/eu-west-1/2026/11/18/a.log.gz"),
            filtered.stream().map(e -> e.path().toString()).toList()
        );
    }

    /**
     * Discovery silently returning fewer objects than the bucket holds is hard to diagnose, so the drop is logged:
     * how many of the objects the resource selected were dropped, one of them, and the entry responsible, in a
     * single line however many objects were dropped. A listing with files carries no notice.
     */
    @TestLogging(
        value = "org.elasticsearch.xpack.esql.datasources.glob.GlobExpander:DEBUG",
        reason = "the exclusion notice fires for the default exclusion list, so it is logged at DEBUG"
    )
    public void testExclusionLogsCountsAndTheEntryResponsible() throws IOException {
        List<StorageEntry> listing = List.of(
            entry("s3://bucket/data/_SUCCESS", 0),
            entry("s3://bucket/data/_metadata", 0),
            entry("s3://bucket/data/file1.parquet", 100),
            entry("s3://bucket/data/file2.parquet", 200)
        );

        FileList result;
        try (MockLog mockLog = MockLog.capture(GlobExpander.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "exclusion",
                    GlobExpander.class.getCanonicalName(),
                    Level.DEBUG,
                    "2 of 4 objects matching the resource under [data] were excluded by the [file_exclusions] dataset setting,"
                        + " for example [_SUCCESS] which matched entry [**/_*]"
                )
            );
            result = GlobExpander.expandGlob("s3://bucket/data/**", new StubProvider(listing), null, HIVE_OFF);
            mockLog.assertAllExpectationsMatched();
        }

        assertEquals("both data files survive", 2, result.fileCount());
        assertEquals("the exclusion is logged, not carried on a listing with files", List.of(), result.listingWarnings());
    }

    /**
     * A listing whose every match is excluded comes out empty and carries the exclusion notice, which the resolver's
     * "matched no files" error then names as the reason.
     */
    public void testAnAllExcludedListingCarriesTheExclusionNotice() throws IOException {
        List<StorageEntry> listing = List.of(entry("s3://bucket/out/_SUCCESS", 0), entry("s3://bucket/out/_metadata", 0));

        FileList result = GlobExpander.expandGlob("s3://bucket/out/*", new StubProvider(listing), null, HIVE_OFF);

        assertEquals(0, result.fileCount());
        assertEquals(
            List.of(
                "2 of 2 objects matching the resource under [out] were excluded by the [file_exclusions] dataset setting,"
                    + " for example [_SUCCESS] which matched entry [**/_*]"
            ),
            result.listingWarnings()
        );
    }

    /**
     * The exclusion notice reaches the user through the resolver's "matched no files" error, so it must not name the
     * bucket of a glob at the bucket root, nor the directories (partition values included) above the excluded file.
     */
    public void testExclusionNoticeNamesNeitherBucketNorDirectories() throws IOException {
        List<StorageEntry> listing = List.of(entry("s3://secret-bucket/year=2024/month=01/_SUCCESS", 0));

        FileList result = GlobExpander.expandGlob("s3://secret-bucket/**", new StubProvider(listing), null, HIVE_OFF);

        assertEquals(0, result.fileCount());
        assertEquals(
            List.of(
                "1 of 1 objects matching the resource was excluded by the [file_exclusions] dataset setting,"
                    + " for example [_SUCCESS] which matched entry [**/_*]"
            ),
            result.listingWarnings()
        );
    }

    /**
     * A listing that drops nothing must stay quiet. This test carries no {@code assertWarnings} call on purpose:
     * the framework fails any test that leaves a warning header unasserted, so its passing IS the assertion that
     * a clean prefix produces no warning. Without this, a warning that fired unconditionally would look correct.
     */
    public void testNothingIsReportedWhenNothingIsExcluded() throws IOException {
        List<StorageEntry> listing = List.of(entry("s3://bucket/data/file1.parquet", 100), entry("s3://bucket/data/file2.parquet", 200));

        FileList result = GlobExpander.expandGlob("s3://bucket/data/**", new StubProvider(listing), null, HIVE_OFF);

        assertEquals(2, result.fileCount());
    }

    /**
     * The cache loader uses {@link GlobExpander#expandAndCompact}. A listing with files carries no exclusion notice;
     * an empty one carries it, so a cache hit on it hands the resolver's error the same reason the miss did.
     */
    public void testExpandAndCompactCarriesExclusionNoticeOnlyOnAnEmptyListing() throws IOException {
        String pattern = "s3://bucket/data/*";
        List<StorageEntry> withFile = List.of(entry("s3://bucket/data/_SUCCESS", 0), entry("s3://bucket/data/file.parquet", 100));
        FileList compacted = GlobExpander.expandAndCompact(pattern, new StubProvider(withFile), null, HIVE_OFF, StoragePath.of(pattern));
        assertEquals(1, compacted.fileCount());
        assertEquals(List.of(), compacted.listingWarnings());

        List<StorageEntry> markerOnly = List.of(entry("s3://bucket/data/_SUCCESS", 0));
        FileList empty = GlobExpander.expandAndCompact(pattern, new StubProvider(markerOnly), null, HIVE_OFF, StoragePath.of(pattern));
        assertEquals(0, empty.fileCount());
        assertEquals(
            List.of(
                "1 of 1 objects matching the resource under [data] was excluded by the [file_exclusions] dataset setting,"
                    + " for example [_SUCCESS] which matched entry [**/_*]"
            ),
            empty.listingWarnings()
        );
    }

    public void testExpandBracesKeepingWildcards() {
        assertEquals(List.of("*.parquet"), GlobExpander.expandBracesKeepingWildcards("*.parquet"));
        assertEquals(List.of("*.parquet", "*.csv"), GlobExpander.expandBracesKeepingWildcards("*.{parquet,csv}"));
        assertEquals(List.of("a.csv", "b.csv"), GlobExpander.expandBracesKeepingWildcards("{a,b}.csv"));
        assertEquals(List.of("hits.csv.gz"), GlobExpander.expandBracesKeepingWildcards("hits.csv.gz"));
        assertEquals(List.of("*"), GlobExpander.expandBracesKeepingWildcards("*"));
        assertEquals(List.of("file{a,b"), GlobExpander.expandBracesKeepingWildcards("file{a,b"));
        assertEquals(1024, GlobExpander.expandBracesKeepingWildcards("{1..1024}.parquet").size());
        assertEquals(List.of("{1..1024}{1..2}.parquet"), GlobExpander.expandBracesKeepingWildcards("{1..1024}{1..2}.parquet"));
        String cartesian = "*{1..1024}{1..1024}{1..1024}.parquet";
        assertEquals(List.of(cartesian), GlobExpander.expandBracesKeepingWildcards(cartesian));
    }

    /** A partition column renamed off a reserved name is a listing notice, so it rides the listing. */
    public void testPartitionRenameNoticeRidesTheListing() throws IOException {
        StubProvider provider = new StubProvider(List.of(entry("s3://bucket/data/_index=alpha/file1.parquet", 100)));

        FileList result = GlobExpander.expandGlob("s3://bucket/data/*/*.parquet", provider, null, Map.of("hive_partitioning", true));

        assertEquals(1, result.fileCount());
        assertEquals(
            List.of(
                "Partition keys named like a metadata column are renamed to [_partition.<key>]",
                "partition key [_index] is named [_partition._index]"
            ),
            result.listingWarnings()
        );
    }

    // -- `**` glob: partition-pruned listing walk --

    private static final Map<String, Object> NDJSON_FOLDER = Map.of(
        "partition_detection",
        "none",
        ExclusionConfig.FOLDER_FORMAT_SUFFIXES_KEY,
        List.of(".ndjson", ".ndjson.gz", ".jsonl")
    );

    private static List<StorageEntry> folderListing() {
        return List.of(
            entry("s3://bucket/data/", 0),
            entry("s3://bucket/data/a.ndjson", 100),
            entry("s3://bucket/data/index.ndjson.sha256", 64),
            entry("s3://bucket/data/_SUCCESS", 0),
            entry("s3://bucket/data/sub/", 0),
            entry("s3://bucket/data/sub/b.ndjson.gz", 200),
            entry("s3://bucket/data/sub/C.NDJSON", 300)
        );
    }

    /**
     * A folder resource lists recursively and keeps only the objects whose names imply the format, compressed and
     * differently cased names included. The skipped ones come back in one notice, so a checksum beside the data does
     * not fail the query.
     */
    @TestLogging(
        value = "org.elasticsearch.xpack.esql.datasources.glob.GlobExpander:DEBUG",
        reason = "the skipped-object notice is logged at DEBUG when the listing has files"
    )
    public void testFolderResourceExpandsRecursivelyAndSkipsObjectsOfOtherFormats() throws IOException {
        FileList result;
        try (MockLog mockLog = MockLog.capture(GlobExpander.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "skipped",
                    GlobExpander.class.getCanonicalName(),
                    Level.DEBUG,
                    "2 of 5 objects in the folder under [data] were skipped, excluded by the [file_exclusions] dataset setting or"
                        + " because the name does not imply the dataset format, for example [index.ndjson.sha256]"
                )
            );
            result = GlobExpander.expandGlob("s3://bucket/data/", new StubProvider(folderListing()), null, NDJSON_FOLDER);
            mockLog.assertAllExpectationsMatched();
        }

        assertEquals(
            List.of("s3://bucket/data/a.ndjson", "s3://bucket/data/sub/b.ndjson.gz", "s3://bucket/data/sub/C.NDJSON"),
            paths(result)
        );
        assertEquals("the notice is logged, not carried on a listing with files", List.of(), result.listingWarnings());
    }

    /** The notice does not blame one cause for a count that covers two, whichever skipped object comes first. */
    public void testFolderNoticeNamesBothCausesWhicheverComesFirst() throws IOException {
        FileList result = GlobExpander.expandGlob(
            "s3://bucket/data/",
            new StubProvider(List.of(entry("s3://bucket/data/_SUCCESS", 0), entry("s3://bucket/data/index.ndjson.sha256", 64))),
            null,
            NDJSON_FOLDER
        );

        assertEquals(
            List.of(
                "2 of 2 objects in the folder under [data] were skipped, excluded by the [file_exclusions] dataset setting or because"
                    + " the name does not imply the dataset format, for example [_SUCCESS]"
            ),
            result.listingWarnings()
        );
    }

    /**
     * A folder is detected for partitions exactly as the explicit pattern is: the rewrite happens before detection, so a
     * Hive-style layout under it binds {@code year} and {@code month}, and the checksum beside the data is not what
     * decides it.
     */
    public void testFolderDetectsHivePartitionsLikeTheEquivalentPattern() throws IOException {
        List<StorageEntry> listing = List.of(
            entry("s3://bucket/data/year=2024/month=01/a.ndjson", 1),
            entry("s3://bucket/data/year=2024/month=06/b.ndjson", 1),
            entry("s3://bucket/data/year=2025/month=01/c.ndjson", 1),
            entry("s3://bucket/data/year=2025/month=01/index.ndjson.sha256", 1)
        );
        Map<String, Object> config = Map.of(ExclusionConfig.FOLDER_FORMAT_SUFFIXES_KEY, List.of(".ndjson"));

        FileList folder = GlobExpander.expandGlob("s3://bucket/data/", new StubProvider(listing), null, config);
        FileList pattern = GlobExpander.expandGlob("s3://bucket/data/**", new StubProvider(listing), null, config);

        assertEquals(Set.of("year", "month"), folder.partitionMetadata().partitionColumns().keySet());
        assertEquals(folder.partitionMetadata().partitionColumns().keySet(), pattern.partitionMetadata().partitionColumns().keySet());
        assertEquals(
            List.of(
                "s3://bucket/data/year=2024/month=01/a.ndjson",
                "s3://bucket/data/year=2024/month=06/b.ndjson",
                "s3://bucket/data/year=2025/month=01/c.ndjson"
            ),
            paths(folder)
        );
        assertEquals(paths(folder), paths(pattern));
    }

    /** The folder's own exclusions still apply: only the name filter is added, nothing is replaced. */
    public void testFolderResourceWithOnlyExcludedObjectsIsEmpty() throws IOException {
        FileList result = GlobExpander.expandGlob(
            "s3://bucket/data/",
            new StubProvider(List.of(entry("s3://bucket/data/index.ndjson.sha256", 64), entry("s3://bucket/data/_SUCCESS", 0))),
            null,
            NDJSON_FOLDER
        );

        assertEquals(0, result.fileCount());
        assertEquals(
            List.of(
                "2 of 2 objects in the folder under [data] were skipped, excluded by the [file_exclusions] dataset setting or because"
                    + " the name does not imply the dataset format, for example [index.ndjson.sha256]"
            ),
            result.listingWarnings()
        );
    }

    /** Every folder of a comma list is expanded, not probed as a single object. */
    public void testCommaListOfFoldersReadsBoth() throws IOException {
        PrefixAwareStubProvider provider = new PrefixAwareStubProvider(
            Map.of(
                "s3://bucket/one/",
                List.of(entry("s3://bucket/one/a.ndjson", 1), entry("s3://bucket/one/a.ndjson.sha256", 1)),
                "s3://bucket/two/",
                List.of(entry("s3://bucket/two/b.jsonl", 2))
            )
        );

        FileList result = GlobExpander.expandCommaSeparated("s3://bucket/one/,s3://bucket/two/", provider, null, NDJSON_FOLDER);

        assertEquals(List.of("s3://bucket/one/a.ndjson", "s3://bucket/two/b.jsonl"), paths(result));
    }

    public void testFolderResourceClassification() {
        assertTrue(GlobExpander.isFolderResource("s3://bucket/data/"));
        assertTrue(GlobExpander.isFolderResource("s3://bucket/"));
        assertTrue(GlobExpander.isFolderResource("file:///tmp/data/"));
        assertFalse("an object", GlobExpander.isFolderResource("s3://bucket/data/a.ndjson"));
        assertFalse("a glob", GlobExpander.isFolderResource("s3://bucket/data/*/"));
        assertFalse("http has no listing", GlobExpander.isFolderResource("https://example.com/data/"));
        assertFalse(GlobExpander.isFolderResource(null));
        assertFalse("a connector source is not a folder", GlobExpander.isFolderResource("flight://host:8815/"));
        assertFalse("a comma list is not itself a folder", GlobExpander.isFolderResource("s3://a/one/,s3://a/two/"));
        assertFalse(GlobExpander.isMultiFile("grpc://host:8815/"));
        String flight = "flight://host:8815/";
        assertSame(flight, GlobExpander.normalizeFolderResources(flight));

        assertFalse("a folder is a multi-file source only once it is normalized", GlobExpander.isMultiFile("s3://bucket/data/"));
        assertTrue(GlobExpander.isMultiFile(GlobExpander.normalizeFolderResources("s3://bucket/data/")));
        assertFalse(GlobExpander.isMultiFile("https://example.com/data/"));
        assertFalse(GlobExpander.isMultiFile("s3://bucket/data/a.ndjson"));

        assertTrue(GlobExpander.isFoldersOnly("s3://bucket/one/,s3://bucket/two/"));
        assertFalse(GlobExpander.isFoldersOnly("s3://bucket/one/,s3://bucket/two/*.csv"));
        assertFalse(GlobExpander.isFoldersOnly("s3://bucket/one/,s3://bucket/two/a.csv"));
        assertFalse("an empty list has no folder", GlobExpander.isFoldersOnly(","));

        assertTrue(GlobExpander.isMixedFolderList("s3://bucket/one/,s3://bucket/two/a.csv"));
        assertTrue(GlobExpander.isMixedFolderList("s3://bucket/one/,s3://bucket/two/*.csv"));
        assertFalse(GlobExpander.isMixedFolderList("s3://bucket/one/,s3://bucket/two/"));
        assertFalse(GlobExpander.isMixedFolderList("s3://bucket/one/"));
        assertFalse(GlobExpander.isMixedFolderList("s3://bucket/a.csv,s3://bucket/b.csv"));
    }

    /**
     * A trailing slash is a folder only once the resolver stamped the format filter. Without it, nothing is rewritten and a
     * list segment ending in a slash is probed as the object it names, so no folder is ever listed unfiltered.
     */
    public void testFolderIsNotRewrittenWithoutTheFormatFilter() throws IOException {
        String folder = "s3://bucket/data/";
        assertSame(folder, GlobExpander.normalizeFolders(folder, HIVE_OFF));
        assertSame(folder, GlobExpander.normalizeFolders(folder, null));
        assertEquals("s3://bucket/data/**", GlobExpander.normalizeFolders(folder, NDJSON_FOLDER));

        StubProvider provider = new StubProvider(List.of(entry("s3://bucket/data/a.ndjson", 1), entry("s3://bucket/data/index.sha256", 1)));
        provider.existingPaths.add("s3://bucket/one.ndjson");

        FileList result = GlobExpander.expandCommaSeparated("s3://bucket/one.ndjson,s3://bucket/data/", provider, null, HIVE_OFF);

        assertEquals(List.of("s3://bucket/one.ndjson"), paths(result));
        assertNotEquals(
            "the key follows the rewrite",
            GlobExpander.listingCacheDiscriminator(folder, null, HIVE_OFF),
            GlobExpander.listingCacheDiscriminator(folder, null, NDJSON_FOLDER)
        );
    }

    public void testNormalizeFolderResources() {
        assertEquals("s3://bucket/data/**", GlobExpander.normalizeFolderResources("s3://bucket/data/"));
        assertEquals(
            "s3://bucket/one/**,s3://bucket/two/*.csv,s3://bucket/three/a.csv",
            GlobExpander.normalizeFolderResources("s3://bucket/one/,s3://bucket/two/*.csv,s3://bucket/three/a.csv")
        );
        String untouched = "s3://bucket/data/*.csv";
        assertSame(untouched, GlobExpander.normalizeFolderResources(untouched));
        String http = "https://example.com/data/";
        assertSame(http, GlobExpander.normalizeFolderResources(http));
        String once = GlobExpander.normalizeFolderResources("s3://bucket/data/");
        assertSame("idempotent", once, GlobExpander.normalizeFolderResources(once));
    }

    /** A folder and the pattern it means are one listing, and the format filter is part of which files it holds. */
    public void testFolderListingCacheKeyMatchesItsPatternAndFollowsTheFormatFilter() {
        String folder = GlobExpander.listingCacheDiscriminator("s3://bucket/data/", null, NDJSON_FOLDER);
        String pattern = GlobExpander.listingCacheDiscriminator("s3://bucket/data/**", null, NDJSON_FOLDER);
        String otherFormat = GlobExpander.listingCacheDiscriminator(
            "s3://bucket/data/",
            null,
            Map.of("partition_detection", "none", ExclusionConfig.FOLDER_FORMAT_SUFFIXES_KEY, List.of(".csv"))
        );
        String unfiltered = GlobExpander.listingCacheDiscriminator("s3://bucket/data/**", null, HIVE_OFF);

        assertEquals(folder, pattern);
        assertNotEquals(folder, otherFormat);
        assertNotEquals(folder, unfiltered);
    }

    /** The 4-file {@code year=/month=/} Hive tree under {@code s3://bucket/data/}, years x months = {2024,2025} x {01,06}. */
    private static TreeStubProvider hiveTree() {
        List<StorageEntry> entries = new ArrayList<>();
        for (String year : List.of("2024", "2025")) {
            for (String month : List.of("01", "06")) {
                entries.add(entry("s3://bucket/data/year=" + year + "/month=" + month + "/f.parquet", 100));
            }
        }
        return new TreeStubProvider(entries);
    }

    /**
     * One file per hour of {@code year}, Hive-padded {@code month=MM/day=DD/hour=HH}. 2026 is not a leap
     * year, so this is 365 × 24 files — the production VPC shape whose listing billed ~14 MB/query.
     */
    static List<StorageEntry> hourlyHiveYear(int year, String fileName) {
        List<StorageEntry> entries = new ArrayList<>(366 * 24);
        LocalDate end = LocalDate.of(year, 12, 31);
        for (LocalDate day = LocalDate.of(year, 1, 1); day.isAfter(end) == false; day = day.plusDays(1)) {
            String month = String.format(Locale.ROOT, "%02d", day.getMonthValue());
            String dayOfMonth = String.format(Locale.ROOT, "%02d", day.getDayOfMonth());
            for (int hour = 0; hour < 24; hour++) {
                entries.add(
                    entry(
                        String.format(
                            Locale.ROOT,
                            "s3://bucket/data/year=%d/month=%s/day=%s/hour=%02d/%s",
                            year,
                            month,
                            dayOfMonth,
                            hour,
                            fileName
                        ),
                        100
                    )
                );
            }
        }
        return entries;
    }

    /** Same calendar coverage as {@link #hourlyHiveYear} with template segments {@code yyyy/MM/dd/HH}. */
    static List<StorageEntry> hourlyTemplateYear(int year, String fileName) {
        List<StorageEntry> entries = new ArrayList<>(366 * 24);
        LocalDate end = LocalDate.of(year, 12, 31);
        for (LocalDate day = LocalDate.of(year, 1, 1); day.isAfter(end) == false; day = day.plusDays(1)) {
            String month = String.format(Locale.ROOT, "%02d", day.getMonthValue());
            String dayOfMonth = String.format(Locale.ROOT, "%02d", day.getDayOfMonth());
            for (int hour = 0; hour < 24; hour++) {
                entries.add(
                    entry(String.format(Locale.ROOT, "s3://bucket/data/%d/%s/%s/%02d/%s", year, month, dayOfMonth, hour, fileName), 100)
                );
            }
        }
        return entries;
    }

    private static List<PartitionFilterHintExtractor.PartitionFilterHint> vpcYearMonthDayHints(int year, int month, int day) {
        return List.of(
            hint("year", PartitionFilterHintExtractor.Operator.EQUALS, (long) year),
            hint("month", PartitionFilterHintExtractor.Operator.EQUALS, (long) month),
            hint("day", PartitionFilterHintExtractor.Operator.EQUALS, (long) day)
        );
    }

    /** Remainder {@code chargeListingPlanning} would add after the walk's per-entry credit. */
    private static long listingPlanningCharge(FileList listing) {
        long n = listing.fileCount();
        return listing.planningBytes() - n * FileList.LISTING_BYTES_PER_ENTRY + n * 760L;
    }

    /**
     * Production VPC: a full-year hourly hive tree and foldable {@code year}/{@code month}/{@code day}
     * longs (the DATE_EXTRACT dashboard shape) must list the 24 files of that day, not the whole year.
     * Shallow padding fixtures already pass; this is the depth that used to bill ~14.3 MB/query.
     */
    public void testVpcHourlyHiveYearMonthDayHintsListTwentyFourFiles() throws IOException {
        // Three files per hour so 24 hour-folders beat a prefix listing of ~9k hours (k=1 would flatten).
        List<StorageEntry> files = new ArrayList<>();
        for (StorageEntry e : hourlyHiveYear(2026, "f.ext")) {
            String path = e.path().toString();
            files.add(e);
            files.add(entry(path.replace("/f.ext", "/g.ext"), 100));
            files.add(entry(path.replace("/f.ext", "/h.ext"), 100));
        }
        assertEquals("2026 is not a leap year", 365 * 24 * 3, files.size());
        var hints = vpcYearMonthDayHints(2026, 7, 13);
        String globstar = "s3://bucket/data/**";
        String keyed = "s3://bucket/data/year=*/month=*/day=*/hour=*/*.ext";
        String dayPrefix = "s3://bucket/data/year=2026/month=07/day=13/";
        Set<String> expected = new LinkedHashSet<>();
        for (StorageEntry file : files) {
            String path = file.path().toString();
            if (path.startsWith(dayPrefix)) {
                expected.add(path);
            }
        }
        assertEquals(72, expected.size());

        TreeStubProvider walkProvider = new TreeStubProvider(files);
        FileList walked = GlobExpander.expand(globstar, walkProvider, hints, HIVE_ON, MAX, MAX);
        assertEquals("walked ** glob must keep one day's hours", 72, walked.fileCount());
        assertEquals(expected, new LinkedHashSet<>(paths(walked)));
        for (String enumerated : walkProvider.enumeratedFiles) {
            assertTrue("walk enumerated a file the filter excludes: " + enumerated, enumerated.startsWith(dayPrefix));
        }
        assertFalse("the root prefix must not be flat-listed", walkProvider.listedPrefixes.contains("s3://bucket/data/"));

        FileList keyedWalked = GlobExpander.expand(keyed, new TreeStubProvider(files), hints, HIVE_ON, MAX, MAX);
        assertEquals("keyed hive glob must keep one day's hours", 72, keyedWalked.fileCount());
        assertEquals(expected, new LinkedHashSet<>(paths(keyedWalked)));

        TreeStubProvider flatProvider = new TreeStubProvider(files);
        flatProvider.childrenUnsupported = true;
        FileList flat = GlobExpander.expand(globstar, flatProvider, hints, HIVE_ON, MAX, MAX);
        assertEquals("flat listing (no listChildren) must still keep one day's hours", 72, flat.fileCount());
        assertEquals(expected, new LinkedHashSet<>(paths(flat)));

        FileList unnarrowed = GlobExpander.expand(globstar, new TreeStubProvider(files), null, HIVE_ON, MAX, MAX);
        assertEquals("unnarrowed listing is the whole year", 365 * 24 * 3, unnarrowed.fileCount());
        Set<String> unnarrowedDay = new LinkedHashSet<>();
        for (String path : paths(unnarrowed)) {
            if (path.startsWith(dayPrefix)) {
                unnarrowedDay.add(path);
            }
        }
        assertEquals("narrowing must match post-filter of the unnarrowed listing", expected, unnarrowedDay);

        assertThat(listingPlanningCharge(unnarrowed), greaterThan(5_000_000L));
        assertThat(listingPlanningCharge(walked), lessThan(2_000_000L));
        assertThat(listingPlanningCharge(walked) * 50, lessThan(listingPlanningCharge(unnarrowed)));
    }

    /**
     * A 15-minute window on a full-year hourly hive used to list 365 × 24 files
     * (year IN only) and trip {@code max_discovered_files=100}. Finer grain IN
     * lists the one hour folder. Template slot rewrite does the same.
     */
    public void testHourlyYearListingCapPassesWithFinerGrainIn() throws IOException {
        List<StorageEntry> hiveFiles = hourlyHiveYear(2026, "f.ext");
        PartitionSpec spec = PartitionSpec.parse("year(ts), month(ts), day(ts), hour(ts)");
        Instant start = Instant.parse("2026-10-13T10:00:00Z");
        Instant end = Instant.parse("2026-10-13T10:15:00Z");
        var tsHints = List.of(
            hint("ts", PartitionFilterHintExtractor.Operator.GREATER_THAN_OR_EQUAL, start),
            hint("ts", PartitionFilterHintExtractor.Operator.LESS_THAN, end)
        );
        String hiveGlob = "s3://bucket/data/year=*/month=*/day=*/hour=*/*.ext";
        IllegalArgumentException thrown = expectThrows(
            IllegalArgumentException.class,
            () -> GlobExpander.expand(
                hiveGlob,
                new TreeStubProvider(hiveFiles),
                PartitionSpec.parse("year(ts)").projectListingHints(tsHints),
                HIVE_ON,
                100,
                MAX
            )
        );
        assertThat(thrown.getMessage(), containsString("max_discovered_files"));

        var hints = spec.projectListingHints(tsHints);
        TreeStubProvider hive = new TreeStubProvider(hiveFiles);
        FileList hiveListed = GlobExpander.expand(hiveGlob, hive, hints, HIVE_ON, 100, MAX);
        assertEquals(1, hiveListed.fileCount());
        assertEquals(List.of("s3://bucket/data/year=2026/month=10/day=13/hour=10/f.ext"), paths(hiveListed));
        assertFalse("must not flat-list the year root", hive.listedPrefixes.contains("s3://bucket/data/"));
        assertThat(hive.listedPrefixes, hasItem(containsString("year=2026/month=10/day=13/hour=10/")));

        List<StorageEntry> templateFiles = hourlyTemplateYear(2026, "f.ext");
        Map<String, Object> template = Map.of(
            PartitionConfig.CONFIG_PARTITIONING_DETECTION,
            "template",
            PartitionConfig.CONFIG_PARTITIONING_PATH,
            "{year}/{month}/{day}/{hour}"
        );
        TreeStubProvider templateProvider = new TreeStubProvider(templateFiles);
        FileList templateListed = GlobExpander.expand("s3://bucket/data/*/*/*/*/*.ext", templateProvider, hints, template, 100, MAX);
        assertEquals(1, templateListed.fileCount());
        assertEquals(List.of("s3://bucket/data/2026/10/13/10/f.ext"), paths(templateListed));
        assertFalse(templateProvider.listedPrefixes.contains("s3://bucket/data/"));
        assertThat(templateProvider.listedPrefixes, hasItem(containsString("2026/10/13/10/")));
    }

    /**
     * Docs AWS glob: leading {@code aws-account-id=*} / {@code aws-region=*} with year/month/day/hour IN.
     * The walk must not recursively list {@code AWSLogs/}.
     */
    public void testKeyedAwsGlobWalksPastLeadingIdentityKeys() throws IOException {
        List<StorageEntry> files = List.of(
            entry(
                "s3://bucket/AWSLogs/aws-account-id=111/aws-service=vpcflowlogs/"
                    + "aws-region=us-east-1/year=2026/month=10/day=13/hour=10/a.parquet",
                100
            ),
            entry(
                "s3://bucket/AWSLogs/aws-account-id=111/aws-service=vpcflowlogs/"
                    + "aws-region=us-east-1/year=2026/month=10/day=13/hour=11/b.parquet",
                100
            ),
            entry(
                "s3://bucket/AWSLogs/aws-account-id=111/aws-service=vpcflowlogs/"
                    + "aws-region=eu-west-1/year=2026/month=10/day=13/hour=10/c.parquet",
                100
            ),
            entry(
                "s3://bucket/AWSLogs/aws-account-id=222/aws-service=vpcflowlogs/"
                    + "aws-region=us-east-1/year=2026/month=10/day=13/hour=10/d.parquet",
                100
            ),
            entry(
                "s3://bucket/AWSLogs/aws-account-id=111/aws-service=vpcflowlogs/"
                    + "aws-region=us-east-1/year=2026/month=10/day=12/hour=10/e.parquet",
                100
            )
        );
        PartitionSpec spec = PartitionSpec.parse("year(ts), month(ts), day(ts), hour(ts)");
        Instant start = Instant.parse("2026-10-13T10:00:00Z");
        Instant end = Instant.parse("2026-10-13T10:15:00Z");
        var hints = spec.projectListingHints(
            List.of(
                hint("ts", PartitionFilterHintExtractor.Operator.GREATER_THAN_OR_EQUAL, start),
                hint("ts", PartitionFilterHintExtractor.Operator.LESS_THAN, end)
            )
        );
        String glob = "s3://bucket/AWSLogs/aws-account-id=*/aws-service=vpcflowlogs/aws-region=*/year=*/month=*/day=*/hour=*/*.parquet";
        TreeStubProvider provider = new TreeStubProvider(files);
        FileList result = GlobExpander.expand(glob, provider, hints, HIVE_ON, MAX, MAX);
        assertEquals(
            Set.of(
                "s3://bucket/AWSLogs/aws-account-id=111/aws-service=vpcflowlogs/"
                    + "aws-region=us-east-1/year=2026/month=10/day=13/hour=10/a.parquet",
                "s3://bucket/AWSLogs/aws-account-id=111/aws-service=vpcflowlogs/"
                    + "aws-region=eu-west-1/year=2026/month=10/day=13/hour=10/c.parquet",
                "s3://bucket/AWSLogs/aws-account-id=222/aws-service=vpcflowlogs/"
                    + "aws-region=us-east-1/year=2026/month=10/day=13/hour=10/d.parquet"
            ),
            new LinkedHashSet<>(paths(result))
        );
        // k=1, three hour survivors: remaining 2 pages vs 1 prefix page, so flatten after measuring.
    }

    /** {@code **} on the AWS tree crosses unhinted account/service/region and prunes {@code year}. */
    public void testGlobstarOnAwsTreePrunesPastUnhintedAccountId() throws Exception {
        assertGlobstarOnAwsTreePrunesPastUnhintedAccountId(false);
    }

    public void testGlobstarOnAwsTreePrunesPastUnhintedAccountIdAsync() throws Exception {
        assertGlobstarOnAwsTreePrunesPastUnhintedAccountId(true);
    }

    private void assertGlobstarOnAwsTreePrunesPastUnhintedAccountId(boolean async) throws Exception {
        List<StorageEntry> files = List.of(
            entry(
                "s3://bucket/AWSLogs/aws-account-id=111/aws-service=vpcflowlogs/"
                    + "aws-region=us-east-1/year=2026/month=10/day=13/hour=10/a.parquet",
                100
            ),
            entry(
                "s3://bucket/AWSLogs/aws-account-id=111/aws-service=vpcflowlogs/"
                    + "aws-region=us-east-1/year=2025/month=10/day=13/hour=10/old.parquet",
                100
            )
        );
        var hints = List.of(hint("year", PartitionFilterHintExtractor.Operator.IN, 2026, 2030));
        TreeStubProvider provider = new TreeStubProvider(files);
        @SuppressWarnings("checkstyle:EmptyJavadoc") // the glob's '/**/' is misread as Javadoc
        String globstar = "s3://bucket/AWSLogs/**/*.parquet";
        FileList result = async
            ? expandSync(globstar, provider, hints, HIVE_ON, MAX, MAX, MAX, Integer.MAX_VALUE, 4, () -> false)
            : GlobExpander.expand(globstar, provider, hints, HIVE_ON, MAX, MAX);
        assertEquals(1, result.fileCount());
        assertEquals(
            List.of(
                "s3://bucket/AWSLogs/aws-account-id=111/aws-service=vpcflowlogs/"
                    + "aws-region=us-east-1/year=2026/month=10/day=13/hour=10/a.parquet"
            ),
            paths(result)
        );
        assertFalse("** glob must not flat-list AWSLogs/", provider.listedPrefixes.contains("s3://bucket/AWSLogs/"));
        assertFalse(provider.enumeratedFiles.stream().anyMatch(p -> p.contains("year=2025")));
    }

    /**
     * Single-day equality on a bare {@code **}, with three accounts so finishing the day is more LIST pages
     * than one flat page of this small tree. That gap is within the {@code listChildren} calls already spent
     * crossing account/service/region, so the day is still finished. Zero-padded {@code month=01}/{@code day=01}
     * still match. A {@code _temporary} sibling is kept in the frontier and excluded, and the root is not listed.
     */
    public void testGlobstarSingleDayListsOnlyThatDay() throws Exception {
        assertGlobstarSingleDayListsOnlyThatDay(false);
    }

    public void testGlobstarSingleDayListsOnlyThatDayAsync() throws Exception {
        assertGlobstarSingleDayListsOnlyThatDay(true);
    }

    private void assertGlobstarSingleDayListsOnlyThatDay(boolean async) throws Exception {
        List<StorageEntry> files = new ArrayList<>();
        for (String account : List.of("111", "222", "333")) {
            files.add(awsDay(account, "2026", "01", "01", "a.parquet"));
            files.add(awsDay(account, "2026", "01", "02", "other-day.parquet"));
        }
        files.add(awsDay("111", "2025", "01", "01", "other-year.parquet"));
        files.add(entry("s3://bucket/AWSLogs/_temporary/x.parquet", 100));
        var hints = List.of(
            hint("year", PartitionFilterHintExtractor.Operator.EQUALS, 2026),
            hint("month", PartitionFilterHintExtractor.Operator.EQUALS, 1),
            hint("day", PartitionFilterHintExtractor.Operator.EQUALS, 1)
        );
        TreeStubProvider provider = new TreeStubProvider(files);
        @SuppressWarnings("checkstyle:EmptyJavadoc") // the glob's '/**/' is misread as Javadoc
        String globstar = "s3://bucket/AWSLogs/**/*.parquet";
        FileList result = async
            ? expandSync(globstar, provider, hints, HIVE_ON, MAX, MAX, MAX, Integer.MAX_VALUE, 4, () -> false)
            : GlobExpander.expand(globstar, provider, hints, HIVE_ON, MAX, MAX);
        assertEquals(
            Set.of(
                "s3://bucket/AWSLogs/aws-account-id=111/aws-service=vpcflowlogs/aws-region=us-east-1/"
                    + "year=2026/month=01/day=01/a.parquet",
                "s3://bucket/AWSLogs/aws-account-id=222/aws-service=vpcflowlogs/aws-region=us-east-1/"
                    + "year=2026/month=01/day=01/a.parquet",
                "s3://bucket/AWSLogs/aws-account-id=333/aws-service=vpcflowlogs/aws-region=us-east-1/"
                    + "year=2026/month=01/day=01/a.parquet"
            ),
            new LinkedHashSet<>(paths(result))
        );
        assertFalse(provider.listedPrefixes.contains("s3://bucket/AWSLogs/"));
        assertFalse(provider.enumeratedFiles.stream().anyMatch(p -> p.contains("day=02") || p.contains("year=2025")));
    }

    /**
     * One account, so the pruned day is the lone peek. That day is over the children cap ({@code listChildren}
     * returns null). The walk keeps {@code day=01} and must not fall back to a flat listing of {@code AWSLogs/}.
     */
    public void testGlobstarLonePrunedDayOverChildrenCapStillFinishes() throws Exception {
        assertGlobstarLonePrunedDayOverChildrenCapStillFinishes(false);
    }

    public void testGlobstarLonePrunedDayOverChildrenCapStillFinishesAsync() throws Exception {
        assertGlobstarLonePrunedDayOverChildrenCapStillFinishes(true);
    }

    private void assertGlobstarLonePrunedDayOverChildrenCapStillFinishes(boolean async) throws Exception {
        List<StorageEntry> files = List.of(
            awsDay("111", "2026", "01", "01", "a.parquet"),
            awsDay("111", "2026", "01", "02", "other-day.parquet")
        );
        var hints = List.of(
            hint("year", PartitionFilterHintExtractor.Operator.EQUALS, 2026),
            hint("month", PartitionFilterHintExtractor.Operator.EQUALS, 1),
            hint("day", PartitionFilterHintExtractor.Operator.EQUALS, 1)
        );
        TreeStubProvider provider = new TreeStubProvider(files);
        provider.nullListChildrenContaining = "day=02";
        @SuppressWarnings("checkstyle:EmptyJavadoc") // the glob's '/**/' is misread as Javadoc
        String globstar = "s3://bucket/AWSLogs/**/*.parquet";
        FileList result = async
            ? expandSync(globstar, provider, hints, HIVE_ON, MAX, MAX, MAX, Integer.MAX_VALUE, 4, () -> false)
            : GlobExpander.expand(globstar, provider, hints, HIVE_ON, MAX, MAX);
        assertEquals(
            List.of(
                "s3://bucket/AWSLogs/aws-account-id=111/aws-service=vpcflowlogs/aws-region=us-east-1/"
                    + "year=2026/month=01/day=01/a.parquet"
            ),
            paths(result)
        );
        assertFalse(
            "a failed peek of the pruned day must not flat-list AWSLogs/",
            provider.listedPrefixes.contains("s3://bucket/AWSLogs/")
        );
        assertFalse(provider.enumeratedFiles.stream().anyMatch(p -> p.contains("day=02")));
    }

    /**
     * One pruned year after the account/service/region prefix, with {@code month=abc} only under that year.
     * The terminal peek widens {@code month}, the walk is rejected, and the closed year range must not
     * drop the widened file from the flat re-list.
     */
    public void testGlobstarLonePrunedYearClosedRangeKeepsWidenedFile() throws Exception {
        assertGlobstarLonePrunedYearClosedRangeKeepsWidenedFile(false);
    }

    public void testGlobstarLonePrunedYearClosedRangeKeepsWidenedFileAsync() throws Exception {
        assertGlobstarLonePrunedYearClosedRangeKeepsWidenedFile(true);
    }

    private void assertGlobstarLonePrunedYearClosedRangeKeepsWidenedFile(boolean async) throws Exception {
        String widened = "s3://bucket/AWSLogs/aws-account-id=111/aws-service=vpcflowlogs/aws-region=us-east-1/"
            + "year=2025/month=abc/a.parquet";
        String kept = "s3://bucket/AWSLogs/aws-account-id=111/aws-service=vpcflowlogs/aws-region=us-east-1/"
            + "year=2026/month=06/b.parquet";
        var hints = List.of(
            hint("year", PartitionFilterHintExtractor.Operator.GREATER_THAN_OR_EQUAL, 2026),
            hint("year", PartitionFilterHintExtractor.Operator.LESS_THAN_OR_EQUAL, 2030)
        );
        TreeStubProvider provider = new TreeStubProvider(List.of(entry(widened, 100), entry(kept, 100)));
        @SuppressWarnings("checkstyle:EmptyJavadoc") // the glob's '/**/' is misread as Javadoc
        String globstar = "s3://bucket/AWSLogs/**/*.parquet";
        FileList result = async
            ? expandSync(globstar, provider, hints, HIVE_ON, MAX, MAX, MAX, Integer.MAX_VALUE, 4, () -> false)
            : GlobExpander.expand(globstar, provider, hints, HIVE_ON, MAX, MAX);
        assertEquals(Set.of(widened, kept), new LinkedHashSet<>(paths(result)));
        assertEquals(DataType.KEYWORD, result.partitionMetadata().partitionColumns().get("month"));
        assertTrue("the rejected walk re-lists the prefix", provider.listedPrefixes.contains("s3://bucket/AWSLogs/"));
    }

    /**
     * One pruned year out of ten, after account/service/region. Finishing the nine survivors costs more
     * extra LIST pages than the {@code listChildren} calls already spent, so the probe still flat-lists
     * the prefix instead of one recursive LIST per year.
     */
    public void testGlobstarWeakYearPruneAfterIdentityStillFlattens() throws Exception {
        assertGlobstarWeakYearPruneAfterIdentityStillFlattens(false);
    }

    public void testGlobstarWeakYearPruneAfterIdentityStillFlattensAsync() throws Exception {
        assertGlobstarWeakYearPruneAfterIdentityStillFlattens(true);
    }

    private void assertGlobstarWeakYearPruneAfterIdentityStillFlattens(boolean async) throws Exception {
        List<StorageEntry> files = new ArrayList<>();
        for (int year = 2016; year <= 2025; year++) {
            files.add(
                entry(
                    "s3://bucket/AWSLogs/aws-account-id=111/aws-service=vpcflowlogs/aws-region=us-east-1/year=" + year + "/a.parquet",
                    100
                )
            );
        }
        var hints = List.of(hint("year", PartitionFilterHintExtractor.Operator.GREATER_THAN_OR_EQUAL, 2017));
        TreeStubProvider provider = new TreeStubProvider(files);
        @SuppressWarnings("checkstyle:EmptyJavadoc") // the glob's '/**/' is misread as Javadoc
        String globstar = "s3://bucket/AWSLogs/**/*.parquet";
        FileList result = async
            ? expandSync(globstar, provider, hints, HIVE_ON, MAX, MAX, MAX, Integer.MAX_VALUE, 4, () -> false)
            : GlobExpander.expand(globstar, provider, hints, HIVE_ON, MAX, MAX);
        assertEquals(9, result.fileCount());
        assertTrue("a weak prune still flat-lists the prefix", provider.listedPrefixes.contains("s3://bucket/AWSLogs/"));
        assertEquals(
            "probe one survivor, then the prefix -- not one LIST per kept year",
            1,
            provider.listedPrefixes.stream().filter(p -> p.contains("year=")).count()
        );
    }

    /** A hint that is not a folder key still flat-lists the root instead of walking every day. */
    public void testGlobstarDataColumnHintStillFlatListsRoot() {
        assertGlobstarDataColumnHintStillFlatListsRoot(false);
    }

    public void testGlobstarDataColumnHintStillFlatListsRootAsync() throws Exception {
        assertGlobstarDataColumnHintStillFlatListsRoot(true);
    }

    private void assertGlobstarDataColumnHintStillFlatListsRoot(boolean async) {
        TreeStubProvider provider = new TreeStubProvider(
            List.of(
                entry(
                    "s3://bucket/AWSLogs/aws-account-id=111/aws-service=vpcflowlogs/"
                        + "aws-region=us-east-1/year=2026/month=01/day=01/a.parquet",
                    100
                ),
                entry(
                    "s3://bucket/AWSLogs/aws-account-id=111/aws-service=vpcflowlogs/"
                        + "aws-region=us-east-1/year=2026/month=01/day=02/b.parquet",
                    100
                )
            )
        );
        var hints = List.of(hint("action", PartitionFilterHintExtractor.Operator.EQUALS, "REJECT"));
        @SuppressWarnings("checkstyle:EmptyJavadoc") // the glob's '/**/' is misread as Javadoc
        String globstar = "s3://bucket/AWSLogs/**/*.parquet";
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> {
            if (async) {
                expandSync(globstar, provider, hints, HIVE_ON, MAX, MAX, 1, Integer.MAX_VALUE, 4, () -> false);
            } else {
                GlobExpander.expand(globstar, provider, hints, HIVE_ON, MAX, MAX, 1);
            }
        });
        assertThat(e.getMessage(), containsString("did not reach [action]"));
        assertThat(e.getMessage(), not(containsString("did not reach [year]")));
        assertTrue(provider.listedPrefixes.contains("s3://bucket/AWSLogs/"));
        assertFalse(
            "the walk stops before listing inside each year",
            provider.childListedPrefixes.stream().anyMatch(p -> p.contains("year="))
        );
    }

    private static StorageEntry awsDay(String account, String year, String month, String day, String file) {
        return entry(
            "s3://bucket/AWSLogs/aws-account-id="
                + account
                + "/aws-service=vpcflowlogs/aws-region=us-east-1/year="
                + year
                + "/month="
                + month
                + "/day="
                + day
                + "/"
                + file,
            100
        );
    }

    /** The paths a listing returned, for asserting what was — and was not — enumerated. */
    private static List<String> paths(FileList result) {
        List<String> paths = new ArrayList<>();
        for (int i = 0; i < result.fileCount(); i++) {
            paths.add(result.path(i).toString());
        }
        return paths;
    }

    /**
     * Walk ({@link TreeStubProvider}) and flat ({@code childrenUnsupported}) both keep one inference-anchor
     * file under {@code cap}, default 1.
     */
    private void assertAllPrunedBothModes(
        List<StorageEntry> tree,
        String glob,
        List<PartitionFilterHintExtractor.PartitionFilterHint> hints
    ) throws IOException {
        assertAllPrunedBothModes(tree, glob, hints, 1);
    }

    private void assertAllPrunedBothModes(
        List<StorageEntry> tree,
        String glob,
        List<PartitionFilterHintExtractor.PartitionFilterHint> hints,
        int cap
    ) throws IOException {
        FileList walked = GlobExpander.expand(glob, new TreeStubProvider(tree), hints, HIVE_ON, cap, MAX);
        assertEquals("walk path keeps one inference anchor", 1, walked.fileCount());
        assertTrue(walked.isInferenceAnchor());
        TreeStubProvider flat = new TreeStubProvider(tree);
        flat.childrenUnsupported = true;
        FileList flattened = GlobExpander.expand(glob, flat, hints, HIVE_ON, cap, MAX);
        assertEquals("flat path keeps one inference anchor", 1, flattened.fileCount());
        assertTrue(flattened.isInferenceAnchor());
    }

    /**
     * The headline case: on a bare {@code **} glob a partition-column filter must narrow the
     * enumeration itself — non-matching folders are never listed, not merely left unread.
     */
    public void testGlobstarPartitionHintNarrowsTheListing() throws IOException {
        TreeStubProvider provider = hiveTree();
        var hints = List.of(hint("year", PartitionFilterHintExtractor.Operator.EQUALS, 2025));

        FileList result = GlobExpander.expand("s3://bucket/data/**", provider, hints, HIVE_ON, MAX, MAX);

        assertEquals("only year=2025's files may be listed", 2, result.fileCount());
        for (String path : paths(result)) {
            assertTrue(path + " must be under year=2025", path.startsWith("s3://bucket/data/year=2025/"));
        }
        // The optimization itself: no listing ever enumerated a file outside the matching partition.
        for (String enumerated : provider.enumeratedFiles) {
            assertTrue("enumerated a file the filter excludes: " + enumerated, enumerated.contains("/year=2025/"));
        }
        assertFalse("the root prefix must not be flat-listed", provider.listedPrefixes.contains("s3://bucket/data/"));
    }

    /** Folders match by typed value, not respelling: {@code month == 6} keeps {@code month=06}, prunes {@code month=11}. */
    public void testGlobstarTypedMatchKeepsZeroPaddedFolder() throws IOException {
        TreeStubProvider provider = new TreeStubProvider(
            List.of(entry("s3://bucket/data/month=06/a.parquet", 100), entry("s3://bucket/data/month=11/b.parquet", 100))
        );
        var hints = List.of(hint("month", PartitionFilterHintExtractor.Operator.EQUALS, 6));

        FileList result = GlobExpander.expand("s3://bucket/data/**", provider, hints, HIVE_ON, MAX, MAX);

        assertEquals(List.of("s3://bucket/data/month=06/a.parquet"), paths(result));
        assertFalse("month=11 must not be enumerated", provider.enumeratedFiles.stream().anyMatch(p -> p.contains("month=11")));
    }

    /** Padding wider than two digits matches by typed value: {@code hour == 7} keeps {@code hour=007}, prunes {@code hour=10}. */
    public void testGlobstarTypedMatchWidePaddedFolder() throws IOException {
        TreeStubProvider provider = new TreeStubProvider(
            List.of(entry("s3://bucket/data/hour=007/a.parquet", 100), entry("s3://bucket/data/hour=10/b.parquet", 100))
        );
        var hints = List.of(hint("hour", PartitionFilterHintExtractor.Operator.EQUALS, 7));

        FileList result = GlobExpander.expand("s3://bucket/data/**", provider, hints, HIVE_ON, MAX, MAX);

        assertEquals(List.of("s3://bucket/data/hour=007/a.parquet"), paths(result));
    }

    /** A dotted folder value is a partition. {@code price == 6} keeps {@code price=6.0} and drops {@code price=7.5}. */
    public void testGlobstarEqualsHintPrunesDottedPriceFolder() throws IOException {
        TreeStubProvider provider = new TreeStubProvider(
            List.of(entry("s3://bucket/data/price=6.0/a.parquet", 100), entry("s3://bucket/data/price=7.5/b.parquet", 100))
        );
        var hints = List.of(hint("price", PartitionFilterHintExtractor.Operator.EQUALS, 6));

        FileList result = GlobExpander.expand("s3://bucket/data/**", provider, hints, HIVE_ON, MAX, MAX);

        assertEquals(List.of("s3://bucket/data/price=6.0/a.parquet"), paths(result));
    }

    /** Boolean folder case ({@code flag=True}, a standard writer's spelling) matches a boolean hint by typed value. */
    public void testGlobstarTypedMatchBooleanFolderCase() throws IOException {
        TreeStubProvider provider = new TreeStubProvider(
            List.of(entry("s3://bucket/data/flag=True/a.parquet", 100), entry("s3://bucket/data/flag=False/b.parquet", 100))
        );
        var hints = List.of(hint("flag", PartitionFilterHintExtractor.Operator.EQUALS, Boolean.TRUE));

        FileList result = GlobExpander.expand("s3://bucket/data/**", provider, hints, HIVE_ON, MAX, MAX);

        assertEquals(List.of("s3://bucket/data/flag=True/a.parquet"), paths(result));
    }

    /** Range operators prune the listing too — the read layer honors them, so the listing layer may as well. */
    public void testGlobstarRangeHintPrunesTheListing() throws IOException {
        TreeStubProvider provider = new TreeStubProvider(
            List.of(
                entry("s3://bucket/data/year=2023/a.parquet", 100),
                entry("s3://bucket/data/year=2024/b.parquet", 100),
                entry("s3://bucket/data/year=2025/c.parquet", 100)
            )
        );
        var hints = List.of(hint("year", PartitionFilterHintExtractor.Operator.GREATER_THAN_OR_EQUAL, 2024));

        FileList result = GlobExpander.expand("s3://bucket/data/**", provider, hints, HIVE_ON, MAX, MAX);

        assertEquals(List.of("s3://bucket/data/year=2024/b.parquet", "s3://bucket/data/year=2025/c.parquet"), paths(result));
        // k=1, 2 of 3: remaining 1 page == 1 prefix page, so finish. 2023 is not listed.
    }

    public void testGlobstarInHintPrunesTheListing() throws IOException {
        TreeStubProvider provider = new TreeStubProvider(
            List.of(
                entry("s3://bucket/data/year=2023/a.parquet", 100),
                entry("s3://bucket/data/year=2024/b.parquet", 100),
                entry("s3://bucket/data/year=2025/c.parquet", 100)
            )
        );
        var hints = List.of(hint("year", PartitionFilterHintExtractor.Operator.IN, 2023, 2025));

        FileList result = GlobExpander.expand("s3://bucket/data/**", provider, hints, HIVE_ON, MAX, MAX);

        assertEquals(List.of("s3://bucket/data/year=2023/a.parquet", "s3://bucket/data/year=2025/c.parquet"), paths(result));
    }

    /** A NULL partition ({@code __HIVE_DEFAULT_PARTITION__}) compares unknown, not false, and is never pruned. */
    public void testGlobstarNullPartitionFolderIsNeverPruned() throws IOException {
        TreeStubProvider provider = new TreeStubProvider(
            List.of(
                entry("s3://bucket/data/year=2024/a.parquet", 100),
                entry("s3://bucket/data/year=2025/b.parquet", 100),
                entry("s3://bucket/data/year=__HIVE_DEFAULT_PARTITION__/c.parquet", 100)
            )
        );
        var hints = List.of(hint("year", PartitionFilterHintExtractor.Operator.EQUALS, 2025));

        FileList result = GlobExpander.expand("s3://bucket/data/**", provider, hints, HIVE_ON, MAX, MAX);

        assertEquals(
            List.of("s3://bucket/data/year=2025/b.parquet", "s3://bucket/data/year=__HIVE_DEFAULT_PARTITION__/c.parquet"),
            paths(result)
        );
    }

    /**
     * The walk stops at the first level no pending hint matches: whether {@code day} is a deeper partition key or a
     * data column is unknowable without listing every level in between, and speculating costs a LIST per directory.
     * {@code year} still prunes; {@code day} is left to the read layer; the LIST count stays bounded. Crucially, the
     * surviving PARENT dir ({@code year=2025/}) is finished with one recursive listing rather than finishing each
     * child ({@code month=01/}, {@code month=06/}) individually — the parent already covers the same files with one
     * round trip instead of N.
     */
    public void testGlobstarStopsDescendingAtUnhintedLevel() throws IOException {
        List<StorageEntry> entries = new ArrayList<>();
        for (String year : List.of("2024", "2025")) {
            for (String month : List.of("01", "06")) {
                for (String day : List.of("01", "15")) {
                    entries.add(entry("s3://bucket/data/year=" + year + "/month=" + month + "/day=" + day + "/f.parquet", 100));
                }
            }
        }
        TreeStubProvider provider = new TreeStubProvider(entries);
        var hints = List.of(
            hint("year", PartitionFilterHintExtractor.Operator.EQUALS, 2025),
            hint("day", PartitionFilterHintExtractor.Operator.EQUALS, 15)
        );

        FileList result = GlobExpander.expand("s3://bucket/data/**", provider, hints, HIVE_ON, MAX, MAX);

        assertEquals("year still prunes; day is the read layer's job", 4, result.fileCount());
        for (String enumerated : provider.enumeratedFiles) {
            assertTrue("enumerated a pruned file: " + enumerated, enumerated.contains("/year=2025/"));
        }
        assertEquals(
            "one probe per walked level plus a retroactive peek into the pruned year=2024/ subtree",
            List.of("s3://bucket/data/", "s3://bucket/data/year=2025/", "s3://bucket/data/year=2024/"),
            provider.childListedPrefixes
        );
        assertEquals(
            "the surviving parent dir is finished with one recursive listing, not one per month child",
            List.of("s3://bucket/data/year=2025/"),
            provider.listedPrefixes
        );
    }

    /**
     * The everyday shape — a partition filter AND a data-column filter — costs one extra {@code listChildren} probe
     * compared to the partition filter alone: the data column keeps a hint pending, so the walk descends into the
     * surviving year dir to check whether the next level matches a hint, then finishes the parent with one recursive
     * listing. The retroactive peek into the pruned year dir fires when month is discovered as a new partition key.
     * Total: 3 {@code listChildren} (root + year=2025/ probe + year=2024/ peek) + 1 {@code listObjects} (year=2025/).
     * Partition-only costs 1 + 1 = 2; the data-column adds the level probe but avoids one listing per month child.
     */
    public void testGlobstarPartitionPlusDataColumnFilterStaysCheap() throws IOException {
        TreeStubProvider provider = hiveTree();
        var hints = List.of(
            hint("year", PartitionFilterHintExtractor.Operator.EQUALS, 2025),
            hint("status", PartitionFilterHintExtractor.Operator.EQUALS, "ok")
        );

        FileList result = GlobExpander.expand("s3://bucket/data/**", provider, hints, HIVE_ON, MAX, MAX);

        assertEquals(2, result.fileCount());
        for (String enumerated : provider.enumeratedFiles) {
            assertTrue("enumerated a pruned file: " + enumerated, enumerated.contains("/year=2025/"));
        }
        // Retroactive peek into the pruned year=2024/ fires when month is discovered as a new partition key.
        assertEquals(
            List.of("s3://bucket/data/", "s3://bucket/data/year=2025/", "s3://bucket/data/year=2024/"),
            provider.childListedPrefixes
        );
        // One recursive listing of the surviving parent, not one per month child.
        assertEquals(List.of("s3://bucket/data/year=2025/"), provider.listedPrefixes);
    }

    /**
     * A file sitting directly inside the surviving year dir ({@code year=2025/f.parquet}, no month subdirectory)
     * must appear exactly once in the result when the data-column hint ({@code status}) keeps a hint pending and
     * the unhinted-level path is taken. Before the fix, {@code listChildren(year=2025/)} added {@code f.parquet}
     * to the collector immediately, and then {@code finishSurvivors} called {@code addRecursively(year=2025/)},
     * which added it a second time — causing a double-count that passed walk validation (single-level partitions
     * are valid Hive layouts). The fix defers the direct-file add until we know we are NOT going to call
     * {@code finishSurvivors(dirs)}.
     */
    public void testGlobstarUnhintedLevelDoesNotDoubleCountDirectFiles() throws IOException {
        // Single-level partition: files live directly inside year= dirs, no month subdirectory.
        List<StorageEntry> entries = new ArrayList<>();
        entries.add(entry("s3://bucket/data/year=2025/f.parquet", 100));
        entries.add(entry("s3://bucket/data/year=2024/f.parquet", 100)); // pruned by year==2025 hint
        TreeStubProvider provider = new TreeStubProvider(entries);
        // status is a data-column hint, keeping `pending` non-empty so the walk descends into year=2025/
        // before realising there are no partition subdirs — triggering the unhinted-level path.
        var hints = List.of(
            hint("year", PartitionFilterHintExtractor.Operator.EQUALS, 2025),
            hint("status", PartitionFilterHintExtractor.Operator.EQUALS, "ok")
        );

        FileList result = GlobExpander.expand("s3://bucket/data/**", provider, hints, HIVE_ON, MAX, MAX);

        assertEquals(
            "year=2025/f.parquet must appear exactly once: listChildren and addRecursively both see it, "
                + "but only addRecursively's copy must land in the result",
            1,
            result.fileCount()
        );
    }

    /** The LIST request counts asks for: equality prunes with one probe and one survivor chain. */
    public void testGlobstarEqualityHintListRequestCount() throws IOException {
        TreeStubProvider provider = hiveTree();
        var hints = List.of(hint("year", PartitionFilterHintExtractor.Operator.EQUALS, 2025));

        GlobExpander.expand("s3://bucket/data/**", provider, hints, HIVE_ON, MAX, MAX);

        assertEquals(List.of("s3://bucket/data/"), provider.childListedPrefixes);
        assertEquals(List.of("s3://bucket/data/year=2025/"), provider.listedPrefixes);
    }

    /** IN: two of three years, k=1: remaining 1 page == 1 prefix page, so finish both survivors. */
    public void testGlobstarInHintListRequestCount() throws IOException {
        TreeStubProvider provider = new TreeStubProvider(
            List.of(
                entry("s3://bucket/data/year=2023/a.parquet", 100),
                entry("s3://bucket/data/year=2024/b.parquet", 100),
                entry("s3://bucket/data/year=2025/c.parquet", 100)
            )
        );
        var hints = List.of(hint("year", PartitionFilterHintExtractor.Operator.IN, 2023, 2025));

        GlobExpander.expand("s3://bucket/data/**", provider, hints, HIVE_ON, MAX, MAX);

        assertEquals(List.of("s3://bucket/data/"), provider.childListedPrefixes);
        assertEquals(List.of("s3://bucket/data/year=2023/", "s3://bucket/data/year=2025/"), provider.listedPrefixes);
    }

    /** Range: two of three years, k=1: remaining 1 page == 1 prefix page, so finish both survivors. */
    public void testGlobstarRangeHintListRequestCount() throws IOException {
        TreeStubProvider provider = new TreeStubProvider(
            List.of(
                entry("s3://bucket/data/year=2023/a.parquet", 100),
                entry("s3://bucket/data/year=2024/b.parquet", 100),
                entry("s3://bucket/data/year=2025/c.parquet", 100)
            )
        );
        var hints = List.of(hint("year", PartitionFilterHintExtractor.Operator.GREATER_THAN_OR_EQUAL, 2024));

        GlobExpander.expand("s3://bucket/data/**", provider, hints, HIVE_ON, MAX, MAX);

        assertEquals(List.of("s3://bucket/data/"), provider.childListedPrefixes);
        assertEquals(List.of("s3://bucket/data/year=2024/", "s3://bucket/data/year=2025/"), provider.listedPrefixes);
    }

    /**
     * 6 of 10 year dirs, k=1: remaining 5 pages vs 1 prefix page, so flatten. The first survivor is listed
     * to measure k (one wasted LIST), then the prefix. Result still keeps the six; the flat pass enumerates
     * the pruned years too.
     */
    public void testGlobstarManySurvivorsFallBackToFlatListing() throws IOException {
        List<StorageEntry> entries = new ArrayList<>();
        for (int year = 2016; year <= 2025; year++) {
            entries.add(entry("s3://bucket/data/year=" + year + "/a.parquet", 100));
        }
        TreeStubProvider provider = new TreeStubProvider(entries);
        var hints = List.of(hint("year", PartitionFilterHintExtractor.Operator.GREATER_THAN_OR_EQUAL, 2020));

        FileList result = GlobExpander.expand("s3://bucket/data/**", provider, hints, HIVE_ON, MAX, MAX);

        assertEquals("the flat value filter keeps the six years the range accepts", 6, result.fileCount());
        assertEquals("first survivor + prefix listing enumerates 1 + 10", 11, provider.enumeratedFiles.size());
        assertEquals(List.of("s3://bucket/data/"), provider.childListedPrefixes);
        assertEquals(List.of("s3://bucket/data/year=2020/", "s3://bucket/data/"), provider.listedPrefixes);
    }

    /**
     * 5 of 100 {@code customer_id} folders, k=1: remaining 4 pages vs 1 prefix page, so flatten after
     * measuring the first survivor. The old 4/0.2 fraction rule finished these; page count does not.
     */
    public void testGlobstarWideLevelSmallFractionFlattensWhenEachDirIsOneObject() throws IOException {
        List<StorageEntry> entries = new ArrayList<>();
        for (int id = 1; id <= 100; id++) {
            entries.add(entry("s3://bucket/data/customer_id=" + id + "/a.parquet", 100));
        }
        TreeStubProvider provider = new TreeStubProvider(entries);
        var hints = List.of(hint("customer_id", PartitionFilterHintExtractor.Operator.IN, 10, 20, 30, 40, 50));

        FileList result = GlobExpander.expand("s3://bucket/data/**", provider, hints, HIVE_ON, MAX, MAX);

        assertEquals("only the 5 matching customer files", 5, result.fileCount());
        assertEquals(List.of("s3://bucket/data/"), provider.childListedPrefixes);
        assertEquals(List.of("s3://bucket/data/customer_id=10/", "s3://bucket/data/"), provider.listedPrefixes);
    }

    /**
     * {@code _temporary} sorts before {@code customer_id=} and is prepended to survivors. Measuring it would
     * set k=1 and flatten five dense folders; measuring the first hive-shaped dir keeps k=50 and finishes.
     */
    public void testGlobstarJunkFirstDenseSurvivorsFinish() throws IOException {
        List<StorageEntry> entries = new ArrayList<>();
        entries.add(entry("s3://bucket/data/_temporary/x.parquet", 100));
        Set<Integer> kept = Set.of(10, 20, 30, 40, 50);
        for (int id = 1; id <= 100; id++) {
            int files = kept.contains(id) ? 50 : 1;
            for (int f = 0; f < files; f++) {
                entries.add(entry("s3://bucket/data/customer_id=" + id + "/p" + f + ".parquet", 100));
            }
        }
        TreeStubProvider provider = new TreeStubProvider(entries);
        var hints = List.of(hint("customer_id", PartitionFilterHintExtractor.Operator.IN, 10, 20, 30, 40, 50));

        FileList result = GlobExpander.expand("s3://bucket/data/**", provider, hints, HIVE_ON, MAX, MAX);

        assertEquals(5 * 50, result.fileCount());
        assertEquals("measured the first shaped dir, not _temporary", "s3://bucket/data/customer_id=10/", provider.listedPrefixes.get(0));
        assertThat(provider.listedPrefixes, hasItem("s3://bucket/data/_temporary/"));
        assertThat(provider.listedPrefixes, not(hasItem("s3://bucket/data/")));
        assertFalse(provider.enumeratedFiles.stream().anyMatch(p -> p.contains("customer_id=1/")));
    }

    /**
     * A walk that prunes everything keeps one inference-anchor file from a pruned folder. Cap 1 must not throw.
     */
    public void testGlobstarAllPrunedKeepsOneAnchor() throws IOException {
        TreeStubProvider provider = hiveTree();
        var hints = List.of(hint("year", PartitionFilterHintExtractor.Operator.EQUALS, 2099));

        FileList result = GlobExpander.expand("s3://bucket/data/**", provider, hints, HIVE_ON, 1, MAX);

        assertEquals(1, result.fileCount());
        assertTrue(result.isInferenceAnchor());
        assertEquals(List.of("s3://bucket/data/"), provider.childListedPrefixes);
        assertEquals(List.of("s3://bucket/data/year=2024/"), provider.listedPrefixes);
        assertFalse(provider.listedPrefixes.contains("s3://bucket/data/"));
    }

    /**
     * The end-to-end guard: a stray file outside the {@code key=value} structure breaks Hive detection, making
     * {@code year} a data column whose values could live anywhere — so the pruned listing must detect every
     * pruned-on column as a partition column, or be discarded for the full listing.
     */
    public void testGlobstarStrayFileForcesTheFullListing() throws IOException {
        TreeStubProvider provider = new TreeStubProvider(
            List.of(
                entry("s3://bucket/data/year=2024/a.parquet", 100),
                entry("s3://bucket/data/year=2025/b.parquet", 100),
                entry("s3://bucket/data/stray.parquet", 100)
            )
        );
        var hints = List.of(hint("year", PartitionFilterHintExtractor.Operator.EQUALS, 2025));

        FileList result = GlobExpander.expand("s3://bucket/data/**", provider, hints, HIVE_ON, MAX, MAX);

        assertEquals("a stray file breaks partition detection, so nothing may be pruned", 3, result.fileCount());
    }

    /**
     * A hint that is not a folder key is crossed for the bounded unhinted run, then the walk flat-lists.
     * {@link #hiveTree} is only {@code year}/{@code month}, both inside that run, so both levels are probed.
     * The flat listing of the prefix still runs; the months are not finished one by one.
     */
    public void testGlobstarUnhintedLeadingLevelFallsBackToFlatListing() throws IOException {
        TreeStubProvider provider = hiveTree();
        var hints = List.of(hint("id", PartitionFilterHintExtractor.Operator.EQUALS, 5));

        FileList result = GlobExpander.expand("s3://bucket/data/**", provider, hints, HIVE_ON, MAX, MAX);

        assertEquals(4, result.fileCount());
        assertEquals(
            List.of(
                "s3://bucket/data/",
                "s3://bucket/data/year=2024/",
                "s3://bucket/data/year=2025/",
                "s3://bucket/data/year=2024/month=01/",
                "s3://bucket/data/year=2024/month=06/",
                "s3://bucket/data/year=2025/month=01/",
                "s3://bucket/data/year=2025/month=06/"
            ),
            provider.childListedPrefixes
        );
        assertEquals(
            "the flat listing of the prefix, not one finish listing per month",
            List.of("s3://bucket/data/"),
            provider.listedPrefixes
        );
    }

    /**
     * The walk withdraws on an unhinted parent, so it never runs its stray check. {@code year} is then file data:
     * {@code a.parquet} lives under {@code year=2024} and can still store 2025. Dropping that folder is a wrong row.
     */
    public void testUnhintedParentWithStrayDoesNotPruneEquality() throws IOException {
        List<StorageEntry> files = List.of(
            entry("s3://bucket/data/region=eu/year=2024/a.parquet", 100),
            entry("s3://bucket/data/region=eu/year=2025/b.parquet", 100),
            entry("s3://bucket/data/stray.parquet", 100)
        );

        FileList equals = GlobExpander.expand(
            "s3://bucket/data/**",
            new TreeStubProvider(files),
            List.of(hint("year", PartitionFilterHintExtractor.Operator.EQUALS, 2025)),
            HIVE_ON,
            MAX,
            MAX
        );
        assertEquals("a stray file means year is not a partition column", 3, equals.fileCount());

        FileList in = GlobExpander.expand(
            "s3://bucket/data/**",
            new TreeStubProvider(files),
            List.of(hint("year", PartitionFilterHintExtractor.Operator.IN, 2025, 2030)),
            HIVE_ON,
            MAX,
            MAX
        );
        assertEquals("IN has the same stray guard as ==", 3, in.fileCount());
    }

    /**
     * Same withdraw, no stray. Both folders are a real {@code year} partition of one type, so the equality filter stands.
     */
    public void testUnhintedParentEqualityStillPrunesProvenColumn() throws IOException {
        TreeStubProvider provider = new TreeStubProvider(
            List.of(
                entry("s3://bucket/data/region=eu/year=2024/a.parquet", 100),
                entry("s3://bucket/data/region=eu/year=2025/b.parquet", 100)
            )
        );

        FileList result = GlobExpander.expand(
            "s3://bucket/data/**",
            provider,
            List.of(hint("year", PartitionFilterHintExtractor.Operator.EQUALS, 2025)),
            HIVE_ON,
            MAX,
            MAX
        );

        assertEquals(List.of("s3://bucket/data/region=eu/year=2025/b.parquet"), paths(result));
    }

    /**
     * The walk withdraws before it sees {@code month}, so nothing compares the kept type with the dropped folder.
     * {@code month=06} alone is an integer; {@code month=abc} is what makes the column a keyword. Dropping it
     * rejects {@code month == "06"} at analysis.
     */
    public void testUnhintedParentEqualityDoesNotNarrowPartitionType() throws IOException {
        TreeStubProvider provider = new TreeStubProvider(
            List.of(
                entry("s3://bucket/data/region=eu/month=06/a.parquet", 100),
                entry("s3://bucket/data/region=eu/month=abc/b.parquet", 100)
            )
        );

        FileList result = GlobExpander.expand(
            "s3://bucket/data/**",
            provider,
            List.of(hint("month", PartitionFilterHintExtractor.Operator.EQUALS, "06")),
            HIVE_ON,
            MAX,
            MAX
        );

        assertEquals(
            List.of("s3://bucket/data/region=eu/month=06/a.parquet", "s3://bucket/data/region=eu/month=abc/b.parquet"),
            paths(result)
        );
        assertEquals(DataType.KEYWORD, result.partitionMetadata().partitionColumns().get("month"));
    }

    /**
     * Same withdraw, {@code !=} instead of {@code ==}. {@code month=abc} is still the keyword that {@code month=06}
     * alone would erase.
     */
    public void testUnhintedParentNotEqualsDoesNotNarrowPartitionType() throws IOException {
        TreeStubProvider provider = new TreeStubProvider(
            List.of(
                entry("s3://bucket/data/region=eu/month=06/a.parquet", 100),
                entry("s3://bucket/data/region=eu/month=abc/b.parquet", 100)
            )
        );

        FileList result = GlobExpander.expand(
            "s3://bucket/data/**",
            provider,
            List.of(hint("month", PartitionFilterHintExtractor.Operator.NOT_EQUALS, "06")),
            HIVE_ON,
            MAX,
            MAX
        );

        assertEquals(2, result.fileCount());
        assertEquals(DataType.KEYWORD, result.partitionMetadata().partitionColumns().get("month"));
    }

    /**
     * The widening value sits on a column the hint did not name. Dropping {@code year=2024} would leave only
     * {@code month=06} and type {@code month} as an integer.
     */
    public void testUnhintedParentEqualityDoesNotNarrowOtherColumn() throws IOException {
        TreeStubProvider provider = new TreeStubProvider(
            List.of(
                entry("s3://bucket/data/region=eu/year=2024/month=abc/a.parquet", 100),
                entry("s3://bucket/data/region=eu/year=2025/month=06/b.parquet", 100)
            )
        );

        FileList result = GlobExpander.expand(
            "s3://bucket/data/**",
            provider,
            List.of(hint("year", PartitionFilterHintExtractor.Operator.EQUALS, 2025)),
            HIVE_ON,
            MAX,
            MAX
        );

        assertEquals(2, result.fileCount());
        assertEquals(DataType.KEYWORD, result.partitionMetadata().partitionColumns().get("month"));
    }

    /**
     * A data-column hint never appears as a folder. It must not fail the proof check and put the pruned year back.
     */
    public void testUnhintedParentDataColumnHintDoesNotUndoPrune() throws IOException {
        TreeStubProvider provider = new TreeStubProvider(
            List.of(
                entry("s3://bucket/data/region=eu/year=2024/a.parquet", 100),
                entry("s3://bucket/data/region=eu/year=2025/b.parquet", 100)
            )
        );

        FileList result = GlobExpander.expand(
            "s3://bucket/data/**",
            provider,
            List.of(
                hint("year", PartitionFilterHintExtractor.Operator.EQUALS, 2025),
                hint("status", PartitionFilterHintExtractor.Operator.EQUALS, "ok")
            ),
            HIVE_ON,
            MAX,
            MAX
        );

        assertEquals(List.of("s3://bucket/data/region=eu/year=2025/b.parquet"), paths(result));
    }

    /**
     * An open range is not the pre-existing closed-range post-filter. A stray still means the column is file data,
     * so {@code year >= 2025} must not drop {@code year=2024}. Without the stray the same range still prunes.
     */
    public void testUnhintedParentOpenRangeWithStrayDoesNotPrune() throws IOException {
        List<StorageEntry> withStray = List.of(
            entry("s3://bucket/data/region=eu/year=2024/a.parquet", 100),
            entry("s3://bucket/data/region=eu/year=2025/b.parquet", 100),
            entry("s3://bucket/data/stray.parquet", 100)
        );
        var range = List.of(hint("year", PartitionFilterHintExtractor.Operator.GREATER_THAN_OR_EQUAL, 2025));

        FileList stray = GlobExpander.expand("s3://bucket/data/**", new TreeStubProvider(withStray), range, HIVE_ON, MAX, MAX);
        assertEquals(3, stray.fileCount());

        FileList proven = GlobExpander.expand(
            "s3://bucket/data/**",
            new TreeStubProvider(
                List.of(
                    entry("s3://bucket/data/region=eu/year=2024/a.parquet", 100),
                    entry("s3://bucket/data/region=eu/year=2025/b.parquet", 100)
                )
            ),
            range,
            HIVE_ON,
            MAX,
            MAX
        );
        assertEquals(List.of("s3://bucket/data/region=eu/year=2025/b.parquet"), paths(proven));
    }

    /**
     * Closed-range post-filter after drain used to drop the files an untrusted put-back just restored.
     * A stray means {@code year} is file data; {@code BETWEEN 2025 AND 2026} must keep {@code year=2024}.
     */
    public void testUnhintedParentClosedRangeWithStrayKeepsFullListing() throws IOException {
        List<StorageEntry> withStray = List.of(
            entry("s3://bucket/data/region=eu/year=2024/a.parquet", 100),
            entry("s3://bucket/data/region=eu/year=2025/b.parquet", 100),
            entry("s3://bucket/data/stray.parquet", 100)
        );
        var closed = List.of(
            hint("year", PartitionFilterHintExtractor.Operator.GREATER_THAN_OR_EQUAL, 2025),
            hint("year", PartitionFilterHintExtractor.Operator.LESS_THAN_OR_EQUAL, 2026)
        );

        FileList stray = GlobExpander.expand("s3://bucket/data/**", new TreeStubProvider(withStray), closed, HIVE_ON, MAX, MAX);
        assertEquals("untrusted put-back must not be undone by the closed-range pass", 3, stray.fileCount());

        FileList proven = GlobExpander.expand(
            "s3://bucket/data/**",
            new TreeStubProvider(
                List.of(
                    entry("s3://bucket/data/region=eu/year=2024/a.parquet", 100),
                    entry("s3://bucket/data/region=eu/year=2025/b.parquet", 100)
                )
            ),
            closed,
            HIVE_ON,
            MAX,
            MAX
        );
        assertEquals(List.of("s3://bucket/data/region=eu/year=2025/b.parquet"), paths(proven));
    }

    /**
     * Mixed Hive-prefix + positional {@code {year}}: {@code year=2024/2025/a.parquet} is year 2025 on disk.
     * Hive {@code pathBindings} would bind {@code 2024} and drop the in-range file.
     */
    public void testTemplateFolderRangeKeepsMixedHivePrefixFile() throws IOException {
        PrefixAwareStubProvider provider = new PrefixAwareStubProvider(
            Map.of(
                "s3://bucket/data/",
                List.of(entry("s3://bucket/data/year=2024/2024/b.parquet", 100), entry("s3://bucket/data/year=2024/2025/a.parquet", 100))
            )
        );
        FolderRangePredicate year2025 = new FolderRangePredicate() {
            @Override
            public boolean mayContain(Map<String, String> boundKeyValues) {
                String year = boundKeyValues.get("year");
                return year == null || "2025".equals(year);
            }

            @Override
            public String identity() {
                return "year=2025";
            }

            @Override
            public List<String> bindKeys() {
                return List.of("year");
            }
        };
        // Globstar so the two-directory mixed path matches; TEMPLATE does not walk `**`.
        FileList result = GlobExpander.expand("s3://bucket/data/" + "**/*.parquet", provider, null, TEMPLATE_YEAR, MAX, MAX, year2025);
        assertEquals(List.of("s3://bucket/data/year=2024/2025/a.parquet"), paths(result));
    }

    /** A provider that cannot enumerate directories uses the flat listing, which the value filter still narrows. */
    public void testGlobstarWalkUnsupportedProviderFallsBack() throws IOException {
        TreeStubProvider provider = hiveTree();
        provider.childrenUnsupported = true;
        var hints = List.of(hint("year", PartitionFilterHintExtractor.Operator.EQUALS, 2025));

        FileList result = GlobExpander.expand("s3://bucket/data/**", provider, hints, HIVE_ON, MAX, MAX);

        assertEquals("the flat value filter keeps the two 2025 files", 2, result.fileCount());
    }

    /** With partition detection off there are no partition columns, so a hint must not narrow the listing. */
    public void testGlobstarStrategyNoneDoesNotPrune() throws IOException {
        TreeStubProvider provider = hiveTree();
        var hints = List.of(hint("year", PartitionFilterHintExtractor.Operator.EQUALS, 2025));

        FileList result = GlobExpander.expand("s3://bucket/data/**", provider, hints, HIVE_OFF, MAX, MAX);

        assertEquals(4, result.fileCount());
    }

    /**
     * A junk directory beside the partition folders does not disable pruning: the walk descends it, its files fall
     * to the default {@code file_exclusions}, and detection over the kept files still proves the pruned-on column.
     */
    public void testGlobstarWalkToleratesExcludedJunkDirectory() throws IOException {
        TreeStubProvider provider = new TreeStubProvider(
            List.of(
                entry("s3://bucket/data/year=2024/a.parquet", 100),
                entry("s3://bucket/data/year=2025/b.parquet", 100),
                entry("s3://bucket/data/_temporary/x.parquet", 100)
            )
        );
        var hints = List.of(hint("year", PartitionFilterHintExtractor.Operator.EQUALS, 2025));

        FileList result = GlobExpander.expand("s3://bucket/data/**", provider, hints, HIVE_ON, MAX, MAX);

        assertEquals(List.of("s3://bucket/data/year=2025/b.parquet"), paths(result));
        // S=2 (year=2025 + _temporary), k=1: remaining 1 page == 1 prefix page, so finish. year=2024 is not listed.
        assertEquals(List.of("s3://bucket/data/year=2025/", "s3://bucket/data/_temporary/"), provider.listedPrefixes);
        assertFalse(provider.enumeratedFiles.stream().anyMatch(p -> p.contains("year=2024")));
        assertEquals("the exclusion is logged, not carried on a listing with files", List.of(), result.listingWarnings());
    }

    /** The {@code _file.*} filters still apply to a walked listing. */
    public void testGlobstarWalkAppliesFileMetadataFilters() throws IOException {
        TreeStubProvider provider = new TreeStubProvider(
            List.of(
                entry("s3://bucket/data/year=2025/big.parquet", 200),
                entry("s3://bucket/data/year=2025/small.parquet", 10),
                entry("s3://bucket/data/year=2024/other.parquet", 300)
            )
        );
        var hints = List.of(
            hint("year", PartitionFilterHintExtractor.Operator.EQUALS, 2025),
            hint(FileMetadataColumns.SIZE, PartitionFilterHintExtractor.Operator.GREATER_THAN, 100)
        );

        FileList result = GlobExpander.expand("s3://bucket/data/**", provider, hints, HIVE_ON, MAX, MAX);

        assertEquals(List.of("s3://bucket/data/year=2025/big.parquet"), paths(result));
    }

    /** The discovery cap applies to walked listings as it does to flat ones. */
    public void testGlobstarWalkHonorsMaxDiscoveredFiles() throws IOException {
        TreeStubProvider provider = new TreeStubProvider(
            List.of(
                entry("s3://bucket/data/year=2025/a.parquet", 100),
                entry("s3://bucket/data/year=2025/b.parquet", 100),
                entry("s3://bucket/data/year=2024/c.parquet", 100)
            )
        );
        var hints = List.of(hint("year", PartitionFilterHintExtractor.Operator.EQUALS, 2025));

        Exception e = expectThrows(Exception.class, () -> GlobExpander.expand("s3://bucket/data/**", provider, hints, HIVE_ON, 1, MAX));
        assertThat(e.getMessage(), containsString("discovered too many files"));
        assertThat(e.getMessage(), containsString("esql.external.max_discovered_files"));
        assertThat(e.getMessage(), containsString("folder walk"));
        assertThat(e.getMessage(), containsString("pruned [year]"));
        assertFalse("walk must fail closed at the file cap, not flatten the prefix", provider.listedPrefixes.contains("s3://bucket/data/"));
    }

    /**
     * The walk is a new hint channel into the listing: on a walk-eligible pattern, partition hints change which files
    * a path lists and must join the cache key, or a filtered query poisons the cache (the class).
     */
    public void testListingCacheDiscriminatorReflectsPartitionHintsOnGlobstar() {
        var hints = List.of(hint("year", PartitionFilterHintExtractor.Operator.EQUALS, 2025));

        String unhinted = GlobExpander.listingCacheDiscriminator("s3://bucket/data/**", null, HIVE_ON);
        String hinted = GlobExpander.listingCacheDiscriminator("s3://bucket/data/**", hints, HIVE_ON);
        assertNotEquals("a partition hint names a different listing on a ** glob", unhinted, hinted);
        assertEquals(
            "equal hints must share the entry",
            hinted,
            GlobExpander.listingCacheDiscriminator("s3://bucket/data/**", hints, HIVE_ON)
        );

        // Not walk-eligible: detection off — the hint cannot reach the listing, so the entry is shared.
        assertEquals(
            GlobExpander.listingCacheDiscriminator("s3://bucket/data/**", null, HIVE_OFF),
            GlobExpander.listingCacheDiscriminator("s3://bucket/data/**", hints, HIVE_OFF)
        );

        // A keyed glob is walk-eligible. A range that does not rewrite the pattern still changes the listing.
        var rangeHints = List.of(hint("year", PartitionFilterHintExtractor.Operator.GREATER_THAN, 2024));
        assertNotEquals(
            GlobExpander.listingCacheDiscriminator("s3://bucket/data/year=*/**", null, HIVE_ON),
            GlobExpander.listingCacheDiscriminator("s3://bucket/data/year=*/**", rangeHints, HIVE_ON)
        );
        var in2024 = List.of(hint("year", PartitionFilterHintExtractor.Operator.IN, 2024, 2030));
        var in2025 = List.of(hint("year", PartitionFilterHintExtractor.Operator.IN, 2025, 2030));
        assertNotEquals(
            GlobExpander.listingCacheDiscriminator("s3://bucket/data/year=*/**", null, HIVE_ON),
            GlobExpander.listingCacheDiscriminator("s3://bucket/data/year=*/**", in2024, HIVE_ON)
        );
        assertNotEquals(
            GlobExpander.listingCacheDiscriminator("s3://bucket/data/year=*/**", in2024, HIVE_ON),
            GlobExpander.listingCacheDiscriminator("s3://bucket/data/year=*/**", in2025, HIVE_ON)
        );
    }

    /** Two multi-value IN lists on a keyed city glob must not share a cache entry. One value would splice. */
    public void testListingCacheDiscriminatorSeparatesKeyedInLists() {
        String pattern = "s3://bucket/data/city=*/*.parquet";
        var paris = List.of(hint("city", PartitionFilterHintExtractor.Operator.IN, "Paris", "Lyon"));
        var berlin = List.of(hint("city", PartitionFilterHintExtractor.Operator.IN, "Berlin", "Munich"));
        String unhinted = GlobExpander.listingCacheDiscriminator(pattern, null, HIVE_ON);
        assertNotEquals(unhinted, GlobExpander.listingCacheDiscriminator(pattern, paris, HIVE_ON));
        assertNotEquals(
            GlobExpander.listingCacheDiscriminator(pattern, paris, HIVE_ON),
            GlobExpander.listingCacheDiscriminator(pattern, berlin, HIVE_ON)
        );
        assertEquals(
            GlobExpander.listingCacheDiscriminator(pattern, paris, HIVE_OFF),
            GlobExpander.listingCacheDiscriminator(pattern, berlin, HIVE_OFF)
        );
    }

    /**
     * TEMPLATE does not rewrite a multi-value IN, so two year lists on the same glob must not share a cache entry.
     * A brace used to make the effective pattern differ; without it, only the hint channel keeps them apart.
     */
    public void testListingCacheDiscriminatorSeparatesTemplateInLists() {
        String pattern = "s3://bucket/logs/*/*.parquet";
        var in2024 = List.of(hint("year", PartitionFilterHintExtractor.Operator.IN, 2024, 2030));
        var in2025 = List.of(hint("year", PartitionFilterHintExtractor.Operator.IN, 2025, 2030));
        String unhinted = GlobExpander.listingCacheDiscriminator(pattern, null, TEMPLATE_YEAR);
        assertNotEquals(unhinted, GlobExpander.listingCacheDiscriminator(pattern, in2024, TEMPLATE_YEAR));
        assertNotEquals(
            GlobExpander.listingCacheDiscriminator(pattern, in2024, TEMPLATE_YEAR),
            GlobExpander.listingCacheDiscriminator(pattern, in2025, TEMPLATE_YEAR)
        );
    }

    /**
     * Integer EQUALS no longer splices the TEMPLATE glob, so {@code year==7} and {@code year==8} share an
     * effective pattern. Only the hint channel keeps them from poisoning each other. IN already had a
     * discriminator test; EQUALS is the case exact-string splice actually moved off the pattern.
     */
    public void testListingCacheDiscriminatorSeparatesTemplateEqualsValues() {
        String pattern = "s3://bucket/logs/*/*.parquet";
        var seven = List.of(hint("year", PartitionFilterHintExtractor.Operator.EQUALS, 7));
        var eight = List.of(hint("year", PartitionFilterHintExtractor.Operator.EQUALS, 8));
        PartitionConfig config = new PartitionConfig(PartitionConfig.Strategy.TEMPLATE, "{year}");
        assertEquals(pattern, GlobExpander.rewriteGlobWithHints(pattern, seven, config));
        assertEquals(pattern, GlobExpander.rewriteGlobWithHints(pattern, eight, config));
        assertNotEquals(
            GlobExpander.listingCacheDiscriminator(pattern, seven, TEMPLATE_YEAR),
            GlobExpander.listingCacheDiscriminator(pattern, eight, TEMPLATE_YEAR)
        );
    }

    /**
     * The walk types a level over ALL sibling folders while the read layer types over the final glob-matched files:
     * {@code month=abc} (matching nothing) widens the level to keyword, and a keyword value against an integer
     * literal is a kind mismatch — undecidable, so nothing is pruned and the flat listing returns every matching
     * file. (In the full-world reading, {@code month} is a keyword column and an integer comparison is a
     * verification error anyway; the listing must not guess.)
     */
    public void testGlobstarMixedTypeSiblingsDoNotMisprune() throws IOException {
        TreeStubProvider provider = new TreeStubProvider(
            List.of(
                entry("s3://bucket/data/month=06/a.parquet", 100),
                entry("s3://bucket/data/month=6/b.parquet", 100),
                entry("s3://bucket/data/month=abc/readme.txt", 100)
            )
        );
        var hints = List.of(hint("month", PartitionFilterHintExtractor.Operator.EQUALS, 6));

        FileList result = GlobExpander.expand("s3://bucket/data/**" + "/*.parquet", provider, hints, HIVE_ON, MAX, MAX);

        assertEquals(List.of("s3://bucket/data/month=06/a.parquet", "s3://bucket/data/month=6/b.parquet"), paths(result));
    }

    /**
     * A kind mismatch at every folder keeps {@code prunedColumns} empty, so the walk falls back to the flat listing
     * rather than accepting a partial result. This keeps the partition column's detected type consistent: without
     * the kind guard, an integer literal against a keyword-typed level would have compared {@code "abc" != "6"} and
     * pruned {@code month=abc/} while keeping {@code month=06/} (whose alone-type is integer and satisfies
     * {@code 6 == 6}), giving a walked listing that types {@code month} as integer — diverging from the flat
     * listing's keyword. The one-probe listing count below proves the walk fell back.
     */
    public void testGlobstarMixedTypeSiblingsFallBackToFlatPreservingColumnType() throws IOException {
        TreeStubProvider provider = new TreeStubProvider(
            List.of(entry("s3://bucket/data/month=06/a.parquet", 100), entry("s3://bucket/data/month=abc/b.parquet", 100))
        );
        var hints = List.of(hint("month", PartitionFilterHintExtractor.Operator.EQUALS, 6));

        FileList result = GlobExpander.expand("s3://bucket/data/**", provider, hints, HIVE_ON, MAX, MAX);

        assertEquals(List.of("s3://bucket/data/month=06/a.parquet", "s3://bucket/data/month=abc/b.parquet"), paths(result));
        // One probe listing (walk found kind mismatch, nothing pruned, fell back) then one flat listing.
        assertEquals(List.of("s3://bucket/data/"), provider.childListedPrefixes);
        assertEquals(List.of("s3://bucket/data/"), provider.listedPrefixes);
    }

    /**
     * Type consistency when the kind mismatch fires across different year subtrees. Without the kind guard,
     * {@code month=abc/} (under year=2025) would compare {@code "abc" != "6"} and be pruned, while
     * {@code month=06/} (under year=2026) would survive via its alone-type (integer 6 == 6). The walk would
     * return only year=2026's file and detect {@code month} as integer — diverging from the flat listing's keyword.
     * The kind guard makes an integer literal against a keyword-typed level undecidable for every folder, so both
     * month subtrees survive and the walked listing detects {@code month} as keyword, consistent with flat.
     */
    public void testGlobstarDeepKindMismatchKeepsBothSiblingsForTypeConsistency() throws IOException {
        TreeStubProvider provider = new TreeStubProvider(
            List.of(
                entry("s3://bucket/data/year=2024/month=06/a.parquet", 100),
                entry("s3://bucket/data/year=2025/month=abc/b.parquet", 100),
                entry("s3://bucket/data/year=2026/month=06/c.parquet", 100)
            )
        );
        var hints = List.of(
            hint("year", PartitionFilterHintExtractor.Operator.GREATER_THAN_OR_EQUAL, 2025),
            hint("month", PartitionFilterHintExtractor.Operator.EQUALS, 6)
        );

        FileList result = GlobExpander.expand("s3://bucket/data/**", provider, hints, HIVE_ON, MAX, MAX);

        // year=2024 pruned; month=abc (under 2025) kept despite the integer hint — kind guard, not dropped.
        assertEquals(
            List.of("s3://bucket/data/year=2025/month=abc/b.parquet", "s3://bucket/data/year=2026/month=06/c.parquet"),
            paths(result)
        );
        // Year probe, then one listChildren per surviving year — kind guard keeps both month dirs.
        // Retroactive peek into pruned year=2024/ fires when month is discovered as a new partition key.
        assertEquals(
            List.of("s3://bucket/data/", "s3://bucket/data/year=2025/", "s3://bucket/data/year=2026/", "s3://bucket/data/year=2024/"),
            provider.childListedPrefixes
        );
        // Two month survivors, k=1: remaining 1 page == 1 prefix page, so finish both.
        assertEquals(List.of("s3://bucket/data/year=2025/month=abc/", "s3://bucket/data/year=2026/month=06/"), provider.listedPrefixes);
    }

    /**
     * Type consistency when a pruned subtree is the sole source of a type-widening folder value for a non-pruned
     * column. Without the fallback, the walk would return only {@code b.parquet} (under the surviving
     * {@code year=2024}) and detect {@code month} as integer — because the only seen value is {@code "06"}. With
     * the fallback, the walk's retroactive peek into the pruned {@code year=2023/} discovers {@code month=abc/},
     * which widens the inferred type to keyword. The type mismatch is detected and the walk falls back to a flat
     * listing that returns both files with {@code month} correctly typed as keyword.
     */
    public void testGlobstarPrunedSubtreeSoleSourceOfTypeWideningCausesFlat() throws IOException {
        // year=2023/month=abc/ is pruned by the year hint. The walked listing sees only month=06 (INTEGER),
        // but the flat listing sees both "06" and "abc" — widening month to KEYWORD. The walk must fall back.
        TreeStubProvider provider = new TreeStubProvider(
            List.of(
                entry("s3://bucket/data/year=2023/month=abc/a.parquet", 100),
                entry("s3://bucket/data/year=2024/month=06/b.parquet", 100)
            )
        );
        // Two hints so the walk continues past the year level into the month level, where newKeyLevel==true fires
        // the retroactive peek into year=2023/ and discovers month=abc/.
        var hints = List.of(
            hint("year", PartitionFilterHintExtractor.Operator.GREATER_THAN_OR_EQUAL, 2024),
            hint("month", PartitionFilterHintExtractor.Operator.EQUALS, 6)
        );

        FileList result = GlobExpander.expand("s3://bucket/data/**", provider, hints, HIVE_ON, MAX, MAX);

        // Flat fallback: both files with month typed KEYWORD (abc widens 06 from INTEGER).
        assertEquals(
            List.of("s3://bucket/data/year=2023/month=abc/a.parquet", "s3://bucket/data/year=2024/month=06/b.parquet"),
            paths(result)
        );
        assertEquals(DataType.KEYWORD, result.partitionMetadata().partitionColumns().get("month"));

        // Walk listings (listChildren): root year level + month level + retroactive peek into year=2023/.
        assertEquals(
            List.of("s3://bucket/data/", "s3://bucket/data/year=2024/", "s3://bucket/data/year=2023/"),
            provider.childListedPrefixes
        );
        // finishSurvivors listed year=2024/month=06/ recursively before type check rejected the walk; flat listing ran.
        assertEquals(List.of("s3://bucket/data/year=2024/month=06/", "s3://bucket/data/"), provider.listedPrefixes);
    }

    /**
     * Same type-widening as {@link #testGlobstarPrunedSubtreeSoleSourceOfTypeWideningCausesFlat}, but a TEMPLATE
     * identity folder sits between placeholders. Clearing {@code pendingPeeks} at {@code data/} would peek
     * {@code 2023/}'s children as month values ({@code "data"}) and miss {@code abc}. Advancing peeks through
     * the identity lists {@code 2023/data/} and discovers the widening folder.
     */
    public void testTemplateIdentityPreservesPendingPeeksForTypeWidening() throws IOException {
        TreeStubProvider provider = new TreeStubProvider(
            List.of(entry("s3://bucket/logs/2023/data/abc/a.parquet", 100), entry("s3://bucket/logs/2024/data/06/b.parquet", 100))
        );
        var hints = List.of(
            hint("year", PartitionFilterHintExtractor.Operator.GREATER_THAN_OR_EQUAL, 2024),
            hint("month", PartitionFilterHintExtractor.Operator.EQUALS, 6)
        );
        Map<String, Object> config = configMapOf(new PartitionConfig(PartitionConfig.Strategy.TEMPLATE, "{year}/data/{month}"));

        FileList result = GlobExpander.expand("s3://bucket/logs/*/data/*/*.parquet", provider, hints, config, MAX, MAX);

        assertEquals(List.of("s3://bucket/logs/2023/data/abc/a.parquet", "s3://bucket/logs/2024/data/06/b.parquet"), paths(result));
        assertEquals(DataType.KEYWORD, result.partitionMetadata().partitionColumns().get("month"));
        // year, identity data under the survivor, identity advance under the pruned year, month, then month peek.
        assertEquals(
            List.of(
                "s3://bucket/logs/",
                "s3://bucket/logs/2024/",
                "s3://bucket/logs/2023/",
                "s3://bucket/logs/2024/data/",
                "s3://bucket/logs/2023/data/"
            ),
            provider.childListedPrefixes
        );
        assertEquals(List.of("s3://bucket/logs/2024/data/06/", "s3://bucket/logs/"), provider.listedPrefixes);
    }

    /**
     * Type consistency for a directly-pruned column: when the pruned folder is the sole source of the
     * type-widening value AND it is the pruned column itself (single-level partition), {@code walkTypesConsistent}
     * must still detect the mismatch. Before the fix, the method skipped pruned columns, so a walk that pruned
     * {@code month=abc/} (keeping only {@code month=06/}) would return the walked listing with {@code month} typed
     * INTEGER — contradicting the flat listing's KEYWORD (which includes both values). A subsequent
     * {@code WHERE month == "06"} would then fail analysis with a type error instead of working as expected.
     */
    public void testGlobstarPrunedColumnTypeNarrowingCausesFlat() throws IOException {
        TreeStubProvider provider = new TreeStubProvider(
            List.of(entry("s3://bucket/data/month=06/a.parquet", 100), entry("s3://bucket/data/month=abc/b.parquet", 100))
        );
        // String literal hint: "abc" != "06" so month=abc/ is pruned; only month=06/ survives.
        // The walk's seenValues has both "06" and "abc", so fullTypes.month = KEYWORD.
        // The walked metadata types month as INTEGER (only "06"). Mismatch → flat fallback.
        var hints = List.of(hint("month", PartitionFilterHintExtractor.Operator.EQUALS, "06"));

        FileList result = GlobExpander.expand("s3://bucket/data/**", provider, hints, HIVE_ON, MAX, MAX);

        // Flat fallback: both files with month typed KEYWORD.
        assertEquals(List.of("s3://bucket/data/month=06/a.parquet", "s3://bucket/data/month=abc/b.parquet"), paths(result));
        assertEquals(DataType.KEYWORD, result.partitionMetadata().partitionColumns().get("month"));
        // One probe listing (walk found month=abc/ and month=06/ at root).
        assertEquals(List.of("s3://bucket/data/"), provider.childListedPrefixes);
        // finishSurvivors listed month=06/ recursively before the type check in GlobExpander rejected the walk;
        // flat listing then ran over the full prefix.
        assertEquals(List.of("s3://bucket/data/month=06/", "s3://bucket/data/"), provider.listedPrefixes);
    }

    /**
     * The analyzer implicitly casts string literals for boolean columns, so the read layer would compare the cast
     * {@code true} and keep {@code flag=True/} — while a raw {@code "true".equals("True")} in the walk would prune
     * it and silently drop its rows. Text-vs-boolean is a kind mismatch: undecidable, nothing pruned.
     */
    public void testGlobstarStringLiteralsAgainstBooleanFoldersDoNotPrune() throws IOException {
        TreeStubProvider provider = new TreeStubProvider(
            List.of(entry("s3://bucket/data/flag=True/a.parquet", 100), entry("s3://bucket/data/flag=False/b.parquet", 100))
        );
        var hints = List.of(hint("flag", PartitionFilterHintExtractor.Operator.IN, "True", "false"));

        FileList result = GlobExpander.expand("s3://bucket/data/**", provider, hints, HIVE_ON, MAX, MAX);

        // Flat listing (key order): flag=False comes before flag=True alphabetically.
        assertEquals(List.of("s3://bucket/data/flag=False/b.parquet", "s3://bucket/data/flag=True/a.parquet"), paths(result));
    }

    /**
     * The equality shape of the same trap. Without the kind guard, {@code flag == "false"} pruned {@code flag=True/}
     * and the NULL partition kept the listing non-empty, so the all-pruned fallback never fired and the wrong
     * listing was returned (its surviving files still detect {@code flag}, so validation passes it).
     */
    public void testGlobstarStringEqualityAgainstBooleanFolderWithNullPartitionDoesNotPrune() throws IOException {
        TreeStubProvider provider = new TreeStubProvider(
            List.of(
                entry("s3://bucket/data/flag=True/a.parquet", 100),
                entry("s3://bucket/data/flag=__HIVE_DEFAULT_PARTITION__/b.parquet", 100)
            )
        );
        var hints = List.of(hint("flag", PartitionFilterHintExtractor.Operator.EQUALS, "false"));

        FileList result = GlobExpander.expand("s3://bucket/data/**", provider, hints, HIVE_ON, MAX, MAX);

        assertEquals(
            List.of("s3://bucket/data/flag=True/a.parquet", "s3://bucket/data/flag=__HIVE_DEFAULT_PARTITION__/b.parquet"),
            paths(result)
        );
    }

    /**
     * A data-column filter over a plain (non-{@code key=value}) tree spends exactly one probe listing before the
     * walk withdraws — it must not crawl the tree hoping for a partition level that never comes.
     */
    public void testGlobstarPlainTreeWithDataFilterProbesOnce() throws IOException {
        TreeStubProvider provider = new TreeStubProvider(
            List.of(entry("s3://bucket/logs/2024-01-01/a.parquet", 100), entry("s3://bucket/logs/2024-01-02/b.parquet", 100))
        );
        var hints = List.of(hint("message", PartitionFilterHintExtractor.Operator.EQUALS, "x"));

        FileList result = GlobExpander.expand("s3://bucket/logs/**", provider, hints, HIVE_ON, MAX, MAX);

        assertEquals(2, result.fileCount());
        assertEquals("one probe listing, then the flat fallback", 1, provider.childListedPrefixes.size());
        assertTrue(provider.listedPrefixes.contains("s3://bucket/logs/"));
    }

    /**
     * A walk that prunes nothing withdraws to the flat listing: one paginated pass beats one recursive listing per
     * surviving folder.
     */
    public void testGlobstarWalkThatPrunesNothingUsesOneFlatListing() throws IOException {
        TreeStubProvider provider = hiveTree();
        var hints = List.of(hint("year", PartitionFilterHintExtractor.Operator.GREATER_THAN_OR_EQUAL, 2000));

        FileList result = GlobExpander.expand("s3://bucket/data/**", provider, hints, HIVE_ON, MAX, MAX);

        assertEquals(4, result.fileCount());
        assertEquals("no per-survivor listings when nothing was pruned", List.of("s3://bucket/data/"), provider.listedPrefixes);
    }

    /**
     * A key already bound by the listing prefix must never prune deeper: the detector binds the FIRST occurrence, so
     * under {@code data/year=2024/} every file's {@code year} IS 2024 and pruning a deeper {@code year=2023/} would
     * drop matching rows.
     */
    public void testGlobstarPrefixBoundKeyIsNeverPrunedDeeper() throws IOException {
        TreeStubProvider provider = new TreeStubProvider(
            List.of(
                entry("s3://bucket/data/year=2024/year=2024/a.parquet", 100),
                entry("s3://bucket/data/year=2024/year=2023/b.parquet", 100)
            )
        );
        var hints = List.of(hint("year", PartitionFilterHintExtractor.Operator.EQUALS, 2024));

        FileList result = GlobExpander.expand("s3://bucket/data/year=2024/**", provider, hints, HIVE_ON, MAX, MAX);

        assertEquals("both files carry year=2024 (the prefix segment), so both must be listed", 2, result.fileCount());
    }

    /**
     * The keyed-glob rewrite and the walk compose: {@code data/year=*}{@code /**} rewrites to
     * {@code data/year=2024/**}, which the walk then narrows further on {@code month} — so the {@code month} hint
     * must discriminate the cache key.
     */
    public void testListingCacheDiscriminatorCoversWalkUnderRewrittenPrefix() {
        var yearOnly = List.of(hint("year", PartitionFilterHintExtractor.Operator.EQUALS, 2024));
        var yearAndMonth = List.of(
            hint("year", PartitionFilterHintExtractor.Operator.EQUALS, 2024),
            hint("month", PartitionFilterHintExtractor.Operator.EQUALS, 6)
        );

        assertNotEquals(
            "the month hint narrows the walked listing under the rewritten prefix, so it must be part of the key",
            GlobExpander.listingCacheDiscriminator("s3://bucket/data/year=*/**", yearOnly, HIVE_ON),
            GlobExpander.listingCacheDiscriminator("s3://bucket/data/year=*/**", yearAndMonth, HIVE_ON)
        );
    }

    /** A comma list applies the walk per glob segment, like every other listing feature. */
    public void testGlobstarWalkInCommaSeparatedSegment() throws IOException {
        TreeStubProvider provider = new TreeStubProvider(
            List.of(
                entry("s3://bucket/a/year=2024/x.parquet", 100),
                entry("s3://bucket/a/year=2025/y.parquet", 100),
                entry("s3://bucket/b/z.parquet", 100)
            )
        );
        var hints = List.of(hint("year", PartitionFilterHintExtractor.Operator.EQUALS, 2025));

        FileList result = GlobExpander.expand("s3://bucket/a/**,s3://bucket/b/z.parquet", provider, hints, HIVE_ON, MAX, MAX);

        assertEquals(List.of("s3://bucket/a/year=2025/y.parquet", "s3://bucket/b/z.parquet"), paths(result));
        assertFalse("year=2024 must not be enumerated", provider.enumeratedFiles.stream().anyMatch(p -> p.contains("year=2024")));
    }

    /**
     * Two walk-eligible comma globs share one directory-listing ceiling. Giving each path its own copy of the
     * cap would issue about twice as many {@code listChildren} as the node setting allows.
     */
    public void testCommaSeparatedWalksShareOneDirectoryListingCeiling() throws IOException {
        List<StorageEntry> tree = twoAccountMonthTree();
        var hints = List.of(hint("month", PartitionFilterHintExtractor.Operator.EQUALS, 6));
        String one = "s3://bucket/a/year=*/month=*/*.parquet";
        String both = one + ",s3://bucket/b/year=*/month=*/*.parquet";

        TreeStubProvider single = new TreeStubProvider(tree);
        FileList oneAccount = GlobExpander.expand(
            one,
            single,
            hints,
            HIVE_ON,
            MAX,
            MAX,
            MAX,
            ListingExtents.UNBOUNDED,
            PlanningMemory.NONE
        );
        int oneCost = single.childListedPrefixes.size();
        assertThat("the fixture must actually walk", oneCost, greaterThan(1));
        assertEquals(5, oneAccount.fileCount());

        // Leftover 0 after the first account. oneCost+1 still lists /b/ then finishSurvivors
        // unpruned months. Skip the later glob instead.
        int ceiling = oneCost;
        TreeStubProvider shared = new TreeStubProvider(tree);
        FileList union = GlobExpander.expand(
            both,
            shared,
            hints,
            HIVE_ON,
            MAX,
            MAX,
            MAX,
            ListingExtents.UNBOUNDED,
            PlanningMemory.NONE,
            () -> false,
            null,
            ceiling
        );
        assertCommaSharesDirectoryCeiling(union, shared, oneCost, ceiling);
    }

    /**
     * The async comma path walks each glob segment and agrees with the synchronous union.
     */
    public void testCommaSeparatedAsyncWalkMatchesSync() throws Exception {
        List<StorageEntry> tree = twoAccountMonthTree();
        var hints = List.of(hint("month", PartitionFilterHintExtractor.Operator.EQUALS, 6));
        TreeStubProvider asyncProvider = assertAsyncMatchesSync(
            "s3://bucket/a/year=*/month=*/*.parquet,s3://bucket/b/year=*/month=*/*.parquet",
            tree,
            hints,
            MAX
        );
        assertThat("each account prefix must be walked", asyncProvider.childListedPrefixes.size(), greaterThan(1));
        assertThat(asyncProvider.childListedPrefixes, hasItem("s3://bucket/a/"));
        assertThat(asyncProvider.childListedPrefixes, hasItem("s3://bucket/b/"));
    }

    /**
     * Comma expansion on a real executor still shares the directory-listing ceiling.
     */
    public void testCommaSeparatedAsyncWalkSharesOneDirectoryListingCeiling() throws Exception {
        List<StorageEntry> tree = twoAccountMonthTree();
        var hints = List.of(hint("month", PartitionFilterHintExtractor.Operator.EQUALS, 6));
        String both = "s3://bucket/a/year=*/month=*/*.parquet,s3://bucket/b/year=*/month=*/*.parquet";

        TreeStubProvider single = new TreeStubProvider(tree);
        GlobExpander.expand(
            "s3://bucket/a/year=*/month=*/*.parquet",
            single,
            hints,
            HIVE_ON,
            MAX,
            MAX,
            MAX,
            ListingExtents.UNBOUNDED,
            PlanningMemory.NONE
        );
        int oneCost = single.childListedPrefixes.size();
        int ceiling = oneCost;

        TreeStubProvider provider = new TreeStubProvider(tree);
        ExecutorService pool = Executors.newFixedThreadPool(4);
        try {
            FileList union = expandSync(
                both,
                provider,
                hints,
                HIVE_ON,
                MAX,
                MAX,
                MAX,
                MAX,
                4,
                () -> false,
                PlanningMemory.NONE,
                ceiling,
                pool
            );
            assertCommaSharesDirectoryCeiling(union, provider, oneCost, ceiling);
        } finally {
            terminate(pool);
        }
    }

    /**
     * A file-set bound still walks when hints can prune: FIRST_FILE_WINS must not prefix-drain the dataset.
     * The bound then keeps the first matching files.
     */
    public void testBoundedListingWalksAndKeepsTheFileBound() throws Exception {
        List<StorageEntry> tree = List.of(
            entry("s3://bucket/data/year=2024/a.parquet", 100),
            entry("s3://bucket/data/year=2024/b.parquet", 100),
            entry("s3://bucket/data/year=2025/c.parquet", 100)
        );
        var hints = List.of(hint("year", PartitionFilterHintExtractor.Operator.EQUALS, 2024));
        TreeStubProvider provider = new TreeStubProvider(tree);
        FileList result = expandSync("s3://bucket/data/**", provider, hints, HIVE_ON, MAX, MAX, MAX, 1, 4, () -> false);

        assertThat("the bound must not skip the walk", provider.childListedPrefixes, hasItem("s3://bucket/data/"));
        assertEquals(1, result.fileCount());
        assertEquals("s3://bucket/data/year=2024/a.parquet", result.path(0).toString());
        assertTrue(result.isTruncated());
        assertFalse(paths(result).stream().anyMatch(p -> p.contains("year=2025")));
        assertAsyncMatchesSync("s3://bucket/data/**", tree, hints, 1);
    }

    /**
     * Trust checks run on the full walked set. Truncating first hid {@code month=abc} past a bound of 1,
     * looked like a type narrowing, and fell through to an unfiltered prefix that kept {@code year=2023}.
     */
    public void testBoundedWalkTrustsFullMatchedSetBeforeTruncating() throws Exception {
        List<StorageEntry> tree = List.of(
            entry("s3://bucket/data/year=2023/month=01/a.parquet", 100),
            entry("s3://bucket/data/year=2024/month=01/b.parquet", 100),
            entry("s3://bucket/data/year=2024/month=abc/c.parquet", 100)
        );
        var hints = List.of(hint("year", PartitionFilterHintExtractor.Operator.GREATER_THAN_OR_EQUAL, 2024));
        TreeStubProvider provider = new TreeStubProvider(tree);
        FileList result = expandSync("s3://bucket/data/**", provider, hints, HIVE_ON, MAX, MAX, MAX, 1, 4, () -> false);

        assertThat(provider.childListedPrefixes, hasItem("s3://bucket/data/"));
        assertEquals(1, result.fileCount());
        assertEquals("s3://bucket/data/year=2024/month=01/b.parquet", result.path(0).toString());
        assertTrue(result.isTruncated());
        assertFalse(paths(result).stream().anyMatch(p -> p.contains("year=2023")));
    }

    /**
     * A file-set bound stops the walk collector at {@code max_discovered_files}; it does not throw
     * and prefix-drain unfiltered. {@code maxFiles} is applied after listing order. Trust is the walked sample.
     */
    public void testBoundedWalkDiscoveryCapFallsBackToBoundedDrain() throws Exception {
        List<StorageEntry> tree = List.of(
            entry("s3://bucket/data/year=2024/a.parquet", 100),
            entry("s3://bucket/data/year=2024/b.parquet", 100),
            entry("s3://bucket/data/year=2024/c.parquet", 100),
            entry("s3://bucket/data/year=2025/d.parquet", 100)
        );
        var hints = List.of(hint("year", PartitionFilterHintExtractor.Operator.EQUALS, 2024));
        TreeStubProvider provider = new TreeStubProvider(tree);
        FileList result = expandSync("s3://bucket/data/**", provider, hints, HIVE_ON, 2, MAX, MAX, 1, 4, () -> false);

        assertEquals(1, result.fileCount());
        assertEquals("s3://bucket/data/year=2024/a.parquet", result.path(0).toString());
        assertTrue(result.isTruncated());
        assertFalse(paths(result).stream().anyMatch(p -> p.contains("year=2025")));
        assertThat(provider.childListedPrefixes, hasItem("s3://bucket/data/"));
        assertThat("must not prefix-drain the dataset", provider.listedPrefixes, not(hasItem("s3://bucket/data/")));
    }

    /**
     * Same bound through {@link GlobExpander#expand}: the collector stops at {@code max_discovered_files}.
     * Concurrency-4 async never enters a throw-then-prefix-drain catch.
     */
    public void testBoundedWalkDiscoveryCapFallsBackOnSyncExpand() throws IOException {
        List<StorageEntry> tree = List.of(
            entry("s3://bucket/data/year=2024/a.parquet", 100),
            entry("s3://bucket/data/year=2024/b.parquet", 100),
            entry("s3://bucket/data/year=2024/c.parquet", 100),
            entry("s3://bucket/data/year=2025/d.parquet", 100)
        );
        var hints = List.of(hint("year", PartitionFilterHintExtractor.Operator.EQUALS, 2024));
        TreeStubProvider provider = new TreeStubProvider(tree);
        FileList result = GlobExpander.expand(
            "s3://bucket/data/**",
            provider,
            hints,
            HIVE_ON,
            2,
            MAX,
            MAX,
            new ListingExtents(1),
            PlanningMemory.NONE
        );

        assertEquals(1, result.fileCount());
        assertEquals("s3://bucket/data/year=2024/a.parquet", result.path(0).toString());
        assertTrue(result.isTruncated());
        assertFalse(paths(result).stream().anyMatch(p -> p.contains("year=2025")));
        assertThat(provider.childListedPrefixes, hasItem("s3://bucket/data/"));
        assertThat("must not prefix-drain the dataset", provider.listedPrefixes, not(hasItem("s3://bucket/data/")));
    }

    /**
     * Glob segments that complete on the calling thread must stay in the comma loop. Recursing per
     * segment overflows the metadata worker on a long list.
     */
    public void testCommaSeparatedSyncCompletionsDoNotRecursePerSegment() throws Exception {
        List<StorageEntry> tree = List.of(entry("s3://bucket/data/f.parquet", 100));
        int segments = 200;
        StringBuilder pathList = new StringBuilder();
        for (int i = 0; i < segments; i++) {
            if (i > 0) {
                pathList.append(',');
            }
            pathList.append("s3://bucket/data/*.parquet");
        }
        FileList result = expandSync(pathList.toString(), new TreeStubProvider(tree), null, HIVE_ON, MAX, MAX, MAX, MAX, 1, () -> false);
        assertEquals(segments, result.fileCount());
    }

    private static void assertCommaSharesDirectoryCeiling(FileList union, TreeStubProvider shared, int oneCost, int ceiling) {
        assertThat(
            "comma segments must not each get a fresh copy of the ceiling",
            shared.childListedPrefixes.size(),
            lessThanOrEqualTo(ceiling)
        );
        assertThat(shared.childListedPrefixes.size(), lessThan(2 * oneCost));
        assertEquals(
            "the first account's walk completed under the shared ceiling",
            5,
            paths(union).stream().filter(p -> p.contains("/a/year=") && p.contains("month=06")).count()
        );
        assertEquals(
            "later glob must not finishSurvivors the prefix when the directory cap is spent",
            0,
            paths(union).stream().filter(p -> p.contains("/b/") && p.contains("month=07")).count()
        );
        assertThat(
            "leftover 0 skips the later glob instead of listing its prefix",
            shared.childListedPrefixes,
            not(hasItem("s3://bucket/b/"))
        );
    }

    private static List<StorageEntry> twoAccountMonthTree() {
        List<StorageEntry> tree = new ArrayList<>();
        for (String account : List.of("a", "b")) {
            for (int y = 2020; y <= 2024; y++) {
                for (int m = 1; m <= 12; m++) {
                    tree.add(entry(String.format(Locale.ROOT, "s3://bucket/%s/year=%d/month=%02d/f.parquet", account, y, m), 100));
                }
            }
        }
        return tree;
    }

    // -- Parallel prefix fan-out --

    /**
     * A wide Hive-shaped tree with a file directly under the root and one directly under each year= folder,
     * so the fan-out must handle files at intermediate levels as well as deep files.
     */
    private static List<StorageEntry> wideHiveTree(int years, int months, int filesPerMonth) {
        List<StorageEntry> entries = new ArrayList<>();
        entries.add(entry("s3://bucket/data/top.parquet", 50));
        for (int y = 0; y < years; y++) {
            String yearDir = "year=" + (2020 + y);
            entries.add(entry("s3://bucket/data/" + yearDir + "/mid.parquet", 50));
            for (int m = 1; m <= months; m++) {
                String monthDir = String.format(Locale.ROOT, "month=%02d", m);
                for (int f = 0; f < filesPerMonth; f++) {
                    entries.add(entry(String.format(Locale.ROOT, "s3://bucket/data/%s/%s/f%04d.parquet", yearDir, monthDir, f), 100));
                }
            }
        }
        return entries;
    }

    /**
     * The fan-out path and the serial flat-drain path must return the same file at every index.
     * One provider has {@code childrenUnsupported=true} so it falls back to the serial drain;
     * the other supports children and fans out. Both are called with concurrency=4.
     */
    public void testPrefixFanOutReturnsTheFlatListingEntryForEntry() throws Exception {
        List<StorageEntry> tree = wideHiveTree(12, 12, 8);
        TreeStubProvider serial = new TreeStubProvider(tree);
        serial.childrenUnsupported = true;

        TreeStubProvider fanOut = new TreeStubProvider(tree);

        @SuppressWarnings("RegexpMultiline")
        String pattern = "s3://bucket/data/**/*.parquet";
        FileList serialResult = expandSync(
            pattern,
            serial,
            null,
            HIVE_ON,
            Integer.MAX_VALUE,
            Integer.MAX_VALUE,
            Integer.MAX_VALUE,
            Integer.MAX_VALUE,
            4,
            () -> false
        );
        FileList fanOutResult = expandSync(
            pattern,
            fanOut,
            null,
            HIVE_ON,
            Integer.MAX_VALUE,
            Integer.MAX_VALUE,
            Integer.MAX_VALUE,
            Integer.MAX_VALUE,
            4,
            () -> false
        );

        assertEquals("file counts must match", serialResult.fileCount(), fanOutResult.fileCount());
        for (int i = 0; i < serialResult.fileCount(); i++) {
            assertEquals("path at index " + i, serialResult.path(i), fanOutResult.path(i));
            assertEquals("size at index " + i, serialResult.size(i), fanOutResult.size(i));
            assertEquals("lastModifiedMillis at index " + i, serialResult.lastModifiedMillis(i), fanOutResult.lastModifiedMillis(i));
        }
        assertThat("fan-out must drain more than one prefix", fanOut.listedPrefixes.size(), greaterThan(1));
    }

    /**
     * The fan-out must not spend a request on a folder the pattern cannot match.
     * <p>
     * One slot is one {@code listObjects}, and the slot list was built from every directory under the pattern
     * prefix. Because {@code patternPrefix} cuts at the last {@code /} before the first metacharacter, a selective
     * glob roots at the parent of every sibling partition the dataset has, so the enumeration cost was a property
     * of the dataset rather than of the query: twelve years listed to answer about one.
     * <p>
     * Pinned as the exact set of prefixes, so a failure names the folders that were read.
     */
    public void testFanOutDoesNotListAFolderTheGlobCannotMatch() throws Exception {
        // The wildcard sits INSIDE a segment, so patternPrefix cuts above every date folder and the slot list is
        // built from all of them. A pattern whose own prefix is the matched folder would not discriminate: every
        // child then satisfies the rest of it and the filter is never asked to exclude anything, so the test would
        // pass with the filter deleted.
        List<StorageEntry> entries = new ArrayList<>();
        for (int d = 0; d < 1200; d++) {
            entries.add(entry(String.format(Locale.ROOT, "s3://bucket/data/date=2023-%06d/part.parquet", d), 100));
        }
        for (int d = 1; d <= 9; d++) {
            entries.add(entry(String.format(Locale.ROOT, "s3://bucket/data/date=2024-01-%02d/part.parquet", d), 100));
        }
        TreeStubProvider provider = new TreeStubProvider(entries);

        @SuppressWarnings("RegexpMultiline")
        String pattern = "s3://bucket/data/date=2024-01-0*/*.parquet";
        FileList result = expandSync(
            pattern,
            provider,
            null,
            HIVE_ON,
            Integer.MAX_VALUE,
            Integer.MAX_VALUE,
            Integer.MAX_VALUE,
            Integer.MAX_VALUE,
            4,
            () -> false
        );

        assertEquals(9, result.fileCount());
        // The count is the assertion: one listObjects per slot, so slots must follow the matching set. Without the
        // filter this is 1209.
        // The set, so a failure prints the folders that were read rather than only how many. A count would be
        // satisfied by nine listings of one folder, and would not name the 1200 when it regressed.
        Set<String> expected = new LinkedHashSet<>();
        for (int d = 1; d <= 9; d++) {
            expected.add(String.format(Locale.ROOT, "s3://bucket/data/date=2024-01-%02d/", d));
        }
        assertEquals(
            "one listing per matching folder and none for the 1200 it cannot match",
            expected,
            Set.copyOf(provider.listedPrefixes)
        );
        assertEquals("and none of them listed twice", 9, provider.listedPrefixes.size());
    }

    /**
     * Pruning survives a provider that reports a child directory with the separator still on it.
     * <p>
     * Every provider in this repo removes it — S3, GCS and Azure each strip the common prefix's trailing separator
     * before building the path, and the local one builds from a {@code Path} that never carries one — so this
     * spelling is one the interface permits and none of them currently returns. It is pinned because the
     * consequence is not a wasted request: the separator becomes a trailing empty segment, no pattern segment
     * matches it, and every directory is excluded, so the answer would be no files at all.
     */
    public void testFanOutPrunesWhenTheProviderKeepsTheDirectorySeparator() throws Exception {
        List<StorageEntry> entries = new ArrayList<>();
        // Twenty is enough: the property is that a sibling the pattern excludes keeps no slot, and the 1200-folder
        // fixture above already pins that the cost does not follow the dataset.
        for (int d = 0; d < 20; d++) {
            entries.add(entry(String.format(Locale.ROOT, "s3://bucket/data/date=2023-%06d/part.parquet", d), 100));
        }
        for (int d = 1; d <= 9; d++) {
            entries.add(entry(String.format(Locale.ROOT, "s3://bucket/data/date=2024-01-%02d/part.parquet", d), 100));
        }
        TreeStubProvider provider = new TreeStubProvider(entries);
        provider.trailingSlashDirectories = true;

        @SuppressWarnings("RegexpMultiline")
        String pattern = "s3://bucket/data/date=2024-01-0*/*.parquet";
        FileList result = expandSync(
            pattern,
            provider,
            null,
            HIVE_ON,
            Integer.MAX_VALUE,
            Integer.MAX_VALUE,
            Integer.MAX_VALUE,
            Integer.MAX_VALUE,
            4,
            () -> false
        );

        assertEquals("the separator must not cost the listing its files", 9, result.fileCount());
        Set<String> expected = new LinkedHashSet<>();
        for (int d = 1; d <= 9; d++) {
            expected.add(String.format(Locale.ROOT, "s3://bucket/data/date=2024-01-%02d/", d));
        }
        assertEquals("and the twenty the pattern excludes keep no slot", expected, Set.copyOf(provider.listedPrefixes));
    }

    /**
     * A bound is not reached by keys the glob cannot match, and a listing that drained its prefix without reaching
     * it is not truncated.
     * <p>
     * Both halves are the same defect seen from the two sides that matter. The count: a bound spent on non-matching
     * keys returns fewer matches than the dataset holds, or none. The flag: {@code isTruncated()} decides whether
     * an empty result can be believed and whether the listing may be cached, so a complete listing reporting itself
     * as a prefix forfeits both. The fixture makes the two populations differ by construction — one matching file
     * among eight hundred keys under the same prefix, with a bound far below the key count and far above the match
     * count.
     */
    public void testABoundCountsMatchesSoAFullDrainIsNotTruncated() throws Exception {
        List<StorageEntry> entries = new ArrayList<>();
        for (int y = 0; y < 8; y++) {
            for (int f = 0; f < 100; f++) {
                entries.add(entry(String.format(Locale.ROOT, "s3://bucket/data/year=%04d/f%04d.csv", 2016 + y, f), 100));
            }
        }
        entries.add(entry("s3://bucket/data/year=2024/only.parquet", 100));
        TreeStubProvider provider = new TreeStubProvider(entries);

        @SuppressWarnings("RegexpMultiline")
        String pattern = "s3://bucket/data/**/*.parquet";
        FileList result = expandSync(
            pattern,
            provider,
            null,
            HIVE_ON,
            Integer.MAX_VALUE,
            Integer.MAX_VALUE,
            Integer.MAX_VALUE,
            10,
            1,
            () -> false
        );

        assertEquals("the one matching file, found past 800 keys the bound must not have counted", 1, result.fileCount());
        assertEquals("s3://bucket/data/year=2024/only.parquet", result.path(0).toString());
        assertFalse("a drain that exhausted its prefix below the bound is the whole pattern, not a prefix of it", result.isTruncated());
        // A bound counting keys returns empty-truncated here, which is "matched no files" for a dataset that
        // has one. One pass means the bounded listing itself answered.
        assertEquals("the bounded listing must answer in one pass", 1, provider.listedPrefixes.size());
    }

    /**
     * Verifies that the fan-out drains each derived prefix independently (sequentially). Each prefix issues its
     * own {@code listObjects} call; the total across all prefixes is greater than one.
     */
    public void testPrefixDrainsAreIndependent() throws Exception {
        AtomicInteger listObjectsCalls = new AtomicInteger();
        TreeStubProvider counting = new TreeStubProvider(wideHiveTree(12, 12, 8)) {
            @Override
            public StorageIterator listObjects(StoragePath prefix, boolean recursive) throws IOException {
                listObjectsCalls.incrementAndGet();
                return super.listObjects(prefix, recursive);
            }
        };

        @SuppressWarnings("RegexpMultiline")
        String pattern = "s3://bucket/data/**/*.parquet";
        expandSync(
            pattern,
            counting,
            null,
            HIVE_ON,
            Integer.MAX_VALUE,
            Integer.MAX_VALUE,
            Integer.MAX_VALUE,
            Integer.MAX_VALUE,
            4,
            () -> false
        );
        assertThat("fan-out must issue more than one listObjects call", listObjectsCalls.get(), greaterThan(1));
    }

    /**
     * The {@code max_listed_objects} cap must be checked across the fan-out as a whole: a per-worker cap
     * allows width W to collectively visit W times the limit before any check fires.
     */
    public void testListedObjectsCapAbortsAcrossConcurrentPrefixes() throws Exception {
        @SuppressWarnings("RegexpMultiline")
        String pattern = "s3://bucket/data/**/*.parquet";
        AtomicInteger totalPulled = new AtomicInteger();
        TreeStubProvider counting = new TreeStubProvider(wideHiveTree(12, 12, 8)) {
            @Override
            public StorageIterator listObjects(StoragePath prefix, boolean recursive) throws IOException {
                StorageIterator delegate = super.listObjects(prefix, recursive);
                return new StorageIterator() {
                    @Override
                    public boolean hasNext() {
                        return delegate.hasNext();
                    }

                    @Override
                    public StorageEntry next() {
                        totalPulled.incrementAndGet();
                        return delegate.next();
                    }

                    @Override
                    public void close() throws IOException {
                        delegate.close();
                    }
                };
            }
        };

        var e = expectThrows(
            IllegalArgumentException.class,
            () -> expandSync(pattern, counting, null, HIVE_ON, Integer.MAX_VALUE, Integer.MAX_VALUE, 100, Integer.MAX_VALUE, 4, () -> false)
        );
        assertThat(e.getMessage(), containsString("esql.external.max_listed_objects"));
        assertThat("cap must fire across workers, not per-worker", totalPulled.get(), lessThan(300));
    }

    /**
     * The {@code max_discovered_files} cap must be checked across the fan-out as a whole: a per-worker cap
     * allows width W to collectively keep W times the limit before any check fires.
     */
    public void testDiscoveredFilesCapAbortsAcrossConcurrentPrefixes() throws Exception {
        @SuppressWarnings("RegexpMultiline")
        String pattern = "s3://bucket/data/**/*.parquet";
        AtomicInteger totalPulled = new AtomicInteger();
        TreeStubProvider counting = new TreeStubProvider(wideHiveTree(12, 12, 8)) {
            @Override
            public StorageIterator listObjects(StoragePath prefix, boolean recursive) throws IOException {
                StorageIterator delegate = super.listObjects(prefix, recursive);
                return new StorageIterator() {
                    @Override
                    public boolean hasNext() {
                        return delegate.hasNext();
                    }

                    @Override
                    public StorageEntry next() {
                        totalPulled.incrementAndGet();
                        return delegate.next();
                    }

                    @Override
                    public void close() throws IOException {
                        delegate.close();
                    }
                };
            }
        };

        var e = expectThrows(
            IllegalArgumentException.class,
            () -> expandSync(pattern, counting, null, HIVE_ON, 10, Integer.MAX_VALUE, Integer.MAX_VALUE, Integer.MAX_VALUE, 4, () -> false)
        );
        assertThat(e.getMessage(), containsString("esql.external.max_discovered_files"));
        assertThat("cap must fire across workers, not per-worker", totalPulled.get(), lessThan(40));
    }

    /**
     * A cancel that lands after every folder drain was submitted, but before any of them runs, must fail the listing
     * as cancelled. The drains skip their work, so without recording the cancellation the merge would read the empty
     * slots as "matched no files".
     */
    public void testCancelWhileEveryFolderDrainIsInFlightFailsAsCancelled() {
        TreeStubProvider provider = new TreeStubProvider(wideHiveTree(4, 2, 2));
        AtomicBoolean cancelled = new AtomicBoolean();
        List<Runnable> submitted = new ArrayList<>();
        PlainActionFuture<FileList> future = new PlainActionFuture<>();

        @SuppressWarnings("RegexpMultiline")
        String pattern = "s3://bucket/data/**/*.parquet";
        // Concurrency above the folder count: all four drains are submitted (and none has run) before the cancel.
        GlobExpander.expandAsync(
            pattern,
            provider,
            null,
            HIVE_ON,
            MAX,
            MAX,
            MAX,
            ListingExtents.UNBOUNDED,
            PlanningMemory.NONE,
            16,
            cancelled::get,
            submitted::add,
            future
        );
        assertEquals("one drain per year= folder", 4, submitted.size());
        assertFalse(future.isDone());

        cancelled.set(true);
        submitted.forEach(Runnable::run);

        expectThrows(TaskCancelledException.class, future::actionGet);
    }

    private static void burnCpu(long nanos) {
        long start = ThreadCpuTimer.currentNanos();
        while (ThreadCpuTimer.elapsedNanos(start) < nanos) {
            Thread.onSpinWait();
        }
    }

    /**
     * A concurrency above the folder count never exhausts the permits, so no release dispatches a continuation onto the
     * fan-out executor, whose threads a test may hold.
     */
    private static void expandTwoFolders(TreeStubProvider provider, Executor fanOutExecutor, ActionListener<FileList> listener) {
        @SuppressWarnings("RegexpMultiline")
        String pattern = "s3://bucket/data/**/*.parquet";
        GlobExpander.expandAsync(
            pattern,
            provider,
            null,
            HIVE_ON,
            MAX,
            MAX,
            MAX,
            ListingExtents.UNBOUNDED,
            PlanningMemory.NONE,
            16,
            () -> false,
            fanOutExecutor,
            listener
        );
    }

    /**
     * The calling thread lists the slots, dispatches the drains and only then unwinds out of its planning CPU
     * measurement, so the listing can complete and planning finish first. The slot listing CPU must be committed
     * before the drains are dispatched, or it is dropped from the frozen total. The drains run unmetered, so the
     * total is the calling thread's alone.
     */
    public void testFanOutCommitsSlotListingPlanningCpuBeforeDispatchingDrains() throws Exception {
        assumeTrue("thread CPU time unsupported", ThreadCpuTimer.currentNanos() >= 0);
        long burnNanos = TimeUnit.MILLISECONDS.toNanos(50);
        PlanningCpuTracker tracker = new PlanningCpuTracker();
        CountDownLatch finished = new CountDownLatch(1);
        TreeStubProvider provider = new TreeStubProvider(
            List.of(entry("s3://bucket/data/d1/a.parquet", 10), entry("s3://bucket/data/d2/b.parquet", 10))
        ) {
            @Override
            public StorageChildren listChildren(StoragePath prefix, int limit) {
                burnCpu(burnNanos);
                return super.listChildren(prefix, limit);
            }
        };
        ExecutorService pool = Executors.newFixedThreadPool(2);
        PlainActionFuture<FileList> future = new PlainActionFuture<>();
        Thread caller = new Thread(() -> tracker.meteredCpu(() -> {
            expandTwoFolders(provider, pool::execute, future);
            // Holds the measurement open, as a slow unwind would, until planning has finished.
            safeAwait(finished);
        }));
        caller.start();
        try {
            assertEquals(2, future.actionGet(30, TimeUnit.SECONDS).fileCount());
            assertThat(tracker.finish(), greaterThanOrEqualTo(burnNanos));
        } finally {
            finished.countDown();
            caller.join();
            terminate(pool);
        }
    }

    /**
     * A folder drain releases its permit while its planning CPU measurement is still open, so the listing can complete
     * and planning finish before that measurement settles. Each drain's listing CPU must be committed before the
     * release, or it is dropped from the frozen total.
     */
    public void testFolderDrainCommitsPlanningCpuBeforeReleasingItsPermit() {
        assumeTrue("thread CPU time unsupported", ThreadCpuTimer.currentNanos() >= 0);
        long burnNanos = TimeUnit.MILLISECONDS.toNanos(50);
        PlanningCpuTracker tracker = new PlanningCpuTracker();
        CountDownLatch finished = new CountDownLatch(1);
        TreeStubProvider provider = new TreeStubProvider(
            List.of(entry("s3://bucket/data/d1/a.parquet", 10), entry("s3://bucket/data/d2/b.parquet", 10))
        ) {
            @Override
            public StorageIterator listObjects(StoragePath prefix, boolean recursive) throws IOException {
                burnCpu(burnNanos);
                return super.listObjects(prefix, recursive);
            }
        };
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            PlainActionFuture<FileList> future = new PlainActionFuture<>();
            expandTwoFolders(provider, command -> pool.execute(() -> tracker.meteredCpu(() -> {
                command.run();
                // Holds the measurement open past the permit release, as a slow unwind would, until planning has finished.
                safeAwait(finished);
            })), future);
            assertEquals(2, future.actionGet(30, TimeUnit.SECONDS).fileCount());
            assertThat(tracker.finish(), greaterThanOrEqualTo(2 * burnNanos));
        } finally {
            finished.countDown();
            terminate(pool);
        }
    }

    /**
     * A root-level file is matched inline on the calling thread, and a drain can complete the listing and finish planning
     * before that thread's measurement settles. Here the file comes before two folders and two slots run at a time, so
     * the slot loop on the calling thread usually ends when the permits run out after the second folder dispatch: the
     * file's planning CPU must be committed by then, or it is dropped from the frozen total.
     */
    public void testFileSlotBeforeFoldersCommitsPlanningCpuBeforeTheLoopEnds() {
        assertFileSlotPlanningCpuCommitted(
            2,
            List.of(
                entry("s3://bucket/data/c.parquet", 10),
                entry("s3://bucket/data/d1/a.parquet", 10),
                entry("s3://bucket/data/d2/b.parquet", 10)
            )
        );
    }

    /**
     * As {@link #testFileSlotBeforeFoldersCommitsPlanningCpuBeforeTheLoopEnds}, but the file comes after the folders, so
     * the slot loop ends when the slots run out.
     */
    public void testFileSlotAfterFoldersCommitsPlanningCpuBeforeTheLoopEnds() {
        assertFileSlotPlanningCpuCommitted(
            16,
            List.of(
                entry("s3://bucket/data/d1/a.parquet", 10),
                entry("s3://bucket/data/d2/b.parquet", 10),
                entry("s3://bucket/data/e.parquet", 10)
            )
        );
    }

    private void assertFileSlotPlanningCpuCommitted(int concurrency, List<StorageEntry> entries) {
        assumeTrue("thread CPU time unsupported", ThreadCpuTimer.currentNanos() >= 0);
        long burnNanos = TimeUnit.MILLISECONDS.toNanos(50);
        PlanningCpuTracker tracker = new PlanningCpuTracker();
        CountDownLatch finished = new CountDownLatch(1);
        TreeStubProvider provider = new TreeStubProvider(entries);
        AtomicReference<Thread> callerThread = new AtomicReference<>();
        AtomicInteger callerReserves = new AtomicInteger();
        AtomicLong committedBeforeBurn = new AtomicLong();
        // Building the slots reserves nothing, so the calling thread's first reserve is the file slot's.
        PlanningMemory memory = bytes -> {
            if (Thread.currentThread() == callerThread.get() && callerReserves.getAndIncrement() == 0) {
                committedBeforeBurn.set(tracker.cpuNanos());
                burnCpu(burnNanos);
            }
        };
        @SuppressWarnings("RegexpMultiline")
        String pattern = "s3://bucket/data/**/*.parquet";
        ExecutorService pool = Executors.newFixedThreadPool(2);
        PlainActionFuture<FileList> future = new PlainActionFuture<>();
        Thread caller = new Thread(() -> tracker.meteredCpu(() -> {
            GlobExpander.expandAsync(
                pattern,
                provider,
                null,
                HIVE_ON,
                MAX,
                MAX,
                MAX,
                ListingExtents.UNBOUNDED,
                memory,
                concurrency,
                () -> false,
                pool::execute,
                future
            );
            // Holds the measurement open, as a slow unwind would, until planning has finished.
            safeAwait(finished);
        }));
        callerThread.set(caller);
        caller.start();
        try {
            assertEquals(3, future.actionGet(30, TimeUnit.SECONDS).fileCount());
            assertThat("the file slot must be matched on the calling thread", callerReserves.get(), greaterThan(0));
            assertThat(tracker.finish() - committedBeforeBurn.get(), greaterThanOrEqualTo(burnNanos));
        } finally {
            finished.countDown();
            safeJoin(caller);
            terminate(pool);
        }
    }

    /**
     * The folder drain applies no partition value filter, so a glob with an active filter must keep the flat listing:
     * fanning out would keep every {@code year=} the query excludes.
     */
    public void testPartitionValueFilterKeepsTheFlatListingInsteadOfFanningOut() throws Exception {
        List<StorageEntry> tree = wideHiveTree(4, 2, 2);
        var hints = List.of(hint("year", PartitionFilterHintExtractor.Operator.EQUALS, 2021));
        String pattern = "s3://bucket/data/year=*/*/*.parquet";

        TreeStubProvider serial = new TreeStubProvider(tree);
        serial.childrenUnsupported = true;
        FileList expected = expandSync(pattern, serial, hints, HIVE_ON, MAX, MAX, MAX, MAX, 4, () -> false);

        TreeStubProvider provider = new TreeStubProvider(tree);
        FileList actual = expandSync(pattern, provider, hints, HIVE_ON, MAX, MAX, MAX, MAX, 4, () -> false);

        assertFalse(paths(actual).isEmpty());
        assertTrue("only year=2021 may survive", paths(actual).stream().allMatch(p -> p.contains("/year=2021/")));
        assertEquals(paths(expected), paths(actual));
    }

    /** With no subfolder the slots built to probe the prefix are the whole listing: the prefix is not listed again. */
    public void testFilesOnlyPrefixReusesTheProbedSlotsWithoutAFlatList() throws Exception {
        TreeStubProvider provider = new TreeStubProvider(
            List.of(entry("s3://bucket/data/a.parquet", 10), entry("s3://bucket/data/b.parquet", 10), entry("s3://bucket/data/c.csv", 10))
        );

        @SuppressWarnings("RegexpMultiline")
        String pattern = "s3://bucket/data/**/*.parquet";
        FileList result = expandSync(pattern, provider, null, HIVE_ON, MAX, MAX, MAX, MAX, 4, () -> false);

        assertEquals(List.of("s3://bucket/data/a.parquet", "s3://bucket/data/b.parquet"), paths(result));
        assertEquals("no flat LIST of the prefix", List.of(), provider.listedPrefixes);
    }

    /** Files that sort before, between and after the folders keep their key-order position without any sort of entries. */
    public void testFilesBesideFoldersKeepKeyOrder() throws Exception {
        List<StorageEntry> tree = List.of(
            entry("s3://bucket/data/a.parquet", 10),
            entry("s3://bucket/data/b/x.parquet", 10),
            entry("s3://bucket/data/b/y.parquet", 10),
            entry("s3://bucket/data/c.parquet", 10),
            entry("s3://bucket/data/d/z.parquet", 10),
            entry("s3://bucket/data/e.parquet", 10)
        );
        TreeStubProvider serial = new TreeStubProvider(tree);
        serial.childrenUnsupported = true;
        TreeStubProvider fanOut = new TreeStubProvider(tree);

        @SuppressWarnings("RegexpMultiline")
        String pattern = "s3://bucket/data/**/*.parquet";
        FileList expected = expandSync(pattern, serial, null, HIVE_ON, MAX, MAX, MAX, MAX, 4, () -> false);
        FileList actual = expandSync(pattern, fanOut, null, HIVE_ON, MAX, MAX, MAX, MAX, 4, () -> false);

        assertEquals(6, actual.fileCount());
        assertEquals(paths(expected), paths(actual));
        assertEquals("one drain per folder", 2, fanOut.listedPrefixes.size());
    }

    /** The fan-out reserves planning memory for exactly the entries it retains, as the flat listing does. */
    public void testFanOutReservesPlanningMemoryForEveryRetainedEntry() throws Exception {
        AtomicLong reserved = new AtomicLong();
        TreeStubProvider provider = new TreeStubProvider(wideHiveTree(4, 2, 2));

        @SuppressWarnings("RegexpMultiline")
        String pattern = "s3://bucket/data/**/*.parquet";
        FileList result = expandSync(pattern, provider, null, HIVE_ON, MAX, MAX, MAX, MAX, 4, () -> false, reserved::addAndGet);

        assertThat("fan-out must have drained more than one prefix", provider.listedPrefixes.size(), greaterThan(1));
        assertEquals((long) result.fileCount() * FileList.LISTING_BYTES_PER_ENTRY, reserved.get());
    }

    /**
     * Lists {@code pattern} through the synchronous {@link GlobExpander#expand} and through the async fan-out and
     * asserts they agree on everything a caller can observe: the files in order, the warnings, and the truncation flag.
     * Returns the provider the async listing ran on, so a test can also say whether it fanned out.
     */
    private TreeStubProvider assertAsyncMatchesSync(
        String pattern,
        List<StorageEntry> tree,
        @Nullable List<PartitionFilterHintExtractor.PartitionFilterHint> hints,
        int listingBound
    ) throws Exception {
        ListingExtents extents = listingBound == MAX ? ListingExtents.UNBOUNDED : new ListingExtents(listingBound);
        FileList sync = GlobExpander.expand(
            pattern,
            new TreeStubProvider(tree),
            hints,
            HIVE_ON,
            MAX,
            MAX,
            MAX,
            extents,
            PlanningMemory.NONE,
            () -> false
        );
        TreeStubProvider asyncProvider = new TreeStubProvider(tree);
        FileList async = expandSync(pattern, asyncProvider, hints, HIVE_ON, MAX, MAX, MAX, listingBound, 4, () -> false);

        assertEquals("files", paths(sync), paths(async));
        assertEquals("warnings", sync.listingWarnings(), async.listingWarnings());
        assertEquals("truncated", sync.isTruncated(), async.isTruncated());
        return asyncProvider;
    }

    /** The glob rewrite spells {@code month == 7} as {@code month=7}; the folders are {@code month=07}. */
    public void testAsyncRetryAfterAMissedRewriteKeepsThePartitionHints() throws Exception {
        List<StorageEntry> tree = new ArrayList<>();
        for (int year = 2023; year <= 2024; year++) {
            for (int month = 6; month <= 8; month++) {
                for (int f = 0; f < 2; f++) {
                    tree.add(entry(String.format(Locale.ROOT, "s3://bucket/data/year=%d/month=%02d/f%d.parquet", year, month, f), 10));
                }
            }
        }
        var hints = List.of(hint("month", PartitionFilterHintExtractor.Operator.EQUALS, 7));

        TreeStubProvider provider = assertAsyncMatchesSync("s3://bucket/data/year=*/month=*/*.parquet", tree, hints, MAX);

        FileList result = expandSync(
            "s3://bucket/data/year=*/month=*/*.parquet",
            provider,
            hints,
            HIVE_ON,
            MAX,
            MAX,
            MAX,
            MAX,
            4,
            () -> false
        );
        assertEquals("only month=07 survives, in both years", 4, result.fileCount());
    }

    /**
     * A bound must not be spent on litter, on either path. {@code _a.parquet} matches the glob and is then dropped
     * by the name filter, so it is not one of the files the bound counts: the drain walks past it and stops at the
     * first file it keeps. This used to return two files, because the one key the bound allowed was the excluded
     * one, the page came back empty, and an empty page could not be told from an empty dataset — so the whole glob
     * was listed again. The answer no longer depends on how much litter sits in front of the data.
     */
    public void testABoundIsNotSpentOnLitter() throws Exception {
        List<StorageEntry> tree = List.of(
            entry("s3://bucket/data/_a.parquet", 10),
            entry("s3://bucket/data/b/x.parquet", 10),
            entry("s3://bucket/data/c/y.parquet", 10)
        );

        @SuppressWarnings("RegexpMultiline")
        String pattern = "s3://bucket/data/**/*.parquet";
        TreeStubProvider provider = assertAsyncMatchesSync(pattern, tree, null, 1);
        FileList result = expandSync(pattern, provider, null, HIVE_ON, MAX, MAX, MAX, 1, 4, () -> false);
        assertEquals("the first file the bound counts, not an empty listing", 1, result.fileCount());
        assertEquals("s3://bucket/data/b/x.parquet", result.path(0).toString());
        assertTrue("one of the two matching files, so the listing is a prefix of the dataset", result.isTruncated());
    }

    /**
     * Excluded names are reported on a listing only when nothing else is in it; with files present the flat listing
     * logs the notice and carries none, and the fan-out must not add one.
     */
    public void testFanOutCarriesNoExclusionNoticeWhenFilesRemain() throws Exception {
        List<StorageEntry> tree = new ArrayList<>(wideHiveTree(3, 2, 2));
        tree.add(entry("s3://bucket/data/year=2020/_marker.parquet", 10));
        tree.add(entry("s3://bucket/data/year=2021/month=01/_marker.parquet", 10));

        @SuppressWarnings("RegexpMultiline")
        String pattern = "s3://bucket/data/**/*.parquet";
        TreeStubProvider provider = assertAsyncMatchesSync(pattern, tree, null, MAX);

        assertThat("the fan-out must have drained more than one prefix", provider.listedPrefixes.size(), greaterThan(1));
        FileList result = expandSync(pattern, provider, null, HIVE_ON, MAX, MAX, MAX, MAX, 4, () -> false);
        assertEquals(List.of(), result.listingWarnings());
    }

    /**
     * Folder post-filters (closed ranges) apply to the fan-out's listing as they do to the flat one. The glob has no
     * bare {@code *} level and no {@code key=} segment, so no value filter keeps it off the fan-out.
     */
    public void testFanOutAppliesClosedRangeFolderFilters() throws Exception {
        List<StorageEntry> tree = wideHiveTree(6, 2, 2);
        var hints = List.of(
            hint("year", PartitionFilterHintExtractor.Operator.GREATER_THAN_OR_EQUAL, 2022),
            hint("year", PartitionFilterHintExtractor.Operator.LESS_THAN_OR_EQUAL, 2023)
        );

        TreeStubProvider provider = assertAsyncMatchesSync("s3://bucket/data/y*/m*/*.parquet", tree, hints, MAX);

        assertThat("the fan-out must have drained more than one prefix", provider.listedPrefixes.size(), greaterThan(1));
        FileList result = expandSync("s3://bucket/data/y*/m*/*.parquet", provider, hints, HIVE_ON, MAX, MAX, MAX, MAX, 4, () -> false);
        assertThat(result.fileCount(), greaterThan(0));
        assertTrue(paths(result).stream().allMatch(p -> p.contains("/year=2022/") || p.contains("/year=2023/")));
    }

    /**
     * The folder drain applies no partition value filter, so a hinted bare {@code *} glob keeps the flat listing. An
     * unhinted one still fans out.
     */
    public void testBareStarValueFilterKeepsTheFlatListingInsteadOfFanningOut() throws Exception {
        List<StorageEntry> tree = wideHiveTree(4, 2, 2);
        var hints = List.of(hint("month", PartitionFilterHintExtractor.Operator.EQUALS, 2));

        TreeStubProvider hinted = assertAsyncMatchesSync(BARE_STAR_GLOB, tree, hints, MAX);
        assertEquals(List.of("s3://bucket/data/"), hinted.listedPrefixes);
        FileList result = expandSync(BARE_STAR_GLOB, hinted, hints, HIVE_ON, MAX, MAX, MAX, MAX, 4, () -> false);
        assertEquals(8, result.fileCount());
        assertTrue("only month=02 may survive", paths(result).stream().allMatch(p -> p.contains("/month=02/")));

        TreeStubProvider unhinted = assertAsyncMatchesSync(BARE_STAR_GLOB, tree, null, MAX);
        assertThat("an unhinted glob still fans out", unhinted.listedPrefixes.size(), greaterThan(1));
    }

    /**
     * The fan-out's drains do not apply the folder post-filter, so they must not hold the files it drops against
     * {@code max_discovered_files}: twenty-four files match the glob, eight are in range, and a cap of eight is
     * enough. A cap of seven still fails, on the files the listing keeps. So does a range on a column no folder
     * binds: it drops nothing, every match counts, and the cap fires in the drains rather than after them.
     */
    public void testFanOutDoesNotCountClosedRangeRejectsTowardTheDiscoveryCap() throws Exception {
        List<StorageEntry> tree = wideHiveTree(6, 2, 2);
        var hints = List.of(
            hint("year", PartitionFilterHintExtractor.Operator.GREATER_THAN_OR_EQUAL, 2022),
            hint("year", PartitionFilterHintExtractor.Operator.LESS_THAN_OR_EQUAL, 2023)
        );

        TreeStubProvider provider = new TreeStubProvider(tree);
        FileList result = expandSync("s3://bucket/data/y*/m*/*.parquet", provider, hints, HIVE_ON, 8, MAX, MAX, MAX, 4, () -> false);
        assertThat("the fan-out must have drained more than one prefix", provider.listedPrefixes.size(), greaterThan(1));
        assertEquals(8, result.fileCount());
        assertTrue(paths(result).stream().allMatch(p -> p.contains("/year=2022/") || p.contains("/year=2023/")));

        expectThrows(
            DiscoveredFilesLimitException.class,
            () -> expandSync(
                "s3://bucket/data/y*/m*/*.parquet",
                new TreeStubProvider(tree),
                hints,
                HIVE_ON,
                7,
                MAX,
                MAX,
                MAX,
                4,
                () -> false
            )
        );

        var dataColumnHints = List.of(
            hint("status", PartitionFilterHintExtractor.Operator.GREATER_THAN_OR_EQUAL, 200),
            hint("status", PartitionFilterHintExtractor.Operator.LESS_THAN_OR_EQUAL, 299)
        );
        DiscoveredFilesLimitException atTheCap = expectThrows(
            DiscoveredFilesLimitException.class,
            () -> expandSync(
                "s3://bucket/data/y*/m*/*.parquet",
                new TreeStubProvider(tree),
                dataColumnHints,
                HIVE_ON,
                8,
                MAX,
                MAX,
                MAX,
                4,
                () -> false
            )
        );
        assertThat("fails at the first file over the cap, not once all twenty-four are held", atTheCap.getMessage(), containsString("(9,"));
    }

    /**
     * File slots do not count closed-range rejects toward {@code max_discovered_files} either: a lone folder is
     * tunnelled through and its files become the slots, with no drain. Both are out of range, so a cap of one holds
     * and one schema anchor is kept.
     */
    public void testFanOutFileSlotsDoNotCountClosedRangeRejectsTowardTheDiscoveryCap() throws Exception {
        List<StorageEntry> tree = List.of(
            entry("s3://bucket/data/year=2020/a.parquet", 100),
            entry("s3://bucket/data/year=2020/b.parquet", 100)
        );
        var hints = List.of(
            hint("year", PartitionFilterHintExtractor.Operator.GREATER_THAN_OR_EQUAL, 2022),
            hint("year", PartitionFilterHintExtractor.Operator.LESS_THAN_OR_EQUAL, 2023)
        );

        TreeStubProvider provider = new TreeStubProvider(tree);
        FileList result = expandSync("s3://bucket/data/y*/*.parquet", provider, hints, HIVE_ON, 1, MAX, MAX, MAX, 4, () -> false);
        assertEquals("the file slots are the whole listing, so nothing is drained", List.of(), provider.listedPrefixes);
        assertEquals(1, result.fileCount());
        assertTrue(result.isInferenceAnchor());
    }

    /** {@code _file.modified} literals are parsed once into epoch millis before any file is tested, on the fan-out too. */
    public void testFanOutResolvesFileModifiedHints() throws Exception {
        Instant old = Instant.parse("2020-01-01T00:00:00Z");
        Instant recent = Instant.parse("2024-06-01T00:00:00Z");
        List<StorageEntry> tree = new ArrayList<>();
        for (String dir : List.of("a", "b", "c")) {
            tree.add(new StorageEntry(StoragePath.of("s3://bucket/data/" + dir + "/old.parquet"), 10, old));
            tree.add(new StorageEntry(StoragePath.of("s3://bucket/data/" + dir + "/new.parquet"), 10, recent));
        }
        var hints = List.of(hint(FileMetadataColumns.MODIFIED, PartitionFilterHintExtractor.Operator.GREATER_THAN, "2022-01-01T00:00:00Z"));

        @SuppressWarnings("RegexpMultiline")
        String pattern = "s3://bucket/data/**/*.parquet";
        TreeStubProvider provider = assertAsyncMatchesSync(pattern, tree, hints, MAX);

        assertThat("the fan-out must have drained more than one prefix", provider.listedPrefixes.size(), greaterThan(1));
        FileList result = expandSync(pattern, provider, hints, HIVE_ON, MAX, MAX, MAX, MAX, 4, () -> false);
        assertEquals(
            List.of("s3://bucket/data/a/new.parquet", "s3://bucket/data/b/new.parquet", "s3://bucket/data/c/new.parquet"),
            paths(result)
        );
    }

    /**
     * Files beside a single folder are in key order with that folder's files, whichever side of it they sort on: the
     * probe tunnels through a lone folder and the files it saw on the way down must be merged, not put first.
     */
    public void testFilesAboveALoneFolderKeepKeyOrder() throws Exception {
        List<StorageEntry> tree = List.of(
            entry("s3://bucket/data/a.parquet", 10),
            entry("s3://bucket/data/m/x.parquet", 10),
            entry("s3://bucket/data/m/y.parquet", 10),
            entry("s3://bucket/data/z.parquet", 10)
        );

        @SuppressWarnings("RegexpMultiline")
        String pattern = "s3://bucket/data/**/*.parquet";
        TreeStubProvider provider = assertAsyncMatchesSync(pattern, tree, null, MAX);

        assertEquals("answered from the probe, with no flat LIST", List.of(), provider.listedPrefixes);
        assertEquals(
            List.of(
                "s3://bucket/data/a.parquet",
                "s3://bucket/data/m/x.parquet",
                "s3://bucket/data/m/y.parquet",
                "s3://bucket/data/z.parquet"
            ),
            paths(expandSync(pattern, provider, null, HIVE_ON, MAX, MAX, MAX, MAX, 4, () -> false))
        );
    }

    /** A glob that does not descend is one request for the prefix; probing its children first would only add to it. */
    public void testNonDescendingGlobIsNotProbedForFanOut() throws Exception {
        TreeStubProvider provider = new TreeStubProvider(wideHiveTree(4, 2, 2));

        FileList result = expandSync("s3://bucket/data/*.parquet", provider, null, HIVE_ON, MAX, MAX, MAX, MAX, 4, () -> false);

        assertEquals(List.of("s3://bucket/data/top.parquet"), paths(result));
        assertEquals("no listChildren probe", List.of(), provider.childListedPrefixes);
        assertEquals("one flat LIST", 1, provider.listedPrefixes.size());
    }

    public void testFanOutPushesLiteralNamePrefixAndExcludesDecoyKeys() throws Exception {
        List<StorageEntry> entries = List.of(
            entry("s3://bucket/data/2023/010.csv", 10),
            entry("s3://bucket/data/2023/019.csv", 10), // decoy: matches namePrefix "01", rejected by 01[0-1]*
            entry("s3://bucket/data/2023/020.csv", 10), // outside namePrefix "01"
            entry("s3://bucket/data/2024/011.csv", 10),
            entry("s3://bucket/data/2024/019.csv", 10), // decoy
            entry("s3://bucket/data/2024/999.csv", 10)  // outside namePrefix "01"
        );
        NamePrefixRecordingProvider serial = new NamePrefixRecordingProvider(entries);
        serial.childrenUnsupported = true;
        NamePrefixRecordingProvider fanOut = new NamePrefixRecordingProvider(entries);

        String pattern = "s3://bucket/data/*/01[0-1]*.csv";
        FileList serialResult = expandSync(pattern, serial, null, HIVE_ON, MAX, MAX, MAX, MAX, 4, () -> false);
        FileList fanOutResult = expandSync(pattern, fanOut, null, HIVE_ON, MAX, MAX, MAX, MAX, 4, () -> false);

        assertEquals(List.of("s3://bucket/data/2023/010.csv", "s3://bucket/data/2024/011.csv"), paths(serialResult));
        assertEquals(paths(serialResult), paths(fanOutResult));
        assertEquals(2, fanOut.recordedListCalls.size());
        for (ListCall call : fanOut.recordedListCalls) {
            assertEquals("01", call.namePrefix());
            assertTrue(call.recursive());
        }
        assertFalse("non-01 key must be excluded by provider namePrefix", fanOut.enumeratedFiles.contains("s3://bucket/data/2023/020.csv"));
        assertFalse("non-01 key must be excluded by provider namePrefix", fanOut.enumeratedFiles.contains("s3://bucket/data/2024/999.csv"));
        assertTrue(
            "decoy 019.csv passes namePrefix and is filtered by matcher",
            fanOut.enumeratedFiles.contains("s3://bucket/data/2023/019.csv")
        );
    }

    public void testFanOutTunnelThroughDepthAndNonPrefixedDirGuard() throws Exception {
        // 1. Single-child root tunnels through only_region/ -> dirDepth=2 -> literalPrefixAtDepth(2) == "01".
        List<StorageEntry> tunneledEntries = List.of(
            entry("s3://bucket/data/only_region/sub_a/01a.csv", 10),
            entry("s3://bucket/data/only_region/sub_a/99a.csv", 10),
            entry("s3://bucket/data/only_region/sub_b/01b.csv", 10),
            entry("s3://bucket/data/only_region/sub_b/99b.csv", 10)
        );
        NamePrefixRecordingProvider tunneledProvider = new NamePrefixRecordingProvider(tunneledEntries);
        FileList tunneled = expandSync(
            "s3://bucket/data/*/sub_*/01*.csv",
            tunneledProvider,
            null,
            HIVE_ON,
            MAX,
            MAX,
            MAX,
            MAX,
            4,
            () -> false
        );
        assertEquals(List.of("s3://bucket/data/only_region/sub_a/01a.csv", "s3://bucket/data/only_region/sub_b/01b.csv"), paths(tunneled));
        assertEquals(2, tunneledProvider.recordedListCalls.size());
        for (ListCall call : tunneledProvider.recordedListCalls) {
            assertEquals("01", call.namePrefix());
        }
        assertFalse(tunneledProvider.enumeratedFiles.contains("s3://bucket/data/only_region/sub_a/99a.csv"));

        // 2. Non-prefixed child directories (shorter and longer than rootPrefixStr) fall back safely to namePrefix="".
        StorageProvider nonPrefixedDirsProvider = new TreeStubProvider(List.of()) {
            @Override
            public StorageChildren listChildren(StoragePath prefix, int limit) {
                return new StorageChildren(
                    List.of(),
                    List.of(StoragePath.of("s3://b/x"), StoragePath.of("s3://other-bucket/very/long/root/sub"))
                );
            }
        };
        List<GlobExpander.Slot> nonPrefixedSlots = GlobExpander.buildFanOutSlots(
            nonPrefixedDirsProvider,
            StoragePath.of("s3://bucket/very/long/root/"),
            "*/01*.csv",
            MAX,
            new AtomicInteger()
        );
        assertNotNull(nonPrefixedSlots);
        assertEquals(2, nonPrefixedSlots.size());
        for (GlobExpander.Slot slot : nonPrefixedSlots) {
            GlobExpander.Slot.Folder folder = (GlobExpander.Slot.Folder) slot;
            assertEquals("", folder.namePrefix());
        }

        List<StorageEntry> nonPrefixedEntries = List.of(entry("s3://b/x/01a.csv", 10), entry("s3://b/y/01b.csv", 10));
        NamePrefixRecordingProvider nonPrefixedExpand = new NamePrefixRecordingProvider(nonPrefixedEntries) {
            @Override
            public StorageChildren listChildren(StoragePath prefix, int limit) {
                return new StorageChildren(List.of(), List.of(StoragePath.of("s3://b/x"), StoragePath.of("s3://b/y")));
            }
        };
        String nonPrefixedPattern = "s3://bucket/very/long/root/**" + "/01*.csv";
        FileList nonPrefixedResult = expandSync(nonPrefixedPattern, nonPrefixedExpand, null, HIVE_ON, MAX, MAX, MAX, MAX, 4, () -> false);
        assertEquals(List.of("s3://b/x/01a.csv", "s3://b/y/01b.csv"), paths(nonPrefixedResult));
        assertEquals(2, nonPrefixedExpand.recordedListCalls.size());
        for (ListCall call : nonPrefixedExpand.recordedListCalls) {
            assertEquals("", call.namePrefix());
        }
    }

    public void testFanOutGlobstarFallbackAndPreGlobstarPrefixPushdown() throws Exception {
        List<StorageEntry> entries = List.of(
            entry("s3://bucket/data/2023/sub_a/nested/x.csv", 10),
            entry("s3://bucket/data/2023/other/nested/x.csv", 10),
            entry("s3://bucket/data/2024/sub_b/x.csv", 10),
            entry("s3://bucket/data/2024/other/x.csv", 10),
            entry("s3://bucket/data/2023/01a.csv", 10),
            entry("s3://bucket/data/2024/nested/01b.csv", 10)
        );

        // 1. Globstar at or before dirDepth -> namePrefix == ""
        for (String pattern : List.of("s3://bucket/data/**" + "/01*.csv", "s3://bucket/data/*/**" + "/01*.csv")) {
            NamePrefixRecordingProvider provider = new NamePrefixRecordingProvider(entries);
            FileList result = expandSync(pattern, provider, null, HIVE_ON, MAX, MAX, MAX, MAX, 4, () -> false);
            assertEquals(List.of("s3://bucket/data/2023/01a.csv", "s3://bucket/data/2024/nested/01b.csv"), paths(result));
            assertEquals(2, provider.recordedListCalls.size());
            for (ListCall call : provider.recordedListCalls) {
                assertEquals("", call.namePrefix());
            }
        }

        // 2. Globstar AFTER dirDepth -> depth 1 still pushes namePrefix == "sub_"
        NamePrefixRecordingProvider preGlobstar = new NamePrefixRecordingProvider(entries);
        String preGlobstarPattern = "s3://bucket/data/*/sub_*/**" + "/x.csv";
        FileList preGlobstarResult = expandSync(preGlobstarPattern, preGlobstar, null, HIVE_ON, MAX, MAX, MAX, MAX, 4, () -> false);
        assertEquals(List.of("s3://bucket/data/2023/sub_a/nested/x.csv", "s3://bucket/data/2024/sub_b/x.csv"), paths(preGlobstarResult));
        assertEquals(2, preGlobstar.recordedListCalls.size());
        for (ListCall call : preGlobstar.recordedListCalls) {
            assertEquals("sub_", call.namePrefix());
            assertTrue(call.recursive());
        }
        assertFalse(preGlobstar.enumeratedFiles.contains("s3://bucket/data/2023/other/nested/x.csv"));
        assertFalse(preGlobstar.enumeratedFiles.contains("s3://bucket/data/2024/other/x.csv"));
    }

    public void testFanOutTrailingSlashEmptySegmentDepth() throws Exception {
        List<StorageEntry> entries = List.of(
            entry("s3://bucket/data/region//zone_a/01a.csv", 10),
            entry("s3://bucket/data/region//zone_a/99a.csv", 10),
            entry("s3://bucket/data/region//zone_b/01b.csv", 10),
            entry("s3://bucket/data/region//zone_b/99b.csv", 10)
        );
        NamePrefixRecordingProvider serial = new NamePrefixRecordingProvider(entries);
        serial.childrenUnsupported = true;
        NamePrefixRecordingProvider fanOut = new NamePrefixRecordingProvider(entries);
        fanOut.trailingSlashDirectories = true;

        String pattern = "s3://bucket/data/*/*/zone_*/01*.csv";
        FileList serialResult = expandSync(pattern, serial, null, HIVE_ON, MAX, MAX, MAX, MAX, 4, () -> false);
        FileList fanOutResult = expandSync(pattern, fanOut, null, HIVE_ON, MAX, MAX, MAX, MAX, 4, () -> false);

        assertEquals(List.of("s3://bucket/data/region//zone_a/01a.csv", "s3://bucket/data/region//zone_b/01b.csv"), paths(serialResult));
        assertEquals(paths(serialResult), paths(fanOutResult));
        assertEquals(2, fanOut.recordedListCalls.size());
        for (ListCall call : fanOut.recordedListCalls) {
            assertEquals("01", call.namePrefix());
        }
    }

    /**
     * Calls {@link GlobExpander#expandAsync} synchronously by providing a {@link PlainActionFuture} and a direct
     * executor. Exceptions from the expansion are re-thrown with their original type (RuntimeException direct,
     * checked exceptions wrapped in RuntimeException). Use this in tests that verify fan-out behavior but do not
     * need real parallelism.
     */
    private static FileList expandSync(
        String pattern,
        StorageProvider provider,
        @Nullable List<PartitionFilterHintExtractor.PartitionFilterHint> hints,
        @Nullable Map<String, Object> config,
        int maxDiscoveredFiles,
        int maxGlobExpansion,
        int maxListedObjects,
        int listingBound,
        int concurrency,
        BooleanSupplier isCancelled
    ) throws Exception {
        return expandSync(
            pattern,
            provider,
            hints,
            config,
            maxDiscoveredFiles,
            maxGlobExpansion,
            maxListedObjects,
            listingBound,
            concurrency,
            isCancelled,
            PlanningMemory.NONE
        );
    }

    private static FileList expandSync(
        String pattern,
        StorageProvider provider,
        @Nullable List<PartitionFilterHintExtractor.PartitionFilterHint> hints,
        @Nullable Map<String, Object> config,
        int maxDiscoveredFiles,
        int maxGlobExpansion,
        int maxListedObjects,
        int listingBound,
        int concurrency,
        BooleanSupplier isCancelled,
        PlanningMemory memory
    ) throws Exception {
        return expandSync(
            pattern,
            provider,
            hints,
            config,
            maxDiscoveredFiles,
            maxGlobExpansion,
            maxListedObjects,
            listingBound,
            concurrency,
            isCancelled,
            memory,
            3_000,
            EsExecutors.DIRECT_EXECUTOR_SERVICE
        );
    }

    private static FileList expandSync(
        String pattern,
        StorageProvider provider,
        @Nullable List<PartitionFilterHintExtractor.PartitionFilterHint> hints,
        @Nullable Map<String, Object> config,
        int maxDiscoveredFiles,
        int maxGlobExpansion,
        int maxListedObjects,
        int listingBound,
        int concurrency,
        BooleanSupplier isCancelled,
        PlanningMemory memory,
        int maxDirectoryListings,
        Executor fanOutExecutor
    ) throws Exception {
        PlainActionFuture<FileList> future = new PlainActionFuture<>();
        GlobExpander.expandAsync(
            pattern,
            provider,
            hints,
            config,
            maxDiscoveredFiles,
            maxGlobExpansion,
            maxListedObjects,
            listingBound == Integer.MAX_VALUE ? ListingExtents.UNBOUNDED : new ListingExtents(listingBound),
            memory,
            concurrency,
            isCancelled,
            fanOutExecutor,
            future,
            null,
            maxDirectoryListings
        );
        try {
            return future.get();
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();
            if (cause instanceof RuntimeException re) throw re;
            if (cause instanceof IOException ioe) throw ioe;
            throw new RuntimeException(cause);
        }
    }

    /**
     * Percent-encoded folders survive an IN on a keyed glob and on {@code **}. The decoded value is what matches,
     * so {@code New%20York} is New York and Berlin is not listed.
     */
    public void testKeyedAndGlobstarInKeepEncodedCityFolders() throws IOException {
        List<StorageEntry> entries = encodedCityEntries();
        var hints = List.of(hint("city", PartitionFilterHintExtractor.Operator.IN, "New York", "Paris", "São Paulo", "a+b"));
        List<String> expected = List.of(
            "s3://bucket/data/city=New%20York/a.parquet",
            "s3://bucket/data/city=Paris/a.parquet",
            "s3://bucket/data/city=S%C3%A3o%20Paulo/a.parquet",
            "s3://bucket/data/city=a%2Bb/a.parquet"
        );

        TreeStubProvider keyed = new TreeStubProvider(entries);
        assertEquals(expected, paths(GlobExpander.expand("s3://bucket/data/city=*/*.parquet", keyed, hints, HIVE_ON, MAX, MAX)));

        TreeStubProvider globstar = new TreeStubProvider(entries);
        @SuppressWarnings("checkstyle:EmptyJavadoc") // the glob's '/**/' is misread as Javadoc
        String globstarPattern = "s3://bucket/data/**/*.parquet";
        assertEquals(expected, paths(GlobExpander.expand(globstarPattern, globstar, hints, HIVE_ON, MAX, MAX)));
    }

    /**
     * Two of 100 cities, k=1: remaining 1 page == 1 prefix page, so finish both. Pruned cities are not listed.
     */
    public void testKeyedInTwoOfOneHundredFinishesWhenRemainingEqualsPrefixPage() throws IOException {
        TreeStubProvider provider = cityTree(100);
        var hints = List.of(hint("city", PartitionFilterHintExtractor.Operator.IN, "c0", "c1"));

        FileList result = GlobExpander.expand("s3://bucket/data/city=*/*.parquet", provider, hints, HIVE_ON, MAX, MAX);

        assertEquals(List.of("s3://bucket/data/city=c0/a.parquet", "s3://bucket/data/city=c1/a.parquet"), paths(result));
        assertEquals(List.of("s3://bucket/data/"), provider.childListedPrefixes);
        assertEquals(List.of("s3://bucket/data/city=c0/", "s3://bucket/data/city=c1/"), provider.listedPrefixes);
        assertFalse(provider.enumeratedFiles.stream().anyMatch(p -> p.contains("city=c5/")));
    }

    /**
     * Five of 100, k=1: remaining 4 pages vs 1 prefix page, so flatten after measuring the first survivor.
     * Page count beats the old 20% fraction that finished these five.
     */
    public void testKeyedInFiveOfOneHundredFlattensWhenEachCityIsOneObject() throws IOException {
        TreeStubProvider provider = cityTree(100);
        var hints = List.of(hint("city", PartitionFilterHintExtractor.Operator.IN, "c0", "c1", "c2", "c3", "c4"));

        FileList result = GlobExpander.expand("s3://bucket/data/city=*/*.parquet", provider, hints, HIVE_ON, MAX, MAX);

        assertEquals(5, result.fileCount());
        assertEquals(List.of("s3://bucket/data/"), provider.childListedPrefixes);
        assertEquals(List.of("s3://bucket/data/city=c0/", "s3://bucket/data/"), provider.listedPrefixes);
        assertTrue(provider.enumeratedFiles.stream().anyMatch(p -> p.contains("city=c5/")));
    }

    /** Six of ten, k=1: flatten after measuring the first survivor. Result still drops 2022. */
    public void testKeyedInSixOfTenWithdrawsToFlatValueFilter() throws IOException {
        List<StorageEntry> entries = new ArrayList<>();
        for (int year = 2016; year <= 2025; year++) {
            entries.add(entry("s3://bucket/data/year=" + year + "/a.parquet", 100));
        }
        TreeStubProvider provider = new TreeStubProvider(entries);
        var hints = List.of(hint("year", PartitionFilterHintExtractor.Operator.IN, 2016, 2017, 2018, 2019, 2020, 2021));

        FileList result = GlobExpander.expand("s3://bucket/data/year=*/*.parquet", provider, hints, HIVE_ON, MAX, MAX);

        assertEquals(6, result.fileCount());
        assertEquals(
            "measure first survivor, then one prefix list, not six year directories",
            List.of("s3://bucket/data/year=2016/", "s3://bucket/data/"),
            provider.listedPrefixes
        );
        assertEquals(List.of("s3://bucket/data/"), provider.childListedPrefixes);
        assertEquals("first survivor + prefix listing enumerates 1 + 10", 11, provider.enumeratedFiles.size());
        assertFalse(paths(result).stream().anyMatch(p -> p.contains("year=2022")));
    }

    /** {@code listChildren} null is the HTTP shape: one prefix list, and the encoded folder is still kept. */
    public void testKeyedInWithoutListChildrenKeepsEncodedFolder() throws IOException {
        TreeStubProvider provider = new TreeStubProvider(encodedCityEntries());
        provider.childrenUnsupported = true;
        var hints = List.of(hint("city", PartitionFilterHintExtractor.Operator.IN, "New York", "Paris"));

        FileList result = GlobExpander.expand("s3://bucket/data/city=*/*.parquet", provider, hints, HIVE_ON, MAX, MAX);

        assertEquals(List.of("s3://bucket/data/city=New%20York/a.parquet", "s3://bucket/data/city=Paris/a.parquet"), paths(result));
        assertTrue(provider.childListedPrefixes.isEmpty());
        assertEquals(List.of("s3://bucket/data/"), provider.listedPrefixes);
    }

    /**
     * The discovery cap counts files the value filter keeps. Non-matching cities listed first must not trip it
     * before the matching file is reached.
     */
    public void testFlatValueFilterAppliesBeforeDiscoveredFilesCap() throws IOException {
        List<StorageEntry> entries = new ArrayList<>();
        for (int i = 0; i < 9; i++) {
            entries.add(entry("s3://bucket/data/city=no" + i + "/a.parquet", 100));
        }
        entries.add(entry("s3://bucket/data/city=Paris/a.parquet", 100));
        TreeStubProvider provider = new TreeStubProvider(entries);
        provider.childrenUnsupported = true;
        // A second value keeps the glob at city=*. One value would splice city=Paris/ and never see the cap.
        var hints = List.of(hint("city", PartitionFilterHintExtractor.Operator.IN, "Paris", "NoSuch"));

        FileList result = GlobExpander.expand("s3://bucket/data/city=*/*.parquet", provider, hints, HIVE_ON, 1, MAX);

        assertEquals(List.of("s3://bucket/data/city=Paris/a.parquet"), paths(result));
        assertEquals(List.of("s3://bucket/data/"), provider.listedPrefixes);
    }

    /** {@code listChildren} null and an IN that matches nothing still returns one inference-anchor file, and does not splice. */
    public void testKeyedInWithoutListChildrenMatchingNothingKeepsSchemaAnchor() throws IOException {
        TreeStubProvider provider = new TreeStubProvider(
            List.of(entry("s3://bucket/data/city=Paris/a.parquet", 100), entry("s3://bucket/data/city=Berlin/b.parquet", 100))
        );
        provider.childrenUnsupported = true;
        var hints = List.of(hint("city", PartitionFilterHintExtractor.Operator.IN, "London", "Madrid"));

        FileList result = GlobExpander.expand("s3://bucket/data/city=*/*.parquet", provider, hints, HIVE_ON, MAX, MAX);

        assertEquals(1, result.fileCount());
        assertTrue(result.isInferenceAnchor());
        assertEquals(List.of("s3://bucket/data/"), provider.listedPrefixes);
    }

    /**
     * An IN that matches nothing must not splice a missing folder and then retry without hints. The glob stays
     * {@code city=*}. The walk prunes every folder and keeps one inference-anchor file from a pruned {@code city=}
     * dir, so the resolver does not throw; the row filter still yields zero rows. The listed prefix is a pruned
     * city folder, not {@code city=London/}.
     */
    public void testEmptyInDoesNotFallBackToUnfilteredListing() throws IOException {
        TreeStubProvider provider = new TreeStubProvider(
            List.of(entry("s3://bucket/data/city=Paris/a.parquet", 100), entry("s3://bucket/data/city=Berlin/b.parquet", 100))
        );
        var hints = List.of(hint("city", PartitionFilterHintExtractor.Operator.IN, "London", "Madrid"));

        FileList result = GlobExpander.expand("s3://bucket/data/city=*/*.parquet", provider, hints, HIVE_ON, MAX, MAX);

        assertEquals(1, result.fileCount());
        assertTrue(result.isInferenceAnchor());
        assertFalse(provider.listedPrefixes.stream().anyMatch(p -> p.contains("city=London") || p.contains("city=Madrid")));
        assertTrue(provider.listedPrefixes.stream().anyMatch(p -> p.contains("city=Paris") || p.contains("city=Berlin")));
        assertFalse(provider.listedPrefixes.contains("s3://bucket/data/"));
    }

    public void testKeyedInKeepsZeroPaddedHour() throws IOException {
        TreeStubProvider provider = new TreeStubProvider(
            List.of(
                entry("s3://bucket/data/hour=007/a.parquet", 100),
                entry("s3://bucket/data/hour=10/b.parquet", 100),
                entry("s3://bucket/data/hour=8/c.parquet", 100)
            )
        );
        var hints = List.of(hint("hour", PartitionFilterHintExtractor.Operator.IN, 7, 10));

        assertEquals(
            List.of("s3://bucket/data/hour=007/a.parquet", "s3://bucket/data/hour=10/b.parquet"),
            paths(GlobExpander.expand("s3://bucket/data/hour=*/*.parquet", provider, hints, HIVE_ON, MAX, MAX))
        );
    }

    /** The Hive NULL partition is never an exclusion. */
    public void testKeyedInKeepsHiveDefaultPartition() throws IOException {
        TreeStubProvider provider = new TreeStubProvider(
            List.of(
                entry("s3://bucket/data/city=__HIVE_DEFAULT_PARTITION__/a.parquet", 100),
                entry("s3://bucket/data/city=Paris/b.parquet", 100),
                entry("s3://bucket/data/city=Berlin/c.parquet", 100)
            )
        );
        // A second value keeps the glob at city=*. One value would splice city=Paris/ and skip the NULL folder.
        var hints = List.of(hint("city", PartitionFilterHintExtractor.Operator.IN, "Paris", "NoSuch"));

        assertEquals(
            List.of("s3://bucket/data/city=Paris/b.parquet", "s3://bucket/data/city=__HIVE_DEFAULT_PARTITION__/a.parquet"),
            paths(GlobExpander.expand("s3://bucket/data/city=*/*.parquet", provider, hints, HIVE_ON, MAX, MAX))
        );
    }

    /** A dot or a second {@code =} is not a Hive segment, so the folder is kept rather than dropped. */
    public void testKeyedInKeepsNonPartitionFolder() throws IOException {
        TreeStubProvider provider = new TreeStubProvider(
            List.of(
                entry("s3://bucket/data/city=New.York/a.parquet", 100),
                entry("s3://bucket/data/city=a=b/b.parquet", 100),
                entry("s3://bucket/data/city=Paris/c.parquet", 100)
            )
        );
        // A second value keeps the glob at city=*. One value would splice city=Paris/ and hide the junk folders.
        var hints = List.of(hint("city", PartitionFilterHintExtractor.Operator.IN, "Paris", "NoSuch"));

        assertThat(
            paths(GlobExpander.expand("s3://bucket/data/city=*/*.parquet", provider, hints, HIVE_ON, MAX, MAX)),
            containsInAnyOrder(
                "s3://bucket/data/city=New.York/a.parquet",
                "s3://bucket/data/city=Paris/c.parquet",
                "s3://bucket/data/city=a=b/b.parquet"
            )
        );
    }

    /** {@code +} stays a plus. {@code city=New+York} is not {@code New York}. */
    public void testKeyedInDoesNotTreatPlusAsSpace() throws IOException {
        TreeStubProvider provider = new TreeStubProvider(
            List.of(entry("s3://bucket/data/city=New+York/a.parquet", 100), entry("s3://bucket/data/city=Paris/b.parquet", 100))
        );
        var hints = List.of(hint("city", PartitionFilterHintExtractor.Operator.IN, "New York", "Paris"));

        assertEquals(
            List.of("s3://bucket/data/city=Paris/b.parquet"),
            paths(GlobExpander.expand("s3://bucket/data/city=*/*.parquet", provider, hints, HIVE_ON, MAX, MAX))
        );
    }

    /** The hint is compared to the decoded value. A raw {@code New%20York} literal does not match that folder. */
    public void testKeyedInLiteralPercentEncodingDoesNotMatchDecodedFolder() throws IOException {
        TreeStubProvider provider = new TreeStubProvider(
            List.of(entry("s3://bucket/data/city=New%20York/a.parquet", 100), entry("s3://bucket/data/city=Paris/b.parquet", 100))
        );
        var hints = List.of(hint("city", PartitionFilterHintExtractor.Operator.IN, "New%20York", "Paris"));

        assertEquals(
            List.of("s3://bucket/data/city=Paris/b.parquet"),
            paths(GlobExpander.expand("s3://bucket/data/city=*/*.parquet", provider, hints, HIVE_ON, MAX, MAX))
        );
    }

    /** A comma inside an IN value is a folder value, not a brace alternative. */
    public void testKeyedInKeepsBraceDelimiterValue() throws IOException {
        TreeStubProvider provider = new TreeStubProvider(
            List.of(entry("s3://bucket/data/city=a,b/a.parquet", 100), entry("s3://bucket/data/city=Berlin/b.parquet", 100))
        );
        // A second value keeps the glob at city=*. One value would splice city=a,b/ and never list Berlin.
        var hints = List.of(hint("city", PartitionFilterHintExtractor.Operator.IN, "a,b", "NoSuch"));

        FileList result = GlobExpander.expand("s3://bucket/data/city=*/*.parquet", provider, hints, HIVE_ON, MAX, MAX);

        assertEquals(List.of("s3://bucket/data/city=a,b/a.parquet"), paths(result));
        assertEquals("the walk probed the dataset; a splice would not", List.of("s3://bucket/data/"), provider.childListedPrefixes);
        assertTrue(provider.listedPrefixes.contains("s3://bucket/data/city=a,b/"));
    }

    /** A keyword sibling is undecidable against an integer hint, so it is kept. */
    public void testKeyedGlobMixedTypeSiblingsDoNotMisprune() throws IOException {
        TreeStubProvider provider = new TreeStubProvider(
            List.of(
                entry("s3://bucket/data/month=06/a.parquet", 100),
                entry("s3://bucket/data/month=6/b.parquet", 100),
                entry("s3://bucket/data/month=abc/c.parquet", 100)
            )
        );
        // Two values so the hint does not splice month=6 and hide the siblings. abc is a kind mismatch.
        var hints = List.of(hint("month", PartitionFilterHintExtractor.Operator.IN, 6, 99));

        assertEquals(
            List.of("s3://bucket/data/month=06/a.parquet", "s3://bucket/data/month=6/b.parquet", "s3://bucket/data/month=abc/c.parquet"),
            paths(GlobExpander.expand("s3://bucket/data/month=*/*.parquet", provider, hints, HIVE_ON, MAX, MAX))
        );
    }

    /**
     * Only {@code city} is hinted under {@code year=*}/{@code city=*}. The keyed glob walks past unhinted
     * {@code year} and prunes {@code city}; the encoded folder stays.
     */
    public void testKeyedGlobWalksPastUnhintedParentKeyKeepsEncodedCity() throws IOException {
        TreeStubProvider provider = new TreeStubProvider(
            List.of(
                entry("s3://bucket/data/year=2024/city=New%20York/a.parquet", 100),
                entry("s3://bucket/data/year=2024/city=Berlin/b.parquet", 100),
                entry("s3://bucket/data/year=2025/city=Paris/c.parquet", 100)
            )
        );
        var hints = List.of(hint("city", PartitionFilterHintExtractor.Operator.IN, "New York", "Paris"));

        FileList result = GlobExpander.expand("s3://bucket/data/year=*/city=*/*.parquet", provider, hints, HIVE_ON, MAX, MAX);

        assertEquals(
            List.of("s3://bucket/data/year=2024/city=New%20York/a.parquet", "s3://bucket/data/year=2025/city=Paris/c.parquet"),
            paths(result)
        );
        // Two city survivors, k=1: remaining 1 page == 1 prefix page, so finish both. No parent flat list.
        assertThat(provider.listedPrefixes, not(hasItem("s3://bucket/data/")));
        assertThat(provider.listedPrefixes, hasItem(containsString("city=New%20York")));
        assertThat(provider.listedPrefixes, hasItem(containsString("city=Paris")));
        assertThat(provider.childListedPrefixes, hasItem("s3://bucket/data/"));
        assertThat(provider.childListedPrefixes, hasItem("s3://bucket/data/year=2024/"));
        assertThat(provider.childListedPrefixes, hasItem("s3://bucket/data/year=2025/"));
    }

    /** {@code ==} still splices the concrete folder. The walk is not used. */
    public void testEqualsStillSplicesConcretePrefix() throws IOException {
        TreeStubProvider provider = new TreeStubProvider(encodedCityEntries());
        var hints = List.of(hint("city", PartitionFilterHintExtractor.Operator.EQUALS, "Paris"));

        FileList result = GlobExpander.expand("s3://bucket/data/city=*/*.parquet", provider, hints, HIVE_ON, MAX, MAX);

        assertEquals(List.of("s3://bucket/data/city=Paris/a.parquet"), paths(result));
        assertTrue(provider.childListedPrefixes.isEmpty());
        assertEquals(List.of("s3://bucket/data/city=Paris/"), provider.listedPrefixes);
    }

    /** A concrete file under a keyed glob is listed from the real folder spelling, not a decoded name. */
    public void testKeyedGlobConcreteFileListsEncodedFolder() throws IOException {
        TreeStubProvider provider = new TreeStubProvider(
            List.of(
                entry("s3://bucket/data/city=New%20York/file.parquet", 100),
                entry("s3://bucket/data/city=Paris/file.parquet", 100),
                entry("s3://bucket/data/city=Berlin/file.parquet", 100)
            )
        );
        var hints = List.of(hint("city", PartitionFilterHintExtractor.Operator.IN, "New York", "Paris"));

        FileList result = GlobExpander.expand("s3://bucket/data/city=*/file.parquet", provider, hints, HIVE_ON, MAX, MAX);

        assertEquals(List.of("s3://bucket/data/city=New%20York/file.parquet", "s3://bucket/data/city=Paris/file.parquet"), paths(result));
        assertTrue(provider.listedPrefixes.contains("s3://bucket/data/city=New%20York/"));
        assertFalse(provider.listedPrefixes.stream().anyMatch(p -> p.contains("city=New York/")));
    }

    /** Fixed-depth TEMPLATE IN walks year folders; 2025 is never finished. */
    public void testTemplateInFiltersWalksFixedDepth() throws IOException {
        TreeStubProvider provider = new TreeStubProvider(
            List.of(entry("s3://bucket/logs/2024/a.parquet", 100), entry("s3://bucket/logs/2025/b.parquet", 100))
        );
        var hints = List.of(hint("year", PartitionFilterHintExtractor.Operator.IN, 2024, 2030));

        FileList result = GlobExpander.expand("s3://bucket/logs/*/*.parquet", provider, hints, TEMPLATE_YEAR, MAX, MAX);

        assertEquals(List.of("s3://bucket/logs/2024/a.parquet"), paths(result));
        assertThat(provider.childListedPrefixes, hasItem("s3://bucket/logs/"));
        assertThat(provider.listedPrefixes, not(hasItem("s3://bucket/logs/2025/")));
    }

    /**
     * The discovery cap counts files the walk keeps. Non-matching years must be pruned before the cap
     * sees them.
     */
    public void testTemplateValueFilterAppliesBeforeDiscoveredFilesCap() throws IOException {
        List<StorageEntry> entries = new ArrayList<>();
        for (int year = 2016; year <= 2024; year++) {
            entries.add(entry("s3://bucket/logs/" + year + "/a.parquet", 100));
        }
        entries.add(entry("s3://bucket/logs/2025/a.parquet", 100));
        TreeStubProvider provider = new TreeStubProvider(entries);
        var hints = List.of(hint("year", PartitionFilterHintExtractor.Operator.IN, 2025, 2030));

        FileList result = GlobExpander.expand("s3://bucket/logs/*/*.parquet", provider, hints, TEMPLATE_YEAR, 1, MAX);

        assertEquals(List.of("s3://bucket/logs/2025/a.parquet"), paths(result));
        assertThat(provider.childListedPrefixes, hasItem("s3://bucket/logs/"));
        assertEquals(1, result.fileCount());
    }

    /** All-pruned TEMPLATE walk keeps one inference-anchor file. */
    public void testTemplateAllPrunedKeepsOneAnchor() throws IOException {
        List<StorageEntry> tree = List.of(entry("s3://bucket/logs/2024/a.parquet", 100), entry("s3://bucket/logs/2025/b.parquet", 100));
        var hints = List.of(hint("year", PartitionFilterHintExtractor.Operator.EQUALS, 2099));
        FileList walked = GlobExpander.expand("s3://bucket/logs/*/*.parquet", new TreeStubProvider(tree), hints, TEMPLATE_YEAR, 1, MAX);
        assertEquals(1, walked.fileCount());
        assertTrue(walked.isInferenceAnchor());
        TreeStubProvider flat = new TreeStubProvider(tree);
        flat.childrenUnsupported = true;
        FileList flattened = GlobExpander.expand("s3://bucket/logs/*/*.parquet", flat, hints, TEMPLATE_YEAR, 1, MAX);
        assertEquals(1, flattened.fileCount());
        assertTrue(flattened.isInferenceAnchor());
    }

    /** {@code partition_detection: none} does not walk and does not value-filter. */
    public void testPartitionDetectionNoneDoesNotPruneKeyedIn() throws IOException {
        TreeStubProvider provider = new TreeStubProvider(encodedCityEntries());
        var hints = List.of(hint("city", PartitionFilterHintExtractor.Operator.IN, "Paris"));

        FileList result = GlobExpander.expand("s3://bucket/data/city=*/*.parquet", provider, hints, HIVE_OFF, MAX, MAX);

        assertEquals(encodedCityEntries().size(), result.fileCount());
        assertTrue(provider.childListedPrefixes.isEmpty());
    }

    private static List<StorageEntry> encodedCityEntries() {
        return List.of(
            entry("s3://bucket/data/city=New%20York/a.parquet", 100),
            entry("s3://bucket/data/city=Paris/a.parquet", 100),
            entry("s3://bucket/data/city=S%C3%A3o%20Paulo/a.parquet", 100),
            entry("s3://bucket/data/city=a%2Bb/a.parquet", 100),
            entry("s3://bucket/data/city=Berlin/a.parquet", 100)
        );
    }

    private static TreeStubProvider cityTree(int cities) {
        List<StorageEntry> entries = new ArrayList<>();
        for (int i = 0; i < cities; i++) {
            entries.add(entry("s3://bucket/data/city=c" + i + "/a.parquet", 100));
        }
        return new TreeStubProvider(entries);
    }

    // -- all-pruned inference-anchor matrix (walk + flat unless noted) --

    /** Months 07..09 × 31 days under year=2026, filter month==5 AND day==1: one walk level, one anchor page. */
    public void testMissingMonthAndDayListsOneLevelAndOneAnchorPage() throws IOException {
        List<StorageEntry> tree = new ArrayList<>();
        for (String month : List.of("07", "08", "09")) {
            for (int day = 1; day <= 31; day++) {
                String dd = day < 10 ? "0" + day : Integer.toString(day);
                tree.add(entry("s3://bucket/data/year=2026/month=" + month + "/day=" + dd + "/f.parquet", 100));
            }
        }
        var hints = List.of(
            hint("month", PartitionFilterHintExtractor.Operator.EQUALS, 5),
            hint("day", PartitionFilterHintExtractor.Operator.EQUALS, 1)
        );
        TreeStubProvider provider = new TreeStubProvider(tree);
        String glob = "s3://bucket/data/year=2026/month=*/day=*/*.parquet";
        FileList result = GlobExpander.expand(glob, provider, hints, HIVE_ON, 10, MAX);
        assertEquals(1, result.fileCount());
        assertTrue(result.isInferenceAnchor());
        assertEquals(List.of("s3://bucket/data/year=2026/"), provider.childListedPrefixes);
        assertThat(provider.listedPrefixes, not(hasItem("s3://bucket/data/")));
        assertTrue(provider.listedPrefixes.stream().anyMatch(p -> p.contains("month=07")));
        assertFalse(
            "walk listChildren of year=2026 may see month=08/; it must not LIST that dir or month=09/",
            provider.listedPrefixes.stream().anyMatch(p -> p.contains("month=08") || p.contains("month=09"))
        );
        int pulled = provider.keysPulled.getOrDefault("s3://bucket/data/year=2026/month=07/", 0);
        assertEquals("stop after the first glob match from month=07/", 1, pulled);
        assertAllPrunedBothModes(tree, glob, hints, 10);
    }

    /** A stray at the listing prefix is untrusted: result is the full glob, and cap |G|-1 throws. */
    public void testVisibleStrayAtPrefixIsNotOneFileAnchor() throws IOException {
        List<StorageEntry> tree = List.of(
            entry("s3://bucket/data/year=2024/a.parquet", 100),
            entry("s3://bucket/data/year=2025/b.parquet", 100),
            entry("s3://bucket/data/stray.parquet", 100)
        );
        var hints = List.of(hint("year", PartitionFilterHintExtractor.Operator.EQUALS, 2099));
        FileList result = GlobExpander.expand("s3://bucket/data/**", new TreeStubProvider(tree), hints, HIVE_ON, MAX, MAX);
        assertEquals(3, result.fileCount());
        assertFalse(result.isInferenceAnchor());
        expectThrows(
            IllegalArgumentException.class,
            () -> GlobExpander.expand("s3://bucket/data/**", new TreeStubProvider(tree), hints, HIVE_ON, 2, MAX)
        );
    }

    /**
     * Stray only inside a pruned subtree. Walk-seen keys are the year folders; a hive file listed first binds
     * them and is kept. Flat listing sees the stray and cannot trust the prune, so it returns the full glob.
     */
    public void testStrayOnlyInsidePrunedSubtree() throws IOException {
        List<StorageEntry> tree = List.of(
            entry("s3://bucket/data/year=2024/month=07/a.parquet", 100),
            entry("s3://bucket/data/year=2024/stray.parquet", 100),
            entry("s3://bucket/data/year=2025/month=07/b.parquet", 100)
        );
        var hints = List.of(hint("year", PartitionFilterHintExtractor.Operator.EQUALS, 2099));
        FileList walked = GlobExpander.expand("s3://bucket/data/**", new TreeStubProvider(tree), hints, HIVE_ON, MAX, MAX);
        assertEquals(1, walked.fileCount());
        assertTrue(walked.isInferenceAnchor());
        assertFalse(walked.path(0).toString().endsWith("stray.parquet"));
        TreeStubProvider flat = new TreeStubProvider(tree);
        flat.childrenUnsupported = true;
        FileList flattened = GlobExpander.expand("s3://bucket/data/**", flat, hints, HIVE_ON, MAX, MAX);
        assertEquals(3, flattened.fileCount());
        assertFalse(flattened.isInferenceAnchor());
    }

    /** Hive binds the first {@code key=} on the path. */
    public void testKeyRepeatedDeeperBindsFirst() throws IOException {
        List<StorageEntry> tree = List.of(
            entry("s3://bucket/data/year=2026/month=07/year=2099/f.parquet", 100),
            entry("s3://bucket/data/year=2026/month=08/f.parquet", 100)
        );
        var hints = List.of(hint("year", PartitionFilterHintExtractor.Operator.EQUALS, 2099));
        FileList result = GlobExpander.expand("s3://bucket/data/**", new TreeStubProvider(tree), hints, HIVE_ON, MAX, MAX);
        assertEquals(1, result.fileCount());
        assertTrue(result.isInferenceAnchor());
        assertEquals("s3://bucket/data/year=2026/month=07/year=2099/f.parquet", result.path(0).toString());
        assertEquals(2026, ((Number) result.partitionMetadata().getValue(0, "year")).intValue());
    }

    /** Prefix-bound key: walk declines; one flat pass; one anchor. */
    public void testPrefixBoundKeyIsOneFlatPassAnchor() throws IOException {
        List<StorageEntry> tree = List.of(
            entry("s3://bucket/data/year=2024/month=07/a.parquet", 100),
            entry("s3://bucket/data/year=2024/month=08/b.parquet", 100)
        );
        var hints = List.of(hint("year", PartitionFilterHintExtractor.Operator.EQUALS, 2025));
        TreeStubProvider provider = new TreeStubProvider(tree);
        FileList result = GlobExpander.expand("s3://bucket/data/year=2024/**", provider, hints, HIVE_ON, 1, MAX);
        assertEquals(1, result.fileCount());
        assertTrue(result.isInferenceAnchor());
        assertEquals(List.of("s3://bucket/data/year=2024/"), provider.listedPrefixes);
        assertTrue(provider.childListedPrefixes.isEmpty() || provider.childListedPrefixes.size() <= 1);
    }

    public void testMixedPaddingAllPrunedIsInteger() throws IOException {
        List<StorageEntry> tree = List.of(
            entry("s3://bucket/data/month=7/a.parquet", 100),
            entry("s3://bucket/data/month=07/b.parquet", 100)
        );
        var miss = List.of(hint("month", PartitionFilterHintExtractor.Operator.EQUALS, 5));
        FileList anchor = GlobExpander.expand("s3://bucket/data/**", new TreeStubProvider(tree), miss, HIVE_ON, 1, MAX);
        assertEquals(1, anchor.fileCount());
        assertTrue(anchor.isInferenceAnchor());
        assertEquals(DataType.INTEGER, anchor.partitionMetadata().partitionColumns().get("month"));
        var hit = List.of(hint("month", PartitionFilterHintExtractor.Operator.EQUALS, 7));
        FileList both = GlobExpander.expand("s3://bucket/data/**", new TreeStubProvider(tree), hit, HIVE_ON, MAX, MAX);
        assertEquals(2, both.fileCount());
        assertFalse(both.isInferenceAnchor());
    }

    /**
     * {@code month=abc} lives only under a pruned year. The walk peeks one level when a deeper key is discovered;
     * all-pruned at {@code year} never descends, so overlay has no month shadow and the leftover folder stays
     * INTEGER. Flat types over {@code valueExcluded} see {@code abc} and keep KEYWORD.
     */
    public void testWideningOnlyInPrunedSubtreeOverlaysKeyword() throws IOException {
        List<StorageEntry> tree = List.of(
            entry("s3://bucket/data/year=2025/month=07/a.parquet", 100),
            entry("s3://bucket/data/year=2026/month=abc/b.parquet", 100)
        );
        var hints = List.of(hint("year", PartitionFilterHintExtractor.Operator.EQUALS, 2099));
        FileList walked = GlobExpander.expand("s3://bucket/data/**", new TreeStubProvider(tree), hints, HIVE_ON, 1, MAX);
        assertEquals(1, walked.fileCount());
        assertTrue(walked.isInferenceAnchor());
        assertEquals(DataType.INTEGER, walked.partitionMetadata().partitionColumns().get("month"));
        TreeStubProvider flat = new TreeStubProvider(tree);
        flat.childrenUnsupported = true;
        FileList flattened = GlobExpander.expand("s3://bucket/data/**", flat, hints, HIVE_ON, 1, MAX);
        assertEquals(1, flattened.fileCount());
        assertEquals(DataType.KEYWORD, flattened.partitionMetadata().partitionColumns().get("month"));
    }

    public void testFileSizeHintPlusAllPrunedPartitionStillOneFile() throws IOException {
        List<StorageEntry> tree = List.of(
            entry("s3://bucket/data/year=2024/a.parquet", 100),
            entry("s3://bucket/data/year=2025/b.parquet", 100)
        );
        var hints = List.of(
            hint("year", PartitionFilterHintExtractor.Operator.EQUALS, 2099),
            hint(FileMetadataColumns.SIZE, PartitionFilterHintExtractor.Operator.GREATER_THAN, 1_000_000_000L),
            hint(FileMetadataColumns.NAME, PartitionFilterHintExtractor.Operator.EQUALS, "nope.parquet")
        );
        assertAllPrunedBothModes(tree, "s3://bucket/data/**", hints, 1);
    }

    public void testAnchorSkipsLitterOnlyDirs() throws IOException {
        List<StorageEntry> tree = List.of(
            entry("s3://bucket/data/year=2020/_SUCCESS", 0),
            entry("s3://bucket/data/year=2021/.crc", 0),
            entry("s3://bucket/data/year=2022/_delta_log/000.json", 10),
            entry("s3://bucket/data/year=2022/placeholder/", 0),
            entry("s3://bucket/data/year=2022/deep/too/far.parquet", 100),
            entry("s3://bucket/data/year=2024/keep.parquet", 100)
        );
        var hints = List.of(hint("year", PartitionFilterHintExtractor.Operator.EQUALS, 2099));
        TreeStubProvider provider = new TreeStubProvider(tree);
        FileList result = GlobExpander.expand("s3://bucket/data/year=*/*.parquet", provider, hints, HIVE_ON, 1, MAX);
        assertEquals(1, result.fileCount());
        assertTrue(result.isInferenceAnchor());
        assertEquals("s3://bucket/data/year=2024/keep.parquet", result.path(0).toString());
        assertThat(
            provider.listedPrefixes,
            hasItems(
                "s3://bucket/data/year=2020/",
                "s3://bucket/data/year=2021/",
                "s3://bucket/data/year=2022/",
                "s3://bucket/data/year=2024/"
            )
        );
    }

    public void testAnchorProbeCapFallsThroughToStage2() throws IOException {
        List<StorageEntry> tree = new ArrayList<>();
        for (int i = 0; i < 20; i++) {
            String y = Integer.toString(2000 + i);
            tree.add(entry("s3://bucket/data/year=" + y + "/_SUCCESS", 0));
        }
        tree.add(entry("s3://bucket/data/year=2024/keep.parquet", 100));
        var hints = List.of(hint("year", PartitionFilterHintExtractor.Operator.EQUALS, 2099));
        TreeStubProvider provider = new TreeStubProvider(tree);
        FileList result = GlobExpander.expand("s3://bucket/data/year=*/*.parquet", provider, hints, HIVE_ON, 1, MAX);
        assertEquals(1, result.fileCount());
        assertTrue(result.isInferenceAnchor());
        assertThat(
            provider.listedPrefixes.stream().filter(p -> p.contains("year=") && p.contains("2099") == false).count(),
            lessThanOrEqualTo(16L)
        );
        assertTrue("Stage 2 lists the prefix once", provider.listedPrefixes.contains("s3://bucket/data/"));
    }

    public void testBoundedExtentsAllExcluded() throws IOException {
        List<StorageEntry> tree = List.of(
            entry("s3://bucket/data/year=2024/a.parquet", 100),
            entry("s3://bucket/data/year=2025/b.parquet", 100),
            entry("s3://bucket/data/year=2026/c.parquet", 100)
        );
        var hints = List.of(hint("year", PartitionFilterHintExtractor.Operator.EQUALS, 2099));
        // childrenUnsupported forces the flat path the bound takes when the walk withdraws.
        TreeStubProvider below = new TreeStubProvider(tree);
        below.childrenUnsupported = true;
        FileList truncated = GlobExpander.expand(
            "s3://bucket/data/**",
            below,
            hints,
            HIVE_ON,
            MAX,
            MAX,
            MAX,
            new ListingExtents(2),
            PlanningMemory.NONE
        );
        // Value-excluded files do not fill the bound, so the bounded drain reads to the end. Stage 2 trusts
        // the prune over that complete listing and one inference-anchor file is kept, in one pass.
        assertEquals(1, truncated.fileCount());
        assertTrue(truncated.isInferenceAnchor());
        assertFalse(truncated.isTruncated());

        TreeStubProvider above = new TreeStubProvider(tree);
        above.childrenUnsupported = true;
        FileList exhausted = GlobExpander.expand(
            "s3://bucket/data/**",
            above,
            hints,
            HIVE_ON,
            MAX,
            MAX,
            MAX,
            new ListingExtents(10),
            PlanningMemory.NONE
        );
        assertEquals(1, exhausted.fileCount());
        assertTrue(exhausted.isInferenceAnchor());
        assertFalse(exhausted.isTruncated());
    }

    public void testCommaDropsExtraAnchorsWhenOneSegmentMatches() throws IOException {
        List<StorageEntry> tree = List.of(
            entry("s3://bucket/a/year=2025/keep.parquet", 100),
            entry("s3://bucket/a/year=2024/old.parquet", 100),
            entry("s3://bucket/b/year=2024/other.parquet", 100)
        );
        var hints = List.of(hint("year", PartitionFilterHintExtractor.Operator.EQUALS, 2025));
        FileList result = GlobExpander.expand(
            "s3://bucket/a/year=*/*.parquet,s3://bucket/b/year=*/*.parquet",
            new TreeStubProvider(tree),
            hints,
            HIVE_ON,
            1,
            MAX
        );
        assertEquals(List.of("s3://bucket/a/year=2025/keep.parquet"), paths(result));
        assertFalse(result.isInferenceAnchor());
    }

    public void testCommaBothSegmentsMissKeepsOneAnchor() throws IOException {
        List<StorageEntry> tree = List.of(entry("s3://bucket/a/year=2024/a.parquet", 100), entry("s3://bucket/b/year=2025/b.parquet", 100));
        var hints = List.of(hint("year", PartitionFilterHintExtractor.Operator.EQUALS, 2099));
        FileList result = GlobExpander.expand(
            "s3://bucket/a/year=*/*.parquet,s3://bucket/b/year=*/*.parquet",
            new TreeStubProvider(tree),
            hints,
            HIVE_ON,
            1,
            MAX
        );
        assertEquals(1, result.fileCount());
        assertTrue(result.isInferenceAnchor());
    }

    public void testCacheDiscriminatorHintedDiffersFromUnhinted() {
        String pattern = "s3://bucket/data/**";
        var hints = List.of(hint("year", PartitionFilterHintExtractor.Operator.EQUALS, 2099));
        assertNotEquals(
            GlobExpander.listingCacheDiscriminator(pattern, hints, HIVE_ON),
            GlobExpander.listingCacheDiscriminator(pattern, null, HIVE_ON)
        );
    }

    public void testProbeIoExceptionFailsClosed() {
        List<StorageEntry> tree = List.of(
            entry("s3://bucket/data/year=2024/a.parquet", 100),
            entry("s3://bucket/data/year=2025/b.parquet", 100)
        );
        var hints = List.of(hint("year", PartitionFilterHintExtractor.Operator.EQUALS, 2099));
        TreeStubProvider provider = new TreeStubProvider(tree) {
            @Override
            public StorageIterator listObjects(StoragePath prefix, boolean recursive) throws IOException {
                if (prefix.toString().contains("year=")) {
                    throw new IOException("probe failed");
                }
                return super.listObjects(prefix, recursive);
            }
        };
        IOException thrown = expectThrows(
            IOException.class,
            () -> GlobExpander.expand("s3://bucket/data/**", provider, hints, HIVE_ON, 1, MAX)
        );
        assertThat(thrown.getMessage(), containsString("probe failed"));
    }

    public void testProbeUnavailableFailsClosed() {
        List<StorageEntry> tree = List.of(
            entry("s3://bucket/data/year=2024/a.parquet", 100),
            entry("s3://bucket/data/year=2025/b.parquet", 100)
        );
        var hints = List.of(hint("year", PartitionFilterHintExtractor.Operator.EQUALS, 2099));
        TreeStubProvider provider = new TreeStubProvider(tree) {
            @Override
            public StorageIterator listObjects(StoragePath prefix, boolean recursive) throws IOException {
                if (prefix.toString().contains("year=")) {
                    throw new ExternalUnavailableException(Condition.STORE_THROTTLED, StoragePath.NONE, "", "", true, 0L);
                }
                return super.listObjects(prefix, recursive);
            }
        };
        expectThrows(
            ExternalUnavailableException.class,
            () -> GlobExpander.expand("s3://bucket/data/**", provider, hints, HIVE_ON, 1, MAX)
        );
    }

    public void testCancelDuringProbeThrows() {
        List<StorageEntry> tree = List.of(
            entry("s3://bucket/data/year=2024/a.parquet", 100),
            entry("s3://bucket/data/year=2025/b.parquet", 100)
        );
        var hints = List.of(hint("year", PartitionFilterHintExtractor.Operator.EQUALS, 2099));
        AtomicBoolean cancelled = new AtomicBoolean();
        TreeStubProvider provider = new TreeStubProvider(tree) {
            @Override
            public StorageIterator listObjects(StoragePath prefix, boolean recursive) throws IOException {
                cancelled.set(true);
                return super.listObjects(prefix, recursive);
            }
        };
        expectThrows(
            TaskCancelledException.class,
            () -> GlobExpander.expand(
                "s3://bucket/data/**",
                provider,
                hints,
                HIVE_ON,
                MAX,
                MAX,
                MAX,
                ListingExtents.UNBOUNDED,
                PlanningMemory.NONE,
                cancelled::get
            )
        );
    }

    public void testNullPartitionIsNeverAllPruned() throws IOException {
        List<StorageEntry> tree = List.of(
            entry("s3://bucket/data/year=__HIVE_DEFAULT_PARTITION__/a.parquet", 100),
            entry("s3://bucket/data/year=2025/b.parquet", 100)
        );
        var hints = List.of(hint("year", PartitionFilterHintExtractor.Operator.EQUALS, 2099));
        FileList result = GlobExpander.expand("s3://bucket/data/**", new TreeStubProvider(tree), hints, HIVE_ON, MAX, MAX);
        assertFalse(result.isInferenceAnchor());
        assertEquals(List.of("s3://bucket/data/year=__HIVE_DEFAULT_PARTITION__/a.parquet"), paths(result));
    }

    public void testClosedRangeMatchingNoFolderKeepsInferenceAnchor() throws IOException {
        List<StorageEntry> tree = List.of(
            entry("s3://bucket/data/year=2024/a.parquet", 100),
            entry("s3://bucket/data/year=2025/b.parquet", 100)
        );
        var hints = List.of(
            hint("year", PartitionFilterHintExtractor.Operator.GREATER_THAN_OR_EQUAL, 2090),
            hint("year", PartitionFilterHintExtractor.Operator.LESS_THAN_OR_EQUAL, 2099)
        );
        FileList result = GlobExpander.expand("s3://bucket/data/**", new TreeStubProvider(tree), hints, HIVE_ON, 1, MAX);
        assertEquals(1, result.fileCount());
        assertTrue(result.isInferenceAnchor());
        assertAllPrunedBothModes(tree, "s3://bucket/data/**", hints, 1);
    }

    /**
     * The glob names {@code year=*}, so integer {@code year == 2099} does not splice and the flat filter
     * binds that key. Both folders miss; the listing keeps one inference anchor. Cap 1 does not throw.
     * Walk stays off: a leading {@code *} is not {@code key=*}.
     */
    public void testNonWalkableLeadingStarIntegerEqualsAllPrunedKeepsInferenceAnchor() throws IOException {
        List<StorageEntry> tree = List.of(entry("s3://bucket/x/year=2024/a.parquet", 100), entry("s3://bucket/y/year=2025/b.parquet", 100));
        var hints = List.of(hint("year", PartitionFilterHintExtractor.Operator.EQUALS, 2099));
        assertAllPrunedBothModes(tree, "s3://bucket/*/year=*/*.parquet", hints, 1);
    }

    /**
     * Lists a fixed tree of files hierarchically, tracking every prefix listed and every file enumerated — the
     * walk's whole point is what is NOT in {@code enumeratedFiles}. {@code listObjects} behaves like S3's:
     * prefix-based and effectively recursive.
     */
    private record ListCall(String prefix, String namePrefix, boolean recursive) {}

    private static class NamePrefixRecordingProvider extends TreeStubProvider {
        final List<ListCall> recordedListCalls = Collections.synchronizedList(new ArrayList<>());

        NamePrefixRecordingProvider(List<StorageEntry> allEntries) {
            super(allEntries);
        }

        @Override
        public StorageIterator listObjects(StoragePath prefix, boolean recursive) throws IOException {
            return listObjects(prefix, "", recursive);
        }

        @Override
        public StorageIterator listObjects(StoragePath directory, String namePrefix, boolean recursive) throws IOException {
            String p = withTrailingSlash(directory.toString());
            String lead = namePrefix == null ? "" : namePrefix;
            listedPrefixes.add(p);
            recordedListCalls.add(new ListCall(p, lead, recursive));
            List<StorageEntry> under = new ArrayList<>();
            for (StorageEntry e : allEntries) {
                String path = e.path().toString();
                if (path.startsWith(p) == false) {
                    continue;
                }
                if (lead.isEmpty() || path.substring(p.length()).startsWith(lead)) {
                    under.add(e);
                }
            }
            Iterator<StorageEntry> it = under.iterator();
            return new StorageIterator() {
                @Override
                public boolean hasNext() {
                    return it.hasNext();
                }

                @Override
                public StorageEntry next() {
                    StorageEntry e = it.next();
                    enumeratedFiles.add(e.path().toString());
                    keysPulled.merge(p, 1, Integer::sum);
                    return e;
                }

                @Override
                public void close() {}
            };
        }
    }

    /**
     * Drift guard for {@link GlobExpander#observeFirstKept}: over random litter (directory markers, excluded names, other
     * extensions) and an optional {@code _file.size} hint, the probe fires at most once, on the file the real flat
     * listing puts first, and leaves the listing unchanged. It stays silent only when nothing passes the filters, and
     * the listing is then empty or promoted a hint-failing file as its schema anchor.
     */
    public void testObserveFirstKeptFiresOnTheListingsFirstFile() throws IOException {
        List<StorageEntry> entries = new ArrayList<>();
        int count = between(0, 30);
        for (int i = 0; i < count; i++) {
            String name = randomFrom("_", ".", "f", "sub/") + i + randomFrom(".parquet", ".parquet.crc", ".csv", "/");
            entries.add(entry("s3://bucket/data/" + name, i));
        }
        long minSize = between(0, 30);
        List<PartitionFilterHintExtractor.PartitionFilterHint> hints = randomBoolean()
            ? null
            : List.of(hint("_file.size", PartitionFilterHintExtractor.Operator.GREATER_THAN_OR_EQUAL, minSize));
        String glob = "s3://bucket/data/*.parquet";
        FileList expected = GlobExpander.expand(glob, new TreeStubProvider(entries), hints, HIVE_ON, MAX, MAX);

        List<StorageEntry> fired = new ArrayList<>();
        StorageProvider observed = GlobExpander.observeFirstKept(new TreeStubProvider(entries), glob, hints, HIVE_ON, null, fired::add);
        FileList actual = GlobExpander.expand(glob, observed, hints, HIVE_ON, MAX, MAX);

        assertEquals("observing must not change the listing", paths(expected), paths(actual));
        if (fired.isEmpty()) {
            assertTrue(expected.fileCount() == 0 || (hints != null && expected.size(0) < minSize));
        } else {
            assertEquals(List.of(expected.path(0).toString()), fired.stream().map(e -> e.path().toString()).toList());
        }
    }

    /** A probe or callback that throws is only a lost guess: the listing it watches is unaffected, and it is not retried. */
    public void testObserveFirstKeptSwallowsCallbackFailures() throws IOException {
        List<StorageEntry> entries = List.of(entry("s3://bucket/data/a.parquet", 1), entry("s3://bucket/data/b.parquet", 2));
        AtomicInteger calls = new AtomicInteger();
        StorageProvider observed = GlobExpander.observeFirstKept(
            new TreeStubProvider(entries),
            "s3://bucket/data/*.parquet",
            null,
            HIVE_ON,
            null,
            e -> {
                calls.incrementAndGet();
                throw new IllegalStateException("guess failed");
            }
        );
        FileList listing = GlobExpander.expand("s3://bucket/data/*.parquet", observed, null, HIVE_ON, MAX, MAX);
        assertEquals(List.of("s3://bucket/data/a.parquet", "s3://bucket/data/b.parquet"), paths(listing));
        assertEquals(1, calls.get());
    }

    /** Shapes not listed by one prefix LIST in provider order are not observed: comma lists, key probes, partition walks. */
    public void testObserveFirstKeptLeavesOtherShapesUnobserved() {
        StorageProvider provider = new TreeStubProvider(List.of());
        List<PartitionFilterHintExtractor.PartitionFilterHint> year = List.of(
            hint("year", PartitionFilterHintExtractor.Operator.EQUALS, 2025)
        );
        for (String path : List.of("s3://bucket/a/*.parquet,s3://bucket/b/*.parquet", "s3://bucket/data/{a,b}.parquet")) {
            assertSame(path, provider, GlobExpander.observeFirstKept(provider, path, null, HIVE_ON, null, e -> fail()));
        }
        assertSame(provider, GlobExpander.observeFirstKept(provider, "s3://bucket/data/**", year, HIVE_ON, null, e -> fail()));
    }

    private static class TreeStubProvider implements StorageProvider {
        protected final List<StorageEntry> allEntries;
        final List<String> listedPrefixes = Collections.synchronizedList(new ArrayList<>());
        final List<String> childListedPrefixes = Collections.synchronizedList(new ArrayList<>());
        final List<String> enumeratedFiles = Collections.synchronizedList(new ArrayList<>());
        final Map<String, Integer> keysPulled = Collections.synchronizedMap(new LinkedHashMap<>());
        boolean childrenUnsupported = false;
        /** {@link #listChildren} returns null when the prefix contains this fragment, as it does past the children cap. */
        String nullListChildrenContaining;
        /**
         * Renders a child directory with the separator the store's own listing carries. Every provider in this repo
         * strips it before building the path, so the default is off and matches them; this spelling is what the
         * interface permits rather than what any of them returns.
         */
        boolean trailingSlashDirectories = false;

        private final boolean listsInKeyOrder;

        TreeStubProvider(List<StorageEntry> allEntries) {
            this(allEntries, true);
        }

        /**
         * @param sortByPath when false, listings keep constructor order and {@link #listsInKeyOrder()} is false
         */
        TreeStubProvider(List<StorageEntry> allEntries, boolean sortByPath) {
            // Sort entries by path so listChildren and listObjects return results in key order,
            // satisfying the contract required by listsInKeyOrder().
            List<StorageEntry> entries = new ArrayList<>(allEntries);
            if (sortByPath) {
                entries.sort(Comparator.comparing(e -> e.path().toString()));
            }
            this.allEntries = entries;
            this.listsInKeyOrder = sortByPath;
        }

        @Override
        public boolean listsInKeyOrder() {
            return listsInKeyOrder;
        }

        protected static String withTrailingSlash(String prefix) {
            return prefix.endsWith("/") ? prefix : prefix + "/";
        }

        @Override
        public StorageIterator listObjects(StoragePath prefix, boolean recursive) throws IOException {
            String p = withTrailingSlash(prefix.toString());
            listedPrefixes.add(p);
            List<StorageEntry> under = new ArrayList<>();
            for (StorageEntry e : allEntries) {
                if (e.path().toString().startsWith(p)) {
                    under.add(e);
                }
            }
            Iterator<StorageEntry> it = under.iterator();
            return new StorageIterator() {
                @Override
                public boolean hasNext() {
                    return it.hasNext();
                }

                @Override
                public StorageEntry next() {
                    StorageEntry e = it.next();
                    enumeratedFiles.add(e.path().toString());
                    keysPulled.merge(p, 1, Integer::sum);
                    return e;
                }

                @Override
                public void close() {}
            };
        }

        @Override
        public StorageChildren listChildren(StoragePath prefix, int limit) {
            if (childrenUnsupported) {
                return null;
            }
            String p = withTrailingSlash(prefix.toString());
            childListedPrefixes.add(p);
            if (nullListChildrenContaining != null && p.contains(nullListChildrenContaining)) {
                return null;
            }
            List<StorageEntry> files = new ArrayList<>();
            Set<String> dirs = new LinkedHashSet<>();
            for (StorageEntry e : allEntries) {
                String path = e.path().toString();
                if (path.startsWith(p) == false) {
                    continue;
                }
                String rest = path.substring(p.length());
                int slash = rest.indexOf('/');
                if (slash < 0) {
                    files.add(e);
                    enumeratedFiles.add(path);
                } else {
                    String dir = p + rest.substring(0, slash);
                    dirs.add(trailingSlashDirectories ? dir + "/" : dir);
                }
                if (files.size() + dirs.size() > limit) {
                    return null;
                }
            }
            List<StoragePath> dirPaths = new ArrayList<>(dirs.size());
            for (String dir : dirs) {
                dirPaths.add(StoragePath.of(dir));
            }
            return new StorageChildren(files, dirPaths);
        }

        @Override
        public StorageObject newObject(StoragePath path) {
            return new StubStorageObject(path, 0, exists(path));
        }

        @Override
        public StorageObject newObject(StoragePath path, long length) {
            return new StubStorageObject(path, length, true);
        }

        @Override
        public StorageObject newObject(StoragePath path, long length, Instant lastModified) {
            return new StubStorageObject(path, length, true);
        }

        @Override
        public boolean exists(StoragePath path) {
            for (StorageEntry e : allEntries) {
                if (e.path().toString().equals(path.toString())) {
                    return true;
                }
            }
            return false;
        }

        @Override
        public List<String> supportedSchemes() {
            return List.of("s3");
        }

        @Override
        public void close() {}
    }

    // ---------------------------------------------------------------------------------------------------------
    // Bounded listing. Every assertion below is paired with the count of keys the provider was actually asked
    // for: a bound that filtered keys it had already read would satisfy a fileCount assertion and save nothing,
    // and the count is the only thing that tells the two apart.
    // ---------------------------------------------------------------------------------------------------------

    /** A glob wide enough that the bound bites, under the default listing order. */
    private static List<StorageEntry> wideListing(int count) {
        List<StorageEntry> entries = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            entries.add(entry(String.format(Locale.ROOT, "s3://bucket/data/part-%06d.parquet", i), 100));
        }
        return entries;
    }

    public void testBoundStopsListingAndMarksTruncated() throws IOException {
        CountingStubProvider provider = new CountingStubProvider(wideListing(5000));

        FileList result = GlobExpander.expand(
            "s3://bucket/data/*.parquet",
            provider,
            null,
            HIVE_OFF,
            Integer.MAX_VALUE,
            Integer.MAX_VALUE,
            Integer.MAX_VALUE,
            new ListingExtents(1000),
            PlanningMemory.NONE
        );

        assertEquals("the bound is a key budget, so it decides the file count here", 1000, result.fileCount());
        assertTrue("a listing cut short must say so", result.isTruncated());
        assertEquals("keys past the bound must never be pulled from the provider", 1000, provider.keysPulled());
        assertNull("a truncated listing identifies no file set, so it carries no fingerprint", result.fileSetFingerprint());
    }

    /**
     * And it proves no partition column non-null, for the same reason it carries no fingerprint: the per-file values
     * describe the prefix it stopped at, while the column they would prove something about belongs to the dataset.
     * The columns themselves stay — they are what the modes that bound a listing answer from part of it.
     */
    public void testATruncatedListingProvesNoPartitionColumnNonNull() throws IOException {
        List<StorageEntry> entries = new ArrayList<>();
        for (int i = 0; i < 40; i++) {
            entries.add(entry(String.format(Locale.ROOT, "s3://bucket/data/year=2024/part-%03d.parquet", i), 100));
        }
        CountingStubProvider provider = new CountingStubProvider(entries);

        FileList bounded = GlobExpander.expand(
            "s3://bucket/data/" + "**/*.parquet",
            provider,
            null,
            HIVE_ON,
            Integer.MAX_VALUE,
            Integer.MAX_VALUE,
            Integer.MAX_VALUE,
            new ListingExtents(10),
            PlanningMemory.NONE
        );
        FileList complete = GlobExpander.expand(
            "s3://bucket/data/" + "**/*.parquet",
            new CountingStubProvider(entries),
            null,
            HIVE_ON,
            Integer.MAX_VALUE,
            Integer.MAX_VALUE,
            Integer.MAX_VALUE,
            ListingExtents.UNBOUNDED,
            PlanningMemory.NONE
        );

        assertTrue(bounded.isTruncated());
        assertEquals(
            "the column is the dataset's answer either way",
            complete.partitionMetadata().partitionColumns(),
            bounded.partitionMetadata().partitionColumns()
        );
        assertEquals(
            "a complete listing is evidence, and proves it non-null",
            Set.of(),
            complete.partitionMetadata().nullablePartitionColumns()
        );
        assertEquals(
            "a prefix is not, so the column stays unprovable",
            Set.of("year"),
            bounded.partitionMetadata().nullablePartitionColumns()
        );
    }

    /**
     * The positive control for the test above: the same glob and the same provider with no bound reads every key
     * and reports an untruncated listing. Without this, a bound that silently did nothing would still look green.
     */
    public void testUnboundedListingReadsEveryKeyAndIsNotTruncated() throws IOException {
        CountingStubProvider provider = new CountingStubProvider(wideListing(5000));

        FileList result = GlobExpander.expand(
            "s3://bucket/data/*.parquet",
            provider,
            null,
            HIVE_OFF,
            Integer.MAX_VALUE,
            Integer.MAX_VALUE,
            Integer.MAX_VALUE,
            ListingExtents.UNBOUNDED,
            PlanningMemory.NONE
        );

        assertEquals(5000, result.fileCount());
        assertFalse(result.isTruncated());
        assertEquals(5000, provider.keysPulled());
        assertNotNull("a complete multi-file listing still identifies its file set", result.fileSetFingerprint());
    }

    /**
     * A bounded pattern that matches nothing, and that nothing narrowed, lists once.
     *
     * <p>The retry is for a rewrite that missed a folder's spelling. A listing that read to the end of the pattern
     * and found nothing has no rewrite to doubt, so the dataset really holds no match and a second pass buys the
     * same empty answer twice. Counted
     * in keys pulled rather than in calls, because a second pass over the same prefix pulls the same keys again —
     * which is also what a page costs on a paging store.
     */
    public void testABoundedPatternMatchingNothingListsOnce() throws IOException {
        List<StorageEntry> listing = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            listing.add(entry(String.format(Locale.ROOT, "s3://bucket/data/part-%06d.csv", i), 50));
        }
        CountingStubProvider provider = new CountingStubProvider(listing);

        FileList result = GlobExpander.expand(
            "s3://bucket/data/*.parquet",
            provider,
            null,
            HIVE_OFF,
            Integer.MAX_VALUE,
            Integer.MAX_VALUE,
            Integer.MAX_VALUE,
            new ListingExtents(1000),
            PlanningMemory.NONE
        );

        assertEquals("nothing in the fixture matches the pattern", 0, result.fileCount());
        assertFalse("the listing reached the end of the pattern, so the empty answer is complete", result.isTruncated());
        assertEquals("so there is no retry: the ten keys were pulled once, not twice", 10, provider.keysPulled());
    }

    /**
     * The async twin of the test above. The short-circuit is implemented once per code path, so a pin on one says
     * nothing about the other: deleting the async one left every unit and integration suite green.
     */
    public void testABoundedPatternMatchingNothingListsOnceAsync() throws Exception {
        List<StorageEntry> listing = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            listing.add(entry(String.format(Locale.ROOT, "s3://bucket/data/part-%06d.csv", i), 50));
        }
        CountingStubProvider provider = new CountingStubProvider(listing);

        FileList result = expandSync(
            "s3://bucket/data/*.parquet",
            provider,
            null,
            HIVE_OFF,
            Integer.MAX_VALUE,
            Integer.MAX_VALUE,
            Integer.MAX_VALUE,
            1000,
            4,
            () -> false
        );

        assertEquals("nothing in the fixture matches the pattern", 0, result.fileCount());
        assertFalse("the listing reached the end of the pattern, so the empty answer is complete", result.isTruncated());
        assertEquals("so there is no retry: the ten keys were pulled once, not twice", 10, provider.keysPulled());
    }

    /**
     * A bounded page holding nothing the glob matches is not an empty dataset. Reporting one would turn a working
     * query into "matched no files" for any dataset whose first keys happen to be another format.
     */
    public void testBoundedListingReadsPastKeysTheGlobDoesNotMatch() throws IOException {
        List<StorageEntry> listing = new ArrayList<>();
        for (int i = 0; i < 1000; i++) {
            listing.add(entry(String.format(Locale.ROOT, "s3://bucket/data/part-%06d.csv", i), 50));
        }
        listing.add(entry("s3://bucket/data/zzz.parquet", 100));
        CountingStubProvider provider = new CountingStubProvider(listing);

        FileList result = GlobExpander.expand(
            "s3://bucket/data/*.parquet",
            provider,
            null,
            HIVE_OFF,
            Integer.MAX_VALUE,
            Integer.MAX_VALUE,
            Integer.MAX_VALUE,
            new ListingExtents(1000),
            PlanningMemory.NONE
        );

        assertEquals("the file past the bound is still found", 1, result.fileCount());
        assertEquals("s3://bucket/data/zzz.parquet", result.path(0).toString());
        assertFalse("the listing read to the end of the pattern, so its answer is complete", result.isTruncated());
    }

    /**
     * A range filter cannot splice the prefix. Counting the excluded 2024 key toward {@code maxFiles}
     * would fill a bound of 1 before 2025 and leave the listing truncated and empty. Survivors-after-filter
     * keep 2025 on the first pass ({@code keysPulled == 2}) and mark truncated.
     */
    public void testBoundedRangeFilterKeepsTheMatchPastTheExcludedKeys() throws IOException {
        List<StorageEntry> listing = List.of(
            entry("s3://bucket/data/year=2024/a.parquet", 100),
            entry("s3://bucket/data/year=2025/b.parquet", 100)
        );
        var hints = List.of(hint("year", PartitionFilterHintExtractor.Operator.GREATER_THAN_OR_EQUAL, 2025));

        CountingStubProvider provider = new CountingStubProvider(listing);
        FileList result = GlobExpander.expand(
            "s3://bucket/data/year=*/*.parquet",
            provider,
            hints,
            HIVE_ON,
            Integer.MAX_VALUE,
            Integer.MAX_VALUE,
            Integer.MAX_VALUE,
            new ListingExtents(1),
            PlanningMemory.NONE
        );

        assertEquals("the matching file past the bound must still be found", 1, result.fileCount());
        assertEquals("s3://bucket/data/year=2025/b.parquet", result.path(0).toString());
        assertTrue("the bound filled with the later survivor", result.isTruncated());
        assertEquals("value-excluded files must not fill the bound: one pass", 2, provider.keysPulled());
    }

    /**
     * First {@code partition_sample_size} keys can all be value-excluded. Survivors on later pages still
     * fill the bound; the listing never retries unbounded.
     */
    public void testBoundedListingCountsSurvivorsAfterValueFilter() throws IOException {
        List<StorageEntry> listing = new ArrayList<>();
        for (int i = 0; i < 20; i++) {
            listing.add(entry("s3://bucket/data/year=2024/f" + i + ".parquet", 100));
        }
        listing.add(entry("s3://bucket/data/year=2025/keep.parquet", 100));
        var hints = List.of(hint("year", PartitionFilterHintExtractor.Operator.EQUALS, 2025));
        CountingStubProvider provider = new CountingStubProvider(listing);
        FileList result = GlobExpander.expand(
            "s3://bucket/data/year=*/*.parquet",
            provider,
            hints,
            HIVE_ON,
            Integer.MAX_VALUE,
            Integer.MAX_VALUE,
            Integer.MAX_VALUE,
            new ListingExtents(1),
            PlanningMemory.NONE
        );
        assertEquals(1, result.fileCount());
        assertEquals("s3://bucket/data/year=2025/keep.parquet", result.path(0).toString());
        assertTrue("the bound filled with survivors from later pages", result.isTruncated());
        assertEquals(21, provider.keysPulled());
    }

    public void testBoundedListingCountsSurvivorsAfterValueFilterAsync() throws Exception {
        List<StorageEntry> listing = new ArrayList<>();
        for (int i = 0; i < 20; i++) {
            listing.add(entry("s3://bucket/data/year=2024/f" + i + ".parquet", 100));
        }
        listing.add(entry("s3://bucket/data/year=2025/keep.parquet", 100));
        var hints = List.of(hint("year", PartitionFilterHintExtractor.Operator.EQUALS, 2025));
        CountingStubProvider provider = new CountingStubProvider(listing);
        FileList result = expandSync("s3://bucket/data/year=*/*.parquet", provider, hints, HIVE_ON, MAX, MAX, MAX, 1, 4, () -> false);
        assertEquals(1, result.fileCount());
        assertEquals("s3://bucket/data/year=2025/keep.parquet", result.path(0).toString());
        assertTrue("the bound filled with survivors from later pages", result.isTruncated());
        assertEquals(21, provider.keysPulled());
    }

    /**
     * A bounded drain that value-excludes every file still keeps one schema anchor, in the one pass it
     * makes, rather than an empty listing the resolver reports as "matched no files".
     */
    public void testBoundedAllValueExcludedKeepsSchemaAnchor() throws IOException {
        List<StorageEntry> listing = List.of(
            entry("s3://bucket/data/year=2024/a.parquet", 100),
            entry("s3://bucket/data/year=2024/b.parquet", 100)
        );
        var hints = List.of(hint("year", PartitionFilterHintExtractor.Operator.EQUALS, 2099));
        CountingStubProvider provider = new CountingStubProvider(listing);
        FileList result = GlobExpander.expand(
            "s3://bucket/data/year=*/*.parquet",
            provider,
            hints,
            HIVE_ON,
            Integer.MAX_VALUE,
            Integer.MAX_VALUE,
            Integer.MAX_VALUE,
            new ListingExtents(1),
            PlanningMemory.NONE
        );
        assertEquals(1, result.fileCount());
        assertTrue(result.isInferenceAnchor());
        assertEquals(2, provider.keysPulled());
    }

    /**
     * Bounded walk of a surviving subtree larger than {@code max_discovered_files} stops there
     * and marks truncated instead of throwing. {@code maxFiles} is applied after listing order.
     */
    public void testBoundedWalkStopsAtMaxFilesInsteadOfThrowing() throws IOException {
        List<StorageEntry> files = new ArrayList<>();
        files.add(entry("s3://bucket/data/year=2024/old.parquet", 100));
        for (int i = 0; i < 80; i++) {
            files.add(entry("s3://bucket/data/year=2025/f" + i + ".parquet", 100));
        }
        TreeStubProvider provider = new TreeStubProvider(files);
        FileList result = GlobExpander.expand(
            "s3://bucket/data/**",
            provider,
            List.of(hint("year", PartitionFilterHintExtractor.Operator.EQUALS, 2025)),
            HIVE_ON,
            40,
            MAX,
            MAX,
            new ListingExtents(10),
            PlanningMemory.NONE
        );
        assertEquals(10, result.fileCount());
        assertTrue(result.isTruncated());
        assertFalse(result.isInferenceAnchor());
        assertThat(provider.childListedPrefixes, hasItem("s3://bucket/data/"));
        assertThat("must not fall back to a prefix drain of the dataset", provider.listedPrefixes, not(hasItem("s3://bucket/data/")));
        assertFalse("pruned 2024 must not be enumerated", provider.enumeratedFiles.stream().anyMatch(p -> p.contains("year=2024")));
    }

    /**
     * Visit order lists {@code b.parquet} before {@code a.parquet}. The file-set cap is applied after
     * {@code fileOrder} ({@code name}+{@code asc}), so {@code maxFiles=1} keeps {@code a.parquet}.
     * {@code year=2024} is present so the walk prunes and finishes rather than flattening.
     */
    public void testBoundedWalkAppliesListingOrderBeforeMaxFilesCap() throws IOException {
        List<StorageEntry> files = List.of(
            entry("s3://bucket/data/year=2025/b.parquet", 100),
            entry("s3://bucket/data/year=2025/a.parquet", 100),
            entry("s3://bucket/data/year=2024/old.parquet", 100)
        );
        TreeStubProvider provider = new TreeStubProvider(files, false);
        Map<String, Object> config = Map.of(FileOrderConfig.CONFIG_FILE_SORT_BY, "name", FileOrderConfig.CONFIG_FILE_ORDER, "asc");
        FileList result = GlobExpander.expand(
            "s3://bucket/data/**",
            provider,
            List.of(hint("year", PartitionFilterHintExtractor.Operator.EQUALS, 2025)),
            config,
            MAX,
            MAX,
            MAX,
            new ListingExtents(1),
            PlanningMemory.NONE
        );
        assertEquals(1, result.fileCount());
        assertEquals("s3://bucket/data/year=2025/a.parquet", result.path(0).toString());
        assertTrue(result.isTruncated());
        assertThat(provider.childListedPrefixes, hasItem("s3://bucket/data/"));
        assertThat("must not fall back to a prefix drain of the dataset", provider.listedPrefixes, not(hasItem("s3://bucket/data/")));
    }

    /**
     * {@code maxFiles} above {@code max_discovered_files} still stops the collector at the discovery cap.
     */
    public void testBoundedWalkStopsAtDiscoveredFilesLimitWithoutThrowing() throws IOException {
        List<StorageEntry> files = new ArrayList<>();
        files.add(entry("s3://bucket/data/year=2024/old.parquet", 100));
        for (int i = 0; i < 80; i++) {
            files.add(entry("s3://bucket/data/year=2025/f" + i + ".parquet", 100));
        }
        TreeStubProvider provider = new TreeStubProvider(files);
        FileList result = GlobExpander.expand(
            "s3://bucket/data/**",
            provider,
            List.of(hint("year", PartitionFilterHintExtractor.Operator.EQUALS, 2025)),
            HIVE_ON,
            20,
            MAX,
            MAX,
            new ListingExtents(50),
            PlanningMemory.NONE
        );
        assertEquals(20, result.fileCount());
        assertTrue(result.isTruncated());
        assertThat("must not fall back to a prefix drain of the dataset", provider.listedPrefixes, not(hasItem("s3://bucket/data/")));
    }

    /**
     * Bounded walk hitting {@code max_listed_objects} after a full sample marks truncated instead of throwing.
     * Extent and discovery sit above the listed-objects cap so a walk that ignored it would return 40 files.
     */
    public void testBoundedWalkListedObjectsCapTruncatesInsteadOfThrowing() throws IOException {
        List<StorageEntry> files = new ArrayList<>();
        files.add(entry("s3://bucket/data/year=2024/old.parquet", 100));
        for (int i = 0; i < 80; i++) {
            files.add(entry("s3://bucket/data/year=2025/f" + i + ".parquet", 100));
        }
        TreeStubProvider provider = new TreeStubProvider(files);
        FileList result = GlobExpander.expand(
            "s3://bucket/data/**",
            provider,
            List.of(hint("year", PartitionFilterHintExtractor.Operator.EQUALS, 2025)),
            HIVE_ON,
            40,
            MAX,
            15,
            new ListingExtents(50),
            PlanningMemory.NONE
        );
        assertEquals(15, result.fileCount());
        assertTrue(result.isTruncated());
        assertThat("must not fall back to a prefix drain of the dataset", provider.listedPrefixes, not(hasItem("s3://bucket/data/")));
    }

    /**
     * Root-level non-matches can exhaust {@code max_listed_objects} before any glob match. Throw rather
     * than a silent empty truncated listing, and do not list the surviving partition.
     */
    public void testBoundedWalkListedObjectsCapWithNoMatchesThrows() {
        List<StorageEntry> files = new ArrayList<>();
        for (int i = 0; i < 20; i++) {
            files.add(entry("s3://bucket/data/skip" + i + ".txt", 100));
        }
        files.add(entry("s3://bucket/data/year=2024/old.parquet", 100));
        for (int i = 0; i < 80; i++) {
            files.add(entry("s3://bucket/data/year=2025/f" + i + ".parquet", 100));
        }
        TreeStubProvider provider = new TreeStubProvider(files);
        expectThrows(
            ListedObjectsLimitException.class,
            () -> GlobExpander.expand(
                "s3://bucket/data/" + "**/*.parquet",
                provider,
                List.of(hint("year", PartitionFilterHintExtractor.Operator.EQUALS, 2025)),
                HIVE_ON,
                40,
                MAX,
                15,
                new ListingExtents(50),
                PlanningMemory.NONE
            )
        );
        assertThat(
            "truncated walk must not listObjects the surviving partition",
            provider.listedPrefixes,
            not(hasItem("s3://bucket/data/year=2025/"))
        );
        assertThat(
            "truncated walk must not listChildren the surviving partition",
            provider.childListedPrefixes,
            not(hasItem("s3://bucket/data/year=2025/"))
        );
        assertEquals(
            "root listed once; a truncated empty retry would list it again",
            1,
            Collections.frequency(provider.childListedPrefixes, "s3://bucket/data/")
        );
    }

    /**
     * Truncated walk sample can omit a type-widening folder the directory listing already saw. Keep the
     * walked sample rather than prefix-draining unfiltered, and publish the walk-seen type.
     */
    public void testBoundedWalkTruncationKeepsValueFilterOnTypeWiden() throws IOException {
        List<StorageEntry> files = new ArrayList<>();
        files.add(entry("s3://bucket/data/year=2024/month=01/old.parquet", 100));
        for (int i = 0; i < 30; i++) {
            files.add(entry("s3://bucket/data/year=2025/month=01/f" + i + ".parquet", 100));
        }
        files.add(entry("s3://bucket/data/year=2025/month=abc/x.parquet", 100));
        TreeStubProvider provider = new TreeStubProvider(files);
        FileList result = GlobExpander.expand(
            "s3://bucket/data/year=*/month=*/*.parquet",
            provider,
            List.of(
                hint("year", PartitionFilterHintExtractor.Operator.EQUALS, 2025),
                hint("month", PartitionFilterHintExtractor.Operator.NOT_EQUALS, "zzz")
            ),
            HIVE_ON,
            20,
            MAX,
            MAX,
            new ListingExtents(10),
            PlanningMemory.NONE
        );
        assertEquals(10, result.fileCount());
        assertTrue(result.isTruncated());
        assertThat("must not fall back to a prefix drain of the dataset", provider.listedPrefixes, not(hasItem("s3://bucket/data/")));
        assertFalse("pruned 2024 must not be enumerated", provider.enumeratedFiles.stream().anyMatch(p -> p.contains("year=2024")));
        for (int i = 0; i < result.fileCount(); i++) {
            assertThat(result.path(i).toString(), containsString("year=2025"));
        }
        assertEquals(DataType.KEYWORD, result.partitionMetadata().partitionColumns().get("month"));
    }

    /**
     * A completed walk sliced to {@code maxFiles} must keep the sample schema. Overlaying later folders
     * would publish KEYWORD for a one-file INTEGER sample.
     */
    public void testCompletedWalkMaxFilesSliceKeepsSampleSchema() throws IOException {
        List<StorageEntry> files = List.of(
            entry("s3://bucket/data/year=2025/code=001/a.parquet", 100),
            entry("s3://bucket/data/year=2025/code=ABC/b.parquet", 100)
        );
        TreeStubProvider provider = new TreeStubProvider(files);
        FileList result = GlobExpander.expand(
            "s3://bucket/data/**",
            provider,
            List.of(hint("year", PartitionFilterHintExtractor.Operator.EQUALS, 2025)),
            HIVE_ON,
            40,
            MAX,
            MAX,
            new ListingExtents(1),
            PlanningMemory.NONE
        );
        assertEquals(1, result.fileCount());
        assertTrue(result.isTruncated());
        assertEquals(DataType.INTEGER, result.partitionMetadata().partitionColumns().get("code"));
    }

    public void testUnboundedWalkStillThrowsAtDiscoveredFilesLimit() {
        List<StorageEntry> files = new ArrayList<>();
        files.add(entry("s3://bucket/data/year=2024/old.parquet", 100));
        for (int i = 0; i < 80; i++) {
            files.add(entry("s3://bucket/data/year=2025/f" + i + ".parquet", 100));
        }
        TreeStubProvider provider = new TreeStubProvider(files);
        expectThrows(
            DiscoveredFilesLimitException.class,
            () -> GlobExpander.expand(
                "s3://bucket/data/**",
                provider,
                List.of(hint("year", PartitionFilterHintExtractor.Operator.EQUALS, 2025)),
                HIVE_ON,
                40,
                MAX
            )
        );
        assertThat(provider.childListedPrefixes, hasItem("s3://bucket/data/"));
    }

    /**
     * {@code _file.*} promotion of a schema-inference stash is only sound over a listing that saw the
     * whole pattern: the first reject is then a well-defined choice. A bound that fills with files the
     * hint drops has not seen the rest; a match may sit past it. So those files do not fill the bound,
     * any more than value-excluded keys do: the drain keeps going to the files the hint keeps, in one
     * pass and without a second, unbounded listing. FIRST_FILE_WINS would otherwise infer schema from
     * a file the query excluded.
     */
    public void testBoundedFileHintRejectsDoNotFillTheBound() throws IOException {
        List<StorageEntry> listing = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            listing.add(entry(String.format(Locale.ROOT, "s3://bucket/data/file%02d.parquet", i), 10));
        }
        for (int i = 10; i < 15; i++) {
            listing.add(entry(String.format(Locale.ROOT, "s3://bucket/data/file%02d.parquet", i), 100));
        }
        var hints = List.of(hint(FileMetadataColumns.SIZE, PartitionFilterHintExtractor.Operator.GREATER_THAN, 50));

        CountingStubProvider boundedProvider = new CountingStubProvider(listing);
        FileList bounded = GlobExpander.expand(
            "s3://bucket/data/*.parquet",
            boundedProvider,
            hints,
            HIVE_OFF,
            Integer.MAX_VALUE,
            Integer.MAX_VALUE,
            Integer.MAX_VALUE,
            new ListingExtents(8),
            PlanningMemory.NONE
        );

        CountingStubProvider unboundedProvider = new CountingStubProvider(listing);
        FileList unbounded = GlobExpander.expand(
            "s3://bucket/data/*.parquet",
            unboundedProvider,
            hints,
            HIVE_OFF,
            Integer.MAX_VALUE,
            Integer.MAX_VALUE,
            Integer.MAX_VALUE,
            ListingExtents.UNBOUNDED,
            PlanningMemory.NONE
        );

        assertEquals("the five files past the bound that survive _file.size > 50", 5, bounded.fileCount());
        assertEquals(5, unbounded.fileCount());
        assertEquals("s3://bucket/data/file10.parquet", bounded.path(0).toString());
        assertEquals("the first file of the bounded listing equals the unbounded listing's", unbounded.path(0), bounded.path(0));
        assertFalse("five survivors under a bound of 8: the drain read to the end of the pattern", bounded.isTruncated());
        assertFalse(bounded.isInferenceAnchor());
        assertEquals("one pass, no retry", 15, boundedProvider.keysPulled());
        assertEquals("an unbounded pass lists once", 15, unboundedProvider.keysPulled());
        for (int i = 0; i < bounded.fileCount(); i++) {
            assertEquals("index " + i, unbounded.path(i), bounded.path(i));
            assertEquals(100L, bounded.size(i));
        }
    }

    /**
     * The bound is on the files the {@code _file.*} hint keeps. Ten rejects, then five keeps under a bound of 3:
     * the drain stops at the third keep, truncated, having pulled thirteen keys once. Sync and async.
     */
    public void testBoundedFileHintStopsAtTheBoundOfSurvivors() throws Exception {
        List<StorageEntry> listing = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            listing.add(entry(String.format(Locale.ROOT, "s3://bucket/data/file%02d.parquet", i), 10));
        }
        for (int i = 10; i < 15; i++) {
            listing.add(entry(String.format(Locale.ROOT, "s3://bucket/data/file%02d.parquet", i), 100));
        }
        var hints = List.of(hint(FileMetadataColumns.SIZE, PartitionFilterHintExtractor.Operator.GREATER_THAN, 50));

        CountingStubProvider syncProvider = new CountingStubProvider(listing);
        FileList sync = GlobExpander.expand(
            "s3://bucket/data/*.parquet",
            syncProvider,
            hints,
            HIVE_OFF,
            MAX,
            MAX,
            MAX,
            new ListingExtents(3),
            PlanningMemory.NONE
        );
        CountingStubProvider asyncProvider = new CountingStubProvider(listing);
        FileList async = expandSync("s3://bucket/data/*.parquet", asyncProvider, hints, HIVE_OFF, MAX, MAX, MAX, 3, 4, () -> false);

        for (FileList result : List.of(sync, async)) {
            assertEquals(
                List.of("s3://bucket/data/file10.parquet", "s3://bucket/data/file11.parquet", "s3://bucket/data/file12.parquet"),
                paths(result)
            );
            assertTrue(result.isTruncated());
        }
        assertEquals(13, syncProvider.keysPulled());
        assertEquals(13, asyncProvider.keysPulled());
    }

    /**
     * A glob with no bare {@code *} level and no {@code key=} segment is not value-filtered in the drain; the closed
     * range is applied by the folder post-filter. Thirty out-of-range files sort first. They must not fill the bound (the listing would be
     * empty and truncated) nor count toward {@code max_discovered_files}: the drain stops counting them and keeps
     * going to the day the range keeps. Thirty is not a multiple of the bound, so the two days share a batch and
     * the bound is still four files of the day asked for. One pass, sync and async.
     */
    public void testBoundedPostFilterRejectsDoNotFillTheBound() throws Exception {
        List<StorageEntry> listing = new ArrayList<>();
        for (int i = 0; i < 30; i++) {
            listing.add(entry(String.format(Locale.ROOT, "s3://bucket/data/day=17/f%02d.parquet", i), 100));
        }
        for (int i = 0; i < 30; i++) {
            listing.add(entry(String.format(Locale.ROOT, "s3://bucket/data/day=18/f%02d.parquet", i), 100));
        }
        var hints = List.of(
            hint("day", PartitionFilterHintExtractor.Operator.GREATER_THAN_OR_EQUAL, 18),
            hint("day", PartitionFilterHintExtractor.Operator.LESS_THAN_OR_EQUAL, 18)
        );

        CountingStubProvider syncProvider = new CountingStubProvider(listing);
        FileList sync = GlobExpander.expand(
            "s3://bucket/data/d*/*.parquet",
            syncProvider,
            hints,
            HIVE_ON,
            8,
            MAX,
            MAX,
            new ListingExtents(4),
            PlanningMemory.NONE
        );
        CountingStubProvider asyncProvider = new CountingStubProvider(listing);
        FileList async = expandSync("s3://bucket/data/d*/*.parquet", asyncProvider, hints, HIVE_ON, 8, MAX, MAX, 4, 4, () -> false);

        for (FileList result : List.of(sync, async)) {
            assertEquals(4, result.fileCount());
            assertTrue(paths(result).stream().allMatch(p -> p.contains("day=18")));
            assertEquals("s3://bucket/data/day=18/f00.parquet", result.path(0).toString());
            assertTrue(result.isTruncated());
        }
        assertEquals("thirty passed over, four kept, one pass", 34, syncProvider.keysPulled());
        assertEquals(34, asyncProvider.keysPulled());
    }

    /**
     * Same shape with nothing in range: the drain reads to the end, so the miss is conclusive. The files are
     * judged together and one of them is kept as the schema anchor rather than an empty listing the resolver
     * reports as "matched no files". Thirty files against a {@code max_discovered_files} of 8 do not throw: none
     * of them is a file the listing keeps. Bounded, unbounded and async answer the same.
     */
    public void testPostFilterKeepingNothingReturnsASchemaAnchor() throws Exception {
        List<StorageEntry> listing = new ArrayList<>();
        for (int i = 0; i < 30; i++) {
            listing.add(entry(String.format(Locale.ROOT, "s3://bucket/data/day=17/f%02d.parquet", i), 100));
        }
        var hints = List.of(
            hint("day", PartitionFilterHintExtractor.Operator.GREATER_THAN_OR_EQUAL, 18),
            hint("day", PartitionFilterHintExtractor.Operator.LESS_THAN_OR_EQUAL, 18)
        );
        for (ListingExtents extents : List.of(new ListingExtents(4), ListingExtents.UNBOUNDED)) {
            CountingStubProvider provider = new CountingStubProvider(listing);
            FileList result = GlobExpander.expand(
                "s3://bucket/data/d*/*.parquet",
                provider,
                hints,
                HIVE_ON,
                8,
                MAX,
                MAX,
                extents,
                PlanningMemory.NONE
            );
            CountingStubProvider asyncProvider = new CountingStubProvider(listing);
            FileList async = expandSync(
                "s3://bucket/data/d*/*.parquet",
                asyncProvider,
                hints,
                HIVE_ON,
                8,
                MAX,
                MAX,
                extents.maxFiles(),
                4,
                () -> false
            );
            for (FileList list : List.of(result, async)) {
                assertEquals(1, list.fileCount());
                assertEquals("s3://bucket/data/day=17/f00.parquet", list.path(0).toString());
                assertTrue(list.isInferenceAnchor());
                assertFalse(list.isTruncated());
            }
            assertEquals(30, provider.keysPulled());
        }
    }

    /**
     * The discovery cap is on the files a listing keeps. A {@code max_discovered_files} below both the bound and
     * the out-of-range folder that sorts first must not fail a listing whose kept files fit: bounded and unbounded.
     * One more in-range file than the cap still throws.
     */
    public void testPostFilterRejectsDoNotCountTowardTheDiscoveryCap() throws IOException {
        List<StorageEntry> listing = new ArrayList<>();
        for (int i = 0; i < 6; i++) {
            listing.add(entry("s3://bucket/data/day=17/f" + i + ".parquet", 100));
        }
        for (int i = 0; i < 3; i++) {
            listing.add(entry("s3://bucket/data/day=18/f" + i + ".parquet", 100));
        }
        var hints = List.of(
            hint("day", PartitionFilterHintExtractor.Operator.GREATER_THAN_OR_EQUAL, 18),
            hint("day", PartitionFilterHintExtractor.Operator.LESS_THAN_OR_EQUAL, 18)
        );
        for (ListingExtents extents : List.of(new ListingExtents(8), ListingExtents.UNBOUNDED)) {
            FileList result = GlobExpander.expand(
                "s3://bucket/data/d*/*.parquet",
                new CountingStubProvider(listing),
                hints,
                HIVE_ON,
                3,
                MAX,
                MAX,
                extents,
                PlanningMemory.NONE
            );
            assertEquals(
                List.of("s3://bucket/data/day=18/f0.parquet", "s3://bucket/data/day=18/f1.parquet", "s3://bucket/data/day=18/f2.parquet"),
                paths(result)
            );
            assertFalse(result.isTruncated());
            expectThrows(
                DiscoveredFilesLimitException.class,
                () -> GlobExpander.expand(
                    "s3://bucket/data/d*/*.parquet",
                    new CountingStubProvider(listing),
                    hints,
                    HIVE_ON,
                    2,
                    MAX,
                    MAX,
                    extents,
                    PlanningMemory.NONE
                )
            );
        }
    }

    /**
     * Files a bounded drain stopped counting are still the post-filter's to decide once it reads to the end,
     * because that pass types a folder level over the files it is given: {@code day=abc} makes {@code day} a
     * keyword, an integer range no longer decides, and every file is kept. The bound still holds: the listing is
     * the first three of them, a prefix, and a {@code max_discovered_files} the sample fits under does not fail it.
     * Unbounded, all seven are the listing and answer to the cap.
     */
    public void testBoundedPostFilterUncountedFilesReturnWhenTheTypeWidens() throws IOException {
        List<StorageEntry> listing = new ArrayList<>();
        for (int i = 0; i < 6; i++) {
            listing.add(entry("s3://bucket/data/day=17/f" + i + ".parquet", 100));
        }
        listing.add(entry("s3://bucket/data/day=abc/g.parquet", 100));
        var hints = List.of(
            hint("day", PartitionFilterHintExtractor.Operator.GREATER_THAN_OR_EQUAL, 18),
            hint("day", PartitionFilterHintExtractor.Operator.LESS_THAN_OR_EQUAL, 18)
        );

        FileList result = GlobExpander.expand(
            "s3://bucket/data/d*/*.parquet",
            new CountingStubProvider(listing),
            hints,
            HIVE_ON,
            MAX,
            MAX,
            MAX,
            new ListingExtents(3),
            PlanningMemory.NONE
        );
        FileList unbounded = GlobExpander.expand(
            "s3://bucket/data/d*/*.parquet",
            new CountingStubProvider(listing),
            hints,
            HIVE_ON,
            MAX,
            MAX,
            MAX,
            ListingExtents.UNBOUNDED,
            PlanningMemory.NONE
        );
        assertEquals(7, unbounded.fileCount());
        assertFalse(unbounded.isTruncated());
        assertEquals(paths(unbounded).subList(0, 3), paths(result));
        assertTrue(result.isTruncated());

        FileList capped = GlobExpander.expand(
            "s3://bucket/data/d*/*.parquet",
            new CountingStubProvider(listing),
            hints,
            HIVE_ON,
            5,
            MAX,
            MAX,
            new ListingExtents(3),
            PlanningMemory.NONE
        );
        assertEquals(paths(result), paths(capped));
        expectThrows(
            DiscoveredFilesLimitException.class,
            () -> GlobExpander.expand(
                "s3://bucket/data/d*/*.parquet",
                new CountingStubProvider(listing),
                hints,
                HIVE_ON,
                5,
                MAX,
                MAX,
                ListingExtents.UNBOUNDED,
                PlanningMemory.NONE
            )
        );
    }

    /**
     * The files a wider type brings back are found only when the listing is put together, after a bounded drain
     * has stopped on the three it counted. They must not be held against {@code max_discovered_files} there: the
     * sample is three files and the cap is five, whatever else the drain passed over.
     */
    public void testBoundedPostFilterWidenedTypeStaysUnderTheDiscoveryCap() throws IOException {
        List<StorageEntry> listing = new ArrayList<>();
        for (int i = 0; i < 6; i++) {
            listing.add(entry("s3://bucket/data/day=17/f" + i + ".parquet", 100));
        }
        listing.add(entry("s3://bucket/data/day=abc/g.parquet", 100));
        listing.add(entry("s3://bucket/data/day=18/h0.parquet", 100));
        listing.add(entry("s3://bucket/data/day=18/h1.parquet", 100));
        listing.add(entry("s3://bucket/data/day=18/h2.parquet", 100));
        var hints = List.of(
            hint("day", PartitionFilterHintExtractor.Operator.GREATER_THAN_OR_EQUAL, 18),
            hint("day", PartitionFilterHintExtractor.Operator.LESS_THAN_OR_EQUAL, 18)
        );
        CountingStubProvider provider = new CountingStubProvider(listing);
        FileList result = GlobExpander.expand(
            "s3://bucket/data/d*/*.parquet",
            provider,
            hints,
            HIVE_ON,
            5,
            MAX,
            MAX,
            new ListingExtents(3),
            PlanningMemory.NONE
        );
        assertEquals(3, result.fileCount());
        assertTrue(result.isTruncated());
        assertEquals("stopped at the third file counted", 9, provider.keysPulled());
    }

    /**
     * A batch of folder values can type differently from the whole level: {@code x=-1} with a value above
     * {@code Long.MAX_VALUE} has no common numeric type and is a keyword, which a numeric range cannot decide, so
     * typed as a pair both files look kept. With {@code x=99.5} the three are doubles and only that one is in
     * range. The drain counts a file only when it passes typed alone, which no sibling can change, so neither a
     * cap of 2 nor a bound of 3 is spent on the two files the listing drops.
     */
    public void testPostFilterCountDoesNotDependOnWhichFilesShareABatch() throws IOException {
        List<StorageEntry> listing = List.of(
            entry("s3://bucket/data/x=-1/a.parquet", 100),
            entry("s3://bucket/data/x=9223372036854776008/b.parquet", 100),
            entry("s3://bucket/data/x=99.5/c.parquet", 100),
            entry("s3://bucket/data/x=99.75/d.parquet", 100)
        );
        var hints = List.of(
            hint("x", PartitionFilterHintExtractor.Operator.GREATER_THAN_OR_EQUAL, 99),
            hint("x", PartitionFilterHintExtractor.Operator.LESS_THAN_OR_EQUAL, 100)
        );
        for (ListingExtents extents : List.of(new ListingExtents(3), ListingExtents.UNBOUNDED)) {
            FileList result = GlobExpander.expand(
                "s3://bucket/data/x*/*.parquet",
                new CountingStubProvider(listing),
                hints,
                HIVE_ON,
                2,
                MAX,
                MAX,
                extents,
                PlanningMemory.NONE
            );
            assertEquals(List.of("s3://bucket/data/x=99.5/c.parquet", "s3://bucket/data/x=99.75/d.parquet"), paths(result));
            assertFalse(result.isTruncated());
        }
    }

    /**
     * Integer {@code month == 7} leaves {@code month=*}, so the listing is the whole glob and partition
     * detection folds over every matching file. A splice of {@code month=7} would have listed an empty
     * prefix and, even after retry, risked typing {@code year} from a prefix of that listing.
     */
    public void testIntegerMonthHintTypesPartitionsFromEveryMatchingFile() throws IOException {
        List<StorageEntry> listing = List.of(
            entry("s3://bucket/data/year=2024/month=07/a.parquet", 100),
            entry("s3://bucket/data/year=abc/month=07/b.parquet", 100)
        );
        var hints = List.of(hint("month", PartitionFilterHintExtractor.Operator.EQUALS, 7));

        FileList result = GlobExpander.expand(
            "s3://bucket/data/year=*/month=*/*.parquet",
            new CountingStubProvider(listing),
            hints,
            HIVE_ON,
            MAX,
            MAX
        );

        assertEquals("both typed month=07 files are returned", 2, result.fileCount());
        assertFalse(result.isTruncated());
        assertEquals(
            "year is typed from every matching path, not from the first one",
            DataType.KEYWORD,
            result.partitionMetadata().partitionColumns().get("year")
        );
    }

    /**
     * String {@code region == "west"} splices {@code region=west}. The on-disk folder is {@code region=w%65st}
     * (an extra-escaped {@code e}); the spliced prefix is empty. The Hive retry lists the original glob under the
     * same bound of 1: a sample that came back empty is still a sample, so it is one file, truncated, and
     * {@code year} is typed from what the sample visited, as for any other bounded listing.
     */
    public void testRelistAfterANarrowingThatMatchedNothingKeepsTheBound() throws IOException {
        List<StorageEntry> listing = List.of(
            entry("s3://bucket/data/year=2024/region=w%65st/a.parquet", 100),
            entry("s3://bucket/data/year=abc/region=w%65st/b.parquet", 100)
        );
        var hints = List.of(hint("region", PartitionFilterHintExtractor.Operator.EQUALS, "west"));

        FileList result = GlobExpander.expand(
            "s3://bucket/data/year=*/region=*/*.parquet",
            new CountingStubProvider(listing),
            hints,
            HIVE_ON,
            Integer.MAX_VALUE,
            Integer.MAX_VALUE,
            Integer.MAX_VALUE,
            new ListingExtents(1),
            PlanningMemory.NONE
        );

        assertEquals("the re-list keeps the bound", 1, result.fileCount());
        assertEquals("s3://bucket/data/year=2024/region=w%65st/a.parquet", result.path(0).toString());
        assertTrue(result.isTruncated());
        assertEquals(
            "year is typed from the sample, like any bounded listing",
            DataType.INTEGER,
            result.partitionMetadata().partitionColumns().get("year")
        );
    }

    /**
     * The splice-miss retry must not enumerate what the hints match. Forty files sit under the folder the splice
     * missed; with {@code max_discovered_files} at 10 an unbounded re-list throws, the bounded one returns its sample.
     */
    public void testRelistAfterASpliceMissStaysUnderTheDiscoveryCap() throws Exception {
        List<StorageEntry> listing = new ArrayList<>();
        for (int i = 0; i < 40; i++) {
            listing.add(entry(String.format(Locale.ROOT, "s3://bucket/data/year=2024/region=w%%65st/f%02d.parquet", i), 100));
        }
        var hints = List.of(hint("region", PartitionFilterHintExtractor.Operator.EQUALS, "west"));

        FileList sync = GlobExpander.expand(
            "s3://bucket/data/year=*/region=*/*.parquet",
            new CountingStubProvider(listing),
            hints,
            HIVE_ON,
            10,
            MAX,
            MAX,
            new ListingExtents(3),
            PlanningMemory.NONE
        );
        FileList async = expandSync(
            "s3://bucket/data/year=*/region=*/*.parquet",
            new CountingStubProvider(listing),
            hints,
            HIVE_ON,
            10,
            MAX,
            MAX,
            3,
            4,
            () -> false
        );
        for (FileList result : List.of(sync, async)) {
            assertEquals(3, result.fileCount());
            assertTrue(result.isTruncated());
            assertFalse(result.isInferenceAnchor());
        }
        expectThrows(
            DiscoveredFilesLimitException.class,
            () -> GlobExpander.expand(
                "s3://bucket/data/year=*/region=*/*.parquet",
                new CountingStubProvider(listing),
                hints,
                HIVE_ON,
                10,
                MAX,
                MAX,
                ListingExtents.UNBOUNDED,
                PlanningMemory.NONE
            )
        );
    }

    /**
     * A bounded splice-miss retry that keeps nothing still answers with a schema anchor, not an empty listing the
     * resolver would report as "matched no files": the retry read to the end, so the all-excluded prune is trusted.
     * The unbounded retry answered the same; this pins that keeping the bound did not lose the anchor.
     */
    public void testRelistAfterASpliceMissKeepingNothingReturnsASchemaAnchor() throws Exception {
        List<StorageEntry> listing = new ArrayList<>();
        for (int i = 0; i < 6; i++) {
            listing.add(entry("s3://bucket/data/year=2024/region=east/f" + i + ".parquet", 100));
        }
        var hints = List.of(hint("region", PartitionFilterHintExtractor.Operator.EQUALS, "west"));

        FileList sync = GlobExpander.expand(
            "s3://bucket/data/year=*/region=*/*.parquet",
            new CountingStubProvider(listing),
            hints,
            HIVE_ON,
            3,
            MAX,
            MAX,
            new ListingExtents(2),
            PlanningMemory.NONE
        );
        FileList async = expandSync(
            "s3://bucket/data/year=*/region=*/*.parquet",
            new CountingStubProvider(listing),
            hints,
            HIVE_ON,
            3,
            MAX,
            MAX,
            2,
            4,
            () -> false
        );
        for (FileList result : List.of(sync, async)) {
            assertEquals(1, result.fileCount());
            assertTrue(result.isInferenceAnchor());
            assertFalse(result.isTruncated());
        }
    }

    /**
     * A brace-enumerable pattern probes each candidate and returns every match, honouring no file-set extent. Its
     * listing is therefore never a prefix, and partition detection folds over all of it.
     */
    public void testEnumeratedCandidatesTypePartitionsFromEveryMatch() throws IOException {
        StubProvider provider = new StubProvider(List.of());
        provider.existingPaths.add("s3://bucket/data/year=2024/f.parquet");
        provider.existingPaths.add("s3://bucket/data/year=abc/f.parquet");

        FileList result = GlobExpander.expand(
            "s3://bucket/data/year={2024,abc}/f.parquet",
            provider,
            null,
            HIVE_ON,
            Integer.MAX_VALUE,
            Integer.MAX_VALUE,
            Integer.MAX_VALUE,
            new ListingExtents(1),
            PlanningMemory.NONE
        );

        assertEquals(2, result.fileCount());
        assertEquals(
            "year is typed from both candidates, whatever the partition sample says",
            DataType.KEYWORD,
            result.partitionMetadata().partitionColumns().get("year")
        );
    }

    /** Partition columns come from the paths visited, so a bound decides them along with the file set. */
    public void testBoundedListingDetectsPartitionsFromTheKeysItVisited() throws IOException {
        List<StorageEntry> listing = new ArrayList<>();
        for (int i = 0; i < 1000; i++) {
            listing.add(entry(String.format(Locale.ROOT, "s3://bucket/data/year=2024/f-%04d.parquet", i), 100));
        }
        listing.add(entry("s3://bucket/data/year=2025/late.parquet", 100));
        CountingStubProvider provider = new CountingStubProvider(listing);

        FileList result = GlobExpander.expand(
            "s3://bucket/data/" + "**/*.parquet",
            provider,
            null,
            HIVE_ON,
            Integer.MAX_VALUE,
            Integer.MAX_VALUE,
            Integer.MAX_VALUE,
            new ListingExtents(1000),
            PlanningMemory.NONE
        );

        assertTrue(result.isTruncated());
        assertNotNull("the column is still detected from the keys that were read", result.partitionMetadata());
        assertEquals(Set.of("year"), result.partitionMetadata().partitionColumns().keySet());
        assertEquals(1000, provider.keysPulled());
    }

    /**
     * A bounded drain must not ask the iterator for another entry once it has reached the bound. On a paging store
     * {@code hasNext()} is the call that fetches the next page, so asking once too often turns a one-page listing
     * into two requests - the saving the bound exists for, spent on a page that is then discarded.
     */
    public void testBoundedListingDoesNotAskPastTheBound() throws IOException {
        List<StorageEntry> listing = new ArrayList<>();
        for (int i = 0; i < 1005; i++) {
            listing.add(entry(String.format(Locale.ROOT, "s3://bucket/data/f-%04d.parquet", i), 100));
        }
        CountingStubProvider provider = new CountingStubProvider(listing);

        FileList result = GlobExpander.expand(
            "s3://bucket/data/" + "**/*.parquet",
            provider,
            null,
            HIVE_ON,
            Integer.MAX_VALUE,
            Integer.MAX_VALUE,
            Integer.MAX_VALUE,
            new ListingExtents(1000),
            PlanningMemory.NONE
        );

        assertTrue(result.isTruncated());
        assertEquals(1000, provider.keysPulled());
        assertEquals("the drain must stop asking at the bound, not one call past it", 1000, provider.hasNextCalls());
    }

    /**
     * The one user-visible way a bounded answer is narrower than an unbounded one: a partition column's type
     * comes from the values seen, so a column that is integral within the bound and non-numeric beyond it types
     * differently. The unbounded expansion over the same listing is the control.
     */
    public void testBoundedListingTypesPartitionColumnsFromTheValuesItVisited() throws IOException {
        List<StorageEntry> listing = new ArrayList<>();
        for (int i = 0; i < 1000; i++) {
            listing.add(entry(String.format(Locale.ROOT, "s3://bucket/data/year=2024/f-%04d.parquet", i), 100));
        }
        listing.add(entry("s3://bucket/data/year=unknown/late.parquet", 100));

        FileList bounded = GlobExpander.expand(
            "s3://bucket/data/" + "**/*.parquet",
            new CountingStubProvider(listing),
            null,
            HIVE_ON,
            Integer.MAX_VALUE,
            Integer.MAX_VALUE,
            Integer.MAX_VALUE,
            new ListingExtents(1000),
            PlanningMemory.NONE
        );
        FileList unbounded = GlobExpander.expand(
            "s3://bucket/data/" + "**/*.parquet",
            new CountingStubProvider(listing),
            null,
            HIVE_ON,
            Integer.MAX_VALUE,
            Integer.MAX_VALUE,
            Integer.MAX_VALUE,
            ListingExtents.UNBOUNDED,
            PlanningMemory.NONE
        );

        assertTrue(bounded.isTruncated());
        assertFalse(unbounded.isTruncated());
        assertEquals(Set.of("year"), bounded.partitionMetadata().partitionColumns().keySet());
        assertEquals(Set.of("year"), unbounded.partitionMetadata().partitionColumns().keySet());
        assertEquals(
            "the value that widens the type is beyond the bound",
            DataType.KEYWORD,
            unbounded.partitionMetadata().partitionColumns().get("year")
        );
        assertNotEquals(
            "a bounded listing must type from the prefix, not the dataset",
            DataType.KEYWORD,
            bounded.partitionMetadata().partitionColumns().get("year")
        );
    }

    /**
     * The property that keeps FIRST_FILE_WINS's answer identical under a bound: the anchor it reads is the file
     * at index 0, a bound keeps a prefix in listing order, and the compacted encodings reproduce each file at the
     * index it was listed at. So the bounded and unbounded enumerations must agree on index 0 — and on every
     * index the bounded one has — even though only the unbounded one is compacted.
     */
    public void testBoundedExpansionAgreesWithAnUnboundedOneOnEveryIndexItHas() throws IOException {
        List<StorageEntry> entries = new ArrayList<>();
        for (int i = 0; i < 3000; i++) {
            entries.add(entry(String.format(Locale.ROOT, "s3://bucket/data/year=2024/month=%02d/f-%05d.parquet", i % 12 + 1, i), 100));
        }
        String pattern = "s3://bucket/data/" + "**/*.parquet";
        StoragePath storagePath = StoragePath.of(pattern);

        FileList bounded = GlobExpander.expandAndCompact(
            pattern,
            new CountingStubProvider(entries),
            null,
            HIVE_ON,
            storagePath,
            Integer.MAX_VALUE,
            Integer.MAX_VALUE,
            Integer.MAX_VALUE,
            new ListingExtents(1000),
            PlanningMemory.NONE
        );
        FileList full = GlobExpander.expandAndCompact(
            pattern,
            new CountingStubProvider(entries),
            null,
            HIVE_ON,
            storagePath,
            Integer.MAX_VALUE,
            Integer.MAX_VALUE,
            Integer.MAX_VALUE,
            ListingExtents.UNBOUNDED,
            PlanningMemory.NONE
        );

        assertTrue(bounded.isTruncated());
        assertFalse(full.isTruncated());
        assertEquals(3000, full.fileCount());
        assertEquals(1000, bounded.fileCount());
        assertEquals("the anchor FIRST_FILE_WINS reads must not move", full.path(0), bounded.path(0));
        for (int i = 0; i < bounded.fileCount(); i++) {
            assertEquals("index " + i + " must name the same file in both", full.path(i), bounded.path(i));
        }
    }

    /**
     * A comma-separated location reserves for every entry it retains, like any other. Each segment is its own walk, so
     * a reserver that reached the single-glob path but not this one left a comma list charged for none of its files -
     * and the resolver's top-up subtracts the reservation it assumes the walk took, so the shortfall became an
     * under-charge of one allowance per file rather than merely a missing one.
     */
    public void testACommaSeparatedListingReservesForEveryEntry() throws IOException {
        CountingStubProvider provider = new CountingStubProvider(wideListing(4000));
        List<Long> reservations = new ArrayList<>();

        FileList listed = GlobExpander.expand(
            "s3://bucket/data/part-00*.parquet,s3://bucket/data/part-01*.parquet",
            provider,
            null,
            Map.of(),
            MAX,
            MAX,
            MAX,
            ListingExtents.UNBOUNDED,
            reservations::add
        );

        assertThat("the fixture must actually match through both segments", listed.fileCount(), greaterThan(0));
        long reserved = reservations.stream().mapToLong(Long::longValue).sum();
        assertEquals(
            "one allowance per retained entry, summed over the segments",
            listed.fileCount() * FileList.LISTING_BYTES_PER_ENTRY,
            reserved
        );
    }

    /**
     * A cancelled query stops its listing. Listing a large dataset is many sequential page requests, and nothing
     * downstream of the walk can shorten it - so without this a cancelled query keeps paying for pages whose result
     * is thrown away, twice over where a bounded attempt is followed by a full one.
     * <p>
     * The provider's own object count is what shows it: the walk is abandoned partway, so the keys past that point
     * were never listed. Cancelled after the first batch rather than before the first key, so this cannot pass by
     * refusing to start.
     */
    public void testACancelledListingStopsWalking() {
        CountingStubProvider provider = new CountingStubProvider(wideListing(5000));
        AtomicInteger reservations = new AtomicInteger();
        // Cancelled once the walk has reserved its first batch, so it has genuinely started.
        BooleanSupplier cancelled = () -> reservations.get() > 0;

        expectThrows(
            TaskCancelledException.class,
            () -> GlobExpander.expand(
                "s3://bucket/data/*.parquet",
                provider,
                null,
                Map.of(),
                MAX,
                MAX,
                MAX,
                ListingExtents.UNBOUNDED,
                bytes -> reservations.incrementAndGet(),
                cancelled
            )
        );
        assertThat("it stopped partway rather than listing the whole dataset first", provider.keysPulled(), lessThan(5000));
    }

    /**
     * Cancellation must abort a flat listing that keeps nothing. The drain tests cancel before
     * {@code hasNext()} so a glob whose remaining keys do not match ({@code *.parquet} over {@code .json})
     * does not fetch the next LIST page. {@code hasNextCalls() == 1} pins that order: cancel-after-hasNext
     * would still pull one key but would already have a second page in flight. Cancel after the first key,
     * so this cannot pass by refusing to start.
     */
    public void testACancelledListingStopsWalkingNonMatchingKeys() {
        List<StorageEntry> jsonOnly = new ArrayList<>(5000);
        for (int i = 0; i < 5000; i++) {
            jsonOnly.add(entry(String.format(Locale.ROOT, "s3://bucket/data/part-%06d.json", i), 100));
        }
        CountingStubProvider provider = new CountingStubProvider(jsonOnly);
        BooleanSupplier cancelled = () -> provider.keysPulled() > 0;

        expectThrows(
            TaskCancelledException.class,
            () -> GlobExpander.expand(
                "s3://bucket/data/*.parquet",
                provider,
                null,
                HIVE_OFF,
                MAX,
                MAX,
                MAX,
                ListingExtents.UNBOUNDED,
                PlanningMemory.NONE,
                cancelled
            )
        );
        assertThat(
            "non-matching keys must not keep a cancelled listing walking the rest of the prefix",
            provider.keysPulled(),
            lessThan(10)
        );
        assertEquals(1, provider.keysPulled());
        assertEquals("cancel must be tested before hasNext(), or the next LIST page is already in flight", 1, provider.hasNextCalls());
    }

    /**
     * A listing reserves heap as it accumulates, not once it is built. The difference is the whole point of
     * reserving at all: a reservation taken after the walk reports the memory but cannot refuse it, so a dataset
     * this node cannot hold would already be in heap by the time anyone objected.
     */
    public void testAListingReservesHeapWhileItIsStillGrowing() throws IOException {
        CountingStubProvider provider = new CountingStubProvider(wideListing(5000));
        List<Long> reservations = new ArrayList<>();

        FileList listed = GlobExpander.expand(
            "s3://bucket/data/*.parquet",
            provider,
            null,
            Map.of(),
            MAX,
            MAX,
            MAX,
            ListingExtents.UNBOUNDED,
            reservations::add
        );

        assertEquals(5000, listed.fileCount());
        assertThat("reserved in batches as it walked, not once at the end", reservations.size(), greaterThan(1));
        long reserved = reservations.stream().mapToLong(Long::longValue).sum();
        assertThat("and covers what the listing reports it holds", reserved, greaterThan(listed.planningBytes() / 2));
    }

    /**
     * And a node that cannot afford the listing refuses partway through it rather than once it is built. The
     * refusal count is what shows the ordering: the walk stopped early, so the entries past it were never held.
     */
    public void testAListingTooLargeToAffordIsRefusedPartwayThrough() {
        CountingStubProvider provider = new CountingStubProvider(wideListing(5000));
        AtomicInteger reservations = new AtomicInteger();

        expectThrows(
            CircuitBreakingException.class,
            () -> GlobExpander.expand(
                "s3://bucket/data/*.parquet",
                provider,
                null,
                Map.of(),
                MAX,
                MAX,
                MAX,
                ListingExtents.UNBOUNDED,
                bytes -> {
                    if (reservations.incrementAndGet() > 2) {
                        throw new CircuitBreakingException("no room", CircuitBreaker.Durability.TRANSIENT);
                    }
                }
            )
        );

        assertThat("it gave up while still listing, not after", reservations.get(), lessThan(5));
    }

    /**
     * The expander honours the extents it is given and takes no second opinion on whether they were a good idea.
     * Whether a bound is eligible at all — no narrowing hints, no dataset-chosen file order — is decided once, by
     * the resolver, before it chooses between the listing cache and a bounded expansion. Stating that rule here as
     * well is what let the two statements drift; the decline it used to assert now lives in
     * {@code ExternalSourceResolverTests#testAPartitionHintPrunesTheSchemasListingOnlyWhereTheSchemaFoldsOverIt}.
     */

    public void testTheExpanderHonoursTheExtentsItIsGiven() throws IOException {
        // The hint keeps the page's first key, so the bound is reached on the first files listed and the
        // comparison below is over the front of the tree. hiveTree lists year=2024 first.
        var hints = List.of(hint("year", PartitionFilterHintExtractor.Operator.EQUALS, 2024));

        FileList bounded = GlobExpander.expand(
            "s3://bucket/data/**",
            hiveTree(),
            hints,
            HIVE_ON,
            MAX,
            MAX,
            MAX,
            new ListingExtents(1),
            PlanningMemory.NONE
        );

        assertTrue("the extents are the caller's decision, and this caller asked for one key", bounded.isTruncated());
        assertEquals(1, bounded.fileCount());
    }

    public void testCompactedListingOfMatchesExpandAndCompact() throws IOException {
        List<StorageEntry> entries = new ArrayList<>();
        for (String year : List.of("2024", "2025")) {
            for (String month : List.of("01", "06")) {
                entries.add(entry("s3://bucket/data/year=" + year + "/month=" + month + "/f.parquet", 100));
            }
        }
        String pattern = "s3://bucket/data/*" + "*/*.parquet";
        FileList eager = GlobExpander.expandAndCompact(
            pattern,
            new TreeStubProvider(entries),
            List.of(),
            HIVE_ON,
            StoragePath.of(pattern),
            MAX,
            MAX,
            MAX
        );
        FileList compacted = GlobExpander.compactedListingOf(entries, pattern, HIVE_ON);

        assertTrue(compacted.isResolved());
        assertFalse(compacted.isTruncated());
        assertEquals(eager.fileCount(), compacted.fileCount());
        assertEquals(eager.originalPattern(), compacted.originalPattern());
        assertEquals(eager.partitionMetadata(), compacted.partitionMetadata());
        assertEquals(eager.listingWarnings(), compacted.listingWarnings());
        for (int i = 0; i < eager.fileCount(); i++) {
            assertEquals(eager.path(i), compacted.path(i));
            assertEquals(eager.size(i), compacted.size(i));
        }
    }

    public void testMatchesFixedNonEmptyTemplate() {
        List<TemplatePartitionDetector.TemplateSegment> twoPlaceholders = TemplatePartitionDetector.parseTemplate("{year}/{month}");
        List<TemplatePartitionDetector.TemplateSegment> withLiteral = TemplatePartitionDetector.parseTemplate("{year}/wanted");

        // Provably non-empty directory segments with sufficient depth.
        assertTrue(GlobExpander.matchesFixedNonEmptyTemplate("s3://bucket/p/????/??/*.csv", twoPlaceholders));
        assertTrue(GlobExpander.matchesFixedNonEmptyTemplate("s3://bucket/p/{2024,2025}/{01,02}/*.csv", twoPlaceholders));
        assertTrue(GlobExpander.matchesFixedNonEmptyTemplate("s3://bucket/p/y-*/m-*/*.csv", twoPlaceholders));
        assertTrue(GlobExpander.matchesFixedNonEmptyTemplate("s3://bucket/p/[0-9]/[0-9]/*.csv", twoPlaceholders));
        assertTrue(GlobExpander.matchesFixedNonEmptyTemplate("s3://bucket/p/2024/01/file.csv", twoPlaceholders));

        // Bare '*', empty brace alternative '{a,}', empty '//' segments, globstar, trailing slash, comma list.
        assertFalse(GlobExpander.matchesFixedNonEmptyTemplate("s3://bucket/p/*/*/*.csv", twoPlaceholders));
        assertFalse(GlobExpander.matchesFixedNonEmptyTemplate("s3://bucket/p/{a,}/??/*.csv", twoPlaceholders));
        assertFalse(GlobExpander.matchesFixedNonEmptyTemplate("s3://bucket/p//2024/01/*.csv", twoPlaceholders));
        assertFalse(GlobExpander.matchesFixedNonEmptyTemplate("s3://bucket/p/????//*.csv", twoPlaceholders));
        assertFalse(GlobExpander.matchesFixedNonEmptyTemplate("s3://bucket/p/" + "**/*.csv", twoPlaceholders));
        assertFalse(GlobExpander.matchesFixedNonEmptyTemplate("s3://bucket/p/????/??/", twoPlaceholders));
        assertFalse(GlobExpander.matchesFixedNonEmptyTemplate("s3://bucket/p/????/??/*.csv,s3://bucket/q/????/??/*.csv", twoPlaceholders));
        assertFalse(GlobExpander.matchesFixedNonEmptyTemplate("s3://bucket/????/*.csv", twoPlaceholders));
        assertFalse(GlobExpander.matchesFixedNonEmptyTemplate("s3://bucket/p/{2024,2024/01}/*.csv", twoPlaceholders));
        assertFalse(GlobExpander.matchesFixedNonEmptyTemplate("s3://bucket/p/{2024,2025/*.csv", twoPlaceholders));

        // Right-aligned template literal must match an exact literal directory segment.
        assertTrue(GlobExpander.matchesFixedNonEmptyTemplate("s3://bucket/p/????/wanted/*.csv", withLiteral));
        assertFalse(GlobExpander.matchesFixedNonEmptyTemplate("s3://bucket/p/????/*/*.csv", withLiteral));
        assertFalse(GlobExpander.matchesFixedNonEmptyTemplate("s3://bucket/p/????/other*/*.csv", withLiteral));
        assertFalse(GlobExpander.matchesFixedNonEmptyTemplate("s3://bucket/p/????/{wanted,other}/*.csv", withLiteral));
    }

    public void testWalkPageEvidenceMergeSkipsUntrackedColumns() {
        HivePartitionDetector.TypeEvidence trackedEvidence = new HivePartitionDetector.TypeEvidence();
        trackedEvidence.observe("2025");
        HivePartitionDetector.TypeEvidence untrackedEvidence = new HivePartitionDetector.TypeEvidence();
        untrackedEvidence.observe("");
        HivePartitionDetector.KeyShape shape = new HivePartitionDetector.KeyShape();
        LinkedHashMap<String, String> scratch = new LinkedHashMap<>();
        shape.observe(StoragePath.of("s3://bucket/logs/year=2025/extra=1/a.csv"), scratch);

        GlobExpander.WalkPageEvidence page = new GlobExpander.WalkPageEvidence(
            Map.of("year", trackedEvidence, "extra", untrackedEvidence),
            shape
        );
        GlobExpander.WalkPageEvidence accumulated = GlobExpander.WalkPageEvidence.empty();
        accumulated.merge(page, Map.of("year", DataType.INTEGER));

        assertEquals(Set.of("year"), accumulated.types().keySet());
        assertNotNull(accumulated.hiveShape());
        assertTrue(accumulated.hiveShape().isConsistent());

        HivePartitionDetector.KeyShape differentShape = new HivePartitionDetector.KeyShape();
        differentShape.observe(StoragePath.of("s3://bucket/logs/year=2025/b.csv"), scratch);
        accumulated.merge(new GlobExpander.WalkPageEvidence(Map.of(), differentShape), Map.of("year", DataType.INTEGER));
        assertFalse(accumulated.hiveShape().isConsistent());
    }

    /** Counts what the drain actually pulled, which is what separates a saved request from a filtered key. */
    private static class CountingStubProvider extends StubProvider {
        private int keysPulled;
        private int hasNextCalls;

        CountingStubProvider(List<StorageEntry> listing) {
            super(listing);
        }

        int keysPulled() {
            return keysPulled;
        }

        /**
         * Calls to {@code hasNext()}, which is what costs a request on a paging store: the S3 iterator fetches the
         * next {@code ListObjectsV2} page there as soon as the current one is exhausted. A drain that asks after it
         * has already reached its bound buys a page it discards.
         */
        int hasNextCalls() {
            return hasNextCalls;
        }

        @Override
        public StorageIterator listObjects(StoragePath prefix, boolean recursive) {
            StorageIterator delegate = super.listObjects(prefix, recursive);
            return new StorageIterator() {
                @Override
                public boolean hasNext() {
                    hasNextCalls++;
                    return delegate.hasNext();
                }

                @Override
                public StorageEntry next() {
                    keysPulled++;
                    return delegate.next();
                }

                @Override
                public void close() throws IOException {
                    delegate.close();
                }
            };
        }
    }
}
