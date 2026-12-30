/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.datasources.glob.GlobExpander;
import org.elasticsearch.xpack.esql.datasources.spi.AbstractTestStorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.FileList;
import org.elasticsearch.xpack.esql.datasources.spi.StorageChildren;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProvider;

import java.io.IOException;
import java.io.InputStream;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;

/**
 * Pins that the {@code partition_detection} and {@code partition_path} dataset settings select the partition
 * detector on the read path.
 *
 * <p>Each test drives {@link GlobExpander#expand} with a settings map, the way {@code ExternalSourceResolver} does,
 * and asserts the partition columns that fall out. A failure here means a setting has stopped reaching the detector.
 *
 * <p>The {@code testMachineryHonours*} pair states the narrowest form of the same contract — what each strategy
 * does once its config reaches the expander — and is kept as the isolation point between the wiring and the
 * detectors themselves.
 */
public class PartitionDetectionSettingTests extends ESTestCase {

    private static final int MAX = Integer.MAX_VALUE;

    /** A Hive-shaped tree: the partition key is spelled in the directory name. */
    private static final String HIVE_PATTERN = "s3://bucket/data/**" + "/*.parquet";
    private static final List<StorageEntry> HIVE_TREE = List.of(
        entry("s3://bucket/data/year=2024/a.parquet"),
        entry("s3://bucket/data/year=2025/b.parquet")
    );

    /** A NON-Hive tree: bare directory segments, exactly what {@code partition_path} exists to describe. */
    private static final String FLAT_PATTERN = "s3://bucket/logs/**" + "/*.parquet";
    private static final List<StorageEntry> FLAT_TREE = List.of(
        entry("s3://bucket/logs/2024/a.parquet"),
        entry("s3://bucket/logs/2025/b.parquet")
    );

    // ---------------------------------------------------------------------------------------------------------
    // Controls: the detection machinery works when a PartitionConfig is handed to it.
    // ---------------------------------------------------------------------------------------------------------

    public void testMachineryHonoursNoneWhenGivenAPartitionConfig() throws IOException {
        FileList listing = GlobExpander.expandGlob(HIVE_PATTERN, provider(HIVE_TREE), null, partitionSettings("none", null));
        assertNull("the NONE strategy suppresses detection when the config reaches the expander", listing.partitionMetadata());
    }

    public void testMachineryHonoursTemplateWhenGivenAPartitionConfig() throws IOException {
        FileList listing = GlobExpander.expandGlob(FLAT_PATTERN, provider(FLAT_TREE), null, partitionSettings("template", "{year}"));
        assertEquals("the TEMPLATE strategy names the column after the template placeholder", Set.of("year"), columnsOf(listing));
    }

    // ---------------------------------------------------------------------------------------------------------
    // Reproductions: the same settings, driven through the entry point the resolver uses.
    // ---------------------------------------------------------------------------------------------------------

    /**
     * {@code partition_detection: none} is documented as the way to turn partition detection off. Against
     * {@code main} it did not: the Hive detector ran anyway and injected a {@code year} column present in none of
     * the user's files.
     */
    public void testNoneDisablesDetection() throws IOException {
        FileList listing = expandAsResolverDoes(HIVE_PATTERN, HIVE_TREE, Map.of("partition_detection", "none"));
        assertNull("partition_detection:none must suppress partition detection", listing.partitionMetadata());
    }

    /**
     * {@code hive_partitioning} is a deprecated no-op: any value, including the former special-case {@code false},
     * leaves partition detection enabled. A stored dataset carrying {@code hive_partitioning:false} now detects Hive
     * columns it previously did not have.
     */
    public void testHivePartitioningIsANoOpForAnyValue() throws IOException {
        for (Object value : List.of("false", false, "true", true)) {
            FileList listing = expandAsResolverDoes(HIVE_PATTERN, HIVE_TREE, Map.of("hive_partitioning", value));
            assertEquals("hive_partitioning [" + value + "] must not suppress detection", Set.of("year"), columnsOf(listing));
        }
    }

    /**
     * A hive strategy must never let a {@code partition_path} steer the glob rewrite. With both a real
     * {@code year=2024/} partition and a coincidental bare {@code 2024/} folder present, the template rewrite would
     * narrow the listing to the bare folder; that listing is non-empty, so the rewrite-to-empty fallback never fires
     * and the query silently returns the wrong rows rather than a superset.
     */
    public void testHiveStrategyWithTemplateListsTheHiveTree() throws IOException {
        List<StorageEntry> tree = List.of(entry("s3://bucket/data/year=2024/hive.parquet"), entry("s3://bucket/data/2024/flat.parquet"));
        List<PartitionFilterHintExtractor.PartitionFilterHint> hints = List.of(
            new PartitionFilterHintExtractor.PartitionFilterHint("year", PartitionFilterHintExtractor.Operator.EQUALS, List.of("2024"))
        );

        FileList listing = GlobExpander.expand(
            "s3://bucket/data/*" + "/*.parquet",
            provider(tree),
            hints,
            Map.of("partition_detection", "hive", "partition_path", "{year}"),
            MAX,
            MAX
        );

        List<String> paths = new ArrayList<>();
        for (int i = 0; i < listing.fileCount(); i++) {
            paths.add(listing.path(i).toString());
        }
        assertTrue("the real hive partition must be listed, got " + paths, paths.stream().anyMatch(p -> p.contains("year=2024")));
    }

    /**
     * A stored template that names no columns — {@code year/month} has no placeholders — must keep
     * reading as it did before the setting reached the read path, which for this layout means Hive detection.
     * {@code TemplatePartitionDetector}'s constructor rejects such a template, so the guard in
     * {@code resolveDetector} is what stops this shape from throwing on every query.
     */
    public void testStoredPlaceholderlessTemplateFallsBackToHive() throws IOException {
        FileList listing = expandAsResolverDoes(
            HIVE_PATTERN,
            HIVE_TREE,
            Map.of("partition_detection", "template", "partition_path", "year/month")
        );
        assertEquals("a placeholderless template must not throw, and must keep the Hive columns", Set.of("year"), columnsOf(listing));
    }

    public void testStoredCompositeAndMixedTemplateFlipUnderTemplateAndKeepLegacyUnderAuto() throws IOException {
        String pattern = "s3://bucket/data/**" + "/*.parquet";
        List<StorageEntry> tree = List.of(
            entry("s3://bucket/data/us-east-1/dt=2026-08-29/a.parquet"),
            entry("s3://bucket/data/eu-west-1/dt=2026-08-30/b.parquet")
        );

        FileList templatePure = expandAsResolverDoes(
            pattern,
            tree,
            Map.of("partition_detection", "template", "partition_path", "dt={year}-{month}-{day}")
        );
        assertEquals(Set.of("year", "month", "day"), columnsOf(templatePure));

        FileList templateMixed = expandAsResolverDoes(
            pattern,
            tree,
            Map.of("partition_detection", "template", "partition_path", "{region}/dt={year}-{month}-{day}")
        );
        assertEquals(Set.of("region", "year", "month", "day"), columnsOf(templateMixed));

        FileList autoPure = expandAsResolverDoes(
            pattern,
            tree,
            Map.of("partition_detection", "auto", "partition_path", "dt={year}-{month}-{day}")
        );
        assertEquals(Set.of("dt"), columnsOf(autoPure));

        FileList autoMixed = expandAsResolverDoes(
            pattern,
            tree,
            Map.of("partition_detection", "auto", "partition_path", "{region}/dt={year}-{month}-{day}")
        );
        assertEquals(Set.of("dt"), columnsOf(autoMixed));
    }

    public void testTemplateLiteralSegmentAnchorsTheBinding() throws IOException {
        List<StorageEntry> tree = List.of(entry("s3://bucket/logs/2024/junk/01/part-0.parquet"));
        FileList listing = expandAsResolverDoes(
            FLAT_PATTERN,
            tree,
            Map.of("partition_detection", "template", "partition_path", "{year}/junk/{month}")
        );
        PartitionMetadata md = listing.partitionMetadata();
        assertNotNull("template detection must produce partition metadata", md);
        Object year = md.getValue(0, "year");
        assertEquals("the literal segment [junk] must anchor, so year binds the 2024 directory", 2024, year);
    }

    /**
     * A {@code partition_path} template is the only way to describe a non-Hive layout. Against {@code main} it was
     * dropped: the Hive detector found no {@code key=value} segment, so the dataset had no partition columns to
     * filter or prune on.
     */
    public void testTemplateExtractsColumnsFromANonHiveLayout() throws IOException {
        FileList listing = expandAsResolverDoes(
            FLAT_PATTERN,
            FLAT_TREE,
            Map.of("partition_detection", "template", "partition_path", "{year}")
        );
        assertEquals("partition_path must name the partition column on a non-Hive layout", Set.of("year"), columnsOf(listing));
    }

    /**
     * Setting {@code partition_path} alone leaves the strategy at AUTO — it is deliberately NOT promoted to
     * TEMPLATE. On a layout Hive cannot read, {@code AutoPartitionDetector} falls through to its template fallback,
     * which is what surfaces the column here.
     */
    public void testPartitionPathAloneEnablesTemplateFallbackUnderAuto() throws IOException {
        FileList listing = expandAsResolverDoes(FLAT_PATTERN, FLAT_TREE, Map.of("partition_path", "{year}"));
        assertEquals("partition_path alone must reach the template fallback under AUTO", Set.of("year"), columnsOf(listing));
    }

    /**
     * An explicit {@code template} strategy must beat Hive-shaped directory names — that is the whole point of
     * naming a strategy rather than letting AUTO guess. Against {@code main} the Hive detector ran regardless, so a
     * Hive-shaped layout could not be reinterpreted.
     */
    public void testTemplateStrategyOverridesAHiveShapedLayout() throws IOException {
        FileList listing = expandAsResolverDoes(
            HIVE_PATTERN,
            HIVE_TREE,
            Map.of("partition_detection", "template", "partition_path", "{bucket}")
        );
        assertEquals("an explicit template strategy must not fall back to Hive detection", Set.of("bucket"), columnsOf(listing));
    }

    /**
     * The four strategies are four behaviours. Against {@code main} they collapsed onto one: every value produced
     * identical partition columns.
     */
    public void testStrategiesAreDistinguishable() throws IOException {
        Set<Set<String>> distinctResults = new LinkedHashSet<>();
        for (String strategy : List.of("auto", "hive", "template", "none")) {
            distinctResults.add(columnsOf(expandAsResolverDoes(HIVE_PATTERN, HIVE_TREE, settingsFor(strategy))));
        }
        assertNotEquals(
            "all four partition_detection values produced the same schema, so the setting has no effect",
            1,
            distinctResults.size()
        );
    }

    /**
     * The listing-cache discriminator must encode the resolved partition strategy, not just the path pattern and
     * filter hints. Without this, two datasets differing only in {@code partition_detection} share one cache entry
     * and one is served the other's partition columns.
     */
    public void testListingCacheIdentityBindsThePartitionStrategy() throws IOException {
        FileList none = GlobExpander.expandGlob(HIVE_PATTERN, provider(HIVE_TREE), null, partitionSettings("none", null));
        FileList hive = GlobExpander.expandGlob(HIVE_PATTERN, provider(HIVE_TREE), null, partitionSettings("hive", null));
        assertNotEquals("the two strategies must produce different listings for this to matter", columnsOf(none), columnsOf(hive));

        String discriminator = GlobExpander.listingCacheDiscriminator(HIVE_PATTERN, null, partitionSettings("none", null));
        assertTrue(
            "the listing cache identity ["
                + discriminator
                + "] does not mention the partition strategy, so two datasets differing only in partition_detection "
                + "share one cache entry",
            discriminator.contains("none") || discriminator.contains("NONE")
        );
    }

    // ---------------------------------------------------------------------------------------------------------
    // Helpers
    // ---------------------------------------------------------------------------------------------------------

    /**
     * Expands the way {@code ExternalSourceResolver} does: it hands the dataset's settings map to
     * {@link GlobExpander#expand}, which resolves the {@link PartitionConfig} once at the boundary.
     */
    private static FileList expandAsResolverDoes(String pattern, List<StorageEntry> tree, Map<String, Object> settings) throws IOException {
        return GlobExpander.expand(pattern, provider(tree), null, settings, MAX, MAX);
    }

    private static Map<String, Object> settingsFor(String strategy) {
        return "template".equals(strategy)
            ? Map.of("partition_detection", strategy, "partition_path", "{bucket}")
            : Map.of("partition_detection", strategy);
    }

    /** The dataset settings a user would register for a given strategy. */
    private static Map<String, Object> partitionSettings(String strategy, String template) {
        return template == null
            ? Map.of("partition_detection", strategy)
            : Map.of("partition_detection", strategy, "partition_path", template);
    }

    private static Set<String> columnsOf(FileList listing) {
        PartitionMetadata metadata = listing.partitionMetadata();
        return metadata == null ? Set.of() : metadata.partitionColumns().keySet();
    }

    private static StorageEntry entry(String path) {
        return new StorageEntry(StoragePath.of(path), 1L, Instant.EPOCH);
    }

    private static StorageProvider provider(List<StorageEntry> listing) {
        return new StubProvider(listing);
    }

    private static class StubProvider implements StorageProvider {
        @Override
        public StorageChildren listChildren(StoragePath prefix, int limit) {
            return null; // directory-aware listing is irrelevant to this test double
        }

        private final List<StorageEntry> listing;

        StubProvider(List<StorageEntry> listing) {
            this.listing = listing;
        }

        @Override
        public StorageObject newObject(StoragePath path) {
            return new StubStorageObject(path, 0);
        }

        @Override
        public StorageObject newObject(StoragePath path, long length) {
            return new StubStorageObject(path, length);
        }

        @Override
        public StorageObject newObject(StoragePath path, long length, Instant lastModified) {
            return new StubStorageObject(path, length);
        }

        @Override
        public StorageIterator listObjects(StoragePath prefix, boolean recursive) {
            List<StorageEntry> matched = new ArrayList<>();
            for (StorageEntry e : listing) {
                if (e.path().toString().startsWith(prefix.toString())) {
                    matched.add(e);
                }
            }
            return new StorageIterator() {
                private final Iterator<StorageEntry> it = matched.iterator();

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

    private static class StubStorageObject extends AbstractTestStorageObject {
        private final StoragePath path;
        private final long length;

        StubStorageObject(StoragePath path, long length) {
            this.path = path;
            this.length = length;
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
            return false;
        }

        @Override
        public StoragePath path() {
            return path;
        }
    }
}
