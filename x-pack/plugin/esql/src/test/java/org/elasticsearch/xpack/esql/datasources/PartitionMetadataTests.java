/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.glob.GlobExpander;
import org.elasticsearch.xpack.esql.datasources.spi.FileList;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.hamcrest.Matchers.lessThan;

public class PartitionMetadataTests extends ESTestCase {

    public void testEmptyMetadataHasNoNullableColumns() {
        assertEquals(Set.of(), PartitionMetadata.EMPTY.nullablePartitionColumns());
    }

    public void testNoNullValuesYieldsEmptyNullableSet() {
        LinkedHashMap<String, DataType> cols = new LinkedHashMap<>();
        cols.put("year", DataType.INTEGER);
        cols.put("region", DataType.KEYWORD);

        Map<StoragePath, Map<String, Object>> files = new LinkedHashMap<>();
        files.put(StoragePath.of("s3://b/year=2024/region=us/f1.parquet"), Map.of("year", 2024, "region", "us"));
        files.put(StoragePath.of("s3://b/year=2023/region=eu/f2.parquet"), Map.of("year", 2023, "region", "eu"));

        PartitionMetadata pm = new PartitionMetadata(cols, files);
        assertEquals(Set.of(), pm.nullablePartitionColumns());
    }

    public void testSingleNullValueMarksColumnNullable() {
        LinkedHashMap<String, DataType> cols = new LinkedHashMap<>();
        cols.put("year", DataType.INTEGER);
        cols.put("month", DataType.INTEGER);

        Map<StoragePath, Map<String, Object>> files = new LinkedHashMap<>();
        files.put(StoragePath.of("s3://b/year=2024/month=01/f1.parquet"), Map.of("year", 2024, "month", 1));
        // Map.of() rejects nulls — use HashMap for the sentinel-decoded entry.
        Map<String, Object> withNullMonth = new HashMap<>();
        withNullMonth.put("year", 2024);
        withNullMonth.put("month", null);
        files.put(StoragePath.of("s3://b/year=2024/month=__HIVE_DEFAULT_PARTITION__/f2.parquet"), withNullMonth);

        PartitionMetadata pm = new PartitionMetadata(cols, files);
        assertEquals(Set.of("month"), pm.nullablePartitionColumns());
    }

    public void testMultipleNullableColumns() {
        LinkedHashMap<String, DataType> cols = new LinkedHashMap<>();
        cols.put("a", DataType.KEYWORD);
        cols.put("b", DataType.KEYWORD);
        cols.put("c", DataType.KEYWORD);

        Map<StoragePath, Map<String, Object>> files = new LinkedHashMap<>();
        Map<String, Object> row1 = new HashMap<>();
        row1.put("a", "x");
        row1.put("b", null);
        row1.put("c", "z");
        Map<String, Object> row2 = new HashMap<>();
        row2.put("a", null);
        row2.put("b", "y");
        row2.put("c", "z");
        files.put(StoragePath.of("s3://b/a=x/b=__HIVE_DEFAULT_PARTITION__/c=z/f1.parquet"), row1);
        files.put(StoragePath.of("s3://b/a=__HIVE_DEFAULT_PARTITION__/b=y/c=z/f2.parquet"), row2);

        PartitionMetadata pm = new PartitionMetadata(cols, files);
        assertEquals(Set.of("a", "b"), pm.nullablePartitionColumns());
    }

    public void testMissingEntryTreatedAsNullable() {
        // A defensive case: if a file's value map is missing a declared column, treat that
        // column as nullable rather than asserting non-null based on incomplete data.
        LinkedHashMap<String, DataType> cols = new LinkedHashMap<>();
        cols.put("year", DataType.INTEGER);
        cols.put("region", DataType.KEYWORD);

        Map<StoragePath, Map<String, Object>> files = new LinkedHashMap<>();
        files.put(StoragePath.of("s3://b/year=2024/region=us/f1.parquet"), Map.of("year", 2024, "region", "us"));
        files.put(StoragePath.of("s3://b/year=2023/f2.parquet"), Map.of("year", 2023));

        PartitionMetadata pm = new PartitionMetadata(cols, files);
        assertEquals(Set.of("region"), pm.nullablePartitionColumns());
    }

    public void testEmptyFileValuesReturnsAllColumns() {
        // Defensive: when partition columns are declared but no per-file values are tracked,
        // we have no basis to prove non-null — every column must remain nullable.
        LinkedHashMap<String, DataType> cols = new LinkedHashMap<>();
        cols.put("year", DataType.INTEGER);
        cols.put("region", DataType.KEYWORD);

        PartitionMetadata pm = new PartitionMetadata(cols, Map.of());
        assertEquals(Set.of("year", "region"), pm.nullablePartitionColumns());
    }

    public void testNullInLastFileStillDetected() {
        // Regression guard against any future short-circuit-after-first-file mistake:
        // the helper must inspect every file, not stop once it has seen one non-null value.
        LinkedHashMap<String, DataType> cols = new LinkedHashMap<>();
        cols.put("year", DataType.INTEGER);
        cols.put("region", DataType.KEYWORD);

        Map<StoragePath, Map<String, Object>> files = new LinkedHashMap<>();
        files.put(StoragePath.of("s3://b/year=2024/region=us/f1.parquet"), Map.of("year", 2024, "region", "us"));
        files.put(StoragePath.of("s3://b/year=2024/region=eu/f2.parquet"), Map.of("year", 2024, "region", "eu"));
        Map<String, Object> lateNull = new HashMap<>();
        lateNull.put("year", 2024);
        lateNull.put("region", null);
        files.put(StoragePath.of("s3://b/year=2024/region=__HIVE_DEFAULT_PARTITION__/f3.parquet"), lateNull);

        PartitionMetadata pm = new PartitionMetadata(cols, files);
        assertEquals(Set.of("region"), pm.nullablePartitionColumns());
    }

    public void testFromHivePartitionDetectorWithSentinel() {
        // End-to-end bridge with HivePartitionDetector: confirms the sentinel decoding from
        // #149353 surfaces here as a null entry that nullablePartitionColumns() picks up.
        List<StorageEntry> files = List.of(
            new StorageEntry(StoragePath.of("s3://b/year=2024/month=01/f1.parquet"), 100, Instant.EPOCH),
            new StorageEntry(StoragePath.of("s3://b/year=2024/month=__HIVE_DEFAULT_PARTITION__/f2.parquet"), 100, Instant.EPOCH)
        );

        PartitionMetadata pm = HivePartitionDetector.INSTANCE.detect(files, WarningSinks.FAILING);
        assertFalse(pm.isEmpty());
        assertEquals(Set.of("month"), pm.nullablePartitionColumns());
    }

    public void testFromHivePartitionDetectorWithoutSentinel() {
        List<StorageEntry> files = List.of(
            new StorageEntry(StoragePath.of("s3://b/year=2024/month=01/f1.parquet"), 100, Instant.EPOCH),
            new StorageEntry(StoragePath.of("s3://b/year=2024/month=02/f2.parquet"), 100, Instant.EPOCH)
        );

        PartitionMetadata pm = HivePartitionDetector.INSTANCE.detect(files, WarningSinks.FAILING);
        assertFalse(pm.isEmpty());
        assertEquals(Set.of(), pm.nullablePartitionColumns());
    }

    /**
     * The schema's listing and the scan's are two different sets of files. The columns are the schema's answer; the
     * per-file values have to be the scan's, or a file the schema never listed reads null for every partition column.
     */
    public void testValuesComeFromTheListingThatNamedTheFilesBeingRead() {
        StoragePath resolved = StoragePath.of("s3://b/hour=00/a.parquet");
        StoragePath discovered = StoragePath.of("s3://b/hour=07/b.parquet");
        PartitionMetadata overThePrefix = HivePartitionDetector.INSTANCE.detect(
            List.of(new StorageEntry(resolved, 1, Instant.EPOCH)),
            WarningSinks.FAILING
        );
        PartitionMetadata overTheScan = HivePartitionDetector.INSTANCE.detect(
            List.of(new StorageEntry(resolved, 1, Instant.EPOCH), new StorageEntry(discovered, 1, Instant.EPOCH)),
            WarningSinks.FAILING
        );

        PartitionMetadata valued = overThePrefix.valuedOver(filesOf(resolved, discovered), HIVE);

        assertEquals("the columns stay the schema's", overThePrefix.partitionColumns(), valued.partitionColumns());
        assertEquals(2, valued.fileCount());
        assertEquals(0, valued.getValue(0, "hour"));
        assertEquals("the file nobody resolved knows its own value", 7, valued.getValue(1, "hour"));
    }

    /**
     * The two listings can type a column differently, because a wider set of paths can carry a value a narrower one
     * could not. The type the plan was built on wins, and a value it cannot hold has none rather than being handed
     * over as the wrong class.
     */
    public void testAValueTheDeclaredTypeCannotHoldHasNoValue() {
        StoragePath numeric = StoragePath.of("s3://b/hour=07/a.parquet");
        StoragePath notNumeric = StoragePath.of("s3://b/hour=unknown/b.parquet");
        PartitionMetadata declaredInteger = HivePartitionDetector.INSTANCE.detect(
            List.of(new StorageEntry(numeric, 1, Instant.EPOCH)),
            WarningSinks.FAILING
        );
        PartitionMetadata scanned = HivePartitionDetector.INSTANCE.detect(
            List.of(new StorageEntry(numeric, 1, Instant.EPOCH), new StorageEntry(notNumeric, 1, Instant.EPOCH)),
            WarningSinks.FAILING
        );
        assertEquals("the wider listing typed it as text", DataType.KEYWORD, scanned.partitionColumns().get("hour"));

        PartitionMetadata valued = declaredInteger.valuedOver(filesOf(numeric, notNumeric), HIVE);

        assertEquals(DataType.INTEGER, valued.partitionColumns().get("hour"));
        assertEquals("a token the declared type holds is re-cast to it", 7, valued.getValue(0, "hour"));
        assertNull("and one it cannot hold has no value", valued.getValue(1, "hour"));
    }

    /** Nothing to value over: the schema's own answer stands. */
    public void testValuingOverNothingChangesNothing() {
        PartitionMetadata metadata = HivePartitionDetector.INSTANCE.detect(
            List.of(new StorageEntry(StoragePath.of("s3://b/hour=00/a.parquet"), 1, Instant.EPOCH)),
            WarningSinks.FAILING
        );
        assertSame(metadata, metadata.valuedOver((FileList) null, HIVE));
        assertSame(metadata, metadata.valuedOver(filesOf(), HIVE));
    }

    /**
     * Per-file values are evidence about the files they came from, and a listing that stopped at a bound covers part
     * of a dataset. Dropped, the column is unprovable rather than provably non-null over a fraction of the data.
     */
    public void testWithoutPerFileEvidenceNoColumnIsProvenNonNull() {
        PartitionMetadata overAPrefix = HivePartitionDetector.INSTANCE.detect(
            List.of(new StorageEntry(StoragePath.of("s3://b/year=2024/month=01/f.parquet"), 1, Instant.EPOCH)),
            WarningSinks.FAILING
        );
        assertEquals("with evidence, both columns are provably non-null here", Set.of(), overAPrefix.nullablePartitionColumns());

        PartitionMetadata unproven = overAPrefix.withoutPerFileEvidence();

        assertEquals("the columns are still the dataset's", overAPrefix.partitionColumns(), unproven.partitionColumns());
        assertEquals(Set.of("year", "month"), unproven.nullablePartitionColumns());
        assertSame("and nothing to drop leaves it alone", unproven, unproven.withoutPerFileEvidence());
    }

    /**
     * The re-cast runs through the value's text, which recovers the path's token only when the scan's listing kept
     * it as text. A listing that typed the column numerically has parsed the token away, so under a declared
     * keyword — where the spelling is the value — there is nothing to recover and no value is invented.
     */
    public void testAKeywordColumnKeepsTheFoldersOwnSpelling() {
        StoragePath text = StoragePath.of("s3://b/hour=morning/a.parquet");
        StoragePath padded = StoragePath.of("s3://b/hour=00/b.parquet");
        PartitionMetadata declaredKeyword = HivePartitionDetector.INSTANCE.detect(
            List.of(new StorageEntry(text, 1, Instant.EPOCH)),
            WarningSinks.FAILING
        );
        // A filtered scan can see a narrower set of folders than the schema's listing did, and type them tighter.
        PartitionMetadata scanned = HivePartitionDetector.INSTANCE.detect(
            List.of(new StorageEntry(padded, 1, Instant.EPOCH)),
            WarningSinks.FAILING
        );
        assertEquals(DataType.KEYWORD, declaredKeyword.partitionColumns().get("hour"));
        assertEquals(DataType.INTEGER, scanned.partitionColumns().get("hour"));

        PartitionMetadata valued = declaredKeyword.valuedOver(filesOf(text, padded), HIVE);

        assertEquals(DataType.KEYWORD, valued.partitionColumns().get("hour"));
        assertEquals(
            "the folder's own spelling, which only the path still holds - re-casting the scan's parsed [0] would "
                + "have invented [0], and reading nothing would have lost a value that exists",
            "00",
            valued.getValue(1, "hour")
        );
    }

    /**
     * The reviewer's case, at the unit the defect lived in. A sample of two integral folders types the column
     * {@code INTEGER}; the full listing also holds {@code x=5e1}, which is not an integral token, so detection over
     * it answers {@code DOUBLE} and every value arrives as a {@code Double}. Conforming those through their text
     * asked {@code Integer.parseInt("1.0")} and nulled the whole column — every row of every folder, including the
     * six that fit perfectly well.
     */
    public void testANumericColumnSurvivesAWiderScanType() {
        List<StorageEntry> sample = List.of(
            new StorageEntry(StoragePath.of("s3://b/x=1/a.parquet"), 1, Instant.EPOCH),
            new StorageEntry(StoragePath.of("s3://b/x=2/b.parquet"), 1, Instant.EPOCH)
        );
        List<StorageEntry> everything = new ArrayList<>(sample);
        everything.add(new StorageEntry(StoragePath.of("s3://b/x=5e1/c.parquet"), 1, Instant.EPOCH));

        PartitionMetadata declared = HivePartitionDetector.INSTANCE.detect(sample, WarningSinks.FAILING);
        PartitionMetadata scanned = HivePartitionDetector.INSTANCE.detect(everything, WarningSinks.FAILING);
        assertEquals("the sample types it integral", DataType.INTEGER, declared.partitionColumns().get("x"));
        assertEquals("the whole listing does not", DataType.DOUBLE, scanned.partitionColumns().get("x"));

        PartitionMetadata valued = declared.valuedOver(filesOfEntries(everything), HIVE);

        assertEquals(1, valued.getValue(0, "x"));
        assertEquals(2, valued.getValue(1, "x"));
        assertNull(
            "and [x=5e1] is not an INTEGER token - castValue is the one definition of what a type accepts, so a "
                + "folder the declared type cannot spell has no value under it, and the split provider warns about it",
            valued.getValue(2, "x")
        );
    }

    /**
     * An {@code unsigned_long} partition column is held sign-flip-encoded, so the boxed {@code Long} a detection
     * produces is not the value — {@code ExternalScalarRenderer} decodes it before anyone reads it. Conforming one to
     * a narrower declared type must decode first; treating the encoding as the number puts every value in the column
     * out by 2^63, and does it silently, because the partition warning only fires where a value went null.
     */
    public void testAnUnsignedLongScanTypeIsDecodedBeforeItIsNarrowed() {
        StoragePath small = StoragePath.of("s3://b/id=00000000003000000000/a.parquet");
        StoragePath huge = StoragePath.of("s3://b/id=18446744073709551615/b.parquet");
        PartitionMetadata declaredLong = HivePartitionDetector.INSTANCE.detect(
            List.of(new StorageEntry(small, 1, Instant.EPOCH)),
            WarningSinks.FAILING
        );
        PartitionMetadata scanned = HivePartitionDetector.INSTANCE.detect(
            List.of(new StorageEntry(small, 1, Instant.EPOCH), new StorageEntry(huge, 1, Instant.EPOCH)),
            WarningSinks.FAILING
        );
        assertEquals("the sample alone types it signed", DataType.LONG, declaredLong.partitionColumns().get("id"));
        assertEquals("the whole listing does not", DataType.UNSIGNED_LONG, scanned.partitionColumns().get("id"));

        PartitionMetadata valued = declaredLong.valuedOver(filesOf(small, huge), HIVE);

        assertEquals("the value the folder names, not its encoding", 3000000000L, valued.getValue(0, "id"));
        assertNull("and a value beyond the signed range has none under it", valued.getValue(1, "id"));
    }

    /**
     * A template-partitioned dataset names its columns by position, not by a {@code key=value} segment. Reading a
     * value back from the path therefore has to use the grammar the dataset was detected with; reading every path
     * as hive finds no token at all and nulls every partition value in the column.
     */
    public void testATemplatePartitionedDatasetKeepsItsValues() {
        StoragePath sampled = StoragePath.of("s3://b/2024/01/a.parquet");
        StoragePath beyond = StoragePath.of("s3://b/2025/06/b.parquet");
        TemplatePartitionDetector detector = new TemplatePartitionDetector("{year}/{month}");
        PartitionMetadata declared = detector.detect(List.of(new StorageEntry(sampled, 1, Instant.EPOCH)), WarningSinks.FAILING);
        PartitionMetadata scanned = detector.detect(
            List.of(new StorageEntry(sampled, 1, Instant.EPOCH), new StorageEntry(beyond, 1, Instant.EPOCH)),
            WarningSinks.FAILING
        );
        assertEquals("the template names the columns", Set.of("year", "month"), declared.partitionColumns().keySet());

        PartitionMetadata valued = declared.valuedOver(
            filesOf(sampled, beyond),
            new PartitionConfig(PartitionConfig.Strategy.TEMPLATE, "{year}/{month}")
        );

        assertEquals(2024, valued.getValue(0, "year"));
        assertEquals("and a folder the sample never saw keeps its value too", 2025, valued.getValue(1, "year"));
        assertEquals(6, valued.getValue(1, "month"));
    }

    /**
     * The case a bounded scan listing depends on. {@code GenericFileList} strips per-file partition evidence from a
     * truncated list, so a listing that stopped early carries no values to copy across - but it still names its
     * files, and the path says what the folders say. Reading the scan's parsed values instead would null every
     * partition column exactly when the listing is short, which is the whole point of stopping early.
     */
    public void testAScanListingWithoutPerFileEvidenceStillValuesEveryFile() {
        List<StorageEntry> entries = List.of(
            new StorageEntry(StoragePath.of("s3://b/hour=00/a.parquet"), 1, Instant.EPOCH),
            new StorageEntry(StoragePath.of("s3://b/hour=07/b.parquet"), 1, Instant.EPOCH)
        );
        PartitionMetadata declared = HivePartitionDetector.INSTANCE.detect(entries, WarningSinks.FAILING);
        FileList truncated = GlobExpander.truncatedFileListOf(entries, "s3://b/" + "**/*.parquet");
        assertTrue("the fixture is the shape a bounded listing has", truncated.isTruncated());
        assertTrue(
            "and such a list carries no per-file evidence to copy",
            truncated.partitionMetadata() == null || truncated.partitionMetadata().fileCount() == 0
        );

        PartitionMetadata valued = declared.valuedOver(truncated, new PartitionConfig(PartitionConfig.Strategy.HIVE, null));

        assertEquals(0, valued.getValue(0, "hour"));
        assertEquals(7, valued.getValue(1, "hour"));
    }

    /** AUTO tries the hive grammar first, the order detection itself uses. */
    public void testAutoPrefersHiveTokensWhenPresent() {
        StoragePath hive = StoragePath.of("s3://b/year=2024/a.parquet");
        PartitionMetadata declared = HivePartitionDetector.INSTANCE.detect(
            List.of(new StorageEntry(hive, 1, Instant.EPOCH)),
            WarningSinks.FAILING
        );
        FileList files = GlobExpander.fileListOf(List.of(new StorageEntry(hive, 1, Instant.EPOCH)), "s3://b/" + "**/*.parquet");

        PartitionMetadata valued = declared.valuedOver(files, new PartitionConfig(PartitionConfig.Strategy.AUTO, "{year}"));

        assertEquals("the key=value segment wins over the template", 2024, valued.getValue(0, "year"));
    }

    /** A number the declared type cannot hold exactly still has no value under it. */
    public void testANumberTheDeclaredTypeCannotHoldExactlyHasNoValue() {
        // Dotless on purpose: HivePartitionDetector#segmentKey rejects a segment containing a dot, so x=1.5
        // is not a partition folder at all. 5e-1 is the same value spelled in a way the detector accepts.
        StoragePath fraction = StoragePath.of("s3://b/x=5e-1/a.parquet");
        StoragePath huge = StoragePath.of("s3://b/x=99999999999/b.parquet");
        PartitionMetadata declaredInteger = HivePartitionDetector.INSTANCE.detect(
            List.of(new StorageEntry(StoragePath.of("s3://b/x=1/z.parquet"), 1, Instant.EPOCH)),
            WarningSinks.FAILING
        );
        PartitionMetadata scannedFraction = HivePartitionDetector.INSTANCE.detect(
            List.of(new StorageEntry(fraction, 1, Instant.EPOCH)),
            WarningSinks.FAILING
        );
        PartitionMetadata scannedHuge = HivePartitionDetector.INSTANCE.detect(
            List.of(new StorageEntry(huge, 1, Instant.EPOCH)),
            WarningSinks.FAILING
        );

        assertNull("a fraction is not an integer", declaredInteger.valuedOver(filesOf(fraction), HIVE).getValue(0, "x"));
        assertNull("and neither is a magnitude outside the type", declaredInteger.valuedOver(filesOf(huge), HIVE).getValue(0, "x"));
    }

    private static final PartitionConfig HIVE = new PartitionConfig(PartitionConfig.Strategy.HIVE, null);

    /**
     * Stripping a truncated listing's per-file evidence keeps the rows and empties them. Dropping the rows would
     * leave metadata that no longer covers the listing it hangs off, and would turn "this file has no value" into
     * an index out of bounds for anyone who asked.
     */
    public void testStrippingPerFileEvidenceKeepsTheListingsShape() {
        List<StorageEntry> entries = List.of(
            new StorageEntry(StoragePath.of("s3://b/hour=00/a.parquet"), 1, Instant.EPOCH),
            new StorageEntry(StoragePath.of("s3://b/hour=07/b.parquet"), 1, Instant.EPOCH)
        );
        PartitionMetadata detected = HivePartitionDetector.INSTANCE.detect(entries, WarningSinks.FAILING);

        PartitionMetadata stripped = detected.withoutPerFileEvidence();

        assertEquals("the columns are the schema's answer and stay", detected.partitionColumns(), stripped.partitionColumns());
        assertTrue("and it still covers the listing it hangs off", stripped.coversFileCount(entries.size()));
        assertNull("but says nothing about any file", stripped.getValue(0, "hour"));
        assertNull(stripped.getValue(1, "hour"));
    }

    /** The file set a scan would hold over these paths. */
    private static FileList filesOf(StoragePath... paths) {
        List<StorageEntry> entries = new ArrayList<>();
        for (StoragePath path : paths) {
            entries.add(new StorageEntry(path, 1, Instant.EPOCH));
        }
        return filesOfEntries(entries);
    }

    private static FileList filesOfEntries(List<StorageEntry> entries) {
        return GlobExpander.fileListOf(entries, "s3://b/" + "**");
    }

    public void testShareByGroupsCollapsesIdenticalDirectoryRows() {
        LinkedHashMap<String, DataType> cols = new LinkedHashMap<>();
        cols.put("year", DataType.INTEGER);
        Object[] years = new Object[] { 2024, 2024, 2025 };
        PartitionMetadata pm = PartitionMetadata.columnar(cols, new Object[][] { years }, 3);
        assertEquals(3, pm.rowCount());
        assertEquals(3, pm.fileCount());

        short[] groups = new short[] { 0, 0, 1 };
        PartitionMetadata shared = pm.shareByGroups(groups, 2);
        assertEquals(2, shared.rowCount());
        assertEquals(3, shared.fileCount());
        assertEquals(2024, shared.getValue(0, "year"));
        assertEquals(2024, shared.getValue(1, "year"));
        assertEquals(2025, shared.getValue(2, "year"));
        // Tiny fixtures can see planningBytes rise slightly from the fileToRow index; the win is fewer value rows.
        assertThat(shared.rowCount(), lessThan(pm.rowCount()));
    }

    public void testGetValueAtMatchesNamedLookupOnSharedRows() {
        LinkedHashMap<String, DataType> cols = new LinkedHashMap<>();
        cols.put("year", DataType.INTEGER);
        cols.put("region", DataType.KEYWORD);
        Object[][] values = new Object[][] { { 2024, 2024, 2025 }, { "east", "east", null } };
        PartitionMetadata shared = PartitionMetadata.columnar(cols, values, 3).shareByGroups(new short[] { 0, 0, 1 }, 2);
        List<String> names = List.copyOf(shared.partitionColumns().keySet());
        for (int f = 0; f < shared.fileCount(); f++) {
            for (int c = 0; c < names.size(); c++) {
                assertEquals(shared.getValue(f, names.get(c)), shared.getValueAt(f, c));
            }
        }
        expectThrows(IndexOutOfBoundsException.class, () -> shared.getValueAt(3, 0));
    }

    public void testShareByGroupsNoOpWhenEveryFileIsItsOwnGroup() {
        LinkedHashMap<String, DataType> cols = new LinkedHashMap<>();
        cols.put("year", DataType.INTEGER);
        PartitionMetadata pm = PartitionMetadata.columnar(cols, new Object[][] { new Object[] { 2024, 2025 } }, 2);
        assertSame(pm, pm.shareByGroups(new short[] { 0, 1 }, 2));
    }

    /**
     * Sibling disagreement is a detector or grouping bug, so it trips an assertion in tests. Sharing only
     * saves memory, so production code must not fail the query over it.
     */
    public void testShareByGroupsAssertsOnDisagreeingSiblingValues() {
        LinkedHashMap<String, DataType> cols = new LinkedHashMap<>();
        cols.put("year", DataType.INTEGER);
        PartitionMetadata pm = PartitionMetadata.columnar(cols, new Object[][] { new Object[] { 2024, 2025 } }, 2);
        AssertionError e = expectThrows(AssertionError.class, () -> pm.shareByGroups(new short[] { 0, 0 }, 1));
        assertTrue(e.getMessage().contains("disagree"));
    }

    public void testShareByGroupsAssertsOnMisfitGrouping() {
        LinkedHashMap<String, DataType> cols = new LinkedHashMap<>();
        cols.put("year", DataType.INTEGER);
        PartitionMetadata pm = PartitionMetadata.columnar(cols, new Object[][] { new Object[] { 2024, 2024, 2024 } }, 3);
        expectThrows(AssertionError.class, () -> pm.shareByGroups(new short[] { 0, 0 }, 1));
        expectThrows(AssertionError.class, () -> pm.shareByGroups(new short[] { 0, 0, 2 }, 2));
        expectThrows(AssertionError.class, () -> pm.shareByGroups(new short[] { 0, 0, 0 }, 2));
    }

    public void testOutOfRangeOrdinalIsAnAssertionFailure() {
        LinkedHashMap<String, DataType> cols = new LinkedHashMap<>();
        cols.put("year", DataType.INTEGER);
        PartitionMetadata pm = PartitionMetadata.columnar(cols, new Object[][] { new Object[] { 2024, 2025 } }, 2);
        assertEquals(1, pm.resolveFileIndex(1, null));
        expectThrows(AssertionError.class, () -> pm.resolveFileIndex(2, null));
        expectThrows(AssertionError.class, () -> pm.resolveFileIndex(-1, null));
    }

    public void testCoversFileCount() {
        LinkedHashMap<String, DataType> cols = new LinkedHashMap<>();
        cols.put("year", DataType.INTEGER);
        PartitionMetadata ordinal = PartitionMetadata.columnar(cols, new Object[][] { new Object[] { 2024, 2025 } }, 2);
        assertTrue(ordinal.coversFileCount(2));
        assertFalse(ordinal.coversFileCount(3));
        assertTrue(PartitionMetadata.EMPTY.coversFileCount(7));
        PartitionMetadata pathKeyed = new PartitionMetadata(
            cols,
            Map.of(StoragePath.of("s3://b/year=2024/f.parquet"), Map.of("year", 2024))
        );
        assertTrue("path-keyed metadata resolves by path, not position", pathKeyed.coversFileCount(3));
        assertTrue(new PartitionMetadata(cols, Map.of()).coversFileCount(3));
    }

    public void testPlanningBytesTracksStructureNotOldFlatConstant() {
        LinkedHashMap<String, DataType> cols = new LinkedHashMap<>();
        for (int i = 0; i < 20; i++) {
            cols.put("p" + i, DataType.KEYWORD);
        }
        int files = 1_000;
        Object[][] byCol = new Object[20][files];
        for (int c = 0; c < 20; c++) {
            Arrays.fill(byCol[c], "v");
        }
        PartitionMetadata deep = PartitionMetadata.columnar(cols, byCol, files);
        long expected = 64L + 20L * 24L + 20L * files * 8L;
        assertEquals(expected, deep.planningBytes());
        // Intentional: structure-sized charge is far below the old 560×files pad (here 560 KB).
        assertThat(deep.planningBytes(), lessThan(560L * files));
    }

    public void testPathKeyedEqualsAndHashCodeIgnoreInsertionOrder() {
        LinkedHashMap<String, DataType> cols = new LinkedHashMap<>();
        cols.put("year", DataType.INTEGER);
        StoragePath a = StoragePath.of("s3://b/year=2024/a.parquet");
        StoragePath b = StoragePath.of("s3://b/year=2025/b.parquet");

        LinkedHashMap<StoragePath, Map<String, Object>> orderAb = new LinkedHashMap<>();
        orderAb.put(a, Map.of("year", 2024));
        orderAb.put(b, Map.of("year", 2025));
        LinkedHashMap<StoragePath, Map<String, Object>> orderBa = new LinkedHashMap<>();
        orderBa.put(b, Map.of("year", 2025));
        orderBa.put(a, Map.of("year", 2024));

        PartitionMetadata left = new PartitionMetadata(cols, orderAb);
        PartitionMetadata right = new PartitionMetadata(cols, orderBa);
        assertEquals(left, right);
        assertEquals(left.hashCode(), right.hashCode());
        assertEquals(2024, left.getValue(0, a, "year"));
        assertEquals(2024, right.getValue(0, a, "year"));
    }

    public void testValuedOverEnforcesTemplateDepthAndPreservesAcrossCopies() {
        List<StorageEntry> sample = List.of(new StorageEntry(StoragePath.of("s3://b/logs/2024/a.csv"), 10, java.time.Instant.EPOCH));
        PartitionMetadata detected = new TemplatePartitionDetector("{year}").detect(sample, w -> {});
        assertEquals(2, detected.templateDepth());

        List<StorageEntry> mixed = List.of(
            new StorageEntry(StoragePath.of("s3://b/logs/2024/a.csv"), 10, java.time.Instant.EPOCH),
            new StorageEntry(StoragePath.of("s3://b/logs/2024/01/b.csv"), 10, java.time.Instant.EPOCH),
            new StorageEntry(StoragePath.of("s3://b/logs/2024/01/15/c.csv"), 10, java.time.Instant.EPOCH)
        );
        PartitionConfig templateCfg = PartitionConfig.fromConfig(
            Map.of(PartitionConfig.CONFIG_PARTITIONING_DETECTION, "template", PartitionConfig.CONFIG_PARTITIONING_PATH, "{year}")
        );
        FileList mixedFiles = GlobExpander.fileListOf(mixed, "s3://b/logs/" + "**/*.csv");
        PartitionMetadata rebound = detected.valuedOver(mixedFiles, templateCfg);
        assertEquals(2, rebound.templateDepth());
        assertEquals(2024, rebound.getValue(0, "year"));
        assertNull("depth 3 must read null, never month=01", rebound.getValue(1, "year"));
        assertNull("depth 4 must read null, never day=15", rebound.getValue(2, "year"));

        // Depth survives withoutPerFileEvidence, shareByGroups, valuedOver o valuedOver, and retyped.
        PartitionMetadata stripped = detected.withoutPerFileEvidence();
        assertEquals(2, stripped.templateDepth());
        PartitionMetadata twoFiles = new TemplatePartitionDetector("{year}").detect(
            List.of(
                new StorageEntry(StoragePath.of("s3://b/logs/2024/a.csv"), 10, java.time.Instant.EPOCH),
                new StorageEntry(StoragePath.of("s3://b/logs/2024/b.csv"), 10, java.time.Instant.EPOCH)
            ),
            w -> {}
        );
        assertEquals(2, twoFiles.shareByGroups(new short[] { 0, 0 }, 1).templateDepth());
        assertEquals(2, rebound.valuedOver(mixedFiles, templateCfg).templateDepth());
        PartitionMetadata retyped = detected.retyped(Map.of("year", DataType.KEYWORD));
        assertEquals(2, retyped.templateDepth());
        assertEquals(DataType.KEYWORD, retyped.partitionColumns().get("year"));

        // equals/hashCode distinguish different templateDepth values.
        assertNotEquals(detected, detected.withTemplateDepth(3));
        assertNotEquals(retyped, retyped.withTemplateDepth(-1));
        assertEquals(detected, detected.withTemplateDepth(2));
        assertEquals(detected.hashCode(), detected.withTemplateDepth(2).hashCode());

        // AUTO with template only (no Hive keys): enforces stamped depth and ignores conflicting Hive keys.
        PartitionConfig autoCfg = PartitionConfig.fromConfig(
            Map.of(PartitionConfig.CONFIG_PARTITIONING_DETECTION, "auto", PartitionConfig.CONFIG_PARTITIONING_PATH, "{year}")
        );
        PartitionMetadata autoDetected = new AutoPartitionDetector(autoCfg).detect(sample, w -> {});
        assertEquals(2, autoDetected.templateDepth());
        FileList autoMixed = GlobExpander.fileListOf(
            List.of(
                new StorageEntry(StoragePath.of("s3://b/logs/2024/a.csv"), 10, java.time.Instant.EPOCH),
                new StorageEntry(StoragePath.of("s3://b/logs/2024/01/b.csv"), 10, java.time.Instant.EPOCH),
                new StorageEntry(StoragePath.of("s3://b/logs/2024/01/15/c.csv"), 10, java.time.Instant.EPOCH),
                new StorageEntry(StoragePath.of("s3://b/logs/year=1999/d.csv"), 10, java.time.Instant.EPOCH),
                new StorageEntry(StoragePath.of("s3://b/logs/year=1999/01/e.csv"), 10, java.time.Instant.EPOCH)
            ),
            "s3://b/logs/" + "**/*.csv"
        );
        PartitionMetadata autoRebound = autoDetected.valuedOver(autoMixed, autoCfg);
        assertEquals(2024, autoRebound.getValue(0, "year"));
        assertNull(autoRebound.getValue(1, "year"));
        assertNull(autoRebound.getValue(2, "year"));
        assertNull("matching-depth Hive key must not bypass template provenance", autoRebound.getValue(3, "year"));
        assertNull("mismatched-depth Hive key must not bypass template provenance", autoRebound.getValue(4, "year"));

        // AUTO where Hive wins stays unconstrained (-1).
        List<StorageEntry> hiveSample = List.of(
            new StorageEntry(StoragePath.of("s3://b/logs/year=2024/a.csv"), 10, java.time.Instant.EPOCH)
        );
        PartitionMetadata hiveWon = new AutoPartitionDetector(autoCfg).detect(hiveSample, w -> {});
        assertEquals(-1, hiveWon.templateDepth());
    }

}
