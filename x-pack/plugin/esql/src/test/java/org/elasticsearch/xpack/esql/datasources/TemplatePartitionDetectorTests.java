/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.TemplatePartitionDetector.TemplateSegment;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;

public class TemplatePartitionDetectorTests extends ESTestCase {

    public void testStandardTemplate() {
        TemplatePartitionDetector detector = new TemplatePartitionDetector("{year}/{month}/{day}");

        List<StorageEntry> files = List.of(
            entry("s3://bucket/data/2024/01/15/file1.parquet"),
            entry("s3://bucket/data/2024/02/20/file2.parquet"),
            entry("s3://bucket/data/2023/12/31/file3.parquet")
        );

        PartitionMetadata result = detector.detect(files, WarningSinks.FAILING);

        assertFalse(result.isEmpty());
        assertEquals(3, result.partitionColumns().size());
        assertEquals(DataType.INTEGER, result.partitionColumns().get("year"));
        assertEquals(DataType.INTEGER, result.partitionColumns().get("month"));
        assertEquals(DataType.INTEGER, result.partitionColumns().get("day"));

        Map<String, Object> file1 = values(result, files, "s3://bucket/data/2024/01/15/file1.parquet");
        assertEquals(2024, file1.get("year"));
        assertEquals(1, file1.get("month"));
        assertEquals(15, file1.get("day"));
    }

    /**
     * Standard metadata names are dedicated: a template placeholder claiming one (here
     * {@code {_index}}) surfaces under the {@code _partition.} prefix — the same contract the
     * Hive detector enforces — so {@code METADATA _index} keeps its spec meaning while the
     * layout's value stays queryable. Each rename is disclosed on the caller's warning sink at
     * detection time.
     */
    public void testReservedPlaceholderSurfacesUnderPartitionPrefix() {
        List<String> warnings = new ArrayList<>();
        TemplatePartitionDetector detector = new TemplatePartitionDetector("{_index}/{year}");

        List<StorageEntry> files = List.of(
            entry("s3://bucket/data/alpha/2024/file1.parquet"),
            entry("s3://bucket/data/beta/2023/file2.parquet")
        );

        PartitionMetadata result = detector.detect(files, warnings::add);

        assertFalse(result.isEmpty());
        assertFalse("reserved name must not surface as-is", result.partitionColumns().containsKey("_index"));
        assertEquals(DataType.KEYWORD, result.partitionColumns().get("_partition._index"));
        assertEquals(DataType.INTEGER, result.partitionColumns().get("year"));

        Map<String, Object> file1 = values(result, files, "s3://bucket/data/alpha/2024/file1.parquet");
        assertEquals("alpha", file1.get("_partition._index"));
        assertEquals(2024, file1.get("year"));

        assertEquals(
            List.of(
                "Partition keys named like a metadata column are renamed to [_partition.<key>]",
                "partition key [_index] is named [_partition._index]"
            ),
            warnings
        );
    }

    /**
     * {@code _id} and {@code _source} are reserved names, so {@code {_id}} and {@code {_source}}
     * placeholders are renamed rather than surfaced bare: a dataset answers both as SQL NULL, and a
     * partition column under either name would be shadowed by that answer.
     */
    public void testReservedPerRowNamesAreRenamedToo() {
        List<String> warnings = new ArrayList<>();
        TemplatePartitionDetector detector = new TemplatePartitionDetector("{_id}/{_source}");

        List<StorageEntry> files = List.of(entry("s3://bucket/data/k1/v1/file1.parquet"));

        PartitionMetadata result = detector.detect(files, warnings::add);

        assertFalse(result.isEmpty());
        assertEquals(DataType.KEYWORD, result.partitionColumns().get("_partition._id"));
        assertEquals(DataType.KEYWORD, result.partitionColumns().get("_partition._source"));
        assertFalse(result.partitionColumns().containsKey("_id"));
        assertFalse(result.partitionColumns().containsKey("_source"));

        assertEquals(
            List.of(
                "Partition keys named like a metadata column are renamed to [_partition.<key>]",
                "partition key [_id] is named [_partition._id]",
                "partition key [_source] is named [_partition._source]"
            ),
            warnings
        );
    }

    public void testTypeInferenceKeyword() {
        TemplatePartitionDetector detector = new TemplatePartitionDetector("{region}/{city}");

        List<StorageEntry> files = List.of(
            entry("s3://bucket/data/americas/sao_paulo/file.parquet"),
            entry("s3://bucket/data/europe/london/file.parquet")
        );

        PartitionMetadata result = detector.detect(files, WarningSinks.FAILING);

        assertFalse(result.isEmpty());
        assertEquals(DataType.KEYWORD, result.partitionColumns().get("region"));
        assertEquals(DataType.KEYWORD, result.partitionColumns().get("city"));

        Map<String, Object> file1 = values(result, files, "s3://bucket/data/americas/sao_paulo/file.parquet");
        assertEquals("americas", file1.get("region"));
        assertEquals("sao_paulo", file1.get("city"));
    }

    /** Declared types apply to template columns as to hive ones; an undeclared column is still inferred. */
    public void testDeclaredTypeReplacesInference() {
        TemplatePartitionDetector detector = new TemplatePartitionDetector("{account}/{month}", Map.of("account", DataType.KEYWORD));
        List<StorageEntry> files = List.of(entry("s3://bucket/logs/012345678901/06/a.parquet"));

        PartitionMetadata result = detector.detect(files, WarningSinks.FAILING);

        assertEquals(Map.of("account", DataType.KEYWORD, "month", DataType.INTEGER), result.partitionColumns());
        assertEquals(Map.of("account", "012345678901", "month", 6), result.valuesAsMap(0));
    }

    /**
     * The rename is only true once the template binds: over mixed-depth files detection bails to
     * {@link PartitionMetadata#EMPTY}, no {@code _partition._index} column surfaces, and a notice raised before the
     * bail-out would ride the cached listing into every later run.
     */
    public void testReservedPlaceholderRenameIsSilentWhenDetectionBailsOut() {
        TemplatePartitionDetector detector = new TemplatePartitionDetector("{_index}/{year}");

        List<StorageEntry> files = List.of(
            entry("s3://bucket/data/alpha/2024/file1.parquet"),
            entry("s3://bucket/data/beta/2023/01/file2.parquet")
        );

        assertTrue(detector.detect(files, WarningSinks.FAILING).isEmpty());
    }

    public void testInconsistentSegmentCountReturnsEmpty() {
        TemplatePartitionDetector detector = new TemplatePartitionDetector("{year}/{month}");

        List<StorageEntry> files = List.of(
            entry("s3://bucket/data/2024/01/file1.parquet"),
            entry("s3://bucket/data/file2.parquet")  // not enough segments
        );

        PartitionMetadata result = detector.detect(files, WarningSinks.FAILING);
        assertTrue(result.isEmpty());
    }

    public void testSingleColumnTemplate() {
        TemplatePartitionDetector detector = new TemplatePartitionDetector("{date}");

        List<StorageEntry> files = List.of(
            entry("s3://bucket/data/2024-01-15/file.parquet"),
            entry("s3://bucket/data/2024-02-20/file.parquet")
        );

        PartitionMetadata result = detector.detect(files, WarningSinks.FAILING);

        assertFalse(result.isEmpty());
        assertEquals(1, result.partitionColumns().size());
        assertEquals(DataType.KEYWORD, result.partitionColumns().get("date"));
    }

    public void testKinesisFirehoseLayout() {
        TemplatePartitionDetector detector = new TemplatePartitionDetector("{year}/{month}/{day}/{hour}");

        List<StorageEntry> files = List.of(
            entry("s3://bucket/data/2024/01/15/12/file.json"),
            entry("s3://bucket/data/2024/01/15/13/file.json")
        );

        PartitionMetadata result = detector.detect(files, WarningSinks.FAILING);

        assertFalse(result.isEmpty());
        assertEquals(4, result.partitionColumns().size());
        assertEquals(DataType.INTEGER, result.partitionColumns().get("year"));
        assertEquals(DataType.INTEGER, result.partitionColumns().get("hour"));
    }

    public void testHudiLayout() {
        TemplatePartitionDetector detector = new TemplatePartitionDetector("{region}/{city}");

        List<StorageEntry> files = List.of(entry("s3://bucket/data/americas/sao_paulo/file.parquet"));

        PartitionMetadata result = detector.detect(files, WarningSinks.FAILING);

        assertFalse(result.isEmpty());
        assertEquals("americas", values(result, files, "s3://bucket/data/americas/sao_paulo/file.parquet").get("region"));
        assertEquals("sao_paulo", values(result, files, "s3://bucket/data/americas/sao_paulo/file.parquet").get("city"));
    }

    public void testUrlEncodedValues() {
        TemplatePartitionDetector detector = new TemplatePartitionDetector("{city}");

        List<StorageEntry> files = List.of(entry("s3://bucket/data/S%C3%A3o%20Paulo/file.parquet"));

        PartitionMetadata result = detector.detect(files, WarningSinks.FAILING);

        assertFalse(result.isEmpty());
        Map<String, Object> values = values(result, files, "s3://bucket/data/S%C3%A3o%20Paulo/file.parquet");
        assertEquals("São Paulo", values.get("city"));
    }

    /**
     * A literal {@code +} in a directory segment must survive as {@code +}, not be turned into a space:
     * {@code application/x-www-form-urlencoded} decoding corrupts an {@code a+b} folder to {@code "a b"} and a filter
     * on the true value drops every row. Mirrors the Hive detector's guard (both share the same decoder).
     */
    public void testLiteralPlusIsNotDecodedToSpace() {
        TemplatePartitionDetector detector = new TemplatePartitionDetector("{tag}");

        List<StorageEntry> files = List.of(entry("s3://bucket/data/a+b/file.parquet"));

        PartitionMetadata result = detector.detect(files, WarningSinks.FAILING);

        assertFalse(result.isEmpty());
        Map<String, Object> values = values(result, files, "s3://bucket/data/a+b/file.parquet");
        assertEquals("a+b", values.get("tag"));
    }

    /** Parity guard with the Hive detector: {@code %XX} escapes still decode ({@code %2B} -> {@code +}, {@code %3A} -> {@code :}). */
    public void testPercentEscapesStillDecode() {
        TemplatePartitionDetector detector = new TemplatePartitionDetector("{tag}");

        List<StorageEntry> files = List.of(entry("s3://bucket/data/a%2Bns%3Ab/file.parquet"));

        PartitionMetadata result = detector.detect(files, WarningSinks.FAILING);

        assertFalse(result.isEmpty());
        Map<String, Object> values = values(result, files, "s3://bucket/data/a%2Bns%3Ab/file.parquet");
        assertEquals("a+ns:b", values.get("tag"));
    }

    /**
     * Parity guard with the Hive detector: within one segment a literal {@code +} stays {@code +} while an escaped
     * space ({@code %20}) decodes to a space, where form-urlencoded decoding would collapse both to spaces.
     */
    public void testLiteralPlusAndEscapedSpaceInOneValue() {
        TemplatePartitionDetector detector = new TemplatePartitionDetector("{tag}");

        List<StorageEntry> files = List.of(entry("s3://bucket/data/a+b%20c/file.parquet"));

        PartitionMetadata result = detector.detect(files, WarningSinks.FAILING);

        assertFalse(result.isEmpty());
        Map<String, Object> values = values(result, files, "s3://bucket/data/a+b%20c/file.parquet");
        assertEquals("a+b c", values.get("tag"));
    }

    /** Parity guard with the Hive detector: a malformed escape ({@code %} not followed by two hex digits) is left as the raw value. */
    public void testMalformedPercentEscapeFallsBackToRawValue() {
        TemplatePartitionDetector detector = new TemplatePartitionDetector("{tag}");

        List<StorageEntry> files = List.of(entry("s3://bucket/data/a%2/file.parquet"));

        PartitionMetadata result = detector.detect(files, WarningSinks.FAILING);

        assertFalse(result.isEmpty());
        Map<String, Object> values = values(result, files, "s3://bucket/data/a%2/file.parquet");
        assertEquals("a%2", values.get("tag"));
    }

    public void testEmptyFilesReturnsEmpty() {
        TemplatePartitionDetector detector = new TemplatePartitionDetector("{year}");
        PartitionMetadata result = detector.detect(List.of(), WarningSinks.FAILING);
        assertTrue(result.isEmpty());
    }

    public void testNullFilesReturnsEmpty() {
        TemplatePartitionDetector detector = new TemplatePartitionDetector("{year}");
        PartitionMetadata result = detector.detect(null, WarningSinks.FAILING);
        assertTrue(result.isEmpty());
    }

    public void testParseTemplateColumns() {
        assertEquals(List.of("year", "month", "day"), TemplatePartitionDetector.parseTemplateColumns("{year}/{month}/{day}"));
        assertEquals(List.of("region"), TemplatePartitionDetector.parseTemplateColumns("{region}"));
        assertEquals(List.of(), TemplatePartitionDetector.parseTemplateColumns("no_placeholders"));
        assertEquals(List.of("year", "month"), TemplatePartitionDetector.parseTemplateColumns("{year}/junk/{month}"));
        assertEquals(List.of("year"), TemplatePartitionDetector.parseTemplateColumns("year={year}"));
        assertEquals(List.of("year", "month", "day"), TemplatePartitionDetector.parseTemplateColumns("dt={year}-{month}-{day}"));
    }

    public void testParseTemplateClassifiesPlaceholdersAndLiterals() {
        assertEquals(
            List.of(new TemplateSegment.Placeholder("year"), new TemplateSegment.Literal("junk"), new TemplateSegment.Placeholder("month")),
            TemplatePartitionDetector.parseTemplate("{year}/junk/{month}")
        );
        List<TemplateSegment> composite = TemplatePartitionDetector.parseTemplate("year={year}");
        assertEquals(1, composite.size());
        assertTrue(composite.getFirst() instanceof TemplateSegment.Composite);
        assertEquals(
            List.of(new TemplateSegment.Literal("year"), new TemplateSegment.Literal("month")),
            TemplatePartitionDetector.parseTemplate("year/month")
        );
        assertEquals(
            List.of(
                new TemplateSegment.Placeholder("year"),
                new TemplateSegment.Placeholder("month"),
                new TemplateSegment.Literal("*.csv")
            ),
            TemplatePartitionDetector.parseTemplate("{year}/{month}/*.csv")
        );
        assertEquals(List.of(), TemplatePartitionDetector.parseTemplate(""));
    }

    public void testLiteralSegmentAnchorsTheBinding() {
        TemplatePartitionDetector detector = new TemplatePartitionDetector("{year}/junk/{month}");
        List<StorageEntry> files = List.of(entry("s3://bucket/logs/2024/junk/01/part-0.parquet"));
        PartitionMetadata result = detector.detect(files, WarningSinks.FAILING);

        assertFalse(result.isEmpty());
        assertEquals(DataType.INTEGER, result.partitionColumns().get("year"));
        assertEquals(DataType.INTEGER, result.partitionColumns().get("month"));
        Map<String, Object> values = values(result, files, "s3://bucket/logs/2024/junk/01/part-0.parquet");
        assertEquals(2024, values.get("year"));
        assertEquals(1, values.get("month"));
    }

    public void testLiteralMismatchReturnsEmpty() {
        TemplatePartitionDetector detector = new TemplatePartitionDetector("{year}/junk/{month}");
        assertTrue(detector.detect(List.of(entry("s3://bucket/logs/2024/other/01/part-0.parquet")), WarningSinks.FAILING).isEmpty());
    }

    public void testTooShortPathReturnsEmpty() {
        TemplatePartitionDetector detector = new TemplatePartitionDetector("{year}/junk/{month}");
        assertTrue(detector.detect(List.of(entry("s3://bucket/2024/01/part-0.parquet")), WarningSinks.FAILING).isEmpty());
    }

    public void testLeadingLiteralBindsWhenTheDirectoryMatches() {
        TemplatePartitionDetector detector = new TemplatePartitionDetector("logs/{year}/{month}");
        List<StorageEntry> files = List.of(entry("s3://bucket/logs/2024/01/part-0.parquet"));
        PartitionMetadata result = detector.detect(files, WarningSinks.FAILING);
        assertFalse(result.isEmpty());
        Map<String, Object> values = values(result, files, "s3://bucket/logs/2024/01/part-0.parquet");
        assertEquals(2024, values.get("year"));
        assertEquals(1, values.get("month"));
    }

    public void testLeadingLiteralMismatchReturnsEmpty() {
        TemplatePartitionDetector detector = new TemplatePartitionDetector("logs/{year}/{month}");
        assertTrue(detector.detect(List.of(entry("s3://bucket/data/2024/01/part-0.parquet")), WarningSinks.FAILING).isEmpty());
    }

    public void testTrailingFilenameGlobIsARequiredDirectory() {
        TemplatePartitionDetector detector = new TemplatePartitionDetector("{year}/{month}/*.csv");
        assertTrue(detector.detect(List.of(entry("s3://bucket/logs/2024/01/part-0.csv")), WarningSinks.FAILING).isEmpty());
    }

    public void testDuplicatePlaceholderRequiresEqualValues() {
        TemplatePartitionDetector detector = new TemplatePartitionDetector("{year}/junk/{year}");
        assertEquals(List.of("year"), detector.columnNames());
        List<StorageEntry> files = List.of(entry("s3://bucket/logs/2024/junk/2024/part-0.parquet"));
        PartitionMetadata match = detector.detect(files, WarningSinks.FAILING);
        assertFalse(match.isEmpty());
        Map<String, Object> values = values(match, files, "s3://bucket/logs/2024/junk/2024/part-0.parquet");
        assertEquals(2024, values.get("year"));
        assertTrue(detector.detect(List.of(entry("s3://bucket/logs/2023/junk/2024/part-0.parquet")), WarningSinks.FAILING).isEmpty());
    }

    public void testDuplicateReservedPlaceholderWarnsOnce() {
        TemplatePartitionDetector detector = new TemplatePartitionDetector("{_index}/junk/{_index}");
        assertEquals(List.of("_partition._index"), detector.columnNames());
        List<String> warnings = new ArrayList<>();
        PartitionMetadata match = detector.detect(List.of(entry("s3://bucket/logs/alpha/junk/alpha/part-0.parquet")), warnings::add);
        assertFalse(match.isEmpty());
        assertEquals(Set.of("_partition._index"), match.partitionColumns().keySet());
        assertEquals(
            List.of(
                "Partition keys named like a metadata column are renamed to [_partition.<key>]",
                "partition key [_index] is named [_partition._index]"
            ),
            warnings
        );
    }

    public void testNullTemplateThrows() {
        expectThrows(IllegalArgumentException.class, () -> new TemplatePartitionDetector(null));
    }

    public void testEmptyTemplateThrows() {
        expectThrows(IllegalArgumentException.class, () -> new TemplatePartitionDetector(""));
    }

    public void testTemplateWithNoPlaceholdersThrows() {
        expectThrows(IllegalArgumentException.class, () -> new TemplatePartitionDetector("no/placeholders"));
    }

    public void testNameReturnsTemplate() {
        TemplatePartitionDetector detector = new TemplatePartitionDetector("{year}");
        assertEquals("template", detector.name());
    }

    /**
     * The template detector delegates type inference and casting to {@link HivePartitionDetector}, so it shares
     * the capitalized-boolean handling: a {@code {flag}} template over {@code True/} and {@code False/} segments
     * infers {@code BOOLEAN} and casts each to its boolean value.
     */
    public void testCapitalizedBooleanTemplatePartition() {
        TemplatePartitionDetector detector = new TemplatePartitionDetector("{flag}");

        List<StorageEntry> files = List.of(entry("s3://bucket/data/True/file1.parquet"), entry("s3://bucket/data/False/file2.parquet"));

        PartitionMetadata result = detector.detect(files, WarningSinks.FAILING);

        assertFalse(result.isEmpty());
        assertEquals(DataType.BOOLEAN, result.partitionColumns().get("flag"));
        assertEquals(true, values(result, files, "s3://bucket/data/True/file1.parquet").get("flag"));
        assertEquals(false, values(result, files, "s3://bucket/data/False/file2.parquet").get("flag"));
    }

    public void testMixedIntegerAndKeyword() {
        TemplatePartitionDetector detector = new TemplatePartitionDetector("{year}/{region}");

        List<StorageEntry> files = List.of(
            entry("s3://bucket/data/2024/us-east/file.parquet"),
            entry("s3://bucket/data/2023/eu-west/file.parquet")
        );

        PartitionMetadata result = detector.detect(files, WarningSinks.FAILING);

        assertFalse(result.isEmpty());
        assertEquals(DataType.INTEGER, result.partitionColumns().get("year"));
        assertEquals(DataType.KEYWORD, result.partitionColumns().get("region"));
    }

    /**
     * The template binds the last N segments before the filename, so files at differing depths would bind different
     * physical levels to the same column — over these three files with {@code {year}} the values would be 2024, 01
     * and 15, and a STATS BY year would bucket a day as a year. Mixed depth therefore yields no partition columns,
     * the same all-or-nothing stance {@code HivePartitionDetector} takes when its key sets disagree.
     */
    public void testMixedDepthReturnsEmpty() {
        List<StorageEntry> files = List.of(
            entry("s3://bucket/data/2024/f1.parquet"),
            entry("s3://bucket/data/2024/01/f2.parquet"),
            entry("s3://bucket/data/2024/01/15/f3.parquet")
        );

        assertTrue(
            "mixed depth must not bind a template column",
            new TemplatePartitionDetector("{year}").detect(files, WarningSinks.FAILING).isEmpty()
        );
        assertTrue(
            "mixed depth must not bind a multi-column template either",
            new TemplatePartitionDetector("{year}/{month}").detect(files, WarningSinks.FAILING).isEmpty()
        );
    }

    /** The uniform-depth case still binds, so the gate above is not simply switching template detection off. */
    public void testUniformDepthStillBinds() {
        List<StorageEntry> files = List.of(entry("s3://bucket/data/2024/01/f1.parquet"), entry("s3://bucket/data/2025/02/f2.parquet"));

        PartitionMetadata result = new TemplatePartitionDetector("{year}/{month}").detect(files, WarningSinks.FAILING);
        assertFalse(result.isEmpty());
        assertEquals(Set.of("year", "month"), result.partitionColumns().keySet());
    }

    private static StorageEntry entry(String path) {
        return new StorageEntry(StoragePath.of(path), 100, Instant.EPOCH);
    }

    /** With a sink the rename notice goes there, not to the response headers of whatever thread ran detection. */
    public void testReservedMetadataNameRenameWarningGoesToSink() {
        List<StorageEntry> files = List.of(entry("s3://bucket/data/alpha/2024/file1.parquet"));
        List<String> sink = new ArrayList<>();

        PartitionMetadata result = new TemplatePartitionDetector("{_index}/{year}").detect(files, sink::add);

        assertEquals(DataType.KEYWORD, result.partitionColumns().get("_partition._index"));
        assertEquals(
            List.of(
                "Partition keys named like a metadata column are renamed to [_partition.<key>]",
                "partition key [_index] is named [_partition._index]"
            ),
            sink
        );
    }

    public void testWalkLayoutRightAlignsAwsLogs() {
        StoragePath prefix = StoragePath.of("s3://bucket/AWSLogs/012345678901/vpcflowlogs/us-east-1/");
        TemplatePartitionDetector.WalkLayout layout = TemplatePartitionDetector.walkLayout(
            prefix,
            "*/*/*/*.log.gz",
            "AWSLogs/{account}/vpcflowlogs/{region}/{year}/{month}/{day}"
        );
        assertNotNull(layout);
        assertEquals(Set.of("year", "month", "day"), layout.placeholderKeys());
        assertEquals("012345678901", layout.prefixBindings().get("account"));
        assertEquals("us-east-1", layout.prefixBindings().get("region"));
        assertEquals(3, layout.depth());
        assertTrue(layout.level(0).isPlaceholder());
        assertEquals(List.of("year"), layout.level(0).names());
        assertFalse(layout.level(0).globSpelled());
        Map<String, String> bound = layout.bindings("/AWSLogs/012345678901/vpcflowlogs/us-east-1/2026/11");
        assertEquals("2026", bound.get("year"));
        assertEquals("11", bound.get("month"));
        assertFalse(bound.containsKey("day"));
    }

    public void testWalkLayoutMarksGlobSpelledLiteral() {
        TemplatePartitionDetector.WalkLayout layout = TemplatePartitionDetector.walkLayout(
            StoragePath.of("s3://bucket/AWSLogs/"),
            "*/vpcflowlogs/*/*/*.log.gz",
            "AWSLogs/{account}/vpcflowlogs/{region}/{year}"
        );
        assertNotNull(layout);
        assertTrue(layout.level(1).isLiteral());
        assertTrue(layout.level(1).globSpelled());
        assertEquals("vpcflowlogs", layout.level(1).literal());
        TemplatePartitionDetector.WalkLayout starred = TemplatePartitionDetector.walkLayout(
            StoragePath.of("s3://bucket/AWSLogs/"),
            "*/*/*/*/*.log.gz",
            "AWSLogs/{account}/vpcflowlogs/{region}/{year}"
        );
        assertNotNull(starred);
        assertTrue(starred.level(1).isLiteral());
        assertFalse(starred.level(1).globSpelled());
        assertEquals("vpcflowlogs", starred.level(1).literal());
    }

    public void testWalkLayoutRejectsGlobstar() {
        assertNull(TemplatePartitionDetector.walkLayout(StoragePath.of("s3://bucket/logs/"), "**/*.parquet", "{year}"));
        assertFalse(TemplatePartitionDetector.walkableGlob("**/*.parquet"));
        assertFalse(TemplatePartitionDetector.walkableGlob("logs/*/" + "**/*.parquet"));
        assertTrue(TemplatePartitionDetector.walkableGlob("*/*.parquet"));
    }

    /**
     * Two glob dirs, template {@code {year}}: mixed {@code year=2024/2025/a.parquet} binds 2025
     * via {@code fileBindings} / {@code columnValue} (filename dropped). Hive first-wins binds 2024.
     */
    public void testWalkLayoutFileBindingsDropsFilenameOnMixedHivePrefix() {
        TemplatePartitionDetector.WalkLayout layout = TemplatePartitionDetector.walkLayout(
            StoragePath.of("s3://bucket/data/"),
            "*/*/*.parquet",
            "{year}"
        );
        assertNotNull(layout);
        String mixed = StoragePath.of("s3://bucket/data/year=2024/2025/a.parquet").path();
        assertEquals("2025", layout.fileBindings(mixed).get("year"));
        assertEquals("2025", TemplatePartitionDetector.columnValue(mixed, "year", "{year}"));
        assertEquals("2024", PartitionValueMatcher.pathBindings(mixed).get("year"));
    }

    /**
     * Empty glob dirs keep a slot that {@link TemplatePartitionDetector#nonEmptySegments} drops.
     * Binding that empty string as a placeholder literal would apply {@code x} filters to the
     * folder that actually binds {@code y}. Fail closed — no walk.
     */
    public void testWalkLayoutRejectsEmptyGlobDirectory() {
        assertFalse(TemplatePartitionDetector.walkableGlob("*/*//*.parquet"));
        assertNull(TemplatePartitionDetector.walkLayout(StoragePath.of("s3://bucket/data/"), "*/*//*.parquet", "{x}/{y}"));
        assertTrue(TemplatePartitionDetector.walkableGlob("*/*/*.parquet"));
    }

    /**
     * Numeric account stays {@code *}; string region splices mid-glob. That literal is a pre-bound
     * placeholder, not a layout reject — otherwise the walk never starts and listing goes flat.
     */
    public void testWalkLayoutBindsSplicedPlaceholderLiteral() {
        TemplatePartitionDetector.WalkLayout layout = TemplatePartitionDetector.walkLayout(
            StoragePath.of("s3://bucket/AWSLogs/"),
            "*/vpcflowlogs/us-east-1/*/*/*/*.log.gz",
            "AWSLogs/{account}/vpcflowlogs/{region}/{year}/{month}/{day}"
        );
        assertNotNull(layout);
        assertEquals(Set.of("account", "year", "month", "day"), layout.placeholderKeys());
        assertEquals("us-east-1", layout.prefixBindings().get("region"));
        assertFalse(layout.prefixBindings().containsKey("account"));
        assertTrue(layout.level(0).isPlaceholder());
        assertEquals(List.of("account"), layout.level(0).names());
        assertTrue(layout.level(1).globSpelled());
        assertEquals("vpcflowlogs", layout.level(1).literal());
        assertTrue(layout.level(2).globSpelled());
        assertEquals("us-east-1", layout.level(2).literal());
        assertTrue(layout.level(3).isPlaceholder());
        assertEquals(List.of("year"), layout.level(3).names());
        Map<String, String> bound = layout.bindings("/AWSLogs/012345678901/vpcflowlogs/us-east-1/2026");
        assertEquals("012345678901", bound.get("account"));
        assertEquals("us-east-1", bound.get("region"));
        assertEquals("2026", bound.get("year"));
    }

    /**
     * Repeated placeholder whose spellings disagree cannot be trusted. Trailing {@code *} keeps the
     * glob walkable so this is {@code bindIfAgree}, not the no-directory-star gate. Prefix dirs used
     * to last-win; they now reject too.
     */
    public void testWalkLayoutRejectsDisagreeingSplicedPlaceholder() {
        StoragePath prefix = StoragePath.of("s3://bucket/logs/");
        assertNull(TemplatePartitionDetector.walkLayout(prefix, "foo/bar/*/*.parquet", "{x}/{x}/{y}"));
        TemplatePartitionDetector.WalkLayout agreed = TemplatePartitionDetector.walkLayout(prefix, "foo/foo/*/*.parquet", "{x}/{x}/{y}");
        assertNotNull(agreed);
        assertEquals("foo", agreed.prefixBindings().get("x"));
        assertEquals(Set.of("y"), agreed.placeholderKeys());
        assertNull(TemplatePartitionDetector.walkLayout(StoragePath.of("s3://bucket/logs/foo/bar/"), "*/*.parquet", "{x}/{x}/{y}"));
        TemplatePartitionDetector.WalkLayout prefixAgreed = TemplatePartitionDetector.walkLayout(
            StoragePath.of("s3://bucket/logs/foo/foo/"),
            "*/*.parquet",
            "{x}/{x}/{y}"
        );
        assertNotNull(prefixAgreed);
        assertEquals("foo", prefixAgreed.prefixBindings().get("x"));
    }

    public void testCompositeLayoutsAndVariableWidthTemporal() {
        // All 6 #3194 layouts + y={year}/m={month}/d={day}/h={hour}/m={minute}
        List<StorageEntry> dtDaily = List.of(
            entry("s3://bucket/data/dt=2026-08-29/a.parquet"),
            entry("s3://bucket/data/dt=2026-9-5/b.parquet")
        );
        PartitionMetadata md1 = new TemplatePartitionDetector("dt={year}-{month}-{day}").detect(dtDaily, WarningSinks.FAILING);
        assertEquals(Map.of("year", DataType.INTEGER, "month", DataType.INTEGER, "day", DataType.INTEGER), md1.partitionColumns());
        assertEquals(Map.of("year", 2026, "month", 8, "day", 29), md1.valuesAsMap(0));
        assertEquals(Map.of("year", 2026, "month", 9, "day", 5), md1.valuesAsMap(1));

        PartitionMetadata md2 = new TemplatePartitionDetector("dt={year}-{month}-{day}-{hour}").detect(
            List.of(entry("s3://bucket/data/dt=2026-08-29-14/a.parquet")),
            WarningSinks.FAILING
        );
        assertEquals(Map.of("year", 2026, "month", 8, "day", 29, "hour", 14), md2.valuesAsMap(0));

        PartitionMetadata md3 = new TemplatePartitionDetector("{year}-{month}-{day}").detect(
            List.of(entry("s3://bucket/data/2026-08-29/a.parquet")),
            WarningSinks.FAILING
        );
        assertEquals(Map.of("year", 2026, "month", 8, "day", 29), md3.valuesAsMap(0));

        PartitionMetadata md4 = new TemplatePartitionDetector("{year}{month}{day}").detect(
            List.of(entry("s3://bucket/data/20260829/a.parquet")),
            WarningSinks.FAILING
        );
        assertEquals(Map.of("year", 2026, "month", 8, "day", 29), md4.valuesAsMap(0));

        PartitionMetadata md5 = new TemplatePartitionDetector("{year}{month}{day}{hour}").detect(
            List.of(entry("s3://bucket/data/2026082914/a.parquet")),
            WarningSinks.FAILING
        );
        assertEquals(Map.of("year", 2026, "month", 8, "day", 29, "hour", 14), md5.valuesAsMap(0));

        PartitionMetadata md6 = new TemplatePartitionDetector("{year}-{month}-{day}/{hour}").detect(
            List.of(entry("s3://bucket/data/2026-08-29/14/a.parquet")),
            WarningSinks.FAILING
        );
        assertEquals(Map.of("year", 2026, "month", 8, "day", 29, "hour", 14), md6.valuesAsMap(0));

        PartitionMetadata md7 = new TemplatePartitionDetector("y={year}/m={month}/d={day}/h={hour}/m={minute}").detect(
            List.of(entry("s3://bucket/data/y=2026/m=08/d=29/h=14/m=30/a.parquet")),
            WarningSinks.FAILING
        );
        assertEquals(Map.of("year", 2026, "month", 8, "day", 29, "hour", 14, "minute", 30), md7.valuesAsMap(0));
    }

    public void testCompositeRawMatchThenDecodeAndAmbiguity() {
        PartitionMetadata encoded = new TemplatePartitionDetector("dt={a}-{b}").detect(
            List.of(entry("s3://bucket/data/dt=x%2Dy-z/a.parquet")),
            WarningSinks.FAILING
        );
        assertEquals(Map.of("a", "x-y", "b", "z"), encoded.valuesAsMap(0));

        assertEquals("x-y", TemplatePartitionDetector.columnValue("s3://bucket/data/dt=x%2Dy-z/a.parquet", "a", "dt={a}-{b}"));
        assertNull(TemplatePartitionDetector.columnValue("s3://bucket/data/dt=2026-08%2D29/a.parquet", "month", "dt={year}-{month}-{day}"));

        PartitionMetadata lazy = new TemplatePartitionDetector("{region}-{zone}").detect(
            List.of(entry("s3://bucket/data/us-east-1-a/a.parquet")),
            WarningSinks.FAILING
        );
        assertEquals(Map.of("region", "us", "zone", "east-1-a"), lazy.valuesAsMap(0));

        PartitionMetadata mixed = new TemplatePartitionDetector("{region}-{year}").detect(
            List.of(entry("s3://bucket/data/us-east-1-2026/a.parquet")),
            WarningSinks.FAILING
        );
        assertEquals(Map.of("region", "us-east-1", "year", 2026), mixed.valuesAsMap(0));
    }

    public void testCompositeNullBindOnStrayFolderAndSingleBoundedWarning() {
        TemplatePartitionDetector detector = new TemplatePartitionDetector("dt={year}-{month}-{day}");
        List<StorageEntry> files = List.of(
            entry("s3://bucket/data/dt=2026-08-29/a.parquet"),
            entry("s3://bucket/data/dt=bad/b.parquet"),
            entry("s3://bucket/data/_temporary/c.parquet")
        );
        List<String> warnings = new ArrayList<>();
        PartitionMetadata md = detector.detect(files, warnings::add);
        assertFalse(md.isEmpty());
        assertEquals(Map.of("year", 2026, "month", 8, "day", 29), md.valuesAsMap(0));
        assertNull(md.getValue(1, "year"));
        assertNull(md.getValue(1, "month"));
        assertNull(md.getValue(1, "day"));
        assertNull(md.getValue(2, "year"));
        assertEquals(1, warnings.size());
        assertTrue(warnings.getFirst().contains("dt=bad"));

        // Second detect() call (e.g. cached listing replay) emits 1 warning per query, never duplicated within one call.
        List<String> secondWarnings = new ArrayList<>();
        detector.detect(files, secondWarnings::add);
        assertEquals(1, secondWarnings.size());
    }

    public void testCompositeMismatchWarningCountsDistinctFolders() {
        TemplatePartitionDetector detector = new TemplatePartitionDetector("dt={year}-{month}-{day}");
        List<StorageEntry> sameFolder = new ArrayList<>();
        sameFolder.add(entry("s3://bucket/data/dt=2026-08-29/valid.parquet"));
        for (int i = 0; i < 50; i++) {
            sameFolder.add(entry("s3://bucket/data/dt=bad/part-" + i + ".parquet"));
        }
        List<String> singleFolderWarnings = new ArrayList<>();
        detector.detect(sameFolder, singleFolderWarnings::add);
        assertEquals(
            List.of("partition_path [dt={year}-{month}-{day}] did not match [dt=bad]; affected partition columns read as null"),
            singleFolderWarnings
        );

        List<StorageEntry> multiFolder = List.of(
            entry("s3://bucket/data/dt=bad1/a.parquet"),
            entry("s3://bucket/data/dt=bad1/b.parquet"),
            entry("s3://bucket/data/dt=bad2/a.parquet"),
            entry("s3://bucket/data/dt=bad2/b.parquet"),
            entry("s3://bucket/data/dt=bad3/a.parquet")
        );
        List<String> multiFolderWarnings = new ArrayList<>();
        detector.detect(multiFolder, multiFolderWarnings::add);
        assertEquals(
            List.of(
                "partition_path [dt={year}-{month}-{day}] did not match [dt=bad1] (and 2 more); affected partition columns read as null"
            ),
            multiFolderWarnings
        );
    }

    public void testCompositeStrayNestedDepthStillReturnsEmpty() {
        TemplatePartitionDetector detector = new TemplatePartitionDetector("dt={year}-{month}-{day}");
        List<StorageEntry> files = List.of(
            entry("s3://bucket/data/dt=2026-08-29/a.parquet"),
            entry("s3://bucket/data/_temporary/0/task/part-0.parquet")
        );
        assertTrue(detector.detect(files, WarningSinks.FAILING).isEmpty());
    }

    public void testCompositeReservedNameSurfaced() {
        List<String> warnings = new ArrayList<>();
        PartitionMetadata md = new TemplatePartitionDetector("dt={_index}-{year}").detect(
            List.of(entry("s3://bucket/data/dt=alpha-2026/a.parquet")),
            warnings::add
        );
        assertEquals(Map.of("_partition._index", "alpha", "year", 2026), md.valuesAsMap(0));
        assertEquals(2, warnings.size());
    }

    public void testLenientParseTemplateDegradesOverCapAdjacentNonTemporalAndUnbalanced() {
        // >8 placeholders, adjacent non-temporal, unbalanced braces, and glob metacharacters in composite
        // literals all degrade cleanly to Literal without throwing.
        assertEquals(List.of(), TemplatePartitionDetector.parseTemplateColumns("{a}-{b}-{c}-{d}-{e}-{f}-{g}-{h}-{i}"));
        assertEquals(List.of(), TemplatePartitionDetector.parseTemplateColumns("{region}{zone}"));
        assertEquals(List.of(), TemplatePartitionDetector.parseTemplateColumns("dt={year"));
        assertEquals(List.of(), TemplatePartitionDetector.parseTemplateColumns("dt=*-{year}-{month}"));
        assertEquals(List.of(), TemplatePartitionDetector.parseTemplateColumns("dt?={year}"));
    }

    public void testCompositeLinearMatcherSuffixMixedAdjacentAndBoundedWork() {
        // Trailing suffix + mixed adjacent/separated placeholders
        TemplatePartitionDetector suffixDetector = new TemplatePartitionDetector("{year}{month}-{day}_logs");
        PartitionMetadata suffixMd = suffixDetector.detect(
            List.of(entry("s3://bucket/data/202608-29_logs/a.parquet")),
            WarningSinks.FAILING
        );
        assertEquals(Map.of("year", 2026, "month", 8, "day", 29), suffixMd.valuesAsMap(0));

        // Leftmost-lazy semantics on digit-delimited {a}1{year} + deterministic O(k * n) work bound
        TemplatePartitionDetector digitSep = new TemplatePartitionDetector("{a}1{year}");
        TemplateSegment.Composite digitSepComp = (TemplateSegment.Composite) TemplatePartitionDetector.parseTemplate("{a}1{year}")
            .getFirst();
        PartitionMetadata lazyDigitMd = digitSep.detect(List.of(entry("s3://bucket/data/11112026/f.parquet")), WarningSinks.FAILING);
        assertEquals(1, lazyDigitMd.getValue(0, "a"));
        assertEquals(112026, lazyDigitMd.getValue(0, "year"));

        String digitMatch = "1".repeat(256) + "2026";
        assertEquals(List.of(Map.entry("a", "1"), Map.entry("year", "1".repeat(254) + "2026")), digitSepComp.extractBindings(digitMatch));
        assertTrue(digitSepComp.matchWork(digitMatch, new String[2]) <= 3 * digitMatch.length() + 2);

        String digitFail = "1".repeat(512) + "x";
        List<String> digitWarnings = new ArrayList<>();
        PartitionMetadata noDigitMatch = digitSep.detect(
            List.of(entry("s3://bucket/data/" + digitFail + "/f.parquet")),
            digitWarnings::add
        );
        assertNull(noDigitMatch.getValue(0, "a"));
        assertEquals(1, digitWarnings.size());
        assertTrue(digitSepComp.matchWork(digitFail, null) <= 3 * digitFail.length());

        // Adjacent fixed-width placeholders reject trailing extra digits or short runs.
        TemplateSegment.Composite adjacentComp = (TemplateSegment.Composite) TemplatePartitionDetector.parseTemplate("{year}{month}{day}")
            .getFirst();
        assertFalse(adjacentComp.matchesRaw("202608291"));
        assertFalse(adjacentComp.matchesRaw("2026082"));

        // Deterministic O(k * n) work bound on repeated-delimiter adversarial input
        TemplatePartitionDetector eightCol = new TemplatePartitionDetector("{a}-{b}-{c}-{d}-{e}-{f}-{g}-{year}");
        TemplateSegment.Composite eightComp = (TemplateSegment.Composite) TemplatePartitionDetector.parseTemplate(
            "{a}-{b}-{c}-{d}-{e}-{f}-{g}-{year}"
        ).getFirst();
        String repeatedFail = "a-".repeat(128) + "fail";
        List<String> warnings = new ArrayList<>();
        PartitionMetadata noMatch = eightCol.detect(List.of(entry("s3://bucket/data/" + repeatedFail + "/f.parquet")), warnings::add);
        assertNull(noMatch.getValue(0, "a"));
        assertEquals(1, warnings.size());
        assertTrue(eightComp.matchWork(repeatedFail, null) <= 9 * repeatedFail.length());

        // Long overlapping literal separator with unconstrained final capture satisfies O(k * n + |template|) work bound.
        String longSep = "ab".repeat(32) + "c";
        String longTpl = "{a}" + longSep + "{b}";
        TemplateSegment.Composite longComp = (TemplateSegment.Composite) TemplatePartitionDetector.parseTemplate(longTpl).getFirst();
        String longInput = "x" + "ab".repeat(200) + "d";
        assertFalse(longComp.matchesRaw(longInput));
        assertTrue(longComp.matchWork(longInput, null) <= 5 * longInput.length() + 2 * longTpl.length());
        String longMatch = "x" + longSep + "tail";
        String[] captured = new String[2];
        assertTrue(longComp.matchWork(longMatch, captured) <= 5 * longMatch.length() + 2 * longTpl.length());
        assertEquals(List.of("x", "tail"), List.of(captured));
        assertEquals(List.of(Map.entry("a", "x"), Map.entry("b", "tail")), longComp.extractBindings(longMatch));
    }

    public void testCompositeWalkLayoutAndPrefixStarGlob() {
        assertTrue(TemplatePartitionDetector.walkableGlob("dt=*/*.parquet"));
        TemplatePartitionDetector.WalkLayout layout = TemplatePartitionDetector.walkLayout(
            StoragePath.of("s3://bucket/data/"),
            "dt=*/*.parquet",
            "dt={year}-{month}-{day}"
        );
        assertNotNull(layout);
        assertEquals(1, layout.depth());
        TemplatePartitionDetector.WalkLayout.Level level = layout.level(0);
        assertTrue(level.isComposite());
        assertEquals(List.of("year", "month", "day"), level.names());
        assertEquals("dt=", level.globPrefix());
        assertTrue(level.matchesGlobPrefix("dt=2026-08-29"));
        assertFalse(level.matchesGlobPrefix("_temporary"));
        assertEquals(
            Map.of("year", "2026", "month", "08", "day", "29"),
            layout.bindings(StoragePath.of("s3://bucket/data/dt=2026-08-29").path())
        );
        assertEquals(
            Map.of("year", "2026", "month", "08", "day", "29"),
            layout.fileBindings(StoragePath.of("s3://bucket/data/dt=2026-08-29/part-0.parquet").path())
        );

        // Wrong prefix* rejected against composite's mandatory literal prefix
        assertNull(TemplatePartitionDetector.walkLayout(StoragePath.of("s3://bucket/data/"), "day=*/*.parquet", "dt={year}-{month}-{day}"));

        // Exact glob-spelled composite slot pre-binds all columns
        TemplatePartitionDetector.WalkLayout spelled = TemplatePartitionDetector.walkLayout(
            StoragePath.of("s3://bucket/data/"),
            "dt=2026-08-29/*/*.parquet",
            "dt={year}-{month}-{day}/{hour}"
        );
        assertNotNull(spelled);
        assertEquals(Map.of("year", "2026", "month", "08", "day", "29"), spelled.prefixBindings());
    }

    public void testDetectStampsTemplateDepthAndMixedDepthIsEmpty() {
        List<StorageEntry> sameDepth = List.of(entry("s3://b/logs/2024/a.csv"), entry("s3://b/logs/2025/b.csv"));
        PartitionMetadata detected = new TemplatePartitionDetector("{year}").detect(sameDepth, w -> {});
        assertEquals(2, detected.templateDepth());
        assertEquals(2024, detected.getValue(0, "year"));
        assertEquals(2025, detected.getValue(1, "year"));

        List<StorageEntry> mixedDepth = List.of(entry("s3://b/logs/2024/a.csv"), entry("s3://b/logs/2024/01/15/b.csv"));
        PartitionMetadata empty = new TemplatePartitionDetector("{year}").detect(mixedDepth, w -> {});
        assertTrue(empty.isEmpty());
        assertEquals(-1, empty.templateDepth());
    }

    public void testColumnValueEnforcesExpectedDepthAndWholeFileRepeatedPlaceholderAgreement() {
        // Depth check distinguishes exact match from deeper path; -1 preserves listing-time pruner behavior.
        assertEquals("2024", TemplatePartitionDetector.columnValue("/logs/2024/a.csv", "year", "{year}", 2));
        assertNull(TemplatePartitionDetector.columnValue("/logs/2024/01/15/a.csv", "year", "{year}", 2));
        assertEquals("15", TemplatePartitionDetector.columnValue("/logs/2024/01/15/a.csv", "year", "{year}", -1));
        assertEquals("15", TemplatePartitionDetector.columnValue("/logs/2024/01/15/a.csv", "year", "{year}"));

        // Repeated placeholder {x}/{y}/{x} rejects the whole file when x disagrees, even when asking for y.
        assertNull(TemplatePartitionDetector.columnValue("/a/b/c/f.csv", "y", "{x}/{y}/{x}", 3));
        assertNull(TemplatePartitionDetector.columnValue("/a/b/c/f.csv", "x", "{x}/{y}/{x}", 3));
        assertNull(TemplatePartitionDetector.columnValue("/a/b/c/f.csv", "y", "{x}/{y}/{x}"));
        assertEquals("b", TemplatePartitionDetector.columnValue("/a/b/a/f.csv", "y", "{x}/{y}/{x}", 3));
        assertEquals("a", TemplatePartitionDetector.columnValue("/a/b/a/f.csv", "x", "{x}/{y}/{x}", 3));
    }

    private static Map<String, Object> values(PartitionMetadata result, List<StorageEntry> files, String path) {
        for (int i = 0; i < files.size(); i++) {
            if (files.get(i).path().toString().equals(path)) {
                return result.valuesAsMap(i);
            }
        }
        throw new AssertionError("no file [" + path + "]");
    }

}
