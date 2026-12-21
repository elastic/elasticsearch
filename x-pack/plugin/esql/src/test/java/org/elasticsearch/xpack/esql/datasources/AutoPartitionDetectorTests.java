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
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;

public class AutoPartitionDetectorTests extends ESTestCase {

    public void testHivePathsAutoDetected() {
        PartitionDetector detector = AutoPartitionDetector.fromConfig(PartitionConfig.DEFAULT);

        List<StorageEntry> files = List.of(
            entry("s3://bucket/data/year=2024/file1.parquet"),
            entry("s3://bucket/data/year=2023/file2.parquet")
        );

        PartitionMetadata result = detector.detect(files, WarningSinks.FAILING);

        assertFalse(result.isEmpty());
        assertEquals(DataType.INTEGER, result.partitionColumns().get("year"));
    }

    public void testBarePathsWithTemplateConfig() {
        PartitionConfig config = new PartitionConfig(PartitionConfig.Strategy.AUTO, "{year}/{month}");
        PartitionDetector detector = AutoPartitionDetector.fromConfig(config);

        List<StorageEntry> files = List.of(
            entry("s3://bucket/data/2024/01/file1.parquet"),
            entry("s3://bucket/data/2023/12/file2.parquet")
        );

        PartitionMetadata result = detector.detect(files, WarningSinks.FAILING);

        assertFalse(result.isEmpty());
        assertEquals(DataType.INTEGER, result.partitionColumns().get("year"));
        assertEquals(DataType.INTEGER, result.partitionColumns().get("month"));
    }

    public void testBarePathsWithoutTemplateReturnsEmpty() {
        PartitionDetector detector = AutoPartitionDetector.fromConfig(PartitionConfig.DEFAULT);

        List<StorageEntry> files = List.of(
            entry("s3://bucket/data/2024/01/file1.parquet"),
            entry("s3://bucket/data/2023/12/file2.parquet")
        );

        PartitionMetadata result = detector.detect(files, WarningSinks.FAILING);
        assertTrue(result.isEmpty());
    }

    public void testHivePathsWithTemplateStrategyUsesTemplate() {
        PartitionConfig config = new PartitionConfig(PartitionConfig.Strategy.TEMPLATE, "{year}");
        PartitionDetector detector = new TemplatePartitionDetector("{year}");

        List<StorageEntry> files = List.of(
            entry("s3://bucket/data/year=2024/file.parquet"),
            entry("s3://bucket/data/year=2023/file.parquet")
        );

        PartitionMetadata result = detector.detect(files, WarningSinks.FAILING);
        assertFalse(result.isEmpty());
        // Template detector extracts the last segment before filename positionally
        assertEquals("year=2024", value(result, files, "s3://bucket/data/year=2024/file.parquet", "year"));
    }

    public void testNoneStrategyReturnsEmpty() {
        PartitionConfig config = new PartitionConfig(PartitionConfig.Strategy.NONE, null);
        PartitionDetector detector = GlobExpander.resolveDetector(config);

        assertNull(detector);
    }

    /**
     * {@code fromConfig} no longer defaults a null config to the Hive detector. The listing boundary always
     * resolves a {@link PartitionConfig}, so a null here is a programming error rather than a user-reachable
     * state.
     */
    public void testNullConfigIsRejected() {
        expectThrows(NullPointerException.class, () -> AutoPartitionDetector.fromConfig(null));
    }

    public void testAutoDetectorName() {
        AutoPartitionDetector detector = new AutoPartitionDetector(PartitionConfig.DEFAULT);
        assertEquals("auto", detector.name());
    }

    public void testHiveDetectedBeforeTemplate() {
        PartitionConfig config = new PartitionConfig(PartitionConfig.Strategy.AUTO, "{col}");
        PartitionDetector detector = AutoPartitionDetector.fromConfig(config);

        List<StorageEntry> files = List.of(
            entry("s3://bucket/data/year=2024/file1.parquet"),
            entry("s3://bucket/data/year=2023/file2.parquet")
        );

        PartitionMetadata result = detector.detect(files, WarningSinks.FAILING);
        assertFalse(result.isEmpty());
        // Hive should be detected first, so the column should be "year" not "col"
        assertTrue(result.partitionColumns().containsKey("year"));
        assertFalse(result.partitionColumns().containsKey("col"));
    }

    /** AUTO hands the declared types to whichever detector answers. */
    public void testDeclaredTypesReachBothDetectors() {
        Map<String, DataType> keyword = Map.of("year", DataType.KEYWORD);
        PartitionDetector detector = AutoPartitionDetector.fromConfig(
            new PartitionConfig(PartitionConfig.Strategy.AUTO, "{year}", keyword)
        );
        for (String path : List.of("s3://bucket/data/year=2024/file.parquet", "s3://bucket/data/2024/file.parquet")) {
            assertEquals(keyword, detector.detect(List.of(entry(path)), WarningSinks.FAILING).partitionColumns());
        }
    }

    /**
     * {@code snapshot=2024.05/} is a hive column above a template tail. AUTO must still bind {@code {year}/{month}},
     * or {@code WHERE year == 2024} has no such column.
     */
    public void testDottedParentDoesNotHideTemplateColumns() {
        PartitionConfig config = new PartitionConfig(PartitionConfig.Strategy.AUTO, "{year}/{month}");
        PartitionDetector detector = AutoPartitionDetector.fromConfig(config);
        List<StorageEntry> files = List.of(
            entry("s3://bucket/snapshot=2024.05/2024/01/f1.csv"),
            entry("s3://bucket/snapshot=2024.05/2023/12/f2.csv")
        );

        PartitionMetadata result = detector.detect(files, WarningSinks.FAILING);

        assertEquals(Set.of("year", "month"), result.partitionColumns().keySet());
        assertEquals(2024, value(result, files, "s3://bucket/snapshot=2024.05/2024/01/f1.csv", "year"));
        assertEquals(1, value(result, files, "s3://bucket/snapshot=2024.05/2024/01/f1.csv", "month"));
    }

    public void testAutoKeepsLegacyBehaviorForPureCompositeAndMixedTemplates() {
        List<StorageEntry> pureCompositeFiles = List.of(
            entry("s3://bucket/data/dt=2026-08-29/f1.parquet"),
            entry("s3://bucket/data/dt=2026-08-30/f2.parquet")
        );
        PartitionMetadata pureAuto = AutoPartitionDetector.fromConfig(
            new PartitionConfig(PartitionConfig.Strategy.AUTO, "dt={year}-{month}-{day}")
        ).detect(pureCompositeFiles, WarningSinks.FAILING);
        assertEquals(Set.of("dt"), pureAuto.partitionColumns().keySet());

        List<StorageEntry> mixedFiles = List.of(
            entry("s3://bucket/data/us-east-1/dt=2026-08/f1.parquet"),
            entry("s3://bucket/data/eu-west-1/dt=2026-09/f2.parquet")
        );
        PartitionMetadata mixedAuto = AutoPartitionDetector.fromConfig(
            new PartitionConfig(PartitionConfig.Strategy.AUTO, "{region}/dt={year}-{month}")
        ).detect(mixedFiles, WarningSinks.FAILING);
        assertEquals(Set.of("dt"), mixedAuto.partitionColumns().keySet());
    }

    private static StorageEntry entry(String path) {
        return new StorageEntry(StoragePath.of(path), 100, Instant.EPOCH);
    }

    private static Object value(PartitionMetadata result, List<StorageEntry> files, String path, String column) {
        for (int i = 0; i < files.size(); i++) {
            if (files.get(i).path().toString().equals(path)) {
                return result.getValue(i, column);
            }
        }
        throw new AssertionError("no file [" + path + "]");
    }
}
