/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.lucene.query;

import org.elasticsearch.common.Strings;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.compute.lucene.pass.PassProfile;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.test.AbstractWireSerializingTestCase;
import org.elasticsearch.test.ESTestCase;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

import static org.hamcrest.Matchers.equalTo;

public class LuceneSourceOperatorStatusTests extends AbstractWireSerializingTestCase<LuceneSourceOperator.Status> {
    public static LuceneSourceOperator.Status simple() {
        return new LuceneSourceOperator.Status(
            2,
            List.of("*:*"),
            List.of("a:0", "a:1"),
            1002,
            0,
            1,
            5,
            123,
            99990,
            8000,
            222,
            4096,
            Map.of("b:0", LuceneSliceQueue.PartitioningStrategy.SHARD, "a:1", LuceneSliceQueue.PartitioningStrategy.DOC),
            null,
            null
        );
    }

    public static String simpleToJson() {
        return """
            {
              "processed_slices" : 2,
              "processed_queries" : [
                "*:*"
              ],
              "processed_shards" : [
                "a:0",
                "a:1"
              ],
              "process_nanos" : 1002,
              "process_time" : "1micros",
              "slice_index" : 0,
              "total_slices" : 1,
              "pages_emitted" : 5,
              "slice_min" : 123,
              "slice_max" : 99990,
              "current" : 8000,
              "rows_emitted" : 222,
              "bytes_read" : 4096,
              "partitioning_strategies" : {
                "a:1" : "DOC",
                "b:0" : "SHARD"
              }
            }""";
    }

    public void testToXContent() {
        assertThat(Strings.toString(simple(), true, true), equalTo(simpleToJson()));
    }

    public void testToXContentWithMinCompetitive() {
        LuceneSourceOperator.Status status = new LuceneSourceOperator.Status(
            2,
            List.of("*:*"),
            List.of("a:0", "a:1"),
            1002,
            0,
            1,
            5,
            123,
            99990,
            8000,
            222,
            4096,
            Map.of("b:0", LuceneSliceQueue.PartitioningStrategy.SHARD, "a:1", LuceneSliceQueue.PartitioningStrategy.DOC),
            MinCompetitiveQueryStatusTests.simple(),
            null
        );
        assertThat(Strings.toString(status, true, true), equalTo("""
            {
              "processed_slices" : 2,
              "processed_queries" : [
                "*:*"
              ],
              "processed_shards" : [
                "a:0",
                "a:1"
              ],
              "process_nanos" : 1002,
              "process_time" : "1micros",
              "slice_index" : 0,
              "total_slices" : 1,
              "pages_emitted" : 5,
              "slice_min" : 123,
              "slice_max" : 99990,
              "current" : 8000,
              "rows_emitted" : 222,
              "bytes_read" : 4096,
              "partitioning_strategies" : {
                "a:1" : "DOC",
                "b:0" : "SHARD"
              },
              "min_competitive" : {
                "changed_value" : 2,
                "match_all" : 0,
                "match_none" : 1,
                "greater_than_min_competitive" : 3,
                "update_invocations" : 5,
                "update_nanos" : 450000,
                "update_time" : "450micros"
              }
            }"""));
    }

    @Override
    protected Writeable.Reader<LuceneSourceOperator.Status> instanceReader() {
        return LuceneSourceOperator.Status::new;
    }

    @Override
    public LuceneSourceOperator.Status createTestInstance() {
        return new LuceneSourceOperator.Status(
            randomNonNegativeInt(),
            randomProcessedQueries(),
            randomProcessedShards(),
            randomNonNegativeLong(),
            randomNonNegativeInt(),
            randomNonNegativeInt(),
            randomNonNegativeInt(),
            randomNonNegativeInt(),
            randomNonNegativeInt(),
            randomNonNegativeInt(),
            randomNonNegativeLong(),
            randomNonNegativeLong(),
            randomPartitioningStrategies(),
            randomMinCompetitiveStatus(),
            randomBoolean() ? null : randomSourcePass()
        );
    }

    @Nullable
    private static MinCompetitiveQuery.Status randomMinCompetitiveStatus() {
        return randomBoolean()
            ? null
            : new MinCompetitiveQuery.Status(
                randomNonNegativeInt(),
                randomNonNegativeInt(),
                randomNonNegativeInt(),
                randomNonNegativeInt(),
                randomNonNegativeInt(),
                randomNonNegativeLong()
            );
    }

    private static PassProfile.Status randomSourcePass() {
        return new PassProfile.Status(
            randomNonNegativeLong(),
            randomNonNegativeLong(),
            randomNonNegativeLong(),
            randomNonNegativeLong(),
            randomList(
                3,
                () -> new PassProfile.Stage(
                    randomAlphaOfLength(5),
                    randomNonNegativeLong(),
                    randomNonNegativeLong(),
                    randomNonNegativeLong()
                )
            )
        );
    }

    private static List<String> randomProcessedQueries() {
        int size = between(0, 10);
        Set<String> set = new TreeSet<>();
        while (set.size() < size) {
            set.add(randomAlphaOfLength(5));
        }
        return List.copyOf(set);
    }

    private static List<String> randomProcessedShards() {
        int size = between(0, 10);
        Set<String> set = new TreeSet<>();
        while (set.size() < size) {
            set.add(randomAlphaOfLength(3) + ":" + between(0, 10));
        }
        return List.copyOf(set);
    }

    private static Map<String, LuceneSliceQueue.PartitioningStrategy> randomPartitioningStrategies() {
        int size = between(0, 10);
        Map<String, LuceneSliceQueue.PartitioningStrategy> partitioningStrategies = new HashMap<>();
        while (partitioningStrategies.size() < size) {
            partitioningStrategies.put(
                randomAlphaOfLength(3) + ":" + between(0, 10),
                randomFrom(LuceneSliceQueue.PartitioningStrategy.values())
            );
        }
        return partitioningStrategies;
    }

    @Override
    protected LuceneSourceOperator.Status mutateInstance(LuceneSourceOperator.Status instance) {
        int processedSlices = instance.processedSlices();
        List<String> processedQueries = instance.processedQueries();
        List<String> processedShards = instance.processedShards();
        long processNanos = instance.processNanos();
        int sliceIndex = instance.sliceIndex();
        int totalSlices = instance.totalSlices();
        int pagesEmitted = instance.pagesEmitted();
        int sliceMin = instance.sliceMin();
        int sliceMax = instance.sliceMax();
        int current = instance.current();
        long rowsEmitted = instance.rowsEmitted();
        long bytesRead = instance.bytesRead();
        Map<String, LuceneSliceQueue.PartitioningStrategy> partitioningStrategies = instance.partitioningStrategies();
        MinCompetitiveQuery.Status minCompetitive = instance.minCompetitive();
        PassProfile.Status sourcePass = instance.sourcePass();
        switch (between(0, 14)) {
            case 0 -> processedSlices = randomValueOtherThan(processedSlices, ESTestCase::randomNonNegativeInt);
            case 1 -> processedQueries = randomValueOtherThan(processedQueries, LuceneSourceOperatorStatusTests::randomProcessedQueries);
            case 2 -> processedShards = randomValueOtherThan(processedShards, LuceneSourceOperatorStatusTests::randomProcessedShards);
            case 3 -> processNanos = randomValueOtherThan(processNanos, ESTestCase::randomNonNegativeLong);
            case 4 -> sliceIndex = randomValueOtherThan(sliceIndex, ESTestCase::randomNonNegativeInt);
            case 5 -> totalSlices = randomValueOtherThan(totalSlices, ESTestCase::randomNonNegativeInt);
            case 6 -> pagesEmitted = randomValueOtherThan(pagesEmitted, ESTestCase::randomNonNegativeInt);
            case 7 -> sliceMin = randomValueOtherThan(sliceMin, ESTestCase::randomNonNegativeInt);
            case 8 -> sliceMax = randomValueOtherThan(sliceMax, ESTestCase::randomNonNegativeInt);
            case 9 -> current = randomValueOtherThan(current, ESTestCase::randomNonNegativeInt);
            case 10 -> rowsEmitted = randomValueOtherThan(rowsEmitted, ESTestCase::randomNonNegativeLong);
            case 11 -> partitioningStrategies = randomValueOtherThan(
                partitioningStrategies,
                LuceneSourceOperatorStatusTests::randomPartitioningStrategies
            );
            case 12 -> bytesRead = randomValueOtherThan(bytesRead, ESTestCase::randomNonNegativeLong);
            case 13 -> minCompetitive = minCompetitive == null
                ? MinCompetitiveQueryStatusTests.simple()
                : (randomBoolean() ? null : MinCompetitiveQueryStatusTests.simple());
            case 14 -> sourcePass = sourcePass == null ? randomSourcePass() : null;
            default -> throw new UnsupportedOperationException();
        }
        return new LuceneSourceOperator.Status(
            processedSlices,
            processedQueries,
            processedShards,
            processNanos,
            sliceIndex,
            totalSlices,
            pagesEmitted,
            sliceMin,
            sliceMax,
            current,
            rowsEmitted,
            bytesRead,
            partitioningStrategies,
            minCompetitive,
            sourcePass
        );
    }
}
