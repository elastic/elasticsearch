/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.parquet.read.engine;

import org.elasticsearch.index.Index;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.parquet.write.table.TableReader;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.lessThanOrEqualTo;

/**
 * The data files that a copy serves. A search replica of a managed table serves the files of its own shard, of every history, in the
 * order of the histories and the sequence numbers. A copy of an unmanaged table serves the files whose path hashes to its shard, in the
 * order of the commits that added them.
 */
public class FollowedTableTests extends ESTestCase {

    private static final String ROOT = "s3://bucket/logs/uuid";
    private static final ShardId SHARD = new ShardId(new Index("logs", "uuid"), 1);

    private static TableReader.DataFileEntry file(int shard, String history, long from, long to) {
        return new TableReader.DataFileEntry(
            ROOT + String.format(Locale.ROOT, "/data/shard-%d/%s/%019d-%019d-attempt.parquet", shard, history, from, to),
            1000,
            to - from + 1
        );
    }

    public void testTheFilesOfTheShardInTheOrderOfHistoryAndSequenceNumber() {
        final List<TableReader.DataFileEntry> mine = List.of(
            file(1, "history-a", 0, 99),
            file(1, "history-a", 100, 199),
            file(1, "history-a", 200, 1099),
            file(1, "history-b", 0, 49)
        );
        final List<TableReader.DataFileEntry> all = new ArrayList<>(mine);
        all.add(file(0, "history-a", 0, 99));
        all.add(file(2, "history-c", 0, 99));
        // not a file of the write engine
        all.add(new TableReader.DataFileEntry(ROOT + "/data/other.parquet", 10, 1));
        Collections.shuffle(all, random());

        final List<TableReader.DataFileEntry> selected = FollowedTable.Managed.filesOfShard(
            SHARD,
            new TableReader.Contents(7, Map.of("elasticsearch.index_uuid", "uuid"), all)
        );
        assertThat(selected, equalTo(mine));
    }

    public void testATableOfAnotherIndexIsRefused() {
        final IllegalStateException e = expectThrows(
            IllegalStateException.class,
            () -> FollowedTable.Managed.filesOfShard(
                SHARD,
                new TableReader.Contents(7, Map.of("elasticsearch.index_uuid", "other"), List.of(file(1, "h", 0, 9)))
            )
        );
        assertThat(e.getMessage(), containsString("belongs to the index [other]"));
    }

    /** Each file of an unmanaged table is served by exactly one shard, and a shard keeps its files when the table gains others. */
    public void testAnUnmanagedTableSpreadsItsFilesOverTheShards() {
        final int numberOfShards = between(1, 5);
        final List<TableReader.DataFileEntry> files = new ArrayList<>();
        for (int i = 0; i < 50; i++) {
            files.add(new TableReader.DataFileEntry("s3://bucket/table/data/file-" + i + ".parquet", 1000, 10, randomLongBetween(1, 5)));
        }
        final TableReader.Contents contents = new TableReader.Contents(3, Map.of(), files);
        final Set<TableReader.DataFileEntry> seen = new HashSet<>();
        for (int shard = 0; shard < numberOfShards; shard++) {
            final List<TableReader.DataFileEntry> mine = FollowedTable.Unmanaged.filesOfShard(shard, numberOfShards, contents);
            for (int i = 1; i < mine.size(); i++) {
                assertThat(mine.get(i - 1).sequenceNumber(), lessThanOrEqualTo(mine.get(i).sequenceNumber()));
            }
            for (TableReader.DataFileEntry file : mine) {
                assertTrue("a file is served by one shard: " + file, seen.add(file));
            }

            // a later commit adds files: the shard keeps the files that it had, before the new ones
            final List<TableReader.DataFileEntry> more = new ArrayList<>(files);
            for (int i = 0; i < 20; i++) {
                more.add(new TableReader.DataFileEntry("s3://bucket/table/data/later-" + i + ".parquet", 1000, 10, 6));
            }
            Collections.shuffle(more, random());
            final List<TableReader.DataFileEntry> after = FollowedTable.Unmanaged.filesOfShard(
                shard,
                numberOfShards,
                new TableReader.Contents(4, Map.of(), more)
            );
            assertThat(after.subList(0, mine.size()), equalTo(mine));
        }
        assertThat(seen.size(), equalTo(files.size()));
    }
}
