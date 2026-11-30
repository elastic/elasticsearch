/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.parquet.read.engine;

import org.apache.lucene.util.SetOnce;
import org.elasticsearch.cluster.routing.Murmur3HashFunction;
import org.elasticsearch.index.mapper.FieldMapper;
import org.elasticsearch.index.mapper.Mapper;
import org.elasticsearch.index.mapper.MappingLookup;
import org.elasticsearch.index.mapper.MetadataFieldMapper;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.xpack.parquet.read.dv.Conversion;
import org.elasticsearch.xpack.parquet.read.dv.ParquetReadContext;
import org.elasticsearch.xpack.parquet.read.repository.FileLocation;
import org.elasticsearch.xpack.parquet.read.repository.ParquetBackedSettings;
import org.elasticsearch.xpack.parquet.read.repository.RepositoryLocation;
import org.elasticsearch.xpack.parquet.write.file.BatchParquetWriter;
import org.elasticsearch.xpack.parquet.write.table.TableReader;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * The Iceberg table that a {@link ParquetTableFollowEngine} follows, and who owns it. The engine reads every table the same way, but
 * a table that Elasticsearch writes and a table that it only mounts differ in four ways, and each kind states them in one place:
 *
 * <table>
 *   <caption>The two kinds of table</caption>
 *   <tr><th></th><th>{@link Managed}: the table of an index of the write engine</th><th>{@link Unmanaged}: a mounted table</th></tr>
 *   <tr><td>who commits</td><td>the primary of the index, and nothing else</td><td>a writer outside Elasticsearch</td></tr>
 *   <tr><td>where the fields come from</td><td>the mapping of the index, which may change</td>
 *       <td>the mount, which fixed them in the index settings</td></tr>
 *   <tr><td>what tells a copy to read a new version</td><td>the primary announces each version that it commits, and the scheduled
 *       refresh is a fallback</td><td>only the scheduled refresh ({@code index.refresh_interval})</td></tr>
 *   <tr><td>who deletes data files</td><td>the compaction of the primary, a delay after it replaced them</td>
 *       <td>never Elasticsearch; the writer, at any time</td></tr>
 * </table>
 *
 * <p>Neither kind lets the engine write or delete anything in the table: the engine only reads it, and keeps its own stubs in the store
 * of the shard.
 */
public abstract sealed class FollowedTable permits FollowedTable.Managed, FollowedTable.Unmanaged {

    /** Opens the reader of the table. The first read of the table calls it, on a thread that may use the repository. */
    @FunctionalInterface
    public interface Opener {
        TableReader open() throws IOException;
    }

    final ShardId shardId;
    private final String repository;
    private final List<String> tablePath;
    private final Opener opener;
    private final ParquetReadContext.Resolver resolver;
    private final SetOnce<TableReader> reader = new SetOnce<>();

    private FollowedTable(ShardId shardId, String repository, List<String> tablePath, Opener opener, ParquetReadContext.Resolver resolver) {
        this.shardId = shardId;
        this.repository = repository;
        this.tablePath = List.copyOf(tablePath);
        this.opener = opener;
        this.resolver = resolver;
    }

    /**
     * The table of an index of the write engine, which a search replica of the index follows.
     *
     * @param tablePath the path of the table in the repository
     */
    public static Managed managed(
        ShardId shardId,
        String repository,
        List<String> tablePath,
        Opener opener,
        ParquetReadContext.Resolver resolver
    ) {
        return new Managed(shardId, repository, tablePath, opener, resolver);
    }

    /**
     * A table that an index mounts. Its data files are spread over the shards of the index by the hash of their path.
     *
     * @param fields the fields that the mount derived from the schema of the table
     */
    public static Unmanaged unmanaged(
        ShardId shardId,
        int numberOfShards,
        String repository,
        List<String> tablePath,
        List<ParquetBackedSettings.FieldSpec> fields,
        Opener opener,
        ParquetReadContext.Resolver resolver
    ) {
        return new Unmanaged(shardId, numberOfShards, repository, tablePath, fields, opener, resolver);
    }

    /** The reader of the table, which the first call opens. */
    final TableReader tableReader() throws IOException {
        if (reader.get() == null) {
            reader.trySet(opener.open());
        }
        return reader.get();
    }

    /** Where a data file of the table is, as the stubs store it. */
    final FileLocation locate(TableReader.DataFileEntry file) {
        final TableReader tableReader = reader.get();
        assert tableReader != null : "a file is located after the table was read";
        return new RepositoryLocation(repository, String.join("/", tablePath) + "/" + file.pathInTable(tableReader.location()));
    }

    /** Opens the file that a stub references, see {@link ParquetReadContext.Resolver}. */
    final ParquetReadContext.Resolver resolver() {
        return resolver;
    }

    @Override
    public String toString() {
        return getClass().getSimpleName().toLowerCase(Locale.ROOT) + " table [" + repository + ":" + String.join("/", tablePath) + "]";
    }

    /** Chooses the data files of the table that the shard serves, in the order of their rows. */
    abstract List<TableReader.DataFileEntry> filesOfShard(TableReader.Contents contents);

    /**
     * The fields that the stubs serve, and the column of each. A field whose column a file lacks gets no binding in the stub of that
     * file. A conversion of {@link Conversion#NONE} for a floating point column means the sortable encoding of the column.
     */
    abstract List<ParquetBackedSettings.FieldSpec> fields(MappingLookup mappingLookup);

    /**
     * Whether the writer of the table announces the versions that it commits, so that a copy can wait for a version (see
     * {@link ParquetTableFollowEngine#addPrimaryTermAndGenerationListener}). A copy of a table that announces nothing finds a new
     * version only on its scheduled refresh.
     */
    public abstract boolean announcesVersions();

    /**
     * The table of an index of the write engine. The primary of the index commits it, and announces each version that it commits to its
     * search replicas. Its fields are the mapped fields of the index, and its data files are named by the shard, the history and the
     * range of sequence numbers that they hold.
     */
    public static final class Managed extends FollowedTable {

        private Managed(ShardId shardId, String repository, List<String> tablePath, Opener opener, ParquetReadContext.Resolver resolver) {
            super(shardId, repository, tablePath, opener, resolver);
        }

        /**
         * The files of the shard, of all its histories, in the order of history and range.
         *
         * @throws IllegalStateException if the table belongs to another index
         */
        @Override
        List<TableReader.DataFileEntry> filesOfShard(TableReader.Contents contents) {
            return filesOfShard(shardId, contents);
        }

        static List<TableReader.DataFileEntry> filesOfShard(ShardId shardId, TableReader.Contents contents) {
            final String owner = TableReader.ownerIndexUuid(contents.properties());
            if (owner != null && owner.equals(shardId.getIndex().getUUID()) == false) {
                throw new IllegalStateException(
                    "the table of " + shardId.getIndex() + " belongs to the index [" + owner + "]; set another [index.parquet.base_path]"
                );
            }
            final List<TableReader.DataFileEntry> files = new ArrayList<>();
            final Map<TableReader.DataFileEntry, TableReader.ShardFileName> names = new HashMap<>();
            for (TableReader.DataFileEntry file : contents.files()) {
                final TableReader.ShardFileName name = TableReader.parseShardFileName(file.location());
                if (name != null && name.shard() == shardId.id()) {
                    files.add(file);
                    names.put(file, name);
                }
            }
            files.sort(
                Comparator.comparing((TableReader.DataFileEntry file) -> names.get(file).historyUuid())
                    .thenComparingLong(file -> names.get(file).fromSeqNo())
            );
            return files;
        }

        /**
         * Each mapped field of a type that the engine writes is the column of the same name, a flat column named by the full path of the
         * field. A list field ({@code multi_value}) is a nested column and not served yet, so it finds no flat column and gets no binding.
         */
        @Override
        List<ParquetBackedSettings.FieldSpec> fields(MappingLookup mappingLookup) {
            final List<ParquetBackedSettings.FieldSpec> fields = new ArrayList<>();
            for (Mapper mapper : mappingLookup.fieldMappers()) {
                if (mapper instanceof FieldMapper fieldMapper
                    && (fieldMapper instanceof MetadataFieldMapper) == false
                    && BatchParquetWriter.SUPPORTED_FIELD_TYPES.contains(fieldMapper.typeName())) {
                    fields.add(new ParquetBackedSettings.FieldSpec(fieldMapper.fullPath(), fieldMapper.fullPath(), Conversion.NONE));
                }
            }
            fields.sort(Comparator.comparing(ParquetBackedSettings.FieldSpec::field));
            return fields;
        }

        @Override
        public boolean announcesVersions() {
            return true;
        }
    }

    /**
     * A table that an index mounts. A writer outside Elasticsearch commits it and may replace or delete any of its files at any time,
     * and announces nothing, so a copy finds a new version on its scheduled refresh. Its fields are the ones that the mount derived, and
     * a file belongs to the shard that the hash of its path chooses.
     */
    public static final class Unmanaged extends FollowedTable {

        private final int numberOfShards;
        private final List<ParquetBackedSettings.FieldSpec> fields;

        private Unmanaged(
            ShardId shardId,
            int numberOfShards,
            String repository,
            List<String> tablePath,
            List<ParquetBackedSettings.FieldSpec> fields,
            Opener opener,
            ParquetReadContext.Resolver resolver
        ) {
            super(shardId, repository, tablePath, opener, resolver);
            this.numberOfShards = numberOfShards;
            this.fields = List.copyOf(fields);
        }

        /**
         * The files whose path hashes to the shard, so that a file stays in its shard whatever other files the table gains or loses. They
         * are ordered by the commit that added them, so that an append adds stubs after the ones that the shard has.
         */
        @Override
        List<TableReader.DataFileEntry> filesOfShard(TableReader.Contents contents) {
            return filesOfShard(shardId.id(), numberOfShards, contents);
        }

        static List<TableReader.DataFileEntry> filesOfShard(int shard, int numberOfShards, TableReader.Contents contents) {
            final List<TableReader.DataFileEntry> files = new ArrayList<>();
            for (TableReader.DataFileEntry file : contents.files()) {
                if (Math.floorMod(Murmur3HashFunction.hash(file.location()), numberOfShards) == shard) {
                    files.add(file);
                }
            }
            files.sort(
                Comparator.comparingLong(TableReader.DataFileEntry::sequenceNumber).thenComparing(TableReader.DataFileEntry::location)
            );
            return files;
        }

        /** The fields that the mount derived: a change of the mapping of the index does not change them. */
        @Override
        List<ParquetBackedSettings.FieldSpec> fields(MappingLookup mappingLookup) {
            return fields;
        }

        @Override
        public boolean announcesVersions() {
            return false;
        }
    }
}
