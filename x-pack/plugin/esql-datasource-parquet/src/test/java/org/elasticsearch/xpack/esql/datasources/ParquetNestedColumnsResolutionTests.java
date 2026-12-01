/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.apache.parquet.conf.PlainParquetConfiguration;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.io.OutputFile;
import org.apache.parquet.io.PositionOutputStream;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.encryption.spi.EncryptionService;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasource.parquet.ParquetDataSourcePlugin;
import org.elasticsearch.xpack.esql.datasource.parquet.PlainCompressionCodecFactory;
import org.elasticsearch.xpack.esql.datasources.spi.AbstractTestStorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.DataSourcePlugin;
import org.elasticsearch.xpack.esql.datasources.spi.NestedColumns;
import org.elasticsearch.xpack.esql.datasources.spi.StorageChildren;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProvider;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProviderFactory;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;

import static org.hamcrest.Matchers.containsString;
import static org.mockito.Mockito.mock;

/**
 * Resolves datasets of real Parquet files, written here, through the Parquet reader and the resolver, so the nested-column
 * descriptions reconciled are the ones the footer walk records rather than hand-built ones.
 */
public class ParquetNestedColumnsResolutionTests extends ESTestCase {

    private static final String PREFIX = "memory://bucket/data/";
    private static final String GLOB = PREFIX + "*.parquet";

    private final BlockFactory blockFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE)
        .breaker(NoopCircuitBreaker.INSTANCE)
        .build();

    public void testUnionByNameUnitesTheFilesElementFields() throws Exception {
        Map<String, byte[]> files = new LinkedHashMap<>();
        files.put(PREFIX + "a.parquet", write("""
            message a {
              required int64 id;
              optional group items (LIST) { repeated group list { optional group element { optional int32 qty; } } }
            }
            """));
        files.put(PREFIX + "b.parquet", write("""
            message b {
              required int64 id;
              optional group items (LIST) {
                repeated group list { optional group element { optional int64 qty; optional binary sku (UTF8); } }
              }
            }
            """));
        ExternalSourceResolution.ResolvedSource resolved = resolve(files, unionByName(), true);
        assertEquals(
            NestedColumns.of(List.of(new NestedColumns.NestedColumn("items", Map.of("qty", DataType.LONG, "sku", DataType.KEYWORD), null))),
            resolved.metadata().nestedColumns()
        );
    }

    public void testUnionByNameFailsAFieldThatIsAValueInOneFileAndAStructureInAnother() throws Exception {
        Map<String, byte[]> files = new LinkedHashMap<>();
        files.put(PREFIX + "a.parquet", write("""
            message a {
              required int64 id;
              optional group items (LIST) { repeated group list { optional group element { optional int64 price; } } }
            }
            """));
        files.put(PREFIX + "b.parquet", write("""
            message b {
              required int64 id;
              optional group items (LIST) {
                repeated group list { optional group element { optional group price { optional int64 amount; } } }
              }
            }
            """));
        Exception e = expectThrows(Exception.class, () -> resolve(files, unionByName(), true));
        assertThat(messages(e), containsString("nested field [items.price] is a value in [a.parquet] and a structure in [b.parquet]"));
    }

    private static final String ITEMS_QTY = """
        message t {
          required int64 id;
          optional group items (LIST) { repeated group list { optional group element { optional int32 qty; } } }
        }
        """;

    private static final String ITEMS_QTY_LONG = """
        message t {
          required int64 id;
          optional group items (LIST) { repeated group list { optional group element { optional int64 qty; } } }
        }
        """;

    public void testStrictPublishesTheCommonDescriptionAndFailsADifferentOne() throws Exception {
        Map<String, byte[]> same = new LinkedHashMap<>();
        same.put(PREFIX + "a.parquet", write(ITEMS_QTY));
        same.put(PREFIX + "b.parquet", write(ITEMS_QTY));
        assertEquals(
            NestedColumns.of(List.of(new NestedColumns.NestedColumn("items", Map.of("qty", DataType.INTEGER), null))),
            resolve(same, strict(), true).metadata().nestedColumns()
        );

        Map<String, byte[]> different = new LinkedHashMap<>();
        different.put(PREFIX + "a.parquet", write(ITEMS_QTY));
        different.put(PREFIX + "b.parquet", write(ITEMS_QTY_LONG));
        Exception e = expectThrows(Exception.class, () -> resolve(different, strict(), true));
        assertThat(messages(e), containsString("[b.parquet]: nested field [items.qty] is [long], in [a.parquet] it is [integer]"));
    }

    /** Discovery records a real footer's lists in every build; with the feature off nothing of it leaves the resolver. */
    public void testDisabledPublishesNoDescriptionOfARealFooter() throws Exception {
        Map<String, byte[]> files = new LinkedHashMap<>();
        files.put(PREFIX + "a.parquet", write(ITEMS_QTY));
        files.put(PREFIX + "b.parquet", write(ITEMS_QTY_LONG));
        assertTrue(
            "the footer is described, or this checks nothing",
            NestedColumns.isRecordedIn(resolve(files, Map.of(), true).metadata().sourceMetadata())
        );
        for (Map<String, Object> config : List.of(unionByName(), strict(), Map.<String, Object>of())) {
            ExternalSourceResolution.ResolvedSource resolved = resolve(files, config, false);
            assertFalse(config.toString(), NestedColumns.isRecordedIn(resolved.metadata().sourceMetadata()));
        }
    }

    private static String messages(Throwable failure) {
        StringBuilder all = new StringBuilder();
        for (Throwable t = failure; t != null; t = t.getCause()) {
            all.append(t.getMessage()).append(" | ");
        }
        return all.toString();
    }

    private static Map<String, Object> strict() {
        return Map.of("schema_resolution", "strict");
    }

    private static Map<String, Object> unionByName() {
        return Map.of("schema_resolution", "union_by_name");
    }

    private ExternalSourceResolution.ResolvedSource resolve(Map<String, byte[]> files, Map<String, Object> config, boolean enabled) {
        StorageProvider provider = new InMemoryStorageProvider(files);
        DataSourcePlugin storage = new DataSourcePlugin() {
            @Override
            public Set<String> supportedSchemes() {
                return Set.of("memory");
            }

            @Override
            public Map<String, StorageProviderFactory> storageProviders(Settings settings) {
                return Map.of("memory", StorageProviderFactory.noConfigKeys(() -> provider));
            }
        };
        List<DataSourcePlugin> plugins = List.of(storage, new ParquetDataSourcePlugin());
        DataSourceModule module = new DataSourceModule(
            plugins,
            DataSourceCapabilities.build(plugins),
            Settings.EMPTY,
            blockFactory,
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            new DataSourceCredentials(mock(EncryptionService.class)),
            () -> false
        );
        ExternalSourceResolver resolver = new ExternalSourceResolver(EsExecutors.DIRECT_EXECUTOR_SERVICE, module);
        resolver.nestedColumnsEnabled(enabled);
        ExternalSourceSpec spec = new ExternalSourceSpec(GLOB, config);
        PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
        resolver.resolve(List.of(spec), null, null, null, null, null, future);
        return future.actionGet().resolvedSource(spec);
    }

    private static byte[] write(String schemaText) throws IOException {
        MessageType schema = MessageTypeParser.parseMessageType(schemaText);
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(outputFile(bytes))
                .withConf(new PlainParquetConfiguration())
                .withCodecFactory(new PlainCompressionCodecFactory())
                .withType(schema)
                .build()
        ) {
            writer.write(new SimpleGroupFactory(schema).newGroup().append("id", 1L));
        }
        return bytes.toByteArray();
    }

    private static OutputFile outputFile(ByteArrayOutputStream bytes) {
        return new OutputFile() {
            @Override
            public PositionOutputStream create(long blockSizeHint) {
                return new PositionOutputStream() {
                    @Override
                    public long getPos() {
                        return bytes.size();
                    }

                    @Override
                    public void write(int b) {
                        bytes.write(b);
                    }
                };
            }

            @Override
            public PositionOutputStream createOrOverwrite(long blockSizeHint) {
                return create(blockSizeHint);
            }

            @Override
            public boolean supportsBlockSize() {
                return false;
            }

            @Override
            public long defaultBlockSize() {
                return 0;
            }
        };
    }

    /** Serves the files written by the test, listed in the order given. */
    private static final class InMemoryStorageProvider implements StorageProvider {
        private final Map<String, byte[]> files;

        InMemoryStorageProvider(Map<String, byte[]> files) {
            this.files = files;
        }

        @Override
        public StorageObject newObject(StoragePath path) {
            return new InMemoryObject(path, files.get(path.toString()));
        }

        @Override
        public StorageObject newObject(StoragePath path, long length) {
            return newObject(path);
        }

        @Override
        public StorageObject newObject(StoragePath path, long length, Instant lastModified) {
            return newObject(path);
        }

        @Override
        public StorageIterator listObjects(StoragePath prefix, boolean recursive) {
            List<StorageEntry> entries = new ArrayList<>();
            for (Map.Entry<String, byte[]> file : files.entrySet()) {
                if (file.getKey().startsWith(prefix.toString())) {
                    entries.add(new StorageEntry(StoragePath.of(file.getKey()), file.getValue().length, Instant.EPOCH));
                }
            }
            Iterator<StorageEntry> it = entries.iterator();
            return new StorageIterator() {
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
        public StorageChildren listChildren(StoragePath prefix, int limit) {
            return null;
        }

        @Override
        public boolean exists(StoragePath path) {
            return files.containsKey(path.toString());
        }

        @Override
        public List<String> supportedSchemes() {
            return List.of("memory");
        }

        @Override
        public void close() {}
    }

    private static final class InMemoryObject extends AbstractTestStorageObject {
        private final StoragePath path;
        private final byte[] data;

        InMemoryObject(StoragePath path, byte[] data) {
            this.path = path;
            this.data = data;
        }

        @Override
        public InputStream newStream(long position, long length) {
            return new ByteArrayInputStream(data, (int) position, (int) Math.min(length, data.length - position));
        }

        @Override
        public long length() {
            return data.length;
        }

        @Override
        public Instant lastModified() {
            return Instant.EPOCH;
        }

        @Override
        public boolean exists() {
            return true;
        }

        @Override
        public StoragePath path() {
            return path;
        }
    }
}
