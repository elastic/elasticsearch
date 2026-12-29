/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.orc;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.CloseableIterator;
import org.elasticsearch.core.SuppressForbidden;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.datasources.spi.ErrorPolicy;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSourceMetrics;
import org.elasticsearch.xpack.esql.datasources.spi.RangeReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.StorageIdentity;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;

/**
 * Verifies {@link OrcFormatReader} reads compressed ORC files for all bundled codecs
 * without {@code com.github.luben:zstd-jni} on the classpath, matching production.
 */
public class OrcCompressionCodecTests extends ESTestCase {

    private static final StorageIdentity NOOP_IDENTITY = new StorageIdentity() {};

    // Pre-generated 6-row ORC files with schema struct<id:bigint,tag:string>:
    // (1, "alpha"), (2, "beta"), (3, "gamma"), (4, "alpha"), (5, "beta"), (6, "gamma").
    // Embedded as bytes so reading hits OrcFormatReader before any WriterImpl call.
    private static final String ZSTD_ORC_B64 =
        "T1JDEQAACgYSBAgGUAArAAAKEwoDAAAAEgwIBhIGCAIQDBgqUAA/AAAKHQoDAAAAEhYIBiIQCgVhbHBoYRIFZ2FtbWEYOFAACQAAwAUCAgkAAEIFGGAJAABGAlRQHQAA"
            + "YWxwaGFiZXRhZ2FtbWGNAAAKBggGEAAYCwoGCAYQARgYCgYIBhACGCIKBggBEAEYBwoGCAEQAhgHCgYIAhACGAcKBggDEAIYERICCAASAggCEgQIAxADZQAACjAK"
            + "BAgGUAAKDggGEgYIAhAMGCpQAFgHChgIBiIQCgVhbHBoYRIFZ2FtbWEYOFAAWB/VAAAIAxC3ARoKCAMQRRgmIEkoBiIPCAwSAgECGgJpZBoDdGFnIgIIBCICCAcw"
            + "BjoECAZQADoOCAYSBggCEAwYKlAAWAc6GAgGIhAKBWFscGhhEgVnYW1tYRg4UABYH0CQTkgAWAFiBTIuMy4wCG0QBRiAgBAiAgAMKDUwCYL0AwNPUkMX";

    private static final String ZLIB_ORC_B64 =
        "T1JDEQAACgYSBAgGUAArAAAKEwoDAAAAEgwIBhIGCAIQDBgqUAA/AAAKHQoDAAAAEhYIBiIQCgVhbHBoYRIFZ2FtbWEYOFAACQAAwAUCAgkAAEIFGGAJAABGAlRQHQAA"
            + "YWxwaGFiZXRhZ2FtbWFeAADjYuNgE2CQ4OYC0YwSEmCaSUIJSDMC+exgmglMM0FpZiAtKMTEwQDETEIsQD4zAGUAAAowCgQIBlAACg4IBhIGCAIQDBgqUABYBwoY"
            + "CAYiEAoFYWxwaGESBWdhbW1hGDhQAFgf0gAA42AWWMAoxcXBLOAqoaZgpMGmxM/BI8TEyCTFlJkixVySmK7ExMECxOwGbFYsHGwBDFZ8HGxCbBxMAjwSWgEMEexW"
            + "EhxsSgJcrIk5BRmJQqzpibm5iRIWQBl5hwl+HgwRjEmsRnrGegYACGwQARiAgBAiAgAMKDUwCYL0AwNPUkMX";

    private static final String SNAPPY_ORC_B64 =
        "T1JDEQAACgYSBAgGUAArAAAKEwoDAAAAEgwIBhIGCAIQDBgqUAA/AAAKHQoDAAAAEhYIBiIQCgVhbHBoYRIFZ2FtbWEYOFAACQAAwAUCAgkAAEIFGGAJAABGAlRQHQAA"
            + "YWxwaGFiZXRhZ2FtbWF4AABGHAoGCAYQABgLBQgIARgYBQgoAhgiCgYIARABGAcFCAACBQgAAg0ISAMQAhgREgIIABICCAISBAgDEANlAAAKMAoECAZQAAoOCAYS"
            + "BggCEAwYKlAAWAcKGAgGIhAKBWFscGhhEgVnYW1tYRg4UABYH9UAAAgDEK0BGgoIAxBFGCYgPygGIg8IDBICAQIaAmlkGgN0YWciAggEIgIIBzAGOgQIBlAAOg4I"
            + "BhIGCAIQDBgqUABYBzoYCAYiEAoFYWxwaGESBWdhbW1hGDhQAFgfQJBOSABYAWIFMi4zLjAIbRACGICAECICAAwoNTAJgvQDA09SQxc=";

    private static final String LZ4_ORC_B64 =
        "T1JDEQAACgYSBAgGUAArAAAKEwoDAAAAEgwIBhIGCAIQDBgqUAA/AAAKHQoDAAAAEhYIBiIQCgVhbHBoYRIFZ2FtbWEYOFAACQAAwAUCAgkAAEIFGGAJAABGAlRQHQAA"
            + "YWxwaGFiZXRhZ2FtbWF4AACBCgYIBhAAGAsIADEBGBgIALECGCIKBggBEAEYBwgAEQIIABMCCADwBAMQAhgREgIIABICCAISBAgDEANlAAAKMAoECAZQAAoOCAYS"
            + "BggCEAwYKlAAWAcKGAgGIhAKBWFscGhhEgVnYW1tYRg4UABYH9UAAAgDEK0BGgoIAxBFGCYgPygGIg8IDBICAQIaAmlkGgN0YWciAggEIgIIBzAGOgQIBlAAOg4I"
            + "BhIGCAIQDBgqUABYBzoYCAYiEAoFYWxwaGESBWdhbW1hGDhQAFgfQJBOSABYAWIFMi4zLjAIbRAEGICAECICAAwoNTAJgvQDA09SQxc=";

    private static final String LZO_ORC_B64 =
        "T1JDEQAACgYSBAgGUAArAAAKEwoDAAAAEgwIBhIGCAIQDBgqUAA/AAAKHQoDAAAAEhYIBiIQCgVhbHBoYRIFZ2FtbWEYOFAACQAAwAUCAgkAAEIFGGAJAABGAlRQHQAA"
            + "YWxwaGFiZXRhZ2FtbWF4AAAZCgYIBhAAGAufAAEYGJwACAIYIgoGCAEQARgHnQACnQAC3AAAAQMQAhgREgIIABICCAISBAgDEAMRAABlAAAKMAoECAZQAAoOCAYS"
            + "BggCEAwYKlAAWAcKGAgGIhAKBWFscGhhEgVnYW1tYRg4UABYH9UAAAgDEK0BGgoIAxBFGCYgPygGIg8IDBICAQIaAmlkGgN0YWciAggEIgIIBzAGOgQIBlAAOg4I"
            + "BhIGCAIQDBgqUABYBzoYCAYiEAoFYWxwaGESBWdhbW1hGDhQAFgfQJBOSABYAWIFMi4zLjAIbRADGICAECICAAwoNTAJgvQDA09SQxc=";

    private static final List<Long> EXPECTED_IDS = List.of(1L, 2L, 3L, 4L, 5L, 6L);
    private static final List<String> EXPECTED_TAGS = List.of("alpha", "beta", "gamma", "alpha", "beta", "gamma");

    public void testZstdJniAbsentFromClasspath() {
        expectThrows(ClassNotFoundException.class, () -> Class.forName("com.github.luben.zstd.util.Native"));
    }

    @SuppressForbidden(reason = "Verify OrcFormatReader overrides incompatible preset values of orc.compression.zstd.impl")
    public void testNonJavaOverrideForcedToJava() throws Exception {
        for (String badValue : List.of("native", "")) {
            System.setProperty(OrcFormatReader.ZSTD_IMPL_PROPERTY, badValue);
            OrcFormatReader.ensureZstdCodecConfigured();
            assertEquals(
                "must override [" + badValue + "] to java",
                OrcFormatReader.ZSTD_IMPL_JAVA,
                System.getProperty(OrcFormatReader.ZSTD_IMPL_PROPERTY)
            );
        }
        assertReadsAllRows(ZSTD_ORC_B64, "zstd-after-override.orc");
    }

    public void testReadZstdWithoutZstdJni() throws Exception {
        assertReadsAllRows(ZSTD_ORC_B64, "zstd.orc");
    }

    public void testReadZlibWithoutZstdJni() throws Exception {
        assertReadsAllRows(ZLIB_ORC_B64, "zlib.orc");
    }

    public void testReadSnappyWithoutZstdJni() throws Exception {
        assertReadsAllRows(SNAPPY_ORC_B64, "snappy.orc");
    }

    public void testReadLz4WithoutZstdJni() throws Exception {
        assertReadsAllRows(LZ4_ORC_B64, "lz4.orc");
    }

    public void testReadLzoWithoutZstdJni() throws Exception {
        assertReadsAllRows(LZO_ORC_B64, "lzo.orc");
    }

    private void assertReadsAllRows(String base64Orc, String fileName) throws Exception {
        byte[] data = Base64.getDecoder().decode(base64Orc);
        BlockFactory blockFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(new NoopCircuitBreaker("test")).build();
        OrcFormatReader reader = new OrcFormatReader(blockFactory);
        assertEquals("java", System.getProperty("orc.compression.zstd.impl"));
        List<Long> ids = new ArrayList<>();
        List<String> tags = new ArrayList<>();
        try (
            CloseableIterator<Page> it = reader.readRange(
                createStorageObject(data, fileName),
                new RangeReadContext(List.of("id", "tag"), 8192, 0, data.length, List.of(), ErrorPolicy.STRICT)
            )
        ) {
            while (it.hasNext()) {
                Page page = it.next();
                LongBlock idBlock = (LongBlock) page.getBlock(0);
                BytesRefBlock tagBlock = (BytesRefBlock) page.getBlock(1);
                BytesRef scratch = new BytesRef();
                for (int p = 0; p < page.getPositionCount(); p++) {
                    ids.add(idBlock.getLong(idBlock.getFirstValueIndex(p)));
                    tagBlock.getBytesRef(tagBlock.getFirstValueIndex(p), scratch);
                    tags.add(scratch.utf8ToString());
                }
                page.releaseBlocks();
            }
        }
        assertEquals(fileName + " ids", EXPECTED_IDS, ids);
        assertEquals(fileName + " tags", EXPECTED_TAGS, tags);
    }

    private static StorageObject createStorageObject(byte[] data, String fileName) {
        return new StorageObject() {
            @Override
            public void attachMetrics(ExternalSourceMetrics metrics, String scheme) {}

            @Override
            public String version() {
                return "v1";
            }

            @Override
            public StorageIdentity storageIdentity() {
                return NOOP_IDENTITY;
            }

            @Override
            public InputStream newStream() throws IOException {
                return new ByteArrayInputStream(data);
            }

            @Override
            public InputStream newStream(long position, long length) throws IOException {
                int pos = (int) position;
                int len = (int) Math.min(length, data.length - position);
                return new ByteArrayInputStream(data, pos, len);
            }

            @Override
            public long length() throws IOException {
                return data.length;
            }

            @Override
            public Instant lastModified() throws IOException {
                return Instant.now();
            }

            @Override
            public boolean exists() throws IOException {
                return true;
            }

            @Override
            public StoragePath path() {
                return StoragePath.of("memory://" + fileName);
            }
        };
    }
}
