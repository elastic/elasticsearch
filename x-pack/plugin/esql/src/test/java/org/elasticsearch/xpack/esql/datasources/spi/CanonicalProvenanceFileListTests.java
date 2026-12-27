/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.spi;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.datasources.FileSetFingerprint;
import org.elasticsearch.xpack.esql.datasources.PartitionMetadata;
import org.elasticsearch.xpack.esql.datasources.cache.ListingCacheKey;
import org.elasticsearch.xpack.esql.datasources.spi.FileList.CanonicalListingProvenance;

import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.util.List;
import java.util.Map;

/**
 * Unit tests for {@link CanonicalProvenanceFileList} and {@link FileList#withCanonicalListingProvenance}.
 */
public class CanonicalProvenanceFileListTests extends ESTestCase {

    private static ListingCacheKey sampleKey(String suffix) {
        return ListingCacheKey.build("s3", "bucket", "logs/" + suffix, "id-1", "secret-1", Map.of(), "disc-" + suffix);
    }

    /**
     * Fails whenever a new public non-static method is added to {@link FileList} without explicitly
     * forwarding it in {@link CanonicalProvenanceFileList}. Also requires {@code equals}, {@code hashCode},
     * and {@code toString}.
     */
    public void testWrapperDeclaresEveryFileListMethodAndObjectMethods() throws Exception {
        for (Method method : FileList.class.getMethods()) {
            if (Modifier.isStatic(method.getModifiers())) {
                continue;
            }
            Method declared = CanonicalProvenanceFileList.class.getMethod(method.getName(), method.getParameterTypes());
            assertEquals(
                "wrapper must explicitly declare " + method.getName(),
                CanonicalProvenanceFileList.class,
                declared.getDeclaringClass()
            );
            assertEquals("return type mismatch for " + method.getName(), method.getReturnType(), declared.getReturnType());
        }
        assertEquals(
            CanonicalProvenanceFileList.class,
            CanonicalProvenanceFileList.class.getMethod("equals", Object.class).getDeclaringClass()
        );
        assertEquals(CanonicalProvenanceFileList.class, CanonicalProvenanceFileList.class.getMethod("hashCode").getDeclaringClass());
        assertEquals(CanonicalProvenanceFileList.class, CanonicalProvenanceFileList.class.getMethod("toString").getDeclaringClass());
    }

    public void testWrapperForwardsAllDistinctiveAbstractAndDefaultValues() {
        StoragePath p0 = StoragePath.of("s3://bucket/logs/a.csv");
        PartitionMetadata pm = PartitionMetadata.EMPTY;
        FileSetFingerprint fp = new FileSetFingerprint(0x1234_5678_9abc_def0L, 0x0fed_cba9_8765_4321L);
        List<String> warnings = List.of("warn-one", "warn-two");
        DistinctiveFileList delegate = new DistinctiveFileList(
            p0,
            42L,
            99L,
            "v-etag-7",
            "s3://bucket/logs/*.csv",
            pm,
            1234L,
            5678L,
            fp,
            warnings,
            321L
        );
        CanonicalListingProvenance provenance = new CanonicalListingProvenance(sampleKey("a"), 7L);

        FileList wrapped = FileList.withCanonicalListingProvenance(delegate, provenance);
        assertEquals(provenance, wrapped.canonicalListingProvenance());
        assertEquals(1, wrapped.fileCount());
        assertEquals(p0, wrapped.path(0));
        assertEquals(42L, wrapped.size(0));
        assertEquals(99L, wrapped.totalSizeInBytes());
        assertEquals(1000L, wrapped.lastModifiedMillis(0));
        assertEquals("v-etag-7", wrapped.version(0));
        assertEquals("s3://bucket/logs/*.csv", wrapped.originalPattern());
        assertSame(pm, wrapped.partitionMetadata());
        assertTrue(wrapped.isResolved());
        assertFalse(wrapped.isEmpty());
        assertEquals(1234L, wrapped.estimatedBytes());
        assertTrue(wrapped.isTruncated());
        assertTrue(wrapped.isInferenceAnchor());
        assertEquals(5678L, wrapped.planningBytes());
        assertEquals(fp, wrapped.fileSetFingerprint());
        assertEquals(warnings, wrapped.listingWarnings());
        assertEquals(321L, wrapped.listingWarningBytes());
        assertEquals("DistinctiveFileList[v-etag-7]", wrapped.toString());
    }

    public void testSentinelsReturnUnchangedWithNullProvenance() {
        CanonicalListingProvenance provenance = new CanonicalListingProvenance(sampleKey("s"), 1L);
        assertSame(FileList.UNRESOLVED, FileList.withCanonicalListingProvenance(FileList.UNRESOLVED, provenance));
        assertNull(FileList.UNRESOLVED.canonicalListingProvenance());
        assertSame(FileList.EMPTY, FileList.withCanonicalListingProvenance(FileList.EMPTY, provenance));
        assertNull(FileList.EMPTY.canonicalListingProvenance());
    }

    public void testRewrapDoesNotNestAndEqualityIsWrapperScoped() {
        DistinctiveFileList rawA = new DistinctiveFileList(
            StoragePath.of("s3://bucket/logs/a.csv"),
            10L,
            10L,
            "v1",
            "s3://bucket/logs/*.csv",
            PartitionMetadata.EMPTY,
            100L,
            200L,
            null,
            List.of(),
            0L
        );
        DistinctiveFileList rawB = new DistinctiveFileList(
            StoragePath.of("s3://bucket/logs/b.csv"),
            10L,
            10L,
            "v1",
            "s3://bucket/logs/*.csv",
            PartitionMetadata.EMPTY,
            100L,
            200L,
            null,
            List.of(),
            0L
        );
        CanonicalListingProvenance prov1 = new CanonicalListingProvenance(sampleKey("a"), 3L);
        CanonicalListingProvenance prov2 = new CanonicalListingProvenance(sampleKey("a"), 4L);
        CanonicalListingProvenance provKeyB = new CanonicalListingProvenance(sampleKey("b"), 3L);

        FileList w1 = FileList.withCanonicalListingProvenance(rawA, prov1);
        FileList w1Copy = FileList.withCanonicalListingProvenance(rawA, prov1);
        FileList rewrapped = FileList.withCanonicalListingProvenance(w1, prov2);
        FileList wKeyB = FileList.withCanonicalListingProvenance(rawA, provKeyB);
        FileList wDelegateB = FileList.withCanonicalListingProvenance(rawB, prov1);

        assertEquals(w1, w1Copy);
        assertEquals(w1.hashCode(), w1Copy.hashCode());
        assertNotEquals(w1, rawA);
        assertNotEquals(rawA, w1);
        assertNotEquals(w1, rewrapped);
        assertNotEquals(w1, wKeyB);
        assertNotEquals(w1, wDelegateB);

        assertTrue(rewrapped instanceof CanonicalProvenanceFileList);
        assertSame(rawA, ((CanonicalProvenanceFileList) rewrapped).delegate());
        assertEquals(prov2, rewrapped.canonicalListingProvenance());
    }

    public void testProvenanceRejectsNullKeyAndNegativeGeneration() {
        expectThrows(NullPointerException.class, () -> new CanonicalListingProvenance(null, 0L));
        expectThrows(IllegalArgumentException.class, () -> new CanonicalListingProvenance(sampleKey("neg"), -1L));
    }

    private record DistinctiveFileList(
        StoragePath filePath,
        long fileSize,
        long totalSize,
        String fileVersion,
        String pattern,
        PartitionMetadata metadata,
        long estBytes,
        long planBytes,
        FileSetFingerprint fingerprint,
        List<String> warnings,
        long warningBytes
    ) implements FileList {

        @Override
        public int fileCount() {
            return 1;
        }

        @Override
        public StoragePath path(int i) {
            return filePath;
        }

        @Override
        public long size(int i) {
            return fileSize;
        }

        @Override
        public long totalSizeInBytes() {
            return totalSize;
        }

        @Override
        public long lastModifiedMillis(int i) {
            return 1000L;
        }

        @Override
        public String version(int i) {
            return fileVersion;
        }

        @Override
        public String originalPattern() {
            return pattern;
        }

        @Override
        public PartitionMetadata partitionMetadata() {
            return metadata;
        }

        @Override
        public boolean isResolved() {
            return true;
        }

        @Override
        public boolean isEmpty() {
            return false;
        }

        @Override
        public long estimatedBytes() {
            return estBytes;
        }

        @Override
        public boolean isTruncated() {
            return true;
        }

        @Override
        public boolean isInferenceAnchor() {
            return true;
        }

        @Override
        public long planningBytes() {
            return planBytes;
        }

        @Override
        public FileSetFingerprint fileSetFingerprint() {
            return fingerprint;
        }

        @Override
        public List<String> listingWarnings() {
            return warnings;
        }

        @Override
        public long listingWarningBytes() {
            return warningBytes;
        }

        @Override
        public String toString() {
            return "DistinctiveFileList[" + fileVersion + "]";
        }
    }
}
