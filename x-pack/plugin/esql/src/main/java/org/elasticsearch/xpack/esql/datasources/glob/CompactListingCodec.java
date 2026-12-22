/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.glob;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.FileSetFingerprint;
import org.elasticsearch.xpack.esql.datasources.PartitionMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.FileList;

import java.io.EOFException;
import java.io.IOException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Streaming flat-binary codec for compact immutable {@link FileList} implementations
 * ({@link DictionaryFileList} and {@link DirectoryGroupedFileList}) plus their optional
 * {@link ListingVersions} and {@link PartitionMetadata} sidecars.
 *
 * <p>Uses fixed big-endian byte order, raw UTF-16 code units (preserving non-ASCII and unpaired
 * surrogates losslessly), and a fixed-size scratch buffer on both write and read paths so large
 * listings never stage an encoded-sized intermediate {@code byte[]}. Every decoded length, tag,
 * ordinal, offset, and array allocation is validated against the slot extent, live file cap, and
 * a shared {@link DecodeBudget} before allocating final arrays.
 */
public final class CompactListingCodec {

    public static final int DEFAULT_SCRATCH_BYTES = 64 * 1024;
    static final int MIN_SCRATCH_BYTES = 16;

    private static final int MAGIC = 0x45534C53; // "ESLS"
    private static final short FORMAT_VERSION = 1;
    private static final byte KIND_DICTIONARY = 1;
    private static final byte KIND_DIRECTORY_GROUPED = 2;

    private static final byte PM_NULL = 0;
    private static final byte PM_EMPTY = 1;
    private static final byte PM_COLUMNAR = 2;

    private static final byte SCALAR_NULL = 0;
    private static final byte SCALAR_STRING = 1;
    private static final byte SCALAR_INT = 2;
    private static final byte SCALAR_LONG = 3;
    private static final byte SCALAR_DOUBLE = 4;
    private static final byte SCALAR_BOOLEAN = 5;

    private static final byte VERSIONS_NONE = 0;
    private static final byte VERSIONS_RAW = 1;
    private static final byte VERSIONS_PACKED = 2;

    private static final byte MTIME_PER_FILE = 0;
    private static final byte MTIME_PER_GROUP = 1;

    private static final int MAX_UNSIGNED_SHORT_ENTRIES = 65_536;
    private static final int HEADER_BYTES = Integer.BYTES + Short.BYTES + Byte.BYTES + Integer.BYTES;

    private CompactListingCodec() {}

    /** Output sink receiving sequential chunks from {@link #writeTo}. */
    @FunctionalInterface
    public interface ByteSink {
        void write(byte[] src, int off, int len) throws IOException;
    }

    /** Input source supplying sequential chunks to {@link #readFrom}. */
    @FunctionalInterface
    public interface ByteSource {
        int read(byte[] dst, int off, int len) throws IOException;
    }

    /** Shared in-progress allocation budget guarding concurrent listing decodes. */
    public static final class DecodeBudget {
        private final long maxBytes;
        private final AtomicLong inProgressBytes = new AtomicLong();

        public DecodeBudget(long maxBytes) {
            if (maxBytes <= 0L) {
                throw new IllegalArgumentException("maxBytes must be positive, got [" + maxBytes + "]");
            }
            this.maxBytes = maxBytes;
        }

        public boolean tryReserve(long bytes) {
            if (bytes < 0L) {
                return false;
            }
            if (bytes == 0L) {
                return true;
            }
            while (true) {
                long current = inProgressBytes.get();
                if (current > maxBytes - bytes) {
                    return false;
                }
                if (inProgressBytes.compareAndSet(current, current + bytes)) {
                    return true;
                }
            }
        }

        public void release(long bytes) {
            if (bytes > 0L) {
                inProgressBytes.addAndGet(-bytes);
            }
        }

        public long inProgressBytes() {
            return inProgressBytes.get();
        }

        public long maxBytes() {
            return maxBytes;
        }
    }

    /**
     * Returns {@code true} when {@code fileList} is a supported compact listing whose sidecars
     * can be encoded losslessly within v1 format bounds.
     */
    public static boolean supportsEncoding(@Nullable FileList fileList) {
        return computeEncodedLength(fileList) > 0;
    }

    /**
     * Computes the exact encoded byte length of {@code fileList}, or returns {@code -1} when
     * {@code fileList} (or any sidecar such as path-indexed {@link PartitionMetadata} or an
     * unsupported scalar type) cannot be encoded losslessly in v1 or overflows {@code int}.
     */
    public static int computeEncodedLength(@Nullable FileList fileList) {
        if (fileList == null || fileList.isResolved() == false || fileList.isTruncated() || fileList.fileCount() <= 0) {
            return -1;
        }
        if ((fileList instanceof DictionaryFileList) == false && (fileList instanceof DirectoryGroupedFileList) == false) {
            return -1;
        }
        try {
            long bytes = HEADER_BYTES;
            if (fileList instanceof DictionaryFileList dict) {
                bytes = addCommonLength(
                    bytes,
                    dict.basePath(),
                    dict.originalPattern(),
                    dict.sharedExtension(),
                    dict.listingWarnings(),
                    dict.fileSetFingerprint()
                );
                long pmBytes = partitionMetadataLength(dict.partitionMetadata(), dict.fileCount());
                if (pmBytes < 0L) {
                    return -1;
                }
                bytes = Math.addExact(bytes, pmBytes);
                int tokenCount = dict.tokenCount();
                if (tokenCount <= 0 || tokenCount > MAX_UNSIGNED_SHORT_ENTRIES) {
                    return -1;
                }
                bytes = Math.addExact(bytes, Integer.BYTES);
                for (int i = 0; i < tokenCount; i++) {
                    bytes = Math.addExact(bytes, requiredStringLength(dict.tokenAt(i)));
                }
                int pathTokenCount = dict.pathTokenCount();
                bytes = Math.addExact(bytes, Integer.BYTES);
                bytes = Math.addExact(bytes, Math.multiplyExact((long) pathTokenCount, Short.BYTES));
                bytes = Math.addExact(bytes, Math.multiplyExact((long) dict.fileCount() + 1L, Integer.BYTES));
                bytes = Math.addExact(bytes, Math.multiplyExact((long) dict.fileCount(), Long.BYTES * 2L));
                bytes = Math.addExact(bytes, versionsLength(dict.versions(), dict.fileCount()));
            } else {
                DirectoryGroupedFileList grouped = (DirectoryGroupedFileList) fileList;
                bytes = addCommonLength(
                    bytes,
                    grouped.basePath(),
                    grouped.originalPattern(),
                    grouped.sharedExtension(),
                    grouped.listingWarnings(),
                    grouped.fileSetFingerprint()
                );
                long pmBytes = partitionMetadataLength(grouped.partitionMetadata(), grouped.fileCount());
                if (pmBytes < 0L) {
                    return -1;
                }
                bytes = Math.addExact(bytes, pmBytes);
                int groupDirCount = grouped.groupDirCount();
                if (groupDirCount <= 0 || groupDirCount > MAX_UNSIGNED_SHORT_ENTRIES) {
                    return -1;
                }
                bytes = Math.addExact(bytes, Integer.BYTES);
                for (int i = 0; i < groupDirCount; i++) {
                    bytes = Math.addExact(bytes, requiredStringLength(grouped.groupDirAt(i)));
                }
                int n = grouped.fileCount();
                bytes = Math.addExact(bytes, Math.multiplyExact((long) n, Short.BYTES));
                bytes = Math.addExact(bytes, Math.multiplyExact((long) n, Long.BYTES));
                bytes = Math.addExact(bytes, Byte.BYTES);
                long mtimeCount = grouped.hasGroupMtimes() ? groupDirCount : n;
                bytes = Math.addExact(bytes, Math.multiplyExact(mtimeCount, Long.BYTES));
                for (int i = 0; i < n; i++) {
                    bytes = Math.addExact(bytes, requiredStringLength(grouped.leafNameAt(i)));
                }
                bytes = Math.addExact(bytes, versionsLength(grouped.versions(), n));
            }
            if (bytes <= 0L || bytes > Integer.MAX_VALUE) {
                return -1;
            }
            return (int) bytes;
        } catch (ArithmeticException | IllegalArgumentException e) {
            return -1;
        }
    }

    /** Encodes {@code fileList} directly into {@code sink} using a fixed 64 KiB scratch buffer. */
    public static void writeTo(FileList fileList, ByteSink sink) throws IOException {
        writeTo(fileList, sink, DEFAULT_SCRATCH_BYTES);
    }

    /** Encodes {@code fileList} directly into {@code sink} using a fixed {@code scratchBytes} buffer. */
    public static void writeTo(FileList fileList, ByteSink sink, int scratchBytes) throws IOException {
        if (scratchBytes < MIN_SCRATCH_BYTES) {
            throw new IllegalArgumentException("scratchBytes must be >= " + MIN_SCRATCH_BYTES + ", got [" + scratchBytes + "]");
        }
        if (fileList == null || fileList.isResolved() == false || fileList.isTruncated() || fileList.fileCount() <= 0) {
            throw new IllegalArgumentException("unsupported file list for compact listing codec");
        }
        BufferedWriter out = new BufferedWriter(sink, scratchBytes);
        if (fileList instanceof DictionaryFileList dict) {
            out.writeInt(MAGIC);
            out.writeShort(FORMAT_VERSION);
            out.writeByte(KIND_DICTIONARY);
            int n = dict.fileCount();
            out.writeInt(n);
            writeCommon(
                out,
                dict.basePath(),
                dict.originalPattern(),
                dict.sharedExtension(),
                dict.listingWarnings(),
                dict.fileSetFingerprint()
            );
            writePartitionMetadata(out, dict.partitionMetadata(), n);
            int tokenCount = dict.tokenCount();
            out.writeInt(tokenCount);
            for (int i = 0; i < tokenCount; i++) {
                out.writeRequiredString(dict.tokenAt(i));
            }
            int pathTokenCount = dict.pathTokenCount();
            out.writeInt(pathTokenCount);
            for (int i = 0; i < pathTokenCount; i++) {
                out.writeShort(dict.pathTokenAt(i));
            }
            for (int i = 0; i <= n; i++) {
                out.writeInt(dict.pathStartAt(i));
            }
            for (int i = 0; i < n; i++) {
                out.writeLong(dict.sizeAt(i));
            }
            for (int i = 0; i < n; i++) {
                out.writeLong(dict.mtimeAt(i));
            }
            writeVersions(out, dict.versions(), n);
        } else if (fileList instanceof DirectoryGroupedFileList grouped) {
            out.writeInt(MAGIC);
            out.writeShort(FORMAT_VERSION);
            out.writeByte(KIND_DIRECTORY_GROUPED);
            int n = grouped.fileCount();
            out.writeInt(n);
            writeCommon(
                out,
                grouped.basePath(),
                grouped.originalPattern(),
                grouped.sharedExtension(),
                grouped.listingWarnings(),
                grouped.fileSetFingerprint()
            );
            writePartitionMetadata(out, grouped.partitionMetadata(), n);
            int groupDirCount = grouped.groupDirCount();
            out.writeInt(groupDirCount);
            for (int i = 0; i < groupDirCount; i++) {
                out.writeRequiredString(grouped.groupDirAt(i));
            }
            for (int i = 0; i < n; i++) {
                out.writeShort(grouped.fileGroupAt(i));
            }
            for (int i = 0; i < n; i++) {
                out.writeLong(grouped.sizeAt(i));
            }
            if (grouped.hasGroupMtimes()) {
                out.writeByte(MTIME_PER_GROUP);
                for (int i = 0; i < groupDirCount; i++) {
                    out.writeLong(grouped.groupMtimeAt(i));
                }
            } else {
                out.writeByte(MTIME_PER_FILE);
                for (int i = 0; i < n; i++) {
                    out.writeLong(grouped.fileMtimeAt(i));
                }
            }
            for (int i = 0; i < n; i++) {
                out.writeRequiredString(grouped.leafNameAt(i));
            }
            writeVersions(out, grouped.versions(), n);
        } else {
            throw new IllegalArgumentException("unsupported file list type [" + fileList.getClass().getName() + "]");
        }
        out.flush();
    }

    /** Decodes a compact {@link FileList} directly from {@code source} using a fixed 64 KiB scratch buffer. */
    public static FileList readFrom(ByteSource source, int totalLength, int maxDiscoveredFiles, DecodeBudget budget) throws IOException {
        return readFrom(source, totalLength, maxDiscoveredFiles, budget, DEFAULT_SCRATCH_BYTES);
    }

    /** Decodes a compact {@link FileList} directly from {@code source} using a fixed {@code scratchBytes} buffer. */
    public static FileList readFrom(ByteSource source, int totalLength, int maxDiscoveredFiles, DecodeBudget budget, int scratchBytes)
        throws IOException {
        if (totalLength < HEADER_BYTES) {
            throw new IOException("compact listing length [" + totalLength + "] smaller than header");
        }
        if (scratchBytes < MIN_SCRATCH_BYTES) {
            throw new IllegalArgumentException("scratchBytes must be >= " + MIN_SCRATCH_BYTES + ", got [" + scratchBytes + "]");
        }
        if (maxDiscoveredFiles < 0) {
            throw new IllegalArgumentException("maxDiscoveredFiles must be non-negative");
        }
        BufferedReader in = new BufferedReader(source, totalLength, scratchBytes, budget);
        try {
            int magic = in.readInt();
            if (magic != MAGIC) {
                throw new IOException("invalid compact listing magic [0x" + Integer.toHexString(magic) + "]");
            }
            short version = in.readShort();
            if (version != FORMAT_VERSION) {
                throw new IOException("unsupported compact listing version [" + version + "]");
            }
            byte kind = in.readByte();
            int fileCount = in.readInt();
            if (fileCount <= 0 || fileCount > maxDiscoveredFiles) {
                throw new IOException("invalid compact listing fileCount [" + fileCount + "] (max [" + maxDiscoveredFiles + "])");
            }
            String basePath = in.readNullableString();
            if (basePath == null) {
                throw new IOException("compact listing basePath must not be null");
            }
            String originalPattern = in.readNullableString();
            String sharedExtension = in.readNullableString();
            int warningCount = in.readInt();
            if (warningCount < 0) {
                throw new IOException("negative warningCount [" + warningCount + "]");
            }
            List<String> warnings;
            if (warningCount == 0) {
                warnings = List.of();
            } else {
                in.reserveArray(warningCount, 8L);
                ArrayList<String> list = new ArrayList<>(warningCount);
                for (int i = 0; i < warningCount; i++) {
                    list.add(in.readRequiredString());
                }
                warnings = list;
            }
            byte hasFingerprint = in.readByte();
            FileSetFingerprint fingerprint;
            if (hasFingerprint == 0) {
                fingerprint = null;
            } else if (hasFingerprint == 1) {
                fingerprint = new FileSetFingerprint(in.readLong(), in.readLong());
            } else {
                throw new IOException("invalid fingerprint flag [" + hasFingerprint + "]");
            }
            PartitionMetadata partitionMetadata = readPartitionMetadata(in, fileCount);
            FileList result;
            if (kind == KIND_DICTIONARY) {
                int tokenCount = in.readInt();
                if (tokenCount <= 0 || tokenCount > MAX_UNSIGNED_SHORT_ENTRIES) {
                    throw new IOException("invalid tokenCount [" + tokenCount + "]");
                }
                in.reserveArray(tokenCount, 8L);
                String[] tokens = new String[tokenCount];
                for (int i = 0; i < tokenCount; i++) {
                    tokens[i] = in.readRequiredString();
                }
                int pathTokenCount = in.readInt();
                if (pathTokenCount < 0) {
                    throw new IOException("negative pathTokenCount [" + pathTokenCount + "]");
                }
                long pathTokenBytes = checkedMul(pathTokenCount, Short.BYTES);
                in.ensureRemaining(pathTokenBytes);
                in.reserveBytes(pathTokenBytes);
                short[] pathTokens = new short[pathTokenCount];
                for (int i = 0; i < pathTokenCount; i++) {
                    short tok = in.readShort();
                    if (Short.toUnsignedInt(tok) >= tokenCount) {
                        throw new IOException("pathToken out of bounds [" + Short.toUnsignedInt(tok) + "] >= " + tokenCount);
                    }
                    pathTokens[i] = tok;
                }
                long startsCount = (long) fileCount + 1L;
                long startsBytes = checkedMul(startsCount, Integer.BYTES);
                in.ensureRemaining(startsBytes);
                in.reserveBytes(startsBytes);
                int[] pathStarts = new int[fileCount + 1];
                int prevStart = 0;
                for (int i = 0; i <= fileCount; i++) {
                    int s = in.readInt();
                    if (i == 0 && s != 0) {
                        throw new IOException("pathStarts[0] must be 0, got [" + s + "]");
                    }
                    if (s < prevStart || s > pathTokenCount) {
                        throw new IOException(
                            "invalid pathStarts[" + i + "]=" + s + " (prev=" + prevStart + ", len=" + pathTokenCount + ")"
                        );
                    }
                    pathStarts[i] = s;
                    prevStart = s;
                }
                if (pathStarts[fileCount] != pathTokenCount) {
                    throw new IOException("final pathStart [" + pathStarts[fileCount] + "] != pathTokenCount [" + pathTokenCount + "]");
                }
                long[] sizes = readLongArray(in, fileCount);
                long[] mtimes = readLongArray(in, fileCount);
                ListingVersions versions = readVersions(in, fileCount);
                result = new DictionaryFileList(
                    basePath,
                    tokens,
                    pathTokens,
                    pathStarts,
                    sizes,
                    mtimes,
                    versions,
                    sharedExtension,
                    originalPattern,
                    partitionMetadata,
                    fileCount,
                    fingerprint,
                    warnings
                );
            } else if (kind == KIND_DIRECTORY_GROUPED) {
                int groupDirCount = in.readInt();
                if (groupDirCount <= 0 || groupDirCount > MAX_UNSIGNED_SHORT_ENTRIES) {
                    throw new IOException("invalid groupDirCount [" + groupDirCount + "]");
                }
                in.reserveArray(groupDirCount, 8L);
                String[] groupDirs = new String[groupDirCount];
                for (int i = 0; i < groupDirCount; i++) {
                    groupDirs[i] = in.readRequiredString();
                }
                long groupBytes = checkedMul(fileCount, Short.BYTES);
                in.ensureRemaining(groupBytes);
                in.reserveBytes(groupBytes);
                short[] fileGroups = new short[fileCount];
                for (int i = 0; i < fileCount; i++) {
                    short g = in.readShort();
                    if (Short.toUnsignedInt(g) >= groupDirCount) {
                        throw new IOException("fileGroup out of bounds [" + Short.toUnsignedInt(g) + "] >= " + groupDirCount);
                    }
                    fileGroups[i] = g;
                }
                long[] sizes = readLongArray(in, fileCount);
                byte mtimeMode = in.readByte();
                long[] mtimesMillis = null;
                long[] groupMtimes = null;
                if (mtimeMode == MTIME_PER_GROUP) {
                    groupMtimes = readLongArray(in, groupDirCount);
                } else if (mtimeMode == MTIME_PER_FILE) {
                    mtimesMillis = readLongArray(in, fileCount);
                } else {
                    throw new IOException("invalid mtimeMode [" + mtimeMode + "]");
                }
                in.reserveArray(fileCount, 8L);
                String[] leafNames = new String[fileCount];
                for (int i = 0; i < fileCount; i++) {
                    leafNames[i] = in.readRequiredString();
                }
                ListingVersions versions = readVersions(in, fileCount);
                result = new DirectoryGroupedFileList(
                    basePath,
                    groupDirs,
                    fileGroups,
                    sizes,
                    mtimesMillis,
                    groupMtimes,
                    leafNames,
                    versions,
                    sharedExtension,
                    originalPattern,
                    partitionMetadata,
                    fileCount,
                    fingerprint,
                    warnings
                );
            } else {
                throw new IOException("unknown compact listing kind [" + kind + "]");
            }
            if (in.remaining() != 0) {
                throw new IOException("trailing bytes after compact listing payload: [" + in.remaining() + "]");
            }
            return result;
        } finally {
            in.releaseBudget();
        }
    }

    private static long addCommonLength(
        long bytes,
        String basePath,
        @Nullable String originalPattern,
        @Nullable String sharedExtension,
        List<String> warnings,
        @Nullable FileSetFingerprint fingerprint
    ) {
        bytes = Math.addExact(bytes, nullableStringLength(basePath));
        bytes = Math.addExact(bytes, nullableStringLength(originalPattern));
        bytes = Math.addExact(bytes, nullableStringLength(sharedExtension));
        bytes = Math.addExact(bytes, Integer.BYTES);
        for (String w : warnings) {
            bytes = Math.addExact(bytes, requiredStringLength(w));
        }
        bytes = Math.addExact(bytes, Byte.BYTES);
        if (fingerprint != null) {
            bytes = Math.addExact(bytes, Long.BYTES * 2L);
        }
        return bytes;
    }

    private static void writeCommon(
        BufferedWriter out,
        String basePath,
        @Nullable String originalPattern,
        @Nullable String sharedExtension,
        List<String> warnings,
        @Nullable FileSetFingerprint fingerprint
    ) throws IOException {
        out.writeNullableString(basePath);
        out.writeNullableString(originalPattern);
        out.writeNullableString(sharedExtension);
        out.writeInt(warnings.size());
        for (String w : warnings) {
            out.writeRequiredString(w);
        }
        if (fingerprint == null) {
            out.writeByte((byte) 0);
        } else {
            out.writeByte((byte) 1);
            out.writeLong(fingerprint.high());
            out.writeLong(fingerprint.low());
        }
    }

    private static long partitionMetadataLength(@Nullable PartitionMetadata pm, int listingFileCount) {
        if (pm == null || pm.isEmpty()) {
            return Byte.BYTES;
        }
        if (pm.hasPathIndex()) {
            return -1L;
        }
        if (pm.hasFileToRow() == false && pm.rowCount() != pm.fileCount()) {
            return -1L;
        }
        if (pm.fileCount() != listingFileCount) {
            return -1L;
        }
        long bytes = Byte.BYTES; // kind
        bytes = Math.addExact(bytes, Integer.BYTES * 4L); // templateDepth, colCount, rowCount, fileCount
        bytes = Math.addExact(bytes, Byte.BYTES); // hasFileToRow
        if (pm.hasFileToRow()) {
            bytes = Math.addExact(bytes, Math.multiplyExact((long) pm.fileCount(), Integer.BYTES));
        }
        Map<String, DataType> cols = pm.partitionColumns();
        int colCount = cols.size();
        for (Map.Entry<String, DataType> entry : cols.entrySet()) {
            DataType type = entry.getValue();
            if (type == null || DataType.fromTypeName(type.typeName()) != type) {
                return -1L;
            }
            bytes = Math.addExact(bytes, requiredStringLength(entry.getKey()));
            bytes = Math.addExact(bytes, requiredStringLength(type.typeName()));
        }
        int rowCount = pm.rowCount();
        for (int c = 0; c < colCount; c++) {
            for (int r = 0; r < rowCount; r++) {
                long scalarLen = scalarValueLength(pm.rawValueAt(c, r));
                if (scalarLen < 0L) {
                    return -1L;
                }
                bytes = Math.addExact(bytes, scalarLen);
            }
        }
        return bytes;
    }

    private static void writePartitionMetadata(BufferedWriter out, @Nullable PartitionMetadata pm, int listingFileCount)
        throws IOException {
        if (pm == null) {
            out.writeByte(PM_NULL);
            return;
        }
        if (pm.isEmpty()) {
            out.writeByte(PM_EMPTY);
            return;
        }
        if (pm.hasPathIndex() || pm.fileCount() != listingFileCount) {
            throw new IllegalArgumentException("unsupported PartitionMetadata variant for compact listing codec");
        }
        out.writeByte(PM_COLUMNAR);
        out.writeInt(pm.templateDepth());
        Map<String, DataType> cols = pm.partitionColumns();
        int colCount = cols.size();
        int rowCount = pm.rowCount();
        int fileCount = pm.fileCount();
        out.writeInt(colCount);
        out.writeInt(rowCount);
        out.writeInt(fileCount);
        if (pm.hasFileToRow()) {
            out.writeByte((byte) 1);
            for (int f = 0; f < fileCount; f++) {
                out.writeInt(pm.fileToRowAt(f));
            }
        } else {
            out.writeByte((byte) 0);
        }
        for (Map.Entry<String, DataType> entry : cols.entrySet()) {
            out.writeRequiredString(entry.getKey());
            out.writeRequiredString(entry.getValue().typeName());
        }
        for (int c = 0; c < colCount; c++) {
            for (int r = 0; r < rowCount; r++) {
                writeScalarValue(out, pm.rawValueAt(c, r));
            }
        }
    }

    @Nullable
    private static PartitionMetadata readPartitionMetadata(BufferedReader in, int listingFileCount) throws IOException {
        byte mode = in.readByte();
        if (mode == PM_NULL) {
            return null;
        }
        if (mode == PM_EMPTY) {
            return PartitionMetadata.EMPTY;
        }
        if (mode != PM_COLUMNAR) {
            throw new IOException("invalid partition metadata mode [" + mode + "]");
        }
        int templateDepth = in.readInt();
        if (templateDepth < -1) {
            throw new IOException("invalid templateDepth [" + templateDepth + "]");
        }
        int colCount = in.readInt();
        int rowCount = in.readInt();
        int fileCount = in.readInt();
        if (colCount <= 0 || rowCount < 0 || fileCount != listingFileCount) {
            throw new IOException(
                "invalid partition metadata dims col="
                    + colCount
                    + " row="
                    + rowCount
                    + " file="
                    + fileCount
                    + " listing="
                    + listingFileCount
            );
        }
        byte hasFileToRow = in.readByte();
        int[] fileToRow = null;
        if (hasFileToRow == 1) {
            if (rowCount == 0 && fileCount > 0) {
                throw new IOException("fileToRow requires rowCount > 0 when fileCount > 0");
            }
            long ftrBytes = checkedMul(fileCount, Integer.BYTES);
            in.ensureRemaining(ftrBytes);
            in.reserveBytes(ftrBytes);
            fileToRow = new int[fileCount];
            for (int f = 0; f < fileCount; f++) {
                int r = in.readInt();
                if (r < 0 || r >= rowCount) {
                    throw new IOException("fileToRow[" + f + "]=" + r + " out of bounds for rowCount=" + rowCount);
                }
                fileToRow[f] = r;
            }
        } else if (hasFileToRow == 0) {
            if (rowCount != fileCount) {
                throw new IOException("partition metadata rowCount [" + rowCount + "] != fileCount [" + fileCount + "]");
            }
        } else {
            throw new IOException("invalid hasFileToRow flag [" + hasFileToRow + "]");
        }
        LinkedHashMap<String, DataType> columns = new LinkedHashMap<>();
        if (colCount > 0) {
            // Two LinkedHashMaps (parse + PartitionMetadata defensive copy, with resize table overhead)
            // plus unmodifiable wrapper and columnNames String[].
            in.reserveBytes(checkedAdd(192L, checkedMul(colCount, 200L)));
        }
        for (int c = 0; c < colCount; c++) {
            String name = in.readRequiredString();
            String typeName = in.readRequiredString();
            DataType type = DataType.fromTypeName(typeName);
            if (type == null) {
                throw new IOException("unknown partition column DataType [" + typeName + "]");
            }
            if (columns.putIfAbsent(name, type) != null) {
                throw new IOException("duplicate partition column [" + name + "]");
            }
        }
        long totalCells = checkedMul(colCount, rowCount);
        in.ensureRemaining(totalCells); // at least 1 tag byte per scalar
        long valuesHeaderBytes = colCount > 0 ? checkedAdd(16L, checkedMul(colCount, 24L)) : 0L;
        in.reserveBytes(checkedAdd(valuesHeaderBytes, checkedMul(totalCells, 8L)));
        Object[][] valuesByColumn = new Object[colCount][rowCount];
        for (int c = 0; c < colCount; c++) {
            for (int r = 0; r < rowCount; r++) {
                valuesByColumn[c][r] = readScalarValue(in);
            }
        }
        return PartitionMetadata.fromColumnar(columns, valuesByColumn, rowCount, fileCount, fileToRow, templateDepth);
    }

    private static long scalarValueLength(@Nullable Object value) {
        if (value == null) {
            return Byte.BYTES;
        }
        if (value instanceof String s) {
            return Math.addExact(Byte.BYTES, requiredStringLength(s));
        }
        if (value instanceof Integer) {
            return Byte.BYTES + Integer.BYTES;
        }
        if (value instanceof Long || value instanceof Double) {
            return Byte.BYTES + Long.BYTES;
        }
        if (value instanceof Boolean) {
            return Byte.BYTES + Byte.BYTES;
        }
        return -1L;
    }

    private static void writeScalarValue(BufferedWriter out, @Nullable Object value) throws IOException {
        if (value == null) {
            out.writeByte(SCALAR_NULL);
        } else if (value instanceof String s) {
            out.writeByte(SCALAR_STRING);
            out.writeRequiredString(s);
        } else if (value instanceof Integer i) {
            out.writeByte(SCALAR_INT);
            out.writeInt(i);
        } else if (value instanceof Long l) {
            out.writeByte(SCALAR_LONG);
            out.writeLong(l);
        } else if (value instanceof Double d) {
            out.writeByte(SCALAR_DOUBLE);
            out.writeLong(Double.doubleToRawLongBits(d));
        } else if (value instanceof Boolean b) {
            out.writeByte(SCALAR_BOOLEAN);
            out.writeByte(b ? (byte) 1 : (byte) 0);
        } else {
            throw new IllegalArgumentException("unsupported partition scalar type [" + value.getClass().getName() + "]");
        }
    }

    @Nullable
    private static Object readScalarValue(BufferedReader in) throws IOException {
        byte tag = in.readByte();
        return switch (tag) {
            case SCALAR_NULL -> null;
            case SCALAR_STRING -> in.readRequiredString();
            case SCALAR_INT -> {
                in.reserveBytes(16L);
                yield in.readInt();
            }
            case SCALAR_LONG -> {
                in.reserveBytes(24L);
                yield in.readLong();
            }
            case SCALAR_DOUBLE -> {
                in.reserveBytes(24L);
                yield Double.longBitsToDouble(in.readLong());
            }
            case SCALAR_BOOLEAN -> {
                byte b = in.readByte();
                if (b == 0) {
                    yield Boolean.FALSE;
                }
                if (b == 1) {
                    yield Boolean.TRUE;
                }
                throw new IOException("invalid boolean value byte [" + b + "]");
            }
            default -> throw new IOException("invalid partition scalar tag [" + tag + "]");
        };
    }

    private static long versionsLength(@Nullable ListingVersions versions, int fileCount) {
        if (versions == null) {
            return Byte.BYTES;
        }
        if (versions.length() != fileCount) {
            throw new IllegalArgumentException("versions length [" + versions.length() + "] != fileCount [" + fileCount + "]");
        }
        long bytes = Byte.BYTES + Integer.BYTES;
        if (versions.isPacked() == false) {
            for (int i = 0; i < fileCount; i++) {
                bytes = Math.addExact(bytes, nullableStringLength(versions.rawAt(i)));
            }
            return bytes;
        }
        bytes = Math.addExact(bytes, fileCount);
        bytes = Math.addExact(bytes, Math.multiplyExact((long) fileCount, ListingVersions.MD5_BYTES));
        int opaqueCount = versions.opaqueCount();
        bytes = Math.addExact(bytes, Integer.BYTES);
        for (int i = 0; i < opaqueCount; i++) {
            bytes = Math.addExact(bytes, Integer.BYTES);
            bytes = Math.addExact(bytes, requiredStringLength(versions.opaqueValueAt(i)));
        }
        int mixedCount = versions.mixedCount();
        bytes = Math.addExact(bytes, Integer.BYTES);
        bytes = Math.addExact(bytes, Math.multiplyExact((long) mixedCount, Integer.BYTES * 2L));
        return bytes;
    }

    private static void writeVersions(BufferedWriter out, @Nullable ListingVersions versions, int fileCount) throws IOException {
        if (versions == null) {
            out.writeByte(VERSIONS_NONE);
            return;
        }
        if (versions.isPacked() == false) {
            out.writeByte(VERSIONS_RAW);
            out.writeInt(fileCount);
            for (int i = 0; i < fileCount; i++) {
                out.writeNullableString(versions.rawAt(i));
            }
            return;
        }
        out.writeByte(VERSIONS_PACKED);
        out.writeInt(fileCount);
        for (int i = 0; i < fileCount; i++) {
            out.writeByte(versions.tagAt(i));
        }
        byte[] md5 = new byte[ListingVersions.MD5_BYTES];
        for (int i = 0; i < fileCount; i++) {
            versions.copyPayloadBytes(i, md5, 0);
            out.writeBytes(md5, 0, ListingVersions.MD5_BYTES);
        }
        int opaqueCount = versions.opaqueCount();
        out.writeInt(opaqueCount);
        for (int i = 0; i < opaqueCount; i++) {
            out.writeInt(versions.opaqueOrdinalAt(i));
            out.writeRequiredString(versions.opaqueValueAt(i));
        }
        int mixedCount = versions.mixedCount();
        out.writeInt(mixedCount);
        for (int i = 0; i < mixedCount; i++) {
            out.writeInt(versions.mixedOrdinalAt(i));
            out.writeInt(versions.mixedMaskAt(i));
        }
    }

    @Nullable
    private static ListingVersions readVersions(BufferedReader in, int fileCount) throws IOException {
        byte mode = in.readByte();
        if (mode == VERSIONS_NONE) {
            return null;
        }
        int len = in.readInt();
        if (len != fileCount) {
            throw new IOException("versions length [" + len + "] != fileCount [" + fileCount + "]");
        }
        if (mode == VERSIONS_RAW) {
            in.reserveArray(len, 8L);
            String[] raw = new String[len];
            for (int i = 0; i < len; i++) {
                raw[i] = in.readNullableString();
            }
            return ListingVersions.fromRaw(raw);
        }
        if (mode != VERSIONS_PACKED) {
            throw new IOException("invalid versions mode [" + mode + "]");
        }
        in.ensureRemaining(len);
        in.reserveBytes(len);
        byte[] tags = new byte[len];
        int expectedOpaque = 0;
        int expectedMixed = 0;
        for (int i = 0; i < len; i++) {
            byte tag = in.readByte();
            if (tag < ListingVersions.TAG_NULL || tag > ListingVersions.TAG_MIXED_QUOTED) {
                throw new IOException("invalid ListingVersions tag [" + tag + "]");
            }
            tags[i] = tag;
            if (tag == ListingVersions.TAG_OPAQUE) {
                expectedOpaque++;
            } else if (tag == ListingVersions.TAG_MIXED || tag == ListingVersions.TAG_MIXED_QUOTED) {
                expectedMixed++;
            }
        }
        long payloadBytes = checkedMul(len, ListingVersions.MD5_BYTES);
        in.ensureRemaining(payloadBytes);
        in.reserveBytes(payloadBytes);
        byte[] payload = new byte[(int) payloadBytes];
        in.readFully(payload, 0, payload.length);

        int opaqueCount = in.readInt();
        if (opaqueCount != expectedOpaque) {
            throw new IOException("opaqueCount [" + opaqueCount + "] != tag count [" + expectedOpaque + "]");
        }
        int[] opaqueOrdinals = null;
        String[] opaqueValues = null;
        if (opaqueCount > 0) {
            in.reserveBytes(checkedAdd(32L, checkedMul(opaqueCount, Integer.BYTES + 8L)));
            opaqueOrdinals = new int[opaqueCount];
            opaqueValues = new String[opaqueCount];
            int prev = -1;
            for (int i = 0; i < opaqueCount; i++) {
                int ord = in.readInt();
                if (ord <= prev || ord >= len || tags[ord] != ListingVersions.TAG_OPAQUE) {
                    throw new IOException("invalid opaque ordinal [" + ord + "]");
                }
                opaqueOrdinals[i] = ord;
                opaqueValues[i] = in.readRequiredString();
                prev = ord;
            }
        }

        int mixedCount = in.readInt();
        if (mixedCount != expectedMixed) {
            throw new IOException("mixedCount [" + mixedCount + "] != tag count [" + expectedMixed + "]");
        }
        int[] mixedOrdinals = null;
        int[] mixedMasks = null;
        if (mixedCount > 0) {
            long mixedBytes = checkedMul(mixedCount, Integer.BYTES * 2L);
            in.ensureRemaining(mixedBytes);
            in.reserveBytes(mixedBytes);
            mixedOrdinals = new int[mixedCount];
            mixedMasks = new int[mixedCount];
            int prev = -1;
            for (int i = 0; i < mixedCount; i++) {
                int ord = in.readInt();
                if (ord <= prev
                    || ord >= len
                    || (tags[ord] != ListingVersions.TAG_MIXED && tags[ord] != ListingVersions.TAG_MIXED_QUOTED)) {
                    throw new IOException("invalid mixed ordinal [" + ord + "]");
                }
                mixedOrdinals[i] = ord;
                mixedMasks[i] = in.readInt();
                prev = ord;
            }
        }
        return ListingVersions.fromPacked(tags, payload, opaqueOrdinals, opaqueValues, mixedOrdinals, mixedMasks);
    }

    private static long[] readLongArray(BufferedReader in, int count) throws IOException {
        long byteLen = checkedMul(count, Long.BYTES);
        in.ensureRemaining(byteLen);
        in.reserveBytes(byteLen);
        long[] arr = new long[count];
        for (int i = 0; i < count; i++) {
            arr[i] = in.readLong();
        }
        return arr;
    }

    private static long requiredStringLength(String s) {
        if (s == null) {
            throw new IllegalArgumentException("required string must not be null");
        }
        return Math.addExact(Integer.BYTES, Math.multiplyExact((long) s.length(), Character.BYTES));
    }

    private static long nullableStringLength(@Nullable String s) {
        if (s == null) {
            return Byte.BYTES;
        }
        return Math.addExact(Byte.BYTES, requiredStringLength(s));
    }

    private static long checkedAdd(long a, long b) throws IOException {
        try {
            return Math.addExact(a, b);
        } catch (ArithmeticException e) {
            throw new IOException("compact listing size overflow", e);
        }
    }

    private static long checkedMul(long a, long b) throws IOException {
        try {
            return Math.multiplyExact(a, b);
        } catch (ArithmeticException e) {
            throw new IOException("compact listing size overflow", e);
        }
    }

    private static final class BufferedWriter {
        private final ByteSink sink;
        private final byte[] buf;
        private int pos;

        private BufferedWriter(ByteSink sink, int scratchBytes) {
            this.sink = sink;
            this.buf = new byte[scratchBytes];
        }

        private void ensure(int n) throws IOException {
            if (buf.length - pos < n) {
                flush();
            }
        }

        private void writeByte(byte v) throws IOException {
            ensure(1);
            buf[pos++] = v;
        }

        private void writeShort(short v) throws IOException {
            ensure(2);
            buf[pos++] = (byte) (v >>> 8);
            buf[pos++] = (byte) v;
        }

        private void writeInt(int v) throws IOException {
            ensure(4);
            buf[pos++] = (byte) (v >>> 24);
            buf[pos++] = (byte) (v >>> 16);
            buf[pos++] = (byte) (v >>> 8);
            buf[pos++] = (byte) v;
        }

        private void writeLong(long v) throws IOException {
            ensure(8);
            buf[pos++] = (byte) (v >>> 56);
            buf[pos++] = (byte) (v >>> 48);
            buf[pos++] = (byte) (v >>> 40);
            buf[pos++] = (byte) (v >>> 32);
            buf[pos++] = (byte) (v >>> 24);
            buf[pos++] = (byte) (v >>> 16);
            buf[pos++] = (byte) (v >>> 8);
            buf[pos++] = (byte) v;
        }

        private void writeBytes(byte[] src, int off, int len) throws IOException {
            while (len > 0) {
                int space = buf.length - pos;
                if (space == 0) {
                    flush();
                    space = buf.length;
                }
                int copy = Math.min(space, len);
                System.arraycopy(src, off, buf, pos, copy);
                pos += copy;
                off += copy;
                len -= copy;
            }
        }

        private void writeNullableString(@Nullable String s) throws IOException {
            if (s == null) {
                writeByte((byte) 0);
            } else {
                writeByte((byte) 1);
                writeRequiredString(s);
            }
        }

        private void writeRequiredString(String s) throws IOException {
            int len = s.length();
            writeInt(len);
            for (int i = 0; i < len; i++) {
                char c = s.charAt(i);
                ensure(2);
                buf[pos++] = (byte) (c >>> 8);
                buf[pos++] = (byte) c;
            }
        }

        private void flush() throws IOException {
            if (pos > 0) {
                sink.write(buf, 0, pos);
                pos = 0;
            }
        }
    }

    private static final class BufferedReader {
        private final ByteSource source;
        private final int totalLength;
        private final byte[] buf;
        private final DecodeBudget budget;
        private int pos;
        private int limit;
        private int consumedFromSource;
        private long reservedBytes;

        private BufferedReader(ByteSource source, int totalLength, int scratchBytes, DecodeBudget budget) {
            this.source = source;
            this.totalLength = totalLength;
            this.buf = new byte[scratchBytes];
            this.budget = budget;
        }

        private int remaining() {
            return (totalLength - consumedFromSource) + (limit - pos);
        }

        private void ensureRemaining(long bytes) throws IOException {
            if (bytes < 0L || bytes > remaining()) {
                throw new EOFException("compact listing truncated: need [" + bytes + "] bytes, remaining [" + remaining() + "]");
            }
        }

        private void reserveBytes(long bytes) throws IOException {
            if (bytes < 0L) {
                throw new IOException("negative allocation size [" + bytes + "]");
            }
            if (bytes == 0L) {
                return;
            }
            if (budget.tryReserve(bytes) == false) {
                throw new IOException("compact listing decode budget exceeded (requested [" + bytes + "] bytes)");
            }
            reservedBytes += bytes;
        }

        private void reserveArray(int count, long elemBytes) throws IOException {
            if (count == 0) {
                return;
            }
            reserveBytes(checkedAdd(16L, checkedMul(count, elemBytes)));
        }

        private void releaseBudget() {
            if (reservedBytes > 0L) {
                budget.release(reservedBytes);
                reservedBytes = 0L;
            }
        }

        private void fill() throws IOException {
            int rem = totalLength - consumedFromSource;
            if (rem <= 0) {
                throw new EOFException("unexpected end of compact listing stream");
            }
            int toRead = Math.min(buf.length, rem);
            int read = source.read(buf, 0, toRead);
            if (read <= 0) {
                throw new EOFException("short read from compact listing source");
            }
            pos = 0;
            limit = read;
            consumedFromSource += read;
        }

        private byte readByte() throws IOException {
            if (pos >= limit) {
                fill();
            }
            return buf[pos++];
        }

        private short readShort() throws IOException {
            int b0 = readByte() & 0xFF;
            int b1 = readByte() & 0xFF;
            return (short) ((b0 << 8) | b1);
        }

        private int readInt() throws IOException {
            int b0 = readByte() & 0xFF;
            int b1 = readByte() & 0xFF;
            int b2 = readByte() & 0xFF;
            int b3 = readByte() & 0xFF;
            return (b0 << 24) | (b1 << 16) | (b2 << 8) | b3;
        }

        private long readLong() throws IOException {
            long hi = readInt() & 0xFFFFFFFFL;
            long lo = readInt() & 0xFFFFFFFFL;
            return (hi << 32) | lo;
        }

        private void readFully(byte[] dst, int off, int len) throws IOException {
            ensureRemaining(len);
            while (len > 0) {
                int avail = limit - pos;
                if (avail == 0) {
                    fill();
                    avail = limit - pos;
                }
                int copy = Math.min(avail, len);
                System.arraycopy(buf, pos, dst, off, copy);
                pos += copy;
                off += copy;
                len -= copy;
            }
        }

        @Nullable
        private String readNullableString() throws IOException {
            byte present = readByte();
            if (present == 0) {
                return null;
            }
            if (present == 1) {
                return readRequiredString();
            }
            throw new IOException("invalid nullable string flag [" + present + "]");
        }

        private String readRequiredString() throws IOException {
            int charLen = readInt();
            if (charLen < 0) {
                throw new IOException("negative string length [" + charLen + "]");
            }
            if (charLen == 0) {
                return "";
            }
            long byteLen = checkedMul(charLen, Character.BYTES);
            ensureRemaining(byteLen);
            // Transient char[] (16 + 2*len) + String header (24) + backing byte[] (16 + up to 2*len UTF-16).
            reserveBytes(checkedAdd(56L, checkedMul(charLen, 4L)));
            char[] chars = new char[charLen];
            for (int i = 0; i < charLen; i++) {
                int b0 = readByte() & 0xFF;
                int b1 = readByte() & 0xFF;
                chars[i] = (char) ((b0 << 8) | b1);
            }
            return new String(chars);
        }
    }
}
