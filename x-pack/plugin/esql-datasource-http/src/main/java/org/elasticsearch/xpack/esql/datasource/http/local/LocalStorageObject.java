/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.http.local;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.datasources.spi.AbstractMeteredStorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalObjectChangedException;
import org.elasticsearch.xpack.esql.datasources.spi.StorageIdentity;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;

import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.channels.Channels;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.time.Instant;

/**
 * StorageObject implementation for local file system.
 *
 * Supports:
 * - Full file reads via FileInputStream
 * - Range reads via RandomAccessFile for columnar formats
 * - File metadata (size, last modified)
 */
public final class LocalStorageObject extends AbstractMeteredStorageObject {

    private record LocalFileIdentity() implements StorageIdentity {}

    private static final LocalFileIdentity LOCAL_FILE_IDENTITY = new LocalFileIdentity();

    private final Path filePath;
    private final StoragePath storagePath;

    // Cached metadata to avoid repeated file system calls
    private Long cachedLength;
    private Instant cachedLastModified;
    private Boolean cachedExists;
    private Boolean cachedRegularFile;
    /** The modification time the listing reported, when this object was made from a listing entry. */
    private volatile String seededVersion;

    public LocalStorageObject(Path filePath) {
        if (filePath == null) {
            throw new IllegalArgumentException("filePath cannot be null");
        }
        this.filePath = filePath;
        // Use the shared canonical factory (not "file://" + toAbsolutePath) so the location is
        // normalized identically to every other producer of a local StoragePath (the directory
        // listing's toStoragePath, the query's location). On Windows toAbsolutePath() keeps
        // backslashes and yields a two-slash "file://C:\dir\file" form, whereas the factory
        // normalizes to "file:///C:/dir/file"; the mismatch made object.path() (the stats-capture
        // key) differ from the planning-side SchemaCacheKey location, so
        // ExternalSourceCacheService.reconcileSourceStats silently dropped every captured
        // contribution and warm queries re-scanned. On POSIX both forms already coincide.
        this.storagePath = StoragePath.ofLocalPath(filePath);
    }

    public LocalStorageObject(Path filePath, long length) {
        this(filePath);
        this.cachedLength = length;
    }

    public LocalStorageObject(Path filePath, long length, Instant lastModified) {
        this(filePath, length);
        this.cachedLastModified = lastModified;
    }

    /**
     * The version a local file is addressed by: its modification time, at the precision the filesystem keeps. It is the
     * only validator a local file has, and {@link #version()} reads the same value from the listing as from the file.
     */
    static String versionOf(BasicFileAttributes attributes) {
        return attributes.lastModifiedTime().toInstant().toString();
    }

    /** Seeds the version the listing reported; set before the object is shared. */
    void seedVersion(String version) {
        this.seededVersion = version;
    }

    /**
     * The seeded listing version, or else the file's current modification time. A file that cannot be stat'ed has no
     * version, and is not footer-cached.
     */
    @Override
    @Nullable
    public String version() {
        if (seededVersion != null) {
            return seededVersion;
        }
        try {
            return versionOf(Files.readAttributes(filePath, BasicFileAttributes.class));
        } catch (IOException | RuntimeException e) {
            return null;
        }
    }

    @Override
    public InputStream newStream() throws IOException {
        checkCurrentVersion();
        if (Files.isRegularFile(filePath) == false) {
            throw new IOException("Path is not a regular file: " + storagePath.objectName());
        }
        long startNanos = System.nanoTime();
        try {
            InputStream stream = Files.newInputStream(filePath);
            if (cachedLength == null) {
                cachedLength = Files.size(filePath);
            }
            return metered(stream);
        } finally {
            counters.addRequest(System.nanoTime() - startNanos, 0L);
        }
    }

    @Override
    public InputStream newStream(long position, long length) throws IOException {
        if (position < 0) {
            throw new IllegalArgumentException("position must be non-negative, got: " + position);
        }
        if (length != READ_TO_END && length <= 0) {
            // Match the remote providers (S3/GCS/Azure/HTTP): a closed range must be positive; zero-length is
            // rejected rather than yielding an empty stream, so the precondition is uniform across providers.
            throw new IllegalArgumentException("length must be positive or READ_TO_END, got: " + length);
        }
        checkCurrentVersion();
        if (Files.isRegularFile(filePath) == false) {
            throw new IOException("Path is not a regular file: " + storagePath.objectName());
        }
        long startNanos = System.nanoTime();
        try {
            // The ranged open is what a retry layer pins. Fill the cache here so a short file is EOF,
            // not a premature end of a range that ran past it.
            if (cachedLength == null) {
                cachedLength = Files.size(filePath);
            }
            // READ_TO_END: read from position to the end of the file (no length() / size() lookup).
            return metered(new RangeInputStream(filePath, position, length));
        } finally {
            counters.addRequest(System.nanoTime() - startNanos, 0L);
        }
    }

    /**
     * Reads directly into the target ByteBuffer using positional {@link FileChannel} I/O
     * via {@link org.elasticsearch.common.io.Channels#readFromFileChannel}.
     * Both heap and direct buffers are handled natively by the OS with no intermediate copies.
     */
    @Override
    public int readBytes(long position, ByteBuffer target) throws IOException {
        if (target.hasRemaining() == false) {
            return 0;
        }
        checkCurrentVersion();
        long startNanos = System.nanoTime();
        long bytes = 0L;
        try (FileChannel ch = FileChannel.open(filePath, StandardOpenOption.READ)) {
            int startPos = target.position();
            org.elasticsearch.common.io.Channels.readFromFileChannel(ch, position, target);
            int bytesRead = target.position() - startPos;
            bytes = bytesRead;
            return bytesRead == 0 ? -1 : bytesRead;
        } finally {
            counters.addRequest(System.nanoTime() - startNanos, bytes);
        }
    }

    @Override
    public long knownLength() {
        return cachedLength != null ? cachedLength : READ_TO_END;
    }

    @Override
    public long length() throws IOException {
        Long len = cachedLength;
        if (len == null) {
            fetchMetadata();
            len = cachedLength;
        }
        if (cachedExists == Boolean.FALSE) {
            throw new NoSuchFileException(storagePath.objectName());
        }
        if (cachedRegularFile == Boolean.FALSE || len == null) {
            throw new IOException("Path is not a regular file: " + storagePath.objectName());
        }
        return len;
    }

    @Override
    public Instant lastModified() throws IOException {
        if (cachedLastModified == null) {
            fetchMetadata();
        }
        if (cachedExists == Boolean.FALSE) {
            throw new NoSuchFileException(storagePath.objectName());
        }
        return cachedLastModified;
    }

    @Override
    public boolean exists() throws IOException {
        if (cachedExists == null) {
            fetchMetadata();
        }
        return cachedExists;
    }

    @Override
    public StoragePath path() {
        return storagePath;
    }

    @Override
    public StorageIdentity storageIdentity() {
        return LOCAL_FILE_IDENTITY;
    }

    /**
     * A read of a listed file is only valid for the version the listing reported: the footer cache is addressed by it, so
     * bytes from a rewritten file must not be read under the old footer. A rewrite since the listing is refused, as an
     * object-store read is refused by its conditional request. One stat both finds the file and checks its version.
     */
    private void checkCurrentVersion() throws IOException {
        BasicFileAttributes attrs;
        try {
            attrs = Files.readAttributes(filePath, BasicFileAttributes.class);
        } catch (IOException e) {
            // Any failure to stat the file reads as not found, as Files.exists did, and the message names only the object.
            throw new NoSuchFileException(storagePath.objectName());
        }
        if (seededVersion != null && seededVersion.equals(versionOf(attrs)) == false) {
            throw new ExternalObjectChangedException(storagePath);
        }
    }

    private void fetchMetadata() throws IOException {
        if (Files.exists(filePath)) {
            BasicFileAttributes attrs = Files.readAttributes(filePath, BasicFileAttributes.class);
            cachedRegularFile = attrs.isRegularFile();
            // Directory size is OS-dependent (0 on NTFS, non-zero on POSIX); only regular files have a byte length.
            cachedLength = attrs.isRegularFile() ? attrs.size() : null;
            cachedLastModified = attrs.lastModifiedTime().toInstant();
            cachedExists = Boolean.TRUE;
        } else {
            cachedRegularFile = Boolean.FALSE;
            cachedLength = null;
            cachedLastModified = null;
            cachedExists = Boolean.FALSE;
        }
    }

    /**
     * InputStream implementation for reading a specific range from a file.
     * Uses FileChannel for efficient seeking and reading (avoids forbidden RandomAccessFile).
     */
    private static final class RangeInputStream extends InputStream {
        private final FileChannel channel;
        private final InputStream delegate;
        // READ_TO_END (the only negative length newStream lets through) means read to EOF, no byte cap.
        private final boolean unbounded;
        private long remaining;

        RangeInputStream(Path filePath, long position, long length) throws IOException {
            this.unbounded = length < 0;
            this.remaining = length;
            boolean success = false;
            FileChannel ch = null;
            try {
                ch = FileChannel.open(filePath, StandardOpenOption.READ);
                ch.position(position);
                this.channel = ch;
                this.delegate = Channels.newInputStream(ch);
                success = true;
            } finally {
                if (success == false && ch != null) {
                    ch.close();
                }
            }
        }

        @Override
        public int read() throws IOException {
            if (unbounded == false && remaining <= 0) {
                return -1;
            }
            int b = delegate.read();
            if (b >= 0 && unbounded == false) {
                remaining--;
            }
            return b;
        }

        @Override
        public int read(byte[] b, int off, int len) throws IOException {
            if (unbounded == false && remaining <= 0) {
                return -1;
            }
            int toRead = unbounded ? len : (int) Math.min(len, remaining);
            int bytesRead = delegate.read(b, off, toRead);
            if (bytesRead > 0 && unbounded == false) {
                remaining -= bytesRead;
            }
            return bytesRead;
        }

        @Override
        public void close() throws IOException {
            channel.close();
        }

        @Override
        public long skip(long n) throws IOException {
            if (n <= 0) {
                return 0;
            }
            long toSkip = unbounded ? n : Math.min(n, remaining);
            long skipped = delegate.skip(toSkip);
            if (unbounded == false) {
                remaining -= skipped;
            }
            return skipped;
        }

        @Override
        public int available() throws IOException {
            return unbounded ? delegate.available() : (int) Math.min(remaining, Integer.MAX_VALUE);
        }
    }
}
