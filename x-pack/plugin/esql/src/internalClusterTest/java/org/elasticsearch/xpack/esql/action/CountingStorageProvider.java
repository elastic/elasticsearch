/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.datasource.http.local.LocalStorageProvider;
import org.elasticsearch.xpack.esql.datasources.StorageEntry;
import org.elasticsearch.xpack.esql.datasources.StorageIterator;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalPlanningIo;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSourceMetrics;
import org.elasticsearch.xpack.esql.datasources.spi.StorageChildren;
import org.elasticsearch.xpack.esql.datasources.spi.StorageIdentity;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProvider;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Iterator;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;

/**
 * A local-filesystem storage provider that counts what a query asks of the store: how many times it lists, how
 * many keys it visits, and which objects it opens for reading.
 * <p>
 * Both halves exist for the same reason, and it is the reason every suite built on this provider counts requests
 * instead of timing anything: the cost of answering a query over external data is requests, and a clock on a local
 * filesystem cannot see them. {@link LocalStorageProvider} walks the whole tree into a list before handing out the
 * first entry, so a bounded listing does exactly the work an unbounded one does and only the kept set differs —
 * the saving a bound buys is a request never issued, which exists only against an object store. A wasted read is
 * nearly free here for the same reason. So the properties worth asserting are how many passes a query issues, how
 * many keys it visits and which objects it opens, none of which is a duration.
 * <p>
 * Everything is delegated to a real {@link LocalStorageProvider} with the scheme rewritten, so ordering, recursion
 * and entry metadata are whatever production does. The only thing added is counting — a double that answered
 * listings itself would be a second implementation of the thing under test.
 * <p>
 * Counters are static because the provider is built per node by the factory and the assertions are made from the
 * test thread. Call {@link #reset()} before the query under test.
 */
public final class CountingStorageProvider implements StorageProvider {

    /** The scheme this provider serves. Datasets under test are registered as {@code countfs:///<abs-path>}. */
    public static final String SCHEME = "countfs";

    /** Listing passes issued: one increment per {@code listObjects} or {@code listObjectsPage} call. */
    private static final AtomicLong LIST_OBJECT_CALLS = new AtomicLong();
    /** One increment per {@code listObjectsPage} call. */
    private static final AtomicLong LIST_PAGE_CALLS = new AtomicLong();
    /** Backend LIST pages across both {@code listObjects} (chunked by {@link #LIST_PAGE_SIZE}) and {@code listObjectsPage}. */
    private static final AtomicLong BACKEND_LIST_PAGES = new AtomicLong();
    /** Per-prefix {@code listObjectsPage} counts, isolating assertions from late background prefetches of other datasets. */
    private static final ConcurrentHashMap<String, AtomicLong> LIST_PAGE_CALLS_BY_PREFIX = new ConcurrentHashMap<>();
    /** Keys handed out across every pass — the drain's {@code listed} counter, observed from the store side. */
    private static final AtomicLong KEYS_VISITED = new AtomicLong();
    /**
     * Delimiter listings issued: one increment per {@code listChildren} call.
     * <p>
     * Separate from the listing passes because the prefix fan-out and the partition walk ask for children rather
     * than objects, so a suite counting only {@code listObjects} is blind to a regression in either — and an
     * assertion that a warm query asks the store nothing would hold while it asked for every child of the prefix.
     */
    private static final AtomicLong LIST_CHILDREN_CALLS = new AtomicLong();
    /** Distinct objects opened at least once. The "files scanned" figure a limit pushdown is judged on. */
    private static final Set<String> PATHS_READ = ConcurrentHashMap.newKeySet();
    private static final ConcurrentHashMap<String, AtomicLong> MIN_READ_POSITION_BY_PATH = new ConcurrentHashMap<>();
    /** Total range/stream open calls via {@link StorageObject#newStream(long, long)}. */
    private static final AtomicLong RANGE_REQUESTS = new AtomicLong();
    /** Total bytes requested/read via {@link StorageObject#newStream(long, long)}. */
    private static final AtomicLong BYTES_READ = new AtomicLong();
    /**
     * Page size for {@link #listObjectsPage}. Default matches S3 ListObjectsV2. Paged-discovery ITs set 2
     * so a small glob spans several pages.
     */
    private static final AtomicInteger LIST_PAGE_SIZE = new AtomicInteger(1000);
    /** When true, a non-null listObjectsPage token fails with {@code invalid listing token}. */
    private static final AtomicBoolean FAIL_ON_RESUME = new AtomicBoolean();
    /** Counted down when a resume LIST page is requested; tests park cancel/STOP here. */
    private static volatile CountDownLatch RESUME_ARRIVED;
    /** Counted down by the test to let the parked resume LIST continue. */
    private static volatile CountDownLatch RESUME_RELEASE;
    /** Number of resumed {@code listObjectsPage} calls observed since the last {@link #holdOnResume} / {@link #reset()}. */
    private static final AtomicInteger RESUME_CALLS = new AtomicInteger();
    /** Resumed call threshold at which {@link #listObjectsPage} parks on {@link #RESUME_RELEASE}. */
    private static final AtomicInteger RESUME_HOLD_THRESHOLD = new AtomicInteger(1);
    /** Opt-in per-LIST planning I/O bytes reported via {@link ExternalPlanningIo#addMetadataGet(long)}; {@code -1} disables. */
    private static final AtomicLong PLANNING_BYTES_PER_LIST = new AtomicLong(-1L);
    /** Currently open {@link StorageObject#newStream(long, long)} calls and peak concurrency since {@link #reset()}. */
    private static final AtomicInteger IN_FLIGHT_READS = new AtomicInteger();
    private static final AtomicInteger MAX_IN_FLIGHT_READS = new AtomicInteger();
    /** Optional latch holding reads until {@code k} arrive concurrently (drained on timeout so serial callers stall once). */
    private static volatile CountDownLatch READ_GATE;
    private static volatile long READ_GATE_TIMEOUT_MILLIS;

    private final LocalStorageProvider delegate = new LocalStorageProvider();

    public static void reset() {
        LIST_OBJECT_CALLS.set(0);
        LIST_PAGE_CALLS.set(0);
        BACKEND_LIST_PAGES.set(0);
        LIST_PAGE_CALLS_BY_PREFIX.clear();
        LIST_CHILDREN_CALLS.set(0);
        KEYS_VISITED.set(0);
        PATHS_READ.clear();
        MIN_READ_POSITION_BY_PATH.clear();
        RANGE_REQUESTS.set(0);
        BYTES_READ.set(0);
        LIST_PAGE_SIZE.set(1000);
        FAIL_ON_RESUME.set(false);
        RESUME_ARRIVED = null;
        RESUME_RELEASE = null;
        RESUME_CALLS.set(0);
        RESUME_HOLD_THRESHOLD.set(1);
        PLANNING_BYTES_PER_LIST.set(-1L);
        IN_FLIGHT_READS.set(0);
        MAX_IN_FLIGHT_READS.set(0);
        READ_GATE = null;
        READ_GATE_TIMEOUT_MILLIS = 0L;
    }

    /**
     * Holds incoming {@link StorageObject#newStream(long, long)} calls until {@code k} reads are in
     * flight concurrently, or until the timeout elapses (draining the latch so serial callers stall once).
     */
    public static void holdReadsUntil(int k) {
        holdReadsUntil(k, TimeUnit.SECONDS.toMillis(5));
    }

    /**
     * Holds incoming {@link StorageObject#newStream(long, long)} calls until {@code k} reads are in
     * flight concurrently, or until {@code timeoutMillis} elapses. Drains the latch on timeout so
     * serial callers stall only once while {@link #maxConcurrentReads()} still observes {@code 1}.
     *
     * @param k             minimum concurrent reads required to open the gate (clamped to at least {@code 1})
     * @param timeoutMillis maximum wait time before releasing waiting callers and draining the gate
     */
    public static void holdReadsUntil(int k, long timeoutMillis) {
        IN_FLIGHT_READS.set(0);
        MAX_IN_FLIGHT_READS.set(0);
        READ_GATE_TIMEOUT_MILLIS = timeoutMillis;
        READ_GATE = new CountDownLatch(Math.max(1, k));
    }

    /** Peak number of concurrent {@link StorageObject#newStream(long, long)} calls since {@link #reset()}. */
    public static int maxConcurrentReads() {
        return MAX_IN_FLIGHT_READS.get();
    }

    /** Records {@code bytes} and 1 planning request into {@link ExternalPlanningIo} on each LIST call. */
    public static void recordPlanningIoPerList(long bytes) {
        PLANNING_BYTES_PER_LIST.set(bytes);
    }

    public static long listingPages() {
        return LIST_PAGE_CALLS.get();
    }

    public static long backendListingPages() {
        return BACKEND_LIST_PAGES.get();
    }

    /** {@link #listObjectsPage} calls whose prefix falls under {@code locationPrefix}. */
    public static long listingPagesForPrefix(String locationPrefix) {
        String normalized = normalizePrefix(locationPrefix);
        long total = 0;
        for (var entry : LIST_PAGE_CALLS_BY_PREFIX.entrySet()) {
            if (normalizePrefix(entry.getKey()).startsWith(normalized)) {
                total += entry.getValue().get();
            }
        }
        return total;
    }

    public static void listPageSize(int pageSize) {
        LIST_PAGE_SIZE.set(pageSize);
    }

    public static void failOnResume() {
        FAIL_ON_RESUME.set(true);
    }

    /** Parks {@link #listObjectsPage} on a non-null token until {@link #resumeRelease()} is counted down. */
    public static void holdOnResume() {
        holdOnResumeAfter(1);
    }

    /**
     * Parks {@link #listObjectsPage} once at least {@code callNumber} non-null-token calls have
     * been reached, holding that call and any subsequent resumed calls until {@link #resumeRelease()}
     * is counted down.
     */
    public static void holdOnResumeAfter(int callNumber) {
        RESUME_CALLS.set(0);
        RESUME_HOLD_THRESHOLD.set(Math.max(1, callNumber));
        RESUME_ARRIVED = new CountDownLatch(1);
        RESUME_RELEASE = new CountDownLatch(1);
    }

    public static CountDownLatch resumeArrived() {
        return RESUME_ARRIVED;
    }

    public static CountDownLatch resumeRelease() {
        return RESUME_RELEASE;
    }

    public static long listingPasses() {
        return LIST_OBJECT_CALLS.get();
    }

    public static long keysVisited() {
        return KEYS_VISITED.get();
    }

    public static long childListings() {
        return LIST_CHILDREN_CALLS.get();
    }

    /** The objects a query opened, as paths, so a failure can name the files it should not have touched. */
    public static Set<String> pathsRead() {
        return Set.copyOf(PATHS_READ);
    }

    public static long rangeRequests() {
        return RANGE_REQUESTS.get();
    }

    public static long bytesRead() {
        return BYTES_READ.get();
    }

    /** Subset of {@link #pathsRead()} under {@code locationPrefix}. */
    public static Set<String> pathsReadForPrefix(String locationPrefix) {
        String normalized = normalizePrefix(locationPrefix);
        return PATHS_READ.stream().filter(p -> p.startsWith(normalized)).collect(Collectors.toUnmodifiableSet());
    }

    public static long minReadPositionForPath(String path) {
        AtomicLong minPos = MIN_READ_POSITION_BY_PATH.get(path);
        return minPos == null ? -1L : minPos.get();
    }

    private static String normalizePrefix(String locationPrefix) {
        return locationPrefix.endsWith("/") ? locationPrefix : locationPrefix + "/";
    }

    /**
     * A {@code countfs://} location for a local directory or file, spelled the way {@link StoragePath#fileUri}
     * spells a {@code file://} one.
     * <p>
     * Not {@code SCHEME + "://" + path.toAbsolutePath()}: the backslash normalisation and the drive-letter fold in
     * {@link StoragePath#of} run only for scheme {@code file}, so on Windows that spelling leaves
     * {@code C:\\Users\\...} as the authority, which splits at the last colon into host {@code C} and an
     * unparseable port. Going through {@code fileUri} gives {@code countfs:///C:/Users/...}, where the drive letter
     * is part of the path on either platform.
     */
    static String location(Path path) {
        return SCHEME + "://" + StoragePath.fileUri(path).substring("file://".length());
    }

    /** Rewrites {@code countfs:///x} to {@code file:///x} so the real local provider serves it. */
    static StoragePath toFileScheme(StoragePath path) {
        return StoragePath.of("file://" + path.localPath());
    }

    /**
     * Lists in lexicographic key order, which is what makes this double faithful rather than merely local.
     * <p>
     * S3, GCS and Azure all return keys sorted, and that ordering is load-bearing for every bug in this area: date
     * partitions sort oldest-first, queries ask about recent data, so a bound applied to an unfiltered listing spends
     * itself on the oldest keys and reaches none of the matches. A local filesystem walk has no such guarantee — its
     * order comes from the directory structure — so a test built straight on it would sometimes find a match inside
     * the bound and pass for a reason that has nothing to do with the code under test. Sorting here removes that
     * luck and reproduces the object-store geometry exactly.
     */
    @Override
    public StorageIterator listObjects(StoragePath prefix, boolean recursive) throws IOException {
        return listObjects(prefix, "", recursive);
    }

    /**
     * Forwarded to the delegate rather than left to the interface default, which would drop the name prefix and
     * list the whole directory. A double that took the default would read as healthy — same files, same pass count —
     * while measuring a narrowing that never happened, so the keys-visited assertions would pin the wrong number.
     */
    @Override
    public StorageIterator listObjects(StoragePath prefix, String namePrefix, boolean recursive) throws IOException {
        LIST_OBJECT_CALLS.incrementAndGet();
        BACKEND_LIST_PAGES.incrementAndGet();
        recordPlanningIoIfEnabled();
        List<StorageEntry> entries = new ArrayList<>();
        try (StorageIterator inner = delegate.listObjects(toFileScheme(prefix), namePrefix, recursive)) {
            while (inner.hasNext()) {
                StorageEntry entry = inner.next();
                // Hand the key back under the scheme the query asked for, or the glob will not match it.
                entries.add(new StorageEntry(toCountScheme(entry.path()), entry.length(), entry.lastModified(), entry.version()));
            }
        }
        entries.sort(Comparator.comparing(e -> e.path().toString()));

        final int pageSize = Math.max(1, LIST_PAGE_SIZE.get());
        final AtomicLong pulled = new AtomicLong();
        Iterator<StorageEntry> ordered = entries.iterator();
        return new StorageIterator() {
            @Override
            public boolean hasNext() {
                return ordered.hasNext();
            }

            @Override
            public StorageEntry next() {
                long count = pulled.incrementAndGet();
                if (count > 1 && (count - 1) % pageSize == 0) {
                    BACKEND_LIST_PAGES.incrementAndGet();
                }
                KEYS_VISITED.incrementAndGet();
                return ordered.next();
            }

            @Override
            public void close() {}
        };
    }

    @Override
    public ListingPage listObjectsPage(StoragePath prefix, String namePrefix, boolean recursive, @Nullable String token)
        throws IOException {
        LIST_OBJECT_CALLS.incrementAndGet();
        LIST_PAGE_CALLS.incrementAndGet();
        BACKEND_LIST_PAGES.incrementAndGet();
        LIST_PAGE_CALLS_BY_PREFIX.computeIfAbsent(prefix.toString(), ignored -> new AtomicLong()).incrementAndGet();
        if (FAIL_ON_RESUME.get() && token != null) {
            throw new IOException("invalid listing token");
        }
        recordPlanningIoIfEnabled();
        CountDownLatch arrived = RESUME_ARRIVED;
        CountDownLatch release = RESUME_RELEASE;
        if (token != null && arrived != null && release != null) {
            if (RESUME_CALLS.incrementAndGet() >= RESUME_HOLD_THRESHOLD.get()) {
                arrived.countDown();
                try {
                    if (release.await(60, TimeUnit.SECONDS) == false) {
                        throw new IOException("resume hold timed out");
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IOException("interrupted waiting for resume hold", e);
                }
            }
        }
        List<StorageEntry> entries = new ArrayList<>();
        try (StorageIterator inner = delegate.listObjects(toFileScheme(prefix), namePrefix, recursive)) {
            while (inner.hasNext()) {
                StorageEntry entry = inner.next();
                entries.add(new StorageEntry(toCountScheme(entry.path()), entry.length(), entry.lastModified(), entry.version()));
            }
        }
        entries.sort(Comparator.comparing(e -> e.path().toString()));
        int start = 0;
        if (token != null) {
            try {
                start = Integer.parseInt(token);
            } catch (NumberFormatException e) {
                throw new IOException("invalid listing token");
            }
            if (start < 0 || start > entries.size()) {
                throw new IOException("invalid listing token");
            }
        }
        int pageSize = LIST_PAGE_SIZE.get();
        int end = Math.min(entries.size(), start + pageSize);
        List<StorageEntry> page = entries.subList(start, end);
        for (int i = 0; i < page.size(); i++) {
            KEYS_VISITED.incrementAndGet();
        }
        String next = end < entries.size() ? Integer.toString(end) : null;
        return new ListingPage(page, next);
    }

    private static void recordPlanningIoIfEnabled() {
        long planningBytes = PLANNING_BYTES_PER_LIST.get();
        if (planningBytes >= 0) {
            ExternalPlanningIo.addMetadataGet(planningBytes);
        }
    }

    @Override
    public StorageChildren listChildren(StoragePath prefix, int limit) throws IOException {
        LIST_CHILDREN_CALLS.incrementAndGet();
        StorageChildren children = delegate.listChildren(toFileScheme(prefix), limit);
        if (children == null) {
            return null;
        }
        // Hand both halves back under the scheme the query asked for, exactly as listObjects does. A directory
        // returned under the delegate's scheme does not begin with the listing prefix the caller holds, so every
        // consumer that relativises a child against that prefix silently takes its can't-relativise fallback: the
        // prefix fan-out then cannot tell which folders the glob matches, and entry matching falls back to the last
        // path component. Both read as working, which is what makes this worth stating rather than just fixing.
        List<StorageEntry> files = new ArrayList<>(children.files().size());
        for (StorageEntry file : children.files()) {
            files.add(new StorageEntry(toCountScheme(file.path()), file.length(), file.lastModified(), file.version()));
        }
        List<StoragePath> directories = new ArrayList<>(children.directories().size());
        for (StoragePath directory : children.directories()) {
            directories.add(toCountScheme(directory));
        }
        return new StorageChildren(files, directories);
    }

    /**
     * Inverse of {@link #toFileScheme}: re-labels a delegate path as one of this provider's.
     * <p>
     * Built from {@link StoragePath#path()} and not {@code localPath()}, for the reason {@link #location} gives
     * about the other direction. On Windows the delegate hands entries back as {@code file:///C:/Users/...},
     * whose {@code localPath()} drops the leading slash so the drive letter can reach the OS; concatenated onto
     * this scheme that gives {@code countfs://C:/Users/...}, where {@code C:} is read as the authority and splits
     * into host {@code C} and an unparseable port, because the fold that would rescue it runs only for scheme
     * {@code file}. Keeping the slash gives {@code countfs:///C:/Users/...}, which parses, shares its prefix with
     * what {@link #location} registered, and rewrites through {@link #toFileScheme} to a location the delegate
     * resolves to the same local path -- not to the delegate's own spelling of it, which carries a third slash, and
     * which {@link StoragePath#equals} would therefore call a different path. On POSIX all of these are the same
     * string, which is why only a Windows run, or {@link CountingStorageProviderTests}, tells them apart.
     */
    static StoragePath toCountScheme(StoragePath path) {
        return StoragePath.of(SCHEME + "://" + path.path());
    }

    @Override
    public StorageObject newObject(StoragePath path) {
        return counting(path, delegate.newObject(toFileScheme(path)));
    }

    @Override
    public StorageObject newObject(StoragePath path, long length) {
        return counting(path, delegate.newObject(toFileScheme(path), length));
    }

    @Override
    public StorageObject newObject(StoragePath path, long length, Instant lastModified) {
        return counting(path, delegate.newObject(toFileScheme(path), length, lastModified));
    }

    // Forwarded so the version a listing reported reaches the object, as it does in production: an unversioned object is
    // not footer-cached, which would change how many files a query reads.
    @Override
    public StorageObject newObject(StoragePath path, long length, Instant lastModified, String version) {
        return counting(path, delegate.newObject(toFileScheme(path), length, lastModified, version));
    }

    /**
     * Wraps {@code object} so every byte it serves is counted against {@code path}.
     * <p>
     * Counting in {@link StorageObject#newStream} alone is enough, and that is the point: every other read method on
     * the interface is a default implemented in terms of it, so a reader cannot take bytes by a route this does not
     * see. The cost is that a provider's native {@code readBytes}/{@code readBytesAsync} is bypassed in favour of the
     * interface default over this {@code newStream} -- irrelevant on a local filesystem, and the price of a count
     * that cannot be walked around.
     */
    private static StorageObject counting(StoragePath path, StorageObject object) {
        return new StorageObject() {
            @Override
            public InputStream newStream(long position, long length) throws IOException {
                String pathStr = path.toString();
                PATHS_READ.add(pathStr);
                MIN_READ_POSITION_BY_PATH.computeIfAbsent(pathStr, ignored -> new AtomicLong(Long.MAX_VALUE))
                    .accumulateAndGet(position, Math::min);
                RANGE_REQUESTS.incrementAndGet();
                int inFlight = IN_FLIGHT_READS.incrementAndGet();
                MAX_IN_FLIGHT_READS.accumulateAndGet(inFlight, Math::max);
                boolean releaseOnError = true;
                try {
                    CountDownLatch gate = READ_GATE;
                    if (gate != null && gate.getCount() > 0) {
                        gate.countDown();
                        try {
                            if (gate.await(READ_GATE_TIMEOUT_MILLIS, TimeUnit.MILLISECONDS) == false) {
                                while (gate.getCount() > 0) {
                                    gate.countDown();
                                }
                            }
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            throw new IOException("interrupted waiting for read concurrency gate", e);
                        }
                    }
                    if (length >= 0) {
                        BYTES_READ.addAndGet(length);
                    }
                    InputStream inner = object.newStream(position, length);
                    AtomicBoolean closed = new AtomicBoolean();
                    releaseOnError = false;
                    return new InputStream() {
                        @Override
                        public int read() throws IOException {
                            int b = inner.read();
                            if (length < 0 && b >= 0) {
                                BYTES_READ.incrementAndGet();
                            }
                            return b;
                        }

                        @Override
                        public int read(byte[] b, int off, int len) throws IOException {
                            int n = inner.read(b, off, len);
                            if (length < 0 && n > 0) {
                                BYTES_READ.addAndGet(n);
                            }
                            return n;
                        }

                        @Override
                        public void close() throws IOException {
                            try {
                                inner.close();
                            } finally {
                                if (closed.compareAndSet(false, true)) {
                                    IN_FLIGHT_READS.decrementAndGet();
                                }
                            }
                        }
                    };
                } finally {
                    if (releaseOnError) {
                        IN_FLIGHT_READS.decrementAndGet();
                    }
                }
            }

            // Not defaulted: the interface deliberately provides no default, so a decorator cannot silently fall
            // back to an identity that bypasses its delegate's credential scope.
            @Override
            public StorageIdentity storageIdentity() {
                return object.storageIdentity();
            }

            // Forwarded for the same reason, and likewise without a default: the wrapped object is the one that
            // performs the I/O these events describe.
            @Override
            public void attachMetrics(ExternalSourceMetrics metrics, String scheme) {
                object.attachMetrics(metrics, scheme);
            }

            @Override
            public long length() throws IOException {
                return object.length();
            }

            @Override
            public long knownLength() {
                return object.knownLength();
            }

            @Override
            public String contentGeneration() {
                return object.contentGeneration();
            }

            @Override
            public String version() {
                return object.version();
            }

            @Override
            public String probedVersion() {
                return object.probedVersion();
            }

            @Override
            public Instant lastModified() throws IOException {
                return object.lastModified();
            }

            @Override
            public boolean exists() throws IOException {
                return object.exists();
            }

            @Override
            public StoragePath path() {
                // The path the query asked for, under this provider's scheme -- not the file:// one the delegate holds.
                return path;
            }
        };
    }

    @Override
    public boolean exists(StoragePath path) throws IOException {
        return delegate.exists(toFileScheme(path));
    }

    @Override
    public List<String> supportedSchemes() {
        return List.of(SCHEME);
    }

    /** This double sorts what it serves, so it lists in key order whatever the underlying filesystem does. */
    @Override
    public boolean listsInKeyOrder() {
        return true;
    }

    @Override
    public boolean supportsStableMetadata() {
        return delegate.supportsStableMetadata();
    }

    @Override
    public boolean supportsDurableContinuation() {
        return true;
    }

    @Override
    public void close() throws IOException {
        delegate.close();
    }
}
