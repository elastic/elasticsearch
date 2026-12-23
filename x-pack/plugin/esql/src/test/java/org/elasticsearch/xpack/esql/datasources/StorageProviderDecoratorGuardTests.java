/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.PathUtils;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.datasources.spi.KeyRangeUnsupportedException;
import org.elasticsearch.xpack.esql.datasources.spi.StorageChildren;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProvider;

import java.io.IOException;
import java.lang.reflect.Modifier;
import java.net.URISyntaxException;
import java.net.URL;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;
import java.util.zip.ZipEntry;
import java.util.zip.ZipInputStream;

/**
 * Reflection guard and behavioral checks ensuring every {@link DelegatingStorageProvider}
 * decorator that overrides {@code listObjectsPage} also explicitly decorates
 * {@code listObjectsRangePage}.
 */
public class StorageProviderDecoratorGuardTests extends ESTestCase {

    private static final StoragePath DIR = StoragePath.of("s3://bucket/data");
    private static final String DATASOURCES_PACKAGE_PATH = "org/elasticsearch/xpack/esql/datasources";

    public void testAllDelegatingDecoratorsOverridingListObjectsPageAlsoOverrideRangePage() throws Exception {
        List<Class<?>> scanned = scanProductionClasses(DATASOURCES_PACKAGE_PATH);
        assertFalse("expected to scan production classes in " + DATASOURCES_PACKAGE_PATH, scanned.isEmpty());
        int checked = 0;
        for (Class<?> cls : scanned) {
            if (Modifier.isAbstract(cls.getModifiers()) || DelegatingStorageProvider.class.isAssignableFrom(cls) == false) {
                continue;
            }
            if (declaresMethod(cls, "listObjectsPage", StoragePath.class, String.class, boolean.class, String.class)) {
                assertTrue(
                    cls.getName() + " overrides listObjectsPage and must also override listObjectsRangePage",
                    declaresMethod(
                        cls,
                        "listObjectsRangePage",
                        StoragePath.class,
                        String.class,
                        boolean.class,
                        String.class,
                        String.class,
                        int.class,
                        String.class
                    )
                );
                checked++;
            }
        }
        assertTrue("expected at least 3 DelegatingStorageProvider decorators checked, got " + checked, checked >= 3);
    }

    private static List<Class<?>> scanProductionClasses(String packagePath) throws IOException, URISyntaxException, ClassNotFoundException {
        URL codeSourceUrl = DelegatingStorageProvider.class.getProtectionDomain().getCodeSource().getLocation();
        Path root = PathUtils.get(codeSourceUrl.toURI());
        List<String> classNames = new ArrayList<>();
        if (Files.isDirectory(root)) {
            Path pkgDir = root.resolve(packagePath);
            if (Files.isDirectory(pkgDir)) {
                try (Stream<Path> walk = Files.walk(pkgDir)) {
                    walk.filter(p -> p.toString().endsWith(".class")).forEach(p -> {
                        String rel = root.relativize(p).toString();
                        classNames.add(
                            rel.substring(0, rel.length() - ".class".length()).replace(root.getFileSystem().getSeparator(), ".")
                        );
                    });
                }
            }
        } else if (Files.isRegularFile(root) && root.getFileName().toString().endsWith(".jar")) {
            try (ZipInputStream zip = new ZipInputStream(Files.newInputStream(root))) {
                ZipEntry entry;
                while ((entry = zip.getNextEntry()) != null) {
                    String name = entry.getName();
                    if (name.startsWith(packagePath + "/") && name.endsWith(".class")) {
                        classNames.add(name.substring(0, name.length() - ".class".length()).replace('/', '.'));
                    }
                }
            }
        }
        ClassLoader loader = DelegatingStorageProvider.class.getClassLoader();
        List<Class<?>> classes = new ArrayList<>(classNames.size());
        for (String className : classNames) {
            classes.add(Class.forName(className, false, loader));
        }
        return classes;
    }

    public void testConcurrencyLimitedDecoratorAcquiresAndReleasesPermit() throws Exception {
        ConcurrencyLimiter limiter = new ConcurrencyLimiter("s3", new ExternalSourceSettings.BlobStoreConcurrency(1, false, false));
        AtomicInteger calls = new AtomicInteger();
        StorageProvider delegate = new StubProvider() {
            @Override
            public ListingPage listObjectsRangePage(
                StoragePath dir,
                String namePrefix,
                boolean recursive,
                String startAfter,
                @Nullable String endInclusive,
                int maxKeys,
                @Nullable String token
            ) throws IOException {
                calls.incrementAndGet();
                assertEquals(0, limiter.availablePermits());
                if (startAfter.equals("boom")) {
                    throw new IOException("boom");
                }
                return new ListingPage(List.of(), null);
            }
        };
        ConcurrencyLimitedStorageProvider wrapped = new ConcurrencyLimitedStorageProvider(delegate, limiter);
        assertNotNull(wrapped.listObjectsRangePage(DIR, "", true, "a", "z", 10, null));
        assertEquals(1, limiter.availablePermits());
        expectThrows(IOException.class, () -> wrapped.listObjectsRangePage(DIR, "", false, "boom", null, 10, null));
        assertEquals(1, limiter.availablePermits());
        assertEquals(2, calls.get());
    }

    public void testBudgetedDecoratorReservesAndRefundsNullResult() throws Exception {
        AtomicInteger calls = new AtomicInteger();
        StorageProvider delegate = new StubProvider() {
            @Override
            @Nullable
            public ListingPage listObjectsRangePage(
                StoragePath dir,
                String namePrefix,
                boolean recursive,
                String startAfter,
                @Nullable String endInclusive,
                int maxKeys,
                @Nullable String token
            ) {
                calls.incrementAndGet();
                return startAfter.equals("unsupported") ? null : new ListingPage(List.of(), null);
            }
        };
        AtomicInteger remainingRequests = new AtomicInteger(1);
        FileSplitProvider.WarmingGate gate = new FileSplitProvider.WarmingGate() {
            @Override
            public int maxFooterConcurrency(int defaultConcurrency) {
                return defaultConcurrency;
            }

            @Override
            public IoReservation tryReserveIo(int requestedRequests, long requestedBytes) {
                while (true) {
                    int prev = remainingRequests.get();
                    if (prev < requestedRequests) {
                        return null;
                    }
                    if (remainingRequests.compareAndSet(prev, prev - requestedRequests)) {
                        AtomicBoolean settled = new AtomicBoolean();
                        return (actualBytes, actualRequests) -> {
                            if (settled.compareAndSet(false, true)) {
                                long unused = Math.max(0L, requestedRequests - actualRequests);
                                if (unused > 0L) {
                                    remainingRequests.addAndGet((int) unused);
                                }
                            }
                        };
                    }
                }
            }

            @Override
            public void recordUnreservedIo(long actualBytes, long actualRequests) {}

            @Override
            public void onThrottled() {}
        };
        StorageProvider wrapped = BudgetedStorageProvider.wrap(delegate, gate);

        // Null return without I/O refunds the reservation so the next 1-request call succeeds.
        assertNull(wrapped.listObjectsRangePage(DIR, "", true, "unsupported", null, 10, null));
        assertNotNull(wrapped.listObjectsRangePage(DIR, "", false, "a", null, 10, null));
        // Budget of 1 request is now exhausted.
        expectThrows(TaskCancelledException.class, () -> wrapped.listObjectsRangePage(DIR, "", true, "b", null, 10, null));
        assertEquals(2, calls.get());
    }

    public void testRetryableDecoratorDoesNotRetryKeyRangeUnsupportedException() {
        AtomicInteger calls = new AtomicInteger();
        StorageProvider delegate = new StubProvider() {
            @Override
            public ListingPage listObjectsRangePage(
                StoragePath dir,
                String namePrefix,
                boolean recursive,
                String startAfter,
                @Nullable String endInclusive,
                int maxKeys,
                @Nullable String token
            ) throws IOException {
                calls.incrementAndGet();
                throw new KeyRangeUnsupportedException("ignored startAfter");
            }
        };
        RetryPolicy policy = new RetryPolicy(3, 1, 10);
        RetryableStorageProvider wrapped = new RetryableStorageProvider(delegate, policy);
        expectThrows(KeyRangeUnsupportedException.class, () -> wrapped.listObjectsRangePage(DIR, "", true, "a", "z", 10, null));
        assertEquals("KeyRangeUnsupportedException must not be retried", 1, calls.get());
    }

    private static boolean declaresMethod(Class<?> cls, String name, Class<?>... params) {
        try {
            return cls.getMethod(name, params).getDeclaringClass().equals(cls);
        } catch (NoSuchMethodException e) {
            return false;
        }
    }

    private abstract static class StubProvider implements StorageProvider {
        @Override
        public StorageObject newObject(StoragePath path) {
            throw new UnsupportedOperationException();
        }

        @Override
        public StorageObject newObject(StoragePath path, long length) {
            throw new UnsupportedOperationException();
        }

        @Override
        public StorageObject newObject(StoragePath path, long length, Instant lastModified) {
            throw new UnsupportedOperationException();
        }

        @Override
        public StorageIterator listObjects(StoragePath prefix, boolean recursive) {
            throw new UnsupportedOperationException();
        }

        @Override
        public StorageChildren listChildren(StoragePath prefix, int limit) {
            return null;
        }

        @Override
        public boolean exists(StoragePath path) {
            return false;
        }

        @Override
        public List<String> supportedSchemes() {
            return List.of("s3");
        }

        @Override
        public boolean supportsKeyRangeListing() {
            return true;
        }

        @Override
        public void close() {}
    }
}
