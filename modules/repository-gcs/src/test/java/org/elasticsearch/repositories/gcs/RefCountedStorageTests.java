/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.repositories.gcs;

import com.google.api.client.http.HttpTransport;
import com.google.api.client.http.LowLevelHttpRequest;

import org.elasticsearch.test.ESTestCase;

import java.io.IOException;
import java.util.ArrayList;
import java.util.concurrent.atomic.AtomicBoolean;

public class RefCountedStorageTests extends ESTestCase {
    public void testCallsShutdownAndMarksClosed() {
        var shutdown = new AtomicBoolean(false);

        var httpTransport = new HttpTransport() {
            @Override
            protected LowLevelHttpRequest buildRequest(String method, String url) throws IOException {
                return null;
            }

            @Override
            public void shutdown() throws IOException {
                shutdown.set(true);
            }
        };
        var refCountedStorage = new RefCountedStorage(httpTransport, null);
        refCountedStorage.close();

        assertNull(refCountedStorage.getReference());
        assertTrue(shutdown.get());
    }

    public void testMultipleReferences() {
        var shutdown = new AtomicBoolean(false);

        var httpTransport = new HttpTransport() {
            @Override
            protected LowLevelHttpRequest buildRequest(String method, String url) throws IOException {
                return null;
            }

            @Override
            public void shutdown() throws IOException {
                shutdown.set(true);
            }
        };
        var refCountedStorage = new RefCountedStorage(httpTransport, null);

        int count = randomIntBetween(0, 100);
        for (int i = 0; i < count; i++) {
            try (var ref = refCountedStorage.getReference()) {
                // do some work
            }
        }

        refCountedStorage.close();
        assertTrue(shutdown.get());
    }

    public void testReferencesHeldAfterClose() {
        var shutdown = new AtomicBoolean(false);

        var httpTransport = new HttpTransport() {
            @Override
            protected LowLevelHttpRequest buildRequest(String method, String url) throws IOException {
                return null;
            }

            @Override
            public void shutdown() throws IOException {
                shutdown.set(true);
            }
        };
        var refCountedStorage = new RefCountedStorage(httpTransport, null);

        int count = randomIntBetween(1, 100);
        var refs = new ArrayList<StorageReference>();
        for (int i = 0; i < count; i++) {
            refs.add(refCountedStorage.getReference());
        }

        refCountedStorage.close();
        assertFalse(shutdown.get());

        for (int i = 0; i < count; i++) {
            refs.get(i).close();
        }
        assertTrue(shutdown.get());
    }
}
