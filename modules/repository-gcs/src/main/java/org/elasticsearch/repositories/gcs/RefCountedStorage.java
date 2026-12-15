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

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.elasticsearch.core.AbstractRefCounted;
import org.elasticsearch.core.Releasable;

import java.io.IOException;

/// Wrapper that implements ref counting for the http transport used to access GCP.
/// This is needed because the HTTP transport holds resources like a thread pool and thread pool
/// management thread(s) that need to be properly closed once there are no ongoing operations.
public class RefCountedStorage implements Releasable {
    private static final Logger logger = LogManager.getLogger(RefCountedStorage.class);

    private final MeteredStorage storage;
    private final AbstractRefCounted refCounted;

    public RefCountedStorage(HttpTransport storageHttpTransport, MeteredStorage storage) {
        this.storage = storage;
        this.refCounted = new AbstractRefCounted() {
            @Override
            protected void closeInternal() {
                try {
                    storageHttpTransport.shutdown();
                } catch (IOException e) {
                    // Not much we can do about this.
                    logger.warn("Exception while closing GCP http transport.", e);
                }
            }
        };
    }

    public StorageReference getReference() {
        if (refCounted.tryIncRef()) {
            return new StorageReference(storage, refCounted::decRef);
        } else {
            // Closed before we could grab a reference, need to use a different client.
            return null;
        }
    }

    @Override
    public void close() {
        refCounted.decRef();
    }
}
