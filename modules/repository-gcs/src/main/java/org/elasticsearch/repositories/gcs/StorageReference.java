/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.repositories.gcs;

import org.elasticsearch.core.Releasable;

import java.io.Closeable;

/// Holds a reference to storage client implementation so that underlying connections are only closed after all ongoing requests
/// are finished.
/// See [RefCountedStorage].
public class StorageReference implements Closeable {
    private final MeteredStorage storage;
    private final Releasable reference;

    public StorageReference(MeteredStorage storage, Releasable reference) {
        this.storage = storage;
        this.reference = reference;
    }

    public MeteredStorage storage() {
        return storage;
    }

    @Override
    public void close() {
        reference.close();
    }
}
