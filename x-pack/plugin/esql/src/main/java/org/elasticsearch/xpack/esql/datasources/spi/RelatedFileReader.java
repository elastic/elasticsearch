/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.spi;

import java.io.IOException;

/** A manifest reader that needs additional objects from the same configured storage provider during execution. */
public interface RelatedFileReader extends FormatReader {

    /** Opens a validated object underneath the dataset resource, optionally seeded with a manifest-declared size. */
    @FunctionalInterface
    interface ObjectResolver {
        /** Opens {@code path}; pass {@code knownLength >= 0} to avoid a metadata probe when the manifest declares it. */
        StorageObject open(StoragePath path, long knownLength) throws IOException;

        default StorageObject open(StoragePath path) throws IOException {
            return open(path, StorageObject.READ_TO_END);
        }
    }

    /** Binds the query-scoped resolver. Readers must resolve only validated paths underneath the same dataset. */
    FormatReader withRelatedObjects(ObjectResolver resolver);
}
