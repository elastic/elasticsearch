/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.spi;

import java.util.function.Function;

/** A manifest reader that needs additional objects from the same configured storage provider during execution. */
public interface RelatedFileReader extends FormatReader {
    /** Binds the query-scoped resolver. Readers must resolve only validated paths underneath the same dataset. */
    FormatReader withRelatedObjects(Function<StoragePath, StorageObject> resolver);
}
