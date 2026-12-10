/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.mapper;

import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.fielddata.FieldDataContext;
import org.elasticsearch.index.fielddata.IndexFieldDataCache;
import org.elasticsearch.indices.breaker.NoneCircuitBreakerService;
import org.elasticsearch.search.lookup.LeafFieldLookupProvider;
import org.elasticsearch.search.lookup.SearchLookup;
import org.elasticsearch.search.lookup.SourceProvider;

/**
 * The {@link SearchLookup} that index-time scripts read their document through, shared by the row path
 * ({@link DocumentParser}) and the batch path ({@code BatchIndexTimeScripts}) so that a script sees the same fields on both.
 */
final class IndexTimeScripts {

    private IndexTimeScripts() {}

    /**
     * Fields resolve against the mapping without its runtime fields, field data is built without a cache or a circuit breaker
     * because the reader it reads is a document that is not indexed yet, and stored fields come from that reader.
     *
     * @param sourceProvider gives {@code _source} of the document that is being indexed
     */
    static SearchLookup searchLookup(MappingLookup mappingLookup, IndexSettings indexSettings, SourceProvider sourceProvider) {
        return new SearchLookup(
            mappingLookup.indexTimeLookup()::get,
            fieldName -> mappingLookup.getMapper(fieldName) == null,
            (ft, lookup, fto) -> ft.fielddataBuilder(
                new FieldDataContext(
                    indexSettings.getIndex().getName(),
                    indexSettings,
                    lookup,
                    mappingLookup::sourcePaths,
                    () -> false,
                    fto
                )
            ).build(new IndexFieldDataCache.None(), new NoneCircuitBreakerService()),
            sourceProvider,
            LeafFieldLookupProvider.fromStoredFields()
        );
    }
}
