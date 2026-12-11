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

/** Builds the {@link SearchLookup} for index-time scripts, shared by the row and batch paths so scripts see the same fields on both. */
final class IndexTimeScripts {

    private IndexTimeScripts() {}

    /**
     * Resolves fields against the mapping without runtime fields; field data needs no cache or breaker since the document is not
     * indexed yet.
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
