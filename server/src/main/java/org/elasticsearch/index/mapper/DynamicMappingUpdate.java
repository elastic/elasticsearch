/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.mapper;

import org.elasticsearch.common.compress.CompressedXContent;

/**
 * Dynamic field mappings generated while parsing a Document
 *
 * @param source            the serialized update
 * @param currentMappings   the key of the mappings used during parsing
 */
public record DynamicMappingUpdate(CompressedXContent source, MappingLookup.CacheKey currentMappings) {

    /**
     * Mappings used when an empty document is added to an index with no existing Mappings
     */
    public static final DynamicMappingUpdate INITIAL = new DynamicMappingUpdate(Mapping.emptyCompressed(), MappingLookup.EMPTY.cacheKey());

    /**
     * Pre-flight check to see if the update is still needed.
     * <p>
     * If multiple shards are applying dynamic updates concurrently, then fields added by one
     * shard may already have made it into the mappings before this update is sent to the master,
     * making the update unnecessary. This checks to see if the mappings available to this shard
     * have been changed since the document was parsed. If they have not, then the update is
     * still necessary. If they have, then the document should be re-parsed.
     *
     * @param lookup the latest mappings of the index
     */
    public boolean isStaleUpdate(MappingLookup lookup) {
        return lookup != MappingLookup.EMPTY && lookup.cacheKey() != currentMappings;
    }
}
