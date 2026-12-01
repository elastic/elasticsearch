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

import java.util.Set;

/**
 * Dynamic field mappings generated while parsing a Document
 *
 * @param source       the serialized update
 * @param addedPaths   the full paths of fields added by the update
 * @param updatedPaths the full paths of fields changed by the update
 */
public record DynamicMappingUpdate(CompressedXContent source, Set<String> addedPaths, Set<String> updatedPaths) {

    /**
     * The update of the mappings of an index that has none, which creates them without adding to them.
     */
    public static final DynamicMappingUpdate EMPTY = new DynamicMappingUpdate(Mapping.emptyCompressed(), Set.of(), Set.of());

    public DynamicMappingUpdate {
        addedPaths = Set.copyOf(addedPaths);
        updatedPaths = Set.copyOf(updatedPaths);
    }

    /**
     * Pre-flight check to see if the update is still needed.
     * <p>
     * If multiple shards are applying dynamic updates concurrently, then fields added by one shard
     * may already have made it into the mappings before this update is sent to the master, making
     * the update unnecessary. This method checks the contents of the update against the latest
     * MappingLookup.
     *
     * @param lookup the current mappings of the index
     */
    public boolean isNoOpUpdate(MappingLookup lookup) {
        if (lookup == MappingLookup.EMPTY || updatedPaths.isEmpty() == false) {
            // the index has no mappings, or the mapping updates existing fields
            return false;
        }
        for (String path : addedPaths) {
            if (lookup.getMapper(path) == null && lookup.objectMappers().containsKey(path) == false && lookup.getFieldType(path) == null) {
                // a new path is not in the current set of mappings
                return false;
            }
        }
        return true;
    }
}
