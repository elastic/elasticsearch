/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.mapper;

import org.elasticsearch.index.mapper.MapperService.MergeReason;

import java.io.IOException;

public class DynamicMappingUpdateTests extends MapperServiceTestCase {

    private DynamicMappingUpdate parseUpdate(MapperService mapperService, String field) throws IOException {
        DynamicMappingUpdate update = mapperService.documentMapper().parse(source(b -> b.field(field, "value"))).dynamicMappingUpdate();
        assertNotNull(update);
        return update;
    }

    public void testUpdateIsRecordedAgainstTheMappingsItWasParsedWith() throws IOException {
        MapperService mapperService = createMapperService(mapping(b -> b.startObject("c").field("type", "long").endObject()));

        DynamicMappingUpdate update = parseUpdate(mapperService, "fresh");

        assertSame(mapperService.mappingLookup().cacheKey(), update.currentMappings());
    }

    public void testUpdateIsNeededWhileTheMappingsAreUnchanged() throws IOException {
        MapperService mapperService = createMapperService(mapping(b -> b.startObject("c").field("type", "long").endObject()));

        assertFalse(parseUpdate(mapperService, "fresh").isStaleUpdate(mapperService.mappingLookup()));
    }

    public void testUpdateIsStaleOnceTheMappingsHaveChanged() throws IOException {
        MapperService mapperService = createMapperService(mapping(b -> b.startObject("c").field("type", "long").endObject()));
        DynamicMappingUpdate update = parseUpdate(mapperService, "fresh");

        merge(mapperService, MergeReason.MAPPING_AUTO_UPDATE, update.source().string());

        assertTrue(update.isStaleUpdate(mapperService.mappingLookup()));
    }

    public void testUpdateIsStaleWhenTheMappingsChangedForAnotherField() throws IOException {
        MapperService mapperService = createMapperService(mapping(b -> b.startObject("c").field("type", "long").endObject()));
        DynamicMappingUpdate update = parseUpdate(mapperService, "fresh");

        merge(mapperService, MergeReason.MAPPING_AUTO_UPDATE, "{\"_doc\":{\"properties\":{\"other\":{\"type\":\"keyword\"}}}}");

        // the document is parsed again, which makes the update again if it is still needed
        assertTrue(update.isStaleUpdate(mapperService.mappingLookup()));
        assertFalse(parseUpdate(mapperService, "fresh").isStaleUpdate(mapperService.mappingLookup()));
    }

    public void testEmptyUpdateIsNeededUntilThereAreMappings() throws IOException {
        assertFalse(DynamicMappingUpdate.INITIAL.isStaleUpdate(MappingLookup.EMPTY));

        MapperService mapperService = createMapperService(mapping(b -> {}));
        assertTrue(DynamicMappingUpdate.INITIAL.isStaleUpdate(mapperService.mappingLookup()));
    }

    public void testUpdateParsedAgainstNoMappingsIsNeededWhileThereAreNone() throws IOException {
        MapperService mapperService = createMapperService(mapping(b -> {}));
        // an index with no mappings is parsed against a new empty mapper, never against MappingLookup.EMPTY
        DynamicMappingUpdate update = DocumentMapper.createEmpty(mapperService)
            .parse(source(b -> b.field("fresh", "value")))
            .dynamicMappingUpdate();

        assertNotNull(update);
        assertNotSame(MappingLookup.EMPTY.cacheKey(), update.currentMappings());
        assertFalse(update.isStaleUpdate(MappingLookup.EMPTY));
        assertTrue(update.isStaleUpdate(mapperService.mappingLookup()));
    }

    public void testNoUpdateWhenTheDocumentIsMapped() throws IOException {
        MapperService mapperService = createMapperService(mapping(b -> b.startObject("c").field("type", "long").endObject()));

        assertNull(mapperService.documentMapper().parse(source(b -> b.field("c", 1))).dynamicMappingUpdate());
    }
}
