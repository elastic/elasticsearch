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
import org.elasticsearch.index.mapper.MapperService.MergeReason;

import java.io.IOException;
import java.util.Set;

import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.empty;

public class DynamicMappingUpdateTests extends MapperServiceTestCase {

    private static final CompressedXContent SOURCE = Mapping.emptyCompressed();

    private static DynamicMappingUpdate update(Set<String> added, Set<String> updated) {
        return new DynamicMappingUpdate(SOURCE, added, updated);
    }

    public void testNoOpWhenEverythingAddedIsMapped() throws IOException {
        MapperService mapperService = createMapperService(mapping(b -> {
            b.startObject("a").startObject("properties").startObject("b").field("type", "keyword").endObject().endObject().endObject();
            b.startObject("c").field("type", "long").endObject();
        }));
        MappingLookup lookup = mapperService.mappingLookup();

        assertTrue(update(Set.of("c", "a", "a.b"), Set.of()).isNoOpUpdate(lookup));
        assertFalse(update(Set.of("c", "d"), Set.of()).isNoOpUpdate(lookup));
        assertFalse(update(Set.of("a.e"), Set.of()).isNoOpUpdate(lookup));
        assertFalse(update(Set.of("f.g"), Set.of()).isNoOpUpdate(lookup));
    }

    public void testNotNoOpWhenAMappedFieldIsUpdated() throws IOException {
        MapperService mapperService = createMapperService(mapping(b -> b.startObject("c").field("type", "long").endObject()));
        MappingLookup lookup = mapperService.mappingLookup();

        assertFalse(update(Set.of(), Set.of("c")).isNoOpUpdate(lookup));
        assertFalse(update(Set.of("c"), Set.of("c")).isNoOpUpdate(lookup));
    }

    public void testRuntimeFields() throws IOException {
        MapperService mapperService = createMapperService(runtimeMapping(b -> b.startObject("r").field("type", "keyword").endObject()));
        MappingLookup lookup = mapperService.mappingLookup();

        assertTrue(update(Set.of("r"), Set.of()).isNoOpUpdate(lookup));
        assertFalse(update(Set.of("s"), Set.of()).isNoOpUpdate(lookup));
    }

    public void testUpdateWithNothingToAddIsNoOpOnceThereAreMappings() throws IOException {
        MappingLookup lookup = createMapperService(mapping(b -> {})).mappingLookup();

        assertTrue(DynamicMappingUpdate.EMPTY.isNoOpUpdate(lookup));
    }

    public void testNeverNoOpWithoutMappings() {
        assertFalse(DynamicMappingUpdate.EMPTY.isNoOpUpdate(MappingLookup.EMPTY));
        assertFalse(update(Set.of("a"), Set.of()).isNoOpUpdate(MappingLookup.EMPTY));
    }

    public void testUpdateOfParsedDocument() throws IOException {
        MapperService mapperService = createMapperService(mapping(b -> {
            b.startObject("obj")
                .startObject("properties")
                .startObject("known")
                .field("type", "keyword")
                .endObject()
                .endObject()
                .endObject();
            b.startObject("ck").field("type", "keyword").endObject();
        }));
        ParsedDocument doc = mapperService.documentMapper().parse(source(b -> {
            b.startObject("obj").field("known", "x").field("fresh", "y").endObject();
            b.field("other", 1);
        }));
        DynamicMappingUpdate update = doc.dynamicMappingUpdate();

        assertNotNull(update);
        assertThat(update.addedPaths(), containsInAnyOrder("obj.fresh", "other"));
        assertThat(update.updatedPaths(), empty());
        assertFalse(update.isNoOpUpdate(mapperService.mappingLookup()));

        merge(mapperService, MergeReason.MAPPING_AUTO_UPDATE, update.source().string());
        assertTrue(update.isNoOpUpdate(mapperService.mappingLookup()));
    }

    public void testNoUpdateWhenTheDocumentIsMapped() throws IOException {
        MapperService mapperService = createMapperService(mapping(b -> b.startObject("c").field("type", "long").endObject()));

        assertNull(mapperService.documentMapper().parse(source(b -> b.field("c", 1))).dynamicMappingUpdate());
    }
}
