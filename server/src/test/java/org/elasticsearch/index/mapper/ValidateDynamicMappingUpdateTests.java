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

import java.io.IOException;

public class ValidateDynamicMappingUpdateTests extends MapperServiceTestCase {

    private static final CompressedXContent NEW_FIELD = compressed("""
        {"_doc":{"properties":{"fresh":{"type":"keyword"}}}}
        """);
    private static final CompressedXContent MAPPED_FIELD_AGAIN = compressed("""
        {"_doc":{"properties":{"c":{"type":"long"}}}}
        """);
    private static final CompressedXContent CONFLICT = compressed("""
        {"_doc":{"properties":{"c":{"type":"long","index":false}}}}
        """);

    private static CompressedXContent compressed(String source) {
        try {
            return new CompressedXContent(source);
        } catch (IOException e) {
            throw new AssertionError(e);
        }
    }

    private MapperService mapperService() throws IOException {
        return createMapperService(mapping(b -> b.startObject("c").field("type", "long").endObject()));
    }

    public void testNotValidatedInFullByDefault() throws IOException {
        MapperService mapperService = mapperService();

        assertFalse(mapperService.isStrictDynamicUpdateValidation());
        // not merged, so a conflict is not found, and nothing is known about whether the update changes the mappings
        assertFalse(mapperService.validateDynamicMappingUpdate(mapperService.documentMapper(), CONFLICT));
        assertFalse(mapperService.validateDynamicMappingUpdate(mapperService.documentMapper(), MAPPED_FIELD_AGAIN));
        assertFalse(mapperService.validateDynamicMappingUpdate(mapperService.documentMapper(), NEW_FIELD));
    }

    public void testValidatedInFullAfterARejection() throws IOException {
        MapperService mapperService = mapperService();

        mapperService.onDynamicMappingUpdateRejected();

        assertTrue(mapperService.isStrictDynamicUpdateValidation());
        expectThrows(
            IllegalArgumentException.class,
            () -> mapperService.validateDynamicMappingUpdate(mapperService.documentMapper(), CONFLICT)
        );
        assertTrue(mapperService.validateDynamicMappingUpdate(mapperService.documentMapper(), MAPPED_FIELD_AGAIN));
        assertFalse(mapperService.validateDynamicMappingUpdate(mapperService.documentMapper(), NEW_FIELD));
    }

    public void testValidationDoesNotChangeTheMappings() throws IOException {
        MapperService mapperService = mapperService();
        MappingLookup before = mapperService.mappingLookup();
        mapperService.onDynamicMappingUpdateRejected();

        assertFalse(mapperService.validateDynamicMappingUpdate(mapperService.documentMapper(), NEW_FIELD));

        assertSame(before, mapperService.mappingLookup());
        assertNull(mapperService.fieldType("fresh"));
    }

    public void testNotValidatedInFullOnceAnUpdateHasBeenAccepted() throws IOException {
        MapperService mapperService = mapperService();
        mapperService.onDynamicMappingUpdateRejected();

        mapperService.onDynamicMappingUpdateAccepted();

        assertFalse(mapperService.isStrictDynamicUpdateValidation());
        assertFalse(mapperService.validateDynamicMappingUpdate(mapperService.documentMapper(), CONFLICT));
    }
}
