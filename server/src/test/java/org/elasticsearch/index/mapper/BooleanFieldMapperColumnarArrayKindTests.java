/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.mapper;

import org.apache.lucene.index.IndexableField;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.MockPageCacheRecycler;
import org.elasticsearch.escf.EscfColumn;
import org.elasticsearch.escf.EscfColumnBuilder;
import org.elasticsearch.escf.EscfColumnData;
import org.elasticsearch.escf.EscfColumnKind;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.engine.EngineTestCase;
import org.elasticsearch.sourcebatch.MappedColumns;
import org.elasticsearch.transport.BytesRefRecycler;
import org.elasticsearch.xcontent.XContentType;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

/**
 * Maps a boolean field from a native {@code ARRAY} column, which the ingest batch builder produces but the JSON encoders used by
 * {@link BooleanFieldMapperColumnarCompatibilityTests} never do, and compares the result with the row path.
 */
public class BooleanFieldMapperColumnarArrayKindTests extends MapperServiceTestCase {

    private static final String FIELD = "f";

    public void testArrayColumnMatchesRowPath() throws IOException {
        final MapperService mapperService = createMapperService(
            Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build(),
            mapping(b -> b.startObject(FIELD).field("type", "boolean").field("index", true).endObject())
        );
        final String[] sources = { "{\"f\":[\"true\",\"false\",\"true\"]}", "{}", "{\"f\":[\"false\",\"false\"]}" };
        final IndexRequest[] requests = new IndexRequest[sources.length];
        for (int i = 0; i < sources.length; i++) {
            requests[i] = new IndexRequest("test-index").id("d" + i).source(sources[i], XContentType.JSON);
        }
        final BytesRefRecycler recycler = new BytesRefRecycler(new MockPageCacheRecycler(Settings.EMPTY));
        try (
            EscfColumnBuilder builder = new EscfColumnBuilder(EscfColumnBuilder.CollisionPolicy.MERGE, recycler);
            BatchMappingContext ctx = new BatchMappingContext(
                EngineTestCase.initFromRequests(requests),
                mapperService.mappingLookup(),
                mapperService.getIndexSettings(),
                recycler
            )
        ) {
            builder.lockScalar(EscfColumnKind.STRING);
            for (String value : new String[] { "true", "false", "true" }) {
                builder.setString(0, new org.apache.lucene.util.BytesRef(value));
            }
            for (String value : new String[] { "false", "false" }) {
                builder.setString(2, new org.apache.lucene.util.BytesRef(value));
            }
            try (EscfColumnData data = builder.finish(sources.length)) {
                final EscfColumn column = EscfColumn.from(data);
                assertEquals(EscfColumnKind.ARRAY, column.kind());
                ((FieldMapper) mapperService.mappingLookup().getMapper(FIELD)).mapColumnBatch(ctx, column);

                final MappedColumns.RowCursor cursor = ctx.rowCursor(c -> true);
                for (int i = 0; i < sources.length; i++) {
                    cursor.advance();
                    final List<String> actual = describe(cursor.fields());
                    final List<String> expected = describe(mapperService.documentMapper().parse(source(sources[i])).rootDoc().getFields());
                    assertEquals("doc [" + i + "]", expected, actual);
                }
            }
        }
    }

    /** The field's own and offsets fields, as comparable strings in a stable order. */
    private static List<String> describe(Iterable<? extends IndexableField> fields) {
        final List<String> described = new ArrayList<>();
        for (IndexableField field : fields) {
            if (field.name().startsWith(FIELD)) {
                final Object value = field.numericValue() != null ? field.numericValue()
                    : field.binaryValue() != null ? field.binaryValue()
                    : field.stringValue();
                described.add(field.name() + "|" + field.fieldType().docValuesType() + "|" + value);
            }
        }
        described.sort(null);
        return described;
    }
}
