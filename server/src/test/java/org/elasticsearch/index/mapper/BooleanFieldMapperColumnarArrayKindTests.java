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
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.MockPageCacheRecycler;
import org.elasticsearch.escf.EscfArrayColumns;
import org.elasticsearch.escf.EscfBatch;
import org.elasticsearch.escf.EscfColumn;
import org.elasticsearch.escf.EscfColumnKind;
import org.elasticsearch.escf.EscfEncoder;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.engine.EngineTestCase;
import org.elasticsearch.sourcebatch.MappedColumns;
import org.elasticsearch.transport.BytesRefRecycler;
import org.elasticsearch.xcontent.XContentType;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

import static org.elasticsearch.sourcebatch.SliceTestUtils.slice;

/** Checks typed arrays and older batches with inline boolean values against row indexing. */
public class BooleanFieldMapperColumnarArrayKindTests extends MapperServiceTestCase {

    private static final String FIELD = "f";

    public void testArrayColumnMatchesRowPath() throws IOException {
        checkArrayColumn(
            new String[] { "{\"f\":[\"true\",\"false\",\"true\"]}", "{}", "{\"f\":[\"false\",\"false\"]}" },
            EscfColumnKind.STRING
        );
    }

    public void testBooleanArraySliceMatchesRowPath() throws IOException {
        String[] sources = { "{\"f\":[true,false,true]}", "{}", "{\"f\":[false,false]}", "{\"f\":[]}" };
        checkArrayColumn(sources, EscfColumnKind.BOOL);
        checkArrayColumn(sources, EscfColumnKind.UNION);
        // A slice containing only false values has no value bitset.
        checkArrayColumn(new String[] { "{\"f\":[false,false]}", "{}", "{\"f\":[false]}" }, EscfColumnKind.BOOL);
    }

    private void checkArrayColumn(String[] sources, byte expectedKind) throws IOException {
        final MapperService mapperService = createMapperService(
            Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build(),
            mapping(b -> b.startObject(FIELD).field("type", "boolean").field("index", true).endObject())
        );
        final IndexRequest[] requests = new IndexRequest[sources.length];
        for (int i = 0; i < sources.length; i++) {
            requests[i] = new IndexRequest("test-index").id("d" + i).source(sources[i], XContentType.JSON);
        }
        final BytesRefRecycler recycler = new BytesRefRecycler(new MockPageCacheRecycler(Settings.EMPTY));
        try (
            EscfEncoder encoder = new EscfEncoder(
                recycler,
                randomBoolean(),
                Set.of(),
                new EscfArrayColumns(false, expectedKind == EscfColumnKind.BOOL)
            );
            BatchMappingContext ctx = new BatchMappingContext(
                EngineTestCase.initFromRequests(requests),
                mapperService.mappingLookup(),
                mapperService.getIndexSettings(),
                recycler
            )
        ) {
            // Exercise the element offset of a slice whose first value is not at bit zero.
            String prefix = expectedKind == EscfColumnKind.STRING ? "{\"f\":[\"true\"]}" : "{\"f\":[true]}";
            encoder.addDocument(new BytesArray(prefix), XContentType.JSON, 0);
            for (String json : sources) {
                encoder.addDocument(new BytesArray(json), XContentType.JSON, 0);
            }
            try (EscfBatch batch = encoder.buildPartition(0); EscfBatch slice = (EscfBatch) slice(batch, 1, batch.docCount())) {
                final EscfColumn column = slice.column(0);
                assertEquals(expectedKind == EscfColumnKind.UNION ? EscfColumnKind.UNION : EscfColumnKind.ARRAY, column.kind());
                assertEquals(expectedKind, column.leafValueKind());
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
