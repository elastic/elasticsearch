/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.search.collapse;

import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Sort;
import org.apache.lucene.search.SortField;
import org.elasticsearch.common.lucene.search.Queries;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.CheckedConsumer;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.mapper.MapperService;
import org.elasticsearch.index.mapper.MapperServiceTestCase;
import org.elasticsearch.index.mapper.NumberFieldMapper;
import org.elasticsearch.index.mapper.NumberFieldMapper.NumberFieldType;
import org.elasticsearch.index.mapper.ParsedDocument;
import org.elasticsearch.lucene.grouping.SinglePassGroupingCollector;
import org.elasticsearch.lucene.grouping.TopFieldGroups;
import org.elasticsearch.xcontent.XContentBuilder;
import org.junit.Before;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.hamcrest.Matchers.containsInAnyOrder;

/**
 * Collapse on a {@code long} field the ColumNAR codec stores as binary doc values, driven through
 * {@link CollapseBuilder#build} so the reader is the one the mapping selects.
 */
public class CollapseColumnarLongTests extends MapperServiceTestCase {

    private static final String FIELD = "field";

    @Before
    public void assumeBinaryNumericDocValues() {
        assumeTrue("behind a feature flag", IndexSettings.BINARY_NUMERIC_DOC_VALUES_FEATURE_FLAG.isEnabled());
    }

    public void testGroupsRepeatedValuesAcrossDocumentsAndSegments() throws IOException {
        TopFieldGroups groups = collapse(List.of(value(512), value(1024), value(512), value(2048), value(1024)));

        assertThat(List.of(groups.groupValues), containsInAnyOrder(512L, 1024L, 2048L));
    }

    public void testDocumentsWithoutAValueGroupOnNull() throws IOException {
        TopFieldGroups groups = collapse(List.of(value(512), noValue(), value(512), noValue()));

        assertThat(Arrays.asList(groups.groupValues), containsInAnyOrder(512L, null));
    }

    public void testRejectsTwoValues() throws IOException {
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> collapse(List.of(b -> b.array(FIELD, 1L, 2L))));
        assertEquals("failed to extract doc:0, the grouping field must be single valued", e.getMessage());
    }

    private static CheckedConsumer<XContentBuilder, IOException> value(long value) {
        return b -> b.field(FIELD, value);
    }

    private static CheckedConsumer<XContentBuilder, IOException> noValue() {
        return b -> {};
    }

    private TopFieldGroups collapse(List<CheckedConsumer<XContentBuilder, IOException>> docs) throws IOException {
        Settings settings = Settings.builder()
            .put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName())
            .put(IndexSettings.BINARY_NUMERIC_DOC_VALUES_ENABLED_SETTING.getKey(), true)
            .build();
        MapperService mapperService = createMapperService(settings, mapping(b -> b.startObject(FIELD).field("type", "long").endObject()));
        assertEquals(NumberFieldMapper.DocValuesDiskFormat.BINARY, ((NumberFieldType) mapperService.fieldType(FIELD)).diskFormat());
        List<TopFieldGroups> result = new ArrayList<>();
        withLuceneIndex(mapperService, iw -> {
            for (CheckedConsumer<XContentBuilder, IOException> doc : docs) {
                ParsedDocument parsed = mapperService.documentMapper().parse(source(doc));
                iw.addDocument(parsed.rootDoc());
                // Occasionally commit so the groups span several segments.
                if (rarely()) {
                    iw.commit();
                }
            }
        }, reader -> {
            IndexSearcher searcher = newSearcher(reader, true, true, false);
            SinglePassGroupingCollector<?> collector = new CollapseBuilder(FIELD).build(
                createSearchExecutionContext(mapperService, searcher)
            ).createTopDocs(new Sort(SortField.FIELD_DOC), 10, null);
            searcher.search(Queries.ALL_DOCS_INSTANCE, singleThreadedCollectorManager(collector));
            result.add(collector.getTopGroups(0));
        });
        return result.get(0);
    }
}
