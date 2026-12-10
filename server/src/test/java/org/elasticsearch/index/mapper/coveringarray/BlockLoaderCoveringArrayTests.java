/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.mapper.coveringarray;

import com.carrotsearch.randomizedtesting.RandomizedContext;
import com.carrotsearch.randomizedtesting.annotations.ParametersFactory;
import com.carrotsearch.randomizedtesting.annotations.TestMethodProviders;

import org.apache.lucene.document.InetAddressPoint;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.network.InetAddresses;
import org.elasticsearch.index.fieldvisitor.StoredFieldLoader;
import org.elasticsearch.index.mapper.BlockLoader;
import org.elasticsearch.index.mapper.BlockLoaderStoredFieldsFromLeafLoader;
import org.elasticsearch.index.mapper.DateFieldMapper;
import org.elasticsearch.index.mapper.DummyBlockLoaderContext;
import org.elasticsearch.index.mapper.MappedFieldType;
import org.elasticsearch.index.mapper.MapperService;
import org.elasticsearch.index.mapper.MapperServiceTestCase;
import org.elasticsearch.index.mapper.SourceFieldMetrics;
import org.elasticsearch.index.mapper.SourceLoader;
import org.elasticsearch.index.mapper.TestBlock;
import org.elasticsearch.index.mapper.coveringarray.CoveringArrayDocuments.Input;
import org.elasticsearch.index.mapper.coveringarray.CoveringArrayDocuments.Outcome;
import org.elasticsearch.search.fetch.StoredFieldsSpec;
import org.elasticsearch.test.coveringarray.CoveringArray.Row;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

import static org.elasticsearch.index.mapper.coveringarray.CoveringArrayField.FIELD;
import static org.elasticsearch.index.mapper.coveringarray.CoveringArrayField.flatten;
import static org.hamcrest.Matchers.equalTo;

/**
 * The block loader oracle: for both reader kinds (column at a time and row stride) and every extract preference, the block loaded for
 * every indexed document must hold its parsed values in document order, with nulls, malformed and ignored values removed. The documents
 * are written to a real index through {@link CoveringArrayIndex#write}.
 */
@TestMethodProviders(CoveringArrayTestMethods.class)
public class BlockLoaderCoveringArrayTests extends MapperServiceTestCase {

    @ParametersFactory(argumentFormatting = "%s")
    public static Iterable<Object[]> rows() {
        return CoveringArrayParameters.rows();
    }

    private final Row row;
    private final CoveringArrayField field;
    private final String type;
    private final CoveringArrayIndex index;
    private final CoveringArrayDocuments documents;

    public BlockLoaderCoveringArrayTests(Row row) {
        this.row = row;
        this.field = new CoveringArrayField(row);
        this.type = field.type();
        this.index = new CoveringArrayIndex(field);
        this.documents = new CoveringArrayDocuments(field);
    }

    public void testBlockLoader() throws Exception {
        // the runner seeds a test from its method name alone, so without this every row would draw the same values
        RandomizedContext.current().runWithPrivateRandomness(randomLong() ^ row.toString().hashCode(), () -> {
            MapperService mapperService = createMapperService(index.settings(), index.mapping());
            assertWarnings(index.warnings());
            index.write(mapperService, documents, this::check);
            return null;
        });
    }

    /** Loads the field of every indexed document with each reader kind and extract preference, and compares it with the predicted block. */
    private void check(DirectoryReader reader, List<Input> docs, MapperService mapperService) throws IOException {
        LeafReaderContext ctx = reader.leaves().get(0);
        // every preference but the spatial ones, which only geo types read
        for (MappedFieldType.FieldExtractPreference preference : List.of(
            MappedFieldType.FieldExtractPreference.NONE,
            MappedFieldType.FieldExtractPreference.DOC_VALUES,
            MappedFieldType.FieldExtractPreference.STORED
        )) {
            BlockLoader loader = mapperService.fieldType(field.path())
                .blockLoader(new DummyBlockLoaderContext.MapperServiceBlockLoaderContext(mapperService) {
                    @Override
                    public MappedFieldType.FieldExtractPreference fieldExtractPreference() {
                        return preference;
                    }
                });
            NoopCircuitBreaker breaker = new NoopCircuitBreaker("test");
            int[] ids = new int[docs.size()];
            for (int i = 0; i < ids.length; i++) {
                ids[i] = i;
            }
            var columnSource = loader.columnAtATimeReader(ctx);
            if (columnSource != null) {
                try (BlockLoader.ColumnAtATimeReader columnReader = columnSource.apply(breaker)) {
                    TestBlock block = (TestBlock) columnReader.read(TestBlock.factory(), TestBlock.docs(ids), 0, false);
                    assertThat("column-at-a-time preference=" + preference + " block size", block.size(), equalTo(docs.size()));
                    for (int i = 0; i < docs.size(); i++) {
                        assertBlock("column-at-a-time", preference, docs.get(i), block.get(i));
                    }
                }
            }
            StoredFieldsSpec spec = loader.rowStrideStoredFieldSpec();
            SourceLoader.Leaf leafSource = null;
            if (spec.requiresSource()) {
                var sourceLoader = mapperService.mappingLookup().newSourceLoader(null, SourceFieldMetrics.NOOP, null);
                leafSource = sourceLoader.leaf(ctx, null);
                spec = spec.merge(new StoredFieldsSpec(true, spec.requiresMetadata(), sourceLoader.requiredStoredFields()));
            }
            var storedFields = new BlockLoaderStoredFieldsFromLeafLoader(StoredFieldLoader.fromSpec(spec).getLoader(ctx, null), leafSource);
            try (BlockLoader.RowStrideReader rowReader = loader.rowStrideReader(breaker, ctx)) {
                // a loader may leave out one reader kind but not both (BlockLoader#columnAtATimeReader); with neither, nothing was checked
                assertTrue("preference=" + preference + " gave no reader of either kind", columnSource != null || rowReader != null);
                for (int i = 0; rowReader != null && i < docs.size(); i++) {
                    storedFields.advanceTo(i);
                    BlockLoader.Builder builder = loader.builder(TestBlock.factory(), 1);
                    rowReader.read(i, storedFields, builder);
                    TestBlock block = (TestBlock) builder.build();
                    assertBlock("row-stride", preference, docs.get(i), block.get(0));
                }
            }
        }
    }

    private void assertBlock(String readerKind, MappedFieldType.FieldExtractPreference preference, Input input, Object actual) {
        assertThat(
            readerKind + " preference=" + preference + " shape [" + input.shape() + "] input " + input.source(),
            actual,
            equalTo(expectedBlock(input))
        );
    }

    /** Values in document order with nulls, malformed and ignored values dropped, folded to a scalar or null like a block position. */
    private Object expectedBlock(Input input) {
        if (input.shape().equals("malformed") || input.source().containsKey(FIELD) == false) {
            return null;
        }
        Object value = input.source().get(FIELD);
        List<Object> flat = new ArrayList<>();
        if (value instanceof List<?> list) {
            flatten(list, flat);
        } else {
            flat.add(value);
        }
        if (input.outcome() == Outcome.FIELD_IGNORED && field.multiValueAllowed() == false && flat.size() > 1) {
            // the values after the first go to the failure column. A null that broke the nullability rule needs nothing here: such a
            // field has no null_value, so blockScalar drops it
            flat = flat.subList(0, 1);
        }
        List<Object> out = new ArrayList<>();
        for (Object o : flat) {
            Object b = blockScalar(o);
            if (b != null) {
                out.add(b);
            }
        }
        if (out.isEmpty()) {
            return null;
        }
        return out.size() == 1 ? out.get(0) : out;
    }

    private Object blockScalar(Object value) {
        Object c = field.canonical(value);
        if (c == null) {
            return null;
        }
        return switch (type) {
            case "keyword", "text" -> new BytesRef((String) c);
            case "long", "integer", "short", "byte", "double", "float", "half_float", "boolean" -> c;
            case "date" -> DateFieldMapper.DEFAULT_DATE_TIME_FORMATTER.parseMillis((String) c);
            case "date_nanos" -> DateFieldMapper.DEFAULT_DATE_TIME_NANOS_FORMATTER.parseNanos((String) c);
            case "ip" -> new BytesRef(InetAddressPoint.encode(InetAddresses.forString((String) c)));
            default -> throw new AssertionError(type);
        };
    }
}
