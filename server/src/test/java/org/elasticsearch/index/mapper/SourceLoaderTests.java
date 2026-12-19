/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.mapper;

import org.apache.lucene.index.LeafReaderContext;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.util.PageCacheRecycler;
import org.elasticsearch.index.fieldvisitor.LeafStoredFieldLoader;
import org.elasticsearch.index.fieldvisitor.StoredFieldLoader;
import org.elasticsearch.search.lookup.SourceProvider;
import org.elasticsearch.xcontent.XContentBuilder;

import java.io.IOException;
import java.util.concurrent.atomic.AtomicInteger;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;

public class SourceLoaderTests extends MapperServiceTestCase {
    public void testNonSynthetic() throws IOException {
        DocumentMapper mapper = createDocumentMapper(mapping(b -> {
            b.startObject("o").field("type", "object").endObject();
            b.startObject("kwd").field("type", "keyword").endObject();
        }));
        assertFalse(mapper.mappers().newSourceLoader(null, SourceFieldMetrics.NOOP, null).reordersFieldValues());
    }

    public void testEmptyObject() throws IOException {
        DocumentMapper mapper = createSytheticSourceMapperService(mapping(b -> {
            b.startObject("o").field("type", "object").endObject();
            b.startObject("kwd").field("type", "keyword").endObject();
        })).documentMapper();
        assertTrue(mapper.mappers().newSourceLoader(null, SourceFieldMetrics.NOOP, null).reordersFieldValues());
        assertThat(syntheticSource(mapper, b -> b.field("kwd", "foo")), equalTo("""
            {"kwd":"foo"}"""));
    }

    public void testDotsInFieldName() throws IOException {
        DocumentMapper mapper = createSytheticSourceMapperService(
            mapping(b -> b.startObject("foo.bar.baz").field("type", "keyword").endObject())
        ).documentMapper();
        assertThat(syntheticSource(mapper, b -> b.field("foo.bar.baz", "aaa")), equalTo("""
            {"foo":{"bar":{"baz":"aaa"}}}"""));
    }

    public void testNoSubobjectsIntermediateObject() throws IOException {
        DocumentMapper mapper = createSytheticSourceMapperService(mapping(b -> {
            b.startObject("foo");
            {
                b.field("type", "object").field("subobjects", false);
                b.startObject("properties");
                {
                    b.startObject("bar.baz").field("type", "keyword").endObject();
                }
                b.endObject();
            }
            b.endObject();
        })).documentMapper();
        assertThat(syntheticSource(mapper, b -> b.field("foo.bar.baz", "aaa")), equalTo("""
            {"foo":{"bar.baz":"aaa"}}"""));
    }

    public void testNoSubobjectsRootObject() throws IOException {
        XContentBuilder mappings = topMapping(b -> {
            b.field("subobjects", false);
            b.startObject("properties");
            b.startObject("foo.bar.baz").field("type", "keyword").endObject();
            b.endObject();
        });
        DocumentMapper mapper = createSytheticSourceMapperService(mappings).documentMapper();
        assertThat(syntheticSource(mapper, b -> b.field("foo.bar.baz", "aaa")), equalTo("""
            {"foo.bar.baz":"aaa"}"""));
    }

    public void testSorted() throws IOException {
        DocumentMapper mapper = createSytheticSourceMapperService(mapping(b -> {
            b.startObject("foo").field("type", "keyword").endObject();
            b.startObject("bar").field("type", "keyword").endObject();
            b.startObject("baz").field("type", "keyword").endObject();
        })).documentMapper();
        assertThat(
            syntheticSource(mapper, b -> b.field("foo", "over the lazy dog").field("bar", "the quick").field("baz", "brown fox jumped")),
            equalTo("""
                {"bar":"the quick","baz":"brown fox jumped","foo":"over the lazy dog"}""")
        );
    }

    public void testArraysPushedToLeaves() throws IOException {
        DocumentMapper mapper = createSytheticSourceMapperService(mapping(b -> {
            b.startObject("o").startObject("properties");
            b.startObject("foo").field("type", "keyword").endObject();
            b.startObject("bar").field("type", "keyword").endObject();
            b.endObject().endObject();
        })).documentMapper();
        assertThat(syntheticSource(mapper, b -> {
            b.startArray("o");
            b.startObject().field("foo", "a").endObject();
            b.startObject().field("bar", "b").endObject();
            b.startObject().field("bar", "c").field("foo", "d").endObject();
            b.startObject().startArray("bar").value("e").value("f").endArray().endObject();
            b.endArray();
        }), equalTo("""
            {"o":{"bar":["b","c","e","f"],"foo":["a","d"]}}"""));
    }

    public void testHideTheCopyTo() {
        Exception e = expectThrows(IllegalArgumentException.class, () -> createSytheticSourceMapperService(mapping(b -> {
            b.startObject("foo");
            {
                b.field("type", "keyword");
                b.startObject("fields");
                {
                    b.startObject("hidden").field("type", "keyword").field("copy_to", "bar").endObject();
                }
                b.endObject();
            }
            b.endObject();
        })));
        assertThat(e.getMessage(), equalTo("[copy_to] may not be used to copy from a multi-field: [foo.hidden]"));
    }

    public void testLargeDocumentIsRenderedWithoutCopy() throws IOException {
        MapperService mapperService = createSytheticSourceMapperService(
            mapping(b -> b.startObject("kwd").field("type", "keyword").endObject())
        );
        DocumentMapper mapper = mapperService.documentMapper();
        int valueLength = 512;
        // Enough values to render past one page, and distinct because synthetic source reads
        // keywords from doc values and so dedupes them.
        String[] values = new String[2 * PageCacheRecycler.PAGE_SIZE_IN_BYTES / valueLength];
        for (int i = 0; i < values.length; i++) {
            values[i] = i + "-" + "v".repeat(valueLength);
        }
        withLuceneIndex(mapperService, iw -> {
            ParsedDocument doc = mapper.parse(source(b -> b.array("kwd", values)));
            doc.updateSeqID(0, 0);
            doc.version().setLongValue(0);
            iw.addDocuments(doc.docs());
        }, reader -> {
            SourceProvider provider = SourceProvider.fromLookup(mapper.mappers(), null, SourceFieldMetrics.NOOP, null);
            BytesReference source = provider.getSource(getOnlyLeafReader(reader).getContext(), 0).internalSourceRef();
            assertThat(source.length(), greaterThan(PageCacheRecycler.PAGE_SIZE_IN_BYTES));
            assertFalse(source.hasArray());
        });
    }

    public void testFirstLeafReusesFieldLoaderBuiltForRequiredStoredFields() throws IOException {
        MapperService mapperService = createSytheticSourceMapperService(mapping(b -> {
            b.startObject("o").startObject("properties");
            {
                b.startObject("kwd").field("type", "keyword").endObject();
                b.startObject("num").field("type", "long").endObject();
            }
            b.endObject().endObject();
            b.startObject("top").field("type", "long").endObject();
        }));
        DocumentMapper mapper = mapperService.documentMapper();
        withLuceneIndex(mapperService, iw -> {
            ParsedDocument doc = mapper.parse(source(b -> {
                b.startObject("o").field("kwd", "foo").field("num", 5).endObject();
                b.field("top", 7);
            }));
            doc.updateSeqID(0, 0);
            doc.version().setLongValue(0);
            iw.addDocuments(doc.docs());
        }, reader -> {
            LeafReaderContext context = getOnlyLeafReader(reader).getContext();
            int[] docIds = new int[] { 0 };
            AtomicInteger builds = new AtomicInteger();
            SourceLoader loader = new SourceLoader.Synthetic(null, () -> {
                builds.incrementAndGet();
                return mapper.mapping().syntheticFieldLoader(null);
            }, SourceFieldMetrics.NOOP, mapper.mapping().ignoredSourceFormat());
            assertThat(builds.get(), equalTo(1));

            SourceLoader.Leaf first = loader.leaf(context, docIds);
            assertThat(builds.get(), equalTo(1));
            SourceLoader.Leaf second = loader.leaf(context, docIds);
            assertThat(builds.get(), equalTo(2));

            String expected = """
                {"o":{"kwd":"foo","num":5},"top":7}""";
            assertThat(loadSource(loader, first, context, 0), equalTo(expected));
            assertThat(loadSource(loader, second, context, 0), equalTo(expected));
        });
    }

    private static String loadSource(SourceLoader loader, SourceLoader.Leaf leaf, LeafReaderContext context, int docId) throws IOException {
        LeafStoredFieldLoader storedFields = StoredFieldLoader.create(false, loader.requiredStoredFields())
            .getLoader(context, new int[] { docId });
        storedFields.advanceTo(docId);
        return leaf.source(storedFields, docId).internalSourceRef().utf8ToString();
    }
}
