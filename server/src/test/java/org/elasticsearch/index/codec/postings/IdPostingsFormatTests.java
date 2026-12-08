/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.codec.postings;

import org.apache.lucene.codecs.Codec;
import org.apache.lucene.codecs.PostingsFormat;
import org.apache.lucene.codecs.lucene104.Lucene104Codec;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.StringField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.SegmentReadState;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.lucene.Lucene;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.index.codec.bloomfilter.ES87BloomFilterPostingsFormat;
import org.elasticsearch.index.mapper.IdFieldMapper;
import org.elasticsearch.test.ESTestCase;

import java.io.IOException;

import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.hasItemInArray;

public class IdPostingsFormatTests extends ESTestCase {

    /// the `_id`s inverted index is written in its own set of files (named after the [IdPostingsFormat])
    public void testIdFieldGetsOwnFiles() throws IOException {
        final IdPostingsFormat idPostingsFormat = randomBoolean() ? new IdES812PostingsFormat() : new IdLucene104PostingsFormat();
        final PostingsFormat idFieldFormat = randomBoolean()
            ? new ES87BloomFilterPostingsFormat(BigArrays.NON_RECYCLING_INSTANCE, ignored -> idPostingsFormat)
            : idPostingsFormat;
        final var otherPostingsFormat = new ES812PostingsFormat();
        final Codec codec = new Lucene104Codec() {
            @Override
            public PostingsFormat getPostingsFormatForField(String field) {
                return IdFieldMapper.NAME.equals(field) ? idFieldFormat : otherPostingsFormat;
            }
        };

        try (
            var dir = newDirectory();
            var writer = new IndexWriter(dir, new IndexWriterConfig().setCodec(codec).setUseCompoundFile(false))
        ) {
            final var numDocs = randomIntBetween(1, 100);
            for (int i = 0; i < numDocs; i++) {
                final var doc = new Document();
                doc.add(new StringField(IdFieldMapper.NAME, new BytesRef("id_" + i), Field.Store.NO));
                doc.add(new StringField("other", "value_" + i, Field.Store.NO));
                writer.addDocument(doc);
            }

            try (var reader = DirectoryReader.open(writer)) {
                // `_id` is in `_0_IdLucene104_0.*` (or `_0_IdES812Postings_0.*`) and `other` is in `_0_ES812Postings_0.*`
                final var idFilesSuffix = idPostingsFormat.getName() + "_0";
                final var otherFilesSuffix = otherPostingsFormat.getName() + "_0";
                assertThat(dir.listAll(), hasItemInArray("_0_" + idFilesSuffix + ".tim"));
                assertThat(dir.listAll(), hasItemInArray("_0_" + otherFilesSuffix + ".tim"));
                assertTrue(IdPostingsFormat.isIdPostingsFile("_0_" + idFilesSuffix + ".tim"));
                assertTrue(IdPostingsFormat.isIdPostingsFile("_" + idFilesSuffix + ".tim")); // as in a compound file
                assertFalse(IdPostingsFormat.isIdPostingsFile("_0_" + otherFilesSuffix + ".tim"));

                // opens each set of files on its own and lists the fields they hold
                final var segmentReader = Lucene.segmentReader(getOnlyLeafReader(reader));
                final var state = new SegmentReadState(
                    dir,
                    segmentReader.getSegmentInfo().info,
                    segmentReader.getFieldInfos(),
                    IOContext.DEFAULT
                );
                try (var idFields = idPostingsFormat.fieldsProducer(new SegmentReadState(state, idFilesSuffix))) {
                    assertThat(idFields, contains(IdFieldMapper.NAME));
                }
                try (var otherFields = otherPostingsFormat.fieldsProducer(new SegmentReadState(state, otherFilesSuffix))) {
                    assertThat(otherFields, contains("other"));
                }
            }
        }
    }

    public void testIdPostingsFormatsAreRegistered() {
        assertThat(
            // available postings formats registered with SPI
            PostingsFormat.availablePostingsFormats()
                .stream()
                .filter(name -> PostingsFormat.forName(name) instanceof IdPostingsFormat)
                .toList(),
            containsInAnyOrder(IdLucene104PostingsFormat.NAME, IdES812PostingsFormat.NAME)
        );
    }
}
