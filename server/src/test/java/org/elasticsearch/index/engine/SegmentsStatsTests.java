/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.engine;

import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.Field.Store;
import org.apache.lucene.document.FieldType;
import org.apache.lucene.document.LongPoint;
import org.apache.lucene.document.NumericDocValuesField;
import org.apache.lucene.document.StringField;
import org.apache.lucene.document.TextField;
import org.apache.lucene.index.IndexFileNames;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.NoMergePolicy;
import org.apache.lucene.index.Term;
import org.apache.lucene.store.Directory;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.index.store.LuceneFilesExtensions;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.TransportVersionUtils;

import java.io.IOException;
import java.util.List;

import static org.hamcrest.Matchers.containsString;

public class SegmentsStatsTests extends ESTestCase {

    public void testCodecMemory() throws IOException {
        SegmentsStats first = new SegmentsStats();
        first.addCodecMemoryInBytes(1024);
        SegmentsStats second = new SegmentsStats();
        second.add(2);
        second.addCodecMemoryInBytes(2048);
        first.add(second);
        assertEquals(3072L, first.getCodecMemoryInBytes());
        assertThat(Strings.toString(first, false, true), containsString("\"codec_memory_in_bytes\":3072"));
        assertThat(Strings.toString(first, false, true), containsString("\"codec_memory\":\"3kb\""));

        var registry = new NamedWriteableRegistry(List.of());
        assertEquals(first, copyWriteable(first, registry, SegmentsStats::new));
        var oldVersion = TransportVersionUtils.randomVersionNotSupporting(SegmentsStats.SEGMENTS_CODEC_MEMORY);
        SegmentsStats legacy = copyWriteable(first, registry, SegmentsStats::new, oldVersion);
        assertEquals(2L, legacy.getCount());
        assertEquals(0L, legacy.getCodecMemoryInBytes());
    }

    public void testFileExtensionDescriptions() throws Exception {
        try (Directory dir = newDirectory()) {
            try (
                IndexWriter w = new IndexWriter(
                    dir,
                    new IndexWriterConfig().setUseCompoundFile(false).setMergePolicy(NoMergePolicy.INSTANCE)
                )
            ) {
                // Create a Lucene index that uses all features
                Document doc = new Document();
                StringField id = new StringField("id", "1", Store.YES);
                doc.add(id);
                // Points
                doc.add(new LongPoint("lp", 42L));
                // Doc values
                doc.add(new NumericDocValuesField("ndv", 42L));
                // Inverted index, term vectors and stored fields
                FieldType ft = new FieldType(TextField.TYPE_STORED);
                ft.setStoreTermVectors(true);
                doc.add(new Field("if", "elasticsearch", ft));
                w.addDocument(doc);
                id.setStringValue("2");
                w.addDocument(doc);
                // Create a live docs file
                w.deleteDocuments(new Term("id", "2"));
            }

            for (String file : dir.listAll()) {
                final String extension = IndexFileNames.getExtension(file);
                if ("lock".equals(extension)) {
                    // We should ignore lock files for stats file comparisons
                    continue;
                }
                if (extension != null) {
                    assertNotNull(
                        "extension [" + extension + "] was not contained in the known segment stats files",
                        LuceneFilesExtensions.fromExtension(extension)
                    );
                }
            }
        }
    }

}
