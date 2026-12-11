/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.mapper;

import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.TermsEnum;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;

/**
 * The terms enum API on a keyword field in a strictly columnar index, which is not indexed and stores its values as binary doc
 * values. Such a field keeps no complete sorted list of its values, only the frequent ones each segment records, so the API answers
 * from those lists when the caller allows a partial result and refuses with an explanation when it does not.
 *
 * <p>Every term is written several times, across several segments, so it is frequent enough to survive whichever layout the codec
 * picks and whichever merges the writer runs. A term written once may legitimately be left out, so the tests never assert on one.
 */
public class ColumnarVocabularyTermsTests extends MapperServiceTestCase {

    private static final List<String> VALUES = List.of("admin", "adminer", "Admin-Console", "api", "auth");
    private static final int COPIES = 3;

    public void testListsTermsOfEverySegmentOnce() throws IOException {
        withColumnarKeywords(false, (ft, reader) -> {
            assertThat(terms(ft, reader, "", false, null, true), equalTo(List.of("Admin-Console", "admin", "adminer", "api", "auth")));
        });
    }

    public void testPrefix() throws IOException {
        withColumnarKeywords(false, (ft, reader) -> {
            assertThat(terms(ft, reader, "ad", false, null, true), equalTo(List.of("admin", "adminer")));
            assertThat(terms(ft, reader, "zzz", false, null, true), equalTo(List.of()));
        });
    }

    public void testCaseInsensitivePrefix() throws IOException {
        withColumnarKeywords(false, (ft, reader) -> {
            assertThat(terms(ft, reader, "ADMIN", true, null, true), equalTo(List.of("Admin-Console", "admin", "adminer")));
            assertThat(terms(ft, reader, "ADMIN", false, null, true), equalTo(List.of()));
        });
    }

    public void testSearchAfter() throws IOException {
        withColumnarKeywords(false, (ft, reader) -> {
            assertThat(terms(ft, reader, "", false, "admin", true), equalTo(List.of("adminer", "api", "auth")));
            assertThat(terms(ft, reader, "ad", false, "admin", true), equalTo(List.of("adminer")));
            assertThat(terms(ft, reader, "", false, "auth", true), equalTo(List.of()));
        });
    }

    public void testUnmappedOnThisShardIsNull() throws IOException {
        withColumnarKeywords(false, (ft, reader) -> {
            MapperService other = createMapperService(
                columnarSettings(),
                mapping(b -> b.startObject("other").field("type", "keyword").endObject())
            );
            assertNull(other.fieldType("other").getTerms(reader, "", false, null, true));
        });
    }

    /** Every value is listed by its segment's term lists, so the result is the whole answer and may say so. */
    public void testCompleteWhenEverySegmentListsEveryValue() throws IOException {
        withColumnarKeywords(false, (ft, reader) -> assertTrue(ft.termsEnumIsComplete(reader)));
    }

    /**
     * More distinct terms than a summary may hold, so it drops some. The lists are still usable, but no longer the whole
     * answer, and the result must say so.
     */
    public void testNotCompleteWhenTheSummaryCannotHoldEveryTerm() throws IOException {
        MapperService mapperService = createMapperService(
            columnarSettings(),
            mapping(b -> b.startObject("field").field("type", "keyword").endObject())
        );
        withLuceneIndex(mapperService, iw -> {
            for (int i = 0; i < 30_000; i++) {
                String value = String.format(Locale.ROOT, "value-%08d-%s", i, "x".repeat(40));
                iw.addDocuments(mapperService.documentMapper().parse(source(b -> b.field("field", value))).docs());
            }
            // The writer may leave several segments that each list everything they hold; one segment makes the summary truncate.
            iw.forceMerge(1);
        }, reader -> {
            MappedFieldType ft = mapperService.fieldType("field");
            // The lists exist and are usable, so a false answer comes from the summary falling short rather than from it being absent.
            assertNotNull(ft.getTerms(reader, "", false, null, true));
            assertFalse(ft.termsEnumIsComplete(reader));
        });
    }

    /** A field this shard has no values for leaves nothing out. */
    public void testCompleteWhenTheFieldHasNoValues() throws IOException {
        withColumnarKeywords(false, (ft, reader) -> {
            MapperService other = createMapperService(
                columnarSettings(),
                mapping(b -> b.startObject("other").field("type", "keyword").endObject())
            );
            assertTrue(other.fieldType("other").termsEnumIsComplete(reader));
        });
    }

    public void testRefusesWithoutAllowPartial() throws IOException {
        withColumnarKeywords(false, (ft, reader) -> {
            IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> ft.getTerms(reader, "", false, null, false));
            assertThat(e.getMessage(), containsString("[field]"));
            assertThat(e.getMessage(), containsString("allow_partial"));
            assertThat(e.getMessage(), containsString("index: true"));
            // The four argument form is what callers that know nothing of partial results use.
            expectThrows(IllegalArgumentException.class, () -> ft.getTerms(reader, "", false, null));
        });
    }

    /** An indexed field keeps its inverted index in columnar mode, so it is complete and ignores the flag. */
    public void testIndexedKeywordIsComplete() throws IOException {
        withColumnarKeywords(true, (ft, reader) -> {
            assertTrue(ft.termsEnumIsComplete(reader));
            List<String> expected = List.of("Admin-Console", "admin", "adminer", "api", "auth");
            assertThat(terms(ft, reader, "", false, null, false), equalTo(expected));
            assertThat(terms(ft, reader, "", false, null, true), equalTo(expected));
        });
    }

    private interface Check {
        void run(MappedFieldType fieldType, IndexReader reader) throws IOException;
    }

    /** Writes {@link #VALUES} {@link #COPIES} times each, one value per document, committing between rounds to make segments. */
    private void withColumnarKeywords(boolean indexed, Check check) throws IOException {
        MapperService mapperService = createMapperService(columnarSettings(), mapping(b -> {
            b.startObject("field").field("type", "keyword");
            if (indexed) {
                b.field("index", true);
            }
            b.endObject();
        }));
        withLuceneIndex(mapperService, iw -> {
            for (int copy = 0; copy < COPIES; copy++) {
                for (String value : VALUES) {
                    iw.addDocuments(mapperService.documentMapper().parse(source(b -> b.field("field", value))).docs());
                }
                iw.commit();
            }
        }, reader -> check.run(mapperService.fieldType("field"), reader));
    }

    private static Settings columnarSettings() {
        return Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build();
    }

    private static List<String> terms(
        MappedFieldType ft,
        IndexReader reader,
        String prefix,
        boolean caseInsensitive,
        String searchAfter,
        boolean allowPartial
    ) throws IOException {
        TermsEnum te = ft.getTerms(reader, prefix, caseInsensitive, searchAfter, allowPartial);
        List<String> result = new ArrayList<>();
        if (te != null) {
            while (te.next() != null) {
                result.add(te.term().utf8ToString());
            }
        }
        return result;
    }
}
