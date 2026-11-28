/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.mapper;

import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.Term;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.ScoreDoc;
import org.apache.lucene.store.ByteBuffersDirectory;
import org.apache.lucene.store.Directory;
import org.apache.lucene.tests.store.MockDirectoryWrapper;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.xcontent.json.JsonXContent;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.SortedSet;
import java.util.TreeSet;
import java.util.function.Predicate;
import java.util.function.Supplier;

/**
 * Shared coverage of the null contract of the strict columnar index modes for one field type at a time: a null array element is
 * dropped after {@code null_value}, a field with no remaining value is absent from {@code exists} and from the reconstructed
 * {@code _source}, and a single remaining value is reconstructed as a scalar.
 *
 * <p>Each helper indexes the same documents with an {@link IndexingStrategy}, in each strict mode and with the synthetic and the
 * {@code columnar_stored} source. Batch indexing is the path
 * {@code InternalEngine} takes. Any exception from the mappers makes the chunk fall back to document indexing, as it does in
 * production, so a scenario states which column shapes it expects to execute as a batch today ({@link Scenario#requireBatchFor}) and a
 * helper fails when one of them falls back. A shape that is not listed may execute either way, which keeps the tests valid when batch
 * indexing learns to map more shapes. A test of a scenario that lists no shape exercises the fallback, not batch indexing.
 *
 * <p>Order and multiplicity of the remaining values belong to the array-order tests. The source check compares the distinct values that
 * remain, and {@link #assertSourceKeepsTheOrderOfTheRemainingValues} only checks that dropping a null does not move or lose a distinct
 * value that remains, so that each of the two fails for its own reason.
 */
public abstract class AbstractColumnarNullContractTestCase extends AbstractColumnarSourceContractTestCase {

    // NOTE: each group is one column shape. Batch indexing maps a column of mixed scalars and arrays, or one that holds a null, as a
    // UNION, which most mappers refuse, so a group that mixes shapes would hide whether the others execute as a batch.
    private static List<DocumentGroup> documentGroups(Scenario scenario) {
        final Supplier<Object> values = scenario.values();
        if (scenario.singleValued()) {
            return List.of(
                new DocumentGroup(Shape.SCALARS, List.of(scalar(values.get()), absent(), scalar(values.get()))),
                new DocumentGroup(Shape.ARRAYS, List.of(array(values.get()), array())),
                new DocumentGroup(Shape.BARE_NULL, List.of(scalar(values.get()), bareNull())),
                new DocumentGroup(
                    Shape.NULL_ELEMENTS,
                    List.of(
                        array((Object) null),
                        array(null, null),
                        array(values.get(), null),
                        array(null, values.get()),
                        array(null, values.get(), null)
                    )
                )
            );
        }
        final Object repeated = values.get();
        return List.of(
            new DocumentGroup(Shape.SCALARS, List.of(scalar(values.get()), absent(), scalar(values.get()))),
            new DocumentGroup(
                Shape.ARRAYS,
                List.of(array(values.get()), array(), array(values.get(), values.get()), array(repeated, values.get(), repeated))
            ),
            new DocumentGroup(Shape.BARE_NULL, List.of(scalar(values.get()), bareNull())),
            new DocumentGroup(
                Shape.NULL_ELEMENTS,
                List.of(
                    array((Object) null),
                    array(null, null),
                    array(values.get(), null),
                    array(null, values.get()),
                    array(values.get(), null, values.get()),
                    array(null, values.get(), null, values.get(), null)
                )
            )
        );
    }

    private static List<DocumentGroup> orderedDocumentGroups(Supplier<Object> values) {
        final Object first = values.get();
        Object second = values.get();
        for (int attempt = 0; attempt < 100 && first.equals(second); attempt++) {
            second = values.get();
        }
        assertNotEquals("the values of the scenario must offer two distinct values", first, second);
        return List.of(
            new DocumentGroup(
                Shape.NULL_ELEMENTS,
                List.of(
                    array(first, null, second),
                    array(null, first, second),
                    array(first, second, null),
                    array(second, null, first, null, null)
                )
            )
        );
    }

    protected final void assertExistsMatchesOnlyDocumentsWithValue(Scenario scenario, IndexingStrategy strategy) throws IOException {
        assertExistsMatchesOnlyDocumentsWithValue(scenario, strategy, ALL);
    }

    protected final void assertExistsMatchesOnlyDocumentsWithValue(
        Scenario scenario,
        IndexingStrategy strategy,
        Predicate<Configuration> slice
    ) throws IOException {
        forEachConfiguration(scenario, strategy, slice, documentGroups(scenario), (configuration, mapperService, indexWriter, docs) -> {
            // NOTE: the deleted document is the last one, which sits in the segment of the null elements, and the documents before it
            // keep their ids when the deletion is expunged by the merge.
            final int deleted = docs.size() - 1;
            final Query exists = mapperService.fieldType(FIELD).existsQuery(createSearchExecutionContext(mapperService));
            for (final String stage : List.of("indexed", "deleted", "merged")) {
                if (stage.equals("deleted")) {
                    indexWriter.deleteDocuments(new Term(IdFieldMapper.NAME, Uid.encodeId("d" + deleted)));
                } else if (stage.equals("merged")) {
                    indexWriter.forceMerge(1);
                }
                final List<Integer> expected = new ArrayList<>();
                for (int i = 0; i < docs.size(); i++) {
                    if (scenario.hasValue(docs.get(i)) && (i != deleted || stage.equals("indexed"))) {
                        expected.add(i);
                    }
                }
                try (DirectoryReader reader = DirectoryReader.open(indexWriter)) {
                    assertEquals(configuration + " " + stage, stage.equals("deleted"), reader.numDeletedDocs() > 0);
                    final List<Integer> matched = new ArrayList<>();
                    for (final ScoreDoc hit : new IndexSearcher(reader).search(exists, docs.size()).scoreDocs) {
                        matched.add(hit.doc);
                    }
                    Collections.sort(matched);
                    assertEquals(configuration + " " + stage + " documents=" + docs, expected, matched);
                }
            }
        });
    }

    protected final void assertExistsCountAgreesWithHits(Scenario scenario, IndexingStrategy strategy) throws IOException {
        assertExistsCountAgreesWithHits(scenario, strategy, ALL);
    }

    protected final void assertExistsCountAgreesWithHits(Scenario scenario, IndexingStrategy strategy, Predicate<Configuration> slice)
        throws IOException {
        forEachConfiguration(scenario, strategy, slice, documentGroups(scenario), (configuration, mapperService, indexWriter, docs) -> {
            final Query exists = mapperService.fieldType(FIELD).existsQuery(createSearchExecutionContext(mapperService));
            for (final String stage : List.of("indexed", "deleted", "merged")) {
                if (stage.equals("deleted")) {
                    indexWriter.deleteDocuments(
                        new Term(IdFieldMapper.NAME, Uid.encodeId("d0")),
                        new Term(IdFieldMapper.NAME, Uid.encodeId("d" + (docs.size() - 1)))
                    );
                } else if (stage.equals("merged")) {
                    indexWriter.forceMerge(1);
                }
                try (DirectoryReader reader = DirectoryReader.open(indexWriter)) {
                    assertEquals(configuration + " " + stage, stage.equals("deleted"), reader.numDeletedDocs() > 0);
                    final IndexSearcher searcher = new IndexSearcher(reader);
                    assertEquals(
                        configuration + " " + stage + " documents=" + docs,
                        searcher.search(exists, docs.size()).scoreDocs.length,
                        searcher.count(exists)
                    );
                }
            }
        });
    }

    protected final void assertSourceDropsNullElements(Scenario scenario, IndexingStrategy strategy) throws IOException {
        forEachConfiguration(scenario, strategy, ALL, documentGroups(scenario), (configuration, mapperService, indexWriter, docs) -> {
            assertSources(scenario, mapperService, indexWriter, docs, AbstractColumnarNullContractTestCase::assertSourceDropsNulls);
        });
    }

    // NOTE: compares the two source modes as they behave today, nulls included. It does not depend on the null contract, so it passes
    // while the tests of that contract are muted, and it fails if `columnar_stored` returns a source that differs from the synthetic one.
    protected final void assertSourceModesAgree(Scenario scenario, IndexingStrategy strategy) throws IOException {
        final List<DocumentGroup> groups = documentGroups(scenario);
        forEachConfiguration(scenario, strategy, COLUMNAR_STORED_SOURCE, groups, (configuration, stored, storedWriter, docs) -> {
            final Configuration syntheticConfiguration = new Configuration(
                configuration.mode(),
                configuration.index(),
                SourceFieldMapper.Mode.SYNTHETIC,
                configuration.numericCodec()
            );
            final MapperService synthetic = createMapperService(scenario, syntheticConfiguration);
            try (
                Directory directory = new MockDirectoryWrapper(random(), new ByteBuffersDirectory());
                IndexWriter syntheticWriter = new IndexWriter(directory, indexWriterConfig(synthetic))
            ) {
                indexGroups(scenario, strategy, syntheticConfiguration, synthetic, syntheticWriter, groups);
                for (final boolean merged : new boolean[] { false, true }) {
                    if (merged) {
                        storedWriter.forceMerge(1);
                        syntheticWriter.forceMerge(1);
                    }
                    final List<String> storedSources = sourcesOfAllSegments(stored, storedWriter, merged);
                    final List<String> syntheticSources = sourcesOfAllSegments(synthetic, syntheticWriter, merged);
                    assertEquals("documents", syntheticSources.size(), storedSources.size());
                    for (int i = 0; i < docs.size(); i++) {
                        assertEquals(
                            configuration + " merged=" + merged + " document=" + docs.get(i),
                            XContentHelper.convertToMap(JsonXContent.jsonXContent, syntheticSources.get(i), false),
                            XContentHelper.convertToMap(JsonXContent.jsonXContent, storedSources.get(i), false)
                        );
                    }
                }
            }
        });
    }

    protected final void assertSourceHoldsTheValues(Scenario scenario, IndexingStrategy strategy) throws IOException {
        forEachConfiguration(
            scenario,
            strategy,
            ALL,
            documentGroups(scenario).stream().filter(group -> group.shape() == Shape.SCALARS || group.shape() == Shape.ARRAYS).toList(),
            (configuration, mapperService, indexWriter, docs) -> {
                assertSources(scenario, mapperService, indexWriter, docs, AbstractColumnarNullContractTestCase::assertSourceDropsNulls);
            }
        );
    }

    protected final void assertSourceKeepsTheOrderOfTheRemainingValues(Scenario scenario, IndexingStrategy strategy) throws IOException {
        forEachConfiguration(
            scenario,
            strategy,
            ALL,
            orderedDocumentGroups(scenario.values()),
            (configuration, mapperService, indexWriter, docs) -> {
                assertSources(scenario, mapperService, indexWriter, docs, AbstractColumnarNullContractTestCase::assertSourceKeepsSequence);
            }
        );
    }

    private void assertSources(
        Scenario scenario,
        MapperService mapperService,
        IndexWriter indexWriter,
        List<TestDocument> documents,
        SourceComparison comparison
    ) throws IOException {
        final List<AssertionError> failures = new ArrayList<>();
        for (final boolean merged : new boolean[] { false, true }) {
            if (merged) {
                indexWriter.forceMerge(1);
            }
            final List<String> sources = sourcesOfAllSegments(mapperService, indexWriter, merged);
            assertEquals("documents", documents.size(), sources.size());
            for (int i = 0; i < documents.size(); i++) {
                try {
                    comparison.accept(scenario, scenario.expected(documents.get(i)), sources.get(i));
                } catch (AssertionError e) {
                    failures.add(withContext("merged=" + merged + " document=" + documents.get(i) + " source=" + sources.get(i), e));
                }
            }
        }
        if (failures.isEmpty() == false) {
            throw aggregate(failures.size() + " documents failed", failures);
        }
    }

    private interface SourceComparison {
        void accept(Scenario scenario, List<Object> expected, String source) throws IOException;
    }

    // NOTE: compares distinct values on purpose, because the multiplicity of repeated values belongs to #166868.
    protected static void assertSourceDropsNulls(Scenario scenario, List<Object> expected, String source) throws IOException {
        final Map<String, Object> parsed = XContentHelper.convertToMap(JsonXContent.jsonXContent, source, false);
        if (expected.isEmpty()) {
            assertFalse("a field without a value is absent", parsed.containsKey(FIELD));
            return;
        }
        assertTrue("a field with a value is present", parsed.containsKey(FIELD));
        final Object actual = parsed.get(FIELD);
        final List<?> actualValues = actual instanceof List<?> list ? list : Collections.singletonList(actual);
        assertFalse("the source holds no null", actualValues.contains(null));
        final SortedSet<String> expectedDistinct = new TreeSet<>(canonicalValues(scenario, expected));
        if (expectedDistinct.size() == 1 && expected.size() == 1) {
            assertFalse("a single remaining value is a scalar", actual instanceof List);
        } else if (expectedDistinct.size() > 1) {
            assertTrue("several remaining values are an array", actual instanceof List);
        }
        assertEquals(expectedDistinct, new TreeSet<>(canonicalValues(scenario, actualValues)));
    }

    // NOTE: a null that the source still holds is left out. Whether nulls are dropped is the null contract and is checked by
    // assertSourceDropsNulls, so that each of the two fails for its own reason.
    protected static void assertSourceKeepsSequence(Scenario scenario, List<Object> expected, String source) throws IOException {
        final Map<String, Object> parsed = XContentHelper.convertToMap(JsonXContent.jsonXContent, source, false);
        if (expected.isEmpty()) {
            assertFalse("a field without a value is absent", parsed.containsKey(FIELD));
            return;
        }
        assertTrue("a field with a value is present", parsed.containsKey(FIELD));
        final Object actual = parsed.get(FIELD);
        final List<?> actualValues = actual instanceof List<?> list ? list : Collections.singletonList(actual);
        assertEquals(
            canonicalValues(scenario, expected),
            canonicalValues(scenario, actualValues.stream().filter(value -> value != null).toList())
        );
    }

    private static List<String> canonicalValues(Scenario scenario, List<?> values) {
        return values.stream().map(value -> scenario.canonical().apply(value)).toList();
    }
}
