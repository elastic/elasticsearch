/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.mapper;

import org.apache.lucene.codecs.lucene104.Lucene104Codec;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.LogDocMergePolicy;
import org.apache.lucene.index.Term;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.ScoreDoc;
import org.apache.lucene.store.ByteBuffersDirectory;
import org.apache.lucene.store.Directory;
import org.apache.lucene.tests.store.MockDirectoryWrapper;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.codec.ElasticsearchStoredFieldsFormat;
import org.elasticsearch.index.codec.PerFieldMapperCodec;
import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.search.lookup.SourceProvider;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xcontent.json.JsonXContent;

import java.io.IOException;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.SortedSet;
import java.util.TreeSet;
import java.util.function.BiPredicate;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.stream.Collectors;

/**
 * Indexes documents of one field type with each {@link IndexingStrategy}, in each configuration, and reads their reconstructed
 * {@code _source} back after several segments and a force merge. Subclasses state one contract and the documents that exercise it.
 *
 * <p>A scenario states which column shapes it expects to execute as a batch today ({@link Scenario#requireBatchFor}), and a helper
 * fails when one of them falls back to document indexing. A shape that is not listed may execute either way, which keeps the tests
 * valid when batch indexing learns to map more shapes. A test of a scenario that lists no shape exercises the fallback, not batch
 * indexing.
 *
 * <p>The null contract of the strict columnar index modes: a null array element is dropped after {@code null_value}, a field with no
 * remaining value is absent from {@code exists} and from the reconstructed {@code _source}, and a single remaining value is
 * reconstructed as a scalar. The null helpers compare the distinct values that remain, and
 * {@link #assertSourceKeepsTheOrderOfTheRemainingValues} only checks that dropping a null does not move or lose a distinct value that
 * remains.
 *
 * <p>The order contract: the reconstructed {@code _source} of a multivalued field keeps the relative order of its values and every
 * occurrence of a repeated value. Each of the first three helpers states one part of that contract with its own documents, so that a
 * failure says which part a type breaks:
 *
 * <ul>
 *   <li>{@link #assertOrderKept}: arrays of distinct values, sorted, reversed, unsorted and large, and scalars.
 *   <li>{@link #assertDuplicatesKept}: arrays of repeated values, adjacent, apart, all equal and large, compared without their order.
 *   <li>{@link #assertSequenceKept}: arrays that mix both, compared value by value.
 *   <li>{@link #assertSequenceKeptAroundNulls}: arrays in which a null separates equal values, with the nulls left out of the comparison.
 *   <li>{@link #assertSortedWithDuplicatesKept} and {@link #assertSortedWithDuplicatesKeptAroundNulls}: the sequence checks for a type that
 *       returns its values sorted with the duplicates kept.
 * </ul>
 *
 * <p>The order helpers compare values in the {@link Scenario#canonical} form, so a documented normalization of a value, such as the
 * reduced precision of a {@code geo_point}, is not a failure. Their documents hold no null, except for
 * {@link #assertSequenceKeptAroundNulls}, which leaves the nulls out of the comparison.
 */
public abstract class AbstractColumnarContractTestCase extends MapperServiceTestCase {

    /**
     * The null contract is the one of an index that drops its nulls, which is behind a feature flag. A scenario with a
     * {@code null_value} holds either way, since the substitution replaces every null before the index decides what to do with one.
     */
    private static void assumeNullsAreDropped(Scenario scenario) {
        if (scenario.nullValue() == null) {
            assumeTrue("dropping nulls is behind a feature flag", ColumnarNullPolicy.FEATURE_FLAG.isEnabled());
        }
    }

    protected static final String FIELD = "field";
    private static final long TIMESTAMP = 1735689600000L;
    private static final List<IndexMode> MODES = List.of(IndexMode.COLUMNAR, IndexMode.LOGSDB_COLUMNAR, IndexMode.VECTORDB_COLUMNAR);

    protected static final Predicate<Configuration> ALL = configuration -> true;

    private static final String SOURCE_MODE = IndexSettings.INDEX_MAPPER_SOURCE_MODE_SETTING.getKey();

    protected static final Predicate<Configuration> SYNTHETIC_SOURCE = configuration -> configuration
        .sourceMode() == SourceFieldMapper.Mode.SYNTHETIC;
    protected static final Predicate<Configuration> COLUMNAR_STORED_SOURCE = configuration -> configuration
        .sourceMode() == SourceFieldMapper.Mode.COLUMNAR_STORED;

    private static final String NUMERIC_CODEC = IndexSettings.BINARY_NUMERIC_DOC_VALUES_ENABLED_SETTING.getKey();
    protected static final Predicate<Configuration> NUMERIC_CODEC_ENABLED = Configuration::numericCodec;

    protected enum Shape {
        SCALARS,
        ARRAYS,
        BARE_NULL,
        NULL_ELEMENTS
    }

    protected record DocumentGroup(Shape shape, List<TestDocument> documents) {}

    private enum Kind {
        ABSENT,
        BARE_NULL,
        SCALAR,
        ARRAY
    }

    protected enum IndexSetting {
        ENABLED,
        DISABLED,
        DEFAULT
    }

    /**
     * @param index        the value of the {@code index} parameter, or {@code DEFAULT} when the mapping leaves it to the mapper
     * @param sourceMode   how the {@code _source} is kept
     * @param numericCodec whether a numeric field writes the numeric codec
     */
    protected record Configuration(IndexMode mode, IndexSetting index, SourceFieldMapper.Mode sourceMode, boolean numericCodec) {
        Settings settings() {
            // NOTE: index.mapping.ignore_malformed defaults to true in logsdb_columnar and to false in the other modes. It is pinned so
            // that
            // the index mode does not change how a malformed value is handled.
            final Settings.Builder settings = Settings.builder()
                .put(SOURCE_MODE, sourceMode.toString())
                .put(FieldMapper.IGNORE_MALFORMED_SETTING.getKey(), false);
            if (numericCodec) {
                settings.put(NUMERIC_CODEC, true);
            }
            return settings.build();
        }
    }

    protected record TestDocument(Kind kind, List<Object> slots) {
        String json() throws IOException {
            final XContentBuilder builder = XContentBuilder.builder(XContentType.JSON.xContent());
            builder.startObject().field("@timestamp", TIMESTAMP);
            switch (kind) {
                case ABSENT -> {
                }
                case BARE_NULL -> builder.nullField(FIELD);
                case SCALAR -> builder.field(FIELD, slots.get(0));
                case ARRAY -> {
                    builder.startArray(FIELD);
                    for (final Object slot : slots) {
                        if (slot == null) {
                            builder.nullValue();
                        } else {
                            builder.value(slot);
                        }
                    }
                    builder.endArray();
                }
            }
            return Strings.toString(builder.endObject());
        }
    }

    /**
     * A field to test.
     *
     * @param type          the mapping type
     * @param parameters    further mapping parameters of the field
     * @param values        a source of values of the type, in the form the mapper accepts them
     * @param nullValue     the {@code null_value} of the field, or {@code null} when it has none
     * @param canonical     the form in which a value is compared, applied to the expected values and to those in the reconstructed source
     * @param varyIndex     whether the tests run the {@code index} parameter both ways, or leave it to the mapper default
     * @param batchRequired the configurations and column shapes that are known to execute as a batch today
     * @param singleValued  whether the type rejects a document with more than one value, which the documents then respect
     */
    protected record Scenario(
        String type,
        Map<String, Object> parameters,
        Supplier<Object> values,
        Object nullValue,
        Function<Object, String> canonical,
        boolean varyIndex,
        BiPredicate<Configuration, Shape> batchRequired,
        boolean singleValued
    ) {
        public Scenario withParameters(Map<String, Object> parameters) {
            return new Scenario(type, parameters, values, nullValue, canonical, varyIndex, batchRequired, singleValued);
        }

        public Scenario withNullValue(Object nullValue) {
            final Map<String, Object> withNullValue = new HashMap<>(parameters);
            withNullValue.put("null_value", nullValue);
            return new Scenario(type, withNullValue, values, nullValue, canonical, varyIndex, batchRequired, singleValued);
        }

        public Scenario withValues(Supplier<Object> values) {
            return new Scenario(type, parameters, values, nullValue, canonical, varyIndex, batchRequired, singleValued);
        }

        public Scenario withCanonical(Function<Object, String> canonical) {
            return new Scenario(type, parameters, values, nullValue, canonical, varyIndex, batchRequired, singleValued);
        }

        public Scenario withDefaultIndexSetting() {
            return new Scenario(type, parameters, values, nullValue, canonical, false, batchRequired, singleValued);
        }

        public Scenario asSingleValued() {
            return new Scenario(type, parameters, values, nullValue, canonical, varyIndex, batchRequired, true);
        }

        public Scenario requireBatchFor(Set<Shape> shapes) {
            return requireBatchFor((configuration, shape) -> shapes.contains(shape));
        }

        public Scenario requireBatchFor(BiPredicate<Configuration, Shape> batchRequired) {
            return new Scenario(type, parameters, values, nullValue, canonical, varyIndex, batchRequired, singleValued);
        }

        boolean hasValue(TestDocument document) {
            return expected(document).isEmpty() == false;
        }

        List<Object> expected(TestDocument document) {
            if (document.kind() == Kind.BARE_NULL) {
                return nullValue == null ? List.of() : List.of(nullValue);
            }
            final List<Object> expected = new ArrayList<>();
            for (final Object slot : document.slots()) {
                if (slot != null) {
                    expected.add(slot);
                } else if (nullValue != null) {
                    expected.add(nullValue);
                }
            }
            return expected;
        }
    }

    protected static Scenario scenario(String type, Supplier<Object> values) {
        return new Scenario(type, Map.of(), values, null, String::valueOf, true, (configuration, group) -> false, false);
    }

    protected static TestDocument absent() {
        return new TestDocument(Kind.ABSENT, List.of());
    }

    protected static TestDocument bareNull() {
        return new TestDocument(Kind.BARE_NULL, List.of());
    }

    protected static TestDocument scalar(Object value) {
        return new TestDocument(Kind.SCALAR, Collections.singletonList(value));
    }

    protected static TestDocument array(Object... slots) {
        return new TestDocument(Kind.ARRAY, Arrays.asList(slots));
    }

    /**
     * The configurations that every check runs in: each strict mode, with and without {@code index} where the type has it, with
     * the {@code _source} reconstructed from doc values and stored by {@code columnar_stored}, and for a {@code long} with the numeric
     * codec when it is available.
     */
    protected List<Configuration> configurations(Scenario scenario) {
        final List<Configuration> configurations = new ArrayList<>();
        for (final IndexMode mode : MODES) {
            for (final SourceFieldMapper.Mode sourceMode : List.of(
                SourceFieldMapper.Mode.SYNTHETIC,
                SourceFieldMapper.Mode.COLUMNAR_STORED
            )) {
                if (scenario.varyIndex()) {
                    configurations.add(new Configuration(mode, IndexSetting.ENABLED, sourceMode, false));
                    configurations.add(new Configuration(mode, IndexSetting.DISABLED, sourceMode, false));
                } else {
                    configurations.add(new Configuration(mode, IndexSetting.DEFAULT, sourceMode, false));
                }
            }
        }
        // NOTE: only a long field writes the numeric codec so far. Its index setting exists while the feature flag is enabled.
        if (scenario.type().equals("long") && IndexSettings.BINARY_NUMERIC_DOC_VALUES_FEATURE_FLAG.isEnabled()) {
            for (final Configuration configuration : List.copyOf(configurations)) {
                configurations.add(new Configuration(configuration.mode(), configuration.index(), configuration.sourceMode(), true));
            }
        }
        return configurations;
    }

    protected MapperService createMapperService(Scenario scenario, Configuration configuration) throws IOException {
        return createMapperService(
            IndexVersion.current(),
            Settings.builder().put(IndexSettings.MODE.getKey(), configuration.mode().getName()).put(configuration.settings()).build(),
            mapping(b -> {
                b.startObject("@timestamp").field("type", "date").endObject();
                b.startObject(FIELD).field("type", scenario.type());
                if (configuration.index() != IndexSetting.DEFAULT) {
                    b.field("index", configuration.index() == IndexSetting.ENABLED);
                }
                for (final Map.Entry<String, Object> parameter : scenario.parameters().entrySet()) {
                    b.field(parameter.getKey(), parameter.getValue());
                }
                b.endObject();
            })
        );
    }

    protected static IndexWriterConfig indexWriterConfig(MapperService mapperService) {
        return new IndexWriterConfig(IndexShard.buildIndexAnalyzer(mapperService)).setMergePolicy(new LogDocMergePolicy())
            .setCodec(
                new PerFieldMapperCodec(
                    Lucene104Codec.Mode.BEST_SPEED,
                    ElasticsearchStoredFieldsFormat.Mode.LUCENE,
                    ElasticsearchStoredFieldsFormat.Mode.LUCENE,
                    mapperService,
                    BigArrays.NON_RECYCLING_INSTANCE,
                    null
                )
            );
    }

    private static List<String> sources(List<TestDocument> documents) throws IOException {
        final List<String> sources = new ArrayList<>(documents.size());
        for (final TestDocument document : documents) {
            sources.add(document.json());
        }
        return sources;
    }

    protected interface IndexedAssertion {
        void accept(Configuration configuration, MapperService mapperService, IndexWriter indexWriter, List<TestDocument> documents)
            throws IOException;
    }

    private static void assertExecutedAs(
        Scenario scenario,
        IndexingStrategy strategy,
        Configuration configuration,
        Shape shape,
        IndexingStrategy.Outcome outcome
    ) {
        switch (strategy) {
            case DOCUMENT -> assertDocument(scenario, configuration, shape, outcome);
            case BATCH -> assertBatch(scenario, configuration, shape, outcome);
        }
    }

    private static void assertDocument(Scenario scenario, Configuration configuration, Shape shape, IndexingStrategy.Outcome outcome) {
        assertFalse(
            scenario.type() + " " + configuration + " column shape " + shape + " was indexed as a batch by DOCUMENT",
            outcome.batched()
        );
    }

    private static void assertBatch(Scenario scenario, Configuration configuration, Shape shape, IndexingStrategy.Outcome outcome) {
        if (scenario.batchRequired().test(configuration, shape)) {
            assertTrue(
                scenario.type()
                    + " "
                    + configuration
                    + " column shape "
                    + shape
                    + " is expected to execute as a batch but fell back to document indexing: "
                    + outcome.fallbackReason(),
                outcome.batched()
            );
        }
    }

    protected static void indexGroups(
        Scenario scenario,
        IndexingStrategy strategy,
        Configuration configuration,
        MapperService mapperService,
        IndexWriter indexWriter,
        List<DocumentGroup> groups
    ) throws IOException {
        int firstSeqNo = 0;
        for (final DocumentGroup group : groups) {
            final IndexingStrategy.Outcome outcome = strategy.index(mapperService, indexWriter, sources(group.documents()), firstSeqNo);
            assertExecutedAs(scenario, strategy, configuration, group.shape(), outcome);
            indexWriter.commit();
            firstSeqNo += group.documents().size();
        }
        try (DirectoryReader reader = DirectoryReader.open(indexWriter)) {
            assertEquals("one segment per group", groups.size(), reader.leaves().size());
        }
    }

    protected final void forEachConfiguration(
        Scenario scenario,
        IndexingStrategy strategy,
        Predicate<Configuration> slice,
        List<DocumentGroup> groups,
        IndexedAssertion assertion
    ) {
        final List<TestDocument> documents = groups.stream().flatMap(group -> group.documents().stream()).toList();
        final List<AssertionError> failures = new ArrayList<>();
        final List<Configuration> configurations = configurations(scenario).stream().filter(slice).toList();
        assertFalse("the slice selects no configuration of " + scenario.type(), configurations.isEmpty());
        for (final Configuration configuration : configurations) {
            try {
                checkConfiguration(scenario, strategy, configuration, groups, documents, assertion);
            } catch (AssertionError | IOException | RuntimeException e) {
                failures.add(withContext(scenario.type() + " " + scenario.parameters() + " " + strategy + " " + configuration, e));
            }
        }
        if (failures.isEmpty() == false) {
            throw aggregate(failures.size() + " of " + configurations.size() + " configurations failed", failures);
        }
    }

    private void checkConfiguration(
        Scenario scenario,
        IndexingStrategy strategy,
        Configuration configuration,
        List<DocumentGroup> groups,
        List<TestDocument> documents,
        IndexedAssertion assertion
    ) throws IOException {
        final MapperService mapperService = createMapperService(scenario, configuration);
        // NOTE: newDirectory() keeps every directory and its creation stack referenced until the suite ends. These tests create one
        // per configuration, which exhausts a small heap under -Dtests.iters. This wrapper still checks the index on close.
        try (
            Directory directory = new MockDirectoryWrapper(random(), new ByteBuffersDirectory());
            IndexWriter indexWriter = new IndexWriter(directory, indexWriterConfig(mapperService))
        ) {
            indexGroups(scenario, strategy, configuration, mapperService, indexWriter, groups);
            assertion.accept(configuration, mapperService, indexWriter, documents);
        }
    }

    protected static AssertionError withContext(String context, Throwable cause) {
        return new AssertionError(context + ": " + cause.getMessage(), cause);
    }

    protected static AssertionError aggregate(String summary, List<AssertionError> failures) {
        final AssertionError error = new AssertionError(
            summary + ":\n" + failures.stream().map(Throwable::getMessage).collect(Collectors.joining("\n")),
            failures.get(0)
        );
        failures.stream().skip(1).forEach(error::addSuppressed);
        return error;
    }

    /**
     * Returns the reconstructed {@code _source} of every document in index order, reading each segment with its own document ids.
     * It does not merge: a caller that passes {@code merged} has force merged the index to one segment first.
     */
    protected final List<String> sourcesOfAllSegments(MapperService mapperService, IndexWriter indexWriter, boolean merged)
        throws IOException {
        try (DirectoryReader reader = DirectoryReader.open(indexWriter)) {
            if (merged) {
                assertEquals("segments after the merge", 1, reader.leaves().size());
            }
            final SourceProvider provider = SourceProvider.fromLookup(mapperService.mappingLookup(), null, SourceFieldMetrics.NOOP, null);
            final List<String> sources = new ArrayList<>();
            for (final LeafReaderContext leaf : reader.leaves()) {
                for (int doc = 0; doc < leaf.reader().maxDoc(); doc++) {
                    sources.add(provider.getSource(leaf, doc).internalSourceRef().utf8ToString());
                }
            }
            return sources;
        }
    }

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
        assumeNullsAreDropped(scenario);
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
        assumeNullsAreDropped(scenario);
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
        assumeNullsAreDropped(scenario);
        forEachConfiguration(scenario, strategy, ALL, documentGroups(scenario), (configuration, mapperService, indexWriter, docs) -> {
            assertSources(scenario, mapperService, indexWriter, docs, AbstractColumnarContractTestCase::assertSourceDropsNulls);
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
                assertSources(scenario, mapperService, indexWriter, docs, AbstractColumnarContractTestCase::assertSourceDropsNulls);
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
                assertSources(scenario, mapperService, indexWriter, docs, AbstractColumnarContractTestCase::assertSourceKeepsSequence);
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

    private static final int LARGE_ARRAY = 300;

    protected final void assertOrderKept(Scenario scenario, IndexingStrategy strategy) throws IOException {
        assertOrderKept(scenario, strategy, ALL);
    }

    protected final void assertOrderKept(Scenario scenario, IndexingStrategy strategy, Predicate<Configuration> slice) throws IOException {
        final List<Object> pool = distinctValues(scenario, LARGE_ARRAY);
        final List<Object> few = pool.subList(0, Math.min(5, pool.size()));
        final List<Object> ascending = new ArrayList<>(few);
        ascending.sort((a, b) -> compareNaturally(scenario, a, b));
        final List<Object> descending = new ArrayList<>(ascending);
        Collections.reverse(descending);
        final List<Object> unsorted = new ArrayList<>(few);
        for (int attempt = 0; attempt < 100 && few.size() > 2 && (unsorted.equals(ascending) || unsorted.equals(descending)); attempt++) {
            Collections.shuffle(unsorted, random());
        }
        assertSequences(
            scenario,
            strategy,
            slice,
            List.of(
                new CaseGroup(Shape.SCALARS, List.of(new Case("scalar", scalar(pool.get(0))), new Case("scalar", scalar(pool.get(1))))),
                new CaseGroup(
                    Shape.ARRAYS,
                    List.of(
                        new Case("sorted", array(ascending.toArray())),
                        new Case("reversed", array(descending.toArray())),
                        new Case("unsorted", array(unsorted.toArray())),
                        new Case("one element", array(pool.get(0))),
                        new Case("large", array(pool.toArray()))
                    )
                )
            ),
            false
        );
    }

    protected final void assertDuplicatesKept(Scenario scenario, IndexingStrategy strategy) throws IOException {
        assertDuplicatesKept(scenario, strategy, ALL);
    }

    protected final void assertDuplicatesKept(Scenario scenario, IndexingStrategy strategy, Predicate<Configuration> slice)
        throws IOException {
        final List<Object> v = distinctValues(scenario, 3);
        final Object a = v.get(0);
        final Object b = v.get(1);
        assertSequences(
            scenario,
            strategy,
            slice,
            List.of(
                new CaseGroup(
                    Shape.ARRAYS,
                    List.of(
                        new Case("adjacent", array(a, a, b, b)),
                        new Case("apart", array(a, b, a, b)),
                        new Case("all equal", array(a, a, a))
                    )
                ),
                new CaseGroup(
                    Shape.ARRAYS,
                    List.of(new Case("pair", array(b, b)), new Case("large", array(repeatedValues(v, LARGE_ARRAY).toArray())))
                )
            ),
            true
        );
    }

    protected final void assertSequenceKept(Scenario scenario, IndexingStrategy strategy) throws IOException {
        assertSequenceKept(scenario, strategy, ALL);
    }

    // NOTE: the nulls that the source still holds are left out of both sides. Whether nulls are dropped is the null contract, and a
    // value that a null separates from an equal one must not be merged with it, which is the contract of this class.
    protected final void assertSequenceKeptAroundNulls(Scenario scenario, IndexingStrategy strategy) {
        assertSequences(scenario, strategy, ALL, aroundNullsGroups(scenario), false, true);
    }

    protected final void assertSortedWithDuplicatesKeptAroundNulls(Scenario scenario, IndexingStrategy strategy) {
        assertSequences(scenario, strategy, ALL, aroundNullsGroups(scenario), false, true, true);
    }

    private static List<CaseGroup> aroundNullsGroups(Scenario scenario) {
        final List<Object> v = distinctValues(scenario, 2);
        final Object a = v.get(0);
        final Object b = v.get(1);
        return List.of(
            new CaseGroup(
                Shape.NULL_ELEMENTS,
                List.of(new Case("b null a b", array(b, null, a, b)), new Case("a b null b", array(a, b, null, b)))
            ),
            new CaseGroup(Shape.NULL_ELEMENTS, List.of(new Case("a null a", array(a, null, a))))
        );
    }

    protected final void assertSequenceKept(Scenario scenario, IndexingStrategy strategy, Predicate<Configuration> slice)
        throws IOException {
        assertSequences(scenario, strategy, slice, sequenceGroups(scenario), false);
    }

    // NOTE: for a type that returns its values sorted with the duplicates kept. The expected sequence is the sorted input, which
    // differs from the input in these groups, so a type that keeps the order fails.
    protected final void assertSortedWithDuplicatesKept(Scenario scenario, IndexingStrategy strategy, Predicate<Configuration> slice)
        throws IOException {
        assertSequences(scenario, strategy, slice, sequenceGroups(scenario), false, false, true);
    }

    private static List<CaseGroup> sequenceGroups(Scenario scenario) {
        final List<Object> v = distinctValues(scenario, 5);
        final Object a = v.get(0);
        final Object b = v.get(1);
        final List<Case> second = new ArrayList<>(
            List.of(new Case("b a a", array(b, a, a)), new Case("large", array(repeatedValues(v, LARGE_ARRAY).toArray())))
        );
        if (v.size() > 2) {
            second.add(new Case("c a b a c", array(v.get(2), a, b, a, v.get(2))));
        }
        return List.of(
            new CaseGroup(
                Shape.ARRAYS,
                List.of(new Case("b a b", array(b, a, b)), new Case("a b a", array(a, b, a)), new Case("a a b", array(a, a, b)))
            ),
            new CaseGroup(Shape.ARRAYS, second)
        );
    }

    private record Case(String shape, TestDocument document) {}

    private record CaseGroup(Shape shape, List<Case> cases) {}

    // NOTE: a BATCH test runs in every configuration, and the required batch check applies where the scenario lists the arrays as
    // batched. Elsewhere the arrays fall back to the rows of the batch, which is document indexing and never counted as batch coverage,
    // and the test exercises batch indexing as soon as a mapper accepts the column.

    private void assertSequences(
        Scenario scenario,
        IndexingStrategy strategy,
        Predicate<Configuration> slice,
        List<CaseGroup> groups,
        boolean ignoreOrder
    ) {
        assertSequences(scenario, strategy, slice, groups, ignoreOrder, false);
    }

    private void assertSequences(
        Scenario scenario,
        IndexingStrategy strategy,
        Predicate<Configuration> slice,
        List<CaseGroup> groups,
        boolean ignoreOrder,
        boolean ignoreNulls
    ) {
        assertSequences(scenario, strategy, slice, groups, ignoreOrder, ignoreNulls, false);
    }

    private void assertSequences(
        Scenario scenario,
        IndexingStrategy strategy,
        Predicate<Configuration> slice,
        List<CaseGroup> groups,
        boolean ignoreOrder,
        boolean ignoreNulls,
        boolean sortExpected
    ) {
        final List<DocumentGroup> documentGroups = groups.stream()
            .map(group -> new DocumentGroup(group.shape(), group.cases().stream().map(Case::document).toList()))
            .toList();
        final List<Case> cases = groups.stream().flatMap(group -> group.cases().stream()).toList();
        forEachConfiguration(scenario, strategy, slice, documentGroups, (configuration, mapperService, indexWriter, documents) -> {
            final List<AssertionError> failures = new ArrayList<>();
            for (final boolean merged : new boolean[] { false, true }) {
                if (merged) {
                    indexWriter.forceMerge(1);
                }
                final List<String> sources = sourcesOfAllSegments(mapperService, indexWriter, merged);
                assertEquals("documents", documents.size(), sources.size());
                for (int i = 0; i < documents.size(); i++) {
                    try {
                        final List<?> slots = sortExpected ? sorted(scenario, documents.get(i).slots()) : documents.get(i).slots();
                        assertSourceHoldsSequence(scenario, slots, sources.get(i), ignoreOrder, ignoreNulls);
                    } catch (AssertionError e) {
                        failures.add(withContext("merged=" + merged + " " + cases.get(i).shape(), e));
                    }
                }
            }
            if (failures.isEmpty() == false) {
                throw aggregate(failures.size() + " documents failed", failures);
            }
        });
    }

    protected static void assertSourceHoldsSequence(
        Scenario scenario,
        List<?> slots,
        String source,
        boolean ignoreOrder,
        boolean ignoreNulls
    ) throws IOException {
        final List<Object> actualValues = valuesOf(source);
        if (ignoreNulls == false && actualValues.stream().anyMatch(Objects::isNull)) {
            throw new AssertionError("the source holds a null element: " + actualValues);
        }
        final List<String> expected = canonicalValues(scenario, slots, ignoreNulls);
        final List<String> actual = canonicalValues(scenario, actualValues, ignoreNulls);
        if (ignoreOrder) {
            Collections.sort(expected);
            Collections.sort(actual);
        }
        if (expected.equals(actual) == false) {
            throw new AssertionError(describe(expected, actual));
        }
    }

    private static List<Object> sorted(Scenario scenario, List<?> values) {
        final List<Object> sorted = new ArrayList<>(values.stream().filter(Objects::nonNull).toList());
        sorted.sort((x, y) -> compareNaturally(scenario, x, y));
        return sorted;
    }

    private static List<Object> valuesOf(String source) throws IOException {
        final Map<String, Object> parsed = XContentHelper.convertToMap(JsonXContent.jsonXContent, source, false);
        final Object value = parsed.get(FIELD);
        if (value == null) {
            return List.of();
        }
        return value instanceof List<?> list ? new ArrayList<>(list) : List.of(value);
    }

    private static List<String> canonicalValues(Scenario scenario, List<?> values, boolean ignoreNulls) {
        final List<String> canonical = new ArrayList<>(values.size());
        for (final Object value : values) {
            if (value != null) {
                canonical.add(scenario.canonical().apply(value));
            } else if (ignoreNulls == false) {
                throw new AssertionError("a null element in " + values);
            }
        }
        return canonical;
    }

    private static String describe(List<String> expected, List<String> actual) {
        int first = 0;
        while (first < expected.size() && first < actual.size() && expected.get(first).equals(actual.get(first))) {
            first++;
        }
        final String detail = "expected " + expected.size() + " values, got " + actual.size() + ", first difference at " + first;
        if (expected.size() <= 10 && actual.size() <= 10) {
            return detail + ": expected " + expected + " but was " + actual;
        }
        return detail
            + ": expected "
            + (first < expected.size() ? expected.get(first) : "end")
            + " but was "
            + (first < actual.size() ? actual.get(first) : "end");
    }

    private static List<Object> distinctValues(Scenario scenario, int count) {
        final List<Object> values = new ArrayList<>();
        final List<String> seen = new ArrayList<>();
        for (int attempt = 0; attempt < count * 20 && values.size() < count; attempt++) {
            final Object value = scenario.values().get();
            final String canonical = scenario.canonical().apply(value);
            if (seen.contains(canonical) == false) {
                seen.add(canonical);
                values.add(value);
            }
        }
        assertTrue("the scenario must offer two distinct values", values.size() >= 2);
        return values;
    }

    private static List<Object> repeatedValues(List<Object> values, int count) {
        final List<Object> repeated = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            repeated.add(i < values.size() * 2 ? values.get(i % values.size()) : values.get(randomIntBetween(0, values.size() - 1)));
        }
        return repeated;
    }

    @SuppressWarnings({ "unchecked", "rawtypes" })
    private static int compareNaturally(Scenario scenario, Object a, Object b) {
        if (a instanceof Number x && b instanceof Number y) {
            return new BigDecimal(x.toString()).compareTo(new BigDecimal(y.toString()));
        }
        if (a instanceof Comparable comparable && a.getClass() == b.getClass()) {
            return comparable.compareTo(b);
        }
        return scenario.canonical().apply(a).compareTo(scenario.canonical().apply(b));
    }
}
