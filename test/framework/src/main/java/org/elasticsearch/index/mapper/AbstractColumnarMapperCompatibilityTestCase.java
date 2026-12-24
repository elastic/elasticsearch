/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.mapper;

import org.apache.lucene.analysis.TokenStream;
import org.apache.lucene.analysis.tokenattributes.TermToBytesRefAttribute;
import org.apache.lucene.document.FieldType;
import org.apache.lucene.document.KnnByteVectorField;
import org.apache.lucene.document.KnnFloatVectorField;
import org.apache.lucene.document.NumericDocValuesField;
import org.apache.lucene.document.column.BinaryColumn;
import org.apache.lucene.document.column.BytesRefValuesCursor;
import org.apache.lucene.document.column.Column;
import org.apache.lucene.document.column.ColumnBatch;
import org.apache.lucene.document.column.LongColumn;
import org.apache.lucene.document.column.LongTupleCursor;
import org.apache.lucene.document.column.LongValuesCursor;
import org.apache.lucene.document.column.ObjectTupleCursor;
import org.apache.lucene.document.column.TokenStreamColumn;
import org.apache.lucene.document.column.VectorColumn;
import org.apache.lucene.index.DocValuesType;
import org.apache.lucene.index.IndexOptions;
import org.apache.lucene.index.IndexableField;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.FixedBitSet;
import org.apache.lucene.util.NumericUtils;
import org.elasticsearch.action.bulk.BulkItemRequest;
import org.elasticsearch.action.bulk.BulkShardBatch;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.cluster.metadata.MappingMetadata;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.MockPageCacheRecycler;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.escf.ColumnarPayloadColumn;
import org.elasticsearch.escf.EscfBatch;
import org.elasticsearch.escf.EscfEncoder;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.engine.Engine;
import org.elasticsearch.index.engine.EngineBatch;
import org.elasticsearch.index.engine.EngineTestCase;
import org.elasticsearch.index.mapper.vectors.DenseVectorFieldMapper;
import org.elasticsearch.plugins.internal.DocumentParsingProvider;
import org.elasticsearch.plugins.internal.XContentMeteringParserDecorator;
import org.elasticsearch.sourcebatch.MappedColumns;
import org.elasticsearch.sourcebatch.SourceRowCursor;
import org.elasticsearch.sourcebatch.SourceRowXContentParser;
import org.elasticsearch.sourcebatch.SourceSchema;
import org.elasticsearch.transport.BytesRefRecycler;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentType;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

/**
 * Abstract base for compatibility tests that verify the columnar batch-mapping path produces the
 * same Lucene fields as the conventional x-content parse path for the same documents.
 * <p>
 * Subclasses write {@code public void testXxx()} methods and call
 * {@link #assertColumnarMatchesXContent(XContentBuilder, Settings, Batch...)} directly, passing
 * their own mapping, index settings, and batches. This allows a single subclass to define multiple
 * independent tests with different mappings (e.g. one per routing variant).
 *
 * @see MetadataFieldMapper#preColumnarParse(BatchMappingContext)
 * @see MetadataFieldMapper#postColumnarParse(BatchMappingContext)
 * @see MappedColumns#rowCursor()
 * @see MappedColumns#toColumnBatch()
 */
public abstract class AbstractColumnarMapperCompatibilityTestCase extends MapperServiceTestCase {

    /**
     * A single document input for a compatibility scenario.
     */
    // We can add an x-content builder variant of this if String is too simple for complex scenarios.
    protected record Doc(String id, @Nullable String routing, long seqNo, long version, String source, @Nullable BytesRef tsid) {}

    /**
     * A named batch of documents that are mapped together in a single columnar pass, then
     * compared individually against x-content parse results.
     *
     * @param primaryTerm the primary term the "engine" will assign to every document in the batch
     */
    protected record Batch(String name, long primaryTerm, List<Doc> docs) {}

    /**
     * Which ESCF encode path produces the source columns for a scenario. The two encoders assign
     * element types independently, so the same JSON can yield different column kinds; tests that
     * care about the mapper's reaction to a column kind pick the encoder explicitly instead of
     * inheriting whatever the ambient feature flag selects.
     */
    protected enum SourceEncoder {
        JACKSON(false),
        SIMD(true);

        private final boolean allowSimd;

        SourceEncoder(boolean allowSimd) {
            this.allowSimd = allowSimd;
        }

        /** Whether this encoder runs in the current build: simdjson needs its native library and feature flag. */
        public boolean isAvailable() {
            return this == JACKSON || EscfEncoder.isSimdEnabled();
        }

        /** The encoders a differential test can run in this build, in declaration order. */
        public static List<SourceEncoder> available() {
            return Arrays.stream(values()).filter(SourceEncoder::isAvailable).toList();
        }
    }

    /**
     * Runs the parity check for the given mapping, index settings, and scenarios. Builds a
     * {@link MapperService} from the supplied mapping and settings, then calls
     * {@link #assertScenario} for each scenario.
     */
    protected final void assertColumnarMatchesXContent(XContentBuilder mapping, Settings indexSettings, Batch... scenarios)
        throws IOException {
        assertColumnarMatchesXContent(mapping, indexSettings, SourceEncoder.SIMD, scenarios);
    }

    /**
     * Runs the parity check with {@code encoder} producing the source columns, for tests that must
     * pin the encode path rather than inherit the ambient one.
     */
    protected final void assertColumnarMatchesXContent(
        XContentBuilder mapping,
        Settings indexSettings,
        SourceEncoder encoder,
        Batch... scenarios
    ) throws IOException {
        assertColumnarMatchesXContent(mapping, indexSettings, encoder, randomBoolean(), scenarios);
    }

    /**
     * Runs the parity check with {@code encoder} producing the source columns. With {@code floatElementsFromMapping}, the encoder
     * parses the elements of the mapping's float vectors as floats, as the coordinating node does for the fields an index already
     * maps; without it, it parses them as it does for fields the coordinating node does not know yet. The other entry points pick
     * one at random, as both must match the row path; tests that depend on one pin it here.
     */
    protected final void assertColumnarMatchesXContent(
        XContentBuilder mapping,
        Settings indexSettings,
        SourceEncoder encoder,
        boolean floatElementsFromMapping,
        Batch... scenarios
    ) throws IOException {
        assertColumnarMatchesXContent(mapping, indexSettings, encoder, floatElementsFromMapping, List.of(), false, scenarios);
    }

    // Parity check for batches that are one shard's part of a bulk. The documents of otherShardSources go to another shard of the
    // same bulk, through the same encoder, so that the batch has a column for each of their fields without a value in it.
    protected final void assertColumnarMatchesXContent(
        XContentBuilder mapping,
        Settings indexSettings,
        List<String> otherShardSources,
        Batch... scenarios
    ) throws IOException {
        assertColumnarMatchesXContent(mapping, indexSettings, SourceEncoder.SIMD, randomBoolean(), otherShardSources, false, scenarios);
    }

    private void assertColumnarMatchesXContent(
        XContentBuilder mapping,
        Settings indexSettings,
        SourceEncoder encoder,
        boolean floatElementsFromMapping,
        List<String> otherShardSources,
        boolean rowPathReference,
        Batch... scenarios
    ) throws IOException {
        final MapperService mapperService = createMapperService(indexSettings, mapping);
        for (Batch scenario : scenarios) {
            assertScenario(mapperService, scenario, encoder, floatElementsFromMapping, otherShardSources, rowPathReference);
        }
        final Settings columnarStored = withColumnarStoredSource(indexSettings);
        if (columnarStored != null) {
            final MapperService columnarStoredService = createMapperService(columnarStored, mapping);
            for (Batch scenario : scenarios) {
                assertScenario(columnarStoredService, scenario, encoder, floatElementsFromMapping, otherShardSources, rowPathReference);
            }
        }
    }

    /**
     * Like {@link #assertColumnarMatchesXContent(XContentBuilder, Settings, Batch...)} but with an explicit index version,
     * for testing pre-gate BWC behaviour.
     */
    protected final void assertColumnarMatchesXContent(
        IndexVersion indexVersion,
        XContentBuilder mapping,
        Settings indexSettings,
        Batch... scenarios
    ) throws IOException {
        final boolean floatElementsFromMapping = randomBoolean();
        final MapperService mapperService = createMapperService(indexVersion, indexSettings, mapping);
        for (Batch scenario : scenarios) {
            assertScenario(mapperService, scenario, SourceEncoder.SIMD, floatElementsFromMapping, List.of(), false);
        }
        final Settings columnarStored = withColumnarStoredSource(indexSettings);
        if (columnarStored != null) {
            final MapperService columnarStoredService = createMapperService(indexVersion, columnarStored, mapping);
            for (Batch scenario : scenarios) {
                assertScenario(columnarStoredService, scenario, SourceEncoder.SIMD, floatElementsFromMapping, List.of(), false);
            }
        }
    }

    /**
     * Like {@link #assertColumnarMatchesXContent(XContentBuilder, Settings, SourceEncoder, Batch...)}, but the reference is parsed as
     * {@code TransportShardBulkAction} parses a batch that falls back: each document in place from its row of the batch, with
     * {@code SourceRowXContentParser}, instead of from its JSON bytes. Use it where the two parses differ, so that the batch path is
     * held to what a fallback of the same documents indexes. The known differences are that a number too large for a long is a string
     * in a row (https://github.com/elastic/elasticsearch/issues/169525), and that a floating point number is a double however the mapper reads it.
     */
    protected final void assertColumnarMatchesRowPath(
        XContentBuilder mapping,
        Settings indexSettings,
        SourceEncoder encoder,
        Batch... scenarios
    ) throws IOException {
        assertColumnarMatchesXContent(mapping, indexSettings, encoder, randomBoolean(), List.of(), true, scenarios);
    }

    /** As {@link #assertColumnarMatchesRowPath(XContentBuilder, Settings, SourceEncoder, Batch...)}, with the default encoder. */
    protected final void assertColumnarMatchesRowPath(XContentBuilder mapping, Settings indexSettings, Batch... scenarios)
        throws IOException {
        assertColumnarMatchesRowPath(mapping, indexSettings, SourceEncoder.SIMD, scenarios);
    }

    /**
     * Whether every scenario also runs on an index that uses {@code columnar_stored} source. That mode builds {@code _source} from the
     * mapped fields, so it turns each mapper's parity test into a check that its fields round-trip through the whole-document blob as
     * well. Override to {@code false} only for a mapper that cannot take part, and say why.
     */
    protected boolean alsoRunWithColumnarStoredSource() {
        return true;
    }

    /**
     * Returns {@code indexSettings} with {@code columnar_stored} source, or {@code null} when the scenarios should not run that way: the
     * subclass opted out, the index mode does not support the mode, or the test already picks a source mode of its own.
     */
    private Settings withColumnarStoredSource(Settings indexSettings) {
        if (alsoRunWithColumnarStoredSource() == false
            || IndexSettings.INDEX_MAPPER_SOURCE_MODE_SETTING.exists(indexSettings)
            || IndexSettings.MODE.get(indexSettings).supportedSourceModes().contains(SourceFieldMapper.Mode.COLUMNAR_STORED) == false) {
            return null;
        }
        return Settings.builder()
            .put(indexSettings)
            .put(IndexSettings.INDEX_MAPPER_SOURCE_MODE_SETTING.getKey(), SourceFieldMapper.Mode.COLUMNAR_STORED.toString())
            .build();
    }

    /**
     * Runs only {@code field}'s leaf {@link FieldMapper#mapColumnBatch} over the given JSON sources,
     * discarding any columns produced. Intended exclusively for bail-out tests — scenarios where
     * {@code mapColumnBatch} is expected to throw {@link UnsupportedOperationException} so
     * {@code ShardBatchMapper} falls back to the row path.
     *
     * <p>Columns produced by a successful call are intentionally not returned. Any validation of
     * correct column output must go through {@link #assertColumnarMatchesXContent}, which verifies
     * parity with the x-content parse path.
     */
    protected final void mapColumnarLeaf(MapperService mapperService, String field, String... sources) throws IOException {
        mapColumnarLeaf(mapperService, field, SourceEncoder.SIMD, sources);
    }

    /**
     * Runs a bail-out check with {@code encoder} producing the source column. A column kind the
     * mapper refuses depends on the encode path, so a test asserting the refusal must pin it.
     *
     * <p>Unlike {@link #assertColumnarMatchesXContent}, this deliberately bypasses {@code ShardBatchMapper.resolveMappers} and calls
     * the named field's mapper directly: it checks the mapper's own refusal, which resolution would otherwise pre-empt or hide.
     */
    protected final void mapColumnarLeaf(MapperService mapperService, String field, SourceEncoder encoder, String... sources)
        throws IOException {
        final int docCount = sources.length;
        final BytesReference[] sourceBytesArray = new BytesReference[docCount];
        final IndexRequest[] requests = new IndexRequest[docCount];
        for (int i = 0; i < docCount; i++) {
            sourceBytesArray[i] = new BytesArray(sources[i].getBytes(StandardCharsets.UTF_8));
            requests[i] = new IndexRequest("test-index").id("d" + i).source(sourceBytesArray[i], XContentType.JSON);
        }
        final MappingLookup mappingLookup = mapperService.mappingLookup();
        final IndexSettings indexSettings = mapperService.getIndexSettings();
        try (
            BatchMappingContext ctx = new BatchMappingContext(
                EngineTestCase.initFromRequests(requests),
                mappingLookup,
                indexSettings,
                new BytesRefRecycler(new MockPageCacheRecycler(Settings.EMPTY))
            );
            EscfBatch escfBatch = encode(Arrays.asList(sourceBytesArray), List.of(), encoder, floatElementPaths(mapperService))
        ) {
            final SourceSchema schema = escfBatch.schema();
            for (int c = 0; c < schema.leafCount(); c++) {
                final String path = schema.getFullPath(c);
                if (path.equals(field) == false) {
                    continue;
                }
                final Mapper mapper = mappingLookup.getMapper(path);
                if (mapper instanceof FieldMapper fm) {
                    fm.mapColumnBatch(ctx, escfBatch.column(c));
                }
            }
        }
    }

    /** Creates a {@link Doc} with no routing and version {@code 1}. */
    protected static Doc doc(String id, long seqNo, String source) {
        return new Doc(id, null, seqNo, 1L, source, null);
    }

    /** Creates a {@link Doc} with a routing value and version {@code 1}. */
    protected static Doc doc(String id, @Nullable String routing, long seqNo, String source) {
        return new Doc(id, routing, seqNo, 1L, source, null);
    }

    /** Creates a {@link Doc} with explicit routing, seqNo, and version. */
    protected static Doc doc(String id, @Nullable String routing, long seqNo, long version, String source) {
        return new Doc(id, routing, seqNo, version, source, null);
    }

    protected static Doc doc(String id, @Nullable String routing, @Nullable BytesRef tsid, long seqNo, String source) {
        return new Doc(id, routing, seqNo, 1L, source, tsid);
    }

    /** Creates a {@link Batch} with an explicit primary term from a varargs array of {@link Doc}s. */
    protected static Batch batch(String name, long primaryTerm, Doc... docs) {
        return new Batch(name, primaryTerm, List.of(docs));
    }

    /**
     * Maps the scenario's documents through both paths and asserts field-set equality for each
     * document.
     *
     * <p>The harness plays the role of {@code InternalEngine}: it assigns deterministic
     * {@code (seqNo, primaryTerm, version)} values to both paths after parsing, exactly as
     * {@code InternalEngine} does at indexing time.
     */
    private void assertScenario(
        MapperService mapperService,
        Batch scenario,
        SourceEncoder encoder,
        boolean floatElementsFromMapping,
        List<String> otherShardSources,
        boolean rowPathReference
    ) throws IOException {
        final List<Doc> docs = scenario.docs();
        final int docCount = docs.size();

        // Build source bytes once so both paths see the same JSON.
        final BytesReference[] sourceBytesArray = new BytesReference[docCount];
        for (int i = 0; i < docCount; i++) {
            sourceBytesArray[i] = new BytesArray(docs.get(i).source().getBytes(StandardCharsets.UTF_8));
        }

        final IndexRequest[] requests = buildIndexRequests(docs, sourceBytesArray);
        final MappingLookup mappingLookup = mapperService.mappingLookup();
        final IndexSettings indexSettings = mapperService.getIndexSettings();
        try (
            BatchMappingContext ctx = new BatchMappingContext(
                EngineTestCase.initFromRequests(requests),
                mappingLookup,
                indexSettings,
                new BytesRefRecycler(new MockPageCacheRecycler(Settings.EMPTY))
            )
        ) {
            try (
                EscfBatch escfBatch = encode(
                    Arrays.asList(sourceBytesArray),
                    otherShardSources.stream().<BytesReference>map(BytesArray::new).toList(),
                    encoder,
                    floatElementsFromMapping ? floatElementPaths(mapperService) : Set.of()
                )
            ) {
                // Resolve the schema leaves exactly as production does, so the harness exercises every fallback decision that
                // ShardBatchMapper makes before it calls a mapper, not just the mapper's own behaviour.
                final ShardBatchMapper.BatchMapperResolution resolution = ShardBatchMapper.resolveMappers(
                    escfBatch,
                    mappingLookup,
                    indexSettings
                );
                if (resolution == null) {
                    batchRefused(
                        scenario,
                        "Batch ["
                            + scenario.name()
                            + "]: ShardBatchMapper.resolveMappers refused this mapping and schema, so production would fall back to the "
                            + "row path for it; test data must only include batches the batch path accepts. "
                            + describeRefusal(mappingLookup, indexSettings, escfBatch)
                    );
                    return;
                }
                // Map the batch exactly as production does: the metadata mappers before and after the field mappers, the group mappers
                // and the nested children. resolveMappers has already refused the batch if any of them cannot take part.
                try {
                    ShardBatchMapper.mapInto(ctx, escfBatch, resolution);
                } catch (IOException | RuntimeException e) {
                    // ShardBatchMapper.mapColumnBatch falls back to the row path on any exception and logs each as a warning, but a
                    // mapper refuses a batch on purpose only with these two; any other exception is a crash, so it fails the test
                    boolean refusal = e instanceof UnsupportedOperationException || e instanceof IllegalArgumentException;
                    if (mapperExceptionIsFallback() == false || refusal == false) {
                        throw e;
                    }
                    batchRefused(
                        scenario,
                        "Batch [" + scenario.name() + "]: a mapper threw, so production would fall back to the row path: " + e
                    );
                    return;
                }

                // Apply engine values to the backing byte arrays before reading via either cursor path.
                final MappedColumns mc = ctx.columns();
                mc.fillPrimaryTerm(scenario.primaryTerm());
                for (int i = 0; i < docCount; i++) {
                    mc.setSeqNo(i, docs.get(i).seqNo());
                    mc.setVersion(i, docs.get(i).version());
                }

                // The expected blocks from x-content: the nested children of each document, then its root.
                final IndexVersion indexVersionCreated = indexSettings.getIndexVersionCreated();
                final List<DocBlock> xcBlocks = new ArrayList<>(docCount);
                final SourceRowCursor rows = escfBatch.rowCursor();
                for (int i = 0; i < docCount; i++) {
                    final Doc doc = docs.get(i);
                    // When the doc carries a coordinator-computed tsid (time-series path), pass it to
                    // SourceToParse so the row-path DocumentParser reads the same tsid bytes via
                    // SourceToParse#tsid() rather than re-building it from source dimensions.
                    final SourceToParse sourceToParse;
                    if (rowPathReference) {
                        sourceToParse = new SourceToParse(
                            doc.id(),
                            new RowSource(
                                SourceRowXContentParser.buildSchemaTree(escfBatch.schema()),
                                rows.advanceTo(i),
                                XContentType.JSON
                            ),
                            doc.routing(),
                            Map.of(),
                            Map.of(),
                            XContentMeteringParserDecorator.NOOP,
                            doc.tsid()
                        );
                    } else if (doc.tsid() != null) {
                        sourceToParse = new SourceToParse(
                            doc.id(),
                            new BytesSource(sourceBytesArray[i], XContentType.JSON, true),
                            doc.routing(),
                            Map.of(),
                            Map.of(),
                            XContentMeteringParserDecorator.NOOP,
                            doc.tsid()
                        );
                    } else {
                        sourceToParse = new SourceToParse(doc.id(), sourceBytesArray[i], XContentType.JSON, doc.routing());
                    }
                    final ParsedDocument pd;
                    try {
                        pd = mapperService.documentMapper().parse(sourceToParse);
                    } catch (RuntimeException e) {
                        // the batch path mapped this batch without refusing it or throwing, so the two paths disagree on this document
                        throw new AssertionError(
                            "Batch ["
                                + scenario.name()
                                + "] doc["
                                + i
                                + "] id=["
                                + doc.id()
                                + "] source="
                                + doc.source()
                                + ": the batch path accepted this document but the row path rejected it",
                            e
                        );
                    }
                    if (rowPathReference) {
                        useJsonSourceSize(pd, sourceBytesArray[i].length());
                    }
                    // Apply the same engine values as the columnar path (mirrors InternalEngine lines 1910-1911).
                    pd.updateSeqID(doc.seqNo(), scenario.primaryTerm());
                    pd.version().setLongValue(doc.version());
                    assertEquals(
                        "Batch [" + scenario.name() + "] doc[" + i + "]: the root document must be the last of the parsed documents",
                        pd.rootDoc(),
                        pd.docs().getLast()
                    );
                    xcBlocks.add(toBlock(pd.docs(), indexVersionCreated));
                }

                // Compare the blocks that the block cursor hands to the engine's row write with x-content.
                final MappedColumns.BlockCursor blockCursor = mc.blockCursor();
                for (int i = 0; i < docCount; i++) {
                    assertBlocksEqual(
                        xcBlocks.get(i),
                        actualBlock(blockCursor, indexVersionCreated),
                        "Batch ["
                            + scenario.name()
                            + "] doc["
                            + i
                            + "] id=["
                            + docs.get(i).id()
                            + "] source="
                            + docs.get(i).source()
                            + ": x-content vs block cursor"
                    );
                }

                // A column batch has one Lucene document per row and no place for nested children yet, so documents with children are
                // only compared through the row cursor. Phase 2 of elastic/elasticsearch#167077 adds the block layout and removes this.
                if (xcBlocks.stream().anyMatch(DocBlock::hasChildren)) {
                    return;
                }

                // Compare the column batch with the x-content roots.
                final List<List<FieldDescriptor>> descsPerDoc = new ArrayList<>(docCount);
                for (int i = 0; i < docCount; i++) {
                    descsPerDoc.add(new ArrayList<>());
                }
                populateColumnBatchDescriptors(mc, descsPerDoc);
                for (int i = 0; i < docCount; i++) {
                    assertFieldSetsEqual(
                        xcBlocks.get(i).root(),
                        descsPerDoc.get(i),
                        "Batch ["
                            + scenario.name()
                            + "] doc["
                            + i
                            + "] id=["
                            + docs.get(i).id()
                            + "] source="
                            + docs.get(i).source()
                            + ": x-content vs column-batch field sets differ"
                    );
                }

                assertFilteredColumnBatchHoldsRemainingDocs(mc, docCount, scenario.name());
            }
        }
    }

    /**
     * A row reports the size of its encoded values as its source size, a stand-in that differs from the length of the JSON, which the
     * batch records. The size says nothing about the fields under test, so the row-path reference takes the exact length.
     */
    private static void useJsonSourceSize(ParsedDocument parsed, int jsonLength) {
        final List<IndexableField> fields = parsed.rootDoc().getFields();
        for (int f = 0; f < fields.size(); f++) {
            if (fields.get(f).name().equals(SourceFieldMapper.RECOVERY_SOURCE_SIZE_NAME)) {
                fields.set(f, new NumericDocValuesField(SourceFieldMapper.RECOVERY_SOURCE_SIZE_NAME, jsonLength));
            }
        }
    }

    /**
     * The paths whose array elements the coordinating node encodes as floats for this mapping, read from the mapping as
     * {@code BulkBatchEncoders} reads them, so that the harness encodes the batch as production does.
     */
    private static Set<String> floatElementPaths(MapperService mapperService) {
        final DocumentMapper documentMapper = mapperService.documentMapper();
        return documentMapper == null || DenseVectorFieldMapper.sourceMayKeepVectorText(mapperService.getIndexSettings().getSettings())
            ? Set.of()
            : DenseVectorFieldMapper.floatElementPaths(
                new MappingMetadata(documentMapper).sourceAsMap(),
                mapperService.getIndexSettings().sourceKeepMode()
            );
    }

    /**
     * Called when {@code ShardBatchMapper.resolveMappers} refuses a scenario, or a mapper throws while mapping it and
     * {@link #mapperExceptionIsFallback()} is true, so production would fall back to the row path for it. Fails by default, since
     * hand-written scenarios must only include batches the batch path accepts. A subclass that generates its scenarios can override
     * this to skip the refused ones instead.
     */
    protected void batchRefused(Batch scenario, String message) {
        throw new AssertionError(message);
    }

    /**
     * Whether an {@link UnsupportedOperationException} or {@link IllegalArgumentException} thrown by a mapper is reported through
     * {@link #batchRefused} like a refusal, as production treats it, instead of propagating to the test. Any other exception is a crash and
     * always propagates. False by default so tests that expect a specific exception keep seeing it.
     */
    protected boolean mapperExceptionIsFallback() {
        return false;
    }

    // Encodes sources as partition 0 of an encoder that also gets otherShardSources, in partition 1. The partitions share one schema,
    // so the returned batch has the leaves of both, as a shard's batch of a bulk does.
    private static EscfBatch encode(
        List<BytesReference> sources,
        List<BytesReference> otherShardSources,
        SourceEncoder encoder,
        Set<String> floatElementPaths
    ) throws IOException {
        // The coordinating node keeps the elements at float element paths in 4-byte children once every node supports them,
        // and in 8-byte children before; the shard must index the same either way.
        try (
            EscfEncoder escfEncoder = new EscfEncoder(
                BytesRefRecycler.NON_RECYCLING_INSTANCE,
                encoder.allowSimd,
                floatElementPaths,
                randomBoolean()
            )
        ) {
            // a leaf that the other shard adds first is filled with absent rows per document, one it adds last is backfilled
            final boolean otherShardFirst = randomBoolean();
            if (otherShardFirst) {
                for (BytesReference source : otherShardSources) {
                    escfEncoder.addDocument(source, XContentType.JSON, 1);
                }
            }
            for (BytesReference source : sources) {
                escfEncoder.addDocument(source, XContentType.JSON, 0);
            }
            if (otherShardFirst == false) {
                for (BytesReference source : otherShardSources) {
                    escfEncoder.addDocument(source, XContentType.JSON, 1);
                }
            }
            return escfEncoder.buildPartition(0);
        }
    }

    /**
     * The Lucene documents of one input document, as the engine writes them in one block: the nested children grouped by
     * {@code _nested_path}, each group in source order, then the root.
     *
     * @param childrenByNestedPath the field sets of the children of each nested path; empty without children
     * @param root the field set of the root document
     */
    private record DocBlock(Map<String, List<List<FieldDescriptor>>> childrenByNestedPath, List<FieldDescriptor> root) {

        boolean hasChildren() {
            return childrenByNestedPath.isEmpty() == false;
        }
    }

    /** Groups the documents of a parsed document: the last one is the root, and the others are children grouped by {@code _nested_path}. */
    private static DocBlock toBlock(List<LuceneDocument> documents, IndexVersion indexVersionCreated) {
        final String nestedPathField = NestedPathFieldMapper.name(indexVersionCreated);
        final Map<String, List<List<FieldDescriptor>>> children = new TreeMap<>();
        for (LuceneDocument child : documents.subList(0, documents.size() - 1)) {
            final List<FieldDescriptor> descriptors = toDescriptors(child.getFields());
            final List<BytesRef> paths = descriptors.stream()
                .filter(d -> d.name().equals(nestedPathField))
                .map(d -> d.bytesValue())
                .toList();
            assertEquals("a nested child document must have exactly one [" + nestedPathField + "] field: " + descriptors, 1, paths.size());
            children.computeIfAbsent(paths.getFirst().utf8ToString(), p -> new ArrayList<>()).add(descriptors);
        }
        return new DocBlock(children, toDescriptors(documents.getLast().getFields()));
    }

    /** Reads the next block from the block cursor: the children of the document, then the document. */
    private static DocBlock actualBlock(MappedColumns.BlockCursor blockCursor, IndexVersion indexVersionCreated) {
        return toBlock(blockCursor.advance(), indexVersionCreated);
    }

    /** Asserts that two blocks have the same nested paths, the same children for each path in source order, and the same root. */
    private void assertBlocksEqual(DocBlock expected, DocBlock actual, String message) {
        assertEquals(message + ": nested paths", expected.childrenByNestedPath().keySet(), actual.childrenByNestedPath().keySet());
        for (Map.Entry<String, List<List<FieldDescriptor>>> entry : expected.childrenByNestedPath().entrySet()) {
            final String path = entry.getKey();
            final List<List<FieldDescriptor>> expectedChildren = entry.getValue();
            final List<List<FieldDescriptor>> actualChildren = actual.childrenByNestedPath().get(path);
            assertEquals(message + ": number of children of nested path [" + path + "]", expectedChildren.size(), actualChildren.size());
            for (int c = 0; c < expectedChildren.size(); c++) {
                assertFieldSetsEqual(
                    expectedChildren.get(c),
                    actualChildren.get(c),
                    message + ": field sets of child [" + c + "] of nested path [" + path + "] differ"
                );
            }
        }
        assertFieldSetsEqual(expected.root(), actual.root(), message + ": root field sets differ");
    }

    /** The shard state that {@link ShardBatchMapper#mapColumnBatch} reads, without a live shard. */
    private record TestShardContext(MapperService mapperService, IndexSettings indexSettings) implements BatchMappingShardContext {

        @Override
        public long getOperationPrimaryTerm() {
            return 1L;
        }

        @Override
        public long getRelativeTimeInNanos() {
            return System.nanoTime();
        }
    }

    /**
     * Asserts that the batch path does not take these documents, so production indexes them through the sequential path. The batch
     * path can refuse in {@code resolveMappers} or in {@code mapColumnBatch}, which returns {@code null} for the data. Both are
     * accepted, so a test does not depend on where Phase 1 of elastic/elasticsearch#167077 moves the refusal.
     *
     * @return where the batch path refused
     */
    protected final BatchRefusal assertBatchPathRefuses(MapperService mapperService, SourceEncoder encoder, String... sources)
        throws IOException {
        final List<BytesReference> sourceBytes = Arrays.stream(sources)
            .<BytesReference>map(s -> new BytesArray(s.getBytes(StandardCharsets.UTF_8)))
            .toList();
        final MappingLookup mappingLookup = mapperService.mappingLookup();
        final IndexSettings indexSettings = mapperService.getIndexSettings();
        try (EscfBatch escfBatch = encode(sourceBytes, List.of(), encoder, floatElementPaths(mapperService))) {
            final ShardBatchMapper.BatchMapperResolution resolution = ShardBatchMapper.resolveMappers(
                escfBatch,
                mappingLookup,
                indexSettings
            );
            if (resolution == null) {
                return BatchRefusal.RESOLVE_MAPPERS;
            }
            final BulkItemRequest[] items = new BulkItemRequest[sources.length];
            for (int i = 0; i < items.length; i++) {
                items[i] = new BulkItemRequest(i, new IndexRequest("test-index").id("d" + i).source(BytesArray.EMPTY, XContentType.JSON));
            }
            BulkShardBatch.attachBatchToItems(escfBatch, items);
            final EngineBatch mapped = ShardBatchMapper.mapColumnBatch(
                items,
                escfBatch,
                new TestShardContext(mapperService, indexSettings),
                0,
                resolution,
                Engine.Operation.Origin.PRIMARY,
                new BytesRefRecycler(new MockPageCacheRecycler(Settings.EMPTY)),
                DocumentParsingProvider.EMPTY_INSTANCE
            );
            if (mapped != null) {
                mapped.close();
                fail("the batch path mapped documents that production must index through the sequential path: " + Arrays.toString(sources));
            }
            return BatchRefusal.MAP_COLUMN_BATCH;
        }
    }

    /** Where the batch path refused documents, see {@link #assertBatchPathRefuses}. */
    protected enum BatchRefusal {
        /** {@code resolveMappers} refused the mapping and schema. */
        RESOLVE_MAPPERS,
        /** {@code resolveMappers} accepted them and {@code mapColumnBatch} returned {@code null} for the data. */
        MAP_COLUMN_BATCH
    }

    /**
     * Best-effort explanation of why {@code resolveMappers} refused a batch, which it reports only at DEBUG level: names the metadata
     * mappers, field mappers and unresolved leaves that block the batch path. Empty-handed, it points at the debug log instead.
     */
    private static String describeRefusal(MappingLookup mappingLookup, IndexSettings indexSettings, EscfBatch batch) {
        final SourceSchema schema = batch.schema();
        final List<String> causes = new ArrayList<>();
        for (MetadataFieldMapper m : mappingLookup.getMapping().getSortedMetadataMappers()) {
            if (m.supportsColumnarMetadataParse(indexSettings) == false) {
                causes.add("metadata mapper [" + m.typeName() + "] does not support columnar parse");
            }
        }
        final Map<FieldMapper, Set<SubFieldPath>> groupPaths = new LinkedHashMap<>();
        for (int c = 0; c < schema.leafCount(); c++) {
            // resolveMappers does not look at a column without values, so it is not a cause.
            if (batch.column(c).hasPresentDoc() == false) {
                continue;
            }
            final String path = schema.getFullPath(c);
            final Mapper mapper = mappingLookup.getMapper(path);
            if (mapper instanceof FieldMapper fm) {
                if (fm.supportsColumnarParse(indexSettings, Set.of()) == false) {
                    causes.add("field [" + path + "] has mapper [" + fm.typeName() + "] that does not support columnar parse");
                }
            } else if (mapper == null) {
                if (ColumnGroupResolver.findColumnGroup(path, mappingLookup) instanceof ColumnGroupResolver.ColumnGroupLookup.Owned owned) {
                    final ColumnGroupResolver.GroupLeaf groupLeaf = ColumnGroupResolver.locate(schema, c, path.length(), owned.ownerPath());
                    groupPaths.computeIfAbsent(owned.mapper(), m -> new HashSet<>()).add(groupLeaf.relativePath());
                    if (groupLeaf.ownerObject() < 0) {
                        causes.add("leaf [" + path + "] is not in an object at the group mapper's path [" + owned.ownerPath() + "]");
                    }
                } else {
                    causes.add("leaf [" + path + "] has no mapper");
                }
            } else {
                causes.add("leaf [" + path + "] resolves to a non-field mapper");
            }
        }
        groupPaths.forEach((mapper, paths) -> {
            if (mapper.supportsColumnarParse(indexSettings, paths) == false) {
                causes.add(
                    "field ["
                        + mapper.fullPath()
                        + "] has mapper ["
                        + mapper.typeName()
                        + "] that does not support columnar parse of paths "
                // sorted only so that the message is stable
                        + paths.stream().map(SubFieldPath::toString).sorted().toList()
                );
            }
        });
        return causes.isEmpty()
            ? "No single leaf or mapper explains it; enable DEBUG logging for ShardBatchMapper to see the reason."
            : "Candidate causes: " + String.join("; ", causes) + ".";
    }

    /**
     * The type {@code column} gives {@code doc}. A doc-values payload carrying a document that indexed nothing reports the field's
     * index options itself, so the type is not the column's for every document it covers.
     */
    private static FieldType typeFor(Column column, int doc) {
        final FieldType type = new FieldType(
            column instanceof ColumnarPayloadColumn payload ? payload.fieldTypeFor(doc) : column.fieldType()
        );
        type.freeze();
        return type;
    }

    private void populateColumnBatchDescriptors(MappedColumns mc, List<List<FieldDescriptor>> perDoc) {
        final ColumnBatch batch = mc.toColumnBatch();
        for (Column column : batch.columns()) {
            final FieldType ft = new FieldType(column.fieldType());
            ft.freeze();
            final String name = column.name();
            // Sparse columns must use tuples() (values() is undefined for absent rows).
            // For dense columns, randomly choose between the tuples and values cursor families
            // so both get exercised. Since tuples() is already verified against x-content, any
            // divergence between the two families will surface as a test failure.
            boolean isSparse = column.density() == Column.Density.SPARSE;
            if (column instanceof LongColumn longColumn) {
                if (isSparse || randomBoolean()) {
                    final LongTupleCursor cursor = longColumn.tuples();
                    for (int doc = cursor.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = cursor.nextDoc()) {
                        perDoc.get(doc).add(new FieldDescriptor(name, ft, cursor.longValue(), null));
                    }
                } else {
                    final LongValuesCursor cursor = longColumn.values();
                    final int size = cursor.size();
                    if (randomBoolean()) {
                        for (int doc = 0; doc < size; doc++) {
                            perDoc.get(doc).add(new FieldDescriptor(name, ft, cursor.nextLong(), null));
                        }
                    } else {
                        final long[] vals = new long[size];
                        cursor.fillDocValues(vals, 0, size);
                        for (int doc = 0; doc < size; doc++) {
                            perDoc.get(doc).add(new FieldDescriptor(name, ft, vals[doc], null));
                        }
                    }
                }
            } else if (column instanceof BinaryColumn binaryColumn) {
                if (isSparse || randomBoolean()) {
                    final ObjectTupleCursor<BytesRef> cursor = binaryColumn.tuples();
                    for (int doc = cursor.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = cursor.nextDoc()) {
                        perDoc.get(doc).add(new FieldDescriptor(name, typeFor(column, doc), null, BytesRef.deepCopyOf(cursor.value())));
                    }
                } else {
                    final BytesRefValuesCursor cursor = binaryColumn.values();
                    for (int doc = 0; doc < cursor.size(); doc++) {
                        perDoc.get(doc).add(new FieldDescriptor(name, typeFor(column, doc), null, BytesRef.deepCopyOf(cursor.nextValue())));
                    }
                }
            } else if (column instanceof TokenStreamColumn) {
                // inverted-index-only; no doc values to compare
            } else if (column instanceof VectorColumn<?> vectorColumn) {
                // Vectors are single-valued and have no dense bulk-fill cursor, so the tuple cursor is the only one to read.
                final ObjectTupleCursor<?> cursor = vectorColumn.tuples();
                for (int doc = cursor.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = cursor.nextDoc()) {
                    perDoc.get(doc).add(new FieldDescriptor(name, ft, null, vectorBytes(cursor.value())));
                }
            } else {
                throw new AssertionError("unsupported column type in test harness: " + column.getClass());
            }
        }
    }

    /**
     * Checks the batch {@code mc} hands to Lucene once some of its documents are filtered out, as {@code InternalEngine} does for the
     * documents that fail their version check or that a replica has already processed. Lucene adds one document per doc id of the
     * batch, so the batch must hold the remaining documents only, renumbered in order, each with the values it has in the unfiltered
     * batch. That batch was just compared with x-content, which makes this a check against x-content too, and running it here
     * covers every type of column a mapper builds.
     */
    private void assertFilteredColumnBatchHoldsRemainingDocs(MappedColumns mc, int docCount, String scenarioName) throws IOException {
        if (docCount < 2) {
            // The engine neither filters a batch it keeps all the documents of, nor adds one it keeps none of.
            return;
        }
        final int kept = between(0, docCount - 1);
        final int excluded = randomValueOtherThan(kept, () -> between(0, docCount - 1));
        final FixedBitSet filter = new FixedBitSet(docCount);
        final int[] compactedDocIds = new int[docCount];
        int remainingDocs = 0;
        for (int doc = 0; doc < docCount; doc++) {
            if (doc == kept || (doc != excluded && randomBoolean())) {
                filter.set(doc);
                compactedDocIds[doc] = remainingDocs++;
            } else {
                compactedDocIds[doc] = -1;
            }
        }

        final ColumnBatch filteredBatch = mc.withFilter(filter).toColumnBatch();
        assertEquals("Batch [" + scenarioName + "]: documents in the filtered column batch", remainingDocs, filteredBatch.numDocs());
        final Iterator<Column> filteredColumns = filteredBatch.columns().iterator();
        for (Column column : mc.toColumnBatch().columns()) {
            final String message = "Batch [" + scenarioName + "] column [" + column.name() + "] filtered to " + filter;
            assertTrue(message, filteredColumns.hasNext());
            final Column filteredColumn = filteredColumns.next();
            assertEquals(message, column.name(), filteredColumn.name());
            assertEquals(message, new FieldType(column.fieldType()), new FieldType(filteredColumn.fieldType()));
            if (column instanceof LongColumn longColumn) {
                assertEquals(message, longColumn.numericKind(), asInstanceOf(LongColumn.class, filteredColumn).numericKind());
            } else if (column instanceof BinaryColumn binaryColumn) {
                assertEquals(message, binaryColumn.storedType(), asInstanceOf(BinaryColumn.class, filteredColumn).storedType());
            }
            final List<ColumnValue> expected = new ArrayList<>();
            for (ColumnValue value : columnValues(column)) {
                if (compactedDocIds[value.doc()] >= 0) {
                    expected.add(new ColumnValue(compactedDocIds[value.doc()], value.value()));
                }
            }
            assertEquals(message, expected, columnValues(filteredColumn));
        }
        assertFalse("Batch [" + scenarioName + "]: the filtered column batch has extra columns", filteredColumns.hasNext());
    }

    /** A value that a column of a {@link ColumnBatch} holds for the document {@code doc}, in a form that compares by content. */
    private record ColumnValue(int doc, Object value) {}

    /**
     * Every value of {@code column} in the order its tuple cursor returns them, the cursor that reads dense and sparse columns alike.
     * A token stream is read as the terms it produces.
     */
    private static List<ColumnValue> columnValues(Column column) throws IOException {
        final List<ColumnValue> values = new ArrayList<>();
        if (column instanceof LongColumn longColumn) {
            final LongTupleCursor cursor = longColumn.tuples();
            for (int doc = cursor.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = cursor.nextDoc()) {
                values.add(new ColumnValue(doc, cursor.longValue()));
            }
        } else if (column instanceof BinaryColumn binaryColumn) {
            final ObjectTupleCursor<BytesRef> cursor = binaryColumn.tuples();
            for (int doc = cursor.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = cursor.nextDoc()) {
                values.add(new ColumnValue(doc, BytesRef.deepCopyOf(cursor.value())));
            }
        } else if (column instanceof TokenStreamColumn tokenStreamColumn) {
            final ObjectTupleCursor<TokenStream> cursor = tokenStreamColumn.tuples();
            for (int doc = cursor.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = cursor.nextDoc()) {
                values.add(new ColumnValue(doc, terms(cursor.value())));
            }
        } else if (column instanceof VectorColumn<?> vectorColumn) {
            final ObjectTupleCursor<?> cursor = vectorColumn.tuples();
            for (int doc = cursor.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = cursor.nextDoc()) {
                values.add(new ColumnValue(doc, vectorBytes(cursor.value())));
            }
        } else {
            throw new AssertionError("unsupported column type in test harness: " + column.getClass());
        }
        return values;
    }

    private static List<BytesRef> terms(TokenStream tokenStream) throws IOException {
        final List<BytesRef> terms = new ArrayList<>();
        // A stream that never produces a token, like the one of the synthetic _id, need not declare a term attribute at all.
        final TermToBytesRefAttribute term = tokenStream.getAttribute(TermToBytesRefAttribute.class);
        tokenStream.reset();
        while (tokenStream.incrementToken()) {
            terms.add(BytesRef.deepCopyOf(term.getBytesRef()));
        }
        tokenStream.end();
        tokenStream.close();
        return terms;
    }

    private static final FieldType BINARY_DOC_VALUES_ONLY = new FieldType();

    static {
        BINARY_DOC_VALUES_ONLY.setDocValuesType(DocValuesType.BINARY);
        BINARY_DOC_VALUES_ONLY.freeze();
    }

    /**
     * Asserts that two field-descriptor lists are equal as ordered-independent multisets (both are
     * sorted before comparison). Subclasses may override to adjust the comparison for known
     * acceptable divergences, but should call {@code super} for the unchanged portion.
     */
    protected void assertFieldSetsEqual(List<FieldDescriptor> expected, List<FieldDescriptor> actual, String message) {
        assertEquals(message, sorted(withBatchedIdIndexing(expected, actual)), sorted(actual));
    }

    /**
     * An {@code _id} kept in an indexed column is two columns in the batch path: doc values, and a token stream column for the
     * index, which this harness does not read. The x-content path has one field with both, so its {@code _id} is read as having
     * doc values only when the batch one has, and the ids themselves are still compared.
     */
    private static List<FieldDescriptor> withBatchedIdIndexing(List<FieldDescriptor> expected, List<FieldDescriptor> actual) {
        if (actual.stream().noneMatch(fd -> isId(fd) && fd.fieldType().indexOptions() == IndexOptions.NONE)) {
            return expected;
        }
        return expected.stream()
            .map(fd -> isId(fd) && fd.fieldType().indexOptions() != IndexOptions.NONE ? withDocValuesOnly(fd) : fd)
            .toList();
    }

    /** The descriptor with its values and no index, as the batch path reads a field whose index is in a column the harness skips. */
    protected static FieldDescriptor withDocValuesOnly(FieldDescriptor fd) {
        return new FieldDescriptor(fd.name(), BINARY_DOC_VALUES_ONLY, fd.longValue(), fd.bytesValue());
    }

    private static boolean isId(FieldDescriptor fd) {
        return IdFieldMapper.NAME.equals(fd.name()) && fd.fieldType().docValuesType() == DocValuesType.BINARY;
    }

    /**
     * A comparable, value-capturing snapshot of an {@link IndexableField} for order-independent
     * equality comparison between the x-content and columnar paths.
     *
     * <p>The {@code fieldType} is a frozen copy of the original {@link org.apache.lucene.index.IndexableFieldType},
     * compared via {@link FieldType#equals} which covers all structural attributes including
     * {@code docValuesSkipIndexType}. Both paths are expected to produce identical field types.
     *
     * <p>Numeric field values are captured via {@link IndexableField#numericValue()} to avoid the
     * spurious {@code binaryValue()} that {@code ColumnLongField} exposes for doc-values-only fields.
     * String values are normalized to {@link BytesRef} so string and binary representations of the
     * same data compare equal.
     */
    protected record FieldDescriptor(String name, FieldType fieldType, @Nullable Long longValue, @Nullable BytesRef bytesValue)
        implements
            Comparable<FieldDescriptor> {

        @Override
        public int compareTo(FieldDescriptor other) {
            int c = name.compareTo(other.name);
            if (c != 0) return c;
            c = fieldType.toString().compareTo(other.fieldType.toString());
            if (c != 0) return c;
            if (longValue != null && other.longValue != null) {
                return Long.compare(longValue, other.longValue);
            }
            if (longValue != null) return 1;
            if (other.longValue != null) return -1;
            if (bytesValue != null && other.bytesValue != null) {
                return bytesValue.compareTo(other.bytesValue);
            }
            if (bytesValue != null) return 1;
            if (other.bytesValue != null) return -1;
            return 0;
        }
    }

    static FieldDescriptor descriptor(IndexableField field) {
        final FieldType ft = new FieldType(field.fieldType());
        ft.freeze();

        // For 2-byte point fields (e.g. HalfFloatPoint), numericValue() returns a float whose longValue()
        // is lossy: multiple half-float values can share the same truncated long. Use binaryValue() instead
        // so the raw 2-byte sortable encoding is compared, which the BinaryColumn columnar path also emits.
        final boolean useBinary = ft.pointDimensionCount() == 1 && ft.pointNumBytes() == 2;
        final Number numeric = useBinary ? null : field.numericValue();
        // For stored Float/Double fields, longValue() truncates — compare at sortable bit level instead,
        // matching the raw encoding the columnar path carries in its LongColumn cursor.
        final Long longValue;
        if (numeric instanceof Float f) {
            longValue = (long) NumericUtils.floatToSortableInt(f);
        } else if (numeric instanceof Double d) {
            longValue = NumericUtils.doubleToSortableLong(d);
        } else {
            longValue = numeric != null ? numeric.longValue() : null;
        }
        BytesRef bytesValue = null;
        if (field instanceof KnnFloatVectorField vectorField) {
            // A vector field has neither a numeric nor a binary value; compare the vector itself.
            return new FieldDescriptor(field.name(), ft, null, vectorBytes(vectorField.vectorValue()));
        }
        if (field instanceof KnnByteVectorField vectorField) {
            return new FieldDescriptor(field.name(), ft, null, vectorBytes(vectorField.vectorValue()));
        }
        if (longValue == null) {
            final BytesRef binary = field.binaryValue();
            if (binary != null) {
                bytesValue = BytesRef.deepCopyOf(binary);
            } else if (field.stringValue() != null) {
                bytesValue = new BytesRef(field.stringValue());
            }
        }
        return new FieldDescriptor(field.name(), ft, longValue, bytesValue);
    }

    /**
     * A comparable encoding of a {@code float[]} or {@code byte[]} vector value: the raw bits of every float element, or the bytes
     * themselves, so that two vectors compare equal exactly when every element is bit-for-bit identical.
     */
    private static BytesRef vectorBytes(Object vector) {
        if (vector instanceof float[] floats) {
            final ByteBuffer buffer = ByteBuffer.allocate(floats.length * Float.BYTES);
            for (float value : floats) {
                buffer.putInt(Float.floatToRawIntBits(value));
            }
            return new BytesRef(buffer.array());
        }
        if (vector instanceof byte[] bytes) {
            return new BytesRef(bytes.clone());
        }
        throw new AssertionError("unsupported vector value type in test harness: " + vector.getClass());
    }

    private static IndexRequest[] buildIndexRequests(List<Doc> docs, BytesReference[] sourceBytes) {
        final IndexRequest[] requests = new IndexRequest[docs.size()];
        for (int i = 0; i < docs.size(); i++) {
            final Doc doc = docs.get(i);
            final IndexRequest req = new IndexRequest("test-index").id(doc.id()).source(sourceBytes[i], XContentType.JSON);
            if (doc.routing() != null) {
                req.routing(doc.routing());
            }
            if (doc.tsid() != null) {
                req.tsid(doc.tsid());
            }
            requests[i] = req;
        }
        return requests;
    }

    private static List<FieldDescriptor> toDescriptors(List<IndexableField> fields) {
        final List<FieldDescriptor> descriptors = new ArrayList<>(fields.size());
        for (IndexableField field : fields) {
            descriptors.add(descriptor(field));
        }
        return descriptors;
    }

    private static List<FieldDescriptor> sorted(List<FieldDescriptor> descriptors) {
        return descriptors.stream().sorted(Comparator.naturalOrder()).toList();
    }
}
