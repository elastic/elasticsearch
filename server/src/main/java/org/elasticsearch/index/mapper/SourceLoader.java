/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.mapper;

import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.NumericDocValues;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.xcontent.support.XContentMapValues;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.codec.DocValuesBatchPrefetcher;
import org.elasticsearch.index.fielddata.MultiValuedSortableBinaryDocValues;
import org.elasticsearch.index.fieldvisitor.LeafStoredFieldLoader;
import org.elasticsearch.index.seqno.SequenceNumbers;
import org.elasticsearch.search.lookup.Source;
import org.elasticsearch.search.lookup.SourceFilter;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.json.JsonXContent;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Loads source {@code _source} during a GET or {@code _search}.
 */
public interface SourceLoader {
    /**
     * Does this {@link SourceLoader} reorder field values?
     */
    boolean reordersFieldValues();

    /**
     * Build the loader for some segment.
     */
    Leaf leaf(LeafReaderContext ctx, int[] docIdsInLeaf) throws IOException;

    /**
     * Announces the segments, in reading order, and documents the caller is about to load, before the first {@link #leaf}.
     * A loader reading doc values adds its fields to {@code prefetcher} and then loads a prefetched window at a time.
     * Optional.
     */
    default void announce(DocValuesBatchPrefetcher prefetcher, List<LeafReaderContext> leaves, List<int[]> docIdsInLeaves)
        throws IOException {}

    /**
     * Stream containing all non-{@code _source} stored fields required
     * to build the {@code _source}.
     */
    Set<String> requiredStoredFields();

    /**
     * Loads {@code _source} from some segment.
     */
    interface Leaf {
        /**
         * Load the {@code _source} for a document.
         * @param storedFields a loader for stored fields
         * @param docId the doc to load
         */
        Source source(LeafStoredFieldLoader storedFields, int docId) throws IOException;

        /**
         * Write the {@code _source} for a document in the provided {@link XContentBuilder}.
         * @param storedFields a loader for stored fields
         * @param docId the doc to load
         * @param b the builder to write the xcontent
         */
        void write(LeafStoredFieldLoader storedFields, int docId, XContentBuilder b) throws IOException;

        /**
         * The bytes of {@code _source} held in memory for {@code source}, which {@link #source} last returned: its own, unless it
         * was cut from a larger source this leaf keeps for the documents that follow.
         */
        default long sourceBytesHeld(Source source) {
            BytesReference bytes = source.internalSourceRef();
            return bytes == null ? 0 : bytes.length();
        }
    }

    /**
     * Load {@code _source} from a stored field.
     */
    SourceLoader FROM_STORED_SOURCE = new Stored(null);

    class Stored implements SourceLoader {
        final SourceFilter filter;

        public Stored(@Nullable SourceFilter filter) {
            this.filter = filter;
        }

        @Override
        public boolean reordersFieldValues() {
            return false;
        }

        @Override
        public Leaf leaf(LeafReaderContext ctx, int[] docIdsInLeaf) {
            return new Leaf() {
                @Override
                public Source source(LeafStoredFieldLoader storedFields, int docId) throws IOException {
                    var res = Source.fromBytes(storedFields.source());
                    return filter == null ? res : res.filter(filter);
                }

                @Override
                public void write(LeafStoredFieldLoader storedFields, int docId, XContentBuilder builder) throws IOException {
                    Source source = source(storedFields, docId);
                    builder.rawValue(source.internalSourceRef().streamInput(), source.sourceContentType());
                }
            };
        }

        @Override
        public Set<String> requiredStoredFields() {
            return Set.of();
        }
    }

    /**
     * Reconstructs {@code _source} from doc values and stored fields.
     */
    class Synthetic implements SourceLoader {
        private final SourceFilter filter;
        private final Supplier<SyntheticFieldLoader> syntheticFieldLoaderLeafSupplier;
        private final Set<String> requiredStoredFields;
        private final SourceFieldMetrics metrics;
        private final IgnoredSourceFieldMapper.IgnoredSourceFormat ignoredSourceFormat;
        /** The announced segments, by reader. */
        private DocValuesBatchPrefetcher prefetcher;
        private final Map<LeafReader, DocValuesBatchPrefetcher.Segment> announced = new IdentityHashMap<>();

        /**
         * Creates a {@link SourceLoader} to reconstruct {@code _source} from doc values anf stored fields.
         * @param filter An optional filter to include/exclude fields.
         * @param fieldLoaderSupplier A supplier to create {@link SyntheticFieldLoader}, one for each leaf.
         * @param metrics Metrics for profiling.
         */
        public Synthetic(
            @Nullable SourceFilter filter,
            Supplier<SyntheticFieldLoader> fieldLoaderSupplier,
            SourceFieldMetrics metrics,
            IgnoredSourceFieldMapper.IgnoredSourceFormat ignoredSourceFormat
        ) {
            this.syntheticFieldLoaderLeafSupplier = fieldLoaderSupplier;
            this.requiredStoredFields = syntheticFieldLoaderLeafSupplier.get()
                .storedFieldLoaders()
                .map(Map.Entry::getKey)
                .collect(Collectors.toSet());
            this.metrics = metrics;
            this.filter = filter;
            this.ignoredSourceFormat = ignoredSourceFormat;
        }

        @Override
        public boolean reordersFieldValues() {
            return true;
        }

        @Override
        public Set<String> requiredStoredFields() {
            return requiredStoredFields;
        }

        @Override
        public void announce(DocValuesBatchPrefetcher prefetcher, List<LeafReaderContext> leaves, List<int[]> docIdsInLeaves)
            throws IOException {
            this.prefetcher = prefetcher;
            announced.clear();
            for (int i = 0; i < leaves.size(); i++) {
                LeafReader reader = leaves.get(i).reader();
                DocValuesBatchPrefetcher.Segment segment = prefetcher.segment(reader, docIdsInLeaves.get(i));
                segment.addFieldsOpenedBy(recording -> syntheticFieldLoaderLeafSupplier.get().docValuesLoader(recording, null));
                announced.put(reader, segment);
            }
        }

        @Override
        public Leaf leaf(LeafReaderContext ctx, int[] docIdsInLeaf) throws IOException {
            SyntheticFieldLoader loader = syntheticFieldLoaderLeafSupplier.get();
            DocValuesBatchPrefetcher.Segment segment = docIdsInLeaf == null ? null : announced.get(ctx.reader());
            if (segment != null && containsAll(segment.docs(), docIdsInLeaf) == false) {
                segment = null;
            }
            var leaf = segment == null
                ? new SyntheticLeaf(filter, loader, loader.docValuesLoader(ctx.reader(), docIdsInLeaf), ignoredSourceFormat, ctx.reader())
                : new SyntheticLeaf(filter, loader, null, ignoredSourceFormat, ctx.reader(), new Window(prefetcher, segment));
            if (metrics == SourceFieldMetrics.NOOP) {
                return leaf;
            } else {
                return new LeafWithMetrics(leaf, metrics);
            }
        }

        private record LeafWithMetrics(Leaf leaf, SourceFieldMetrics metrics) implements Leaf {

            @Override
            public Source source(LeafStoredFieldLoader storedFields, int docId) throws IOException {
                long startTime = metrics.getRelativeTimeSupplier().getAsLong();

                var source = leaf.source(storedFields, docId);

                TimeValue duration = TimeValue.timeValueMillis(metrics.getRelativeTimeSupplier().getAsLong() - startTime);
                metrics.recordSyntheticSourceLoadLatency(duration);

                return source;
            }

            @Override
            public void write(LeafStoredFieldLoader storedFields, int docId, XContentBuilder b) throws IOException {
                long startTime = metrics.getRelativeTimeSupplier().getAsLong();

                leaf.write(storedFields, docId, b);

                TimeValue duration = TimeValue.timeValueMillis(metrics.getRelativeTimeSupplier().getAsLong() - startTime);
                metrics.recordSyntheticSourceLoadLatency(duration);
            }
        }

        /** Whether every document of {@code docs}, in ascending order, is one of {@code announced}. */
        private static boolean containsAll(int[] announced, int[] docs) {
            int at = 0;
            for (int doc : docs) {
                at = Arrays.binarySearch(announced, at, announced.length, doc);
                if (at < 0) {
                    return false;
                }
            }
            return true;
        }

        /** The prefetched window of an announced segment that a leaf loads from. */
        private static final class Window {
            private final DocValuesBatchPrefetcher prefetcher;
            private final DocValuesBatchPrefetcher.Segment segment;
            /** One past the last position of the segment's documents in the window. */
            private int end = 0;

            private Window(DocValuesBatchPrefetcher prefetcher, DocValuesBatchPrefetcher.Segment segment) {
                this.prefetcher = prefetcher;
                this.segment = segment;
            }

            /** The documents of the window holding {@code docId}, or {@code null} if it is the current one. */
            int[] moveTo(int docId) throws IOException {
                int[] docs = segment.docs();
                if (end > 0 && docId <= docs[end - 1]) {
                    return null;
                }
                int from = Arrays.binarySearch(docs, end, docs.length, docId);
                if (from < 0) {
                    throw new IllegalArgumentException("doc [" + docId + "] was not announced");
                }
                end = prefetcher.cover(segment, from);
                return Arrays.copyOfRange(docs, from, end);
            }
        }

        private static class SyntheticLeaf implements Leaf {
            private final SourceFilter filter;
            private final SyntheticFieldLoader loader;
            private SyntheticFieldLoader.DocValuesLoader docValuesLoader;
            private final LeafReader leafReader;
            /** Set when the documents were announced. */
            @Nullable
            private final Window window;
            private final Map<String, SyntheticFieldLoader.StoredFieldLoader> storedFieldLoaders;
            private final IgnoredSourceFieldMapper.IgnoredSourceFormat ignoredSourceFormat;
            private final MultiValuedSortableBinaryDocValues ignoredSourcedocValues;

            private SyntheticLeaf(
                SourceFilter filter,
                SyntheticFieldLoader loader,
                SyntheticFieldLoader.DocValuesLoader docValuesLoader,
                IgnoredSourceFieldMapper.IgnoredSourceFormat ignoredSourceFormat,
                LeafReader leafReader
            ) throws IOException {
                this(filter, loader, docValuesLoader, ignoredSourceFormat, leafReader, null);
            }

            private SyntheticLeaf(
                SourceFilter filter,
                SyntheticFieldLoader loader,
                SyntheticFieldLoader.DocValuesLoader docValuesLoader,
                IgnoredSourceFieldMapper.IgnoredSourceFormat ignoredSourceFormat,
                LeafReader leafReader,
                @Nullable Window window
            ) throws IOException {
                this.filter = filter;
                this.loader = loader;
                this.docValuesLoader = docValuesLoader;
                this.leafReader = leafReader;
                this.window = window;
                this.storedFieldLoaders = Map.copyOf(
                    loader.storedFieldLoaders().collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue))
                );
                this.ignoredSourceFormat = ignoredSourceFormat;
                if (ignoredSourceFormat == IgnoredSourceFieldMapper.IgnoredSourceFormat.DOC_VALUES_IGNORED_SOURCE) {
                    this.ignoredSourcedocValues = Objects.requireNonNull(
                        MultiValuedSortableBinaryDocValues.fromMultiValued(leafReader, IgnoredSourceFieldMapper.NAME)
                    );
                } else {
                    this.ignoredSourcedocValues = null;
                }
            }

            @Override
            public Source source(LeafStoredFieldLoader storedFieldLoader, int docId) throws IOException {
                try (XContentBuilder b = new XContentBuilder(JsonXContent.jsonXContent, new BytesStreamOutput())) {
                    write(storedFieldLoader, docId, b);
                    return Source.fromBytes(BytesReference.bytes(b), b.contentType());
                }
            }

            @Override
            public void write(LeafStoredFieldLoader storedFieldLoader, int docId, XContentBuilder b) throws IOException {
                for (Map.Entry<String, List<Object>> e : storedFieldLoader.storedFields().entrySet()) {
                    SourceLoader.SyntheticFieldLoader.StoredFieldLoader loader = storedFieldLoaders.get(e.getKey());
                    if (loader != null) {
                        loader.load(e.getValue());
                    }
                }

                // Maps the names of existing objects to lists of ignored fields they contain.
                Map<String, List<IgnoredSourceFieldMapper.NameValue>> objectsWithIgnoredFields = ignoredSourceFormat.loadIgnoredFields(
                    filter,
                    storedFieldLoader.storedFields(),
                    docId,
                    ignoredSourcedocValues
                );

                if (objectsWithIgnoredFields.isEmpty() == false) {
                    loader.setIgnoredValues(objectsWithIgnoredFields);
                }
                if (window != null) {
                    int[] windowDocs = window.moveTo(docId);
                    if (windowDocs != null) {
                        docValuesLoader = loader.docValuesLoader(leafReader, windowDocs);
                    }
                }
                if (docValuesLoader != null) {
                    docValuesLoader.advanceToDoc(docId);
                }

                loader.prepare();

                // TODO accept a requested xcontent type
                if (loader.hasValue()) {
                    loader.write(b);
                } else {
                    b.startObject().endObject();
                }
            }
        }
    }

    /**
     * Load a field for {@link Synthetic}.
     * <p>
     * {@link SyntheticFieldLoader}s load values through objects vended
     * by their {@link #storedFieldLoaders} and {@link #docValuesLoader}
     * methods. Then you call {@link #write} to write the values to an
     * {@link XContentBuilder} which also clears them.
     * <p>
     * This two loaders and one writer setup is specifically designed to
     * efficiently load the {@code _source} of indices that have thousands
     * of fields declared in the mapping but that only have values for
     * dozens of them. It handles this in a few ways:
     * <ul>
     *     <li>{@link #docValuesLoader} must be called once per document
     *         per field to load the doc values, but detects up front if
     *         there are no doc values for that field. It's linear with
     *         the number of fields, whether or not they have values,
     *         but skips entirely missing fields.</li>
     *     <li>{@link #storedFieldLoaders} are only called when the
     *         document contains a stored field with the appropriate name.
     *         So it's fine to have thousands of these declared in the
     *         mapping and you don't really pay much to load them. Just
     *         the cost to build {@link Map} used to address them.</li>
     *     <li>Object fields that don't have any values loaded by either
     *         means bail out of the loading process and don't pass
     *         control down to any of their children. Thus it's fine
     *         to declare huge object structures in the mapping and
     *         you only spend time iterating the ones you need. Or that
     *         have doc values.</li>
     * </ul>
     */
    interface SyntheticFieldLoader {
        /**
         * Load no values.
         */
        SyntheticFieldLoader NOTHING = new SyntheticFieldLoader() {
            @Override
            public Stream<Map.Entry<String, StoredFieldLoader>> storedFieldLoaders() {
                return Stream.of();
            }

            @Override
            public DocValuesLoader docValuesLoader(LeafReader leafReader, int[] docIdsInLeaf) throws IOException {
                return null;
            }

            @Override
            public boolean hasValue() {
                return false;
            }

            @Override
            public void write(XContentBuilder b) {}

            @Override
            public void reset() {

            }

            @Override
            public String fieldName() {
                return "";
            }
        };

        /**
         * A {@link Stream} mapping stored field paths to a place to put them
         * so they can be included in the next document.
         */
        Stream<Map.Entry<String, StoredFieldLoader>> storedFieldLoaders();

        /**
         * Build something to load doc values for this field or return
         * {@code null} if there are no doc values for this field to
         * load.
         *
         * @param docIdsInLeaf can be null.
         */
        DocValuesLoader docValuesLoader(LeafReader leafReader, int[] docIdsInLeaf) throws IOException;

        /**
         Perform any preprocessing needed before producing synthetic source
         and deduce whether this mapper (and its children, if any) have values to write.
         The expectation is for this method to be called before {@link SyntheticFieldLoader#hasValue()}
         and {@link SyntheticFieldLoader#write(XContentBuilder)} are used.
         */
        default void prepare() {
            // Noop
        }

        /**
         * Has this field loaded any values for this document?
         */
        boolean hasValue();

        /**
         * Write values for this document.
         */
        void write(XContentBuilder b) throws IOException;

        /**
         * Allows for identifying and tracking additional field values to include in the field source.
         * @param objectsWithIgnoredFields maps object names to lists of fields they contain with special source handling
         * @return true if any matching fields are identified
         */
        default boolean setIgnoredValues(Map<String, List<IgnoredSourceFieldMapper.NameValue>> objectsWithIgnoredFields) {
            return false;
        }

        /**
         * Returns the canonical field name for this loader.
         */
        String fieldName();

        /**
         * Resets the loader to remove any stored data and prepare it for processing new document.
         * This is an alternative code path to {@link  SyntheticFieldLoader#write} that is executed
         * when values are loaded but not written.
         * Loaders are expected to also reset their state after writing currently present data.
         */
        void reset();

        /**
         * Sync for stored field values.
         */
        interface StoredFieldLoader {
            /**
             * Loads values read from a corresponding stored field into this loader.
             */
            void load(List<Object> values);
        }

        /**
         * Loads doc values for a field.
         */
        interface DocValuesLoader {
            /**
             * Load the doc values for this field.
             *
             * @return whether or not there are any values for this field
             */
            boolean advanceToDoc(int docId) throws IOException;
        }
    }

    /**
     * Synthetic field loader that uses only doc values to load synthetic source values.
     */
    abstract class DocValuesBasedSyntheticFieldLoader implements SyntheticFieldLoader {
        @Override
        public Stream<Map.Entry<String, StoredFieldLoader>> storedFieldLoaders() {
            return Stream.empty();
        }

        @Override
        public void reset() {
            // Not applicable to loaders using only doc values
            // since DocValuesLoader#advanceToDoc will reset the state anyway.
        }
    }

    class SyntheticVectors implements SourceLoader {
        final SourceLoader sourceLoader;
        final SyntheticVectorsLoader patchLoader;
        /** Whether the stored {@code _source} lost the order of its keys, see {@link MappingLookup#storesSourceWithoutKeyOrder}. */
        final boolean sourceKeysReordered;

        SyntheticVectors(@Nullable SourceFilter sourceFilter, SyntheticVectorsLoader patchLoader, boolean sourceKeysReordered) {
            this(sourceFilter == null ? FROM_STORED_SOURCE : new Stored(sourceFilter), patchLoader, sourceKeysReordered);
        }

        /**
         * Patches vectors into the {@code _source} produced by {@code sourceLoader}. Used by {@code columnar_stored}, whose
         * blob is read back by a {@link Synthetic} loader rather than from a stored field.
         */
        SyntheticVectors(SourceLoader sourceLoader, SyntheticVectorsLoader patchLoader, boolean sourceKeysReordered) {
            this.sourceLoader = sourceLoader;
            this.patchLoader = patchLoader;
            this.sourceKeysReordered = sourceKeysReordered;
        }

        @Override
        public boolean reordersFieldValues() {
            return sourceLoader.reordersFieldValues();
        }

        @Override
        public Set<String> requiredStoredFields() {
            return sourceLoader.requiredStoredFields();
        }

        @Override
        public void announce(DocValuesBatchPrefetcher prefetcher, List<LeafReaderContext> leaves, List<int[]> docIdsInLeaves)
            throws IOException {
            sourceLoader.announce(prefetcher, leaves, docIdsInLeaves);
        }

        @Override
        public Leaf leaf(LeafReaderContext ctx, int[] docIdsInLeaf) throws IOException {
            var sourceLeaf = sourceLoader.leaf(ctx, docIdsInLeaf);
            var patchLeaf = patchLoader.leaf(ctx);
            return new Leaf() {
                @Override
                public Source source(LeafStoredFieldLoader storedFields, int docId) throws IOException {
                    Source source = sourceLeaf.source(storedFields, docId);
                    if (patchLeaf == null) {
                        return source;
                    }
                    List<SyntheticVectorPatch> patches = new ArrayList<>();
                    patchLeaf.load(docId, patches);
                    if (patches.size() == 0) {
                        return source;
                    }
                    return applySyntheticVectors(source, patches, sourceKeysReordered);
                }

                @Override
                public void write(LeafStoredFieldLoader storedFields, int docId, XContentBuilder b) throws IOException {
                    throw new IllegalStateException("This operation is not allowed in the current context");
                }
            };
        }
    }

    /**
     * Overlays each {@code doc_values.updatable} field's current doc-values value onto the {@code _source} from a delegate loader.
     * Needed for {@code columnar_stored} source, a whole-document blob computed at index time that an in-place doc-values update does
     * not rewrite; reading the live doc values back and replacing the stale values keeps the returned {@code _source} correct. Other
     * source modes need no overlay: synthetic already rebuilds every field from doc values.
     */
    class DocValuesUpdateOverlay implements SourceLoader {
        private final SourceLoader delegate;
        private final List<FieldMapper> updatableFields;

        DocValuesUpdateOverlay(SourceLoader delegate, List<FieldMapper> updatableFields) {
            this.delegate = delegate;
            this.updatableFields = updatableFields;
        }

        @Override
        public boolean reordersFieldValues() {
            return delegate.reordersFieldValues();
        }

        @Override
        public Set<String> requiredStoredFields() {
            return delegate.requiredStoredFields();
        }

        @Override
        public Leaf leaf(LeafReaderContext context, int[] docIdsInLeaf) throws IOException {
            // The companion column is absent on a segment whose index has no updatable fields, and present otherwise; a per-document check
            // of its value tells whether that document was updated in place (see source()). When it is absent, no overlay is needed: the
            // index-time source blob still matches the doc values for every document in the segment.
            final NumericDocValues updateSeqNo = context.reader().getNumericDocValues(SeqNoFieldMapper.DV_UPDATE_SEQ_NO_NAME);
            if (updateSeqNo == null) {
                return delegate.leaf(context, docIdsInLeaf);
            }
            var delegateLeaf = delegate.leaf(context, docIdsInLeaf);
            List<Map.Entry<String, FieldMapper.DocValuesUpdateSourceReader>> readers = new ArrayList<>(updatableFields.size());
            for (FieldMapper field : updatableFields) {
                readers.add(Map.entry(field.fullPath(), field.docValuesUpdateSourceReader(context.reader())));
            }
            return new Leaf() {
                @Override
                public Source source(LeafStoredFieldLoader storedFields, int docId) throws IOException {
                    Source source = delegateLeaf.source(storedFields, docId);
                    // Only a document updated in place needs its source corrected; one never updated still matches its index-time blob. The
                    // companion column is seeded with UNASSIGNED_SEQ_NO on every document at index time, so the marker being present is not
                    // enough: a document is updated only once it carries a real sequence number.
                    if (updateSeqNo.advanceExact(docId) == false || updateSeqNo.longValue() == SequenceNumbers.UNASSIGNED_SEQ_NO) {
                        return source;
                    }
                    List<Map.Entry<String, Object>> overlay = null;
                    for (var reader : readers) {
                        Object value = reader.getValue().read(docId);
                        if (value != null) {
                            if (overlay == null) {
                                overlay = new ArrayList<>(readers.size());
                            }
                            overlay.add(Map.entry(reader.getKey(), value));
                        }
                    }
                    if (overlay == null) {
                        return source;
                    }
                    List<Map.Entry<String, Object>> patches = overlay;
                    return source.withMutations(map -> {
                        for (var patch : patches) {
                            XContentMapValues.insertValue(patch.getKey(), map, patch.getValue(), false);
                        }
                    });
                }

                @Override
                public void write(LeafStoredFieldLoader storedFields, int docId, XContentBuilder b) throws IOException {
                    Source source = source(storedFields, docId);
                    b.rawValue(source.internalSourceRef().streamInput(), source.sourceContentType());
                }
            };
        }
    }

    /**
     * Applies a list of {@link SyntheticVectorPatch} instances to the given {@link Source}.
     *
     * @param originalSource the original source object
     * @param patches        the list of patches to apply
     * @param sourceKeysReordered whether the stored {@code _source} lost the order of its keys as it was filtered by {@code includes}
     *                       or {@code excludes} when indexed, so it is not the order its nested documents were made in
     * @return a new {@link Source} with the patches applied
     */
    static Source applySyntheticVectors(Source originalSource, List<SyntheticVectorPatch> patches, boolean sourceKeysReordered) {
        return originalSource.withMutations(map -> applyPatches("", map, patches, sourceKeysReordered));
    }

    /**
     * Recursively applies synthetic vector patches to a nested map.
     *
     * @param rootPath the current root path for nested structures
     * @param map      the map to apply patches to
     * @param patches  the list of patches to apply
     */
    private static void applyPatches(
        String rootPath,
        Map<String, Object> map,
        List<SyntheticVectorPatch> patches,
        boolean sourceKeysReordered
    ) {
        for (SyntheticVectorPatch patch : patches) {
            if (patch instanceof LeafSyntheticVectorPath(String fullPath, Object value)) {
                String key = extractRelativePath(rootPath, fullPath);
                XContentMapValues.insertValue(key, map, value, false);
            } else if (patch instanceof NestedSyntheticVectorPath nested) {
                String nestedPath = extractRelativePath(rootPath, nested.fullPath());
                List<Map<?, ?>> nestedMaps = XContentMapValues.extractNestedSources(nestedPath, map);
                if (nestedMaps == null
                    || nestedMaps.size() < nested.children().size()
                    || hasSeveralKeysForPath(nestedPath.split("\\."), 0, map)) {
                    // either there are nested documents that are not an object under the key of the nested field, so their offsets
                    // cannot be looked up there, or the lookup does not return the objects in the order of their
                    // nested documents.
                    applyNestedPatchesInParserOrder(nestedPath, map, nested, sourceKeysReordered);
                    continue;
                }
                for (SyntheticVectorPatch childPatch : nested.children()) {
                    if (childPatch instanceof NestedOffsetSyntheticVectorPath(int offset, List<SyntheticVectorPatch> children)) {
                        Map<String, Object> nestedMap = XContentMapValues.nodeMapValue(nestedMaps.get(offset), nestedPath);
                        applyPatches(nested.fullPath(), nestedMap, children, sourceKeysReordered);
                    } else {
                        throw new IllegalStateException(
                            "Unexpected child patch type of " + patch.getClass().getSimpleName() + " in nested structure."
                        );
                    }
                }
            } else {
                throw new IllegalStateException("Unknown patch type: " + patch.getClass().getSimpleName());
            }
        }
    }

    /**
     * Applies the patches of a nested field when there are fewer objects under its key than nested documents, which used to fail, or
     * when several keys spell its path ({@code "obj.nst"} and {@code "obj"}), which the lookup by key does not return in order.
     * A nested document made from a dotted key ({@code "nst.name": "x"}) is not one of them, and one whose content is all vectors
     * is not in {@code _source} at all once they are removed.
     * <p>
     * The offset of a patch is the position of its nested document among the ones of the field, which is the order of the keys in
     * {@code _source} as that is the order {@code DocumentParser} makes them in. That identifies the object when each nested
     * document has one. If only some are missing it is not known which, and putting vectors into the wrong object would go
     * unnoticed, so this only goes on when none is left, where all of them are missing, and fails otherwise.
     */
    private static void applyNestedPatchesInParserOrder(
        String nestedPath,
        Map<String, Object> map,
        NestedSyntheticVectorPath nested,
        boolean sourceKeysReordered
    ) {
        // the maps of the nested documents in order, null for the ones made from a dotted key as they are not a map of _source
        List<Map<String, Object>> objects = new ArrayList<>();
        collectNestedObjects(nestedPath.split("\\."), 0, map, objects, sourceKeysReordered);
        if (objects.isEmpty() == false && objects.size() < nested.children().size()) {
            throw new IllegalStateException(
                "Cannot add the vectors back to the nested field ["
                    + nestedPath
                    + "] of _source: it has ["
                    + nested.children().size()
                    + "] nested documents but only ["
                    + objects.size()
                    + "] nested objects were found, so it is not possible to tell which objects are missing"
            );
        }
        List<Map<String, Object>> added = new ArrayList<>();
        for (SyntheticVectorPatch childPatch : nested.children()) {
            if (childPatch instanceof NestedOffsetSyntheticVectorPath offsetPatch) {
                if (offsetPatch.children().isEmpty()) {
                    continue;
                }
                Map<String, Object> nestedMap;
                if (objects.isEmpty()) {
                    nestedMap = new LinkedHashMap<>();
                    added.add(nestedMap);
                } else if (offsetPatch.offset() >= objects.size() || objects.get(offsetPatch.offset()) == null) {
                    throw new IllegalStateException(
                        "Cannot add the vectors back to the nested field ["
                            + nestedPath
                            + "] of _source: the object of its nested document ["
                            + offsetPatch.offset()
                            + "] is made from a dotted key, so its vectors have no object in _source to be added to"
                    );
                } else {
                    nestedMap = objects.get(offsetPatch.offset());
                }
                applyPatches(nested.fullPath(), nestedMap, offsetPatch.children(), sourceKeysReordered);
            } else {
                throw new IllegalStateException(
                    "Unexpected child patch type of " + nested.getClass().getSimpleName() + " in nested structure."
                );
            }
        }
        if (added.isEmpty() == false) {
            map.put(nestedPath, added.size() == 1 ? added.get(0) : added);
        }
    }

    /**
     * Collects the nested objects of a nested field in a {@code _source} map, in the order of the keys: the objects under the key
     * of the field, and a {@code null} for each key that goes into it ({@code "nst.a": 1}). Keys can also spell out only a part
     * of the path, as for {@link XContentMapValues#insertValue}.
     */
    private static void collectNestedObjects(
        String[] pathElements,
        int index,
        Object current,
        List<Map<String, Object>> objects,
        boolean sourceKeysReordered
    ) {
        if (current instanceof List<?> list) {
            for (Object element : list) {
                collectNestedObjects(pathElements, index, element, objects, sourceKeysReordered);
            }
        } else if (current instanceof Map<?, ?> rawMap) {
            // prefixes[i - index] is the key that spells out pathElements[index..i]; the last one is the whole remaining path
            String[] prefixes = new String[pathElements.length - index];
            prefixes[0] = pathElements[index];
            for (int i = 1; i < prefixes.length; i++) {
                prefixes[i] = prefixes[i - 1] + "." + pathElements[index + i];
            }
            String dottedKeyPrefix = prefixes[prefixes.length - 1] + ".";
            int keysWithObjects = 0;
            for (Map.Entry<?, ?> entry : rawMap.entrySet()) {
                String key = (String) entry.getKey();
                if (key.startsWith(dottedKeyPrefix)) {
                    objects.add(null);
                    keysWithObjects++;
                    continue;
                }
                for (int i = index; i < pathElements.length; i++) {
                    if (key.equals(prefixes[i - index])) {
                        int before = objects.size();
                        if (i + 1 == pathElements.length) {
                            addNestedObjects(entry.getValue(), objects);
                        } else {
                            collectNestedObjects(pathElements, i + 1, entry.getValue(), objects, sourceKeysReordered);
                        }
                        if (objects.size() > before) {
                            keysWithObjects++;
                        }
                        break;
                    }
                }
            }
            if (keysWithObjects > 1 && sourceKeysReordered) {
                // which object is which depends on the order of the keys, and a filtered _source has lost it
                throw new IllegalStateException(
                    "Cannot add the vectors back to the nested field ["
                        + String.join(".", pathElements)
                        + "] of _source: its nested documents are made from more than one key, and the keys of a filtered _source "
                        + "are not in the order they were indexed in"
                );
            }
        }
    }

    private static void addNestedObjects(Object value, List<Map<String, Object>> objects) {
        if (value instanceof Map<?, ?> rawMap) {
            @SuppressWarnings("unchecked")
            Map<String, Object> object = (Map<String, Object>) rawMap;
            objects.add(object);
        } else if (value instanceof List<?> list) {
            // arrays of arrays of nested objects are flattened, as in XContentMapValues#extractNestedSources
            for (Object element : list) {
                addNestedObjects(element, objects);
            }
        }
    }

    /**
     * Whether a map on the way to a nested field has more than one key that spells a prefix of its path, such as {@code "obj.nst"}
     * next to {@code "obj"} for the path {@code obj.nst}. {@link XContentMapValues#extractNestedSources} returns the objects of the
     * shortest prefix first then, and not in the order of the keys, which is the order of the nested documents. It takes a lookup
     * for each prefix and does not go through the keys of the maps.
     */
    private static boolean hasSeveralKeysForPath(String[] pathElements, int index, Object current) {
        if (current instanceof List<?> list) {
            for (Object element : list) {
                if (hasSeveralKeysForPath(pathElements, index, element)) {
                    return true;
                }
            }
        } else if (current instanceof Map<?, ?> map) {
            String key = "";
            int found = 0;
            int foundAt = -1;
            Object foundValue = null;
            for (int i = index; i < pathElements.length; i++) {
                key = i == index ? pathElements[i] : key + "." + pathElements[i];
                if (map.containsKey(key)) {
                    found++;
                    foundAt = i;
                    foundValue = map.get(key);
                }
            }
            if (found > 1) {
                return true;
            }
            if (found == 1 && foundAt + 1 < pathElements.length) {
                return hasSeveralKeysForPath(pathElements, foundAt + 1, foundValue);
            }
        }
        return false;
    }

    private static String extractRelativePath(String rootPath, String fullPath) {
        return rootPath.isEmpty() ? fullPath : fullPath.substring(rootPath.length() + 1);
    }

    /**
     * Represents a patch to be applied to a source structure.
     */
    sealed interface SyntheticVectorPatch permits NestedSyntheticVectorPath, NestedOffsetSyntheticVectorPath, LeafSyntheticVectorPath {}

    /**
     * A patch representing a nested path with further child patches.
     *
     * @param fullPath the full dot-separated path
     * @param children the list of child patches
     */
    record NestedSyntheticVectorPath(String fullPath, List<SyntheticVectorPatch> children) implements SyntheticVectorPatch {}

    /**
     * A patch representing an indexed child within a nested structure.
     *
     * @param offset   the index of the nested element
     * @param children the list of child patches to apply at this offset
     */
    record NestedOffsetSyntheticVectorPath(int offset, List<SyntheticVectorPatch> children) implements SyntheticVectorPatch {}

    /**
     * A patch representing a leaf field with a value to be applied.
     *
     * @param fullPath the fully-qualified field name
     * @param value     the value to assign
     */
    record LeafSyntheticVectorPath(String fullPath, Object value) implements SyntheticVectorPatch {}

    interface SyntheticVectorsLoader {
        /**
         * Returns a leaf loader if the provided context contains patches for the specified field;
         * returns null otherwise.
         */
        SyntheticVectorsLoader.Leaf leaf(LeafReaderContext context) throws IOException;

        interface Leaf {
            /**
             * Loads all patches for this field associated with the provided document into the specified {@code acc} list.
             */
            void load(int doc, List<SyntheticVectorPatch> acc) throws IOException;
        }
    }
}
