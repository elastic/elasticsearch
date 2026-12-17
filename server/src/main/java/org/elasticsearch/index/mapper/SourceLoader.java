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
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.xcontent.support.XContentMapValues;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.codec.DocValuesBatchPrefetcher;
import org.elasticsearch.index.fielddata.MultiValuedSortableBinaryDocValues;
import org.elasticsearch.index.fieldvisitor.LeafStoredFieldLoader;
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
        /** Whether the stored {@code _source} was filtered as it was indexed, see {@link MappingLookup#storesFilteredSource}. */
        final boolean storesFilteredSource;

        SyntheticVectors(@Nullable SourceFilter sourceFilter, SyntheticVectorsLoader patchLoader, boolean storesFilteredSource) {
            this(sourceFilter == null ? FROM_STORED_SOURCE : new Stored(sourceFilter), patchLoader, storesFilteredSource);
        }

        /**
         * Patches vectors into the {@code _source} produced by {@code sourceLoader}. Used by {@code columnar_stored}, whose
         * blob is read back by a {@link Synthetic} loader rather than from a stored field.
         */
        SyntheticVectors(SourceLoader sourceLoader, SyntheticVectorsLoader patchLoader, boolean storesFilteredSource) {
            this.sourceLoader = sourceLoader;
            this.patchLoader = patchLoader;
            this.storesFilteredSource = storesFilteredSource;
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
                    return applySyntheticVectors(source, patches, storesFilteredSource);
                }

                @Override
                public void write(LeafStoredFieldLoader storedFields, int docId, XContentBuilder b) throws IOException {
                    throw new IllegalStateException("This operation is not allowed in the current context");
                }
            };
        }
    }

    /**
     * Applies a list of {@link SyntheticVectorPatch} instances to the given {@link Source}.
     *
     * @param originalSource the original source object
     * @param patches        the list of patches to apply
     * @param storesFilteredSource whether the stored {@code _source} was filtered by {@code includes} or {@code excludes} as it was
     *                       indexed, in which case the order of its keys is not the order they were indexed in
     * @return a new {@link Source} with the patches applied
     */
    static Source applySyntheticVectors(Source originalSource, List<SyntheticVectorPatch> patches, boolean storesFilteredSource) {
        return originalSource.withMutations(map -> applyPatches("", map, patches, storesFilteredSource));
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
        boolean storesFilteredSource
    ) {
        for (SyntheticVectorPatch patch : patches) {
            if (patch instanceof LeafSyntheticVectorPath leaf) {
                String key = extractRelativePath(rootPath, leaf.fullPath());
                XContentMapValues.insertValue(key, map, leaf.value(), false);
            } else if (patch instanceof NestedSyntheticVectorPath nested) {
                String nestedPath = extractRelativePath(rootPath, nested.fullPath());
                List<Map<?, ?>> nestedMaps = XContentMapValues.extractNestedSources(nestedPath, map);
                if (nestedMaps == null
                    || nestedMaps.size() < nested.children().size()
                    || hasSeveralKeysForPath(nestedPath.split("\\."), 0, map)) {
                    // Either there are nested documents that are not an object under the key of the nested field, so their offsets
                    // cannot be looked up there, or the lookup does not return the objects in the order of their
                    // nested documents.
                    applyNestedPatchesInParserOrder(nestedPath, map, nested, storesFilteredSource);
                    continue;
                }
                for (SyntheticVectorPatch childPatch : nested.children()) {
                    if (childPatch instanceof NestedOffsetSyntheticVectorPath offsetPatch) {
                        Map<String, Object> nestedMap = XContentMapValues.nodeMapValue(nestedMaps.get(offsetPatch.offset()), nestedPath);
                        applyPatches(nested.fullPath(), nestedMap, offsetPatch.children(), storesFilteredSource);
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
     * Applies the patches of a nested field when there are fewer objects under its key than nested documents. A nested document that
     * is made from a dotted key ({@code "nst.name": "x"}) is not one of them, and one whose content is all vectors is not in
     * {@code _source} at all once they are removed.
     * <p>
     * The offset of a patch is the position of its nested document among the ones of the field, which is the order of the keys in
     * {@code _source} as that is the order {@code DocumentParser} makes them in. That identifies the object when there is one for each
     * nested document. When there are fewer it is not known which ones are gone, and putting vectors into the wrong object would
     * go unnoticed, so it only goes on if none is left, where all of them are gone, and fails otherwise.
     */
    private static void applyNestedPatchesInParserOrder(
        String nestedPath,
        Map<String, Object> map,
        NestedSyntheticVectorPath nested,
        boolean storesFilteredSource
    ) {
        List<NestedOffsetSyntheticVectorPath> offsetPatches = new ArrayList<>(nested.children().size());
        for (SyntheticVectorPatch childPatch : nested.children()) {
            if (childPatch instanceof NestedOffsetSyntheticVectorPath offsetPatch) {
                offsetPatches.add(offsetPatch);
            } else {
                throw new IllegalStateException(
                    "Unexpected child patch type of " + nested.getClass().getSimpleName() + " in nested structure."
                );
            }
        }
        if (offsetPatches.isEmpty()) {
            return;
        }

        List<NestedObject> objects = new ArrayList<>();
        collectNestedObjects(nestedPath.split("\\."), 0, map, objects, storesFilteredSource);
        boolean noneLeft = objects.isEmpty();
        if (noneLeft == false && objects.size() < offsetPatches.size()) {
            throw new IllegalStateException(
                "Cannot add the vectors back to the nested field ["
                    + nestedPath
                    + "] of _source: it has ["
                    + offsetPatches.size()
                    + "] nested documents but only ["
                    + objects.size()
                    + "] nested objects were found, so it is not possible to tell which objects are missing"
            );
        }
        List<Map<String, Object>> added = new ArrayList<>();
        for (NestedOffsetSyntheticVectorPath offsetPatch : offsetPatches) {
            if (offsetPatch.children().isEmpty()) {
                continue;
            }
            if (noneLeft) {
                Map<String, Object> nestedMap = new LinkedHashMap<>();
                added.add(nestedMap);
                applyPatches(nested.fullPath(), nestedMap, offsetPatch.children(), storesFilteredSource);
            } else {
                NestedObject object = objects.get(offsetPatch.offset());
                applyPatches(nested.fullPath(), object.map(), offsetPatch.children(), storesFilteredSource);
                if (object.dottedKeyRemainder() != null
                    && (object.map().size() != 1 || object.map().get(object.dottedKeyRemainder()) != object.dottedKeyValue())) {
                    // The vectors of a document made from a dotted key are in the object of that key, which is changed where it is. One
                    // that ended up next to it, or in place of it, is in a map that is not part of _source.
                    throw new IllegalStateException(
                        "Cannot add the vectors back to the nested field ["
                            + nestedPath
                            + "] of _source: they are not in the object of its dotted key"
                    );
                }
            }
        }
        if (added.isEmpty() == false) {
            map.put(nestedPath, added.size() == 1 ? added.get(0) : added);
        }
    }

    /**
     * Collects the nested objects of a nested field in a {@code _source} map, in the order of the keys. These are the objects under
     * the key of the field, and the keys that go into it ({@code "nst.a": 1}), which are the ones of its nested documents that make
     * one each. The object of such a key is in a map of its own that holds the rest of the key and the value, so that a path that
     * goes through the value changes it in {@code _source}. Keys can also spell out only a part of the path, as for
     * {@link XContentMapValues#insertValue}.
     */
    private static void collectNestedObjects(
        String[] pathElements,
        int index,
        Object current,
        List<NestedObject> objects,
        boolean storesFilteredSource
    ) {
        if (current instanceof List<?> list) {
            for (Object element : list) {
                collectNestedObjects(pathElements, index, element, objects, storesFilteredSource);
            }
        } else if (current instanceof Map<?, ?> rawMap) {
            @SuppressWarnings("unchecked")
            Map<String, Object> container = (Map<String, Object>) rawMap;
            // prefixes[i - index] is the key that spells out pathElements[index..i]; the last one is the whole remaining path
            String[] prefixes = new String[pathElements.length - index];
            prefixes[0] = pathElements[index];
            for (int i = 1; i < prefixes.length; i++) {
                prefixes[i] = prefixes[i - 1] + "." + pathElements[index + i];
            }
            String dottedKeyPrefix = prefixes[prefixes.length - 1] + ".";
            int keysWithObjects = 0;
            for (Map.Entry<String, Object> entry : container.entrySet()) {
                String key = withoutTrailingDots(entry.getKey());
                if (key.startsWith(dottedKeyPrefix)) {
                    String remainder = key.substring(dottedKeyPrefix.length());
                    Map<String, Object> dottedKeyObject = new LinkedHashMap<>();
                    dottedKeyObject.put(remainder, entry.getValue());
                    objects.add(new NestedObject(dottedKeyObject, remainder, entry.getValue()));
                    keysWithObjects++;
                    continue;
                }
                for (int i = index; i < pathElements.length; i++) {
                    if (key.equals(prefixes[i - index])) {
                        int before = objects.size();
                        if (i + 1 == pathElements.length) {
                            addNestedObjects(entry.getValue(), objects);
                        } else {
                            collectNestedObjects(pathElements, i + 1, entry.getValue(), objects, storesFilteredSource);
                        }
                        if (objects.size() > before) {
                            keysWithObjects++;
                        }
                        break;
                    }
                }
            }
            if (keysWithObjects > 1 && storesFilteredSource) {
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

    /**
     * A nested object found in {@code _source}.
     *
     * @param map                the map the patches of its nested document go to
     * @param dottedKeyRemainder for an object found as a dotted key, the part of the key that is after the nested field, which is the
     *                           only key of {@code map}. {@code null} for one that is a map of {@code _source}.
     * @param dottedKeyValue     for an object found as a dotted key, the value of the key in {@code _source}, which the patches must
     *                           change where it is: {@code map} is not part of {@code _source}
     */
    record NestedObject(Map<String, Object> map, @Nullable String dottedKeyRemainder, @Nullable Object dottedKeyValue) {

        NestedObject(Map<String, Object> map) {
            this(map, null, null);
        }
    }

    private static void addNestedObjects(Object value, List<NestedObject> objects) {
        if (value instanceof Map<?, ?> rawMap) {
            @SuppressWarnings("unchecked")
            Map<String, Object> object = (Map<String, Object>) rawMap;
            objects.add(new NestedObject(object));
        } else if (value instanceof List<?> list) {
            // arrays of arrays of nested objects are flattened, as in XContentMapValues#extractNestedSources
            for (Object element : list) {
                addNestedObjects(element, objects);
            }
        }
    }

    /** {@code DocumentParser} reads {@code "nst."} as {@code "nst"}, as it splits the name at its dots and drops the empty end. */
    private static String withoutTrailingDots(String key) {
        int end = key.length();
        while (end > 0 && key.charAt(end - 1) == '.') {
            end--;
        }
        return end == key.length() ? key : key.substring(0, end);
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
