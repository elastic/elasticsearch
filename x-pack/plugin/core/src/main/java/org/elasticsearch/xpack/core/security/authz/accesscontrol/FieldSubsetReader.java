/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.core.security.authz.accesscontrol;

import org.apache.lucene.codecs.StoredFieldsReader;
import org.apache.lucene.index.BinaryDocValues;
import org.apache.lucene.index.ByteVectorValues;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.DocValuesSkipper;
import org.apache.lucene.index.DocValuesType;
import org.apache.lucene.index.FieldInfo;
import org.apache.lucene.index.FieldInfos;
import org.apache.lucene.index.Fields;
import org.apache.lucene.index.FilterDirectoryReader;
import org.apache.lucene.index.FilterLeafReader;
import org.apache.lucene.index.FloatVectorValues;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.NumericDocValues;
import org.apache.lucene.index.PointValues;
import org.apache.lucene.index.SortedDocValues;
import org.apache.lucene.index.SortedNumericDocValues;
import org.apache.lucene.index.SortedSetDocValues;
import org.apache.lucene.index.StoredFieldVisitor;
import org.apache.lucene.index.StoredFields;
import org.apache.lucene.index.TermState;
import org.apache.lucene.index.TermVectors;
import org.apache.lucene.index.Terms;
import org.apache.lucene.index.TermsEnum;
import org.apache.lucene.search.AcceptDocs;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.KnnCollector;
import org.apache.lucene.util.ArrayUtil;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.BytesRefBuilder;
import org.apache.lucene.util.FilterIterator;
import org.apache.lucene.util.IOBooleanSupplier;
import org.apache.lucene.util.automaton.CharacterRunAutomaton;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.logging.LoggerMessageFormat;
import org.elasticsearch.common.lucene.index.SequentialStoredFieldsLeafReader;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.core.BytesChargeable;
import org.elasticsearch.core.Tuple;
import org.elasticsearch.index.fielddata.MultiValuedSortableBinaryDocValues;
import org.elasticsearch.index.mapper.AbstractShapeGeometryFieldMapper;
import org.elasticsearch.index.mapper.FieldArrayContext;
import org.elasticsearch.index.mapper.FieldNamesFieldMapper;
import org.elasticsearch.index.mapper.IgnoreMalformedStoredValues;
import org.elasticsearch.index.mapper.IgnoredSourceFieldMapper;
import org.elasticsearch.index.mapper.MultiValuedBinaryDocValuesField;
import org.elasticsearch.index.mapper.OnFailureStoredValues;
import org.elasticsearch.index.mapper.SourceFieldMapper;
import org.elasticsearch.index.mapper.TextFamilyFieldType;
import org.elasticsearch.index.mapper.blockloader.docvalues.tracking.TrackingBinaryDocValues;
import org.elasticsearch.index.mapper.flattened.FlattenedFieldMapper;
import org.elasticsearch.index.mapper.flattened.KeyFilteredSlots;
import org.elasticsearch.transport.Transports;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentType;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;
import java.util.function.Predicate;

/**
 * A {@link FilterLeafReader} that exposes only a subset
 * of fields from the underlying wrapped reader.
 */
// based on lucene/test-framework's FieldFilterLeafReader.
public final class FieldSubsetReader extends SequentialStoredFieldsLeafReader {

    /**
     * Wraps a provided DirectoryReader, exposing a subset of fields.
     * <p>
     * Note that for convenience, the returned reader
     * can be used normally (e.g. passed to {@link DirectoryReader#openIfChanged(DirectoryReader)})
     * and so on.
     *
     * @param in       reader to filter
     * @param filter   fields to filter.
     * @param isMapped whether a field is mapped or not. Keys of a field with dynamic keys (e.g. a flattened field) must not count as
     *                 mapped, so that the companions such a field writes follow its FLS decision.
     */
    public static DirectoryReader wrap(
        DirectoryReader in,
        CharacterRunAutomaton filter,
        IgnoredSourceFieldMapper.IgnoredSourceFormat ignoredSourceFormat,
        Function<String, Boolean> isMapped
    ) throws IOException {
        return wrap(in, filter, filter, ignoredSourceFormat, isMapped);
    }

    /**
     * Like {@link #wrap(DirectoryReader, CharacterRunAutomaton, IgnoredSourceFieldMapper.IgnoredSourceFormat, Function)}, but exposes the
     * Lucene fields {@code fieldFilter} accepts while {@code filter} filters the paths inside {@code _source}, {@code _ignored_source} and
     * {@code _unmapped}. They differ when one Lucene field holds the values of paths the role does not all grant, like a flattened field.
     */
    public static DirectoryReader wrap(
        DirectoryReader in,
        CharacterRunAutomaton filter,
        CharacterRunAutomaton fieldFilter,
        IgnoredSourceFieldMapper.IgnoredSourceFormat ignoredSourceFormat,
        Function<String, Boolean> isMapped
    ) throws IOException {
        return new FieldSubsetDirectoryReader(in, filter, fieldFilter, ignoredSourceFormat, isMapped);
    }

    // wraps subreaders with fieldsubsetreaders.
    static class FieldSubsetDirectoryReader extends FilterDirectoryReader {

        private final CharacterRunAutomaton filter;
        private final CharacterRunAutomaton fieldFilter;
        private final IgnoredSourceFieldMapper.IgnoredSourceFormat ignoredSourceFormat;
        private final Function<String, Boolean> isMapped;

        FieldSubsetDirectoryReader(
            DirectoryReader in,
            final CharacterRunAutomaton filter,
            final CharacterRunAutomaton fieldFilter,
            final IgnoredSourceFieldMapper.IgnoredSourceFormat ignoredSourceFormat,
            Function<String, Boolean> isMapped
        ) throws IOException {
            super(in, new FilterDirectoryReader.SubReaderWrapper() {
                @Override
                public LeafReader wrap(LeafReader reader) {
                    try {
                        return new FieldSubsetReader(reader, filter, fieldFilter, ignoredSourceFormat, isMapped);
                    } catch (IOException e) {
                        throw new UncheckedIOException(e);
                    }
                }
            });
            this.filter = filter;
            this.fieldFilter = fieldFilter;
            this.ignoredSourceFormat = ignoredSourceFormat;
            this.isMapped = isMapped;
            verifyNoOtherFieldSubsetDirectoryReaderIsWrapped(in);
        }

        @Override
        protected DirectoryReader doWrapDirectoryReader(DirectoryReader in) throws IOException {
            return new FieldSubsetDirectoryReader(in, filter, fieldFilter, ignoredSourceFormat, isMapped);
        }

        /** Return the automaton that is used to filter fields. */
        CharacterRunAutomaton getFilter() {
            return filter;
        }

        private static void verifyNoOtherFieldSubsetDirectoryReaderIsWrapped(DirectoryReader reader) {
            if (reader instanceof FilterDirectoryReader filterDirectoryReader) {
                if (filterDirectoryReader instanceof FieldSubsetDirectoryReader) {
                    throw new IllegalArgumentException(
                        LoggerMessageFormat.format("Can't wrap [{}] twice", FieldSubsetDirectoryReader.class)
                    );
                } else {
                    verifyNoOtherFieldSubsetDirectoryReaderIsWrapped(filterDirectoryReader.getDelegate());
                }
            }
        }

        @Override
        public CacheHelper getReaderCacheHelper() {
            return in.getReaderCacheHelper();
        }
    }

    /** List of filtered fields */
    private final FieldInfos fieldInfos;
    /**
     * The keyed values of the {@code _unmapped} field, one slot for each value of an unmapped field, and their slot counts. The field is
     * always granted, as every field whose name starts with {@code _} is, so the unmapped fields it holds are filtered on their own name.
     */
    private static final String UNMAPPED_SINK_KEYED = FlattenedFieldMapper.UNMAPPED_SINK_NAME + FlattenedFieldMapper.KEYED_FIELD_SUFFIX;
    private static final String UNMAPPED_SINK_COUNTS = UNMAPPED_SINK_KEYED
        + MultiValuedBinaryDocValuesField.SeparateCount.COUNT_FIELD_SUFFIX;

    /** An automaton that only accepts authorized paths, filtering {@code _source}, {@code _ignored_source} and {@code _unmapped}. */
    private final CharacterRunAutomaton filter;
    private final IgnoredSourceFieldMapper.IgnoredSourceFormat ignoredSourceFormat;
    /** {@link Terms} cache with filtered stats for the {@link FieldNamesFieldMapper} field. */
    private volatile Optional<Terms> fieldNamesFilterTerms;

    /**
     * Wrap a single segment, exposing the Lucene fields {@code fieldFilter} accepts.
     */
    FieldSubsetReader(
        LeafReader in,
        CharacterRunAutomaton filter,
        CharacterRunAutomaton fieldFilter,
        IgnoredSourceFieldMapper.IgnoredSourceFormat ignoredSourceFormat,
        Function<String, Boolean> isMapped
    ) throws IOException {
        super(in);
        ArrayList<FieldInfo> filteredInfos = new ArrayList<>();
        for (FieldInfo fi : in.getFieldInfos()) {
            String name = fi.name;

            // Stored-value fallback companions (._original / ._ignore_malformed / ._on_failure) store a parent field's value(s) verbatim so
            // synthetic source can be rebuilt, and must be filtered under the parent's name (when the parent is unmapped, the companion is
            // all that represents it). A field that is itself mapped is filtered under its own name, even if it happens to end with one of
            // these suffixes, so only re-map when the field is not mapped.
            if (isMapped.apply(fi.getName()) == false) {
                name = storedValueFallbackCompanionParent(fi.getName());
            }

            // Resolved before .offsets, so that the counts of a flattened field's binary .offsets sidecar (<field>.offsets.counts) follow
            // the sidecar too.
            String countsSuffix = MultiValuedBinaryDocValuesField.SeparateCount.COUNT_FIELD_SUFFIX;
            if (name.endsWith(countsSuffix) && isMapped.apply(fi.getName()) == false) {
                String parent = stripSuffix(name, countsSuffix);
                if (parent.isEmpty() == false && companionParentExists(in.getFieldInfos(), parent, isMapped)) {
                    name = parent;
                }
            }

            // The .offsets sidecar records array order for its parent field's doc values, so its visibility must follow the parent.
            // Filtering it independently would leave orphaned offsets behind a hidden field, and synthetic source reconstruction would
            // then read offsets pointing at absent values. Only treat it as a companion when the parent exists, so a user field that
            // merely ends with the suffix but has no such parent is unaffected.
            if (name.endsWith(FieldArrayContext.OFFSETS_FIELD_NAME_SUFFIX) && isMapped.apply(fi.getName()) == false) {
                String parent = stripSuffix(name, FieldArrayContext.OFFSETS_FIELD_NAME_SUFFIX);
                if (companionParentExists(in.getFieldInfos(), parent, isMapped)) {
                    // Only a flattened field writes its offsets as binary doc values, and they point into its keyed values rather than
                    // into the field itself, so they follow <field>._keyed. The doc values type is checked rather than whether the keyed
                    // values exist, as a segment made only of arrays of nulls has offsets but no keyed values.
                    FieldInfo offsets = in.getFieldInfos().fieldInfo(name);
                    boolean flattened = offsets != null && offsets.getDocValuesType() == DocValuesType.BINARY;
                    name = flattened ? parent + FlattenedFieldMapper.KEYED_FIELD_SUFFIX : parent;
                }
            }

            // _ignored_source must always pass through to the synthetic-source loader so FLS content-filtering runs inside
            // FilteredIgnoredSourceDocValues. Blocking the binary doc values field entirely makes the loader see an empty
            // doc values iterator, silently dropping every value stored only in _ignored_source (e.g. dynamically-mapped
            // text fields in a logsdb index). The field is user-invisible regardless: getBinaryDocValues wraps it in
            // FilteredIgnoredSourceDocValues, which applies the FLS automaton to each stored entry.
            if (ignoredSourceFormat == IgnoredSourceFieldMapper.IgnoredSourceFormat.DOC_VALUES_IGNORED_SOURCE
                && IgnoredSourceFieldMapper.NAME.equals(name)) {
                filteredInfos.add(fi);
                continue;
            }

            if (fieldFilter.run(name)) {
                filteredInfos.add(fi);
            }
        }
        fieldInfos = new FieldInfos(filteredInfos.toArray(new FieldInfo[filteredInfos.size()]));
        this.filter = filter;
        this.ignoredSourceFormat = ignoredSourceFormat;
    }

    /**
     * Resolves the name a field should be filtered under, accounting for companion fields (.counts, ._original, etc.). Each such companion
     * fields appears in two field shapes that must both resolve to the same parent, so field-level security keeps or drops the parent and
     * its companion together: the companion field itself (e.g. {@code "user._ignore_malformed"}) and its {@code .counts} sibling written by
     * the SeparateCount doc-values framing (e.g. {@code "user._ignore_malformed.counts"}). Returns the parent field name when
     * {@code fieldName} is such a companion, or {@code fieldName} unchanged otherwise.
     */
    private static String storedValueFallbackCompanionParent(String fieldName) {
        String counts = MultiValuedBinaryDocValuesField.SeparateCount.COUNT_FIELD_SUFFIX;

        // A text-family field stores its original value in a <field>._original companion (ignore_above / normalized / over-length values).
        String original = TextFamilyFieldType.FALLBACK_FIELD_NAME_SUFFIX;
        if (fieldName.endsWith(original + counts)) {
            return stripSuffix(fieldName, original + counts);
        }
        if (fieldName.endsWith(original)) {
            return stripSuffix(fieldName, original);
        }

        // A value that failed to parse is kept verbatim in a <field>._ignore_malformed companion.
        String ignoreMalformed = IgnoreMalformedStoredValues.IGNORE_MALFORMED_FIELD_NAME_SUFFIX;
        if (fieldName.endsWith(ignoreMalformed + counts)) {
            return stripSuffix(fieldName, ignoreMalformed + counts);
        }
        if (fieldName.endsWith(ignoreMalformed)) {
            return stripSuffix(fieldName, ignoreMalformed);
        }

        // A value redirected by "doc_values.on_failure=ignore" is stored verbatim in a <field>._on_failure companion; synthetic source
        // reads it back (CompositeSyntheticFieldLoader#onFailureValuesLayer) to reconstruct the parent's full array. Both columns must
        // follow the same FLS decision as the parent so neither a denial nor a grant produces a truncated or leaked array.
        String onFailure = OnFailureStoredValues.ON_FAILURE_FIELD_NAME_SUFFIX;
        if (fieldName.endsWith(onFailure + counts)) {
            return stripSuffix(fieldName, onFailure + counts);
        }
        if (fieldName.endsWith(onFailure)) {
            return stripSuffix(fieldName, onFailure);
        }

        // A flattened field keeps the values that trip ignore_above in a <field>._keyed._ignored companion. Its .offsets point into these
        // as well as into the keyed values, so both must follow the keyed values' FLS decision.
        String keyedIgnored = FlattenedFieldMapper.KEYED_IGNORED_VALUES_FIELD_SUFFIX;
        if (fieldName.endsWith(keyedIgnored + counts)) {
            return stripSuffix(fieldName, keyedIgnored + counts) + FlattenedFieldMapper.KEYED_FIELD_SUFFIX;
        }
        if (fieldName.endsWith(keyedIgnored)) {
            return stripSuffix(fieldName, keyedIgnored) + FlattenedFieldMapper.KEYED_FIELD_SUFFIX;
        }

        // A columnar geo_shape field stores its normalized geometries in a <field>.source_geometry companion so synthetic source
        // can be rebuilt
        if (fieldName.endsWith(AbstractShapeGeometryFieldMapper.SOURCE_GEOMETRY_FIELD_NAME_SUFFIX)) {
            return stripSuffix(fieldName, AbstractShapeGeometryFieldMapper.SOURCE_GEOMETRY_FIELD_NAME_SUFFIX);
        }

        return fieldName;
    }

    /**
     * Whether {@code parent} exists, so that a field named {@code parent + suffix} is its companion. The mapping is checked as well as the
     * segment: a companion can be written without its parent (e.g. a document whose array holds only nulls), so a segment made only of
     * such documents has the companion but not the parent. The segment is still checked for parents that are not mapped field types.
     */
    private static boolean companionParentExists(FieldInfos fieldInfos, String parent, Function<String, Boolean> isMapped) {
        return isMapped.apply(parent) || fieldInfos.fieldInfo(parent) != null;
    }

    private static String stripSuffix(String value, String suffix) {
        return value.substring(0, value.length() - suffix.length());
    }

    /** returns true if this field is allowed. */
    boolean hasField(String field) {
        return fieldInfos.fieldInfo(field) != null;
    }

    @Override
    public FieldInfos getFieldInfos() {
        return fieldInfos;
    }

    @Override
    public TermVectors termVectors() throws IOException {
        TermVectors termVectors = super.termVectors();
        return new TermVectors() {
            @Override
            public Fields get(int doc) throws IOException {
                Fields f = termVectors.get(doc);
                if (f == null) {
                    return null;
                }
                f = new FieldFilterFields(f);
                // we need to check for emptyness, so we can return null:
                return f.iterator().hasNext() ? f : null;
            }
        };
    }

    @Override
    public StoredFields storedFields() throws IOException {
        StoredFields storedFields = super.storedFields();
        return new StoredFields() {
            @Override
            public void prefetch(int docID) throws IOException {
                storedFields.prefetch(docID);
            }

            @Override
            public void document(int docID, StoredFieldVisitor visitor) throws IOException {
                storedFields.document(docID, new FieldSubsetStoredFieldVisitor(visitor, ignoredSourceFormat));
            }
        };
    }

    /** Filter a map by a {@link CharacterRunAutomaton} that defines the fields to retain. */
    @SuppressWarnings("unchecked")
    static Map<String, Object> filter(Map<String, ?> map, CharacterRunAutomaton includeAutomaton, int initialState) {
        Map<String, Object> filtered = new HashMap<>();
        for (Map.Entry<String, ?> entry : map.entrySet()) {
            String key = entry.getKey();

            int state = step(includeAutomaton, key, initialState);
            if (state == -1) {
                continue;
            }

            Object value = entry.getValue();

            if (value instanceof Map) {
                state = includeAutomaton.step(state, '.');
                if (state == -1) {
                    continue;
                }

                Map<String, ?> mapValue = (Map<String, ?>) value;
                Map<String, Object> filteredValue = filter(mapValue, includeAutomaton, state);
                if (filteredValue.isEmpty() == false) {
                    filtered.put(key, filteredValue);
                }
            } else if (value instanceof Iterable<?> iterableValue) {
                // Check emptiness before filtering: an empty original array carries no user data to deny.
                // Dropping it would silently remove _ignored_source suppression tombstones written for
                // copy_to destination fields, letting the doc-values loader leak copied values into _source.
                boolean originallyEmpty = iterableValue.iterator().hasNext() == false;
                List<Object> filteredValue = filter(iterableValue, includeAutomaton, state);
                if (filteredValue.isEmpty() == false || originallyEmpty) {
                    filtered.put(key, filteredValue);
                }
            } else if (includeAutomaton.isAccept(state)) {
                filtered.put(key, value);
            }
        }
        return filtered;
    }

    /** Filter a list by a {@link CharacterRunAutomaton} that defines the fields to retain. */
    @SuppressWarnings("unchecked")
    private static List<Object> filter(Iterable<?> iterable, CharacterRunAutomaton includeAutomaton, int initialState) {
        List<Object> filtered = new ArrayList<>();
        for (Object value : iterable) {
            if (value instanceof Map) {
                int state = includeAutomaton.step(initialState, '.');
                if (state == -1) {
                    continue;
                }
                Map<String, Object> filteredValue = filter((Map<String, ?>) value, includeAutomaton, state);
                filtered.add(filteredValue);
            } else if (value instanceof Iterable) {
                List<Object> filteredValue = filter((Iterable<?>) value, includeAutomaton, initialState);
                if (filteredValue.isEmpty() == false) {
                    filtered.add(filteredValue);
                }
            } else if (includeAutomaton.isAccept(initialState)) {
                filtered.add(value);
            }
        }
        return filtered;
    }

    /** Step through all characters of the provided string, and return the
     *  resulting state, or -1 if that did not lead to a valid state. */
    public static int step(CharacterRunAutomaton automaton, String key, int state) {
        for (int i = 0; state != -1 && i < key.length();) {
            final int cp = key.codePointAt(i);
            state = automaton.step(state, cp);
            i += Character.charCount(cp);
        }
        return state;
    }

    @Override
    protected StoredFieldsReader doGetSequentialStoredFieldsReader(StoredFieldsReader reader) {
        return new FieldSubsetStoredFieldsReader(reader, ignoredSourceFormat);
    }

    @Override
    public Terms terms(String field) throws IOException {
        return wrapTerms(super.terms(field), field);
    }

    @Override
    public NumericDocValues getNumericDocValues(String field) throws IOException {
        if (hasField(field) == false || isIgnoredSourceCountsField(field)) {
            return null;
        }
        NumericDocValues dv = super.getNumericDocValues(field);
        if (dv != null && UNMAPPED_SINK_COUNTS.equals(field)) {
            BinaryDocValues slots = super.getBinaryDocValues(UNMAPPED_SINK_KEYED);
            return slots == null ? dv : new GrantedUnmappedFieldCounts(new GrantedUnmappedFields(slots, dv, filter));
        }
        return dv;
    }

    @Override
    public BinaryDocValues getBinaryDocValues(String field) throws IOException {
        if (hasField(field) == false) {
            return null;
        }

        BinaryDocValues dv = super.getBinaryDocValues(field);
        if (isIgnoredSourceDocValues(dv, field)) {
            return new FilteredIgnoredSourceDocValues(in, dv, ignoredSourceFormat, filter);
        }
        if (dv != null && UNMAPPED_SINK_KEYED.equals(field)) {
            NumericDocValues counts = super.getNumericDocValues(UNMAPPED_SINK_COUNTS);
            return counts == null ? dv : new GrantedUnmappedFieldSlots(new GrantedUnmappedFields(dv, counts, filter));
        }
        return dv;
    }

    /**
     * Returns whether these binary doc values are for ignored source.
     */
    private boolean isIgnoredSourceDocValues(BinaryDocValues dv, String field) {
        return dv != null
            && IgnoredSourceFieldMapper.NAME.equals(field)
            && ignoredSourceFormat == IgnoredSourceFieldMapper.IgnoredSourceFormat.DOC_VALUES_IGNORED_SOURCE;
    }

    /**
     * Returns whether this is the companion {@code .counts} field of the {@code _ignored_source} binary doc values.
     * <p>
     * These counts must be hidden from callers: {@link FilteredIgnoredSourceDocValues} re-encodes the surviving values in the
     * {@link MultiValuedBinaryDocValuesField.IntegratedCount} format, but
     * {@link MultiValuedSortableBinaryDocValues#fromMultiValued(LeafReader, String, BinaryDocValues)} picks the decoding format based on
     * whether a {@code .counts} field is present. Leaving it visible makes the filtered payload be read as
     * {@link MultiValuedBinaryDocValuesField.SeparateCount} against unfiltered counts, which mis-decodes the values.
     */
    private boolean isIgnoredSourceCountsField(String field) {
        return (IgnoredSourceFieldMapper.NAME + MultiValuedBinaryDocValuesField.SeparateCount.COUNT_FIELD_SUFFIX).equals(field)
            && ignoredSourceFormat == IgnoredSourceFieldMapper.IgnoredSourceFormat.DOC_VALUES_IGNORED_SOURCE;
    }

    @Override
    public SortedDocValues getSortedDocValues(String field) throws IOException {
        return hasField(field) ? super.getSortedDocValues(field) : null;
    }

    @Override
    public SortedNumericDocValues getSortedNumericDocValues(String field) throws IOException {
        return hasField(field) ? super.getSortedNumericDocValues(field) : null;
    }

    @Override
    public SortedSetDocValues getSortedSetDocValues(String field) throws IOException {
        return hasField(field) ? super.getSortedSetDocValues(field) : null;
    }

    @Override
    public DocValuesSkipper getDocValuesSkipper(String field) throws IOException {
        if (hasField(field) == false || isFilteredCountsField(field)) {
            return null;
        }
        return super.getDocValuesSkipper(field);
    }

    /**
     * Returns whether {@code field} is a counts field that stays visible but whose numeric doc values this reader filters:
     * {@code _ignored_source.counts}, which {@link #getNumericDocValues} hides, and {@code _unmapped._keyed.counts}, which it
     * reduces to the slots of granted unmapped fields. The skipper stored for such a field summarizes the unfiltered values,
     * including those of hidden fields, so it must not be exposed. Returning no skipper is always correct: readers treat it
     * as optional and read the doc values without one.
     */
    private boolean isFilteredCountsField(String field) {
        return isIgnoredSourceCountsField(field) || UNMAPPED_SINK_COUNTS.equals(field);
    }

    /**
     * The slots of the {@code _unmapped} field for one document at a time, keeping only those of the unmapped fields that
     * {@code filter} grants. Each slot is {@code [valueLength+1]key\0value}, or {@code [0]key\0} for a null, and is kept as it is,
     * so the granted slots read like the slots of a document that only held those fields.
     */
    private static final class GrantedUnmappedFields {
        private final BinaryDocValues slots;
        private final NumericDocValues counts;
        private final CharacterRunAutomaton filter;
        private final MultiValuedBinaryDocValuesField.KeyedArrayOrderInlineNull.SlotReader reader =
            new MultiValuedBinaryDocValuesField.KeyedArrayOrderInlineNull.SlotReader();
        private final BytesRefBuilder granted = new BytesRefBuilder();
        private int grantedCount;

        GrantedUnmappedFields(BinaryDocValues slots, NumericDocValues counts, CharacterRunAutomaton filter) {
            this.slots = slots;
            this.counts = counts;
            this.filter = filter;
        }

        /** Reads the slots of {@code doc}, and returns whether any is granted. */
        boolean advanceExact(int doc) throws IOException {
            granted.clear();
            grantedCount = 0;
            if (counts.advanceExact(doc) == false || slots.advanceExact(doc) == false) {
                return false;
            }
            BytesRef blob = slots.binaryValue();
            reader.reset(blob, Math.toIntExact(counts.longValue()));
            while (reader.next()) {
                if (filter.run(reader.key())) {
                    granted.append(blob.bytes, reader.slotStart(), reader.slotEnd() - reader.slotStart());
                    grantedCount++;
                }
            }
            return grantedCount > 0;
        }

        /** Advances to the first document from {@code doc} on that has a granted slot. */
        int advanceFrom(int doc) throws IOException {
            while (doc != DocIdSetIterator.NO_MORE_DOCS && advanceExact(doc) == false) {
                doc = slots.nextDoc();
            }
            return doc;
        }
    }

    /**
     * The binary doc values of the {@code _unmapped} field, holding only the slots of the granted unmapped fields. The synthetic
     * source loader of the field reads the slots as they are stored instead, and skips those of the other fields as it decodes them.
     */
    private static final class GrantedUnmappedFieldSlots extends BinaryDocValues implements KeyFilteredSlots {
        private final GrantedUnmappedFields fields;
        private int doc = -1;

        GrantedUnmappedFieldSlots(GrantedUnmappedFields fields) {
            this.fields = fields;
        }

        @Override
        public BinaryDocValues storedSlots() {
            return fields.slots;
        }

        @Override
        public NumericDocValues storedCounts() {
            return fields.counts;
        }

        @Override
        public boolean grants(String key) {
            return fields.filter.run(key);
        }

        @Override
        public BytesRef binaryValue() {
            return fields.granted.get();
        }

        @Override
        public boolean advanceExact(int target) throws IOException {
            doc = target;
            return fields.advanceExact(target);
        }

        @Override
        public int docID() {
            return doc;
        }

        @Override
        public int nextDoc() throws IOException {
            return doc = fields.advanceFrom(fields.slots.nextDoc());
        }

        @Override
        public int advance(int target) throws IOException {
            return doc = fields.advanceFrom(fields.slots.advance(target));
        }

        @Override
        public long cost() {
            return fields.slots.cost();
        }
    }

    /** The {@code .counts} companion of the {@code _unmapped} field, counting only the slots of the granted unmapped fields. */
    private static final class GrantedUnmappedFieldCounts extends NumericDocValues {
        private final GrantedUnmappedFields fields;
        private int doc = -1;

        GrantedUnmappedFieldCounts(GrantedUnmappedFields fields) {
            this.fields = fields;
        }

        @Override
        public long longValue() {
            return fields.grantedCount;
        }

        @Override
        public boolean advanceExact(int target) throws IOException {
            doc = target;
            return fields.advanceExact(target);
        }

        @Override
        public int docID() {
            return doc;
        }

        @Override
        public int nextDoc() throws IOException {
            return doc = fields.advanceFrom(fields.slots.nextDoc());
        }

        @Override
        public int advance(int target) throws IOException {
            return doc = fields.advanceFrom(fields.slots.advance(target));
        }

        @Override
        public long cost() {
            return fields.counts.cost();
        }
    }

    /**
     * Wraps {@link BinaryDocValues} for the {@code _ignored_source} field to apply field-level security filtering.
     * <p>
     * Per-document values are decoded via {@link MultiValuedSortableBinaryDocValues}, filtered through the FLS field automaton, and the
     * surviving values are stored as a list. Extending {@link MultiValuedSortableBinaryDocValues.DecodedBinaryDocValues} lets
     * {@link MultiValuedSortableBinaryDocValues#fromMultiValued} read those values directly, avoiding the otherwise-necessary step of
     * re-encoding them into a blob that the caller would immediately parse apart again. {@link #binaryValue()} encodes on demand as a
     * fallback for anything that reads this instance as a plain {@link BinaryDocValues}.
     */
    private static final class FilteredIgnoredSourceDocValues extends MultiValuedSortableBinaryDocValues.DecodedBinaryDocValues
        implements
            BytesChargeable {

        private final BinaryDocValues delegate;
        private final MultiValuedSortableBinaryDocValues multiValues;
        private final IgnoredSourceFieldMapper.IgnoredSourceFormat ignoredSourceFormat;
        /** Held rather than built per entry: both capture {@link #filter}, so constructing them in the loop allocates on every value. */
        private final Function<Map<String, Object>, Map<String, Object>> mapFilter;
        private final Predicate<String> nameFilter;
        private final List<BytesRef> filteredValues = new ArrayList<>();
        private int nextValueIndex;
        private BytesRef encodedValue;

        FilteredIgnoredSourceDocValues(
            LeafReader reader,
            BinaryDocValues dv,
            IgnoredSourceFieldMapper.IgnoredSourceFormat ignoredSourceFormat,
            CharacterRunAutomaton filter
        ) throws IOException {
            this.delegate = dv;
            this.ignoredSourceFormat = ignoredSourceFormat;
            this.mapFilter = v -> filter(v, filter, 0);
            this.nameFilter = filter::run;
            // convert incoming binary doc values to reuse the code provided by MultiValuedSortableBinaryDocValues
            this.multiValues = MultiValuedSortableBinaryDocValues.fromMultiValued(reader, IgnoredSourceFieldMapper.NAME, dv);
        }

        @Override
        public long bytesToCharge() {
            return delegate instanceof BytesChargeable estimator ? estimator.bytesToCharge() : TrackingBinaryDocValues.ESTIMATED_SIZE;
        }

        @Override
        public boolean advanceExact(int target) throws IOException {
            clear();

            if (multiValues.advanceExact(target) == false) {
                return false;
            }

            // iterate over all ignored-source entries for this document and apply FLS filtering
            int count = multiValues.docValueCount();
            for (int i = 0; i < count; i++) {
                BytesRef value = multiValues.nextValue();
                BytesRef filtered = ignoredSourceFormat.filterValue(value, mapFilter, nameFilter);
                if (filtered != null) {
                    // deep copy because nextValue() reuses an internal scratch buffer
                    filteredValues.add(BytesRef.deepCopyOf(filtered));
                }
            }

            return filteredValues.isEmpty() == false;
        }

        private void clear() {
            filteredValues.clear();
            nextValueIndex = 0;
            encodedValue = null;
        }

        @Override
        public int docValueCount() {
            return filteredValues.size();
        }

        @Override
        public BytesRef nextValue() {
            return filteredValues.get(nextValueIndex++);
        }

        @Override
        public BytesRef binaryValue() {
            if (encodedValue == null && filteredValues.isEmpty() == false) {
                // Only for callers that read this as a plain BinaryDocValues; readers of _ignored_source take the decoded path.
                encodedValue = MultiValuedBinaryDocValuesField.IntegratedCount.encode(filteredValues);
            }
            return encodedValue;
        }

        @Override
        public int docID() {
            return delegate.docID();
        }

        @Override
        public int nextDoc() throws IOException {
            return delegate.nextDoc();
        }

        @Override
        public int advance(int target) throws IOException {
            return delegate.advance(target);
        }

        @Override
        public long cost() {
            return delegate.cost();
        }
    }

    @Override
    public NumericDocValues getNormValues(String field) throws IOException {
        return hasField(field) ? super.getNormValues(field) : null;
    }

    @Override
    public FloatVectorValues getFloatVectorValues(String field) throws IOException {
        return hasField(field) ? super.getFloatVectorValues(field) : null;
    }

    @Override
    public void searchNearestVectors(String field, float[] target, KnnCollector collector, AcceptDocs acceptDocs) throws IOException {
        if (hasField(field)) {
            super.searchNearestVectors(field, target, collector, acceptDocs);
        }
    }

    @Override
    public ByteVectorValues getByteVectorValues(String field) throws IOException {
        return hasField(field) ? super.getByteVectorValues(field) : null;
    }

    @Override
    public void searchNearestVectors(String field, byte[] target, KnnCollector collector, AcceptDocs acceptDocs) throws IOException {
        if (hasField(field)) {
            super.searchNearestVectors(field, target, collector, acceptDocs);
        }
    }

    // we share core cache keys (for e.g. fielddata)

    @Override
    public CacheHelper getCoreCacheHelper() {
        return in.getCoreCacheHelper();
    }

    @Override
    public CacheHelper getReaderCacheHelper() {
        return in.getReaderCacheHelper();
    }

    /**
     * StoredFields impl that filters out stored fields and source fields that should not be visible.
     */
    class FieldSubsetStoredFieldsReader extends StoredFieldsReader {
        final StoredFieldsReader reader;
        final IgnoredSourceFieldMapper.IgnoredSourceFormat ignoredSourceFormat;

        FieldSubsetStoredFieldsReader(StoredFieldsReader reader, IgnoredSourceFieldMapper.IgnoredSourceFormat ignoredSourceFormat) {
            this.reader = reader;
            this.ignoredSourceFormat = ignoredSourceFormat;
        }

        @Override
        public void document(int docID, StoredFieldVisitor visitor) throws IOException {
            reader.document(docID, new FieldSubsetStoredFieldVisitor(visitor, ignoredSourceFormat));
        }

        @Override
        public StoredFieldsReader clone() {
            return new FieldSubsetStoredFieldsReader(reader.clone(), ignoredSourceFormat);
        }

        @Override
        public StoredFieldsReader getMergeInstance() {
            return new FieldSubsetStoredFieldsReader(reader.getMergeInstance(), ignoredSourceFormat);
        }

        @Override
        public void checkIntegrity() throws IOException {
            reader.checkIntegrity();
        }

        @Override
        public void close() throws IOException {
            reader.close();
        }
    }

    /**
     * A field visitor that filters out stored fields and source fields that should not be visible.
     */
    class FieldSubsetStoredFieldVisitor extends StoredFieldVisitor {
        final StoredFieldVisitor visitor;
        final IgnoredSourceFieldMapper.IgnoredSourceFormat ignoredSourceFormat;

        FieldSubsetStoredFieldVisitor(StoredFieldVisitor visitor, IgnoredSourceFieldMapper.IgnoredSourceFormat ignoredSourceFormat) {
            this.visitor = visitor;
            this.ignoredSourceFormat = ignoredSourceFormat;
        }

        @Override
        public void binaryField(FieldInfo fieldInfo, byte[] value) throws IOException {
            if (SourceFieldMapper.NAME.equals(fieldInfo.name)) {
                // for _source, parse, filter out the fields we care about, and serialize back downstream
                BytesReference bytes = new BytesArray(value);
                Tuple<XContentType, Map<String, Object>> result = XContentHelper.convertToMap(bytes, true);
                Map<String, Object> transformedSource = filter(result.v2(), filter, 0);
                XContentBuilder xContentBuilder = XContentBuilder.builder(result.v1().xContent()).map(transformedSource);
                visitor.binaryField(fieldInfo, BytesReference.toBytes(BytesReference.bytes(xContentBuilder)));
            } else if (IgnoredSourceFieldMapper.NAME.equals(fieldInfo.name)) {
                assert ignoredSourceFormat != IgnoredSourceFieldMapper.IgnoredSourceFormat.NO_IGNORED_SOURCE;
                BytesRef valueRef = new BytesRef(value);
                BytesRef filtered = ignoredSourceFormat.filterValue(valueRef, v -> filter(v, filter, 0), filter::run);
                if (filtered != null) {
                    byte[] filteredBytes = ArrayUtil.copyOfSubArray(filtered.bytes, filtered.offset, filtered.offset + filtered.length);
                    visitor.binaryField(fieldInfo, filteredBytes);
                }
            } else {
                visitor.binaryField(fieldInfo, value);
            }
        }

        @Override
        public void stringField(FieldInfo fieldInfo, String value) throws IOException {
            visitor.stringField(fieldInfo, value);
        }

        @Override
        public void intField(FieldInfo fieldInfo, int value) throws IOException {
            visitor.intField(fieldInfo, value);
        }

        @Override
        public void longField(FieldInfo fieldInfo, long value) throws IOException {
            visitor.longField(fieldInfo, value);
        }

        @Override
        public void floatField(FieldInfo fieldInfo, float value) throws IOException {
            visitor.floatField(fieldInfo, value);
        }

        @Override
        public void doubleField(FieldInfo fieldInfo, double value) throws IOException {
            visitor.doubleField(fieldInfo, value);
        }

        @Override
        public StoredFieldVisitor.Status needsField(FieldInfo fieldInfo) throws IOException {
            return hasField(fieldInfo.name) ? visitor.needsField(fieldInfo) : StoredFieldVisitor.Status.NO;
        }
    }

    /**
     * Filters the Fields instance from the postings.
     * <p>
     * In addition to only returning fields allowed in this subset,
     * the ES internal _field_names (used by exists filter) has special handling,
     * to hide terms for fields that don't exist.
     */
    class FieldFilterFields extends FilterFields {

        FieldFilterFields(Fields in) {
            super(in);
        }

        @Override
        public int size() {
            // this information is not cheap, return -1 like MultiFields does:
            return -1;
        }

        @Override
        public Iterator<String> iterator() {
            return new FilterIterator<String, String>(super.iterator()) {
                @Override
                protected boolean predicateFunction(String field) {
                    return hasField(field);
                }
            };
        }

        @Override
        public Terms terms(String field) throws IOException {
            return wrapTerms(super.terms(field), field);
        }
    }

    private Terms wrapTerms(Terms terms, String field) throws IOException {
        if (hasField(field) == false) {
            return null;
        } else if (FieldNamesFieldMapper.NAME.equals(field)) {
            // For the _field_names field, fields for the document are encoded as postings, where term is the field, so we hide terms for
            // fields we filter out.
            // Compute this lazily so that the DirectoryReader wrapper works together with RewriteCachingDirectoryReader (used by the
            // can match phase in the frozen tier), which does not implement the terms() method.
            if (fieldNamesFilterTerms == null) {
                synchronized (this) {
                    if (fieldNamesFilterTerms == null) {
                        assert Transports.assertNotTransportThread("resolving filter terms");
                        final Terms fieldNameTerms = super.terms(FieldNamesFieldMapper.NAME);
                        this.fieldNamesFilterTerms = fieldNameTerms == null
                            ? Optional.empty()
                            : Optional.of(new FieldNamesTerms(fieldNameTerms));
                    }
                }
            }
            return fieldNamesFilterTerms.orElse(null);
        } else {
            return terms;
        }
    }

    /**
     * Terms impl for _field_names (used by exists filter) that filters out terms
     * representing fields that should not be visible in this reader.
     */
    class FieldNamesTerms extends FilterTerms {
        final long size;
        final long sumDocFreq;
        final long sumTotalFreq;

        FieldNamesTerms(Terms in) throws IOException {
            super(in);
            assert in.hasFreqs() == false;
            // re-compute the stats for the field to take
            // into account the filtered terms.
            final TermsEnum e = iterator();
            long size = 0, sumDocFreq = 0, sumTotalFreq = 0;
            while (e.next() != null) {
                size++;
                sumDocFreq += e.docFreq();
                sumTotalFreq += e.totalTermFreq();
            }
            this.size = size;
            this.sumDocFreq = sumDocFreq;
            this.sumTotalFreq = sumTotalFreq;
        }

        @Override
        public TermsEnum iterator() throws IOException {
            return new FieldNamesTermsEnum(in.iterator());
        }

        @Override
        public long size() throws IOException {
            return size;
        }

        @Override
        public long getSumDocFreq() throws IOException {
            return sumDocFreq;
        }

        @Override
        public long getSumTotalTermFreq() throws IOException {
            return sumTotalFreq;
        }

        @Override
        public int getDocCount() throws IOException {
            // it is costly to recompute this value so we assume that docCount == maxDoc.
            return maxDoc();
        }
    }

    /**
     * TermsEnum impl for _field_names (used by exists filter) that filters out terms
     * representing fields that should not be visible in this reader.
     */
    class FieldNamesTermsEnum extends FilterTermsEnum {

        FieldNamesTermsEnum(TermsEnum in) {
            super(in);
        }

        /** Return true if term is accepted (matches a field name in this reader). */
        boolean accept(BytesRef term) {
            return hasField(term.utf8ToString());
        }

        @Override
        public boolean seekExact(BytesRef term) throws IOException {
            return accept(term) && in.seekExact(term);
        }

        @Override
        public IOBooleanSupplier prepareSeekExact(BytesRef term) throws IOException {
            // TermStates uses this method before seekExact(term, state), so the field filter must be applied at both stages.
            return accept(term) ? in.prepareSeekExact(term) : null;
        }

        @Override
        public void seekExact(BytesRef term, TermState state) throws IOException {
            if (accept(term) == false) {
                throw new IllegalStateException("Tried to seek using a TermState from a different reader!");
            }
            in.seekExact(term, state);
        }

        @Override
        public SeekStatus seekCeil(BytesRef term) throws IOException {
            SeekStatus status = in.seekCeil(term);
            if (status == SeekStatus.END || accept(term())) {
                return status;
            }
            return next() == null ? SeekStatus.END : SeekStatus.NOT_FOUND;
        }

        @Override
        public BytesRef next() throws IOException {
            BytesRef next;
            while ((next = in.next()) != null) {
                if (accept(next)) {
                    break;
                }
            }
            return next;
        }

        // we don't support ordinals, but _field_names is not used in this way

        @Override
        public void seekExact(long ord) throws IOException {
            throw new UnsupportedOperationException();
        }

        @Override
        public long ord() throws IOException {
            throw new UnsupportedOperationException();
        }
    }

    @Override
    public PointValues getPointValues(String fieldName) throws IOException {
        if (hasField(fieldName)) {
            return super.getPointValues(fieldName);
        } else {
            return null;
        }
    }
}
