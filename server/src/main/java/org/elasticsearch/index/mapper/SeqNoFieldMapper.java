/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.mapper;

import org.apache.lucene.document.Field;
import org.apache.lucene.document.FieldType;
import org.apache.lucene.document.LongPoint;
import org.apache.lucene.document.NumericDocValuesField;
import org.apache.lucene.document.column.LongColumn;
import org.apache.lucene.index.DocValuesType;
import org.apache.lucene.index.IndexableFieldType;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.NumericDocValues;
import org.apache.lucene.search.Query;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.NumericUtils;
import org.elasticsearch.common.lucene.search.Queries;
import org.elasticsearch.common.util.ByteUtils;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.fielddata.FieldDataContext;
import org.elasticsearch.index.fielddata.IndexFieldData;
import org.elasticsearch.index.fielddata.IndexNumericFieldData.NumericType;
import org.elasticsearch.index.fielddata.plain.SortedNumericIndexFieldData;
import org.elasticsearch.index.query.SearchExecutionContext;
import org.elasticsearch.index.seqno.SequenceNumbers;
import org.elasticsearch.script.field.SeqNoDocValuesField;
import org.elasticsearch.sourcebatch.MappedColumns;

import java.io.IOException;
import java.util.Collection;
import java.util.Collections;
import java.util.Map;
import java.util.Set;

/**
 * Mapper for the {@code _seq_no} field.
 *
 * We expect to use the seq# for sorting, during collision checking and for
 * doing range searches. Therefore the {@code _seq_no} field is stored both
 * as a numeric doc value and as numeric indexed field.
 *
 * This mapper also manages the primary term field, which has no ES named
 * equivalent. The primary term is only used during collision after receiving
 * identical seq# values for two document copies. The primary term is stored as
 * a doc value field without being indexed, since it is only intended for use
 * as a key-value lookup.
 */
public class SeqNoFieldMapper extends MetadataFieldMapper {

    // Like Lucene's LongField but single-valued (NUMERIC doc values instead of SORTED_NUMERIC doc values)
    private static class SingleValueLongField extends Field {

        private static final FieldType FIELD_TYPE;
        static {
            FieldType ft = new FieldType();
            ft.setDimensions(1, Long.BYTES);
            ft.setDocValuesType(DocValuesType.NUMERIC);
            FIELD_TYPE = freezeAndDeduplicateFieldType(ft);
        }

        SingleValueLongField(String field) {
            super(field, FIELD_TYPE);
            fieldsData = SequenceNumbers.UNASSIGNED_SEQ_NO;
        }

        @Override
        public BytesRef binaryValue() {
            final byte[] pointValue = new byte[Long.BYTES];
            NumericUtils.longToSortableBytes((Long) fieldsData, pointValue, 0);
            return new BytesRef(pointValue);
        }

        @Override
        public String toString() {
            return getClass().getSimpleName() + " <" + name + ':' + fieldsData + '>';
        }

    }

    /**
     * A sequence ID, which is made up of a sequence number (both the searchable
     * and doc_value version of the field) and the primary term.
     */
    public static class SequenceIDFields {

        private static final Field TOMBSTONE_FIELD = new NumericDocValuesField(TOMBSTONE_NAME, 1);

        private final Field seqNo;
        private final Field primaryTerm = new NumericDocValuesField(PRIMARY_TERM_NAME, SequenceNumbers.UNASSIGNED_PRIMARY_TERM);
        private final boolean isTombstone;

        private SequenceIDFields(SeqNoIndexOptions seqNoIndexOptions, boolean isTombstone) {
            this.isTombstone = isTombstone;
            this.seqNo = switch (seqNoIndexOptions) {
                case POINTS_AND_DOC_VALUES -> new SingleValueLongField(NAME);
                case DOC_VALUES_ONLY -> NumericDocValuesField.indexedField(NAME, SequenceNumbers.UNASSIGNED_SEQ_NO);
            };
        }

        public void addFields(LuceneDocument document) {
            document.add(seqNo);
            document.add(primaryTerm);
            if (isTombstone) {
                document.add(TOMBSTONE_FIELD);
            }
        }

        /**
         * Update the values of the {@code _seq_no} and {@code primary_term} fields
         * to the specified value. Called in the engine long after parsing.
         */
        public void set(long seqNo, long primaryTerm) {
            this.seqNo.setLongValue(seqNo);
            this.primaryTerm.setLongValue(primaryTerm);
        }

        /**
         * Build and empty sequence ID who's values can be assigned later by
         * calling {@link #set}.
         */
        public static SequenceIDFields emptySeqID(SeqNoIndexOptions seqNoIndexOptions) {
            return new SequenceIDFields(seqNoIndexOptions, false);
        }

        public static SequenceIDFields tombstone(SeqNoIndexOptions seqNoIndexOptions) {
            return new SequenceIDFields(seqNoIndexOptions, true);
        }
    }

    public static final String NAME = "_seq_no";
    public static final String CONTENT_TYPE = "_seq_no";
    public static final String PRIMARY_TERM_NAME = "_primary_term";
    public static final String TOMBSTONE_NAME = "_tombstone";
    /**
     * Doc-values-only companions to {@code _seq_no} / {@code _primary_term}, present only on indices that support in-place doc-values
     * updates. They hold the sequence number and primary term of the most recent in-place update so optimistic-concurrency reads can
     * recover the document's current identity even though {@code _seq_no} itself is left untouched by the update.
     */
    public static final String DV_UPDATE_SEQ_NO_NAME = "_dv_update_seq_no";
    public static final String DV_UPDATE_PRIMARY_TERM_NAME = "_dv_update_primary_term";

    /**
     * Reads a document's <em>effective</em> sequence number and primary term into {@code out} as {@code [seqNo, primaryTerm]}. This is the
     * canonical way to read a document's identity for optimistic concurrency and realtime get; do not read {@code _seq_no} doc values
     * directly for that purpose.
     * <p>
     * An in-place doc-values update cannot rewrite {@code _seq_no} (it carries a point or a doc-values skipper), so it leaves
     * {@code _seq_no}/{@code _primary_term} untouched and records its own values in the {@link #DV_UPDATE_SEQ_NO_NAME} /
     * {@link #DV_UPDATE_PRIMARY_TERM_NAME} companion columns. The effective identity is therefore whichever sequence number is higher,
     * paired with the matching primary term. When the companion columns are absent (every non-columnar index, and any document never
     * updated in place) this returns exactly {@code _seq_no} / {@code _primary_term}.
     * <p>
     * The raw {@code _seq_no} doc value remains the <em>original</em> operation's sequence number and is what history reconstruction
     * (peer recovery, CCR) must read, since each in-place update contributes its own born-soft-deleted history document at its own
     * sequence number.
     */
    public static void readEffectiveSeqNoAndTerm(LeafReader reader, int docId, long[] out) throws IOException {
        assert out.length == 2 : "expected a [seqNo, primaryTerm] pair";
        // Base _seq_no/_primary_term are required here (this path runs with sequence numbers enabled); a missing value is corruption.
        final long baseSeqNo = readRequiredNumericDocValue(reader, NAME, docId);
        // The companion columns are optional: absent on non-columnar indices and on any document never updated in place.
        final long updateSeqNo = readOptionalNumericDocValue(reader, DV_UPDATE_SEQ_NO_NAME, docId, SequenceNumbers.UNASSIGNED_SEQ_NO);
        if (updateSeqNo > baseSeqNo) {
            out[0] = updateSeqNo;
            out[1] = readOptionalNumericDocValue(reader, DV_UPDATE_PRIMARY_TERM_NAME, docId, SequenceNumbers.UNASSIGNED_PRIMARY_TERM);
        } else {
            out[0] = baseSeqNo;
            out[1] = readRequiredNumericDocValue(reader, PRIMARY_TERM_NAME, docId);
        }
    }

    /**
     * Overlays the in-place-update companion column onto an already-read {@code _seq_no} value, returning the document's effective
     * sequence number. Use this from a path that has already read {@code _seq_no} (and handled its own missing-value semantics); callers
     * that have only a doc id should use {@link #readEffectiveSeqNoAndTerm} instead.
     */
    public static long effectiveSeqNo(LeafReader reader, int docId, long baseSeqNo) throws IOException {
        return Math.max(baseSeqNo, readOptionalNumericDocValue(reader, DV_UPDATE_SEQ_NO_NAME, docId, SequenceNumbers.UNASSIGNED_SEQ_NO));
    }

    private static long readRequiredNumericDocValue(LeafReader reader, String field, int docId) throws IOException {
        final NumericDocValues dv = reader.getNumericDocValues(field);
        if (dv == null || dv.advanceExact(docId) == false) {
            assert false : "document [" + docId + "] does not have docValues for [" + field + "]";
            throw new IllegalStateException("document [" + docId + "] does not have docValues for [" + field + "]");
        }
        return dv.longValue();
    }

    private static long readOptionalNumericDocValue(LeafReader reader, String field, int docId, long defaultValue) throws IOException {
        final NumericDocValues dv = reader.getNumericDocValues(field);
        return dv != null && dv.advanceExact(docId) ? dv.longValue() : defaultValue;
    }

    public static final SeqNoFieldMapper WITH_POINT = new SeqNoFieldMapper(true);
    public static final SeqNoFieldMapper NO_POINT = new SeqNoFieldMapper(false);
    public static final SeqNoFieldMapper UNSEARCHABLE = new SeqNoFieldMapper();

    public static final TypeParser PARSER = new FixedTypeParser(c -> {
        if (c.getIndexSettings().sequenceNumbersDisabled()) {
            return UNSEARCHABLE;
        }
        return switch (c.getIndexSettings().seqNoIndexOptions()) {
            case POINTS_AND_DOC_VALUES -> WITH_POINT;
            case DOC_VALUES_ONLY -> NO_POINT;
        };
    });

    /**
     * Field type for the {@code _seq_no} meta-field. Its queries and fielddata read the base {@code _seq_no} column, so after an in-place
     * doc-values update they report the original indexing sequence number rather than the update's effective identity (see
     * {@link SeqNoFieldMapper#readEffectiveSeqNoAndTerm}). Optimistic concurrency, realtime get and history reconstruction do not use this
     * field type and are unaffected; a direct {@code _seq_no} query or aggregation reflecting the pre-update value is an accepted
     * limitation.
     */
    static final class SeqNoFieldType extends SimpleMappedFieldType {
        private static final SeqNoFieldType WITH_POINT = new SeqNoFieldType(true);
        private static final SeqNoFieldType NO_POINT = new SeqNoFieldType(false);
        private static final MappedFieldType UNSEARCHABLE = new UnsearchableFieldType(
            NAME,
            CONTENT_TYPE,
            "_seq_no cannot be queried when [index.disable_sequence_numbers] is [true]",
            Map.of()
        );

        private SeqNoFieldType(boolean indexed) {
            super(NAME, IndexType.points(indexed, true), false, Collections.emptyMap());
        }

        @Override
        public String typeName() {
            return CONTENT_TYPE;
        }

        @Override
        public TextSearchInfo getTextSearchInfo() {
            return TextSearchInfo.SIMPLE_MATCH_WITHOUT_TERMS;
        }

        private static long parse(Object value) {
            if (value instanceof Number) {
                double doubleValue = ((Number) value).doubleValue();
                if (doubleValue < Long.MIN_VALUE || doubleValue > Long.MAX_VALUE) {
                    throw new IllegalArgumentException("Value [" + value + "] is out of range for a long");
                }
                if (doubleValue % 1 != 0) {
                    throw new IllegalArgumentException("Value [" + value + "] has a decimal part");
                }
                return ((Number) value).longValue();
            }
            if (value instanceof BytesRef) {
                value = ((BytesRef) value).utf8ToString();
            }
            return Long.parseLong(value.toString());
        }

        @Override
        public boolean mayExistInIndex(SearchExecutionContext context) {
            return false;
        }

        @Override
        public ValueFetcher valueFetcher(SearchExecutionContext context, String format) {
            throw new IllegalArgumentException("Cannot fetch values for internal field [" + name() + "].");
        }

        @Override
        public Query termQuery(Object value, @Nullable SearchExecutionContext context) {
            long v = parse(value);
            if (indexType.hasPoints()) {
                return LongPoint.newExactQuery(name(), v);
            } else {
                return NumericDocValuesField.newSlowExactQuery(name(), v);
            }
        }

        @Override
        public Query termsQuery(Collection<?> values, @Nullable SearchExecutionContext context) {
            long[] v = values.stream().mapToLong(SeqNoFieldType::parse).toArray();
            if (indexType.hasPoints()) {
                return LongPoint.newSetQuery(name(), v);
            } else {
                return NumericDocValuesField.newSlowSetQuery(name(), v);
            }
        }

        @Override
        public Query rangeQuery(
            Object lowerTerm,
            Object upperTerm,
            boolean includeLower,
            boolean includeUpper,
            SearchExecutionContext context
        ) {
            long l = Long.MIN_VALUE;
            long u = Long.MAX_VALUE;
            if (lowerTerm != null) {
                l = parse(lowerTerm);
                if (includeLower == false) {
                    if (l == Long.MAX_VALUE) {
                        return Queries.NO_DOCS_INSTANCE;
                    }
                    ++l;
                }
            }
            if (upperTerm != null) {
                u = parse(upperTerm);
                if (includeUpper == false) {
                    if (u == Long.MIN_VALUE) {
                        return Queries.NO_DOCS_INSTANCE;
                    }
                    --u;
                }
            }
            return rangeQueryForSeqNo(indexType.hasPoints(), l, u);
        }

        @Override
        public IndexFieldData.Builder fielddataBuilder(FieldDataContext fieldDataContext) {
            failIfNoDocValues();
            return new SortedNumericIndexFieldData.Builder(name(), NumericType.LONG, SeqNoDocValuesField::new, indexType);
        }

        @Override
        public boolean isSearchable() {
            return indexType.hasPoints() || hasDocValues();
        }
    }

    private SeqNoFieldMapper(boolean indexedPoints) {
        super(indexedPoints ? SeqNoFieldType.WITH_POINT : SeqNoFieldType.NO_POINT);
    }

    private SeqNoFieldMapper() {
        super(SeqNoFieldType.UNSEARCHABLE);
    }

    @Override
    public void postParse(DocumentParserContext context) {
        // see InternalEngine.innerIndex to see where the real version value is set
        // also see ParsedDocument.updateSeqID (called by innerIndex)
        // In the case of nested docs, let's fill nested docs with the original
        // so that Lucene doesn't write a Bitset for documents that
        // don't have the field. This is consistent with the default value
        // for efficiency.
        // we share the parent docs fields to ensure good compression
        SequenceIDFields seqID = context.seqID();
        seqID.addFields(context.doc());
        for (LuceneDocument doc : context.nonRootDocuments()) {
            doc.add(seqID.seqNo);
        }
    }

    @Override
    protected String contentType() {
        return CONTENT_TYPE;
    }

    private static final IndexableFieldType DV_ONLY_COLUMN_FIELD_TYPE = NumericDocValuesField.indexedField(
        NAME,
        SequenceNumbers.UNASSIGNED_SEQ_NO
    ).fieldType();
    private static final IndexableFieldType POINTS_AND_DV_COLUMN_FIELD_TYPE = SingleValueLongField.FIELD_TYPE;
    private static final IndexableFieldType PRIMARY_TERM_COLUMN_FIELD_TYPE = NumericDocValuesField.TYPE;

    @Override
    protected boolean doSupportsColumnarParse(IndexSettings indexSettings, Set<SubFieldPath> relativePaths) {
        return true;
    }

    @Override
    public void postColumnarParse(BatchMappingContext context) {
        // Engine-assigned: register array-backed columns over the context's mutable seq-no/primary
        // term arrays; the engine fills the real per-document values (see InternalEngine) after
        // mapping, just before requesting the ColumnBatch.
        // Unlike the x-content pathway we do not need to handle tombstone. Tombstones are only ever used
        // inside the engine for applying a no-op.
        // TODO: We should eventually move tombstones to the columnar pathway for consistentcy
        context.addColumn(MappedColumns.longColumn(context.seqNos(), NAME, seqNoColumnFieldType(context), LongColumn.NumericKind.LONG));
        context.addColumn(
            MappedColumns.longColumn(context.primaryTerms(), PRIMARY_TERM_NAME, PRIMARY_TERM_COLUMN_FIELD_TYPE, LongColumn.NumericKind.LONG)
        );
        // Seed the DV_UPDATE_SEQ_NO_NAME / DV_UPDATE_PRIMARY_TERM_NAME companion columns as plain NUMERIC (so IndexWriter#updateDocValues
        // can later rewrite them) and initialize them to UNASSIGNED; an in-place update fills them in. Only present when the index keeps
        // sequence numbers and has updatable fields.
        if (context.indexSettings().seqNoAwareDocValuesUpdates() && context.mappingLookup().updatableFields().isEmpty() == false) {
            final int docCount = context.docCount();
            final byte[] updateSeqNos = new byte[docCount * Long.BYTES];
            final byte[] updatePrimaryTerms = new byte[docCount * Long.BYTES];
            for (int i = 0; i < docCount; i++) {
                ByteUtils.writeLongLE(SequenceNumbers.UNASSIGNED_SEQ_NO, updateSeqNos, i * Long.BYTES);
                ByteUtils.writeLongLE(SequenceNumbers.UNASSIGNED_PRIMARY_TERM, updatePrimaryTerms, i * Long.BYTES);
            }
            context.addColumn(
                MappedColumns.longColumn(
                    new BytesRef(updateSeqNos),
                    DV_UPDATE_SEQ_NO_NAME,
                    PRIMARY_TERM_COLUMN_FIELD_TYPE,
                    LongColumn.NumericKind.LONG
                )
            );
            context.addColumn(
                MappedColumns.longColumn(
                    new BytesRef(updatePrimaryTerms),
                    DV_UPDATE_PRIMARY_TERM_NAME,
                    PRIMARY_TERM_COLUMN_FIELD_TYPE,
                    LongColumn.NumericKind.LONG
                )
            );
        }
    }

    private static IndexableFieldType seqNoColumnFieldType(BatchMappingContext context) {
        final boolean withPoints = context.indexSettings().sequenceNumbersDisabled() == false
            && context.indexSettings().seqNoIndexOptions() == SeqNoIndexOptions.POINTS_AND_DOC_VALUES;
        return withPoints ? POINTS_AND_DV_COLUMN_FIELD_TYPE : DV_ONLY_COLUMN_FIELD_TYPE;
    }

    @Override
    public void postColumnarParseNested(BatchMappingContext nestedChildren) {
        // Like postParse: a nested document has the sequence number of its root document, but not its primary term.
        nestedChildren.addColumn(
            MappedColumns.longColumn(nestedChildren.seqNos(), NAME, seqNoColumnFieldType(nestedChildren), LongColumn.NumericKind.LONG)
        );
    }

    private static Query rangeQueryForSeqNo(boolean withPoints, long lowerValue, long upperValue) {
        if (withPoints) {
            // TODO: Use IndexOrDocValuesQuery
            return LongPoint.newRangeQuery(SeqNoFieldMapper.NAME, lowerValue, upperValue);
        } else {
            return NumericDocValuesField.newSlowRangeQuery(SeqNoFieldMapper.NAME, lowerValue, upperValue);
        }
    }

    /**
     * Create a query that matches the document whose seq_no is exactly {@code value}.
     */
    public static Query exactQueryForSeqNo(SeqNoIndexOptions seqNoIndexOptions, long value) {
        return switch (seqNoIndexOptions) {
            case POINTS_AND_DOC_VALUES -> LongPoint.newExactQuery(NAME, value);
            case DOC_VALUES_ONLY -> NumericDocValuesField.newSlowExactQuery(NAME, value);
        };
    }

    /**
     * Create a range query that matches all documents whose seq_no is between {@code lowerValue} and {@code upperValue} included.
     */
    public static Query rangeQueryForSeqNo(SeqNoIndexOptions seqNoIndexOptions, long lowerValue, long upperValue) {
        return switch (seqNoIndexOptions) {
            case POINTS_AND_DOC_VALUES -> rangeQueryForSeqNo(true, lowerValue, upperValue);
            case DOC_VALUES_ONLY -> rangeQueryForSeqNo(false, lowerValue, upperValue);
        };
    }

    public enum SeqNoIndexOptions {
        DOC_VALUES_ONLY,
        POINTS_AND_DOC_VALUES,
    }
}
