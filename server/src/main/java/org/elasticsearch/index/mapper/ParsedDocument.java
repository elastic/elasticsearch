/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.mapper;

import org.apache.lucene.document.BinaryDocValuesField;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.LongField;
import org.apache.lucene.document.SortedDocValuesField;
import org.apache.lucene.document.SortedNumericDocValuesField;
import org.apache.lucene.document.StoredField;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.compress.CompressedXContent;
import org.elasticsearch.plugins.internal.XContentMeteringParserDecorator;
import org.elasticsearch.xcontent.XContentType;

import java.util.Collections;
import java.util.List;

/**
 * The result of parsing a document.
 */
public class ParsedDocument {

    private final Field version;

    private final String id;
    private final SeqNoFieldMapper.SequenceIDFields seqID;

    private final String routing;

    private final List<LuceneDocument> documents;

    private final long normalizedSize;

    private final DocumentSource source;
    private DynamicMappingUpdate dynamicMappingUpdate;

    /**
     * Create a no-op tombstone document
     * @param reason    the reason for the no-op
     */
    public static ParsedDocument noopTombstone(SeqNoFieldMapper.SeqNoIndexOptions seqNoIndexOptions, String reason) {
        LuceneDocument document = new LuceneDocument();
        var seqIdFields = SeqNoFieldMapper.SequenceIDFields.tombstone(seqNoIndexOptions);
        seqIdFields.addFields(document);
        Field versionField = VersionFieldMapper.versionField();
        document.add(versionField);
        // Store the reason of a noop as a raw string in the _source field
        final BytesRef byteRef = new BytesRef(reason);
        document.add(new StoredField(SourceFieldMapper.NAME, byteRef.bytes, byteRef.offset, byteRef.length));
        return new ParsedDocument(
            versionField,
            seqIdFields,
            "",
            null,
            Collections.singletonList(document),
            new BytesArray("{}"),
            XContentType.JSON,
            null,
            XContentMeteringParserDecorator.UNKNOWN_SIZE
        );
    }

    /**
     * Create a delete tombstone document, which will be used in soft-update methods.
     * The returned document consists only _uid, _seqno, _term and _version fields; other metadata fields are excluded.
     * @param id                the id of the deleted document
     */
    // used by tests
    public static ParsedDocument deleteTombstone(SeqNoFieldMapper.SeqNoIndexOptions seqNoIndexOptions, String id) {
        return deleteTombstone(seqNoIndexOptions, false /* ignored */, false, false, id, null /* ignored */);
    }

    /**
     * Create a delete tombstone document, which will be used in soft-update methods.
     * The returned document consists only _uid, _seqno, _term and _version fields; other metadata fields are excluded.
     * @param useSyntheticId    whether the id is synthetic or not
     * @param id                the id of the deleted document
     */
    public static ParsedDocument deleteTombstone(
        SeqNoFieldMapper.SeqNoIndexOptions seqNoIndexOptions,
        boolean useDocValuesSkipper,
        boolean useSyntheticId,
        boolean useColumnarId,
        String id,
        BytesRef uid
    ) {
        LuceneDocument document = new LuceneDocument();
        SeqNoFieldMapper.SequenceIDFields seqIdFields = SeqNoFieldMapper.SequenceIDFields.tombstone(seqNoIndexOptions);
        seqIdFields.addFields(document);
        Field versionField = VersionFieldMapper.versionField();
        document.add(versionField);
        if (useSyntheticId) {
            // Use a synthetic _id field which is not indexed nor stored
            document.add(IdFieldMapper.syntheticIdField(uid));

            // Add doc values fields that are used to synthesize the synthetic _id.
            // Note: It is not strictly required for tombstones documents but we decided to add them so that iterating and seeking synthetic
            // _id terms over tombstones also work as if a regular _id field was present.
            var timeSeriesId = TsidExtractingIdFieldMapper.extractTimeSeriesIdFromSyntheticId(uid);
            var timestamp = TsidExtractingIdFieldMapper.extractTimestampFromSyntheticId(uid);
            int routingHash = TsidExtractingIdFieldMapper.extractRoutingHashFromSyntheticId(uid);

            if (useDocValuesSkipper) {
                document.add(SortedDocValuesField.indexedField(TimeSeriesIdFieldMapper.NAME, timeSeriesId));
                document.add(SortedNumericDocValuesField.indexedField(DataStreamTimestampFieldMapper.DEFAULT_PATH, timestamp));
            } else {
                document.add(new SortedDocValuesField(TimeSeriesIdFieldMapper.NAME, timeSeriesId));
                document.add(new LongField(DataStreamTimestampFieldMapper.DEFAULT_PATH, timestamp, Field.Store.NO));
            }
            var field = new SortedDocValuesField(
                TimeSeriesRoutingHashFieldMapper.NAME,
                Uid.encodeId(TimeSeriesRoutingHashFieldMapper.encode(routingHash))
            );
            document.add(field);

        } else if (useColumnarId) {
            // When uid is provided (slice-enabled indices) the tombstone identity is the compound (slice, id) term, so store that
            document.add(uid != null ? ProvidedIdFieldMapper.columnarIdField(uid) : ProvidedIdFieldMapper.columnarIdField(id));
        } else {
            if (uid != null) {
                document.add(IdFieldMapper.standardIdField(uid, Field.Store.YES));
            } else {
                document.add(IdFieldMapper.standardIdField(id));
            }
        }
        return new ParsedDocument(
            versionField,
            seqIdFields,
            id,
            null,
            Collections.singletonList(document),
            new BytesArray("{}"),
            XContentType.JSON,
            null,
            XContentMeteringParserDecorator.UNKNOWN_SIZE
        );
    }

    /**
     * Binary doc-values field on an in-place-update history document, holding the serialized field updates and marking the document as an
     * update-history document (not a tombstone).
     */
    public static final String DOC_VALUES_UPDATE_FIELD = "__dv_update";

    /**
     * Create the born-soft-deleted history document for an in-place doc-values update (see {@code doc_values.updatable}). The document
     * itself carries none of the updated values — those are applied to the live document via {@code IndexWriter#updateDocValues}. It
     * exists only so the operation is visible when history is reconstructed from Lucene: it holds {@code _seq_no}, {@code _primary_term},
     * {@code _version}, and the serialized field updates in {@link #DOC_VALUES_UPDATE_FIELD}. It deliberately carries no {@code _id} field
     * (the uid rides in the payload instead); it is found by sequence number and identified by {@link #DOC_VALUES_UPDATE_FIELD}.
     */
    public static ParsedDocument docValuesUpdateHistory(
        SeqNoFieldMapper.SeqNoIndexOptions seqNoIndexOptions,
        String id,
        BytesRef updatesPayload
    ) {
        LuceneDocument document = new LuceneDocument();
        // emptySeqID (not tombstone): no _tombstone field, so reconstruction does not mistake this for a delete/no-op.
        SeqNoFieldMapper.SequenceIDFields seqIdFields = SeqNoFieldMapper.SequenceIDFields.emptySeqID(seqNoIndexOptions);
        seqIdFields.addFields(document);
        Field versionField = VersionFieldMapper.versionField();
        document.add(versionField);
        // No _id field: the uid rides in the payload instead, so a later updateDocValues by the _id term does not also rewrite this
        // history document. It is found by sequence number when history is read back, and identified by DOC_VALUES_UPDATE_FIELD.
        document.add(new BinaryDocValuesField(DOC_VALUES_UPDATE_FIELD, updatesPayload));
        return new ParsedDocument(
            versionField,
            seqIdFields,
            id,
            null,
            Collections.singletonList(document),
            new BytesArray("{}"),
            XContentType.JSON,
            null,
            XContentMeteringParserDecorator.UNKNOWN_SIZE
        );
    }

    public ParsedDocument(
        Field version,
        SeqNoFieldMapper.SequenceIDFields seqID,
        String id,
        String routing,
        List<LuceneDocument> documents,
        DocumentSource source,
        DynamicMappingUpdate dynamicMappingUpdate,
        long normalizedSize
    ) {
        this.version = version;
        this.seqID = seqID;
        this.id = id;
        this.routing = routing;
        this.documents = documents;
        this.source = source;
        this.dynamicMappingUpdate = dynamicMappingUpdate;
        this.normalizedSize = normalizedSize;
    }

    public ParsedDocument(
        Field version,
        SeqNoFieldMapper.SequenceIDFields seqID,
        String id,
        String routing,
        List<LuceneDocument> documents,
        BytesReference source,
        XContentType xContentType,
        DynamicMappingUpdate dynamicMappingUpdate,
        long normalizedSize
    ) {
        this(version, seqID, id, routing, documents, new BytesSource(source, xContentType, false), dynamicMappingUpdate, normalizedSize);
    }

    public String id() {
        return this.id;
    }

    public Field version() {
        return version;
    }

    /**
     * Update the values of the {@code _seq_no} and {@code primary_term} fields
     * to the specified value. Called in the engine long after parsing.
     */
    public void updateSeqID(long seqNo, long primaryTerm) {
        seqID.set(seqNo, primaryTerm);
    }

    public String routing() {
        return this.routing;
    }

    public LuceneDocument rootDoc() {
        return documents.get(documents.size() - 1);
    }

    public List<LuceneDocument> docs() {
        return this.documents;
    }

    public DocumentSource source() {
        return this.source;
    }

    public XContentType getXContentType() {
        return this.source.xContentType();
    }

    /**
     * Return dynamic updates to mappings or {@code null} if there were no
     * updates to the mappings.
     */
    public CompressedXContent dynamicMappingsUpdate() {
        return dynamicMappingUpdate == null ? null : dynamicMappingUpdate.source();
    }

    /**
     * Return the dynamic update together with the paths that it registers, or {@code null} if there were no updates to the mappings.
     */
    public DynamicMappingUpdate dynamicMappingUpdate() {
        return dynamicMappingUpdate;
    }

    public void addDynamicMappingsUpdate(DynamicMappingUpdate update) {
        if (dynamicMappingUpdate == null) {
            dynamicMappingUpdate = update;
        }
    }

    @Override
    public String toString() {
        return "Document id[" + id + "] doc [" + documents + ']';
    }

    public String documentDescription() {
        return "id";
    }

    public long getNormalizedSize() {
        return normalizedSize;
    }
}
