/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.oteldata.otlp.docbuilder;

import io.opentelemetry.proto.common.v1.AnyValue;
import io.opentelemetry.proto.common.v1.InstrumentationScope;
import io.opentelemetry.proto.common.v1.KeyValue;
import io.opentelemetry.proto.resource.v1.Resource;

import com.google.protobuf.ByteString;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.hash.BufferedMurmur3Hasher;
import org.elasticsearch.common.recycler.Recycler;
import org.elasticsearch.common.util.Maps;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.escf.EscfBatch;
import org.elasticsearch.escf.EscfColumnBuilder;
import org.elasticsearch.escf.EscfFillingBatchBuilder;
import org.elasticsearch.sourcebatch.SourceBatchEncodeHelper;
import org.elasticsearch.sourcebatch.SourceSchema;
import org.elasticsearch.sourcebatch.SourceValueType;
import org.elasticsearch.xcontent.XContentString;
import org.elasticsearch.xpack.core.analytics.mapper.HistogramEscfSchema;
import org.elasticsearch.xpack.oteldata.otlp.datapoint.DataPoint;
import org.elasticsearch.xpack.oteldata.otlp.datapoint.DataPointGroupingContext;
import org.elasticsearch.xpack.oteldata.otlp.datapoint.TargetIndex;

import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.elasticsearch.escf.EscfFillingBatchBuilder.NOT_REGISTERED;
import static org.elasticsearch.escf.EscfFillingBatchBuilder.ROOT;

/**
 * Columnar counterpart to {@link MetricDocumentBuilder}: writes OTel metric data-point groups directly into
 * an ESCF batch without going through an intermediate XContent representation.
 *
 * <p>Scalar metrics are written as a single leaf column under {@code metrics}. Structured metric values
 * (histograms, exponential histograms, summaries) are written through cached sub-schemas such as
 * {@link HistogramEscfSchema}, see {@link DataPoint#writeColumnarValue}.
 *
 * <p>{@link #buildMetricRows} writes one row per data-point group of a resource group. Resource and scope fields
 * are shared by every row of their group, so they are written once per resource and scope group via fills
 * (see {@link EscfFillingBatchBuilder#prepareFill}) instead of being re-encoded for every row.
 *
 * <p>{@link #buildMetricRows} writes each group <b>optimistically</b> and returns {@code false} the moment it
 * encounters something that can't be expressed as ESCF columns — unsupported attributes — rather than
 * scanning the groups upfront. A {@code false} return leaves the builder with half-written rows, so callers must discard the
 * builder and fall back to the {@link MetricDocumentBuilder} XContent path.
 *
 * <p>The field layout emitted by this class is identical to that of {@link MetricDocumentBuilder}: same field
 * names, same nesting depth, same ordering. The {@code OTLPMetricsEscfComparisonRestIT} integration test
 * guards this contract by comparing {@code _id}, {@code _tsid}, and {@code _source} for each document across
 * the two paths.
 */
public final class OTLPMetricBatchBuilder implements Releasable {

    private final EscfFillingBatchBuilder builder;
    private final MappingHints defaultMappingHints;
    private final BufferedMurmur3Hasher hasher = new BufferedMurmur3Hasher(0);

    private final int resourceParentCol;
    private final int resourceAttributesParentCol;
    private final int scopeParentCol;
    private final int scopeAttributesParentCol;
    private final int attributesParentCol;
    private final int metricsParentCol;

    private final int timestampCol;
    private final int dataStreamTypeCol;
    private final int dataStreamDatasetCol;
    private final int dataStreamNamespaceCol;
    private final int metricNamesHashCol;

    private int startTimestampCol = NOT_REGISTERED;
    private int resourceSchemaUrlCol = NOT_REGISTERED;
    private int resourceDroppedAttributesCountCol = NOT_REGISTERED;
    private int scopeSchemaUrlCol = NOT_REGISTERED;
    private int scopeNameCol = NOT_REGISTERED;
    private int scopeVersionCol = NOT_REGISTERED;
    private int scopeDroppedAttributesCountCol = NOT_REGISTERED;
    private int unitCol = NOT_REGISTERED;
    private int temporalityCol = NOT_REGISTERED;
    private int docCountCol = NOT_REGISTERED;

    private final DataPoint.SerializationScratch scratch = new DataPoint.SerializationScratch();

    /** Creates a builder using {@code recycler} to back column byte buffers for high-throughput paths. */
    public OTLPMetricBatchBuilder(Recycler<BytesRef> recycler, MappingHints defaultMappingHints) {
        this.builder = new EscfFillingBatchBuilder(recycler);
        this.defaultMappingHints = defaultMappingHints;

        resourceParentCol = builder.objectField("resource", ROOT);
        resourceAttributesParentCol = builder.objectField("attributes", resourceParentCol);
        int dataStreamParentCol = builder.objectField("data_stream", ROOT);
        scopeParentCol = builder.objectField("scope", ROOT);
        scopeAttributesParentCol = builder.objectField("attributes", scopeParentCol);
        attributesParentCol = builder.objectField("attributes", ROOT);
        metricsParentCol = builder.objectField("metrics", ROOT);

        timestampCol = builder.leafField("@timestamp", ROOT);
        dataStreamTypeCol = builder.leafField("type", dataStreamParentCol);
        dataStreamDatasetCol = builder.leafField("dataset", dataStreamParentCol);
        dataStreamNamespaceCol = builder.leafField("namespace", dataStreamParentCol);
        metricNamesHashCol = builder.leafField(MetricDocumentBuilder.METRIC_NAMES_HASH_FIELD, ROOT);
    }

    /**
     * Receives every row written by {@link #buildMetricRows}, in row order, right after the row is committed.
     */
    @FunctionalInterface
    public interface MetricRowConsumer {
        /**
         * @param dataPointGroup        the group the row was written from
         * @param dynamicTemplates      per-field dynamic-template names of the row (same semantics as in
         *                              {@link MetricDocumentBuilder#buildMetricDocument})
         * @param dynamicTemplateParams per-field dynamic-template parameters of the row
         */
        void accept(
            DataPointGroupingContext.DataPointGroup dataPointGroup,
            Map<String, String> dynamicTemplates,
            Map<String, Map<String, String>> dynamicTemplateParams
        );
    }

    /**
     * Writes every data-point group of {@code resourceGroup} as one row each and commits them. The resource and scope
     * fields, shared by all rows of the resource group and of each scope group respectively, are written once per
     * group via fills (see {@link EscfFillingBatchBuilder#prepareFill}) rather than once per row.
     *
     * <p>{@code rowConsumer} sees each row as soon as it is committed, so on a {@code false} return it has already
     * seen rows of a batch that must now be discarded.
     *
     * @return {@code true} if all rows were written and committed; {@code false} if the resource group contains data
     * unsupported in batch mode, in which case this builder must be discarded and the caller should fall back to the
     * XContent path
     */
    public boolean buildMetricRows(DataPointGroupingContext.ResourceGroup resourceGroup, MetricRowConsumer rowConsumer) {
        try {
            int resourceFillFrom = builder.prepareFill();
            for (DataPointGroupingContext.ScopeGroup scopeGroup : resourceGroup.scopes()) {
                int scopeFillFrom = builder.prepareFill();
                for (var dataPointGroups : scopeGroup.dataPointGroups().values()) {
                    for (var dataPointGroup : dataPointGroups.values()) {
                        int expectedSize = dataPointGroup.dataPoints().size();
                        Map<String, String> dynamicTemplates = Maps.newHashMapWithExpectedSize(expectedSize);
                        Map<String, Map<String, String>> dynamicTemplateParams = Maps.newHashMapWithExpectedSize(expectedSize);
                        writeRow(dataPointGroup, dynamicTemplates, dynamicTemplateParams);
                        rowConsumer.accept(dataPointGroup, dynamicTemplates, dynamicTemplateParams);
                    }
                }
                fillScope(scopeGroup.scope(), scopeGroup.scopeSchemaUrl(), scopeFillFrom);
            }
            fillResource(resourceGroup.resource(), resourceGroup.resourceSchemaUrl(), resourceFillFrom);
            return true;
        } catch (RowIneligibleException e) {
            return false;
        }
    }

    /**
     * Finalizes the batch, see {@link EscfFillingBatchBuilder#build()}. The returned batch owns the column buffers and must be
     * closed to release them; closing this builder afterwards does not affect it.
     */
    public EscfBatch build() {
        return builder.build();
    }

    /** Returns the number of rows committed so far. */
    public int docCount() {
        return builder.docCount();
    }

    /** Releases the column buffers unless {@link #build()} has handed them over to a batch. */
    @Override
    public void close() {
        builder.close();
    }

    // -------------------------------------------------------------------------
    // Metric values, written by DataPoint#writeColumnarValue into the row being written
    // -------------------------------------------------------------------------

    /** Returns the column of the scalar metric {@code metricName} within the {@code metrics} object. */
    public int getMetricLeafField(String metricName) {
        return builder.leafField(metricName, metricsParentCol);
    }

    /** Returns the sub-schema for the structured metric {@code metricName} within the {@code metrics} object. */
    public <T> T getMetricSubSchema(String metricName, SourceSchema.SubSchemaFactory<T> factory) {
        return builder.getSubSchema(metricsParentCol, metricName, factory);
    }

    /** Writes a long metric value at {@code colIdx}, see {@link EscfFillingBatchBuilder#longField}. */
    public void longField(int colIdx, long value) {
        builder.longField(colIdx, value);
    }

    /** Writes a double metric value at {@code colIdx}, see {@link EscfFillingBatchBuilder#doubleField}. */
    public void doubleField(int colIdx, double value) {
        builder.doubleField(colIdx, value);
    }

    /** Opens an array metric value at {@code colIdx}, see {@link EscfFillingBatchBuilder#beginArray}. */
    public EscfColumnBuilder beginArray(int colIdx) {
        return builder.beginArray(colIdx);
    }

    /**
     * Commits a row written only through the metric value writers above, for tests that check how a single metric value
     * is encoded. {@link #buildMetricRows} commits the rows it writes itself.
     */
    public int commitRow() {
        return builder.commitRow();
    }

    private void writeRow(
        DataPointGroupingContext.DataPointGroup dataPointGroup,
        Map<String, String> dynamicTemplates,
        Map<String, Map<String, String>> dynamicTemplateParams
    ) {
        List<DataPoint> dataPoints = dataPointGroup.dataPoints();

        builder.longField(timestampCol, TimeUnit.NANOSECONDS.toMillis(dataPointGroup.getTimestampUnixNano()));
        if (dataPointGroup.getStartTimestampUnixNano() != 0) {
            builder.longField(startTimestampCol(), TimeUnit.NANOSECONDS.toMillis(dataPointGroup.getStartTimestampUnixNano()));
        }

        writeDataStream(dataPointGroup.targetIndex());
        // datapoint attributes (top-level "attributes" object)
        writeAttributes(attributesParentCol, dataPointGroup.dataPointAttributes());

        String unit = dataPointGroup.unit();
        if (Strings.hasLength(unit)) {
            builder.stringField(unitCol(), unit);
        }
        String temporality = MetricDocumentBuilder.temporalityToString(dataPointGroup.temporality());
        if (Strings.hasLength(temporality)) {
            builder.stringField(temporalityCol(), temporality);
        }
        String metricNamesHash = dataPointGroup.getMetricNamesHash(hasher);
        if (Strings.hasLength(metricNamesHash)) {
            builder.stringField(metricNamesHashCol, metricNamesHash);
        }

        // metrics object
        long docCount = 0;
        for (int i = 0; i < dataPoints.size(); i++) {
            DataPoint dataPoint = dataPoints.get(i);
            String metricName = dataPoint.getMetricName();
            MappingHints mappingHints = defaultMappingHints.withConfigFromAttributes(dataPoint.getAttributes());
            dataPoint.writeColumnarValue(mappingHints, this, scratch);

            String dynamicTemplate = dataPoint.getDynamicTemplate(mappingHints);
            if (dynamicTemplate != null) {
                String metricFieldPath = "metrics." + metricName;
                dynamicTemplates.put(metricFieldPath, dynamicTemplate);
                if (Strings.hasLength(unit)) {
                    dynamicTemplateParams.put(metricFieldPath, Map.of(MetricDocumentBuilder.UNIT_FIELD, unit));
                }
            }
            if (mappingHints.docCount()) {
                docCount = dataPoint.getDocCount();
            }
        }
        if (docCount > 0) {
            builder.longField(docCountCol(), docCount);
        }

        builder.commitRow();
    }

    // -------------------------------------------------------------------------
    // Resource / Scope / DataStream / Attributes
    // -------------------------------------------------------------------------

    /** Writes the resource fields for every row committed since {@code fillFrom}. */
    private void fillResource(Resource resource, ByteString schemaUrl, int fillFrom) {
        if (hasLength(schemaUrl)) {
            fillString(resourceSchemaUrlCol(), schemaUrl, fillFrom);
        }
        if (resource.getDroppedAttributesCount() > 0) {
            builder.fillLong(resourceDroppedAttributesCountCol(), resource.getDroppedAttributesCount(), fillFrom);
        }
        fillAttributes(resourceAttributesParentCol, resource.getAttributesList(), fillFrom);
    }

    /** Writes the scope fields for every row committed since {@code fillFrom}. */
    private void fillScope(InstrumentationScope scope, ByteString schemaUrl, int fillFrom) {
        if (hasLength(schemaUrl)) {
            fillString(scopeSchemaUrlCol(), schemaUrl, fillFrom);
        }
        ByteString name = scope.getNameBytes();
        if (hasLength(name)) {
            fillString(scopeNameCol(), name, fillFrom);
        }
        ByteString version = scope.getVersionBytes();
        if (hasLength(version)) {
            fillString(scopeVersionCol(), version, fillFrom);
        }
        if (scope.getDroppedAttributesCount() > 0) {
            builder.fillLong(scopeDroppedAttributesCountCol(), scope.getDroppedAttributesCount(), fillFrom);
        }
        fillAttributes(scopeAttributesParentCol, scope.getAttributesList(), fillFrom);
    }

    private void writeDataStream(TargetIndex targetIndex) {
        if (targetIndex.isDataStream() == false) {
            return;
        }
        if (Strings.hasLength(targetIndex.type())) {
            builder.stringField(dataStreamTypeCol, targetIndex.type());
        }
        if (Strings.hasLength(targetIndex.dataset())) {
            builder.stringField(dataStreamDatasetCol, targetIndex.dataset());
        }
        if (Strings.hasLength(targetIndex.namespace())) {
            builder.stringField(dataStreamNamespaceCol, targetIndex.namespace());
        }
    }

    /** Writes {@code attributes} into the object at {@code parentIdx} of the current row. */
    private void writeAttributes(int parentIdx, List<KeyValue> attributes) {
        for (int i = 0; i < attributes.size(); i++) {
            KeyValue kv = attributes.get(i);
            if (OTelDocumentBuilder.isIgnoredAttribute(kv.getKey()) == false) {
                writeAttributeValue(parentIdx, kv.getKey(), kv.getValue());
            }
        }
    }

    /** Writes attribute {@code key} into the object at {@code parentIdx} of the current row as a single leaf column. */
    private void writeAttributeValue(int parentIdx, String key, AnyValue value) {
        // An unset value is dropped rather than registering a column: it contributes nothing to the tsid, creates
        // no mapping, and indexes no value, so the only trace it could leave is in a stored _source which we are not interested in
        if (value.getValueCase() == AnyValue.ValueCase.VALUE_NOT_SET) {
            return;
        }
        int col = builder.leafField(key, parentIdx);
        // A repeated key can't be represented in a column; keep the first value and drop the rest.
        // The OpenTelemetry specification by default does not allow duplicate keys,
        // however it leaves the door open for SDKs to opt-in into allowing duplicate keys for e.g. performance reasons.
        // Backends in this case are free to do what they want, we took the "drop" approach here
        // See https://opentelemetry.io/docs/specs/otel/common/#attribute-collections
        if (builder.hasValue(col)) {
            return;
        }
        switch (value.getValueCase()) {
            case STRING_VALUE -> stringField(col, value.getStringValueBytes());
            case BOOL_VALUE -> builder.booleanField(col, value.getBoolValue());
            case INT_VALUE -> builder.longField(col, value.getIntValue());
            case DOUBLE_VALUE -> builder.doubleField(col, value.getDoubleValue());
            case ARRAY_VALUE -> builder.arrayField(col, packArray(value.getArrayValue().getValuesList()));
            case BYTES_VALUE, KVLIST_VALUE -> throw RowIneligibleException.INSTANCE;
            case VALUE_NOT_SET -> throw new AssertionError("an unset value is dropped before a column is resolved");
        }
    }

    /**
     * Writes {@code attributes} into the object at {@code parentIdx} of every row committed since {@code fillFrom}
     * (see {@link EscfFillingBatchBuilder#prepareFill}).
     */
    private void fillAttributes(int parentIdx, List<KeyValue> attributes, int fillFrom) {
        for (int i = 0; i < attributes.size(); i++) {
            KeyValue kv = attributes.get(i);
            if (OTelDocumentBuilder.isIgnoredAttribute(kv.getKey()) == false) {
                fillAttributeValue(parentIdx, kv.getKey(), kv.getValue(), fillFrom);
            }
        }
    }

    /**
     * Writes attribute {@code key} into the object at {@code parentIdx} of every row committed since {@code fillFrom}
     * as a single leaf column. Unset values and repeated keys are handled as in {@link #writeAttributeValue}.
     */
    private void fillAttributeValue(int parentIdx, String key, AnyValue value, int fillFrom) {
        if (value.getValueCase() == AnyValue.ValueCase.VALUE_NOT_SET) {
            return;
        }
        int col = builder.leafField(key, parentIdx);
        if (builder.isFilled(col, fillFrom)) {
            return;
        }
        switch (value.getValueCase()) {
            case STRING_VALUE -> fillString(col, value.getStringValueBytes(), fillFrom);
            case BOOL_VALUE -> builder.fillBoolean(col, value.getBoolValue(), fillFrom);
            case INT_VALUE -> builder.fillLong(col, value.getIntValue(), fillFrom);
            case DOUBLE_VALUE -> builder.fillDouble(col, value.getDoubleValue(), fillFrom);
            case ARRAY_VALUE -> builder.fillArray(col, packArray(value.getArrayValue().getValuesList()), fillFrom);
            case BYTES_VALUE, KVLIST_VALUE -> throw RowIneligibleException.INSTANCE;
            case VALUE_NOT_SET -> throw new AssertionError("an unset value is dropped before a column is resolved");
        }
    }

    /**
     * Packs an OTLP array attribute into inline array bytes. Element kinds mirror
     * {@link OTelDocumentBuilder#buildAnyValue} so the array renders identically, and
     * {@link SourceBatchEncodeHelper#packAccumulatedElements} picks the columnar {@code FIXED_ARRAY} encoding
     * whenever every element shares one fixed-width kind.
     *
     * @throws RowIneligibleException if any element is a bytes value, a KVLIST, or an array; see the class
     *                               Javadoc
     */
    private SourceBatchEncodeHelper.PackedArray packArray(List<AnyValue> values) {
        int size = values.size();
        byte[] elementTypes = new byte[size];
        long[] elementNumerics = new long[size];
        Object[] elementVars = new Object[size];
        for (int i = 0; i < size; i++) {
            AnyValue value = values.get(i);
            switch (value.getValueCase()) {
                case STRING_VALUE -> {
                    elementTypes[i] = SourceValueType.STRING;
                    elementVars[i] = utf8(value.getStringValueBytes());
                }
                case BOOL_VALUE -> elementTypes[i] = value.getBoolValue() ? SourceValueType.TRUE : SourceValueType.FALSE;
                case INT_VALUE -> {
                    elementTypes[i] = SourceValueType.LONG;
                    elementNumerics[i] = value.getIntValue();
                }
                case DOUBLE_VALUE -> {
                    elementTypes[i] = SourceValueType.DOUBLE;
                    elementNumerics[i] = Double.doubleToRawLongBits(value.getDoubleValue());
                }
                case VALUE_NOT_SET -> elementTypes[i] = SourceValueType.NULL;
                // TODO: Nested arrays are currently unsupported, they seem to cause trouble in the TSID computation
                case ARRAY_VALUE, BYTES_VALUE, KVLIST_VALUE -> throw RowIneligibleException.INSTANCE;
            }
        }
        return SourceBatchEncodeHelper.packAccumulatedElements(elementTypes, elementNumerics, elementVars, size, false);
    }

    private static XContentString.UTF8Bytes utf8(ByteString value) {
        byte[] bytes = value.toByteArray();
        return new XContentString.UTF8Bytes(bytes, 0, bytes.length);
    }

    /** Writes a protobuf string value at {@code colIdx} of the current row. */
    private void stringField(int colIdx, ByteString value) {
        byte[] bytes = value.toByteArray();
        builder.stringField(colIdx, bytes, 0, bytes.length);
    }

    /** Writes a protobuf string value at {@code colIdx} for every row committed since {@code fillFrom}. */
    private void fillString(int colIdx, ByteString value, int fillFrom) {
        byte[] bytes = value.toByteArray();
        builder.fillString(colIdx, bytes, 0, bytes.length, fillFrom);
    }

    // -------------------------------------------------------------------------
    // Lazily registered columns
    // -------------------------------------------------------------------------

    private int startTimestampCol() {
        return startTimestampCol = builder.lazyLeafField(startTimestampCol, "start_timestamp", ROOT);
    }

    private int resourceSchemaUrlCol() {
        return resourceSchemaUrlCol = builder.lazyLeafField(resourceSchemaUrlCol, "schema_url", resourceParentCol);
    }

    private int resourceDroppedAttributesCountCol() {
        return resourceDroppedAttributesCountCol = builder.lazyLeafField(
            resourceDroppedAttributesCountCol,
            "dropped_attributes_count",
            resourceParentCol
        );
    }

    private int scopeSchemaUrlCol() {
        return scopeSchemaUrlCol = builder.lazyLeafField(scopeSchemaUrlCol, "schema_url", scopeParentCol);
    }

    private int scopeNameCol() {
        return scopeNameCol = builder.lazyLeafField(scopeNameCol, "name", scopeParentCol);
    }

    private int scopeVersionCol() {
        return scopeVersionCol = builder.lazyLeafField(scopeVersionCol, "version", scopeParentCol);
    }

    private int scopeDroppedAttributesCountCol() {
        return scopeDroppedAttributesCountCol = builder.lazyLeafField(
            scopeDroppedAttributesCountCol,
            "dropped_attributes_count",
            scopeParentCol
        );
    }

    private int unitCol() {
        return unitCol = builder.lazyLeafField(unitCol, OTelTsdbDocumentBuilder.UNIT_FIELD, ROOT);
    }

    private int temporalityCol() {
        return temporalityCol = builder.lazyLeafField(temporalityCol, OTelTsdbDocumentBuilder.TEMPORALITY_FIELD, ROOT);
    }

    private int docCountCol() {
        return docCountCol = builder.lazyLeafField(docCountCol, "_doc_count", ROOT);
    }

    private static boolean hasLength(ByteString value) {
        return value != null && value.isEmpty() == false;
    }

    /**
     * Control-flow signal thrown when {@link #writeRow} encounters data that cannot be expressed as scalar
     * ESCF columns. Stack trace capture is suppressed since it's used purely for control flow on a hot path.
     */
    private static final class RowIneligibleException extends RuntimeException {
        static final RowIneligibleException INSTANCE = new RowIneligibleException();

        private RowIneligibleException() {
            super(null, null, false, false);
        }
    }
}
