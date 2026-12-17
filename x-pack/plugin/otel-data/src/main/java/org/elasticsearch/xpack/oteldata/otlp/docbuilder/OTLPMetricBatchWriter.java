/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.oteldata.otlp.docbuilder;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.recycler.Recycler;
import org.elasticsearch.common.util.Maps;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.escf.EscfArrayColumns;
import org.elasticsearch.escf.EscfBatch;
import org.elasticsearch.xpack.oteldata.otlp.datapoint.DataPointGroupingContext;
import org.elasticsearch.xpack.oteldata.otlp.datapoint.TargetIndex;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Writes the data-point groups of an OTLP metrics request into one ESCF batch per target index, so that a request whose
 * data points are routed to several data streams or indices can still be indexed in batch mode. The rows of each target
 * index are written by an {@link OTLPMetricBatchBuilder} of its own, created the first time a row targets that index.
 *
 * <p>Resource and scope fields are written once per resource and scope group into each builder the group has rows in,
 * rather than once per row, see {@link OTLPMetricBatchBuilder#prepareFill}.
 *
 * <p>Like {@link OTLPMetricBatchBuilder}, this writes <b>optimistically</b>: {@link #writeMetricRows} returns
 * {@code false} the moment it encounters something that can't be expressed as ESCF columns, after which every builder
 * may hold half-written rows and the writer must be discarded.
 */
public final class OTLPMetricBatchWriter implements Releasable {

    private final Recycler<BytesRef> recycler;
    private final MappingHints defaultMappingHints;
    private final EscfArrayColumns arrayColumns;
    private final Map<TargetIndex, OTLPMetricBatchBuilder> builders = new HashMap<>();
    private final List<MetricRow> rows = new ArrayList<>();

    /** Creates a writer whose builders use {@code recycler} to back column byte buffers for high-throughput paths. */
    public OTLPMetricBatchWriter(Recycler<BytesRef> recycler, MappingHints defaultMappingHints) {
        this(recycler, defaultMappingHints, EscfArrayColumns.LEGACY);
    }

    /** Use the same set of supported array children for every target of this request. */
    public OTLPMetricBatchWriter(Recycler<BytesRef> recycler, MappingHints defaultMappingHints, EscfArrayColumns arrayColumns) {
        this.arrayColumns = arrayColumns;
        this.recycler = recycler;
        this.defaultMappingHints = defaultMappingHints;
    }

    /**
     * A row committed by {@link #writeMetricRows}, with what a caller needs to index it besides its source. The values are
     * copied from the data-point group while it is being written, so that reading them back doesn't touch the group again.
     *
     * @param targetIndex           the target index of the group the row was written from, whose batch the row is in
     * @param timestampUnixNano     the timestamp of the group, see
     *                              {@link DataPointGroupingContext.DataPointGroup#getTimestampUnixNano()}
     * @param dataPointCount        the number of data points of the group
     * @param rowIndex              the index of the row within the batch of its target index
     * @param dynamicTemplates      per-field dynamic-template names of the row (same semantics as in
     *                              {@link MetricDocumentBuilder#buildMetricDocument})
     * @param dynamicTemplateParams per-field dynamic-template parameters of the row
     */
    public record MetricRow(
        TargetIndex targetIndex,
        long timestampUnixNano,
        int dataPointCount,
        int rowIndex,
        Map<String, String> dynamicTemplates,
        Map<String, Map<String, String>> dynamicTemplateParams
    ) {}

    /**
     * Writes every data-point group of {@code resourceGroup} as one row each into the batch of its target index and commits
     * them, recording each in {@link #rows()}.
     *
     * @return {@code true} if all rows were written and committed; {@code false} if the resource group contains data
     * unsupported in batch mode, in which case this writer must be discarded and the caller should fall back to the
     * XContent path
     */
    public boolean writeMetricRows(DataPointGroupingContext.ResourceGroup resourceGroup) {
        Map<TargetIndex, FillState> resourceFillStates = new HashMap<>();
        Map<TargetIndex, FillState> scopeFillStates = new HashMap<>();
        try {
            for (DataPointGroupingContext.ScopeGroup scopeGroup : resourceGroup.scopes()) {
                scopeFillStates.clear();
                // Consecutive data-point groups usually share the same TargetIndex instance, which spares them the lookup.
                FillState lastScopeFillState = null;
                for (var dataPointGroups : scopeGroup.dataPointGroups().values()) {
                    for (var dataPointGroup : dataPointGroups.values()) {
                        TargetIndex targetIndex = dataPointGroup.targetIndex();
                        FillState scopeFillState = lastScopeFillState != null && lastScopeFillState.targetIndex() == targetIndex
                            ? lastScopeFillState
                            : scopeFillStates.get(targetIndex);
                        if (scopeFillState == null) {
                            FillState resourceFillState = resourceFillStates.get(targetIndex);
                            if (resourceFillState == null) {
                                resourceFillState = FillState.start(targetIndex, builderFor(targetIndex));
                                resourceFillStates.put(targetIndex, resourceFillState);
                            }
                            scopeFillState = FillState.start(targetIndex, resourceFillState.builder());
                            scopeFillStates.put(targetIndex, scopeFillState);
                        }
                        lastScopeFillState = scopeFillState;
                        OTLPMetricBatchBuilder batchBuilder = scopeFillState.builder();

                        int expectedSize = dataPointGroup.dataPoints().size();
                        Map<String, String> dynamicTemplates = Maps.newHashMapWithExpectedSize(expectedSize);
                        Map<String, Map<String, String>> dynamicTemplateParams = Maps.newHashMapWithExpectedSize(expectedSize);
                        int rowIndex = batchBuilder.writeRow(dataPointGroup, dynamicTemplates, dynamicTemplateParams);
                        rows.add(
                            new MetricRow(
                                targetIndex,
                                dataPointGroup.getTimestampUnixNano(),
                                expectedSize,
                                rowIndex,
                                dynamicTemplates,
                                dynamicTemplateParams
                            )
                        );
                    }
                }
                for (FillState fillState : scopeFillStates.values()) {
                    fillState.builder().fillScope(scopeGroup.scope(), scopeGroup.scopeSchemaUrl(), fillState.fillStart());
                }
            }
            for (FillState fillState : resourceFillStates.values()) {
                fillState.builder().fillResource(resourceGroup.resource(), resourceGroup.resourceSchemaUrl(), fillState.fillStart());
            }
            return true;
        } catch (OTLPMetricBatchBuilder.RowIneligibleException e) {
            return false;
        }
    }

    /**
     * Finalizes the batch of every target index that rows have been written to, see {@link OTLPMetricBatchBuilder#build()}.
     * The returned batches own their column buffers and must be closed to release them; closing this writer afterwards does
     * not affect them. May be called at most once.
     */
    public Map<TargetIndex, EscfBatch> build() {
        Map<TargetIndex, EscfBatch> batches = Maps.newHashMapWithExpectedSize(builders.size());
        boolean success = false;
        try {
            for (Map.Entry<TargetIndex, OTLPMetricBatchBuilder> entry : builders.entrySet()) {
                batches.put(entry.getKey(), entry.getValue().build());
            }
            success = true;
            return batches;
        } finally {
            if (success == false) {
                Releasables.close(batches.values());
            }
        }
    }

    /**
     * Returns every row committed so far across all target indices, in the order they were written. After a {@code false}
     * return of {@link #writeMetricRows} it includes rows of batches that must be discarded.
     */
    public List<MetricRow> rows() {
        return Collections.unmodifiableList(rows);
    }

    /** Releases the column buffers of every builder unless {@link #build()} has handed them over to a batch. */
    @Override
    public void close() {
        Releasables.close(builders.values());
    }

    private OTLPMetricBatchBuilder builderFor(TargetIndex targetIndex) {
        OTLPMetricBatchBuilder builder = builders.get(targetIndex);
        if (builder == null) {
            builder = new OTLPMetricBatchBuilder(recycler, defaultMappingHints, arrayColumns);
            builders.put(targetIndex, builder);
        }
        return builder;
    }

    /**
     * Where the rows of a resource or scope group start in the builder of one target index, to fill the group's shared fields
     * once the rows are committed.
     */
    private record FillState(TargetIndex targetIndex, OTLPMetricBatchBuilder builder, int fillStart) {
        /** Starts the fill state of a group whose first row is about to be written to {@code builder}. */
        static FillState start(TargetIndex targetIndex, OTLPMetricBatchBuilder builder) {
            return new FillState(targetIndex, builder, builder.prepareFill());
        }
    }
}
