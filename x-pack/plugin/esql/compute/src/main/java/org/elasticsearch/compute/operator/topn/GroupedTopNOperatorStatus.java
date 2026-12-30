/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.operator.topn;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.compute.operator.Operator;
import org.elasticsearch.compute.operator.ProfileSchema;
import org.elasticsearch.compute.spill.SpillStatus;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xcontent.XContentBuilder;

import java.io.IOException;
import java.util.Objects;

public class GroupedTopNOperatorStatus implements Operator.Status {
    public static final NamedWriteableRegistry.Entry ENTRY = new NamedWriteableRegistry.Entry(
        Operator.Status.class,
        "groupedtopn",
        GroupedTopNOperatorStatus::new
    );
    public static final ProfileSchema<GroupedTopNOperatorStatus> PROFILE_SCHEMA = SpillStatus.addTo(
        ProfileSchema.of(GroupedTopNOperatorStatus.class, (builder, status, params) -> status.writeProfile(builder))
            .required("receive_nanos", ProfileSchema.integer())
            .optional("receive_time", ProfileSchema.string())
            .required("emit_nanos", ProfileSchema.integer())
            .optional("emit_time", ProfileSchema.string())
            .required("occupied_rows", ProfileSchema.integer())
            .required("group_count", ProfileSchema.integer())
            .required("ram_bytes_used", ProfileSchema.integer())
            .required("ram_used", ProfileSchema.string())
            .required("pages_received", ProfileSchema.integer())
            .required("pages_emitted", ProfileSchema.integer())
            .required("rows_received", ProfileSchema.integer())
            .required("rows_emitted", ProfileSchema.integer())
            .optional("rows_spilled", ProfileSchema.integer())
            .optional("partitions_replayed", ProfileSchema.integer())
            .optional("sorted_output_resident", ProfileSchema.bool())
    ).build();

    private final long receiveNanos;
    private final long emitNanos;
    private final int occupiedRows;
    private final int groupCount;
    private final long ramBytesUsed;
    private final int pagesReceived;
    private final int pagesEmitted;
    private final long rowsReceived;
    private final long rowsEmitted;
    private final long rowsSpilled;
    private final int partitionsReplayed;
    private final SpillStatus spill;
    private final boolean sortedOutputResident;

    public GroupedTopNOperatorStatus(
        long receiveNanos,
        long emitNanos,
        int occupiedRows,
        int groupCount,
        long ramBytesUsed,
        int pagesReceived,
        int pagesEmitted,
        long rowsReceived,
        long rowsEmitted
    ) {
        this(
            receiveNanos,
            emitNanos,
            occupiedRows,
            groupCount,
            ramBytesUsed,
            pagesReceived,
            pagesEmitted,
            rowsReceived,
            rowsEmitted,
            0,
            0,
            SpillStatus.NONE,
            false
        );
    }

    /**
     * @param rowsSpilled rows routed to a partition run after the freeze, at every depth
     * @param partitionsReplayed partitions replayed through a child operator, at every depth
     * @param spill the shared spill counters, this operator's and its replay operators' together
     * @param sortedOutputResident whether the operator could have spilled but does not, since its output is sorted
     *                             across groups: the coordinator's stage, which stays in memory
     */
    public GroupedTopNOperatorStatus(
        long receiveNanos,
        long emitNanos,
        int occupiedRows,
        int groupCount,
        long ramBytesUsed,
        int pagesReceived,
        int pagesEmitted,
        long rowsReceived,
        long rowsEmitted,
        long rowsSpilled,
        int partitionsReplayed,
        SpillStatus spill,
        boolean sortedOutputResident
    ) {
        this.rowsSpilled = rowsSpilled;
        this.partitionsReplayed = partitionsReplayed;
        this.spill = spill;
        this.sortedOutputResident = sortedOutputResident;
        this.receiveNanos = receiveNanos;
        this.emitNanos = emitNanos;
        this.occupiedRows = occupiedRows;
        this.groupCount = groupCount;
        this.ramBytesUsed = ramBytesUsed;
        this.pagesReceived = pagesReceived;
        this.pagesEmitted = pagesEmitted;
        this.rowsReceived = rowsReceived;
        this.rowsEmitted = rowsEmitted;
    }

    GroupedTopNOperatorStatus(StreamInput in) throws IOException {
        this.receiveNanos = in.readVLong();
        this.emitNanos = in.readVLong();
        this.occupiedRows = in.readVInt();
        this.groupCount = in.readVInt();
        this.ramBytesUsed = in.readVLong();

        this.pagesReceived = in.readVInt();
        this.pagesEmitted = in.readVInt();
        this.rowsReceived = in.readVLong();
        this.rowsEmitted = in.readVLong();
        if (in.getTransportVersion().supports(SpillStatus.ESQL_SPILL_STATUS)) {
            this.rowsSpilled = in.readVLong();
            this.partitionsReplayed = in.readVInt();
            this.sortedOutputResident = in.readBoolean();
        } else {
            this.rowsSpilled = 0;
            this.partitionsReplayed = 0;
            this.sortedOutputResident = false;
        }
        this.spill = SpillStatus.readFrom(in);
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        out.writeVLong(receiveNanos);
        out.writeVLong(emitNanos);

        out.writeVInt(occupiedRows);
        out.writeVInt(groupCount);
        out.writeVLong(ramBytesUsed);

        out.writeVInt(pagesReceived);
        out.writeVInt(pagesEmitted);
        out.writeVLong(rowsReceived);
        out.writeVLong(rowsEmitted);
        if (out.getTransportVersion().supports(SpillStatus.ESQL_SPILL_STATUS)) {
            out.writeVLong(rowsSpilled);
            out.writeVInt(partitionsReplayed);
            out.writeBoolean(sortedOutputResident);
        }
        spill.writeTo(out);
    }

    @Override
    public String getWriteableName() {
        return ENTRY.name;
    }

    public long receiveNanos() {
        return receiveNanos;
    }

    public long emitNanos() {
        return emitNanos;
    }

    public int occupiedRows() {
        return occupiedRows;
    }

    public int groupCount() {
        return groupCount;
    }

    public long ramBytesUsed() {
        return ramBytesUsed;
    }

    public int pagesReceived() {
        return pagesReceived;
    }

    public int pagesEmitted() {
        return pagesEmitted;
    }

    public long rowsReceived() {
        return rowsReceived;
    }

    public long rowsEmitted() {
        return rowsEmitted;
    }

    public long rowsSpilled() {
        return rowsSpilled;
    }

    public int partitionsReplayed() {
        return partitionsReplayed;
    }

    public SpillStatus spill() {
        return spill;
    }

    public boolean sortedOutputResident() {
        return sortedOutputResident;
    }

    private XContentBuilder writeProfile(XContentBuilder builder) throws IOException {
        builder.startObject();
        builder.field("receive_nanos", receiveNanos);
        if (builder.humanReadable()) {
            builder.field("receive_time", TimeValue.timeValueNanos(receiveNanos).toString());
        }
        builder.field("emit_nanos", emitNanos);
        if (builder.humanReadable()) {
            builder.field("emit_time", TimeValue.timeValueNanos(emitNanos).toString());
        }
        builder.field("occupied_rows", occupiedRows);
        builder.field("group_count", groupCount);
        builder.field("ram_bytes_used", ramBytesUsed);
        builder.field("ram_used", ByteSizeValue.ofBytes(ramBytesUsed));
        builder.field("pages_received", pagesReceived);
        builder.field("pages_emitted", pagesEmitted);
        builder.field("rows_received", rowsReceived);
        builder.field("rows_emitted", rowsEmitted);
        // present by value: an operator that never froze writes none of these
        if (rowsSpilled > 0 || partitionsReplayed > 0 || spill.isNone() == false) {
            builder.field("rows_spilled", rowsSpilled);
            builder.field("partitions_replayed", partitionsReplayed);
            spill.toXContent(builder, ToXContent.EMPTY_PARAMS);
        }
        if (sortedOutputResident) {
            builder.field("sorted_output_resident", true);
        }
        return builder.endObject();
    }

    @Override
    public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
        return PROFILE_SCHEMA.write(builder, this, params);
    }

    @Override
    public boolean equals(Object o) {
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        GroupedTopNOperatorStatus that = (GroupedTopNOperatorStatus) o;
        return receiveNanos == that.receiveNanos
            && emitNanos == that.emitNanos
            && occupiedRows == that.occupiedRows
            && groupCount == that.groupCount
            && ramBytesUsed == that.ramBytesUsed
            && pagesReceived == that.pagesReceived
            && pagesEmitted == that.pagesEmitted
            && rowsReceived == that.rowsReceived
            && rowsEmitted == that.rowsEmitted
            && rowsSpilled == that.rowsSpilled
            && partitionsReplayed == that.partitionsReplayed
            && spill.equals(that.spill)
            && sortedOutputResident == that.sortedOutputResident;
    }

    @Override
    public int hashCode() {
        return Objects.hash(
            receiveNanos,
            emitNanos,
            occupiedRows,
            groupCount,
            ramBytesUsed,
            pagesReceived,
            pagesEmitted,
            rowsReceived,
            rowsEmitted,
            rowsSpilled,
            partitionsReplayed,
            spill,
            sortedOutputResident
        );
    }

    @Override
    public TransportVersion getMinimalSupportedVersion() {
        return TransportVersion.minimumCompatible();
    }

    @Override
    public String toString() {
        return Strings.toString(this);
    }
}
