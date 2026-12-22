/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.eql;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.compute.operator.Operator;
import org.elasticsearch.compute.operator.ProfileSchema;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.xcontent.ToXContentObject;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xpack.esql.plan.logical.EqlRelation;

import java.io.IOException;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Objects;

// A top-level class rather than nested in EqlSourceOperator: registering it must not load EQL engine classes, which are absent from the
// classpath of the profile schema generator.
public final class EqlSourceOperatorStatus implements Operator.Status {
    public static final NamedWriteableRegistry.Entry ENTRY = new NamedWriteableRegistry.Entry(
        Operator.Status.class,
        "eql_source",
        EqlSourceOperatorStatus::new
    );

    public static final ProfileSchema<EqlSourceOperatorStatus> PROFILE_SCHEMA = ProfileSchema.of(
        EqlSourceOperatorStatus.class,
        (builder, status, params) -> {
            builder.startObject();
            builder.field("mode", status.mode);
            builder.stringListField("indices", status.indices);
            builder.field("size", status.size);
            builder.field("field_caps_reused", status.fieldCapsReused);
            if (status.search != null) {
                builder.field("search");
                Search.PROFILE_SCHEMA.write(builder, status.search, params);
            }
            builder.field("process_nanos", status.processNanos);
            if (builder.humanReadable()) {
                builder.field("process_time", TimeValue.timeValueNanos(status.processNanos));
            }
            builder.field("pages_emitted", status.pagesEmitted);
            builder.field("rows_emitted", status.rowsEmitted);
            if (status.failure != null) {
                builder.field("failure", status.failure);
            }
            return builder.endObject();
        }
    )
        .required(
            "mode",
            ProfileSchema.enumeration(Arrays.stream(EqlRelation.Mode.values()).map(EqlSourceOperatorStatus::modeName).toArray())
        )
        .required("indices", ProfileSchema.array(ProfileSchema.string()))
        .required("size", ProfileSchema.integer())
        .required("field_caps_reused", ProfileSchema.bool())
        .optional("search", Search.PROFILE_SCHEMA.schema())
        .required("process_nanos", ProfileSchema.integer())
        .optional("process_time", ProfileSchema.string())
        .required("pages_emitted", ProfileSchema.integer())
        .required("rows_emitted", ProfileSchema.integer())
        .optional("failure", ProfileSchema.string())
        .build();

    static final TransportVersion ESQL_EQL_SOURCE_OPERATOR_STATUS = TransportVersion.fromName("esql_eql_source_operator_status");

    public record Search(long matches, long tookMillis, boolean timedOut, int shardFailures) implements Writeable, ToXContentObject {
        static final ProfileSchema<Search> PROFILE_SCHEMA = ProfileSchema.of(Search.class, (builder, search, params) -> {
            builder.startObject();
            builder.field("matches", search.matches);
            builder.field("took_millis", search.tookMillis);
            if (builder.humanReadable()) {
                builder.field("took_time", TimeValue.timeValueMillis(search.tookMillis));
            }
            builder.field("timed_out", search.timedOut);
            builder.field("shard_failures", search.shardFailures);
            return builder.endObject();
        })
            .required("matches", ProfileSchema.integer())
            .required("took_millis", ProfileSchema.integer())
            .optional("took_time", ProfileSchema.string())
            .required("timed_out", ProfileSchema.bool())
            .required("shard_failures", ProfileSchema.integer())
            .build();

        Search(StreamInput in) throws IOException {
            this(in.readVLong(), in.readVLong(), in.readBoolean(), in.readVInt());
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            out.writeVLong(matches);
            out.writeVLong(tookMillis);
            out.writeBoolean(timedOut);
            out.writeVInt(shardFailures);
        }

        @Override
        public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
            return PROFILE_SCHEMA.write(builder, this, params);
        }
    }

    private final String mode;
    private final List<String> indices;
    private final int size;
    private final boolean fieldCapsReused;
    @Nullable
    private final Search search;
    private final long processNanos;
    private final int pagesEmitted;
    private final long rowsEmitted;
    @Nullable
    private final String failure;

    public EqlSourceOperatorStatus(
        String mode,
        List<String> indices,
        int size,
        boolean fieldCapsReused,
        @Nullable Search search,
        long processNanos,
        int pagesEmitted,
        long rowsEmitted,
        @Nullable String failure
    ) {
        this.mode = mode;
        this.indices = List.copyOf(indices);
        this.size = size;
        this.fieldCapsReused = fieldCapsReused;
        this.search = search;
        this.processNanos = processNanos;
        this.pagesEmitted = pagesEmitted;
        this.rowsEmitted = rowsEmitted;
        this.failure = failure;
    }

    EqlSourceOperatorStatus(StreamInput in) throws IOException {
        this.mode = in.readString();
        this.indices = in.readStringCollectionAsImmutableList();
        this.size = in.readVInt();
        this.fieldCapsReused = in.readBoolean();
        this.search = in.readOptionalWriteable(Search::new);
        this.processNanos = in.readVLong();
        this.pagesEmitted = in.readVInt();
        this.rowsEmitted = in.readVLong();
        this.failure = in.readOptionalString();
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        out.writeString(mode);
        out.writeStringCollection(indices);
        out.writeVInt(size);
        out.writeBoolean(fieldCapsReused);
        out.writeOptionalWriteable(search);
        out.writeVLong(processNanos);
        out.writeVInt(pagesEmitted);
        out.writeVLong(rowsEmitted);
        out.writeOptionalString(failure);
    }

    @Override
    public String getWriteableName() {
        return ENTRY.name;
    }

    public String mode() {
        return mode;
    }

    public List<String> indices() {
        return indices;
    }

    public int size() {
        return size;
    }

    public boolean fieldCapsReused() {
        return fieldCapsReused;
    }

    @Nullable
    public Search search() {
        return search;
    }

    public long processNanos() {
        return processNanos;
    }

    public int pagesEmitted() {
        return pagesEmitted;
    }

    @Override
    public long rowsEmitted() {
        return rowsEmitted;
    }

    @Nullable
    public String failure() {
        return failure;
    }

    @Override
    public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
        return PROFILE_SCHEMA.write(builder, this, params);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        EqlSourceOperatorStatus that = (EqlSourceOperatorStatus) o;
        return size == that.size
            && fieldCapsReused == that.fieldCapsReused
            && processNanos == that.processNanos
            && pagesEmitted == that.pagesEmitted
            && rowsEmitted == that.rowsEmitted
            && mode.equals(that.mode)
            && indices.equals(that.indices)
            && Objects.equals(search, that.search)
            && Objects.equals(failure, that.failure);
    }

    @Override
    public int hashCode() {
        return Objects.hash(mode, indices, size, fieldCapsReused, search, processNanos, pagesEmitted, rowsEmitted, failure);
    }

    @Override
    public String toString() {
        return Strings.toString(this);
    }

    @Override
    public TransportVersion getMinimalSupportedVersion() {
        return ESQL_EQL_SOURCE_OPERATOR_STATUS;
    }

    static String modeName(EqlRelation.Mode mode) {
        return mode.name().toLowerCase(Locale.ROOT);
    }
}
