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

// A top-level type rather than nested in EqlSourceOperator: registering it must not load EQL engine classes, which are absent from the
// classpath of the profile schema generator.
public record EqlSourceOperatorStatus(
    String mode,
    List<String> indices,
    int size,
    boolean fieldCapsReused,
    @Nullable Search search,
    long processNanos,
    int pagesEmitted,
    long rowsEmitted,
    @Nullable String failure
) implements Operator.Status {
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

    public EqlSourceOperatorStatus {
        indices = List.copyOf(indices);
    }

    EqlSourceOperatorStatus(StreamInput in) throws IOException {
        this(
            in.readString(),
            in.readStringCollectionAsImmutableList(),
            in.readVInt(),
            in.readBoolean(),
            in.readOptionalWriteable(Search::new),
            in.readVLong(),
            in.readVInt(),
            in.readVLong(),
            in.readOptionalString()
        );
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

    @Override
    public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
        return PROFILE_SCHEMA.write(builder, this, params);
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
