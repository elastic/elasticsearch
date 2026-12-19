/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.lucene.pass;

import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.compute.operator.ProfileSchema;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.xcontent.ToXContentObject;
import org.elasticsearch.xcontent.XContentBuilder;

import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * What the source passes of one operator did, so a profile shows where a pass spends its time and whether reading a column once
 * pays off. Each top level stage, in the order it first ran, counts the docs it was given, the docs it kept, and the time it took.
 * The batch counts the values it read from the source, the values it answered from what it had already loaded, and the values it
 * read again because what it had loaded did not cover the docs asked for. Each leaf builds its own pass, so a stage is known by its
 * description. The driver records while another thread may read the status, so both synchronize.
 */
public final class PassProfile {
    private final Map<String, long[]> stages = new LinkedHashMap<>();
    private long windows;
    private long valuesLoaded;
    private long valuesReused;
    private long valuesReloaded;

    synchronized void window() {
        windows++;
    }

    synchronized void stage(String stage, int docsIn, int docsOut, long nanos) {
        long[] counters = stages.computeIfAbsent(stage, k -> new long[3]);
        counters[0] += docsIn;
        counters[1] += docsOut;
        counters[2] += nanos;
    }

    synchronized void loaded(int values) {
        valuesLoaded += values;
    }

    synchronized void reused(int values) {
        valuesReused += values;
    }

    synchronized void reloaded(int values) {
        valuesReloaded += values;
    }

    public synchronized Status status() {
        List<Stage> snapshot = stages.entrySet()
            .stream()
            .map(e -> new Stage(e.getKey(), e.getValue()[0], e.getValue()[1], e.getValue()[2]))
            .toList();
        return new Status(windows, valuesLoaded, valuesReused, valuesReloaded, snapshot);
    }

    public record Stage(String stage, long docsIn, long docsOut, long nanos) implements Writeable, ToXContentObject {
        public static final ProfileSchema<Stage> PROFILE_SCHEMA = ProfileSchema.of(
            Stage.class,
            (builder, stage, params) -> stage.writeProfile(builder)
        )
            .required("stage", ProfileSchema.string())
            .required("docs_in", ProfileSchema.integer())
            .required("docs_out", ProfileSchema.integer())
            .required("nanos", ProfileSchema.integer())
            .optional("time", ProfileSchema.string())
            .build();

        static Stage readFrom(StreamInput in) throws IOException {
            return new Stage(in.readString(), in.readVLong(), in.readVLong(), in.readVLong());
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            out.writeString(stage);
            out.writeVLong(docsIn);
            out.writeVLong(docsOut);
            out.writeVLong(nanos);
        }

        private XContentBuilder writeProfile(XContentBuilder builder) throws IOException {
            builder.startObject();
            builder.field("stage", stage);
            builder.field("docs_in", docsIn);
            builder.field("docs_out", docsOut);
            builder.field("nanos", nanos);
            if (builder.humanReadable()) {
                builder.field("time", TimeValue.timeValueNanos(nanos));
            }
            return builder.endObject();
        }

        @Override
        public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
            return PROFILE_SCHEMA.write(builder, this, params);
        }
    }

    public record Status(long windows, long valuesLoaded, long valuesReused, long valuesReloaded, List<Stage> stages)
        implements
            Writeable,
            ToXContentObject {
        public static final ProfileSchema<Status> PROFILE_SCHEMA = ProfileSchema.of(
            Status.class,
            (builder, status, params) -> status.writeProfile(builder, params)
        )
            .required("windows", ProfileSchema.integer())
            .required("values_loaded", ProfileSchema.integer())
            .required("values_reused", ProfileSchema.integer())
            .required("values_reloaded", ProfileSchema.integer())
            .required("stages", ProfileSchema.array(Stage.PROFILE_SCHEMA.schema()))
            .build();

        public Status {
            stages = List.copyOf(stages);
        }

        public static Status readFrom(StreamInput in) throws IOException {
            return new Status(in.readVLong(), in.readVLong(), in.readVLong(), in.readVLong(), in.readCollectionAsList(Stage::readFrom));
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            out.writeVLong(windows);
            out.writeVLong(valuesLoaded);
            out.writeVLong(valuesReused);
            out.writeVLong(valuesReloaded);
            out.writeCollection(stages);
        }

        private XContentBuilder writeProfile(XContentBuilder builder, Params params) throws IOException {
            builder.startObject();
            builder.field("windows", windows);
            builder.field("values_loaded", valuesLoaded);
            builder.field("values_reused", valuesReused);
            builder.field("values_reloaded", valuesReloaded);
            builder.startArray("stages");
            for (Stage stage : stages) {
                stage.toXContent(builder, params);
            }
            builder.endArray();
            return builder.endObject();
        }

        @Override
        public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
            return PROFILE_SCHEMA.write(builder, this, params);
        }
    }
}
