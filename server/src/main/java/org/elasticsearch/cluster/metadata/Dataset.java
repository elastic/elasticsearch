/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.cluster.metadata;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.Index;
import org.elasticsearch.xcontent.ConstructingObjectParser;
import org.elasticsearch.xcontent.ParseField;
import org.elasticsearch.xcontent.ToXContentObject;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentParser;

import java.io.IOException;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Represents a dataset definition stored in cluster state. A dataset is a named reference
 * to external data that participates in the index namespace alongside indices, aliases, and views.
 * Datasets inherit credentials from their parent data source at query time.
 *
 * <p>Dataset settings are plain values ({@code Map<String, Object>}) — no secrets.
 * Credentials are always inherited from the parent {@code DataSource}.
 *
 * <p><b>Referential integrity.</b> The {@link #dataSource} field is a name reference, not an
 * embedded object — the data source it points to lives in {@code DataSourceMetadata}, a separate
 * cluster-state container with an independent update lifecycle. Integrity (i.e., the referenced
 * data source actually exists) is enforced at the service layer when datasets are created or
 * deleted, not by this class. A cluster state that arrives via gateway recovery or rollback could
 * in principle carry a dangling reference; query-time resolution is responsible for surfacing a
 * clear error in that case.
 */
public final class Dataset implements Writeable, ToXContentObject, IndexAbstraction {

    private static final ParseField NAME = new ParseField("name");
    private static final ParseField DATASOURCE = new ParseField("data_source");
    private static final ParseField RESOURCE = new ParseField("resource");
    private static final ParseField DESCRIPTION = new ParseField("description");
    private static final ParseField SETTINGS = new ParseField("settings");
    private static final ParseField MAPPINGS = new ParseField("mappings");

    /** Gates the optional {@link DatasetMapping} (the declared {@code mappings} block) on the wire. */
    private static final TransportVersion DATASET_DECLARED_SCHEMA = TransportVersion.fromName("dataset_declared_schema");

    /**
     * Gates the {@link #enabled} flag on the wire. A version of its own, not the data source one: a node with only the
     * data source state would otherwise advertise this version without writing the flag a node with the dataset state reads.
     */
    public static final TransportVersion ESQL_DATASET_STATE = TransportVersion.fromName("esql_dataset_state");

    private static final ParseField STATE = new ParseField("state");
    private static final String STATE_OPEN = "open";
    private static final String STATE_CLOSED = "closed";

    @SuppressWarnings("unchecked")
    static final ConstructingObjectParser<Dataset, Void> PARSER = new ConstructingObjectParser<>(
        "dataset",
        false,
        (args, ctx) -> new Dataset(
            (String) args[0],
            new DataSourceReference((String) args[1]),
            (String) args[2],
            (String) args[3],
            args[4] != null ? (Map<String, Object>) args[4] : Map.of(),
            DatasetMapping.assemble((DatasetMapping.Mappings) args[5]),
            isOpen((String) args[6])
        )
    );

    static {
        PARSER.declareString(ConstructingObjectParser.constructorArg(), NAME);
        // The `data_source` field is emitted as a bare string — DataSourceReference is a single-field wrapper today;
        // nested JSON would be verbose for users and there is no concrete near-term field to add to the reference.
        // The wrapper provides compile-time type discipline in Java without imposing extra structure on the JSON shape.
        PARSER.declareString(ConstructingObjectParser.constructorArg(), DATASOURCE);
        PARSER.declareString(ConstructingObjectParser.constructorArg(), RESOURCE);
        PARSER.declareStringOrNull(ConstructingObjectParser.optionalConstructorArg(), DESCRIPTION);
        PARSER.declareObject(ConstructingObjectParser.optionalConstructorArg(), (p, c) -> p.map(), SETTINGS);
        // Declared mapping: an optional `mappings` block of column declarations. This parser reads persisted
        // cluster state, which on a cluster upgraded from 9.5 can still carry an `_id` block this version has no
        // field for, so it uses the tolerant entry point. The registration API uses the strict one.
        PARSER.declareObject(ConstructingObjectParser.optionalConstructorArg(), (p, c) -> DatasetMapping.parseStoredMappings(p), MAPPINGS);
        PARSER.declareString(ConstructingObjectParser.optionalConstructorArg(), STATE);
    }

    private final String name;
    private final DataSourceReference dataSource;
    private final String resource;
    private final String description;
    private final Map<String, Object> settings;
    @Nullable
    private final DatasetMapping mapping;
    private final boolean enabled;

    public Dataset(
        String name,
        DataSourceReference dataSource,
        String resource,
        @Nullable String description,
        Map<String, Object> settings
    ) {
        this(name, dataSource, resource, description, settings, null, true);
    }

    public Dataset(
        String name,
        DataSourceReference dataSource,
        String resource,
        @Nullable String description,
        Map<String, Object> settings,
        @Nullable DatasetMapping mapping
    ) {
        this(name, dataSource, resource, description, settings, mapping, true);
    }

    public Dataset(
        String name,
        DataSourceReference dataSource,
        String resource,
        @Nullable String description,
        Map<String, Object> settings,
        @Nullable DatasetMapping mapping,
        boolean enabled
    ) {
        this.name = Objects.requireNonNull(name, "name must not be null");
        this.dataSource = Objects.requireNonNull(dataSource, "data source must not be null");
        this.resource = Objects.requireNonNull(resource, "resource must not be null");
        this.description = description;
        this.settings = settings != null ? Collections.unmodifiableMap(settings) : Map.of();
        this.mapping = mapping;
        this.enabled = enabled;
    }

    public Dataset(StreamInput in) throws IOException {
        this.name = in.readString();
        this.dataSource = new DataSourceReference(in);
        this.resource = in.readString();
        this.description = in.readOptionalString();
        // readMap returns a mutable HashMap when non-empty; wrap to preserve the class invariant that settings is unmodifiable
        this.settings = Collections.unmodifiableMap(in.readMap(StreamInput::readGenericValue));
        this.mapping = in.getTransportVersion().supports(DATASET_DECLARED_SCHEMA) ? in.readOptionalWriteable(DatasetMapping::new) : null;
        this.enabled = in.getTransportVersion().supports(ESQL_DATASET_STATE) ? in.readBoolean() : true;
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        out.writeString(name);
        dataSource.writeTo(out);
        out.writeString(resource);
        out.writeOptionalString(description);
        out.writeMap(settings, StreamOutput::writeGenericValue);
        if (out.getTransportVersion().supports(DATASET_DECLARED_SCHEMA)) {
            out.writeOptionalWriteable(mapping);
        }
        if (out.getTransportVersion().supports(ESQL_DATASET_STATE)) {
            out.writeBoolean(enabled);
        }
    }

    public String name() {
        return name;
    }

    public DataSourceReference dataSource() {
        return dataSource;
    }

    public String resource() {
        return resource;
    }

    public String description() {
        return description;
    }

    public Map<String, Object> settings() {
        return settings;
    }

    /** The user-declared {@code mappings} block, or {@code null} when the dataset relies on inference. */
    @Nullable
    public DatasetMapping mapping() {
        return mapping;
    }

    /**
     * Whether this dataset is open for query use, the default. When {@code false} it is closed: {@code FROM} queries that
     * name it fail and wildcards skip it. Admin GET/PUT of the definition still succeed. The flag is kept as a boolean
     * (and is {@code enabled} on the wire), and the API shows it as {@link #state()}.
     */
    public boolean enabled() {
        return enabled;
    }

    /** {@code "open"} or {@code "closed"}, as the API shows the state, the way an index has an open or closed state. */
    public String state() {
        return enabled ? STATE_OPEN : STATE_CLOSED;
    }

    private static boolean isOpen(String state) {
        if (state == null || STATE_OPEN.equals(state)) {
            return true;
        }
        if (STATE_CLOSED.equals(state)) {
            return false;
        }
        throw new IllegalArgumentException("unknown dataset state [" + state + "], expected [open] or [closed]");
    }

    /** Returns a copy of this dataset with the given enabled flag. */
    public Dataset withEnabled(boolean enabled) {
        if (this.enabled == enabled) {
            return this;
        }
        return new Dataset(name, dataSource, resource, description, settings, mapping, enabled);
    }

    public static Dataset fromXContent(XContentParser parser) throws IOException {
        return PARSER.parse(parser, null);
    }

    @Override
    public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
        builder.startObject();
        toXContentFields(builder, params);
        builder.endObject();
        return builder;
    }

    /**
     * The fields of {@link #toXContent}, without the surrounding object. The API response adds a field of its own that is
     * computed from the data source and is not part of the dataset, so it must not be written to the cluster state.
     */
    public XContentBuilder toXContentFields(XContentBuilder builder, Params params) throws IOException {
        builder.field(NAME.getPreferredName(), name);
        builder.field(DATASOURCE.getPreferredName(), dataSource.getName());
        builder.field(RESOURCE.getPreferredName(), resource);
        if (description != null) {
            builder.field(DESCRIPTION.getPreferredName(), description);
        }
        if (settings.isEmpty() == false) {
            builder.field(SETTINGS.getPreferredName(), settings);
        }
        if (mapping != null) {
            mapping.toXContentFragment(builder);
        }
        builder.field(STATE.getPreferredName(), state());
        return builder;
    }

    @Override
    public Type getType() {
        return Type.DATASET;
    }

    @Override
    public String getName() {
        return name;
    }

    @Override
    public List<Index> getIndices() {
        return List.of();
    }

    @Override
    public Index getWriteIndex() {
        return null;
    }

    @Override
    public DataStream getParentDataStream() {
        return null;
    }

    @Override
    public boolean isHidden() {
        return false;
    }

    @Override
    public boolean isSystem() {
        return false;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        Dataset that = (Dataset) o;
        return enabled == that.enabled
            && Objects.equals(name, that.name)
            && Objects.equals(dataSource, that.dataSource)
            && Objects.equals(resource, that.resource)
            && Objects.equals(description, that.description)
            && Objects.equals(settings, that.settings)
            && Objects.equals(mapping, that.mapping);
    }

    @Override
    public int hashCode() {
        return Objects.hash(name, dataSource, resource, description, settings, mapping, enabled);
    }

    @Override
    public String toString() {
        return Strings.toString(this);
    }
}
