/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.esql.core.type;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.fieldcaps.IndexFieldCapabilities;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.core.tree.NodeStringMapper;
import org.elasticsearch.xpack.esql.io.stream.PlanStreamInput;
import org.elasticsearch.xpack.esql.io.stream.PlanStreamOutput;

import java.io.IOException;
import java.util.Map;
import java.util.Objects;

/**
 * Information about a field in an ES index.
 */
public class EsField implements Writeable {

    private static final TransportVersion ESQL_SERIALIZE_TIMESERIES_FIELD_TYPE = TransportVersion.fromName(
        "esql_serialize_timeseries_field_type"
    );
    public static final TransportVersion ESQL_SERIALIZE_PASSTHROUGH_FIELD = TransportVersion.fromName("esql_serialize_passthrough_field");
    public static final TransportVersion ESQL_SERIALIZE_SINGLE_VALUED_FIELD = TransportVersion.fromName("field_caps_single_valued");

    /**
     * Fields in a TSDB can be either dimensions or metrics.  This enum provides a way to store, serialize, and operate on those field
     * roles within the ESQL query processing pipeline.
     */
    public enum TimeSeriesFieldType implements Writeable {
        UNKNOWN(0) {
            @Override
            public TimeSeriesFieldType merge(TimeSeriesFieldType other) {
                return other;
            }
        },
        NONE(1) {
            @Override
            public TimeSeriesFieldType merge(TimeSeriesFieldType other) {
                return other;
            }
        },
        METRIC(2) {
            @Override
            public TimeSeriesFieldType merge(TimeSeriesFieldType other) {
                if (other != DIMENSION) {
                    return METRIC;
                }
                throw new IllegalArgumentException("Time Series Metadata conflict.  Cannot merge [" + other + "] with [METRIC].");
            }
        },
        DIMENSION(3) {
            @Override
            public TimeSeriesFieldType merge(TimeSeriesFieldType other) {
                if (other != METRIC) {
                    return DIMENSION;
                }
                throw new IllegalArgumentException("Time Series Metadata conflict.  Cannot merge [" + other + "] with [DIMENSION].");
            }
        };

        private final int id;

        TimeSeriesFieldType(int id) {
            this.id = id;
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            out.writeVInt(id);
        }

        public static TimeSeriesFieldType readFromStream(StreamInput in) throws IOException {
            int id = in.readVInt();
            return switch (id) {
                case 0 -> UNKNOWN;
                case 1 -> NONE;
                case 2 -> METRIC;
                case 3 -> DIMENSION;
                default -> throw new IOException("Unexpected value for TimeSeriesFieldType: " + id);
            };
        }

        public static TimeSeriesFieldType fromIndexFieldCapabilities(IndexFieldCapabilities capabilities) {
            if (capabilities.isDimension()) {
                assert capabilities.metricType() == null;
                return DIMENSION;
            }
            if (capabilities.metricType() != null) {
                return METRIC;
            }
            return NONE;
        }

        public abstract TimeSeriesFieldType merge(TimeSeriesFieldType other);
    }

    private static Map<String, Reader<? extends EsField>> readers = Map.ofEntries(
        Map.entry("DateEsField", DateEsField::new),
        Map.entry("EsField", EsField::new),
        Map.entry("KeywordEsField", KeywordEsField::new),
        Map.entry("MapEsField", MapEsField::new),
        Map.entry("MissingEsField", MissingEsField::new),
        Map.entry("MultiTypeEsField", MultiTypeEsField::new),
        Map.entry("CompactMultiTypeEsField", CompactMultiTypeEsField::new),
        Map.entry("PotentiallyUnmappedKeywordEsField", PotentiallyUnmappedKeywordEsField::readField),
        Map.entry("TextEsField", TextEsField::new),
        Map.entry("StructFieldEsField", StructFieldEsField::new),
        Map.entry("UnsupportedEsField", UnsupportedEsField::new)
    );

    public static Reader<? extends EsField> getReader(String name) {
        Reader<? extends EsField> result = readers.get(name);
        if (result == null) {
            throw new IllegalArgumentException("Invalid EsField type [" + name + "]");
        }
        return result;
    }

    private final DataType esDataType;
    private final boolean aggregatable;
    private final Map<String, EsField> properties;
    private final String name;
    private final boolean isAlias;
    private final TimeSeriesFieldType timeSeriesFieldType;
    private final boolean isPassthrough;
    private final boolean isStaticallySingleValued;

    public EsField(
        String name,
        DataType esDataType,
        Map<String, EsField> properties,
        boolean aggregatable,
        TimeSeriesFieldType timeSeriesFieldType
    ) {
        this(name, esDataType, properties, aggregatable, false, timeSeriesFieldType);
    }

    public EsField(
        String name,
        DataType esDataType,
        Map<String, EsField> properties,
        boolean aggregatable,
        boolean isAlias,
        TimeSeriesFieldType timeSeriesFieldType
    ) {
        this(name, esDataType, properties, aggregatable, isAlias, timeSeriesFieldType, false);
    }

    public EsField(
        String name,
        DataType esDataType,
        Map<String, EsField> properties,
        boolean aggregatable,
        boolean isAlias,
        TimeSeriesFieldType timeSeriesFieldType,
        boolean isPassthrough
    ) {
        this(name, esDataType, properties, aggregatable, isAlias, timeSeriesFieldType, isPassthrough, false);
    }

    public EsField(
        String name,
        DataType esDataType,
        Map<String, EsField> properties,
        boolean aggregatable,
        boolean isAlias,
        TimeSeriesFieldType timeSeriesFieldType,
        boolean isPassthrough,
        boolean isStaticallySingleValued
    ) {
        this.name = name;
        this.esDataType = esDataType;
        this.aggregatable = aggregatable;
        this.properties = properties;
        this.isAlias = isAlias;
        this.timeSeriesFieldType = timeSeriesFieldType;
        this.isPassthrough = isPassthrough;
        this.isStaticallySingleValued = isStaticallySingleValued;
    }

    public EsField(StreamInput in) throws IOException {
        this.name = ((PlanStreamInput) in).readCachedString();
        this.esDataType = DataType.readFrom(in);
        this.properties = in.readImmutableMap(EsField::readFrom);
        this.aggregatable = in.readBoolean();
        this.isAlias = in.readBoolean();
        this.timeSeriesFieldType = readTimeSeriesFieldType(in);
        this.isPassthrough = in.getTransportVersion().supports(ESQL_SERIALIZE_PASSTHROUGH_FIELD) && in.readBoolean();
        this.isStaticallySingleValued = readStaticallySingleValued(in);
    }

    protected static boolean readStaticallySingleValued(StreamInput in) throws IOException {
        return in.getTransportVersion().supports(ESQL_SERIALIZE_SINGLE_VALUED_FIELD) && in.readBoolean();
    }

    protected void writeStaticallySingleValued(StreamOutput out) throws IOException {
        if (out.getTransportVersion().supports(ESQL_SERIALIZE_SINGLE_VALUED_FIELD)) {
            out.writeBoolean(isStaticallySingleValued);
        }
    }

    public static <A extends EsField> A readFrom(StreamInput in) throws IOException {
        return ((PlanStreamInput) in).readEsFieldWithCache();
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        if (((PlanStreamOutput) out).writeEsFieldCacheHeader(this, out.getTransportVersion())) {
            writeContent(out);
        }
    }

    /**
     * This needs to be overridden by subclasses for specific serialization
     */
    public void writeContent(StreamOutput out) throws IOException {
        ((PlanStreamOutput) out).writeCachedString(name);
        esDataType.writeTo(out);
        out.writeMap(properties, (o, x) -> x.writeTo(out));
        out.writeBoolean(aggregatable);
        out.writeBoolean(isAlias);
        writeTimeSeriesFieldType(out);
        if (out.getTransportVersion().supports(ESQL_SERIALIZE_PASSTHROUGH_FIELD)) {
            out.writeBoolean(isPassthrough);
        }
        writeStaticallySingleValued(out);
    }

    protected void writeTimeSeriesFieldType(StreamOutput out) throws IOException {
        if (out.getTransportVersion().supports(ESQL_SERIALIZE_TIMESERIES_FIELD_TYPE)) {
            this.timeSeriesFieldType.writeTo(out);
        }
    }

    protected static TimeSeriesFieldType readTimeSeriesFieldType(StreamInput in) throws IOException {
        if (in.getTransportVersion().supports(ESQL_SERIALIZE_TIMESERIES_FIELD_TYPE)) {
            return TimeSeriesFieldType.readFromStream(in);
        } else {
            return TimeSeriesFieldType.UNKNOWN;
        }
    }

    /**
     * This needs to be overridden by subclasses for specific serialization
     */
    public String getWriteableName(TransportVersion transportVersion) {
        return "EsField";
    }

    public String getNodeStringName() {
        return "";
    }

    /**
     * {@link #getNodeStringName()} with each identifier it names (a field's name) emitted through {@code mapper}, as a plan's text
     * emits every identifier, so an anonymizing mapper redacts it. The default names none.
     */
    public String getNodeStringName(NodeStringMapper mapper) {
        return getNodeStringName();
    }

    /**
     * Returns the simple name, but not the full field path. The latter requires knowing the path of the parent field.
     */
    public String getName() {
        return name;
    }

    /**
     * The field type
     */
    public DataType getDataType() {
        return esDataType;
    }

    public EsField withDataType(DataType esDataType) {
        return esDataType == this.esDataType
            ? this
            : new EsField(
                name,
                esDataType,
                properties,
                aggregatable,
                isAlias,
                timeSeriesFieldType,
                isPassthrough,
                isStaticallySingleValued
            );
    }

    public EsField withWidenedSmallNumeric() {
        return withDataType(getDataType().widenSmallNumeric());
    }

    /**
     * This field can be aggregated
     */
    public boolean isAggregatable() {
        return aggregatable;
    }

    /**
     * PROTOTYPE (map type). The field of a {@code map}'s structs a column projects, and where its values are read.
     *
     * @param path  the path of the map
     * @param field the struct field, relative to the map; for a map whose structs hold names (an open map), a name
     * @param keyed {@code false}: the struct field {@code field} across the map's structs (child documents for a {@code nested} map,
     *              entries for a {@code flattened} one), not at any name on the row's document. {@code true}: the value under the
     *              name {@code field} of an open map, which the row's document holds at {@link #name()}, the map's keyed field
     * @param structKey the field of the structs at {@code path} that is their key, or {@code null} when they have none: a shard
     *                  that keeps them as a {@code flattened} field's entries reads that field as the entries' keys and the other
     *                  as their values
     */
    public record InStructs(String path, String field, boolean keyed, @Nullable String structKey) {
        /** A read of structs without a key. */
        public InStructs(String path, String field, boolean keyed) {
            this(path, field, keyed, null);
        }

        /** The name the projection has under the map's own name, {@code items.sku} or {@code attrs.color}. */
        public String name() {
            return path + "." + field;
        }
    }

    /**
     * PROTOTYPE (map type). The field of a map's structs this column projects, or {@code null} if it projects none. Whatever asks the
     * mapping or the shard's statistics about a field by its name, or builds a Lucene query or sort on that name, describes the
     * field's values only when they are there; see {@link #valuesAtName}.
     */
    @Nullable
    public InStructs inStructs() {
        return null;
    }

    /**
     * PROTOTYPE (map type). Whether this field's values are at its name on the row's document, so that the mapping, the shard's
     * statistics and a Lucene query or sort on that name are about them. The field's own answer, through {@link #inStructs}: true
     * for every field that projects no map, and for a keyed read of an open map.
     */
    public final boolean valuesAtName() {
        InStructs in = inStructs();
        return in == null || in.keyed();
    }

    /**
     * PROTOTYPE (map type). The field of the map this column is, its shape and its binding to the mapping, or {@code null} if the
     * column is no map. See {@link MapEsField}.
     */
    @Nullable
    public MapEsField map() {
        return null;
    }

    /** PROTOTYPE (map type). The shape of the map this column is ({@link #map()}), or {@code null} if the column is no map. */
    @Nullable
    public final MapType mapType() {
        MapEsField map = map();
        return map == null ? null : map.type();
    }

    /**
     * Returns list of properties for the nested and object fields, list of subfield if the field
     * was indexed in a few different ways or null otherwise
     */
    @Nullable
    public Map<String, EsField> getProperties() {
        return properties;
    }

    /**
     * Returns a copy with a different sub-field map, preserving the concrete field type. Subtypes with extra state must
     * override this so that state (e.g. a keyword's {@code normalized} flag, which decides exact-match eligibility) is not lost.
     */
    public EsField withProperties(Map<String, EsField> newProperties) {
        return new EsField(
            name,
            esDataType,
            newProperties,
            aggregatable,
            isAlias,
            timeSeriesFieldType,
            isPassthrough,
            isStaticallySingleValued
        );
    }

    /**
     * This field is an alias to another field
     */
    public boolean isAlias() {
        return isAlias;
    }

    /**
     * Whether this field is a passthrough source in every index where it is mapped.
     */
    public boolean isPassthrough() {
        return isPassthrough;
    }

    /**
     * Whether the mapping of every index that has this field guarantees at most one value per document
     * (does not apply to reads from {@code _source}); see {@code MappedFieldType#isStaticallySingleValued}. It comes from the
     * mapping, not from segment statistics like {@code SearchStats#isSingleValue}, so it holds on every shard.
     * <p>
     * {@code false} means "no guarantee", not "multi-valued".
     */
    public boolean isStaticallySingleValued() {
        return isStaticallySingleValued;
    }

    /**
     * Returns the path to the keyword version of this field if this field is text and it has a subfield that is
     * indexed as keyword, throws an exception if such field is not found or the field name itself in all other cases.
     * To avoid the exception {@link EsField#getExactInfo()} should be used beforehand, to check if an exact field exists
     * and if not get the errorMessage which explains why is that.
     */
    public EsField getExactField() {
        return this;
    }

    /**
     * Returns and {@link Exact} object with all the necessary info about the field:
     * <ul>
     *  <li>If it has an exact underlying field or not</li>
     *  <li>and if not an error message why it doesn't</li>
     * </ul>
     */
    public Exact getExactInfo() {
        return Exact.EXACT_FIELD;
    }

    public TimeSeriesFieldType getTimeSeriesFieldType() {
        return timeSeriesFieldType;
    }

    @Override
    public String toString() {
        return name + "@" + esDataType.typeName() + "=" + properties;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        EsField field = (EsField) o;
        return aggregatable == field.aggregatable
            && isAlias == field.isAlias
            && isPassthrough == field.isPassthrough
            && isStaticallySingleValued == field.isStaticallySingleValued
            && esDataType == field.esDataType
            && Objects.equals(name, field.name)
            && Objects.equals(properties, field.properties)
            && Objects.equals(timeSeriesFieldType, field.timeSeriesFieldType);
    }

    @Override
    public int hashCode() {
        return Objects.hash(
            esDataType,
            aggregatable,
            properties,
            name,
            isAlias,
            timeSeriesFieldType,
            isPassthrough,
            isStaticallySingleValued
        );
    }

    public static final class Exact {

        private static Exact EXACT_FIELD = new Exact(true, null);

        private boolean hasExact;
        private String errorMsg;

        public Exact(boolean hasExact, String errorMsg) {
            this.hasExact = hasExact;
            this.errorMsg = errorMsg;
        }

        public boolean hasExact() {
            return hasExact;
        }

        public String errorMsg() {
            return errorMsg;
        }
    }
}
