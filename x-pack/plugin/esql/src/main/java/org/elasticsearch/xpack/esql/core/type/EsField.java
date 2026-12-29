/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.esql.core.type;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.fieldcaps.IndexFieldCapabilities;
import org.elasticsearch.common.TriConsumer;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.io.stream.PlanStreamInput;
import org.elasticsearch.xpack.esql.io.stream.PlanStreamOutput;

import java.io.IOException;
import java.util.Map;
import java.util.Objects;
import java.util.function.Predicate;

/**
 * Information about a field in an ES index.
 */
public class EsField implements Writeable, SchemaField<EsField> {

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
        Map.entry("MissingEsField", MissingEsField::new),
        Map.entry("MultiTypeEsField", MultiTypeEsField::new),
        Map.entry("CompactMultiTypeEsField", CompactMultiTypeEsField::new),
        Map.entry("PotentiallyUnmappedKeywordEsField", PotentiallyUnmappedKeywordEsField::readField),
        Map.entry("SemanticChunksEsField", SemanticChunksEsField::readField),
        Map.entry("TextEsField", TextEsField::new),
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
     * Returns the simple name, but not the full field path. The latter requires knowing the path of the parent field.
     */
    public String getName() {
        return name;
    }

    /** As {@link #getName()}, for a reader that takes the field of any source. */
    @Override
    public String name() {
        return name;
    }

    /** As {@link #getDataType()}, for a reader that takes the field of any source. */
    @Override
    public DataType dataType() {
        return esDataType;
    }

    /** A document can lack any field of an index. */
    @Override
    public boolean nullable() {
        return true;
    }

    /** As {@link #getProperties()}, and empty where that is {@code null}. */
    @Override
    public Map<String, EsField> children() {
        return properties == null ? Map.of() : properties;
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
     * Returns list of properties for the nested and object fields, list of subfield if the field
     * was indexed in a few different ways or null otherwise
     */
    @Nullable
    public Map<String, EsField> getProperties() {
        return properties;
    }

    /**
     * Gives each field of a mapping that is a column, in the mapping's order: an object is no column and its fields are, as are
     * the other forms of a field indexed in more than one way. A field is named by the keys that lead to it, below
     * {@code parentName} when there is one, and a small number is widened. What is below a field is only walked into where
     * {@code descend} says so, and a field that is not walked into is given as it is.
     *
     * @param columns takes the name of what holds the field, which is {@code null} at the top, the field's full name, and the field
     */
    public static void forEachMappedField(
        @Nullable String parentName,
        Map<String, EsField> mapping,
        Predicate<EsField> descend,
        TriConsumer<String, String, EsField> columns
    ) {
        for (Map.Entry<String, EsField> entry : mapping.entrySet()) {
            EsField field = entry.getValue();
            if (field == null) {
                continue;
            }
            String name = parentName == null ? entry.getKey() : parentName + "." + entry.getKey();
            // The properties and not the children, which for the parent of nested objects are the fields of those objects
            Map<String, EsField> below = field.getProperties() == null ? Map.of() : field.getProperties();
            field = field.withWidenedSmallNumeric();
            boolean walkInto = descend.test(field);
            // A field that is not walked into is given whole, whatever its type
            if (walkInto == false || DataType.isPrimitive(field.getDataType())) {
                columns.apply(parentName, name, field);
            }
            if (walkInto) {
                forEachMappedField(name, below, descend, columns);
            }
        }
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

    /** The parent of an index's nested objects, which has the {@link DataType#NESTED} type. */
    @Override
    public boolean isCollection() {
        return getDataType() == DataType.NESTED;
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
