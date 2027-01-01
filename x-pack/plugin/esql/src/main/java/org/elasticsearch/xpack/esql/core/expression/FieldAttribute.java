/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.esql.core.expression;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.core.tree.NodeInfo;
import org.elasticsearch.xpack.esql.core.tree.NodeStringMapper;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.core.type.InvalidMappedRoleField;
import org.elasticsearch.xpack.esql.core.type.PotentiallyUnmappedKeywordEsField;
import org.elasticsearch.xpack.esql.core.type.TypeConflictedField;
import org.elasticsearch.xpack.esql.core.type.UnionTypeEsField;
import org.elasticsearch.xpack.esql.core.type.UnsupportedEsField;
import org.elasticsearch.xpack.esql.io.stream.PlanStreamInput;
import org.elasticsearch.xpack.esql.io.stream.PlanStreamOutput;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Consumer;

/**
 * Treat this as final - avoid creating new subclasses. This is used extensively throughout the codebase, making new subclasses risky.
 * Consider using a new {@link EsField} subclass if needed.
 * <p>
 * Attribute for an ES index field. May actually stand for a field with the same name across different indices (a union), e.g. when
 * index pattern were used in the query: {@code FROM logs-* | KEEP field}.
 * <p>
 * This class offers:
 * <ul>
 *  <li> name - the name of the attribute, but not necessarily of the field.
 *  <li> The raw EsField representing the field; for parent.child.grandchild this is just grandchild.
 *  <li> parentName - the full path to the immediate parent of the field, e.g. parent.child (without .grandchild)
 * </ul>
 * <p>
 * To adequately represent e.g. union types, the name of the attribute can be altered because we may have multiple synthetic field
 * attributes that really belong to the same underlying field. For instance, if a multi-typed field is used both as {@code field::string}
 * and {@code field::ip}, we'll generate 2 field attributes called {@code $$field$converted_to$keyword} and {@code $$field$converted_to$ip}
 * which still refer to the same underlying index field.
 */
public sealed class FieldAttribute extends TypedAttribute permits TimeSeriesMetadataAttribute, UnsupportedAttribute {

    /**
     * A field name, as found in the mapping. Includes the whole path from the root of the document.
     * Implemented as a wrapper around {@link String} to distinguish from the attribute name (which sometimes differs!) at compile time.
     */
    public record FieldName(String string) {};

    private static final EsField TIMESERIES_FIELD = new EsField(
        MetadataAttribute.TIMESERIES,
        DataType.KEYWORD,
        Map.of(),
        false,
        EsField.TimeSeriesFieldType.DIMENSION
    );

    public static EsField timeSeriesField() {
        return TIMESERIES_FIELD;
    }

    static final NamedWriteableRegistry.Entry ENTRY = new NamedWriteableRegistry.Entry(
        Attribute.class,
        "FieldAttribute",
        FieldAttribute::readFrom
    );

    // Only public for testing
    public static final TransportVersion ESQL_FIELD_ATTRIBUTE_DROP_TYPE = TransportVersion.fromName("esql_field_attribute_drop_type");
    public static final TransportVersion ESQL_TIMESERIES_METADATA_ATTRIBUTE = TransportVersion.fromName(
        "esql_timeseries_metadata_attribute"
    );

    /**
     * The name of an attribute under a parent is almost always {@code parentName + "." + leafName}. From this version on the
     * name of such an attribute is sent as just the leaf name, which is usually shared with many other attributes and with the
     * {@link EsField}, so it is cached. Sending the whole name repeated the parent's path for every attribute, which was close
     * to half of the serialized size of plans over deeply nested mappings.
     */
    // Only public for testing
    public static final TransportVersion ESQL_FIELD_ATTRIBUTE_NAME_WITHOUT_PARENT = TransportVersion.fromName(
        "esql_field_attribute_name_without_parent"
    );

    private final String parentName;
    private final EsField field;
    protected FieldName lazyFieldName;

    @Deprecated
    /**
     * For testing only
     */
    public FieldAttribute(Source source, String name, EsField field) {
        this(source, null, null, name, field, Nullability.TRUE, null, false);
    }

    public FieldAttribute(
        Source source,
        @Nullable String parentName,
        @Nullable String qualifier,
        String name,
        EsField field,
        boolean synthetic
    ) {
        this(source, parentName, qualifier, name, field, Nullability.TRUE, null, synthetic);
    }

    public FieldAttribute(Source source, @Nullable String parentName, @Nullable String qualifier, String name, EsField field) {
        this(source, parentName, qualifier, name, field, Nullability.TRUE, null, false);
    }

    public FieldAttribute(
        Source source,
        @Nullable String parentName,
        @Nullable String qualifier,
        String name,
        EsField field,
        Nullability nullability,
        @Nullable NameId id,
        boolean synthetic
    ) {
        super(source, qualifier, name, field.getDataType(), nullability, id, synthetic);
        this.parentName = parentName;
        this.field = field;
    }

    /**
     * Creates a {@link TimeSeriesMetadataAttribute} representing the {@link MetadataAttribute#TIMESERIES} field
     * with no excluded dimensions.
     */
    public static TimeSeriesMetadataAttribute timeSeriesAttribute(Source source) {
        return new TimeSeriesMetadataAttribute(source, Set.of());
    }

    private static FieldAttribute innerReadFrom(StreamInput in) throws IOException {
        Source source = Source.readFrom((PlanStreamInput) in);
        String parentName = ((PlanStreamInput) in).readOptionalCachedString();
        String qualifier = readQualifier((PlanStreamInput) in, in.getTransportVersion());
        String name = readName((PlanStreamInput) in, parentName);
        if (in.getTransportVersion().supports(ESQL_FIELD_ATTRIBUTE_DROP_TYPE) == false) {
            DataType.readFrom(in);
        }
        EsField field = EsField.readFrom(in);
        if (in.getTransportVersion().supports(ESQL_FIELD_ATTRIBUTE_DROP_TYPE) == false) {
            in.readOptionalString();
        }
        Nullability nullability = Nullability.readFrom(in);
        NameId nameId = NameId.readFrom((PlanStreamInput) in);
        boolean synthetic = in.readBoolean();

        // Attributes serialize their type name through NamedWriteable#getWriteableName()
        // (see StreamOutput#writeNamedWriteable), which is not transport-version-aware.
        // This differs from EsField, which has getWriteableName(TransportVersion).
        // Sending a dedicated TimeSeriesMetadataAttribute type tag would therefore break old readers
        // before they could reach the payload. Instead, newer versions carry the extra
        // metadata here and then normalize to TimeSeriesMetadataAttribute locally.
        if (MetadataAttribute.isTimeSeriesAttributeName(name)) {
            Set<String> withoutFields = Set.of();
            if (in.getTransportVersion().supports(ESQL_TIMESERIES_METADATA_ATTRIBUTE)) {
                boolean hasTimeSeriesMetadata = in.readBoolean();
                if (hasTimeSeriesMetadata) {
                    withoutFields = in.readCollectionAsSet(StreamInput::readString);
                }
            }
            return new TimeSeriesMetadataAttribute(
                source,
                parentName,
                qualifier,
                name,
                field,
                nullability,
                nameId,
                synthetic,
                withoutFields
            );
        }
        return new FieldAttribute(source, parentName, qualifier, name, field, nullability, nameId, synthetic);
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        if (((PlanStreamOutput) out).writeAttributeCacheHeader(this)) {
            Source.EMPTY.writeTo(out);
            ((PlanStreamOutput) out).writeOptionalCachedString(parentName);
            checkAndSerializeQualifier((PlanStreamOutput) out, out.getTransportVersion());
            writeName((PlanStreamOutput) out);
            if (out.getTransportVersion().supports(ESQL_FIELD_ATTRIBUTE_DROP_TYPE) == false) {
                dataType().writeTo(out);
            }
            if (field instanceof PotentiallyUnmappedKeywordEsField punk) {
                punk.writeTo(out, fieldName().string());
            } else {
                field.writeTo(out);
            }
            if (out.getTransportVersion().supports(ESQL_FIELD_ATTRIBUTE_DROP_TYPE) == false) {
                // We used to write the qualifier here, even though it was always null.
                out.writeOptionalString(null);
            }
            nullable().writeTo(out);
            id().writeTo(out);
            out.writeBoolean(synthetic());
            // Keep writing `_timeseries` as `FieldAttribute` and append the extra metadata only
            // when the recipient supports it; see the matching read-side note above.
            if (out.getTransportVersion().supports(ESQL_TIMESERIES_METADATA_ATTRIBUTE)
                && MetadataAttribute.isTimeSeriesAttributeName(name())) {
                if (this instanceof TimeSeriesMetadataAttribute timeSeriesMetadataAttribute) {
                    out.writeBoolean(true);
                    out.writeStringCollection(timeSeriesMetadataAttribute.excludedFields());
                } else {
                    out.writeBoolean(false);
                }
            }
        }
    }

    public static FieldAttribute readFrom(StreamInput in) throws IOException {
        return ((PlanStreamInput) in).readAttributeWithCache(FieldAttribute::innerReadFrom);
    }

    /**
     * Writes the name of this attribute. If it is {@code parentName + "." + leafName} then only the leaf name is sent, see
     * {@link #ESQL_FIELD_ATTRIBUTE_NAME_WITHOUT_PARENT}. Attributes without a parent are written exactly as before.
     * <p>
     *     A field that has subfields, like a {@code text} field with a {@code keyword} subfield, still sends its whole name.
     *     That name is the parent name of the attributes for its subfields, so sending it through the string cache means it
     *     is written once and both sides keep a single copy of it.
     * </p>
     */
    private void writeName(PlanStreamOutput out) throws IOException {
        String name = name();
        if (parentName == null || out.getTransportVersion().supports(ESQL_FIELD_ATTRIBUTE_NAME_WITHOUT_PARENT) == false) {
            out.writeCachedString(name);
            return;
        }
        int leafStart = parentName.length() + 1;
        boolean underParent = field.getProperties().isEmpty()
            && name.length() > leafStart
            && name.charAt(leafStart - 1) == '.'
            && name.startsWith(parentName);
        out.writeBoolean(underParent);
        if (underParent == false) {
            out.writeCachedString(name);
            return;
        }
        // The leaf name is usually the name of the field, so prefer that instance to building a new string for every attribute.
        String fieldName = field.getName();
        boolean leafIsFieldName = name.length() == leafStart + fieldName.length() && name.endsWith(fieldName);
        out.writeCachedString(leafIsFieldName ? fieldName : name.substring(leafStart));
    }

    private static String readName(PlanStreamInput in, @Nullable String parentName) throws IOException {
        if (parentName == null || in.getTransportVersion().supports(ESQL_FIELD_ATTRIBUTE_NAME_WITHOUT_PARENT) == false) {
            return in.readCachedString();
        }
        boolean underParent = in.readBoolean();
        String name = in.readCachedString();
        return underParent ? parentName + "." + name : name;
    }

    @Override
    public String getWriteableName() {
        return ENTRY.name;
    }

    @Override
    protected NodeInfo<? extends Expression> info() {
        return NodeInfo.create(this, FieldAttribute::new, parentName, qualifier(), name(), field, nullable(), id(), synthetic());
    }

    public String parentName() {
        return parentName;
    }

    /**
     * Gives the attribute of each field of a mapping that is a column, as {@link EsField#forEachMappedField} walks it.
     */
    public static void forEachMappedField(
        Source source,
        @Nullable String parentName,
        Map<String, EsField> mapping,
        Consumer<FieldAttribute> columns
    ) {
        EsField.forEachMappedField(
            parentName,
            mapping,
            field -> true,
            (parent, name, field) -> columns.accept(ofMappedField(source, parent, name, field, false))
        );
    }

    /**
     * The attribute of a field as an index maps it. A field of an unsupported type, and a field whose role differs across indices,
     * are unsupported attributes that say why, so that a query that uses one fails with that message.
     */
    public static FieldAttribute ofMappedField(Source source, @Nullable String parentName, String name, EsField field, boolean synthetic) {
        if (field instanceof UnsupportedEsField uef) {
            return UnsupportedAttribute.ofUnsupportedType(source, name, uef);
        }
        if (field instanceof InvalidMappedRoleField role) {
            // Convert the role conflict directly to an UnsupportedAttribute with a meaningful message.
            // The original types don't matter. We pass a custom error message, anyway, which will fail the query in the verifier.
            var carrier = new UnsupportedEsField(role.getName(), List.of(), null, role.getProperties());
            return new UnsupportedAttribute(source, name, carrier, role.errorMessage());
        }
        return new FieldAttribute(source, parentName, null, name, field, synthetic);
    }

    /**
     * The full name of the field in the index, including all parent fields. E.g. {@code parent.subfield.this_field}.
     */
    public FieldName fieldName() {
        FieldName fieldName = lazyFieldName;
        if (fieldName == null) {
            // Before 8.15, the field name was the same as the attribute's name.
            // On later versions, the attribute can be renamed when creating synthetic attributes.
            // Because until 8.15, we couldn't set `synthetic` to true due to a bug, in that version such FieldAttributes are marked by
            // their
            // name starting with `$$`.
            if ((synthetic() || name().startsWith(SYNTHETIC_ATTRIBUTE_NAME_PREFIX)) == false) {
                fieldName = new FieldName(name());
            } else {
                fieldName = new FieldName(Strings.hasText(parentName) ? parentName + "." + field.getName() : field.getName());
            }
            lazyFieldName = fieldName;
        }
        return fieldName;
    }

    public boolean hasTypeConflicts() {
        return field instanceof TypeConflictedField;
    }

    /**
     * A field with a type ES|QL doesn't support in some indices is also {@code null} in every row where nothing casts it.
     */
    @Override
    public boolean isAlwaysNull() {
        return super.isAlwaysNull() || field instanceof TypeConflictedField tcf && tcf.hasUnsupportedType();
    }

    /**
     * If the underlying field is a {@link TypeConflictedField} (ambiguous type across indices),
     * converts this attribute into an {@link UnsupportedAttribute} with a descriptive error message
     * so the analyzer can surface a clear user-facing error.
     */
    public Attribute flagTypeConflicts() {
        if (field instanceof TypeConflictedField tcf) {
            // A field that has an unsupported type is unsupported, with the default message, as it is when every index is unsupported.
            // Its other types are no suggestion of a cast: the field can only be cast to the types it converts to.
            // Otherwise the field has conflicting types across indices — build a user-facing error message.
            String unresolvedMessage = tcf.hasUnsupportedType()
                ? null
                : "Cannot use field [" + name() + "] due to ambiguities being " + tcf.errorMessage();
            List<String> types = tcf.originalTypes();
            // Preserve the original NameId so downstream attribute-resolution stays consistent.
            // A field with an unsupported type is null in every row, like one that is unsupported in every index.
            return new UnsupportedAttribute(
                source(),
                null,
                name(),
                new UnsupportedEsField(tcf.getName(), types),
                unresolvedMessage,
                id(),
                tcf.hasUnsupportedType()
            );
        }
        return this;
    }

    /**
     * The name of the attribute. Can deviate from the field name e.g. in case of union types. For the physical field name, use
     * {@link FieldAttribute#fieldName()}.
     */
    @Override
    public String name() {
        return super.name();
    }

    public EsField.Exact getExactInfo() {
        return field.getExactInfo();
    }

    public FieldAttribute exactAttribute() {
        EsField exactField = field.getExactField();
        if (exactField.equals(field) == false) {
            return innerField(exactField);
        }
        return this;
    }

    private FieldAttribute innerField(EsField type) {
        return new FieldAttribute(
            source(),
            fieldName().string,
            qualifier(),
            name() + "." + type.getName(),
            type,
            nullable(),
            id(),
            synthetic()
        );
    }

    @Override
    protected Attribute clone(
        Source source,
        String qualifier,
        String name,
        DataType type,
        Nullability nullability,
        NameId id,
        boolean synthetic
    ) {
        // Ignore `type`, this must be the same as the field's type.
        return new FieldAttribute(source, parentName, qualifier, name, field, nullability, id, synthetic);
    }

    @Override
    public Attribute withDataType(DataType type) {
        throw new UnsupportedOperationException("FieldAttribute obtains its type from the contained EsField.");
    }

    @Override
    protected int innerHashCode(boolean ignoreIds) {
        return Objects.hash(super.innerHashCode(ignoreIds), parentName, field);
    }

    public FieldAttribute withField(EsField field) {
        return new FieldAttribute(source(), parentName(), qualifier(), name(), field, nullable(), id(), synthetic());
    }

    @Override
    protected boolean innerEquals(Object o, boolean ignoreIds) {
        var other = (FieldAttribute) o;
        return super.innerEquals(other, ignoreIds) && Objects.equals(parentName, other.parentName) && Objects.equals(field, other.field);
    }

    @Override
    protected String label() {
        return "f";
    }

    @Override
    public boolean isDimension() {
        return field.getTimeSeriesFieldType() == EsField.TimeSeriesFieldType.DIMENSION;
    }

    @Override
    public boolean isMetric() {
        return field.getTimeSeriesFieldType() == EsField.TimeSeriesFieldType.METRIC;
    }

    /** The mapped parent of nested objects, also where a node does not know the nested type yet, see {@link EsField#isCollection}. */
    @Override
    public boolean isCollection() {
        return field.isCollection();
    }

    public EsField field() {
        return field;
    }

    /**
     * Renders the FieldAttribute as {@code [<qual>.]<name>{f[(SubclassName)][$]}#id}. Identifier
     * mentions route through the supplied {@link NodeStringMapper}; in LIMITED mode the EsField
     * subclass marker is suppressed to keep the rendering compact.
     */
    @Override
    public void nodeString(StringBuilder sb, NodeStringFormat format, NodeStringMapper mapper) {
        if (qualifier() != null) {
            sb.append(mapper.column(qualifier())).append('.');
        }
        sb.append(mapper.column(name())).append('{').append(label());
        if (format != NodeStringFormat.LIMITED && field.getNodeStringName().isEmpty() == false) {
            sb.append('(').append(field.getNodeStringName()).append(')');
        }
        if (synthetic()) {
            sb.append('$');
        }
        sb.append("}#").append(id());
    }

    public boolean isPotentiallyUnmapped() {
        return field() instanceof PotentiallyUnmappedKeywordEsField
            || field() instanceof UnionTypeEsField utf && utf.getUnmappedConversionExpression() != null;
    }
}
