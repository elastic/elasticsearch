/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.physical;

import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.mapper.MappedFieldType;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.AttributeSet;
import org.elasticsearch.xpack.esql.core.tree.NodeInfo;
import org.elasticsearch.xpack.esql.core.tree.NodeStringMapper;
import org.elasticsearch.xpack.esql.core.tree.NodeUtils;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.io.stream.PlanStreamInput;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Set;

public class FieldExtractExec extends UnaryExec implements EstimatesRowSize {
    public static final NamedWriteableRegistry.Entry ENTRY = new NamedWriteableRegistry.Entry(
        PhysicalPlan.class,
        "FieldExtractExec",
        FieldExtractExec::new
    );

    protected final List<Attribute> attributesToExtract;
    protected final @Nullable Attribute sourceAttribute;
    protected final boolean explicitSourceAttribute;

    /**
     * The default for {@link #fieldExtractPreference} if the plan doesn't require
     * a preference.
     */
    protected final MappedFieldType.FieldExtractPreference defaultPreference;

    /**
     * Attributes that may be extracted as doc values even if that makes them
     * less accurate. This is mostly used for geo fields which lose a lot of
     * precision in their doc values, but in some cases doc values provides
     * <strong>enough</strong> precision to do the job.
     * <p>
     * This is never serialized between nodes and only used locally.
     * </p>
     */
    protected final Set<Attribute> docValuesAttributes;

    /**
     * Attributes of a shape whose extent can be extracted directly from the doc-values encoded geometry.
     * <p>
     * This is never serialized between nodes and only used locally.
     * </p>
     */
    protected final Set<Attribute> boundsAttributes;

    /**
     * Attributes of a shape whose centroid can be extracted directly from the doc-values encoded geometry.
     * <p>
     * This is never serialized between nodes and only used locally.
     * </p>
     */
    protected final Set<Attribute> centroidAttributes;

    private volatile List<Attribute> lazyOutput;

    public FieldExtractExec(
        Source source,
        PhysicalPlan child,
        List<Attribute> attributesToExtract,
        MappedFieldType.FieldExtractPreference defaultPreference
    ) {
        this(
            source,
            child,
            attributesToExtract,
            extractSourceAttributesFrom(child),
            false,
            defaultPreference,
            Set.of(),
            Set.of(),
            Set.of()
        );
    }

    public FieldExtractExec(
        Source source,
        PhysicalPlan child,
        List<Attribute> attributesToExtract,
        @Nullable Attribute sourceAttribute,
        MappedFieldType.FieldExtractPreference defaultPreference
    ) {
        this(source, child, attributesToExtract, sourceAttribute, true, defaultPreference, Set.of(), Set.of(), Set.of());
    }

    protected FieldExtractExec(
        Source source,
        PhysicalPlan child,
        List<Attribute> attributesToExtract,
        @Nullable Attribute sourceAttribute,
        boolean explicitSourceAttribute,
        MappedFieldType.FieldExtractPreference defaultPreference,
        Set<Attribute> docValuesAttributes,
        Set<Attribute> boundsAttributes,
        Set<Attribute> centroidAttributes
    ) {
        super(source, child);
        this.attributesToExtract = attributesToExtract;
        this.sourceAttribute = sourceAttribute;
        this.explicitSourceAttribute = explicitSourceAttribute;
        this.docValuesAttributes = docValuesAttributes;
        this.boundsAttributes = boundsAttributes;
        this.centroidAttributes = centroidAttributes;
        this.defaultPreference = defaultPreference;
    }

    private FieldExtractExec(StreamInput in) throws IOException {
        this(
            Source.readFrom((PlanStreamInput) in),
            in.readNamedWriteable(PhysicalPlan.class),
            in.readNamedWriteableCollectionAsList(Attribute.class),
            MappedFieldType.FieldExtractPreference.NONE
        );
        // defaultPreference and explicit sourceAttribute are only used on the data node and never serialized.
        // docValueAttributes, fieldFunctionAttributes and boundsAttributes are only used on the data node and never serialized.
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        if (Objects.equals(sourceAttribute, extractSourceAttributesFrom(child())) == false) {
            throw new UnsupportedOperationException("FieldExtractExec with an explicit sourceAttribute is local-only and not serialized");
        }
        Source.EMPTY.writeTo(out);
        out.writeNamedWriteable(child());
        out.writeNamedWriteableCollection(attributesToExtract());
        // defaultPreference and explicit sourceAttribute are only used on the data node and never serialized.
        // docValueAttributes, fieldFunctionAttributes and boundsAttributes are only used on the data node and never serialized.
    }

    @Override
    public String getWriteableName() {
        return ENTRY.name;
    }

    public static @Nullable Attribute extractSourceAttributesFrom(PhysicalPlan plan) {
        for (Attribute attribute : plan.outputSet()) {
            if (EsQueryExec.isDocAttribute(attribute)) {
                return attribute;
            }
        }
        return null;
    }

    @Override
    protected AttributeSet computeReferences() {
        return sourceAttribute != null ? AttributeSet.of(sourceAttribute) : AttributeSet.EMPTY;
    }

    @Override
    protected NodeInfo<? extends FieldExtractExec> info() {
        return NodeInfo.create(
            this,
            (src, child, attrs, srcAttr, pref) -> new FieldExtractExec(
                src,
                child,
                attrs,
                srcAttr,
                explicitSourceAttribute,
                pref,
                docValuesAttributes,
                boundsAttributes,
                centroidAttributes
            ),
            child(),
            attributesToExtract,
            sourceAttribute,
            defaultPreference
        );
    }

    @Override
    public UnaryExec replaceChild(PhysicalPlan newChild) {
        Attribute newSourceAttribute = explicitSourceAttribute ? sourceAttribute : extractSourceAttributesFrom(newChild);
        return new FieldExtractExec(
            source(),
            newChild,
            attributesToExtract,
            newSourceAttribute,
            explicitSourceAttribute,
            defaultPreference,
            docValuesAttributes,
            boundsAttributes,
            centroidAttributes
        );
    }

    public FieldExtractExec withDocValuesAttributes(Set<Attribute> docValuesAttributes) {
        return new FieldExtractExec(
            source(),
            child(),
            attributesToExtract,
            sourceAttribute,
            explicitSourceAttribute,
            defaultPreference,
            docValuesAttributes,
            boundsAttributes,
            centroidAttributes
        );
    }

    public FieldExtractExec withBoundsAttributes(Set<Attribute> boundsAttributes) {
        return new FieldExtractExec(
            source(),
            child(),
            attributesToExtract,
            sourceAttribute,
            explicitSourceAttribute,
            defaultPreference,
            docValuesAttributes,
            boundsAttributes,
            centroidAttributes
        );
    }

    public FieldExtractExec withCentroidAttributes(Set<Attribute> centroidAttributes) {
        return new FieldExtractExec(
            source(),
            child(),
            attributesToExtract,
            sourceAttribute,
            explicitSourceAttribute,
            defaultPreference,
            docValuesAttributes,
            boundsAttributes,
            centroidAttributes
        );
    }

    public FieldExtractExec withAttributesToExtract(List<Attribute> attributesToExtract) {
        return new FieldExtractExec(
            source(),
            child(),
            attributesToExtract,
            sourceAttribute,
            explicitSourceAttribute,
            defaultPreference,
            docValuesAttributes,
            boundsAttributes,
            centroidAttributes
        );
    }

    public List<Attribute> attributesToExtract() {
        return attributesToExtract;
    }

    public @Nullable Attribute sourceAttribute() {
        return sourceAttribute;
    }

    public Set<Attribute> docValuesAttributes() {
        return docValuesAttributes;
    }

    public Set<Attribute> boundsAttributes() {
        return boundsAttributes;
    }

    public Set<Attribute> centroidAttributes() {
        return centroidAttributes;
    }

    @Override
    public List<Attribute> output() {
        List<Attribute> output = lazyOutput;
        if (output == null) {
            // Fill a local and publish it once: this field is shared by every thread that holds the plan.
            List<Attribute> childOutput = child().output();
            output = new ArrayList<>(childOutput.size() + attributesToExtract.size());
            output.addAll(childOutput);
            output.addAll(attributesToExtract);
            lazyOutput = output;
        }

        return output;
    }

    @Override
    public PhysicalPlan estimateRowSize(State state) {
        state.add(sourceAttribute, attributesToExtract);
        return this;
    }

    @Override
    public int hashCode() {
        return Objects.hash(attributesToExtract, sourceAttribute, docValuesAttributes, boundsAttributes, centroidAttributes, child());
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }

        if (obj == null || getClass() != obj.getClass()) {
            return false;
        }

        FieldExtractExec other = (FieldExtractExec) obj;
        return Objects.equals(attributesToExtract, other.attributesToExtract)
            && Objects.equals(sourceAttribute, other.sourceAttribute)
            && Objects.equals(docValuesAttributes, other.docValuesAttributes)
            && Objects.equals(boundsAttributes, other.boundsAttributes)
            && Objects.equals(centroidAttributes, other.centroidAttributes)
            && Objects.equals(child(), other.child());
    }

    @Override
    public void nodeString(StringBuilder sb, NodeStringFormat format, NodeStringMapper mapper) {
        sb.append(nodeName());
        sb.append("[");
        NodeUtils.toString(sb, attributesToExtract, format, mapper);
        // Route the doc-values / bounds / centroid attribute sets through the mapper too — a raw
        // append would call Attribute.toString (identity) and leak the field names under anonymization.
        sb.append("<");
        NodeUtils.toString(sb, docValuesAttributes, format, mapper);
        sb.append(",");
        NodeUtils.toString(sb, boundsAttributes, format, mapper);
        sb.append(",");
        NodeUtils.toString(sb, centroidAttributes, format, mapper);
        sb.append(">,");
        NodeUtils.toString(sb, sourceAttribute, format, mapper);
        sb.append("]");
    }

    public MappedFieldType.FieldExtractPreference fieldExtractPreference(Attribute attr) {
        boolean hasCentroid = centroidAttributes.contains(attr);
        boolean hasBounds = boundsAttributes.contains(attr);
        if (hasCentroid && hasBounds) {
            return MappedFieldType.FieldExtractPreference.EXTRACT_SPATIAL_BOUNDS_AND_CENTROID;
        }
        if (hasCentroid) {
            return MappedFieldType.FieldExtractPreference.EXTRACT_SPATIAL_CENTROID;
        }
        if (hasBounds) {
            return MappedFieldType.FieldExtractPreference.EXTRACT_SPATIAL_BOUNDS;
        }
        if (docValuesAttributes.contains(attr)) {
            return MappedFieldType.FieldExtractPreference.DOC_VALUES;
        }
        return defaultPreference;
    }
}
