/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.esql.plan.logical;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.SliceSelection;
import org.elasticsearch.transport.RemoteClusterAware;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.tree.NodeInfo;
import org.elasticsearch.xpack.esql.core.tree.NodeStringMapper;
import org.elasticsearch.xpack.esql.core.tree.NodeUtils;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.index.IndexProperties;
import org.elasticsearch.xpack.esql.io.stream.PlanStreamInput;
import org.elasticsearch.xpack.esql.plan.PrunableSource;
import org.elasticsearch.xpack.esql.plan.PruningConditions;

import java.io.IOException;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Source representing an Elasticsearch index.
 * <p>
 * In {@code FROM idx | ...} this corresponds to the {@code FROM}.
 */
public class EsRelation extends LeafPlan implements ClassifiedAs.Index, PrunableSource {

    private static final TransportVersion SPLIT_INDICES = TransportVersion.fromName("esql_es_relation_add_split_indices");
    public static final TransportVersion SLICES = TransportVersion.fromName("esql_es_relation_slices");

    public static final NamedWriteableRegistry.Entry ENTRY = new NamedWriteableRegistry.Entry(
        LogicalPlan.class,
        "EsRelation",
        EsRelation::readFrom
    );

    private final String indexPattern;
    private final IndexMode indexMode;
    private final Map<String, List<String>> originalIndices; // keyed by cluster alias
    private final Map<String, List<String>> concreteIndices; // keyed by cluster alias
    /**
     * Per-index properties keyed by concrete index name, sourced from {@code _field_caps} during
     * index resolution. Consumers must treat a missing entry (or a zero
     * {@link IndexProperties#numberOfShards()} value) as "unknown". The shard count is not yet
     * consumed by the planner — it is plumbed here as planning-time metadata for future use
     * (e.g. parallelism / cost estimation).
     */
    private final Map<String, IndexProperties> indexProperties; // keyed by concrete index name
    private final List<Attribute> attrs;
    /**
     * The slices this relation reads, recorded by {@code SelectSlicesFromFilter} from a filter that stays in the plan.
     */
    private final SliceSelection slices;
    private final PruningConditions pruningConditions;

    public EsRelation(
        Source source,
        String indexPattern,
        IndexMode indexMode,
        Map<String, List<String>> originalIndices,
        Map<String, List<String>> concreteIndices,
        Map<String, IndexProperties> indexProperties,
        List<Attribute> attributes
    ) {
        this(
            source,
            indexPattern,
            indexMode,
            originalIndices,
            concreteIndices,
            indexProperties,
            attributes,
            SliceSelection.UNSPECIFIED,
            PruningConditions.EMPTY
        );
    }

    public EsRelation(
        Source source,
        String indexPattern,
        IndexMode indexMode,
        Map<String, List<String>> originalIndices,
        Map<String, List<String>> concreteIndices,
        Map<String, IndexProperties> indexProperties,
        List<Attribute> attributes,
        SliceSelection slices
    ) {
        this(
            source,
            indexPattern,
            indexMode,
            originalIndices,
            concreteIndices,
            indexProperties,
            attributes,
            slices,
            PruningConditions.EMPTY
        );
    }

    public EsRelation(
        Source source,
        String indexPattern,
        IndexMode indexMode,
        Map<String, List<String>> originalIndices,
        Map<String, List<String>> concreteIndices,
        Map<String, IndexProperties> indexProperties,
        List<Attribute> attributes,
        SliceSelection slices,
        PruningConditions pruningConditions
    ) {
        super(source);
        this.slices = Objects.requireNonNull(slices);
        this.pruningConditions = Objects.requireNonNull(pruningConditions);
        this.indexPattern = indexPattern;
        this.indexMode = indexMode;
        this.originalIndices = originalIndices;
        this.concreteIndices = concreteIndices;
        this.indexProperties = indexProperties;
        this.attrs = attributes;
    }

    private static EsRelation readFrom(StreamInput in) throws IOException {
        Source source = Source.readFrom((PlanStreamInput) in);
        String indexPattern = in.readString();
        Map<String, List<String>> originalIndices;
        Map<String, List<String>> concreteIndices;
        if (in.getTransportVersion().supports(SPLIT_INDICES)) {
            originalIndices = in.readMapOfLists(StreamInput::readString);
            concreteIndices = in.readMapOfLists(StreamInput::readString);
        } else {
            originalIndices = Map.of();
            concreteIndices = Map.of();
        }
        Map<String, IndexProperties> indexProperties = in.readMap(IndexProperties::new);
        List<Attribute> attributes = in.readNamedWriteableCollectionAsList(Attribute.class);
        IndexMode indexMode = IndexMode.fromString(in.readString());
        SliceSelection slices = in.getTransportVersion().supports(SLICES)
            ? SliceSelection.fromSearchSlice(in.readOptionalString())
            : SliceSelection.UNSPECIFIED;
        PruningConditions pruningConditions = in.getTransportVersion().supports(ESQL_SOURCE_PRUNING_CONDITIONS)
            ? PruningConditions.readFrom(in)
            : PruningConditions.EMPTY;
        return new EsRelation(
            source,
            indexPattern,
            indexMode,
            originalIndices,
            concreteIndices,
            indexProperties,
            attributes,
            slices,
            pruningConditions
        );
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        Source.EMPTY.writeTo(out);
        out.writeString(indexPattern);
        if (out.getTransportVersion().supports(SPLIT_INDICES)) {
            out.writeMap(originalIndices, StreamOutput::writeStringCollection);
            out.writeMap(concreteIndices, StreamOutput::writeStringCollection);
        }
        out.writeMap(indexProperties, StreamOutput::writeWriteable);
        out.writeNamedWriteableCollection(attrs);
        out.writeString(indexMode.getName());
        if (out.getTransportVersion().supports(SLICES)) {
            // A node that cannot read the slices reads every slice, which is safe: the filter they come from is in the plan.
            out.writeOptionalString(slices.toSearchSlice());
        }
        if (out.getTransportVersion().supports(ESQL_SOURCE_PRUNING_CONDITIONS)) {
            pruningConditions.writeTo(out);
        }
    }

    @Override
    public String getWriteableName() {
        return ENTRY.name;
    }

    @Override
    protected NodeInfo<EsRelation> info() {
        return NodeInfo.create(
            this,
            EsRelation::new,
            indexPattern,
            indexMode,
            originalIndices,
            concreteIndices,
            indexProperties,
            attrs,
            slices,
            pruningConditions
        );
    }

    public String indexPattern() {
        return indexPattern;
    }

    public IndexMode indexMode() {
        return indexMode;
    }

    /**
     * The {@code index.mode} of every index this relation reads. Unlike {@link #indexMode()}, which is the mode the query asked
     * for, these come from the indices themselves.
     */
    public Set<IndexMode> resolvedIndexModes() {
        Set<IndexMode> indexModes = EnumSet.noneOf(IndexMode.class);
        for (IndexProperties properties : indexProperties.values()) {
            indexModes.add(properties.indexMode());
        }
        return indexModes;
    }

    public Map<String, List<String>> originalIndices() {
        return originalIndices;
    }

    public Map<String, List<String>> concreteIndices() {
        return concreteIndices;
    }

    /**
     * Whether this relation resolves to any index on a remote cluster or a linked project.
     */
    public boolean hasRemoteIndices() {
        return switch (concreteIndices.size()) {
            case 0 -> false;
            case 1 -> concreteIndices.containsKey(RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY) == false;
            default -> true;
        };
    }

    public Map<String, IndexProperties> indexProperties() {
        return indexProperties;
    }

    public SliceSelection slices() {
        return slices;
    }

    @Override
    public PruningConditions pruningConditionsHolder() {
        return pruningConditions;
    }

    @Override
    public List<Attribute> output() {
        return attrs;
    }

    public Set<String> concreteQualifiedIndices() {
        return indexProperties.keySet();
    }

    @Override
    public boolean expressionsResolved() {
        // For unresolved expressions to exist in EsRelation is fine, as long as they are not used in later operations
        // This allows for them to be converted to null@unsupported fields in final output, an important feature of ES|QL
        return true;
    }

    @Override
    public int hashCode() {
        return Objects.hash(indexPattern, indexMode, originalIndices, concreteIndices, indexProperties, attrs, slices, pruningConditions);
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }

        if (obj == null || getClass() != obj.getClass()) {
            return false;
        }

        EsRelation other = (EsRelation) obj;
        return Objects.equals(indexPattern, other.indexPattern)
            && Objects.equals(indexMode, other.indexMode)
            && Objects.equals(originalIndices, other.originalIndices)
            && Objects.equals(concreteIndices, other.concreteIndices)
            && Objects.equals(indexProperties, other.indexProperties)
            && Objects.equals(attrs, other.attrs)
            && Objects.equals(slices, other.slices)
            && Objects.equals(pruningConditions, other.pruningConditions);
    }

    @Override
    public void nodeString(StringBuilder sb, NodeStringFormat format, NodeStringMapper mapper) {
        sb.append(nodeName()).append('[').append(mapper.index(indexPattern)).append(']');
        if (indexMode != IndexMode.STANDARD) {
            sb.append('[').append(indexMode.name()).append(']');
        }
        if (slices.isRestricted()) {
            sb.append("[slice=").append(slices.toSearchSlice()).append(']');
        }
        if (pruningConditions.isEmpty() == false) {
            sb.append("[pruning=").append(mapper.opaque(pruningConditions.toString())).append(']');
        }
        // The concrete indices a pattern resolved to, each routed through the index mapper. Rendered
        // in both modes — useful when debugging from a failure log. NOTE: this is NEW under the
        // identity mapper (previously anon-only), so for the cases below EXPLAIN gains a suffix it did
        // not have before. Shown only when resolution actually changed the pattern (see
        // resolvedIndicesAddInfo) — an explicit "FROM a,b" that resolves to exactly itself adds only
        // redundant noise, so it is suppressed.
        if (resolvedIndicesAddInfo()) {
            sb.append('[');
            boolean first = true;
            for (var e : indexProperties.entrySet()) {
                if (first == false) {
                    sb.append(", ");
                }
                first = false;
                sb.append(mapper.index(e.getKey())).append('=').append(e.getValue().indexMode().name());
            }
            sb.append(']');
        }
        NodeUtils.toString(sb, attrs, format, mapper);
    }

    /**
     * Whether the resolved concrete indices add information beyond the index pattern itself — i.e.
     * resolution expanded or changed the index NAMES (a wildcard / alias resolving to different
     * concrete indices). An explicit {@code FROM a,b} that resolves to exactly {@code {a, b}} echoes
     * the pattern and is suppressed; the relation's {@code indexMode} is already rendered separately,
     * so a mode difference alone (with the names unchanged) is not on its own informative here.
     */
    private boolean resolvedIndicesAddInfo() {
        if (indexProperties == null || indexProperties.isEmpty()) {
            return false;
        }
        Set<String> patternParts = new HashSet<>();
        for (String part : indexPattern.split(",")) {
            patternParts.add(part.trim());
        }
        return patternParts.equals(indexProperties.keySet()) == false;
    }

    private EsRelation copy(List<Attribute> newAttributes, SliceSelection newSlices, IndexMode newMode, PruningConditions newPruning) {
        return new EsRelation(
            source(),
            indexPattern,
            newMode,
            originalIndices,
            concreteIndices,
            indexProperties,
            newAttributes,
            newSlices,
            newPruning
        );
    }

    public EsRelation withAttributes(List<Attribute> newAttributes) {
        return copy(newAttributes, slices, indexMode, pruningConditions);
    }

    public EsRelation withAdditionalAttributes(List<? extends Attribute> additionalAttributes) {
        if (additionalAttributes.isEmpty()) {
            return this;
        }
        List<Attribute> newAttrs = new ArrayList<>(attrs.size() + additionalAttributes.size());
        newAttrs.addAll(attrs);
        newAttrs.addAll(additionalAttributes);
        return withAttributes(newAttrs);
    }

    public EsRelation withAdditionalAttribute(Attribute additionalAttribute) {
        return withAdditionalAttributes(List.of(additionalAttribute));
    }

    public EsRelation withSlices(SliceSelection newSlices) {
        return copy(attrs, newSlices, indexMode, pruningConditions);
    }

    public EsRelation withIndexMode(IndexMode indexMode) {
        return copy(attrs, slices, indexMode, pruningConditions);
    }

    @Override
    public EsRelation withPruningConditions(List<Expression> conditions) {
        PruningConditions next = pruningConditions.append(conditions);
        return next == pruningConditions ? this : copy(attrs, slices, indexMode, next);
    }
}
