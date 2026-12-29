/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.inference.metadata;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.inference.StatusHeuristic;
import org.elasticsearch.inference.completion.Reasoning.ReasoningEffort;
import org.elasticsearch.xcontent.ConstructingObjectParser;
import org.elasticsearch.xcontent.ParseField;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xcontent.ToXContentObject;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentParser;

import java.io.IOException;
import java.time.LocalDate;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.stream.Stream;

/**
 * Endpoint metadata contains descriptive information for an inference endpoint. This information allows an upstream service to communicate
 * the features a particular model supports and other properties to help clients of the Inference API determine which model to use for
 * defaults in different scenarios.
 * <p>
 * The Elastic Inference Service populates these fields so that Kibana and semantic text fields determine the correct defaults.
 *
 * @param modelIdentity        identifies the model behind the endpoint (creator, family, tier, version).
 * @param heuristics           contains information so clients of the Inference API can determine which models should be used as defaults
 *                             and presented to users in different scenarios.
 * @param internal             contains information that is only used within Elasticsearch. The internal information helps the Inference
 *                             API know when it needs to update the preconfigured endpoints by tracking the upstream fingerprint and an
 *                             internal version.
 * @param display              contains information for how to display the endpoint in user interfaces (descriptive name, etc).
 * @param regions              the availability regions for this endpoint.
 * @param deniedByRegionPolicy {@code true} when the caller's region policy prohibits access to this endpoint.
 * @param capabilities         model capability metadata (supported reasoning effort levels, context window, template policy) surfaced
 *                             for Kibana and other consumers. Omitted when {@link Capabilities#isEmpty()} is {@code true}.
 */
public record EndpointMetadata(
    ModelIdentity modelIdentity,
    Heuristics heuristics,
    Internal internal,
    Display display,
    List<EndpointRegion> regions,
    boolean deniedByRegionPolicy,
    Capabilities capabilities
) implements ToXContentObject, Writeable {

    public static final TransportVersion INFERENCE_ENDPOINT_METADATA_FIELDS_ADDED = TransportVersion.fromName(
        "inference_endpoint_metadata_fields_added"
    );
    public static final TransportVersion REGIONS_ADDED = TransportVersion.fromName("inference_endpoint_metadata_regions_added");
    public static final TransportVersion CAPABILITIES_ADDED = TransportVersion.fromName("inference_endpoint_metadata_capabilities_added");
    /**
     * Shares the transport version of the chat completion {@code template} request field: both shipped in the same change.
     */
    public static final TransportVersion CAPABILITIES_TEMPLATES_ADDED = TransportVersion.fromName(
        "inference_api_chat_completion_template_added"
    );
    public static final TransportVersion CAPABILITIES_RERANK_ADDED = TransportVersion.fromName(
        "inference_endpoint_metadata_capabilities_rerank_added"
    );
    public static final EndpointMetadata EMPTY_INSTANCE = new EndpointMetadata(
        ModelIdentity.EMPTY_INSTANCE,
        Heuristics.EMPTY_INSTANCE,
        Internal.EMPTY_INSTANCE,
        Display.EMPTY_INSTANCE,
        List.of(),
        false,
        Capabilities.EMPTY_INSTANCE
    );
    public static final String METADATA_FIELD_NAME = "metadata";
    public static final String HEURISTICS_FIELD_NAME = "heuristics";
    public static final String INTERNAL_FIELD_NAME = "internal";
    public static final String DISPLAY_FIELD_NAME = "display";
    public static final String MODEL_IDENTITY_FIELD_NAME = "model_identity";
    public static final String REGIONS_FIELD_NAME = "regions";
    public static final String DENIED_BY_REGION_POLICY_FIELD_NAME = "denied_by_region_policy";
    public static final String CAPABILITIES_FIELD_NAME = "capabilities";

    private static final String INCLUDE_INTERNAL_FIELDS_PARAM_NAME = "include_internal_fields";

    @SuppressWarnings("unchecked")
    private static final ConstructingObjectParser<EndpointMetadata, Void> PARSER = new ConstructingObjectParser<>(
        "endpoint_metadata_fields",
        true,
        args -> new EndpointMetadata(
            args[0] == null ? ModelIdentity.EMPTY_INSTANCE : (ModelIdentity) args[0],
            args[1] == null ? Heuristics.EMPTY_INSTANCE : (Heuristics) args[1],
            args[2] == null ? Internal.EMPTY_INSTANCE : (Internal) args[2],
            args[3] == null ? Display.EMPTY_INSTANCE : (Display) args[3],
            args[4] == null ? List.of() : (List<EndpointRegion>) args[4],
            args[5] == null ? false : (Boolean) args[5],
            args[6] == null ? Capabilities.EMPTY_INSTANCE : (Capabilities) args[6]
        )
    );

    static {
        PARSER.declareObject(
            ConstructingObjectParser.optionalConstructorArg(),
            (p, c) -> ModelIdentity.parse(p),
            new ParseField(MODEL_IDENTITY_FIELD_NAME)
        );
        PARSER.declareObject(
            ConstructingObjectParser.optionalConstructorArg(),
            (p, c) -> Heuristics.parse(p),
            new ParseField(HEURISTICS_FIELD_NAME)
        );
        PARSER.declareObject(
            ConstructingObjectParser.optionalConstructorArg(),
            (p, c) -> Internal.parse(p),
            new ParseField(INTERNAL_FIELD_NAME)
        );
        PARSER.declareObject(
            ConstructingObjectParser.optionalConstructorArg(),
            (p, c) -> Display.parse(p),
            new ParseField(DISPLAY_FIELD_NAME)
        );
        PARSER.declareObjectArray(
            ConstructingObjectParser.optionalConstructorArg(),
            (p, c) -> EndpointRegion.parse(p),
            new ParseField(REGIONS_FIELD_NAME)
        );
        PARSER.declareBoolean(ConstructingObjectParser.optionalConstructorArg(), new ParseField(DENIED_BY_REGION_POLICY_FIELD_NAME));
        PARSER.declareObject(
            ConstructingObjectParser.optionalConstructorArg(),
            (p, c) -> Capabilities.parse(p),
            new ParseField(CAPABILITIES_FIELD_NAME)
        );
    }

    public static EndpointMetadata parse(XContentParser parser) throws IOException {
        return PARSER.apply(parser, null);
    }

    public EndpointMetadata {
        Objects.requireNonNull(modelIdentity);
        Objects.requireNonNull(heuristics);
        Objects.requireNonNull(internal);
        Objects.requireNonNull(display);
        Objects.requireNonNull(regions);
        Objects.requireNonNull(capabilities);
    }

    public EndpointMetadata(
        ModelIdentity modelIdentity,
        Heuristics heuristics,
        Internal internal,
        Display display,
        List<EndpointRegion> regions,
        boolean deniedByRegionPolicy
    ) {
        this(modelIdentity, heuristics, internal, display, regions, deniedByRegionPolicy, Capabilities.EMPTY_INSTANCE);
    }

    public EndpointMetadata(StreamInput in) throws IOException {
        this(
            in.getTransportVersion().supports(ModelIdentity.MODEL_IDENTITY_ADDED) ? new ModelIdentity(in) : ModelIdentity.EMPTY_INSTANCE,
            new Heuristics(in),
            new Internal(in),
            new Display(in),
            in.getTransportVersion().supports(REGIONS_ADDED) ? in.readCollectionAsList(EndpointRegion::new) : List.of(),
            in.getTransportVersion().supports(REGIONS_ADDED) ? in.readBoolean() : false,
            in.getTransportVersion().supports(CAPABILITIES_ADDED) ? new Capabilities(in) : Capabilities.EMPTY_INSTANCE
        );
    }

    public boolean isEmpty() {
        return this.equals(EMPTY_INSTANCE);
    }

    public Params getXContentParamsExcludeInternalFields() {
        return new ToXContent.MapParams(Map.of(INCLUDE_INTERNAL_FIELDS_PARAM_NAME, Boolean.FALSE.toString()));
    }

    @Override
    public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
        builder.startObject();

        builder.field(HEURISTICS_FIELD_NAME, heuristics);
        if (params.paramAsBoolean(INCLUDE_INTERNAL_FIELDS_PARAM_NAME, true)) {
            builder.field(INTERNAL_FIELD_NAME, internal);
        }
        builder.field(DISPLAY_FIELD_NAME, display);
        if (modelIdentity.isEmpty() == false) {
            builder.field(MODEL_IDENTITY_FIELD_NAME, modelIdentity);
        }
        if (regions.isEmpty() == false) {
            builder.xContentList(REGIONS_FIELD_NAME, regions);
        }
        if (deniedByRegionPolicy) {
            builder.field(DENIED_BY_REGION_POLICY_FIELD_NAME, true);
        }
        if (capabilities.isEmpty() == false) {
            builder.field(CAPABILITIES_FIELD_NAME, capabilities);
        }

        builder.endObject();
        return builder;
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        if (out.getTransportVersion().supports(ModelIdentity.MODEL_IDENTITY_ADDED)) {
            modelIdentity.writeTo(out);
        }
        heuristics.writeTo(out);
        internal.writeTo(out);
        display.writeTo(out);
        if (out.getTransportVersion().supports(REGIONS_ADDED)) {
            out.writeCollection(regions);
            out.writeBoolean(deniedByRegionPolicy);
        }
        if (out.getTransportVersion().supports(CAPABILITIES_ADDED)) {
            capabilities.writeTo(out);
        }
    }

    /**
     * Describes an availability region for an inference endpoint.
     *
     * @param csp               the cloud service provider (e.g., "aws", "gcp", "azure")
     * @param region            the provider-specific region identifier (e.g., "us-east-1")
     * @param geo               the geographic area (e.g., "us", "eu")
     * @param regionDisplayName an optional human-readable label for the region (e.g., "US East (N. Virginia)")
     */
    public record EndpointRegion(@Nullable String csp, @Nullable String region, @Nullable String geo, @Nullable String regionDisplayName)
        implements
            ToXContentObject,
            Writeable {

        public static final TransportVersion REGION_DISPLAY_NAME_ADDED = TransportVersion.fromName(
            "inference_endpoint_metadata_region_display_name_added"
        );

        public static final ParseField CSP_FIELD = new ParseField("csp");
        public static final ParseField REGION_FIELD = new ParseField("region");
        public static final ParseField GEO_FIELD = new ParseField("geo");
        public static final ParseField REGION_DISPLAY_NAME_FIELD = new ParseField("region_display_name");

        private static final ConstructingObjectParser<EndpointRegion, Void> PARSER = new ConstructingObjectParser<>(
            "endpoint_region",
            true,
            args -> new EndpointRegion((String) args[0], (String) args[1], (String) args[2], (String) args[3])
        );

        static {
            PARSER.declareString(ConstructingObjectParser.optionalConstructorArg(), CSP_FIELD);
            PARSER.declareString(ConstructingObjectParser.optionalConstructorArg(), REGION_FIELD);
            PARSER.declareString(ConstructingObjectParser.optionalConstructorArg(), GEO_FIELD);
            PARSER.declareString(ConstructingObjectParser.optionalConstructorArg(), REGION_DISPLAY_NAME_FIELD);
        }

        public static EndpointRegion parse(XContentParser parser) throws IOException {
            return PARSER.apply(parser, null);
        }

        public EndpointRegion(StreamInput in) throws IOException {
            this(
                in.readOptionalString(),
                in.readOptionalString(),
                in.readOptionalString(),
                in.getTransportVersion().supports(REGION_DISPLAY_NAME_ADDED) ? in.readOptionalString() : null
            );
        }

        @Override
        public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
            builder.startObject();
            if (csp != null) {
                builder.field(CSP_FIELD.getPreferredName(), csp);
            }
            if (region != null) {
                builder.field(REGION_FIELD.getPreferredName(), region);
            }
            if (geo != null) {
                builder.field(GEO_FIELD.getPreferredName(), geo);
            }
            if (regionDisplayName != null) {
                builder.field(REGION_DISPLAY_NAME_FIELD.getPreferredName(), regionDisplayName);
            }
            builder.endObject();
            return builder;
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            out.writeOptionalString(csp);
            out.writeOptionalString(region);
            out.writeOptionalString(geo);
            if (out.getTransportVersion().supports(REGION_DISPLAY_NAME_ADDED)) {
                out.writeOptionalString(regionDisplayName);
            }
        }
    }

    public record Display(@Nullable String name, @Nullable String modelCreator) implements ToXContentObject, Writeable {

        public static final Display EMPTY_INSTANCE = new Display(null, null);

        public static final String NAME_FIELD = "name";
        public static final String MODEL_CREATOR_FIELD = "model_creator";

        public static final TransportVersion MODEL_CREATOR_ADDED = TransportVersion.fromName(
            "inference_endpoint_metadata_display_model_creator_added"
        );

        private static final ConstructingObjectParser<Display, Void> PARSER = new ConstructingObjectParser<>(
            "endpoint_metadata_display",
            true,
            args -> new Display((String) args[0], (String) args[1])
        );

        static {
            PARSER.declareStringOrNull(ConstructingObjectParser.optionalConstructorArg(), new ParseField(NAME_FIELD));
            PARSER.declareStringOrNull(ConstructingObjectParser.optionalConstructorArg(), new ParseField(MODEL_CREATOR_FIELD));
        }

        public static Display parse(XContentParser parser) throws IOException {
            return PARSER.apply(parser, null);
        }

        public Display(StreamInput in) throws IOException {
            this(in.readOptionalString(), in.getTransportVersion().supports(MODEL_CREATOR_ADDED) ? in.readOptionalString() : null);
        }

        @Override
        public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
            builder.startObject();
            if (name != null) {
                builder.field(NAME_FIELD, name);
            }
            if (modelCreator != null) {
                builder.field(MODEL_CREATOR_FIELD, modelCreator);
            }
            builder.endObject();
            return builder;
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            out.writeOptionalString(name);
            if (out.getTransportVersion().supports(MODEL_CREATOR_ADDED)) {
                out.writeOptionalString(modelCreator);
            }
        }

        public boolean isEmpty() {
            return this.equals(EMPTY_INSTANCE);
        }
    }

    /**
     * Identifies the model behind an inference endpoint. Populated from the Elastic Inference Service authorization response.
     *
     * @param creator the model creator / lab (e.g. "anthropic", "openai", "jina")
     * @param family  the model family within the creator (e.g. "claude", "gpt", "gemini")
     * @param tier    the performance/size tier within the family (e.g. "sonnet", "mini"); {@code null} when the model has no tier variant
     * @param version the model version identifier (e.g. "4.8", "v5", "3.0"); {@code null} when not applicable
     */
    public record ModelIdentity(@Nullable String creator, @Nullable String family, @Nullable String tier, @Nullable String version)
        implements
            ToXContentObject,
            Writeable {

        public static final ModelIdentity EMPTY_INSTANCE = new ModelIdentity(null, null, null, null);

        public static final TransportVersion MODEL_IDENTITY_ADDED = TransportVersion.fromName(
            "inference_endpoint_metadata_model_identity_added"
        );

        public static final String CREATOR_FIELD = "creator";
        public static final String FAMILY_FIELD = "family";
        public static final String TIER_FIELD = "tier";
        public static final String VERSION_FIELD = "version";

        private static final ConstructingObjectParser<ModelIdentity, Void> PARSER = new ConstructingObjectParser<>(
            "endpoint_metadata_model_identity",
            true,
            args -> new ModelIdentity((String) args[0], (String) args[1], (String) args[2], (String) args[3])
        );

        static {
            PARSER.declareStringOrNull(ConstructingObjectParser.optionalConstructorArg(), new ParseField(CREATOR_FIELD));
            PARSER.declareStringOrNull(ConstructingObjectParser.optionalConstructorArg(), new ParseField(FAMILY_FIELD));
            PARSER.declareStringOrNull(ConstructingObjectParser.optionalConstructorArg(), new ParseField(TIER_FIELD));
            PARSER.declareStringOrNull(ConstructingObjectParser.optionalConstructorArg(), new ParseField(VERSION_FIELD));
        }

        public static ModelIdentity parse(XContentParser parser) throws IOException {
            return PARSER.apply(parser, null);
        }

        public ModelIdentity(StreamInput in) throws IOException {
            this(in.readOptionalString(), in.readOptionalString(), in.readOptionalString(), in.readOptionalString());
        }

        @Override
        public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
            builder.startObject();
            if (creator != null) {
                builder.field(CREATOR_FIELD, creator);
            }
            if (family != null) {
                builder.field(FAMILY_FIELD, family);
            }
            if (tier != null) {
                builder.field(TIER_FIELD, tier);
            }
            if (version != null) {
                builder.field(VERSION_FIELD, version);
            }
            builder.endObject();
            return builder;
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            out.writeOptionalString(creator);
            out.writeOptionalString(family);
            out.writeOptionalString(tier);
            out.writeOptionalString(version);
        }

        public boolean isEmpty() {
            return this.equals(EMPTY_INSTANCE);
        }
    }

    /**
     * Model capability metadata: which reasoning effort levels the model supports, its context window limits and whether it
     * requires a prompt template. Every chat completion endpoint accepts a {@code template}; the policy marks the ones that
     * reject caller-authored {@code messages}.
     *
     * @param reasoning     reasoning effort capability; {@code null} when the endpoint does not support reasoning effort control
     * @param contextWindow context window limits; {@code null} when not advertised by the upstream service
     * @param templates     template policy; {@code null} when the endpoint accepts either messages or a template
     * @param rerank        rerank scoring capability; {@code null} when the endpoint does not advertise one
     */
    public record Capabilities(
        @Nullable ReasoningCapability reasoning,
        @Nullable ContextWindow contextWindow,
        @Nullable TemplatesCapability templates,
        @Nullable RerankCapability rerank
    ) implements ToXContentObject, Writeable {

        public static final Capabilities EMPTY_INSTANCE = new Capabilities(null, null, null, null);

        public static final String REASONING_FIELD_NAME = "reasoning";
        public static final String CONTEXT_WINDOW_FIELD_NAME = "context_window";
        public static final String TEMPLATES_FIELD_NAME = "templates";
        public static final String RERANK_FIELD_NAME = "rerank";

        private static final ConstructingObjectParser<Capabilities, Void> PARSER = new ConstructingObjectParser<>(
            "endpoint_metadata_capabilities",
            true,
            args -> new Capabilities(
                (ReasoningCapability) args[0],
                (ContextWindow) args[1],
                (TemplatesCapability) args[2],
                (RerankCapability) args[3]
            )
        );

        public Capabilities(@Nullable ReasoningCapability reasoning, @Nullable ContextWindow contextWindow) {
            this(reasoning, contextWindow, null, null);
        }

        public Capabilities(
            @Nullable ReasoningCapability reasoning,
            @Nullable ContextWindow contextWindow,
            @Nullable TemplatesCapability templates
        ) {
            this(reasoning, contextWindow, templates, null);
        }

        static {
            PARSER.declareObject(
                ConstructingObjectParser.optionalConstructorArg(),
                (p, c) -> ReasoningCapability.parse(p),
                new ParseField(REASONING_FIELD_NAME)
            );
            PARSER.declareObject(
                ConstructingObjectParser.optionalConstructorArg(),
                (p, c) -> ContextWindow.parse(p),
                new ParseField(CONTEXT_WINDOW_FIELD_NAME)
            );
            PARSER.declareObject(
                ConstructingObjectParser.optionalConstructorArg(),
                (p, c) -> TemplatesCapability.parse(p),
                new ParseField(TEMPLATES_FIELD_NAME)
            );
            PARSER.declareObject(
                ConstructingObjectParser.optionalConstructorArg(),
                (p, c) -> RerankCapability.parse(p),
                new ParseField(RERANK_FIELD_NAME)
            );
        }

        public static Capabilities parse(XContentParser parser) throws IOException {
            return PARSER.apply(parser, null);
        }

        public Capabilities(StreamInput in) throws IOException {
            this(
                in.readOptionalWriteable(ReasoningCapability::new),
                in.readOptionalWriteable(ContextWindow::new),
                in.getTransportVersion().supports(CAPABILITIES_TEMPLATES_ADDED) ? in.readOptionalWriteable(TemplatesCapability::new) : null,
                in.getTransportVersion().supports(CAPABILITIES_RERANK_ADDED) ? in.readOptionalWriteable(RerankCapability::new) : null
            );
        }

        @Override
        public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
            builder.startObject();
            if (reasoning != null) {
                builder.field(REASONING_FIELD_NAME, reasoning);
            }
            if (contextWindow != null) {
                builder.field(CONTEXT_WINDOW_FIELD_NAME, contextWindow);
            }
            if (templates != null) {
                builder.field(TEMPLATES_FIELD_NAME, templates);
            }
            if (rerank != null) {
                builder.field(RERANK_FIELD_NAME, rerank);
            }
            builder.endObject();
            return builder;
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            out.writeOptionalWriteable(reasoning);
            out.writeOptionalWriteable(contextWindow);
            if (out.getTransportVersion().supports(CAPABILITIES_TEMPLATES_ADDED)) {
                out.writeOptionalWriteable(templates);
            }
            if (out.getTransportVersion().supports(CAPABILITIES_RERANK_ADDED)) {
                out.writeOptionalWriteable(rerank);
            }
        }

        public boolean isEmpty() {
            return this.equals(EMPTY_INSTANCE);
        }
    }

    /**
     * Reasoning effort capability: which effort levels the model supports and which applies when effort is not specified.
     *
     * @param supportedEffortLevels the effort levels accepted by the model; unknown values are silently filtered on parse
     * @param defaultEffortLevel    the effort level used when the caller omits it; {@code null} when unspecified
     */
    public record ReasoningCapability(List<ReasoningEffort> supportedEffortLevels, @Nullable ReasoningEffort defaultEffortLevel)
        implements
            ToXContentObject,
            Writeable {

        public static final String SUPPORTED_EFFORT_LEVELS_FIELD_NAME = "supported_effort_levels";
        public static final String DEFAULT_EFFORT_LEVEL_FIELD_NAME = "default_effort_level";

        @SuppressWarnings("unchecked")
        private static final ConstructingObjectParser<ReasoningCapability, Void> PARSER = new ConstructingObjectParser<>(
            "endpoint_metadata_reasoning_capability",
            true,
            args -> {
                var levelStrings = args[0] != null ? (List<String>) args[0] : List.<String>of();
                var levels = levelStrings.stream().flatMap(s -> {
                    try {
                        return Stream.of(ReasoningEffort.fromString(s));
                    } catch (Exception ignored) {
                        return Stream.empty();
                    }
                }).toList();
                ReasoningEffort defaultLevel = null;
                if (args[1] instanceof String s) {
                    try {
                        defaultLevel = ReasoningEffort.fromString(s);
                    } catch (Exception ignored) {}
                }
                return new ReasoningCapability(levels, defaultLevel);
            }
        );

        static {
            PARSER.declareStringArray(
                ConstructingObjectParser.optionalConstructorArg(),
                new ParseField(SUPPORTED_EFFORT_LEVELS_FIELD_NAME)
            );
            PARSER.declareString(ConstructingObjectParser.optionalConstructorArg(), new ParseField(DEFAULT_EFFORT_LEVEL_FIELD_NAME));
        }

        public static ReasoningCapability parse(XContentParser parser) throws IOException {
            return PARSER.apply(parser, null);
        }

        public ReasoningCapability(StreamInput in) throws IOException {
            this(in.readCollectionAsList(i -> i.readEnum(ReasoningEffort.class)), in.readOptionalEnum(ReasoningEffort.class));
        }

        @Override
        public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
            builder.startObject();
            builder.field(SUPPORTED_EFFORT_LEVELS_FIELD_NAME, supportedEffortLevels);
            if (defaultEffortLevel != null) {
                builder.field(DEFAULT_EFFORT_LEVEL_FIELD_NAME, defaultEffortLevel.toString());
            }
            builder.endObject();
            return builder;
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            out.writeCollection(supportedEffortLevels, StreamOutput::writeEnum);
            out.writeOptionalEnum(defaultEffortLevel);
        }
    }

    /**
     * Context window limits advertised by the upstream service.
     *
     * @param maxInputTokens  maximum number of input tokens; {@code null} when not advertised
     * @param maxOutputTokens maximum number of output tokens; {@code null} when not advertised
     */
    public record ContextWindow(@Nullable Integer maxInputTokens, @Nullable Integer maxOutputTokens)
        implements
            ToXContentObject,
            Writeable {

        public static final String MAX_INPUT_TOKENS_FIELD_NAME = "max_input_tokens";
        public static final String MAX_OUTPUT_TOKENS_FIELD_NAME = "max_output_tokens";

        private static final ConstructingObjectParser<ContextWindow, Void> PARSER = new ConstructingObjectParser<>(
            "endpoint_metadata_context_window",
            true,
            args -> new ContextWindow((Integer) args[0], (Integer) args[1])
        );

        static {
            PARSER.declareInt(ConstructingObjectParser.optionalConstructorArg(), new ParseField(MAX_INPUT_TOKENS_FIELD_NAME));
            PARSER.declareInt(ConstructingObjectParser.optionalConstructorArg(), new ParseField(MAX_OUTPUT_TOKENS_FIELD_NAME));
        }

        public static ContextWindow parse(XContentParser parser) throws IOException {
            return PARSER.apply(parser, null);
        }

        public ContextWindow(StreamInput in) throws IOException {
            this(in.readOptionalVInt(), in.readOptionalVInt());
        }

        @Override
        public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
            builder.startObject();
            if (maxInputTokens != null) {
                builder.field(MAX_INPUT_TOKENS_FIELD_NAME, maxInputTokens);
            }
            if (maxOutputTokens != null) {
                builder.field(MAX_OUTPUT_TOKENS_FIELD_NAME, maxOutputTokens);
            }
            builder.endObject();
            return builder;
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            out.writeOptionalVInt(maxInputTokens);
            out.writeOptionalVInt(maxOutputTokens);
        }
    }

    /**
     * Whether an endpoint requires chat completion requests to carry a prompt template instead of caller-authored messages.
     * {@link #REQUIRED} is the only value: an endpoint that accepts either request shape omits the templates block altogether.
     * It stays an enum so the upstream service can add values without a config migration. Elasticsearch stores and displays
     * the policy so clients can choose the request shape; it never enforces it, because the upstream service may be ahead of
     * the stored copy.
     */
    public enum TemplatePolicy {
        REQUIRED;

        public static TemplatePolicy fromString(String name) {
            return valueOf(name.trim().toUpperCase(Locale.ROOT));
        }

        @Override
        public String toString() {
            return name().toLowerCase(Locale.ROOT);
        }
    }

    /**
     * Template capability advertised by the upstream service. Any chat completion endpoint accepts a template, so the block is
     * present only for endpoints that require one and reject caller-authored messages.
     *
     * @param policy the template policy, never {@code null}; an unknown policy value drops the whole block on parse
     */
    public record TemplatesCapability(TemplatePolicy policy) implements ToXContentObject, Writeable {

        public static final String POLICY_FIELD_NAME = "policy";

        private static final ConstructingObjectParser<TemplatesCapability, Void> PARSER = new ConstructingObjectParser<>(
            "endpoint_metadata_templates_capability",
            true,
            args -> {
                if (args[0] instanceof String policyString) {
                    try {
                        return new TemplatesCapability(TemplatePolicy.fromString(policyString));
                    } catch (Exception ignored) {
                        // An unknown policy from a newer upstream service is ignored rather than failing the whole response
                    }
                }
                return null;
            }
        );

        static {
            PARSER.declareString(ConstructingObjectParser.optionalConstructorArg(), new ParseField(POLICY_FIELD_NAME));
        }

        public TemplatesCapability {
            Objects.requireNonNull(policy);
        }

        /**
         * @return the parsed capability, or {@code null} when the policy is missing or unknown to this node
         */
        @Nullable
        public static TemplatesCapability parse(XContentParser parser) throws IOException {
            return PARSER.apply(parser, null);
        }

        public TemplatesCapability(StreamInput in) throws IOException {
            this(in.readEnum(TemplatePolicy.class));
        }

        @Override
        public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
            builder.startObject();
            builder.field(POLICY_FIELD_NAME, policy.toString());
            builder.endObject();
            return builder;
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            out.writeEnum(policy);
        }
    }

    /**
     * How a rerank model scores the documents of a request. This describes the model, not how callers should use it: a caller that
     * splits a large input into several requests must know whether scores from different requests are comparable.
     * <ul>
     *     <li>{@link #POINTWISE}: each document is scored independently, so scores are comparable across requests.</li>
     *     <li>{@link #LISTWISE}: the documents of a request are scored jointly, so a score depends on the other documents in the
     *     same request and is not comparable across requests.</li>
     *     <li>{@link #UNKNOWN}: the upstream service advertised a scoring this node does not know about. Callers must not assume
     *     scores are comparable across requests, so they should treat it like {@link #LISTWISE} and avoid splitting the input.</li>
     * </ul>
     * The values are serialized by ordinal: append new values at the end and gate them on a new transport version.
     */
    public enum RerankScoring {
        POINTWISE,
        LISTWISE,
        UNKNOWN;

        /**
         * @return the matching scoring, or {@link #UNKNOWN} when the name is not a scoring this node knows about, so a newer
         * upstream service can add values without breaking older nodes
         */
        public static RerankScoring fromString(String name) {
            try {
                return valueOf(name.trim().toUpperCase(Locale.ROOT));
            } catch (IllegalArgumentException e) {
                return UNKNOWN;
            }
        }

        @Override
        public String toString() {
            return name().toLowerCase(Locale.ROOT);
        }
    }

    /**
     * Rerank capability advertised by the upstream service. Elasticsearch stores and displays it so callers can decide how to shape
     * their requests; it never enforces anything, because the upstream service may be ahead of the stored copy.
     *
     * @param scoring how the model scores documents, never {@code null}; a scoring this node does not know about is
     *                {@link RerankScoring#UNKNOWN}
     */
    public record RerankCapability(RerankScoring scoring) implements ToXContentObject, Writeable {

        public static final String SCORING_FIELD_NAME = "scoring";

        private static final ConstructingObjectParser<RerankCapability, Void> PARSER = new ConstructingObjectParser<>(
            "endpoint_metadata_rerank_capability",
            true,
            args -> args[0] instanceof String scoringString ? new RerankCapability(RerankScoring.fromString(scoringString)) : null
        );

        static {
            PARSER.declareString(ConstructingObjectParser.optionalConstructorArg(), new ParseField(SCORING_FIELD_NAME));
        }

        public RerankCapability {
            Objects.requireNonNull(scoring);
        }

        /**
         * @return the parsed capability, or {@code null} when the scoring is missing
         */
        @Nullable
        public static RerankCapability parse(XContentParser parser) throws IOException {
            return PARSER.apply(parser, null);
        }

        public RerankCapability(StreamInput in) throws IOException {
            this(in.readEnum(RerankScoring.class));
        }

        @Override
        public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
            builder.startObject();
            builder.field(SCORING_FIELD_NAME, scoring.toString());
            builder.endObject();
            return builder;
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            out.writeEnum(scoring);
        }
    }

    /**
     * Heuristics about the model used in the endpoint to help clients of the Inference API determine which models to use.
     *
     * @param properties    a list of string tags describing the model's properties (e.g., "multilingual", "english", "multimodal", etc)
     * @param status        the stability of the model used in the endpoint
     * @param releaseDate   the release date of the model used in the endpoint
     * @param endOfLifeDate the end-of-life date of the model used in the endpoint
     */
    public record Heuristics(
        List<String> properties,
        @Nullable StatusHeuristic status,
        @Nullable LocalDate releaseDate,
        @Nullable LocalDate endOfLifeDate
    ) implements ToXContentObject, Writeable {

        public static final Heuristics EMPTY_INSTANCE = new Heuristics(List.of(), null, (LocalDate) null, null);

        public static final String PROPERTIES_FIELD_NAME = "properties";
        public static final String STATUS_FIELD_NAME = "status";
        public static final String RELEASE_DATE_FIELD_NAME = "release_date";
        public static final String END_OF_LIFE_DATE_FIELD_NAME = "end_of_life_date";

        @SuppressWarnings("unchecked")
        private static final ConstructingObjectParser<Heuristics, Void> PARSER = new ConstructingObjectParser<>(
            "endpoint_metadata_heuristics",
            true,
            args -> {
                List<String> properties = args[0] == null ? List.of() : (List<String>) args[0];
                var status = args[1] == null ? null : StatusHeuristic.fromString((String) args[1]);
                var releaseDate = args[2] == null ? null : LocalDate.parse((String) args[2]);
                var endOfLifeDate = args[3] == null ? null : LocalDate.parse((String) args[3]);

                return new Heuristics(properties, status, releaseDate, endOfLifeDate);
            }
        );

        static {
            PARSER.declareStringArray(ConstructingObjectParser.optionalConstructorArg(), new ParseField(PROPERTIES_FIELD_NAME));
            PARSER.declareString(ConstructingObjectParser.optionalConstructorArg(), new ParseField(STATUS_FIELD_NAME));
            PARSER.declareString(ConstructingObjectParser.optionalConstructorArg(), new ParseField(RELEASE_DATE_FIELD_NAME));
            PARSER.declareString(ConstructingObjectParser.optionalConstructorArg(), new ParseField(END_OF_LIFE_DATE_FIELD_NAME));
        }

        public static Heuristics parse(XContentParser parser) throws IOException {
            return PARSER.apply(parser, null);
        }

        public Heuristics(StreamInput in) throws IOException {
            this(
                in.readStringCollectionAsList(),
                in.readOptionalEnum(StatusHeuristic.class),
                in.readOptionalString(),
                in.readOptionalString()
            );
        }

        public Heuristics(
            List<String> properties,
            @Nullable StatusHeuristic status,
            @Nullable String releaseDate,
            @Nullable String endOfLifeDate
        ) {
            this(
                properties,
                status,
                releaseDate != null ? LocalDate.parse(releaseDate) : null,
                endOfLifeDate != null ? LocalDate.parse(endOfLifeDate) : null
            );
        }

        @Override
        public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
            builder.startObject();

            builder.field(PROPERTIES_FIELD_NAME, properties);

            if (status != null) {
                builder.field(STATUS_FIELD_NAME, status);
            }
            if (releaseDate != null) {
                builder.field(RELEASE_DATE_FIELD_NAME, releaseDate.toString());
            }
            if (endOfLifeDate != null) {
                builder.field(END_OF_LIFE_DATE_FIELD_NAME, endOfLifeDate.toString());
            }

            builder.endObject();
            return builder;
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            out.writeStringCollection(properties);
            out.writeOptionalEnum(status);
            out.writeOptionalString(releaseDate != null ? releaseDate.toString() : null);
            out.writeOptionalString(endOfLifeDate != null ? endOfLifeDate.toString() : null);
        }

        public boolean isEmpty() {
            return this.equals(EMPTY_INSTANCE);
        }
    }

    /**
     * Internal metadata used by Elasticsearch. This information is not exposed to clients of the Inference API. It helps the Inference
     * API know when it needs to update the preconfigured endpoints.
     *
     * @param fingerprint an upstream fingerprint representing endpoint version. The upstream service controls this to indicate that known
     *                    fields have changed (new properties for a model, status, etc).
     * @param version     a schema version number for the metadata. This version is incremented when the structure of the metadata changes
     *                    (e.g., new fields are added). This allows Elasticsearch to determine when it needs to update the metadata even if
     *                    the upstream fingerprint is not changed. This is useful when the fingerprint has already changed but older
     *                    Elasticsearch versions don't have the logic to handle a new field returned by the upstream service. This value
     *                    allows Elasticsearch to determine which endpoints need to have their schema updated in a new version.
     */
    public record Internal(@Nullable String fingerprint, @Nullable Long version) implements ToXContentObject, Writeable {

        public static final Internal EMPTY_INSTANCE = new Internal(null, null);

        public static final String FINGERPRINT_FIELD_NAME = "fingerprint";
        public static final String VERSION_FIELD_NAME = "version";

        private static final ConstructingObjectParser<Internal, Void> PARSER = new ConstructingObjectParser<>(
            "endpoint_metadata_internal",
            true,
            args -> new Internal((String) args[0], (Long) args[1])
        );

        static {
            PARSER.declareString(ConstructingObjectParser.optionalConstructorArg(), new ParseField(FINGERPRINT_FIELD_NAME));
            PARSER.declareLong(ConstructingObjectParser.optionalConstructorArg(), new ParseField(VERSION_FIELD_NAME));
        }

        public static Internal parse(XContentParser parser) throws IOException {
            return PARSER.apply(parser, null);
        }

        public Internal(StreamInput in) throws IOException {
            this(in.readOptionalString(), in.readOptionalVLong());
        }

        @Override
        public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
            builder.startObject();

            if (fingerprint != null) {
                builder.field(FINGERPRINT_FIELD_NAME, fingerprint);
            }

            if (version != null) {
                builder.field(VERSION_FIELD_NAME, version);
            }

            builder.endObject();
            return builder;
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            out.writeOptionalString(fingerprint);
            out.writeOptionalVLong(version);
        }

        public boolean fingerprintMatches(Internal other) {
            return Objects.equals(fingerprint, other.fingerprint);
        }

        public boolean isNewerThan(Internal other) {
            long thisVersion = Optional.ofNullable(version).orElse(0L);
            long otherVersion = Optional.ofNullable(other.version).orElse(0L);
            return thisVersion > otherVersion;
        }

        public boolean isEmpty() {
            return this.equals(EMPTY_INSTANCE);
        }
    }
}
