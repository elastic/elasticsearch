/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.knneval;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.query.AbstractQueryBuilder;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.xcontent.ConstructingObjectParser;
import org.elasticsearch.xcontent.ParseField;
import org.elasticsearch.xcontent.ToXContentObject;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentParser;

import java.io.IOException;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/** One recall-versus-cost evaluation: a query source, a baseline, and the settings measured against it. */
final class KnnEvalSpec implements Writeable, ToXContentObject {

    static final TransportVersion KNN_EVAL_FILTER = TransportVersion.fromName("knn_eval_filter");

    static final int MAX_QUERIES = 1_000;
    static final int MAX_K = 1_000;
    static final int MAX_KNN_SETTINGS = 32;

    static final ParseField FIELD_FIELD = new ParseField("field");
    static final ParseField K_FIELD = new ParseField("k");
    static final ParseField QUERY_SOURCE_FIELD = KnnEvalQuerySource.QUERY_SOURCE_FIELD;
    static final ParseField BASELINE_FIELD = new ParseField("baseline");
    static final ParseField KNN_SETTINGS_FIELD = new ParseField("knn_settings");
    static final ParseField ALLOW_EXACT_BASELINE_FIELD = new ParseField("allow_exact_baseline");
    static final ParseField FILTER_FIELD = new ParseField("filter");

    @SuppressWarnings("unchecked")
    private static final ConstructingObjectParser<KnnEvalSpec, Void> PARSER = new ConstructingObjectParser<>(
        "knn_eval",
        args -> new KnnEvalSpec(
            (String) args[0],
            (Integer) args[1],
            (KnnEvalQuerySource) args[2],
            (KnnEvalSettings) args[3],
            (List<KnnEvalSettings>) args[4],
            Boolean.TRUE.equals(args[5]),
            (QueryBuilder) args[6]
        )
    );

    static {
        PARSER.declareString(ConstructingObjectParser.constructorArg(), FIELD_FIELD);
        PARSER.declareInt(ConstructingObjectParser.constructorArg(), K_FIELD);
        PARSER.declareObject(ConstructingObjectParser.constructorArg(), (p, c) -> KnnEvalQuerySource.fromXContent(p), QUERY_SOURCE_FIELD);
        PARSER.declareObject(ConstructingObjectParser.optionalConstructorArg(), (p, c) -> KnnEvalSettings.fromXContent(p), BASELINE_FIELD);
        PARSER.declareObjectArray(ConstructingObjectParser.constructorArg(), (p, c) -> KnnEvalSettings.fromXContent(p), KNN_SETTINGS_FIELD);
        PARSER.declareBoolean(ConstructingObjectParser.optionalConstructorArg(), ALLOW_EXACT_BASELINE_FIELD);
        PARSER.declareObject(ConstructingObjectParser.optionalConstructorArg(), (p, c) -> parseFilter(p), FILTER_FIELD);
    }

    private static QueryBuilder parseFilter(XContentParser parser) throws IOException {
        return AbstractQueryBuilder.parseTopLevelQuery(parser);
    }

    private final String field;
    private final int k;
    private final KnnEvalQuerySource querySource;
    @Nullable
    private final KnnEvalSettings baseline;
    private final List<KnnEvalSettings> knnSettings;
    private final boolean allowExactBaseline;
    @Nullable
    private final QueryBuilder filter;

    KnnEvalSpec(
        String field,
        int k,
        KnnEvalQuerySource querySource,
        @Nullable KnnEvalSettings baseline,
        List<KnnEvalSettings> knnSettings
    ) {
        this(field, k, querySource, baseline, knnSettings, false);
    }

    KnnEvalSpec(
        String field,
        int k,
        KnnEvalQuerySource querySource,
        @Nullable KnnEvalSettings baseline,
        List<KnnEvalSettings> knnSettings,
        boolean allowExactBaseline
    ) {
        this(field, k, querySource, baseline, knnSettings, allowExactBaseline, null);
    }

    KnnEvalSpec(
        String field,
        int k,
        KnnEvalQuerySource querySource,
        @Nullable KnnEvalSettings baseline,
        List<KnnEvalSettings> knnSettings,
        boolean allowExactBaseline,
        @Nullable QueryBuilder filter
    ) {
        validateBounds(field, k);
        Objects.requireNonNull(querySource, "[" + QUERY_SOURCE_FIELD.getPreferredName() + "] must be provided");
        validateVectorsSource(querySource, k);
        baseline = normalizeBaseline(baseline);
        validateExactOptIn(baseline, allowExactBaseline);
        boolean sampling = querySource instanceof KnnEvalQuerySource.DocsSource;
        // a sampled query also retrieves its own document: one extra candidate
        int maxNumCandidates = sampling ? KnnEvalFieldType.MAX_NUM_CANDIDATES - 1 : KnnEvalFieldType.MAX_NUM_CANDIDATES;
        if (baseline != null) {
            validateNumCandidates(baseline, k, maxNumCandidates, sampling);
        }
        validateCandidates(knnSettings, k, maxNumCandidates, sampling);
        this.field = field;
        this.k = k;
        this.querySource = querySource;
        this.baseline = baseline;
        this.knnSettings = List.copyOf(knnSettings);
        this.allowExactBaseline = allowExactBaseline;
        this.filter = filter;
    }

    /** Exact scans every vector at full precision, so it needs an explicit opt-in. */
    private static void validateExactOptIn(@Nullable KnnEvalSettings baseline, boolean allowExactBaseline) {
        if (baseline != null && baseline.isExact() && allowExactBaseline == false) {
            throw new IllegalArgumentException(
                "an ["
                    + KnnEvalSettings.EXACT_FIELD.getPreferredName()
                    + "] baseline brute-forces every vector at full precision and can severely slow other searches; set ["
                    + ALLOW_EXACT_BASELINE_FIELD.getPreferredName()
                    + "] to true if you accept that impact"
            );
        }
    }

    private static void validateBounds(String field, int k) {
        if (Strings.hasText(field) == false) {
            throw new IllegalArgumentException("[" + FIELD_FIELD.getPreferredName() + "] must be a non-empty field name");
        }
        if (k < 1 || k > MAX_K) {
            throw new IllegalArgumentException("[" + K_FIELD.getPreferredName() + "] must be between 1 and " + MAX_K);
        }
    }

    private static void validateVectorsSource(KnnEvalQuerySource querySource, int k) {
        if (querySource instanceof KnnEvalQuerySource.VectorsSource vs) {
            List<KnnEvalQuery> vectors = vs.vectors();
            if (vectors.isEmpty()) {
                throw new IllegalArgumentException("[" + KnnEvalQuerySource.VECTORS_FIELD.getPreferredName() + "] must not be empty");
            }
            if (vectors.size() > MAX_QUERIES) {
                throw new IllegalArgumentException(
                    "[" + KnnEvalQuerySource.VECTORS_FIELD.getPreferredName() + "] must contain at most " + MAX_QUERIES + " entries"
                );
            }
            Set<String> ids = new HashSet<>();
            for (KnnEvalQuery query : vectors) {
                if (ids.add(query.getId()) == false) {
                    throw new IllegalArgumentException("duplicate query id [" + query.getId() + "]");
                }
            }
        }
    }

    /** An empty baseline object means the same as an omitted one. */
    @Nullable
    private static KnnEvalSettings normalizeBaseline(@Nullable KnnEvalSettings baseline) {
        if (baseline == null
            || (baseline.isExact() == false
                && baseline.getVisitPercentage() == null
                && baseline.getNumCandidates() == null
                && baseline.getRescoreOversample() == null)) {
            return null;
        }
        return baseline;
    }

    private static void validateCandidates(List<KnnEvalSettings> knnSettings, int k, int maxNumCandidates, boolean sampling) {
        if (knnSettings == null || knnSettings.isEmpty() || knnSettings.size() > MAX_KNN_SETTINGS) {
            throw new IllegalArgumentException(
                "[" + KNN_SETTINGS_FIELD.getPreferredName() + "] must contain between 1 and " + MAX_KNN_SETTINGS + " entries"
            );
        }
        Set<KnnEvalSettings> uniqueCandidates = new HashSet<>();
        for (KnnEvalSettings candidate : knnSettings) {
            validateNumCandidates(candidate, k, maxNumCandidates, sampling);
            if (uniqueCandidates.add(candidate) == false) {
                throw new IllegalArgumentException("duplicate entry in [" + KNN_SETTINGS_FIELD.getPreferredName() + "]: " + candidate);
            }
            if (candidate.isExact()) {
                // would compare the reference with itself
                throw new IllegalArgumentException(
                    "[" + KnnEvalSettings.EXACT_FIELD.getPreferredName() + "] is only supported on the baseline, not in [knn_settings]"
                );
            }
        }
    }

    /** The kNN query rejects this too, but here the error names the settings entry. */
    private static void validateNumCandidates(KnnEvalSettings knnSettings, int k, int maxNumCandidates, boolean sampling) {
        Integer numCandidates = knnSettings.getNumCandidates();
        if (numCandidates != null && numCandidates < k) {
            throw new IllegalArgumentException(
                "["
                    + KnnEvalSettings.NUM_CANDIDATES_FIELD.getPreferredName()
                    + "] cannot be less than ["
                    + K_FIELD.getPreferredName()
                    + "] in "
                    + knnSettings
            );
        }
        if (numCandidates != null && numCandidates > maxNumCandidates) {
            throw new IllegalArgumentException(
                "["
                    + KnnEvalSettings.NUM_CANDIDATES_FIELD.getPreferredName()
                    + "] cannot exceed "
                    + maxNumCandidates
                    + (sampling ? " with sampling" : "")
                    + " in "
                    + knnSettings
            );
        }
    }

    KnnEvalSpec(StreamInput in) throws IOException {
        this(
            in.readString(),
            in.readVInt(),
            KnnEvalQuerySource.read(in),
            in.readOptionalWriteable(KnnEvalSettings::new),
            in.readCollectionAsList(KnnEvalSettings::new),
            in.readBoolean(),
            in.getTransportVersion().supports(KNN_EVAL_FILTER) ? in.readOptionalNamedWriteable(QueryBuilder.class) : null
        );
    }

    public static KnnEvalSpec parse(XContentParser parser) {
        return PARSER.apply(parser, null);
    }

    public String getField() {
        return field;
    }

    public int getK() {
        return k;
    }

    public KnnEvalQuerySource getQuerySource() {
        return querySource;
    }

    /** The supplied queries, or {@code null} when sampled. */
    @Nullable
    public List<KnnEvalQuery> getQueries() {
        return querySource instanceof KnnEvalQuerySource.VectorsSource vs ? vs.vectors() : null;
    }

    /** Sampling parameters, or {@code null} when queries are supplied. */
    @Nullable
    public KnnEvalSample getSample() {
        return querySource instanceof KnnEvalQuerySource.DocsSource ds ? ds.sample() : null;
    }

    /** {@code null} if omitted: the index type's default applies, resolved once the mapping is known. */
    @Nullable
    public KnnEvalSettings getBaseline() {
        return baseline;
    }

    boolean hasExactBaseline() {
        return baseline != null && baseline.isExact();
    }

    KnnEvalSpec withBaseline(KnnEvalSettings resolved) {
        return new KnnEvalSpec(field, k, querySource, resolved, knnSettings, allowExactBaseline, filter);
    }

    public List<KnnEvalSettings> getKnnSettings() {
        return knnSettings;
    }

    public boolean isAllowExactBaseline() {
        return allowExactBaseline;
    }

    /**
     * Restricts the evaluated search to matching documents, so recall reflects filtered production queries. Applies to the
     * baseline, every candidate, and the documents sampled as queries; {@code null} means unfiltered.
     */
    @Nullable
    public QueryBuilder getFilter() {
        return filter;
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        out.writeString(field);
        out.writeVInt(k);
        querySource.writeTo(out);
        out.writeOptionalWriteable(baseline);
        out.writeCollection(knnSettings);
        out.writeBoolean(allowExactBaseline);
        if (out.getTransportVersion().supports(KNN_EVAL_FILTER)) {
            out.writeOptionalNamedWriteable(filter);
        } else if (filter != null) {
            throw new IllegalArgumentException("[" + FILTER_FIELD.getPreferredName() + "] is not supported by all nodes in the cluster");
        }
    }

    @Override
    public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
        builder.startObject();
        builder.field(FIELD_FIELD.getPreferredName(), field);
        builder.field(K_FIELD.getPreferredName(), k);
        builder.field(QUERY_SOURCE_FIELD.getPreferredName());
        querySource.toXContent(builder, params);
        if (baseline != null) {
            builder.field(BASELINE_FIELD.getPreferredName());
            baseline.toXContent(builder, params);
        }
        builder.startArray(KNN_SETTINGS_FIELD.getPreferredName());
        for (KnnEvalSettings candidate : knnSettings) {
            candidate.toXContent(builder, params);
        }
        builder.endArray();
        if (allowExactBaseline) {
            builder.field(ALLOW_EXACT_BASELINE_FIELD.getPreferredName(), true);
        }
        if (filter != null) {
            builder.field(FILTER_FIELD.getPreferredName(), filter);
        }
        builder.endObject();
        return builder;
    }

    @Override
    public String toString() {
        return Strings.toString(this);
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }
        if (obj == null || getClass() != obj.getClass()) {
            return false;
        }
        KnnEvalSpec other = (KnnEvalSpec) obj;
        return k == other.k
            && Objects.equals(field, other.field)
            && Objects.equals(querySource, other.querySource)
            && Objects.equals(baseline, other.baseline)
            && Objects.equals(knnSettings, other.knnSettings)
            && allowExactBaseline == other.allowExactBaseline
            && Objects.equals(filter, other.filter);
    }

    @Override
    public int hashCode() {
        return Objects.hash(field, k, querySource, baseline, knnSettings, allowExactBaseline, filter);
    }
}
