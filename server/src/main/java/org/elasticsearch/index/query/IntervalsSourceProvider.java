/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.query;

import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.queries.intervals.FilteredIntervalsSource;
import org.apache.lucene.queries.intervals.IntervalIterator;
import org.apache.lucene.queries.intervals.IntervalMatchesIterator;
import org.apache.lucene.queries.intervals.Intervals;
import org.apache.lucene.queries.intervals.IntervalsSource;
import org.apache.lucene.search.MatchesIterator;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.QueryVisitor;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.ParsingException;
import org.elasticsearch.common.io.stream.NamedWriteable;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.io.stream.VersionedNamedWriteable;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.common.unit.Fuzziness;
import org.elasticsearch.common.util.CachedSupplier;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.SuppressForbidden;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.analysis.NamedAnalyzer;
import org.elasticsearch.index.mapper.MappedFieldType;
import org.elasticsearch.index.mapper.TextFamilyFieldType;
import org.elasticsearch.script.Script;
import org.elasticsearch.search.internal.ContextIndexSearcher;
import org.elasticsearch.xcontent.ConstructingObjectParser;
import org.elasticsearch.xcontent.ObjectParser;
import org.elasticsearch.xcontent.ParseField;
import org.elasticsearch.xcontent.ToXContentFragment;
import org.elasticsearch.xcontent.ToXContentObject;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentParser;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Supplier;

import static org.elasticsearch.xcontent.ConstructingObjectParser.constructorArg;
import static org.elasticsearch.xcontent.ConstructingObjectParser.optionalConstructorArg;

/**
 * Factory class for {@link IntervalsSource}
 *
 * Built-in sources include {@link Match}, which analyzes a text string and converts it
 * to a proximity source (phrase, ordered or unordered depending on how
 * strict the matching should be); {@link Combine}, which allows proximity queries
 * between different sub-sources; and {@link Disjunction}.
 */
public abstract class IntervalsSourceProvider implements NamedWriteable, ToXContentFragment {

    public abstract IntervalsSource getSource(SearchExecutionContext context, TextFamilyFieldType fieldType) throws IOException;

    /**
     * Builds the source together with the width of every interval it can return, if that width is fixed.
     * <p>
     * {@link Disjunction} uses the width to keep alternatives of the same width together. Lucene rewrites a
     * disjunction under an unordered, ordered or {@code max_gaps} source into one copy of that source per
     * alternative, so that minimization cannot hide a match of a longer alternative behind a shorter one.
     * Intervals of the same width can never contain one another, so alternatives that share a fixed width do
     * not need to be split, and the number of copies drops from the product of the number of alternatives to
     * the product of the number of distinct widths. This mirrors apache/lucene#17084, which is only available
     * from Lucene 11.
     * <p>
     * A source that groups alternatives only returns the minimal intervals over all alternatives of a group, not over
     * each alternative. That is only safe where nothing needs the other intervals, so we only group where every
     * enclosing source up to the query is an {@code any_of} or an {@code all_of} without a filter whose sub-sources
     * all split into fixed-width pieces, see {@link Combine#getSizedSource}. Everywhere else, e.g. in a filter, in
     * a phrase or in a combination of alternatives with one of variable width, next to an equal sub-source, or
     * in a filtered source, we build the source without grouping, as before. Lucene 11 groups in all of these places
     * and can lose or gain matches there.
     * <p>
     * Implementations must only report a fixed width when every interval of the source has exactly that width
     * in every document, including at the start and end of a field. The default reports a variable width.
     */
    SizedSource getSizedSource(SearchExecutionContext context, TextFamilyFieldType fieldType) throws IOException {
        return SizedSource.variable(getSource(context, fieldType));
    }

    /**
     * Builds the source without grouping alternatives by width, as it was built before {@link #getSizedSource}.
     */
    final IntervalsSource getUngroupedSource(SearchExecutionContext context, TextFamilyFieldType fieldType) throws IOException {
        return getSizedSource(context, fieldType).ungrouped();
    }

    /**
     * An {@link IntervalsSource} together with what grouping by width needs to know about it:
     * <ul>
     *   <li>{@code width}: the width of all of its intervals, or {@link #VARIABLE_WIDTH} if the width is not
     *   fixed.</li>
     *   <li>{@code fixedPieces}: whether every source that Lucene splits it into when it pulls up its disjunctions
     *   has a fixed width. This holds for a fixed-width source, and also for a disjunction of alternatives of
     *   different fixed widths.</li>
     *   <li>{@code ungroupedSupplier}: if it contains a group of alternatives built by
     *   {@link Disjunction#groupByWidth}, builds the same source without grouping, for where grouping is not safe. It
     *   reuses the sources already built for the alternatives, and is only called where needed, since building some
     *   sources without grouping can fail with too many disjunctions to expand. {@code null} if nothing is grouped.</li>
     *   <li>{@code pieces}: for a disjunction that does not split into fixed-width pieces only, its alternatives
     *   separated into those that do and those that do not, so that an enclosing combination can keep the former
     *   grouped where they are not combined with the latter, see {@link Combine#getSizedSource}. {@code null} if
     *   there is nothing to keep grouped.</li>
     * </ul>
     * See {@link #getSizedSource}.
     */
    record SizedSource(
        IntervalsSource source,
        int width,
        boolean fixedPieces,
        @Nullable Supplier<IntervalsSource> ungroupedSupplier,
        @Nullable PiecesByWidth pieces
    ) {
        static final int VARIABLE_WIDTH = -1;

        SizedSource {
            Objects.requireNonNull(source);
            assert width > 0 || width == VARIABLE_WIDTH : width;
            assert width == VARIABLE_WIDTH || fixedPieces : "a fixed-width source is a fixed-width piece";
            assert pieces == null || fixedPieces == false : "only a source with variable-width pieces is split";
        }

        SizedSource(IntervalsSource source, int width, boolean fixedPieces, @Nullable Supplier<IntervalsSource> ungroupedSupplier) {
            this(source, width, fixedPieces, ungroupedSupplier, null);
        }

        SizedSource(IntervalsSource source, int width) {
            this(source, width, width != VARIABLE_WIDTH, null);
        }

        static SizedSource variable(IntervalsSource source) {
            return new SizedSource(source, VARIABLE_WIDTH, false, null);
        }

        boolean isFixedWidth() {
            return width != VARIABLE_WIDTH;
        }

        boolean grouped() {
            return ungroupedSupplier != null;
        }

        /**
         * The source without grouping alternatives, as it was built before {@link #getSizedSource}.
         */
        IntervalsSource ungrouped() {
            return ungroupedSupplier == null ? source : ungroupedSupplier.get();
        }

        /**
         * Wraps {@code ungrouped} so that it is built at most once, or returns {@code null} if nothing is grouped.
         */
        static Supplier<IntervalsSource> ungroupedSupplier(boolean grouped, Supplier<IntervalsSource> ungrouped) {
            return grouped ? CachedSupplier.wrap(ungrouped) : null;
        }

        static List<IntervalsSource> ungrouped(List<SizedSource> sources) {
            List<IntervalsSource> ungrouped = new ArrayList<>(sources.size());
            for (SizedSource source : sources) {
                ungrouped.add(source.ungrouped());
            }
            return ungrouped;
        }
    }

    /**
     * The alternatives of a disjunction, separated by whether they split into fixed-width pieces. Each part is built
     * as a disjunction that Lucene pulls up into the same pieces as the disjunction of all alternatives, so the
     * alternatives themselves are not expanded.
     *
     * @param fixed    the alternatives that split into fixed-width pieces, grouped by width
     * @param variable the other alternatives; none of them can match a single position, so that Lucene does not
     *                 merge any of their pieces with the single-position pieces of {@code fixed}
     */
    record PiecesByWidth(SizedSource fixed, List<SizedSource> variable) {
        IntervalsSource fixedSource(boolean grouped) {
            return withoutExpanding(grouped ? fixed.source() : fixed.ungrouped());
        }

        /**
         * Built without grouping, and only where needed, since that can fail with too many disjunctions to expand.
         */
        IntervalsSource variableSource() {
            return withoutExpanding(Intervals.or(SizedSource.ungrouped(variable)));
        }
    }

    /**
     * Lucene pulls up a disjunction into its alternatives, but does not expand the disjunctions within them. A
     * disjunction of a single alternative, e.g. after removing equal ones, is that alternative, which would be
     * expanded, so this wraps it, unless it is itself a disjunction of alternatives.
     */
    static IntervalsSource withoutExpanding(IntervalsSource disjunction) {
        IntervalsSource wrapped = new UnexpandedIntervalsSource(disjunction);
        // Intervals.or flattens a disjunction into its alternatives
        return Intervals.or(disjunction, wrapped).pullUpDisjunctions().size() > 2 ? disjunction : wrapped;
    }

    /**
     * Returns the intervals of the wrapped source unchanged, including their width that gaps are computed from, but
     * is not expanded by Lucene.
     */
    private static class UnexpandedIntervalsSource extends IntervalsSource {
        private final IntervalsSource in;

        UnexpandedIntervalsSource(IntervalsSource in) {
            this.in = in;
        }

        @Override
        public IntervalIterator intervals(String field, LeafReaderContext ctx) throws IOException {
            return in.intervals(field, ctx);
        }

        @Override
        public IntervalMatchesIterator matches(String field, LeafReaderContext ctx, int doc) throws IOException {
            return in.matches(field, ctx, doc);
        }

        @Override
        public void visit(String field, QueryVisitor visitor) {
            in.visit(field, visitor);
        }

        @Override
        public int minExtent() {
            return in.minExtent();
        }

        @Override
        public Collection<IntervalsSource> pullUpDisjunctions() {
            return List.of(this);
        }

        @Override
        public boolean equals(Object other) {
            return other instanceof UnexpandedIntervalsSource that && in.equals(that.in);
        }

        @Override
        public int hashCode() {
            return Objects.hash(UnexpandedIntervalsSource.class, in);
        }

        @Override
        public String toString() {
            return "UNEXPANDED(" + in + ")";
        }
    }

    public abstract void extractFields(Set<String> fields);

    @Override
    public abstract int hashCode();

    @Override
    public abstract boolean equals(Object other);

    /**
     * Rejects patterns longer than {@link IndexSettings#MAX_REGEX_LENGTH_SETTING} before compilation is attempted.
     */
    protected static void checkRegexLength(String pattern, String ruleName, SearchExecutionContext context) {
        final int maxAllowedRegexLength = context.getIndexSettings().getMaxRegexLength();
        if (pattern.length() > maxAllowedRegexLength) {
            throw new IllegalArgumentException(
                "The length of ["
                    + pattern.length()
                    + "] used in the ["
                    + ruleName
                    + "] rule of the Intervals Query request has exceeded the allowed maximum of ["
                    + maxAllowedRegexLength
                    + "]. This maximum can be set by changing the ["
                    + IndexSettings.MAX_REGEX_LENGTH_SETTING.getKey()
                    + "] index level setting."
            );
        }
    }

    public static IntervalsSourceProvider fromXContent(XContentParser parser) throws IOException {
        assert parser.currentToken() == XContentParser.Token.FIELD_NAME;
        switch (parser.currentName()) {
            case "match":
                return Match.fromXContent(parser);
            case "any_of":
                return Disjunction.fromXContent(parser);
            case "all_of":
                return Combine.fromXContent(parser);
            case "prefix":
                return Prefix.fromXContent(parser);
            case "wildcard":
                return Wildcard.fromXContent(parser);
            case "fuzzy":
                return Fuzzy.fromXContent(parser);
            case "regexp":
                return Regexp.fromXContent(parser);
            case "range":
                return Range.fromXContent(parser);
            case "between":
                return Between.fromXContent(parser);
        }
        throw new ParsingException(
            parser.getTokenLocation(),
            "Unknown interval type ["
                + parser.currentName()
                + "], expecting one of [match, any_of, all_of, prefix, wildcard, regexp, range, between]"
        );
    }

    private static IntervalsSourceProvider parseInnerIntervals(XContentParser parser) throws IOException {
        if (parser.nextToken() != XContentParser.Token.FIELD_NAME) {
            throw new ParsingException(parser.getTokenLocation(), "Expected [FIELD_NAME] but got [" + parser.currentToken() + "]");
        }
        IntervalsSourceProvider isp = IntervalsSourceProvider.fromXContent(parser);
        if (parser.nextToken() != XContentParser.Token.END_OBJECT) {
            throw new ParsingException(parser.getTokenLocation(), "Expected [END_OBJECT] but got [" + parser.currentToken() + "]");
        }
        return isp;
    }

    private static TextFamilyFieldType useField(MappedFieldType fieldType) {
        if (fieldType instanceof TextFamilyFieldType) {
            return (TextFamilyFieldType) fieldType;
        }
        throw new IllegalArgumentException(
            "Can only use interval queries on text fields - not on ["
                + fieldType.name()
                + "] which is of type ["
                + fieldType.typeName()
                + "]"
        );
    }

    public static class Match extends IntervalsSourceProvider {

        public static final String NAME = "match";

        private final String query;
        private final int maxGaps;
        private final boolean ordered;
        private final String analyzer;
        private final IntervalFilter filter;
        private final String useField;

        public Match(String query, int maxGaps, boolean ordered, String analyzer, IntervalFilter filter, String useField) {
            this.query = query;
            this.maxGaps = maxGaps;
            this.ordered = ordered;
            this.analyzer = analyzer;
            this.filter = filter;
            this.useField = useField;
        }

        public Match(StreamInput in) throws IOException {
            this.query = in.readString();
            this.maxGaps = in.readVInt();
            this.ordered = in.readBoolean();
            this.analyzer = in.readOptionalString();
            this.filter = in.readOptionalWriteable(IntervalFilter::new);
            this.useField = in.readOptionalString();
        }

        private static SizedSource intervals(
            TextFamilyFieldType fieldType,
            String text,
            int maxGaps,
            boolean ordered,
            NamedAnalyzer analyzer,
            SearchExecutionContext context
        ) throws IOException {
            IntervalBuilder builder = new IntervalBuilder(fieldType.name(), analyzer, context.getCircuitBreaker()) {
                @Override
                protected IntervalsSource termIntervals(BytesRef term) {
                    return fieldType.termIntervals(term, context);
                }
            };
            return builder.analyzeTextWithWidth(text, maxGaps, ordered);
        }

        @Override
        public IntervalsSource getSource(SearchExecutionContext context, TextFamilyFieldType fieldType) throws IOException {
            return getSizedSource(context, fieldType).source();
        }

        @Override
        SizedSource getSizedSource(SearchExecutionContext context, TextFamilyFieldType fieldType) throws IOException {
            NamedAnalyzer analyzer = null;
            if (this.analyzer != null) {
                analyzer = context.getIndexAnalyzers().get(this.analyzer);
            }
            if (useField != null) {
                fieldType = useField(context.getFieldType(useField));
            }
            if (analyzer == null) {
                analyzer = fieldType.getTextSearchInfo().searchAnalyzer();
            }
            SizedSource sized = intervals(fieldType, query, maxGaps, ordered, analyzer, context);
            IntervalsSource source = sized.source();
            if (useField != null) {
                source = Intervals.fixField(useField, source);
            }
            if (filter != null) {
                return SizedSource.variable(filter.filter(source, context, fieldType));
            }
            return new SizedSource(source, sized.width());
        }

        @Override
        public void extractFields(Set<String> fields) {
            if (useField != null) {
                fields.add(useField);
            }
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) return true;
            if (o == null || getClass() != o.getClass()) return false;
            Match match = (Match) o;
            return maxGaps == match.maxGaps
                && ordered == match.ordered
                && Objects.equals(query, match.query)
                && Objects.equals(filter, match.filter)
                && Objects.equals(useField, match.useField)
                && Objects.equals(analyzer, match.analyzer);
        }

        @Override
        public int hashCode() {
            return Objects.hash(query, maxGaps, ordered, analyzer, filter, useField);
        }

        @Override
        public String getWriteableName() {
            return NAME;
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            out.writeString(query);
            out.writeVInt(maxGaps);
            out.writeBoolean(ordered);
            out.writeOptionalString(analyzer);
            out.writeOptionalWriteable(filter);
            out.writeOptionalString(useField);
        }

        @Override
        public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
            builder.field(NAME);
            builder.startObject();
            builder.field("query", query);
            builder.field("max_gaps", maxGaps);
            builder.field("ordered", ordered);
            if (analyzer != null) {
                builder.field("analyzer", analyzer);
            }
            if (filter != null) {
                builder.field("filter", filter);
            }
            if (useField != null) {
                builder.field("use_field", useField);
            }
            return builder.endObject();
        }

        private static final ConstructingObjectParser<Match, Void> PARSER = new ConstructingObjectParser<>(NAME, args -> {
            String query = (String) args[0];
            int max_gaps = (args[1] == null ? -1 : (Integer) args[1]);
            boolean ordered = (args[2] != null && (boolean) args[2]);
            String analyzer = (String) args[3];
            IntervalFilter filter = (IntervalFilter) args[4];
            String useField = (String) args[5];
            return new Match(query, max_gaps, ordered, analyzer, filter, useField);
        });
        static {
            PARSER.declareString(constructorArg(), new ParseField("query"));
            PARSER.declareInt(optionalConstructorArg(), new ParseField("max_gaps"));
            PARSER.declareBoolean(optionalConstructorArg(), new ParseField("ordered"));
            PARSER.declareString(optionalConstructorArg(), new ParseField("analyzer"));
            PARSER.declareObject(optionalConstructorArg(), (p, c) -> IntervalFilter.fromXContent(p), new ParseField("filter"));
            PARSER.declareString(optionalConstructorArg(), new ParseField("use_field"));
        }

        public static Match fromXContent(XContentParser parser) {
            return PARSER.apply(parser, null);
        }

        String getQuery() {
            return query;
        }

        int getMaxGaps() {
            return maxGaps;
        }

        boolean isOrdered() {
            return ordered;
        }

        String getAnalyzer() {
            return analyzer;
        }

        IntervalFilter getFilter() {
            return filter;
        }

        String getUseField() {
            return useField;
        }
    }

    public static class Disjunction extends IntervalsSourceProvider {

        public static final String NAME = "any_of";

        private final List<IntervalsSourceProvider> subSources;
        private final IntervalFilter filter;

        public Disjunction(List<IntervalsSourceProvider> subSources, IntervalFilter filter) {
            this.subSources = subSources;
            this.filter = filter;
        }

        public Disjunction(StreamInput in) throws IOException {
            this.subSources = in.readNamedWriteableCollectionAsList(IntervalsSourceProvider.class);
            this.filter = in.readOptionalWriteable(IntervalFilter::new);
        }

        @Override
        public IntervalsSource getSource(SearchExecutionContext ctx, TextFamilyFieldType fieldType) throws IOException {
            return getSizedSource(ctx, fieldType).source();
        }

        @Override
        SizedSource getSizedSource(SearchExecutionContext ctx, TextFamilyFieldType fieldType) throws IOException {
            List<SizedSource> sources = new ArrayList<>(subSources.size());
            if (filter != null) {
                // the filter needs all intervals of the alternatives
                for (IntervalsSourceProvider provider : subSources) {
                    sources.add(provider.getSizedSource(ctx, fieldType));
                }
                return SizedSource.variable(filter.filter(Intervals.or(SizedSource.ungrouped(sources)), ctx, fieldType));
            }
            collectAlternatives(ctx, fieldType, sources);
            return groupByWidth(sources);
        }

        /**
         * Collects the alternatives of this disjunction, flattening nested disjunctions without a filter into it.
         * Lucene flattens nested disjunctions itself, but not the width groups built by {@link #groupByWidth}, so
         * without this {@code any_of(P, Q, R)} and {@code any_of(any_of(P, Q), R)} would build unequal sources. An
         * unordered source deduplicates equal sub-sources so that each needs its own interval, and with unequal
         * sources a single occurrence of {@code P} could satisfy both. An {@code all_of} with a single sub-source and
         * no filter builds that sub-source unchanged, so it is looked through too.
         */
        private void collectAlternatives(SearchExecutionContext ctx, TextFamilyFieldType fieldType, List<SizedSource> alternatives)
            throws IOException {
            for (IntervalsSourceProvider provider : subSources) {
                while (provider instanceof Combine wrapper && wrapper.filter == null && wrapper.subSources.size() == 1) {
                    provider = wrapper.subSources.get(0);
                }
                if (provider instanceof Disjunction nested && nested.filter == null) {
                    nested.collectAlternatives(ctx, fieldType, alternatives);
                } else {
                    alternatives.add(provider.getSizedSource(ctx, fieldType));
                }
            }
        }

        /**
         * Combines alternatives into a disjunction, keeping alternatives that share a fixed width greater than one
         * together in a disjunction that Lucene does not split when it is nested in an unordered, ordered or
         * {@code max_gaps} source. Lucene already keeps alternatives of width one together. See
         * {@link IntervalsSourceProvider#getSizedSource}.
         */
        static SizedSource groupByWidth(List<SizedSource> alternatives) {
            Map<Integer, List<IntervalsSource>> fixedByWidth = new LinkedHashMap<>();
            List<IntervalsSource> others = new ArrayList<>();
            for (SizedSource alternative : alternatives) {
                if (alternative.width() > 1) {
                    fixedByWidth.computeIfAbsent(alternative.width(), w -> new ArrayList<>()).add(alternative.source());
                } else {
                    others.add(alternative.source());
                }
            }
            List<IntervalsSource> sources = new ArrayList<>(fixedByWidth.size() + others.size());
            boolean grouped = false;
            for (List<IntervalsSource> group : fixedByWidth.values()) {
                sources.add(group.size() == 1 ? group.get(0) : Intervals.or(false, group));
                grouped |= group.size() > 1;
            }
            sources.addAll(others);
            IntervalsSource source = Intervals.or(sources);

            int width = alternatives.isEmpty() ? SizedSource.VARIABLE_WIDTH : alternatives.get(0).width();
            boolean fixedPieces = alternatives.isEmpty() == false;
            for (SizedSource alternative : alternatives) {
                if (alternative.width() != width) {
                    width = SizedSource.VARIABLE_WIDTH;
                }
                fixedPieces &= alternative.fixedPieces();
                grouped |= alternative.grouped();
            }
            return new SizedSource(
                source,
                width,
                fixedPieces,
                SizedSource.ungroupedSupplier(grouped, () -> Intervals.or(SizedSource.ungrouped(alternatives))),
                fixedPieces ? null : piecesByWidth(alternatives)
            );
        }

        /**
         * Separates alternatives that split into fixed-width pieces from the others, if none of the latter can match a
         * single position.
         */
        private static PiecesByWidth piecesByWidth(List<SizedSource> alternatives) {
            List<SizedSource> fixed = new ArrayList<>(alternatives.size());
            List<SizedSource> variable = new ArrayList<>();
            for (SizedSource alternative : alternatives) {
                if (alternative.fixedPieces()) {
                    fixed.add(alternative);
                } else if (alternative.source().minExtent() > 1) {
                    variable.add(alternative);
                } else {
                    return null;
                }
            }
            if (fixed.isEmpty() || variable.isEmpty()) {
                return null;
            }
            return new PiecesByWidth(groupByWidth(fixed), variable);
        }

        @Override
        public void extractFields(Set<String> fields) {
            for (IntervalsSourceProvider provider : subSources) {
                provider.extractFields(fields);
            }
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) return true;
            if (o == null || getClass() != o.getClass()) return false;
            Disjunction that = (Disjunction) o;
            return Objects.equals(subSources, that.subSources) && Objects.equals(filter, that.filter);
        }

        @Override
        public int hashCode() {
            return Objects.hash(subSources, filter);
        }

        @Override
        public String getWriteableName() {
            return NAME;
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            out.writeNamedWriteableCollection(subSources);
            out.writeOptionalWriteable(filter);
        }

        @Override
        public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
            builder.startObject(NAME);
            builder.startArray("intervals");
            for (IntervalsSourceProvider provider : subSources) {
                builder.startObject();
                provider.toXContent(builder, params);
                builder.endObject();
            }
            builder.endArray();
            if (filter != null) {
                builder.field("filter", filter);
            }
            return builder.endObject();
        }

        @SuppressWarnings("unchecked")
        private static final ConstructingObjectParser<Disjunction, Void> PARSER = new ConstructingObjectParser<>(NAME, args -> {
            List<IntervalsSourceProvider> subSources = (List<IntervalsSourceProvider>) args[0];
            IntervalFilter filter = (IntervalFilter) args[1];
            return new Disjunction(subSources, filter);
        });
        static {
            PARSER.declareObjectArray(
                constructorArg(),
                (p, c) -> IntervalsSourceProvider.parseInnerIntervals(p),
                new ParseField("intervals")
            );
            PARSER.declareObject(optionalConstructorArg(), (p, c) -> IntervalFilter.fromXContent(p), new ParseField("filter"));
        }

        public static Disjunction fromXContent(XContentParser parser) throws IOException {
            return PARSER.parse(parser, null);
        }

        List<IntervalsSourceProvider> getSubSources() {
            return subSources;
        }

        IntervalFilter getFilter() {
            return filter;
        }
    }

    public static class Combine extends IntervalsSourceProvider {

        public static final String NAME = "all_of";

        private final List<IntervalsSourceProvider> subSources;
        private final boolean ordered;
        private final int maxGaps;
        private final IntervalFilter filter;

        public Combine(List<IntervalsSourceProvider> subSources, boolean ordered, int maxGaps, IntervalFilter filter) {
            this.subSources = subSources;
            this.ordered = ordered;
            this.maxGaps = maxGaps;
            this.filter = filter;
        }

        public Combine(StreamInput in) throws IOException {
            this.ordered = in.readBoolean();
            this.subSources = in.readNamedWriteableCollectionAsList(IntervalsSourceProvider.class);
            this.maxGaps = in.readInt();
            this.filter = in.readOptionalWriteable(IntervalFilter::new);
        }

        @Override
        public IntervalsSource getSource(SearchExecutionContext ctx, TextFamilyFieldType fieldType) throws IOException {
            return getSizedSource(ctx, fieldType).source();
        }

        /**
         * Builds the combination, keeping the alternatives of its sub-sources grouped by width only where that cannot
         * lose matches.
         * <p>
         * A combination only returns its minimal intervals, and grouping only keeps the minimal intervals over all
         * alternatives of a group rather than over each alternative. When every sub-source splits into fixed-width
         * pieces, the intervals that grouping hides contain one that it keeps with the same pieces, so they are not
         * minimal and have more gaps, and nothing is lost. With a sub-source of variable width, a hidden interval can
         * be the one that a filter, a phrase or {@code max_gaps} needs, e.g. in {@code a a e b b x x f e f c} with
         * {@code max_gaps: 2} over {@code any_of("a a", "b b")}, {@code c} and an ordered {@code e}...{@code f},
         * {@code [3,10]} has 3 gaps and hides {@code [0,10]}, which has 2. A filter needs all intervals of what it
         * filters. In these cases we build the sub-sources without grouping, as before. An enclosing combination makes
         * the same decision about this one, which only reports fixed-width pieces if it is a block. Under
         * {@code max_gaps}, this only applies to the combinations of alternatives that contain a variable-width piece,
         * and the others stay grouped, see {@link #combineByPieceWidth}.
         * <p>
         * An ordered or unordered combination also builds its sub-sources without grouping if any of them are equal
         * without grouping, see {@link #equalUngroupedSubSources}. Lucene 11 groups in all of these cases.
         */
        @Override
        SizedSource getSizedSource(SearchExecutionContext ctx, TextFamilyFieldType fieldType) throws IOException {
            List<SizedSource> sized = new ArrayList<>(subSources.size());
            boolean fixedPieces = true;
            for (IntervalsSourceProvider provider : subSources) {
                SizedSource sub = provider.getSizedSource(ctx, fieldType);
                sized.add(sub);
                fixedPieces &= sub.fixedPieces();
            }
            if (filter != null) {
                IntervalsSource source = IntervalBuilder.combineSources(SizedSource.ungrouped(sized), maxGaps, ordered);
                return SizedSource.variable(filter.filter(source, ctx, fieldType));
            }
            if (sized.size() == 1) {
                // builds the sub-source unchanged
                return sized.get(0);
            }
            boolean isBlock = ordered && maxGaps == 0;
            if (sized.size() > 1) {
                List<IntervalsSource> ungroupedSubSources = null;
                if (fixedPieces == false) {
                    IntervalsSource byPieceWidth = isBlock || maxGaps < 0 ? null : combineByPieceWidth(sized, maxGaps, ordered);
                    if (byPieceWidth != null) {
                        Supplier<IntervalsSource> ungrouped = SizedSource.ungroupedSupplier(
                            true,
                            () -> IntervalBuilder.combineSources(SizedSource.ungrouped(sized), maxGaps, ordered)
                        );
                        return new SizedSource(byPieceWidth, SizedSource.VARIABLE_WIDTH, false, ungrouped);
                    }
                    ungroupedSubSources = SizedSource.ungrouped(sized);
                } else if (isBlock == false) {
                    ungroupedSubSources = equalUngroupedSubSources(sized);
                }
                if (ungroupedSubSources != null) {
                    fixedPieces = false;
                    for (int i = 0; i < sized.size(); i++) {
                        SizedSource sub = sized.get(i);
                        if (sub.grouped()) {
                            sized.set(i, new SizedSource(ungroupedSubSources.get(i), sub.width(), sub.fixedPieces(), null));
                        }
                    }
                }
            }
            List<IntervalsSource> ss = new ArrayList<>(sized.size());
            // an ordered combination without gaps is a block of its sub-sources, so its width is their sum
            long width = 0;
            boolean grouped = false;
            for (SizedSource sub : sized) {
                ss.add(sub.source());
                width = sub.isFixedWidth() && width >= 0 ? width + sub.width() : SizedSource.VARIABLE_WIDTH;
                grouped |= sub.grouped();
            }
            IntervalsSource source = IntervalBuilder.combineSources(ss, maxGaps, ordered);
            Supplier<IntervalsSource> ungrouped = SizedSource.ungroupedSupplier(
                grouped,
                () -> IntervalBuilder.combineSources(SizedSource.ungrouped(sized), maxGaps, ordered)
            );
            if (isBlock == false) {
                return new SizedSource(source, SizedSource.VARIABLE_WIDTH, false, ungrouped);
            }
            if (width <= 0 || width > Integer.MAX_VALUE) {
                return new SizedSource(source, SizedSource.VARIABLE_WIDTH, fixedPieces, ungrouped);
            }
            return new SizedSource(source, (int) width, true, ungrouped);
        }

        /**
         * Builds a {@code max_gaps} combination of sub-sources that do not all split into fixed-width pieces as one
         * combination of the alternatives that do, kept grouped, and others that expand every combination with a
         * variable-width piece, as Lucene 11 does. Lucene expands each of these into the pieces it would have
         * expanded the combination of the ungrouped sub-sources into, except that the pieces of the first one keep
         * their groups. Returns {@code null} if that keeps nothing grouped or could change which sub-sources Lucene
         * treats as equal, see {@link #equalUngroupedSubSources}.
         * <p>
         * With sub-sources {@code F1|V1} and {@code F2|V2}, where {@code F} are the alternatives that split into
         * fixed-width pieces and {@code V} the others, this builds {@code F1 F2} grouped, {@code V1 (F2|V2)} and
         * {@code F1 V2} ungrouped. Without this, a single variable-width alternative expands every group of every
         * sub-source, and the number of pieces goes from the product of the number of widths back to the product of
         * the number of alternatives.
         * <p>
         * Only a {@code max_gaps} combination expands its disjunctions when it is built. Others keep the
         * disjunctions, and only the minimal intervals over all their alternatives, unless an enclosing source
         * expands them, so they are built as one combination as before.
         */
        static IntervalsSource combineByPieceWidth(List<SizedSource> sized, int maxGaps, boolean ordered) {
            boolean grouped = false;
            for (SizedSource sub : sized) {
                if (sub.fixedPieces() == false && sub.pieces() == null) {
                    // every combination contains a variable-width piece of this sub-source
                    return null;
                }
                grouped |= sub.fixedPieces() ? sub.grouped() : sub.pieces().fixed().grouped();
            }
            if (grouped == false) {
                return null;
            }
            List<IntervalsSource> fixedGrouped = new ArrayList<>(sized.size());
            List<IntervalsSource> fixedUngrouped = new ArrayList<>(sized.size());
            for (SizedSource sub : sized) {
                fixedGrouped.add(sub.fixedPieces() ? sub.source() : sub.pieces().fixedSource(true));
                fixedUngrouped.add(sub.fixedPieces() ? sub.ungrouped() : sub.pieces().fixedSource(false));
            }
            List<IntervalsSource> ungrouped = SizedSource.ungrouped(sized);
            if (hasEqual(ungrouped) || hasEqual(fixedGrouped) || hasEqual(fixedUngrouped)) {
                return null;
            }
            List<IntervalsSource> combinations = new ArrayList<>();
            combinations.add(IntervalBuilder.combineSources(fixedGrouped, maxGaps, ordered));
            // the combinations whose first variable-width piece comes from the i-th sub-source
            for (int i = 0; i < sized.size(); i++) {
                SizedSource sub = sized.get(i);
                if (sub.fixedPieces()) {
                    continue;
                }
                List<IntervalsSource> subSources = new ArrayList<>(sized.size());
                subSources.addAll(fixedUngrouped.subList(0, i));
                subSources.add(sub.pieces().variableSource());
                subSources.addAll(ungrouped.subList(i + 1, sized.size()));
                if (hasEqual(subSources)) {
                    return null;
                }
                combinations.add(IntervalBuilder.combineSources(subSources, maxGaps, ordered));
            }
            return Intervals.or(combinations);
        }

        private static boolean hasEqual(List<IntervalsSource> sources) {
            return new HashSet<>(sources).size() < sources.size();
        }

        /**
         * Whether grouping can change which sub-sources are equal. Lucene replaces equal sub-sources of an ordered (if
         * adjacent) or unordered source with one source that needs a separate occurrence for each of them, and whose
         * width depends on which occurrences it picks. Grouping can make sub-sources unequal that are equal without
         * it, e.g. {@code any_of("a b c", "d e c")} and a phrase of {@code any_of("a b", "d e")} followed by
         * {@code c}, so that a single occurrence matches both, or a single occurrence that used to follow the other.
         * Next to equal sub-sources, it can also hide an interval that {@code max_gaps} needs, as for a sub-source
         * with a variable width. A block does not replace equal sub-sources.
         * <p>
         * Returns the sub-sources built without grouping if any of them are equal, or {@code null} otherwise.
         * <p>
         * This needs every sub-source built without grouping, so a sub-source with too many disjunctions to expand fails
         * here with the expansion error, as before grouping. Grouping it could be exact, but whether it equals a sibling
         * can only be told by expanding it, and otherwise the matches would depend on the clause limit.
         */
        private static List<IntervalsSource> equalUngroupedSubSources(List<SizedSource> sized) {
            if (sized.stream().noneMatch(SizedSource::grouped)) {
                return null;
            }
            List<IntervalsSource> ungrouped = SizedSource.ungrouped(sized);
            return new HashSet<>(ungrouped).size() < ungrouped.size() ? ungrouped : null;
        }

        @Override
        public void extractFields(Set<String> fields) {
            for (IntervalsSourceProvider provider : subSources) {
                provider.extractFields(fields);
            }
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) return true;
            if (o == null || getClass() != o.getClass()) return false;
            Combine combine = (Combine) o;
            return Objects.equals(subSources, combine.subSources)
                && ordered == combine.ordered
                && maxGaps == combine.maxGaps
                && Objects.equals(filter, combine.filter);
        }

        @Override
        public int hashCode() {
            return Objects.hash(subSources, ordered, maxGaps, filter);
        }

        @Override
        public String getWriteableName() {
            return NAME;
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            out.writeBoolean(ordered);
            out.writeNamedWriteableCollection(subSources);
            out.writeInt(maxGaps);
            out.writeOptionalWriteable(filter);
        }

        @Override
        public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
            builder.startObject(NAME);
            builder.field("ordered", ordered);
            builder.field("max_gaps", maxGaps);
            builder.startArray("intervals");
            for (IntervalsSourceProvider provider : subSources) {
                builder.startObject();
                provider.toXContent(builder, params);
                builder.endObject();
            }
            builder.endArray();
            if (filter != null) {
                builder.field("filter", filter);
            }
            return builder.endObject();
        }

        @SuppressWarnings("unchecked")
        static final ConstructingObjectParser<Combine, Void> PARSER = new ConstructingObjectParser<>(NAME, args -> {
            boolean ordered = (args[0] != null && (boolean) args[0]);
            List<IntervalsSourceProvider> subSources = (List<IntervalsSourceProvider>) args[1];
            Integer maxGaps = (args[2] == null ? -1 : (Integer) args[2]);
            IntervalFilter filter = (IntervalFilter) args[3];
            return new Combine(subSources, ordered, maxGaps, filter);
        });
        static {
            PARSER.declareBoolean(optionalConstructorArg(), new ParseField("ordered"));
            PARSER.declareObjectArray(
                constructorArg(),
                (p, c) -> IntervalsSourceProvider.parseInnerIntervals(p),
                new ParseField("intervals")
            );
            PARSER.declareInt(optionalConstructorArg(), new ParseField("max_gaps"));
            PARSER.declareObject(optionalConstructorArg(), (p, c) -> IntervalFilter.fromXContent(p), new ParseField("filter"));
        }

        public static Combine fromXContent(XContentParser parser) {
            return PARSER.apply(parser, null);
        }

        List<IntervalsSourceProvider> getSubSources() {
            return subSources;
        }

        boolean isOrdered() {
            return ordered;
        }

        int getMaxGaps() {
            return maxGaps;
        }

        IntervalFilter getFilter() {
            return filter;
        }
    }

    public static class Prefix extends IntervalsSourceProvider {

        public static final String NAME = "prefix";

        private final String prefix;
        private final String analyzer;
        private final String useField;

        public Prefix(String prefix, String analyzer, String useField) {
            this.prefix = prefix;
            this.analyzer = analyzer;
            this.useField = useField;
        }

        public Prefix(StreamInput in) throws IOException {
            this.prefix = in.readString();
            this.analyzer = in.readOptionalString();
            this.useField = in.readOptionalString();
        }

        @Override
        public IntervalsSource getSource(SearchExecutionContext context, TextFamilyFieldType fieldType) throws IOException {
            NamedAnalyzer analyzer = null;
            if (this.analyzer != null) {
                analyzer = context.getIndexAnalyzers().get(this.analyzer);
            }
            if (useField != null) {
                fieldType = useField(context.getFieldType(useField));
            }
            if (analyzer == null) {
                analyzer = fieldType.getTextSearchInfo().searchAnalyzer();
            }
            final BytesRef prefixTerm = analyzer.normalize(fieldType.name(), prefix);
            IntervalsSource source = fieldType.prefixIntervals(prefixTerm, context);
            if (useField != null) {
                source = Intervals.fixField(useField, source);
            }
            return source;
        }

        /** Matches single terms, so every interval spans exactly one position. */
        @Override
        SizedSource getSizedSource(SearchExecutionContext context, TextFamilyFieldType fieldType) throws IOException {
            return new SizedSource(getSource(context, fieldType), 1);
        }

        @Override
        public void extractFields(Set<String> fields) {
            if (useField != null) {
                fields.add(useField);
            }
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) return true;
            if (o == null || getClass() != o.getClass()) return false;
            Prefix prefix = (Prefix) o;
            return Objects.equals(this.prefix, prefix.prefix)
                && Objects.equals(analyzer, prefix.analyzer)
                && Objects.equals(useField, prefix.useField);
        }

        @Override
        public int hashCode() {
            return Objects.hash(prefix, analyzer, useField);
        }

        @Override
        public String getWriteableName() {
            return NAME;
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            out.writeString(prefix);
            out.writeOptionalString(analyzer);
            out.writeOptionalString(useField);
        }

        @Override
        public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
            builder.startObject(NAME);
            builder.field("prefix", prefix);
            if (analyzer != null) {
                builder.field("analyzer", analyzer);
            }
            if (useField != null) {
                builder.field("use_field", useField);
            }
            builder.endObject();
            return builder;
        }

        private static final ConstructingObjectParser<Prefix, Void> PARSER = new ConstructingObjectParser<>(NAME, args -> {
            String term = (String) args[0];
            String analyzer = (String) args[1];
            String useField = (String) args[2];
            return new Prefix(term, analyzer, useField);
        });
        static {
            PARSER.declareString(constructorArg(), new ParseField("prefix"));
            PARSER.declareString(optionalConstructorArg(), new ParseField("analyzer"));
            PARSER.declareString(optionalConstructorArg(), new ParseField("use_field"));
        }

        public static Prefix fromXContent(XContentParser parser) throws IOException {
            return PARSER.parse(parser, null);
        }

        String getPrefix() {
            return prefix;
        }

        String getAnalyzer() {
            return analyzer;
        }

        String getUseField() {
            return useField;
        }
    }

    public static class Wildcard extends IntervalsSourceProvider {

        public static final String NAME = "wildcard";

        private final String pattern;
        private final String analyzer;
        private final String useField;

        public Wildcard(String pattern, String analyzer, String useField) {
            this.pattern = pattern;
            this.analyzer = analyzer;
            this.useField = useField;
        }

        public Wildcard(StreamInput in) throws IOException {
            this.pattern = in.readString();
            this.analyzer = in.readOptionalString();
            this.useField = in.readOptionalString();
        }

        @Override
        public IntervalsSource getSource(SearchExecutionContext context, TextFamilyFieldType fieldType) {
            checkRegexLength(pattern, NAME, context);

            NamedAnalyzer analyzer = null;
            if (this.analyzer != null) {
                analyzer = context.getIndexAnalyzers().get(this.analyzer);
            }
            if (useField != null) {
                fieldType = useField(context.getFieldType(useField));
            }
            if (analyzer == null) {
                analyzer = fieldType.getTextSearchInfo().searchAnalyzer();
            }
            BytesRef normalizedPattern = analyzer.normalize(fieldType.name(), pattern);
            IntervalsSource source = fieldType.wildcardIntervals(normalizedPattern, context);
            if (useField != null) {
                source = Intervals.fixField(useField, source);
            }
            return source;
        }

        /** Matches single terms, so every interval spans exactly one position. */
        @Override
        SizedSource getSizedSource(SearchExecutionContext context, TextFamilyFieldType fieldType) throws IOException {
            return new SizedSource(getSource(context, fieldType), 1);
        }

        @Override
        public void extractFields(Set<String> fields) {
            if (useField != null) {
                fields.add(useField);
            }
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) return true;
            if (o == null || getClass() != o.getClass()) return false;
            Wildcard wildcard = (Wildcard) o;
            return Objects.equals(pattern, wildcard.pattern)
                && Objects.equals(analyzer, wildcard.analyzer)
                && Objects.equals(useField, wildcard.useField);
        }

        @Override
        public int hashCode() {
            return Objects.hash(pattern, analyzer, useField);
        }

        @Override
        public String getWriteableName() {
            return NAME;
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            out.writeString(pattern);
            out.writeOptionalString(analyzer);
            out.writeOptionalString(useField);
        }

        @Override
        public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
            builder.startObject(NAME);
            builder.field("pattern", pattern);
            if (analyzer != null) {
                builder.field("analyzer", analyzer);
            }
            if (useField != null) {
                builder.field("use_field", useField);
            }
            builder.endObject();
            return builder;
        }

        private static final ConstructingObjectParser<Wildcard, Void> PARSER = new ConstructingObjectParser<>(NAME, args -> {
            String term = (String) args[0];
            String analyzer = (String) args[1];
            String useField = (String) args[2];
            return new Wildcard(term, analyzer, useField);
        });
        static {
            PARSER.declareString(constructorArg(), new ParseField("pattern"));
            PARSER.declareString(optionalConstructorArg(), new ParseField("analyzer"));
            PARSER.declareString(optionalConstructorArg(), new ParseField("use_field"));
        }

        public static Wildcard fromXContent(XContentParser parser) throws IOException {
            return PARSER.parse(parser, null);
        }

        String getPattern() {
            return pattern;
        }

        String getAnalyzer() {
            return analyzer;
        }

        String getUseField() {
            return useField;
        }
    }

    public static class Regexp extends IntervalsSourceProvider implements VersionedNamedWriteable {

        public static final String NAME = "regexp";

        private final String pattern;
        private final String analyzer;
        private final String useField;

        public Regexp(String pattern, String analyzer, String useField) {
            this.pattern = pattern;
            this.analyzer = analyzer;
            this.useField = useField;
        }

        public Regexp(StreamInput in) throws IOException {
            this.pattern = in.readString();
            this.analyzer = in.readOptionalString();
            this.useField = in.readOptionalString();
        }

        @Override
        @SuppressForbidden(reason = "TODO: replace with manual depth tracking before the overflow occurs")
        public IntervalsSource getSource(SearchExecutionContext context, TextFamilyFieldType fieldType) {
            checkRegexLength(pattern, NAME, context);

            NamedAnalyzer analyzer = null;
            if (this.analyzer != null) {
                analyzer = context.getIndexAnalyzers().get(this.analyzer);
            }
            if (useField != null) {
                fieldType = useField(context.getFieldType(useField));
            }
            if (analyzer == null) {
                analyzer = fieldType.getTextSearchInfo().searchAnalyzer();
            }
            BytesRef normalizedPattern = analyzer.normalize(fieldType.name(), pattern);
            IntervalsSource source;
            try {
                source = fieldType.regexpIntervals(normalizedPattern, context);
            } catch (StackOverflowError e) { // TODO: unsafe - replace with manual depth tracking
                throw new QueryShardException(
                    context,
                    "The [{}] rule of the Intervals Query request has a pattern that is too deeply nested",
                    NAME
                );
            }
            if (useField != null) {
                source = Intervals.fixField(useField, source);
            }
            return source;
        }

        /** Matches single terms, so every interval spans exactly one position. */
        @Override
        SizedSource getSizedSource(SearchExecutionContext context, TextFamilyFieldType fieldType) throws IOException {
            return new SizedSource(getSource(context, fieldType), 1);
        }

        @Override
        public void extractFields(Set<String> fields) {
            if (useField != null) {
                fields.add(useField);
            }
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) return true;
            if (o == null || getClass() != o.getClass()) return false;
            Regexp regexp = (Regexp) o;
            return Objects.equals(pattern, regexp.pattern)
                && Objects.equals(analyzer, regexp.analyzer)
                && Objects.equals(useField, regexp.useField);
        }

        @Override
        public int hashCode() {
            return Objects.hash(pattern, analyzer, useField);
        }

        @Override
        public String getWriteableName() {
            return NAME;
        }

        @Override
        public TransportVersion getMinimalSupportedVersion() {
            return TransportVersion.minimumCompatible();
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            out.writeString(pattern);
            out.writeOptionalString(analyzer);
            out.writeOptionalString(useField);
        }

        @Override
        public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
            builder.startObject(NAME);
            builder.field("pattern", pattern);
            if (analyzer != null) {
                builder.field("analyzer", analyzer);
            }
            if (useField != null) {
                builder.field("use_field", useField);
            }
            builder.endObject();
            return builder;
        }

        private static final ConstructingObjectParser<Regexp, Void> PARSER = new ConstructingObjectParser<>(NAME, args -> {
            String term = (String) args[0];
            String analyzer = (String) args[1];
            String useField = (String) args[2];
            return new Regexp(term, analyzer, useField);
        });
        static {
            PARSER.declareString(constructorArg(), new ParseField("pattern"));
            PARSER.declareString(optionalConstructorArg(), new ParseField("analyzer"));
            PARSER.declareString(optionalConstructorArg(), new ParseField("use_field"));
        }

        public static Regexp fromXContent(XContentParser parser) throws IOException {
            return PARSER.parse(parser, null);
        }

        String getPattern() {
            return pattern;
        }

        String getAnalyzer() {
            return analyzer;
        }

        String getUseField() {
            return useField;
        }
    }

    public static class Fuzzy extends IntervalsSourceProvider {

        public static final String NAME = "fuzzy";

        private final String term;
        private final int prefixLength;
        private final boolean transpositions;
        private final Fuzziness fuzziness;
        private final String analyzer;
        private final String useField;

        public Fuzzy(String term, int prefixLength, boolean transpositions, Fuzziness fuzziness, String analyzer, String useField) {
            this.term = term;
            this.prefixLength = prefixLength;
            this.transpositions = transpositions;
            this.fuzziness = fuzziness;
            this.analyzer = analyzer;
            this.useField = useField;
        }

        public Fuzzy(StreamInput in) throws IOException {
            this.term = in.readString();
            this.prefixLength = in.readVInt();
            this.transpositions = in.readBoolean();
            this.fuzziness = new Fuzziness(in);
            this.analyzer = in.readOptionalString();
            this.useField = in.readOptionalString();
        }

        @Override
        public IntervalsSource getSource(SearchExecutionContext context, TextFamilyFieldType fieldType) {
            NamedAnalyzer analyzer = null;
            if (this.analyzer != null) {
                analyzer = context.getIndexAnalyzers().get(this.analyzer);
            }
            if (useField != null) {
                fieldType = useField(context.getFieldType(useField));
            }
            if (analyzer == null) {
                analyzer = fieldType.getTextSearchInfo().searchAnalyzer();
            }
            // Fuzzy queries only work with unicode content so it's legal to call utf8ToString here.
            String normalizedTerm = analyzer.normalize(fieldType.name(), term).utf8ToString();
            IntervalsSource source = fieldType.fuzzyIntervals(
                normalizedTerm,
                fuzziness.asDistance(term),
                prefixLength,
                transpositions,
                context
            );
            if (useField != null) {
                source = Intervals.fixField(useField, source);
            }
            return source;
        }

        /** Matches single terms, so every interval spans exactly one position. */
        @Override
        SizedSource getSizedSource(SearchExecutionContext context, TextFamilyFieldType fieldType) throws IOException {
            return new SizedSource(getSource(context, fieldType), 1);
        }

        @Override
        public void extractFields(Set<String> fields) {
            if (useField != null) {
                fields.add(useField);
            }
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) return true;
            if (o == null || getClass() != o.getClass()) return false;
            Fuzzy fuzzy = (Fuzzy) o;
            return prefixLength == fuzzy.prefixLength
                && transpositions == fuzzy.transpositions
                && Objects.equals(term, fuzzy.term)
                && Objects.equals(fuzziness, fuzzy.fuzziness)
                && Objects.equals(analyzer, fuzzy.analyzer)
                && Objects.equals(useField, fuzzy.useField);
        }

        @Override
        public int hashCode() {
            return Objects.hash(term, prefixLength, transpositions, fuzziness, analyzer, useField);
        }

        @Override
        public String getWriteableName() {
            return NAME;
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            out.writeString(term);
            out.writeVInt(prefixLength);
            out.writeBoolean(transpositions);
            fuzziness.writeTo(out);
            out.writeOptionalString(analyzer);
            out.writeOptionalString(useField);
        }

        @Override
        public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
            builder.startObject(NAME);
            builder.field("term", term);
            builder.field("prefix_length", prefixLength);
            builder.field("transpositions", transpositions);
            fuzziness.toXContent(builder, params);
            if (analyzer != null) {
                builder.field("analyzer", analyzer);
            }
            if (useField != null) {
                builder.field("use_field", useField);
            }
            builder.endObject();
            return builder;
        }

        private static final ConstructingObjectParser<Fuzzy, Void> PARSER = new ConstructingObjectParser<>(NAME, args -> {
            String term = (String) args[0];
            int prefixLength = (args[1] == null) ? FuzzyQueryBuilder.DEFAULT_PREFIX_LENGTH : (int) args[1];
            boolean transpositions = (args[2] == null) ? FuzzyQueryBuilder.DEFAULT_TRANSPOSITIONS : (boolean) args[2];
            Fuzziness fuzziness = (args[3] == null) ? FuzzyQueryBuilder.DEFAULT_FUZZINESS : (Fuzziness) args[3];
            String analyzer = (String) args[4];
            String useField = (String) args[5];
            return new Fuzzy(term, prefixLength, transpositions, fuzziness, analyzer, useField);
        });
        static {
            PARSER.declareString(constructorArg(), new ParseField("term"));
            PARSER.declareInt(optionalConstructorArg(), new ParseField("prefix_length"));
            PARSER.declareBoolean(optionalConstructorArg(), new ParseField("transpositions"));
            PARSER.declareField(optionalConstructorArg(), (p, c) -> Fuzziness.parse(p), Fuzziness.FIELD, ObjectParser.ValueType.VALUE);
            PARSER.declareString(optionalConstructorArg(), new ParseField("analyzer"));
            PARSER.declareString(optionalConstructorArg(), new ParseField("use_field"));
        }

        public static Fuzzy fromXContent(XContentParser parser) throws IOException {
            return PARSER.parse(parser, null);
        }

        String getTerm() {
            return term;
        }

        int getPrefixLength() {
            return prefixLength;
        }

        boolean isTranspositions() {
            return transpositions;
        }

        Fuzziness getFuzziness() {
            return fuzziness;
        }

        String getAnalyzer() {
            return analyzer;
        }

        String getUseField() {
            return useField;
        }
    }

    public static class Range extends IntervalsSourceProvider implements VersionedNamedWriteable {

        public static final String NAME = "range";

        private final String lowerTerm;
        private final String upperTerm;
        private final boolean includeLower;
        private final boolean includeUpper;
        private final String analyzer;
        private final String useField;

        public Range(String lowerTerm, String upperTerm, boolean includeLower, boolean includeUpper, String analyzer, String useField) {
            this.lowerTerm = lowerTerm;
            this.upperTerm = upperTerm;
            this.includeLower = includeLower;
            this.includeUpper = includeUpper;
            this.analyzer = analyzer;
            this.useField = useField;
        }

        public Range(StreamInput in) throws IOException {
            this.lowerTerm = in.readString();
            this.upperTerm = in.readString();
            this.includeLower = in.readBoolean();
            this.includeUpper = in.readBoolean();
            this.analyzer = in.readOptionalString();
            this.useField = in.readOptionalString();
        }

        @Override
        public IntervalsSource getSource(SearchExecutionContext context, TextFamilyFieldType fieldType) {
            NamedAnalyzer analyzer = null;
            if (this.analyzer != null) {
                analyzer = context.getIndexAnalyzers().get(this.analyzer);
            }
            if (useField != null) {
                fieldType = useField(context.getFieldType(useField));
            }
            if (analyzer == null) {
                analyzer = fieldType.getTextSearchInfo().searchAnalyzer();
            }
            BytesRef normalizedLowerTerm = analyzer.normalize(fieldType.name(), lowerTerm);
            BytesRef normalizedUpperTerm = analyzer.normalize(fieldType.name(), upperTerm);

            IntervalsSource source = fieldType.rangeIntervals(
                normalizedLowerTerm,
                normalizedUpperTerm,
                includeLower,
                includeUpper,
                context
            );
            if (useField != null) {
                source = Intervals.fixField(useField, source);
            }
            return source;
        }

        /** Matches single terms, so every interval spans exactly one position. */
        @Override
        SizedSource getSizedSource(SearchExecutionContext context, TextFamilyFieldType fieldType) throws IOException {
            return new SizedSource(getSource(context, fieldType), 1);
        }

        @Override
        public void extractFields(Set<String> fields) {
            if (useField != null) {
                fields.add(useField);
            }
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) return true;
            if (o == null || getClass() != o.getClass()) return false;
            Range range = (Range) o;
            return includeLower == range.includeLower
                && includeUpper == range.includeUpper
                && Objects.equals(lowerTerm, range.lowerTerm)
                && Objects.equals(upperTerm, range.upperTerm)
                && Objects.equals(analyzer, range.analyzer)
                && Objects.equals(useField, range.useField);
        }

        @Override
        public int hashCode() {
            return Objects.hash(lowerTerm, upperTerm, includeLower, includeUpper, analyzer, useField);
        }

        @Override
        public String getWriteableName() {
            return NAME;
        }

        @Override
        public TransportVersion getMinimalSupportedVersion() {
            return TransportVersion.minimumCompatible();
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            out.writeString(lowerTerm);
            out.writeString(upperTerm);
            out.writeBoolean(includeLower);
            out.writeBoolean(includeUpper);
            out.writeOptionalString(analyzer);
            out.writeOptionalString(useField);
        }

        @Override
        public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
            builder.startObject(NAME);
            if (includeLower) {
                builder.field("gte", lowerTerm);
            } else {
                builder.field("gt", lowerTerm);
            }
            if (includeUpper) {
                builder.field("lte", upperTerm);
            } else {
                builder.field("lt", upperTerm);
            }
            if (analyzer != null) {
                builder.field("analyzer", analyzer);
            }
            if (useField != null) {
                builder.field("use_field", useField);
            }
            builder.endObject();
            return builder;
        }

        private static final ConstructingObjectParser<Range, Void> PARSER = new ConstructingObjectParser<>(NAME, args -> {
            String gte = (String) args[0];
            String gt = (String) args[1];
            String lte = (String) args[2];
            String lt = (String) args[3];
            if ((gte == null && gt == null) || (gte != null && gt != null)) {
                throw new IllegalArgumentException("Either [gte] or [gt], one of them must be provided");
            }
            if ((lte == null && lt == null) || (lte != null && lt != null)) {
                throw new IllegalArgumentException("Either [lte] or [lt], one of them must be provided");
            }
            boolean includeLower = gte != null ? true : false;
            String lowerTerm = gte != null ? gte : gt;
            boolean includeUpper = lte != null ? true : false;
            String upperTerm = lte != null ? lte : lt;
            String analyzer = (String) args[4];
            String useField = (String) args[5];
            return new Range(lowerTerm, upperTerm, includeLower, includeUpper, analyzer, useField);
        });

        static {
            PARSER.declareString(optionalConstructorArg(), new ParseField("gte"));
            PARSER.declareString(optionalConstructorArg(), new ParseField("gt"));
            PARSER.declareString(optionalConstructorArg(), new ParseField("lte"));
            PARSER.declareString(optionalConstructorArg(), new ParseField("lt"));
            PARSER.declareString(optionalConstructorArg(), new ParseField("analyzer"));
            PARSER.declareString(optionalConstructorArg(), new ParseField("use_field"));
        }

        public static Range fromXContent(XContentParser parser) throws IOException {
            return PARSER.parse(parser, null);
        }

        String getLowerTerm() {
            return lowerTerm;
        }

        String getUpperTerm() {
            return upperTerm;
        }

        boolean getIncludeLower() {
            return includeLower;
        }

        boolean getIncludeUpper() {
            return includeUpper;
        }

        String getAnalyzer() {
            return analyzer;
        }

        String getUseField() {
            return useField;
        }
    }

    /**
     * Keeps the matches of a sub-rule that lie between two positions of the field, for example to find terms or phrases near
     * the start of a field, such as the first words of a title.
     * <p>
     * A match is kept if it starts at or after {@code start_position} and ends before {@code end_position}. Positions are
     * counted from the start of the field: for a field with multiple values, they keep counting across values.
     */
    public static class Between extends IntervalsSourceProvider implements VersionedNamedWriteable {

        public static final String NAME = "between";

        static final TransportVersion INTERVALS_BETWEEN_RULE = TransportVersion.fromName("intervals_between_rule");

        private static final ParseField START_POSITION_FIELD = new ParseField("start_position");
        private static final ParseField END_POSITION_FIELD = new ParseField("end_position");
        private static final ParseField INTERVALS_FIELD = new ParseField("intervals");

        private final IntervalsSourceProvider source;
        private final Integer startPosition;
        private final Integer endPosition;

        /**
         * @param startPosition the first position a match may start at, or {@code null} for the start of the field
         * @param endPosition the position a match must end before, or {@code null} for no limit
         */
        public Between(IntervalsSourceProvider source, @Nullable Integer startPosition, @Nullable Integer endPosition) {
            this.source = Objects.requireNonNull(source, "[" + NAME + "] requires [" + INTERVALS_FIELD.getPreferredName() + "]");
            if (startPosition == null && endPosition == null) {
                throw new IllegalArgumentException(
                    "["
                        + NAME
                        + "] requires at least one of ["
                        + START_POSITION_FIELD.getPreferredName()
                        + "] and ["
                        + END_POSITION_FIELD.getPreferredName()
                        + "]"
                );
            }
            checkNotNegative(START_POSITION_FIELD, startPosition);
            checkNotNegative(END_POSITION_FIELD, endPosition);
            if (startPosition != null && endPosition != null && endPosition < startPosition) {
                throw new IllegalArgumentException(
                    "["
                        + END_POSITION_FIELD.getPreferredName()
                        + "] of the ["
                        + NAME
                        + "] rule must be >= ["
                        + START_POSITION_FIELD.getPreferredName()
                        + "], got ["
                        + endPosition
                        + "] and ["
                        + startPosition
                        + "]"
                );
            }
            this.startPosition = startPosition;
            this.endPosition = endPosition;
        }

        private static void checkNotNegative(ParseField field, Integer value) {
            if (value != null && value < 0) {
                throw new IllegalArgumentException(
                    "[" + field.getPreferredName() + "] of the [" + NAME + "] rule must be >= 0, got [" + value + "]"
                );
            }
        }

        public Between(StreamInput in) throws IOException {
            this.source = in.readNamedWriteable(IntervalsSourceProvider.class);
            this.startPosition = in.readOptionalVInt();
            this.endPosition = in.readOptionalVInt();
        }

        @Override
        public IntervalsSource getSource(SearchExecutionContext context, TextFamilyFieldType fieldType) throws IOException {
            // the filter needs all intervals of its source, so it does not group alternatives, see getUngroupedSource
            return new BetweenIntervalsSource(
                source.getUngroupedSource(context, fieldType),
                startPosition == null ? 0 : startPosition,
                endPosition == null ? Integer.MAX_VALUE : endPosition
            );
        }

        @Override
        public void extractFields(Set<String> fields) {
            source.extractFields(fields);
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) return true;
            if (o == null || getClass() != o.getClass()) return false;
            Between that = (Between) o;
            return Objects.equals(startPosition, that.startPosition)
                && Objects.equals(endPosition, that.endPosition)
                && Objects.equals(source, that.source);
        }

        @Override
        public int hashCode() {
            return Objects.hash(source, startPosition, endPosition);
        }

        @Override
        public String getWriteableName() {
            return NAME;
        }

        @Override
        public TransportVersion getMinimalSupportedVersion() {
            return INTERVALS_BETWEEN_RULE;
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            if (out.getTransportVersion().supports(INTERVALS_BETWEEN_RULE) == false) {
                throw new IllegalArgumentException(
                    "the [" + NAME + "] intervals rule is not supported by all nodes of the cluster, upgrade them to use it"
                );
            }
            out.writeNamedWriteable(source);
            out.writeOptionalVInt(startPosition);
            out.writeOptionalVInt(endPosition);
        }

        @Override
        public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
            builder.startObject(NAME);
            if (startPosition != null) {
                builder.field(START_POSITION_FIELD.getPreferredName(), startPosition);
            }
            if (endPosition != null) {
                builder.field(END_POSITION_FIELD.getPreferredName(), endPosition);
            }
            builder.startObject(INTERVALS_FIELD.getPreferredName());
            source.toXContent(builder, params);
            builder.endObject();
            return builder.endObject();
        }

        private static final ConstructingObjectParser<Between, Void> PARSER = new ConstructingObjectParser<>(
            NAME,
            args -> new Between((IntervalsSourceProvider) args[0], (Integer) args[1], (Integer) args[2])
        );
        static {
            PARSER.declareObject(constructorArg(), (p, c) -> IntervalsSourceProvider.parseInnerIntervals(p), INTERVALS_FIELD);
            PARSER.declareInt(optionalConstructorArg(), START_POSITION_FIELD);
            PARSER.declareInt(optionalConstructorArg(), END_POSITION_FIELD);
        }

        public static Between fromXContent(XContentParser parser) throws IOException {
            return PARSER.parse(parser, null);
        }

        IntervalsSourceProvider getIntervals() {
            return source;
        }

        Integer getStartPosition() {
            return startPosition;
        }

        Integer getEndPosition() {
            return endPosition;
        }
    }

    /**
     * Keeps the intervals of a source that start at or after {@code start} and end before {@code end}, see {@link Between}.
     */
    static class BetweenIntervalsSource extends IntervalsSource {

        private final IntervalsSource in;
        private final int start;
        private final int end;

        BetweenIntervalsSource(IntervalsSource in, int start, int end) {
            this.in = Objects.requireNonNull(in);
            this.start = start;
            this.end = end;
        }

        @Override
        public IntervalIterator intervals(String field, LeafReaderContext ctx) throws IOException {
            IntervalIterator it = in.intervals(field, ctx);
            return it == null ? null : new BetweenIntervalIterator(it, start, end);
        }

        @Override
        public IntervalMatchesIterator matches(String field, LeafReaderContext ctx, int doc) throws IOException {
            IntervalMatchesIterator mi = in.matches(field, ctx, doc);
            if (mi == null) {
                return null;
            }
            BetweenIntervalMatchesIterator between = new BetweenIntervalMatchesIterator(mi, start, end);
            // a source returns null for a document without matches
            return between.advanceToNextMatch() ? between : null;
        }

        /**
         * Pulls the alternatives of a disjunction in the source up through this source, so that an enclosing ordered,
         * unordered or {@code max_gaps} source can combine each of them. Otherwise the disjunction only returns its
         * minimal intervals, and an interval of one alternative can hide the longer interval of another that the
         * enclosing source needs: in {@code a b c}, {@code a} hides {@code a b} that is next to {@code c}.
         */
        @Override
        public Collection<IntervalsSource> pullUpDisjunctions() {
            Collection<IntervalsSource> inner = in.pullUpDisjunctions();
            if (inner.size() == 1) {
                return List.of(this);
            }
            List<IntervalsSource> pulledUp = new ArrayList<>(inner.size());
            for (IntervalsSource source : inner) {
                pulledUp.add(new BetweenIntervalsSource(source, start, end));
            }
            return pulledUp;
        }

        @Override
        public void visit(String field, QueryVisitor visitor) {
            in.visit(field, visitor);
        }

        @Override
        public int minExtent() {
            return in.minExtent();
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) return true;
            if (o == null || getClass() != o.getClass()) return false;
            BetweenIntervalsSource that = (BetweenIntervalsSource) o;
            return start == that.start && end == that.end && in.equals(that.in);
        }

        @Override
        public int hashCode() {
            return Objects.hash(in, start, end);
        }

        @Override
        public String toString() {
            return "BETWEEN/" + start + "/" + end + "(" + in + ")";
        }
    }

    /**
     * Returns the intervals of an iterator that start at or after {@code start} and end before {@code end}. Intervals come in
     * order of their start, so it moves on to the next document as soon as an interval starts at or after {@code end}, rather
     * than reading all the intervals of the document.
     */
    private static class BetweenIntervalIterator extends IntervalIterator {

        private final IntervalIterator in;
        private final int start;
        private final int end;
        private boolean exhausted;

        BetweenIntervalIterator(IntervalIterator in, int start, int end) {
            this.in = in;
            this.start = start;
            this.end = end;
        }

        @Override
        public int start() {
            return exhausted ? NO_MORE_INTERVALS : in.start();
        }

        @Override
        public int end() {
            return exhausted ? NO_MORE_INTERVALS : in.end();
        }

        @Override
        public int gaps() {
            return in.gaps();
        }

        @Override
        public int width() {
            // an enclosing source counts the positions of an interval outside of its width as gaps
            return in.width();
        }

        @Override
        public int nextInterval() throws IOException {
            if (exhausted) {
                return NO_MORE_INTERVALS;
            }
            int intervalStart;
            while ((intervalStart = in.nextInterval()) != NO_MORE_INTERVALS && intervalStart < end) {
                if (intervalStart >= start && in.end() < end) {
                    return intervalStart;
                }
            }
            exhausted = true;
            return NO_MORE_INTERVALS;
        }

        @Override
        public float matchCost() {
            return in.matchCost();
        }

        @Override
        public int docID() {
            return in.docID();
        }

        @Override
        public int nextDoc() throws IOException {
            exhausted = false;
            return in.nextDoc();
        }

        @Override
        public int advance(int target) throws IOException {
            exhausted = false;
            return in.advance(target);
        }

        @Override
        public long cost() {
            return in.cost();
        }
    }

    /**
     * Returns the matches of a matches iterator that start at or after {@code start} and end before {@code end}. Like
     * {@link BetweenIntervalIterator}, it stops at the first match that starts at or after {@code end}.
     */
    private static class BetweenIntervalMatchesIterator implements IntervalMatchesIterator {

        private final IntervalMatchesIterator in;
        private final int start;
        private final int end;
        private boolean exhausted;
        // whether the iterator is already on the match that the next call to next() returns
        private boolean positioned;

        BetweenIntervalMatchesIterator(IntervalMatchesIterator in, int start, int end) {
            this.in = in;
            this.start = start;
            this.end = end;
        }

        /**
         * Moves to the next match between {@code start} and {@code end}, and returns whether there is one. The next call to
         * {@link #next()} returns this match.
         */
        boolean advanceToNextMatch() throws IOException {
            positioned = moveToNextMatch();
            return positioned;
        }

        private boolean moveToNextMatch() throws IOException {
            if (exhausted) {
                return false;
            }
            while (in.next() && in.startPosition() < end) {
                if (in.startPosition() >= start && in.endPosition() < end) {
                    return true;
                }
            }
            exhausted = true;
            return false;
        }

        @Override
        public boolean next() throws IOException {
            if (positioned) {
                positioned = false;
                return true;
            }
            return moveToNextMatch();
        }

        @Override
        public int startPosition() {
            return in.startPosition();
        }

        @Override
        public int endPosition() {
            return in.endPosition();
        }

        @Override
        public int startOffset() throws IOException {
            return in.startOffset();
        }

        @Override
        public int endOffset() throws IOException {
            return in.endOffset();
        }

        @Override
        public MatchesIterator getSubMatches() throws IOException {
            return in.getSubMatches();
        }

        @Override
        public Query getQuery() {
            return in.getQuery();
        }

        @Override
        public int gaps() {
            return in.gaps();
        }

        @Override
        public int width() {
            return in.width();
        }
    }

    static class ScriptFilterSource extends FilteredIntervalsSource {

        final IntervalFilterScript script;
        IntervalFilterScript.Interval interval = new IntervalFilterScript.Interval();

        ScriptFilterSource(IntervalsSource in, String name, IntervalFilterScript script) {
            super("FILTER(" + name + ")", in);
            this.script = script;
        }

        @Override
        protected boolean accept(IntervalIterator it) {
            interval.setIterator(it);
            return script.execute(interval);
        }
    }

    public static class IntervalFilter implements ToXContentObject, Writeable {

        public static final String NAME = "filter";

        private final String type;
        private final IntervalsSourceProvider filter;
        private final Script script;

        public IntervalFilter(IntervalsSourceProvider filter, String type) {
            this.filter = filter;
            this.type = type.toLowerCase(Locale.ROOT);
            this.script = null;
        }

        IntervalFilter(Script script) {
            this.script = script;
            this.type = "script";
            this.filter = null;
        }

        public IntervalFilter(StreamInput in) throws IOException {
            this.type = in.readString();
            this.filter = in.readOptionalNamedWriteable(IntervalsSourceProvider.class);
            if (in.readBoolean()) {
                this.script = new Script(in);
            } else {
                this.script = null;
            }
        }

        public IntervalsSource filter(IntervalsSource input, SearchExecutionContext context, TextFamilyFieldType fieldType)
            throws IOException {
            if (script != null) {
                IntervalFilterScript ifs = context.compile(script, IntervalFilterScript.CONTEXT).newInstance();
                ifs._setCancellationCheck((context.searcher() instanceof ContextIndexSearcher cis) ? cis::checkCancelled : null);
                return new ScriptFilterSource(input, script.getIdOrCode(), ifs);
            }
            // the filter needs all intervals of its source, so it does not group alternatives, see getSizedSource
            IntervalsSource filterSource = filter.getUngroupedSource(context, fieldType);
            return switch (type) {
                case "containing" -> Intervals.containing(input, filterSource);
                case "contained_by" -> Intervals.containedBy(input, filterSource);
                case "not_containing" -> Intervals.notContaining(input, filterSource);
                case "not_contained_by" -> Intervals.notContainedBy(input, filterSource);
                case "overlapping" -> Intervals.overlapping(input, filterSource);
                case "not_overlapping" -> Intervals.nonOverlapping(input, filterSource);
                case "before" -> Intervals.before(input, filterSource);
                case "after" -> Intervals.after(input, filterSource);
                default -> throw new IllegalArgumentException("Unknown filter type [" + type + "]");
            };
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) return true;
            if (o == null || getClass() != o.getClass()) return false;
            IntervalFilter that = (IntervalFilter) o;
            return Objects.equals(type, that.type) && Objects.equals(script, that.script) && Objects.equals(filter, that.filter);
        }

        @Override
        public int hashCode() {
            return Objects.hash(type, filter, script);
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            out.writeString(type);
            out.writeOptionalNamedWriteable(filter);
            if (script == null) {
                out.writeBoolean(false);
            } else {
                out.writeBoolean(true);
                script.writeTo(out);
            }
        }

        @Override
        public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
            builder.startObject();
            if (filter != null) {
                builder.startObject(type);
                filter.toXContent(builder, params);
                builder.endObject();
            } else {
                builder.field(Script.SCRIPT_PARSE_FIELD.getPreferredName(), script);
            }
            builder.endObject();
            return builder;
        }

        public static IntervalFilter fromXContent(XContentParser parser) throws IOException {
            if (parser.nextToken() != XContentParser.Token.FIELD_NAME) {
                throw new ParsingException(parser.getTokenLocation(), "Expected [FIELD_NAME] but got [" + parser.currentToken() + "]");
            }
            String type = parser.currentName();
            if (Script.SCRIPT_PARSE_FIELD.match(type, parser.getDeprecationHandler())) {
                Script script = Script.parse(parser);
                if (parser.nextToken() != XContentParser.Token.END_OBJECT) {
                    throw new ParsingException(parser.getTokenLocation(), "Expected [END_OBJECT] but got [" + parser.currentToken() + "]");
                }
                return new IntervalFilter(script);
            }
            if (parser.nextToken() != XContentParser.Token.START_OBJECT) {
                throw new ParsingException(parser.getTokenLocation(), "Expected [START_OBJECT] but got [" + parser.currentToken() + "]");
            }
            if (parser.nextToken() != XContentParser.Token.FIELD_NAME) {
                throw new ParsingException(parser.getTokenLocation(), "Expected [FIELD_NAME] but got [" + parser.currentToken() + "]");
            }
            IntervalsSourceProvider intervals = IntervalsSourceProvider.fromXContent(parser);
            if (parser.nextToken() != XContentParser.Token.END_OBJECT) {
                throw new ParsingException(parser.getTokenLocation(), "Expected [END_OBJECT] but got [" + parser.currentToken() + "]");
            }
            if (parser.nextToken() != XContentParser.Token.END_OBJECT) {
                throw new ParsingException(parser.getTokenLocation(), "Expected [END_OBJECT] but got [" + parser.currentToken() + "]");
            }
            return new IntervalFilter(intervals, type);
        }

        String getType() {
            return type;
        }

        IntervalsSourceProvider getFilter() {
            return filter;
        }

        Script getScript() {
            return script;
        }
    }

}
