/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.search.lookup;

import org.apache.lucene.util.automaton.Automata;
import org.apache.lucene.util.automaton.CharacterRunAutomaton;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.compress.CompressorFactory;
import org.elasticsearch.common.compress.NotXContentException;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.util.CollectionUtils;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.common.xcontent.support.XContentMapValues;
import org.elasticsearch.xcontent.XContent;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentParserConfiguration;
import org.elasticsearch.xcontent.XContentType;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Arrays;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;

/**
 * Implements source filtering based on a list of included and excluded fields.  To use,
 * construct a SourceFilter and pass it to {@link Source#filter(SourceFilter)}
 */
public final class SourceFilter {

    private Function<Map<String, Object>, Map<String, Object>> mapFilter = null;
    private Function<Source, Source> bytesFilter = null;

    private final boolean canFilterBytes;
    private final boolean empty;
    private final String[] includes;
    private final String[] excludes;
    private CharacterRunAutomaton includeAut;
    private CharacterRunAutomaton excludeAut;

    /**
     * Construct a new filter based on a list of includes and excludes
     * @param includes  an array of fields to include (may be null)
     * @param excludes  an array of fields to exclude (may be null)
     */
    public SourceFilter(String[] includes, String[] excludes) {
        this.includes = expandFilters(includes);
        this.excludes = expandFilters(excludes);
        // TODO: Remove this once we upgrade to Jackson 2.14. There is currently a bug
        // in exclude filtering if one of the excludes contains a wildcard '*'.
        // see https://github.com/FasterXML/jackson-core/pull/729
        boolean excludesHaveWildcard = Arrays.stream(this.excludes).anyMatch(field -> field.contains("*"));
        // The byte parser interprets backslash-dot as an escaped dot. Use map filtering to also match
        // literal backslashes before a path separator, including parents whose names end in a backslash.
        boolean hasBackslashBeforeDot = Arrays.stream(this.includes).anyMatch(field -> field.contains("\\."))
            || Arrays.stream(this.excludes).anyMatch(field -> field.contains("\\."));

        this.canFilterBytes = excludesHaveWildcard == false && hasBackslashBeforeDot == false;
        this.empty = CollectionUtils.isEmpty(this.includes) && CollectionUtils.isEmpty(this.excludes);
    }

    public String[] getIncludes() {
        return includes;
    }

    public String[] getExcludes() {
        return excludes;
    }

    /**
     * Checks if the given path matches at least one explicitly defined include pattern.
     * <p>
     * If no include patterns are defined, this method always returns {@code false}.
     *
     * @param fullPath the full path to evaluate
     * @return {@code true} if the path matches any explicitly defined include pattern,
     *         {@code false} otherwise
     */
    public boolean isExplicitlyIncluded(String fullPath) {
        if (includes.length == 0) {
            return false;
        }
        if (includeAut == null) {
            includeAut = compileFilterAutomaton(includes, new CharacterRunAutomaton(Automata.makeAnyString()), "include field");
        }
        int state = step(includeAut, fullPath, 0);
        return state != -1 && includeAut.isAccept(state);
    }

    /**
     * Determines whether the given full path should be filtered out.
     *
     * @param fullPath The full path to evaluate.
     * @param isObject Indicates if the path represents an object.
     * @return {@code true} if the path should be filtered out, {@code false} otherwise.
     */
    public boolean isPathFiltered(String fullPath, boolean isObject) {
        final boolean included;
        if (includes.length > 0) {
            if (includeAut == null) {
                includeAut = compileFilterAutomaton(includes, new CharacterRunAutomaton(Automata.makeAnyString()), "include field");
            }
            int state = step(includeAut, fullPath, 0);
            included = state != -1 && (isObject || includeAut.isAccept(state));
        } else {
            included = true;
        }

        if (excludes.length > 0) {
            if (excludeAut == null) {
                excludeAut = compileFilterAutomaton(excludes, new CharacterRunAutomaton(Automata.makeEmpty()), "exclude field");
            }
            int state = step(excludeAut, fullPath, 0);
            if (state != -1 && excludeAut.isAccept(state)) {
                return true;
            }
        }

        return included == false;
    }

    private static int step(CharacterRunAutomaton automaton, String key, int state) {
        // Step by code point, not UTF-16 char: the automaton is built over code points (see CharacterRunAutomaton#run).
        for (int i = 0; state != -1 && i < key.length();) {
            final int cp = key.codePointAt(i);
            state = automaton.step(state, cp);
            i += Character.charCount(cp);
        }
        return state;
    }

    /**
     * Filter a Source using its map representation
     */
    public Source filterMap(Source in) {
        if (this.empty) {
            return in;
        }
        if (mapFilter == null) {
            try {
                mapFilter = XContentMapValues.filter(includes, excludes);
            } catch (IllegalArgumentException e) {
                throw unableToFilterSource(e);
            }
        }
        return Source.fromMap(mapFilter.apply(in.source()), in.sourceContentType());
    }

    private static CharacterRunAutomaton compileFilterAutomaton(String[] patterns, CharacterRunAutomaton defaultValue, String kind) {
        try {
            return XContentMapValues.compileAutomaton(patterns, defaultValue, kind);
        } catch (IllegalArgumentException e) {
            throw unableToFilterSource(e);
        }
    }

    private static IllegalArgumentException unableToFilterSource(IllegalArgumentException e) {
        return new IllegalArgumentException("Unable to filter _source: " + e.getMessage(), e.getCause());
    }

    /**
     * Filter a Source using its bytes representation
     */
    public Source filterBytes(Source in) {
        if (this.empty) {
            return in;
        }
        if (bytesFilter == null) {
            bytesFilter = buildBytesFilter();
        }
        return bytesFilter.apply(in);
    }

    private Function<Source, Source> buildBytesFilter() {
        if (canFilterBytes == false) {
            return this::filterMap;
        }
        final XContentParserConfiguration parserConfig = XContentParserConfiguration.EMPTY.withFiltering(
            null,
            Set.copyOf(Arrays.asList(includes)),
            Set.copyOf(Arrays.asList(excludes)),
            true
        );
        return in -> {
            try {
                BytesReference sourceBytes = in.internalSourceRef();
                XContentType sourceType = in.sourceContentType();
                if (sourceType == null) {
                    // sourceContentType() sniffs without decompressing, so this is also null for a legacy deflate-compressed source,
                    // which can still be filtered once uncompressed. Try that before giving up.
                    try {
                        sourceBytes = CompressorFactory.uncompressIfNeeded(sourceBytes);
                        sourceType = XContentHelper.xContentType(sourceBytes);
                    } catch (NotXContentException e) {
                        sourceType = null;
                    }
                    if (sourceType == null) {
                        // Genuinely not recognisable as xcontent even after decompression, e.g. YAML stored without its leading
                        // "---": there is nothing to filter, as when _source is disabled.
                        return Source.empty(null);
                    }
                }
                BytesStreamOutput streamOutput = new BytesStreamOutput(1024);
                XContent xContent = sourceType.xContent();
                XContentBuilder builder = new XContentBuilder(xContent, streamOutput);
                try (XContentParser parser = XContentHelper.createParserNotCompressed(parserConfig, sourceBytes, xContent.type())) {
                    if ((parser.currentToken() == null) && (parser.nextToken() == null)) {
                        return Source.empty(sourceType);
                    }
                    builder.copyCurrentStructure(parser);
                    return Source.fromBytes(BytesReference.bytes(builder));
                }
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        };
    }

    /**
     * Keep each literal pattern alongside its escaped-dot interpretation. For example, {@code foo\.bar} can match
     * {@code bar} under a parent named {@code foo\}, or a dotted path/field named {@code foo.bar}. Keeping both
     * preserves existing map-filter matches, especially exclusions. Deduplicate so rebuilding a filter from its
     * includes and excludes does not accumulate patterns.
     */
    private static String[] expandFilters(String[] filters) {
        if (filters == null) {
            return Strings.EMPTY_ARRAY;
        }
        Set<String> expanded = new LinkedHashSet<>();
        for (String filter : filters) {
            expanded.add(filter);
            expanded.add(normalizeFilter(filter));
        }
        return expanded.toArray(String[]::new);
    }

    /**
     * Build the escaped-dot interpretation without stripping standalone backslash segments or runs of literal
     * backslashes. The original literal interpretation is retained by {@link #expandFilters(String[])}.
     */
    private static String normalizeFilter(String filter) {
        if (filter.contains("\\.") == false) {
            return filter;
        }
        StringBuilder normalized = new StringBuilder(filter.length());
        for (int i = 0; i < filter.length(); i++) {
            if (filter.charAt(i) == '\\'
                && i > 0
                && filter.charAt(i - 1) != '.'
                && filter.charAt(i - 1) != '\\'
                && i + 1 < filter.length()
                && filter.charAt(i + 1) == '.') {
                continue;
            }
            normalized.append(filter.charAt(i));
        }
        return normalized.toString();
    }

    public boolean excludesAll() {
        return Arrays.asList(excludes).contains("*");
    }
}
