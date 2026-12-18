/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.analysis;

import org.apache.lucene.analysis.CharArraySet;
import org.apache.lucene.analysis.StopFilter;
import org.apache.lucene.analysis.TokenStream;
import org.apache.lucene.analysis.en.EnglishAnalyzer;
import org.apache.lucene.search.suggest.analyzing.SuggestStopFilter;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.env.Environment;
import org.elasticsearch.index.IndexSettings;

import java.util.Set;

public class StopTokenFilterFactory extends AbstractTokenFilterFactory {

    private final CharArraySet stopWords;

    private final boolean ignoreCase;

    private final boolean removeTrailing;

    private final Object sharingKey;

    public StopTokenFilterFactory(IndexSettings indexSettings, Environment env, String name, Settings settings) {
        super(name);
        this.ignoreCase = settings.getAsBoolean("ignore_case", false);
        this.removeTrailing = settings.getAsBoolean("remove_trailing", true);
        this.stopWords = Analysis.parseStopWords(
            indexSettings.getIndexVersionCreated(),
            env,
            settings,
            EnglishAnalyzer.ENGLISH_STOP_WORDS_SET,
            ignoreCase
        );
        if (settings.get("enable_position_increments") != null) {
            throw new IllegalArgumentException("enable_position_increments is not supported anymore. Please fix your analysis chain");
        }
        this.sharingKey = new Key(
            Analysis.stableStopWords(stopWords, EnglishAnalyzer.ENGLISH_STOP_WORDS_SET, ignoreCase),
            ignoreCase,
            removeTrailing
        );
    }

    @Override
    public TokenStream create(TokenStream tokenStream) {
        if (removeTrailing) {
            return new StopFilter(tokenStream, stopWords);
        } else {
            return new SuggestStopFilter(tokenStream, stopWords);
        }
    }

    public Set<?> stopWords() {
        return stopWords;
    }

    public boolean ignoreCase() {
        return ignoreCase;
    }

    @Override
    public Object sharingKey() {
        return sharingKey;
    }

    /**
     * Compact key: the stop words as keyed by {@link Analysis#stableStopWords(CharArraySet, CharArraySet, boolean)}, plus the
     * two boolean settings. That is a marker for the unconfigured default list, otherwise a {@link Analysis.StableCharArraySet}
     * reference to the factory's own stop-word set (no duplication — the factory keeps the set alive anyway for runtime use),
     * which compares with {@link CharArraySet#equals} (content-based) and hashes with its precomputed stable hash.
     */
    private record Key(Object stopWords, boolean ignoreCase, boolean removeTrailing) {}
}
