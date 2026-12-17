/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.analysis.common;

import org.apache.lucene.analysis.Analyzer;
import org.apache.lucene.analysis.TokenStream;
import org.apache.lucene.analysis.tokenattributes.CharTermAttribute;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.env.Environment;
import org.elasticsearch.index.analysis.AnalysisTestsHelper;
import org.elasticsearch.test.ESTestCase;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.not;

/**
 * Pins the assumption behind the analyzer-side stop-word sharing keys: a built-in analyzer lowercases before it stops, so the case
 * mode of its stop set never changes its tokens. {@code Analysis.stableStopWords(Settings, CharArraySet)} keys the unconfigured
 * default stop set by words and {@code stopwords_case}, which collides with the same words named explicitly. That is harmless
 * only while this holds. If a Lucene upgrade reorders a chain, this test fails and the key needs to tell the two apart, as
 * {@code Analysis.stableStopWords(CharArraySet, CharArraySet, boolean)} does for the {@code stop} token filter.
 */
public class AnalyzerStopWordsCaseOrderTests extends ESTestCase {

    /** Analyzers with no stop-word setting. */
    private static final Set<String> NO_STOP_WORDS = Set.of("keyword", "simple", "whitespace");

    /**
     * Tokenizes {@code Foo} with the stop word {@code Foo} configured case-sensitively. Lowercasing first turns the token into
     * {@code foo}, which the stop word does not match, so a token must survive.
     */
    public void testAnalyzersLowercaseBeforeStopping() throws IOException {
        CommonAnalysisPlugin plugin = new CommonAnalysisPlugin();
        List<String> failures = new ArrayList<>();
        for (String type : plugin.getAnalyzers().keySet()) {
            if (NO_STOP_WORDS.contains(type)) {
                continue;
            }
            Settings settings = Settings.builder()
                .put(Environment.PATH_HOME_SETTING.getKey(), createTempDir())
                .put("index.analysis.analyzer.a.type", type)
                .putList("index.analysis.analyzer.a.stopwords", "Foo")
                .put("index.analysis.analyzer.a.stopwords_case", false)
                .build();
            Analyzer analyzer = AnalysisTestsHelper.createTestAnalysisFromSettings(settings, plugin).indexAnalyzers.get("a");
            if (tokens(analyzer, "Foo").isEmpty()) {
                failures.add(type);
            }
        }
        assertThat("analyzers that stop before lowercasing", failures, empty());
    }

    /** Control: a chain that stops before lowercasing does drop {@code Foo}, so the check above can fail. */
    public void testStopBeforeLowercaseDropsTheToken() throws IOException {
        Settings settings = Settings.builder()
            .put(Environment.PATH_HOME_SETTING.getKey(), createTempDir())
            .put("index.analysis.filter.my_stop.type", "stop")
            .putList("index.analysis.filter.my_stop.stopwords", "Foo")
            .put("index.analysis.analyzer.a.tokenizer", "standard")
            .putList("index.analysis.analyzer.a.filter", "my_stop", "lowercase")
            .build();
        Analyzer analyzer = AnalysisTestsHelper.createTestAnalysisFromSettings(settings, new CommonAnalysisPlugin()).indexAnalyzers.get(
            "a"
        );
        assertThat(tokens(analyzer, "Foo"), empty());
        assertThat(tokens(analyzer, "Bar"), not(empty()));
    }

    private static List<String> tokens(Analyzer analyzer, String text) throws IOException {
        List<String> out = new ArrayList<>();
        try (TokenStream ts = analyzer.tokenStream("f", text)) {
            CharTermAttribute term = ts.addAttribute(CharTermAttribute.class);
            ts.reset();
            while (ts.incrementToken()) {
                out.add(term.toString());
            }
            ts.end();
        }
        return out;
    }
}
