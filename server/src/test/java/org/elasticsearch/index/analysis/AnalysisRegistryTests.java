/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.analysis;

import com.carrotsearch.randomizedtesting.generators.RandomPicks;

import org.apache.lucene.analysis.Analyzer;
import org.apache.lucene.analysis.TokenStream;
import org.apache.lucene.analysis.Tokenizer;
import org.apache.lucene.analysis.en.EnglishAnalyzer;
import org.apache.lucene.analysis.reverse.ReverseStringFilter;
import org.apache.lucene.analysis.standard.StandardAnalyzer;
import org.apache.lucene.analysis.standard.StandardTokenizer;
import org.apache.lucene.analysis.tokenattributes.CharTermAttribute;
import org.apache.lucene.tests.analysis.MockTokenFilter;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.IOUtils;
import org.elasticsearch.env.Environment;
import org.elasticsearch.env.TestEnvironment;
import org.elasticsearch.index.IndexService.IndexCreationContext;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.mapper.MapperException;
import org.elasticsearch.index.mapper.TextFieldMapper;
import org.elasticsearch.indices.analysis.AnalysisModule;
import org.elasticsearch.indices.analysis.AnalysisModule.AnalysisProvider;
import org.elasticsearch.indices.analysis.PreBuiltAnalyzers;
import org.elasticsearch.plugins.AnalysisPlugin;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.plugins.scanners.StablePluginsRegistry;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.IndexSettingsModule;
import org.elasticsearch.test.index.IndexVersionUtils;
import org.junit.Before;

import java.io.IOException;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static java.util.Collections.emptyMap;
import static java.util.Collections.singletonList;
import static java.util.Collections.singletonMap;
import static org.apache.lucene.tests.analysis.BaseTokenStreamTestCase.assertAnalyzesTo;
import static org.apache.lucene.tests.analysis.BaseTokenStreamTestCase.assertTokenStreamContents;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.instanceOf;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

public class AnalysisRegistryTests extends ESTestCase {
    private AnalysisRegistry emptyRegistry;
    private AnalysisRegistry nonEmptyRegistry;

    private static AnalyzerProvider<?> analyzerProvider(final String name) {
        return new PreBuiltAnalyzerProvider(name, AnalyzerScope.INDEX, new EnglishAnalyzer());
    }

    private static AnalysisRegistry emptyAnalysisRegistry(Settings settings) {
        return new AnalysisRegistry(
            TestEnvironment.newEnvironment(settings),
            emptyMap(),
            emptyMap(),
            emptyMap(),
            emptyMap(),
            emptyMap(),
            emptyMap(),
            emptyMap(),
            emptyMap(),
            emptyMap()
        );
    }

    /**
     * Creates a reverse filter available for use in testNameClashNormalizer test
     */
    public static class MockAnalysisPlugin extends Plugin implements AnalysisPlugin {
        @Override
        public List<PreConfiguredTokenFilter> getPreConfiguredTokenFilters() {
            return singletonList(PreConfiguredTokenFilter.singleton("reverse", true, ReverseStringFilter::new));
        }
    }

    private static IndexSettings indexSettingsOfCurrentVersion(Settings.Builder settings) {
        return IndexSettingsModule.newIndexSettings(
            "index",
            settings.put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersion.current()).build()
        );
    }

    @Before
    public void initAnalysisRegistries() throws Exception {
        Settings settings = Settings.builder().put(Environment.PATH_HOME_SETTING.getKey(), createTempDir().toString()).build();
        emptyRegistry = emptyAnalysisRegistry(settings);
        // Module loaded to register in-built normalizers for testing
        AnalysisModule module = new AnalysisModule(
            TestEnvironment.newEnvironment(settings),
            singletonList(new MockAnalysisPlugin()),
            new StablePluginsRegistry()
        );
        nonEmptyRegistry = module.getAnalysisRegistry();
    }

    /**
     * Skip a test whose assertions depend on cross-index analyzer sharing, which is only active when the feature flag
     * is on (off in release builds, where every index builds its own analyzer).
     */
    private static void assumeAnalyzerSharingEnabled() {
        assumeTrue("analyzer sharing feature flag must be enabled", AnalysisRegistry.SHARED_ANALYZERS_FEATURE_FLAG.isEnabled());
    }

    /**
     * Two indices built from the same registry with identical settings should share the same
     * {@link NamedAnalyzer} instance for the default analyzer. The point of this dedup is to share
     * the per-analyzer {@code CloseableThreadLocal} that Lucene's {@link Analyzer} maintains.
     */
    public void testDefaultAnalyzerIsSharedAcrossIndices() throws IOException {
        assumeAnalyzerSharingEnabled();
        IndexSettings settingsA = indexSettingsOfCurrentVersion(Settings.builder());
        IndexSettings settingsB = indexSettingsOfCurrentVersion(Settings.builder());
        IndexAnalyzers a = closeBeforeLeakCheck(emptyRegistry.build(IndexCreationContext.CREATE_INDEX, settingsA));
        IndexAnalyzers b = closeBeforeLeakCheck(emptyRegistry.build(IndexCreationContext.CREATE_INDEX, settingsB));
        assertSame(a.getDefaultIndexAnalyzer(), b.getDefaultIndexAnalyzer());
    }

    private ClusterSettings watchSharing(Settings nodeSettings) {
        ClusterSettings clusterSettings = new ClusterSettings(nodeSettings, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS);
        nonEmptyRegistry.watchSharingSetting(clusterSettings);
        return clusterSettings;
    }

    private static Settings sharingDisabled() {
        return Settings.builder().put(AnalysisRegistry.SHARED_ANALYZERS_ENABLED_SETTING.getKey(), false).build();
    }

    private IndexAnalyzers buildSharedRecipeIndex(String name) throws IOException {
        Settings recipe = Settings.builder()
            .put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersion.current())
            .put("index.analysis.analyzer.my_analyzer.tokenizer", "standard")
            .putList("index.analysis.analyzer.my_analyzer.filter", "lowercase")
            .build();
        return closeBeforeLeakCheck(
            nonEmptyRegistry.build(IndexCreationContext.CREATE_INDEX, IndexSettingsModule.newIndexSettings(name, recipe))
        );
    }

    private IndexAnalyzers buildSharedNormalizerIndex(String name) throws IOException {
        Settings recipe = Settings.builder()
            .put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersion.current())
            .put("index.analysis.normalizer.my_norm.type", "custom")
            .putList("index.analysis.normalizer.my_norm.filter", "reverse")
            .build();
        return closeBeforeLeakCheck(
            nonEmptyRegistry.build(IndexCreationContext.CREATE_INDEX, IndexSettingsModule.newIndexSettings(name, recipe))
        );
    }

    /** Hatch off stops sharing for subsequently built indices; back on resumes it. */
    public void testSharingEscapeHatch() throws IOException {
        assumeAnalyzerSharingEnabled();
        ClusterSettings clusterSettings = watchSharing(Settings.EMPTY);

        clusterSettings.applySettings(sharingDisabled());
        IndexAnalyzers a = buildSharedRecipeIndex("a");
        IndexAnalyzers b = buildSharedRecipeIndex("b");
        assertNotSame(a.get("my_analyzer").analyzer(), b.get("my_analyzer").analyzer());

        clusterSettings.applySettings(Settings.EMPTY);
        IndexAnalyzers c = buildSharedRecipeIndex("c");
        IndexAnalyzers d = buildSharedRecipeIndex("d");
        assertSame(c.get("my_analyzer").analyzer(), d.get("my_analyzer").analyzer());
        IOUtils.close(a, b, c, d);
    }

    /** The setting is honored from node settings (elasticsearch.yml) at watch time, before any dynamic update. */
    public void testSharingDisabledViaNodeSettings() throws IOException {
        assumeAnalyzerSharingEnabled();
        watchSharing(sharingDisabled());
        IndexAnalyzers a = buildSharedRecipeIndex("a");
        IndexAnalyzers b = buildSharedRecipeIndex("b");
        assertNotSame(a.get("my_analyzer").analyzer(), b.get("my_analyzer").analyzer());
        IOUtils.close(a, b);
    }

    /** The escape hatch also gates the normalizer caches (keyword and whitespace variants), including eviction. */
    public void testNormalizerSharingEscapeHatch() throws IOException {
        assumeAnalyzerSharingEnabled();
        ClusterSettings clusterSettings = watchSharing(Settings.EMPTY);

        clusterSettings.applySettings(sharingDisabled());
        IndexAnalyzers a = buildSharedNormalizerIndex("a");
        IndexAnalyzers b = buildSharedNormalizerIndex("b");
        assertNotSame(a.getNormalizer("my_norm").analyzer(), b.getNormalizer("my_norm").analyzer());
        assertNotSame(a.getWhitespaceNormalizer("my_norm").analyzer(), b.getWhitespaceNormalizer("my_norm").analyzer());

        clusterSettings.applySettings(Settings.EMPTY);
        IndexAnalyzers c = buildSharedNormalizerIndex("c");
        IndexAnalyzers d = buildSharedNormalizerIndex("d");
        assertSame(c.getNormalizer("my_norm").analyzer(), d.getNormalizer("my_norm").analyzer());
        assertSame(c.getWhitespaceNormalizer("my_norm").analyzer(), d.getWhitespaceNormalizer("my_norm").analyzer());
        assertThat(nonEmptyRegistry.normalizerCacheSize(), greaterThan(0));

        clusterSettings.applySettings(sharingDisabled());
        IOUtils.close(a, b, c, d);
        assertEquals(0, nonEmptyRegistry.normalizerCacheSize());
    }

    /** The release handle is captured at build time, so analyzers shared before the hatch flips off still evict on close. */
    public void testSharedAnalyzerReleaseAfterHatchDisabled() throws IOException {
        assumeAnalyzerSharingEnabled();
        ClusterSettings clusterSettings = watchSharing(Settings.EMPTY);
        IndexAnalyzers a = buildSharedRecipeIndex("a");
        IndexAnalyzers b = buildSharedRecipeIndex("b");
        assertSame(a.get("my_analyzer").analyzer(), b.get("my_analyzer").analyzer());

        clusterSettings.applySettings(sharingDisabled());
        IOUtils.close(a, b);
        assertEquals(0, nonEmptyRegistry.analyzerCacheSize());
    }

    /**
     * Two custom analyzers with the same recipe but different local names should share. Sharing by
     * recipe (not by name) is the explicit design — data streams routinely template the same
     * analyzer into many indices with arbitrary names.
     */
    public void testCustomAnalyzerSharedAcrossDifferentLocalNames() throws IOException {
        assumeAnalyzerSharingEnabled();
        Settings sA = Settings.builder()
            .put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersion.current())
            .put("index.analysis.analyzer.my_name_a.tokenizer", "standard")
            .putList("index.analysis.analyzer.my_name_a.filter", "lowercase")
            .build();
        Settings sB = Settings.builder()
            .put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersion.current())
            .put("index.analysis.analyzer.my_name_b.tokenizer", "standard")
            .putList("index.analysis.analyzer.my_name_b.filter", "lowercase")
            .build();
        IndexAnalyzers a = closeBeforeLeakCheck(
            nonEmptyRegistry.build(IndexCreationContext.CREATE_INDEX, IndexSettingsModule.newIndexSettings("index", sA))
        );
        IndexAnalyzers b = closeBeforeLeakCheck(
            nonEmptyRegistry.build(IndexCreationContext.CREATE_INDEX, IndexSettingsModule.newIndexSettings("index", sB))
        );
        // Sharing keys on the recipe, so the underlying analyzer is shared. Each index's wrapper keeps
        // its own local name, so field-mapper serialization emits the name configured in that index.
        assertSame(a.get("my_name_a").analyzer(), b.get("my_name_b").analyzer());
        assertEquals("my_name_a", a.get("my_name_a").name());
        assertEquals("my_name_b", b.get("my_name_b").name());
    }

    /**
     * Two indices with the same user-defined custom filter (e.g. {@code index.analysis.filter.my_stop = {type: "stop"}})
     * share their analyzer iff the filter factory's {@link TokenFilterFactory#sharingKey()} agrees.
     * StopTokenFilterFactory overrides sharingKey to compare (stopWords, ignoreCase, removeTrailing).
     */
    public void testUserDefinedFilterSharesWhenSharingKeyMatches() throws IOException {
        assumeAnalyzerSharingEnabled();
        Settings sA = Settings.builder()
            .put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersion.current())
            .put("index.analysis.filter.my_stop.type", "stop")
            .put("index.analysis.analyzer.a1.tokenizer", "standard")
            .putList("index.analysis.analyzer.a1.filter", "my_stop")
            .build();
        Settings sB = Settings.builder()
            .put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersion.current())
            .put("index.analysis.filter.my_other_stop.type", "stop")
            .put("index.analysis.analyzer.a2.tokenizer", "standard")
            .putList("index.analysis.analyzer.a2.filter", "my_other_stop")
            .build();
        IndexAnalyzers a = closeBeforeLeakCheck(
            nonEmptyRegistry.build(IndexCreationContext.CREATE_INDEX, IndexSettingsModule.newIndexSettings("index", sA))
        );
        IndexAnalyzers b = closeBeforeLeakCheck(
            nonEmptyRegistry.build(IndexCreationContext.CREATE_INDEX, IndexSettingsModule.newIndexSettings("index", sB))
        );
        // Underlying analyzer shared by recipe; each index's wrapper keeps its own local name.
        assertSame(a.get("a1").analyzer(), b.get("a2").analyzer());
        assertEquals("a1", a.get("a1").name());
        assertEquals("a2", b.get("a2").name());
    }

    /**
     * Two indices with different stop-word lists must NOT share their analyzer.
     */
    public void testCustomFilterWithDifferentStopWordsDoesNotShare() throws IOException {
        Settings sA = Settings.builder()
            .put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersion.current())
            .put("index.analysis.filter.my_stop.type", "stop")
            .putList("index.analysis.filter.my_stop.stopwords", "the", "and")
            .put("index.analysis.analyzer.a1.tokenizer", "standard")
            .putList("index.analysis.analyzer.a1.filter", "my_stop")
            .build();
        Settings sB = Settings.builder()
            .put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersion.current())
            .put("index.analysis.filter.my_stop.type", "stop")
            .putList("index.analysis.filter.my_stop.stopwords", "completely", "different")
            .put("index.analysis.analyzer.a1.tokenizer", "standard")
            .putList("index.analysis.analyzer.a1.filter", "my_stop")
            .build();
        IndexAnalyzers a = closeBeforeLeakCheck(
            nonEmptyRegistry.build(IndexCreationContext.CREATE_INDEX, IndexSettingsModule.newIndexSettings("index", sA))
        );
        IndexAnalyzers b = closeBeforeLeakCheck(
            nonEmptyRegistry.build(IndexCreationContext.CREATE_INDEX, IndexSettingsModule.newIndexSettings("index", sB))
        );
        assertNotSame(a.get("a1"), b.get("a1"));
    }

    /**
     * With no stop words configured the default set is used as is, so {@code ignore_case} leaves it case-sensitive. It must not
     * share with {@code _english_}, the same words made case-insensitive by {@code ignore_case}.
     */
    public void testStopIgnoreCaseFollowsTheSetApplied() throws IOException {
        assumeAnalyzerSharingEnabled();
        Settings.Builder defaults = Settings.builder()
            .put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersion.current())
            .put("index.analysis.filter.my_stop.type", "stop")
            .put("index.analysis.filter.my_stop.ignore_case", true)
            .put("index.analysis.analyzer.a1.tokenizer", "standard")
            .putList("index.analysis.analyzer.a1.filter", "my_stop");
        Settings english = Settings.builder().put(defaults.build()).put("index.analysis.filter.my_stop.stopwords", "_english_").build();
        try (
            IndexAnalyzers a = nonEmptyRegistry.build(
                IndexCreationContext.CREATE_INDEX,
                IndexSettingsModule.newIndexSettings("a", defaults.build())
            );
            IndexAnalyzers b = nonEmptyRegistry.build(IndexCreationContext.CREATE_INDEX, IndexSettingsModule.newIndexSettings("b", english))
        ) {
            assertAnalyzesTo(a.get("a1"), "The fox", new String[] { "The", "fox" });
            assertAnalyzesTo(b.get("a1"), "The fox", new String[] { "fox" });
        }
    }

    /**
     * Two indices with different filter chain lengths must NOT share — empty filter chain vs
     * one-element chain produces different recipes.
     */
    public void testDifferentFilterChainsDoNotShare() throws IOException {
        Settings sA = Settings.builder()
            .put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersion.current())
            .put("index.analysis.analyzer.a.tokenizer", "standard")
            .build();
        Settings sB = Settings.builder()
            .put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersion.current())
            .put("index.analysis.analyzer.a.tokenizer", "standard")
            .putList("index.analysis.analyzer.a.filter", "lowercase")
            .build();
        IndexAnalyzers a = closeBeforeLeakCheck(
            nonEmptyRegistry.build(IndexCreationContext.CREATE_INDEX, IndexSettingsModule.newIndexSettings("index", sA))
        );
        IndexAnalyzers b = closeBeforeLeakCheck(
            nonEmptyRegistry.build(IndexCreationContext.CREATE_INDEX, IndexSettingsModule.newIndexSettings("index", sB))
        );
        assertNotSame(a.get("a"), b.get("a"));
    }

    /**
     * computeAnalyzerKey produces stable equal keys for the same recipe so cache lookups succeed
     * on a hot path.
     */
    public void testSharingKeyIsStableAcrossCalls() throws IOException {
        assumeAnalyzerSharingEnabled();
        Settings s = Settings.builder()
            .put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersion.current())
            .put("index.analysis.analyzer.a.tokenizer", "standard")
            .putList("index.analysis.analyzer.a.filter", "lowercase")
            .build();
        IndexAnalyzers analyzers = closeBeforeLeakCheck(
            nonEmptyRegistry.build(IndexCreationContext.CREATE_INDEX, IndexSettingsModule.newIndexSettings("index", s))
        );
        // Repeated build calls on the same registry must return the SAME cached instance.
        for (int i = 0; i < 5; i++) {
            IndexAnalyzers again = closeBeforeLeakCheck(
                nonEmptyRegistry.build(IndexCreationContext.CREATE_INDEX, IndexSettingsModule.newIndexSettings("index", s))
            );
            assertSame("iteration " + i, analyzers.get("a"), again.get("a"));
        }
    }

    /**
     * Custom analyzers re-tagged as GLOBAL scope so per-index close doesn't kill the shared
     * underlying. After Index A closes, Index B's analyzer must remain functional.
     */
    public void testIndexCloseDoesNotKillSharedAnalyzer() throws IOException {
        assumeAnalyzerSharingEnabled();
        Settings s = Settings.builder()
            .put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersion.current())
            .put("index.analysis.analyzer.a.tokenizer", "standard")
            .putList("index.analysis.analyzer.a.filter", "lowercase")
            .build();
        IndexAnalyzers a = closeBeforeLeakCheck(
            nonEmptyRegistry.build(IndexCreationContext.CREATE_INDEX, IndexSettingsModule.newIndexSettings("index", s))
        );
        IndexAnalyzers b = closeBeforeLeakCheck(
            nonEmptyRegistry.build(IndexCreationContext.CREATE_INDEX, IndexSettingsModule.newIndexSettings("index", s))
        );
        NamedAnalyzer shared = a.get("a");
        assertSame(shared, b.get("a"));
        a.close();
        // After A's close, B should still tokenize without throwing AlreadyClosedException.
        try (var ts = b.get("a").tokenStream("field", "hello world")) {
            ts.reset();
            while (ts.incrementToken()) {
                // pass
            }
            ts.end();
        }
    }

    /**
     * Version-invariant analyzers (the default {@link org.apache.lucene.analysis.standard.StandardAnalyzer})
     * SHOULD share across {@link IndexVersion}s — there is no behavioral difference, and not
     * sharing wastes the per-analyzer thread-local cost on mixed-version nodes. The composition-level
     * key does not include the version; version-sensitive providers (Persian, Romanian, Unique)
     * encode it in their own {@code sharingKey}, which {@code FactorySharingKeyTests} covers.
     */
    public void testVersionInvariantAnalyzersShareAcrossVersions() throws IOException {
        assumeAnalyzerSharingEnabled();
        Settings sA = Settings.builder().put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersion.current()).build();
        Settings sB = Settings.builder()
            .put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersionUtils.getPreviousVersion(IndexVersion.current()))
            .build();
        IndexAnalyzers a = closeBeforeLeakCheck(
            emptyRegistry.build(IndexCreationContext.CREATE_INDEX, IndexSettingsModule.newIndexSettings("index", sA))
        );
        IndexAnalyzers b = closeBeforeLeakCheck(
            emptyRegistry.build(IndexCreationContext.CREATE_INDEX, IndexSettingsModule.newIndexSettings("index", sB))
        );
        assertSame(a.getDefaultIndexAnalyzer(), b.getDefaultIndexAnalyzer());
    }

    /**
     * The default {@link TokenFilterFactory#sharingKey()} returns {@code this} — identity-equality,
     * so two instances of a factory that hasn't opted in are unequal and the analyzer chain that
     * uses them is unique per index. This guards plugin and not-yet-migrated factories against
     * accidental incorrect sharing.
     */
    public void testDefaultSharingKeyIsIdentity() {
        TokenFilterFactory a = new AbstractTokenFilterFactory("noop") {
            @Override
            public TokenStream create(TokenStream tokenStream) {
                return tokenStream;
            }

            @Override
            public Object sharingKey() {
                return this;
            }
        };
        TokenFilterFactory b = new AbstractTokenFilterFactory("noop") {
            @Override
            public TokenStream create(TokenStream tokenStream) {
                return tokenStream;
            }

            @Override
            public Object sharingKey() {
                return this;
            }
        };
        assertSame(a, a.sharingKey());
        assertNotEquals(a.sharingKey(), b.sharingKey());
    }

    public void testDefaultAnalyzers() throws IOException {
        IndexVersion version = IndexVersionUtils.randomVersion();
        Settings settings = Settings.builder()
            .put(IndexMetadata.SETTING_VERSION_CREATED, version)
            .put(Environment.PATH_HOME_SETTING.getKey(), createTempDir().toString())
            .build();
        IndexSettings idxSettings = IndexSettingsModule.newIndexSettings("index", settings);
        IndexAnalyzers indexAnalyzers = closeBeforeLeakCheck(emptyRegistry.build(IndexCreationContext.CREATE_INDEX, idxSettings));
        assertThat(indexAnalyzers.getDefaultIndexAnalyzer().analyzer(), instanceOf(StandardAnalyzer.class));
        assertThat(indexAnalyzers.getDefaultSearchAnalyzer().analyzer(), instanceOf(StandardAnalyzer.class));
        assertThat(indexAnalyzers.getDefaultSearchQuoteAnalyzer().analyzer(), instanceOf(StandardAnalyzer.class));
        assertThat(indexAnalyzers.get(AnalysisRegistry.DEFAULT_ANALYZER_NAME).name(), equalTo("default"));
    }

    public void testOverrideDefaultAnalyzer() throws IOException {
        IndexVersion version = IndexVersionUtils.randomVersion();
        Settings settings = Settings.builder().put(IndexMetadata.SETTING_VERSION_CREATED, version).build();
        IndexAnalyzers indexAnalyzers = closeBeforeLeakCheck(
            emptyRegistry.build(
                IndexCreationContext.CREATE_INDEX,
                IndexSettingsModule.newIndexSettings("index", settings),
                singletonMap("default", analyzerProvider("default")),
                emptyMap(),
                emptyMap(),
                emptyMap(),
                emptyMap()
            )
        );
        assertThat(indexAnalyzers.getDefaultIndexAnalyzer().analyzer(), instanceOf(EnglishAnalyzer.class));
        assertThat(indexAnalyzers.getDefaultSearchAnalyzer().analyzer(), instanceOf(EnglishAnalyzer.class));
        assertThat(indexAnalyzers.getDefaultSearchQuoteAnalyzer().analyzer(), instanceOf(EnglishAnalyzer.class));
    }

    public void testOverrideDefaultAnalyzerWithoutAnalysisModeAll() throws IOException {
        IndexVersion version = IndexVersionUtils.randomVersion();
        Settings settings = Settings.builder().put(IndexMetadata.SETTING_VERSION_CREATED, version).build();
        IndexSettings indexSettings = IndexSettingsModule.newIndexSettings("index", settings);
        TokenFilterFactory tokenFilter = new AbstractTokenFilterFactory("my_filter") {
            @Override
            public AnalysisMode getAnalysisMode() {
                return randomFrom(AnalysisMode.SEARCH_TIME, AnalysisMode.INDEX_TIME);
            }

            @Override
            public TokenStream create(TokenStream tokenStream) {
                return tokenStream;
            }

            @Override
            public Object sharingKey() {
                return this;
            }
        };
        TokenizerFactory tokenizer = new AbstractTokenizerFactory("my_tokenizer") {
            @Override
            public Tokenizer create() {
                return new StandardTokenizer();
            }

            @Override
            public Object sharingKey() {
                return this;
            }
        };
        Analyzer analyzer = new CustomAnalyzer(tokenizer, new CharFilterFactory[0], new TokenFilterFactory[] { tokenFilter });
        MapperException ex = expectThrows(
            MapperException.class,
            () -> closeBeforeLeakCheck(
                emptyRegistry.build(
                    IndexCreationContext.CREATE_INDEX,
                    IndexSettingsModule.newIndexSettings("index", settings),
                    singletonMap("default", new PreBuiltAnalyzerProvider("default", AnalyzerScope.INDEX, analyzer)),
                    emptyMap(),
                    emptyMap(),
                    emptyMap(),
                    emptyMap()
                )
            )
        );
        assertEquals("analyzer [default] contains filters [my_filter] that are not allowed to run in all mode.", ex.getMessage());
    }

    public void testNameClashNormalizer() throws IOException {

        // Test out-of-the-box normalizer works OK.
        IndexAnalyzers indexAnalyzers = closeBeforeLeakCheck(
            nonEmptyRegistry.build(IndexCreationContext.CREATE_INDEX, IndexSettingsModule.newIndexSettings("index", Settings.EMPTY))
        );
        assertNotNull(indexAnalyzers.getNormalizer("lowercase"));
        assertThat(indexAnalyzers.getNormalizer("lowercase").normalize("field", "AbC").utf8ToString(), equalTo("abc"));

        // Test that a name clash with a custom normalizer will favour the index's normalizer rather than the out-of-the-box
        // one of the same name. (However this "feature" will be removed with https://github.com/elastic/elasticsearch/issues/22263 )
        Settings settings = Settings.builder()
            // Deliberately bad choice of normalizer name for the job it does.
            .put("index.analysis.normalizer.lowercase.type", "custom")
            .putList("index.analysis.normalizer.lowercase.filter", "reverse")
            .build();

        indexAnalyzers = closeBeforeLeakCheck(
            nonEmptyRegistry.build(IndexCreationContext.CREATE_INDEX, IndexSettingsModule.newIndexSettings("index", settings))
        );
        assertNotNull(indexAnalyzers.getNormalizer("lowercase"));
        assertThat(indexAnalyzers.getNormalizer("lowercase").normalize("field", "AbC").utf8ToString(), equalTo("CbA"));
    }

    public void testOverrideDefaultIndexAnalyzerIsUnsupported() {
        IndexVersion version = IndexVersionUtils.randomCompatibleVersion();
        Settings settings = Settings.builder().put(IndexMetadata.SETTING_VERSION_CREATED, version).build();
        AnalyzerProvider<?> defaultIndex = new PreBuiltAnalyzerProvider("default_index", AnalyzerScope.INDEX, new EnglishAnalyzer());
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> closeBeforeLeakCheck(
                emptyRegistry.build(
                    IndexCreationContext.CREATE_INDEX,
                    IndexSettingsModule.newIndexSettings("index", settings),
                    singletonMap("default_index", defaultIndex),
                    emptyMap(),
                    emptyMap(),
                    emptyMap(),
                    emptyMap()
                )
            )
        );
        assertTrue(e.getMessage().contains("[index.analysis.analyzer.default_index] is not supported"));
    }

    public void testOverrideDefaultSearchAnalyzer() {
        IndexVersion version = IndexVersionUtils.randomVersion();
        Settings settings = Settings.builder().put(IndexMetadata.SETTING_VERSION_CREATED, version).build();
        IndexAnalyzers indexAnalyzers = closeBeforeLeakCheck(
            emptyRegistry.build(
                IndexCreationContext.CREATE_INDEX,
                IndexSettingsModule.newIndexSettings("index", settings),
                singletonMap("default_search", analyzerProvider("default_search")),
                emptyMap(),
                emptyMap(),
                emptyMap(),
                emptyMap()
            )
        );
        assertThat(indexAnalyzers.getDefaultIndexAnalyzer().analyzer(), instanceOf(StandardAnalyzer.class));
        assertThat(indexAnalyzers.getDefaultSearchAnalyzer().analyzer(), instanceOf(EnglishAnalyzer.class));
        assertThat(indexAnalyzers.getDefaultSearchQuoteAnalyzer().analyzer(), instanceOf(EnglishAnalyzer.class));
    }

    /**
     * Tests that {@code camelCase} filter names and {@code snake_case} filter names don't collide.
     */
    public void testConfigureCamelCaseTokenFilter() throws IOException {
        Settings settings = Settings.builder().put(Environment.PATH_HOME_SETTING.getKey(), createTempDir().toString()).build();
        Settings indexSettings = Settings.builder()
            .put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersion.current())
            .put("index.analysis.filter.testFilter.type", "mock")
            .put("index.analysis.filter.test_filter.type", "mock")
            .put("index.analysis.analyzer.custom_analyzer_with_camel_case.tokenizer", "standard")
            .putList("index.analysis.analyzer.custom_analyzer_with_camel_case.filter", "lowercase", "testFilter")
            .put("index.analysis.analyzer.custom_analyzer_with_snake_case.tokenizer", "standard")
            .putList("index.analysis.analyzer.custom_analyzer_with_snake_case.filter", "lowercase", "test_filter")
            .build();

        IndexSettings idxSettings = IndexSettingsModule.newIndexSettings("index", indexSettings);

        /* The snake_case version of the name should not filter out any stopwords while the
         * camelCase version will filter out English stopwords. */
        AnalysisPlugin plugin = new AnalysisPlugin() {
            class MockFactory extends AbstractTokenFilterFactory {
                MockFactory(IndexSettings indexSettings, Environment env, String name, Settings settings) {
                    super(name);
                }

                @Override
                public TokenStream create(TokenStream tokenStream) {
                    if (name().equals("test_filter")) {
                        return new MockTokenFilter(tokenStream, MockTokenFilter.EMPTY_STOPSET);
                    }
                    return new MockTokenFilter(tokenStream, MockTokenFilter.ENGLISH_STOPSET);
                }

                @Override
                public Object sharingKey() {
                    return this;
                }
            }

            @Override
            public Map<String, AnalysisProvider<TokenFilterFactory>> getTokenFilters() {
                return singletonMap("mock", MockFactory::new);
            }
        };
        IndexAnalyzers indexAnalyzers = closeBeforeLeakCheck(
            new AnalysisModule(TestEnvironment.newEnvironment(settings), singletonList(plugin), new StablePluginsRegistry())
                .getAnalysisRegistry()
                .build(IndexCreationContext.CREATE_INDEX, idxSettings)
        );

        // This shouldn't contain English stopwords
        try (NamedAnalyzer custom_analyser = indexAnalyzers.get("custom_analyzer_with_camel_case")) {
            assertNotNull(custom_analyser);
            TokenStream tokenStream = custom_analyser.tokenStream("foo", "has a foo");
            tokenStream.reset();
            CharTermAttribute charTermAttribute = tokenStream.addAttribute(CharTermAttribute.class);
            assertTrue(tokenStream.incrementToken());
            assertEquals("has", charTermAttribute.toString());
            assertTrue(tokenStream.incrementToken());
            assertEquals("foo", charTermAttribute.toString());
            assertFalse(tokenStream.incrementToken());
        }

        // This *should* contain English stopwords
        try (NamedAnalyzer custom_analyser = indexAnalyzers.get("custom_analyzer_with_snake_case")) {
            assertNotNull(custom_analyser);
            TokenStream tokenStream = custom_analyser.tokenStream("foo", "has a foo");
            tokenStream.reset();
            CharTermAttribute charTermAttribute = tokenStream.addAttribute(CharTermAttribute.class);
            assertTrue(tokenStream.incrementToken());
            assertEquals("has", charTermAttribute.toString());
            assertTrue(tokenStream.incrementToken());
            assertEquals("a", charTermAttribute.toString());
            assertTrue(tokenStream.incrementToken());
            assertEquals("foo", charTermAttribute.toString());
            assertFalse(tokenStream.incrementToken());
        }
    }

    public void testBuiltInAnalyzersAreCached() throws IOException {
        Settings settings = Settings.builder().put(Environment.PATH_HOME_SETTING.getKey(), createTempDir().toString()).build();
        Settings indexSettings = Settings.builder().put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersion.current()).build();
        IndexSettings idxSettings = IndexSettingsModule.newIndexSettings("index", indexSettings);
        IndexAnalyzers indexAnalyzers = closeBeforeLeakCheck(
            emptyAnalysisRegistry(settings).build(IndexCreationContext.CREATE_INDEX, idxSettings)
        );
        IndexAnalyzers otherIndexAnalyzers = closeBeforeLeakCheck(
            emptyAnalysisRegistry(settings).build(IndexCreationContext.CREATE_INDEX, idxSettings)
        );
        final int numIters = randomIntBetween(5, 20);
        for (int i = 0; i < numIters; i++) {
            PreBuiltAnalyzers preBuiltAnalyzers = RandomPicks.randomFrom(random(), PreBuiltAnalyzers.values());
            String name = preBuiltAnalyzers.name().toLowerCase(Locale.ROOT);
            NamedAnalyzer analyzer = indexAnalyzers.get(name);
            NamedAnalyzer otherAnalyzer = otherIndexAnalyzers.get(name);
            assertNotNull(analyzer);
            assertNotNull(otherAnalyzer);
            // the underlying built-in analyzer instance is cached globally and shared across registries
            assertSame(analyzer.analyzer(), otherAnalyzer.analyzer());
        }
    }

    public void testPrebuiltAnalyzersAreReusedAcrossIndices() throws IOException {
        Settings settings = Settings.builder().put(Environment.PATH_HOME_SETTING.getKey(), createTempDir().toString()).build();
        Settings indexSettings = Settings.builder().put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersion.current()).build();
        IndexSettings idxSettings = IndexSettingsModule.newIndexSettings("index", indexSettings);

        // A single node-level registry serves all indices; build two index-level IndexAnalyzers from it
        // to simulate two indices created on the same node.
        AnalysisRegistry registry = emptyAnalysisRegistry(settings);
        IndexAnalyzers firstIndex = closeBeforeLeakCheck(registry.build(IndexCreationContext.CREATE_INDEX, idxSettings));
        IndexAnalyzers secondIndex = closeBeforeLeakCheck(registry.build(IndexCreationContext.CREATE_INDEX, idxSettings));

        for (PreBuiltAnalyzers preBuiltAnalyzers : PreBuiltAnalyzers.values()) {
            String name = preBuiltAnalyzers.name().toLowerCase(Locale.ROOT);
            NamedAnalyzer analyzer = firstIndex.get(name);
            assertSame(analyzer, secondIndex.get(name));
            assertThat(analyzer.getPositionIncrementGap(name), equalTo(TextFieldMapper.Defaults.POSITION_INCREMENT_GAP));
        }
    }

    public void testNoTypeOrTokenizerErrorMessage() {
        IndexVersion version = IndexVersionUtils.randomVersion();
        Settings settings = Settings.builder()
            .put(IndexMetadata.SETTING_VERSION_CREATED, version)
            .put(Environment.PATH_HOME_SETTING.getKey(), createTempDir().toString())
            .putList("index.analysis.analyzer.test_analyzer.filter", new String[] { "lowercase", "stop", "shingle" })
            .putList("index.analysis.analyzer.test_analyzer.char_filter", new String[] { "html_strip" })
            .build();
        IndexSettings idxSettings = IndexSettingsModule.newIndexSettings("index", settings);

        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> closeBeforeLeakCheck(emptyAnalysisRegistry(settings).build(IndexCreationContext.CREATE_INDEX, idxSettings))
        );
        assertThat(e.getMessage(), equalTo("analyzer [test_analyzer] must specify either an analyzer type, or a tokenizer"));
    }

    public void testCloseIndexAnalyzersMultipleTimes() throws IOException {
        IndexAnalyzers indexAnalyzers = closeBeforeLeakCheck(
            emptyRegistry.build(IndexCreationContext.CREATE_INDEX, indexSettingsOfCurrentVersion(Settings.builder()))
        );
        indexAnalyzers.close();
        indexAnalyzers.close();
    }

    /**
     * Index cleanup can finish after its last shard store releases the reference that keeps the
     * registry alive. Pause registry shutdown after it collects its analyzers, then release the
     * index references to verify that only one path closes each underlying analyzer.
     */
    public void testNoDoubleCloseWhenRegistryAndIndexAnalyzersCloseConcurrently() throws Exception {
        assumeAnalyzerSharingEnabled();
        CountDownLatch closeStarted = new CountDownLatch(1);
        CountDownLatch continueClose = new CountDownLatch(1);
        AtomicBoolean firstClose = new AtomicBoolean(true);
        Map<String, AtomicInteger> closeCounts = new HashMap<>();
        Map<String, AnalyzerProvider<?>> providers = new HashMap<>();

        // Create 2 analyzers, the test will pause the close registry thread
        // as the first analyzer is closed
        for (String name : List.of("default", "other")) {
            AtomicInteger closeCount = new AtomicInteger();
            closeCounts.put(name, closeCount);

            Analyzer analyzer = new Analyzer() {
                @Override
                protected TokenStreamComponents createComponents(String fieldName) {
                    return new TokenStreamComponents(new StandardTokenizer());
                }

                @Override
                public void close() {
                    closeCount.incrementAndGet();
                    if (firstClose.compareAndSet(true, false)) {
                        closeStarted.countDown();  // pause the registry.close() thread
                        safeAwait(continueClose);
                    }
                    super.close();
                }
            };
            providers.put(name, new PreBuiltAnalyzerProvider(name, AnalyzerScope.INDEX, analyzer));
        }

        Settings settings = Settings.builder().put(Environment.PATH_HOME_SETTING.getKey(), createTempDir().toString()).build();
        AnalysisRegistry registry = emptyAnalysisRegistry(settings);
        try (
            IndexAnalyzers indexAnalyzers = closeBeforeLeakCheck(
                registry.build(
                    IndexCreationContext.CREATE_INDEX,
                    indexSettingsOfCurrentVersion(Settings.builder()),
                    providers,
                    Map.of(),
                    Map.of(),
                    Map.of(),
                    Map.of()
                )
            )
        ) {
            FutureTask<Void> closeRegistry = new FutureTask<>(() -> {
                registry.close();
                return null;
            });
            Thread closeThread = new Thread(closeRegistry, "close-analysis-registry");
            closeThread.start();
            try {
                safeAwait(closeStarted);
                // Both entries have been collected and removed from the map before IOUtils.
                // The first analzyer has been closed, now trigger the second hitting the
                // releaseFromCache path
                indexAnalyzers.close();
            } finally {
                continueClose.countDown();
                closeThread.join(TimeUnit.SECONDS.toMillis(10));
            }
            assertFalse("registry close thread did not finish", closeThread.isAlive());
            closeRegistry.get(10, TimeUnit.SECONDS);
            closeCounts.forEach((name, count) -> assertEquals(name, 1, count.get()));
            registry.assertNoCachedEntries();
        }
    }

    public void testEnsureCloseInvocationProperlyDelegated() throws IOException {
        Settings settings = Settings.builder().put(Environment.PATH_HOME_SETTING.getKey(), createTempDir().toString()).build();
        PreBuiltAnalyzerProviderFactory mock = mock(PreBuiltAnalyzerProviderFactory.class);
        AnalysisRegistry registry = new AnalysisRegistry(
            TestEnvironment.newEnvironment(settings),
            emptyMap(),
            emptyMap(),
            emptyMap(),
            emptyMap(),
            emptyMap(),
            emptyMap(),
            emptyMap(),
            emptyMap(),
            Collections.singletonMap("key", mock)
        );

        registry.close();
        verify(mock).close();
    }

    /** {@code split_queries_on_whitespace} uses the whitespace variant of the built-in {@code lowercase} normalizer. */
    public void testLowercaseNormalizerWhitespaceVariantSplits() throws IOException {
        try (
            IndexAnalyzers ia = closeBeforeLeakCheck(
                nonEmptyRegistry.build(IndexCreationContext.CREATE_INDEX, indexSettingsOfCurrentVersion(Settings.builder()))
            )
        ) {
            assertTokenStreamContents(ia.getNormalizer("lowercase").tokenStream("f", "FoO BaR"), new String[] { "foo bar" });
            assertTokenStreamContents(ia.getWhitespaceNormalizer("lowercase").tokenStream("f", "FoO BaR"), new String[] { "foo", "bar" });
        }
    }

    /**
     * The keyword and whitespace variants are cached and released separately when analyzers are shared, so they must never
     * wrap the same analyzer instance: releasing one would close the other.
     */
    public void testLowercaseNormalizerVariantsAreDistinctInstances() throws IOException {
        try (
            IndexAnalyzers ia = closeBeforeLeakCheck(
                nonEmptyRegistry.build(IndexCreationContext.CREATE_INDEX, indexSettingsOfCurrentVersion(Settings.builder()))
            )
        ) {
            assertNotSame(ia.getNormalizer("lowercase").analyzer(), ia.getWhitespaceNormalizer("lowercase").analyzer());
        }
    }
}
