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
<<<<<<< HEAD
import org.apache.lucene.analysis.en.EnglishAnalyzer;
import org.apache.lucene.analysis.th.ThaiAnalyzer;
import org.apache.lucene.util.Version;
=======
import org.elasticsearch.common.io.Streams;
>>>>>>> 3151b543bc61882a73c3c8157ecbb69e32dd257c
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.PathUtils;
import org.elasticsearch.env.Environment;
import org.elasticsearch.env.TestEnvironment;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.IndexVersions;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.index.IndexVersionUtils;

import java.io.BufferedWriter;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.OutputStream;
import java.io.Reader;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.MalformedInputException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.hamcrest.CoreMatchers.containsString;
import static org.hamcrest.Matchers.is;

public class AnalysisTests extends ESTestCase {

    public void testSha256Hex() {
        String text = randomUnicodeOfLengthBetween(0, 200);
        assertEquals(Analysis.sha256Hex(text), Analysis.sha256Hex(new String(text)));
        assertNotEquals(Analysis.sha256Hex(text), Analysis.sha256Hex(text + "x"));
        // a charset encoding would collapse both unpaired surrogates to one replacement character
        assertNotEquals(Analysis.sha256Hex("\uD800"), Analysis.sha256Hex("\uDC00"));
        assertEquals(64, Analysis.sha256Hex(text).length());
    }

    public void testParseStemExclusion() {
        /* Comma separated list */
        Settings settings = Settings.builder().put("stem_exclusion", "foo,bar").build();
        CharArraySet set = Analysis.parseStemExclusion(settings, CharArraySet.EMPTY_SET);
        assertThat(set.contains("foo"), is(true));
        assertThat(set.contains("bar"), is(true));
        assertThat(set.contains("baz"), is(false));

        /* Array */
        settings = Settings.builder().putList("stem_exclusion", "foo", "bar").build();
        set = Analysis.parseStemExclusion(settings, CharArraySet.EMPTY_SET);
        assertThat(set.contains("foo"), is(true));
        assertThat(set.contains("bar"), is(true));
        assertThat(set.contains("baz"), is(false));
    }

    public void testParseNonExistingFile() {
        Path tempDir = createTempDir();
        Settings nodeSettings = Settings.builder()
            .put("foo.bar_path", tempDir.resolve("foo.dict"))
            .put(Environment.PATH_HOME_SETTING.getKey(), tempDir)
            .build();
        Environment env = TestEnvironment.newEnvironment(nodeSettings);
        IllegalArgumentException ex = expectThrows(
            IllegalArgumentException.class,
            () -> Analysis.getWordList(env, nodeSettings, "foo.bar")
        );
        assertEquals("IOException while reading foo.bar_path: " + tempDir.resolve("foo.dict").toString(), ex.getMessage());
        assertTrue(
            ex.getCause().toString(),
            ex.getCause() instanceof FileNotFoundException || ex.getCause() instanceof NoSuchFileException
        );
    }

    public void testParseFalseEncodedFile() throws IOException {
        Path tempDir = createTempDir();
        Path dict = tempDir.resolve("foo.dict");
        Settings nodeSettings = Settings.builder().put("foo.bar_path", dict).put(Environment.PATH_HOME_SETTING.getKey(), tempDir).build();
        try (OutputStream writer = Files.newOutputStream(dict)) {
            writer.write(new byte[] { (byte) 0xff, 0x00, 0x00 }); // some invalid UTF-8
            writer.write('\n');
        }
        Environment env = TestEnvironment.newEnvironment(nodeSettings);
        IllegalArgumentException ex = expectThrows(
            IllegalArgumentException.class,
            () -> Analysis.getWordList(env, nodeSettings, "foo.bar")
        );
        assertEquals(
            "Unsupported character encoding detected while reading foo.bar_path: "
                + tempDir.resolve("foo.dict").toString()
                + " - files must be UTF-8 encoded",
            ex.getMessage()
        );
        assertTrue(
            ex.getCause().toString(),
            ex.getCause() instanceof MalformedInputException || ex.getCause() instanceof CharacterCodingException
        );
    }

    public void testReaderRejectsFalseEncodedFile() throws IOException {
        Path tempDir = createTempDir();
        Settings nodeSettings = Settings.builder().put(Environment.PATH_HOME_SETTING.getKey(), tempDir).build();
        Environment env = TestEnvironment.newEnvironment(nodeSettings);
        Path synonyms = env.configDir().resolve("synonyms.txt");
        Files.createDirectories(synonyms.getParent());
        Files.write(synonyms, new byte[] { (byte) 0xff, 0x00, 0x00, '\n' }); // some invalid UTF-8
        IllegalArgumentException ex = expectThrows(
            IllegalArgumentException.class,
            () -> Analysis.getReaderFromFile(env, "synonyms.txt", "synonyms")
        );
        assertEquals(
            "Unsupported character encoding detected while reading synonyms_path: " + synonyms + " files must be UTF-8 encoded",
            ex.getMessage()
        );
        assertTrue(ex.getCause().toString(), ex.getCause() instanceof CharacterCodingException);
    }

    public void testValidateResourceContentRejectsPemBlocks() {
        Path path = PathUtils.get("node.pem");
        for (String label : List.of("PRIVATE KEY", "RSA PRIVATE KEY", "EC PRIVATE KEY", "ENCRYPTED PRIVATE KEY")) {
            String content = "-----BEGIN " + label + "-----\n" + PEM_BODY + "\n-----END " + label + "-----\n";
            IllegalArgumentException ex = expectThrows(
                IllegalArgumentException.class,
                () -> Analysis.validateResourceContent(content, "foo.bar_path", path)
            );
            assertEquals("Refusing to read file foo.bar_path: " + path + " because it is not a valid analysis resource", ex.getMessage());
        }
    }

    /**
     * A PEM file that was exported from a keystore has attribute lines ahead of the PEM boundary.
     */
    public void testWordListRejectsBlockThatFollowsOtherText() throws IOException {
        assertWordListRejectsPemBlock(
            "Bag Attributes",
            "    friendlyName: testnode",
            "Key Attributes: <No Attributes>",
            "-----BEGIN PRIVATE KEY-----",
            "-----END PRIVATE KEY-----"
        );
    }

    public void testReaderRejectsBlockThatFollowsOtherText() throws IOException {
        assertReaderRejectsPemBlock("Bag Attributes", "-----BEGIN PRIVATE KEY-----", "-----END PRIVATE KEY-----");
    }

    /**
     * A certificate block, and prose that merely names a disallowed block, are both valid content.
     */
    public void testWordListAcceptsCertificateBlock() throws IOException {
        Path tempDir = createTempDir();
        Path dict = tempDir.resolve("foo.dict");
        Settings nodeSettings = Settings.builder().put("foo.bar_path", dict).put(Environment.PATH_HOME_SETTING.getKey(), tempDir).build();
        List<String> lines = List.of("-----BEGIN CERTIFICATE-----", "private key", "-----END CERTIFICATE-----");
        Files.write(dict, lines, StandardCharsets.UTF_8);
        Environment env = TestEnvironment.newEnvironment(nodeSettings);
        assertEquals(lines, Analysis.getWordList(env, nodeSettings, "foo.bar"));
    }

    public void testReaderReturnsWholeFileWithCertificateBlock() throws IOException {
        Path tempDir = createTempDir();
        Settings nodeSettings = Settings.builder().put(Environment.PATH_HOME_SETTING.getKey(), tempDir).build();
        Environment env = TestEnvironment.newEnvironment(nodeSettings);
        Path synonyms = env.configDir().resolve("synonyms.txt");
        Files.createDirectories(synonyms.getParent());
        String content = "foo, bar\n-----BEGIN CERTIFICATE-----\nbaz => qux\n";
        Files.writeString(synonyms, content, StandardCharsets.UTF_8);
        try (Reader reader = Analysis.getReaderFromFile(env, "synonyms.txt", "synonyms")) {
            assertEquals(content, Streams.copyToString(reader));
        }
    }

    private static final String PEM_BODY = "MIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcwggSjAgEAAoIBAQC7";

    /**
     * Writes a file made of the given lines, with a line of PEM body before the last one, and asserts that reading it as a word
     * list fails without revealing any of it.
     */
    private void assertWordListRejectsPemBlock(String... lines) throws IOException {
        Path tempDir = createTempDir();
        Path pem = tempDir.resolve("node.pem");
        Settings nodeSettings = Settings.builder().put("foo.bar_path", pem).put(Environment.PATH_HOME_SETTING.getKey(), tempDir).build();
        writePemFile(pem, lines);
        Environment env = TestEnvironment.newEnvironment(nodeSettings);
        IllegalArgumentException ex = expectThrows(
            IllegalArgumentException.class,
            () -> Analysis.getWordList(env, nodeSettings, "foo.bar")
        );
        assertEquals("Refusing to read file foo.bar_path: " + pem + " because it is not a valid analysis resource", ex.getMessage());
        assertNull(ex.getCause());
    }

    private void assertReaderRejectsPemBlock(String... lines) throws IOException {
        Path tempDir = createTempDir();
        Settings nodeSettings = Settings.builder().put(Environment.PATH_HOME_SETTING.getKey(), tempDir).build();
        Environment env = TestEnvironment.newEnvironment(nodeSettings);
        Path pem = env.configDir().resolve("node.pem");
        Files.createDirectories(pem.getParent());
        writePemFile(pem, lines);
        IllegalArgumentException ex = expectThrows(
            IllegalArgumentException.class,
            () -> Analysis.getReaderFromFile(env, "node.pem", "synonyms")
        );
        assertEquals("Refusing to read file synonyms_path: " + pem + " because it is not a valid analysis resource", ex.getMessage());
        assertNull(ex.getCause());
    }

    private static void writePemFile(Path file, String... lines) throws IOException {
        List<String> content = new ArrayList<>(Arrays.asList(lines));
        content.add(content.size() - 1, PEM_BODY);
        Files.write(file, content, StandardCharsets.UTF_8);
    }

    public void testParseWordList() throws IOException {
        Path tempDir = createTempDir();
        Path dict = tempDir.resolve("foo.dict");
        Settings nodeSettings = Settings.builder().put("foo.bar_path", dict).put(Environment.PATH_HOME_SETTING.getKey(), tempDir).build();
        try (BufferedWriter writer = Files.newBufferedWriter(dict, StandardCharsets.UTF_8)) {
            writer.write("hello");
            writer.write('\n');
            writer.write("world");
            writer.write('\n');
        }
        Environment env = TestEnvironment.newEnvironment(nodeSettings);
        List<String> wordList = Analysis.getWordList(env, nodeSettings, "foo.bar");
        assertEquals(Arrays.asList("hello", "world"), wordList);
    }

    public void testParseDuplicates() throws IOException {
        Path tempDir = createTempDir();
        Path dict = tempDir.resolve("foo.dict");
        Settings nodeSettings = Settings.builder()
            .put("foo.path", tempDir.resolve(dict))
            .put("bar.list", "")
            .put("soup.lenient", "true")
            .put(Environment.PATH_HOME_SETTING.getKey(), tempDir)
            .build();
        try (BufferedWriter writer = Files.newBufferedWriter(dict, StandardCharsets.UTF_8)) {
            writer.write("# This is a test of the emergency broadcast system");
            writer.write('\n');
            writer.write("最終契約,最終契約,最終契約,カスタム名 詞");
            writer.write('\n');
            writer.write("最終契約,最終契約,最終契約,カスタム名 詞");
            writer.write('\n');
            writer.write("# This is a test of the emergency broadcast system");
            writer.write('\n');
            writer.write("最終契約,最終契約,最終契約,カスタム名 詞,extra stuff that gets discarded");
            writer.write('\n');
        }
        Environment env = TestEnvironment.newEnvironment(nodeSettings);
        List<String> wordList = Analysis.getWordList(env, nodeSettings, "foo.path", "bar.list", "soup.lenient", true, true);
        assertEquals(List.of("最終契約,最終契約,最終契約,カスタム名 詞"), wordList);
    }

    public void testFailOnDuplicates() throws IOException {
        Path tempDir = createTempDir();
        Path dict = tempDir.resolve("foo.dict");
        Settings nodeSettings = Settings.builder()
            .put("foo.path", tempDir.resolve(dict))
            .put("bar.list", "")
            .put("soup.lenient", "false")
            .put(Environment.PATH_HOME_SETTING.getKey(), tempDir)
            .build();
        try (BufferedWriter writer = Files.newBufferedWriter(dict, StandardCharsets.UTF_8)) {
            writer.write("# This is a test of the emergency broadcast system");
            writer.write('\n');
            writer.write("最終契約,最終契約,最終契約,カスタム名 詞");
            writer.write('\n');
            writer.write("最終契,最終契,最終契約,カスタム名 詞");
            writer.write('\n');
            writer.write("# This is a test of the emergency broadcast system");
            writer.write('\n');
            writer.write("最終契約,最終契約,最終契約,カスタム名 詞,extra");
            writer.write('\n');
        }
        Environment env = TestEnvironment.newEnvironment(nodeSettings);
        IllegalArgumentException exc = expectThrows(
            IllegalArgumentException.class,
            () -> Analysis.getWordList(env, nodeSettings, "foo.path", "bar.list", "soup.lenient", false, true)
        );
        assertThat(exc.getMessage(), containsString("[最終契約] in user dictionary at line [5]"));
    }

    /**
     * A {@link Analysis.StableCharArraySet} built from a {@code null} set and one built from an empty
     * set both hash to 0, so they collide and {@code equals()} is invoked to disambiguate. They must
     * compare unequal (and the {@code null}-set receiver must not throw), so the two never share a
     * cache slot.
     */
    public void testStableCharArraySetEqualsNullVsEmptyDoesNotNpe() {
        Analysis.StableCharArraySet withNull = new Analysis.StableCharArraySet(null, false);
        Analysis.StableCharArraySet withEmpty = new Analysis.StableCharArraySet(new CharArraySet(List.of(), false), false);
        assertEquals("null and empty sets both produce hash 0", withNull.hashCode(), withEmpty.hashCode());
        assertFalse("null set must not equal empty set — and must not throw NPE", withNull.equals(withEmpty));
        assertFalse("empty set must not equal null set — and must not throw NPE", withEmpty.equals(withNull));
    }

    public void testParseDuplicatesWComments() throws IOException {
        Path tempDir = createTempDir();
        Path dict = tempDir.resolve("foo.dict");
        Settings nodeSettings = Settings.builder()
            .put("foo.path", tempDir.resolve(dict))
            .put("bar.list", "")
            .put("soup.lenient", "true")
            .put(Environment.PATH_HOME_SETTING.getKey(), tempDir)
            .build();
        try (BufferedWriter writer = Files.newBufferedWriter(dict, StandardCharsets.UTF_8)) {
            writer.write("# This is a test of the emergency broadcast system");
            writer.write('\n');
            writer.write("最終契約,最終契約,最終契約,カスタム名 詞");
            writer.write('\n');
            writer.write("最終契約,最終契約,最終契約,カスタム名 詞");
            writer.write('\n');
            writer.write("# This is a test of the emergency broadcast system");
            writer.write('\n');
            writer.write("最終契約,最終契約,最終契約,カスタム名 詞,extra");
            writer.write('\n');
        }
        Environment env = TestEnvironment.newEnvironment(nodeSettings);
        List<String> wordList = Analysis.getWordList(env, nodeSettings, "foo.path", "bar.list", "soup.lenient", false, true);
        assertEquals(
            List.of(
                "# This is a test of the emergency broadcast system",
                "最終契約,最終契約,最終契約,カスタム名 詞",
                "# This is a test of the emergency broadcast system"
            ),
            wordList
        );
    }

    /**
     * Lucene 10.6 shrank the default Thai stop list from 115 to 87 words. {@code _thai_} must keep resolving to the old list for
     * indices created on a Lucene version before {@link Version#LUCENE_10_6_0}, or queries on those indices would stop removing
     * words that were removed when their documents were indexed.
     */
    public void testThaiNamedStopWordsFollowIndexCreatedVersion() {
        IndexVersion legacy = IndexVersionUtils.randomWriteVersionBeforeLucene(Version.LUCENE_10_6_0);
        IndexVersion current = IndexVersionUtils.randomWriteVersionOnOrAfterLucene(Version.LUCENE_10_6_0);
        Settings stopwords = Settings.builder().put("stopwords", "_thai_").build();

        CharArraySet legacySet = Analysis.parseStopWords(legacy, null, stopwords, CharArraySet.EMPTY_SET);
        assertEquals(115, legacySet.size());
        assertEquals(ThaiLucene105StopWords.defaultStopSet(), legacySet);
        // Dropped from the Lucene list in apache/lucene#16718, so only the legacy set stops them.
        for (String word : List.of("ไป", "ผ่าน", "มา")) {
            assertTrue(word, legacySet.contains(word));
        }

        CharArraySet currentSet = Analysis.parseStopWords(current, null, stopwords, CharArraySet.EMPTY_SET);
        assertEquals(87, currentSet.size());
        assertEquals(ThaiAnalyzer.getDefaultStopSet(), currentSet);
        assertFalse(currentSet.contains("ไป"));

        Settings commonWords = Settings.builder().put("common_words", "_thai_").build();
        assertEquals(legacySet, Analysis.parseCommonWords(legacy, null, commonWords, null, false));
        assertEquals(currentSet, Analysis.parseCommonWords(current, null, commonWords, null, false));
    }

    /** Lucene versions, rather than index version ordering, select the Thai stopword generation. */
    public void testThaiNamedStopWordsFollowLuceneVersion() {
        Settings stopwords = Settings.builder().put("stopwords", "_thai_").build();
        IndexVersion backportWithCurrentLucene = new IndexVersion(IndexVersions.UPGRADE_TO_LUCENE_10_6_0.id() - 1, Version.LUCENE_10_6_0);
        IndexVersion laterIndexWithLegacyLucene = new IndexVersion(IndexVersions.UPGRADE_TO_LUCENE_10_6_0.id() + 1, Version.LUCENE_10_5_2);

        assertEquals(
            ThaiAnalyzer.getDefaultStopSet(),
            Analysis.parseStopWords(backportWithCurrentLucene, null, stopwords, CharArraySet.EMPTY_SET)
        );
        assertEquals(
            ThaiLucene105StopWords.defaultStopSet(),
            Analysis.parseStopWords(laterIndexWithLegacyLucene, null, stopwords, CharArraySet.EMPTY_SET)
        );
    }

    /** Only {@code _thai_} is gated; every other named set and any explicit word resolves the same on both sides. */
    public void testOtherNamedStopWordsIgnoreThaiGate() {
        IndexVersion legacy = IndexVersionUtils.randomWriteVersionBeforeLucene(Version.LUCENE_10_6_0);
        Settings settings = Settings.builder().putList("stopwords", "_english_", "foo").build();
        CharArraySet legacySet = Analysis.parseStopWords(legacy, null, settings, CharArraySet.EMPTY_SET);
        CharArraySet currentSet = Analysis.parseStopWords(IndexVersion.current(), null, settings, CharArraySet.EMPTY_SET);
        assertEquals(currentSet, legacySet);
        assertEquals(EnglishAnalyzer.getDefaultStopSet().size() + 1, legacySet.size());
    }
}
