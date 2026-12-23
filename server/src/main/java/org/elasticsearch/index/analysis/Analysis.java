/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.analysis;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.lucene.analysis.CharArraySet;
import org.apache.lucene.analysis.ar.ArabicAnalyzer;
import org.apache.lucene.analysis.bg.BulgarianAnalyzer;
import org.apache.lucene.analysis.bn.BengaliAnalyzer;
import org.apache.lucene.analysis.br.BrazilianAnalyzer;
import org.apache.lucene.analysis.ca.CatalanAnalyzer;
import org.apache.lucene.analysis.ckb.SoraniAnalyzer;
import org.apache.lucene.analysis.cz.CzechAnalyzer;
import org.apache.lucene.analysis.da.DanishAnalyzer;
import org.apache.lucene.analysis.de.GermanAnalyzer;
import org.apache.lucene.analysis.el.GreekAnalyzer;
import org.apache.lucene.analysis.en.EnglishAnalyzer;
import org.apache.lucene.analysis.es.SpanishAnalyzer;
import org.apache.lucene.analysis.et.EstonianAnalyzer;
import org.apache.lucene.analysis.eu.BasqueAnalyzer;
import org.apache.lucene.analysis.fa.PersianAnalyzer;
import org.apache.lucene.analysis.fi.FinnishAnalyzer;
import org.apache.lucene.analysis.fr.FrenchAnalyzer;
import org.apache.lucene.analysis.ga.IrishAnalyzer;
import org.apache.lucene.analysis.gl.GalicianAnalyzer;
import org.apache.lucene.analysis.hi.HindiAnalyzer;
import org.apache.lucene.analysis.hu.HungarianAnalyzer;
import org.apache.lucene.analysis.hy.ArmenianAnalyzer;
import org.apache.lucene.analysis.id.IndonesianAnalyzer;
import org.apache.lucene.analysis.it.ItalianAnalyzer;
import org.apache.lucene.analysis.lt.LithuanianAnalyzer;
import org.apache.lucene.analysis.lv.LatvianAnalyzer;
import org.apache.lucene.analysis.nl.DutchAnalyzer;
import org.apache.lucene.analysis.no.NorwegianAnalyzer;
import org.apache.lucene.analysis.pt.PortugueseAnalyzer;
import org.apache.lucene.analysis.ro.RomanianAnalyzer;
import org.apache.lucene.analysis.ru.RussianAnalyzer;
import org.apache.lucene.analysis.sq.AlbanianAnalyzer;
import org.apache.lucene.analysis.sr.SerbianAnalyzer;
import org.apache.lucene.analysis.sv.SwedishAnalyzer;
import org.apache.lucene.analysis.th.ThaiAnalyzer;
import org.apache.lucene.analysis.tr.TurkishAnalyzer;
import org.apache.lucene.analysis.util.CSVUtil;
import org.apache.lucene.util.Version;
import org.elasticsearch.ResourceNotFoundException;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.hash.MessageDigests;
import org.elasticsearch.common.io.Streams;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.env.Environment;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.synonyms.PagedResult;
import org.elasticsearch.synonyms.SynonymRule;
import org.elasticsearch.synonyms.SynonymsManagementAPIService;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.Reader;
import java.io.StringReader;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

import static java.util.Map.entry;

public class Analysis {

    private static final Logger logger = LogManager.getLogger(Analysis.class);

    public static CharArraySet parseStemExclusion(Settings settings, CharArraySet defaultStemExclusion) {
        String value = settings.get("stem_exclusion");
        if ("_none_".equals(value)) {
            return CharArraySet.EMPTY_SET;
        }
        List<String> stemExclusion = settings.getAsList("stem_exclusion", null);
        if (stemExclusion != null) {
            // LUCENE 4 UPGRADE: Should be settings.getAsBoolean("stem_exclusion_case", false)?
            return new CharArraySet(stemExclusion, false);
        } else {
            return defaultStemExclusion;
        }
    }

    private static final Map<String, Set<?>> NAMED_STOP_WORDS = Map.ofEntries(
        entry("_albanian_", AlbanianAnalyzer.getDefaultStopSet()),
        entry("_arabic_", ArabicAnalyzer.getDefaultStopSet()),
        entry("_armenian_", ArmenianAnalyzer.getDefaultStopSet()),
        entry("_basque_", BasqueAnalyzer.getDefaultStopSet()),
        entry("_bengali_", BengaliAnalyzer.getDefaultStopSet()),
        entry("_brazilian_", BrazilianAnalyzer.getDefaultStopSet()),
        entry("_bulgarian_", BulgarianAnalyzer.getDefaultStopSet()),
        entry("_catalan_", CatalanAnalyzer.getDefaultStopSet()),
        entry("_czech_", CzechAnalyzer.getDefaultStopSet()),
        entry("_danish_", DanishAnalyzer.getDefaultStopSet()),
        entry("_dutch_", DutchAnalyzer.getDefaultStopSet()),
        entry("_english_", EnglishAnalyzer.getDefaultStopSet()),
        entry("_estonian_", EstonianAnalyzer.getDefaultStopSet()),
        entry("_finnish_", FinnishAnalyzer.getDefaultStopSet()),
        entry("_french_", FrenchAnalyzer.getDefaultStopSet()),
        entry("_galician_", GalicianAnalyzer.getDefaultStopSet()),
        entry("_german_", GermanAnalyzer.getDefaultStopSet()),
        entry("_greek_", GreekAnalyzer.getDefaultStopSet()),
        entry("_hindi_", HindiAnalyzer.getDefaultStopSet()),
        entry("_hungarian_", HungarianAnalyzer.getDefaultStopSet()),
        entry("_indonesian_", IndonesianAnalyzer.getDefaultStopSet()),
        entry("_irish_", IrishAnalyzer.getDefaultStopSet()),
        entry("_italian_", ItalianAnalyzer.getDefaultStopSet()),
        entry("_latvian_", LatvianAnalyzer.getDefaultStopSet()),
        entry("_lithuanian_", LithuanianAnalyzer.getDefaultStopSet()),
        entry("_norwegian_", NorwegianAnalyzer.getDefaultStopSet()),
        entry("_persian_", PersianAnalyzer.getDefaultStopSet()),
        entry("_portuguese_", PortugueseAnalyzer.getDefaultStopSet()),
        entry("_romanian_", RomanianAnalyzer.getDefaultStopSet()),
        entry("_russian_", RussianAnalyzer.getDefaultStopSet()),
        entry("_serbian_", SerbianAnalyzer.getDefaultStopSet()),
        entry("_sorani_", SoraniAnalyzer.getDefaultStopSet()),
        entry("_spanish_", SpanishAnalyzer.getDefaultStopSet()),
        entry("_swedish_", SwedishAnalyzer.getDefaultStopSet()),
        entry("_thai_", ThaiAnalyzer.getDefaultStopSet()),
        entry("_turkish_", TurkishAnalyzer.getDefaultStopSet())
    );

    /**
     * {@link #NAMED_STOP_WORDS} as seen by indices whose creation version records a Lucene version before
     * {@link Version#LUCENE_10_6_0}: identical except that {@code _thai_} resolves to the Lucene 10.5 list. Held in a nested class so
     * the Lucene 10.5 resource is only read once an old index actually resolves named stopwords.
     */
    private static final class Lucene105NamedStopWords {
        private static final Map<String, Set<?>> MAP;

        static {
            Map<String, Set<?>> map = new HashMap<>(NAMED_STOP_WORDS);
            map.put("_thai_", ThaiLucene105StopWords.defaultStopSet());
            MAP = Map.copyOf(map);
        }
    }

    /**
     * The named stopword sets ({@code _english_}, {@code _thai_}, ...) that apply to an index created at {@code indexCreatedVersion}.
     * Named sets must follow the index's creation version because a set that changes under an existing index would remove different
     * terms at query time than were removed at index time.
     */
    private static Map<String, Set<?>> namedStopWords(IndexVersion indexCreatedVersion) {
        return ThaiLucene105StopWords.appliesTo(indexCreatedVersion) ? Lucene105NamedStopWords.MAP : NAMED_STOP_WORDS;
    }

    public static CharArraySet parseWords(
        Environment env,
        Settings settings,
        String name,
        CharArraySet defaultWords,
        Map<String, Set<?>> namedWords,
        boolean ignoreCase
    ) {
        String value = settings.get(name);
        if (value != null) {
            if ("_none_".equals(value)) {
                return CharArraySet.EMPTY_SET;
            } else {
                return resolveNamedWords(settings.getAsList(name), namedWords, ignoreCase);
            }
        }
        List<String> pathLoadedWords = getWordList(env, settings, name);
        if (pathLoadedWords != null) {
            return resolveNamedWords(pathLoadedWords, namedWords, ignoreCase);
        }
        return defaultWords;
    }

    /**
     * Parses the {@code common_words} setting, resolving named sets such as {@code _thai_} as they apply to an index created at
     * {@code indexCreatedVersion}.
     */
    public static CharArraySet parseCommonWords(
        IndexVersion indexCreatedVersion,
        Environment env,
        Settings settings,
        CharArraySet defaultCommonWords,
        boolean ignoreCase
    ) {
        return parseWords(env, settings, "common_words", defaultCommonWords, namedStopWords(indexCreatedVersion), ignoreCase);
    }

    /**
     * Resolves named sets as they apply to an index created at the current version.
     *
     * @deprecated use {@link #parseCommonWords(IndexVersion, Environment, Settings, CharArraySet, boolean)} so that named sets follow
     * the index's creation version.
     */
    @Deprecated
    public static CharArraySet parseCommonWords(Environment env, Settings settings, CharArraySet defaultCommonWords, boolean ignoreCase) {
        return parseCommonWords(IndexVersion.current(), env, settings, defaultCommonWords, ignoreCase);
    }

    public static CharArraySet parseArticles(Environment env, Settings settings) {
        boolean articlesCase = settings.getAsBoolean("articles_case", false);
        return parseWords(env, settings, "articles", null, null, articlesCase);
    }

    /**
     * Parses the {@code stopwords} setting (honouring {@code stopwords_case}), resolving named sets such as {@code _thai_} as they
     * apply to an index created at {@code indexCreatedVersion}.
     */
    public static CharArraySet parseStopWords(
        IndexVersion indexCreatedVersion,
        Environment env,
        Settings settings,
        CharArraySet defaultStopWords
    ) {
        boolean stopwordsCase = settings.getAsBoolean("stopwords_case", false);
        return parseStopWords(indexCreatedVersion, env, settings, defaultStopWords, stopwordsCase);
    }

    /**
     * Parses the {@code stopwords} setting, resolving named sets such as {@code _thai_} as they apply to an index created at
     * {@code indexCreatedVersion}.
     */
    public static CharArraySet parseStopWords(
        IndexVersion indexCreatedVersion,
        Environment env,
        Settings settings,
        CharArraySet defaultStopWords,
        boolean ignoreCase
    ) {
        return parseWords(env, settings, "stopwords", defaultStopWords, namedStopWords(indexCreatedVersion), ignoreCase);
    }

    /**
     * Resolves named sets as they apply to an index created at the current version.
     *
     * @deprecated use {@link #parseStopWords(IndexVersion, Environment, Settings, CharArraySet)} so that named sets follow the
     * index's creation version.
     */
    @Deprecated
    public static CharArraySet parseStopWords(Environment env, Settings settings, CharArraySet defaultStopWords) {
        return parseStopWords(IndexVersion.current(), env, settings, defaultStopWords);
    }

    /**
     * Resolves named sets as they apply to an index created at the current version.
     *
     * @deprecated use {@link #parseStopWords(IndexVersion, Environment, Settings, CharArraySet, boolean)} so that named sets follow
     * the index's creation version.
     */
    @Deprecated
    public static CharArraySet parseStopWords(Environment env, Settings settings, CharArraySet defaultStopWords, boolean ignoreCase) {
        return parseStopWords(IndexVersion.current(), env, settings, defaultStopWords, ignoreCase);
    }

    /**
     * Wraps a stop-word set for inclusion in an analyzer provider's {@code sharingKey()}. {@link
     * #parseStopWords(IndexVersion, Environment, Settings, CharArraySet)} builds the runtime set with the
     * {@code stopwords_case} flag, which toggles case-sensitive matching, so two recipes that differ
     * only in {@code stopwords_case} can tokenize differently. Folding the flag into the key here is
     * what keeps those recipes from resolving to one shared instance.
     */
    public static StableCharArraySet stableStopWords(Settings settings, CharArraySet stopWords) {
        return new StableCharArraySet(stopWords, settings.getAsBoolean("stopwords_case", false));
    }

    /** Keys an unconfigured default stop set, whatever case mode it was loaded with. */
    private enum DefaultStopWords {
        INSTANCE
    }

    /**
     * Wraps a stop set parsed with {@code ignoreCase} for a {@code sharingKey()}. With no stop words configured, parsing returns
     * {@code defaultStopWords} as is, ignoring {@code ignoreCase}, so it is keyed by a marker rather than its words and a case mode.
     */
    public static Object stableStopWords(CharArraySet stopWords, CharArraySet defaultStopWords, boolean ignoreCase) {
        return stopWords == defaultStopWords ? DefaultStopWords.INSTANCE : new StableCharArraySet(stopWords, ignoreCase);
    }

    /**
     * A SHA-256 of {@code text}, as hex, to stand in for large text in a {@code sharingKey()}. Hashes UTF-16 code units, not an
     * encoding, so unpaired surrogates stay distinct.
     */
    public static String sha256Hex(CharSequence text) {
        MessageDigest digest = MessageDigests.sha256();
        byte[] buf = new byte[8192];
        int n = 0;
        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            buf[n++] = (byte) (c >>> 8);
            buf[n++] = (byte) c;
            if (n == buf.length) {
                digest.update(buf, 0, n);
                n = 0;
            }
        }
        digest.update(buf, 0, n);
        return MessageDigests.toHexString(digest.digest());
    }

    /**
     * A parsed user dictionary with a SHA-256 of its rules. Dictionaries have no value equality and their rules can be large, so the
     * hash stands in for them in sharing keys. Both are null when there are no rules.
     */
    public record LoadedUserDictionary<T>(T dictionary, String rulesSha256) {
        public static <T> LoadedUserDictionary<T> none() {
            return new LoadedUserDictionary<>(null, null);
        }
    }

    private static CharArraySet resolveNamedWords(Collection<String> words, Map<String, Set<?>> namedWords, boolean ignoreCase) {
        if (namedWords == null) {
            return new CharArraySet(words, ignoreCase);
        }
        CharArraySet setWords = new CharArraySet(words.size(), ignoreCase);
        for (String word : words) {
            if (namedWords.containsKey(word)) {
                setWords.addAll(namedWords.get(word));
            } else {
                setWords.add(word);
            }
        }
        return setWords;
    }

    public static CharArraySet getWordSet(Environment env, Settings settings, String settingsPrefix) {
        List<String> wordList = getWordList(env, settings, settingsPrefix);
        if (wordList == null) {
            return null;
        }
        boolean ignoreCase = settings.getAsBoolean(settingsPrefix + "_case", false);
        return new CharArraySet(wordList, ignoreCase);
    }

    /**
     * Thin wrapper that exposes a stable {@code hashCode} for a {@link CharArraySet}, suitable for
     * inclusion in a factory's {@code sharingKey()} record. The wrapper holds a reference to the
     * source set (which the owning factory retains anyway for runtime use) and a single precomputed
     * {@code int} hash, so cache entries do not duplicate the set's contents.
     *
     * <p>Why this exists: {@link CharArraySet#hashCode} (inherited from {@code AbstractSet}) is not
     * stable across calls because {@code CharArrayMap.MapEntry#getKey} clones the key
     * {@code char[]} on every iteration and {@code char[].hashCode} is identity-based — the sum
     * varies per call. {@link CharArraySet#equals} however IS content-based (via
     * {@code containsAll}) and works correctly, so this wrapper precomputes the hash once at
     * construction and delegates equals to the underlying set.
     *
     * <p>Two sets with the same content compare equal and produce the same hash; different
     * content is detected by {@link CharArraySet#equals} on a hash collision, so there is no
     * possibility of an incorrect cache hit.
     *
     * <p><b>Case sensitivity:</b> a {@link CharArraySet} built with {@code ignoreCase=true} matches
     * differently from one built with {@code ignoreCase=false}, but that flag does NOT change the
     * stored content — so {@link CharArraySet#equals} (content-based) reports two sets that differ
     * only in case mode as equal. If left unaccounted for, two factories whose only difference is a
     * {@code *_case} / {@code ignore_case} setting would wrongly share one analyzer instance. The
     * {@code caseInsensitive} flag is therefore folded into both {@code equals} and {@code hashCode}.
     * Callers whose set is built from a configurable case setting MUST use the two-argument
     * constructor; the single-argument constructor is reserved for sets whose case-sensitivity is
     * fixed (and is treated as case-sensitive).
     */
    public static final class StableCharArraySet {
        private final CharArraySet set;
        private final boolean caseInsensitive;
        private final int hash;

        public StableCharArraySet(CharArraySet set) {
            this(set, false);
        }

        public StableCharArraySet(CharArraySet set, boolean caseInsensitive) {
            // The set is captured by reference and its content is folded into the cached hash below;
            // callers must not mutate it after wrapping, or the hash (and any sharing key derived from
            // it) goes stale.
            this.set = set;
            this.caseInsensitive = caseInsensitive;
            this.hash = 31 * computeHash(set) + (caseInsensitive ? 1 : 0);
        }

        private static int computeHash(CharArraySet set) {
            if (set == null || set.isEmpty()) {
                return 0;
            }
            // Sum the per-term char[] hashes. Addition is commutative, so the result is independent of
            // CharArraySet's (unspecified) iteration order without sorting or allocating a String per
            // term — cheaper than a sort while staying content-stable.
            int h = 0;
            for (Object o : set) {
                h += Arrays.hashCode((char[]) o);
            }
            return h;
        }

        @Override
        public int hashCode() {
            return hash;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (o instanceof StableCharArraySet other) {
                // computeHash maps null and empty to the same hash (0), so a null-set instance and a
                // non-null one can collide and reach equals(). Guard set != null before calling
                // set.equals(other.set): a null receiver would otherwise NPE. null and empty are then
                // reported unequal, which is safe (it only forgoes a sharing opportunity, never shares
                // wrongly).
                return caseInsensitive == other.caseInsensitive && (set == other.set || (set != null && set.equals(other.set)));
            }
            return false;
        }
    }

    /**
     * Fetches a list of words from the specified settings file. The list should either be available at the key
     * specified by settingsPrefix or in a file specified by settingsPrefix + _path.
     *
     * @throws IllegalArgumentException
     *          If the word list cannot be found at either key.
     */
    public static List<String> getWordList(Environment env, Settings settings, String settingPrefix) {
        return getWordList(env, settings, settingPrefix + "_path", settingPrefix, true);
    }

    /**
     * Fetches a list of words from the specified settings file. The list should either be available at the key
     * specified by <code>settingList</code> or in a file specified by <code>settingPath</code>.
     *
     * @throws IllegalArgumentException
     *          If the word list cannot be found at either key.
     */
    public static List<String> getWordList(
        Environment env,
        Settings settings,
        String settingPath,
        String settingList,
        boolean removeComments
    ) {
        String wordListPath = settings.get(settingPath, null);

        if (wordListPath == null) {
            return settings.getAsList(settingList, null);
        }

        final Path path = env.configDir().resolve(wordListPath);

        try {
            return loadWordList(path, settingPath, removeComments);
        } catch (CharacterCodingException ex) {
            String message = Strings.format(
                "Unsupported character encoding detected while reading %s: %s - files must be UTF-8 encoded",
                settingPath,
                path
            );
            throw new IllegalArgumentException(message, ex);
        } catch (IOException ioe) {
            if (isNotEntitled(ioe)) {
                throw new IllegalArgumentException(Strings.format("Access denied trying to read file %s: %s", settingPath, path), ioe);
            }
            String message = Strings.format("IOException while reading %s: %s", settingPath, path);
            throw new IllegalArgumentException(message, ioe);
        } catch (SecurityException ace) {
            throw new IllegalArgumentException(Strings.format("Access denied trying to read file %s: %s", settingPath, path), ace);
        }
    }

    public static List<String> getWordList(
        Environment env,
        Settings settings,
        String settingPath,
        String settingList,
        String settingLenient,
        boolean removeComments,
        boolean checkDuplicate
    ) {
        boolean deduplicateDictionary = settings.getAsBoolean(settingLenient, false);
        final List<String> ruleList = getWordList(env, settings, settingPath, settingList, removeComments);
        if (ruleList != null && ruleList.isEmpty() == false && checkDuplicate) {
            return deDuplicateRules(ruleList, deduplicateDictionary == false);
        }
        return ruleList;
    }

    /**
     * This method checks for any duplicate rules in the provided ruleList. Each rule in the list is parsed with CSVUtil.parse
     * to separate the rule into individual components, represented as a String array. Only the first component from each rule
     * is considered in the duplication check.
     *
     * The method will ignore any line that starts with a '#' character, treating it as a comment.
     *
     * The check is performed by adding the first component of each rule into a HashSet (dup), which does not allow duplicates.
     * If the addition to the HashSet returns false, it means that item was already present in the set, indicating a duplicate.
     * In such a case, an IllegalArgumentException is thrown specifying the duplicate term and the line number in the original list.
     *
     * Optionally the function will return the deduplicated list
     *
     * @param ruleList The list of rules to check for duplicates.
     * @throws IllegalArgumentException If a duplicate rule is found.
     */
    private static List<String> deDuplicateRules(List<String> ruleList, boolean failOnDuplicate) {
        Set<String> duplicateKeys = new HashSet<>();
        List<String> deduplicatedList = new ArrayList<>();
        for (int lineNum = 0; lineNum < ruleList.size(); lineNum++) {
            String line = ruleList.get(lineNum);
            // ignore lines beginning with # as those are comments
            if (line.startsWith("#") == false) {
                String[] values = CSVUtil.parse(line);
                if (duplicateKeys.add(values[0]) == false) {
                    if (failOnDuplicate) {
                        throw new IllegalArgumentException(
                            "Found duplicate term [" + values[0] + "] in user dictionary " + "at line [" + (lineNum + 1) + "]"
                        );
                    } else {
                        logger.warn("Ignoring duplicate term [" + values[0] + "] in user dictionary " + "at line [" + (lineNum + 1) + "]");
                    }
                } else {
                    deduplicatedList.add(line);
                }
            } else {
                deduplicatedList.add(line);
            }
        }

        return Collections.unmodifiableList(deduplicatedList);
    }

    /**
     * The opening boundary of a PEM block that is never an analysis resource, in any of its forms.
     */
    private static final Pattern DISALLOWED_PEM_BOUNDARY = Pattern.compile("-----BEGIN [A-Z0-9 ]*PRIVATE KEY");

    /**
     * Analysis components read files that are named in index settings and in search requests, so the name is chosen by a user who
     * may hold very few privileges. Some files that live in the config directory next to genuine analysis resources are never
     * analysis resources, so they are refused outright instead of being handed to a parser.
     * <p>
     * The whole content is checked rather than only its start, because such a file may carry arbitrary text ahead of the block
     * that identifies it. Components that read a file from the config directory themselves, rather than through
     * {@link #getWordList} or {@link #getReaderFromFile}, must call this on the content they read before they parse it.
     *
     * @param content the content of the file, or any part of it such as a single line
     * @param setting the name of the setting the file was named in, for the error message
     * @param path the resolved path of the file, for the error message
     * @throws IllegalArgumentException if the content is not that of an analysis resource
     */
    public static void validateResourceContent(CharSequence content, String setting, Path path) {
        if (DISALLOWED_PEM_BOUNDARY.matcher(content).find()) {
            // The message deliberately names the file only, and says nothing about its content
            throw new IllegalArgumentException(
                Strings.format("Refusing to read file %s: %s because it is not a valid analysis resource", setting, path)
            );
        }
    }

    /**
     * As {@link #validateResourceContent(CharSequence, String, Path)}, for a component that reads the file as raw bytes, such
     * as an XML file that declares its own encoding. The bytes are not decoded as UTF-8, so a file in another encoding is never
     * refused because it fails to decode.
     */
    public static void validateResourceContent(byte[] content, String setting, Path path) {
        // ISO-8859-1 maps every byte to one char, so the ASCII boundary matches whatever encoding the file uses
        validateResourceContent(new String(content, StandardCharsets.ISO_8859_1), setting, path);
    }

    private static List<String> loadWordList(Path path, String setting, boolean removeComments) throws IOException {
        final List<String> result = new ArrayList<>();
        try (BufferedReader br = Files.newBufferedReader(path, StandardCharsets.UTF_8)) {
            String word;
            while ((word = br.readLine()) != null) {
                validateResourceContent(word, setting, path);
                if (Strings.hasText(word) == false) {
                    continue;
                }
                if (removeComments == false || word.startsWith("#") == false) {
                    result.add(word.trim());
                }
            }
        }
        return result;
    }

    /**
     * The file is read once and validated in full, as described by {@link #validateResourceContent(CharSequence, String, Path)},
     * before a reader over that same content is returned.
     *
     * @return null If no settings set for "settingsPrefix" then return <code>null</code>.
     * @throws IllegalArgumentException
     *          If the Reader can not be instantiated.
     */
    public static Reader getReaderFromFile(Environment env, String filePath, String settingPrefix) {
        if (filePath == null) {
            return null;
        }
        final Path path = env.configDir().resolve(filePath);
        try {
            // Decoded while it is read, so a file that is not UTF-8 is refused at its first malformed byte however large it is.
            // Files.readString would load all of it before decoding any of it.
            String content = Streams.copyToString(Files.newBufferedReader(path, StandardCharsets.UTF_8));
            validateResourceContent(content, settingPrefix + "_path", path);
            return new StringReader(content);
        } catch (CharacterCodingException ex) {
            String message = String.format(
                Locale.ROOT,
                "Unsupported character encoding detected while reading %s_path: %s files must be UTF-8 encoded",
                settingPrefix,
                path.toString()
            );
            throw new IllegalArgumentException(message, ex);
        } catch (IOException ioe) {
            if (isNotEntitled(ioe)) {
                throw new IllegalArgumentException(
                    String.format(Locale.ROOT, "Access denied trying to read file %s_path: %s", settingPrefix, path.toString()),
                    ioe
                );
            }
            String message = String.format(Locale.ROOT, "IOException while reading %s_path: %s", settingPrefix, path.toString());
            throw new IllegalArgumentException(message, ioe);
        }
    }

    public static Reader getReaderFromIndex(
        Set<String> synonymsSets,
        SynonymsManagementAPIService synonymsManagementAPIService,
        boolean ignoreMissing
    ) {
        return getRulesFromIndex(synonymsSets, synonymsManagementAPIService, ignoreMissing).reader();
    }

    /**
     * Synonym rules read from the {@code .synonyms} index. {@code degraded} is set when {@code ignoreMissing}
     * skipped some of the sets or swallowed a failure to load them, so {@code reader} lacks some or all of the
     * sets' rules.
     */
    public record IndexRules(Reader reader, boolean degraded) {}

    public static IndexRules getRulesFromIndex(
        Set<String> synonymsSets,
        SynonymsManagementAPIService synonymsManagementAPIService,
        boolean ignoreMissing
    ) {
        boolean degraded;
        PlainActionFuture<SynonymsManagementAPIService.SynonymSetRules> future = new PlainActionFuture<>();
        synonymsManagementAPIService.getSynonymSetRules(synonymsSets, ignoreMissing, future);

        PagedResult<SynonymRule> result;
        try {
            SynonymsManagementAPIService.SynonymSetRules setRules = future.actionGet();
            result = setRules.rules();
            degraded = setRules.missingSetIds().isEmpty() == false;
        } catch (Exception e) {
            if (ignoreMissing == false) {
                throw e;
            }
            boolean notFound = e instanceof ResourceNotFoundException;
            String message = Strings.format(
                "Synonyms sets %s %s. Synonyms will not be applied to search results on indices that use this synonym filter",
                synonymsSets,
                notFound ? "not found" : "could not be loaded"
            );
            if (notFound) {
                logger.warn(message);
            } else {
                logger.error(message, e);
            }
            result = new PagedResult<>(0, new SynonymRule[0]);
            degraded = true;
        }

        StringBuilder sb = new StringBuilder();
        for (SynonymRule rule : result.pageResults()) {
            sb.append(rule.synonyms()).append(System.lineSeparator());
        }
        return new IndexRules(new StringReader(sb.toString()), degraded);
    }

    private static boolean isNotEntitled(IOException ioe) {
        for (Throwable cause = ioe.getCause(); cause != null; cause = cause.getCause()) {
            if (cause.getClass().getName().equals("org.elasticsearch.entitlement.bridge.NotEntitledException")) {
                return true;
            }
        }
        return false;
    }
}
