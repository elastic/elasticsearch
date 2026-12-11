/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.simdjson;

import org.elasticsearch.core.PathUtils;
import org.elasticsearch.xcontent.XContentParseException;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentParserConfiguration;
import org.elasticsearch.xcontent.XContentType;

import java.io.IOException;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.TreeMap;
import java.util.stream.Stream;

/**
 * Runs the <a href="https://github.com/nst/JSONTestSuite">JSONTestSuite</a> {@code test_parsing} corpus
 * through {@link JsonDocumentParser}.
 *
 * <p>The corpus is not part of this repository. These tests are skipped unless {@value #CORPUS_DIR_PROPERTY}
 * names a JSONTestSuite checkout (or its {@code test_parsing} directory):
 * <pre>{@code
 * ./gradlew :libs:simdjson:test --tests '*JsonTestSuiteTests' -Dtests.jsontestsuite.dir=/path/to/JSONTestSuite
 * }</pre>
 * or Gradle can fetch the latest upstream {@code master} (see {@code libs/simdjson/build.gradle}):
 * <pre>{@code
 * ./gradlew :libs:simdjson:test --tests '*JsonTestSuiteTests' -PjsonTestSuite
 * }</pre>
 *
 * <p>In JSONTestSuite convention, file names encode the expected outcome: {@code y_} must be accepted,
 * {@code n_} must be rejected and {@code i_} is implementation defined. "Rejected" means a {@link
 * JsonParsingException}; any other throwable (including {@link StackOverflowError} and {@link
 * ArrayIndexOutOfBoundsException}) is a crash and is always a failure.
 *
 * <p>This parser only supports a top level object by design (see {@code SimdJsonDirectWalker}), so
 * {@code y_} files whose root is not an object are expected to be rejected and are reported separately
 * as unsupported rather than as failures.
 */
public class JsonTestSuiteTests extends SimdJsonTestCase {

    /** Directory of a JSONTestSuite checkout, or of its {@code test_parsing} directory. */
    static final String CORPUS_DIR_PROPERTY = "tests.jsontestsuite.dir";

    private enum Outcome {
        ACCEPTED,
        REJECTED,
        CRASHED
    }

    /** The corpus exactly as shipped. Non-object roots are unsupported by this parser, see the class Javadoc. */
    public void testParsingCorpus() throws IOException {
        runCorpus(false);
    }

    /**
     * Every document embedded as {@code {"k":<document>}}. {@code {"k":T}} is valid exactly when {@code T} is
     * {@code whitespace value whitespace}, so wrapping preserves each file's y/n expectation while letting the
     * whole corpus (arrays, scalars, strings, numbers) reach the object-only walker.
     */
    public void testParsingCorpusWrappedInObject() throws IOException {
        runCorpus(true);
    }

    private void runCorpus(boolean wrapInObject) throws IOException {
        Path dir = corpusDir();
        JsonDocumentParser parser = new SimdJsonParserPool(1 << 20).forCurrentThread();

        List<String> mustAcceptButRejected = new ArrayList<>();
        List<String> mustRejectButAccepted = new ArrayList<>();
        List<String> crashes = new ArrayList<>();
        List<String> unsupportedRoot = new ArrayList<>();
        List<String> implementationDefined = new ArrayList<>();
        int total = 0;

        List<Path> files;
        try (Stream<Path> s = Files.list(dir)) {
            files = s.filter(p -> p.getFileName().toString().endsWith(".json")).sorted().toList();
        }
        for (Path file : files) {
            String name = file.getFileName().toString();
            byte[] bytes = Files.readAllBytes(file);
            if (wrapInObject) {
                bytes = wrapInObject(bytes);
            }
            total++;
            Outcome outcome;
            String detail = "";
            try {
                // Exact-length buffer: the strictest setup, since the parser documents that no padding is needed.
                parser.parseDocument(bytes, 0, bytes.length, new DiscardingHandler());
                outcome = Outcome.ACCEPTED;
            } catch (JsonParsingException e) {
                outcome = Outcome.REJECTED;
                detail = e.getMessage();
            } catch (Throwable t) {
                outcome = Outcome.CRASHED;
                detail = t.getClass().getSimpleName() + ": " + t.getMessage();
            }
            String line = name + " -> " + outcome + (detail.isEmpty() ? "" : " (" + detail + ")");
            if (outcome == Outcome.CRASHED) {
                crashes.add(line);
                continue;
            }
            switch (name.charAt(0)) {
                case 'y' -> {
                    if (outcome == Outcome.REJECTED) {
                        (wrapInObject || rootIsObject(bytes) ? mustAcceptButRejected : unsupportedRoot).add(line);
                    }
                }
                case 'n' -> {
                    if (outcome == Outcome.ACCEPTED) {
                        mustRejectButAccepted.add(line);
                    }
                }
                case 'i' -> implementationDefined.add(line);
                default -> throw new AssertionError("unexpected corpus file [" + name + "]");
            }
        }

        logger.info(
            "JSONTestSuite[wrapInObject={}]: total={} crashes={} mustAcceptButRejected={} mustRejectButAccepted={} "
                + "unsupportedNonObjectRoot={} implementationDefined={}",
            wrapInObject,
            total,
            crashes.size(),
            mustAcceptButRejected.size(),
            mustRejectButAccepted.size(),
            unsupportedRoot.size(),
            implementationDefined.size()
        );
        String report = "\nCRASHES:\n  "
            + String.join("\n  ", crashes)
            + "\nY_ OBJECT ROOT REJECTED:\n  "
            + String.join("\n  ", mustAcceptButRejected)
            + "\nN_ ACCEPTED:\n  "
            + String.join("\n  ", mustRejectButAccepted)
            + "\nY_ NON-OBJECT ROOT REJECTED (by design):\n  "
            + String.join("\n  ", unsupportedRoot)
            + "\nI_ (implementation defined):\n  "
            + String.join("\n  ", implementationDefined);
        assertTrue(report, crashes.isEmpty() && mustAcceptButRejected.isEmpty() && mustRejectButAccepted.isEmpty());
    }

    /** Resolves the externally supplied corpus, skipping the test when none was configured. */
    private static Path corpusDir() {
        String configured = System.getProperty(CORPUS_DIR_PROPERTY);
        assumeTrue(
            "JSONTestSuite corpus not configured; set -D" + CORPUS_DIR_PROPERTY + "=<checkout> or pass -PjsonTestSuite",
            configured != null && configured.isBlank() == false
        );
        Path dir = PathUtils.get(configured);
        Path testParsing = dir.resolve("test_parsing");
        if (Files.isDirectory(testParsing)) {
            dir = testParsing;
        }
        assertTrue("[" + dir + "] from -D" + CORPUS_DIR_PROPERTY + " is not a directory", Files.isDirectory(dir));
        return dir;
    }

    private static byte[] wrapInObject(byte[] document) {
        byte[] prefix = "{\"k\":".getBytes(StandardCharsets.UTF_8);
        byte[] wrapped = new byte[prefix.length + document.length + 1];
        System.arraycopy(prefix, 0, wrapped, 0, prefix.length);
        System.arraycopy(document, 0, wrapped, prefix.length, document.length);
        wrapped[wrapped.length - 1] = '}';
        return wrapped;
    }

    private record Verdict(Outcome outcome, String detail) {
        @Override
        public String toString() {
            return outcome + (detail.isEmpty() ? "" : "[" + detail + "]");
        }
    }

    private static Verdict simdjsonVerdict(JsonDocumentParser parser, byte[] bytes) {
        try {
            parser.parseDocument(bytes, 0, bytes.length, new DiscardingHandler());
            return new Verdict(Outcome.ACCEPTED, "");
        } catch (JsonParsingException e) {
            return new Verdict(Outcome.REJECTED, e.getMessage());
        } catch (Throwable t) {
            return new Verdict(Outcome.CRASHED, t.getClass().getSimpleName());
        }
    }

    /**
     * Jackson as exposed through {@link XContentParser} with {@link XContentParserConfiguration#EMPTY}, so it carries
     * Elasticsearch's defaults (e.g. strict duplicate key detection).
     *
     * @param drain if false, stop once the first root value has been consumed (what a caller that reads a single value
     *              observes); if true, additionally require end of input, which is what rejects trailing content.
     */
    private static Verdict jacksonVerdict(byte[] bytes, boolean drain) {
        try (XContentParser p = XContentType.JSON.xContent().createParser(XContentParserConfiguration.EMPTY, bytes)) {
            XContentParser.Token first = p.nextToken();
            if (first == null) {
                return new Verdict(Outcome.REJECTED, "no content");
            }
            if (first == XContentParser.Token.START_OBJECT || first == XContentParser.Token.START_ARRAY) {
                p.skipChildren();
            }
            if (drain && p.nextToken() != null) {
                return new Verdict(Outcome.REJECTED, "trailing token");
            }
            return new Verdict(Outcome.ACCEPTED, "");
        } catch (XContentParseException | IOException e) {
            return new Verdict(Outcome.REJECTED, e.getClass().getSimpleName());
        } catch (Throwable t) {
            return new Verdict(Outcome.CRASHED, t.getClass().getSimpleName());
        }
    }

    /**
     * Exploratory: prints, for every corpus file where simdjson or Jackson deviates from the y/n expectation (and for every
     * {@code i_} file), what each parser did. Never fails. The table is logged rather than asserted, and Gradle only echoes
     * the output of passing tests at {@code --info}, so run it with:
     * <pre>{@code
     * ./gradlew :libs:simdjson:test --tests '*JsonTestSuiteTests.testCompareWithJackson' -PjsonTestSuite -i
     * }</pre>
     * ({@code -Dtests.output=always} is not wired up in this build). It is also in the XML report under
     * {@code libs/simdjson/build/test-results/test/}.
     */
    public void testCompareWithJackson() throws IOException {
        Path dir = corpusDir();
        JsonDocumentParser parser = new SimdJsonParserPool(1 << 20).forCurrentThread();
        List<Path> files;
        try (Stream<Path> s = Files.list(dir)) {
            files = s.filter(p -> p.getFileName().toString().endsWith(".json")).sorted().toList();
        }
        StringBuilder out = new StringBuilder();
        for (boolean wrap : new boolean[] { false, true }) {
            TreeMap<String, String> rows = new TreeMap<>();
            int deviations = 0;
            for (Path file : files) {
                String name = file.getFileName().toString();
                byte[] original = Files.readAllBytes(file);
                byte[] bytes = wrap ? wrapInObject(original) : original;
                Verdict simd = simdjsonVerdict(parser, bytes);
                Verdict jacksonRoot = jacksonVerdict(bytes, false);
                Verdict jacksonFull = jacksonVerdict(bytes, true);
                // Unwrapped, simdjson intentionally rejects non-object roots, so that is not a deviation.
                boolean simdByDesign = wrap == false && rootIsObject(bytes) == false;
                boolean deviates = name.charAt(0) != 'i'
                    && ((simdByDesign == false && meetsExpectation(name, simd) == false)
                        || meetsExpectation(name, jacksonRoot) == false
                        || meetsExpectation(name, jacksonFull) == false);
                if (deviates || name.charAt(0) == 'i') {
                    if (deviates) {
                        deviations++;
                    }
                    rows.put(
                        name,
                        String.format(
                            Locale.ROOT,
                            "%-60s simdjson=%s%s | jackson(root)=%s | jackson(full)=%s",
                            name,
                            simd,
                            simdByDesign ? "(non-object root)" : "",
                            jacksonRoot,
                            jacksonFull
                        )
                    );
                }
            }
            out.append("\n=== wrapInObject=").append(wrap).append(" deviations(non-i_)=").append(deviations).append(" ===\n");
            rows.values().forEach(r -> out.append(r).append('\n'));
        }
        logger.info("JSONTestSuite simdjson vs jackson:{}", out);
    }

    private static boolean meetsExpectation(String fileName, Verdict verdict) {
        return switch (fileName.charAt(0)) {
            case 'y' -> verdict.outcome() == Outcome.ACCEPTED;
            case 'n' -> verdict.outcome() == Outcome.REJECTED;
            case 'i' -> verdict.outcome() != Outcome.CRASHED;
            default -> throw new AssertionError("unexpected corpus file [" + fileName + "]");
        };
    }

    private static boolean rootIsObject(byte[] bytes) {
        for (byte b : bytes) {
            if (b == ' ' || b == '\t' || b == '\n' || b == '\r') {
                continue;
            }
            return b == '{';
        }
        return false;
    }

    /** A handler that discards every event; only the accept/reject decision matters here. */
    private static final class DiscardingHandler implements JsonDocumentHandler {
        @Override
        public void startObject(String fieldName) {}

        @Override
        public void endObject() {}

        @Override
        public void emptyObject(String fieldName) {}

        @Override
        public void stringField(String fieldName, byte[] buf, int off, int len) {}

        @Override
        public void longField(String fieldName, long value, boolean fitsInt, byte[] srcBuf, int srcOff, int srcLen) {}

        @Override
        public void bigIntegerField(String fieldName, BigInteger value, byte[] srcBuf, int srcOff, int srcLen) {}

        @Override
        public void doubleField(String fieldName, double value, boolean fitsFloat, byte[] srcBuf, int srcOff, int srcLen) {}

        @Override
        public void booleanField(String fieldName, boolean value, byte[] srcBuf, int srcOff, int srcLen) {}

        @Override
        public void nullField(String fieldName) {}

        @Override
        public void startArray(String fieldName) {}

        @Override
        public void endArray() {}

        @Override
        public void arrayElemString(byte[] buf, int off, int len) {}

        @Override
        public void arrayElemLong(long value, boolean fitsInt) {}

        @Override
        public void arrayElemBigInteger(BigInteger value, byte[] srcBuf, int srcOff, int srcLen) {}

        @Override
        public void arrayElemDouble(double value, boolean fitsFloat) {}

        @Override
        public void arrayElemBoolean(boolean value) {}

        @Override
        public void arrayElemNull() {}

        @Override
        public void arrayElemStartObject() {}

        @Override
        public void arrayElemEndObject() {}

        @Override
        public void arrayElemStartArray() {}

        @Override
        public void arrayElemEndArray() {}
    }
}
