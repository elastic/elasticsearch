/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.docs;

import org.elasticsearch.core.PathUtils;
import org.elasticsearch.test.ESTestCase;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.hasSize;

/**
 * Checks that the {@code applies_to} tags in the hand-written ES|QL list snippets match the pages they link to,
 * following the "Update list files" rules in {@code docs/reference/query-languages/esql/README.md}.
 * Stack values are compared by lifecycle and start version, so equivalent spellings match. Range ends aren't compared.
 */
public class ListAppliesToDocsTests extends ESTestCase {

    private static final String ESQL_DOCS = "docs/reference/query-languages/esql";
    private static final String LISTS = "_snippets/lists";

    private static final Pattern ENTRY = Pattern.compile("^\\s*[*-] \\[([^\\]]+)\\]\\(([^)]+)\\)(.*)$");
    private static final Pattern TAG = Pattern.compile("\\{applies_to\\}`([^`]*)`");
    private static final Pattern INCLUDE = Pattern.compile("^\\s*:::+\\{include\\}\\s*(\\S+)");
    private static final Pattern HEADING = Pattern.compile("^#+ ");
    private static final Pattern BLOCK_START = Pattern.compile("^```+(yaml )?\\s*\\{applies_to\\}");
    private static final Pattern VERSION = Pattern.compile("^(\\d+)\\.(\\d+)(?:\\.\\d+)?$");

    private static final Map<String, String> GA = Map.of("stack", "ga", "serverless", "ga");

    private record Line(String text, Path file) {}

    private record PageAppliesTo(Map<String, String> values, Path file) {}

    public void testListTagsMatchPages() throws IOException {
        Result result = check(findDocsRoot());
        assertThat(
            "found too few list entries in [" + ESQL_DOCS + "/" + LISTS + "], is the parser broken?",
            result.entries(),
            greaterThan(100)
        );
        assertThat(
            "These ES|QL list entries disagree with the applies_to of the page they link to. "
                + "Update the list entry to match the page. "
                + "See \"Update list files\" in "
                + ESQL_DOCS
                + "/README.md for the rules.\n"
                + String.join("\n", result.problems())
                + "\n",
            result.problems(),
            empty()
        );
    }

    public void testNormalizeStackTreatsEquivalentSpellingsAsEqual() {
        assertEquals(normalizeStack("ga"), normalizeStack("ga 9.0"));
        assertEquals(normalizeStack("ga"), normalizeStack("ga 8.11.0"));
        assertEquals(normalizeStack("preview 9.1-9.3, ga 9.4+"), normalizeStack("preview =9.1, ga 9.4.0"));
        assertNotEquals(normalizeStack("ga 9.4"), normalizeStack("ga 9.5"));
        assertNotEquals(normalizeStack("preview 9.3"), normalizeStack("ga 9.3"));
        assertNotEquals(normalizeStack("preview 9.3, ga 9.4"), normalizeStack("ga 9.4"));
    }

    public void testParseTagsMergesRepeatedKeys() {
        assertEquals(
            Map.of("stack", "preview 9.3, ga 9.4", "serverless", "ga"),
            parseTags(" {applies_to}`stack: preview 9.3` {applies_to}`stack: ga 9.4` {applies_to}`serverless: ga`")
        );
        assertEquals(
            Map.of("stack", "ga 9.4", "serverless", "unavailable"),
            parseTags(" {applies_to}`stack: ga 9.4, serverless: unavailable`")
        );
    }

    public void testMatchingEntriesPass() throws IOException {
        Path docs = fixture(
            "* [`A`](../../commands/a.md) {applies_to}`serverless: ga` {applies_to}`stack: preview 9.3` {applies_to}`stack: ga 9.4`",
            "* [`B`](../../commands/b.md) {applies_to}`serverless: ga` {applies_to}`stack: ga`",
            "* [`C`](../../commands/c.md) {applies_to}`serverless: unavailable` {applies_to}`stack: ga 9.2`",
            "  * [`D`](../../ops.md#d) {applies_to}`serverless: preview` {applies_to}`stack: preview 9.1`"
        );
        write(docs, "commands/a.md", "# A", "", ":::{include} ../_snippets/a-layout.md", ":::");
        write(docs, "_snippets/a-layout.md", "```yaml {applies_to}", "stack: preview 9.3.0, ga 9.4.0", "serverless: ga", "```");
        write(docs, "commands/b.md", "# B", "", "No applies_to, so GA everywhere.");
        write(docs, "commands/c.md", "---", "applies_to:", "  stack: ga 9.2", "  serverless: unavailable", "---", "", "# C");
        write(docs, "ops.md", "# Ops", "", "## D [d]", "", "```{applies_to}", "stack: preview 9.1", "serverless: preview", "```");
        assertEquals(new Result(4, List.of()), check(docsRoot(docs)));
    }

    public void testAnchoredSectionWithoutBlockInheritsFromPage() throws IOException {
        Path docs = fixture(
            "* [`D`](../../ops.md#d) {applies_to}`serverless: preview` {applies_to}`stack: preview 9.3`",
            "* [`E`](../../ops.md#e) {applies_to}`serverless: ga` {applies_to}`stack: ga`"
        );
        write(
            docs,
            "ops.md",
            "---",
            "applies_to:",
            "  stack: preview 9.3",
            "  serverless: preview",
            "---",
            "",
            "# Ops",
            "",
            "## D [d]",
            "",
            "## E [e]"
        );
        Result result = check(docsRoot(docs));
        assertThat(result.problems(), hasSize(1));
        assertThat(result.problems().get(0), containsString("`E`: list says"));
    }

    public void testServerlessMismatchFails() throws IOException {
        Path docs = fixture("* [`A`](../../commands/a.md) {applies_to}`serverless: preview` {applies_to}`stack: ga 9.4`");
        write(docs, "commands/a.md", "# A", "", "```yaml {applies_to}", "stack: ga 9.4", "serverless: ga", "```");
        assertProblem(docs, "list says");
    }

    public void testStackStartVersionMismatchFails() throws IOException {
        Path docs = fixture("* [`A`](../../commands/a.md) {applies_to}`serverless: ga` {applies_to}`stack: ga 9.3`");
        write(docs, "commands/a.md", "# A", "", "```yaml {applies_to}", "stack: ga 9.4", "serverless: ga", "```");
        assertProblem(docs, "list says");
    }

    public void testDroppedPreviewTagFails() throws IOException {
        Path docs = fixture("* [`A`](../../commands/a.md) {applies_to}`serverless: ga` {applies_to}`stack: ga 9.4`");
        write(docs, "commands/a.md", "# A", "", "```yaml {applies_to}", "stack: preview 9.3, ga 9.4", "serverless: ga", "```");
        assertProblem(docs, "list says");
    }

    public void testTagWithoutServerlessFails() throws IOException {
        Path docs = fixture("* [`A`](../../commands/a.md) {applies_to}`stack: ga 9.4`");
        write(docs, "commands/a.md", "# A", "", "```yaml {applies_to}", "stack: ga 9.4", "serverless: ga", "```");
        assertProblem(docs, "must name both serverless and stack");
    }

    public void testUntaggedEntryFails() throws IOException {
        Path docs = fixture("* [`A`](../../commands/a.md)");
        write(docs, "commands/a.md", "# A", "", "No applies_to, so GA everywhere.");
        assertProblem(docs, "must name both serverless and stack");
    }

    public void testPageWithoutServerlessKeyFails() throws IOException {
        Path docs = fixture("* [`A`](../../commands/a.md) {applies_to}`serverless: ga` {applies_to}`stack: ga 9.4`");
        write(docs, "commands/a.md", "# A", "", "```yaml {applies_to}", "stack: ga 9.4", "```");
        assertProblem(docs, "has no serverless key");
    }

    public void testBrokenLinkFails() throws IOException {
        Path docs = fixture("* [`A`](../../commands/missing.md)");
        assertProblem(docs, "doesn't resolve to a file");
    }

    public void testMissingAnchorFails() throws IOException {
        Path docs = fixture("* [`D`](../../ops.md#missing)");
        write(docs, "ops.md", "# Ops", "", "## D [d]");
        assertProblem(docs, "anchor [missing] not found");
    }

    public void testMissingIncludeFails() throws IOException {
        Path docs = fixture("* [`A`](../../commands/a.md)");
        write(docs, "commands/a.md", "# A", "", ":::{include} ../_snippets/missing.md", ":::");
        assertProblem(docs, "don't resolve to a file");
    }

    public void testBlockAfterNextHeadingIsIgnored() throws IOException {
        Path docs = fixture("* [`A`](../../commands/a.md) {applies_to}`serverless: ga` {applies_to}`stack: ga`");
        write(docs, "commands/a.md", "# A", "", "## Later", "", "```yaml {applies_to}", "stack: preview 9.3", "serverless: preview", "```");
        assertEquals(new Result(1, List.of()), check(docsRoot(docs)));
    }

    /** Creates a docs root whose only list file holds {@code entries}, and returns the ES|QL docs directory. */
    private Path fixture(String... entries) throws IOException {
        Path esql = createTempDir().resolve(ESQL_DOCS);
        write(esql, LISTS + "/list.md", entries);
        return esql;
    }

    /** Fixtures sit at {@code <tmp>/docs/reference/query-languages/esql}, so the docs root is three levels up. */
    private static Path docsRoot(Path esql) {
        return esql.getParent().getParent().getParent();
    }

    private static void write(Path esql, String relative, String... lines) throws IOException {
        Path file = esql.resolve(relative);
        Files.createDirectories(file.getParent());
        Files.write(file, List.of(lines));
    }

    private static void assertProblem(Path esql, String expected) throws IOException {
        Result result = check(docsRoot(esql));
        assertThat(result.problems(), hasSize(1));
        assertThat(result.problems().get(0), containsString(expected));
    }

    record Result(int entries, List<String> problems) {}

    /** Checks every entry in the list snippets under {@code docs}. */
    static Result check(Path docs) throws IOException {
        Path esql = docs.resolve(ESQL_DOCS.substring("docs/".length()));
        Path lists = esql.resolve(LISTS);

        List<Path> listFiles;
        try (Stream<Path> stream = Files.list(lists)) {
            listFiles = stream.filter(p -> p.toString().endsWith(".md")).sorted().toList();
        }

        List<String> problems = new ArrayList<>();
        int entries = 0;
        for (Path listFile : listFiles) {
            List<String> lines = Files.readAllLines(listFile);
            for (int i = 0; i < lines.size(); i++) {
                Matcher m = ENTRY.matcher(lines.get(i));
                if (m.matches() == false) {
                    continue;
                }
                entries++;
                String where = LISTS + "/" + listFile.getFileName() + ":" + (i + 1) + " " + m.group(1);
                checkEntry(docs, esql, lists, where, m.group(2), m.group(3), problems);
            }
        }
        return new Result(entries, problems);
    }

    private static void checkEntry(Path docs, Path esql, Path lists, String where, String link, String rest, List<String> problems)
        throws IOException {
        Map<String, String> tags = parseTags(rest);

        String target = link;
        String anchor = null;
        int hash = link.indexOf('#');
        if (hash >= 0) {
            target = link.substring(0, hash);
            anchor = link.substring(hash + 1);
        }
        Path page = resolve(docs, lists, target);
        if (Files.exists(page) == false) {
            problems.add(where + ": link [" + link + "] doesn't resolve to a file");
            return;
        }

        List<String> missingIncludes = new ArrayList<>();
        List<Line> lines = expand(docs, page, new HashSet<>(), missingIncludes);
        if (missingIncludes.isEmpty() == false) {
            problems.add(where + ": includes " + missingIncludes + " in [" + esql.relativize(page) + "] don't resolve to a file");
            return;
        }
        int start = 0;
        if (anchor != null) {
            start = -1;
            for (int i = 0; i < lines.size(); i++) {
                String text = lines.get(i).text();
                if (HEADING.matcher(text).find() && text.contains("[" + anchor + "]")) {
                    start = i;
                    break;
                }
            }
            if (start < 0) {
                problems.add(where + ": anchor [" + anchor + "] not found in [" + esql.relativize(page) + "]");
                return;
            }
        }
        PageAppliesTo pageAppliesTo = pageAppliesTo(lines, start);
        if (pageAppliesTo == null && start > 0) {
            // an anchored section without its own block inherits from the page
            pageAppliesTo = pageAppliesTo(lines, 0);
        }
        Map<String, String> pageValues = pageAppliesTo == null ? GA : pageAppliesTo.values();
        String pageSource = pageAppliesTo == null
            ? esql.relativize(page) + " (no applies_to, so GA)"
            : String.valueOf(esql.relativize(pageAppliesTo.file()));

        if (tags.containsKey("stack") == false || tags.containsKey("serverless") == false) {
            problems.add(
                where + ": list tag " + tags + " must name both serverless and stack, page [" + pageSource + "] says " + pageValues
            );
            return;
        }
        if (pageValues.containsKey("serverless") == false) {
            problems.add(where + ": page [" + pageSource + "] has no serverless key: " + pageValues);
            return;
        }
        if (sameStack(tags, pageValues) == false || tags.get("serverless").equals(pageValues.get("serverless")) == false) {
            problems.add(where + ": list says " + tags + ", page [" + pageSource + "] says " + pageValues);
        }
    }

    /** Parses inline tags into a map, joining repeated keys with a comma. */
    static Map<String, String> parseTags(String text) {
        Map<String, String> tags = new LinkedHashMap<>();
        Matcher m = TAG.matcher(text);
        while (m.find()) {
            for (String segment : m.group(1).split(",\\s*(?=\\w+:)")) {
                int colon = segment.indexOf(':');
                if (colon < 0) {
                    continue;
                }
                String key = segment.substring(0, colon).trim();
                String value = segment.substring(colon + 1).trim();
                tags.merge(key, value, (a, b) -> a + ", " + b);
            }
        }
        return tags;
    }

    private static boolean sameStack(Map<String, String> a, Map<String, String> b) {
        return normalizeStack(a.get("stack")).equals(normalizeStack(b.get("stack")));
    }

    /** Normalizes a stack value to {@code lifecycle@major.minor} start points, counting anything before 9.0 as 9.0. */
    static Set<String> normalizeStack(String value) {
        Set<String> out = new TreeSet<>();
        if (value == null) {
            return out;
        }
        for (String part : value.split(",")) {
            String[] words = part.trim().split("\\s+");
            if (words.length == 0 || words[0].isEmpty()) {
                continue;
            }
            String version = words.length > 1 ? words[1] : "9.0";
            version = version.replace("=", "").replace("+", "");
            int dash = version.indexOf('-');
            if (dash >= 0) {
                version = version.substring(0, dash);
            }
            Matcher m = VERSION.matcher(version);
            if (m.matches()) {
                version = Integer.parseInt(m.group(1)) < 9 ? "9.0" : m.group(1) + "." + m.group(2);
            }
            out.add(words[0] + "@" + version);
        }
        return out;
    }

    /** Returns the page's front matter {@code applies_to}, or else the first block after {@code start}, before the next heading. */
    private static PageAppliesTo pageAppliesTo(List<Line> lines, int start) {
        int i = start;
        if (start == 0 && lines.isEmpty() == false && lines.get(0).text().strip().equals("---")) {
            Map<String, String> values = new LinkedHashMap<>();
            boolean inside = false;
            for (i = 1; i < lines.size() && lines.get(i).text().strip().equals("---") == false; i++) {
                String text = lines.get(i).text();
                if (text.startsWith("applies_to:")) {
                    inside = true;
                } else if (inside && text.startsWith("  ")) {
                    putKeyValue(values, text);
                } else {
                    inside = false;
                }
            }
            if (values.isEmpty() == false) {
                return new PageAppliesTo(values, lines.get(0).file());
            }
            i++;
        }
        boolean seenTitle = false;
        for (; i < lines.size(); i++) {
            String text = lines.get(i).text();
            if (HEADING.matcher(text).find() && i != start) {
                if (start == 0 && seenTitle == false && text.startsWith("# ")) {
                    seenTitle = true;
                } else {
                    return null;
                }
            }
            if (BLOCK_START.matcher(text).find()) {
                Map<String, String> values = new LinkedHashMap<>();
                Path file = lines.get(i).file();
                for (i++; i < lines.size() && lines.get(i).text().startsWith("```") == false; i++) {
                    putKeyValue(values, lines.get(i).text());
                }
                return new PageAppliesTo(values, file);
            }
        }
        return null;
    }

    private static void putKeyValue(Map<String, String> values, String text) {
        int colon = text.indexOf(':');
        if (colon < 0) {
            return;
        }
        String value = text.substring(colon + 1).trim();
        if (value.isEmpty() == false) {
            values.put(text.substring(0, colon).trim(), value);
        }
    }

    /** Reads a page with its includes inlined, collecting includes that don't resolve. */
    private static List<Line> expand(Path docs, Path file, Set<Path> seen, List<String> missing) throws IOException {
        List<Line> out = new ArrayList<>();
        if (seen.add(file) == false) {
            return out;
        }
        for (String text : Files.readAllLines(file)) {
            Matcher m = INCLUDE.matcher(text);
            if (m.find() == false) {
                out.add(new Line(text, file));
                continue;
            }
            Path included = resolve(docs, file.getParent(), m.group(1));
            if (Files.exists(included)) {
                out.addAll(expand(docs, included, seen, missing));
            } else {
                missing.add(m.group(1));
            }
        }
        return out;
    }

    /** Absolute links are relative to {@code docs/}. */
    private static Path resolve(Path docs, Path dir, String target) {
        return target.startsWith("/") ? docs.resolve(target.substring(1)).normalize() : dir.resolve(target).normalize();
    }

    /** Walks up from the working directory to find {@code docs/}. */
    private static Path findDocsRoot() {
        Path cur = PathUtils.get("").toAbsolutePath();
        for (int i = 0; i < 12 && cur != null; i++, cur = cur.getParent()) {
            if (Files.isDirectory(cur.resolve(ESQL_DOCS).resolve(LISTS))) {
                return cur.resolve("docs");
            }
        }
        throw new AssertionError("cannot locate [" + ESQL_DOCS + "/" + LISTS + "] from [" + PathUtils.get("").toAbsolutePath() + "]");
    }
}
