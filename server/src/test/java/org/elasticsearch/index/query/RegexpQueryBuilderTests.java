/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.query;

import org.apache.lucene.document.Field;
import org.apache.lucene.document.StringField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.StoredFields;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.RegexpQuery;
import org.apache.lucene.search.ScoreDoc;
import org.apache.lucene.store.Directory;
import org.apache.lucene.util.Accountable;
import org.apache.lucene.util.automaton.TooComplexToDeterminizeException;
import org.elasticsearch.common.ParsingException;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.core.Strings;
import org.elasticsearch.test.AbstractQueryTestCase;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.IntStream;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;

public class RegexpQueryBuilderTests extends AbstractQueryTestCase<RegexpQueryBuilder> {

    @Override
    protected RegexpQueryBuilder doCreateTestQueryBuilder() {
        RegexpQueryBuilder query = randomRegexpQuery();
        if (randomBoolean()) {
            List<RegexpFlag> flags = new ArrayList<>();
            int iter = randomInt(5);
            for (int i = 0; i < iter; i++) {
                flags.add(randomFrom(RegexpFlag.values()));
            }
            query.flags(flags.toArray(new RegexpFlag[flags.size()]));
        }
        if (randomBoolean()) {
            query.caseInsensitive(true);
        }
        if (randomBoolean()) {
            query.maxDeterminizedStates(randomInt(50000));
        }
        if (randomBoolean()) {
            query.rewrite(randomFrom(getRandomRewriteMethod()));
        }
        return query;
    }

    @Override
    protected Map<String, RegexpQueryBuilder> getAlternateVersions() {
        Map<String, RegexpQueryBuilder> alternateVersions = new HashMap<>();
        RegexpQueryBuilder regexpQuery = randomRegexpQuery();
        String contentString = Strings.format("""
            {
                "regexp" : {
                    "%s" : "%s"
                }
            }""", regexpQuery.fieldName(), regexpQuery.value());
        alternateVersions.put(contentString, regexpQuery);
        return alternateVersions;
    }

    private static RegexpQueryBuilder randomRegexpQuery() {
        // mapped or unmapped fields
        String fieldName = randomFrom(TEXT_FIELD_NAME, TEXT_ALIAS_FIELD_NAME, randomAlphaOfLengthBetween(1, 10));
        String value = randomAlphaOfLengthBetween(1, 10);
        return new RegexpQueryBuilder(fieldName, value);
    }

    @Override
    protected void doAssertLuceneQuery(RegexpQueryBuilder queryBuilder, Query query, SearchExecutionContext context) throws IOException {
        assertThat(query, instanceOf(RegexpQuery.class));
        RegexpQuery regexpQuery = (RegexpQuery) query;

        String expectedFieldName = expectedFieldName(queryBuilder.fieldName());
        assertThat(regexpQuery.getField(), equalTo(expectedFieldName));
    }

    public void testIllegalArguments() {
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> new RegexpQueryBuilder(null, "text"));
        assertEquals("field name is null or empty", e.getMessage());
        e = expectThrows(IllegalArgumentException.class, () -> new RegexpQueryBuilder("", "text"));
        assertEquals("field name is null or empty", e.getMessage());

        e = expectThrows(IllegalArgumentException.class, () -> new RegexpQueryBuilder("field", null));
        assertEquals("value cannot be null", e.getMessage());
    }

    public void testFromJson() throws IOException {
        String json = """
            {
              "regexp" : {
                "name.first" : {
                  "value" : "s.*y",
                  "flags_value" : 7,
                  "case_insensitive" : true,
                  "max_determinized_states" : 20000,
                  "boost" : 1.0
                }
              }
            }""";

        RegexpQueryBuilder parsed = (RegexpQueryBuilder) parseQuery(json);
        checkGeneratedJson(json, parsed);

        assertEquals(json, "s.*y", parsed.value());
        assertEquals(json, 20000, parsed.maxDeterminizedStates());
    }

    public void testFlagValuesMatchLucene10() {
        // nodes on Lucene 10 send and expect these values, so they must not change
        assertEquals(0x10000, RegexpFlag.COMPLEMENT.value());
        assertEquals(65791, RegexpFlag.ALL.value());
        assertEquals(65791, RegexpQueryBuilder.DEFAULT_FLAGS_VALUE);
        assertEquals(65791, RegexpFlag.resolveValue("ALL"));
        assertEquals(0x10001, RegexpFlag.resolveValue("INTERSECTION|COMPLEMENT"));
    }

    /**
     * The default flags read {@code ~} as complement, with and without a breaker: {@code a~bc} matches {@code a}, anything
     * but {@code b}, then {@code c}. Flags without {@code COMPLEMENT} read it as a literal tilde.
     */
    public void testComplement() throws IOException {
        try (Directory dir = newDirectory()) {
            try (IndexWriter writer = new IndexWriter(dir, newIndexWriterConfig())) {
                for (String value : List.of("abc", "adc", "a~bc")) {
                    writer.addDocument(List.of(new StringField(TEXT_FIELD_NAME, value, Field.Store.YES)));
                }
            }
            try (DirectoryReader reader = DirectoryReader.open(dir)) {
                IndexSearcher searcher = newSearcher(reader);
                SearchExecutionContext noBreaker = createSearchExecutionContext();
                SearchExecutionContext withBreaker = new SearchExecutionContext(noBreaker, createCircuitBreakerService());
                try {
                    for (SearchExecutionContext context : List.of(noBreaker, withBreaker)) {
                        RegexpQueryBuilder complement = new RegexpQueryBuilder(TEXT_FIELD_NAME, "a~bc");
                        assertEquals(Set.of("adc", "a~bc"), matchingValues(searcher, complement.toQuery(context)));
                        RegexpQueryBuilder literal = new RegexpQueryBuilder(TEXT_FIELD_NAME, "a~bc").flags(RegexpFlag.INTERSECTION);
                        assertEquals(Set.of("a~bc"), matchingValues(searcher, literal.toQuery(context)));
                    }
                } finally {
                    withBreaker.releaseQueryConstructionMemory();
                }
            }
        }
    }

    /** With a breaker, a {@code ~} pattern is built by the charged build, so a big one trips the breaker. */
    public void testComplementTripsBreaker() {
        assertCircuitBreakerTripsOnQueryConstruction("2mb", () -> new RegexpQueryBuilder(TEXT_FIELD_NAME, "[ab]{200}&~((a|b)*b(a|b){10})"));
    }

    /**
     * {@code max_determinized_states} does not change the fixed limit of a {@code ~} operand. It only applies with a
     * breaker, which determinizes the whole pattern.
     */
    public void testComplementOperandLimitIsFixed() throws IOException {
        SearchExecutionContext noBreaker = createSearchExecutionContext();
        SearchExecutionContext withBreaker = new SearchExecutionContext(noBreaker, createCircuitBreakerService());
        try {
            // .*a.{n} needs a DFA of 2^(n+1) states, so the fixed operand limit fits n = 12 but not n = 13
            for (SearchExecutionContext context : List.of(noBreaker, withBreaker)) {
                RegexpQueryBuilder tooComplex = new RegexpQueryBuilder(TEXT_FIELD_NAME, "~(.*a.{13})").maxDeterminizedStates(
                    Integer.MAX_VALUE
                );
                expectThrows(TooComplexToDeterminizeException.class, () -> tooComplex.toQuery(context));
            }
            // the |x keeps the pattern an NFA; a DFA is returned as is, so the limit of 10 would never be checked
            RegexpQueryBuilder lowLimit = new RegexpQueryBuilder(TEXT_FIELD_NAME, "~(.*a.{12})|x").maxDeterminizedStates(10);
            assertNotNull(lowLimit.toQuery(noBreaker));
            expectThrows(TooComplexToDeterminizeException.class, () -> lowLimit.toQuery(withBreaker));
        } finally {
            withBreaker.releaseQueryConstructionMemory();
        }
    }

    private static Set<String> matchingValues(IndexSearcher searcher, Query query) throws IOException {
        StoredFields storedFields = searcher.storedFields();
        Set<String> values = new HashSet<>();
        for (ScoreDoc hit : searcher.search(query, 10).scoreDocs) {
            values.add(storedFields.document(hit.doc).get(TEXT_FIELD_NAME));
        }
        return values;
    }

    public void testNumeric() throws Exception {
        RegexpQueryBuilder query = new RegexpQueryBuilder(INT_FIELD_NAME, "12");
        SearchExecutionContext context = createSearchExecutionContext();
        QueryShardException e = expectThrows(QueryShardException.class, () -> query.toQuery(context));
        assertEquals(
            "Can only use regexp queries on keyword and text fields - not on [mapped_int] which is of type [integer]",
            e.getMessage()
        );
    }

    public void testParseFailsWithMultipleFields() throws IOException {
        String json = """
            {
                "regexp": {
                  "user1": {
                    "value": "k.*y"
                  },
                  "user2": {
                    "value": "k.*y"
                  }
                }
            }""";
        ParsingException e = expectThrows(ParsingException.class, () -> parseQuery(json));
        assertEquals("[regexp] query doesn't support multiple fields, found [user1] and [user2]", e.getMessage());

        String shortJson = """
            {
                "regexp": {
                  "user1": "k.*y",
                  "user2": "k.*y"
                }
            }""";
        e = expectThrows(ParsingException.class, () -> parseQuery(shortJson));
        assertEquals("[regexp] query doesn't support multiple fields, found [user1] and [user2]", e.getMessage());
    }

    public void testRegexpQueryCircuitBreakerAccounting() throws IOException {
        assertCircuitBreakerAccountsForQuery(new RegexpQueryBuilder(TEXT_FIELD_NAME, ".*test.*pattern.*"));
    }

    public void testRegexpQueryContinuouslyAccountedDuringConstruction() {
        assertCircuitBreakerContinuouslyAccountsDuringConstruction(
            context -> context.getFieldType(TEXT_FIELD_NAME).regexpQuery(".*test.*pattern.*more.*", 0, 0, 10000, null, context)
        );
    }

    public void testRegexpQueryNoBreakerDipUnderConcurrency() throws Exception {
        assertNoBreakerDipUnderConcurrentConstruction(
            context -> context.getFieldType(TEXT_FIELD_NAME).regexpQuery(".*test.*pattern.*more.*", 0, 0, 10000, null, context)
        );
    }

    public void testRegexpCircuitBreakerTripsWithLowLimit() {
        assertCircuitBreakerTripsOnQueryConstruction("500kb", () -> {
            BoolQueryBuilder boolQuery = new BoolQueryBuilder();
            IntStream.range(0, 100)
                .forEach(
                    i -> boolQuery.should(
                        new RegexpQueryBuilder(TEXT_FIELD_NAME, "(pattern" + i + "|alternate" + i + "|option" + i + ").*")
                    )
                );
            return boolQuery;
        });
    }

    public void testRegexpFallbackOnUnmappedFieldChargesOnce() throws IOException {
        CircuitBreaker cb = createCircuitBreakerService();
        SearchExecutionContext context = new SearchExecutionContext(createSearchExecutionContext(), cb);
        context.setAllowUnmappedFields(true);
        try {
            long before = cb.getUsed();
            Query query = new RegexpQueryBuilder("unmapped_field", ".*pattern.*").toQuery(context);
            long delta = cb.getUsed() - before;

            assertThat(query, instanceOf(Accountable.class));
            assertEquals(
                "regexp fallback on an unmapped field must charge the breaker exactly once via the visitor walk",
                ((Accountable) query).ramBytesUsed(),
                delta
            );
        } finally {
            context.releaseQueryConstructionMemory();
        }
    }
}
