/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.analysis;

import org.elasticsearch.Build;
import org.elasticsearch.xpack.esql.TestAnalyzer;
import org.elasticsearch.xpack.esql.VersionMode;
import org.elasticsearch.xpack.esql.parser.QueryParams;
import org.junit.Before;

import java.util.List;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.paramAsConstant;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.withDefaultLimitWarning;
import static org.hamcrest.Matchers.containsString;

/**
 * Verification of {@code TOP_SEMANTIC_CHUNKS} while the function is only a shell: option and argument errors are reported as they are
 * for any function, and a call that is otherwise valid is rejected as not available yet.
 */
public class AnalyzerTopSemanticChunksTests extends AnalyzerTestCase {
    public AnalyzerTopSemanticChunksTests(VersionMode versionMode) {
        super(versionMode);
    }

    @Before
    public void requireSnapshot() {
        assumeTrue("TOP_SEMANTIC_CHUNKS is snapshot-only", Build.current().isSnapshot());
    }

    @Override
    protected List<String> filteredWarnings() {
        return withDefaultLimitWarning(super.filteredWarnings());
    }

    public void testValidCallIsNotAvailableYet() {
        books().error(
            "FROM books | EVAL c = TOP_SEMANTIC_CHUNKS(description, \"dragons\")",
            containsString("[TOP_SEMANTIC_CHUNKS] is not available yet")
        );
    }

    public void testValidCallWithOptionsIsNotAvailableYet() {
        books().error(
            "FROM books | EVAL c = TOP_SEMANTIC_CHUNKS(description, \"dragons\", "
                + "{\"num_chunks\": 3, \"order\": \"none\", \"num_words\": 20})",
            containsString("[TOP_SEMANTIC_CHUNKS] is not available yet")
        );
    }

    public void testQueryParameterFoldsToConstant() {
        books().error(
            "FROM books | EVAL c = TOP_SEMANTIC_CHUNKS(description, ?q)",
            containsString("[TOP_SEMANTIC_CHUNKS] is not available yet"),
            new QueryParams(List.of(paramAsConstant("q", "dragons")))
        );
    }

    public void testNumChunksBelowRange() {
        optionError("{\"num_chunks\": 0}", "'num_chunks' option must be an integer between 1 and 100, found [0]");
    }

    public void testNumChunksAboveRange() {
        optionError("{\"num_chunks\": 101}", "'num_chunks' option must be an integer between 1 and 100, found [101]");
    }

    public void testOrderMustBeScoreOrNone() {
        optionError("{\"order\": \"alphabetical\"}", "'order' option must be 'score' or 'none', found [alphabetical]");
    }

    public void testNumWordsCannotBeNegative() {
        optionError("{\"num_words\": -1}", "'num_words' option must be a non-negative integer, found [-1]");
    }

    public void testUnknownOption() {
        optionError("{\"num_snippets\": 3}", "Invalid option [num_snippets]");
    }

    public void testQueryMustBeConstant() {
        books().error(
            "FROM books | EVAL c = TOP_SEMANTIC_CHUNKS(description, publisher)",
            containsString("second argument of [TOP_SEMANTIC_CHUNKS(description, publisher)] must be a constant, received [publisher]")
        );
    }

    public void testFieldMustBeText() {
        books().error(
            "FROM books | EVAL c = TOP_SEMANTIC_CHUNKS(book_no, \"dragons\")",
            containsString(
                "first argument of [TOP_SEMANTIC_CHUNKS(book_no, \"dragons\")] must be [text], found value [book_no] type [keyword]"
            )
        );
    }

    private void optionError(String options, String expected) {
        books().error("FROM books | EVAL c = TOP_SEMANTIC_CHUNKS(description, \"dragons\", " + options + ")", containsString(expected));
    }

    private TestAnalyzer books() {
        return analyzer().addIndex("books", "mapping-books.json");
    }
}
