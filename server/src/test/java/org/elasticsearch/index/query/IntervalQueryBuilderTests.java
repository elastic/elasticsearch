/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.query;

import org.apache.lucene.analysis.core.KeywordAnalyzer;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.TextField;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.Term;
import org.apache.lucene.queries.intervals.IntervalQuery;
import org.apache.lucene.queries.intervals.Intervals;
import org.apache.lucene.queries.intervals.IntervalsSource;
import org.apache.lucene.search.BoostQuery;
import org.apache.lucene.search.FuzzyQuery;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.store.Directory;
import org.apache.lucene.tests.analysis.MockAnalyzer;
import org.apache.lucene.tests.index.RandomIndexWriter;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.common.ParsingException;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.compress.CompressedXContent;
import org.elasticsearch.common.lucene.search.Queries;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.Fuzziness;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.mapper.MapperService;
import org.elasticsearch.index.mapper.TextFamilyFieldType;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.script.Script;
import org.elasticsearch.script.ScriptContext;
import org.elasticsearch.script.ScriptType;
import org.elasticsearch.test.AbstractQueryTestCase;
import org.elasticsearch.xcontent.XContentBuilder;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import static java.util.Collections.singleton;
import static org.elasticsearch.xcontent.XContentFactory.jsonBuilder;
import static org.hamcrest.CoreMatchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.lessThanOrEqualTo;

public class IntervalQueryBuilderTests extends AbstractQueryTestCase<IntervalQueryBuilder> {

    private static final int HIGH_MAX_REGEX_LENGTH = 500_000;

    @Override
    protected IntervalQueryBuilder doCreateTestQueryBuilder() {
        return new IntervalQueryBuilder(TEXT_FIELD_NAME, createRandomSource(0, true));
    }

    @Override
    protected Settings createTestIndexSettings() {
        return Settings.builder()
            .put(super.createTestIndexSettings())
            .put(IndexSettings.MAX_REGEX_LENGTH_SETTING.getKey(), HIGH_MAX_REGEX_LENGTH)
            .build();
    }

    private static final String[] filters = new String[] {
        "containing",
        "contained_by",
        "not_containing",
        "not_contained_by",
        "overlapping",
        "not_overlapping",
        "before",
        "after" };

    private static final String MASKED_FIELD = "masked_field";
    private static final String NO_POSITIONS_FIELD = "no_positions_field";
    private static final String PREFIXED_FIELD = "prefixed_field";

    @Override
    protected void initializeAdditionalMappings(MapperService mapperService) throws IOException {
        XContentBuilder mapping = jsonBuilder().startObject()
            .startObject("_doc")
            .startObject("properties")
            .startObject(MASKED_FIELD)
            .field("type", "text")
            .endObject()
            .startObject(NO_POSITIONS_FIELD)
            .field("type", "text")
            .field("index_options", "freqs")
            .endObject()
            .startObject(PREFIXED_FIELD)
            .field("type", "text")
            .startObject("index_prefixes")
            .endObject()
            .endObject()
            .endObject()
            .endObject()
            .endObject();

        mapperService.merge("_doc", new CompressedXContent(Strings.toString(mapping)), MapperService.MergeReason.MAPPING_UPDATE);
    }

    private static IntervalsSourceProvider createRandomSource(int depth, boolean useScripts) {
        if (depth > 2) {
            return createRandomMatch(depth + 1, useScripts);
        }
        return switch (randomInt(20)) {
            case 0, 1 -> createRandomDisjunction(depth, useScripts);
            case 2, 3 -> createRandomCombine(depth, useScripts);
            default -> createRandomMatch(depth + 1, useScripts);
        };
    }

    static IntervalsSourceProvider.Disjunction createRandomDisjunction(int depth, boolean useScripts) {
        int orCount = randomInt(3) + 1;
        List<IntervalsSourceProvider> orSources = createRandomSourceList(depth, useScripts, orCount);
        return new IntervalsSourceProvider.Disjunction(orSources, createRandomFilter(depth + 1, useScripts));
    }

    static IntervalsSourceProvider.Combine createRandomCombine(int depth, boolean useScripts) {
        int count = randomInt(3) + 1;
        List<IntervalsSourceProvider> subSources = createRandomSourceList(depth, useScripts, count);
        boolean ordered = randomBoolean();
        int maxGaps = randomInt(5) - 1;
        IntervalsSourceProvider.IntervalFilter filter = createRandomFilter(depth + 1, useScripts);
        return new IntervalsSourceProvider.Combine(subSources, ordered, maxGaps, filter);
    }

    static List<IntervalsSourceProvider> createRandomSourceList(int depth, boolean useScripts, int count) {
        List<IntervalsSourceProvider> subSources = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            subSources.add(createRandomSource(depth + 1, useScripts));
        }
        return subSources;
    }

    private static IntervalsSourceProvider.IntervalFilter createRandomFilter(int depth, boolean useScripts) {
        if (depth < 3 && randomInt(20) > 18) {
            return createRandomNonNullFilter(depth, useScripts);
        }
        return null;
    }

    static IntervalsSourceProvider.IntervalFilter createRandomNonNullFilter(int depth, boolean useScripts) {
        if (useScripts == false || randomBoolean()) {
            return new IntervalsSourceProvider.IntervalFilter(createRandomSource(depth + 1, false), randomFrom(filters));
        }
        return new IntervalsSourceProvider.IntervalFilter(new Script(ScriptType.INLINE, "mockscript", "1", Collections.emptyMap()));
    }

    static IntervalsSourceProvider.Match createRandomMatch(int depth, boolean useScripts) {
        String useField = rarely() ? MASKED_FIELD : null;
        int wordCount = randomInt(3) + 1;
        List<String> words = new ArrayList<>();
        for (int i = 0; i < wordCount; i++) {
            words.add(randomRealisticUnicodeOfLengthBetween(4, 20));
        }
        String text = String.join(" ", words);
        boolean mOrdered = randomBoolean();
        int maxMGaps = randomInt(5) - 1;
        String analyzer = randomFrom("simple", "keyword", "whitespace");
        return new IntervalsSourceProvider.Match(text, maxMGaps, mOrdered, analyzer, createRandomFilter(depth + 1, useScripts), useField);
    }

    @Override
    public void testCacheability() throws IOException {
        IntervalQueryBuilder queryBuilder = new IntervalQueryBuilder(TEXT_FIELD_NAME, createRandomSource(0, false));
        SearchExecutionContext context = createSearchExecutionContext();
        QueryBuilder rewriteQuery = rewriteQuery(queryBuilder, new SearchExecutionContext(context));
        assertNotNull(rewriteQuery.toQuery(context));
        assertTrue("query should be cacheable: " + queryBuilder.toString(), context.isCacheable());

        IntervalsSourceProvider.IntervalFilter scriptFilter = new IntervalsSourceProvider.IntervalFilter(
            new Script(ScriptType.INLINE, "mockscript", "1", Collections.emptyMap())
        );
        IntervalsSourceProvider source = new IntervalsSourceProvider.Match("text", 0, true, "simple", scriptFilter, null);
        queryBuilder = new IntervalQueryBuilder(TEXT_FIELD_NAME, source);
        rewriteQuery = rewriteQuery(queryBuilder, new SearchExecutionContext(context));
        assertNotNull(rewriteQuery.toQuery(context));
        assertFalse("query with scripts should not be cacheable: " + queryBuilder.toString(), context.isCacheable());
    }

    @Override
    protected void doAssertLuceneQuery(IntervalQueryBuilder queryBuilder, Query query, SearchExecutionContext context) throws IOException {
        assertThat(query, instanceOf(IntervalQuery.class));
    }

    /**
     * The {@link IntervalQuery} that {@link IntervalQueryBuilder} builds for {@code source} on {@code field}.
     */
    private static IntervalQuery expectedQuery(String field, IntervalsSource source) {
        return new IntervalQuery(field, new ExpansionLimitIntervalsSource(source));
    }

    private static void assertExpansionLimitException(IllegalArgumentException e) {
        assertThat(e.getCause(), instanceOf(IllegalStateException.class));
        assertThat(e.getCause().getMessage(), containsString("expanded to too many terms (limit 1)"));
        assertThat(
            e.getMessage(),
            equalTo("[intervals] rule on field [" + TEXT_FIELD_NAME + "] " + e.getCause().getMessage() + "; use a more selective pattern")
        );
        assertThat(ExceptionsHelper.status(e), equalTo(RestStatus.BAD_REQUEST));
    }

    @Override
    public IntervalQueryBuilder mutateInstance(IntervalQueryBuilder instance) throws IOException {
        if (randomBoolean()) {
            return super.mutateInstance(instance); // just change name/boost
        }
        if (randomBoolean()) {
            return new IntervalQueryBuilder(KEYWORD_FIELD_NAME, instance.getSourceProvider());
        }
        return new IntervalQueryBuilder(TEXT_FIELD_NAME, createRandomSource(0, true));
    }

    public void testMatchInterval() throws IOException {

        String json = Strings.format("""
            {
              "intervals": {
                "%s": {
                  "match": {
                    "query": "Hello world"
                  }
                }
              }
            }""", TEXT_FIELD_NAME);

        IntervalQueryBuilder builder = (IntervalQueryBuilder) parseQuery(json);
        Query expected = expectedQuery(TEXT_FIELD_NAME, Intervals.unordered(Intervals.term("hello"), Intervals.term("world")));

        assertEquals(expected, builder.toQuery(createSearchExecutionContext()));

        json = Strings.format("""
            {
              "intervals": {
                "%s": {
                  "match": {
                    "query": "Hello world",
                    "max_gaps": 40
                  }
                }
              }
            }""", TEXT_FIELD_NAME);

        builder = (IntervalQueryBuilder) parseQuery(json);
        expected = expectedQuery(
            TEXT_FIELD_NAME,
            Intervals.maxgaps(40, Intervals.unordered(Intervals.term("hello"), Intervals.term("world")))
        );
        assertEquals(expected, builder.toQuery(createSearchExecutionContext()));

        json = Strings.format("""
            {
              "intervals": {
                "%s": {
                  "match": {
                    "query": "Hello world",
                    "ordered": true
                  },
                  "boost": 2
                }
              }
            }""", TEXT_FIELD_NAME);

        builder = (IntervalQueryBuilder) parseQuery(json);
        expected = new BoostQuery(expectedQuery(TEXT_FIELD_NAME, Intervals.ordered(Intervals.term("hello"), Intervals.term("world"))), 2);
        assertEquals(expected, builder.toQuery(createSearchExecutionContext()));

        json = Strings.format("""
            {
              "intervals": {
                "%s": {
                  "match": {
                    "query": "Hello world",
                    "max_gaps": 10,
                    "analyzer": "whitespace",
                    "ordered": true
                  }
                }
              }
            }""", TEXT_FIELD_NAME);

        builder = (IntervalQueryBuilder) parseQuery(json);
        expected = expectedQuery(
            TEXT_FIELD_NAME,
            Intervals.maxgaps(10, Intervals.ordered(Intervals.term("Hello"), Intervals.term("world")))
        );
        assertEquals(expected, builder.toQuery(createSearchExecutionContext()));

        json = Strings.format("""
            {
              "intervals": {
                "%s": {
                  "match": {
                    "query": "Hello world",
                    "max_gaps": 10,
                    "analyzer": "whitespace",
                    "use_field": "%s",
                    "ordered": true
                  }
                }
              }
            }""", TEXT_FIELD_NAME, MASKED_FIELD);

        builder = (IntervalQueryBuilder) parseQuery(json);
        expected = expectedQuery(
            TEXT_FIELD_NAME,
            Intervals.fixField(MASKED_FIELD, Intervals.maxgaps(10, Intervals.ordered(Intervals.term("Hello"), Intervals.term("world"))))
        );
        assertEquals(expected, builder.toQuery(createSearchExecutionContext()));

        json = Strings.format("""
            {
              "intervals": {
                "%s": {
                  "match": {
                    "query": "Hello world",
                    "max_gaps": 10,
                    "analyzer": "whitespace",
                    "ordered": true,
                    "filter": {
                      "containing": {
                        "match": {
                          "query": "blah"
                        }
                      }
                    }
                  }
                }
              }
            }""", TEXT_FIELD_NAME);

        builder = (IntervalQueryBuilder) parseQuery(json);
        expected = expectedQuery(
            TEXT_FIELD_NAME,
            Intervals.containing(
                Intervals.maxgaps(10, Intervals.ordered(Intervals.term("Hello"), Intervals.term("world"))),
                Intervals.term("blah")
            )
        );
        assertEquals(expected, builder.toQuery(createSearchExecutionContext()));
    }

    public void testOrInterval() throws IOException {

        String json = Strings.format("""
            {
              "intervals": {
                "%s": {
                  "any_of": {
                    "intervals": [
                      {
                        "match": {
                          "query": "one"
                        }
                      },
                      {
                        "match": {
                          "query": "two"
                        }
                      }
                    ]
                  }
                }
              }
            }""", TEXT_FIELD_NAME);
        IntervalQueryBuilder builder = (IntervalQueryBuilder) parseQuery(json);
        Query expected = expectedQuery(TEXT_FIELD_NAME, Intervals.or(Intervals.term("one"), Intervals.term("two")));
        assertEquals(expected, builder.toQuery(createSearchExecutionContext()));

        json = Strings.format("""
            {
              "intervals": {
                "%s": {
                  "any_of": {
                    "intervals": [
                      {
                        "match": {
                          "query": "one"
                        }
                      },
                      {
                        "match": {
                          "query": "two"
                        }
                      }
                    ],
                    "filter": {
                      "not_containing": {
                        "match": {
                          "query": "three"
                        }
                      }
                    }
                  }
                }
              }
            }""", TEXT_FIELD_NAME);
        builder = (IntervalQueryBuilder) parseQuery(json);
        expected = expectedQuery(
            TEXT_FIELD_NAME,
            Intervals.notContaining(Intervals.or(Intervals.term("one"), Intervals.term("two")), Intervals.term("three"))
        );
        assertEquals(expected, builder.toQuery(createSearchExecutionContext()));
    }

    public void testCombineInterval() throws IOException {

        String json = Strings.format("""
            {
              "intervals": {
                "%s": {
                  "all_of": {
                    "ordered": true,
                    "intervals": [
                      {
                        "match": {
                          "query": "one"
                        }
                      },
                      {
                        "all_of": {
                          "ordered": false,
                          "intervals": [ { "match": { "query": "two" } }, { "match": { "query": "three" } } ]
                        }
                      }
                    ],
                    "max_gaps": 30,
                    "filter": {
                      "contained_by": {
                        "match": {
                          "query": "SENTENCE",
                          "analyzer": "keyword"
                        }
                      }
                    }
                  },
                  "boost": 1.5
                }
              }
            }""", TEXT_FIELD_NAME);
        IntervalQueryBuilder builder = (IntervalQueryBuilder) parseQuery(json);
        Query expected = new BoostQuery(
            expectedQuery(
                TEXT_FIELD_NAME,
                Intervals.containedBy(
                    Intervals.maxgaps(
                        30,
                        Intervals.ordered(Intervals.term("one"), Intervals.unordered(Intervals.term("two"), Intervals.term("three")))
                    ),
                    Intervals.term("SENTENCE")
                )
            ),
            1.5f
        );
        assertEquals(expected, builder.toQuery(createSearchExecutionContext()));

    }

    public void testCombineDisjunctionInterval() throws IOException {
        String json = Strings.format("""
            {
              "intervals": {
                "%s": {
                  "all_of": {
                    "ordered": true,
                    "intervals": [
                      {
                        "match": {
                          "query": "atmosphere"
                        }
                      },
                      {
                        "any_of": {
                          "intervals": [
                            {
                              "match": {
                                "query": "cold"
                              }
                            },
                            {
                              "match": {
                                "query": "outside"
                              }
                            }
                          ]
                        }
                      }
                    ],
                    "max_gaps": 30,
                    "filter": {
                      "not_contained_by": {
                        "match": {
                          "query": "freeze"
                        }
                      }
                    }
                  }
                }
              }
            }""", TEXT_FIELD_NAME);

        IntervalQueryBuilder builder = (IntervalQueryBuilder) parseQuery(json);
        Query expected = expectedQuery(
            TEXT_FIELD_NAME,
            Intervals.notContainedBy(
                Intervals.maxgaps(
                    30,
                    Intervals.ordered(Intervals.term("atmosphere"), Intervals.or(Intervals.term("cold"), Intervals.term("outside")))
                ),
                Intervals.term("freeze")
            )
        );
        assertEquals(expected, builder.toQuery(createSearchExecutionContext()));
    }

    public void testNonIndexedFields() throws IOException {
        IntervalsSourceProvider provider = new IntervalsSourceProvider.Match("test", 0, true, null, null, null);
        IntervalQueryBuilder b = new IntervalQueryBuilder("no_such_field", provider);
        assertThat(b.toQuery(createSearchExecutionContext()), equalTo(Queries.NO_DOCS_INSTANCE));

        Exception e = expectThrows(IllegalArgumentException.class, () -> {
            IntervalQueryBuilder builder = new IntervalQueryBuilder(INT_FIELD_NAME, provider);
            builder.doToQuery(createSearchExecutionContext());
        });
        assertThat(
            e.getMessage(),
            equalTo("Can only use interval queries on text fields - not on [" + INT_FIELD_NAME + "] which is of type [integer]")
        );

        e = expectThrows(IllegalArgumentException.class, () -> {
            IntervalQueryBuilder builder = new IntervalQueryBuilder(NO_POSITIONS_FIELD, provider);
            builder.doToQuery(createSearchExecutionContext());
        });
        assertThat(e.getMessage(), equalTo("Cannot create intervals over field [" + NO_POSITIONS_FIELD + "] with no positions indexed"));

        String json = Strings.format("""
            {
              "intervals": {
                "%s": {
                  "match": {
                    "query": "Hello world",
                    "max_gaps": 10,
                    "analyzer": "whitespace",
                    "use_field": "%s",
                    "ordered": true
                  }
                }
              }
            }""", TEXT_FIELD_NAME, NO_POSITIONS_FIELD);

        e = expectThrows(IllegalArgumentException.class, () -> {
            IntervalQueryBuilder builder = (IntervalQueryBuilder) parseQuery(json);
            builder.doToQuery(createSearchExecutionContext());
        });
        assertThat(e.getMessage(), equalTo("Cannot create intervals over field [" + NO_POSITIONS_FIELD + "] with no positions indexed"));
    }

    public void testMultipleProviders() {
        String json = Strings.format("""
            {
              "intervals": {
                "%s": {
                  "boost": 1,
                  "match": {
                    "query": "term1"
                  },
                  "all_of": {
                    "intervals": [
                      {
                        "query": "term2"
                      }
                    ]
                  }
                }
              }
            }""", TEXT_FIELD_NAME);

        ParsingException e = expectThrows(ParsingException.class, () -> { parseQuery(json); });
        assertThat(e.getMessage(), equalTo("Only one interval rule can be specified, found [match] and [all_of]"));
    }

    public void testScriptFilter() throws IOException {
        IntervalFilterScript.Factory factory = () -> new IntervalFilterScript() {
            @Override
            public boolean execute(Interval interval) {
                return interval.getStart() > 3;
            }
        };
        SearchExecutionContext context = new SearchExecutionContext(createSearchExecutionContext()) {
            @Override
            @SuppressWarnings("unchecked")
            public <FactoryType> FactoryType compile(Script script, ScriptContext<FactoryType> context) {
                assertEquals(IntervalFilterScript.CONTEXT, context);
                assertEquals(new Script("interval.start > 3"), script);
                return (FactoryType) factory;
            }
        };

        String json = Strings.format("""
            {
              "intervals": {
                "%s": {
                  "match": {
                    "query": "term1",
                    "filter": {
                      "script": {
                        "source": "interval.start > 3"
                      }
                    }
                  }
                }
              }
            }""", TEXT_FIELD_NAME);

        IntervalQueryBuilder builder = (IntervalQueryBuilder) parseQuery(json);
        Query q = builder.toQuery(context);

        IntervalQuery expected = expectedQuery(
            TEXT_FIELD_NAME,
            new IntervalsSourceProvider.ScriptFilterSource(Intervals.term("term1"), "interval.start > 3", null)
        );
        assertEquals(expected, q);
    }

    public void testPrefixes() throws IOException {

        String json = Strings.format("""
            {
              "intervals": {
                "%s": {
                  "prefix": {
                    "prefix": "term"
                  }
                }
              }
            }""", TEXT_FIELD_NAME);
        IntervalQueryBuilder builder = (IntervalQueryBuilder) parseQuery(json);
        Query expected = expectedQuery(TEXT_FIELD_NAME, Intervals.prefix(new BytesRef("term"), IndexSearcher.getMaxClauseCount()));
        assertEquals(expected, builder.toQuery(createSearchExecutionContext()));

        String no_positions_json = Strings.format("""
            {
              "intervals": {
                "%s": {
                  "prefix": {
                    "prefix": "term"
                  }
                }
              }
            }""", NO_POSITIONS_FIELD);
        expectThrows(IllegalArgumentException.class, () -> {
            IntervalQueryBuilder builder1 = (IntervalQueryBuilder) parseQuery(no_positions_json);
            builder1.toQuery(createSearchExecutionContext());
        });

        String no_positions_fixed_field_json = Strings.format("""
            {
              "intervals": {
                "%s": {
                  "prefix": {
                    "prefix": "term",
                    "use_field": "%s"
                  }
                }
              }
            }""", TEXT_FIELD_NAME, NO_POSITIONS_FIELD);
        expectThrows(IllegalArgumentException.class, () -> {
            IntervalQueryBuilder builder1 = (IntervalQueryBuilder) parseQuery(no_positions_fixed_field_json);
            builder1.toQuery(createSearchExecutionContext());
        });

        String prefix_json = Strings.format("""
            {
              "intervals": {
                "%s": {
                  "prefix": {
                    "prefix": "term"
                  }
                }
              }
            }""", PREFIXED_FIELD);
        builder = (IntervalQueryBuilder) parseQuery(prefix_json);
        expected = expectedQuery(PREFIXED_FIELD, Intervals.fixField(PREFIXED_FIELD + "._index_prefix", Intervals.term("term")));
        assertEquals(expected, builder.toQuery(createSearchExecutionContext()));

        String short_prefix_json = Strings.format("""
            {
              "intervals": {
                "%s": {
                  "prefix": {
                    "prefix": "t"
                  }
                }
              }
            }""", PREFIXED_FIELD);
        builder = (IntervalQueryBuilder) parseQuery(short_prefix_json);
        expected = expectedQuery(
            PREFIXED_FIELD,
            Intervals.or(
                Intervals.fixField(
                    PREFIXED_FIELD + "._index_prefix",
                    Intervals.wildcard(new BytesRef("t?"), IndexSearcher.getMaxClauseCount())
                ),
                Intervals.term("t")
            )
        );
        assertEquals(expected, builder.toQuery(createSearchExecutionContext()));

        String fix_field_prefix_json = Strings.format("""
            {
              "intervals": {
                "%s": {
                  "prefix": {
                    "prefix": "term",
                    "use_field": "%s"
                  }
                }
              }
            }""", TEXT_FIELD_NAME, PREFIXED_FIELD);
        builder = (IntervalQueryBuilder) parseQuery(fix_field_prefix_json);
        // This looks weird, but it's fine, because the innermost fixField wins
        expected = expectedQuery(
            TEXT_FIELD_NAME,
            Intervals.fixField(PREFIXED_FIELD, Intervals.fixField(PREFIXED_FIELD + "._index_prefix", Intervals.term("term")))
        );
        assertEquals(expected, builder.toQuery(createSearchExecutionContext()));

        String keyword_json = Strings.format("""
            {
              "intervals": {
                "%s": {
                  "prefix": {
                    "prefix": "Term",
                    "analyzer": "keyword"
                  }
                }
              }
            }""", PREFIXED_FIELD);
        builder = (IntervalQueryBuilder) parseQuery(keyword_json);
        expected = expectedQuery(PREFIXED_FIELD, Intervals.fixField(PREFIXED_FIELD + "._index_prefix", Intervals.term("Term")));
        assertEquals(expected, builder.toQuery(createSearchExecutionContext()));

        String keyword_fix_field_json = Strings.format("""
            {
              "intervals": {
                "%s": {
                  "prefix": {
                    "prefix": "Term",
                    "analyzer": "keyword",
                    "use_field": "%s"
                  }
                }
              }
            }
            """, TEXT_FIELD_NAME, PREFIXED_FIELD);
        builder = (IntervalQueryBuilder) parseQuery(keyword_fix_field_json);
        expected = expectedQuery(
            TEXT_FIELD_NAME,
            Intervals.fixField(PREFIXED_FIELD, Intervals.fixField(PREFIXED_FIELD + "._index_prefix", Intervals.term("Term")))
        );
        assertEquals(expected, builder.toQuery(createSearchExecutionContext()));
    }

    public void testRegexp() throws IOException {
        String json = Strings.format("""
            {
              "intervals": {
                "%s": {
                  "regexp": {
                    "pattern": "Te.*m"
                  }
                }
              }
            }""", TEXT_FIELD_NAME);

        IntervalQueryBuilder builder = (IntervalQueryBuilder) parseQuery(json);
        Query expected = expectedQuery(TEXT_FIELD_NAME, Intervals.regexp(new BytesRef("te.*m"), IndexSearcher.getMaxClauseCount()));
        assertEquals(expected, builder.toQuery(createSearchExecutionContext()));

        String no_positions_json = Strings.format("""
            {
              "intervals": {
                "%s": {
                  "regexp": {
                    "pattern": "Te.*m"
                  }
                }
              }
            }
            """, NO_POSITIONS_FIELD);
        expectThrows(IllegalArgumentException.class, () -> {
            IntervalQueryBuilder builder1 = (IntervalQueryBuilder) parseQuery(no_positions_json);
            builder1.toQuery(createSearchExecutionContext());
        });

        String fixed_field_json = Strings.format("""
            {
              "intervals": {
                "%s": {
                  "regexp": {
                    "pattern": "Te.*m",
                    "use_field": "masked_field"
                  }
                }
              }
            }""", TEXT_FIELD_NAME);

        builder = (IntervalQueryBuilder) parseQuery(fixed_field_json);
        expected = expectedQuery(
            TEXT_FIELD_NAME,
            Intervals.fixField(MASKED_FIELD, Intervals.regexp(new BytesRef("te.*m"), IndexSearcher.getMaxClauseCount()))
        );
        assertEquals(expected, builder.toQuery(createSearchExecutionContext()));

        String fixed_field_json_no_positions = Strings.format("""
            {
              "intervals": {
                "%s": {
                  "regexp": {
                    "pattern": "Te.*m",
                    "use_field": "%s"
                  }
                }
              }
            }""", TEXT_FIELD_NAME, NO_POSITIONS_FIELD);
        expectThrows(IllegalArgumentException.class, () -> {
            IntervalQueryBuilder builder1 = (IntervalQueryBuilder) parseQuery(fixed_field_json_no_positions);
            builder1.toQuery(createSearchExecutionContext());
        });
    }

    public void testRegexpLengthLimit() throws IOException {
        String pattern = "a".repeat(HIGH_MAX_REGEX_LENGTH + 1);
        String json = Strings.format("""
            {
              "intervals": {
                "%s": {
                  "regexp": {
                    "pattern": "%s"
                  }
                }
              }
            }""", TEXT_FIELD_NAME, pattern);

        IntervalQueryBuilder builder = (IntervalQueryBuilder) parseQuery(json);
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> builder.toQuery(createSearchExecutionContext()));
        assertThat(e.getMessage(), containsString("[regexp] rule of the Intervals Query request has exceeded the allowed maximum"));
        assertThat(e.getMessage(), containsString(IndexSettings.MAX_REGEX_LENGTH_SETTING.getKey()));
    }

    public void testRegexpDeeplyNested() throws IOException {
        int depth = 100000;
        String pattern = "(".repeat(depth) + "a" + ")".repeat(depth);
        assertThat(pattern.length(), lessThanOrEqualTo(HIGH_MAX_REGEX_LENGTH));
        String json = Strings.format("""
            {
              "intervals": {
                "%s": {
                  "regexp": {
                    "pattern": "%s"
                  }
                }
              }
            }""", TEXT_FIELD_NAME, pattern);

        IntervalQueryBuilder builder = (IntervalQueryBuilder) parseQuery(json);
        QueryShardException e = expectThrows(QueryShardException.class, () -> builder.toQuery(createSearchExecutionContext()));
        assertThat(e.getMessage(), containsString("[regexp] rule of the Intervals Query request has a pattern that is too deeply nested"));
    }

    public void testMaxExpansionExceptionFailure() throws Exception {
        IntervalsSourceProvider provider1 = new IntervalsSourceProvider.Prefix("bar", "keyword", null);
        IntervalsSourceProvider provider2 = new IntervalsSourceProvider.Wildcard("bar*", "keyword", null);
        IntervalsSourceProvider provider3 = new IntervalsSourceProvider.Fuzzy("bar", 0, true, Fuzziness.fromEdits(1), "keyword", null);
        IntervalsSourceProvider provider4 = new IntervalsSourceProvider.Regexp("bar.*", "keyword", null);
        IntervalsSourceProvider provider5 = new IntervalsSourceProvider.Range("bar", "bar2", true, true, "keyword", null);
        IntervalsSourceProvider provider = randomFrom(provider1, provider2, provider3, provider4, provider5);

        try (Directory directory = newDirectory()) {
            try (RandomIndexWriter iw = new RandomIndexWriter(random(), directory, new KeywordAnalyzer())) {
                for (int i = 0; i < 3; i++) {
                    iw.addDocument(singleton(new TextField(TEXT_FIELD_NAME, "bar" + i, Field.Store.NO)));
                }
                try (IndexReader reader = iw.getReader()) {
                    int origBoolMaxClauseCount = IndexSearcher.getMaxClauseCount();
                    IndexSearcher.setMaxClauseCount(1);
                    try {

                        IntervalQueryBuilder queryBuilder = new IntervalQueryBuilder(TEXT_FIELD_NAME, provider);
                        IndexSearcher searcher = newSearcher(reader);
                        Query query = queryBuilder.toQuery(createSearchExecutionContext(searcher));
                        IllegalArgumentException scorerException = expectThrows(
                            IllegalArgumentException.class,
                            () -> query.createWeight(searcher, ScoreMode.COMPLETE, 1.0f).scorer(searcher.getLeafContexts().get(0))
                        );
                        assertExpansionLimitException(scorerException);
                    } finally {
                        IndexSearcher.setMaxClauseCount(origBoolMaxClauseCount);
                    }
                }
            }
        }
    }

    public void testTooManyClausesAtBuildTime() throws IOException {
        int origBoolMaxClauseCount = IndexSearcher.getMaxClauseCount();
        int maxClauses = 4;
        IndexSearcher.setMaxClauseCount(maxClauses);
        try {
            List<IntervalsSourceProvider> sources = new ArrayList<>();
            for (int i = 0; i < maxClauses + 1; i++) {
                sources.add(new IntervalsSourceProvider.Match("term" + i, 0, false, "keyword", null, null));
            }
            IntervalsSourceProvider provider = new IntervalsSourceProvider.Disjunction(sources, null);
            IntervalQueryBuilder queryBuilder = new IntervalQueryBuilder(TEXT_FIELD_NAME, provider);
            SearchExecutionContext context = createSearchExecutionContext();
            IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> queryBuilder.toQuery(context));
            assertThat(e.getCause(), instanceOf(IndexSearcher.TooManyNestedClauses.class));
            assertThat(e.getMessage(), containsString("too many nested clauses"));
            assertThat(e.getMessage(), containsString("maxClauseCount is set to " + maxClauses));
            assertThat(ExceptionsHelper.status(e), equalTo(RestStatus.BAD_REQUEST));
        } finally {
            IndexSearcher.setMaxClauseCount(origBoolMaxClauseCount);
        }
    }

    public void testWildcard() throws IOException {
        String json = Strings.format("""
            {
              "intervals": {
                "%s": {
                  "wildcard": {
                    "pattern": "Te?m"
                  }
                }
              }
            }""", TEXT_FIELD_NAME);

        IntervalQueryBuilder builder = (IntervalQueryBuilder) parseQuery(json);
        Query expected = expectedQuery(TEXT_FIELD_NAME, Intervals.wildcard(new BytesRef("te?m"), IndexSearcher.getMaxClauseCount()));
        assertEquals(expected, builder.toQuery(createSearchExecutionContext()));

        String no_positions_json = Strings.format("""
            {
              "intervals": {
                "%s": {
                  "wildcard": {
                    "pattern": "term"
                  }
                }
              }
            }
            """, NO_POSITIONS_FIELD);
        expectThrows(IllegalArgumentException.class, () -> {
            IntervalQueryBuilder builder1 = (IntervalQueryBuilder) parseQuery(no_positions_json);
            builder1.toQuery(createSearchExecutionContext());
        });

        String keyword_json = Strings.format("""
            {
              "intervals": {
                "%s": {
                  "wildcard": {
                    "pattern": "Te?m",
                    "analyzer": "keyword"
                  }
                }
              }
            }""", TEXT_FIELD_NAME);

        builder = (IntervalQueryBuilder) parseQuery(keyword_json);
        expected = expectedQuery(TEXT_FIELD_NAME, Intervals.wildcard(new BytesRef("Te?m"), IndexSearcher.getMaxClauseCount()));
        assertEquals(expected, builder.toQuery(createSearchExecutionContext()));

        String fixed_field_json = Strings.format("""
            {
              "intervals": {
                "%s": {
                  "wildcard": {
                    "pattern": "Te?m",
                    "use_field": "masked_field"
                  }
                }
              }
            }""", TEXT_FIELD_NAME);

        builder = (IntervalQueryBuilder) parseQuery(fixed_field_json);
        expected = expectedQuery(
            TEXT_FIELD_NAME,
            Intervals.fixField(MASKED_FIELD, Intervals.wildcard(new BytesRef("te?m"), IndexSearcher.getMaxClauseCount()))
        );
        assertEquals(expected, builder.toQuery(createSearchExecutionContext()));

        String fixed_field_json_no_positions = Strings.format("""
            {
              "intervals": {
                "%s": {
                  "wildcard": {
                    "pattern": "Te?m",
                    "use_field": "%s"
                  }
                }
              }
            }""", TEXT_FIELD_NAME, NO_POSITIONS_FIELD);
        expectThrows(IllegalArgumentException.class, () -> {
            IntervalQueryBuilder builder1 = (IntervalQueryBuilder) parseQuery(fixed_field_json_no_positions);
            builder1.toQuery(createSearchExecutionContext());
        });

        String fixed_field_analyzer_json = Strings.format("""
            {
              "intervals": {
                "%s": {
                  "wildcard": {
                    "pattern": "Te?m",
                    "use_field": "masked_field",
                    "analyzer": "keyword"
                  }
                }
              }
            }""", TEXT_FIELD_NAME);

        builder = (IntervalQueryBuilder) parseQuery(fixed_field_analyzer_json);
        expected = expectedQuery(
            TEXT_FIELD_NAME,
            Intervals.fixField(MASKED_FIELD, Intervals.wildcard(new BytesRef("Te?m"), IndexSearcher.getMaxClauseCount()))
        );
        assertEquals(expected, builder.toQuery(createSearchExecutionContext()));
    }

    public void testWildcardLengthLimit() throws IOException {
        String pattern = "a".repeat(HIGH_MAX_REGEX_LENGTH + 1);
        String json = Strings.format("""
            {
              "intervals": {
                "%s": {
                  "wildcard": {
                    "pattern": "%s"
                  }
                }
              }
            }""", TEXT_FIELD_NAME, pattern);

        IntervalQueryBuilder builder = (IntervalQueryBuilder) parseQuery(json);
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> builder.toQuery(createSearchExecutionContext()));
        assertThat(e.getMessage(), containsString("[wildcard] rule of the Intervals Query request has exceeded the allowed maximum"));
        assertThat(e.getMessage(), containsString(IndexSettings.MAX_REGEX_LENGTH_SETTING.getKey()));
    }

    public void testWildcardDeeplyNested() throws IOException {
        int depth = 100000;
        String pattern = "(".repeat(depth) + "a" + ")".repeat(depth);
        assertThat(pattern.length(), lessThanOrEqualTo(HIGH_MAX_REGEX_LENGTH));
        String json = Strings.format("""
            {
              "intervals": {
                "%s": {
                  "wildcard": {
                    "pattern": "%s"
                  }
                }
              }
            }""", TEXT_FIELD_NAME, pattern);

        IntervalQueryBuilder builder = (IntervalQueryBuilder) parseQuery(json);
        assertNotNull(builder.toQuery(createSearchExecutionContext()));
    }

    private static IntervalsSource buildFuzzySource(String term, String label, int prefixLength, boolean transpositions, int editDistance) {
        FuzzyQuery fq = new FuzzyQuery(
            new Term("field", term),
            editDistance,
            prefixLength,
            IndexSearcher.getMaxClauseCount(),
            transpositions
        );
        return Intervals.multiterm(fq.getAutomata(), IndexSearcher.getMaxClauseCount(), label);
    }

    public void testFuzzy() throws IOException {

        String json = Strings.format("""
            {
              "intervals": {
                "%s": {
                  "fuzzy": {
                    "term": "Term"
                  }
                }
              }
            }""", TEXT_FIELD_NAME);
        IntervalQueryBuilder builder = (IntervalQueryBuilder) parseQuery(json);

        Query expected = expectedQuery(
            TEXT_FIELD_NAME,
            buildFuzzySource("term", "term", FuzzyQueryBuilder.DEFAULT_PREFIX_LENGTH, true, Fuzziness.AUTO.asDistance("term"))
        );
        assertEquals(expected, builder.toQuery(createSearchExecutionContext()));

        String json_with_prefix = Strings.format("""
            {
              "intervals": {
                "%s": {
                  "fuzzy": {
                    "term": "Term",
                    "prefix_length": 2
                  }
                }
              }
            }""", TEXT_FIELD_NAME);
        builder = (IntervalQueryBuilder) parseQuery(json_with_prefix);
        expected = expectedQuery(TEXT_FIELD_NAME, buildFuzzySource("term", "term", 2, true, Fuzziness.AUTO.asDistance("term")));
        assertEquals(expected, builder.toQuery(createSearchExecutionContext()));

        String json_with_fuzziness = Strings.format("""
            {
              "intervals": {
                "%s": {
                  "fuzzy": {
                    "term": "Term",
                    "prefix_length": 2,
                    "fuzziness": "1"
                  }
                }
              }
            }""", TEXT_FIELD_NAME);
        builder = (IntervalQueryBuilder) parseQuery(json_with_fuzziness);
        expected = expectedQuery(TEXT_FIELD_NAME, buildFuzzySource("term", "term", 2, true, Fuzziness.ONE.asDistance("term")));
        assertEquals(expected, builder.toQuery(createSearchExecutionContext()));

        String json_no_transpositions = Strings.format("""
            {
              "intervals": {
                "%s": {
                  "fuzzy": {
                    "term": "Term",
                    "prefix_length": 2,
                    "transpositions": false
                  }
                }
              }
            }""", TEXT_FIELD_NAME);
        builder = (IntervalQueryBuilder) parseQuery(json_no_transpositions);
        expected = expectedQuery(TEXT_FIELD_NAME, buildFuzzySource("term", "term", 2, false, Fuzziness.AUTO.asDistance("term")));
        assertEquals(expected, builder.toQuery(createSearchExecutionContext()));

        String json_with_analyzer = Strings.format("""
            {
              "intervals": {
                "%s": {
                  "fuzzy": {
                    "term": "Term",
                    "prefix_length": 2,
                    "analyzer": "keyword"
                  }
                }
              }
            }""", TEXT_FIELD_NAME);
        builder = (IntervalQueryBuilder) parseQuery(json_with_analyzer);
        expected = expectedQuery(TEXT_FIELD_NAME, buildFuzzySource("Term", "Term", 2, true, Fuzziness.AUTO.asDistance("term")));
        assertEquals(expected, builder.toQuery(createSearchExecutionContext()));

        String json_with_fixfield = Strings.format("""
            {
              "intervals": {
                "%s": {
                  "fuzzy": {
                    "term": "Term",
                    "prefix_length": 2,
                    "fuzziness": "1",
                    "use_field": "%s"
                  }
                }
              }
            }""", TEXT_FIELD_NAME, MASKED_FIELD);
        builder = (IntervalQueryBuilder) parseQuery(json_with_fixfield);
        expected = expectedQuery(
            TEXT_FIELD_NAME,
            Intervals.fixField(MASKED_FIELD, buildFuzzySource("term", "term", 2, true, Fuzziness.ONE.asDistance("term")))
        );
        assertEquals(expected, builder.toQuery(createSearchExecutionContext()));
    }

    public void testRange() throws IOException {
        String json = Strings.format("""
            {
              "intervals": {
                "%s": {
                  "range": {
                    "gte": "aaa",
                    "lte": "aab"
                  }
                }
              }
            }""", TEXT_FIELD_NAME);
        IntervalQueryBuilder builder = (IntervalQueryBuilder) parseQuery(json);
        Query expected = expectedQuery(
            TEXT_FIELD_NAME,
            Intervals.range(new BytesRef("aaa"), new BytesRef("aab"), true, true, IndexSearcher.getMaxClauseCount())
        );
        assertEquals(expected, builder.toQuery(createSearchExecutionContext()));

        json = Strings.format("""
            {
              "intervals": {
                "%s": {
                  "range": {
                    "gt": "aaa",
                    "lt": "aab"
                  }
                }
              }
            }""", TEXT_FIELD_NAME);
        builder = (IntervalQueryBuilder) parseQuery(json);
        expected = expectedQuery(
            TEXT_FIELD_NAME,
            Intervals.range(new BytesRef("aaa"), new BytesRef("aab"), false, false, IndexSearcher.getMaxClauseCount())
        );
        assertEquals(expected, builder.toQuery(createSearchExecutionContext()));

        String incomplete_range = Strings.format("""
            {
              "intervals": {
                "%s": {
                  "range": {
                    "gt": "aaa"
                  }
                }
              }
            }
            """, TEXT_FIELD_NAME);
        IllegalArgumentException exc = expectThrows(IllegalArgumentException.class, () -> {
            IntervalQueryBuilder builder1 = (IntervalQueryBuilder) parseQuery(incomplete_range);
            builder1.toQuery(createSearchExecutionContext());
        });
        assertEquals("Either [lte] or [lt], one of them must be provided", exc.getCause().getMessage());

        String incomplete_range2 = Strings.format("""
            {
              "intervals": {
                "%s": {
                  "range": {
                    "lt": "aaa"
                  }
                }
              }
            }
            """, TEXT_FIELD_NAME);
        exc = expectThrows(IllegalArgumentException.class, () -> {
            IntervalQueryBuilder builder1 = (IntervalQueryBuilder) parseQuery(incomplete_range2);
            builder1.toQuery(createSearchExecutionContext());
        });
        assertEquals("Either [gte] or [gt], one of them must be provided", exc.getCause().getMessage());
    }

    /**
     * A proximity search over two lists of alternatives, as generated for {@code A near10 B}. Lucene splits the
     * {@code any_of} lists under {@code max_gaps} into one source per combination of groups. Alternatives with the
     * same fixed width share a group, so we expect one source per combination of widths, here 3 x 3 rather than
     * the 3 x 7 sources we get when every multi-term alternative is a group of its own.
     */
    public void testFixedWidthAlternativesAreGrouped() throws IOException {
        String json = Strings.format("""
            {
              "intervals": {
                "%s": {
                  "all_of": {
                    "ordered": false,
                    "max_gaps": 9,
                    "intervals": [
                      { "any_of": { "intervals": [
                        { "match": { "query": "recordkeep" } },
                        { "all_of": { "ordered": true, "max_gaps": 0, "intervals": [
                          { "match": { "query": "record" } },
                          { "prefix": { "prefix": "keep" } } ] } },
                        { "match": { "query": "separately managed account", "max_gaps": 0, "ordered": true } },
                        { "prefix": { "prefix": "annuit" } },
                        { "prefix": { "prefix": "rollover" } } ] } },
                      { "any_of": { "intervals": [
                        { "match": { "query": "federal court", "max_gaps": 0, "ordered": true } },
                        { "match": { "query": "district court", "max_gaps": 0, "ordered": true } },
                        { "match": { "query": "appeals court", "max_gaps": 0, "ordered": true } },
                        { "match": { "query": "administrative law judge", "max_gaps": 0, "ordered": true } },
                        { "match": { "query": "tribunal" } },
                        { "match": { "query": "arbitration panel", "max_gaps": 0, "ordered": true } },
                        { "match": { "query": "supervisory review", "max_gaps": 0, "ordered": true } } ] } }
                    ]
                  }
                }
              }
            }""", TEXT_FIELD_NAME);
        IntervalQueryBuilder builder = (IntervalQueryBuilder) parseQuery(json);
        SearchExecutionContext context = createSearchExecutionContext();
        IntervalsSource source = builder.getSourceProvider().getSource(context, textFieldType(context));
        assertEquals(9, source.pullUpDisjunctions().size());

        int maxClauseCount = IndexSearcher.getMaxClauseCount();
        IntervalsSource recordKeep = Intervals.phrase(Intervals.term("record"), Intervals.prefix(new BytesRef("keep"), maxClauseCount));
        IntervalsSource expected = Intervals.maxgaps(
            9,
            Intervals.unordered(
                Intervals.or(
                    recordKeep,
                    Intervals.phrase("separately", "managed", "account"),
                    Intervals.term("recordkeep"),
                    Intervals.prefix(new BytesRef("annuit"), maxClauseCount),
                    Intervals.prefix(new BytesRef("rollover"), maxClauseCount)
                ),
                Intervals.or(
                    Intervals.or(
                        false,
                        Intervals.phrase("federal", "court"),
                        Intervals.phrase("district", "court"),
                        Intervals.phrase("appeals", "court"),
                        Intervals.phrase("arbitration", "panel"),
                        Intervals.phrase("supervisory", "review")
                    ),
                    Intervals.phrase("administrative", "law", "judge"),
                    Intervals.term("tribunal")
                )
            )
        );
        assertEquals(expectedQuery(TEXT_FIELD_NAME, expected), builder.toQuery(context));
    }

    /**
     * A nested {@code any_of}, also when wrapped in a single-child {@code all_of}, must build the same source as the
     * flat one, so that an unordered {@code all_of} over them deduplicates them and needs separate intervals, as it
     * did before alternatives were grouped by width.
     */
    public void testNestedFixedWidthAlternativesAreFlattened() throws IOException {
        String json = Strings.format("""
            {
              "intervals": {
                "%s": {
                  "all_of": {
                    "ordered": false,
                    "intervals": [
                      { "any_of": { "intervals": [
                        { "match": { "query": "red apple", "max_gaps": 0, "ordered": true } },
                        { "match": { "query": "green pear", "max_gaps": 0, "ordered": true } },
                        { "match": { "query": "blue plum", "max_gaps": 0, "ordered": true } } ] } },
                      { "any_of": { "intervals": [
                        { "any_of": { "intervals": [
                          { "match": { "query": "red apple", "max_gaps": 0, "ordered": true } },
                          { "match": { "query": "green pear", "max_gaps": 0, "ordered": true } } ] } },
                        { "match": { "query": "blue plum", "max_gaps": 0, "ordered": true } } ] } },
                      { "any_of": { "intervals": [
                        { "all_of": { "intervals": [
                          { "any_of": { "intervals": [
                            { "match": { "query": "red apple", "max_gaps": 0, "ordered": true } },
                            { "match": { "query": "green pear", "max_gaps": 0, "ordered": true } } ] } } ] } },
                        { "match": { "query": "blue plum", "max_gaps": 0, "ordered": true } } ] } }
                    ]
                  }
                }
              }
            }""", TEXT_FIELD_NAME);
        IntervalQueryBuilder builder = (IntervalQueryBuilder) parseQuery(json);
        SearchExecutionContext context = createSearchExecutionContext();
        TextFamilyFieldType fieldType = textFieldType(context);
        IntervalsSourceProvider.Combine combine = (IntervalsSourceProvider.Combine) builder.getSourceProvider();
        IntervalsSource flat = combine.getSubSources().get(0).getSource(context, fieldType);
        assertEquals(flat, combine.getSubSources().get(1).getSource(context, fieldType));
        // an all_of with a single sub-source builds that sub-source unchanged
        assertEquals(flat, combine.getSubSources().get(2).getSource(context, fieldType));
    }

    /**
     * A filter does not group alternatives: Lucene splits a {@code not_contained_by} filter over phrase alternatives
     * into one exclusion per alternative, and keeps an interval that any of them does not exclude. Lucene 11 groups
     * them into a single exclusion.
     */
    public void testNotContainedByFilterIsNotGrouped() throws IOException {
        String json = Strings.format("""
            {
              "intervals": {
                "%s": {
                  "match": {
                    "query": "red",
                    "filter": {
                      "not_contained_by": {
                        "any_of": { "intervals": [
                          { "match": { "query": "red apple", "max_gaps": 0, "ordered": true } },
                          { "match": { "query": "green pear", "max_gaps": 0, "ordered": true } } ] }
                      }
                    }
                  }
                }
              }
            }""", TEXT_FIELD_NAME);
        IntervalQueryBuilder builder = (IntervalQueryBuilder) parseQuery(json);
        SearchExecutionContext context = createSearchExecutionContext();
        IntervalsSource source = builder.getSourceProvider().getSource(context, textFieldType(context));
        IntervalsSource expected = Intervals.notContainedBy(
            Intervals.term("red"),
            Intervals.or(Intervals.phrase("red", "apple"), Intervals.phrase("green", "pear"))
        );
        assertEquals(expected, source);

        try (Directory directory = newDirectory()) {
            try (RandomIndexWriter iw = new RandomIndexWriter(random(), directory, new MockAnalyzer(random()))) {
                for (String text : List.of("red apple", "red wine", "red green pear")) {
                    Document doc = new Document();
                    doc.add(new TextField(TEXT_FIELD_NAME, text, Field.Store.NO));
                    iw.addDocument(doc);
                }
                try (IndexReader reader = iw.getReader()) {
                    // the "red" in "red apple" is not contained by "green pear"
                    assertEquals(3, newSearcher(reader).count(new IntervalQuery(TEXT_FIELD_NAME, source)));
                }
            }
        }
    }

    /**
     * Under {@code max_gaps}, a sub-source with a variable width counts its own gaps as width, so the shorter
     * interval that grouping keeps can have more gaps than a longer one it hides. The alternatives are not grouped.
     */
    public void testMaxGapsWithVariableWidthSiblingIsNotGrouped() throws IOException {
        String json = Strings.format("""
            {
              "intervals": {
                "%s": {
                  "all_of": {
                    "ordered": false,
                    "max_gaps": 2,
                    "intervals": [
                      { "any_of": { "intervals": [
                        { "match": { "query": "red apple", "max_gaps": 0, "ordered": true } },
                        { "match": { "query": "green pear", "max_gaps": 0, "ordered": true } } ] } },
                      { "match": { "query": "pie" } },
                      { "match": { "query": "fresh baked", "ordered": true } }
                    ]
                  }
                }
              }
            }""", TEXT_FIELD_NAME);
        IntervalQueryBuilder builder = (IntervalQueryBuilder) parseQuery(json);
        SearchExecutionContext context = createSearchExecutionContext();
        IntervalsSource source = builder.getSourceProvider().getSource(context, textFieldType(context));
        IntervalsSource expected = Intervals.maxgaps(
            2,
            Intervals.unordered(
                Intervals.or(Intervals.phrase("red", "apple"), Intervals.phrase("green", "pear")),
                Intervals.term("pie"),
                Intervals.ordered(Intervals.term("fresh"), Intervals.term("baked"))
            )
        );
        assertEquals(expected, source);

        try (Directory directory = newDirectory()) {
            try (RandomIndexWriter iw = new RandomIndexWriter(random(), directory, new MockAnalyzer(random()))) {
                Document doc = new Document();
                // "red apple" + "fresh ... baked" + "pie" is [0,10] with 2 gaps, "green pear" + "fresh baked" + "pie"
                // is [3,10] with 3 gaps
                doc.add(new TextField(TEXT_FIELD_NAME, "red apple fresh green pear with some baked fresh baked pie", Field.Store.NO));
                iw.addDocument(doc);
                try (IndexReader reader = iw.getReader()) {
                    assertEquals(1, newSearcher(reader).count(new IntervalQuery(TEXT_FIELD_NAME, source)));
                }
            }
        }
    }

    /**
     * Sources that need an interval that grouping hides in an enclosed source keep matching. In
     * {@code prefix red apple marker green pear pie}, an ordered {@code any_of("red apple", "green pear")} followed by
     * {@code pie} matches {@code [1,6]} when the alternatives are split, but only {@code [4,6]} when they are grouped.
     */
    public void testEnclosingSourcesKeepMatchesHiddenByGrouping() throws IOException {
        IntervalsSourceProvider group = new IntervalsSourceProvider.Disjunction(
            List.of(
                new IntervalsSourceProvider.Match("red apple", 0, true, null, null, null),
                new IntervalsSourceProvider.Match("green pear", 0, true, null, null, null)
            ),
            null
        );
        IntervalsSourceProvider pie = new IntervalsSourceProvider.Match("pie", -1, false, null, null, null);
        IntervalsSourceProvider marker = new IntervalsSourceProvider.Match("marker", -1, false, null, null, null);
        IntervalsSourceProvider redOrGreenPie = new IntervalsSourceProvider.Combine(List.of(group, pie), true, -1, null);
        String text = "prefix red apple marker green pear pie";
        // in a phrase
        IntervalsSourceProvider prefix = new IntervalsSourceProvider.Match("prefix", -1, false, null, null, null);
        assertMatches(new IntervalsSourceProvider.Combine(List.of(prefix, redOrGreenPie), true, 0, null), text);
        // filtered by what it contains
        IntervalsSourceProvider.IntervalFilter containing = new IntervalsSourceProvider.IntervalFilter(marker, "containing");
        assertMatches(new IntervalsSourceProvider.Combine(List.of(group, pie), true, -1, containing), text);
        // filtering what it contains
        IntervalsSourceProvider.IntervalFilter containedBy = new IntervalsSourceProvider.IntervalFilter(redOrGreenPie, "contained_by");
        assertMatches(new IntervalsSourceProvider.Match("marker", -1, false, null, containedBy, null), text);

        // a filter with alternatives under max_gaps: split, "e f" overlapping "e b" only returns [0,3], which makes
        // [0,6] with "b" and "c". Grouped, the filter also returns [4,5], which makes the shorter [1,6] with more gaps
        // and hides [0,6]
        IntervalsSourceProvider.IntervalFilter overlapping = new IntervalsSourceProvider.IntervalFilter(
            new IntervalsSourceProvider.Disjunction(
                List.of(
                    new IntervalsSourceProvider.Match("e b", 0, true, null, null, null),
                    new IntervalsSourceProvider.Match("e f", 0, true, null, null, null)
                ),
                null
            ),
            "overlapping"
        );
        IntervalsSourceProvider filteredEf = new IntervalsSourceProvider.Match("e f", -1, true, null, overlapping, null);
        IntervalsSourceProvider b = new IntervalsSourceProvider.Match("b", -1, false, null, null, null);
        IntervalsSourceProvider c = new IntervalsSourceProvider.Match("c", -1, false, null, null, null);
        assertMatches(new IntervalsSourceProvider.Combine(List.of(b, c, filteredEf), false, 1, null), "e b x f e f c");
    }

    /**
     * Lucene replaces equal sub-sources of an ordered or unordered source with one source that needs a separate
     * occurrence for each, so alternatives next to an equal sub-source, or in sub-sources that are only equal without
     * grouping, are not grouped, see {@link IntervalsSourceProvider.Combine#getSizedSource}.
     */
    public void testEqualSubSourcesAreNotGrouped() throws IOException {
        // two a's at [0,1] and "a a" at [0,1] make [0,6] with "c", which has 2 gaps. Grouped, "a b" at [1,2] hides it
        // behind [1,6], which has 3
        IntervalsSourceProvider aOrDd = new IntervalsSourceProvider.Disjunction(List.of(phrase("a"), phrase("d d")), null);
        IntervalsSourceProvider aaOrAb = new IntervalsSourceProvider.Disjunction(List.of(phrase("a a"), phrase("a b")), null);
        IntervalsSourceProvider c = phrase("c");
        assertMatches(new IntervalsSourceProvider.Combine(List.of(aOrDd, aOrDd, aaOrAb, c), false, 2, null), "a a b d d d c", 1);

        // both sub-sources are any_of("red pear red", "green apple red") without grouping, so their occurrences may
        // overlap. Grouped, the second has to start after the first
        IntervalsSourceProvider phrases = new IntervalsSourceProvider.Disjunction(
            List.of(phrase("red pear red"), phrase("green apple red")),
            null
        );
        IntervalsSourceProvider prefixes = new IntervalsSourceProvider.Disjunction(
            List.of(phrase("red pear"), phrase("green apple")),
            null
        );
        IntervalsSourceProvider prefixesThenRed = new IntervalsSourceProvider.Combine(List.of(prefixes, phrase("red")), true, 0, null);
        assertMatches(
            new IntervalsSourceProvider.Combine(List.of(phrases, prefixesThenRed), true, -1, null),
            "green apple red pear red",
            1
        );

        // equal without grouping, so they need two occurrences. Grouped, one occurrence would match both
        IntervalsSourceProvider unordered = new IntervalsSourceProvider.Combine(List.of(phrases, prefixesThenRed), false, -1, null);
        assertMatches(unordered, "green apple red", 0);
        assertMatches(unordered, "green apple red x red pear red", 1);
    }

    /**
     * A sub-source with too many combinations to expand without grouping, which could not be built at all before
     * grouping, is only kept grouped where that is exact: next to siblings that are not equal, and if it is the only
     * such sub-source. Otherwise building fails with the expansion error, wherever it is among its siblings, rather
     * than return matches that depend on the clause limit.
     */
    public void testUnexpandableSubSourceIsOnlyGroupedWhereExact() throws IOException {
        IntervalsSourceProvider abOrCd = new IntervalsSourceProvider.Disjunction(List.of(phrase("a b"), phrase("c d")), null);
        IntervalsSourceProvider efOrGh = new IntervalsSourceProvider.Disjunction(List.of(phrase("e f"), phrase("g h")), null);
        IntervalsSourceProvider unexpandable = new IntervalsSourceProvider.Combine(List.of(abOrCd, efOrGh), true, 0, null);
        IntervalsSourceProvider otherUnexpandable = new IntervalsSourceProvider.Combine(List.of(efOrGh, abOrCd), true, 0, null);
        // equal without grouping, as in testEqualSubSourcesAreNotGrouped
        IntervalsSourceProvider phrases = new IntervalsSourceProvider.Disjunction(
            List.of(phrase("red pear red"), phrase("green apple red")),
            null
        );
        IntervalsSourceProvider prefixes = new IntervalsSourceProvider.Disjunction(
            List.of(phrase("red pear"), phrase("green apple")),
            null
        );
        IntervalsSourceProvider prefixesThenRed = new IntervalsSourceProvider.Combine(List.of(prefixes, phrase("red")), true, 0, null);
        IntervalsSourceProvider x = phrase("x");
        IntervalsSourceProvider y = phrase("y");
        int maxClauseCount = IndexSearcher.getMaxClauseCount();
        IndexSearcher.setMaxClauseCount(3);
        try {
            SearchExecutionContext context = createSearchExecutionContext();
            TextFamilyFieldType fieldType = textFieldType(context);
            expectThrows(IllegalArgumentException.class, () -> unexpandable.getUngroupedSource(context, fieldType));
            // grouping is exact next to siblings that are not equal
            IntervalsSourceProvider exact = combineShuffled(List.of(x, y, unexpandable));
            assertNotNull(exact.getSource(context, fieldType));
            // next to equal siblings, or next to another sub-source that may be equal to it without grouping
            for (List<IntervalsSourceProvider> clauses : List.of(
                List.of(x, x, unexpandable),
                List.of(phrases, prefixesThenRed, unexpandable),
                List.of(unexpandable, otherUnexpandable),
                List.of(unexpandable, unexpandable)
            )) {
                IntervalsSourceProvider combined = combineShuffled(clauses);
                expectThrows(IllegalArgumentException.class, () -> combined.getSource(context, fieldType));
            }
        } finally {
            IndexSearcher.setMaxClauseCount(maxClauseCount);
        }
    }

    private static IntervalsSourceProvider combineShuffled(List<IntervalsSourceProvider> clauses) {
        List<IntervalsSourceProvider> shuffled = new ArrayList<>(clauses);
        Collections.shuffle(shuffled, random());
        return new IntervalsSourceProvider.Combine(shuffled, false, randomIntBetween(-1, 5), null);
    }

    private static IntervalsSourceProvider phrase(String text) {
        return new IntervalsSourceProvider.Match(text, 0, true, null, null, null);
    }

    private void assertMatches(IntervalsSourceProvider provider, String text) throws IOException {
        assertMatches(provider, text, 1);
    }

    private void assertMatches(IntervalsSourceProvider provider, String text, int expected) throws IOException {
        SearchExecutionContext context = createSearchExecutionContext();
        assertMatches(provider.getSource(context, textFieldType(context)), text, expected);
    }

    private void assertMatches(IntervalsSource source, String text, int expected) throws IOException {
        try (Directory directory = newDirectory()) {
            try (RandomIndexWriter iw = new RandomIndexWriter(random(), directory, new MockAnalyzer(random()))) {
                Document doc = new Document();
                doc.add(new TextField(TEXT_FIELD_NAME, text, Field.Store.NO));
                iw.addDocument(doc);
                try (IndexReader reader = iw.getReader()) {
                    assertEquals(source.toString(), expected, newSearcher(reader).count(new IntervalQuery(TEXT_FIELD_NAME, source)));
                }
            }
        }
    }

    /**
     * Alternatives nested anywhere in the sub-sources of an {@code all_of} with a variable-width sub-source, or with a
     * filter, are not grouped either, see {@link IntervalsSourceProvider.Combine#getSizedSource}.
     */
    public void testVariableWidthSiblingDoesNotGroupNestedAlternatives() throws IOException {
        SearchExecutionContext context = createSearchExecutionContext();
        TextFamilyFieldType fieldType = textFieldType(context);
        List<IntervalsSourceProvider> alternatives = List.of(
            new IntervalsSourceProvider.Match("red apple", 0, true, null, null, null),
            new IntervalsSourceProvider.Match("green pear", 0, true, null, null, null)
        );
        IntervalsSourceProvider group = new IntervalsSourceProvider.Disjunction(alternatives, null);
        IntervalsSourceProvider pie = new IntervalsSourceProvider.Match("pie", -1, false, null, null, null);
        IntervalsSourceProvider fixedSibling = new IntervalsSourceProvider.Match("fresh", -1, false, null, null, null);
        IntervalsSourceProvider variableSibling = new IntervalsSourceProvider.Match("fresh baked", -1, true, null, null, null);
        IntervalsSourceProvider.IntervalFilter filter = new IntervalsSourceProvider.IntervalFilter(pie, "not_containing");
        List<IntervalsSourceProvider> clauses = List.of(
            group,
            // in a phrase
            new IntervalsSourceProvider.Combine(List.of(group, pie), true, 0, null),
            // filtered
            new IntervalsSourceProvider.Disjunction(alternatives, filter),
            // in an all_of without max_gaps
            new IntervalsSourceProvider.Combine(List.of(group, pie), false, -1, null)
        );
        for (IntervalsSourceProvider clause : clauses) {
            IntervalsSourceProvider withVariableSibling = new IntervalsSourceProvider.Combine(
                List.of(clause, variableSibling),
                randomBoolean(),
                randomIntBetween(-1, 5),
                null
            );
            assertEquals(
                clause.toString(),
                withVariableSibling.getUngroupedSource(context, fieldType),
                withVariableSibling.getSource(context, fieldType)
            );
            IntervalsSourceProvider filtered = new IntervalsSourceProvider.Combine(
                List.of(clause, fixedSibling),
                randomBoolean(),
                randomIntBetween(-1, 5),
                new IntervalsSourceProvider.IntervalFilter(pie, randomFrom("containing", "not_containing", "contained_by"))
            );
            assertEquals(clause.toString(), filtered.getUngroupedSource(context, fieldType), filtered.getSource(context, fieldType));
        }
        // with only fixed-width pieces, the alternatives stay grouped
        IntervalsSourceProvider withFixedSibling = new IntervalsSourceProvider.Combine(
            List.of(clauses.get(1), fixedSibling),
            false,
            3,
            null
        );
        assertNotEquals(withFixedSibling.getUngroupedSource(context, fieldType), withFixedSibling.getSource(context, fieldType));
    }

    public void testSizedSourceWidths() throws IOException {
        int variable = IntervalsSourceProvider.SizedSource.VARIABLE_WIDTH;
        assertEquals(1, width(new IntervalsSourceProvider.Match("hello", -1, false, null, null, null)));
        assertEquals(2, width(new IntervalsSourceProvider.Match("hello world", 0, true, null, null, null)));
        assertEquals(variable, width(new IntervalsSourceProvider.Match("hello world", -1, true, null, null, null)));
        assertEquals(variable, width(new IntervalsSourceProvider.Match("hello world", 0, false, null, null, null)));
        IntervalsSourceProvider.IntervalFilter filter = new IntervalsSourceProvider.IntervalFilter(
            new IntervalsSourceProvider.Match("hello", -1, false, null, null, null),
            "containing"
        );
        assertEquals(variable, width(new IntervalsSourceProvider.Match("hello world", 0, true, null, filter, null)));

        assertEquals(1, width(new IntervalsSourceProvider.Prefix("hel", null, null)));
        assertEquals(1, width(new IntervalsSourceProvider.Wildcard("h?llo", null, null)));
        assertEquals(1, width(new IntervalsSourceProvider.Regexp("hel.*", null, null)));
        assertEquals(1, width(new IntervalsSourceProvider.Fuzzy("hello", 0, true, Fuzziness.AUTO, null, null)));
        assertEquals(1, width(new IntervalsSourceProvider.Range("a", "b", true, true, null, null)));

        IntervalsSourceProvider hello = new IntervalsSourceProvider.Match("hello", -1, false, null, null, null);
        IntervalsSourceProvider helloWorld = new IntervalsSourceProvider.Match("hello world", 0, true, null, null, null);
        IntervalsSourceProvider prefix = new IntervalsSourceProvider.Prefix("wor", null, null);
        assertEquals(3, width(new IntervalsSourceProvider.Combine(List.of(helloWorld, prefix), true, 0, null)));
        assertEquals(2, width(new IntervalsSourceProvider.Combine(List.of(helloWorld), false, 5, null)));
        assertEquals(variable, width(new IntervalsSourceProvider.Combine(List.of(helloWorld, prefix), true, 1, null)));
        assertEquals(variable, width(new IntervalsSourceProvider.Combine(List.of(helloWorld, prefix), false, 0, null)));
        assertEquals(variable, width(new IntervalsSourceProvider.Combine(List.of(helloWorld, prefix), true, 0, filter)));

        assertEquals(1, width(new IntervalsSourceProvider.Disjunction(List.of(hello, prefix), null)));
        IntervalsSourceProvider goodbyeWorld = new IntervalsSourceProvider.Match("goodbye world", 0, true, null, null, null);
        assertEquals(2, width(new IntervalsSourceProvider.Disjunction(List.of(helloWorld, goodbyeWorld), null)));
        assertEquals(variable, width(new IntervalsSourceProvider.Disjunction(List.of(helloWorld, hello), null)));
        assertEquals(variable, width(new IntervalsSourceProvider.Disjunction(List.of(helloWorld, goodbyeWorld), filter)));
    }

    private int width(IntervalsSourceProvider provider) throws IOException {
        SearchExecutionContext context = createSearchExecutionContext();
        return provider.getSizedSource(context, textFieldType(context)).width();
    }

    private static TextFamilyFieldType textFieldType(SearchExecutionContext context) {
        return (TextFamilyFieldType) context.getFieldType(TEXT_FIELD_NAME);
    }
}
