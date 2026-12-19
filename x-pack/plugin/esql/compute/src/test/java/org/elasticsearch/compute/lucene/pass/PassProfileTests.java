/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.lucene.pass;

import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.Term;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.search.Weight;
import org.elasticsearch.common.lucene.search.Queries;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.test.ComputeTestCase;
import org.elasticsearch.core.Releasables;
import org.junit.After;
import org.junit.Before;

import java.io.IOException;
import java.util.List;

import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.hasSize;

/**
 * The profile of a pass shows, for each top level stage, the docs it was given and kept, and for the columns, how many values were
 * read from the source and how many were answered from what an earlier stage loaded.
 */
public class PassProfileTests extends ComputeTestCase {
    private static final String EXPENSIVE = "ExpressionStage[ProductGreaterThan[" + SourcePassFixture.THRESHOLD + "]]";

    private SourcePassFixture index;

    @Before
    public void buildIndex() throws IOException {
        index = new SourcePassFixture();
    }

    @After
    public void closeIndex() throws IOException {
        index.close();
    }

    public void testEachStageIsGivenTheDocsTheOneBeforeKept() throws IOException {
        PassProfile.Status status = run(new TermQuery(new Term("category", "a")), List.of());

        assertThat(status.stages().stream().map(PassProfile.Stage::stage).toList(), contains("NativeStage", EXPENSIVE));
        PassProfile.Stage query = status.stages().get(0);
        PassProfile.Stage expensive = status.stages().get(1);
        assertThat(query.docsOut(), equalTo((long) index.expected(doc -> index.category[doc].equals("a")).size()));
        assertThat(expensive.docsIn(), equalTo(query.docsOut()));
        assertThat(
            expensive.docsOut(),
            equalTo((long) index.expected(doc -> index.category[doc].equals("a") && index.expensive(doc)).size())
        );
        assertThat(status.windows(), greaterThan(0L));
    }

    public void testASourceThatMatchesEveryDocHasNoQueryStage() throws IOException {
        PassProfile.Status status = run(Queries.ALL_DOCS_INSTANCE, List.of());

        assertThat(status.stages(), hasSize(1));
        assertThat(status.stages().get(0).docsIn(), equalTo((long) index.expected(doc -> true).size()));
    }

    public void testCarriedColumnsReuseWhatTheStagesLoaded() throws IOException {
        PassProfile.Status status = run(Queries.ALL_DOCS_INSTANCE, List.of("price", "quantity"));

        PassProfile.Stage expensive = status.stages().get(0);
        assertThat(status.valuesLoaded(), equalTo(2 * expensive.docsIn()));
        assertThat(status.valuesReused(), equalTo(2 * expensive.docsOut()));
        assertThat(status.valuesReloaded(), equalTo(0L));
    }

    private PassProfile.Status run(Query query, List<String> carried) throws IOException {
        Weight weight = index.searcher.createWeight(index.searcher.rewrite(query), ScoreMode.COMPLETE_NO_SCORES, 1f);
        PassProfile profile = new PassProfile();
        List<ElementType> types = carried.stream().map(field -> ElementType.LONG).toList();
        for (LeafReaderContext leaf : index.reader.leaves()) {
            SourcePass pass = new SourcePass(
                new AndStage(index.expensive(blockFactory())),
                new SourcePassFixture.Columns(blockFactory()),
                carried,
                types
            );
            try (PassBatches batches = new PassBatches(weight, pass, randomFrom(37, 64, 128), profile)) {
                batches.prepare(leaf);
                batches.run(leaf, leaf.reader().getLiveDocs(), 0, leaf.reader().maxDoc(), null, (passing, blocks) -> {
                    if (blocks != null) {
                        Releasables.close(blocks);
                    }
                    return true;
                });
            }
        }
        return profile.status();
    }
}
