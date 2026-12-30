/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.wildcard.mapper;

import org.apache.lucene.search.Query;
import org.apache.lucene.search.TermInSetQuery;
import org.elasticsearch.common.breaker.ChildMemoryCircuitBreaker;
import org.elasticsearch.common.compress.CompressedXContent;
import org.elasticsearch.index.mapper.MapperService;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.index.query.SearchExecutionContext;
import org.elasticsearch.index.query.TermsQueryBuilder;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.test.AbstractBuilderTestCase;
import org.elasticsearch.xpack.wildcard.Wildcard;
import org.mockito.ArgumentCaptor;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;

public class TermsQueryTests extends AbstractBuilderTestCase {

    protected Collection<Class<? extends Plugin>> getPlugins() {
        return List.of(Wildcard.class);
    }

    @Override
    protected void initializeAdditionalMappings(MapperService mapperService) throws IOException {
        mapperService.merge("_doc", new CompressedXContent(org.elasticsearch.common.Strings.format("""
            {
              "properties": {
                "mapped_wildcard": {
                  "type": "wildcard"
                }
              }
            }""")), MapperService.MergeReason.MAPPING_UPDATE);
    }

    public void testSingleDuplicateTerms() throws IOException {
        String[] duplicates = new String[1023];
        Arrays.fill(duplicates, "duplicate");
        QueryBuilder termsQueryBuilder = new TermsQueryBuilder("mapped_wildcard", duplicates);
        termsQueryBuilder = termsQueryBuilder.rewrite(createQueryRewriteContext());
        Query actual = termsQueryBuilder.toQuery(createSearchExecutionContext());

        QueryBuilder queryBuilder = new TermsQueryBuilder("mapped_wildcard", "duplicate");
        queryBuilder = queryBuilder.rewrite(createQueryRewriteContext());
        Query expected = queryBuilder.toQuery(createSearchExecutionContext());

        assertEquals(expected, actual);
    }

    public void testMultiDuplicateTerms() throws IOException {
        int numTerms = randomIntBetween(2, 10);
        List<String> randomTerms = new ArrayList<>(numTerms);
        for (int i = 0; i < numTerms; ++i) {
            randomTerms.add(randomAlphaOfLengthBetween(1, 1024));
        }
        int totalTerms = randomIntBetween(numTerms * 5, 1023);
        String[] duplicates = new String[totalTerms];
        for (int i = 0; i < numTerms; ++i) {
            duplicates[i] = randomTerms.get(i);
        }
        for (int i = numTerms; i < totalTerms; ++i) {
            duplicates[i] = randomTerms.get(randomIntBetween(0, numTerms - 1));
        }

        QueryBuilder termsQueryBuilder = new TermsQueryBuilder("mapped_wildcard", duplicates);
        termsQueryBuilder = termsQueryBuilder.rewrite(createQueryRewriteContext());
        Query actual = termsQueryBuilder.toQuery(createSearchExecutionContext());

        Set<String> ordered = new HashSet<>(randomTerms);
        QueryBuilder queryBuilder = new TermsQueryBuilder("mapped_wildcard", ordered.toArray(new String[0]));
        queryBuilder = queryBuilder.rewrite(createQueryRewriteContext());
        Query expected = queryBuilder.toQuery(createSearchExecutionContext());

        assertEquals(expected, actual);
    }

    public void testTermsQueryIsChargedBeforeItRuns() throws IOException {
        final SearchExecutionContext context = createSearchExecutionContext();
        final String[] terms = new String[50];
        for (int i = 0; i < terms.length; i++) {
            terms[i] = randomAlphaOfLengthBetween(5, 20) + i;
        }
        final QueryBuilder builder = new TermsQueryBuilder("mapped_wildcard", terms).rewrite(createQueryRewriteContext());

        final Query query = builder.toQuery(context);

        assertTrue(context.isQueryMemoryPreCharged(query));
    }

    public void testTermQueryChargesTheTermItAllocates() throws IOException {
        final SearchExecutionContext context = spy(createSearchExecutionContext());
        final String term = randomAlphaOfLength(10_000);

        context.getFieldType("mapped_wildcard").termQuery(term, context);

        final ArgumentCaptor<Long> charged = ArgumentCaptor.forClass(Long.class);
        verify(context).addCircuitBreakerMemory(charged.capture(), eq(ChildMemoryCircuitBreaker.CATEGORY_TERMS));
        assertThat(charged.getValue(), greaterThanOrEqualTo(10_000L));
    }

    public void testManyTermsChargeTheTokenApproximationBeforeItRuns() throws IOException {
        final SearchExecutionContext context = spy(createSearchExecutionContext());
        final List<String> terms = new ArrayList<>();
        for (int i = 0; i < 64; i++) {
            terms.add(randomAlphaOfLengthBetween(5, 20) + i);
        }

        context.getFieldType("mapped_wildcard").termsQuery(terms, context);

        final ArgumentCaptor<Query> preCharged = ArgumentCaptor.forClass(Query.class);
        verify(context, atLeastOnce()).markQueryMemoryPreCharged(preCharged.capture());
        assertTrue(preCharged.getAllValues().stream().anyMatch(q -> q instanceof TermInSetQuery));
    }

    public void testFewTermsLeaveTheBooleanApproximationToTheVisitor() throws IOException {
        final SearchExecutionContext context = spy(createSearchExecutionContext());

        context.getFieldType("mapped_wildcard").termsQuery(List.of("alpha", "bravo"), context);

        final ArgumentCaptor<Query> preCharged = ArgumentCaptor.forClass(Query.class);
        verify(context, atLeastOnce()).markQueryMemoryPreCharged(preCharged.capture());
        assertTrue(preCharged.getAllValues().stream().noneMatch(q -> q instanceof TermInSetQuery));
    }
}
