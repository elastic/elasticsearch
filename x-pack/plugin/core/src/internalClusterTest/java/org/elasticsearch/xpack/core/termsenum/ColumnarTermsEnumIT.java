/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.core.termsenum;

import org.elasticsearch.action.bulk.BulkRequestBuilder;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.xpack.core.LocalStateCompositeXPackPlugin;
import org.elasticsearch.xpack.core.XPackSettings;
import org.elasticsearch.xpack.core.termsenum.action.TermsEnumAction;
import org.elasticsearch.xpack.core.termsenum.action.TermsEnumRequest;
import org.elasticsearch.xpack.core.termsenum.action.TermsEnumResponse;

import java.util.Collection;
import java.util.List;
import java.util.Locale;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertNoFailures;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.not;

/**
 * The terms enum action on keyword fields in a columnar index, which are not indexed and so answer from the frequent terms each
 * segment records. A response drawn from lists that leave terms out must say so, and so must a response that mixes such a shard
 * with one that is complete, which needs more distinct terms than a summary holds and so cannot be shown through a small REST test.
 */
@ESIntegTestCase.ClusterScope(scope = ESIntegTestCase.Scope.SUITE, numDataNodes = 1, numClientNodes = 0)
public class ColumnarTermsEnumIT extends ESIntegTestCase {

    private static final String TRUNCATED = "columnar-truncated";
    private static final String COMPLETE = "columnar-complete";

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        return List.of(LocalStateCompositeXPackPlugin.class);
    }

    @Override
    protected Settings nodeSettings(int nodeOrdinal, Settings otherSettings) {
        return Settings.builder()
            .put(super.nodeSettings(nodeOrdinal, otherSettings))
            .put(XPackSettings.SECURITY_ENABLED.getKey(), false)
            .build();
    }

    /** Many more distinct terms than a summary holds, merged to one segment so the summary must drop some. */
    private void createTruncatedIndex() {
        createColumnarIndex(TRUNCATED);
        final int docs = 30_000;
        BulkRequestBuilder bulk = client().prepareBulk();
        for (int i = 0; i < docs; i++) {
            bulk.add(prepareIndex(TRUNCATED).setSource("kw", String.format(Locale.ROOT, "value-%08d-%s", i, "x".repeat(40))));
            if (bulk.numberOfActions() == 5_000) {
                assertNoFailures(bulk.get());
                bulk = client().prepareBulk();
            }
        }
        if (bulk.numberOfActions() > 0) {
            assertNoFailures(bulk.get());
        }
        assertNoFailures(indicesAdmin().prepareForceMerge(TRUNCATED).setMaxNumSegments(1).get());
        refresh(TRUNCATED);
    }

    /** A few repeated terms, which the segment's lists name all of. */
    private void createCompleteIndex() {
        createColumnarIndex(COMPLETE);
        for (String value : List.of("admin", "admin", "api", "api")) {
            prepareIndex(COMPLETE).setSource("kw", value).get();
        }
        assertNoFailures(indicesAdmin().prepareForceMerge(COMPLETE).setMaxNumSegments(1).get());
        refresh(COMPLETE);
    }

    private void createColumnarIndex(String index) {
        assertAcked(
            indicesAdmin().prepareCreate(index)
                .setSettings(
                    Settings.builder()
                        .put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName())
                        .put("index.number_of_shards", 1)
                        .put("index.number_of_replicas", 0)
                )
                .setMapping("kw", "type=keyword")
        );
    }

    private TermsEnumResponse termsEnum(boolean allowPartial, String... indices) {
        return client().execute(TermsEnumAction.INSTANCE, new TermsEnumRequest(indices).field("kw").size(5).allowPartial(allowPartial))
            .actionGet();
    }

    /** The shard answered, with the terms it has, and the response says it is not the whole answer. */
    public void testTruncatedVocabularyIsASuccessfulIncompleteResponse() {
        createTruncatedIndex();
        TermsEnumResponse response = termsEnum(true, TRUNCATED);
        assertFalse("a vocabulary that dropped terms must not claim to be complete", response.isComplete());
        assertThat(response.getTotalShards(), equalTo(1));
        assertThat(response.getSuccessfulShards(), equalTo(1));
        assertThat(response.getFailedShards(), equalTo(0));
        assertThat(response.getTerms(), not(empty()));
    }

    /** One incomplete shard makes the response incomplete even though the other shard is complete, and neither fails. */
    public void testOneTruncatedShardMakesAMixedResponseIncomplete() {
        createTruncatedIndex();
        createCompleteIndex();
        TermsEnumResponse response = termsEnum(true, TRUNCATED, COMPLETE);
        assertFalse(response.isComplete());
        assertThat(response.getTotalShards(), equalTo(2));
        assertThat(response.getSuccessfulShards(), equalTo(2));
        assertThat(response.getFailedShards(), equalTo(0));
        assertThat(response.getTerms(), not(empty()));
    }

    /** The complete index alone is still reported complete, so the flag in the mixed case comes from the truncated shard. */
    public void testCompleteVocabularyIsStillCompleteWhenPartialIsAllowed() {
        createCompleteIndex();
        TermsEnumResponse response = termsEnum(true, COMPLETE);
        assertTrue(response.isComplete());
        assertThat(response.getSuccessfulShards(), equalTo(1));
        assertThat(response.getFailedShards(), equalTo(0));
        assertThat(response.getTerms(), equalTo(List.of("admin", "api")));
    }

    /** Without the opt in the shard refuses with an explanation rather than returning the frequent terms. */
    public void testWithoutAllowPartialTheShardFails() {
        createCompleteIndex();
        TermsEnumResponse response = termsEnum(false, COMPLETE);
        assertThat(response.getFailedShards(), equalTo(1));
        assertThat(response.getShardFailures().get(0).reason(), containsString("allow_partial"));
        assertThat(response.getTerms(), empty());
    }
}
