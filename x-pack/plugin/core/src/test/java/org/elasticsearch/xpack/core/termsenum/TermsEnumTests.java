/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.core.termsenum;

import org.elasticsearch.action.ActionListenerResponseHandler;
import org.elasticsearch.action.OriginalIndices;
import org.elasticsearch.action.bulk.BulkRequestBuilder;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.action.search.SearchSliceMissingException;
import org.elasticsearch.action.support.WriteRequest;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.network.NetworkAddress;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.test.ESSingleNodeTestCase;
import org.elasticsearch.test.InternalSettingsPlugin;
import org.elasticsearch.transport.TransportResponse;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.xcontent.XContentFactory;
import org.elasticsearch.xpack.core.LocalStateCompositeXPackPlugin;
import org.elasticsearch.xpack.core.XPackSettings;
import org.elasticsearch.xpack.core.termsenum.action.NodeTermsEnumRequest;
import org.elasticsearch.xpack.core.termsenum.action.TermsEnumAction;
import org.elasticsearch.xpack.core.termsenum.action.TermsEnumRequest;
import org.elasticsearch.xpack.core.termsenum.action.TermsEnumResponse;

import java.io.IOException;
import java.net.InetAddress;
import java.util.Collection;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAllSuccessful;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertNoFailures;
import static org.elasticsearch.xcontent.XContentFactory.jsonBuilder;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsString;

public class TermsEnumTests extends ESSingleNodeTestCase {

    @Override
    protected Collection<Class<? extends Plugin>> getPlugins() {
        return List.of(LocalStateCompositeXPackPlugin.class, InternalSettingsPlugin.class);
    }

    @Override
    protected Settings nodeSettings() {
        return Settings.builder().put(XPackSettings.SECURITY_ENABLED.getKey(), "false").build();
    }

    public void testTermsEnumKeywordIndexed() throws Exception {
        checkTermsEnumKeywords("true");
    }

    public void testTermsEnumKeywordDocValuesOnly() throws Exception {
        checkTermsEnumKeywords("false");
    }

    private void checkTermsEnumKeywords(String indexed) throws Exception {
        String indexName = "test_" + indexed;
        // only shard is preferred to increase likelihood of having more than one segment, which goes through a different code path
        int numshards = randomBoolean() ? 1 : randomIntBetween(1, 5);
        createIndex(indexName, Settings.builder().put("index.merge.enabled", false).put("number_of_shards", numshards).build());

        indicesAdmin().preparePutMapping(indexName)
            .setSource(
                XContentFactory.jsonBuilder()
                    .startObject()
                    .startObject("_doc")
                    .startObject("properties")
                    .startObject("keyword")
                    .field("type", "keyword")
                    .field("index", indexed)
                    .endObject()
                    .endObject()
                    .endObject()
                    .endObject()
            )
            .get();
        ensureGreen();

        indexAndRefresh(indexName, "1", "keyword", "Apple");
        indexAndRefresh(indexName, "2", "keyword", "Able");
        indexAndRefresh(indexName, "3", "keyword", "Banana");
        indexAndRefresh(indexName, "4", "keyword", "Blue");
        indexAndRefresh(indexName, "5", "keyword", "Cheddar");
        {
            TermsEnumResponse response = client().execute(TermsEnumAction.INSTANCE, new TermsEnumRequest(indexName).field("keyword")).get();
            List<String> terms = response.getTerms();
            assertEquals(5, terms.size());
            assertThat(terms, contains("Able", "Apple", "Banana", "Blue", "Cheddar"));
        }
        {
            TermsEnumResponse response = client().execute(
                TermsEnumAction.INSTANCE,
                new TermsEnumRequest(indexName).field("keyword").string("A")
            ).get();
            List<String> terms = response.getTerms();
            assertEquals(2, terms.size());
            assertThat(terms, contains("Able", "Apple"));
        }
        {
            TermsEnumResponse response = client().execute(
                TermsEnumAction.INSTANCE,
                new TermsEnumRequest(indexName).field("keyword").string("B").searchAfter("Banana")
            ).get();
            List<String> terms = response.getTerms();
            assertEquals(1, terms.size());
            assertThat(terms, contains("Blue"));
        }
    }

    private void indexAndRefresh(String indexName, String id, String field, String value) throws IOException {
        prepareIndex(indexName).setId(id)
            .setSource(jsonBuilder().startObject().field(field, value).endObject())
            .setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE)
            .get();
    }

    public void testTermsEnumIPBasic() throws Exception {
        String indexName = "test";
        createIndex(
            indexName,
            Settings.builder().put(IndexSettings.INDEX_REFRESH_INTERVAL_SETTING.getKey(), new TimeValue(50, TimeUnit.MILLISECONDS)).build()
        );

        indicesAdmin().preparePutMapping(indexName)
            .setSource(
                XContentFactory.jsonBuilder()
                    .startObject()
                    .startObject("_doc")
                    .startObject("properties")
                    .startObject("ip_addr")
                    .field("type", "ip")
                    .endObject()
                    .endObject()
                    .endObject()
                    .endObject()
            )
            .get();
        ensureGreen();

        indexAndRefresh(indexName, "1", "ip_addr", "1.2.3.4");
        indexAndRefresh(indexName, "2", "ip_addr", "205.0.1.2");
        indexAndRefresh(indexName, "3", "ip_addr", "2.2.2.2");
        indexAndRefresh(indexName, "4", "ip_addr", "2001:db8::1:0:0:1");
        indexAndRefresh(indexName, "5", "ip_addr", "13.3.3.3");
        assertAllSuccessful(client().admin().indices().prepareRefresh().get());
        {
            TermsEnumResponse response = client().execute(TermsEnumAction.INSTANCE, new TermsEnumRequest(indexName).field("ip_addr")).get();
            expectMatches(response, "1.2.3.4", "2.2.2.2", "13.3.3.3", "205.0.1.2", "2001:db8::1:0:0:1");
        }
        {
            TermsEnumResponse response = client().execute(
                TermsEnumAction.INSTANCE,
                new TermsEnumRequest(indexName).field("ip_addr").searchAfter("13.3.3.3")
            ).get();
            expectMatches(response, "205.0.1.2", "2001:db8::1:0:0:1");
        }
        {
            TermsEnumResponse response = client().execute(
                TermsEnumAction.INSTANCE,
                new TermsEnumRequest(indexName).field("ip_addr").string("2")
            ).get();
            expectMatches(response, "2.2.2.2", "205.0.1.2", "2001:db8::1:0:0:1");
        }
        {
            TermsEnumResponse response = client().execute(
                TermsEnumAction.INSTANCE,
                new TermsEnumRequest(indexName).field("ip_addr").string("20")
            ).get();
            expectMatches(response, "205.0.1.2", "2001:db8::1:0:0:1");
        }
        {
            TermsEnumResponse response = client().execute(
                TermsEnumAction.INSTANCE,
                new TermsEnumRequest(indexName).field("ip_addr").searchAfter("205.0.1.2")
            ).get();
            expectMatches(response, "2001:db8::1:0:0:1");
        }
        for (String hostname : List.of("localhost", "example.com")) {
            TermsEnumResponse response = client().execute(
                TermsEnumAction.INSTANCE,
                new TermsEnumRequest(indexName).field("ip_addr").searchAfter(hostname)
            ).get();
            assertFalse(response.isComplete());
            assertTrue(response.getTerms().isEmpty());
            assertEquals(1, response.getFailedShards());
            assertThat(response.getShardFailures().get(0).reason(), containsString("is not an IP string literal."));
        }
    }

    private static void expectMatches(TermsEnumResponse response, String... expectedTerms) {
        assertTrue("terms response incomplete, maybe due to timeout", response.isComplete());
        List<String> terms = response.getTerms();
        assertEquals(expectedTerms.length, terms.size());
        assertThat(terms, contains(expectedTerms));
    }

    public void testTermsEnumIPRandomized() throws Exception {
        String indexName = "test_random";
        createIndex(indexName);
        int numDocs = 500;

        indicesAdmin().preparePutMapping(indexName)
            .setSource(
                XContentFactory.jsonBuilder()
                    .startObject()
                    .startObject("_doc")
                    .startObject("properties")
                    .startObject("ip_addr")
                    .field("type", "ip")
                    .endObject()
                    .endObject()
                    .endObject()
                    .endObject()
            )
            .get();
        ensureGreen();

        // create random ip test data
        InetAddress[] randomIps = new InetAddress[numDocs];
        BulkRequestBuilder bulkRequestBuilder = client().prepareBulk(indexName);
        for (int i = 0; i < numDocs; i++) {
            randomIps[i] = randomIp(randomBoolean());
            bulkRequestBuilder.add(
                prepareIndex(indexName).setSource(
                    jsonBuilder().startObject().field("ip_addr", NetworkAddress.format(randomIps[i])).endObject()
                )
            );
        }
        assertNoFailures(bulkRequestBuilder.get());
        assertAllSuccessful(client().admin().indices().prepareRefresh().get());

        // test for short random prefixes, max length 7 should at least include some separators but not be too long for short ipv4
        for (int prefixLength = 1; prefixLength < 7; prefixLength++) {
            String randomPrefix = NetworkAddress.format(randomIps[randomIntBetween(0, numDocs - 1)]).substring(0, prefixLength);

            int expectedResults = 0;
            for (int i = 0; i < numDocs; i++) {
                if (NetworkAddress.format(randomIps[i]).startsWith(randomPrefix)) {
                    expectedResults++;
                }
            }
            TermsEnumResponse response = client().execute(
                TermsEnumAction.INSTANCE,
                new TermsEnumRequest(indexName).field("ip_addr").string(randomPrefix).size(numDocs)
            ).get();

            assertAllSuccessful(response);
            List<String> terms = response.getTerms();
            assertEquals(
                "expected " + expectedResults + " for prefix " + randomPrefix + " but was " + terms.size() + ", " + terms,
                expectedResults,
                terms.size()
            );

            // test search after functionality
            int searchAfterPosition = randomIntBetween(0, Math.max(0, terms.size() - 1));
            expectedResults = expectedResults - searchAfterPosition - 1;
            response = client().execute(
                TermsEnumAction.INSTANCE,
                new TermsEnumRequest(indexName).field("ip_addr")
                    .string(randomPrefix)
                    .size(numDocs)
                    .searchAfter(terms.get(searchAfterPosition))
            ).get();
            assertEquals(
                "expected " + expectedResults + " for prefix " + randomPrefix + " but was " + response.getTerms().size() + ", " + terms,
                expectedResults,
                response.getTerms().size()
            );
        }
    }

    public void testUnmappedFieldOnStrictIndexDoesNotDropTermsFromOtherIndices() throws Exception {
        createIndex("mapped");
        indicesAdmin().preparePutMapping("mapped")
            .setSource(
                jsonBuilder().startObject()
                    .startObject("_doc")
                    .startObject("properties")
                    .startObject("keyword")
                    .field("type", "keyword")
                    .endObject()
                    .endObject()
                    .endObject()
                    .endObject()
            )
            .get();
        indexAndRefresh("mapped", "1", "keyword", "only-mapped");

        createIndex("unmapped", Settings.builder().put(IndexSettings.ALLOW_UNMAPPED.getKey(), false).build());

        TermsEnumResponse response = client().execute(TermsEnumAction.INSTANCE, new TermsEnumRequest("mapped", "unmapped").field("keyword"))
            .get();

        assertTrue(response.isComplete());
        assertEquals(0, response.getFailedShards());
        assertThat(response.getTerms(), contains("only-mapped"));
    }

    public void testSliceEnabledIndexIsRejected() {
        createSliceIndices();
        SearchSliceMissingException e = expectThrows(SearchSliceMissingException.class, () -> termsEnumOn("sliced"));
        assertThat(
            e.getMessage(),
            containsString("[_slice] is required when [index.slice.enabled] is true for _terms_enum, which does not support slices yet")
        );
    }

    public void testWildcardMatchingSliceEnabledIndexIsRejected() {
        createSliceIndices();
        expectThrows(SearchSliceMissingException.class, () -> termsEnumOn("*"));
    }

    public void testSliceEnabledIndexAmongSeveralIsRejected() {
        createSliceIndices();
        expectThrows(SearchSliceMissingException.class, () -> termsEnumOn("plain", "sliced"));
    }

    public void testIndexWithoutSlicesIsUnaffected() {
        createSliceIndices();
        assertThat(termsEnumOn("plain").getTerms(), contains("a", "b"));
    }

    /** The data node rejects a slice-enabled index even when the coordinator's check is bypassed by sending the shard request directly. */
    public void testDataNodeRejectsSliceEnabledIndex() {
        createSliceIndices();
        TransportService transportService = getInstanceFromNode(TransportService.class);
        DiscoveryNode node = getInstanceFromNode(ClusterService.class).localNode();
        NodeTermsEnumRequest request = new NodeTermsEnumRequest(
            OriginalIndices.NONE,
            node.getId(),
            Set.of(new ShardId(resolveIndex("sliced"), 0)),
            new TermsEnumRequest("sliced").field("tag"),
            System.currentTimeMillis()
        );
        SearchSliceMissingException e = safeAwaitAndUnwrapFailure(
            SearchSliceMissingException.class,
            TransportResponse.class,
            listener -> transportService.sendRequest(
                node,
                TermsEnumAction.NAME + "[s]",
                request,
                new ActionListenerResponseHandler<TransportResponse>(listener, in -> {
                    throw new AssertionError("expected the shard request to fail");
                }, EsExecutors.DIRECT_EXECUTOR_SERVICE)
            )
        );
        assertThat(
            e.getMessage(),
            containsString("[_slice] is required when [index.slice.enabled] is true for _terms_enum, which does not support slices yet")
        );
    }

    private TermsEnumResponse termsEnumOn(String... indices) {
        return client().execute(TermsEnumAction.INSTANCE, new TermsEnumRequest(indices).field("tag")).actionGet();
    }

    private void createSliceIndices() {
        createIndex("sliced", Settings.builder().put(IndexSettings.SLICE_ENABLED.getKey(), true).build(), "tag", "type=keyword");
        createIndex("plain", Settings.EMPTY, "tag", "type=keyword");
        // documents of a slice-enabled index are routed by slice name
        client().index(new IndexRequest("sliced").id("1").routing("acme").setRoutingFromSlice(true).source("tag", "a")).actionGet();
        client().index(new IndexRequest("sliced").id("2").routing("globex").setRoutingFromSlice(true).source("tag", "b")).actionGet();
        client().index(new IndexRequest("plain").id("1").source("tag", "a")).actionGet();
        client().index(new IndexRequest("plain").id("2").source("tag", "b")).actionGet();
        indicesAdmin().prepareRefresh("sliced", "plain").get();
    }
}
