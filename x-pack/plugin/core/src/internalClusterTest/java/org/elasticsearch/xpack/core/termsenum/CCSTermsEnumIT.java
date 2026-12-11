/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.core.termsenum;

import org.elasticsearch.client.internal.Client;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.test.AbstractMultiClustersTestCase;
import org.elasticsearch.test.transport.MockTransportService;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.xpack.core.LocalStateCompositeXPackPlugin;
import org.elasticsearch.xpack.core.XPackSettings;
import org.elasticsearch.xpack.core.termsenum.action.AllowPartialNotSupportedException;
import org.elasticsearch.xpack.core.termsenum.action.TermsEnumAction;
import org.elasticsearch.xpack.core.termsenum.action.TermsEnumRequest;
import org.elasticsearch.xpack.core.termsenum.action.TermsEnumResponse;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;

public class CCSTermsEnumIT extends AbstractMultiClustersTestCase {

    @Override
    protected List<String> remoteClusterAlias() {
        return List.of("remote_cluster");
    }

    @Override
    protected Settings nodeSettings() {
        // TODO Change this to run with security enabled
        // https://github.com/elastic/elasticsearch/issues/75940
        return Settings.builder().put(XPackSettings.SECURITY_ENABLED.getKey(), false).build();
    }

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins(String clusterAlias) {
        final List<Class<? extends Plugin>> plugins = new ArrayList<>(super.nodePlugins(clusterAlias));
        plugins.add(LocalStateCompositeXPackPlugin.class);
        return plugins;
    }

    public void testBasic() {
        Settings indexSettings = Settings.builder().put("index.number_of_replicas", 0).build();
        final Client localClient = client(LOCAL_CLUSTER);
        final Client remoteClient = client("remote_cluster");
        String localIndex = "local_test";
        assertAcked(localClient.admin().indices().prepareCreate(localIndex).setSettings(indexSettings));
        localClient.prepareIndex(localIndex).setSource("foo", "foo").get();
        localClient.prepareIndex(localIndex).setSource("foo", "foobar").get();
        localClient.admin().indices().prepareRefresh(localIndex).get();

        String remoteIndex = "remote_test";
        assertAcked(remoteClient.admin().indices().prepareCreate(remoteIndex).setSettings(indexSettings));
        remoteClient.prepareIndex(remoteIndex).setSource("foo", "bar").get();
        remoteClient.prepareIndex(remoteIndex).setSource("foo", "foobar").get();
        remoteClient.prepareIndex(remoteIndex).setSource("foo", "zar").get();
        remoteClient.admin().indices().prepareRefresh(remoteIndex).get();

        // _terms_enum on a remote cluster
        TermsEnumRequest req = new TermsEnumRequest("remote_cluster:remote_test").field("foo.keyword");
        TermsEnumResponse response = client().execute(TermsEnumAction.INSTANCE, req).actionGet();
        assertTrue(response.isComplete());
        assertThat(response.getTotalShards(), equalTo(1));
        assertThat(response.getSuccessfulShards(), equalTo(1));
        assertThat(response.getFailedShards(), equalTo(0));
        assertThat(response.getTerms().size(), equalTo(3));
        assertThat(response.getTerms().get(0), equalTo("bar"));
        assertThat(response.getTerms().get(1), equalTo("foobar"));
        assertThat(response.getTerms().get(2), equalTo("zar"));

        // _terms_enum on mixed clusters (local + remote)
        req = new TermsEnumRequest("remote_cluster:remote_test", "local_test").field("foo.keyword");
        response = client().execute(TermsEnumAction.INSTANCE, req).actionGet();
        assertTrue(response.isComplete());
        assertThat(response.getTotalShards(), equalTo(2));
        assertThat(response.getSuccessfulShards(), equalTo(2));
        assertThat(response.getFailedShards(), equalTo(0));
        assertThat(response.getTerms().size(), equalTo(4));
        assertThat(response.getTerms().get(0), equalTo("bar"));
        assertThat(response.getTerms().get(1), equalTo("foo"));
        assertThat(response.getTerms().get(2), equalTo("foobar"));
        assertThat(response.getTerms().get(3), equalTo("zar"));

        req = new TermsEnumRequest("remote_cluster:remote_test", "local_test").field("foo.keyword").searchAfter("foobar");
        response = client().execute(TermsEnumAction.INSTANCE, req).actionGet();
        assertTrue(response.isComplete());
        assertThat(response.getTotalShards(), equalTo(2));
        assertThat(response.getSuccessfulShards(), equalTo(2));
        assertThat(response.getFailedShards(), equalTo(0));
        assertThat(response.getTerms().size(), equalTo(1));
        assertThat(response.getTerms().get(0), equalTo("zar"));

        req = new TermsEnumRequest("remote_cluster:remote_test", "local_test").field("foo.keyword").searchAfter("bar");
        response = client().execute(TermsEnumAction.INSTANCE, req).actionGet();
        assertTrue(response.isComplete());
        assertThat(response.getTotalShards(), equalTo(2));
        assertThat(response.getSuccessfulShards(), equalTo(2));
        assertThat(response.getFailedShards(), equalTo(0));
        assertThat(response.getTerms().size(), equalTo(3));
        assertThat(response.getTerms().get(0), equalTo("foo"));
        assertThat(response.getTerms().get(1), equalTo("foobar"));
        assertThat(response.getTerms().get(2), equalTo("zar"));
    }

    /**
     * A remote cluster that predates {@code allow_partial} cannot be sent the flag, and sending the request fails while it is
     * serialized. Other remote failures are tolerated as one unavailable cluster, but this one would leave the whole cluster's
     * terms out of a response that does not say so, so the request must fail instead.
     */
    public void testRemoteClusterThatPredatesAllowPartialFailsTheRequest() {
        final Settings indexSettings = Settings.builder().put("index.number_of_replicas", 0).build();
        assertAcked(client(LOCAL_CLUSTER).admin().indices().prepareCreate("local_test").setSettings(indexSettings));
        client(LOCAL_CLUSTER).prepareIndex("local_test").setSource("foo", "foo").get();
        client(LOCAL_CLUSTER).admin().indices().prepareRefresh("local_test").get();
        assertAcked(client("remote_cluster").admin().indices().prepareCreate("remote_test").setSettings(indexSettings));
        client("remote_cluster").prepareIndex("remote_test").setSource("foo", "bar").get();
        client("remote_cluster").admin().indices().prepareRefresh("remote_test").get();

        // Fail the send as the request's own serialization does for a connection to a node that predates the flag.
        for (TransportService transportService : cluster(LOCAL_CLUSTER).getInstances(TransportService.class)) {
            ((MockTransportService) transportService).addSendBehavior((connection, requestId, action, request, options) -> {
                if (TermsEnumAction.REMOTE_TYPE.name().equals(action)) {
                    throw new AllowPartialNotSupportedException();
                }
                connection.sendRequest(requestId, action, request, options);
            });
        }
        try {
            final TermsEnumRequest req = new TermsEnumRequest("remote_cluster:remote_test", "local_test").field("foo.keyword")
                .allowPartial(true);
            final Exception e = expectThrows(Exception.class, () -> client().execute(TermsEnumAction.INSTANCE, req).actionGet());
            assertThat(e, instanceOf(AllowPartialNotSupportedException.class));

            // A request that never reaches the remote cluster is unaffected by the blocked send.
            final TermsEnumRequest withoutFlag = new TermsEnumRequest("local_test").field("foo.keyword");
            assertTrue(client().execute(TermsEnumAction.INSTANCE, withoutFlag).actionGet().isComplete());
        } finally {
            for (TransportService transportService : cluster(LOCAL_CLUSTER).getInstances(TransportService.class)) {
                ((MockTransportService) transportService).clearAllRules();
            }
        }
    }

    /**
     * A remote cluster whose own coordinator rejects {@code allow_partial}, because it contains nodes that predate the flag, reports
     * that as a failure response. The exception crosses the cluster boundary serialized, which turns it into a generic one, but the
     * request must still fail rather than return a response that leaves that cluster's terms out and says it is complete.
     */
    public void testRemoteClusterRejectingAllowPartialFailsTheRequest() {
        final Settings indexSettings = Settings.builder().put("index.number_of_replicas", 0).build();
        assertAcked(client(LOCAL_CLUSTER).admin().indices().prepareCreate("local_test").setSettings(indexSettings));
        client(LOCAL_CLUSTER).prepareIndex("local_test").setSource("foo", "foo").get();
        client(LOCAL_CLUSTER).admin().indices().prepareRefresh("local_test").get();
        assertAcked(client("remote_cluster").admin().indices().prepareCreate("remote_test").setSettings(indexSettings));
        client("remote_cluster").prepareIndex("remote_test").setSource("foo", "bar").get();
        client("remote_cluster").admin().indices().prepareRefresh("remote_test").get();

        for (TransportService transportService : cluster("remote_cluster").getInstances(TransportService.class)) {
            ((MockTransportService) transportService).addRequestHandlingBehavior(
                TermsEnumAction.REMOTE_TYPE.name(),
                (handler, request, channel, task) -> channel.sendResponse(new AllowPartialNotSupportedException())
            );
        }
        try {
            final TermsEnumRequest req = new TermsEnumRequest("remote_cluster:remote_test", "local_test").field("foo.keyword")
                .allowPartial(true);
            final Exception e = expectThrows(Exception.class, () -> client().execute(TermsEnumAction.INSTANCE, req).actionGet());
            assertTrue("unexpected failure: " + e, AllowPartialNotSupportedException.isCausedBy(e));
        } finally {
            for (TransportService transportService : cluster("remote_cluster").getInstances(TransportService.class)) {
                ((MockTransportService) transportService).clearAllRules();
            }
        }
    }
}
