/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.transport.RemoteClusterPortSettings;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.transport.TransportSettings;
import org.elasticsearch.xpack.core.security.authc.Authentication;
import org.elasticsearch.xpack.core.security.authc.AuthenticationField;
import org.elasticsearch.xpack.core.security.authc.AuthenticationResult;
import org.elasticsearch.xpack.core.security.authc.CrossClusterAccessSubjectInfo;
import org.elasticsearch.xpack.core.security.authz.RoleDescriptorsIntersection;
import org.elasticsearch.xpack.core.security.user.User;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.datasources.spi.FileList;
import org.elasticsearch.xpack.esql.datasources.spi.SimpleSourceMetadata;
import org.elasticsearch.xpack.esql.plan.logical.ExternalRelation;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.Limit;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.local.EmptyLocalSupplier;
import org.elasticsearch.xpack.esql.plan.physical.ExchangeSinkExec;
import org.elasticsearch.xpack.esql.plan.physical.ExternalSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.FragmentExec;
import org.elasticsearch.xpack.esql.plan.physical.LimitExec;
import org.elasticsearch.xpack.esql.plan.physical.LocalSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.MergeExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;

import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.is;

/**
 * {@link ReceivedExternalPlans#readsExternalData} is what a receiving node decides its refusals by, so it has to find an external node
 * wherever a plan can carry one: a bare exec, a relation deep inside a fragment, any branch of a merged plan.
 */
public class ReceivedExternalPlansTests extends ESTestCase {

    private static final Source SRC = Source.EMPTY;

    public void testNoExternalNode() {
        assertThat(ReceivedExternalPlans.readsExternalData(sink(new LocalSourceExec(SRC, output(), EmptyLocalSupplier.EMPTY))), is(false));
    }

    public void testNullPlan() {
        assertThat(ReceivedExternalPlans.readsExternalData(null), is(false));
    }

    public void testBareExec() {
        assertThat(ReceivedExternalPlans.readsExternalData(sink(exec("logs"))), is(true));
        assertThat(ReceivedExternalPlans.readsExternalData(sink(exec(null))), is(true));
    }

    public void testRelationNestedInsideFragment() {
        LogicalPlan fragment = new Limit(
            SRC,
            new Literal(SRC, 10, DataType.INTEGER),
            new Filter(SRC, relation("deep"), new Literal(SRC, true, DataType.BOOLEAN))
        );
        PhysicalPlan plan = sink(new LimitExec(SRC, new FragmentExec(fragment), new Literal(SRC, 10, DataType.INTEGER), null));
        assertThat(ReceivedExternalPlans.readsExternalData(plan), is(true));
        assertThat(ReceivedExternalPlans.readsExternalData(sink(new FragmentExec(relation(null)))), is(true));
    }

    public void testAnyBranchOfAMergedPlan() {
        PhysicalPlan merged = new MergeExec(
            SRC,
            List.of(new LocalSourceExec(SRC, output(), EmptyLocalSupplier.EMPTY), new FragmentExec(relation("right"))),
            output(),
            MergeExec.Kind.UNION
        );
        assertThat(ReceivedExternalPlans.readsExternalData(sink(merged)), is(true));
    }

    private static PhysicalPlan sink(PhysicalPlan child) {
        return new ExchangeSinkExec(SRC, output(), false, child);
    }

    private static List<Attribute> output() {
        return List.of(new FieldAttribute(SRC, "a", new EsField("a", DataType.INTEGER, Map.of(), true, EsField.TimeSeriesFieldType.NONE)));
    }

    private static ExternalSourceExec exec(String datasetName) {
        return new ExternalSourceExec(SRC, "s3://bucket/data/*.parquet", "parquet", output(), Map.of(), Map.of(), null, 10).withDatasetName(
            datasetName
        );
    }

    private static ExternalRelation relation(String datasetName) {
        List<Attribute> output = output();
        SimpleSourceMetadata metadata = new SimpleSourceMetadata(output, "parquet", "s3://bucket/data/*.parquet");
        return new ExternalRelation(SRC, "s3://bucket/data/*.parquet", metadata, output, FileList.UNRESOLVED, Map.of(), datasetName);
    }

    /**
     * A request from the remote-cluster server port is from outside the cluster whatever its authentication: a linked
     * serverless project calls in there as a user. On any other port, which includes the local channel a coordinator uses
     * to send to itself, only a cross-cluster-access authentication is.
     */
    public void testFromOutsideCluster() throws Exception {
        ThreadContext threadContext = new ThreadContext(Settings.EMPTY);
        String remotePort = RemoteClusterPortSettings.REMOTE_CLUSTER_PROFILE;
        for (String local : List.of(TransportSettings.DEFAULT_PROFILE, TransportService.DIRECT_RESPONSE_PROFILE)) {
            assertThat("no authentication, security off", ReceivedExternalPlans.fromOutsideCluster(local, threadContext), is(false));
        }
        assertThat(ReceivedExternalPlans.fromOutsideCluster(remotePort, threadContext), is(true));

        try (ThreadContext.StoredContext ignored = threadContext.stashContext()) {
            Authentication.newRealmAuthentication(new User("alice", "reader"), new Authentication.RealmRef("file", "file", "node"))
                .writeToContext(threadContext);
            assertThat(ReceivedExternalPlans.fromOutsideCluster(TransportSettings.DEFAULT_PROFILE, threadContext), is(false));
            assertThat(ReceivedExternalPlans.fromOutsideCluster(remotePort, threadContext), is(true));
        }

        try (ThreadContext.StoredContext ignored = threadContext.stashContext()) {
            crossClusterAccessAuthentication().writeToContext(threadContext);
            assertThat(ReceivedExternalPlans.fromOutsideCluster(TransportSettings.DEFAULT_PROFILE, threadContext), is(true));
            assertThat(ReceivedExternalPlans.fromOutsideCluster(remotePort, threadContext), is(true));
        }
    }

    /** What a fulfilling cluster sees for a request a querying cluster sent with a cross-cluster API key. */
    private static Authentication crossClusterAccessAuthentication() throws Exception {
        Map<String, Object> apiKeyMetadata = Map.of(
            AuthenticationField.API_KEY_ID_KEY,
            "key-id",
            AuthenticationField.API_KEY_NAME_KEY,
            "key-name",
            AuthenticationField.API_KEY_TYPE_KEY,
            "cross_cluster",
            AuthenticationField.API_KEY_ROLE_DESCRIPTORS_KEY,
            new BytesArray("{}"),
            AuthenticationField.API_KEY_LIMITED_ROLE_DESCRIPTORS_KEY,
            new BytesArray("{}")
        );
        Authentication apiKey = Authentication.newApiKeyAuthentication(
            AuthenticationResult.success(new User("api-key-user"), apiKeyMetadata),
            "node"
        );
        Authentication querying = Authentication.newRealmAuthentication(
            new User("alice", "reader"),
            new Authentication.RealmRef("file", "file", "querying-node")
        );
        return apiKey.toCrossClusterAccess(new CrossClusterAccessSubjectInfo(querying, RoleDescriptorsIntersection.EMPTY));
    }
}
