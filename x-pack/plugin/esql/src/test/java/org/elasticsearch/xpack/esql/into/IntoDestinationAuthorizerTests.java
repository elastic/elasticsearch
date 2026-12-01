/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.into;

import org.elasticsearch.ElasticsearchSecurityException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionRequest;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.ActionType;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.indices.InvalidIndexNameException;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.client.NoOpClient;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xpack.core.security.action.user.HasPrivilegesAction;
import org.elasticsearch.xpack.core.security.action.user.HasPrivilegesRequest;
import org.elasticsearch.xpack.core.security.action.user.HasPrivilegesResponse;
import org.elasticsearch.xpack.core.security.authc.AuthenticationTestHelper;
import org.elasticsearch.xpack.core.security.authz.RoleDescriptor.IndicesPrivileges;
import org.elasticsearch.xpack.core.security.authz.permission.ResourcePrivileges;
import org.elasticsearch.xpack.core.security.user.User;
import org.elasticsearch.xpack.esql.action.EsqlIntoDestinationAction;
import org.junit.After;
import org.junit.Before;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicInteger;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.singleValue;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.sameInstance;

public class IntoDestinationAuthorizerTests extends ESTestCase {
    private ThreadPool threadPool;

    @Before
    public void createThreadPool() {
        threadPool = new TestThreadPool(getTestName());
    }

    @After
    public void terminateThreadPool() {
        terminate(threadPool);
    }

    public void testTheFilterIsAskedAboutTheDestination() {
        RecordingClient client = new RecordingClient(threadPool, null);
        authorize(client, "dest").actionGet();

        assertThat(client.actions, equalTo(List.of(EsqlIntoDestinationAction.NAME)));
        assertThat(((EsqlIntoDestinationAction.Request) client.requests.getFirst()).indices(), equalTo(new String[] { "dest" }));
    }

    public void testTheDenialOfTheFilterIsTheDenialOfTheQuery() throws Exception {
        ElasticsearchSecurityException denial = new ElasticsearchSecurityException("denied", RestStatus.FORBIDDEN);
        PlainActionFuture<Void> future = authorize(new RecordingClient(threadPool, denial), "dest");

        ExecutionException e = expectThrows(ExecutionException.class, future::get);
        assertThat(e.getCause(), sameInstance(denial));
    }

    /** The filter reads a leading slash as a regular expression and a star as a wildcard, which would authorize more than one index. */
    public void testNameTheFilterWouldReadAsAPatternIsRejectedWithoutAskingIt() {
        for (String name : List.of("/.*/", "/dest/", "dest*", "*", "-dest", "a,b", "remote:dest", "")) {
            RecordingClient client = new RecordingClient(threadPool, null);
            PlainActionFuture<Void> future = authorize(client, name);

            ExecutionException e = expectThrows(ExecutionException.class, future::get);
            assertThat(name, e.getCause(), instanceOf(InvalidIndexNameException.class));
            assertThat(name, ((InvalidIndexNameException) e.getCause()).status(), equalTo(RestStatus.BAD_REQUEST));
            assertThat(name, client.requests, empty());
        }
    }

    public void testWritingToAnExistingDestinationDoesNotAskForTheCreationPrivilege() throws Exception {
        RecordingClient client = new RecordingClient(threadPool, null);
        authenticateAs("alice");
        authorize(client, "dest", false).actionGet();

        assertThat(client.actions, equalTo(List.of(EsqlIntoDestinationAction.NAME)));
    }

    public void testCreatingTheDestinationAsksForTheCreationPrivilegeOfTheCaller() throws Exception {
        RecordingClient client = new RecordingClient(threadPool, null);
        authenticateAs("alice");
        authorize(client, "dest", true).actionGet();

        assertThat(client.actions, equalTo(List.of(EsqlIntoDestinationAction.NAME, HasPrivilegesAction.NAME)));
        HasPrivilegesRequest request = (HasPrivilegesRequest) client.requests.get(1);
        assertThat(request.username(), equalTo("alice"));
        IndicesPrivileges privileges = singleValue(List.of(request.indexPrivileges()));
        assertThat(privileges.getIndices(), equalTo(new String[] { "dest" }));
        assertThat(privileges.getPrivileges(), equalTo(new String[] { "create_index", "auto_configure" }));
    }

    public void testAutoConfigureAloneIsEnoughToCreateTheDestination() throws Exception {
        RecordingClient client = new RecordingClient(threadPool, null);
        client.grantedPrivilege = "auto_configure";
        authenticateAs("alice");

        authorize(client, "dest", true).actionGet();
    }

    public void testBothDecisionsAreDeliveredOnTheExecutorWhenTheCreationPrivilegeIsGranted() throws Exception {
        authenticateAs("alice");
        AtomicInteger deliveries = new AtomicInteger();

        authorizeCountingDeliveries(new RecordingClient(threadPool, null), deliveries).actionGet();

        assertThat(deliveries.get(), equalTo(2));
    }

    public void testBothDecisionsAreDeliveredOnTheExecutorWhenTheCreationPrivilegeIsMissing() throws Exception {
        authenticateAs("alice");
        AtomicInteger deliveries = new AtomicInteger();
        RecordingClient client = new RecordingClient(threadPool, null);
        client.grantedPrivilege = null;

        ElasticsearchSecurityException e = expectThrows(
            ElasticsearchSecurityException.class,
            equalTo(
                "action [indices:admin/auto_create] is unauthorized for user [alice] on [dest]: "
                    + "INTO creates the destination from an index template, which needs the privilege to create an index"
            ),
            authorizeCountingDeliveries(client, deliveries)::actionGet
        );

        assertThat(e.status(), equalTo(RestStatus.FORBIDDEN));
        assertThat(deliveries.get(), equalTo(2));
    }

    public void testCreationPrivilegeIsNotAskedForACallerWhoMayNotWrite() throws Exception {
        ElasticsearchSecurityException denial = new ElasticsearchSecurityException("denied", RestStatus.FORBIDDEN);
        RecordingClient client = new RecordingClient(threadPool, denial);
        authenticateAs("alice");

        ExecutionException e = expectThrows(ExecutionException.class, authorize(client, "dest", true)::get);
        // A caller who may not write must not learn whether the destination exists, which asking about its creation would tell
        assertThat(e.getCause(), sameInstance(denial));
        assertThat(client.actions, equalTo(List.of(EsqlIntoDestinationAction.NAME)));
    }

    public void testCreationPrivilegeIsNotAskedForARequestWithoutAuthentication() {
        RecordingClient client = new RecordingClient(threadPool, null);
        authorize(client, "dest", true).actionGet();

        assertThat(client.actions, equalTo(List.of(EsqlIntoDestinationAction.NAME)));
    }

    private void authenticateAs(String username) throws IOException {
        AuthenticationTestHelper.builder().user(new User(username)).build(false).writeToContext(threadPool.getThreadContext());
    }

    private static PlainActionFuture<Void> authorize(RecordingClient client, String destination) {
        return authorize(client, destination, false);
    }

    private static PlainActionFuture<Void> authorize(RecordingClient client, String destination, boolean creates) {
        PlainActionFuture<Void> future = new PlainActionFuture<>();
        IntoDestinationAuthorizer.create(client, EsExecutors.DIRECT_EXECUTOR_SERVICE).authorize(destination, creates, future);
        return future;
    }

    private static PlainActionFuture<Void> authorizeCountingDeliveries(RecordingClient client, AtomicInteger deliveries) {
        Executor counting = task -> {
            deliveries.incrementAndGet();
            task.run();
        };
        PlainActionFuture<Void> future = new PlainActionFuture<>();
        IntoDestinationAuthorizer.create(client, counting).authorize("dest", true, future);
        return future;
    }

    /** Records what is sent through it, and either answers it or fails it. A client is needed since the action runs on a node. */
    private static final class RecordingClient extends NoOpClient {
        final List<String> actions = new ArrayList<>();
        final List<ActionRequest> requests = new ArrayList<>();
        @Nullable
        private final Exception failure;
        @Nullable
        String grantedPrivilege = "create_index";

        RecordingClient(ThreadPool threadPool, @Nullable Exception failure) {
            super(threadPool);
            this.failure = failure;
        }

        @Override
        protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
            ActionType<Response> action,
            Request request,
            ActionListener<Response> listener
        ) {
            actions.add(action.name());
            requests.add(request);
            if (failure != null) {
                listener.onFailure(failure);
            } else if (action == HasPrivilegesAction.INSTANCE) {
                HasPrivilegesRequest has = (HasPrivilegesRequest) request;
                @SuppressWarnings("unchecked")
                ActionListener<HasPrivilegesResponse> answer = (ActionListener<HasPrivilegesResponse>) listener;
                // As the API answers: for each privilege that was asked, whether the caller has it, so a caller with one of them has
                // a complete match for none of the requests that ask for both
                ResourcePrivileges.Builder resource = ResourcePrivileges.builder(has.indexPrivileges()[0].getIndices()[0]);
                resource.addPrivilege("create_index", "create_index".equals(grantedPrivilege));
                resource.addPrivilege("auto_configure", "auto_configure".equals(grantedPrivilege));
                answer.onResponse(new HasPrivilegesResponse(has.username(), false, Map.of(), List.of(resource.build()), Map.of()));
            } else {
                super.doExecute(action, request, listener);
            }
        }
    }
}
