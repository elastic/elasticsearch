/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.apache.http.util.EntityUtils;
import org.elasticsearch.Build;
import org.elasticsearch.ElasticsearchSecurityException;
import org.elasticsearch.ResourceNotFoundException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionRequest;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.ActionType;
import org.elasticsearch.action.bulk.BatchIndexingEnabled;
import org.elasticsearch.action.bulk.EscfBulkService;
import org.elasticsearch.action.index.IndexRequestBuilder;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.action.support.WriteRequest;
import org.elasticsearch.client.Request;
import org.elasticsearch.client.RequestOptions;
import org.elasticsearch.client.Response;
import org.elasticsearch.client.ResponseException;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.client.internal.FilterClient;
import org.elasticsearch.client.internal.OriginSettingClient;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.settings.SecureString;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.indices.breaker.CircuitBreakerService;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.test.SecurityIntegTestCase;
import org.elasticsearch.test.SecuritySettingsSource;
import org.elasticsearch.test.SecuritySettingsSourceField;
import org.elasticsearch.test.rest.ObjectPath;
import org.elasticsearch.xcontent.json.JsonXContent;
import org.elasticsearch.xpack.core.XPackSettings;
import org.elasticsearch.xpack.core.async.AsyncSearchSecurity;
import org.elasticsearch.xpack.core.esql.action.EsqlQueryRequestBuilder.ExecutionMetadata;
import org.elasticsearch.xpack.core.esql.action.EsqlStreamInternalQueryAction;
import org.elasticsearch.xpack.core.security.SecurityContext;
import org.elasticsearch.xpack.core.security.action.apikey.CreateApiKeyAction;
import org.elasticsearch.xpack.core.security.action.apikey.CreateApiKeyRequest;
import org.elasticsearch.xpack.core.security.action.apikey.CreateApiKeyResponse;
import org.elasticsearch.xpack.core.security.action.apikey.InvalidateApiKeyAction;
import org.elasticsearch.xpack.core.security.action.apikey.InvalidateApiKeyRequest;
import org.elasticsearch.xpack.core.security.action.apikey.InvalidateApiKeyResponse;
import org.elasticsearch.xpack.core.security.action.user.AuthenticateAction;
import org.elasticsearch.xpack.core.security.action.user.AuthenticateRequest;
import org.elasticsearch.xpack.core.security.authc.Authentication;
import org.elasticsearch.xpack.core.security.authc.AuthenticationField;
import org.elasticsearch.xpack.core.security.authc.AuthenticationServiceField;
import org.elasticsearch.xpack.core.security.authc.support.AuthenticationContextSerializer;
import org.elasticsearch.xpack.esql.datasources.datasource.TestEncryptionServicePlugin;
import org.elasticsearch.xpack.esql.streaming.StreamId;
import org.elasticsearch.xpack.esql.streaming.StreamMetadata;
import org.elasticsearch.xpack.esql.streaming.StreamSearchSecurity;
import org.elasticsearch.xpack.esql.streaming.SystemIndexStreamReader;
import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.xpack.core.ClientHelper.ESQL_ORIGIN;
import static org.elasticsearch.xpack.core.security.authc.support.UsernamePasswordToken.basicAuthHeaderValue;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.as;
import static org.elasticsearch.xpack.esql.action.AbstractPausableIntegTestCase.scriptPermits;
import static org.elasticsearch.xpack.esql.action.AbstractPausableIntegTestCase.scriptWaits;
import static org.elasticsearch.xpack.esql.action.StreamQueryTestUtils.status;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.INDEX;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.STREAM_EXPIRATION_TIME_FIELD;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.STREAM_HEADERS;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.STREAM_ID_FIELD;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.hasKey;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.lessThanOrEqualTo;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;

/**
 * Stored streams on a cluster with security, with real users that the security plugin authenticates.
 * <p>
 * For now this is about the owner of a stream: the stream POST of an authenticated user stores that user with the stream.
 * {@link TransportEsqlStreamQueryActionIT} checks the same without the security plugin, where the test has to put the
 * authentication into the request itself. Here the security plugin puts it there, which is what the stored owner depends on.
 */
@ESIntegTestCase.ClusterScope(scope = ESIntegTestCase.Scope.SUITE, numDataNodes = 1, numClientNodes = 0)
public class EsqlStreamSecurityIT extends SecurityIntegTestCase {

    private static final SecureString PASSWORD = new SecureString(SecuritySettingsSourceField.TEST_PASSWORD.toCharArray());

    private static final String SOURCE_INDEX = "stream_owner_source";
    private static final String USER_1 = "stream_user1";
    private static final String USER_2 = "stream_user2";
    /** May run as {@link #USER_1}. */
    private static final String RUN_AS_USER = "stream_run_as";
    private static final String CANCEL_ONLY = "stream_cancel_only";
    private static final String CANCEL_WITH_READ = "stream_cancel_with_read";
    /** Has the built-in {@code superuser} role. */
    private static final String SUPERUSER = "stream_superuser";
    private static final Map<String, Object> ACKNOWLEDGED = Map.of("acknowledged", true);

    @BeforeClass
    public static void disableForReleaseBuilds() {
        assumeTrue("ES|QL streaming is not available in release builds yet", Build.current().isSnapshot());
    }

    @Override
    protected String configUsers() {
        StringBuilder users = new StringBuilder(super.configUsers());
        for (String user : List.of(USER_1, USER_2, RUN_AS_USER, CANCEL_ONLY, CANCEL_WITH_READ, SUPERUSER)) {
            users.append(user).append(':').append(SecuritySettingsSource.TEST_PASSWORD_HASHED).append('\n');
        }
        return users.toString();
    }

    @Override
    protected String configUsersRoles() {
        return super.configUsersRoles()
            + "stream_reader:"
            + USER_1
            + ","
            + USER_2
            + "\n"
            + "stream_run_as:"
            + RUN_AS_USER
            + "\n"
            + "stream_cancel:"
            + CANCEL_ONLY
            + ","
            + CANCEL_WITH_READ
            + "\n"
            + "unrelated_reader:"
            + CANCEL_WITH_READ
            + "\n"
            + "superuser:"
            + SUPERUSER
            + "\n";
    }

    @Override
    protected String configRoles() {
        return super.configRoles() + "\n" + """
            stream_reader:
              cluster: [ 'manage_own_api_key' ]
              indices:
                - names: [ 'stream_owner_source' ]
                  privileges: [ 'read' ]
            stream_run_as:
              run_as: [ 'stream_user1' ]
            stream_cancel:
              cluster: [ 'cancel_task' ]
            unrelated_reader:
              indices:
                - names: [ 'unrelated_index' ]
                  privileges: [ 'read' ]
            """;
    }

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        List<Class<? extends Plugin>> plugins = new ArrayList<>(super.nodePlugins());
        plugins.add(TestEncryptionServicePlugin.class);
        plugins.add(EsqlPluginWithEnterpriseOrTrialLicense.class);
        plugins.add(AbstractPausableIntegTestCase.PausableFieldPlugin.class);
        return plugins;
    }

    @Override
    protected Settings nodeSettings(int nodeOrdinal, Settings otherSettings) {
        return Settings.builder()
            .put(super.nodeSettings(nodeOrdinal, otherSettings))
            .put(XPackSettings.API_KEY_SERVICE_ENABLED_SETTING.getKey(), true)
            .build();
    }

    @Override
    protected boolean addMockHttpTransport() {
        return false;
    }

    @Before
    public void enableBatchIndexing() {
        updateClusterSettings(Settings.builder().put(BatchIndexingEnabled.BATCH_INDEXING.getKey(), true));
    }

    @After
    public void resetBatchIndexing() {
        updateClusterSettings(Settings.builder().putNull(BatchIndexingEnabled.BATCH_INDEXING.getKey()));
    }

    /**
     * Each user's stream is stored with that user as its owner, as the security plugin authenticated it.
     */
    public void testStoredStreamHasTheAuthenticatedUser() throws Exception {
        indexDocs();
        for (String user : List.of(USER_1, USER_2)) {
            Authentication owner = storedOwner(
                storeStream(Map.of("Authorization", basicAuthHeaderValue(user, PASSWORD))),
                Set.of(AuthenticationField.AUTHENTICATION_KEY)
            );

            assertThat(owner.getEffectiveSubject().getUser().principal(), equalTo(user));
            assertThat(owner.getAuthenticatingSubject().getUser().principal(), equalTo(user));
            assertThat(owner.isRunAs(), equalTo(false));
        }
    }

    /**
     * The owner of a stream that was started on behalf of another user is that user, and the stored authentication still says
     * who authenticated. Both are preserved in the stored stream.
     */
    public void testStoredStreamOfARunAsUser() throws Exception {
        indexDocs();

        Authentication owner = storedOwner(
            storeStream(
                Map.of("Authorization", basicAuthHeaderValue(RUN_AS_USER, PASSWORD), AuthenticationServiceField.RUN_AS_USER_HEADER, USER_1)
            ),
            // the name of the user to run as is a security header too, and it is kept with the authentication it led to
            Set.of(AuthenticationField.AUTHENTICATION_KEY, AuthenticationServiceField.RUN_AS_USER_HEADER)
        );

        assertThat(owner.isRunAs(), equalTo(true));
        assertThat(owner.getEffectiveSubject().getUser().principal(), equalTo(USER_1));
        assertThat(owner.getAuthenticatingSubject().getUser().principal(), equalTo(RUN_AS_USER));
    }

    /**
     * The owner of a stream that was started with an API key is that key, not the user the key belongs to. Only the same key may access
     * what a key created, so the stored authentication has to name it.
     */
    public void testStoredStreamOfAnApiKey() throws Exception {
        indexDocs();
        Client asUser1 = client().filterWithHeader(Map.of("Authorization", basicAuthHeaderValue(USER_1, PASSWORD)));
        CreateApiKeyRequest createApiKey = new CreateApiKeyRequest("stream-owner-key", null, null);
        createApiKey.setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE);
        CreateApiKeyResponse apiKey = asUser1.execute(CreateApiKeyAction.INSTANCE, createApiKey).actionGet();
        try {
            String credentials = Base64.getEncoder()
                .encodeToString((apiKey.getId() + ":" + apiKey.getKey()).getBytes(StandardCharsets.UTF_8));

            Authentication owner = storedOwner(
                storeStream(Map.of("Authorization", "ApiKey " + credentials)),
                Set.of(AuthenticationField.AUTHENTICATION_KEY)
            );

            assertThat(owner.isApiKey(), equalTo(true));
            assertThat(owner.getEffectiveSubject().getMetadata().get(AuthenticationField.API_KEY_ID_KEY), equalTo(apiKey.getId()));
            assertThat(owner.getEffectiveSubject().getUser().principal(), equalTo(USER_1));
        } finally {
            // The cluster is shared by the tests of this class, so the key is not left behind for the next one.
            InvalidateApiKeyResponse invalidated = asUser1.execute(
                InvalidateApiKeyAction.INSTANCE,
                InvalidateApiKeyRequest.usingApiKeyId(apiKey.getId(), true)
            ).actionGet();
            assertThat(invalidated.getInvalidatedApiKeys(), equalTo(List.of(apiKey.getId())));
        }
    }

    /**
     * The stored headers are what the ownership check of the stream GET and DELETE will read. That check is the one async uses,
     * {@link AsyncSearchSecurity#currentUserHasAccessToTaskWithHeaders}, so what the POST stores has to work with it: the user who
     * started the stream has access, and nobody else has.
     */
    public void testStoredOwnerWorksWithTheOwnershipCheckOfAsync() throws Exception {
        indexDocs();
        Map<String, String> streamOfUser1 = storedSecurityHeaders(USER_1);
        Map<String, String> streamOfUser2 = storedSecurityHeaders(USER_2);
        // The authentication of a later request of each user, which the security plugin makes from the user's credentials. It is
        // not taken from the stored stream: the check must hold for what a real request has, whatever was stored.
        Authentication user1 = authenticate(USER_1);
        Authentication user2 = authenticate(USER_2);

        assertThat(hasAccess(user1, streamOfUser1), equalTo(true));
        assertThat(hasAccess(user2, streamOfUser2), equalTo(true));
        assertThat(hasAccess(user1, streamOfUser2), equalTo(false));
        assertThat(hasAccess(user2, streamOfUser1), equalTo(false));
        // a request that is not authenticated is nobody's
        assertThat(hasAccess(null, streamOfUser1), equalTo(false));
    }

    public void testStreamSearchSecurityChecksTheOwner() throws Exception {
        indexDocs();
        String streamOfUser1 = storeStream(Map.of("Authorization", basicAuthHeaderValue(USER_1, PASSWORD)));
        // waits until the stream is stored
        storedHeaders(streamOfUser1);
        Authentication user1 = authenticate(USER_1);
        Authentication user2 = authenticate(USER_2);

        StreamMetadata found = checkStreamAccess(user1, streamOfUser1);
        assertThat(found.streamId(), equalTo(streamOfUser1));
        assertThat(found.status(), equalTo(StreamMetadata.Status.COMPLETE));

        // another user, and a request that is not authenticated
        expectThrows(ResourceNotFoundException.class, equalTo(streamOfUser1), () -> checkStreamAccess(user2, streamOfUser1));
        expectThrows(ResourceNotFoundException.class, equalTo(streamOfUser1), () -> checkStreamAccess(null, streamOfUser1));

        // a stream that does not exist looks the same, to its would-be owner too
        String unknown = StreamId.newStreamId(new TaskId(clusterService().localNode().getId(), randomNonNegativeLong())).encoded();
        expectThrows(ResourceNotFoundException.class, equalTo(unknown), () -> checkStreamAccess(user1, unknown));
    }

    /**
     * The task of a stream query holds the security headers of the user the security plugin authenticated, and they are the ones stored
     * with the stream. A delete or cancel of the stream checks its caller against the task while nothing is stored yet, and against the
     * stored stream after, so the two must name the same owner.
     */
    public void testTaskHoldsTheStoredOwner() throws Exception {
        indexDocs();
        for (String user : List.of(USER_1, USER_2)) {
            AtomicReference<Task> taskAtStart = new AtomicReference<>();
            // The owner is read when the stream starts, before the client can have the stream id: the task must hold it by then.
            AtomicReference<Map<String, String>> ownerAtStart = new AtomicReference<>();
            String streamId = storeStream(Map.of("Authorization", basicAuthHeaderValue(user, PASSWORD)), started -> {
                Task task = StreamQueryTestUtils.taskOfStream(internalCluster(), started.streamId());
                taskAtStart.set(task);
                ownerAtStart.set(StreamQueryTestUtils.ownerOfTask(task));
            });

            EsqlStreamQueryRequestTask task = as(taskAtStart.get(), EsqlStreamQueryRequestTask.class);
            assertThat(task.streamId().encoded(), equalTo(streamId));
            assertNotNull("the task must hold its owner when the stream starts", ownerAtStart.get());
            assertThat(ownerAtStart.get(), equalTo(storedHeaders(streamId)));
            Authentication owner = AuthenticationContextSerializer.decode(ownerAtStart.get().get(AuthenticationField.AUTHENTICATION_KEY));
            assertThat(owner.getEffectiveSubject().getUser().principal(), equalTo(user));
            assertThat(hasAccess(authenticate(user), ownerAtStart.get()), equalTo(true));
            assertThat(hasAccess(authenticate(user.equals(USER_1) ? USER_2 : USER_1), ownerAtStart.get()), equalTo(false));
        }
    }

    public void testGetReturnsTheStreamToItsOwnerOnly() throws Exception {
        int docCount = indexDocs();
        String streamId = storeStream(Map.of("Authorization", basicAuthHeaderValue(USER_1, PASSWORD)));
        // waits until the stream is stored
        storedHeaders(streamId);

        // The metadata is read with a realtime get and the pages with a search, which sees them only after the refresh that is made with
        // the final status. Until then the owner's read finds the stream but not all of its rows.
        assertBusy(() -> assertReadsEveryRow(getStream(USER_1, streamId), streamId, docCount));

        // run-as authorizes with the role of the effective user and checks the owner against the stored headers of that user
        assertBusy(
            () -> assertReadsEveryRow(
                getStream(RUN_AS_USER, Map.of(AuthenticationServiceField.RUN_AS_USER_HEADER, USER_1), streamId),
                streamId,
                docCount
            )
        );

        // a user with the same role is not the owner: the stream is not found
        ResponseException notOwner = expectThrows(ResponseException.class, () -> getStream(USER_2, streamId));
        assertThat(notOwner.getResponse().getStatusLine().getStatusCode(), equalTo(404));

        // a user that may read no index is not authorized for the action, whatever the id
        ResponseException unauthorized = expectThrows(ResponseException.class, () -> getStream(RUN_AS_USER, streamId));
        assertThat(unauthorized.getResponse().getStatusLine().getStatusCode(), equalTo(403));

        // a stream that does not exist looks the same, to its would-be owner too
        String unknown = StreamId.newStreamId(new TaskId(clusterService().localNode().getId(), randomNonNegativeLong())).encoded();
        ResponseException e = expectThrows(ResponseException.class, () -> getStream(USER_1, unknown));
        assertThat(e.getResponse().getStatusLine().getStatusCode(), equalTo(404));
    }

    public void testInternalQueryReadsAnIndexTheUserCanRead() {
        int docCount = indexDocs();
        Client asUser1 = client().filterWithHeader(Map.of("Authorization", basicAuthHeaderValue(USER_1, PASSWORD)));
        var listener = new EsqlStreamInternalQueryActionIT.RecordingListener((header, stream) -> stream.request(Long.MAX_VALUE));

        EsqlStreamInternalQueryActionIT.execute(asUser1, "FROM " + SOURCE_INDEX, ExecutionMetadata.NEVER, listener)
            .actionGet(TEST_REQUEST_TIMEOUT);

        safeAwait(listener.ended);
        assertThat(listener.values, hasSize(docCount));
    }

    public void testInternalQueryIsUnauthorizedForAUserThatMayReadNoIndex() {
        indexDocs();
        Client asRunAsUser = client().filterWithHeader(Map.of("Authorization", basicAuthHeaderValue(RUN_AS_USER, PASSWORD)));
        var listener = new EsqlStreamInternalQueryActionIT.RecordingListener((header, stream) -> stream.request(Long.MAX_VALUE));

        expectThrows(
            ElasticsearchSecurityException.class,
            containsString("action [" + EsqlStreamInternalQueryAction.NAME + "] is unauthorized for user [" + RUN_AS_USER + "]"),
            () -> EsqlStreamInternalQueryActionIT.execute(asRunAsUser, "FROM " + SOURCE_INDEX, ExecutionMetadata.NEVER, listener)
                .actionGet(TEST_REQUEST_TIMEOUT)
        );
        assertThat(listener.values, empty());
        assertThat(listener.completed, nullValue());
        assertThat(listener.failure, nullValue());
    }

    public void testKeepAliveChangesTheStreamOfItsOwnerOnly() throws Exception {
        int docCount = indexDocs();
        String streamId = storeStream(Map.of("Authorization", basicAuthHeaderValue(USER_1, PASSWORD)));
        storedHeaders(streamId);
        long stored = storedExpiration(streamId);

        // a user with the same role is not the owner: not found, and not changed
        ResponseException notOwner = expectThrows(ResponseException.class, () -> getStream(USER_2, Map.of(), streamId, "2d"));
        assertThat(notOwner.getResponse().getStatusLine().getStatusCode(), equalTo(404));
        assertThat(storedExpiration(streamId), equalTo(stored));

        // a user that is not authorized for the action
        ResponseException unauthorized = expectThrows(ResponseException.class, () -> getStream(RUN_AS_USER, Map.of(), streamId, "2d"));
        assertThat(unauthorized.getResponse().getStatusLine().getStatusCode(), equalTo(403));
        assertThat(storedExpiration(streamId), equalTo(stored));

        // the owner, who has no privilege on the stream index: the update is made by the node, after it has checked the owner
        long start = System.currentTimeMillis();
        assertBusy(() -> assertReadsEveryRow(getStream(USER_1, Map.of(), streamId, "2d"), streamId, docCount));
        long extended = storedExpiration(streamId);
        assertThat(extended, greaterThan(start + TimeValue.timeValueDays(1).millis()));
        assertThat(extended, lessThanOrEqualTo(System.currentTimeMillis() + TimeValue.timeValueDays(2).millis()));

        // run-as is the owner too
        assertReadsEveryRow(
            getStream(RUN_AS_USER, Map.of(AuthenticationServiceField.RUN_AS_USER_HEADER, USER_1), streamId, "4d"),
            streamId,
            docCount
        );
        assertThat(storedExpiration(streamId), greaterThan(start + TimeValue.timeValueDays(3).millis()));
    }

    public void testGetOfAStreamStartedAsRunAs() throws Exception {
        int docCount = indexDocs();
        String streamId = storeStream(
            Map.of("Authorization", basicAuthHeaderValue(RUN_AS_USER, PASSWORD), AuthenticationServiceField.RUN_AS_USER_HEADER, USER_1)
        );
        storedHeaders(streamId);

        assertBusy(() -> assertReadsEveryRow(getStream(USER_1, streamId), streamId, docCount));

        ResponseException notOwner = expectThrows(ResponseException.class, () -> getStream(USER_2, streamId));
        assertThat(notOwner.getResponse().getStatusLine().getStatusCode(), equalTo(404));

        ResponseException unauthorized = expectThrows(ResponseException.class, () -> getStream(RUN_AS_USER, streamId));
        assertThat(unauthorized.getResponse().getStatusLine().getStatusCode(), equalTo(403));
    }

    /** A completed stream is authorized from its stored owner, even when the original POST used run-as. */
    public void testCancelCompletedStreamRequiresReadAndOwnershipOrCancelTask() throws Exception {
        int docCount = indexDocs();
        String id = storeStream(
            Map.of("Authorization", basicAuthHeaderValue(RUN_AS_USER, PASSWORD), AuthenticationServiceField.RUN_AS_USER_HEADER, USER_1)
        );
        storedHeaders(id);
        assertBusy(() -> assertNull(StreamQueryTestUtils.taskOfStream(internalCluster(), StreamId.decode(id))));
        long expiration = storedExpiration(id);

        assertCancelDenied(id);
        assertThat(cancelStream(USER_1, Map.of(), id), equalTo(ACKNOWLEDGED));
        assertThat(cancelStream(RUN_AS_USER, Map.of(AuthenticationServiceField.RUN_AS_USER_HEADER, USER_1), id), equalTo(ACKNOWLEDGED));
        assertThat(cancelStream(CANCEL_WITH_READ, Map.of(), id), equalTo(ACKNOWLEDGED));

        // The override is for cancellation only, even though the caller can read an unrelated index.
        assertThat(status(expectThrows(ResponseException.class, () -> getStream(CANCEL_WITH_READ, id))), equalTo(404));
        assertThat(storedExpiration(id), equalTo(expiration));
        assertBusy(() -> assertReadsEveryRow(getStream(USER_1, id), id, docCount));
    }

    /** The task is the only source of ownership while the writer's first bulk is pending. */
    public void testCancelBeforeFirstWriteChecksTheLiveOwner() throws Exception {
        assertAcked(prepareCreate(SOURCE_INDEX).setMapping("""
            {"runtime":{"pause_me":{"type":"long","script":{"source":"","lang":"pause"}}}}
            """));
        indexRandom(true, prepareIndex(SOURCE_INDEX).setSource("value", 1));
        assertCancelBeforeFirstWrite(RUN_AS_USER, Map.of(AuthenticationServiceField.RUN_AS_USER_HEADER, USER_1));
        assertCancelBeforeFirstWrite(CANCEL_WITH_READ, Map.of());
    }

    private void assertCancelBeforeFirstWrite(String user, Map<String, String> headers) throws Exception {
        Client nodeClient = internalCluster().getInstance(Client.class);
        CountDownLatch firstWrite = new CountDownLatch(1);
        SubscribableListener<Void> releaseWrites = new SubscribableListener<>();
        // Only the writer uses this client. Resume the pending bulk with its original ESQL origin, not the test's context.
        Client storeClient = new FilterClient(nodeClient) {
            @Override
            protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                ActionType<Response> action,
                Request request,
                ActionListener<Response> listener
            ) {
                releaseWrites.addListener(
                    listener.delegateFailureIgnoreResponseAndWrap(delegate -> super.doExecute(action, request, delegate)),
                    EsExecutors.DIRECT_EXECUTOR_SERVICE,
                    threadPool().getThreadContext()
                );
                firstWrite.countDown();
            }
        };
        scriptPermits.drainPermits();
        scriptWaits.drainPermits();
        try (var executor = Executors.newFixedThreadPool(2)) {
            PlainActionFuture<StreamId> started = new PlainActionFuture<>();
            var post = executor.submit(
                () -> StreamQueryTestUtils.executeStreamRequestOverRest(
                    nodeClient.filterWithHeader(Map.of("Authorization", basicAuthHeaderValue(USER_1, PASSWORD))),
                    storeClient,
                    internalCluster().getInstance(EscfBulkService.class),
                    internalCluster().getInstance(CircuitBreakerService.class).getBreaker(CircuitBreaker.REQUEST),
                    EsqlQueryRequest.syncEsqlQueryRequest("FROM " + SOURCE_INDEX + " | KEEP pause_me | LIMIT 1000"),
                    new StreamOptions(StreamOptions.Store.ALL, StreamOptions.NO_LIMIT, StreamOptions.NO_LIMIT),
                    header -> started.onResponse(header.streamId())
                )
            );
            try {
                StreamId stream = safeGet(started);
                safeAwait(firstWrite);
                safeAcquire(scriptWaits);
                var task = as(StreamQueryTestUtils.taskOfStream(internalCluster(), stream), EsqlStreamQueryRequestTask.class);
                String id = stream.encoded();
                assertCancelDenied(id);
                assertFalse(task.isCancelled());

                var cancel = executor.submit(() -> cancelStream(user, headers, id));
                assertBusy(() -> assertTrue(task.isCancelled()));
                scriptPermits.release();
                safeGet(post);
                assertBusy(() -> assertNull(StreamQueryTestUtils.taskOfStream(internalCluster(), stream)));
                assertFalse("the writer has not stored anything yet", cancel.isDone());
                releaseWrites.onResponse(null);
                assertThat(safeGet(cancel), equalTo(ACKNOWLEDGED));
                assertThat(checkStreamAccess(authenticate(USER_1), id).status(), equalTo(StreamMetadata.Status.CANCELED));
                assertThat(status(expectThrows(ResponseException.class, () -> getStream(CANCEL_WITH_READ, id))), equalTo(404));
            } finally {
                scriptPermits.release();
                releaseWrites.onResponse(null);
            }
        } finally {
            scriptPermits.drainPermits();
            scriptWaits.drainPermits();
        }
    }

    private static void assertCancelDenied(String id) {
        // Without read the action is forbidden. With read but no ownership or override the stream is hidden.
        for (var denial : Map.of(RUN_AS_USER, 403, CANCEL_ONLY, 403, USER_2, 404).entrySet()) {
            ResponseException denied = expectThrows(ResponseException.class, () -> cancelStream(denial.getKey(), Map.of(), id));
            assertThat(denial.getKey(), status(denied), equalTo(denial.getValue()));
        }
    }

    private static Map<String, Object> cancelStream(String user, Map<String, String> headers, String id) throws IOException {
        return performAs(user, headers, "POST", "/_query/stream/" + id + "/cancel", null);
    }

    public void testDeleteIsDeniedUntilItHasAnOwnerCheck() throws Exception {
        // the engine denies before any stream is looked up, so the id does not have to exist
        String streamId = StreamId.newStreamId(new TaskId(clusterService().localNode().getId(), randomNonNegativeLong())).encoded();
        for (String user : List.of(USER_1, USER_2, CANCEL_WITH_READ)) {
            Request delete = new Request("DELETE", "/_query/stream/" + streamId);
            delete.setOptions(RequestOptions.DEFAULT.toBuilder().addHeader("Authorization", basicAuthHeaderValue(user, PASSWORD)));
            ResponseException denied = expectThrows(ResponseException.class, () -> getRestClient().performRequest(delete));
            assertThat(denied.getResponse().getStatusLine().getStatusCode(), equalTo(403));
        }
    }

    public void testStoredStreamsCannotBeReadDirectly() throws Exception {
        int docCount = indexDocs();
        String streamId = storeStream(Map.of("Authorization", basicAuthHeaderValue(USER_1, PASSWORD)));
        storedHeaders(streamId);
        // The metadata is read with a realtime get, but the pages only show in a search after the refresh made with the final status.
        // The wildcard assertions below find nothing from this index when it is blocked, so they must not run before the pages are there.
        assertBusy(() -> assertReadsEveryRow(getStream(USER_1, streamId), streamId, docCount));

        Map<String, String> kibana = Map.of(Task.X_ELASTIC_PRODUCT_ORIGIN_HTTP_HEADER, "kibana");
        for (Map<String, String> headers : List.of(Map.<String, String>of(), kibana)) {
            // The superuser has every privilege, restricted indices included, so it is the net-new index that rejects the request.
            assertRejected(SUPERUSER, headers, 400, "GET", "/" + INDEX + "/_search", null);
            assertRejected(SUPERUSER, headers, 400, "GET", "/" + INDEX + "/_doc/" + streamId, null);
            assertRejected(SUPERUSER, headers, 400, "GET", "/" + INDEX + "/_count", null);
            assertRejected(SUPERUSER, headers, 400, "POST", "/_query", "{\"query\": \"FROM " + INDEX + "\"}");
            // A pattern does not match it: the stream is stored, yet no hit or row comes from its index. A system index is hidden, and
            // "*" and "_all" leave hidden indices out by default, so they are also searched with the hidden ones included, which is
            // what the net-new filtering has to stop.
            for (String pattern : List.of("*", "_all", ".esql-stream-*", ".esql-stream-results*")) {
                assertSearchSkipsStreamIndex(SUPERUSER, headers, "/" + pattern + "/_search?size=1000");
                assertSearchSkipsStreamIndex(SUPERUSER, headers, "/" + pattern + "/_search?size=1000&expand_wildcards=open,hidden");
            }
            // A pattern that only matches the stream index has no index to query: no rows, not an error.
            assertQuerySkipsStreamIndex(SUPERUSER, headers, ".esql-stream-*", true);
            assertQuerySkipsStreamIndex(SUPERUSER, headers, "*", false);
            assertQuerySkipsStreamIndex(USER_1, headers, ".esql-stream-*", true);
            // A role without allow_restricted_indices is refused by the privilege check, before the net-new check is reached.
            assertRejected(USER_1, headers, 403, "GET", "/" + INDEX + "/_search", null);
            assertRejected(USER_1, headers, 403, "GET", "/" + INDEX + "/_doc/" + streamId, null);
            // ES|QL leaves out the indices the user has no privilege on, so the name is an unknown index to it, not a 403.
            assertRejected(USER_1, headers, 400, "POST", "/_query", "{\"query\": \"FROM " + INDEX + "\"}");
        }
    }

    // helpers

    private static void assertRejected(String user, Map<String, String> headers, int status, String method, String path, String body)
        throws IOException {
        Request request = new Request(method, path);
        if (body != null) {
            request.setJsonEntity(body);
        }
        RequestOptions.Builder options = RequestOptions.DEFAULT.toBuilder()
            .addHeader("Authorization", basicAuthHeaderValue(user, PASSWORD));
        headers.forEach(options::addHeader);
        request.setOptions(options);
        ResponseException e = expectThrows(ResponseException.class, () -> getRestClient().performRequest(request));
        String message = user + " " + method + " " + path + " " + headers + ": " + e.getMessage();
        assertThat(message, e.getResponse().getStatusLine().getStatusCode(), equalTo(status));
        assertThat(message, EntityUtils.toString(e.getResponse().getEntity()), containsString(INDEX));
    }

    private static void assertSearchSkipsStreamIndex(String user, Map<String, String> headers, String path) throws IOException {
        Map<String, Object> response = performAs(user, headers, "GET", path, null);
        List<Map<String, Object>> hits = ObjectPath.evaluate(response, "hits.hits");
        assertThat(path + " " + headers + ": " + response, hits.stream().map(h -> (String) h.get("_index")).toList(), not(hasItem(INDEX)));
    }

    private static void assertQuerySkipsStreamIndex(
        String user,
        Map<String, String> headers,
        String pattern,
        boolean patternMatchesOnlyStreamIndex
    ) throws IOException {
        Map<String, Object> response = performAs(
            user,
            headers,
            "POST",
            "/_query",
            "{\"query\": \"FROM " + pattern + " METADATA _index | KEEP _index | LIMIT 1000\"}"
        );
        List<List<Object>> values = ObjectPath.evaluate(response, "values");
        String message = user + " " + pattern + " " + headers + ": " + response;
        assertThat(message, values.stream().map(row -> row.get(0)).toList(), not(hasItem(INDEX)));
        assertThat(message, values.isEmpty(), equalTo(patternMatchesOnlyStreamIndex));
    }

    private static Map<String, Object> performAs(String user, Map<String, String> headers, String method, String path, String body)
        throws IOException {
        Request request = new Request(method, path);
        if (body != null) {
            request.setJsonEntity(body);
        }
        RequestOptions.Builder options = RequestOptions.DEFAULT.toBuilder()
            .addHeader("Authorization", basicAuthHeaderValue(user, PASSWORD));
        headers.forEach(options::addHeader);
        request.setOptions(options);
        Response response = getRestClient().performRequest(request);
        assertThat(response.getStatusLine().getStatusCode(), equalTo(200));
        return XContentHelper.convertToMap(JsonXContent.jsonXContent, EntityUtils.toString(response.getEntity()), false);
    }

    /** The authentication the security plugin gives a request with the credentials of this user. */
    private static Authentication authenticate(String user) {
        return client().filterWithHeader(Map.of("Authorization", basicAuthHeaderValue(user, PASSWORD)))
            .execute(AuthenticateAction.INSTANCE, AuthenticateRequest.INSTANCE)
            .actionGet()
            .authentication();
    }

    /** The security headers stored with a stream that this user starts. */
    private Map<String, String> storedSecurityHeaders(String user) throws Exception {
        Map<String, String> headers = new HashMap<>();
        storedHeaders(storeStream(Map.of("Authorization", basicAuthHeaderValue(user, PASSWORD)))).forEach(
            (name, value) -> headers.put(name, (String) value)
        );
        return headers;
    }

    /**
     * Whether a request with this authentication, or without one, may access a stream that was stored with these headers,
     * according to the ownership check of async.
     */
    private static boolean hasAccess(@Nullable Authentication current, Map<String, String> storedHeaders) throws IOException {
        ThreadContext threadContext = new ThreadContext(Settings.EMPTY);
        if (current != null) {
            current.writeToContext(threadContext);
        }
        AsyncSearchSecurity security = new AsyncSearchSecurity(
            INDEX,
            new SecurityContext(Settings.EMPTY, threadContext),
            internalCluster().getInstance(Client.class),
            ESQL_ORIGIN
        );
        return security.currentUserHasAccessToTaskWithHeaders(storedHeaders);
    }

    private int indexDocs() {
        assertAcked(prepareCreate(SOURCE_INDEX).setMapping("value", "type=integer"));
        int docCount = between(10, 50);
        List<IndexRequestBuilder> docs = new ArrayList<>(docCount);
        for (int i = 0; i < docCount; i++) {
            docs.add(client().prepareIndex(SOURCE_INDEX).setSource(Map.of("value", i)));
        }
        indexRandom(true, docs);
        return docCount;
    }

    private static void assertReadsEveryRow(Response response, String streamId, int docCount) throws IOException {
        assertThat(response.getStatusLine().getStatusCode(), equalTo(200));
        List<String> lines = EntityUtils.toString(response.getEntity(), StandardCharsets.UTF_8).lines().toList();
        Map<String, Object> first = XContentHelper.convertToMap(JsonXContent.jsonXContent, lines.getFirst(), false);
        Map<String, Object> last = XContentHelper.convertToMap(JsonXContent.jsonXContent, lines.getLast(), false);
        assertThat(first.get(STREAM_ID_FIELD), equalTo(streamId));
        assertThat("every line between the first and the last is a row", lines.size() - 2, equalTo(docCount));
        assertThat(last.get("complete"), equalTo(true));
    }

    private static Response getStream(String user, String streamId) throws IOException {
        return getStream(user, Map.of(), streamId);
    }

    private static Response getStream(String user, Map<String, String> extraHeaders, String streamId) throws IOException {
        return getStream(user, extraHeaders, streamId, null);
    }

    private static Response getStream(String user, Map<String, String> extraHeaders, String streamId, @Nullable String keepAlive)
        throws IOException {
        Request request = new Request("GET", "/_query/stream/" + streamId);
        if (keepAlive != null) {
            request.addParameter("keep_alive", keepAlive);
        }
        RequestOptions.Builder options = RequestOptions.DEFAULT.toBuilder()
            .addHeader("Authorization", basicAuthHeaderValue(user, PASSWORD));
        extraHeaders.forEach(options::addHeader);
        request.setOptions(options);
        return getRestClient().performRequest(request);
    }

    private static long storedExpiration(String streamId) {
        Client storeClient = new OriginSettingClient(internalCluster().getInstance(Client.class), ESQL_ORIGIN);
        var metadata = storeClient.prepareGet(INDEX, streamId).setRouting(streamId).get();
        assertTrue("the metadata document of [" + streamId + "] must exist", metadata.isExists());
        return ((Number) metadata.getSourceAsMap().get(STREAM_EXPIRATION_TIME_FIELD)).longValue();
    }

    /**
     * Runs a stream query as the user of these request headers, storing every page, the way the REST handler of the stream POST
     * does: the query runs with the client of the request, and the stream is stored with the client of the node.
     *
     * @return the id of the stored stream
     */
    private String storeStream(Map<String, String> requestHeaders) throws IOException {
        return storeStream(requestHeaders, started -> {});
    }

    /**
     * @param onStreamStarted called with the stream when the query starts it, while the query still runs
     */
    private String storeStream(Map<String, String> requestHeaders, Consumer<StreamHeader> onStreamStarted) throws IOException {
        Client nodeClient = internalCluster().getInstance(Client.class);
        List<String> lines = StreamQueryTestUtils.executeStreamRequestOverRest(
            nodeClient.filterWithHeader(requestHeaders),
            nodeClient,
            internalCluster().getInstance(EscfBulkService.class),
            internalCluster().getInstance(CircuitBreakerService.class).getBreaker(CircuitBreaker.REQUEST),
            EsqlQueryRequest.syncEsqlQueryRequest("FROM " + SOURCE_INDEX + " | LIMIT 1000"),
            new StreamOptions(StreamOptions.Store.ALL, StreamOptions.NO_LIMIT, StreamOptions.NO_LIMIT),
            onStreamStarted
        );
        Map<String, Object> columnsLine = XContentHelper.convertToMap(JsonXContent.jsonXContent, lines.getFirst(), false);
        assertThat("the first line must carry the stream id: " + lines.getFirst(), columnsLine, hasKey(STREAM_ID_FIELD));
        return (String) columnsLine.get(STREAM_ID_FIELD);
    }

    private Authentication storedOwner(String streamId, Set<String> expectedHeaders) throws Exception {
        Map<String, Object> headers = storedHeaders(streamId);
        // The request also had its credentials in the Authorization header. Nothing but the security headers is stored.
        assertThat(headers.keySet(), equalTo(expectedHeaders));
        return AuthenticationContextSerializer.decode((String) headers.get(AuthenticationField.AUTHENTICATION_KEY));
    }

    private Map<String, Object> storedHeaders(String streamId) throws Exception {
        Client storeClient = new OriginSettingClient(internalCluster().getInstance(Client.class), ESQL_ORIGIN);
        Map<String, Object> source = StreamQueryTestUtils.awaitMetadataStatus(storeClient, streamId, StreamMetadata.Status.COMPLETE);
        return XContentHelper.convertToMap(JsonXContent.jsonXContent, (String) source.get(STREAM_HEADERS), false);
    }

    private static StreamMetadata checkStreamAccess(@Nullable Authentication current, String streamId) throws IOException {
        Client nodeClient = internalCluster().getInstance(Client.class);
        ThreadContext threadContext = nodeClient.threadPool().getThreadContext();
        StreamSearchSecurity security = new StreamSearchSecurity(new SecurityContext(Settings.EMPTY, threadContext), nodeClient);
        SystemIndexStreamReader reader = new SystemIndexStreamReader(new OriginSettingClient(nodeClient, ESQL_ORIGIN));
        PlainActionFuture<StreamMetadata> future = new PlainActionFuture<>();
        reader.getStreamMetadata(streamId, future);
        StreamMetadata metadata = future.actionGet(TimeValue.timeValueSeconds(30));
        try (ThreadContext.StoredContext ignored = threadContext.stashContext()) {
            if (current != null) {
                current.writeToContext(threadContext);
            }
            return security.getStreamAndCheckAuthentication(streamId, metadata, System.currentTimeMillis());
        }
    }
}
