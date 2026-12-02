/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.streaming;

import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.ResourceNotFoundException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.core.security.SecurityContext;
import org.elasticsearch.xpack.core.security.authc.Authentication;
import org.elasticsearch.xpack.core.security.user.User;

import java.io.IOException;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.sameInstance;

/**
 * The counterpart of {@code AsyncSearchSecurityTests}: the same cases against the stored headers of a stream.
 * <p>
 * Who may read a stream (its owner, and not another user or a request that is not authenticated) and that an unknown stream is not
 * found are tested with real users in {@code EsqlStreamSecurityIT}. What is here is what that test cannot reach.
 */
public class StreamSearchSecurityTests extends ESTestCase {

    private final ThreadContext threadContext = new ThreadContext(Settings.EMPTY);
    private final StreamSearchSecurity security = new StreamSearchSecurity(new SecurityContext(Settings.EMPTY, threadContext));

    private static Authentication realmAuthentication(String user, String realm) {
        return realmAuthentication(user, realm, "file");
    }

    private static Authentication realmAuthentication(String user, String realm, String realmType) {
        return Authentication.newRealmAuthentication(new User(user, "role"), new Authentication.RealmRef(realm, realmType, "node"));
    }

    private static Map<String, String> headers(Authentication authentication) throws IOException {
        ThreadContext context = new ThreadContext(Settings.EMPTY);
        authentication.writeToContext(context);
        return context.getHeaders();
    }

    /** A stream with no stored headers was created with security off: every caller may read it, authenticated or not. */
    public void testStoredHeadersEmptyMeansSecurityWasOff() throws IOException {
        // nothing was written to the thread context yet: the current request is not authenticated
        assertThat(security.currentUserHasAccessToStreamWithHeaders(Map.of()), is(true));
        realmAuthentication("test", "realm").writeToContext(threadContext);
        assertThat(security.currentUserHasAccessToStreamWithHeaders(Map.of()), is(true));
    }

    public void testSameNameInAnotherRealmTypeHasNoAccess() throws IOException {
        Authentication original = realmAuthentication("test", "realm", "file");
        realmAuthentication("test", "realm", "ldap").writeToContext(threadContext);
        assertThat(security.currentUserHasAccessToStreamWithHeaders(headers(original)), is(false));
    }

    public void testRunAs() throws IOException {
        User authenticatingUser = new User("authenticated", "runas");
        User effectiveUser = new User("test", "role");
        Authentication.RealmRef realm = new Authentication.RealmRef("realm", "file", "node");
        Authentication runAs = Authentication.newRealmAuthentication(authenticatingUser, realm).runAs(effectiveUser, realm);
        // the stream was created while running as "test"
        Map<String, String> storedHeaders = headers(runAs);

        // "test" reading directly may read what was created while running as "test"
        realmAuthentication("test", "realm").writeToContext(threadContext);
        assertThat(security.currentUserHasAccessToStreamWithHeaders(storedHeaders), is(true));

        // the authenticating user alone may not
        ThreadContext other = new ThreadContext(Settings.EMPTY);
        Authentication.newRealmAuthentication(authenticatingUser, realm).writeToContext(other);
        StreamSearchSecurity asAuthenticatingUser = new StreamSearchSecurity(new SecurityContext(Settings.EMPTY, other));
        assertThat(asAuthenticatingUser.currentUserHasAccessToStreamWithHeaders(storedHeaders), is(false));
    }

    public void testStreamWithoutExpirationDoesNotExpire() throws IOException {
        realmAuthentication("test", "realm").writeToContext(threadContext);
        StreamMetadata metadata = new StreamMetadata(
            "id",
            StreamIdTests.randomStreamId().taskId(),
            null,
            ZoneOffset.UTC,
            List.of(),
            headers(realmAuthentication("test", "realm")),
            List.of(),
            StreamMetadata.Status.RUNNING,
            null
        );
        assertThat(security.getStreamAndCheckAuthentication("id", metadata, Long.MAX_VALUE), sameInstance(metadata));
    }

    // ---- findStream: the same checks, reading the metadata from a storage ----

    /** A real in-memory store that holds a stream created with the given headers and expiration. */
    private InMemoryStreamStore storeWith(String id, Map<String, String> headers, long expirationMillis) {
        InMemoryStreamStore store = new InMemoryStreamStore();
        safeAwait(
            (ActionListener<Void> l) -> store.create(
                id,
                StreamIdTests.randomStreamId().taskId(),
                headers,
                List.of(),
                expirationMillis,
                ZoneOffset.UTC,
                l
            )
        );
        return store;
    }

    private Exception findFailure(StreamStorage storage, String id, long now) {
        return safeAwaitFailure(StreamMetadata.class, l -> security.findStream(storage, id, now, l));
    }

    /** An expired stream is not found, with the bare id as for a stream that does not exist, although it belongs to the caller. */
    public void testFindStreamDoesNotFindAnExpiredStream() throws IOException {
        Map<String, String> ownedByTest = headers(realmAuthentication("test", "realm"));
        realmAuthentication("test", "realm").writeToContext(threadContext);
        long now = System.currentTimeMillis();
        InMemoryStreamStore store = storeWith("expired", ownedByTest, now - 1);

        Exception expired = findFailure(store, "expired", now);

        assertThat(expired, instanceOf(ResourceNotFoundException.class));
        assertThat(expired.getMessage(), equalTo("expired"));
    }

    public void testFindStreamHidesTheNotFoundOfTheStorage() {
        long now = System.currentTimeMillis();
        StreamStorage failing = new DelegatingStreamStorage(new InMemoryStreamStore()) {
            @Override
            public void getMetadata(String streamId, ActionListener<StreamMetadata> listener) {
                listener.onFailure(new ResourceNotFoundException("stream [{}] is not in index [.esql-stream-results]", streamId));
            }
        };

        Exception e = findFailure(failing, "id", now);

        assertThat("the storage must not tell more than the bare id", e.getMessage(), equalTo("id"));
        assertThat(e, instanceOf(ResourceNotFoundException.class));
    }

    public void testFindStreamPassesOtherFailuresOn() {
        long now = System.currentTimeMillis();
        ElasticsearchException failure = new ElasticsearchException("the storage is broken");
        StreamStorage failing = new DelegatingStreamStorage(new InMemoryStreamStore()) {
            @Override
            public void getMetadata(String streamId, ActionListener<StreamMetadata> listener) {
                listener.onFailure(failure);
            }
        };

        assertThat(findFailure(failing, "id", now), sameInstance(failure));
    }
}
