/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.streaming;

import org.elasticsearch.ResourceNotFoundException;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.core.security.SecurityContext;
import org.elasticsearch.xpack.core.security.authc.Authentication;
import org.elasticsearch.xpack.core.security.user.User;

import java.io.IOException;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.sameInstance;

/**
 * The counterpart of {@code AsyncSearchSecurityTests}: the same cases against the stored headers of a stream.
 * <p>
 * Who may read a stream is checked against the stored headers of its creator; the cases here are the ones that need a hand-made
 * authentication, such as run-as and realm types.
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
        StreamMetadata metadata = metadata(null, headers(realmAuthentication("test", "realm")));
        assertThat(security.getStreamAndCheckAuthentication(metadata.streamId(), metadata, Long.MAX_VALUE), sameInstance(metadata));
    }

    /** Metadata of a stream with an id built the way production builds it. */
    private static StreamMetadata metadata(Instant expiration, Map<String, String> headers) {
        StreamId streamId = StreamIdTests.randomStreamId();
        return new StreamMetadata(
            streamId.encoded(),
            streamId.taskId(),
            expiration,
            ZoneOffset.UTC,
            List.of(),
            headers,
            List.of(),
            StreamMetadata.Status.RUNNING,
            null
        );
    }

    public void testExpiredStreamIsNotFound() throws IOException {
        realmAuthentication("test", "realm").writeToContext(threadContext);
        StreamMetadata expired = metadata(Instant.ofEpochMilli(1000), headers(realmAuthentication("test", "realm")));
        String id = expired.streamId();
        expectThrows(ResourceNotFoundException.class, equalTo(id), () -> security.getStreamAndCheckAuthentication(id, expired, 1001));
        // the same stream is found until it expires
        assertThat(security.getStreamAndCheckAuthentication(id, expired, 1000), sameInstance(expired));
    }

    /** An unknown stream, a stream of another user and a caller that is not authenticated look the same. */
    public void testUnknownAndNotOwnedStreamsLookTheSame() throws IOException {
        Map<String, String> ownerHeaders = headers(realmAuthentication("owner", "realm"));
        StreamMetadata owned = metadata(null, ownerHeaders);
        String id = owned.streamId();
        realmAuthentication("other", "realm").writeToContext(threadContext);
        expectThrows(ResourceNotFoundException.class, equalTo(id), () -> security.getStreamAndCheckAuthentication(id, null, 0));
        expectThrows(ResourceNotFoundException.class, equalTo(id), () -> security.getStreamAndCheckAuthentication(id, owned, 0));

        StreamSearchSecurity anonymous = new StreamSearchSecurity(new SecurityContext(Settings.EMPTY, new ThreadContext(Settings.EMPTY)));
        expectThrows(ResourceNotFoundException.class, equalTo(id), () -> anonymous.getStreamAndCheckAuthentication(id, owned, 0));
    }
}
