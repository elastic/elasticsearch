/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.transport;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.bytes.ReleasableBytesReference;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.io.stream.MockBytesRefRecycler;
import org.elasticsearch.common.io.stream.RecyclerBytesStreamOutput;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.TransportVersionUtils;
import org.elasticsearch.transport.InboundDecoder.ChannelType;
import org.junit.After;
import org.junit.Before;

import java.io.IOException;
import java.io.StreamCorruptedException;
import java.util.ArrayList;

import static org.elasticsearch.common.bytes.ReleasableBytesReferenceStreamInputTests.wrapAsReleasable;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.hasItems;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.not;

public class InboundDecoderTests extends ESTestCase {

    private static final String LEADING_REQUEST_HEADER = "test-credentials";

    private ThreadContext threadContext;
    private MockBytesRefRecycler recycler;

    @Before
    public void createServices() {
        threadContext = new ThreadContext(Settings.EMPTY);
        recycler = new MockBytesRefRecycler();
    }

    @After
    public void closeServices() {
        Releasables.closeExpectNoException(recycler);
    }

    public void testDecode() throws IOException {
        boolean isRequest = randomBoolean();
        String action = "test-request";
        long requestId = randomNonNegativeLong();
        final String headerKey = randomAlphaOfLength(10);
        final String headerValue = randomAlphaOfLength(20);
        if (isRequest) {
            threadContext.putHeader(headerKey, headerValue);
        } else {
            threadContext.addResponseHeader(headerKey, headerValue);
        }

        try (RecyclerBytesStreamOutput os = new RecyclerBytesStreamOutput(recycler)) {
            final BytesReference totalBytes = OutboundHandler.serialize(
                isRequest ? OutboundHandler.MessageDirection.REQUEST : OutboundHandler.MessageDirection.RESPONSE,
                action,
                requestId,
                false,
                TransportVersion.current(),
                null,
                isRequest ? new TestRequest(randomAlphaOfLength(100)) : new TestResponse(randomAlphaOfLength(100)),
                threadContext,
                os,
                recycler
            );
            int totalHeaderSize = TcpHeader.HEADER_SIZE + totalBytes.getInt(TcpHeader.VARIABLE_HEADER_SIZE_POSITION);
            final BytesReference messageBytes = totalBytes.slice(totalHeaderSize, totalBytes.length() - totalHeaderSize);

            InboundDecoder decoder = new InboundDecoder(recycler);
            final ArrayList<Object> fragments = new ArrayList<>();
            final ReleasableBytesReference releasable1 = wrapAsReleasable(totalBytes);
            int bytesConsumed = decoder.decode(releasable1, fragments::add);
            assertEquals(totalHeaderSize, bytesConsumed);
            assertTrue(releasable1.hasReferences());

            final Header header = (Header) fragments.get(0);
            assertEquals(requestId, header.getRequestId());
            assertEquals(TransportVersion.current(), header.getVersion());
            assertFalse(header.isCompressed());
            assertFalse(header.isHandshake());
            if (isRequest) {
                assertEquals(action, header.getActionName());
                assertTrue(header.isRequest());
                assertEquals(header.getHeaders().v1().get(headerKey), headerValue);
            } else {
                assertTrue(header.isResponse());
                assertThat(header.getHeaders().v2().get(headerKey), hasItems(headerValue));
            }
            assertFalse(header.needsToReadVariableHeader());
            fragments.clear();

            final BytesReference bytes2 = totalBytes.slice(bytesConsumed, totalBytes.length() - bytesConsumed);
            final ReleasableBytesReference releasable2 = wrapAsReleasable(bytes2);
            int bytesConsumed2 = decoder.decode(releasable2, fragments::add);
            assertEquals(totalBytes.length() - totalHeaderSize, bytesConsumed2);

            final Object content = fragments.get(0);
            final Object endMarker = fragments.get(1);

            assertEquals(messageBytes, content);
            // Ref count is incremented since the bytes are forwarded as a fragment
            assertTrue(releasable2.hasReferences());
            assertTrue(releasable2.decRef());
            assertEquals(InboundDecoder.END_CONTENT, endMarker);
        }

    }

    public void testDecodeHandshakeV8Compatibility() throws IOException {
        doHandshakeCompatibilityTest(TransportHandshaker.V8_HANDSHAKE_VERSION, null);
        doHandshakeCompatibilityTest(TransportHandshaker.V8_HANDSHAKE_VERSION, Compression.Scheme.DEFLATE);
    }

    public void testDecodeHandshakeV9Compatibility() throws IOException {
        doHandshakeCompatibilityTest(TransportHandshaker.V9_HANDSHAKE_VERSION, null);
        doHandshakeCompatibilityTest(TransportHandshaker.V9_HANDSHAKE_VERSION, Compression.Scheme.DEFLATE);
    }

    private void doHandshakeCompatibilityTest(TransportVersion transportVersion, Compression.Scheme compressionScheme) throws IOException {
        String action = "test-request";
        long requestId = randomNonNegativeLong();
        final String headerKey = randomAlphaOfLength(10);
        final String headerValue = randomAlphaOfLength(20);
        threadContext.putHeader(headerKey, headerValue);

        try (RecyclerBytesStreamOutput os = new RecyclerBytesStreamOutput(recycler)) {
            final BytesReference bytes = OutboundHandler.serialize(
                OutboundHandler.MessageDirection.REQUEST,
                action,
                requestId,
                true,
                transportVersion,
                compressionScheme,
                new TestRequest(randomAlphaOfLength(100)),
                threadContext,
                os,
                recycler
            );

            InboundDecoder decoder = new InboundDecoder(recycler);
            final ArrayList<Object> fragments = new ArrayList<>();
            final ReleasableBytesReference releasable1 = wrapAsReleasable(bytes);
            int bytesConsumed = decoder.decode(releasable1, fragments::add);
            assertThat(bytesConsumed, greaterThan(TcpHeader.HEADER_SIZE));
            assertTrue(releasable1.hasReferences());

            final Header header = (Header) fragments.get(0);
            assertEquals(requestId, header.getRequestId());
            assertEquals(transportVersion, header.getVersion());
            assertEquals(compressionScheme == Compression.Scheme.DEFLATE, header.isCompressed());
            assertTrue(header.isHandshake());
            assertTrue(header.isRequest());
            assertFalse(header.needsToReadVariableHeader());
            assertEquals(headerValue, header.getRequestHeaders().get(headerKey));
            fragments.clear();
        }
    }

    public void testClientChannelTypeFailsDecodingRequests() throws Exception {
        String action = "test-request";
        long requestId = randomNonNegativeLong();
        if (randomBoolean()) {
            final String headerKey = randomAlphaOfLength(10);
            final String headerValue = randomAlphaOfLength(20);
            if (randomBoolean()) {
                threadContext.putHeader(headerKey, headerValue);
            } else {
                threadContext.addResponseHeader(headerKey, headerValue);
            }
        }
        // a request
        final var isHandshake = randomBoolean();
        final var version = isHandshake
            ? randomFrom(TransportHandshaker.ALLOWED_HANDSHAKE_VERSIONS)
            : TransportVersionUtils.randomCompatibleVersion();
        logger.info("--> version = {}", version);

        try (RecyclerBytesStreamOutput os = new RecyclerBytesStreamOutput(recycler)) {
            final BytesReference bytes = OutboundHandler.serialize(
                OutboundHandler.MessageDirection.REQUEST,
                action,
                requestId,
                isHandshake,
                version,
                randomFrom(Compression.Scheme.DEFLATE, Compression.Scheme.LZ4, null),
                new TestRequest(randomAlphaOfLength(100)),
                threadContext,
                os,
                recycler
            );
            try (InboundDecoder clientDecoder = new InboundDecoder(recycler, ChannelType.CLIENT)) {
                IllegalArgumentException e = expectThrows(
                    IllegalArgumentException.class,
                    () -> clientDecoder.decode(wrapAsReleasable(bytes), ignored -> {})
                );
                assertThat(e.getMessage(), containsString("client channels do not accept inbound requests, only responses"));
            }
            // the same message will be decoded by a server or mixed decoder
            try (InboundDecoder decoder = new InboundDecoder(recycler, randomFrom(ChannelType.SERVER, ChannelType.MIX))) {
                final ArrayList<Object> fragments = new ArrayList<>();
                int bytesConsumed = decoder.decode(wrapAsReleasable(bytes), fragments::add);
                int totalHeaderSize = TcpHeader.HEADER_SIZE + bytes.getInt(TcpHeader.VARIABLE_HEADER_SIZE_POSITION);
                assertEquals(totalHeaderSize, bytesConsumed);
                final Header header = (Header) fragments.get(0);
                assertEquals(requestId, header.getRequestId());
            }
        }
    }

    public void testServerChannelTypeFailsDecodingResponses() throws Exception {
        long requestId = randomNonNegativeLong();
        if (randomBoolean()) {
            final String headerKey = randomAlphaOfLength(10);
            final String headerValue = randomAlphaOfLength(20);
            if (randomBoolean()) {
                threadContext.putHeader(headerKey, headerValue);
            } else {
                threadContext.addResponseHeader(headerKey, headerValue);
            }
        }
        // a response
        final var isHandshake = randomBoolean();
        final var version = isHandshake
            ? randomFrom(TransportHandshaker.ALLOWED_HANDSHAKE_VERSIONS)
            : TransportVersionUtils.randomCompatibleVersion();

        try (RecyclerBytesStreamOutput os = new RecyclerBytesStreamOutput(recycler)) {
            final BytesReference bytes = OutboundHandler.serialize(
                OutboundHandler.MessageDirection.RESPONSE,
                "test:action",
                requestId,
                isHandshake,
                version,
                randomFrom(Compression.Scheme.DEFLATE, Compression.Scheme.LZ4, null),
                new TestRequest(randomAlphaOfLength(100)),
                threadContext,
                os,
                recycler
            );
            try (InboundDecoder decoder = new InboundDecoder(recycler, ChannelType.SERVER)) {
                final ReleasableBytesReference releasable1 = wrapAsReleasable(bytes);
                IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> decoder.decode(releasable1, ignored -> {}));
                assertThat(e.getMessage(), containsString("server channels do not accept inbound responses, only requests"));
            }
            // the same message will be decoded by a client or mixed decoder
            try (InboundDecoder decoder = new InboundDecoder(recycler, randomFrom(ChannelType.CLIENT, ChannelType.MIX))) {
                final ArrayList<Object> fragments = new ArrayList<>();
                int bytesConsumed = decoder.decode(wrapAsReleasable(bytes), fragments::add);
                int totalHeaderSize = TcpHeader.HEADER_SIZE + bytes.getInt(TcpHeader.VARIABLE_HEADER_SIZE_POSITION);
                assertEquals(totalHeaderSize, bytesConsumed);
                final Header header = (Header) fragments.get(0);
                assertEquals(requestId, header.getRequestId());
            }
        }
    }

    public void testCompressedDecode() throws IOException {
        boolean isRequest = randomBoolean();
        String action = "test-request";
        long requestId = randomNonNegativeLong();
        final String headerKey = randomAlphaOfLength(10);
        final String headerValue = randomAlphaOfLength(20);
        if (isRequest) {
            threadContext.putHeader(headerKey, headerValue);
        } else {
            threadContext.addResponseHeader(headerKey, headerValue);
        }
        Compression.Scheme scheme = randomFrom(Compression.Scheme.DEFLATE, Compression.Scheme.LZ4);

        try (RecyclerBytesStreamOutput os = new RecyclerBytesStreamOutput(recycler)) {
            final Writeable transportMessage = isRequest
                ? new TestRequest(randomAlphaOfLength(100))
                : new TestResponse(randomAlphaOfLength(100));
            final BytesReference totalBytes = OutboundHandler.serialize(
                isRequest ? OutboundHandler.MessageDirection.REQUEST : OutboundHandler.MessageDirection.RESPONSE,
                action,
                requestId,
                false,
                TransportVersion.current(),
                scheme,
                transportMessage,
                threadContext,
                os,
                recycler
            );
            final BytesStreamOutput out = new BytesStreamOutput();
            transportMessage.writeTo(out);
            final BytesReference uncompressedBytes = out.bytes();
            int totalHeaderSize = TcpHeader.HEADER_SIZE + totalBytes.getInt(TcpHeader.VARIABLE_HEADER_SIZE_POSITION);

            InboundDecoder decoder = new InboundDecoder(recycler);
            final ArrayList<Object> fragments = new ArrayList<>();
            final ReleasableBytesReference releasable1 = wrapAsReleasable(totalBytes);
            int bytesConsumed = decoder.decode(releasable1, fragments::add);
            assertEquals(totalHeaderSize, bytesConsumed);
            assertTrue(releasable1.hasReferences());

            final Header header = (Header) fragments.get(0);
            assertEquals(requestId, header.getRequestId());
            assertEquals(TransportVersion.current(), header.getVersion());
            assertTrue(header.isCompressed());
            assertFalse(header.isHandshake());
            if (isRequest) {
                assertEquals(action, header.getActionName());
                assertTrue(header.isRequest());
                assertEquals(header.getHeaders().v1().get(headerKey), headerValue);
            } else {
                assertTrue(header.isResponse());
                assertThat(header.getHeaders().v2().get(headerKey), hasItems(headerValue));
            }
            assertFalse(header.needsToReadVariableHeader());
            fragments.clear();

            final BytesReference bytes2 = totalBytes.slice(bytesConsumed, totalBytes.length() - bytesConsumed);
            final ReleasableBytesReference releasable2 = wrapAsReleasable(bytes2);
            int bytesConsumed2 = decoder.decode(releasable2, e -> {
                fragments.add(e);
                if (e instanceof ReleasableBytesReference reference) {
                    reference.retain();
                }
            });
            assertEquals(totalBytes.length() - totalHeaderSize, bytesConsumed2);

            final Object compressionScheme = fragments.get(0);
            final Object content = fragments.get(1);
            final Object endMarker = fragments.get(2);

            assertEquals(scheme, compressionScheme);
            assertEquals(uncompressedBytes, content);
            assertThat(content, instanceOf(ReleasableBytesReference.class));
            ((ReleasableBytesReference) content).close();
            // Ref count is not incremented since the bytes are immediately consumed on decompression
            assertTrue(releasable2.hasReferences());
            assertEquals(InboundDecoder.END_CONTENT, endMarker);
        }

    }

    public void testVersionIncompatibilityDecodeException() throws IOException {
        String action = "test-request";
        long requestId = randomNonNegativeLong();
        TransportVersion incompatibleVersion = TransportVersionUtils.getPreviousVersion(TransportVersion.minimumCompatible(), true);
        final ReleasableBytesReference releasable1;
        try (RecyclerBytesStreamOutput os = new RecyclerBytesStreamOutput(recycler)) {
            final BytesReference bytes = OutboundHandler.serialize(
                OutboundHandler.MessageDirection.REQUEST,
                action,
                requestId,
                false,
                incompatibleVersion,
                Compression.Scheme.DEFLATE,
                new TestRequest(randomAlphaOfLength(100)),
                threadContext,
                os,
                recycler
            );

            InboundDecoder decoder = new InboundDecoder(recycler);
            final ArrayList<Object> fragments = new ArrayList<>();
            try (ReleasableBytesReference r = wrapAsReleasable(bytes)) {
                releasable1 = r;
                expectThrows(IllegalStateException.class, () -> decoder.decode(releasable1, fragments::add));
            }
        }
        // No bytes are retained
        assertFalse(releasable1.hasReferences());
    }

    public void testCheckVersionCompatibility() {
        try {
            InboundDecoder.checkVersionCompatibility(TransportVersionUtils.randomCompatibleVersion());
        } catch (IllegalStateException e) {
            throw new AssertionError(e);
        }

        TransportVersion invalid = TransportVersionUtils.getPreviousVersion(TransportVersion.minimumCompatible(), true);
        try {
            InboundDecoder.checkVersionCompatibility(invalid);
            fail();
        } catch (IllegalStateException expected) {
            assertEquals(
                "Received message from unsupported version: ["
                    + invalid.toReleaseVersion()
                    + "] minimal compatible version is: ["
                    + TransportVersion.minimumCompatible().toReleaseVersion()
                    + "]",
                expected.getMessage()
            );
        }
    }

    public void testOversizedHeaderWaitsForLeadingCredentialsToBeAuthorized() throws IOException {
        final String credentials = "ApiKey " + randomAlphaOfLength(40);
        threadContext.putHeader(LEADING_REQUEST_HEADER, credentials);
        threadContext.putHeader("_large", randomAlphaOfLength(4096));
        try (RecyclerBytesStreamOutput os = new RecyclerBytesStreamOutput(recycler)) {
            final BytesReference bytes = serializeRequest(os);
            final int totalHeaderSize = TcpHeader.HEADER_SIZE + bytes.getInt(TcpHeader.VARIABLE_HEADER_SIZE_POSITION);
            try (InboundDecoder decoder = oversizedHeaderDecoder(ByteSizeValue.ofKb(1), ByteSizeValue.ofKb(8))) {
                final ArrayList<Object> fragments = new ArrayList<>();
                try (ReleasableBytesReference releasable = wrapAsReleasable(bytes)) {
                    assertEquals(0, decoder.decode(releasable, fragments::add));
                    assertThat(fragments, contains(new InboundDecoder.OversizedHeaderAuthorizationRequired(credentials)));

                    fragments.clear();
                    assertEquals(0, decoder.decode(releasable, fragments::add));
                    assertThat(fragments, empty());

                    decoder.authorizeOversizedHeader();
                    assertEquals(totalHeaderSize, decoder.decode(releasable, fragments::add));
                    final Header header = (Header) fragments.get(0);
                    assertEquals(credentials, header.getRequestHeaders().get(LEADING_REQUEST_HEADER));
                    assertEquals("test-request", header.getActionName());
                }
            }
        }
    }

    public void testOversizedHeaderCredentialsCanArriveInPieces() throws IOException {
        final String credentials = "ApiKey " + randomAlphaOfLength(40);
        threadContext.putHeader(LEADING_REQUEST_HEADER, credentials);
        threadContext.putHeader("_large", randomAlphaOfLength(4096));
        try (RecyclerBytesStreamOutput os = new RecyclerBytesStreamOutput(recycler)) {
            final BytesReference bytes = serializeRequest(os);
            try (InboundDecoder decoder = oversizedHeaderDecoder(ByteSizeValue.ofKb(1), ByteSizeValue.ofKb(8))) {
                final ArrayList<Object> fragments = new ArrayList<>();
                final int partialCredentials = TcpHeader.HEADER_SIZE + randomIntBetween(1, credentials.length());
                try (ReleasableBytesReference releasable = wrapAsReleasable(bytes.slice(0, partialCredentials))) {
                    assertEquals(0, decoder.decode(releasable, fragments::add));
                    assertThat(fragments, empty());
                }
                try (ReleasableBytesReference releasable = wrapAsReleasable(bytes.slice(0, 512))) {
                    assertEquals(0, decoder.decode(releasable, fragments::add));
                    assertThat(fragments, contains(new InboundDecoder.OversizedHeaderAuthorizationRequired(credentials)));
                }
            }
        }
    }

    public void testOversizedHeaderCredentialsFillingMaxHeaderSizeAreAccepted() throws IOException {
        final String credentials = randomAlphaOfLength(largestCredentialsWithin(ByteSizeValue.ofKb(1)));
        threadContext.putHeader(LEADING_REQUEST_HEADER, credentials);
        threadContext.putHeader("_large", randomAlphaOfLength(4096));
        try (
            RecyclerBytesStreamOutput os = new RecyclerBytesStreamOutput(recycler);
            InboundDecoder decoder = oversizedHeaderDecoder(ByteSizeValue.ofKb(1), ByteSizeValue.ofKb(8));
            ReleasableBytesReference releasable = wrapAsReleasable(serializeRequest(os))
        ) {
            final ArrayList<Object> fragments = new ArrayList<>();
            assertEquals(0, decoder.decode(releasable, fragments::add));
            assertThat(fragments, contains(new InboundDecoder.OversizedHeaderAuthorizationRequired(credentials)));
        }
    }

    /**
     * The whole oversized header is buffered, so credentials longer than {@code maxHeaderSize} could be read in full, but they must
     * still be rejected because they don't fit within the limit that applies before authentication.
     */
    public void testOversizedHeaderCredentialsLargerThanMaxHeaderSizeAreRejected() throws IOException {
        final int credentialsLength = largestCredentialsWithin(ByteSizeValue.ofKb(1)) + between(1, 2048);
        threadContext.putHeader(LEADING_REQUEST_HEADER, randomAlphaOfLength(credentialsLength));
        threadContext.putHeader("_large", randomAlphaOfLength(4096));
        try (
            RecyclerBytesStreamOutput os = new RecyclerBytesStreamOutput(recycler);
            InboundDecoder decoder = oversizedHeaderDecoder(ByteSizeValue.ofKb(1), ByteSizeValue.ofKb(8));
            ReleasableBytesReference releasable = wrapAsReleasable(serializeRequest(os))
        ) {
            final StreamCorruptedException e = expectThrows(
                StreamCorruptedException.class,
                () -> decoder.decode(releasable, fragment -> fail("unexpected fragment " + fragment))
            );
            assertThat(e.getMessage(), containsString("exceeds limit of [1kb]"));
        }
    }

    /**
     * The longest ASCII credentials that, as the first request header, end within {@code maxHeaderSize}: the variable header starts
     * with the map size (1 byte), the key length (1 byte), the key, and the value length (2 bytes for values of 128 to 16383 bytes).
     */
    private static int largestCredentialsWithin(ByteSizeValue maxHeaderSize) {
        return Math.toIntExact(maxHeaderSize.getBytes()) - TcpHeader.HEADER_SIZE - 1 - 1 - LEADING_REQUEST_HEADER.length() - 2;
    }

    public void testOversizedHeaderWithoutLeadingCredentialsIsRejected() throws IOException {
        threadContext.putHeader("_large", randomAlphaOfLength(4096));
        try (RecyclerBytesStreamOutput os = new RecyclerBytesStreamOutput(recycler)) {
            final BytesReference bytes = serializeRequest(os);
            try (
                InboundDecoder decoder = oversizedHeaderDecoder(ByteSizeValue.ofKb(1), ByteSizeValue.ofKb(8));
                ReleasableBytesReference releasable = wrapAsReleasable(bytes)
            ) {
                final StreamCorruptedException e = expectThrows(
                    StreamCorruptedException.class,
                    () -> decoder.decode(releasable, fragment -> fail("unexpected fragment " + fragment))
                );
                assertThat(e.getMessage(), containsString("exceeds limit of [1kb]"));
            }
        }
    }

    public void testHeaderAboveAuthorizedLimitIsRejected() throws IOException {
        threadContext.putHeader(LEADING_REQUEST_HEADER, "ApiKey " + randomAlphaOfLength(40));
        threadContext.putHeader("_large", randomAlphaOfLength(4096));
        try (RecyclerBytesStreamOutput os = new RecyclerBytesStreamOutput(recycler)) {
            final BytesReference bytes = serializeRequest(os);
            try (
                InboundDecoder decoder = oversizedHeaderDecoder(ByteSizeValue.ofKb(1), ByteSizeValue.ofKb(2));
                ReleasableBytesReference releasable = wrapAsReleasable(bytes)
            ) {
                final StreamCorruptedException e = expectThrows(
                    StreamCorruptedException.class,
                    () -> decoder.decode(releasable, fragment -> fail("unexpected fragment " + fragment))
                );
                assertThat(e.getMessage(), containsString("exceeds limit of [2kb]"));
            }
        }
    }

    public void testOversizedHeaderAuthorizationRequiredDoesNotPrintCredentials() {
        final String credentials = "ApiKey " + randomAlphaOfLength(40);
        final String description = new InboundDecoder.OversizedHeaderAuthorizationRequired(credentials).toString();
        assertThat(description, not(containsString(credentials)));
        assertThat(description, containsString("::es_redacted::"));
    }

    private InboundDecoder oversizedHeaderDecoder(ByteSizeValue maxHeaderSize, ByteSizeValue maxAuthorizedHeaderSize) {
        return new InboundDecoder(recycler, maxHeaderSize, maxAuthorizedHeaderSize, LEADING_REQUEST_HEADER, ChannelType.SERVER);
    }

    private BytesReference serializeRequest(RecyclerBytesStreamOutput os) throws IOException {
        return OutboundHandler.serialize(
            OutboundHandler.MessageDirection.REQUEST,
            "test-request",
            randomNonNegativeLong(),
            false,
            TransportVersion.current(),
            null,
            new TestRequest(randomAlphaOfLength(100)),
            out -> threadContext.writeTo(out, LEADING_REQUEST_HEADER),
            os,
            recycler
        );
    }

    public void testCheckHandshakeCompatibility() {
        for (final var allowedHandshakeVersion : TransportHandshaker.ALLOWED_HANDSHAKE_VERSIONS) {
            InboundDecoder.checkHandshakeVersionCompatibility(allowedHandshakeVersion); // should not throw

            var invalid = TransportVersion.fromId(allowedHandshakeVersion.id() + randomFrom(-1, +1));
            assertEquals(
                "Received message from unsupported version: ["
                    + invalid
                    + "] allowed versions are: "
                    + TransportHandshaker.ALLOWED_HANDSHAKE_VERSIONS,
                expectThrows(IllegalStateException.class, () -> InboundDecoder.checkHandshakeVersionCompatibility(invalid)).getMessage()
            );
        }
    }
}
