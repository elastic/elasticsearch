/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package fixture.azure;

import com.sun.net.httpserver.Headers;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.BytesRefIterator;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.io.Streams;
import org.elasticsearch.common.regex.Regex;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.SuppressForbidden;
import org.elasticsearch.rest.RequestParams;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.rest.RestUtils;
import org.elasticsearch.test.fixture.HttpHeaderParser;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentType;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.Arrays;
import java.util.Base64;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.function.Predicate;
import java.util.regex.Pattern;

import static fixture.azure.MockAzureBlobStore.failTestWithAssertionError;
import static org.elasticsearch.repositories.azure.AzureFixtureHelper.assertValidBlockId;

/**
 * Minimal HTTP handler that acts as an Azure compliant server
 */
@SuppressForbidden(reason = "Uses a HttpServer to emulate an Azure endpoint")
public class AzureHttpHandler implements HttpHandler {
    private static final Logger logger = LogManager.getLogger(AzureHttpHandler.class);
    private static final Pattern ZERO_LENGTH_RANGE = Pattern.compile("bytes=[0-9]+--1");
    static final String X_MS_LEASE_ID = "x-ms-lease-id";
    static final String X_MS_PROPOSED_LEASE_ID = "x-ms-proposed-lease-id";
    static final String X_MS_LEASE_DURATION = "x-ms-lease-duration";

    static final String X_MS_LEASE_BREAK_PERIOD = "x-ms-lease-break-period";
    static final String X_MS_BLOB_TYPE = "x-ms-blob-type";
    static final String X_MS_BLOB_CONTENT_LENGTH = "x-ms-blob-content-length";
    static final String X_MS_COPY_SOURCE = "x-ms-copy-source";
    static final String X_MS_ACCESS_TIER = "x-ms-access-tier";
    static final String X_MS_CONTENT_CRC64 = "x-ms-content-crc64";

    private final String account;
    private final String container;
    private final Predicate<String> authHeaderPredicate;
    private final MockAzureBlobStore mockAzureBlobStore;

    public AzureHttpHandler(
        final String account,
        final String container,
        @Nullable Predicate<String> authHeaderPredicate,
        MockAzureBlobStore.LeaseExpiryPredicate leaseExpiryPredicate
    ) {
        this.account = Objects.requireNonNull(account);
        this.container = Objects.requireNonNull(container);
        this.authHeaderPredicate = authHeaderPredicate;
        this.mockAzureBlobStore = new MockAzureBlobStore(leaseExpiryPredicate);
    }

    private static List<String> getAuthHeader(HttpExchange exchange) {
        return exchange.getRequestHeaders().get("Authorization");
    }

    private boolean isValidAuthHeader(HttpExchange exchange) {
        if (authHeaderPredicate == null) {
            return true;
        }

        final var authHeader = getAuthHeader(exchange);
        if (authHeader == null) {
            return false;
        }

        if (authHeader.size() != 1) {
            return false;
        }

        return authHeaderPredicate.test(authHeader.get(0));
    }

    @Override
    public void handle(final HttpExchange exchange) throws IOException {
        if (isValidAuthHeader(exchange) == false) {
            try (exchange; var builder = XContentBuilder.builder(XContentType.JSON.xContent())) {
                builder.startObject();
                builder.field("method", exchange.getRequestMethod());
                builder.field("uri", exchange.getRequestURI().toString());
                builder.field("predicate", authHeaderPredicate.toString());
                builder.field("authorization", Objects.toString(getAuthHeader(exchange)));
                builder.startObject("headers");
                for (final var header : exchange.getRequestHeaders().entrySet()) {
                    if (header.getValue() == null) {
                        builder.nullField(header.getKey());
                    } else {
                        builder.startArray(header.getKey());
                        for (final var value : header.getValue()) {
                            builder.value(value);
                        }
                        builder.endArray();
                    }
                }
                builder.endObject();
                builder.endObject();
                final var responseBytes = BytesReference.bytes(builder);
                exchange.getResponseHeaders().add("Content-Type", "application/json; charset=utf-8");
                exchange.sendResponseHeaders(RestStatus.FORBIDDEN.getStatus(), responseBytes.length());
                responseBytes.writeTo(exchange.getResponseBody());
                return;
            }
        }

        final String request = exchange.getRequestMethod() + " " + exchange.getRequestURI().toString();
        if (request.startsWith("GET") || request.startsWith("HEAD") || request.startsWith("DELETE")) {
            int read = exchange.getRequestBody().read();
            assert read == -1 : "Request body should have been empty but saw [" + read + "]";
        }
        try {
            if (Regex.simpleMatch("PUT /" + account + "/" + container + "/*blockid=*", request)) {
                // Put Block (https://docs.microsoft.com/en-us/rest/api/storageservices/put-block)
                final var params = RequestParams.fromQueryString(exchange.getRequestURI().getRawQuery());

                final String blockId = params.get("blockid");
                assert assertValidBlockId(blockId);
                final BytesReference contents = Streams.readFully(exchange.getRequestBody());
                final String contentCrc64 = checkContentCrc64(exchange, contents);
                mockAzureBlobStore.putBlock(blobPath(exchange), blockId, contents, leaseId(exchange));
                exchange.getResponseHeaders().add(X_MS_CONTENT_CRC64, contentCrc64);
                exchange.sendResponseHeaders(RestStatus.CREATED.getStatus(), -1);

            } else if (Regex.simpleMatch("PUT /" + account + "/" + container + "/*comp=blocklist*", request)) {
                // Put Block List (https://docs.microsoft.com/en-us/rest/api/storageservices/put-block-list)
                final String blockList = Streams.copyToString(new InputStreamReader(exchange.getRequestBody(), StandardCharsets.UTF_8));
                final List<String> blockIds = Arrays.stream(blockList.split("<Latest>"))
                    .filter(line -> line.contains("</Latest>"))
                    .map(line -> line.substring(0, line.indexOf("</Latest>")))
                    .toList();

                mockAzureBlobStore.putBlockList(
                    blobPath(exchange),
                    blockIds,
                    exchange.getRequestHeaders().getFirst("If-None-Match"),
                    leaseId(exchange),
                    accessTier(exchange)
                );
                exchange.getResponseHeaders().add("x-ms-request-server-encrypted", "false");
                exchange.sendResponseHeaders(RestStatus.CREATED.getStatus(), -1);

            } else if (Regex.simpleMatch("PUT /" + account + "/" + container + "*comp=lease*", request)) {
                // Lease Blob (https://learn.microsoft.com/en-us/rest/api/storageservices/lease-blob)
                final String leaseAction = requireHeader(exchange, "x-ms-lease-action");

                switch (leaseAction) {
                    case "acquire" -> {
                        final int leaseDurationSeconds = requireIntegerHeader(exchange, X_MS_LEASE_DURATION);
                        final String proposedLeaseId = exchange.getRequestHeaders().getFirst(X_MS_PROPOSED_LEASE_ID);
                        final String newLeaseId = mockAzureBlobStore.acquireLease(
                            blobPath(exchange),
                            leaseDurationSeconds,
                            proposedLeaseId
                        );
                        exchange.getResponseHeaders().set(X_MS_LEASE_ID, newLeaseId);
                        exchange.sendResponseHeaders(RestStatus.CREATED.getStatus(), -1);
                    }
                    case "release" -> {
                        final String leaseId = requireHeader(exchange, X_MS_LEASE_ID);
                        mockAzureBlobStore.releaseLease(blobPath(exchange), leaseId);
                        exchange.sendResponseHeaders(RestStatus.OK.getStatus(), -1);
                    }
                    case "break" -> {
                        mockAzureBlobStore.breakLease(blobPath(exchange), getOptionalIntegerHeader(exchange, X_MS_LEASE_BREAK_PERIOD));
                        exchange.sendResponseHeaders(RestStatus.ACCEPTED.getStatus(), -1);
                    }
                    case "renew", "change" -> {
                        failTestWithAssertionError("Attempt was made to use not-implemented lease action: " + leaseAction);
                        throw new MockAzureBlobStore.AzureBlobStoreError(
                            RestStatus.NOT_IMPLEMENTED,
                            "NotImplemented",
                            "Attempted to use unsupported lease API: " + leaseAction
                        );
                    }
                    default -> {
                        failTestWithAssertionError("Unrecognized lease action: " + leaseAction);
                        throw new MockAzureBlobStore.BadRequestException(
                            "InvalidHeaderValue",
                            "Invalid x-ms-lease-action header: " + leaseAction
                        );
                    }
                }
            } else if (Regex.simpleMatch("PUT /" + account + "/" + container + "/*", request)) {
                // PUT Blob (see https://docs.microsoft.com/en-us/rest/api/storageservices/put-blob)
                final Headers requestHeaders = exchange.getRequestHeaders();
                final String ifNoneMatch = requestHeaders.getFirst("If-None-Match");
                BytesReference contents = Streams.readFully(exchange.getRequestBody());

                final String copySourceUrl = requestHeaders.getFirst(X_MS_COPY_SOURCE);
                if (copySourceUrl != null) {
                    assert contents.length() == 0;
                    final String sourceBlobPath = stripPrefix(
                        "/" + account + "/" + container + "/",
                        URI.create(RestUtils.decodeComponent(copySourceUrl)).getPath()
                    );
                    final MockAzureBlobStore.CopyInfo copyInfo = mockAzureBlobStore.copyBlob(
                        blobPath(exchange),
                        sourceBlobPath,
                        copySourceUrl,
                        accessTier(exchange)
                    );
                    exchange.getResponseHeaders().add("x-ms-copy-id", copyInfo.copyId());
                    exchange.getResponseHeaders().add("x-ms-copy-status", "success");
                    exchange.getResponseHeaders().add("ETag", "\"mock-etag\"");
                    exchange.sendResponseHeaders(RestStatus.ACCEPTED.getStatus(), -1);
                } else {
                    String blobType = requireHeader(exchange, X_MS_BLOB_TYPE);
                    final String contentCrc64 = checkContentCrc64(exchange, contents);
                    mockAzureBlobStore.putBlob(
                        blobPath(exchange),
                        contents,
                        blobType,
                        ifNoneMatch,
                        leaseId(exchange),
                        null,
                        accessTier(exchange)
                    );
                    exchange.getResponseHeaders().add("x-ms-request-server-encrypted", "false");
                    exchange.getResponseHeaders().add(X_MS_CONTENT_CRC64, contentCrc64);
                    exchange.sendResponseHeaders(RestStatus.CREATED.getStatus(), -1);
                }

            } else if (Regex.simpleMatch("HEAD /" + account + "/" + container + "/*", request)) {
                // Get Blob Properties (see https://docs.microsoft.com/en-us/rest/api/storageservices/get-blob-properties)
                final MockAzureBlobStore.AzureBlockBlob blob = mockAzureBlobStore.getBlob(blobPath(exchange), leaseId(exchange));

                final Headers responseHeaders = exchange.getResponseHeaders();
                final BytesReference blobContents = blob.getContents();
                responseHeaders.add(X_MS_BLOB_CONTENT_LENGTH, String.valueOf(blobContents.length()));
                responseHeaders.add("Content-Length", String.valueOf(blobContents.length()));
                responseHeaders.add(X_MS_BLOB_TYPE, blob.type());
                responseHeaders.add("ETag", blob.etag());
                responseHeaders.add(
                    "Last-Modified",
                    DateTimeFormatter.RFC_1123_DATE_TIME.format(blob.lastModified().atOffset(ZoneOffset.UTC))
                );

                final String accessTier = blob.accessTier();
                if (accessTier != null) {
                    responseHeaders.add(X_MS_ACCESS_TIER, accessTier);
                }
                final MockAzureBlobStore.CopyInfo copyInfo = blob.copyInfo();
                if (copyInfo != null) {
                    // Copy status polling requires these fields
                    responseHeaders.add("x-ms-copy-status", "success");
                    responseHeaders.add("x-ms-copy-id", copyInfo.copyId());
                    responseHeaders.add(X_MS_COPY_SOURCE, "source");
                    responseHeaders.add("ETag", "\"mock-etag\"");
                    responseHeaders.add("x-ms-version", "2018-11-09");
                }
                exchange.sendResponseHeaders(RestStatus.OK.getStatus(), -1);

            } else if (Regex.simpleMatch("GET /" + account + "/" + container + "/*", request)) {
                // Get Blob (https://learn.microsoft.com/en-us/rest/api/storageservices/get-blob)
                final MockAzureBlobStore.AzureBlockBlob blob = mockAzureBlobStore.getBlob(blobPath(exchange), leaseId(exchange));

                // In case "If-Match" is provided but doesn't correspond to what's in the blob we return 412.
                // See https://learn.microsoft.com/en-us/rest/api/storageservices/
                // specifying-conditional-headers-for-blob-service-operations#read-operations
                final String ifMatch = exchange.getRequestHeaders().getFirst("If-Match");
                if (ifMatch != null && ifMatch.equals(blob.etag()) == false) {
                    sendError(
                        exchange,
                        RestStatus.PRECONDITION_FAILED,
                        "ConditionNotMet",
                        "The condition specified using HTTP conditional header(s) is not met."
                    );
                    return;
                }

                final BytesReference responseContent;
                final RestStatus successStatus;
                // Azure SDK uses x-ms-range; fall back to the standard Range header for other clients
                String rangeHeader = exchange.getRequestHeaders().getFirst("x-ms-range");
                if (rangeHeader == null) {
                    rangeHeader = exchange.getRequestHeaders().getFirst("Range");
                }
                // The SDK sends a zero-length range, as when reading an empty blob, as "bytes=0--1". Azure answers it without error
                // (seen reading an empty blob), so treat it as no range at all.
                if (rangeHeader != null && ZERO_LENGTH_RANGE.matcher(rangeHeader).matches()) {
                    rangeHeader = null;
                }
                if (rangeHeader != null) {
                    final HttpHeaderParser.Range range = HttpHeaderParser.parseRangeHeader(rangeHeader);
                    if (range == null) {
                        throw new MockAzureBlobStore.BadRequestException(
                            "InvalidHeaderValue",
                            "Range header does not match expected format: " + rangeHeader
                        );
                    }
                    // Azure Blob Storage does not support suffix ranges (bytes=-N): the Get Blob REST API
                    // documents only "bytes=start-end" and "bytes=start-". Real Azure returns 416 InvalidRange
                    // for any other form, so the fixture mirrors that to keep tests faithful.
                    if (range.isSuffixRange()) {
                        exchange.getResponseHeaders().add("Content-Type", "application/octet-stream");
                        exchange.sendResponseHeaders(RestStatus.REQUESTED_RANGE_NOT_SATISFIED.getStatus(), -1);
                        return;
                    }

                    final BytesReference blobContents = blob.getContents();
                    final HttpHeaderParser.ResolvedRange resolved = range.resolveAgainst(blobContents.length());
                    if (resolved == null) {
                        exchange.getResponseHeaders().add("Content-Type", "application/octet-stream");
                        exchange.sendResponseHeaders(RestStatus.REQUESTED_RANGE_NOT_SATISFIED.getStatus(), -1);
                        return;
                    }

                    responseContent = blobContents.slice(Math.toIntExact(resolved.start()), Math.toIntExact(resolved.length()));
                    successStatus = RestStatus.PARTIAL_CONTENT;
                    // Azure SDK expects Content-Range for 206 responses (RFC 7233: bytes start-end/total)
                    exchange.getResponseHeaders()
                        .add("Content-Range", "bytes " + resolved.start() + "-" + resolved.end() + "/" + blobContents.length());
                } else {
                    responseContent = blob.getContents();
                    successStatus = RestStatus.OK;
                }

                exchange.getResponseHeaders().add("Content-Type", "application/octet-stream");
                exchange.getResponseHeaders().add(X_MS_BLOB_CONTENT_LENGTH, String.valueOf(responseContent.length()));
                exchange.getResponseHeaders().add(X_MS_BLOB_TYPE, blob.type());
                exchange.getResponseHeaders().add("ETag", blob.etag());
                exchange.getResponseHeaders()
                    .add("Last-Modified", DateTimeFormatter.RFC_1123_DATE_TIME.format(blob.lastModified().atOffset(ZoneOffset.UTC)));
                final String blobAccessTier = blob.accessTier();
                if (blobAccessTier != null) {
                    exchange.getResponseHeaders().add(X_MS_ACCESS_TIER, blobAccessTier);
                }
                exchange.sendResponseHeaders(successStatus.getStatus(), responseContent.length() == 0 ? -1 : responseContent.length());
                responseContent.writeTo(exchange.getResponseBody());

            } else if (Regex.simpleMatch("DELETE /" + account + "/" + container + "/*", request)) {
                // Delete Blob (https://docs.microsoft.com/en-us/rest/api/storageservices/delete-blob)
                mockAzureBlobStore.deleteBlob(blobPath(exchange), leaseId(exchange));
                exchange.sendResponseHeaders(RestStatus.ACCEPTED.getStatus(), -1);

            } else if (Regex.simpleMatch("GET /" + account + "/" + container + "?*restype=container*comp=list*", request)) {
                // List Blobs (https://docs.microsoft.com/en-us/rest/api/storageservices/list-blobs)
                final var params = RequestParams.fromQueryString(exchange.getRequestURI().getQuery());

                final StringBuilder list = new StringBuilder();
                list.append("""
                    <?xml version="1.0" encoding="UTF-8"?>
                    <EnumerationResults>""");
                final String prefix = params.get("prefix");
                final Set<String> blobPrefixes = new HashSet<>();
                final String delimiter = params.get("delimiter");
                if (delimiter != null) {
                    list.append("<Delimiter>").append(delimiter).append("</Delimiter>");
                }
                list.append("<Blobs>");
                final Map<String, MockAzureBlobStore.AzureBlockBlob> matchingBlobs = mockAzureBlobStore.listBlobs(
                    prefix,
                    leaseId(exchange)
                );
                for (Map.Entry<String, MockAzureBlobStore.AzureBlockBlob> blob : matchingBlobs.entrySet()) {
                    final String blobPath = blob.getKey();
                    if (delimiter != null) {
                        int fromIndex = (prefix != null ? prefix.length() : 0);
                        int delimiterPosition = blobPath.indexOf(delimiter, fromIndex);
                        if (delimiterPosition > 0) {
                            blobPrefixes.add(blobPath.substring(0, delimiterPosition) + delimiter);
                            continue;
                        }
                    }
                    final String tier = blob.getValue().accessTier();
                    list.append(
                        String.format(
                            Locale.ROOT,
                            """
                                <Blob>
                                   <Name>%s</Name>
                                   <Properties>
                                     <Last-Modified>%s</Last-Modified>
                                     <Etag>%s</Etag>
                                     <Content-Length>%s</Content-Length>
                                     <BlobType>BlockBlob</BlobType>
                                     %s
                                   </Properties>
                                </Blob>""",
                            blobPath,
                            DateTimeFormatter.RFC_1123_DATE_TIME.format(blob.getValue().lastModified().atOffset(ZoneOffset.UTC)),
                            // List Blobs reports the ETag unquoted, while Get Properties and downloads quote it, as the real
                            // service does.
                            blob.getValue().etag().replace("\"", ""),
                            blob.getValue().getContents().length(),
                            tier != null ? "<AccessTier>" + tier + "</AccessTier>" : ""
                        )
                    );
                }
                if (blobPrefixes.isEmpty() == false) {
                    blobPrefixes.forEach(p -> list.append("<BlobPrefix><Name>").append(p).append("</Name></BlobPrefix>"));
                }
                list.append("""
                    </Blobs>
                    <NextMarker/>
                    </EnumerationResults>""");

                byte[] response = list.toString().getBytes(StandardCharsets.UTF_8);
                exchange.getResponseHeaders().add("Content-Type", "application/xml");
                exchange.sendResponseHeaders(RestStatus.OK.getStatus(), response.length);
                exchange.getResponseBody().write(response);

            } else if (Regex.simpleMatch("POST /" + account + "/" + container + "*restype=container*comp=batch*", request)) {
                // Blob Batch (https://learn.microsoft.com/en-us/rest/api/storageservices/blob-batch)
                final StringBuilder response = new StringBuilder();

                try (BufferedReader requestReader = new BufferedReader(new InputStreamReader(exchange.getRequestBody()))) {
                    final String batchBoundary = requestReader.readLine();
                    final String responseBoundary = "batch_" + UUID.randomUUID();

                    String line;
                    String contentId = null, requestId = null, toDelete = null;
                    while ((line = requestReader.readLine()) != null) {
                        if (batchBoundary.equals(line) || (batchBoundary + "--").equals(line)) {
                            // Found the end of a single request, process it
                            if (contentId == null || requestId == null || toDelete == null) {
                                throw new IllegalStateException(
                                    "Missing contentId/requestId/toDelete: " + contentId + "/" + requestId + "/" + toDelete
                                );
                            }

                            // Process the deletion
                            try {
                                mockAzureBlobStore.deleteBlob(toDelete, leaseId(exchange));
                                final String acceptedPart = Strings.format("""
                                    --%s
                                    Content-Type: application/http
                                    Content-ID: %s

                                    HTTP/1.1 202 Accepted
                                    x-ms-delete-type-permanent: true
                                    x-ms-request-id: %s
                                    x-ms-version: 2018-11-09

                                    """, responseBoundary, contentId, requestId).replaceAll("\n", "\r\n");
                                response.append(acceptedPart);
                            } catch (MockAzureBlobStore.AzureBlobStoreError e) {
                                final String errorResponseBody = Strings.format(
                                    """
                                        <?xml version="1.0" encoding="utf-8"?>
                                        <Error><Code>%s</Code><Message>%s
                                        RequestId:%s
                                        Time:%s</Message></Error>""",
                                    e.getErrorCode(),
                                    e.getMessage(),
                                    requestId,
                                    DateTimeFormatter.ISO_OFFSET_DATE_TIME.format(ZonedDateTime.now(ZoneId.of("UTC")))
                                );
                                final String errorResponsePart = Strings.format(
                                    """
                                        --%s
                                        Content-Type: application/http
                                        Content-ID: %s

                                        HTTP/1.1 %s %s
                                        x-ms-error-code: %s
                                        x-ms-request-id: %s
                                        x-ms-version: 2018-11-09
                                        Content-Length: %d
                                        Content-Type: application/xml

                                        %s
                                        """,
                                    responseBoundary,
                                    contentId,
                                    e.getRestStatus().getStatus(),
                                    e.getMessage(),
                                    e.getErrorCode(),
                                    requestId,
                                    errorResponseBody.length(),
                                    errorResponseBody
                                ).replaceAll("\n", "\r\n");
                                response.append(errorResponsePart);
                            }

                            // Clear the state
                            toDelete = null;
                            contentId = null;
                            requestId = null;
                        } else if (Regex.simpleMatch("x-ms-client-request-id: *", line)) {
                            if (requestId != null) {
                                throw new IllegalStateException("Got multiple request IDs in a single request?");
                            }
                            requestId = line.split("\\s")[1];
                        } else if (Regex.simpleMatch("Content-ID: *", line)) {
                            if (contentId != null) {
                                throw new IllegalStateException("Got multiple content IDs in a single request?");
                            }
                            contentId = line.split("\\s")[1];
                        } else if (Regex.simpleMatch("DELETE /" + container + "/*", line)) {
                            final String path = RestUtils.decodeComponent(line.split("(\\s|\\?)")[1]);
                            if (toDelete != null) {
                                throw new IllegalStateException("Got multiple deletes in a single request?");
                            }
                            toDelete = stripPrefix("/" + container + "/", path);
                        } else if (Regex.simpleMatch("DELETE /" + account + "/" + container + "/*", line)) {
                            // possible alternative DELETE url, depending on which method is used in the batch client
                            String path = RestUtils.decodeComponent(line.split("(\\s|\\?)")[1]);
                            if (toDelete != null) {
                                throw new IllegalStateException("Got multiple deletes in a single request?");
                            }
                            toDelete = stripPrefix("/" + account + "/" + container + "/", path);
                        }
                    }
                    response.append("--").append(responseBoundary).append("--\r\n0\r\n");
                    // Send the response
                    exchange.getResponseHeaders().add("Content-Type", "multipart/mixed; boundary=" + responseBoundary);
                    exchange.sendResponseHeaders(RestStatus.ACCEPTED.getStatus(), response.length());
                    logger.debug("--> Sending response:\n{}", response);
                    exchange.getResponseBody().write(response.toString().getBytes(StandardCharsets.UTF_8));
                }
            } else if (Regex.simpleMatch("PUT /*/*/*master.dat", request)
                && Regex.simpleMatch("PUT /" + account + "/" + container + "*", request) == false) {
                    // An attempt to put master.dat to a different container. This is probably
                    // org.elasticsearch.repositories.blobstore.BlobStoreRepository#startVerification
                    throw new MockAzureBlobStore.AzureBlobStoreError(
                        RestStatus.NOT_FOUND,
                        "ContainerNotFound",
                        "The specified container does not exist."
                    );
                } else if (Regex.simpleMatch("GET /*/*restype=container*comp=list*", request)
                    && Regex.simpleMatch("GET /" + account + "/" + container + "*", request) == false) {
                        // An attempt to list the contents of a different container. This is probably
                        // org.elasticsearch.repositories.blobstore.BlobStoreRepository#startVerification for a read-only
                        // repository
                        throw new MockAzureBlobStore.AzureBlobStoreError(
                            RestStatus.NOT_FOUND,
                            "ContainerNotFound",
                            "The specified container does not exist."
                        );
                    } else {
                        final String message = "You sent a request that is not supported by AzureHttpHandler: " + request;
                        failTestWithAssertionError(message);
                        throw new MockAzureBlobStore.BadRequestException("UnrecognisedRequest", message);
                    }
        } catch (MockAzureBlobStore.AzureBlobStoreError e) {
            sendError(exchange, e);
        } catch (Exception e) {
            failTestWithAssertionError("Uncaught exception", e);
            sendError(exchange, RestStatus.INTERNAL_SERVER_ERROR, "InternalError", e.getMessage());
        } finally {
            exchange.close();
        }
    }

    private String requireHeader(HttpExchange exchange, String headerName) {
        final String headerValue = exchange.getRequestHeaders().getFirst(headerName);
        if (headerValue == null) {
            throw new MockAzureBlobStore.BadRequestException("MissingRequiredHeader", "Missing " + headerName + " header");
        }
        return headerValue;
    }

    private int requireIntegerHeader(HttpExchange exchange, String headerName) {
        final String headerValue = requireHeader(exchange, headerName);
        try {
            return Integer.parseInt(headerValue);
        } catch (NumberFormatException e) {
            throw new MockAzureBlobStore.BadRequestException("InvalidHeaderValue", "Invalid " + headerName + " header");
        }
    }

    @Nullable
    private Integer getOptionalIntegerHeader(HttpExchange exchange, String headerName) {
        final String headerValue = exchange.getRequestHeaders().getFirst(headerName);
        try {
            return headerValue == null ? null : Integer.parseInt(headerValue);
        } catch (NumberFormatException e) {
            throw new MockAzureBlobStore.BadRequestException("InvalidHeaderValue", "Invalid " + headerName + " header");
        }
    }

    @Nullable
    private String leaseId(HttpExchange exchange) {
        return exchange.getRequestHeaders().getFirst(X_MS_LEASE_ID);
    }

    @Nullable
    private String accessTier(HttpExchange exchange) {
        return exchange.getRequestHeaders().getFirst(X_MS_ACCESS_TIER);
    }

    private String blobPath(HttpExchange exchange) {
        return stripPrefix("/" + account + "/" + container + "/", exchange.getRequestURI().getPath());
    }

    public MockAzureBlobStore getMockBlobStore() {
        return mockAzureBlobStore;
    }

    public Map<String, BytesReference> blobs() {
        return mockAzureBlobStore.blobs();
    }

    /**
     * Computes the CRC-64 of a Put Block or Put Blob body the way Azure does, and rejects the request as Azure does if it carries a
     * CRC-64 that does not match. Returns the value for the {@code x-ms-content-crc64} response header.
     */
    private static String checkContentCrc64(HttpExchange exchange, BytesReference contents) {
        final String contentCrc64 = contentCrc64(contents);
        final String requestCrc64 = exchange.getRequestHeaders().getFirst(X_MS_CONTENT_CRC64);
        if (requestCrc64 != null && requestCrc64.equals(contentCrc64) == false) {
            throw new MockAzureBlobStore.BadRequestException(
                "Crc64Mismatch",
                "The CRC64 value specified in the request did not match with the CRC64 value calculated by the server."
            );
        }
        return contentCrc64;
    }

    private static final long[] CRC64_TABLE = new long[256];

    static {
        for (int i = 0; i < CRC64_TABLE.length; i++) {
            long crc = i;
            for (int bit = 0; bit < 8; bit++) {
                crc = (crc & 1) != 0 ? (crc >>> 1) ^ 0x9A6C9329AC4BC9B5L : crc >>> 1;
            }
            CRC64_TABLE[i] = crc;
        }
    }

    /**
     * The CRC-64/NVME of {@code contents}, base64-encoded with its least significant byte first, as Azure returns it in
     * {@code x-ms-content-crc64}. Written one byte at a time and separately from the repository's own implementation, so that the two
     * check each other.
     */
    public static String contentCrc64(BytesReference contents) {
        long crc = -1L;
        try {
            final BytesRefIterator iterator = contents.iterator();
            for (BytesRef ref = iterator.next(); ref != null; ref = iterator.next()) {
                for (int i = ref.offset; i < ref.offset + ref.length; i++) {
                    crc = CRC64_TABLE[(int) (crc ^ ref.bytes[i]) & 0xff] ^ (crc >>> 8);
                }
            }
        } catch (IOException e) {
            throw new AssertionError(e);
        }
        crc = ~crc;
        final byte[] bytes = new byte[Long.BYTES];
        for (int i = 0; i < bytes.length; i++) {
            bytes[i] = (byte) (crc >>> (8 * i));
        }
        return Base64.getEncoder().encodeToString(bytes);
    }

    public static void sendError(HttpExchange exchange, MockAzureBlobStore.AzureBlobStoreError error) throws IOException {
        sendError(exchange, error.getRestStatus(), error.getErrorCode(), error.getMessage());
    }

    public static void sendError(final HttpExchange exchange, final RestStatus status) throws IOException {
        final String errorCode = toAzureErrorCode(status);
        sendError(exchange, status, errorCode, status.toString());
    }

    public static void sendError(HttpExchange exchange, RestStatus restStatus, String errorCode, String errorMessage) throws IOException {
        final Headers headers = exchange.getResponseHeaders();
        headers.add("Content-Type", "application/xml");

        // see Constants.HeaderConstants.CLIENT_REQUEST_ID_HEADER
        final String requestId = exchange.getRequestHeaders().getFirst("x-ms-client-request-id");
        if (requestId != null) {
            // see Constants.HeaderConstants.STORAGE_RANGE_HEADER
            headers.add("x-ms-request-id", requestId);
        }

        // see Constants.HeaderConstants.ERROR_CODE
        headers.add("x-ms-error-code", errorCode);

        if ("HEAD".equals(exchange.getRequestMethod())) {
            exchange.sendResponseHeaders(restStatus.getStatus(), -1L);
        } else {
            final byte[] response = (String.format(Locale.ROOT, """
                <?xml version="1.0" encoding="UTF-8"?>
                <Error>
                    <Code>%s</Code>
                    <Message>%s</Message>
                </Error>""", errorCode, errorMessage)).getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(restStatus.getStatus(), response.length);
            exchange.getResponseBody().write(response);
        }
    }

    // See https://docs.microsoft.com/en-us/rest/api/storageservices/common-rest-api-error-codes
    private static String toAzureErrorCode(final RestStatus status) {
        assert status.getStatus() >= 400;
        return switch (status) {
            case BAD_REQUEST -> "InvalidMetadata";
            case NOT_FOUND -> "BlobNotFound";
            case INTERNAL_SERVER_ERROR -> "InternalError";
            case SERVICE_UNAVAILABLE -> "ServerBusy";
            case CONFLICT -> "BlobAlreadyExists";
            default -> throw new IllegalArgumentException(
                "Error code [" + status.getStatus() + "] is not mapped to an existing Azure code"
            );
        };
    }

    private String stripPrefix(String prefix, String toStrip) {
        assert toStrip.startsWith(prefix);
        return toStrip.substring(prefix.length());
    }
}
