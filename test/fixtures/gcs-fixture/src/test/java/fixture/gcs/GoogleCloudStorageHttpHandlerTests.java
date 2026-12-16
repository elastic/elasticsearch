/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package fixture.gcs;

import fixture.gcs.GoogleCloudStorageHttpHandler.ListFieldsMode;

import com.sun.net.httpserver.Headers;
import com.sun.net.httpserver.HttpContext;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpPrincipal;

import org.elasticsearch.common.Strings;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.bytes.CompositeBytesReference;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.XContentTestUtils;
import org.elasticsearch.test.fixture.HttpHeaderParser;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import java.util.zip.GZIPOutputStream;

import static java.util.Objects.requireNonNull;
import static org.elasticsearch.rest.RestStatus.BAD_GATEWAY;
import static org.elasticsearch.rest.RestStatus.GATEWAY_TIMEOUT;
import static org.elasticsearch.rest.RestStatus.INTERNAL_SERVER_ERROR;
import static org.elasticsearch.rest.RestStatus.NOT_FOUND;
import static org.elasticsearch.rest.RestStatus.NO_CONTENT;
import static org.elasticsearch.rest.RestStatus.OK;
import static org.elasticsearch.rest.RestStatus.REQUEST_TIMEOUT;
import static org.elasticsearch.rest.RestStatus.SERVICE_UNAVAILABLE;
import static org.elasticsearch.rest.RestStatus.TOO_MANY_REQUESTS;

public class GoogleCloudStorageHttpHandlerTests extends ESTestCase {

    private static final String HOST = "http://127.0.0.1:12345";
    private static final int RESUME_INCOMPLETE = 308;
    private static final Pattern GENERATION_PATTERN = Pattern.compile("\"generation\"\\s*:\\s*\"(\\d+)\"");

    public void testRejectsBadUri() {
        assertEquals(
            NOT_FOUND.getStatus(),
            handleRequest(
                new GoogleCloudStorageHttpHandler("bucket", ListFieldsMode.OPTIONAL),
                randomFrom("GET", "PUT", "POST", "DELETE", "HEAD"),
                "/not-in-bucket"
            ).status()
        );
    }

    public void testCheckEndpoint() {
        final var handler = new GoogleCloudStorageHttpHandler("bucket", ListFieldsMode.OPTIONAL);

        assertEquals(
            RestStatus.OK,
            handleRequest(handler, "GET", "/", BytesArray.EMPTY, Headers.of("Metadata-Flavor", "Google")).restStatus()
        );
    }

    public void testSimpleObjectOperations() {
        final var bucket = randomAlphaOfLength(10);
        final var handler = new GoogleCloudStorageHttpHandler(bucket, ListFieldsMode.OPTIONAL);
        final var blobName = "path/" + randomAlphaOfLength(10);

        assertEquals(NOT_FOUND, getBlobContents(handler, bucket, blobName, null, null).restStatus());

        assertEquals(
            new TestHttpResponse(RestStatus.OK, "{\"kind\":\"storage#objects\",\"items\":[],\"prefixes\":[]}"),
            listBlobs(handler, bucket, null, null)
        );

        final var body = randomAlphaOfLength(50);
        assertEquals(
            RestStatus.OK,
            executeUpload(handler, bucket, blobName, new BytesArray(body.getBytes(StandardCharsets.UTF_8)), null).restStatus()
        );

        assertEquals(new TestHttpResponse(RestStatus.OK, body), getBlobContents(handler, bucket, blobName, null, null));

        assertJsonResponseBody(
            new TestHttpResponse(RestStatus.OK, Strings.format("""
                {"kind":"storage#objects","items":[{"kind":"storage#object","bucket":"%s","name":"%s","id":"%s","size":"50",\
                "generation":"1","updated":"2024-01-01T00:00:00.000Z"}],"prefixes":[]}""", bucket, blobName, blobName)),
            listBlobs(handler, bucket, null, null)
        );

        assertJsonResponseBody(
            new TestHttpResponse(RestStatus.OK, Strings.format("""
                {"kind":"storage#objects","items":[{"kind":"storage#object","bucket":"%s","name":"%s","id":"%s","size":"50",\
                "generation":"1","updated":"2024-01-01T00:00:00.000Z"}],"prefixes":[]}""", bucket, blobName, blobName)),
            listBlobs(handler, bucket, "path/", null)
        );

        assertEquals(new TestHttpResponse(RestStatus.OK, """
            {"kind":"storage#objects","items":[],"prefixes":[]}"""), listBlobs(handler, bucket, "some/other/path", null));

        var boundary = newMultipartBoundary();
        // there is 10% chance for error response, run many iterations to catch errors
        for (int i = 0; i < 100; i++) {
            final var deleteResponse = handleRequest(
                handler,
                "POST",
                "/batch/storage/v1",
                createBatchDeleteRequest(bucket, boundary, blobName),
                Headers.of("Content-Type", "multipart/mixed; boundary=" + boundary)
            );
            final var expectedDeleteVariants = batchDeleteItemVariants(boundary);
            assertTrue(
                "delete response does not match any variant\n--response--\n" + deleteResponse + "\n--variants--\n" + expectedDeleteVariants,
                expectedDeleteVariants.contains(deleteResponse)
            );
        }

        assertEquals(
            RestStatus.OK,
            handleRequest(
                handler,
                "POST",
                "/batch/storage/v1",
                createBatchDeleteRequest(bucket, boundary, blobName),
                Headers.of("Content-Type", "multipart/mixed; boundary=" + boundary)
            ).restStatus()
        );

        assertEquals(new TestHttpResponse(RestStatus.OK, """
            {"kind":"storage#objects","items":[],"prefixes":[]}"""), listBlobs(handler, bucket, "path/", null));
    }

    public void testGetWithBytesRange() {
        final var bucket = randomIdentifier();
        final var handler = new GoogleCloudStorageHttpHandler(bucket, ListFieldsMode.OPTIONAL);
        final var blobName = randomIdentifier("blob_name_");
        final var blobBytes = randomBytesReference(256);

        assertEquals(RestStatus.OK, executeUpload(handler, bucket, blobName, blobBytes, 0L).restStatus());

        assertEquals(
            "No Range",
            new TestHttpResponse(RestStatus.OK, blobBytes, TestHttpExchange.EMPTY_HEADERS),
            getBlobContents(handler, bucket, blobName, null, null)
        );

        var end = blobBytes.length() - 1;
        assertEquals(
            "Exact Range: bytes=0-" + end,
            new TestHttpResponse(RestStatus.PARTIAL_CONTENT, blobBytes, TestHttpExchange.EMPTY_HEADERS),
            getBlobContents(handler, bucket, blobName, null, new HttpHeaderParser.Range(0, end))
        );

        end = randomIntBetween(blobBytes.length() - 1, Integer.MAX_VALUE);
        assertEquals(
            "Larger Range: bytes=0-" + end,
            new TestHttpResponse(RestStatus.PARTIAL_CONTENT, blobBytes, TestHttpExchange.EMPTY_HEADERS),
            getBlobContents(handler, bucket, blobName, null, new HttpHeaderParser.Range(0, end))
        );

        var start = randomIntBetween(blobBytes.length(), Integer.MAX_VALUE - 1);
        end = randomIntBetween(start, Integer.MAX_VALUE);
        assertEquals(
            "Invalid Range: bytes=" + start + '-' + end,
            new TestHttpResponse(RestStatus.REQUESTED_RANGE_NOT_SATISFIED, BytesArray.EMPTY, TestHttpExchange.EMPTY_HEADERS),
            getBlobContents(handler, bucket, blobName, null, new HttpHeaderParser.Range(start, end))
        );

        start = randomIntBetween(0, blobBytes.length() - 1);
        var length = randomIntBetween(1, blobBytes.length() - start);
        end = start + length - 1;
        assertEquals(
            "Range: bytes=" + start + '-' + end,
            new TestHttpResponse(RestStatus.PARTIAL_CONTENT, blobBytes.slice(start, length), TestHttpExchange.EMPTY_HEADERS),
            getBlobContents(handler, bucket, blobName, null, new HttpHeaderParser.Range(start, end))
        );

        // Suffix range: last N bytes.
        var suffixLength = randomIntBetween(1, blobBytes.length() - 1);
        assertEquals(
            "Suffix Range: bytes=-" + suffixLength,
            new TestHttpResponse(
                RestStatus.PARTIAL_CONTENT,
                blobBytes.slice(blobBytes.length() - suffixLength, suffixLength),
                TestHttpExchange.EMPTY_HEADERS
            ),
            getBlobContents(handler, bucket, blobName, null, new HttpHeaderParser.Range(-suffixLength, null))
        );
    }

    public void testZeroLengthObjectGets() {
        final var bucket = randomIdentifier();
        final var handler = new GoogleCloudStorageHttpHandler(bucket, ListFieldsMode.OPTIONAL);
        final var blobName = randomIdentifier("blob_name_");
        final var blobBytes = BytesArray.EMPTY;

        assertEquals(RestStatus.OK, executeMultipartUpload(handler, bucket, blobName, blobBytes, 0L).restStatus());

        assertEquals(
            "No Range",
            new TestHttpResponse(RestStatus.OK, blobBytes, TestHttpExchange.EMPTY_HEADERS),
            getBlobContents(handler, bucket, blobName, null, null)
        );

        assertEquals(
            "Range 0-0",
            new TestHttpResponse(RestStatus.REQUESTED_RANGE_NOT_SATISFIED, BytesArray.EMPTY, TestHttpExchange.EMPTY_HEADERS),
            getBlobContents(handler, bucket, blobName, null, new HttpHeaderParser.Range(0, 0))
        );

        assertEquals(
            "Random range x-y",
            new TestHttpResponse(RestStatus.REQUESTED_RANGE_NOT_SATISFIED, BytesArray.EMPTY, TestHttpExchange.EMPTY_HEADERS),
            getBlobContents(handler, bucket, blobName, null, new HttpHeaderParser.Range(randomIntBetween(0, 30), randomIntBetween(31, 100)))
        );
    }

    public void testXmlApiHeadObject() {
        final var bucket = randomIdentifier();
        final var handler = new GoogleCloudStorageHttpHandler(bucket, ListFieldsMode.OPTIONAL);
        final var blobName = randomIdentifier("blob_name_");
        final var blobBytes = randomBytesReference(256);
        assertEquals(RestStatus.OK, executeUpload(handler, bucket, blobName, blobBytes, 0L).restStatus());

        // Existing object: status, content metadata, and ETag/x-goog-generation headers are populated.
        final var hit = executeXmlApi(handler, "HEAD", bucket, blobName);
        assertEquals(RestStatus.OK.getStatus(), hit.responseCode);
        assertEquals(BytesArray.EMPTY, hit.body);
        assertEquals(String.valueOf(blobBytes.length()), hit.headers.getFirst("Content-length"));
        assertEquals("application/octet-stream", hit.headers.getFirst("Content-type"));
        assertEquals("\"1\"", hit.headers.getFirst("Etag"));
        assertEquals("1", hit.headers.getFirst("X-goog-generation"));
        assertNotNull("Last-Modified must be set", hit.headers.getFirst("Last-modified"));

        // Missing object: MockGcsBlobStore.getBlob throws BlobNotFoundException, dispatcher catch maps to 404.
        final var miss = executeXmlApi(handler, "HEAD", bucket, "does-not-exist");
        assertEquals(RestStatus.NOT_FOUND.getStatus(), miss.responseCode);
    }

    public void testXmlApiGetObject() {
        final var bucket = randomIdentifier();
        final var handler = new GoogleCloudStorageHttpHandler(bucket, ListFieldsMode.OPTIONAL);
        final var blobName = randomIdentifier("blob_name_");
        final var blobBytes = randomBytesReference(256);
        assertEquals(RestStatus.OK, executeUpload(handler, bucket, blobName, blobBytes, 0L).restStatus());

        // Full body when no Range header is sent.
        final var full = executeXmlApi(handler, "GET", bucket, blobName);
        assertEquals(RestStatus.OK.getStatus(), full.responseCode);
        assertEquals(blobBytes, full.body);
        assertNull("OK response must not advertise a Content-Range", full.headers.getFirst("Content-range"));

        // Bounded range: 206 + Content-Range.
        final var boundedStart = randomIntBetween(0, blobBytes.length() - 1);
        final var boundedLength = randomIntBetween(1, blobBytes.length() - boundedStart);
        final var boundedEnd = boundedStart + boundedLength - 1;
        final var bounded = executeXmlApi(handler, "GET", bucket, blobName, "bytes=" + boundedStart + "-" + boundedEnd);
        assertEquals(RestStatus.PARTIAL_CONTENT.getStatus(), bounded.responseCode);
        assertEquals(blobBytes.slice(boundedStart, boundedLength), bounded.body);
        assertEquals("bytes " + boundedStart + "-" + boundedEnd + "/" + blobBytes.length(), bounded.headers.getFirst("Content-range"));

        // Suffix range: real GCS XML API supports bytes=-N (last N bytes).
        final var suffixLength = randomIntBetween(1, blobBytes.length() - 1);
        final var suffixStart = blobBytes.length() - suffixLength;
        final var suffix = executeXmlApi(handler, "GET", bucket, blobName, "bytes=-" + suffixLength);
        assertEquals(RestStatus.PARTIAL_CONTENT.getStatus(), suffix.responseCode);
        assertEquals(blobBytes.slice(suffixStart, suffixLength), suffix.body);
        assertEquals(
            "bytes " + suffixStart + "-" + (blobBytes.length() - 1) + "/" + blobBytes.length(),
            suffix.headers.getFirst("Content-range")
        );

        // Unsatisfiable range (start past EOF): 416.
        final var pastEofStart = randomIntBetween(blobBytes.length(), Integer.MAX_VALUE - 1);
        final var pastEofEnd = randomIntBetween(pastEofStart, Integer.MAX_VALUE);
        final var unsatisfiable = executeXmlApi(handler, "GET", bucket, blobName, "bytes=" + pastEofStart + "-" + pastEofEnd);
        assertEquals(RestStatus.REQUESTED_RANGE_NOT_SATISFIED.getStatus(), unsatisfiable.responseCode);

        // Missing object: MockGcsBlobStore.getBlob throws BlobNotFoundException, dispatcher catch maps to 404.
        final var missing = executeXmlApi(handler, "GET", bucket, "does-not-exist");
        assertEquals(RestStatus.NOT_FOUND.getStatus(), missing.responseCode);
    }

    private static RawResponse executeXmlApi(GoogleCloudStorageHttpHandler handler, String method, String bucket, String key) {
        return executeXmlApi(handler, method, bucket, key, null);
    }

    private static RawResponse executeXmlApi(
        GoogleCloudStorageHttpHandler handler,
        String method,
        String bucket,
        String key,
        @Nullable String rangeHeaderValue
    ) {
        final var headers = rangeHeaderValue != null ? Headers.of("Range", rangeHeaderValue) : TestHttpExchange.EMPTY_HEADERS;
        // URLEncoder is form-encoded; for a path segment we have to fix up '+' (space) so the handler's
        // URLDecoder.decode round-trips correctly. Bucket is constrained to be percent-safe by GCS naming
        // rules so it is left as-is.
        final var encodedKey = URLEncoder.encode(key, StandardCharsets.UTF_8).replace("+", "%20");
        final var exchange = new TestHttpExchange(method, "/" + bucket + "/" + encodedKey, BytesArray.EMPTY, headers);
        try {
            handler.handle(exchange);
        } catch (IOException e) {
            fail(e);
        }
        return new RawResponse(exchange.getResponseCode(), exchange.getResponseBodyContents(), exchange.getResponseHeaders());
    }

    /** Captures the full handler response without the {@link #handleRequest} header allow-list filter. */
    private record RawResponse(int responseCode, BytesReference body, Headers headers) {}

    public void testResumableUpload() {
        final var bucket = randomIdentifier();
        final var handler = new GoogleCloudStorageHttpHandler(bucket, ListFieldsMode.OPTIONAL);
        final var blobName = randomIdentifier("blob_name_");

        final var createUploadResponse = handleRequest(
            handler,
            "POST",
            "/upload/storage/v1/b/" + bucket + "/?uploadType=resumable&name=" + blobName
        );
        final var locationHeader = createUploadResponse.headers.getFirst("Location");
        final var sessionURI = locationHeader.substring(locationHeader.indexOf(HOST) + HOST.length());
        assertEquals(RestStatus.OK, createUploadResponse.restStatus());

        // status check
        assertEquals(
            new TestHttpResponse(RESUME_INCOMPLETE, TestHttpExchange.EMPTY_HEADERS),
            handleRequest(handler, "PUT", sessionURI, BytesArray.EMPTY, contentRangeHeader(null, null, null))
        );

        final var part1 = randomAlphaOfLength(50);
        final var uploadPart1Response = handleRequest(handler, "PUT", sessionURI, part1, contentRangeHeader(0, 50, null));
        assertEquals(new TestHttpResponse(RESUME_INCOMPLETE, rangeHeader(0, 49)), uploadPart1Response);

        // status check
        assertEquals(
            new TestHttpResponse(RESUME_INCOMPLETE, rangeHeader(0, 49)),
            handleRequest(handler, "PUT", sessionURI, BytesArray.EMPTY, contentRangeHeader(null, null, null))
        );

        final var part2 = randomAlphaOfLength(50);
        final var uploadPart2Response = handleRequest(handler, "PUT", sessionURI, part2, contentRangeHeader(50, 99, null));
        assertEquals(new TestHttpResponse(RESUME_INCOMPLETE, rangeHeader(0, 99)), uploadPart2Response);

        // incomplete upload should not be visible yet
        assertEquals(NOT_FOUND, getBlobContents(handler, bucket, blobName, null, null).restStatus());

        final var part3 = randomAlphaOfLength(30);
        final var uploadPart3Response = handleRequest(handler, "PUT", sessionURI, part3, contentRangeHeader(100, 129, 130));
        assertEquals(new TestHttpResponse(RestStatus.OK, rangeHeader(0, 129)), uploadPart3Response);

        // status check
        assertEquals(
            new TestHttpResponse(RestStatus.OK, rangeHeader(0, 129)),
            handleRequest(handler, "PUT", sessionURI, BytesArray.EMPTY, contentRangeHeader(null, null, null))
        );

        // complete upload should be visible now

        // can download contents
        assertEquals(
            new TestHttpResponse(RestStatus.OK, part1 + part2 + part3),
            handleRequest(handler, "GET", "/download/storage/v1/b/" + bucket + "/o/" + blobName)
        );

        // can see in listing
        assertJsonResponseBody(
            new TestHttpResponse(RestStatus.OK, Strings.format("""
                {"kind":"storage#objects","items":[{"kind":"storage#object","bucket":"%s","name":"%s","id":"%s","size":"130",\
                "generation":"1","updated":"2024-01-01T00:00:00.000Z"}],"prefixes":[]}""", bucket, blobName, blobName)),
            handleRequest(handler, "GET", "/storage/v1/b/" + bucket + "/o")
        );

        // can get metadata
        assertJsonResponseBody(
            new TestHttpResponse(RestStatus.OK, Strings.format("""
                {"kind":"storage#object","bucket":"%s","name":"%s","id":"%s","size":"130","generation":"1",\
                "updated":"2024-01-01T00:00:00.000Z"}""", bucket, blobName, blobName)),
            handleRequest(handler, "GET", "/storage/v1/b/" + bucket + "/o/" + blobName)
        );
    }

    public void testMultipartUploadWithPlainBody() {
        final var bucket = randomIdentifier();
        final var handler = new GoogleCloudStorageHttpHandler(bucket, ListFieldsMode.OPTIONAL);
        final var blobName = randomIdentifier("blob_name_");
        final var bytes = randomBytesReference(randomIntBetween(100, 5_000));

        assertEquals(RestStatus.OK, executeMultipartUpload(handler, bucket, blobName, bytes, null).restStatus());

        final var response = getBlobContents(handler, bucket, blobName, null, null);
        assertEquals(RestStatus.OK, response.restStatus());
        assertEquals(bytes, response.body());
    }

    public void testMultipartUploadWithCompressedBodyFails() {
        final var bucket = randomIdentifier();
        final var handler = new GoogleCloudStorageHttpHandler(bucket, ListFieldsMode.OPTIONAL);
        final var blobName = randomIdentifier("blob_name_");
        final var bytes = randomBytesReference(randomIntBetween(100, 5_000));

        final var error = expectThrows(AssertionError.class, () -> executeMultipartUpload(handler, bucket, blobName, bytes, null, true));
        assertTrue(error.getMessage(), error.getMessage().contains("must not be compressed"));
    }

    public void testIfGenerationMatch_MultipartUpload() {
        final var bucket = randomIdentifier();
        final var handler = new GoogleCloudStorageHttpHandler(bucket, ListFieldsMode.OPTIONAL);
        final var blobName = randomIdentifier("blob_name_");

        assertEquals(
            RestStatus.OK,
            executeUpload(handler, bucket, blobName, randomBytesReference(randomIntBetween(100, 5_000)), null).restStatus()
        );

        // update, matched generation
        assertEquals(
            RestStatus.OK,
            executeMultipartUpload(
                handler,
                bucket,
                blobName,
                randomBytesReference(randomIntBetween(100, 5_000)),
                getCurrentGeneration(handler, bucket, blobName)
            ).restStatus()
        );

        // update, mismatched generation
        assertEquals(
            RestStatus.PRECONDITION_FAILED,
            executeMultipartUpload(
                handler,
                bucket,
                blobName,
                randomBytesReference(randomIntBetween(100, 5_000)),
                randomValueOtherThan(getCurrentGeneration(handler, bucket, blobName), ESTestCase::randomNonNegativeLong)
            ).restStatus()
        );

        // update, no generation
        assertEquals(
            RestStatus.OK,
            executeMultipartUpload(handler, bucket, blobName, randomBytesReference(randomIntBetween(100, 5_000)), null).restStatus()
        );

        // update, zero generation
        assertEquals(
            RestStatus.PRECONDITION_FAILED,
            executeMultipartUpload(handler, bucket, blobName, randomBytesReference(randomIntBetween(100, 5_000)), 0L).restStatus()
        );

        // new file, zero generation
        assertEquals(
            RestStatus.OK,
            executeMultipartUpload(handler, bucket, blobName + "/new/1", randomBytesReference(randomIntBetween(100, 5_000)), 0L)
                .restStatus()
        );

        // new file, non-zero generation
        assertEquals(
            RestStatus.PRECONDITION_FAILED,
            executeMultipartUpload(
                handler,
                bucket,
                blobName + "/new/2",
                randomBytesReference(randomIntBetween(100, 5_000)),
                randomLongBetween(1, Long.MAX_VALUE)
            ).restStatus()
        );
    }

    public void testIfGenerationMatch_ResumableUpload() {
        final var bucket = randomIdentifier();
        final var handler = new GoogleCloudStorageHttpHandler(bucket, ListFieldsMode.OPTIONAL);
        final var blobName = randomIdentifier("blob_name_");

        assertEquals(
            RestStatus.OK,
            executeUpload(handler, bucket, blobName, randomBytesReference(randomIntBetween(100, 5_000)), null).restStatus()
        );

        // update, matched generation
        assertEquals(
            RestStatus.OK,
            executeResumableUpload(
                handler,
                bucket,
                blobName,
                randomBytesReference(randomIntBetween(100, 5_000)),
                getCurrentGeneration(handler, bucket, blobName)
            ).restStatus()
        );

        // update, mismatched generation
        assertEquals(
            RestStatus.PRECONDITION_FAILED,
            executeResumableUpload(
                handler,
                bucket,
                blobName,
                randomBytesReference(randomIntBetween(100, 5_000)),
                randomValueOtherThan(getCurrentGeneration(handler, bucket, blobName), ESTestCase::randomNonNegativeLong)
            ).restStatus()
        );

        // update, no generation
        assertEquals(
            RestStatus.OK,
            executeResumableUpload(handler, bucket, blobName, randomBytesReference(randomIntBetween(100, 5_000)), null).restStatus()
        );

        // update, zero generation
        assertEquals(
            RestStatus.PRECONDITION_FAILED,
            executeResumableUpload(handler, bucket, blobName, randomBytesReference(randomIntBetween(100, 5_000)), 0L).restStatus()
        );

        // new file, zero generation
        assertEquals(
            RestStatus.OK,
            executeResumableUpload(handler, bucket, blobName + "/new/1", randomBytesReference(randomIntBetween(100, 5_000)), 0L)
                .restStatus()
        );

        // new file, non-zero generation
        assertEquals(
            RestStatus.PRECONDITION_FAILED,
            executeResumableUpload(
                handler,
                bucket,
                blobName + "/new/2",
                randomBytesReference(randomIntBetween(100, 5_000)),
                randomLongBetween(1, Long.MAX_VALUE)
            ).restStatus()
        );
    }

    public void testIfGenerationMatch_GetObject() {
        final var bucket = randomIdentifier();
        final var handler = new GoogleCloudStorageHttpHandler(bucket, ListFieldsMode.OPTIONAL);
        final var blobName = randomIdentifier("blob_name_");

        assertEquals(
            RestStatus.OK,
            executeUpload(handler, bucket, blobName, randomBytesReference(randomIntBetween(100, 5_000)), null).restStatus()
        );

        final long currentGeneration = getCurrentGeneration(handler, bucket, blobName);

        // Get contents, matching generation
        assertEquals(RestStatus.OK, getBlobContents(handler, bucket, blobName, currentGeneration, null).restStatus());

        // Get contents, mismatched generation
        assertEquals(
            RestStatus.PRECONDITION_FAILED,
            getBlobContents(handler, bucket, blobName, randomValueOtherThan(currentGeneration, ESTestCase::randomNonNegativeLong), null)
                .restStatus()
        );

        // Get metadata, matching generation
        assertEquals(RestStatus.OK, getBlobMetadata(handler, bucket, blobName, currentGeneration).restStatus());

        // Get metadata, mismatched generation
        assertEquals(
            RestStatus.PRECONDITION_FAILED,
            getBlobMetadata(handler, bucket, blobName, randomValueOtherThan(currentGeneration, ESTestCase::randomNonNegativeLong))
                .restStatus()
        );
    }

    public void testListObjectsWithPrefix() {
        final var bucket = randomIdentifier();
        final var handler = new GoogleCloudStorageHttpHandler(bucket, ListFieldsMode.OPTIONAL);

        final int numberOfFiles = randomIntBetween(1, 100);
        final int numberWithMatchingPrefix = randomIntBetween(0, numberOfFiles);
        final String prefix = randomIdentifier();

        // Create expected state
        for (int i = 0; i < numberOfFiles; i++) {
            final String blobName;
            if (i < numberWithMatchingPrefix) {
                blobName = prefix + "blob_name_" + i;
            } else {
                final String nonMatchingPrefix = randomValueOtherThan(prefix, ESTestCase::randomIdentifier);
                blobName = nonMatchingPrefix + "blob_name_" + i;
            }
            assertEquals(
                RestStatus.OK,
                executeUpload(handler, bucket, blobName, randomBytesReference(randomIntBetween(100, 5_000)), null).restStatus()
            );
        }

        TestHttpResponse response = listBlobs(handler, bucket, prefix, null);
        assertEquals(RestStatus.OK, response.restStatus());

        XContentTestUtils.JsonMapView jsonMapView = XContentTestUtils.createJsonMapView(
            new ByteArrayInputStream(BytesReference.toBytes(response.body()))
        );
        assertEquals(numberWithMatchingPrefix, ((List<?>) jsonMapView.get("items")).size());
    }

    public void testListObjectsWithPrefixAndDelimiter() {
        final var bucket = randomIdentifier();
        final var handler = new GoogleCloudStorageHttpHandler(bucket, ListFieldsMode.OPTIONAL);
        final var delimiter = randomFrom("/", ".", "+", "\\");
        final var prefix = randomBoolean() ? "" : randomIdentifier() + delimiter;

        final int numberOfFiles = randomIntBetween(1, 100);
        final int numberWithDelimiter = randomIntBetween(0, numberOfFiles);

        // Create expected state
        final Set<String> topLevelDirectories = new HashSet<>();
        for (int i = 0; i < numberOfFiles; i++) {
            final String blobName;
            if (i < numberWithDelimiter) {
                final String directory = randomAlphaOfLength(3);
                blobName = directory + delimiter + "blob_name_" + i;
                topLevelDirectories.add(directory + delimiter);
            } else {
                blobName = randomIdentifier() + "_blob_name_" + i;
            }
            assertEquals(
                RestStatus.OK,
                executeUpload(handler, bucket, prefix + blobName, randomBytesReference(randomIntBetween(100, 5_000)), null).restStatus()
            );
        }

        final TestHttpResponse response = listBlobs(handler, bucket, prefix, delimiter);
        assertEquals(RestStatus.OK, response.restStatus());

        XContentTestUtils.JsonMapView jsonMapView = XContentTestUtils.createJsonMapView(
            new ByteArrayInputStream(BytesReference.toBytes(response.body()))
        );
        assertEquals(numberOfFiles - numberWithDelimiter, ((List<?>) jsonMapView.get("items")).size());
        assertEquals(
            topLevelDirectories.stream().map(d -> prefix + d).collect(Collectors.toSet()),
            new HashSet<>(jsonMapView.get("prefixes"))
        );
    }

    /**
     * Tests the example from <a href="https://cloud.google.com/storage/docs/json_api/v1/objects/list">The docs</a>
     */
    public void testListObjectsExampleFromDocumentation() {
        final var bucket = randomIdentifier();
        final var handler = new GoogleCloudStorageHttpHandler(bucket, ListFieldsMode.OPTIONAL);

        Stream.of("a/b", "a/c", "d", "e", "e/f", "e/g/h")
            .forEach(
                path -> assertEquals(
                    RestStatus.OK,
                    executeUpload(handler, bucket, path, randomBytesReference(randomIntBetween(100, 5_000)), null).restStatus()
                )
            );

        TestHttpResponse response = listBlobs(handler, bucket, null, "/");
        assertEquals(RestStatus.OK, response.restStatus());
        XContentTestUtils.JsonMapView jsonMapView = XContentTestUtils.createJsonMapView(
            new ByteArrayInputStream(BytesReference.toBytes(response.body()))
        );
        assertEquals(
            Set.of("d", "e"),
            ((List<?>) jsonMapView.get("items")).stream().map(i -> ((Map<?, ?>) i).get("name")).collect(Collectors.toSet())
        );
        assertEquals(Set.of("a/", "e/"), new HashSet<>(jsonMapView.get("prefixes")));

        response = listBlobs(handler, bucket, "e/", "/");
        assertEquals(RestStatus.OK, response.restStatus());
        jsonMapView = XContentTestUtils.createJsonMapView(new ByteArrayInputStream(BytesReference.toBytes(response.body())));
        assertEquals(
            Set.of("e/f"),
            ((List<?>) jsonMapView.get("items")).stream().map(i -> ((Map<?, ?>) i).get("name")).collect(Collectors.toSet())
        );
        // note this differs from the example, but third party test indicates this is what we get back
        assertEquals(Set.of("e/g/"), new HashSet<>(jsonMapView.get("prefixes")));
    }

    public void testListObjectsWithFieldMask() {
        final var bucket = randomIdentifier();
        final var handler = new GoogleCloudStorageHttpHandler(bucket, ListFieldsMode.OPTIONAL);

        final Set<String> blobNames = Set.of("a/b", "c", "d", "e");
        blobNames.forEach(
            path -> assertEquals(
                RestStatus.OK,
                executeUpload(handler, bucket, path, randomBytesReference(randomIntBetween(100, 5_000)), null).restStatus()
            )
        );

        // exactly what the Java client sends for BlobListOption.fields(NAME, SIZE)
        XContentTestUtils.JsonMapView listing = listBlobsWithFields(
            handler,
            bucket,
            "/",
            null,
            "nextPageToken,prefixes,items/bucket,items/name,items/size",
            null
        );
        assertNull(listing.get("kind"));
        assertEquals(Set.of("a/"), new HashSet<>(listing.get("prefixes")));
        final List<?> items = listing.get("items");
        assertEquals(Set.of("c", "d", "e"), items.stream().map(i -> ((Map<?, ?>) i).get("name")).collect(Collectors.toSet()));
        for (Object item : items) {
            assertEquals(Set.of("bucket", "name", "size"), ((Map<?, ?>) item).keySet());
        }

        // paging still works with the mask, because it keeps the page token
        final Set<String> pagedNames = new HashSet<>();
        String pageToken = null;
        do {
            listing = listBlobsWithFields(handler, bucket, null, 1, "nextPageToken,prefixes,items/bucket,items/name,items/size", pageToken);
            for (Object item : (List<?>) listing.get("items")) {
                assertEquals(Set.of("bucket", "name", "size"), ((Map<?, ?>) item).keySet());
                pagedNames.add((String) ((Map<?, ?>) item).get("name"));
            }
            pageToken = listing.get("nextPageToken");
        } while (pageToken != null);
        assertEquals(blobNames, pagedNames);
    }

    public void testSupportedListFields() {
        // for any other mask, failAndThrow fails the whole test from another thread, so expectThrows can't check it; test the rule directly
        assertTrue(GoogleCloudStorageHttpHandler.isSupportedListFields(null, ListFieldsMode.OPTIONAL));
        assertFalse(GoogleCloudStorageHttpHandler.isSupportedListFields(null, ListFieldsMode.REQUIRED));
        for (ListFieldsMode mode : ListFieldsMode.values()) {
            assertTrue(
                GoogleCloudStorageHttpHandler.isSupportedListFields("nextPageToken,prefixes,items/bucket,items/name,items/size", mode)
            );
            assertTrue(
                GoogleCloudStorageHttpHandler.isSupportedListFields("items/size,items/name,items/bucket,prefixes,nextPageToken", mode)
            );
            for (String fields : List.of(
                "*",
                "",
                "items/name",
                "nextPageToken,items/name",
                "nextPageToken,prefixes,items/bucket,items/name,items/size,items/updated",
                "nextPageToken,prefixes,items/bucket,items/name,items/size,",
                "nextPageToken,prefixes,items(bucket,name,size)"
            )) {
                assertFalse(fields, GoogleCloudStorageHttpHandler.isSupportedListFields(fields, mode));
            }
        }
    }

    private static XContentTestUtils.JsonMapView listBlobsWithFields(
        GoogleCloudStorageHttpHandler handler,
        String bucket,
        @Nullable String delimiter,
        @Nullable Integer maxResults,
        String fields,
        @Nullable String pageToken
    ) {
        final TestHttpResponse response = handleRequest(
            handler,
            "GET",
            "/storage/v1/b/"
                + bucket
                + "/o"
                + generateQueryString("delimiter", delimiter, "maxResults", maxResults, "fields", fields, "pageToken", pageToken)
        );
        assertEquals(RestStatus.OK, response.restStatus());
        return XContentTestUtils.createJsonMapView(new ByteArrayInputStream(BytesReference.toBytes(response.body())));
    }

    public void testMethodBucketObjectPattern() {
        final var inputs = new String[] {
            "DELETE http://host/storage/v1/b/bucket/o/test/tests-vQzflxz2Swa_bhmlM6gtyA/data-DxS0qi-A.dat?generation=1 HTTP/1.1",
            "DELETE http://host:49177/storage/v1/b/bucket/o/test/tests-vQzflxz2Swa_bhmlM6gtyA/data-DxS0qi-A.dat?generation=1",
            "DELETE http://127.0.0.1:49177/storage/v1/b/bucket/o/test/tests-vQzflxz2Swa_bhmlM6gtyA/data-DxS0qi-A.dat HTTP/1.1",
            "DELETE http://127.0.0.1:49177/storage/v1/b/bucket/o/test/tests-vQzflxz2Swa_bhmlM6gtyA/data-DxS0qi-A.dat", };
        for (var in : inputs) {
            final var m = GoogleCloudStorageHttpHandler.METHOD_BUCKET_OBJECT_PATTERN.matcher(in);
            assertTrue(in, m.find());
            assertEquals("DELETE", m.group("method"));
            assertEquals("bucket", m.group("bucket"));
            assertEquals("test/tests-vQzflxz2Swa_bhmlM6gtyA/data-DxS0qi-A.dat", m.group("object"));
        }
    }

    private static TestHttpResponse executeUpload(
        GoogleCloudStorageHttpHandler handler,
        String bucket,
        String blobName,
        BytesReference bytes,
        Long ifGenerationMatch
    ) {
        if (randomBoolean()) {
            return executeResumableUpload(handler, bucket, blobName, bytes, ifGenerationMatch);
        } else {
            return executeMultipartUpload(handler, bucket, blobName, bytes, ifGenerationMatch);
        }
    }

    private static TestHttpResponse executeResumableUpload(
        GoogleCloudStorageHttpHandler handler,
        String bucket,
        String blobName,
        BytesReference bytes,
        Long ifGenerationMatch
    ) {
        assert bytes.length() >= 2 : "We can't split anything smaller than two";
        final var createUploadResponse = handleRequest(
            handler,
            "POST",
            "/upload/storage/v1/b/"
                + bucket
                + "/"
                + generateQueryString("uploadType", "resumable", "name", blobName, "ifGenerationMatch", ifGenerationMatch)
        );
        final var locationHeader = createUploadResponse.headers.getFirst("Location");
        final var sessionURI = locationHeader.substring(locationHeader.indexOf(HOST) + HOST.length());
        assertEquals(RestStatus.OK, createUploadResponse.restStatus());

        final int partBoundary = randomIntBetween(1, bytes.length() - 1);
        final var part1 = bytes.slice(0, partBoundary);
        final var uploadPart1Response = handleRequest(handler, "PUT", sessionURI, part1, contentRangeHeader(0, partBoundary - 1, null));
        assertEquals(RESUME_INCOMPLETE, uploadPart1Response.status());

        final var part2 = bytes.slice(partBoundary, bytes.length() - partBoundary);
        return handleRequest(handler, "PUT", sessionURI, part2, contentRangeHeader(partBoundary, bytes.length() - 1, bytes.length()));
    }

    private static TestHttpResponse executeMultipartUpload(
        GoogleCloudStorageHttpHandler handler,
        String bucket,
        String blobName,
        BytesReference bytes,
        Long ifGenerationMatch
    ) {
        return executeMultipartUpload(handler, bucket, blobName, bytes, ifGenerationMatch, false);
    }

    private static TestHttpResponse executeMultipartUpload(
        GoogleCloudStorageHttpHandler handler,
        String bucket,
        String blobName,
        BytesReference bytes,
        Long ifGenerationMatch,
        boolean gzip
    ) {
        var headers = new Headers();
        // multipart upload is required to provide boundary header
        var boundary = newMultipartBoundary();
        headers.put("Content-Type", List.of("multipart/related; boundary=" + boundary));
        if (gzip) {
            headers.put("Content-Encoding", List.of("gzip"));
        }
        return handleRequest(
            handler,
            "POST",
            "/upload/storage/v1/b/" + bucket + "/" + generateQueryString("uploadType", "multipart", "ifGenerationMatch", ifGenerationMatch),
            createMultipartUploadBody(bucket, blobName, bytes, boundary, gzip),
            headers
        );
    }

    private static TestHttpResponse getBlobContents(
        GoogleCloudStorageHttpHandler handler,
        String bucket,
        String blobName,
        @Nullable Long ifGenerationMatch,
        @Nullable HttpHeaderParser.Range range
    ) {
        return handleRequest(
            handler,
            "GET",
            "/download/storage/v1/b/" + bucket + "/o/" + blobName + generateQueryString("ifGenerationMatch", ifGenerationMatch),
            BytesArray.EMPTY,
            range != null ? Headers.of("Range", range.headerString()) : TestHttpExchange.EMPTY_HEADERS
        );
    }

    private static TestHttpResponse getBlobMetadata(
        GoogleCloudStorageHttpHandler handler,
        String bucket,
        String blobName,
        @Nullable Long ifGenerationMatch
    ) {
        return handleRequest(
            handler,
            "GET",
            "/storage/v1/b/" + bucket + "/o/" + blobName + generateQueryString("ifGenerationMatch", ifGenerationMatch)
        );
    }

    private static long getCurrentGeneration(GoogleCloudStorageHttpHandler handler, String bucket, String blobName) {
        final TestHttpResponse blobMetadata = getBlobMetadata(handler, bucket, blobName, null);
        assertEquals(RestStatus.OK, blobMetadata.restStatus());
        final Matcher matcher = GENERATION_PATTERN.matcher(blobMetadata.body.utf8ToString());
        assertTrue(matcher.find());
        return Long.parseLong(matcher.group(1));
    }

    private static TestHttpResponse listBlobs(GoogleCloudStorageHttpHandler handler, String bucket, String prefix, String delimiter) {
        return handleRequest(
            handler,
            "GET",
            "/storage/v1/b/" + bucket + "/o" + generateQueryString("prefix", prefix, "delimiter", delimiter)
        );
    }

    private static void assertJsonResponseBody(TestHttpResponse expected, TestHttpResponse actual) {
        assertEquals(expected.status(), actual.status());
        assertEquals(normalizeUpdated(expected.body().utf8ToString()), normalizeUpdated(actual.body().utf8ToString()));
    }

    private static String normalizeUpdated(String json) {
        return json.replaceAll("\"updated\":\"[^\"]+\"", "\"updated\":\"*\"");
    }

    private record TestHttpResponse(int status, BytesReference body, Headers headers) {
        TestHttpResponse(RestStatus status, BytesReference body, Headers headers) {
            this(status.getStatus(), body, headers);
        }

        TestHttpResponse(RestStatus status, String body) {
            this(status.getStatus(), new BytesArray(body.getBytes(StandardCharsets.UTF_8)), TestHttpExchange.EMPTY_HEADERS);
        }

        TestHttpResponse(RestStatus status, Headers headers) {
            this(status.getStatus(), BytesArray.EMPTY, headers);
        }

        TestHttpResponse(int statusCode, Headers headers) {
            this(statusCode, BytesArray.EMPTY, headers);
        }

        RestStatus restStatus() {
            return requireNonNull(RestStatus.fromCode(status));
        }

        @Override
        public String toString() {
            return "TestHttpResponse{" + "status=" + status + ", body={size=" + body.utf8ToString() + "}, headers=" + headers + '}';
        }
    }

    private static TestHttpResponse handleRequest(GoogleCloudStorageHttpHandler handler, String method, String uri) {
        return handleRequest(handler, method, uri, "");
    }

    private static TestHttpResponse handleRequest(GoogleCloudStorageHttpHandler handler, String method, String uri, String requestBody) {
        return handleRequest(handler, method, uri, new BytesArray(requestBody.getBytes(StandardCharsets.UTF_8)));
    }

    private static TestHttpResponse handleRequest(
        GoogleCloudStorageHttpHandler handler,
        String method,
        String uri,
        String requestBody,
        Headers headers
    ) {
        return handleRequest(handler, method, uri, new BytesArray(requestBody.getBytes(StandardCharsets.UTF_8)), headers);
    }

    private static TestHttpResponse handleRequest(
        GoogleCloudStorageHttpHandler handler,
        String method,
        String uri,
        BytesReference requestBody
    ) {
        return handleRequest(handler, method, uri, requestBody, TestHttpExchange.EMPTY_HEADERS);
    }

    private static TestHttpResponse handleRequest(
        GoogleCloudStorageHttpHandler handler,
        String method,
        String uri,
        BytesReference requestBody,
        Headers requestHeaders
    ) {
        final var httpExchange = new TestHttpExchange(method, uri, requestBody, requestHeaders);
        try {
            handler.handle(httpExchange);
        } catch (IOException e) {
            fail(e);
        }
        assertNotEquals(0, httpExchange.getResponseCode());
        final var responseHeaders = new Headers();
        httpExchange.getResponseHeaders().forEach((header, values) -> {
            // com.sun.net.httpserver.Headers.Headers() normalize keys
            if ("Range".equals(header) || "Content-range".equals(header) || "Location".equals(header)) {
                responseHeaders.put(header, List.copyOf(values));
            }
        });
        return new TestHttpResponse(httpExchange.getResponseCode(), httpExchange.getResponseBodyContents(), responseHeaders);
    }

    /**
     * Generate a query string for the given parameters
     *
     * @param parameters The query parameters as alternating key, value pairs
     * @return The query string including all parameters with a non-null value (e.g.
     */
    public static String generateQueryString(Object... parameters) {
        if (parameters.length % 2 != 0) {
            final String message = "Parameters must be represented as alternating key, value pairs";
            assert false : message;
            throw new IllegalArgumentException(message);
        }
        final StringBuilder builder = new StringBuilder();
        for (int i = 0; i < parameters.length; i += 2) {
            final String key = String.valueOf(requireNonNull(parameters[i], "Parameter names must be non-null strings"));
            final Object value = parameters[i + 1];
            if (value != null) {
                if (builder.isEmpty() == false) {
                    builder.append("&");
                }
                builder.append(key).append("=").append(URLEncoder.encode(String.valueOf(value), StandardCharsets.UTF_8));
            }
        }
        if (builder.isEmpty() == false) {
            return "?" + builder;
        }
        return "";
    }

    private static Headers contentRangeHeader(@Nullable Integer startInclusive, @Nullable Integer endInclusive, @Nullable Integer limit) {
        final String rangeString = startInclusive != null && endInclusive != null ? startInclusive + "-" + endInclusive : "*";
        final String limitString = limit == null ? "*" : limit.toString();
        return Headers.of("Content-Range", "bytes " + rangeString + "/" + limitString);
    }

    private static Headers rangeHeader(long start, long end) {
        return Headers.of("Range", Strings.format("bytes=%d-%d", start, end));
    }

    private static String newMultipartBoundary() {
        return "__END_OF_PART__" + randomUUID();
    }

    private static BytesReference createMultipartUploadBody(
        String bucketName,
        String path,
        BytesReference content,
        String boundary,
        boolean gzip
    ) {
        final String metadataString = Strings.format("{\"bucket\":\"%s\", \"name\":\"%s\"}", bucketName, path);
        final String headerStr = """
            --$boundary
            Content-Length: $metadata-length
            Content-Type: application/json; charset=UTF-8
            content-transfer-encoding: binary

            $metadata
            --$boundary
            Content-Type: application/octet-stream
            content-transfer-encoding: binary

            """.replace("\n", "\r\n")
            .replace("$boundary", boundary)
            .replace("$metadata-length", Integer.toString(metadataString.length()))
            .replace("$metadata", metadataString);
        final BytesReference header = new BytesArray(headerStr.getBytes(StandardCharsets.UTF_8));
        final BytesReference footer = new BytesArray("""

            --$boundary--
            """.replace("\n", "\r\n").replace("$boundary", boundary));
        final BytesReference body = CompositeBytesReference.of(header, content, footer);
        if (gzip == false) {
            return body;
        }
        final ByteArrayOutputStream out = new ByteArrayOutputStream();
        try (GZIPOutputStream gzipOutputStream = new GZIPOutputStream(out)) {
            gzipOutputStream.write(BytesReference.toBytes(body));
        } catch (IOException e) {
            fail(e);
        }
        return new BytesArray(out.toByteArray());
    }

    private static String createBatchDeleteRequest(String bucketName, String boundary, String... paths) {
        final String deleteRequestTemplate = """
            DELETE %s/storage/v1/b/%s/o/%s HTTP/1.1
            Authorization: Bearer foo
            x-goog-api-client: gl-java/23.0.0 gdcl/2.1.1 mac-os-x/15.2


            """;
        final String partTemplate = """
            --$boundary
            Content-Length: %d
            Content-Type: application/http
            content-id: %d
            content-transfer-encoding: binary

            %s
            """.replace("\n", "\r\n").replace("$boundary", boundary);
        StringBuilder builder = new StringBuilder();
        AtomicInteger contentId = new AtomicInteger();
        Arrays.stream(paths).forEach(p -> {
            final String deleteRequest = Strings.format(deleteRequestTemplate, HOST, bucketName, p);
            final String part = Strings.format(partTemplate, deleteRequest.length(), contentId.incrementAndGet(), deleteRequest);
            builder.append(part);
        });
        builder.append("--").append(boundary).append("--");
        return builder.toString();
    }

    public static final List<RestStatus> DELETE_STATUSES = List.of(
        NO_CONTENT,
        NOT_FOUND,
        REQUEST_TIMEOUT,
        TOO_MANY_REQUESTS,
        INTERNAL_SERVER_ERROR,
        BAD_GATEWAY,
        SERVICE_UNAVAILABLE,
        GATEWAY_TIMEOUT
    );

    private static final String BATCH_RESPONSE_ITEM_TEMPLATE = """
        --$boundary
        content-type: application/http
        content-id: response-1

        $content
        --$boundary--""";

    // batch item deletion is randomized, here we produce all possible outcomes for template above
    private static List<TestHttpResponse> batchDeleteItemVariants(String boundary) {
        return DELETE_STATUSES.stream()
            .map(GoogleCloudStorageHttpHandler::deleteItemStatusToHttpContent)
            .map(content -> BATCH_RESPONSE_ITEM_TEMPLATE.replace("\n", "\r\n").replace("$boundary", boundary).replace("$content", content))
            .map(content -> new TestHttpResponse(OK, content))
            .toList();
    }

    private static class TestHttpExchange extends HttpExchange {

        private static final Headers EMPTY_HEADERS = new Headers();

        private final String method;
        private final URI uri;
        private final BytesReference requestBody;
        private final Headers requestHeaders;

        private final Headers responseHeaders = new Headers();
        private final BytesStreamOutput responseBody = new BytesStreamOutput();
        private int responseCode;

        TestHttpExchange(String method, String uri, BytesReference requestBody, Headers requestHeaders) {
            this.method = method;
            this.uri = URI.create(uri);
            this.requestBody = requestBody;
            this.requestHeaders = new Headers(requestHeaders);
            this.requestHeaders.add("Host", HOST);
        }

        @Override
        public Headers getRequestHeaders() {
            return requestHeaders;
        }

        @Override
        public Headers getResponseHeaders() {
            return responseHeaders;
        }

        @Override
        public URI getRequestURI() {
            return uri;
        }

        @Override
        public String getRequestMethod() {
            return method;
        }

        @Override
        public HttpContext getHttpContext() {
            return null;
        }

        @Override
        public void close() {}

        @Override
        public InputStream getRequestBody() {
            try {
                return requestBody.streamInput();
            } catch (IOException e) {
                throw new AssertionError(e);
            }
        }

        @Override
        public OutputStream getResponseBody() {
            return responseBody;
        }

        @Override
        public void sendResponseHeaders(int rCode, long responseLength) {
            this.responseCode = rCode;
        }

        @Override
        public InetSocketAddress getRemoteAddress() {
            return null;
        }

        @Override
        public int getResponseCode() {
            return responseCode;
        }

        public BytesReference getResponseBodyContents() {
            return responseBody.bytes();
        }

        @Override
        public InetSocketAddress getLocalAddress() {
            return null;
        }

        @Override
        public String getProtocol() {
            return "HTTP/1.1";
        }

        @Override
        public Object getAttribute(String name) {
            return null;
        }

        @Override
        public void setAttribute(String name, Object value) {
            fail("setAttribute not implemented");
        }

        @Override
        public void setStreams(InputStream i, OutputStream o) {
            fail("setStreams not implemented");
        }

        @Override
        public HttpPrincipal getPrincipal() {
            fail("getPrincipal not implemented");
            throw new UnsupportedOperationException("getPrincipal not implemented");
        }
    }
}
