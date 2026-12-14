/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql;

import org.apache.http.Header;
import org.apache.http.HttpEntity;
import org.apache.http.HttpResponse;
import org.apache.http.entity.ContentType;
import org.apache.http.entity.StringEntity;
import org.apache.http.nio.ContentDecoder;
import org.apache.http.nio.IOControl;
import org.apache.http.nio.protocol.HttpAsyncResponseConsumer;
import org.apache.http.protocol.HttpContext;
import org.apache.http.util.EntityUtils;
import org.elasticsearch.client.Request;
import org.elasticsearch.client.RequestOptions;
import org.elasticsearch.client.Response;
import org.elasticsearch.client.RestClient;
import org.elasticsearch.client.WarningsHandler;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentParserConfiguration;
import org.elasticsearch.xcontent.XContentType;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.hasKey;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.lessThanOrEqualTo;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.startsWith;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.fail;

/**
 * Shared utilities for testing the ES|QL streaming API ({@code POST /_query/stream}).
 * The main entry point is {@link #stream}, which drives a streaming NDJSON consumer
 * over a real HTTP connection, handing each complete line to a {@link StreamGate}.
 *
 * <p>A response is a columns line (a JSON object), one line per row (a JSON array) and a last line (a JSON object),
 * so a parsed line is a {@link Map} for the columns and last lines and a {@link List} for a row.</p>
 */
public final class EsqlStreamTestUtils {

    private EsqlStreamTestUtils() {}

    public enum Terminal {
        FOOTER,
        ERROR,
        NONE
    }

    public record StreamOutcome(
        Integer httpStatus,
        String contentType,
        List<Object> lines,
        Terminal terminal,
        long rowCount,
        Exception transportFailure,
        boolean truncated,
        boolean clientAborted
    ) {
        /** The last line if it is an object (the footer or the error), otherwise {@code null}. */
        public Map<String, Object> terminalLine() {
            if (lines.isEmpty() || lines.get(lines.size() - 1) instanceof Map == false) {
                return null;
            }
            return asObject(lines.get(lines.size() - 1));
        }

        public Map<String, Object> error() {
            Map<String, Object> last = terminalLine();
            if (last == null) {
                return null;
            }
            @SuppressWarnings("unchecked")
            Map<String, Object> err = (Map<String, Object>) last.get("error");
            return err;
        }

        public String errorType() {
            Map<String, Object> e = error();
            return e == null ? null : (String) e.get("type");
        }

        public boolean isPartial() {
            Map<String, Object> last = terminalLine();
            if (last == null) {
                return false;
            }
            return Boolean.TRUE.equals(last.get("is_partial"));
        }

        /** Every row line, in the order it arrived. */
        @SuppressWarnings("unchecked")
        public List<List<Object>> rows() {
            List<List<Object>> result = new ArrayList<>();
            for (Object line : lines) {
                if (line instanceof List<?> row) {
                    result.add((List<Object>) row);
                }
            }
            return result;
        }
    }

    @SuppressWarnings("unchecked")
    public static Map<String, Object> asObject(Object line) {
        assertThat("expected a JSON object line but got " + line, line, instanceOf(Map.class));
        return (Map<String, Object>) line;
    }

    /** Parses one NDJSON line: a {@link Map} for an object, a {@link List} for an array. */
    private static Object parseLine(String raw) throws IOException {
        try (XContentParser parser = XContentType.JSON.xContent().createParser(XContentParserConfiguration.EMPTY, raw)) {
            XContentParser.Token token = parser.nextToken();
            return switch (token) {
                // ordered, so nested objects (e.g. FLATTENED/_source values, which live inside row arrays) keep the server's key order
                // like the sync path
                case START_OBJECT -> parser.mapOrdered();
                case START_ARRAY -> parser.listOrderedMap();
                default -> throw new IllegalArgumentException("NDJSON line is neither an object nor an array: " + raw);
            };
        }
    }

    @FunctionalInterface
    public interface StreamGate {
        void onLine(int lineIndex, Object line, StreamControl control) throws IOException;
    }

    public interface StreamControl {
        void suspendInput();

        void requestInput();

        void abort() throws IOException;
    }

    public static StreamOutcome stream(RestClient client, String queryJsonBody, StreamGate gate, String... queryParams) throws Exception {
        return stream(client, new StringEntity(queryJsonBody, ContentType.APPLICATION_JSON), gate, queryParams);
    }

    /**
     * Like {@link #stream(RestClient, String, StreamGate, String...)} but takes a prebuilt request entity, so callers can send a
     * body in any XContent type (the streaming endpoint parses the body exactly like {@code /_query}).
     */
    public static StreamOutcome stream(RestClient client, HttpEntity body, StreamGate gate, String... queryParams) throws Exception {
        String path = "/_query/stream";
        if (queryParams.length > 0) {
            path += "?" + String.join("&", queryParams);
        }
        Request request = new Request("POST", path);
        request.setEntity(body);

        AtomicReference<StreamingNdjsonConsumer> consumerRef = new AtomicReference<>();
        request.setOptions(
            RequestOptions.DEFAULT.toBuilder().setWarningsHandler(WarningsHandler.PERMISSIVE).setHttpAsyncResponseConsumerFactory(() -> {
                StreamingNdjsonConsumer consumer = new StreamingNdjsonConsumer(gate);
                consumerRef.set(consumer);
                return consumer;
            }).build()
        );

        Exception transportFailure = null;
        try {
            client.performRequest(request);
        } catch (Exception e) {
            transportFailure = e;
        }

        StreamingNdjsonConsumer c = consumerRef.get();
        if (c == null) {
            return new StreamOutcome(null, null, List.of(), Terminal.NONE, 0, transportFailure, false, false);
        }
        return c.buildOutcome(transportFailure);
    }

    public static Response rawStream(RestClient client, String bodyJson, String... queryParams) throws IOException {
        Request request = streamRequest(bodyJson, queryParams);
        tolerateDefaultLimitWarning(request);
        return client.performRequest(request);
    }

    /**
     * As {@link #rawStream(RestClient, String, String...)}, but {@code warningsHandler} decides which HTTP warning headers fail the
     * request, instead of tolerating only the default limit warning. A warning raised while the query is planned is sent as a header,
     * as the headers go out before the stream starts.
     */
    public static Response rawStream(RestClient client, String bodyJson, WarningsHandler warningsHandler, String... queryParams)
        throws IOException {
        Request request = streamRequest(bodyJson, queryParams);
        request.setOptions(request.getOptions().toBuilder().setWarningsHandler(warningsHandler));
        return client.performRequest(request);
    }

    private static Request streamRequest(String bodyJson, String... queryParams) {
        String path = "/_query/stream";
        if (queryParams.length > 0) {
            path += "?" + String.join("&", queryParams);
        }
        Request request = new Request("POST", path);
        request.setJsonEntity(bodyJson);
        return request;
    }

    /** Parses a whole response body: a {@link Map} for each object line and a {@link List} for each row. */
    public static List<Object> parseNdjson(Response response) throws IOException {
        String body = EntityUtils.toString(response.getEntity(), StandardCharsets.UTF_8);
        List<Object> result = new ArrayList<>();
        for (String line : body.split("\n")) {
            if (line.isBlank() == false) {
                result.add(parseLine(line));
            }
        }
        return result;
    }

    public static final String DEFAULT_LIMIT_WARNING = "No limit defined, adding default limit of [1000]";

    public static void tolerateDefaultLimitWarning(Request request) {
        request.setOptions(request.getOptions().toBuilder().setWarningsHandler(warnings -> {
            List<String> unexpected = new ArrayList<>(warnings);
            unexpected.remove(DEFAULT_LIMIT_WARNING);
            return unexpected.isEmpty() == false;
        }));
    }

    public static void assertStreamInvariants(StreamOutcome outcome, boolean allowPartial, long limit) {
        if (outcome.httpStatus() == null) {
            assertNotNull("No HTTP status received and no transport-level failure — request vanished silently", outcome.transportFailure());
            return;
        }

        assertThat("Content-Type header must be present", outcome.contentType(), notNullValue());
        assertThat(
            "Content-Type was ["
                + outcome.contentType()
                + "] not NDJSON — the request was likely rejected upstream of EsqlStreamResponseListener"
                + " (strict body parse, auth, or RestController). httpStatus="
                + outcome.httpStatus()
                + ", firstLine="
                + (outcome.lines().isEmpty() ? "<none>" : outcome.lines().get(0)),
            outcome.contentType(),
            containsString("application/x-ndjson")
        );

        if (outcome.httpStatus() != 200) {
            assertThat(
                "Non-200 response must produce exactly one NDJSON line for HTTP status " + outcome.httpStatus(),
                outcome.lines(),
                hasSize(1)
            );
            Map<String, Object> errorLine = asObject(outcome.lines().get(0));
            assertThat("Non-200 response line must contain 'error'", errorLine, hasKey("error"));
            assertThat("Non-200 response line must contain 'status'", errorLine, hasKey("status"));
            int statusInBody = ((Number) errorLine.get("status")).intValue();
            if (statusInBody != outcome.httpStatus()) {
                fail("In-body 'status' " + statusInBody + " does not match HTTP status " + outcome.httpStatus());
            }
            assertThat("a pre-stream error is never complete", errorLine.get("complete"), equalTo(false));
            assertThat("a pre-stream error has sent no rows", ((Number) errorLine.get("next_offset")).longValue(), equalTo(0L));
            assertFalse("Body must not be truncated for a non-200 (pre-stream) error response", outcome.truncated());
            assertNoDisallowedErrorType(outcome);
            return;
        }

        List<Object> lines = outcome.lines();

        if (lines.isEmpty()) {
            if (outcome.clientAborted() == false && outcome.transportFailure() == null) {
                fail("200 response with no lines and no client abort or transport failure");
            }
            return;
        }

        Map<String, Object> columnsLine = asObject(lines.get(0));
        assertThat("First line must contain 'columns'", columnsLine, hasKey("columns"));
        assertThat(columnsLine, not(hasKey("took")));
        assertThat(columnsLine, not(hasKey("error")));

        int terminalIdx = -1;
        for (int i = 1; i < lines.size(); i++) {
            if (lines.get(i) instanceof List) {
                continue;
            }
            Map<String, Object> line = asObject(lines.get(i));
            assertThat("'columns' key must appear exactly once (line 0)", line, not(hasKey("columns")));
            if (line.containsKey("took") || line.containsKey("error")) {
                terminalIdx = i;
                break;
            }
            fail("Line " + i + " is neither a row nor a terminal line: " + line.keySet());
        }

        if (terminalIdx != -1) {
            assertThat("Lines appeared after the terminal line at index " + terminalIdx, lines, hasSize(terminalIdx + 1));
            assertFalse("Body must not be truncated after the terminal line", outcome.truncated());
            Map<String, Object> terminalLine = asObject(lines.get(terminalIdx));
            assertThat(
                "'next_offset' must be the number of rows that arrived before the terminal line",
                ((Number) terminalLine.get("next_offset")).longValue(),
                equalTo(outcome.rowCount())
            );
            assertThat(
                "'complete' must be true exactly when the response ended without an error",
                terminalLine.get("complete"),
                equalTo(terminalLine.containsKey("error") == false)
            );
        }

        if (outcome.terminal() == Terminal.NONE) {
            if (outcome.clientAborted() == false && outcome.transportFailure() == null) {
                fail("200 response ended with no terminal line and no client abort or transport failure — streaming protocol violation");
            }
        }

        if (outcome.terminal() == Terminal.FOOTER) {
            Map<String, Object> footer = outcome.terminalLine();
            assertThat("Footer must contain 'took'", footer, hasKey("took"));
            assertThat("Footer 'took' must be a Number", footer.get("took"), instanceOf(Number.class));
            if (outcome.isPartial() && allowPartial == false) {
                fail("is_partial=true arrived but allow_partial_results was not set");
            }
            // "warnings" is always present in the footer (may be an empty list when the query
            // produces no warnings). Assert presence, element type, and that raw "299 Elasticsearch-"
            // headers were not leaked instead of the decoded warning message.
            assertThat("Footer must always contain 'warnings'", footer, hasKey("warnings"));
            Object warnings = footer.get("warnings");
            assertThat("Footer 'warnings' must be a list", warnings, instanceOf(List.class));
            for (Object warning : (List<?>) warnings) {
                assertThat("Footer 'warnings' entries must be strings", warning, instanceOf(String.class));
                assertThat(
                    "raw Warning header leaked into the footer instead of the decoded value",
                    (String) warning,
                    not(startsWith("299 Elasticsearch-"))
                );
            }
        }

        if (outcome.terminal() == Terminal.ERROR) {
            assertNoDisallowedErrorType(outcome);
            assertThat(
                "a 200 response that ends in an error must have at least one row before the error",
                outcome.rowCount(),
                greaterThan(0L)
            );
        }

        assertThat("rowCount exceeds query LIMIT — a page was likely double-delivered", outcome.rowCount(), lessThanOrEqualTo(limit));
    }

    private static void assertNoDisallowedErrorType(StreamOutcome outcome) {
        Map<String, Object> error = outcome.error();
        if (error == null) {
            return;
        }
        String type = (String) error.get("type");
        String reason = (String) error.get("reason");

        if ("task_cancelled_exception".equals(type)) {
            fail("Cancellation exceptions must not surface as the top-level error type: " + error);
        }
        if (reason != null && reason.contains("TaskCancelledException")) {
            fail("TaskCancelledException must not appear in error reason: " + reason);
        }
        if ("remote_transport_exception".equals(type)) {
            fail("RemoteTransportException must be unwrapped before reporting: " + error);
        }
        if (reason != null && reason.startsWith("RemoteTransportException")) {
            fail("Error reason must not start with RemoteTransportException: " + reason);
        }
        if ("x_content_parse_exception".equals(type) || "parsing_exception".equals(type)) {
            fail(
                "Request was malformed, not disrupted — the body or params are wrong for /_query/stream"
                    + " (check that allow_partial_results and other non-body params are sent as URL params, not body fields): "
                    + error
            );
        }
    }

    private static final class StreamingNdjsonConsumer implements HttpAsyncResponseConsumer<HttpResponse>, StreamControl {

        private final StreamGate gate;
        private final List<Object> lines = new ArrayList<>();
        /** Raw bytes of the line being assembled; decoded only once the full line has arrived so a multibyte character is never split. */
        private final ByteArrayOutputStream lineBuffer = new ByteArrayOutputStream();

        private HttpResponse receivedResponse;
        private IOControl ioControl;

        private Integer httpStatus;
        private String contentType;
        private long rowCount;
        private Terminal terminal = Terminal.NONE;
        private boolean truncated;
        private volatile boolean clientAborted;
        private boolean done;

        StreamingNdjsonConsumer(StreamGate gate) {
            this.gate = gate;
        }

        @Override
        public void responseReceived(HttpResponse response) {
            receivedResponse = response;
            httpStatus = response.getStatusLine().getStatusCode();
            Header ct = response.getFirstHeader("Content-Type");
            if (ct != null) {
                contentType = ct.getValue();
            }
        }

        @Override
        public void consumeContent(ContentDecoder decoder, IOControl ioControl) throws IOException {
            this.ioControl = ioControl;
            if (clientAborted) {
                done = true;
                return;
            }
            ByteBuffer buf = ByteBuffer.allocate(8192);
            int n = decoder.read(buf);
            if (n > 0) {
                buf.flip();
                byte[] bytes = buf.array();
                int end = buf.limit();
                int start = 0;
                while (start < end) {
                    // 0x0A never occurs inside a multibyte UTF-8 sequence, so splitting on the raw byte is safe
                    int nl = start;
                    while (nl < end && bytes[nl] != '\n') {
                        nl++;
                    }
                    if (nl == end) {
                        break;
                    }
                    lineBuffer.write(bytes, start, nl - start);
                    String raw = lineBuffer.toString(StandardCharsets.UTF_8).trim();
                    lineBuffer.reset();
                    start = nl + 1;
                    if (raw.isEmpty() == false) {
                        Object line = parseLine(raw);
                        int lineIndex = lines.size();
                        lines.add(line);

                        if (line instanceof List) {
                            rowCount++;
                        } else if (line instanceof Map<?, ?> object) {
                            // Failure footers carry both "took" and "error"; check "error" first so
                            // that error lines are classified as Terminal.ERROR rather than Terminal.FOOTER.
                            if (object.containsKey("error")) {
                                terminal = Terminal.ERROR;
                            } else if (object.containsKey("took")) {
                                terminal = Terminal.FOOTER;
                            }
                        }

                        if (gate != null) {
                            gate.onLine(lineIndex, line, this);
                            if (clientAborted) {
                                break;
                            }
                        }
                    }
                }
                if (clientAborted == false && start < end) {
                    lineBuffer.write(bytes, start, end - start);
                }
            }
            if (clientAborted) {
                lineBuffer.reset();
                done = true;
            } else if (decoder.isCompleted()) {
                truncated = lineBuffer.size() > 0;
                lineBuffer.reset();
                done = true;
            }
        }

        @Override
        public void responseCompleted(HttpContext context) {
            done = true;
        }

        @Override
        public void failed(Exception ex) {
            done = true;
        }

        @Override
        public Exception getException() {
            return null;
        }

        @Override
        public HttpResponse getResult() {
            return receivedResponse;
        }

        @Override
        public boolean isDone() {
            return done;
        }

        @Override
        public void close() {}

        @Override
        public boolean cancel() {
            return false;
        }

        @Override
        public void suspendInput() {
            ioControl.suspendInput();
        }

        @Override
        public void requestInput() {
            ioControl.requestInput();
        }

        @Override
        public void abort() throws IOException {
            clientAborted = true;
            ioControl.shutdown();
        }

        StreamOutcome buildOutcome(Exception transportFailure) {
            return new StreamOutcome(
                httpStatus,
                contentType,
                List.copyOf(lines),
                terminal,
                rowCount,
                transportFailure,
                truncated,
                clientAborted
            );
        }
    }
}
