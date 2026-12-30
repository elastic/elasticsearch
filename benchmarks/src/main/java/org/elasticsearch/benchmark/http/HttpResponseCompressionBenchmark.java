/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.benchmark.http;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufUtil;
import io.netty.buffer.Unpooled;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.compression.StandardCompressionOptions;
import io.netty.handler.codec.compression.ZlibCodecFactory;
import io.netty.handler.codec.compression.ZlibWrapper;
import io.netty.handler.codec.http.DefaultFullHttpResponse;
import io.netty.handler.codec.http.DefaultHttpRequest;
import io.netty.handler.codec.http.DefaultHttpResponse;
import io.netty.handler.codec.http.DefaultLastHttpContent;
import io.netty.handler.codec.http.HttpContentCompressor;
import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpRequest;
import io.netty.handler.codec.http.HttpResponse;
import io.netty.handler.codec.http.HttpResponseEncoder;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http.HttpVersion;

import org.elasticsearch.benchmark.internal.BenchmarkLogging;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.http.HttpTransportSettings;
import org.elasticsearch.transport.netty4.NettyAllocator;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import java.util.zip.GZIPInputStream;

/**
 * Measures what gzip costs for one HTTP response, by the size of the response body.
 * <p>
 * A compressed response has a fixed cost that does not shrink with the body: Netty builds an encoder channel and a deflater for
 * each response, and zlib writes its block and stream framing however short the input is. {@link #serverWrite} sends one
 * response through the outbound handlers of the HTTP pipeline, and each trial logs a {@code wire} line with the number of bytes
 * that the response puts on the wire. {@link #clientRead} is the other side of the same response: a JVM client that reads the
 * body through a {@link GZIPInputStream}, as the low-level REST client does.
 * <p>
 * For the size below which compression costs more than it saves, compare {@code compression=GZIP} with {@code compression=NONE}
 * at each {@code bodySize}, in time and in wire bytes.
 * <p>
 * The forks run with the Netty flags of a production node, because {@code io.netty.noUnsafe} changes which buffer
 * implementations Netty picks.
 */
@Fork(
    value = 3,
    jvmArgsPrepend = { "-Dio.netty.noUnsafe=true", "-Dio.netty.noKeySetOptimization=true", "-Dio.netty.recycler.maxCapacityPerThread=0" }
)
@Warmup(iterations = 5, time = 1)
@Measurement(iterations = 5, time = 1)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
public class HttpResponseCompressionBenchmark {

    static {
        BenchmarkLogging.configure();
    }

    private static final int COMPRESSION_LEVEL = HttpTransportSettings.SETTING_HTTP_COMPRESSION_LEVEL.get(Settings.EMPTY);

    // The deflate parameters that Netty4HttpServerTransport passes to its compressor.
    private static final int WINDOW_BITS = 15;
    private static final int MEM_LEVEL = 8;

    private static final String[] WORDS = {
        "account",
        "archive",
        "basket",
        "catalog",
        "checkout",
        "garden",
        "images",
        "invoice",
        "kitchen",
        "orders",
        "outdoor",
        "products",
        "profile",
        "reviews",
        "search",
        "tools" };

    private static final String[] AGENTS = {
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.4 Safari/605.1.15",
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
        "Mozilla/5.0 (X11; Linux x86_64; rv:125.0) Gecko/20100101 Firefox/125.0",
        "curl/8.7.1" };

    private static final int[] STATUS_CODES = { 200, 200, 200, 200, 301, 304, 404, 500 };

    private static final String ID_CHARS = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";

    public enum Compression {
        /** The request has no {@code Accept-Encoding} header, so the compressor passes the response through. */
        NONE,
        /** The request has {@code Accept-Encoding: gzip}. */
        GZIP
    }

    public enum ResponseType {
        /** A response with a {@code content-length} header, the shape of {@code Netty4FullHttpResponse}. */
        FULL,
        /** A response with chunked transfer encoding and a body of one chunk, the shape of {@code Netty4ChunkedHttpResponse}. */
        CHUNKED
    }

    @State(Scope.Thread)
    public static class ServerState {

        @Param({ "64", "128", "256", "512", "1024", "2048", "4096", "8192", "16384" })
        public int bodySize;

        @Param({ "NONE", "GZIP" })
        public Compression compression;

        @Param({ "FULL", "CHUNKED" })
        public ResponseType responseType;

        private byte[] body;
        private HttpRequest request;
        private EmbeddedChannel channel;

        @Setup(Level.Trial)
        public void setup() {
            body = jsonBody(bodySize);
            request = new DefaultHttpRequest(HttpVersion.HTTP_1_1, HttpMethod.GET, "/logs/_search");
            if (compression == Compression.GZIP) {
                request.headers().set(HttpHeaderNames.ACCEPT_ENCODING, "gzip");
            }
            channel = new EmbeddedChannel();
            channel.config().setAllocator(NettyAllocator.getAllocator());
            channel.pipeline()
                .addLast(
                    new HttpResponseEncoder(),
                    // The compressor that Netty4HttpServerTransport adds to its pipeline, but with a content size threshold of 0, so
                    // that the GZIP runs compress a body of any size.
                    new HttpContentCompressor(
                        0,
                        HttpTransportSettings.SETTING_PIPELINING_MAX_EVENTS.get(Settings.EMPTY),
                        StandardCompressionOptions.gzip(COMPRESSION_LEVEL, WINDOW_BITS, MEM_LEVEL),
                        StandardCompressionOptions.deflate(COMPRESSION_LEVEL, WINDOW_BITS, MEM_LEVEL)
                    )
                );
        }

        @TearDown(Level.Trial)
        public void tearDown() {
            // The size of one response, status line and headers included, reported through the log rather than as a benchmark
            // of its own: the size is the same for each invocation.
            System.out.println("wire " + bodySize + " " + compression + " " + responseType + " " + writeResponse() + " bytes");
            channel.finishAndReleaseAll();
        }

        /**
         * Sends one request and its response through the pipeline.
         *
         * @return the number of bytes that the response puts on the wire
         */
        int writeResponse() {
            // The compressor reads the Accept-Encoding header of the request when the request passes it.
            channel.writeInbound(request);
            channel.readInbound();

            final ByteBuf content = Unpooled.wrappedBuffer(body);
            switch (responseType) {
                case FULL -> {
                    final HttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.OK, content);
                    addCommonHeaders(response);
                    response.headers().add("content-length", String.valueOf(body.length));
                    channel.writeOutbound(response);
                }
                case CHUNKED -> {
                    final HttpResponse response = new DefaultHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.OK);
                    addCommonHeaders(response);
                    response.headers().add("Transfer-Encoding", "chunked");
                    channel.writeOutbound(response, new DefaultLastHttpContent(content));
                }
            }

            int wireBytes = 0;
            ByteBuf encoded;
            while ((encoded = channel.readOutbound()) != null) {
                wireBytes += encoded.readableBytes();
                encoded.release();
            }
            return wireBytes;
        }

        private static void addCommonHeaders(HttpResponse response) {
            response.headers().add("X-elastic-product", "Elasticsearch");
            response.headers().add("content-type", "application/json");
            // DefaultRestChannel adds a date header of this length to each response, and the header counts for the wire size.
            response.headers().add("date", "Mon, 07 Dec 2026 12:00:00 GMT");
        }
    }

    @State(Scope.Thread)
    public static class ClientState {

        @Param({ "64", "128", "256", "512", "1024", "2048", "4096", "8192", "16384" })
        public int bodySize;

        @Param({ "NONE", "GZIP" })
        public Compression compression;

        private byte[] wireBody;
        private final byte[] readBuffer = new byte[8192];

        @Setup(Level.Trial)
        public void setup() {
            final byte[] body = jsonBody(bodySize);
            wireBody = switch (compression) {
                case NONE -> body;
                case GZIP -> gzip(body);
            };
        }

        /**
         * Reads the body of one response to its end.
         *
         * @return the number of bytes of the decoded body
         */
        int readBody() throws IOException {
            final InputStream wire = new ByteArrayInputStream(wireBody);
            try (InputStream in = compression == Compression.GZIP ? new GZIPInputStream(wire) : wire) {
                int bodyBytes = 0;
                int read;
                while ((read = in.read(readBuffer)) != -1) {
                    bodyBytes += read;
                }
                return bodyBytes;
            }
        }

        /** Compresses with the encoder that the server uses, so that the client reads the bytes that the server sends. */
        private static byte[] gzip(byte[] body) {
            final EmbeddedChannel encoder = new EmbeddedChannel(
                ZlibCodecFactory.newZlibEncoder(ZlibWrapper.GZIP, COMPRESSION_LEVEL, WINDOW_BITS, MEM_LEVEL)
            );
            encoder.writeOutbound(Unpooled.wrappedBuffer(body));
            encoder.finish();
            final ByteBuf compressed = Unpooled.buffer();
            try {
                ByteBuf part;
                while ((part = encoder.readOutbound()) != null) {
                    compressed.writeBytes(part);
                    part.release();
                }
                return ByteBufUtil.getBytes(compressed);
            } finally {
                compressed.release();
            }
        }
    }

    @Benchmark
    public int serverWrite(ServerState server) {
        return server.writeResponse();
    }

    @Benchmark
    public int clientRead(ClientState client) throws IOException {
        return client.readBody();
    }

    /**
     * Returns the first {@code size} bytes of a search response over web server log documents, so that a body of any size
     * compresses like an Elasticsearch JSON response. The fixed seed gives each fork the same bytes.
     */
    static byte[] jsonBody(int size) {
        final Random random = new Random(42);
        final StringBuilder json = new StringBuilder(size + 1024);
        json.append("{\"took\":7,\"timed_out\":false,\"_shards\":{\"total\":1,\"successful\":1,\"skipped\":0,\"failed\":0},");
        json.append("\"hits\":{\"total\":{\"value\":10000,\"relation\":\"gte\"},\"max_score\":1.0,\"hits\":[");
        while (json.length() < size) {
            appendHit(json, random);
            json.append(',');
        }
        // The text is ASCII, so one char is one byte.
        return Arrays.copyOf(json.toString().getBytes(StandardCharsets.US_ASCII), size);
    }

    private static void appendHit(StringBuilder json, Random random) {
        json.append("{\"_index\":\"logs-2026.12.07\",\"_id\":\"");
        for (int i = 0; i < 20; i++) {
            json.append(ID_CHARS.charAt(random.nextInt(ID_CHARS.length())));
        }
        json.append("\",\"_score\":1.0,\"_source\":{\"@timestamp\":\"2026-12-07T");
        appendTwoDigits(json, random.nextInt(24)).append(':');
        appendTwoDigits(json, random.nextInt(60)).append(':');
        appendTwoDigits(json, random.nextInt(60)).append('.').append(100 + random.nextInt(900)).append("Z\",\"clientip\":\"");
        json.append(1 + random.nextInt(223)).append('.').append(random.nextInt(256)).append('.');
        json.append(random.nextInt(256)).append('.').append(1 + random.nextInt(254));
        json.append("\",\"request\":\"GET /").append(randomWord(random)).append('/').append(randomWord(random)).append('/');
        json.append(randomWord(random)).append('-').append(random.nextInt(100_000)).append(".html HTTP/1.1\",\"status\":");
        json.append(STATUS_CODES[random.nextInt(STATUS_CODES.length)]).append(",\"size\":").append(random.nextInt(250_000));
        json.append(",\"referrer\":\"https://www.example.org/").append(randomWord(random)).append("?page=").append(random.nextInt(50));
        json.append("\",\"agent\":\"").append(AGENTS[random.nextInt(AGENTS.length)]).append("\"}}");
    }

    private static StringBuilder appendTwoDigits(StringBuilder json, int value) {
        if (value < 10) {
            json.append('0');
        }
        return json.append(value);
    }

    private static String randomWord(Random random) {
        return WORDS[random.nextInt(WORDS.length)];
    }
}
