/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package fixture.gcs;

import com.sun.net.httpserver.HttpServer;

import org.elasticsearch.common.network.InetAddresses;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.test.TestEsExecutors;
import org.elasticsearch.threadpool.ThreadPool;
import org.junit.rules.ExternalResource;

import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.util.Objects;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;

public class GoogleCloudStorageHttpFixture extends ExternalResource {

    private final boolean enabled;
    private final String bucket;
    private final String token;
    private final GoogleCloudStorageHttpHandler.ListFieldsMode listFieldsMode;
    private HttpServer server;
    private ExecutorService executorService;
    private GoogleCloudStorageHttpHandler handler;

    public GoogleCloudStorageHttpFixture(boolean enabled, final String bucket, final String token) {
        this(enabled, bucket, token, GoogleCloudStorageHttpHandler.ListFieldsMode.OPTIONAL);
    }

    public GoogleCloudStorageHttpFixture(
        boolean enabled,
        final String bucket,
        final String token,
        final GoogleCloudStorageHttpHandler.ListFieldsMode listFieldsMode
    ) {
        this.enabled = enabled;
        this.bucket = bucket;
        this.token = token;
        this.listFieldsMode = Objects.requireNonNull(listFieldsMode);
    }

    public String getAddress() {
        String host = InetAddresses.toUriString(server.getAddress().getAddress());
        return "http://" + host + ":" + server.getAddress().getPort();
    }

    /**
     * Get the underlying HTTP handler for direct blob manipulation (e.g., loading test fixtures).
     */
    public GoogleCloudStorageHttpHandler getHandler() {
        return handler;
    }

    /**
     * Get the token path used for OAuth2 authentication.
     */
    public String getToken() {
        return token;
    }

    @Override
    protected void before() throws Throwable {
        if (enabled) {
            this.executorService = EsExecutors.newScaling(
                "gcs-http-fixture",
                1,
                100,
                30,
                TimeUnit.SECONDS,
                true,
                TestEsExecutors.testOnlyDaemonThreadFactory("gcs-http-fixture"),
                new ThreadContext(Settings.EMPTY)
            );

            this.server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
            this.handler = new GoogleCloudStorageHttpHandler(bucket, listFieldsMode);
            server.createContext("/" + token, new FakeOAuth2HttpHandler());
            server.createContext("/computeMetadata/v1/project/project-id", new FakeProjectIdHttpHandler());
            server.createContext("/", handler);
            server.setExecutor(executorService);
            server.start();
        }
    }

    @Override
    protected void after() {
        if (enabled) {
            server.stop(0);
            ThreadPool.terminate(executorService, 10, TimeUnit.SECONDS);
        }
    }
}
