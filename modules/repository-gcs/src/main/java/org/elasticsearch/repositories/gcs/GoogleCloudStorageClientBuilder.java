/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.repositories.gcs;

import com.google.api.client.googleapis.GoogleUtils;
import com.google.api.client.http.HttpRequestInitializer;
import com.google.api.client.http.HttpTransport;
import com.google.api.client.http.apache.v5.Apache5HttpTransport;
import com.google.api.client.http.javanet.NetHttpTransport;
import com.google.api.client.util.SecurityUtils;
import com.google.api.gax.retrying.ResultRetryAlgorithm;
import com.google.auth.oauth2.GoogleCredentials;
import com.google.auth.oauth2.ServiceAccountCredentials;
import com.google.cloud.ServiceOptions;
import com.google.cloud.http.HttpTransportOptions;
import com.google.cloud.storage.StorageOptions;
import com.google.cloud.storage.StorageRetryStrategy;

import org.apache.hc.client5.http.classic.ExecChain;
import org.apache.hc.client5.http.classic.ExecChainHandler;
import org.apache.hc.client5.http.classic.ExecRuntime;
import org.apache.hc.client5.http.impl.classic.HttpClientBuilder;
import org.apache.hc.client5.http.impl.io.PoolingHttpClientConnectionManager;
import org.apache.hc.client5.http.impl.io.PoolingHttpClientConnectionManagerBuilder;
import org.apache.hc.client5.http.impl.routing.SystemDefaultRoutePlanner;
import org.apache.hc.client5.http.ssl.DefaultClientTlsStrategy;
import org.apache.hc.client5.http.ssl.TlsSocketStrategy;
import org.apache.hc.core5.http.ClassicHttpRequest;
import org.apache.hc.core5.http.ClassicHttpResponse;
import org.apache.hc.core5.http.ConnectionClosedException;
import org.apache.hc.core5.http.ConnectionRequestTimeoutException;
import org.apache.hc.core5.http.Header;
import org.apache.hc.core5.http.HttpEntity;
import org.apache.hc.core5.http.HttpException;
import org.apache.hc.core5.http.HttpHeaders;
import org.apache.hc.core5.http.HttpHost;
import org.apache.hc.core5.http.HttpStatus;
import org.apache.hc.core5.http.Method;
import org.apache.hc.core5.http.NoHttpResponseException;
import org.apache.hc.core5.http.io.SocketConfig;
import org.apache.hc.core5.http.io.entity.HttpEntityWrapper;
import org.apache.hc.core5.ssl.SSLContexts;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.util.FeatureFlag;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.SuppressForbidden;
import org.elasticsearch.core.TimeValue;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.net.HttpURLConnection;
import java.net.InetSocketAddress;
import java.net.Proxy;
import java.net.ProxySelector;
import java.net.SocketException;
import java.net.SocketTimeoutException;
import java.net.URI;
import java.net.URL;
import java.net.UnknownHostException;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.util.Map;

import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLException;

import static java.nio.charset.StandardCharsets.UTF_8;

public class GoogleCloudStorageClientBuilder {
    private static final Logger logger = LogManager.getLogger(GoogleCloudStorageClientBuilder.class);

    private static final FeatureFlag GCP_REPOSITORY_APACHE_HTTP_CLIENT = new FeatureFlag("gcp_repository_apache_http_client");

    public HttpTransport createHttpTransport(GoogleCloudStorageClientSettings gcsClientSettings) throws IOException {
        return createHttpTransport(gcsClientSettings, GCP_REPOSITORY_APACHE_HTTP_CLIENT.isEnabled());
    }

    // test only
    HttpTransport createHttpTransport(GoogleCloudStorageClientSettings gcsClientSettings, boolean useApacheClient) throws IOException {
        if (useApacheClient) {
            return createApacheHttpTransport(gcsClientSettings);
        } else {
            return createJavaNetHttpTransport(gcsClientSettings);
        }
    }

    /**
     * Creates a client that can be used to manage Google Cloud Storage objects. The client is thread-safe.
     *
     * @param gcsClientSettings client settings to use, including secure settings
     * @return a new client storage instance that can be used to manage objects
     *         (blobs)
     */
    public MeteredStorage createClient(
        HttpTransport httpTransport,
        GoogleCloudStorageClientSettings gcsClientSettings,
        GcsRepositoryStatsCollector statsCollector
    ) {
        try {
            final HttpTransportOptions httpTransportOptions = new HttpTransportOptions(
                HttpTransportOptions.newBuilder()
                    .setConnectTimeout(toTimeout(gcsClientSettings.getConnectTimeout()))
                    .setReadTimeout(toTimeout(gcsClientSettings.getReadTimeout()))
                    .setHttpTransportFactory(() -> httpTransport)
            ) {

                @Override
                public HttpRequestInitializer getHttpRequestInitializer(ServiceOptions<?, ?> serviceOptions) {
                    HttpRequestInitializer requestInitializer = super.getHttpRequestInitializer(serviceOptions);

                    return (httpRequest) -> {
                        if (requestInitializer != null) requestInitializer.initialize(httpRequest);
                        httpRequest.setResponseInterceptor(GcsRepositoryStatsCollector.METERING_INTERCEPTOR);
                    };
                }
            };

            final StorageOptions storageOptions = createStorageOptions(gcsClientSettings, httpTransportOptions);
            return new MeteredStorage(storageOptions.getService(), statsCollector);
        } catch (RuntimeException e) {
            try {
                httpTransport.shutdown();
            } catch (IOException shutdownException) {
                e.addSuppressed(shutdownException);
            }
            throw e;
        }
    }

    private HttpTransport createApacheHttpTransport(GoogleCloudStorageClientSettings gcsClientSettings) throws IOException {
        /*
         * Pin the TLS trust certificates.
         * We manually load the key store from jks instead of using GoogleUtils.getCertificateTrustStore() because that uses a .p12
         * store format not compatible with FIPS mode.
         * See https://github.com/apache/httpcomponents-client/blob/5.6.x/httpclient5/src/test/java/org/apache/hc/client5/http/examples/ClientCustomSSL.java
         */
        final SSLContext sslContext;
        try {
            sslContext = SSLContexts.custom()
                .setKeyStoreType("JKS")
                .loadTrustMaterial(GoogleUtils.class.getResource("google.jks"), "notasecret".toCharArray())
                .build();
        } catch (GeneralSecurityException e) {
            throw new IOException(e);
        }
        final TlsSocketStrategy tlsSocketStrategy = new DefaultClientTlsStrategy(sslContext);

        final Proxy proxy = gcsClientSettings.getProxy();
        // The default config (see `SocketConfig.DEFAULT`) is just `new Builder().build()` and `custom()` returns a new builder.
        // So without proxy configuration this is equivalent to default.
        final SocketConfig.Builder socketConfig = SocketConfig.custom();

        /*
         * See
         * https://github.com/apache/httpcomponents-client/blob/5.6.x/httpclient5/src/test/java/org/apache/hc/client5/http/examples/ClientExecuteSOCKS.java.
         */
        if (proxy != null && proxy.type() == Proxy.Type.SOCKS) {
            socketConfig.setSocksProxyAddress(proxy.address());
        }

        final PoolingHttpClientConnectionManager connectionManager = PoolingHttpClientConnectionManagerBuilder.create()
            .setTlsSocketStrategy(tlsSocketStrategy)
            .setDefaultSocketConfig(socketConfig.build())
            // We'll be a setting soon, use the default value we use in other repositories for now.
            .setMaxConnTotal(50)
            .setMaxConnPerRoute(50)
            .build();

        final HttpClientBuilder httpClientBuilder = HttpClientBuilder.create()
            .setConnectionManager(connectionManager)
            // Evict expired connections (those closed by the server) but don't evict idle.
            // We use a limited number of connections and won't save much by evicting idle ones.
            .evictExpiredConnections()
            /*
             * Google client library specifically requests some options to be configured.
             * See https://docs.cloud.google.com/java/docs/reference/google-http-client/latest/com.google.api.client.http.apache.v5.Apache5HttpTransport
             */
            .disableRedirectHandling()
            .disableAutomaticRetries()
            // Google library manages this internally as well (it uses gzip for requests and responses).
            // We don't use gzip for actual file contents ever so this has no effect on our logic.
            // See usage of `setReturnRawInputStream` in `GoogleCloudStorageRetryingInputStream`.
            .disableContentCompression();
        if (proxy == null) {
            // This just replicates the defaults since we lose them by using `HttpClientBuilder.create()`.
            httpClientBuilder.setRoutePlanner(new SystemDefaultRoutePlanner(ProxySelector.getDefault()));
        } else {
            if (proxy.type() == Proxy.Type.HTTP) {
                httpClientBuilder.setProxy(toHttpHost(proxy));
            }
        }

        // "Last" since we want to wrap the final response stream and don't want anyone else to touch it.
        httpClientBuilder.addExecInterceptorLast(
            DiscardConnectionOnIncompleteResponseHandler.NAME,
            new DiscardConnectionOnIncompleteResponseHandler()
        );

        return new Apache5HttpTransport(httpClientBuilder.build());
    }

    private static HttpHost toHttpHost(Proxy proxy) {
        final InetSocketAddress address = (InetSocketAddress) proxy.address();
        return address.getAddress() == null
            ? new HttpHost("http", address.getHostString(), address.getPort())
            : new HttpHost("http", address.getAddress(), address.getHostString(), address.getPort());
    }

    private static final String ALT_MEDIA = "alt=media";

    /// Wraps the response stream to be able to discard it and close the connection if an incomplete response was received.
    static final class DiscardConnectionOnIncompleteResponseHandler implements ExecChainHandler {
        static final String NAME = "discard-connection-on-incomplete-response";

        @Override
        public ClassicHttpResponse execute(ClassicHttpRequest request, ExecChain.Scope scope, ExecChain chain) throws IOException,
            HttpException {
            final ClassicHttpResponse response = chain.proceed(request, scope);
            final HttpEntity entity = response.getEntity();

            // Don't mess with error responses or plain JSON requests, see `isMediaDownload`.
            if (entity != null
                && isMediaDownload(request)
                && (response.getCode() == HttpStatus.SC_OK || response.getCode() == HttpStatus.SC_PARTIAL_CONTENT)) {
                long length = -1;
                if (response.getCode() == HttpStatus.SC_PARTIAL_CONTENT) {
                    Header contentRange = response.getFirstHeader(HttpHeaders.CONTENT_RANGE);
                    length = contentRange != null ? getResponseLengthFromContentRange(contentRange.getValue()) : -1;
                }

                if (length < 0) {
                    length = entity.getContentLength();
                }

                response.setEntity(new DiscardOnIncompleteResponseEntity(entity, length, scope.execRuntime));
            }
            return response;
        }
    }

    // This is best effort so that we don't fail requests on malformed Content-Range.
    static long getResponseLengthFromContentRange(String contentRangeHeader) {
        if (contentRangeHeader.startsWith("bytes ") == false) {
            return -1;
        }

        // Range can be absent: Content-Range: <unit> */<size>.
        final var hyphenPos = contentRangeHeader.indexOf('-');
        if (hyphenPos == -1) {
            return -1;
        }
        final var slashPos = contentRangeHeader.indexOf('/');
        if (slashPos == -1) {
            return -1;
        }

        try {
            final var rangeStart = Long.parseLong(contentRangeHeader, "bytes ".length(), hyphenPos, 10);
            final var rangeEnd = Long.parseLong(contentRangeHeader, hyphenPos + 1, slashPos, 10);

            if (rangeStart < 0 || rangeStart > rangeEnd) {
                return -1;
            }

            // Content-Range is inclusive on both sides.
            return Math.addExact(rangeEnd - rangeStart, 1);
        } catch (NumberFormatException | ArithmeticException ignored) {
            return -1;
        }
    }

    /// All the logic in `DiscardConnectionOnIncompleteResponse` is only relevant to media requests
    /// (requests to read actual blob content) since they are large enough to matter.
    /// So we perform this check to determine if this is a media request.
    /// See [docs](https://docs.cloud.google.com/storage/docs/json_api/v1/objects/get#parameters).
    static boolean isMediaDownload(ClassicHttpRequest request) {
        if (Method.GET.isSame(request.getMethod()) == false) {
            return false;
        }

        final String path = request.getPath();   // raw path, then '?' and the raw query
        int queryParameterStart = path.indexOf('?') + 1;
        if (queryParameterStart == 0) {
            return false;
        }
        while (queryParameterStart < path.length()) {
            int end = path.indexOf('&', queryParameterStart);
            if (end == -1) {
                end = path.length();
            }
            if (end - queryParameterStart == ALT_MEDIA.length() && path.startsWith(ALT_MEDIA, queryParameterStart)) {
                return true;
            }
            queryParameterStart = end + 1;
        }
        return false;
    }

    static final class DiscardOnIncompleteResponseEntity extends HttpEntityWrapper {
        private final ExecRuntime execRuntime;
        private final long length;

        private AbortOnIncompleteResponseInputStream content;

        DiscardOnIncompleteResponseEntity(HttpEntity entity, long length, ExecRuntime execRuntime) {
            super(entity);
            this.execRuntime = execRuntime;
            this.length = length;
        }

        @Override
        public InputStream getContent() throws IOException {
            if (content == null) {
                content = new AbortOnIncompleteResponseInputStream(super.getContent(), length, execRuntime::discardEndpoint);
            }
            return content;
        }

        @Override
        public void close() throws IOException {
            // null content means we didn't even attempt to read the response so surely it's not complete unless it's empty
            if (content == null) {
                if (length == 0) {
                    super.close();
                } else {
                    execRuntime.discardEndpoint();
                }
            } else {
                if (content.isFullyConsumed()) {
                    super.close();
                } else {
                    execRuntime.discardEndpoint();
                }
            }
        }
    }

    private HttpTransport createJavaNetHttpTransport(GoogleCloudStorageClientSettings gcsClientSettings) throws IOException {
        final NetHttpTransport.Builder builder = new NetHttpTransport.Builder();
        // requires java.lang.RuntimePermission "setFactory"
        // Pin the TLS trust certificates.
        // We manually load the key store from jks instead of using GoogleUtils.getCertificateTrustStore() because that uses a .p12
        // store format not compatible with FIPS mode.
        final HttpTransport httpTransport;
        try {
            final KeyStore certTrustStore = SecurityUtils.getJavaKeyStore();
            try (InputStream keyStoreStream = GoogleUtils.class.getResourceAsStream("google.jks")) {
                SecurityUtils.loadKeyStore(certTrustStore, keyStoreStream, "notasecret");
            }
            builder.trustCertificates(certTrustStore);
            Proxy proxy = gcsClientSettings.getProxy();
            if (proxy != null) {
                builder.setProxy(proxy);
            }
            httpTransport = builder.build();
        } catch (RuntimeException | IOException e) {
            throw e;
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
        return httpTransport;
    }

    /**
     * Converts timeout values from the settings to a timeout value for the Google
     * Cloud SDK
     **/
    static Integer toTimeout(final TimeValue timeout) {
        // Null or zero in settings means the default timeout
        if (timeout == null || TimeValue.ZERO.equals(timeout)) {
            // negative value means using the default value
            return -1;
        }
        // -1 means infinite timeout
        if (TimeValue.MINUS_ONE.equals(timeout)) {
            // 0 is the infinite timeout expected by Google Cloud SDK
            return 0;
        }
        return Math.toIntExact(timeout.getMillis());
    }

    // Overriden in tests.
    protected StorageOptions createStorageOptions(
        final GoogleCloudStorageClientSettings gcsClientSettings,
        final HttpTransportOptions httpTransportOptions
    ) {
        final StorageOptions.Builder storageOptionsBuilder = StorageOptions.newBuilder()
            .setStorageRetryStrategy(getRetryStrategy())
            .setTransportOptions(httpTransportOptions)
            .setHeaderProvider(() -> {
                return Strings.hasLength(gcsClientSettings.getApplicationName())
                    ? Map.of("User-Agent", gcsClientSettings.getApplicationName())
                    : Map.of();
            })
            .setRetrySettings(
                ServiceOptions.getDefaultRetrySettings().toBuilder().setMaxAttempts(gcsClientSettings.getMaxRetries() + 1).build()
            );
        if (Strings.hasLength(gcsClientSettings.getHost())) {
            storageOptionsBuilder.setHost(gcsClientSettings.getHost());
        }
        if (Strings.hasLength(gcsClientSettings.getProjectId())) {
            storageOptionsBuilder.setProjectId(gcsClientSettings.getProjectId());
        } else {
            String defaultProjectId = null;
            try {
                defaultProjectId = ServiceOptions.getDefaultProjectId();
                if (defaultProjectId != null) {
                    storageOptionsBuilder.setProjectId(defaultProjectId);
                }
            } catch (Exception e) {
                logger.warn("failed to load default project id", e);
            }
            if (defaultProjectId == null) {
                try {
                    // fallback to manually load project ID here as the above ServiceOptions method has the metadata endpoint hardcoded,
                    // which makes it impossible to test
                    final String projectId = getDefaultProjectId(gcsClientSettings.getProxy());
                    if (projectId != null) {
                        storageOptionsBuilder.setProjectId(projectId);
                    }
                } catch (Exception e) {
                    logger.warn("failed to load default project id fallback", e);
                }
            }
        }
        if (gcsClientSettings.getCredential() == null) {
            try {
                storageOptionsBuilder.setCredentials(GoogleCredentials.getApplicationDefault());
            } catch (Exception e) {
                logger.warn("failed to load Application Default Credentials", e);
            }
        } else {
            // Rebuild the service account credentials so that access token refreshes go through the client's transport
            // (trust store, proxy, connection pool) rather than through the SDK default transport.
            final ServiceAccountCredentials.Builder credentialsBuilder = gcsClientSettings.getCredential()
                .toBuilder()
                .setHttpTransportFactory(httpTransportOptions.getHttpTransportFactory());
            // override token server URI
            final URI tokenServerUri = gcsClientSettings.getTokenUri();
            if (Strings.hasLength(tokenServerUri.toString())) {
                // Use a custom Token url. This is mostly used for testing purpose.
                credentialsBuilder.setTokenServerUri(tokenServerUri);
            }
            storageOptionsBuilder.setCredentials(credentialsBuilder.build());
        }
        return storageOptionsBuilder.build();
    }

    /**
     * This method imitates what MetadataConfig.getProjectId() does, but does not have the endpoint hardcoded.
     */
    @SuppressForbidden(reason = "ok to open connection here")
    static String getDefaultProjectId(@Nullable Proxy proxy) throws IOException {
        String metaHost = System.getenv("GCE_METADATA_HOST");
        if (metaHost == null) {
            metaHost = "metadata.google.internal";
        }
        URL url = new URL("http://" + metaHost + "/computeMetadata/v1/project/project-id");
        HttpURLConnection connection = (HttpURLConnection) (proxy != null ? url.openConnection(proxy) : url.openConnection());
        connection.setConnectTimeout(5000);
        connection.setReadTimeout(5000);
        connection.setRequestProperty("Metadata-Flavor", "Google");
        try (InputStream input = connection.getInputStream()) {
            if (connection.getResponseCode() == 200) {
                try (BufferedReader reader = new BufferedReader(new InputStreamReader(input, UTF_8))) {
                    return reader.readLine();
                }
            }
        }
        return null;
    }

    // Overriden in tests.
    protected StorageRetryStrategy getRetryStrategy() {
        return ShouldRetryDecorator.decorate(
            StorageRetryStrategy.getLegacyStorageRetryStrategy(),
            (Throwable prevThrowable, Object prevResponse, ResultRetryAlgorithm<Object> delegate) -> {
                if (ExceptionsHelper.unwrap(prevThrowable, UnknownHostException.class) != null) {
                    return true;
                }
                if (ExceptionsHelper.unwrap(prevThrowable, SocketException.class) != null) {
                    return true;
                }
                // TLS handshake failures are SSLExceptions, not SocketExceptions. S3 and Azure retry them too.
                if (ExceptionsHelper.unwrap(prevThrowable, SSLException.class) != null) {
                    return true;
                }
                if (ExceptionsHelper.unwrap(prevThrowable, SocketTimeoutException.class) != null) {
                    return true;
                }
                if (isRetryableHttpClientException(prevThrowable)) {
                    return true;
                }
                return delegate.shouldRetry(prevThrowable, prevResponse);
            }
        );
    }

    /// GCP client retries `SocketException` and `SocketTimeoutException`,
    /// see [com.google.cloud.BaseServiceException#isRetryable(boolean, IOException)].
    /// However, there are exceptions that Apache client uses that are outside of that hierarchy.
    /// This method captures those.
    static boolean isRetryableHttpClientException(Throwable throwable) {
        return
        // This usually means that connection that we thought was open is actually closed, e.g. a stale pooled connection.
        ExceptionsHelper.unwrap(throwable, NoHttpResponseException.class) != null
            // Connection was closed before full response was produced.
            || ExceptionsHelper.unwrap(throwable, ConnectionClosedException.class) != null
            || ExceptionsHelper.unwrap(throwable, ConnectionRequestTimeoutException.class) != null;
    }
}
