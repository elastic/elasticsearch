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
import com.google.api.gax.retrying.ResultRetryAlgorithm;
import com.google.auth.oauth2.GoogleCredentials;
import com.google.auth.oauth2.ServiceAccountCredentials;
import com.google.cloud.ServiceOptions;
import com.google.cloud.http.HttpTransportOptions;
import com.google.cloud.storage.StorageOptions;
import com.google.cloud.storage.StorageRetryStrategy;

import org.apache.hc.client5.http.impl.classic.HttpClientBuilder;
import org.apache.hc.client5.http.impl.io.PoolingHttpClientConnectionManager;
import org.apache.hc.client5.http.impl.io.PoolingHttpClientConnectionManagerBuilder;
import org.apache.hc.client5.http.impl.routing.SystemDefaultRoutePlanner;
import org.apache.hc.client5.http.ssl.DefaultClientTlsStrategy;
import org.apache.hc.client5.http.ssl.TlsSocketStrategy;
import org.apache.hc.core5.http.ConnectionClosedException;
import org.apache.hc.core5.http.ConnectionRequestTimeoutException;
import org.apache.hc.core5.http.HttpHost;
import org.apache.hc.core5.http.NoHttpResponseException;
import org.apache.hc.core5.http.io.SocketConfig;
import org.apache.hc.core5.ssl.SSLContexts;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.cluster.ClusterChangedEvent;
import org.elasticsearch.cluster.ClusterStateApplier;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.project.ProjectResolver;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.settings.ProjectSecrets;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.Maps;
import org.elasticsearch.common.util.concurrent.ConcurrentCollections;
import org.elasticsearch.common.util.set.Sets;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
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
import java.util.HashMap;
import java.util.Map;
import java.util.stream.Collectors;

import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLException;

import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Collections.emptyMap;
import static org.elasticsearch.core.Strings.format;

public class GoogleCloudStorageService {
    private static final Logger logger = LogManager.getLogger(GoogleCloudStorageService.class);

    private final GoogleCloudStorageClientsManager clientsManager;

    private final boolean isServerless;

    public GoogleCloudStorageService(ClusterService clusterService, ProjectResolver projectResolver) {
        final Settings nodeSettings = clusterService.getSettings();
        this.isServerless = DiscoveryNode.isStateless(nodeSettings);
        this.clientsManager = new GoogleCloudStorageClientsManager(nodeSettings, projectResolver.supportsMultipleProjects());
        if (projectResolver.supportsMultipleProjects()) {
            clusterService.addHighPriorityApplier(this.clientsManager);
        }
    }

    public boolean isServerless() {
        return isServerless;
    }

    /**
     * Refreshes the client settings and clears the client cache. Subsequent calls to
     * {@code GoogleCloudStorageService#client} will return new clients constructed
     * using the parameter settings. Note this method is for clients in non-MP setup
     * or cluster clients in MP setup. Project clients in MP setup are refreshed differently
     * via cluster applier, see {@link GoogleCloudStorageClientsManager#applyClusterState}.
     *
     * @param clientsSettings the new settings used for building clients for subsequent requests
     */
    public void refreshAndClearCache(Map<String, GoogleCloudStorageClientSettings> clientsSettings) {
        clientsManager.refreshAndClearCacheForClusterClients(clientsSettings);
    }

    /**
     * Attempts to retrieve a client from the cache. If the client does not exist it
     * will be created from the latest settings and will populate the cache. The
     * returned instance should not be cached by the calling code. Instead, for each
     * use, the (possibly updated) instance should be requested by calling this
     * method.
     *
     * @param projectId project for this repository. It is null if the repository is at cluster level in MP setup.
     * @param clientName name of the client settings used to create the client
     * @param repositoryName name of the repository that would use the client
     * @return a cached client storage instance that can be used to manage objects
     *         (blobs)
     */
    public StorageReference client(
        @Nullable final ProjectId projectId,
        final String clientName,
        final String repositoryName,
        final GcsRepositoryStatsCollector statsCollector
    ) {
        return clientsManager.client(projectId, clientName, repositoryName, statsCollector);
    }

    GoogleCloudStorageClientSettings clientSettings(@Nullable ProjectId projectId, final String clientName) {
        return clientsManager.clientSettings(projectId, clientName);
    }

    /**
     * Close the repository client associated with the given project and repository.
     *
     * @param projectId project for the repository. It is null if the repository is at cluster level in MP setup.
     * @param repositoryName name of the repository for which the client is closed
     */
    void closeRepositoryClients(@Nullable final ProjectId projectId, String repositoryName) {
        clientsManager.closeRepositoryClients(projectId, repositoryName);
    }

    // package-private for tests
    GoogleCloudStorageClientsManager getClientsManager() {
        return clientsManager;
    }

    /**
     * Creates a client that can be used to manage Google Cloud Storage objects. The client is thread-safe.
     *
     * @param gcsClientSettings client settings to use, including secure settings
     * @return a new client storage instance that can be used to manage objects
     *         (blobs)
     */
    private MeteredStorage createClient(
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

    Apache5HttpTransport createHttpTransport(GoogleCloudStorageClientSettings gcsClientSettings) throws IOException,
        GeneralSecurityException {
        /*
         * Pin the TLS trust certificates.
         * We manually load the key store from jks instead of using GoogleUtils.getCertificateTrustStore() because that uses a .p12
         * store format not compatible with FIPS mode.
         * See https://github.com/apache/httpcomponents-client/blob/5.6.x/httpclient5/src/test/java/org/apache/hc/client5/http/examples/ClientCustomSSL.java
        */
        final SSLContext sslContext = SSLContexts.custom()
            .setKeyStoreType("JKS")
            .loadTrustMaterial(GoogleUtils.class.getResource("google.jks"), "notasecret".toCharArray())
            .build();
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
            notifyProxyIsSet(proxy);
        }

        return new Apache5HttpTransport(httpClientBuilder.build());
    }

    private static HttpHost toHttpHost(Proxy proxy) {
        final InetSocketAddress address = (InetSocketAddress) proxy.address();
        return address.getAddress() == null
            ? new HttpHost("http", address.getHostString(), address.getPort())
            : new HttpHost("http", address.getAddress(), address.getHostString(), address.getPort());
    }

    StorageOptions createStorageOptions(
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
                storageOptionsBuilder.setCredentials(GoogleCredentials.getApplicationDefault(httpTransportOptions.getHttpTransportFactory()));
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

    // used for unit testing
    void notifyProxyIsSet(Proxy proxy) {}

    class GoogleCloudStorageClientsManager implements ClusterStateApplier {

        private static final String GCS_SETTING_PREFIX = "gcs.";

        private final Settings nodeGcsSettings;
        // A map of projectId to clients holder. Adding to and removing from the map happen only in the applier thread.
        private final Map<ProjectId, PerProjectClientsHolder> perProjectClientsHolders;
        private final ClusterClientsHolder clusterClientsHolder;

        GoogleCloudStorageClientsManager(Settings nodeSettings, boolean supportsMultipleProjects) {
            this.nodeGcsSettings = Settings.builder()
                .put(nodeSettings.getByPrefix(GCS_SETTING_PREFIX), false) // not rely on any cluster scoped secrets
                .normalizePrefix(GCS_SETTING_PREFIX)
                .build();
            if (supportsMultipleProjects) {
                this.perProjectClientsHolders = ConcurrentCollections.newConcurrentMap();
            } else {
                this.perProjectClientsHolders = null;
            }
            this.clusterClientsHolder = new ClusterClientsHolder();
        }

        @Override
        public void applyClusterState(ClusterChangedEvent event) {
            assert perProjectClientsHolders != null;
            final Map<ProjectId, ProjectMetadata> currentProjects = event.state().metadata().projects();

            final var updatedPerProjectClients = new HashMap<ProjectId, PerProjectClientsHolder>();
            for (var project : currentProjects.values()) {
                // Skip the default project, it is tracked separately with clusterClientsHolder and
                // updated differently with the ReloadablePlugin interface
                if (ProjectId.DEFAULT.equals(project.id())) {
                    continue;
                }
                final ProjectSecrets projectSecrets = project.custom(ProjectSecrets.TYPE);
                // Project secrets can be null when node restarts. It may not have any GCS credentials if GCS is not in use.
                if (projectSecrets == null
                    || projectSecrets.getSettingNames().stream().noneMatch(key -> key.startsWith(GCS_SETTING_PREFIX))) {
                    // Most likely there won't be any existing client, but attempt to remove it anyway just in case
                    var removed = perProjectClientsHolders.remove(project.id());
                    if (removed != null) {
                        removed.close();
                    }
                    continue;
                }

                final Settings currentSettings = Settings.builder()
                    // merge with static settings such as max retries etc
                    // TODO: https://elasticco.atlassian.net/browse/ES-11716 Consider change this to use per-project settings
                    .put(nodeGcsSettings)
                    .setSecureSettings(projectSecrets.getSettings())
                    .build();

                final var allClientSettings = GoogleCloudStorageClientSettings.load(currentSettings);
                assert allClientSettings.isEmpty() == false;
                // Skip project clients that have no credentials configured. This should not happen in serverless.
                // But it is safer to skip them and is also a more consistent behaviour with the cases when
                // project secrets are not present.
                final var clientSettingsWithCredentials = allClientSettings.entrySet()
                    .stream()
                    .filter(entry -> entry.getValue().getCredential() != null)
                    .collect(Collectors.toUnmodifiableMap(Map.Entry::getKey, Map.Entry::getValue));

                // TODO: If performance is an issue, we may consider comparing just the relevant project secrets for new or updated clients
                // and avoid building the clientSettings
                if (newOrUpdated(project.id(), clientSettingsWithCredentials)) {
                    if (allClientSettings.size() != clientSettingsWithCredentials.size()) {
                        logger.warn(
                            "Project [{}] has [{}] GCS client settings, but [{}] is usable due to missing credentials for clients {}",
                            project.id(),
                            allClientSettings.size(),
                            clientSettingsWithCredentials.size(),
                            Sets.difference(allClientSettings.keySet(), clientSettingsWithCredentials.keySet())
                        );
                    }
                    updatedPerProjectClients.put(project.id(), new PerProjectClientsHolder(clientSettingsWithCredentials));
                }
            }

            // Updated projects
            for (var projectId : updatedPerProjectClients.keySet()) {
                assert ProjectId.DEFAULT.equals(projectId) == false;
                var removed = perProjectClientsHolders.remove(projectId);
                if (removed != null) {
                    removed.close();
                }
                perProjectClientsHolders.put(projectId, updatedPerProjectClients.get(projectId));
            }
            // Removed projects
            for (var projectId : perProjectClientsHolders.keySet()) {
                if (currentProjects.containsKey(projectId) == false) {
                    assert ProjectId.DEFAULT.equals(projectId) == false;
                    perProjectClientsHolders.remove(projectId).close();
                }
            }
        }

        void refreshAndClearCacheForClusterClients(Map<String, GoogleCloudStorageClientSettings> clientsSettings) {
            clusterClientsHolder.refreshAndClearCache(clientsSettings);
        }

        StorageReference client(ProjectId projectId, String clientName, String repositoryName, GcsRepositoryStatsCollector statsCollector) {
            if (projectId == null || ProjectId.DEFAULT.equals(projectId)) {
                return clusterClientsHolder.client(clientName, repositoryName, statsCollector);
            } else {
                return getClientsHolderSafe(projectId).client(clientName, repositoryName, statsCollector);
            }
        }

        GoogleCloudStorageClientSettings clientSettings(ProjectId projectId, String clientName) {
            if (projectId == null || ProjectId.DEFAULT.equals(projectId)) {
                return clusterClientsHolder.clientSettings(clientName);
            } else {
                return getClientsHolderSafe(projectId).clientSettings(clientName);
            }
        }

        void closeRepositoryClients(ProjectId projectId, String repositoryName) {
            if (projectId == null || ProjectId.DEFAULT.equals(projectId)) {
                clusterClientsHolder.closeRepositoryClients(repositoryName);
            } else {
                final var old = perProjectClientsHolders.get(projectId);
                if (old != null) {
                    old.closeRepositoryClients(repositoryName);
                }
            }
        }

        // package private for tests
        ClusterClientsHolder getClusterClientsHolder() {
            return clusterClientsHolder;
        }

        // package private for tests
        Map<ProjectId, ClientsHolder> getPerProjectClientsHolders() {
            return perProjectClientsHolders == null ? null : Map.copyOf(perProjectClientsHolders);
        }

        private boolean newOrUpdated(ProjectId projectId, Map<String, GoogleCloudStorageClientSettings> currentClientSettings) {
            final var old = perProjectClientsHolders.get(projectId);
            if (old == null) {
                return true;
            }
            return currentClientSettings.equals(old.allClientSettings()) == false;
        }

        private ClientsHolder getClientsHolderSafe(ProjectId projectId) {
            assert ProjectId.DEFAULT.equals(projectId) == false;
            final var clientsHolder = perProjectClientsHolders.get(projectId);
            if (clientsHolder == null) {
                throw new IllegalArgumentException("No GCS client is configured for project [" + projectId + "]");
            }
            return clientsHolder;
        }
    }

    abstract class ClientsHolder implements Releasable {

        /**
         * Dictionary of client instances. Client instances are built lazily from the
         * latest settings. Clients are cached by a composite repositoryName key.
         */
        protected volatile Map<String, RefCountedStorage> clientCache = emptyMap();

        /**
         * Get the current client settings for all clients in this holder.
         */
        protected abstract Map<String, GoogleCloudStorageClientSettings> allClientSettings();

        /**
         * Attempts to retrieve a client from the cache. If the client does not exist it
         * will be created from the latest settings and will populate the cache. The
         * returned instance should not be cached by the calling code. Instead, for each
         * use, the (possibly updated) instance should be requested by calling this
         * method.
         *
         * @param clientName name of the client settings used to create the client
         * @param repositoryName name of the repository that would use the client
         * @return a cached client storage instance that can be used to manage objects
         *         (blobs)
         */
        StorageReference client(final String clientName, final String repositoryName, final GcsRepositoryStatsCollector statsCollector) {
            {
                final StorageReference reference;
                final RefCountedStorage storage = clientCache.get(repositoryName);
                if (storage != null && (reference = storage.getReference()) != null) {
                    return reference;
                }
            }
            synchronized (this) {
                final RefCountedStorage existing = clientCache.get(repositoryName);

                if (existing != null) {
                    var reference = existing.getReference();
                    // We are synchronized with client close and settings refresh,
                    // so it should be impossible that this instance is closed here.
                    assert reference != null;

                    return reference;
                }

                final GoogleCloudStorageClientSettings settings = clientSettings(clientName);

                logger.debug(() -> format("creating GCS client with client_name [%s], endpoint [%s]", clientName, settings.getHost()));
                final Apache5HttpTransport httpTransport;
                try {
                    httpTransport = createHttpTransport(settings);
                } catch (GeneralSecurityException | IOException e) {
                    throw new RuntimeException(e);
                }
                final MeteredStorage storage = createClient(httpTransport, settings, statsCollector);
                final RefCountedStorage refCountedStorage = new RefCountedStorage(httpTransport, storage);
                clientCache = Maps.copyMapWithAddedEntry(clientCache, repositoryName, refCountedStorage);
                return refCountedStorage.getReference();
            }
        }

        public GoogleCloudStorageClientSettings clientSettings(String clientName) {
            final GoogleCloudStorageClientSettings settings = allClientSettings().get(clientName);

            if (settings == null) {
                throw new IllegalArgumentException(
                    "Unknown client name [" + clientName + "]. Existing client configs: " + allClientSettings().keySet()
                );
            }

            return settings;
        }

        synchronized void closeRepositoryClients(String repositoryName) {
            var updatedCache = new HashMap<String, RefCountedStorage>();
            for (var entry : clientCache.entrySet()) {
                if (entry.getKey().equals(repositoryName)) {
                    entry.getValue().close();
                } else {
                    updatedCache.put(entry.getKey(), entry.getValue());
                }
            }

            clientCache = updatedCache;
        }

        // package private for tests
        final boolean hasCachedClientForRepository(String repositoryName) {
            return clientCache.containsKey(repositoryName);
        }

        @Override
        public synchronized void close() {
            for (var entry : clientCache.entrySet()) {
                entry.getValue().close();
            }
        }
    }

    final class ClusterClientsHolder extends ClientsHolder {

        private volatile Map<String, GoogleCloudStorageClientSettings> clientSettings = emptyMap();

        @Override
        protected Map<String, GoogleCloudStorageClientSettings> allClientSettings() {
            return clientSettings;
        }

        /**
         * Refreshes the client settings and clears the client cache. Subsequent calls to
         * {@code GoogleCloudStorageService#client} will return new clients constructed
         * using the parameter settings.
         *
         * @param clientsSettings the new settings used for building clients for subsequent requests
         */
        synchronized void refreshAndClearCache(Map<String, GoogleCloudStorageClientSettings> clientsSettings) {
            var current = this.clientCache;
            this.clientCache = emptyMap();
            this.clientSettings = Maps.ofEntries(clientsSettings.entrySet());

            for (var refCountedStorage : current.values()) {
                refCountedStorage.close();
            }
        }
    }

    final class PerProjectClientsHolder extends ClientsHolder {

        private final Map<String, GoogleCloudStorageClientSettings> clientSettings;

        PerProjectClientsHolder(Map<String, GoogleCloudStorageClientSettings> clientSettings) {
            this.clientSettings = clientSettings;
        }

        @Override
        protected Map<String, GoogleCloudStorageClientSettings> allClientSettings() {
            return clientSettings;
        }
    }
}
