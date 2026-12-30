/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.gcs;

import com.google.api.gax.paging.Page;
import com.google.auth.Credentials;
import com.google.auth.oauth2.ComputeEngineCredentials;
import com.google.auth.oauth2.GoogleCredentials;
import com.google.cloud.storage.Blob;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.StorageException;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.common.ValidationException;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.workloadidentity.spi.WorkloadIdentityIssuerClient;
import org.elasticsearch.workloadidentity.spi.WorkloadIdentityRegistry;
import org.elasticsearch.xpack.esql.datasources.StorageIterator;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalUnavailableException;
import org.elasticsearch.xpack.esql.datasources.spi.FileDataSourceConfiguration.AuthMode;
import org.elasticsearch.xpack.esql.datasources.spi.InvalidListingContinuationException;
import org.elasticsearch.xpack.esql.datasources.spi.KeyRangeUnsupportedException;
import org.elasticsearch.xpack.esql.datasources.spi.StorageChildren;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProvider.ListingPage;
import org.junit.After;
import org.mockito.ArgumentCaptor;

import java.io.IOException;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.instanceOf;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/**
 * Unit tests for GcsStorageProvider.
 * Tests scheme validation, path extraction, and supported schemes.
 */
public class GcsStorageProviderTests extends ESTestCase {

    private final Storage mockStorage = mock(Storage.class);

    @After
    public void resetWorkloadIdentityRegistry() throws Exception {
        WorkloadIdentityRegistry.reset();
    }

    public void testFederatedAuthFailsWhenWorkloadIdentityDisabled() {
        WorkloadIdentityRegistry.setIssuerClient(new WorkloadIdentityIssuerClient() {
            @Override
            public boolean isEnabled() {
                return false;
            }

            @Override
            public void issueToken(IssueTokenRequest request, ActionListener<IssueTokenResponse> listener) {
                throw new UnsupportedOperationException("not expected");
            }
        });
        GcsConfiguration config = federatedConfiguration();
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> new GcsStorageProvider(config));
        assertThat(e.getMessage(), containsString("workload-identity"));
    }

    public void testNullConfigurationNamesTheMissingAuthSettingsOnFirstUse() {
        GcsStorageProvider provider = new GcsStorageProvider((GcsConfiguration) null);
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> provider.newObject(StoragePath.of("gs://my-bucket/data/file.parquet"))
        );
        assertEquals(GcsConfiguration.UNRESOLVED_AUTH_MESSAGE, e.getMessage());
    }

    public void testFederatedAuthBuildsWhenWorkloadIdentityEnabled() {
        WorkloadIdentityRegistry.setIssuerClient((request, listener) -> fail("token request is not expected during client construction"));
        assertNotNull(new GcsStorageProvider(federatedConfiguration()));
    }

    public void testFederatedAuthBuildsWithoutServiceAccountImpersonationUrl() {
        WorkloadIdentityRegistry.setIssuerClient((request, listener) -> fail("token request is not expected during client construction"));
        GcsConfiguration config = GcsConfiguration.fromFields(
            null,
            null,
            null,
            null,
            null,
            "jwt-audience",
            "//iam.googleapis.com/projects/123/locations/global/workloadIdentityPools/pool/providers/provider",
            null
        );
        assertNotNull(new GcsStorageProvider(config));
    }

    public void testFederatedAuthBuildsWithDefaultJwtAudience() {
        WorkloadIdentityRegistry.setIssuerClient((request, listener) -> fail("token request is not expected during client construction"));
        GcsConfiguration config = GcsConfiguration.fromFields(
            null,
            null,
            null,
            null,
            null,
            null,
            "//iam.googleapis.com/projects/123/locations/global/workloadIdentityPools/pool/providers/provider",
            null
        );
        assertNotNull(new GcsStorageProvider(config));
    }

    public void testFederatedAuthBuildsWithOverriddenJwtAudience() {
        WorkloadIdentityRegistry.setIssuerClient((request, listener) -> fail("token request is not expected during client construction"));
        GcsConfiguration config = federatedConfiguration();
        assertNotNull(new GcsStorageProvider(config));
    }

    private static GcsConfiguration federatedConfiguration() {
        return GcsConfiguration.fromFields(
            null,
            null,
            null,
            null,
            null,
            "jwt-audience",
            "//iam.googleapis.com/projects/123/locations/global/workloadIdentityPools/pool/providers/provider",
            "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/sa@project.iam.gserviceaccount.com:generateAccessToken"
        );
    }

    public void testSupportedSchemes() {
        GcsStorageProvider provider = new GcsStorageProvider(mockStorage);
        assertEquals(List.of("gs"), provider.supportedSchemes());
    }

    public void testInvalidSchemeThrows() {
        GcsStorageProvider provider = new GcsStorageProvider(mockStorage);
        StoragePath s3Path = StoragePath.of("s3://my-bucket/path/to/file.parquet");
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> provider.newObject(s3Path));
        assertTrue(e.getMessage().contains("GcsStorageProvider only supports gs:// scheme"));
    }

    public void testNewObjectWithValidGsPath() {
        GcsStorageProvider provider = new GcsStorageProvider(mockStorage);
        StoragePath path = StoragePath.of("gs://my-bucket/data/file.parquet");
        var obj = provider.newObject(path);
        assertNotNull(obj);
        assertEquals(path, obj.path());
    }

    public void testGsPathParsing() {
        StoragePath path = StoragePath.of("gs://my-bucket/data/sales.parquet");
        assertEquals("gs", path.scheme());
        assertEquals("my-bucket", path.host());
        assertEquals("/data/sales.parquet", path.path());
        assertEquals("sales.parquet", path.objectName());
    }

    public void testGsPathWithNestedDirectory() {
        StoragePath path = StoragePath.of("gs://my-bucket/warehouse/db/table/part-00000.parquet");
        assertEquals("gs", path.scheme());
        assertEquals("my-bucket", path.host());
        assertEquals("/warehouse/db/table/part-00000.parquet", path.path());
        assertEquals("part-00000.parquet", path.objectName());
    }

    public void testGsPathBucketOnly() {
        StoragePath path = StoragePath.of("gs://my-bucket/");
        assertEquals("gs", path.scheme());
        assertEquals("my-bucket", path.host());
        assertEquals("/", path.path());
    }

    public void testGsPathWithGlobPattern() {
        StoragePath path = StoragePath.of("gs://my-bucket/data/*.parquet");
        assertEquals("gs", path.scheme());
        assertTrue(path.isPattern());
        assertEquals("*.parquet", path.globPart());
    }

    public void testGsPathPatternPrefix() {
        StoragePath path = StoragePath.of("gs://my-bucket/data/2024/*.parquet");
        StoragePath prefix = path.patternPrefix();
        assertEquals("gs://my-bucket/data/2024/", prefix.toString());
    }

    public void testGsPathParentDirectory() {
        StoragePath path = StoragePath.of("gs://my-bucket/data/sales.parquet");
        StoragePath parent = path.parentDirectory();
        assertNotNull(parent);
        assertEquals("gs://my-bucket/data", parent.toString());
    }

    public void testGsPathAppendPath() {
        StoragePath base = StoragePath.of("gs://my-bucket/data");
        StoragePath appended = base.appendPath("sales.parquet");
        assertEquals("gs://my-bucket/data/sales.parquet", appended.toString());
    }

    public void testCredentialsFromAccessToken() throws Exception {
        GcsConfiguration config = GcsConfiguration.fromMap(Map.of("access_token", "ya29.token"));
        assertEquals(AuthMode.STATIC_CREDENTIALS, config.resolveAuthMode());
        GoogleCredentials creds = GcsStorageProvider.buildStaticCredentials(config);
        assertEquals("ya29.token", creds.getAccessToken().getTokenValue());
    }

    public void testCredentialsRequiresCredentialsRejectedAtCreate() {
        // auth=auto with no credentials, no federated settings resolves to nothing, so it is rejected at create time.
        ValidationException e = expectThrows(ValidationException.class, () -> GcsConfiguration.fromMap(Map.of("project_id", "my-project")));
        assertTrue(e.getMessage().contains("GCS data source requires credentials"));
    }

    public void testEmptyAccessTokenTreatedAsAbsent() {
        // An empty access token is treated as absent rather than building OAuth credentials with an empty token, so
        // auth=auto has nothing to resolve and is rejected at create time.
        ValidationException e = expectThrows(
            ValidationException.class,
            () -> GcsConfiguration.fromMap(Map.of("access_token", "", "project_id", "my-project"))
        );
        assertTrue(e.getMessage().contains("GCS data source requires credentials"));
    }

    public void testWhitespaceServiceAccountTreatedAsAbsent() {
        // A whitespace-only service-account credentials blob is treated as absent (consistent with the
        // access_token path) rather than handed to ServiceAccountCredentials.fromStream as garbage JSON.
        ValidationException e = expectThrows(
            ValidationException.class,
            () -> GcsConfiguration.fromMap(Map.of("credentials", "   ", "project_id", "my-project"))
        );
        assertTrue(e.getMessage().contains("GCS data source requires credentials"));
    }

    /**
     * auth=managed_identity resolves to MANAGED_IDENTITY and the switch arm builds {@link ComputeEngineCredentials}
     * from the production seam.
     */
    public void testManagedIdentityCredentialsReturnsComputeEngine() throws Exception {
        GcsConfiguration config = GcsConfiguration.fromMap(Map.of("auth", "managed_identity"));
        assertEquals(AuthMode.MANAGED_IDENTITY, config.resolveAuthMode());
        Credentials creds = new GcsStorageProvider(mockStorage).buildManagedIdentityCredentials();
        assertThat(creds, instanceOf(ComputeEngineCredentials.class));
    }

    /**
     * {@link GcsStorageProvider#buildManagedIdentityCredentials()} — the seam the MANAGED_IDENTITY switch arm calls —
     * is overridable, so tests can inject a credential backed by a mock HTTP transport instead of the GCE metadata
     * server. Verifies the override is honored; the arm→seam routing is exercised end-to-end by the ITs.
     */
    public void testManagedIdentityCredentialsSeamIsOverridable() throws Exception {
        GoogleCredentials injected = GoogleCredentials.create(new com.google.auth.oauth2.AccessToken("seam-token", null));
        GcsStorageProvider provider = new GcsStorageProvider(mockStorage) {
            @Override
            protected Credentials buildManagedIdentityCredentials() {
                return injected;
            }
        };
        assertSame(injected, provider.buildManagedIdentityCredentials());
    }
    // -- listChildren: currentDirectory-level splitting into files and subdirectories --

    @SuppressWarnings("unchecked")
    private GcsStorageProvider providerListing(List<Blob> blobs) {
        Page<Blob> page = mock(Page.class);
        when(page.getValues()).thenReturn(blobs);
        when(page.hasNextPage()).thenReturn(false);
        Storage storage = mock(Storage.class);
        when(storage.list(eq("bucket"), any(Storage.BlobListOption[].class))).thenReturn(page);
        return new GcsStorageProvider(storage);
    }

    private static Blob blob(String name, long size) {
        Blob blob = mock(Blob.class);
        when(blob.getName()).thenReturn(name);
        when(blob.getSize()).thenReturn(size);
        when(blob.getUpdateTimeOffsetDateTime()).thenReturn(null);
        return blob;
    }

    public void testListChildrenSeparatesFilesFromDirectories() throws IOException {
        // The listing prefix's own marker object ("data/") is not a child; "/"-terminated pseudo-objects are dirs.
        GcsStorageProvider provider = providerListing(
            List.of(blob("data/", 0), blob("data/year=2024/", 0), blob("data/file.parquet", 123))
        );

        StorageChildren children = provider.listChildren(StoragePath.of("gs://bucket/data"), 10);

        assertEquals(List.of("gs://bucket/data/year=2024"), children.directories().stream().map(StoragePath::toString).toList());
        assertEquals(1, children.files().size());
        assertEquals("gs://bucket/data/file.parquet", children.files().get(0).path().toString());
        assertEquals(123L, children.files().get(0).length());
    }

    /** A directory wider than {@code limit} withdraws to {@code null} (the flat-listing fallback). */
    public void testListChildrenPastLimitReturnsNull() throws IOException {
        GcsStorageProvider provider = providerListing(
            List.of(blob("data/a.parquet", 1), blob("data/b.parquet", 1), blob("data/c.parquet", 1))
        );
        assertNull(provider.listChildren(StoragePath.of("gs://bucket/data"), 2));
    }

    /** Server-side {@code namePrefix} narrows the {@link Storage.BlobListOption#prefix} sent to GCS. */
    @SuppressWarnings("unchecked")
    public void testListObjectsWithNamePrefixNarrowsServerSidePrefix() throws IOException {
        for (boolean recursive : new boolean[] { true, false }) {
            Blob entry = blob("data/part-000.parquet", 42);
            Page<Blob> page = mock(Page.class);
            when(page.getValues()).thenReturn(List.of(entry));
            when(page.hasNextPage()).thenReturn(false);
            Storage storage = mock(Storage.class);
            when(storage.list(eq("bucket"), any(Storage.BlobListOption[].class))).thenReturn(page);
            GcsStorageProvider provider = new GcsStorageProvider(storage);

            try (StorageIterator it = provider.listObjects(StoragePath.of("gs://bucket/data"), "part-", recursive)) {
                assertTrue(it.hasNext());
                assertEquals("gs://bucket/data/part-000.parquet", it.next().path().toString());
                assertFalse(it.hasNext());
            }

            ArgumentCaptor<Storage.BlobListOption[]> optionsCaptor = ArgumentCaptor.forClass(Storage.BlobListOption[].class);
            verify(storage).list(eq("bucket"), optionsCaptor.capture());
            List<Storage.BlobListOption> captured = Arrays.asList(optionsCaptor.getValue());
            assertTrue("expected prefix data/part- in " + captured, captured.contains(Storage.BlobListOption.prefix("data/part-")));
            assertEquals(
                "currentDirectory() must match !recursive in " + captured,
                recursive == false,
                captured.contains(Storage.BlobListOption.currentDirectory())
            );
        }
    }

    @SuppressWarnings("unchecked")
    public void testListObjectsPageUsesPageTokenAndSkipsMarkers() throws IOException {
        Blob marker = blob("data/sub/", 0);
        Blob file = blob("data/part-000.parquet", 12);
        Page<Blob> page = mock(Page.class);
        when(page.getValues()).thenReturn(List.of(marker, file));
        when(page.hasNextPage()).thenReturn(true);
        when(page.getNextPageToken()).thenReturn("tok-next");
        Storage storage = mock(Storage.class);
        when(storage.list(eq("bucket"), any(Storage.BlobListOption[].class))).thenReturn(page);

        GcsStorageProvider provider = new GcsStorageProvider(storage);
        ListingPage result = provider.listObjectsPage(StoragePath.of("gs://bucket/data"), "part-", false, "tok-in");

        assertEquals(List.of("gs://bucket/data/part-000.parquet"), result.entries().stream().map(e -> e.path().toString()).toList());
        assertEquals("tok-next", result.nextToken());

        ArgumentCaptor<Storage.BlobListOption[]> captor = ArgumentCaptor.forClass(Storage.BlobListOption[].class);
        verify(storage).list(eq("bucket"), captor.capture());
        List<Storage.BlobListOption> opts = Arrays.asList(captor.getValue());
        assertTrue(opts.contains(Storage.BlobListOption.prefix("data/part-")));
        assertTrue(opts.contains(Storage.BlobListOption.currentDirectory()));
        assertTrue(opts.contains(Storage.BlobListOption.pageToken("tok-in")));
    }

    @SuppressWarnings("unchecked")
    public void testListObjectsRangePageUsesStartOffsetWithoutEndOffsetAndTrimsTwoSided() throws IOException {
        Blob equalStart = blob("data/k-\uE000", 1);
        Blob bmp = blob("data/k-\uFFFF", 2);
        Blob linearB = blob("data/k-\uD800\uDC00", 3);
        Blob pastEnd = blob("data/k-\uD83D\uDE00", 4);
        Page<Blob> page = mock(Page.class);
        when(page.getValues()).thenReturn(List.of(equalStart, bmp, linearB, pastEnd));
        when(page.hasNextPage()).thenReturn(true);
        when(page.getNextPageToken()).thenReturn("tok-more");
        Storage storage = mock(Storage.class);
        when(storage.list(eq("bucket"), any(Storage.BlobListOption[].class))).thenReturn(page);

        GcsStorageProvider provider = new GcsStorageProvider(storage);
        assertTrue(provider.supportsKeyRangeListing());
        ListingPage result = provider.listObjectsRangePage(
            StoragePath.of("gs://bucket/data"),
            "k-",
            true,
            "data/k-\uE000",
            "data/k-\uD800\uDC00",
            7,
            null
        );

        assertEquals(
            List.of("gs://bucket/data/k-\uFFFF", "gs://bucket/data/k-\uD800\uDC00"),
            result.entries().stream().map(e -> e.path().toString()).toList()
        );
        assertNull("nextToken must clear once a key > endInclusive is seen", result.nextToken());

        ArgumentCaptor<Storage.BlobListOption[]> captor = ArgumentCaptor.forClass(Storage.BlobListOption[].class);
        verify(storage).list(eq("bucket"), captor.capture());
        List<Storage.BlobListOption> opts = Arrays.asList(captor.getValue());
        assertTrue(opts.contains(Storage.BlobListOption.prefix("data/k-")));
        assertTrue(opts.contains(Storage.BlobListOption.startOffset("data/k-\uE000")));
        assertTrue(opts.contains(Storage.BlobListOption.pageSize(7)));
        assertFalse(opts.contains(Storage.BlobListOption.currentDirectory()));
        assertFalse("must never send endOffset: " + opts, opts.stream().anyMatch(o -> o.toString().contains("endOffset")));
    }

    @SuppressWarnings("unchecked")
    public void testListObjectsRangePageSendsCurrentDirectoryWhenNonRecursive() throws IOException {
        Blob item = blob("data/p-2", 5);
        Page<Blob> page = mock(Page.class);
        when(page.getValues()).thenReturn(List.of(item));
        when(page.hasNextPage()).thenReturn(false);
        Storage storage = mock(Storage.class);
        when(storage.list(eq("bucket"), any(Storage.BlobListOption[].class))).thenReturn(page);

        GcsStorageProvider provider = new GcsStorageProvider(storage);
        ListingPage result = provider.listObjectsRangePage(StoragePath.of("gs://bucket/data"), "p-", false, "data/p-1", null, 0, null);

        assertEquals(List.of("gs://bucket/data/p-2"), result.entries().stream().map(e -> e.path().toString()).toList());
        ArgumentCaptor<Storage.BlobListOption[]> captor = ArgumentCaptor.forClass(Storage.BlobListOption[].class);
        verify(storage).list(eq("bucket"), captor.capture());
        List<Storage.BlobListOption> opts = Arrays.asList(captor.getValue());
        assertTrue(opts.contains(Storage.BlobListOption.currentDirectory()));
        assertTrue(opts.contains(Storage.BlobListOption.startOffset("data/p-1")));
    }

    @SuppressWarnings("unchecked")
    public void testListObjectsRangePageSendsStartOffsetOnContinuationPage() throws IOException {
        Blob item = blob("data/p-2", 5);
        Page<Blob> page = mock(Page.class);
        when(page.getValues()).thenReturn(List.of(item));
        when(page.hasNextPage()).thenReturn(false);
        Storage storage = mock(Storage.class);
        when(storage.list(eq("bucket"), any(Storage.BlobListOption[].class))).thenReturn(page);

        GcsStorageProvider provider = new GcsStorageProvider(storage);
        ListingPage result = provider.listObjectsRangePage(StoragePath.of("gs://bucket/data"), "p-", true, "data/p-1", null, 0, "tok-2");

        assertEquals(List.of("gs://bucket/data/p-2"), result.entries().stream().map(e -> e.path().toString()).toList());
        assertNull(result.nextToken());

        ArgumentCaptor<Storage.BlobListOption[]> captor = ArgumentCaptor.forClass(Storage.BlobListOption[].class);
        verify(storage).list(eq("bucket"), captor.capture());
        List<Storage.BlobListOption> opts = Arrays.asList(captor.getValue());
        assertTrue(opts.contains(Storage.BlobListOption.startOffset("data/p-1")));
        assertTrue(opts.contains(Storage.BlobListOption.pageToken("tok-2")));
        assertFalse(opts.stream().anyMatch(o -> o.toString().contains("pageSize")));
    }

    @SuppressWarnings("unchecked")
    public void testListObjectsRangePageThrowsWhenStartOffsetIgnored() {
        Blob before = blob("data/p-0", 1);
        Page<Blob> page = mock(Page.class);
        when(page.getValues()).thenReturn(List.of(before));
        when(page.hasNextPage()).thenReturn(false);
        Storage storage = mock(Storage.class);
        when(storage.list(eq("bucket"), any(Storage.BlobListOption[].class))).thenReturn(page);

        GcsStorageProvider provider = new GcsStorageProvider(storage);
        expectThrows(
            KeyRangeUnsupportedException.class,
            () -> provider.listObjectsRangePage(StoragePath.of("gs://bucket/data"), "p-", true, "data/p-1", null, 10, null)
        );
    }

    public void testListObjectsRangePageReturnsEmptyWithoutListForEmptyOrReversedBounds() throws IOException {
        Storage storage = mock(Storage.class);
        GcsStorageProvider provider = new GcsStorageProvider(storage);

        ListingPage equalBounds = provider.listObjectsRangePage(
            StoragePath.of("gs://bucket/data"),
            "p-",
            true,
            "data/p-1",
            "data/p-1",
            10,
            null
        );
        assertEquals(List.of(), equalBounds.entries());
        assertNull(equalBounds.nextToken());

        ListingPage reversedBounds = provider.listObjectsRangePage(
            StoragePath.of("gs://bucket/data"),
            "p-",
            true,
            "data/p-2",
            "data/p-1",
            10,
            "tok-ignored"
        );
        assertEquals(List.of(), reversedBounds.entries());
        assertNull(reversedBounds.nextToken());

        verifyNoInteractions(storage);
    }

    public void testTestConnectionAnonymousSucceeds() {
        GcsConfiguration config = GcsConfiguration.fromFields(null, null, null, null, "anonymous");
        GcsStorageProvider provider = new GcsStorageProvider(config, null);
        provider.testConnection();
    }

    public void testTestConnection403Succeeds() {
        // A 403 on list-buckets means the credentials are valid but bucket-scoped. The probe should
        // succeed rather than fail so working credentials aren't flagged as broken.
        // Mock needed: Storage is the Google Cloud client and would call the real service; the test only scripts the error it throws.
        Storage storage = mock(Storage.class);
        when(storage.list(any(Storage.BucketListOption[].class))).thenThrow(new StorageException(403, "Forbidden", "forbidden", null));
        GcsStorageProvider provider = new GcsStorageProvider(storage);
        provider.testConnection();
    }

    /** A 403 that is not a missing permission, such as a disabled account, is a real failure and must be reported. */
    public void testTestConnection403WithOtherReasonPropagates() {
        // Mock needed: Storage is the Google Cloud client and would call the real service; the test only scripts the error it throws.
        Storage storage = mock(Storage.class);
        when(storage.list(any(Storage.BucketListOption[].class))).thenThrow(
            new StorageException(403, "Account disabled", "accountDisabled", null)
        );
        GcsStorageProvider provider = new GcsStorageProvider(storage);
        StorageException ex = expectThrows(StorageException.class, provider::testConnection);
        assertThat(ex.getMessage(), containsString("Account disabled"));
    }

    public void testTestConnection403WithoutReasonPropagates() {
        // Mock needed: same as above.
        Storage storage = mock(Storage.class);
        when(storage.list(any(Storage.BucketListOption[].class))).thenThrow(new StorageException(403, "Forbidden"));
        GcsStorageProvider provider = new GcsStorageProvider(storage);
        expectThrows(StorageException.class, provider::testConnection);
    }

    public void testTestConnectionOtherFailurePropagatesMessage() {
        // Mock needed: Storage is the Google Cloud client and would call the real service; the test only scripts the error it throws.
        Storage storage = mock(Storage.class);
        when(storage.list(any(Storage.BucketListOption[].class))).thenThrow(new StorageException(401, "Invalid Credentials"));
        GcsStorageProvider provider = new GcsStorageProvider(storage);
        StorageException ex = expectThrows(StorageException.class, provider::testConnection);
        assertThat(ex.getMessage(), containsString("Invalid Credentials"));
    }

    public void testPagedListingErrorTranslation() {
        StoragePath dir = StoragePath.of("gs://bucket/data");

        // 503 and 429 translate to ExternalUnavailableException on both page and range calls.
        Storage storage503 = mock(Storage.class);
        when(storage503.list(eq("bucket"), any(Storage.BlobListOption[].class))).thenThrow(new StorageException(503, "Unavailable"));
        GcsStorageProvider provider503 = new GcsStorageProvider(storage503);
        ExternalUnavailableException ex503 = expectThrows(
            ExternalUnavailableException.class,
            () -> provider503.listObjectsPage(dir, "", true, null)
        );
        assertTrue(ex503.throttling());
        expectThrows(ExternalUnavailableException.class, () -> provider503.listObjectsRangePage(dir, "", true, "data/a", null, 10, null));

        Storage storage429 = mock(Storage.class);
        when(storage429.list(eq("bucket"), any(Storage.BlobListOption[].class))).thenThrow(new StorageException(429, "Rate limited"));
        GcsStorageProvider provider429 = new GcsStorageProvider(storage429);
        ExternalUnavailableException ex429 = expectThrows(
            ExternalUnavailableException.class,
            () -> provider429.listObjectsPage(dir, "", true, "tok")
        );
        assertTrue(ex429.throttling());

        // 500 is retryable but not throttling.
        Storage storage500 = mock(Storage.class);
        when(storage500.list(eq("bucket"), any(Storage.BlobListOption[].class))).thenThrow(new StorageException(500, "Internal error"));
        GcsStorageProvider provider500 = new GcsStorageProvider(storage500);
        ExternalUnavailableException ex500 = expectThrows(
            ExternalUnavailableException.class,
            () -> provider500.listObjectsPage(dir, "", true, null)
        );
        assertFalse(ex500.throttling());

        // 400 with continuation token translates to InvalidListingContinuationException (never KeyRangeUnsupportedException).
        Storage storage400Tok = mock(Storage.class);
        when(storage400Tok.list(eq("bucket"), any(Storage.BlobListOption[].class))).thenThrow(new StorageException(400, "Bad token"));
        GcsStorageProvider provider400Tok = new GcsStorageProvider(storage400Tok);
        expectThrows(InvalidListingContinuationException.class, () -> provider400Tok.listObjectsPage(dir, "", true, "expired-tok"));
        expectThrows(
            InvalidListingContinuationException.class,
            () -> provider400Tok.listObjectsRangePage(dir, "", true, "data/a", null, 10, "expired-tok")
        );

        // 400 / 501 without token on range calls translate to KeyRangeUnsupportedException.
        Storage storage400NoTok = mock(Storage.class);
        when(storage400NoTok.list(eq("bucket"), any(Storage.BlobListOption[].class))).thenThrow(new StorageException(400, "Bad param"));
        GcsStorageProvider provider400NoTok = new GcsStorageProvider(storage400NoTok);
        expectThrows(
            KeyRangeUnsupportedException.class,
            () -> provider400NoTok.listObjectsRangePage(dir, "", true, "data/a", null, 10, null)
        );

        // 403 carries the storage.objects.list permission hint.
        Storage storage403 = mock(Storage.class);
        when(storage403.list(eq("bucket"), any(Storage.BlobListOption[].class))).thenThrow(new StorageException(403, "Forbidden"));
        GcsStorageProvider provider403 = new GcsStorageProvider(storage403);
        IOException ex403 = expectThrows(IOException.class, () -> provider403.listObjectsPage(dir, "", true, null));
        assertThat(ex403.getMessage(), containsString("storage.objects.list permission"));
    }

}
