/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.s3;

import software.amazon.awssdk.services.s3.S3Client;

import org.elasticsearch.common.ValidationException;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.datasources.datasource.PutDataSourceAction;
import org.elasticsearch.xpack.esql.datasources.spi.Configured;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;

import java.util.HashMap;
import java.util.Map;
import java.util.Set;

import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.not;
import static org.mockito.Mockito.mock;

public class S3ConfigurationTests extends ESTestCase {

    public void testFromFieldsWithAllFields() {
        S3Configuration config = S3Configuration.fromFields("ak", "sk", "http://endpoint", "us-west-2", null);
        assertNotNull(config);
        assertEquals("ak", config.accessKey());
        assertEquals("sk", config.secretKey());
        assertEquals("http://endpoint", config.endpoint());
        assertEquals("us-west-2", config.region());
        assertNull(config.auth());
        assertTrue(config.hasCredentials());
        assertFalse(config.isAnonymous());
    }

    public void testFromFieldsBackwardCompat() {
        S3Configuration config = S3Configuration.fromFields("ak", "sk", "http://endpoint", "us-west-2");
        assertNotNull(config);
        assertEquals("ak", config.accessKey());
        assertFalse(config.isAnonymous());
    }

    public void testAuthAnonymous() {
        S3Configuration config = S3Configuration.fromFields(null, null, "http://endpoint", "us-east-1", "anonymous");
        assertNotNull(config);
        assertTrue(config.isAnonymous());
        assertFalse(config.hasCredentials());
    }

    public void testAuthAnonymousCaseInsensitive() {
        S3Configuration config = S3Configuration.fromFields(null, null, "http://e", null, "ANONYMOUS");
        assertNotNull(config);
        assertTrue(config.isAnonymous());
        // case-insensitive fields normalized to lowercase
        assertEquals("anonymous", config.auth());
    }

    public void testUnsupportedAuthValueThrows() {
        ValidationException e = expectThrows(
            ValidationException.class,
            () -> S3Configuration.fromFields(null, null, "http://e", null, "unsupported")
        );
        assertThat(e.getMessage(), containsString("Unsupported auth value"));
    }

    public void testAuthManagedIdentity() {
        S3Configuration config = S3Configuration.fromFields(null, null, null, "us-east-1", "managed_identity");
        assertNotNull(config);
        assertTrue(config.isManagedIdentity());
        assertFalse(config.isAnonymous());
        assertFalse(config.hasCredentials());
    }

    public void testAuthManagedIdentityCaseInsensitive() {
        S3Configuration config = S3Configuration.fromFields(null, null, null, null, "MANAGED_IDENTITY");
        assertNotNull(config);
        assertTrue(config.isManagedIdentity());
        assertEquals("managed_identity", config.auth());
    }

    public void testAuthManagedIdentityAllowsRegionAndEndpoint() {
        S3Configuration config = S3Configuration.fromFields(null, null, "http://localhost:9000", "eu-west-1", "managed_identity");
        assertNotNull(config);
        assertTrue(config.isManagedIdentity());
        assertEquals("http://localhost:9000", config.endpoint());
        assertEquals("eu-west-1", config.region());
    }

    public void testAuthManagedIdentityConflictsWithAccessKey() {
        ValidationException e = expectThrows(
            ValidationException.class,
            () -> S3Configuration.fromFields("ak", null, null, null, "managed_identity")
        );
        assertThat(e.getMessage(), containsString("auth=managed_identity cannot be combined with explicit credentials"));
    }

    public void testAuthManagedIdentityConflictsWithSecretKey() {
        ValidationException e = expectThrows(
            ValidationException.class,
            () -> S3Configuration.fromFields(null, "sk", null, null, "managed_identity")
        );
        assertThat(e.getMessage(), containsString("auth=managed_identity cannot be combined with explicit credentials"));
    }

    public void testAuthManagedIdentityConflictsWithSessionToken() {
        var raw = new java.util.HashMap<String, Object>();
        raw.put("auth", "managed_identity");
        raw.put("session_token", "tok");
        ValidationException e = expectThrows(ValidationException.class, () -> S3Configuration.fromMap(raw));
        assertThat(e.getMessage(), containsString("auth=managed_identity cannot be combined with explicit credentials"));
    }

    public void testAuthAnonymousConflictsWithAccessKey() {
        ValidationException e = expectThrows(
            ValidationException.class,
            () -> S3Configuration.fromFields("ak", null, null, null, "anonymous")
        );
        assertThat(e.getMessage(), containsString("auth=anonymous cannot be combined with explicit credentials"));
    }

    public void testAuthAnonymousConflictsWithSecretKey() {
        ValidationException e = expectThrows(
            ValidationException.class,
            () -> S3Configuration.fromFields(null, "sk", null, null, "anonymous")
        );
        assertThat(e.getMessage(), containsString("auth=anonymous cannot be combined with explicit credentials"));
    }

    public void testAuthAnonymousConflictsWithBothKeys() {
        ValidationException e = expectThrows(
            ValidationException.class,
            () -> S3Configuration.fromFields("ak", "sk", null, null, "anonymous")
        );
        assertThat(e.getMessage(), containsString("auth=anonymous cannot be combined with explicit credentials"));
    }

    public void testAuthAnonymousConflictsWithCarriedForwardSecretHasDistinctMessage() {
        // No secret in this request at all — only carried forward from an existing stored data source. The
        // message must say so, not claim the request itself supplied credentials.
        Map<String, Object> raw = new HashMap<>();
        raw.put("auth", "anonymous");
        ValidationException e = expectThrows(ValidationException.class, () -> S3Configuration.fromMap(raw, Set.of("access_key")));
        assertThat(e.getMessage(), containsString("credentials carried over from the stored data source"));
        assertThat(e.getMessage(), not(containsString("explicit credentials")));
    }

    public void testAuthAnonymousAllowsEndpointAndRegion() {
        S3Configuration config = S3Configuration.fromFields(null, null, "http://localhost:9000", "eu-west-1", "anonymous");
        assertNotNull(config);
        assertTrue(config.isAnonymous());
        assertEquals("http://localhost:9000", config.endpoint());
        assertEquals("eu-west-1", config.region());
    }

    public void testFromFieldsAllNullReturnsNull() {
        assertNull(S3Configuration.fromFields(null, null, null, null, null));
    }

    public void testFromMapWithAuth() {
        S3Configuration config = S3Configuration.fromMap(Map.of("auth", "anonymous", "endpoint", "http://localhost:9000"));
        assertNotNull(config);
        assertTrue(config.isAnonymous());
        assertEquals("http://localhost:9000", config.endpoint());
    }

    public void testFromMapWithNullMapReturnsNull() {
        assertNull(S3Configuration.fromMap(null));
    }

    public void testFromMapWithEmptyMapReturnsNull() {
        assertNull(S3Configuration.fromMap(new HashMap<>()));
    }

    public void testFromMapWithPreexistingSecretsAndNoSettingsRejectsUnresolvedAuth() {
        ValidationException forNull = expectThrows(ValidationException.class, () -> S3Configuration.fromMap(null, Set.of()));
        assertThat(forNull.getMessage(), containsString(S3Configuration.UNRESOLVED_AUTH_MESSAGE));
        ValidationException forEmpty = expectThrows(ValidationException.class, () -> S3Configuration.fromMap(Map.of(), Set.of()));
        assertThat(forEmpty.getMessage(), containsString(S3Configuration.UNRESOLVED_AUTH_MESSAGE));
    }

    public void testFromMapWithNoSettingsAndCarriedForwardCredentialsBuildsConfig() {
        assertNotNull(S3Configuration.fromMap(Map.of(), Set.of("access_key", "secret_key")));
    }

    public void testFromMapRejectsUnknownKeys() {
        Map<String, Object> raw = new HashMap<>();
        raw.put("access_key", "ak");
        raw.put("header_row", false);
        ValidationException e = expectThrows(ValidationException.class, () -> S3Configuration.fromMap(raw));
        assertThat(e.getMessage(), containsString("unknown setting [header_row]"));
    }

    public void testFromQueryConfigDropsUnknownKeys() {
        Map<String, Object> raw = new HashMap<>();
        raw.put("access_key", "ak");
        raw.put("secret_key", "sk");
        raw.put("endpoint", "http://e");
        // Format-level options that the configuration map may carry; the storage plugin must ignore them.
        raw.put("header_row", false);
        raw.put("column_prefix", "f");

        Configured<S3Configuration> result = S3Configuration.fromQueryConfig(raw);
        S3Configuration config = result.value();
        assertNotNull(config);
        assertEquals("ak", config.accessKey());
        assertEquals("sk", config.secretKey());
        assertEquals("http://e", config.endpoint());
        assertNull(config.region());
        assertThat(result.consumedKeys(), containsInAnyOrder("access_key", "secret_key", "endpoint"));
    }

    public void testFromQueryConfigStillEnforcesAuthConflict() {
        Map<String, Object> raw = new HashMap<>();
        raw.put("auth", "anonymous");
        raw.put("access_key", "ak");
        raw.put("header_row", false);
        ValidationException e = expectThrows(ValidationException.class, () -> S3Configuration.fromQueryConfig(raw));
        assertThat(e.getMessage(), containsString("auth=anonymous cannot be combined with explicit credentials"));
    }

    public void testFromQueryConfigWithOnlyUnknownKeysReturnsNull() {
        Map<String, Object> raw = new HashMap<>();
        raw.put("header_row", false);
        raw.put("column_prefix", "f");
        Configured<S3Configuration> result = S3Configuration.fromQueryConfig(raw);
        assertNull(result.value());
        assertEquals(Set.of(), result.consumedKeys());
    }

    public void testFromQueryConfigConsumesRegion() {
        // region is a dataset-level key. fromQueryConfig must recognise it, include it in
        // consumedKeys(), and surface it via region() — so the storage provider seeds the right
        // signing region for the S3 client.
        Map<String, Object> raw = new HashMap<>();
        raw.put("auth", "anonymous");
        raw.put("region", "eu-west-1");
        raw.put("header_row", false); // dataset-level format key — should be dropped

        Configured<S3Configuration> result = S3Configuration.fromQueryConfig(raw);
        S3Configuration config = result.value();
        assertNotNull(config);
        assertEquals("eu-west-1", config.region());
        assertThat(result.consumedKeys(), containsInAnyOrder("auth", "region"));
    }

    public void testFromQueryConfigWithNullReturnsNull() {
        Configured<S3Configuration> result = S3Configuration.fromQueryConfig(null);
        assertNull(result.value());
        assertEquals(Set.of(), result.consumedKeys());
    }

    public void testEqualsWithAuth() {
        S3Configuration config1 = S3Configuration.fromFields(null, null, "http://ep", null, "anonymous");
        S3Configuration config2 = S3Configuration.fromFields(null, null, "http://ep", null, "anonymous");
        assertEquals(config1, config2);
        assertEquals(config1.hashCode(), config2.hashCode());
    }

    public void testNotEqualsWithDifferentAuth() {
        // Two resolvable configs differing only in auth: anonymous vs managed_identity (neither needs a secret).
        S3Configuration config1 = S3Configuration.fromFields(null, null, "http://ep", null, "anonymous");
        S3Configuration config2 = S3Configuration.fromFields(null, null, "http://ep", null, "managed_identity");
        assertNotEquals(config1, config2);
    }

    public void testSessionToken() {
        S3Configuration config = S3Configuration.fromFields("ak", "sk", "tok", "http://endpoint", "us-west-2", null);
        assertNotNull(config);
        assertEquals("ak", config.accessKey());
        assertEquals("sk", config.secretKey());
        assertEquals("tok", config.sessionToken());
        assertTrue(config.hasCredentials());
        assertFalse(config.isAnonymous());
    }

    public void testSessionTokenFromMap() {
        S3Configuration config = S3Configuration.fromMap(Map.of("access_key", "ak", "secret_key", "sk", "session_token", "tok"));
        assertNotNull(config);
        assertEquals("tok", config.sessionToken());
        assertTrue(config.hasCredentials());
    }

    public void testSessionTokenAbsentByDefault() {
        S3Configuration config = S3Configuration.fromFields("ak", "sk", "http://endpoint", "us-west-2");
        assertNotNull(config);
        assertNull(config.sessionToken());
    }

    public void testSessionTokenConflictsWithAuthAnonymous() {
        ValidationException e = expectThrows(
            ValidationException.class,
            () -> S3Configuration.fromFields(null, null, "tok", null, null, "anonymous")
        );
        assertThat(e.getMessage(), containsString("auth=anonymous cannot be combined with explicit credentials"));
    }

    public void testFromQueryConfigWithSessionToken() {
        Map<String, Object> raw = new HashMap<>();
        raw.put("access_key", "ak");
        raw.put("secret_key", "sk");
        raw.put("session_token", "tok");
        raw.put("header_row", false);

        Configured<S3Configuration> result = S3Configuration.fromQueryConfig(raw);
        S3Configuration config = result.value();
        assertNotNull(config);
        assertEquals("tok", config.sessionToken());
        assertThat(result.consumedKeys(), containsInAnyOrder("access_key", "secret_key", "session_token"));
    }

    public void testEqualsWithSessionToken() {
        S3Configuration config1 = S3Configuration.fromFields("ak", "sk", "tok", "http://ep", null, null);
        S3Configuration config2 = S3Configuration.fromFields("ak", "sk", "tok", "http://ep", null, null);
        assertEquals(config1, config2);
        assertEquals(config1.hashCode(), config2.hashCode());
    }

    public void testNotEqualsWithDifferentSessionToken() {
        S3Configuration config1 = S3Configuration.fromFields("ak", "sk", "tok1", "http://ep", null, null);
        S3Configuration config2 = S3Configuration.fromFields("ak", "sk", "tok2", "http://ep", null, null);
        assertNotEquals(config1, config2);
    }

    public void testFederatedAuthAllFields() {
        S3Configuration config = S3Configuration.fromFederatedFields(
            "arn:aws:iam::123456789012:role/example",
            "my-session",
            "arn:aws:iam::123456789012:role/example",
            "https://sts.us-east-1.amazonaws.com",
            "us-west-2",
            "http://endpoint",
            "us-east-1"
        );
        assertNotNull(config);
        assertTrue(config.hasFederatedAuth());
        assertFalse(config.hasCredentials());
        assertFalse(config.isAnonymous());
        assertEquals("arn:aws:iam::123456789012:role/example", config.roleArn());
        assertEquals("my-session", config.roleSessionName());
        assertEquals("arn:aws:iam::123456789012:role/example", config.jwtAudience());
        assertEquals("https://sts.us-east-1.amazonaws.com", config.stsEndpoint());
        assertEquals("us-west-2", config.stsRegion());
        assertEquals("us-east-1", config.region());
    }

    public void testFederatedAuthMinimalFields() {
        S3Configuration config = S3Configuration.fromFederatedFields("role-arn", null, "audience", null, null, null, null);
        assertNotNull(config);
        assertTrue(config.hasFederatedAuth());
        assertEquals("role-arn", config.roleArn());
        assertEquals("audience", config.jwtAudience());
        assertNull(config.roleSessionName());
        assertNull(config.stsEndpoint());
        assertNull(config.stsRegion());
    }

    public void testStsRegionFallsBackToDatasetRegion() {
        // When sts_region is absent, the STS client is expected to use the dataset-level region.
        // buildStsAsyncClient resolves: stsRegion() != null ? stsRegion() : region().
        // Verify the configuration exposes these correctly so the fallback chain works.
        S3Configuration config = S3Configuration.fromFederatedFields(
            "arn:aws:iam::123456789012:role/example",
            null,
            "audience",
            null,
            /* stsRegion= */ null,
            null,
            "ap-southeast-1"
        );
        assertNotNull(config);
        assertNull("sts_region absent — should not override dataset region", config.stsRegion());
        assertEquals("ap-southeast-1", config.region());
    }

    public void testFederatedAuthStsRegionDistinctFromBucketRegion() {
        S3Configuration config = S3Configuration.fromMap(
            Map.of("role_arn", "role-arn", "jwt_audience", "audience", "region", "eu-west-1", "sts_region", "us-east-1")
        );
        assertNotNull(config);
        assertTrue(config.hasFederatedAuth());
        assertEquals("eu-west-1", config.region());
        assertEquals("us-east-1", config.stsRegion());
    }

    public void testFederatedAuthRequiresRoleArn() {
        ValidationException e = expectThrows(
            ValidationException.class,
            () -> S3Configuration.fromFederatedFields(null, null, "audience", null, null, null, null)
        );
        assertThat(e.getMessage(), containsString("role_arn is required when federated authentication settings are configured"));
    }

    public void testFederatedAuthAllowsOmittingJwtAudience() {
        S3Configuration config = S3Configuration.fromFederatedFields("role-arn", null, null, null, null, null, null);
        assertNotNull(config);
        assertTrue(config.hasFederatedAuth());
        assertEquals("role-arn", config.roleArn());
        assertNull(config.jwtAudience());
    }

    public void testFederatedAuthConflictsWithCredentials() {
        ValidationException e = expectThrows(
            ValidationException.class,
            () -> S3Configuration.fromMap(
                Map.of("access_key", "ak", "secret_key", "sk", "role_arn", "role-arn", "jwt_audience", "audience")
            )
        );
        assertThat(e.getMessage(), containsString("explicit credentials cannot be combined with federated authentication settings"));
    }

    public void testFederatedAuthConflictsWithAuthAnonymous() {
        ValidationException e = expectThrows(
            ValidationException.class,
            () -> S3Configuration.fromMap(Map.of("auth", "anonymous", "role_arn", "role-arn", "jwt_audience", "audience"))
        );
        assertThat(e.getMessage(), containsString("auth=anonymous cannot be combined with federated authentication settings"));
    }

    public void testFederatedAuthFromMap() {
        S3Configuration config = S3Configuration.fromMap(Map.of("role_arn", "role-arn", "jwt_audience", "audience", "region", "eu-west-1"));
        assertNotNull(config);
        assertTrue(config.hasFederatedAuth());
        assertEquals("role-arn", config.roleArn());
        assertEquals("audience", config.jwtAudience());
        assertEquals("eu-west-1", config.region());
    }

    public void testFederatedAuthFromQueryConfigDropsUnknownKeys() {
        Map<String, Object> raw = new HashMap<>();
        raw.put("role_arn", "role-arn");
        raw.put("jwt_audience", "audience");
        raw.put("header_row", false);
        Configured<S3Configuration> result = S3Configuration.fromQueryConfig(raw);
        S3Configuration config = result.value();
        assertNotNull(config);
        assertTrue(config.hasFederatedAuth());
        assertThat(result.consumedKeys(), containsInAnyOrder("role_arn", "jwt_audience"));
    }

    // --- Explicit auth modes ---

    public void testAuthAutoIsAcceptedAndDefersToFields() {
        S3Configuration config = S3Configuration.fromMap(Map.of("auth", "auto", "access_key", "ak", "secret_key", "sk"));
        assertEquals("auto", config.auth());
        assertFalse(config.isAnonymous());
        assertFalse(config.isManagedIdentity());
        assertFalse(config.isStaticCredentials());
        assertFalse(config.isFederatedIdentity());
        assertTrue(config.hasCredentials());
    }

    public void testAuthStaticCredentialsExplicit() {
        S3Configuration config = S3Configuration.fromMap(Map.of("auth", "static_credentials", "access_key", "ak", "secret_key", "sk"));
        assertTrue(config.isStaticCredentials());
        assertFalse(config.isAnonymous());
        assertEquals("static_credentials", config.auth());
    }

    public void testAuthStaticCredentialsRequiresCredentials() {
        ValidationException e = expectThrows(
            ValidationException.class,
            () -> S3Configuration.fromMap(Map.of("auth", "static_credentials", "region", "us-east-1"))
        );
        assertThat(e.getMessage(), containsString("auth=static_credentials requires complete explicit credentials"));
    }

    public void testAuthStaticCredentialsRejectsPartialCredentials() {
        // A session token with no access/secret key is an incomplete static credential — explicit
        // static_credentials must reject it at validation time, not defer to the provider.
        var raw = new HashMap<String, Object>();
        raw.put("auth", "static_credentials");
        raw.put("session_token", "tok");
        ValidationException e = expectThrows(ValidationException.class, () -> S3Configuration.fromMap(raw));
        assertThat(e.getMessage(), containsString("auth=static_credentials requires complete explicit credentials"));
    }

    public void testAuthStaticCredentialsConflictsWithFederated() {
        ValidationException e = expectThrows(
            ValidationException.class,
            () -> S3Configuration.fromMap(
                Map.of("auth", "static_credentials", "access_key", "ak", "secret_key", "sk", "role_arn", "role", "jwt_audience", "aud")
            )
        );
        assertThat(e.getMessage(), containsString("auth=static_credentials cannot be combined with federated authentication settings"));
    }

    public void testAuthFederatedIdentityExplicit() {
        S3Configuration config = S3Configuration.fromMap(Map.of("auth", "federated_identity", "role_arn", "role", "jwt_audience", "aud"));
        assertTrue(config.isFederatedIdentity());
        assertFalse(config.isManagedIdentity());
        assertTrue(config.hasFederatedAuth());
        assertEquals("federated_identity", config.auth());
    }

    public void testAuthFederatedIdentityRequiresFederatedSettings() {
        ValidationException e = expectThrows(
            ValidationException.class,
            () -> S3Configuration.fromMap(Map.of("auth", "federated_identity", "region", "us-east-1"))
        );
        assertThat(e.getMessage(), containsString("auth=federated_identity requires federated authentication settings"));
    }

    public void testAuthFederatedIdentityConflictsWithCredentials() {
        ValidationException e = expectThrows(
            ValidationException.class,
            () -> S3Configuration.fromMap(
                Map.of("auth", "federated_identity", "access_key", "ak", "secret_key", "sk", "role_arn", "role", "jwt_audience", "aud")
            )
        );
        assertThat(e.getMessage(), containsString("auth=federated_identity cannot be combined with explicit credentials"));
    }

    // --- Backwards compatibility: deprecated value names are accepted, canonicalized on parse, and warn on every use ---

    public void testDeprecatedAuthNoneCanonicalizedToAnonymous() {
        S3Configuration config = S3Configuration.fromMap(Map.of("auth", "none", "endpoint", "http://localhost:9000"));
        assertEquals("anonymous", config.auth());
        assertTrue(config.isAnonymous());
        // The stored representation (what GET returns) holds the canonical value, not the deprecated alias.
        assertEquals("anonymous", config.toMap().get("auth"));
        assertWarnings("auth value [none] is deprecated; the canonical value is [anonymous]");
    }

    public void testDeprecatedAuthNoneCaseInsensitiveCanonicalized() {
        S3Configuration config = S3Configuration.fromMap(Map.of("auth", "NONE"));
        assertEquals("anonymous", config.auth());
        assertTrue(config.isAnonymous());
        assertWarnings("auth value [none] is deprecated; the canonical value is [anonymous]");
    }

    public void testDeprecatedAuthWorkloadIdentityCanonicalizedToManagedIdentity() {
        S3Configuration config = S3Configuration.fromMap(Map.of("auth", "workload_identity", "region", "us-east-1"));
        assertEquals("managed_identity", config.auth());
        assertTrue(config.isManagedIdentity());
        assertEquals("managed_identity", config.toMap().get("auth"));
        assertWarnings("auth value [workload_identity] is deprecated; the canonical value is [managed_identity]");
    }

    // --- addressing_style ---

    public void testAddressingStyleAbsent() {
        S3Configuration config = S3Configuration.fromFields("ak", "sk", "http://endpoint", "us-east-1");
        assertNull(config.addressingStyle());
    }

    public void testAddressingStyleAuto() {
        S3Configuration config = S3Configuration.fromMap(Map.of("access_key", "ak", "secret_key", "sk", "addressing_style", "auto"));
        assertEquals("auto", config.addressingStyle());
    }

    public void testAddressingStylePath() {
        S3Configuration config = S3Configuration.fromMap(Map.of("access_key", "ak", "secret_key", "sk", "addressing_style", "path"));
        assertEquals("path", config.addressingStyle());
    }

    public void testAddressingStyleVirtualHosted() {
        S3Configuration config = S3Configuration.fromMap(
            Map.of("access_key", "ak", "secret_key", "sk", "addressing_style", "virtual_hosted")
        );
        assertEquals("virtual_hosted", config.addressingStyle());
    }

    public void testAddressingStyleMixedCase() {
        S3Configuration config = S3Configuration.fromMap(
            Map.of("access_key", "ak", "secret_key", "sk", "addressing_style", "VIRTUAL_HOSTED")
        );
        assertEquals("virtual_hosted", config.addressingStyle());
    }

    public void testAddressingStyleInvalidValueThrows() {
        ValidationException e = expectThrows(
            ValidationException.class,
            () -> S3Configuration.fromMap(Map.of("access_key", "ak", "secret_key", "sk", "addressing_style", "bucket_style"))
        );
        assertThat(e.getMessage(), containsString("Unsupported addressing_style value [bucket_style]"));
        assertThat(e.getMessage(), containsString("supported values: [auto, path, virtual_hosted]"));
    }

    // --- resolveAddressingStyle ---

    public void testResolveAddressingStyleAbsentIsAuto() {
        S3Configuration config = S3Configuration.fromFields("ak", "sk", null, "us-east-1");
        assertEquals(S3Configuration.AddressingStyleMode.AUTO, config.resolveAddressingStyle());
    }

    public void testResolveAddressingStyleExplicitAutoIsAuto() {
        S3Configuration config = S3Configuration.fromMap(Map.of("access_key", "ak", "secret_key", "sk", "addressing_style", "auto"));
        assertEquals(S3Configuration.AddressingStyleMode.AUTO, config.resolveAddressingStyle());
    }

    public void testResolveAddressingStylePathIsPath() {
        // PATH forces path-style even without an endpoint override.
        S3Configuration config = S3Configuration.fromMap(Map.of("access_key", "ak", "secret_key", "sk", "addressing_style", "path"));
        assertEquals(S3Configuration.AddressingStyleMode.PATH, config.resolveAddressingStyle());
    }

    public void testResolveAddressingStyleVirtualHostedIsVirtualHosted() {
        S3Configuration config = S3Configuration.fromMap(
            Map.of("access_key", "ak", "secret_key", "sk", "addressing_style", "virtual_hosted")
        );
        assertEquals(S3Configuration.AddressingStyleMode.VIRTUAL_HOSTED, config.resolveAddressingStyle());
    }

    // --- S3CredentialIdentity ---

    public void testObjectWithoutIdentityNeverSharesCacheScope() {
        // The identity-less constructors must not fall back to a shared sentinel: two such objects for the
        // same path would otherwise share footer-cache entries regardless of the credentials behind them.
        // The S3 client is mocked because only the constructor runs; no request is ever issued.
        S3Client client = mock(S3Client.class);
        StoragePath path = StoragePath.of("s3://bucket/key.parquet");
        S3StorageObject a = new S3StorageObject(client, "bucket", "key.parquet", path);
        S3StorageObject b = new S3StorageObject(client, "bucket", "key.parquet", path);
        assertNotEquals(a.storageIdentity(), b.storageIdentity());
    }

    public void testObjectRejectsNullIdentity() {
        S3Client client = mock(S3Client.class);
        StoragePath path = StoragePath.of("s3://bucket/key.parquet");
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> new S3StorageObject(client, null, null, null, "bucket", "key.parquet", path)
        );
        assertThat(e.getMessage(), containsString("storageIdentity"));
    }

    public void testStorageIdentityStaticCredentialsDiffersByAccessKey() {
        S3Configuration a = S3Configuration.fromFields("ak1", "sk", "http://ep", "us-east-1");
        S3Configuration b = S3Configuration.fromFields("ak2", "sk", "http://ep", "us-east-1");
        assertNotEquals(S3CredentialIdentity.of(a), S3CredentialIdentity.of(b));
    }

    public void testStorageIdentityStaticCredentialsSameKeysSameIdentity() {
        S3Configuration a = S3Configuration.fromFields("ak", "sk", "http://ep", "us-east-1");
        S3Configuration b = S3Configuration.fromFields("ak", "sk", "http://ep", "us-east-1");
        assertEquals(S3CredentialIdentity.of(a), S3CredentialIdentity.of(b));
    }

    public void testStorageIdentityDiffersByRegion() {
        // With no endpoint, region selects the AWS partition, and bucket names are only unique within one:
        // two anonymous data sources in different partitions can address different objects by the same path.
        S3Configuration a = S3Configuration.fromFields(null, null, null, "us-east-1", "anonymous");
        S3Configuration b = S3Configuration.fromFields(null, null, null, "cn-north-1", "anonymous");
        assertNotEquals(S3CredentialIdentity.of(a), S3CredentialIdentity.of(b));
    }

    public void testStorageIdentityStaticCredentialsDiffersBySecretKey() {
        // An access key ID is not secret: a data source pairing it with a wrong secret must not be
        // served footers cached by the data source holding the real secret.
        S3Configuration a = S3Configuration.fromFields("ak", "right-secret", "http://ep", "us-east-1");
        S3Configuration b = S3Configuration.fromFields("ak", "wrong-secret", "http://ep", "us-east-1");
        assertNotEquals(S3CredentialIdentity.of(a), S3CredentialIdentity.of(b));
    }

    public void testStorageIdentityStaticCredentialsDiffersBySessionToken() {
        S3Configuration a = S3Configuration.fromFields("ak", "sk", "token-1", "http://ep", "us-east-1", null);
        S3Configuration b = S3Configuration.fromFields("ak", "sk", "token-2", "http://ep", "us-east-1", null);
        assertNotEquals(S3CredentialIdentity.of(a), S3CredentialIdentity.of(b));
    }

    public void testStorageIdentityDoesNotExposeSecrets() {
        S3Configuration config = S3Configuration.fromFields("ak", "super-secret-key", "super-secret-token", "http://ep", "us-east-1", null);
        String identity = S3CredentialIdentity.of(config).toString();
        assertFalse(identity, identity.contains("super-secret-key"));
        assertFalse(identity, identity.contains("super-secret-token"));
    }

    public void testStorageIdentityFederatedDiffersByRoleArn() {
        // Two federated configs at the same endpoint but different role ARNs must NOT share an identity.
        S3Configuration a = S3Configuration.fromFederatedFields("arn:aws:iam::111111:role/A", null, null, null, null, "http://ep", null);
        S3Configuration b = S3Configuration.fromFederatedFields("arn:aws:iam::222222:role/B", null, null, null, null, "http://ep", null);
        assertNotEquals(S3CredentialIdentity.of(a), S3CredentialIdentity.of(b));
    }

    public void testStorageIdentityFederatedSameRoleArnSameIdentity() {
        S3Configuration a = S3Configuration.fromFederatedFields(
            "arn:aws:iam::111:role/R",
            null,
            "audience",
            null,
            null,
            "http://ep",
            "us-east-1"
        );
        S3Configuration b = S3Configuration.fromFederatedFields(
            "arn:aws:iam::111:role/R",
            null,
            "audience",
            null,
            null,
            "http://ep",
            "us-east-1"
        );
        assertEquals(S3CredentialIdentity.of(a), S3CredentialIdentity.of(b));
    }

    public void testStorageIdentityFederatedDiffersByJwtAudience() {
        // The role's trust policy decides which audiences may assume it; a data source whose audience
        // STS would reject must not be served footers cached by one whose audience is accepted.
        S3Configuration a = S3Configuration.fromFederatedFields("arn:aws:iam::111:role/R", null, "trusted", null, null, "http://ep", null);
        S3Configuration b = S3Configuration.fromFederatedFields(
            "arn:aws:iam::111:role/R",
            null,
            "untrusted",
            null,
            null,
            "http://ep",
            null
        );
        assertNotEquals(S3CredentialIdentity.of(a), S3CredentialIdentity.of(b));
    }

    public void testStorageIdentityFederatedDiffersByRoleSessionName() {
        // IAM policies can condition on sts:RoleSessionName, so it can change what the session may read.
        S3Configuration a = S3Configuration.fromFederatedFields(
            "arn:aws:iam::111:role/R",
            "session-a",
            null,
            null,
            null,
            "http://ep",
            null
        );
        S3Configuration b = S3Configuration.fromFederatedFields(
            "arn:aws:iam::111:role/R",
            "session-b",
            null,
            null,
            null,
            "http://ep",
            null
        );
        assertNotEquals(S3CredentialIdentity.of(a), S3CredentialIdentity.of(b));
    }

    public void testStorageIdentityFederatedDiffersByStsEndpoint() {
        // Same role ARN but different STS endpoints implies a different trust domain.
        S3Configuration a = S3Configuration.fromFederatedFields(
            "arn:aws:iam::111:role/R",
            null,
            null,
            "https://sts.us-east-1.amazonaws.com",
            null,
            "http://ep",
            null
        );
        S3Configuration b = S3Configuration.fromFederatedFields(
            "arn:aws:iam::111:role/R",
            null,
            null,
            "https://sts.eu-west-1.amazonaws.com",
            null,
            "http://ep",
            null
        );
        assertNotEquals(S3CredentialIdentity.of(a), S3CredentialIdentity.of(b));
    }

    public void testStorageIdentityFederatedDiffersByStsRegion() {
        // With no sts_endpoint override, sts_region selects the regional STS endpoint and its AWS partition.
        S3Configuration a = S3Configuration.fromFederatedFields(
            "arn:aws:iam::111:role/R",
            null,
            null,
            null,
            "us-east-1",
            "http://ep",
            null
        );
        S3Configuration b = S3Configuration.fromFederatedFields(
            "arn:aws:iam::111:role/R",
            null,
            null,
            null,
            "cn-north-1",
            "http://ep",
            null
        );
        assertNotEquals(S3CredentialIdentity.of(a), S3CredentialIdentity.of(b));
    }

    public void testStorageIdentityAnonymousAndManagedIdentityHaveDifferentIdentities() {
        // anonymous has no credentials; managed_identity uses the node's IAM role. They can have
        // different access levels at the same endpoint and must not share footer cache entries.
        S3Configuration anon = S3Configuration.fromFields(null, null, "http://ep", "us-east-1", "anonymous");
        S3Configuration managed = S3Configuration.fromFields(null, null, "http://ep", "us-east-1", "managed_identity");
        assertNotEquals(S3CredentialIdentity.of(anon), S3CredentialIdentity.of(managed));
    }

    public void testStorageIdentityFederatedDiffersFromAnonymousAtSameEndpoint() {
        S3Configuration federated = S3Configuration.fromFederatedFields(
            "arn:aws:iam::111:role/R",
            null,
            null,
            null,
            null,
            "http://ep",
            "us-east-1"
        );
        S3Configuration anon = S3Configuration.fromFields(null, null, "http://ep", "us-east-1", "anonymous");
        assertNotEquals(S3CredentialIdentity.of(federated), S3CredentialIdentity.of(anon));
    }

    public void testStorageIdentityDiffersByEndpoint() {
        S3Configuration a = S3Configuration.fromFields("ak", "sk", "http://ep1", "us-east-1");
        S3Configuration b = S3Configuration.fromFields("ak", "sk", "http://ep2", "us-east-1");
        assertNotEquals(S3CredentialIdentity.of(a), S3CredentialIdentity.of(b));
    }

    public void testStorageIdentityNullEndpointDoesNotThrow() {
        S3Configuration config = S3Configuration.fromFields("ak", "sk", null, "us-east-1");
        assertNotNull(S3CredentialIdentity.of(config));
    }

    public void testDataSourceAuditSettings() {
        var configuration = S3Configuration.fromMap(Map.of("auth", "anonymous"));
        var secretFields = S3Configuration.secretFieldNames();

        for (var field : configuration.fieldNames()) {
            var request = new PutDataSourceAction.Request(
                TEST_REQUEST_TIMEOUT,
                TEST_REQUEST_TIMEOUT,
                "datasource",
                "s3",
                null,
                Map.of(field, "test-value")
            );

            assertEquals(
                "Unexpected audit value for setting [" + field + "]",
                secretFields.contains(field) ? "::es_redacted::" : "test-value",
                request.auditFields().get("settings." + field)
            );
        }
    }
}
