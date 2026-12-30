/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.kibana;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.core.security.authc.Authentication;
import org.elasticsearch.xpack.core.security.authc.AuthenticationField;
import org.elasticsearch.xpack.core.security.authc.AuthenticationResult;
import org.elasticsearch.xpack.core.security.authc.AuthenticationTestHelper;
import org.elasticsearch.xpack.core.security.authc.ProfileUidLookup;
import org.elasticsearch.xpack.core.security.authc.RealmConfig;
import org.elasticsearch.xpack.core.security.authc.RealmDomain;
import org.elasticsearch.xpack.core.security.authc.Subject;
import org.elasticsearch.xpack.core.security.authc.service.ServiceAccountSettings;
import org.elasticsearch.xpack.core.security.user.User;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;

public class KibanaPrincipalResolverTests extends ESTestCase {

    private static final Map<String, Object> UNKNOWN = Map.of("known", false);

    /**
     * The authentications the stub profile lookup was called with.
     */
    private final List<Authentication> lookups = new ArrayList<>();
    /**
     * The uid the stub profile lookup answers with, {@code null} for no profile.
     */
    private String profileUid;
    private final ProfileUidLookup profileUidLookup = (authentication, listener) -> {
        lookups.add(authentication);
        listener.onResponse(profileUid);
    };
    private final KibanaPrincipalResolver resolver = new KibanaPrincipalResolver(profileUidLookup);

    public void testRunAsHasNoPrincipal() {
        profileUid = randomProfileUid();
        // also when the impersonated user is one that would otherwise be derived
        final Authentication authentication = randomBoolean()
            ? AuthenticationTestHelper.builder().realm().runAs().build()
            : AuthenticationTestHelper.builder().realm().runAs().user(new User("12345")).realmRef(cloudSamlRealm(null)).build();
        assertThat(authentication.isRunAs(), is(true));

        assertThat(resolve(authentication), equalTo(UNKNOWN));
        assertThat(lookups, empty());
    }

    public void testServiceAccountResolvesToItself() {
        final Authentication authentication = AuthenticationTestHelper.builder().serviceAccount().build();
        assertThat(authentication.getEffectiveSubject().getType(), is(Subject.Type.SERVICE_ACCOUNT));

        assertThat(resolve(authentication), equalTo(known("service_account", authentication.getEffectiveSubject().getUser().principal())));
        assertThat(lookups, empty());
    }

    public void testCloudServiceAccountResolvesToItself() {
        final String serviceAccountId = randomAlphanumericOfLength(20);
        final Authentication authentication = AuthenticationTestHelper.randomCloudServiceAccountAuthentication(serviceAccountId);
        assertThat(authentication.getEffectiveSubject().getType(), is(Subject.Type.CLOUD_SERVICE_ACCOUNT));

        assertThat(resolve(authentication), equalTo(known("service_account", serviceAccountId)));
        assertThat(lookups, empty());
    }

    public void testApiKeyCreatedByServiceAccountResolvesToThatServiceAccount() {
        final Authentication authentication = apiKeyAuthentication(
            "elastic/kibana",
            ServiceAccountSettings.REALM_NAME,
            ServiceAccountSettings.REALM_TYPE
        );

        assertThat(resolve(authentication), equalTo(known("service_account", "elastic/kibana")));
        assertThat(lookups, empty());
    }

    public void testCloudApiKeyHasNoPrincipal() {
        final Authentication authentication = AuthenticationTestHelper.randomCloudApiKeyAuthentication();
        assertThat(authentication.getEffectiveSubject().getType(), is(Subject.Type.CLOUD_API_KEY));

        assertThat(resolve(authentication), equalTo(UNKNOWN));
        assertThat(lookups, empty());
    }

    public void testCrossClusterAccessHasNoPrincipal() {
        final Authentication authentication = AuthenticationTestHelper.builder().crossClusterAccess().build();
        assertThat(authentication.getEffectiveSubject().getType(), is(Subject.Type.CROSS_CLUSTER_ACCESS));

        assertThat(resolve(authentication), equalTo(UNKNOWN));
        assertThat(lookups, empty());
    }

    public void testCloudManagedCloudSamlUserIsDerivedWithoutLookup() throws Exception {
        final String username = randomAlphanumericOfLength(12);
        final Authentication authentication = cloudSamlUserAuthentication(username, Map.of("managed_by", "cloud"));
        assertThat(authentication.getEffectiveSubject().getType(), is(Subject.Type.USER));

        assertThat(resolve(authentication), equalTo(known("user", independentlyDerivedUid(username))));
        assertThat(lookups, empty());
    }

    public void testCloudSamlUserWithoutCloudManagedCredentialGoesThroughTheLookup() {
        // the same realm, but the credential is not managed by Cloud: the user has an activated profile, which is looked up
        final Authentication authentication = randomBoolean()
            ? Authentication.newRealmAuthentication(new User(randomAlphanumericOfLength(12)), cloudSamlRealm(null))
            : cloudSamlUserAuthentication(randomAlphanumericOfLength(12), Map.of("managed_by", "elasticsearch"));

        profileUid = randomProfileUid();
        assertThat(resolve(authentication), equalTo(known("user", profileUid)));
        assertThat(lookups, contains(authentication));

        profileUid = null;
        assertThat(resolve(authentication), equalTo(UNKNOWN));
        assertThat(lookups, contains(authentication, authentication));
    }

    public void testProfileUidIsDerivedOnlyForCloudManagedCloudSamlUserOutsideADomain() {
        final User user = new User(randomAlphanumericOfLength(12));
        final Map<String, Object> cloudManaged = Map.of("managed_by", randomFrom("cloud", "CLOUD", "Cloud"));
        final RealmDomain domain = new RealmDomain(
            "cloud-domain",
            Set.of(new RealmConfig.RealmIdentifier("saml", KibanaPrincipalResolver.CLOUD_SAML_REALM_NAME))
        );

        assertThat(KibanaPrincipalResolver.hasDerivedProfileUid(subject(user, cloudSamlRealm(null), cloudManaged)), is(true));
        // each condition on its own is not enough
        assertThat(KibanaPrincipalResolver.hasDerivedProfileUid(subject(user, cloudSamlRealm(domain), cloudManaged)), is(false));
        assertThat(
            KibanaPrincipalResolver.hasDerivedProfileUid(
                subject(user, new Authentication.RealmRef("another-saml", "saml", "node"), cloudManaged)
            ),
            is(false)
        );
        assertThat(KibanaPrincipalResolver.hasDerivedProfileUid(subject(user, cloudSamlRealm(null), Map.of())), is(false));
        assertThat(
            KibanaPrincipalResolver.hasDerivedProfileUid(subject(user, cloudSamlRealm(null), Map.of("managed_by", "elasticsearch"))),
            is(false)
        );
        assertThat(
            KibanaPrincipalResolver.hasDerivedProfileUid(subject(user, cloudSamlRealm(null), Map.of("managed_by", true))),
            is(false)
        );
    }

    public void testApiKeyCreatedByCloudSamlUserGoesThroughTheLookup() {
        // an Elasticsearch API key is never derived, also when it was created from the Elastic Cloud SAML realm
        final Authentication authentication = apiKeyAuthentication(
            randomAlphanumericOfLength(12),
            KibanaPrincipalResolver.CLOUD_SAML_REALM_NAME,
            "saml"
        );

        profileUid = randomProfileUid();
        assertThat(resolve(authentication), equalTo(known("user", profileUid)));
        assertThat(lookups, contains(authentication));

        profileUid = null;
        assertThat(resolve(authentication), equalTo(UNKNOWN));
        assertThat(lookups, contains(authentication, authentication));
    }

    public void testDerivedUidMatchesTheProfileUidFormula() throws Exception {
        // a fixed value, u_<base64url(sha256("12345"))>_0, so that a change to the formula is noticed
        assertThat(KibanaPrincipalResolver.deriveProfileUid("12345"), equalTo("u_WZRHGrsBESr8wYFZ9sx0tPURuZgG2lmzyvWpwXPKz8U_0"));
        final String username = randomUnicodeOfLengthBetween(1, 32);
        assertThat(KibanaPrincipalResolver.deriveProfileUid(username), equalTo(independentlyDerivedUid(username)));
    }

    public void testCloudSamlUserUnderDomainGoesThroughTheLookup() {
        final RealmDomain domain = new RealmDomain(
            "cloud-domain",
            Set.of(new RealmConfig.RealmIdentifier("saml", KibanaPrincipalResolver.CLOUD_SAML_REALM_NAME))
        );
        final Authentication authentication = Authentication.newRealmAuthentication(
            new User(randomAlphanumericOfLength(12)),
            cloudSamlRealm(domain)
        );

        profileUid = null;
        assertThat(resolve(authentication), equalTo(UNKNOWN));
        assertThat(lookups, contains(authentication));

        profileUid = randomProfileUid();
        assertThat(resolve(authentication), equalTo(known("user", profileUid)));
        assertThat(lookups, contains(authentication, authentication));
    }

    public void testUserInAnotherRealmResolvesToTheirProfile() {
        final Authentication authentication = Authentication.newRealmAuthentication(
            new User(randomAlphaOfLength(8)),
            new Authentication.RealmRef("native1", "native", "node")
        );
        profileUid = randomProfileUid();

        assertThat(resolve(authentication), equalTo(known("user", profileUid)));
        assertThat(lookups, contains(authentication));
    }

    public void testUserInAnotherRealmWithoutProfileHasNoPrincipal() {
        final Authentication authentication = Authentication.newRealmAuthentication(
            new User(randomAlphaOfLength(8)),
            new Authentication.RealmRef("native1", "native", "node")
        );
        profileUid = null;

        assertThat(resolve(authentication), equalTo(UNKNOWN));
        assertThat(lookups, contains(authentication));
    }

    public void testApiKeyCreatedByUserInAnotherRealmResolvesToTheOwnersProfile() {
        final Authentication authentication = apiKeyAuthentication(randomAlphaOfLength(8), "native1", "native");

        profileUid = randomProfileUid();
        assertThat(resolve(authentication), equalTo(known("user", profileUid)));
        assertThat(lookups, contains(authentication));

        profileUid = null;
        assertThat(resolve(authentication), equalTo(UNKNOWN));
        assertThat(lookups, contains(authentication, authentication));
    }

    public void testLookupFailureIsPassedOn() {
        final KibanaPrincipalResolver failingResolver = new KibanaPrincipalResolver(
            (authentication, listener) -> listener.onFailure(new IllegalStateException("simulated lookup failure"))
        );
        final Authentication authentication = Authentication.newRealmAuthentication(
            new User(randomAlphaOfLength(8)),
            new Authentication.RealmRef("native1", "native", "node")
        );
        final PlainActionFuture<Map<String, Object>> future = new PlainActionFuture<>();

        failingResolver.resolve(authentication, future);

        // the lookup is specified never to fail. If it does, the resolver fails as well and does not answer null.
        final IllegalStateException e = expectThrows(IllegalStateException.class, future::actionGet);
        assertThat(e.getMessage(), equalTo("simulated lookup failure"));
    }

    private Map<String, Object> resolve(Authentication authentication) {
        final PlainActionFuture<Map<String, Object>> future = new PlainActionFuture<>();
        resolver.resolve(authentication, future);
        assertThat("the resolver answers without waiting", future.isDone(), is(true));
        final Map<String, Object> value = future.actionGet();
        assertThat("the resolver never completes with null", value, notNullValue());
        assertThat(value.get("known") instanceof Boolean, is(true));
        return value;
    }

    private static Map<String, Object> known(String type, String id) {
        return Map.of("known", true, "type", type, "id", id);
    }

    private static Authentication.RealmRef cloudSamlRealm(RealmDomain domain) {
        return new Authentication.RealmRef(KibanaPrincipalResolver.CLOUD_SAML_REALM_NAME, "saml", "node", domain);
    }

    private static Subject subject(User user, Authentication.RealmRef realm, Map<String, Object> metadata) {
        return new Subject(user, realm, TransportVersion.current(), metadata);
    }

    /**
     * A user of the Elastic Cloud SAML realm, outside any realm domain, with the given authentication metadata.
     */
    private static Authentication cloudSamlUserAuthentication(String username, Map<String, Object> metadata) {
        return Authentication.newCloudAuthentication(
            Authentication.AuthenticationType.TOKEN,
            Subject.Type.USER,
            AuthenticationResult.success(new User(username), metadata),
            "node",
            new RealmConfig.RealmIdentifier("saml", KibanaPrincipalResolver.CLOUD_SAML_REALM_NAME)
        );
    }

    private static Authentication apiKeyAuthentication(String username, String creatorRealmName, String creatorRealmType) {
        final Authentication authentication = AuthenticationTestHelper.builder()
            .apiKey()
            .user(new User(username))
            .metadata(
                Map.of(
                    AuthenticationField.API_KEY_CREATOR_REALM_NAME,
                    creatorRealmName,
                    AuthenticationField.API_KEY_CREATOR_REALM_TYPE,
                    creatorRealmType
                )
            )
            .build(false);
        assertThat(authentication.getEffectiveSubject().getType(), is(Subject.Type.API_KEY));
        return authentication;
    }

    private static String randomProfileUid() {
        return "u_" + randomAlphaOfLength(20) + "_" + randomIntBetween(0, 3);
    }

    /**
     * The derived uid computed with JDK classes only, independently of the helpers the resolver uses.
     */
    private static String independentlyDerivedUid(String username) throws Exception {
        final byte[] hash = MessageDigest.getInstance("SHA-256").digest(username.getBytes(StandardCharsets.UTF_8));
        return "u_" + Base64.getUrlEncoder().withoutPadding().encodeToString(hash) + "_0";
    }
}
