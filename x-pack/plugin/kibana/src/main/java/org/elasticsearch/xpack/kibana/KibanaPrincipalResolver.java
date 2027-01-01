/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.kibana;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.hash.MessageDigests;
import org.elasticsearch.xpack.core.security.authc.Authentication;
import org.elasticsearch.xpack.core.security.authc.AuthenticationField;
import org.elasticsearch.xpack.core.security.authc.ProfileUidLookup;
import org.elasticsearch.xpack.core.security.authc.Subject;
import org.elasticsearch.xpack.core.security.authc.service.ServiceAccountSettings;
import org.elasticsearch.xpack.core.security.authz.support.DlsPrincipalResolver;
import org.elasticsearch.xpack.core.security.authz.support.ResolvedDlsPrincipal;

import java.nio.charset.StandardCharsets;
import java.util.Map;

/**
 * Resolves the Kibana principal behind an authentication: who Kibana considers the owner of the documents the caller writes.
 * A principal is either a user, identified by a user profile uid, or a service account, identified by its name. The answer has
 * to be the one Kibana stores in {@code principal_type} and {@code principal_id}, so that an implicitly granted document level
 * security query that filters on those fields limits callers to their own documents.
 * <p>
 * Users of the Elastic Cloud SAML realm who authenticate with a Cloud-managed credential get the uid Kibana derives for them
 * without a profile document. They must resolve before they ever log in to Kibana, and without a search. Every other user,
 * and the owner of every Elasticsearch API key, resolves through the profile lookup and has no principal until a profile is
 * activated.
 * <p>
 * The result is always a map with a boolean {@code known} entry, and never {@code null}. A user without an activated profile
 * resolves to {@code {"known":false}}. A profile lookup that fails is not such a user: the failure is passed on, and the
 * request that needed the principal fails.
 */
public class KibanaPrincipalResolver implements DlsPrincipalResolver {

    // Mirrors the realm Kibana derives profile uids for in
    // x-pack/platform/plugins/shared/security/server/user_profile/cloud_user_profile_id.ts in the Kibana repo.
    static final String CLOUD_SAML_REALM_NAME = "cloud-saml-kibana";
    static final String TYPE_USER = "user";
    static final String TYPE_SERVICE_ACCOUNT = "service_account";

    // The subject metadata entry that names who manages the credential the caller authenticated with. Kibana derives the
    // uid only for a Cloud-managed credential, and this entry is how that shows on an authentication.
    static final String MANAGED_BY_KEY = "managed_by";

    static final String TYPE_KEY = "type";
    static final String ID_KEY = "id";

    private static final Map<String, Object> UNKNOWN = Map.of(ResolvedDlsPrincipal.KNOWN_KEY, false);

    private final ProfileUidLookup profileUidLookup;

    public KibanaPrincipalResolver(ProfileUidLookup profileUidLookup) {
        this.profileUidLookup = profileUidLookup;
    }

    @Override
    public void resolve(Authentication authentication, ActionListener<Map<String, Object>> listener) {
        // Kibana resolves no principal for an impersonated user, so reads and writes agree
        if (authentication.isRunAs()) {
            listener.onResponse(UNKNOWN);
            return;
        }
        final Subject subject = authentication.getEffectiveSubject();
        final String principal = subject.getUser().principal();
        switch (subject.getType()) {
            case SERVICE_ACCOUNT, CLOUD_SERVICE_ACCOUNT -> listener.onResponse(known(TYPE_SERVICE_ACCOUNT, principal));
            // Elasticsearch has no creator for a cloud API key, and a cross cluster access subject belongs to another cluster
            case CLOUD_API_KEY, CROSS_CLUSTER_ACCESS -> listener.onResponse(UNKNOWN);
            case USER -> {
                if (hasDerivedProfileUid(subject)) {
                    listener.onResponse(known(TYPE_USER, deriveProfileUid(principal)));
                } else {
                    lookUpProfileUid(authentication, listener);
                }
            }
            case API_KEY -> {
                final Map<String, Object> metadata = subject.getMetadata();
                if (ServiceAccountSettings.REALM_TYPE.equals(metadata.get(AuthenticationField.API_KEY_CREATOR_REALM_TYPE))) {
                    // a key created by a service account acts for that service account
                    listener.onResponse(known(TYPE_SERVICE_ACCOUNT, principal));
                } else {
                    // Kibana asks Elasticsearch for the profile of the key's owner and derives nothing, whatever the realm
                    lookUpProfileUid(authentication, listener);
                }
            }
        }
    }

    /**
     * Whether Kibana derives the profile uid of this user: a user of the Elastic Cloud SAML realm, outside any realm domain,
     * who authenticated with a Cloud-managed credential. Any other user of that realm has an activated profile, whose uid
     * can differ from the derived one, so it is looked up.
     */
    static boolean hasDerivedProfileUid(Subject subject) {
        final Authentication.RealmRef realm = subject.getRealm();
        return realm != null
            && CLOUD_SAML_REALM_NAME.equals(realm.getName())
            && realm.getDomain() == null
            && subject.getMetadata().get(MANAGED_BY_KEY) instanceof String managedBy
            && Authentication.CredentialManagedBy.CLOUD.getDisplayName().equalsIgnoreCase(managedBy);
    }

    private void lookUpProfileUid(Authentication authentication, ActionListener<Map<String, Object>> listener) {
        profileUidLookup.lookup(authentication, listener.map(uid -> uid == null ? UNKNOWN : known(TYPE_USER, uid)));
    }

    /**
     * The uid of the first profile of a user with the given name: the same formula user profiles use, with the suffix of a
     * profile that had no name collision.
     */
    static String deriveProfileUid(String username) {
        return "u_"
            + Strings.BASE_64_NO_PADDING_URL_ENCODER.encodeToString(
                MessageDigests.sha256().digest(username.getBytes(StandardCharsets.UTF_8))
            )
            + "_0";
    }

    private static Map<String, Object> known(String type, String id) {
        return Map.of(ResolvedDlsPrincipal.KNOWN_KEY, true, TYPE_KEY, type, ID_KEY, id);
    }
}
