/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.kibana;

import org.elasticsearch.common.Strings;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.json.JsonXContent;
import org.elasticsearch.xpack.core.security.authz.RoleDescriptor;
import org.elasticsearch.xpack.core.security.authz.privilege.ApplicationPrivilege;
import org.elasticsearch.xpack.core.security.authz.privilege.ImplicitPrivilegesProvider;
import org.elasticsearch.xpack.core.security.authz.privilege.ResolvedApplicationPrivilege;
import org.elasticsearch.xpack.core.security.support.Automatons;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.regex.Pattern;

/**
 * Implicitly grants read access to the Context Engine session data streams ({@code .context-engine-session-memory}
 * and {@code .context-engine-session-events}) for users whose roles include a Kibana application privilege granting
 * the Context Engine {@code api:contextEngine:read} action.
 * <p>
 * Every session document carries the {@code space} it was written in and the {@code user_id} of its owner, which is
 * the owner's user profile uid. The DLS query limits a user to their own documents in the spaces where they hold
 * {@code api:contextEngine:read}. In the spaces where they also hold {@code api:contextEngine:manage_memory}, which
 * Kibana requires to act on another user's memory, the user clause is dropped and they read every document in the space.
 * {@code manage_memory} without {@code read} in a space grants nothing there, as Kibana checks {@code read} first.
 * <p>
 * The provider runs during role building and does not know who the user is, so the user clause is a mustache template
 * over {@code _user.profile_uid}, which {@code SecurityQueryTemplateEvaluator} fills in per request from the uid that
 * authorization resolves. A caller without a user profile matches no document through the user clause.
 * <p>
 * The grant is read-only: DLS does not constrain writes, so a user holding a write grant could stamp any
 * {@code user_id}. Kibana authorizes writes itself and performs them as {@code kibana_system}.
 */
public class ContextEngineSessionImplicitPrivilegesProvider implements ImplicitPrivilegesProvider {

    static final String KIBANA_APPLICATION = "kibana-.kibana";
    // Mirror apiPrivileges in Kibana's x-pack/platform/plugins/shared/context_engine/common/features.ts; Kibana prefixes
    // API privileges with "api:".
    static final String READ_ACTION = "api:contextEngine:read";
    static final String MANAGE_MEMORY_ACTION = "api:contextEngine:manage_memory";
    static final String[] SESSION_DATA_STREAMS = { ".context-engine-session-memory*", ".context-engine-session-events*" };
    static final String RESOURCE_PREFIX = "space:";
    static final String ALL_RESOURCES = "*";
    static final String INDEX_READ_PRIVILEGE = "read";
    static final String SPACE_FIELD = "space";

    // Mirrors SPACE_ID_REGEX in Kibana. Resource text comes from admin-authored roles and is embedded in a mustache
    // template, so any other id is dropped rather than rendered.
    private static final Pattern VALID_SPACE_ID = Pattern.compile("^[a-z0-9_\\-]+$");

    /** Matches the caller's own documents, and nothing when the caller has no user profile. */
    static final String OWN_DOCUMENTS_CLAUSE = """
        {{#_user.profile_uid}}{"term":{"user_id":"{{_user.profile_uid}}"}}{{/_user.profile_uid}}\
        {{^_user.profile_uid}}{"match_none":{}}{{/_user.profile_uid}}""";

    @Override
    public Collection<RoleDescriptor.IndicesPrivileges> getImplicitIndicesPrivileges(
        Collection<ResolvedApplicationPrivilege> applicationPrivileges
    ) {
        final Set<String> readResources = collectResources(applicationPrivileges, READ_ACTION);
        final Set<String> manageResources = collectResources(applicationPrivileges, MANAGE_MEMORY_ACTION);
        if (readResources.contains(ALL_RESOURCES) && manageResources.contains(ALL_RESOURCES)) {
            return List.of(
                RoleDescriptor.IndicesPrivileges.builder().indices(SESSION_DATA_STREAMS).privileges(INDEX_READ_PRIVILEGE).build()
            );
        }

        final String dlsQuery = buildDlsQuery(readResources, manageResources);
        if (dlsQuery == null) {
            return List.of();
        }
        return List.of(
            RoleDescriptor.IndicesPrivileges.builder()
                .indices(SESSION_DATA_STREAMS)
                .privileges(INDEX_READ_PRIVILEGE)
                .query(dlsQuery)
                .build()
        );
    }

    /**
     * Builds the DLS query: every document in the spaces held in both {@code readResources} and
     * {@code manageResources}, plus the caller's own documents in the other spaces of {@code readResources}. The
     * result is a mustache template when it carries {@link #OWN_DOCUMENTS_CLAUSE} and a plain query otherwise.
     *
     * @return the serialised query, or {@code null} if {@code readResources} names no space, in which case no implicit
     *         privilege is granted at all.
     */
    static String buildDlsQuery(Set<String> readResources, Set<String> manageResources) {
        final boolean readAllSpaces = readResources.contains(ALL_RESOURCES);
        final Set<String> readSpaces = spaceIds(readResources);
        final Set<String> manageSpaces = manageResources.contains(ALL_RESOURCES) ? new TreeSet<>(readSpaces) : spaceIds(manageResources);
        if (readAllSpaces == false) {
            manageSpaces.retainAll(readSpaces);
        }
        final List<String> clauses = new ArrayList<>();
        if (manageSpaces.isEmpty() == false) {
            clauses.add(spaceClause(manageSpaces));
        }
        boolean ownDocumentsOnly = false;
        if (readAllSpaces) {
            clauses.add(OWN_DOCUMENTS_CLAUSE);
            ownDocumentsOnly = true;
        } else {
            readSpaces.removeAll(manageSpaces);
            if (readSpaces.isEmpty() == false) {
                clauses.add("{\"bool\":{\"filter\":[" + spaceClause(readSpaces) + "," + OWN_DOCUMENTS_CLAUSE + "]}}");
                ownDocumentsOnly = true;
            }
        }
        if (clauses.isEmpty()) {
            return null;
        }
        final String source = "{\"bool\":{\"should\":[" + String.join(",", clauses) + "],\"minimum_should_match\":1}}";
        if (ownDocumentsOnly == false) {
            return source;
        }
        try (XContentBuilder builder = JsonXContent.contentBuilder()) {
            builder.startObject().startObject("template").field("source", source).endObject().endObject();
            return Strings.toString(builder);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static String spaceClause(Set<String> spaceIds) {
        try (XContentBuilder builder = JsonXContent.contentBuilder()) {
            builder.startObject().startObject("terms").array(SPACE_FIELD, spaceIds.toArray(new String[0])).endObject().endObject();
            return Strings.toString(builder);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** Sorted, valid space ids of the {@code space:<id>} resources; other resources are ignored. */
    private static Set<String> spaceIds(Set<String> resources) {
        final Set<String> spaceIds = new TreeSet<>();
        for (String resource : resources) {
            if (resource.startsWith(RESOURCE_PREFIX)) {
                final String spaceId = resource.substring(RESOURCE_PREFIX.length());
                if (VALID_SPACE_ID.matcher(spaceId).matches()) {
                    spaceIds.add(spaceId);
                }
            }
        }
        return spaceIds;
    }

    /**
     * Union of resources from every resolved application-privilege grant that targets the Kibana application
     * <i>and</i> authorizes {@code action}. The resolved privilege's predicate already covers both
     * stored privileges referenced by name and raw action patterns (e.g. {@code "api:*"} or {@code "*"}).
     */
    private static Set<String> collectResources(Collection<ResolvedApplicationPrivilege> applicationPrivileges, String action) {
        Set<String> resources = new HashSet<>();
        for (ResolvedApplicationPrivilege resolved : applicationPrivileges) {
            final ApplicationPrivilege privilege = resolved.privilege();
            if (applicationMatchesKibana(privilege.getApplication()) && privilege.predicate().test(action)) {
                resources.addAll(resolved.resources());
            }
        }
        return resources;
    }

    private static boolean applicationMatchesKibana(String application) {
        return application.contains("*")
            ? Automatons.predicate(application).test(KIBANA_APPLICATION)
            : KIBANA_APPLICATION.equals(application);
    }
}
