/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.kibana;

import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xpack.core.security.authz.RoleDescriptor;
import org.elasticsearch.xpack.core.security.authz.privilege.ApplicationPrivilege;
import org.elasticsearch.xpack.core.security.authz.privilege.ApplicationPrivilegeDescriptor;
import org.elasticsearch.xpack.core.security.authz.privilege.ResolvedApplicationPrivilege;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.elasticsearch.xpack.kibana.ContextEngineSessionImplicitPrivilegesProvider.KIBANA_APPLICATION;
import static org.elasticsearch.xpack.kibana.ContextEngineSessionImplicitPrivilegesProvider.OWN_DOCUMENTS_CLAUSE;
import static org.hamcrest.Matchers.arrayContaining;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.nullValue;

public class ContextEngineSessionImplicitPrivilegesProviderTests extends ESTestCase {

    private static final String READ_PRIVILEGE = "feature_contextEngine.read";
    private static final String MANAGE_MEMORY_PRIVILEGE = "feature_contextEngine.manage_memory";
    private static final List<ApplicationPrivilegeDescriptor> STORED = List.of(
        new ApplicationPrivilegeDescriptor(KIBANA_APPLICATION, READ_PRIVILEGE, Set.of("api:contextEngine:read"), Map.of()),
        new ApplicationPrivilegeDescriptor(
            KIBANA_APPLICATION,
            MANAGE_MEMORY_PRIVILEGE,
            Set.of("api:contextEngine:manage_memory"),
            Map.of()
        ),
        new ApplicationPrivilegeDescriptor(KIBANA_APPLICATION, "feature_discover.read", Set.of("api:discover:read"), Map.of())
    );

    private final ContextEngineSessionImplicitPrivilegesProvider provider = new ContextEngineSessionImplicitPrivilegesProvider();

    public void testReadInSpacesGrantsOwnDocumentsInThoseSpaces() {
        RoleDescriptor.IndicesPrivileges grant = singleGrant(application(READ_PRIVILEGE, "space:marketing", "space:default"));

        assertThat(grant.getIndices(), arrayContaining(".context-engine-session-memory*", ".context-engine-session-events*"));
        assertThat(grant.getPrivileges(), arrayContaining("read"));
        assertThat(
            templateSource(grant),
            equalTo(shouldOf("{\"bool\":{\"filter\":[{\"terms\":{\"space\":[\"default\",\"marketing\"]}}," + OWN_DOCUMENTS_CLAUSE + "]}}"))
        );
    }

    public void testReadInAllSpacesGrantsOwnDocumentsEverywhere() {
        RoleDescriptor.IndicesPrivileges grant = singleGrant(application(READ_PRIVILEGE, "*"));

        assertThat(templateSource(grant), equalTo(shouldOf(OWN_DOCUMENTS_CLAUSE)));
    }

    public void testManageMemoryDropsTheUserClauseInItsSpaces() {
        RoleDescriptor.IndicesPrivileges grant = singleGrant(
            application(READ_PRIVILEGE, "space:marketing", "space:finance"),
            application(MANAGE_MEMORY_PRIVILEGE, "space:marketing")
        );

        assertThat(
            templateSource(grant),
            equalTo(
                shouldOf(
                    "{\"terms\":{\"space\":[\"marketing\"]}}",
                    "{\"bool\":{\"filter\":[{\"terms\":{\"space\":[\"finance\"]}}," + OWN_DOCUMENTS_CLAUSE + "]}}"
                )
            )
        );
    }

    public void testManageMemoryAloneIsNotATemplate() {
        RoleDescriptor.IndicesPrivileges grant = singleGrant(
            application(READ_PRIVILEGE, "space:marketing"),
            application(MANAGE_MEMORY_PRIVILEGE, "space:marketing")
        );

        assertThat(grant.getQuery().utf8ToString(), equalTo(shouldOf("{\"terms\":{\"space\":[\"marketing\"]}}")));
    }

    public void testManageMemoryInAllSpacesGrantsEveryDocument() {
        RoleDescriptor.IndicesPrivileges grant = singleGrant(application(READ_PRIVILEGE, "*"), application(MANAGE_MEMORY_PRIVILEGE, "*"));

        assertThat(grant.getPrivileges(), arrayContaining("read"));
        assertThat(grant.getQuery(), is(nullValue()));
    }

    /** Kibana checks {@code read} before {@code manage_memory}, so holding only the latter grants nothing. */
    public void testManageMemoryWithoutReadGrantsNothing() {
        assertThat(grants(application(MANAGE_MEMORY_PRIVILEGE, "space:marketing")), empty());
        assertThat(grants(application(MANAGE_MEMORY_PRIVILEGE, "*")), empty());
    }

    public void testManageMemoryInAnotherSpaceDoesNotDropTheUserClause() {
        RoleDescriptor.IndicesPrivileges grant = singleGrant(
            application(READ_PRIVILEGE, "space:marketing"),
            application(MANAGE_MEMORY_PRIVILEGE, "space:finance")
        );

        assertThat(
            templateSource(grant),
            equalTo(shouldOf("{\"bool\":{\"filter\":[{\"terms\":{\"space\":[\"marketing\"]}}," + OWN_DOCUMENTS_CLAUSE + "]}}"))
        );
    }

    public void testManageMemoryInAllSpacesIsLimitedToTheReadSpaces() {
        RoleDescriptor.IndicesPrivileges grant = singleGrant(
            application(READ_PRIVILEGE, "space:marketing"),
            application(MANAGE_MEMORY_PRIVILEGE, "*")
        );

        assertThat(grant.getQuery().utf8ToString(), equalTo(shouldOf("{\"terms\":{\"space\":[\"marketing\"]}}")));
    }

    public void testReadInAllSpacesWithManageMemoryInOneSpace() {
        RoleDescriptor.IndicesPrivileges grant = singleGrant(
            application(READ_PRIVILEGE, "*"),
            application(MANAGE_MEMORY_PRIVILEGE, "space:marketing")
        );

        assertThat(templateSource(grant), equalTo(shouldOf("{\"terms\":{\"space\":[\"marketing\"]}}", OWN_DOCUMENTS_CLAUSE)));
    }

    public void testNoContextEnginePrivilegeGrantsNothing() {
        assertThat(grants(application("feature_discover.read", "*")), empty());
    }

    public void testOtherApplicationGrantsNothing() {
        RoleDescriptor.ApplicationResourcePrivileges other = RoleDescriptor.ApplicationResourcePrivileges.builder()
            .application("other-app")
            .privileges(READ_PRIVILEGE)
            .resources("*")
            .build();
        assertThat(grants(other), empty());
    }

    /** Space ids are embedded in a mustache template, so an id that could carry template syntax is dropped. */
    public void testInvalidSpaceIdsAreDropped() {
        assertThat(grants(application(READ_PRIVILEGE, "space:{{_user.username}}")), empty());

        RoleDescriptor.IndicesPrivileges grant = singleGrant(application(READ_PRIVILEGE, "space:{{_user.username}}", "space:marketing"));
        assertThat(
            templateSource(grant),
            equalTo(shouldOf("{\"bool\":{\"filter\":[{\"terms\":{\"space\":[\"marketing\"]}}," + OWN_DOCUMENTS_CLAUSE + "]}}"))
        );
    }

    private static String shouldOf(String... clauses) {
        return "{\"bool\":{\"should\":[" + String.join(",", clauses) + "],\"minimum_should_match\":1}}";
    }

    @SuppressWarnings("unchecked")
    private static String templateSource(RoleDescriptor.IndicesPrivileges grant) {
        Map<String, Object> query = XContentHelper.convertToMap(grant.getQuery(), false, XContentType.JSON).v2();
        return (String) ((Map<String, Object>) query.get("template")).get("source");
    }

    private RoleDescriptor.IndicesPrivileges singleGrant(RoleDescriptor.ApplicationResourcePrivileges... applications) {
        Collection<RoleDescriptor.IndicesPrivileges> grants = grants(applications);
        assertThat(grants, hasSize(1));
        return grants.iterator().next();
    }

    private Collection<RoleDescriptor.IndicesPrivileges> grants(RoleDescriptor.ApplicationResourcePrivileges... applications) {
        return provider.getImplicitIndicesPrivileges(resolve(applications));
    }

    private static RoleDescriptor.ApplicationResourcePrivileges application(String privilegeName, String... resources) {
        return RoleDescriptor.ApplicationResourcePrivileges.builder()
            .application(KIBANA_APPLICATION)
            .privileges(privilegeName)
            .resources(resources)
            .build();
    }

    /**
     * Resolves a role's declared application privileges into {@link ResolvedApplicationPrivilege}s exactly as
     * {@code CompositeRolesStore} does before invoking the provider.
     */
    private static Collection<ResolvedApplicationPrivilege> resolve(RoleDescriptor.ApplicationResourcePrivileges... applications) {
        final List<ResolvedApplicationPrivilege> resolved = new ArrayList<>();
        for (RoleDescriptor.ApplicationResourcePrivileges arp : applications) {
            final Set<String> resources = new HashSet<>(Arrays.asList(arp.getResources()));
            ApplicationPrivilege.get(arp.getApplication(), new HashSet<>(Arrays.asList(arp.getPrivileges())), STORED)
                .forEach(privilege -> resolved.add(new ResolvedApplicationPrivilege(privilege, resources)));
        }
        return resolved;
    }
}
