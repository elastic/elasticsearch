/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.core.security;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.cluster.project.ProjectResolver;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.env.Environment;
import org.elasticsearch.indices.SystemIndices;
import org.elasticsearch.telemetry.TelemetryProvider;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.watcher.ResourceWatcherService;
import org.elasticsearch.xpack.core.security.audit.AuditLogCustomizer;
import org.elasticsearch.xpack.core.security.authc.AuthenticationFailureHandler;
import org.elasticsearch.xpack.core.security.authc.CustomAuthenticator;
import org.elasticsearch.xpack.core.security.authc.ProfileUidLookup;
import org.elasticsearch.xpack.core.security.authc.Realm;
import org.elasticsearch.xpack.core.security.authc.service.NodeLocalServiceAccountTokenStore;
import org.elasticsearch.xpack.core.security.authc.service.ServiceAccountTokenStore;
import org.elasticsearch.xpack.core.security.authc.support.UserRoleMapper;
import org.elasticsearch.xpack.core.security.authz.AuthorizationEngine;
import org.elasticsearch.xpack.core.security.authz.AuthorizedProjectsResolver;
import org.elasticsearch.xpack.core.security.authz.RoleDescriptor;
import org.elasticsearch.xpack.core.security.authz.privilege.ImplicitPrivilegesProvider;
import org.elasticsearch.xpack.core.security.authz.store.RoleRetrievalResult;
import org.elasticsearch.xpack.core.security.authz.support.DlsPrincipalResolver;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.BiConsumer;

/**
 * An SPI extension point allowing to plug in custom functionality in x-pack authentication module.
 */
public interface SecurityExtension {

    /**
     * This interface provides access to components (clients and services) that may be used
     * within custom realms and role providers.
     */
    interface SecurityComponents {
        /** Global settings for the current node */
        Settings settings();

        /** Provides access to key filesystem paths */
        Environment environment();

        /** An internal client for retrieving information/data from this cluster */
        Client client();

        /** The Elasticsearch thread pools */
        ThreadPool threadPool();

        /** Provides the ability to monitor files for changes */
        ResourceWatcherService resourceWatcherService();

        /** Access to listen to changes in cluster state and settings  */
        ClusterService clusterService();

        /** Provides support for mapping users' roles from groups and metadata */
        UserRoleMapper roleMapper();

        /** Provides the ability to access project-scoped data from the global scope **/
        ProjectResolver projectResolver();

        /** Provides the ability to access the APM tracer and meter registry **/
        TelemetryProvider telemetryProvider();

        /** Looks up the uid of the activated user profile behind an authentication */
        default ProfileUidLookup profileUidLookup() {
            return ProfileUidLookup.NONE;
        }
    }

    /**
     * Returns authentication realm implementations added by this extension.
     *
     * The key of the returned {@link Map} is the type name of the realm, and the value
     * is a {@link Realm.Factory} which will construct
     * that realm for use in authentication when that realm type is configured.
     *
     * @param components Access to components that may be used to build realms
     */
    default Map<String, Realm.Factory> getRealms(SecurityComponents components) {
        return Collections.emptyMap();
    }

    /**
     * Returns a handler for authentication failures, or null to use the default handler.
     *
     * Only one installed extension may have an authentication failure handler. If more than
     * one extension returns a non-null handler, an error is raised.
     *
     * @param components Access to components that may be used to build the handler
     */
    default AuthenticationFailureHandler getAuthenticationFailureHandler(SecurityComponents components) {
        return null;
    }

    /**
     * Returns an ordered list of role providers that are used to resolve role names
     * to {@link RoleDescriptor} objects.  Each provider is invoked in order to
     * resolve any role names not resolved by the reserved or native roles stores.
     *
     * Each role provider is represented as a {@link BiConsumer} which takes a set
     * of roles to resolve as the first parameter to consume and an {@link ActionListener}
     * as the second parameter to consume.  The implementation of the role provider
     * should be asynchronous if the computation is lengthy or any disk and/or network
     * I/O is involved.  The implementation is responsible for resolving whatever roles
     * it can into a set of {@link RoleDescriptor} instances.  If successful, the
     * implementation must wrap the set of {@link RoleDescriptor} instances in a
     * {@link RoleRetrievalResult} using {@link RoleRetrievalResult#success(Set)} and then invoke
     * {@link ActionListener#onResponse(Object)}.  If a failure was encountered, the
     * implementation should wrap the failure in a {@link RoleRetrievalResult} using
     * {@link RoleRetrievalResult#failure(Exception)} and then invoke
     * {@link ActionListener#onResponse(Object)} unless the failure needs to terminate the request,
     * in which case the implementation should invoke {@link ActionListener#onFailure(Exception)}.
     *
     * By default, an empty list is returned.
     *
     * @param components Access to components that may be used to build roles
     */
    default List<BiConsumer<Set<String>, ActionListener<RoleRetrievalResult>>> getRolesProviders(SecurityComponents components) {
        return Collections.emptyList();
    }

    /**
     * Returns a {@link NodeLocalServiceAccountTokenStore} used to authenticate service account tokens.
     * If {@code null} is returned, the default service account token stores will be used.
     *
     * Providing a custom {@link NodeLocalServiceAccountTokenStore} here overrides the default implementation.
     *
     * @param components Access to components that can be used to authenticate service account tokens
     */
    default ServiceAccountTokenStore getServiceAccountTokenStore(SecurityComponents components) {
        return null;
    }

    default List<CustomAuthenticator> getCustomAuthenticators(SecurityComponents components) {
        return null;
    }

    /**
     * Returns a authorization engine for authorizing requests, or null to use the default authorization mechanism.
     *
     * Only one installed extension may have an authorization engine. If more than
     * one extension returns a non-null authorization engine, an error is raised.
     *
     * @param settings The configured settings for the node
     */
    default AuthorizationEngine getAuthorizationEngine(Settings settings) {
        return null;
    }

    /**
     * Returns an {@link AuditLogCustomizer} used to suppress or enrich file-based audit events, or
     * {@code null} to leave audit behavior unchanged.
     *
     * @param components    Access to components that may be used by the customizer
     * @param systemIndices The system indices descriptors, so the customizer can reason about system-index access
     */
    default AuditLogCustomizer getAuditLogCustomizer(SecurityComponents components, SystemIndices systemIndices) {
        return null;
    }

    default String extensionName() {
        return getClass().getName();
    }

    default AuthorizedProjectsResolver getAuthorizedProjectsResolver(SecurityComponents components) {
        return null;
    }

    /**
     * Returns providers of implicit index privileges derived from application privileges.
     * These providers are invoked during role building to inject additional index-level
     * privileges that are not explicitly declared in the role definition.
     * <p>
     * Exceptions thrown by a provider are not caught — they propagate out of role building
     * and fail authorization for the affected user. See {@link ImplicitPrivilegesProvider}
     * for the implementation contract.
     * <p>
     * By default, an empty list is returned.
     *
     * @param components Access to components that may be used to build providers
     */
    default List<ImplicitPrivilegesProvider> getImplicitPrivilegesProviders(SecurityComponents components) {
        return Collections.emptyList();
    }

    /**
     * Returns the resolver of the principal that implicitly granted document level security queries can filter on.
     * The resolver runs once per request, before a query template that mentions the principal variable is evaluated.
     * <p>
     * Only one installed extension may have a DLS principal resolver. If more than
     * one extension returns a non-null resolver, an error is raised.
     * <p>
     * By default, {@code null} is returned, and the principal variable is not available to query templates.
     *
     * @param components Access to components that may be used to build the resolver
     */
    default DlsPrincipalResolver getDlsPrincipalResolver(SecurityComponents components) {
        return null;
    }
}
