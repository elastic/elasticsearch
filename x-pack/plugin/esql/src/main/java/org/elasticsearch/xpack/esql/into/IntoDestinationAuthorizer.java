/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.into;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.admin.indices.create.AutoCreateAction;
import org.elasticsearch.action.support.ThreadedActionListener;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.cluster.metadata.MetadataCreateIndexService;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.indices.InvalidIndexNameException;
import org.elasticsearch.xpack.core.security.SecurityContext;
import org.elasticsearch.xpack.core.security.action.user.HasPrivilegesAction;
import org.elasticsearch.xpack.core.security.action.user.HasPrivilegesRequest;
import org.elasticsearch.xpack.core.security.authz.RoleDescriptor;
import org.elasticsearch.xpack.core.security.support.Exceptions;
import org.elasticsearch.xpack.core.security.user.User;
import org.elasticsearch.xpack.esql.action.EsqlIntoDestinationAction;

import java.util.concurrent.Executor;

/**
 * Authorizes the caller's write access to the destination of an {@code INTO} before anything about that destination is reported.
 * The checks that run during planning read cluster state, which security does not filter, and a {@code ROW} source needs no index
 * privilege that would stop the caller first. Without this step a caller who may not write could learn about a destination (whether
 * it exists, its ingest pipeline, its routing) from the errors.
 */
public interface IntoDestinationAuthorizer {
    /**
     * Fails with a 403 if the caller may not write to {@code destination}.
     *
     * @param destination the concrete name the write goes to, with date math already resolved
     * @param createsDestination whether the destination does not exist and the first bulk will create it from a template, which takes
     *                           the privilege to create it on top of the one to write to it. The caller is asked for it here, since
     *                           otherwise it is the first bulk that is denied, after the query has been planned and started.
     */
    void authorize(String destination, boolean createsDestination, ActionListener<Void> listener);

    /**
     * Authorizes through the security filter, with an {@link EsqlIntoDestinationAction} that runs as the caller, so that a denial is
     * the filter's own, and is audited by it like the write would be. Without security the action succeeds.
     * <p>
     * The decision is delivered on {@code executor}, since the filter can answer on a security thread, and planning continues from it
     * on the thread pool that it expects.
     * <p>
     * The privilege to create the destination is not an action that can be sent through the filter, since the action that creates an
     * index does exactly that. It is asked for as the privileges of the caller instead, which is the same decision that the bulk
     * would get. It is not asked when the request carries no authentication, which is how a node without security shows, where there is nobody to deny: with
     * security every request that reaches here has been authenticated, and the setting that enables it cannot tell, since it is on
     * by default whether or not the security plugin is installed.
     */
    static IntoDestinationAuthorizer create(Client client, Executor executor) {
        return (destination, createsDestination, listener) -> {
            try {
                // The filter would read a pattern as more than the one index the write targets. This is about the name alone, so it
                // says nothing about any destination.
                MetadataCreateIndexService.validateIndexOrAliasName(destination, InvalidIndexNameException::new);
            } catch (InvalidIndexNameException e) {
                listener.onFailure(e);
                return;
            }
            // Read here, on the caller's thread, since the filter's answer comes on another thread that has no such context
            User user = createsDestination ? new SecurityContext(Settings.EMPTY, client.threadPool().getThreadContext()).getUser() : null;
            ActionListener<Void> written = user == null
                ? listener
                // The privileges are answered by the filter on its own thread too, so this answer is delivered on the executor as well
                : listener.delegateFailureAndWrap(
                    (l, ignored) -> authorizeCreation(client, user, destination, new ThreadedActionListener<>(executor, true, l))
                );
            client.execute(
                EsqlIntoDestinationAction.TYPE,
                new EsqlIntoDestinationAction.Request(destination),
                new ThreadedActionListener<>(executor, true, written.map(ignored -> null))
            );
        };
    }

    /** Fails with a 403 unless the caller has a privilege that lets a bulk create {@code destination}. */
    private static void authorizeCreation(Client client, User user, String destination, ActionListener<Void> listener) {
        // The privileges that grant AutoCreateAction, which is what a bulk needs to create its destination. Any of them does, and so
        // does one that includes them, such as manage. They are asked for by name, since the API reads privilege names: asked for the
        // action itself, it answers no to a caller who holds create_index.
        String[] creationPrivileges = { "create_index", "auto_configure" };
        HasPrivilegesRequest request = new HasPrivilegesRequest();
        request.username(user.principal());
        request.clusterPrivileges(Strings.EMPTY_ARRAY);
        request.indexPrivileges(RoleDescriptor.IndicesPrivileges.builder().indices(destination).privileges(creationPrivileges).build());
        request.applicationPrivileges(new RoleDescriptor.ApplicationResourcePrivileges[0]);
        client.execute(HasPrivilegesAction.INSTANCE, request, listener.delegateFailureAndWrap((l, response) -> {
            // isCompleteMatch needs every privilege that was asked for, and any one of them is enough here, so each one is looked at
            boolean mayCreate = response.getIndexPrivileges()
                .stream()
                .anyMatch(resource -> resource.getPrivileges().values().stream().anyMatch(Boolean::booleanValue));
            if (mayCreate) {
                l.onResponse(null);
            } else {
                l.onFailure(
                    Exceptions.authorizationError(
                        "action [{}] is unauthorized for user [{}] on [{}]: INTO creates the destination from an index template, "
                            + "which needs the privilege to create an index",
                        AutoCreateAction.NAME,
                        user.principal(),
                        destination
                    )
                );
            }
        }));
    }
}
