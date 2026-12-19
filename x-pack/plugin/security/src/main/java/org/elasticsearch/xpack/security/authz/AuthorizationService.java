/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.security.authz;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.ElasticsearchRoleRestrictionException;
import org.elasticsearch.ElasticsearchSecurityException;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionType;
import org.elasticsearch.action.DelegatingActionListener;
import org.elasticsearch.action.DocWriteRequest;
import org.elasticsearch.action.IndicesRequest;
import org.elasticsearch.action.ResolvedIndexExpressions;
import org.elasticsearch.action.admin.indices.alias.Alias;
import org.elasticsearch.action.admin.indices.alias.TransportIndicesAliasesAction;
import org.elasticsearch.action.admin.indices.create.CreateIndexRequest;
import org.elasticsearch.action.admin.indices.create.TransportCreateIndexAction;
import org.elasticsearch.action.admin.indices.rollover.RolloverAction;
import org.elasticsearch.action.admin.indices.rollover.RolloverRequest;
import org.elasticsearch.action.admin.indices.shrink.ResizeRequest;
import org.elasticsearch.action.admin.indices.shrink.TransportResizeAction;
import org.elasticsearch.action.admin.indices.template.delete.TransportDeleteComposableIndexTemplateAction;
import org.elasticsearch.action.admin.indices.template.put.TransportPutComposableIndexTemplateAction;
import org.elasticsearch.action.bulk.BulkItemRequest;
import org.elasticsearch.action.bulk.BulkShardRequest;
import org.elasticsearch.action.bulk.TransportShardBulkAction;
import org.elasticsearch.action.datastreams.CreateDataStreamAction;
import org.elasticsearch.action.datastreams.MigrateToDataStreamAction;
import org.elasticsearch.action.datastreams.ModifyDataStreamsAction;
import org.elasticsearch.action.datastreams.PastTimeSeriesIndexCreationAction;
import org.elasticsearch.action.delete.TransportDeleteAction;
import org.elasticsearch.action.index.TransportIndexAction;
import org.elasticsearch.action.search.RenewPointInTimeRequest;
import org.elasticsearch.action.search.SearchRequest;
import org.elasticsearch.action.support.GroupedActionListener;
import org.elasticsearch.action.support.IndexComponentSelector;
import org.elasticsearch.action.support.IndicesOptions;
import org.elasticsearch.action.support.InvalidSelectorException;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.action.support.UnsupportedSelectorException;
import org.elasticsearch.action.support.replication.TransportReplicationAction.ConcreteShardRequest;
import org.elasticsearch.action.update.TransportUpdateAction;
import org.elasticsearch.cluster.metadata.ComposableIndexTemplate;
import org.elasticsearch.cluster.metadata.DataStreamAction;
import org.elasticsearch.cluster.metadata.IndexNameExpressionResolver;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.cluster.project.ProjectResolver;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.regex.Regex;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Setting.Property;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.ListenableFuture;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.core.Assertions;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Tuple;
import org.elasticsearch.index.IndexNotFoundException;
import org.elasticsearch.indices.InvalidIndexNameException;
import org.elasticsearch.indices.SystemIndices;
import org.elasticsearch.license.XPackLicenseState;
import org.elasticsearch.search.crossproject.CrossProjectModeDecider;
import org.elasticsearch.search.crossproject.InvalidProjectRoutingException;
import org.elasticsearch.search.crossproject.NoMatchingProjectException;
import org.elasticsearch.search.crossproject.ProjectRoutingResolver;
import org.elasticsearch.search.crossproject.TargetProjects;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.AbstractTransportRequest;
import org.elasticsearch.transport.LinkedProjectConfigService;
import org.elasticsearch.transport.NoSuchRemoteClusterException;
import org.elasticsearch.transport.TransportActionProxy;
import org.elasticsearch.transport.TransportRequest;
import org.elasticsearch.usage.UsageService;
import org.elasticsearch.xpack.core.security.SecurityContext;
import org.elasticsearch.xpack.core.security.action.apikey.QueryApiKeyAction;
import org.elasticsearch.xpack.core.security.action.apikey.QueryApiKeyRequest;
import org.elasticsearch.xpack.core.security.action.user.GetUserPrivilegesResponse;
import org.elasticsearch.xpack.core.security.authc.Authentication;
import org.elasticsearch.xpack.core.security.authc.AuthenticationFailureHandler;
import org.elasticsearch.xpack.core.security.authc.Subject;
import org.elasticsearch.xpack.core.security.authc.esnative.ClientReservedRealm;
import org.elasticsearch.xpack.core.security.authz.AuthorizationEngine;
import org.elasticsearch.xpack.core.security.authz.AuthorizationEngine.AsyncSupplier;
import org.elasticsearch.xpack.core.security.authz.AuthorizationEngine.AuthorizationContext;
import org.elasticsearch.xpack.core.security.authz.AuthorizationEngine.AuthorizationInfo;
import org.elasticsearch.xpack.core.security.authz.AuthorizationEngine.AuthorizationResult;
import org.elasticsearch.xpack.core.security.authz.AuthorizationEngine.EmptyAuthorizationInfo;
import org.elasticsearch.xpack.core.security.authz.AuthorizationEngine.IndexAuthorizationResult;
import org.elasticsearch.xpack.core.security.authz.AuthorizationEngine.ParentActionAuthorization;
import org.elasticsearch.xpack.core.security.authz.AuthorizationEngine.RequestInfo;
import org.elasticsearch.xpack.core.security.authz.AuthorizationServiceField;
import org.elasticsearch.xpack.core.security.authz.AuthorizedProjectsResolver;
import org.elasticsearch.xpack.core.security.authz.IndicesAndAliasesResolverField;
import org.elasticsearch.xpack.core.security.authz.ResolvedIndices;
import org.elasticsearch.xpack.core.security.authz.RestrictedIndices;
import org.elasticsearch.xpack.core.security.authz.RoleDescriptorsIntersection;
import org.elasticsearch.xpack.core.security.authz.accesscontrol.IndicesAccessControl;
import org.elasticsearch.xpack.core.security.authz.permission.FieldPermissionsCache;
import org.elasticsearch.xpack.core.security.authz.privilege.ApplicationPrivilegeDescriptor;
import org.elasticsearch.xpack.core.security.authz.privilege.ClusterPrivilegeResolver;
import org.elasticsearch.xpack.core.security.authz.privilege.IndexPrivilege;
import org.elasticsearch.xpack.core.security.authz.store.RoleReference;
import org.elasticsearch.xpack.core.security.user.AnonymousUser;
import org.elasticsearch.xpack.core.security.user.InternalUser;
import org.elasticsearch.xpack.core.security.user.SystemUser;
import org.elasticsearch.xpack.core.security.user.User;
import org.elasticsearch.xpack.security.Security;
import org.elasticsearch.xpack.security.audit.AuditLevel;
import org.elasticsearch.xpack.security.audit.AuditTrail;
import org.elasticsearch.xpack.security.audit.AuditTrailService;
import org.elasticsearch.xpack.security.audit.AuditUtil;
import org.elasticsearch.xpack.security.authz.accesscontrol.wrapper.DlsFlsFeatureTrackingIndicesAccessControlWrapper;
import org.elasticsearch.xpack.security.authz.interceptor.RequestInterceptor;
import org.elasticsearch.xpack.security.authz.store.CompositeRolesStore;
import org.elasticsearch.xpack.security.operator.OperatorPrivileges.OperatorPrivilegesService;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.util.stream.Stream;

import static org.elasticsearch.action.ResolvedIndexExpression.LocalIndexResolutionResult.CONCRETE_RESOURCE_UNAUTHORIZED;
import static org.elasticsearch.action.support.ContextPreservingActionListener.wrapPreservingContext;
import static org.elasticsearch.xpack.core.security.SecurityField.setting;
import static org.elasticsearch.xpack.core.security.authz.AuthorizationServiceField.ACTION_SCOPE_AUTHORIZATION_KEYS;
import static org.elasticsearch.xpack.core.security.authz.AuthorizationServiceField.AUTHORIZATION_INFO_VALUE;
import static org.elasticsearch.xpack.core.security.authz.AuthorizationServiceField.ORIGINATING_ACTION_VALUE;
import static org.elasticsearch.xpack.core.security.authz.accesscontrol.IndicesAccessControl.allowAll;
import static org.elasticsearch.xpack.core.security.support.Exceptions.authorizationError;
import static org.elasticsearch.xpack.security.audit.logfile.LoggingAuditTrail.PRINCIPAL_ROLES_FIELD_NAME;

public class AuthorizationService {
    public static final Setting<Boolean> ANONYMOUS_AUTHORIZATION_EXCEPTION_SETTING = Setting.boolSetting(
        setting("authc.anonymous.authz_exception"),
        true,
        Property.NodeScope
    );
    private static final AuthorizationInfo SYSTEM_AUTHZ_INFO = () -> Collections.singletonMap(
        PRINCIPAL_ROLES_FIELD_NAME,
        new String[] { SystemUser.ROLE_NAME }
    );
    private static final String IMPLIED_INDEX_ACTION = TransportIndexAction.NAME + ":op_type/index";
    private static final String IMPLIED_CREATE_ACTION = TransportIndexAction.NAME + ":op_type/create";

    private static final Logger logger = LogManager.getLogger(AuthorizationService.class);

    private final Settings settings;
    private final ClusterService clusterService;
    private final AuditTrailService auditTrailService;
    private final IndicesAndAliasesResolver indicesAndAliasesResolver;
    private final AuthenticationFailureHandler authcFailureHandler;
    private final ThreadContext threadContext;
    private final SecurityContext securityContext;
    private final AnonymousUser anonymousUser;
    private final AuthorizationEngine rbacEngine;
    private final AuthorizationEngine authorizationEngine;
    private final Set<RequestInterceptor> requestInterceptors;
    private final XPackLicenseState licenseState;
    private final OperatorPrivilegesService operatorPrivilegesService;
    private final RestrictedIndices restrictedIndices;
    private final SystemIndices systemIndices;
    private final AuthorizationDenialMessages authorizationDenialMessages;
    private final ProjectResolver projectResolver;

    private final boolean isAnonymousEnabled;
    private final boolean anonymousAuthzExceptionEnabled;
    private final DlsFlsFeatureTrackingIndicesAccessControlWrapper indicesAccessControlWrapper;
    private final AuthorizedProjectsResolver authorizedProjectsResolver;
    private final ProjectRoutingResolver projectRoutingResolver;
    private final UsageService usageService;

    public AuthorizationService(
        Settings settings,
        CompositeRolesStore rolesStore,
        FieldPermissionsCache fieldPermissionsCache,
        ClusterService clusterService,
        AuditTrailService auditTrailService,
        AuthenticationFailureHandler authcFailureHandler,
        ThreadPool threadPool,
        AnonymousUser anonymousUser,
        @Nullable AuthorizationEngine authorizationEngine,
        Set<RequestInterceptor> requestInterceptors,
        XPackLicenseState licenseState,
        IndexNameExpressionResolver resolver,
        OperatorPrivilegesService operatorPrivilegesService,
        RestrictedIndices restrictedIndices,
        SystemIndices systemIndices,
        AuthorizationDenialMessages authorizationDenialMessages,
        LinkedProjectConfigService linkedProjectConfigService,
        ProjectResolver projectResolver,
        AuthorizedProjectsResolver authorizedProjectsResolver,
        CrossProjectModeDecider crossProjectModeDecider,
        ProjectRoutingResolver projectRoutingResolver,
        UsageService usageService
    ) {
        this.clusterService = clusterService;
        this.auditTrailService = auditTrailService;
        this.restrictedIndices = restrictedIndices;
        this.systemIndices = systemIndices;
        this.projectRoutingResolver = projectRoutingResolver;
        this.indicesAndAliasesResolver = new IndicesAndAliasesResolver(
            settings,
            linkedProjectConfigService,
            resolver,
            crossProjectModeDecider
        );
        this.authcFailureHandler = authcFailureHandler;
        this.threadContext = threadPool.getThreadContext();
        this.securityContext = new SecurityContext(settings, this.threadContext);
        this.anonymousUser = anonymousUser;
        this.isAnonymousEnabled = AnonymousUser.isAnonymousEnabled(settings);
        this.anonymousAuthzExceptionEnabled = ANONYMOUS_AUTHORIZATION_EXCEPTION_SETTING.get(settings);
        this.rbacEngine = new RBACEngine(
            settings,
            rolesStore,
            fieldPermissionsCache,
            new LoadAuthorizedIndicesTimeChecker.Factory(logger, settings, clusterService.getClusterSettings())
        );
        this.authorizationEngine = authorizationEngine == null ? this.rbacEngine : authorizationEngine;
        this.requestInterceptors = requestInterceptors;
        this.settings = settings;
        this.licenseState = licenseState;
        this.operatorPrivilegesService = operatorPrivilegesService;
        this.indicesAccessControlWrapper = new DlsFlsFeatureTrackingIndicesAccessControlWrapper(settings, licenseState);
        this.authorizationDenialMessages = authorizationDenialMessages;
        this.projectResolver = projectResolver;
        this.authorizedProjectsResolver = authorizedProjectsResolver;
        this.usageService = usageService;
    }

    public void checkPrivileges(
        Subject subject,
        AuthorizationEngine.PrivilegesToCheck privilegesToCheck,
        Collection<ApplicationPrivilegeDescriptor> applicationPrivilegeDescriptors,
        ActionListener<AuthorizationEngine.PrivilegesCheckResult> listener
    ) {
        final AuthorizationEngine authorizationEngine = getAuthorizationEngineForSubject(subject);
        authorizationEngine.resolveAuthorizationInfo(
            subject,
            wrapPreservingContext(
                listener.delegateFailure(
                    (delegateListener, authorizationInfo) -> authorizationEngine.checkPrivileges(
                        authorizationInfo,
                        privilegesToCheck,
                        applicationPrivilegeDescriptors,
                        wrapPreservingContext(delegateListener, threadContext)
                    )
                ),
                threadContext
            )
        );
    }

    public void retrieveUserPrivileges(
        Subject subject,
        AuthorizationInfo authorizationInfo,
        RoleReference.ApiKeyRoleType unwrapLimitedRole,
        ActionListener<GetUserPrivilegesResponse> listener
    ) {
        final AuthorizationEngine authorizationEngine = getAuthorizationEngineForSubject(subject);
        // TODO the AuthorizationInfo is associated to the Subject; the argument is redundant and a possible source of conflict
        authorizationEngine.getUserPrivileges(authorizationInfo, unwrapLimitedRole, wrapPreservingContext(listener, threadContext));
    }

    public void getRoleDescriptorsIntersectionForRemoteCluster(
        final String remoteClusterAlias,
        final TransportVersion remoteClusterVersion,
        final Subject subject,
        final ActionListener<RoleDescriptorsIntersection> listener
    ) {
        if (subject.getUser() instanceof InternalUser) {
            final String message = "the user ["
                + subject.getUser().principal()
                + "] is an internal user and we should never try to retrieve its roles descriptors towards a remote cluster";
            assert false : message;
            logger.warn(message);
            listener.onFailure(new IllegalArgumentException(message));
            return;
        }

        final AuthorizationEngine authorizationEngine = getAuthorizationEngineForSubject(subject);
        // AuthZ info can be null for persistent tasks
        if (AUTHORIZATION_INFO_VALUE.exists(threadContext) == false) {
            logger.debug("authorization info not available in thread context, resolving it for subject [{}]", subject);
        }
        authorizationEngine.resolveAuthorizationInfo(
            subject,
            wrapPreservingContext(
                listener.delegateFailure(
                    (delegatedLister, resolvedAuthzInfo) -> authorizationEngine.getRoleDescriptorsIntersectionForRemoteCluster(
                        remoteClusterAlias,
                        remoteClusterVersion,
                        resolvedAuthzInfo,
                        wrapPreservingContext(delegatedLister, threadContext)
                    )
                ),
                threadContext
            )
        );
    }

    /**
     * Verifies that the given user can execute the given request (and action). If the user doesn't
     * have the appropriate privileges for this action/request, an {@link ElasticsearchSecurityException}
     * will be thrown.
     *
     * @param authentication  The authentication information
     * @param action          The action
     * @param originalRequest The request
     * @param listener        The listener that gets called. A call to {@link ActionListener#onResponse(Object)} indicates success
     */
    public void authorize(
        final Authentication authentication,
        final String action,
        final TransportRequest originalRequest,
        final ActionListener<Void> listener
    ) {

        final AuthorizationContext enclosingContext = extractAuthorizationContext(threadContext, action);
        final ParentActionAuthorization parentAuthorization = securityContext.getParentAuthorization();

        /* authorization fills in certain transient headers, which must be observed in the listener (action handler execution)
         * as well, but which must not bleed across different action context (eg parent-child action contexts).
         * <p>
         * Therefore we begin by clearing the existing ones up, as they might already be set during the authorization of a
         * previous parent action that ran under the same thread context (also on the same node).
         * When the returned {@code StoredContext} is closed, ALL the original headers are restored.
         */
        try (
            ThreadContext.StoredContext ignore = threadContext.newStoredContext(
                ACTION_SCOPE_AUTHORIZATION_KEYS,
                List.of(ParentActionAuthorization.THREAD_CONTEXT_KEY)
            )
        ) {
            // this does not clear {@code AuthorizationServiceField.ORIGINATING_ACTION_KEY}
            // prior to doing any authorization lets set the originating action in the thread context
            // the originating action is the current action if no originating action has yet been set in the current thread context
            // if there is already an original action, that stays put (eg. the current action is a child action)
            ORIGINATING_ACTION_VALUE.setIfEmpty(threadContext, action);

            final String auditId;
            try {
                auditId = requireAuditId(authentication, action, originalRequest);
            } catch (ElasticsearchSecurityException e) {
                listener.onFailure(e);
                return;
            }

            // sometimes a request might be wrapped within another, which is the case for proxied
            // requests and concrete shard requests
            final TransportRequest unwrappedRequest = maybeUnwrapRequest(authentication, originalRequest, action, auditId);

            try {
                checkOperatorPrivileges(authentication, action, originalRequest);
            } catch (ElasticsearchException e) {
                listener.onFailure(e);
                return;
            }

            if (SystemUser.is(authentication.getEffectiveSubject().getUser())) {
                // this never goes async so no need to wrap the listener
                authorizeSystemUser(authentication, action, auditId, unwrappedRequest, listener);
            } else {
                final RequestInfo requestInfo = new RequestInfo(
                    authentication,
                    unwrappedRequest,
                    action,
                    enclosingContext,
                    parentAuthorization
                );
                final AuthorizationEngine engine = getAuthorizationEngine(authentication);
                final ActionListener<AuthorizationInfo> authzInfoListener = wrapPreservingContext(ActionListener.wrap(authorizationInfo -> {
                    AUTHORIZATION_INFO_VALUE.set(threadContext, authorizationInfo);
                    maybeAuthorizeRunAs(requestInfo, auditId, authorizationInfo, listener);
                }, e -> {
                    if (e instanceof ElasticsearchRoleRestrictionException) {
                        logger.debug(
                            () -> Strings.format(
                                "denying action [%s] due to role restriction for authentication [%s]",
                                action,
                                authentication
                            ),
                            e
                        );
                        listener.onFailure(actionDenied(authentication, EmptyAuthorizationInfo.INSTANCE, action, unwrappedRequest, e));
                    } else {
                        listener.onFailure(e);
                    }
                }), threadContext);
                engine.resolveAuthorizationInfo(requestInfo, authzInfoListener);
            }
        }
    }

    @Nullable
    private static AuthorizationContext extractAuthorizationContext(ThreadContext threadContext, String childAction) {
        final String originatingAction = ORIGINATING_ACTION_VALUE.get(threadContext);
        if (Strings.isNullOrEmpty(originatingAction)) {
            // No parent action
            return null;
        }
        AuthorizationInfo authorizationInfo = AUTHORIZATION_INFO_VALUE.get(threadContext);
        if (authorizationInfo == null) {
            throw internalError(
                "While attempting to authorize action ["
                    + childAction
                    + "], found originating action ["
                    + originatingAction
                    + "] but no authorization info"
            );
        }

        final IndicesAccessControl parentAccessControl = AuthorizationServiceField.INDICES_PERMISSIONS_VALUE.get(threadContext);
        return new AuthorizationContext(originatingAction, authorizationInfo, parentAccessControl);
    }

    private String requireAuditId(Authentication authentication, String action, TransportRequest originalRequest) {
        String auditId = AuditUtil.extractRequestId(threadContext);
        if (auditId == null) {
            // We would like to assert that there is an existing request-id, but if this is a system action, then that might not be
            // true because the request-id is generated during authentication
            if (authentication.getEffectiveSubject().getUser() instanceof InternalUser) {
                auditId = AuditUtil.getOrGenerateRequestId(threadContext);
            } else {
                auditTrailService.get().tamperedRequest(null, authentication, action, originalRequest);
                throw internalError(
                    "Attempt to authorize action ["
                        + action
                        + "] for ["
                        + authentication.getEffectiveSubject().getUser().principal()
                        + "] without an existing request-id"
                );
            }
        }
        return auditId;
    }

    private static ElasticsearchSecurityException internalError(String message) {
        // When running with assertions enabled (testing) kill the node so that there is a hard failure in CI
        assert false : message;
        // Otherwise (production) just throw an exception so that we don't authorize something incorrectly
        return new ElasticsearchSecurityException(message);
    }

    private void checkOperatorPrivileges(Authentication authentication, String action, TransportRequest originalRequest)
        throws ElasticsearchSecurityException {
        // Check operator privileges
        // TODO: audit?
        final ElasticsearchSecurityException operatorException = operatorPrivilegesService.check(
            authentication,
            action,
            originalRequest,
            threadContext
        );
        if (operatorException != null) {
            throw actionDenied(authentication, null, action, originalRequest, "because it requires operator privileges", operatorException);
        }
        operatorPrivilegesService.maybeInterceptRequest(threadContext, originalRequest);
    }

    private void maybeAuthorizeRunAs(
        final RequestInfo requestInfo,
        final String requestId,
        final AuthorizationInfo authzInfo,
        final ActionListener<Void> listener
    ) {
        final Authentication authentication = requestInfo.getAuthentication();
        final TransportRequest request = requestInfo.getRequest();
        final String action = requestInfo.getAction();
        final boolean isRunAs = authentication.isRunAs();
        final AuditTrail auditTrail = auditTrailService.get();
        if (isRunAs) {
            ActionListener<AuthorizationResult> runAsListener = wrapPreservingContext(ActionListener.wrap(result -> {
                if (result.isGranted()) {
                    auditTrail.runAsGranted(requestId, authentication, action, request, authzInfo.getAuthenticatedUserAuthorizationInfo());
                    authorizeAction(requestInfo, requestId, authzInfo, listener);
                } else {
                    auditTrail.runAsDenied(requestId, authentication, action, request, authzInfo.getAuthenticatedUserAuthorizationInfo());
                    listener.onFailure(runAsDenied(authentication, authzInfo, action));
                }
            }, e -> {
                auditTrail.runAsDenied(requestId, authentication, action, request, authzInfo.getAuthenticatedUserAuthorizationInfo());
                listener.onFailure(actionDenied(authentication, authzInfo, action, request));
            }), threadContext);
            authorizeRunAs(requestInfo, authzInfo, runAsListener);
        } else {
            authorizeAction(requestInfo, requestId, authzInfo, listener);
        }
    }

    private void authorizeAction(
        final RequestInfo requestInfo,
        final String requestId,
        final AuthorizationInfo authzInfo,
        final ActionListener<Void> listener
    ) {
        final Authentication authentication = requestInfo.getAuthentication();
        final TransportRequest request = requestInfo.getRequest();
        final String action = requestInfo.getAction();
        final AuthorizationEngine authzEngine = getAuthorizationEngine(authentication);
        final AuditTrail auditTrail = auditTrailService.get();

        if (ClusterPrivilegeResolver.isClusterAction(action)) {
            final ActionListener<AuthorizationResult> clusterAuthzListener = wrapPreservingContext(
                new AuthorizationResultListener<>(result -> {
                    securityContext.putIndicesAccessControl(allowAll());
                    authorizeUnmanagedSystemDataStreamTemplates(requestInfo, requestId, authzInfo, authzEngine, listener);
                }, listener::onFailure, requestInfo, requestId, authzInfo),
                threadContext
            );
            authzEngine.authorizeClusterAction(requestInfo, authzInfo, clusterAuthzListener.delegateFailureAndWrap((l, result) -> {
                if (false == result.isGranted() && QueryApiKeyAction.NAME.equals(action)) {
                    assert request instanceof QueryApiKeyRequest : "request does not match action";
                    final QueryApiKeyRequest queryApiKeyRequest = (QueryApiKeyRequest) request;
                    if (false == queryApiKeyRequest.isFilterForCurrentUser()) {
                        queryApiKeyRequest.setFilterForCurrentUser();
                        authzEngine.authorizeClusterAction(requestInfo, authzInfo, l);
                        return;
                    }
                }
                l.onResponse(result);
            }));
        } else if (isIndexAction(action)) {
            final ProjectMetadata projectMetadata = projectResolver.getProjectMetadata(clusterService.state());
            assert projectMetadata != null;
            final boolean resolvesCrossProject = indicesAndAliasesResolver.resolvesCrossProject(request);
            final SubscribableListener<TargetProjects> targetProjectListener;
            if (resolvesCrossProject) {
                targetProjectListener = new SubscribableListener<>();
                authorizedProjectsResolver.resolveAuthorizedProjects(targetProjectListener);
            } else {
                targetProjectListener = SubscribableListener.newSucceeded(TargetProjects.LOCAL_ONLY_FOR_CPS_DISABLED);
            }

            targetProjectListener.addListener(ActionListener.wrap(authorizedProjects -> {
                final TargetProjects targetProjects = maybeSetResolvedTargetProjects(request, authorizedProjects, projectMetadata);
                final AsyncSupplier<ResolvedIndices> resolvedIndicesAsyncSupplier = makeResolvedIndicesAsyncSupplier(
                    targetProjects,
                    requestInfo,
                    requestId,
                    request,
                    action,
                    projectMetadata,
                    authzInfo,
                    authzEngine,
                    auditTrail,
                    listener
                );

                // Wrapping here in order to have exceptions thrown from the {@code authorizeIndexAction} method
                // get handled directly by the listener and not go through {@code onAuthorizedResourceLoadFailure}
                // which wraps them in security exception. This is in order to maintain the same behavior as before.
                ActionListener.run(
                    listener,
                    l -> authzEngine.authorizeIndexAction(requestInfo, authzInfo, resolvedIndicesAsyncSupplier, projectMetadata)
                        .addListener(wrapPreservingContext(new AuthorizationResultListener<>(result -> {
                            setIndexResolutionException(authzInfo, request, authentication, action);
                            handleIndexActionAuthorizationResult(
                                result,
                                requestInfo,
                                requestId,
                                authzInfo,
                                authzEngine,
                                resolvedIndicesAsyncSupplier,
                                projectMetadata,
                                l
                            );
                        }, l::onFailure, requestInfo, requestId, authzInfo), threadContext))
                );
            }, e -> onAuthorizedResourceLoadFailure(requestId, requestInfo, authzInfo, auditTrail, listener, e)));
        } else {
            logger.warn("denying access for [{}] as action [{}] is not an index or cluster action", authentication, action);
            auditTrail.accessDenied(requestId, authentication, action, request, authzInfo);
            listener.onFailure(actionDenied(authentication, authzInfo, action, request));
        }
    }

    private AsyncSupplier<ResolvedIndices> makeResolvedIndicesAsyncSupplier(
        TargetProjects targetProjects,
        RequestInfo requestInfo,
        String requestId,
        TransportRequest request,
        String action,
        ProjectMetadata projectMetadata,
        AuthorizationInfo authzInfo,
        AuthorizationEngine authzEngine,
        AuditTrail auditTrail,
        ActionListener<Void> listener
    ) {
        return new CachingAsyncSupplier<>(() -> {
            if (request instanceof SearchRequest searchRequest && searchRequest.pointInTimeBuilder() != null) {
                var resolvedIndices = indicesAndAliasesResolver.resolvePITIndices(searchRequest);
                return SubscribableListener.newSucceeded(resolvedIndices);
            }
            if (request instanceof RenewPointInTimeRequest renewRequest) {
                return SubscribableListener.newSucceeded(indicesAndAliasesResolver.resolvePITIndices(renewRequest));
            }

            final ResolvedIndices resolvedIndices = indicesAndAliasesResolver.tryResolveWithoutWildcards(action, request, targetProjects);
            if (resolvedIndices != null) {
                return SubscribableListener.newSucceeded(resolvedIndices);
            } else {
                final SubscribableListener<ResolvedIndices> resolvedIndicesListener = new SubscribableListener<>();
                authzEngine.loadAuthorizedIndices(
                    requestInfo,
                    authzInfo,
                    projectMetadata.getIndicesLookup(),
                    ActionListener.wrap(authorizedIndices -> {
                        resolvedIndicesListener.onResponse(
                            indicesAndAliasesResolver.resolve(action, request, projectMetadata, authorizedIndices, targetProjects)
                        );
                    }, e -> onAuthorizedResourceLoadFailure(requestId, requestInfo, authzInfo, auditTrail, listener, e))
                );

                return resolvedIndicesListener;
            }
        });
    }

    private TargetProjects maybeSetResolvedTargetProjects(
        TransportRequest request,
        TargetProjects authorizedProjects,
        ProjectMetadata projectMetadata
    ) {
        if (request instanceof IndicesRequest.CrossProjectCandidate crossProjectCandidate
            && indicesAndAliasesResolver.resolvesCrossProject(request)) {
            final TargetProjects existing = crossProjectCandidate.getResolvedTargetProjects();
            if (existing != null) {
                // see https://github.com/elastic/elasticsearch/issues/135799 and ES-4376
                if (Assertions.ENABLED) {
                    final TargetProjects reResolved = projectRoutingResolver.resolve(
                        crossProjectCandidate.getProjectRouting(),
                        projectMetadata,
                        authorizedProjects
                    );
                    assert existing.equals(reResolved)
                        : "previously-recorded resolvedTargetProjects ["
                            + existing
                            + "] does not match re-resolved value ["
                            + reResolved
                            + "] for ["
                            + crossProjectCandidate.getClass().getName()
                            + "]";
                }
                return existing;
            }
            try {
                final TargetProjects targetProjects = projectRoutingResolver.resolve(
                    crossProjectCandidate.getProjectRouting(),
                    projectMetadata,
                    authorizedProjects
                );
                crossProjectCandidate.setResolvedTargetProjects(targetProjects);
                return targetProjects;
            } catch (InvalidProjectRoutingException e) {
                // Set the list of authorized projects on the crossProjectCandidate for purposes of telemetry gathering,
                // even though we are going to return an error. authorizedProjects.hasLinkedProjects() is already set
                // by ServerlessAuthorizedProjectsResolver, so store it directly.
                // onAuthorizedResourceLoadFailure() can read hasLinkedProjects from it.
                crossProjectCandidate.setResolvedTargetProjects(authorizedProjects);
                throw e;
            }
        }
        assert authorizedProjects == TargetProjects.LOCAL_ONLY_FOR_CPS_DISABLED
            : "expected LOCAL_ONLY_FOR_CPS_DISABLED when CPS does not apply but got [" + authorizedProjects + "]";
        return authorizedProjects;
    }

    private void onAuthorizedResourceLoadFailure(
        String requestId,
        RequestInfo requestInfo,
        AuthorizationInfo authzInfo,
        AuditTrail auditTrail,
        ActionListener<Void> listener,
        Exception ex
    ) {
        final String action = requestInfo.getAction();
        final TransportRequest request = requestInfo.getRequest();
        final Authentication authentication = requestInfo.getAuthentication();

        // Only these two exceptions represent project-routing failures: the request carried a project_routing
        // expression and routing itself failed. The failures counter is a subset of queries_project_routing,
        // so only routing-caused failures belong here. InvalidIndexNameException, InvalidSelectorException, and
        // UnsupportedSelectorException are about malformed index names or selectors and can occur on any request
        // regardless of whether a project_routing expression was present — counting them here would be incorrect.
        if (ex instanceof InvalidProjectRoutingException || ex instanceof NoMatchingProjectException) {
            recordProjectRoutingFailure(action, request);
        }
        if (ex instanceof InvalidIndexNameException
            || ex instanceof InvalidSelectorException
            || ex instanceof UnsupportedSelectorException
            || ex instanceof InvalidProjectRoutingException) {
            logger.info(
                () -> Strings.format(
                    "failed [%s] action authorization for [%s] due to [%s] exception",
                    action,
                    authentication,
                    ex.getClass().getSimpleName()
                ),
                ex
            );
            listener.onFailure(ex);
            return;
        }
        auditTrail.accessDenied(requestId, authentication, action, request, authzInfo);
        if (ex instanceof NoMatchingProjectException && authentication.isApiKey()) {
            listener.onFailure(
                new NoMatchingProjectException(
                    ex.getMessage()
                        + "; the request was authenticated with an Elasticsearch API key, which can only "
                        + "access the origin project and never linked projects; to access linked projects, use a Cloud API key instead"
                )
            );
        } else if (ex instanceof IndexNotFoundException
            || ex instanceof NoMatchingProjectException
            || ex instanceof NoSuchRemoteClusterException) {
                listener.onFailure(ex);
            } else {
                listener.onFailure(actionDenied(authentication, authzInfo, action, request, ex));
            }
    }

    /**
     * Records a project routing failure against the appropriate endpoint counter
     * in {@link org.elasticsearch.action.admin.cluster.stats.ProjectRoutingUsageHolder}.
     *
     * <p>The search counter covers all endpoints whose authorization-time request object is a plain
     * {@link org.elasticsearch.action.search.SearchRequest}: {@code _search}, {@code _async_search},
     * {@code _count}, {@code _cat/count}, {@code _msearch} sub-requests, {@code _search/template},
     * {@code _msearch/template}, and {@code _sql} (which translates its query into an internal
     * {@code SearchRequest} that carries the {@code project_routing} value and is authorized
     * independently). Detected via {@code instanceof} rather than action name, which is robust to
     * action-name changes and covers all of those endpoints in one check. Note: {@code _eql} uses
     * EqlSearchRequest (not a SearchRequest) so it is excluded; searches using a Point-in-Time
     * are also excluded because SearchRequest validation rejects combining project_routing with a PIT.
     *
     * <p>The {@code esql} counter covers ES|QL field-resolution requests
     * ({@code indices:data/read/esql/resolve_fields}), which implement
     * {@link org.elasticsearch.action.IndicesRequest.Replaceable} but are defined in a module that
     * security does not depend on, so detection falls back to the action name string.
     *
     * <p>Action types not in either bucket (e.g. {@code indices:data/read/get}) are silently ignored.
     */
    private void recordProjectRoutingFailure(String action, TransportRequest request) {
        boolean hasLinkedProjects = false;
        if (request instanceof IndicesRequest.CrossProjectCandidate candidate) {
            TargetProjects tp = candidate.getResolvedTargetProjects();
            if (tp != null) {
                hasLinkedProjects = tp.hasLinkedProjects();
            }
        }
        if (request instanceof SearchRequest) {
            usageService.getProjectRoutingUsageHolder().recordSearchProjectRoutingFailure(hasLinkedProjects);
        } else if ("indices:data/read/esql/resolve_fields".equals(action)) {
            usageService.getProjectRoutingUsageHolder().recordEsqlProjectRoutingFailure(hasLinkedProjects);
        }
    }

    private void handleIndexActionAuthorizationResult(
        final IndexAuthorizationResult result,
        final RequestInfo requestInfo,
        final String requestId,
        final AuthorizationInfo authzInfo,
        final AuthorizationEngine authzEngine,
        final AsyncSupplier<ResolvedIndices> resolvedIndicesAsyncSupplier,
        final ProjectMetadata projectMetadata,
        final ActionListener<Void> listener
    ) {
        final IndicesAccessControl indicesAccessControl = indicesAccessControlWrapper.wrap(result.getIndicesAccessControl());
        final TransportRequest request = requestInfo.getRequest();
        final String action = requestInfo.getAction();
        securityContext.putIndicesAccessControl(indicesAccessControl);

        final AuthorizationContext authzContext = new AuthorizationContext(action, authzInfo, indicesAccessControl);
        PreAuthorizationUtils.maybeSkipChildrenActionAuthorization(securityContext, authzContext);

        // if we are creating an index we need to authorize potential aliases created at the same time
        if (IndexPrivilege.CREATE_INDEX_MATCHER.test(action)) {
            authorizeCreateIndexAliases(
                requestInfo,
                requestId,
                authzInfo,
                authzEngine,
                authzContext,
                resolvedIndicesAsyncSupplier,
                projectMetadata,
                listener
            );
        } else if (action.equals(RolloverAction.NAME) || action.equals(TransportResizeAction.TYPE.name())) {
            authorizeRolloverOrResizeNames(requestInfo, requestId, authzEngine, authzContext, projectMetadata, listener);
        } else if (action.equals(ModifyDataStreamsAction.NAME)) {
            authorizeModifyDataStreams(requestInfo, requestId, authzInfo, authzEngine, projectMetadata, listener);

        } else if (action.equals(TransportShardBulkAction.ACTION_NAME)) {
            // if this is performing multiple actions on the index, then check each of those actions.
            assert request instanceof BulkShardRequest
                : "Action " + action + " requires " + BulkShardRequest.class + " but was " + request.getClass();
            authorizeBulkItems(
                requestInfo,
                authzContext,
                authzEngine,
                resolvedIndicesAsyncSupplier,
                projectMetadata,
                requestId,
                wrapPreservingContext(
                    listener.delegateFailureAndWrap((l, ignore) -> runRequestInterceptors(requestInfo, authzInfo, authorizationEngine, l)),
                    threadContext
                )
            );
        } else {
            runRequestInterceptors(requestInfo, authzInfo, authorizationEngine, listener);
        }
    }

    /**
     * When creating an index, also authorize any aliases defined in the request.
     * Uses a second authorization pass with {@code indices:admin/aliases} action on the combined set of indices and alias names.
     */
    private void authorizeCreateIndexAliases(
        final RequestInfo requestInfo,
        final String requestId,
        final AuthorizationInfo authzInfo,
        final AuthorizationEngine authzEngine,
        final AuthorizationContext authzContext,
        final AsyncSupplier<ResolvedIndices> resolvedIndicesAsyncSupplier,
        final ProjectMetadata projectMetadata,
        final ActionListener<Void> listener
    ) {
        final TransportRequest request = requestInfo.getRequest();
        assert (request instanceof CreateIndexRequest)
            || (request instanceof MigrateToDataStreamAction.Request)
            || (request instanceof CreateDataStreamAction.Request)
            || (request instanceof PastTimeSeriesIndexCreationAction.Request);
        if (request instanceof CreateDataStreamAction.Request
            || (request instanceof MigrateToDataStreamAction.Request)
            || (request instanceof PastTimeSeriesIndexCreationAction.Request)
            // Casting to CreateIndexRequest is safe only because it's the last possible option; always keep it last!
            || ((CreateIndexRequest) request).aliases().isEmpty()) {
            runRequestInterceptors(requestInfo, authzInfo, authorizationEngine, listener);
            return;
        }
        Set<Alias> aliases = ((CreateIndexRequest) request).aliases();
        final RequestInfo aliasesRequestInfo = new RequestInfo(
            requestInfo.getAuthentication(),
            request,
            TransportIndicesAliasesAction.NAME,
            authzContext
        );
        authzEngine.authorizeIndexAction(aliasesRequestInfo, authzInfo, () -> {
            SubscribableListener<ResolvedIndices> ril = new SubscribableListener<>();
            resolvedIndicesAsyncSupplier.getAsync().addListener(ril.delegateFailureAndWrap((l, resolvedIndices) -> {
                List<String> aliasesAndIndices = new ArrayList<>(resolvedIndices.getLocal());
                for (Alias alias : aliases) {
                    aliasesAndIndices.add(alias.name());
                }
                l.onResponse(new ResolvedIndices(aliasesAndIndices, Collections.emptyList()));
            }));
            return ril;
        }, projectMetadata)
            .addListener(
                wrapPreservingContext(
                    new AuthorizationResultListener<>(
                        authorizationResult -> runRequestInterceptors(requestInfo, authzInfo, authorizationEngine, listener),
                        listener::onFailure,
                        aliasesRequestInfo,
                        requestId,
                        authzInfo
                    ),
                    threadContext
                )
            );
    }

    /**
     * A rollover or a resize (clone, shrink, split) creates an index and can attach it to the aliases defined in its request body,
     * but the first authorization pass only covers the request's own index (the rollover target or the resize source). So the
     * names the request adds are authorized in further passes:
     * <ul>
     *   <li>an explicitly named rollover index is authorized for {@code indices:admin/create}</li>
     *   <li>when the request adds body aliases, those aliases, the rollover target or resize destination, and any explicit rollover
     *   index are authorized for {@code indices:admin/aliases}</li>
     * </ul>
     * Whether the body aliases give access to more than the caller has on the rollover target or resize destination is checked by the
     * request interceptors that run afterwards, as for the aliases API. The resize target index name itself is not authorized for
     * {@code indices:admin/create}, because that would also deny resizes that are allowed today. Requests that add no names are not
     * affected.
     */
    private void authorizeRolloverOrResizeNames(
        final RequestInfo requestInfo,
        final String requestId,
        final AuthorizationEngine authzEngine,
        final AuthorizationContext authzContext,
        final ProjectMetadata projectMetadata,
        final ActionListener<Void> listener
    ) {
        final TransportRequest request = requestInfo.getRequest();
        final Set<Alias> requestAliases;
        final List<String> createNames;
        // the name that the body aliases are authorized and compared against: the rollover target or the resize target index
        final String aliasTarget;
        if (request instanceof RolloverRequest rolloverRequest) {
            requestAliases = rolloverRequest.getCreateIndexRequest().aliases();
            final String newIndexName = rolloverRequest.getNewIndexName();
            createNames = newIndexName == null ? List.of() : List.of(IndexNameExpressionResolver.resolveDateMathExpression(newIndexName));
            aliasTarget = rolloverRequest.getRolloverTarget();
        } else if (request instanceof ResizeRequest resizeRequest) {
            requestAliases = resizeRequest.getTargetIndexRequest().aliases();
            createNames = List.of();
            aliasTarget = resizeRequest.getTargetIndexRequest().index();
        } else {
            throw new IllegalStateException(
                "unexpected request type [" + request.getClass() + "] for action [" + requestInfo.getAction() + "]"
            );
        }

        final List<String> aliasNames = new ArrayList<>();
        if (requestAliases.isEmpty() == false) {
            aliasNames.add(
                IndexNameExpressionResolver.resolveDateMathExpression(IndexNameExpressionResolver.splitSelectorExpression(aliasTarget).v1())
            );
            aliasNames.addAll(createNames);
            requestAliases.forEach(alias -> aliasNames.add(IndexNameExpressionResolver.resolveDateMathExpression(alias.name())));
        }

        SubscribableListener.<Void>newForked(
            next -> authorizeRolloverOrResizePass(
                requestInfo,
                requestId,
                authzEngine,
                authzContext,
                TransportCreateIndexAction.TYPE,
                createNames,
                projectMetadata,
                next
            )
        )
            .<Void>andThen(
                next -> authorizeRolloverOrResizePass(
                    requestInfo,
                    requestId,
                    authzEngine,
                    authzContext,
                    TransportIndicesAliasesAction.TYPE,
                    aliasNames,
                    projectMetadata,
                    next
                )
            )
            .<Void>andThen(next -> runRequestInterceptors(requestInfo, authzContext.getAuthorizationInfo(), authzEngine, next))
            .addListener(listener);
    }

    /**
     * Runs one additional authorization pass of a rollover or a resize for the given names, as {@code action}. Completes the
     * {@code passListener} if the pass is granted or has no names, and fails it with the denial otherwise.
     */
    private void authorizeRolloverOrResizePass(
        final RequestInfo requestInfo,
        final String requestId,
        final AuthorizationEngine authzEngine,
        final AuthorizationContext authzContext,
        final ActionType<?> action,
        final List<String> names,
        final ProjectMetadata projectMetadata,
        final ActionListener<Void> passListener
    ) {
        if (names.isEmpty()) {
            passListener.onResponse(null);
            return;
        }
        final SecondaryAuthorizationRequest request = SecondaryAuthorizationRequest.forRolloverOrResize(requestInfo.getRequest(), names);
        final AuthorizationInfo authzInfo = authzContext.getAuthorizationInfo();
        final RequestInfo additionalRequestInfo = new RequestInfo(requestInfo.getAuthentication(), request, action.name(), authzContext);
        authzEngine.authorizeIndexAction(
            additionalRequestInfo,
            authzInfo,
            () -> SubscribableListener.newSucceeded(new ResolvedIndices(names, List.of())),
            projectMetadata
        )
            .addListener(
                wrapPreservingContext(
                    new AuthorizationResultListener<>(
                        authorizationResult -> passListener.onResponse(null),
                        passListener::onFailure,
                        additionalRequestInfo,
                        requestId,
                        authzInfo
                    ),
                    threadContext
                )
            );
    }

    /**
     * ModifyDataStreamsAction operates on both backing indices and data streams.
     * The first authorization pass (driven by {@link ModifyDataStreamsAction.Request#indices()}) checks backing index privileges.
     * This method performs a second independent pass to verify the user also has privileges on the data streams being modified.
     */
    private void authorizeModifyDataStreams(
        final RequestInfo requestInfo,
        final String requestId,
        final AuthorizationInfo authzInfo,
        final AuthorizationEngine authzEngine,
        final ProjectMetadata projectMetadata,
        final ActionListener<Void> listener
    ) {
        final TransportRequest request = requestInfo.getRequest();
        assert request instanceof ModifyDataStreamsAction.Request
            : "Action " + requestInfo.getAction() + " requires " + ModifyDataStreamsAction.Request.class + " but was " + request.getClass();
        final ModifyDataStreamsAction.Request modifyRequest = (ModifyDataStreamsAction.Request) request;
        final List<DataStreamAction> actions = modifyRequest.getActions();
        if (actions.isEmpty()) {
            runRequestInterceptors(requestInfo, authzInfo, authorizationEngine, listener);
            return;
        }
        // The modify data stream API uses a boolean failure_store flag rather than selector syntax (::failures)
        // to indicate failure store operations. We bridge this to the RBAC model by appending the FAILURES
        // selector so that privileges like manage_failure_store (which require the FAILURES selector predicate)
        // are evaluated correctly.
        final List<String> dataStreamNames = actions.stream().map(a -> {
            if (IndexNameExpressionResolver.hasSelectorSuffix(a.getDataStream())) {
                throw new IllegalArgumentException("data stream name must not contain selectors: " + a.getDataStream());
            }
            return IndexNameExpressionResolver.combineSelector(
                a.getDataStream(),
                a.isFailureStore() ? IndexComponentSelector.FAILURES : null
            );
        }).toList();
        final RequestInfo dsRequestInfo = new RequestInfo(
            requestInfo.getAuthentication(),
            new DataStreamAuthorizationRequest(modifyRequest, dataStreamNames.toArray(String[]::new)),
            requestInfo.getAction(),
            null // passing null for originatingContext so this runs as an independent authorization check
        );
        authzEngine.authorizeIndexAction(
            dsRequestInfo,
            authzInfo,
            () -> SubscribableListener.newSucceeded(new ResolvedIndices(dataStreamNames, Collections.emptyList())),
            projectMetadata
        )
            .addListener(
                wrapPreservingContext(
                    new AuthorizationResultListener<>(
                        authorizationResult -> runRequestInterceptors(requestInfo, authzInfo, authorizationEngine, listener),
                        listener::onFailure,
                        dsRequestInfo,
                        requestId,
                        authzInfo
                    ),
                    threadContext
                )
            );
    }

    /**
     * Putting or deleting the template of an unmanaged system data stream also requires the privilege for the action on that data stream.
     */
    private void authorizeUnmanagedSystemDataStreamTemplates(
        final RequestInfo requestInfo,
        final String requestId,
        final AuthorizationInfo authzInfo,
        final AuthorizationEngine authzEngine,
        final ActionListener<Void> listener
    ) {
        final TransportRequest request = requestInfo.getRequest();
        if (request instanceof TransportPutComposableIndexTemplateAction.Request == false
            && request instanceof TransportDeleteComposableIndexTemplateAction.Request == false) {
            listener.onResponse(null);
            return;
        }
        final ProjectMetadata projectMetadata = projectResolver.getProjectMetadata(clusterService.state());
        final Stream<ComposableIndexTemplate> templates;
        if (request instanceof TransportPutComposableIndexTemplateAction.Request putRequest) {
            // replacing a template also removes the existing one
            templates = Stream.of(putRequest.indexTemplate(), projectMetadata.templatesV2().get(putRequest.name()));
        } else {
            final String[] names = ((TransportDeleteComposableIndexTemplateAction.Request) request).names();
            templates = projectMetadata.templatesV2()
                .entrySet()
                .stream()
                .filter(entry -> Regex.simpleMatch(names, entry.getKey()))
                .map(Map.Entry::getValue);
        }
        final List<String> dataStreamNames = templates.filter(Objects::nonNull)
            .map(systemIndices::findUnmanagedDataStreamForTemplate)
            .filter(Objects::nonNull)
            .distinct()
            .toList();
        if (dataStreamNames.isEmpty()) {
            listener.onResponse(null);
            return;
        }
        final RequestInfo dsRequestInfo = new RequestInfo(
            requestInfo.getAuthentication(),
            new SystemDataStreamTemplateAuthorizationRequest(dataStreamNames.toArray(String[]::new)),
            requestInfo.getAction(),
            null // passing null for originatingContext so this runs as an independent authorization check
        );
        authzEngine.authorizeIndexAction(
            dsRequestInfo,
            authzInfo,
            () -> SubscribableListener.newSucceeded(new ResolvedIndices(dataStreamNames, Collections.emptyList())),
            projectMetadata
        )
            .addListener(
                wrapPreservingContext(
                    new AuthorizationResultListener<>(
                        authorizationResult -> listener.onResponse(null),
                        listener::onFailure,
                        dsRequestInfo,
                        requestId,
                        authzInfo
                    ),
                    threadContext
                )
            );
    }

    private void setIndexResolutionException(
        AuthorizationInfo authzInfo,
        TransportRequest request,
        Authentication authentication,
        String action
    ) {
        if (request instanceof IndicesRequest.Replaceable replaceable) {
            var indexExpressions = replaceable.getResolvedIndexExpressions();
            if (indexExpressions != null
                && indexExpressions.expressions()
                    .stream()
                    .anyMatch(expression -> expression.localExpressions().localIndexResolutionResult() == CONCRETE_RESOURCE_UNAUTHORIZED)) {
                replaceable.setResolvedIndexExpressions(
                    new ResolvedIndexExpressions(
                        indexExpressions.expressions(),
                        authorizationDenialMessages.actionDenied(
                            authentication,
                            authzInfo,
                            action,
                            request,
                            IndexAuthorizationResult.getFailureDescription(
                                List.of(IndicesAndAliasesResolverField.NO_INDEX_PLACEHOLDER),
                                restrictedIndices
                            )
                        )
                    )
                );
            }
        }
    }

    private void runRequestInterceptors(
        RequestInfo requestInfo,
        AuthorizationInfo authorizationInfo,
        AuthorizationEngine authorizationEngine,
        ActionListener<Void> listener
    ) {
        final Iterator<RequestInterceptor> requestInterceptorIterator = requestInterceptors.iterator();
        while (requestInterceptorIterator.hasNext()) {
            var res = requestInterceptorIterator.next().intercept(requestInfo, authorizationEngine, authorizationInfo);
            if (res.isSuccess() == false) {
                res.addListener(new DelegatingActionListener<>(listener) {
                    @Override
                    public void onResponse(Void unused) {
                        if (requestInterceptorIterator.hasNext()) {
                            requestInterceptorIterator.next()
                                .intercept(requestInfo, authorizationEngine, authorizationInfo)
                                .addListener(this);
                        } else {
                            delegate.onResponse(null);
                        }
                    }
                });
                return;
            }
        }
        listener.onResponse(null);
    }

    // pkg-private for testing
    AuthorizationEngine getRunAsAuthorizationEngine(final Authentication authentication) {
        return getAuthorizationEngineForSubject(authentication.getAuthenticatingSubject());
    }

    // pkg-private for testing
    AuthorizationEngine getAuthorizationEngine(final Authentication authentication) {
        return getAuthorizationEngineForSubject(authentication.getEffectiveSubject());
    }

    AuthorizationEngine getAuthorizationEngineForSubject(final Subject subject) {
        return getAuthorizationEngineForUser(subject.getUser());
    }

    private AuthorizationEngine getAuthorizationEngineForUser(final User user) {
        if (rbacEngine != authorizationEngine && Security.AUTHORIZATION_ENGINE_FEATURE.check(licenseState)) {
            if (ClientReservedRealm.isReserved(user.principal(), settings) || user instanceof InternalUser) {
                return rbacEngine;
            } else {
                return authorizationEngine;
            }
        } else {
            return rbacEngine;
        }
    }

    private void authorizeSystemUser(
        final Authentication authentication,
        final String action,
        final String requestId,
        final TransportRequest request,
        final ActionListener<Void> listener
    ) {
        final AuditTrail auditTrail = auditTrailService.get();
        if (SystemUser.isAuthorized(action)) {
            securityContext.putIndicesAccessControl(allowAll());
            AUTHORIZATION_INFO_VALUE.set(threadContext, SYSTEM_AUTHZ_INFO);
            auditTrail.accessGranted(requestId, authentication, action, request, SYSTEM_AUTHZ_INFO);
            listener.onResponse(null);
        } else {
            auditTrail.accessDenied(requestId, authentication, action, request, SYSTEM_AUTHZ_INFO);
            listener.onFailure(actionDenied(authentication, SYSTEM_AUTHZ_INFO, action, request));
        }
    }

    private TransportRequest maybeUnwrapRequest(
        Authentication authentication,
        TransportRequest originalRequest,
        String action,
        String requestId
    ) {
        final TransportRequest request;
        if (originalRequest instanceof ConcreteShardRequest) {
            request = ((ConcreteShardRequest<?>) originalRequest).getRequest();
            assert TransportActionProxy.isProxyRequest(request) == false : "expected non-proxy request for action: " + action;
        } else {
            request = TransportActionProxy.unwrapRequest(originalRequest);
            final boolean isOriginalRequestProxyRequest = TransportActionProxy.isProxyRequest(originalRequest);
            final boolean isProxyAction = TransportActionProxy.isProxyAction(action);
            final AuditTrail auditTrail = auditTrailService.get();
            if (isProxyAction && isOriginalRequestProxyRequest == false) {
                IllegalStateException cause = new IllegalStateException(
                    "originalRequest is not a proxy request: [" + originalRequest + "] but action: [" + action + "] is a proxy action"
                );
                auditTrail.accessDenied(requestId, authentication, action, request, EmptyAuthorizationInfo.INSTANCE);
                throw actionDenied(authentication, null, action, request, cause);
            }
            if (TransportActionProxy.isProxyRequest(originalRequest) && TransportActionProxy.isProxyAction(action) == false) {
                IllegalStateException cause = new IllegalStateException(
                    "originalRequest is a proxy request for: [" + request + "] but action: [" + action + "] isn't"
                );
                auditTrail.accessDenied(requestId, authentication, action, request, EmptyAuthorizationInfo.INSTANCE);
                throw actionDenied(authentication, null, action, request, cause);
            }
        }
        return request;
    }

    private void authorizeRunAs(
        final RequestInfo requestInfo,
        final AuthorizationInfo authzInfo,
        final ActionListener<AuthorizationResult> listener
    ) {
        final Authentication authentication = requestInfo.getAuthentication();
        assert authentication.isRunAs() : "authentication must have run-as for run-as to be authorized";
        if (authentication.getEffectiveSubject().getRealm() == null) {
            // this user did not really exist
            // TODO(jaymode) find a better way to indicate lookup failed for a user and we need to fail authz
            listener.onResponse(AuthorizationResult.deny());
        } else {
            final AuthorizationEngine runAsAuthzEngine = getRunAsAuthorizationEngine(authentication);
            runAsAuthzEngine.authorizeRunAs(requestInfo, authzInfo, listener);
        }
    }

    /**
     * Performs authorization checks on the items within a {@link BulkShardRequest}.
     * This inspects the {@link BulkItemRequest items} within the request, computes
     * an <em>implied</em> action for each item's {@link DocWriteRequest#opType()},
     * and then checks whether that action is allowed on the targeted index. Items
     * that fail this checks are {@link BulkItemRequest#abort(String, Exception)
     * aborted}, with an
     * {@link #actionDenied(Authentication, AuthorizationInfo, String, TransportRequest, String, Exception)
     * access denied} exception. Because a shard level request is for exactly 1 index,
     * and there are a small number of possible item {@link DocWriteRequest.OpType
     * types}, the number of distinct authorization checks that need to be performed
     * is very small, but the results must be cached, to avoid adding a high
     * overhead to each bulk request.
     */
    private void authorizeBulkItems(
        RequestInfo requestInfo,
        AuthorizationContext bulkAuthzContext,
        AuthorizationEngine authzEngine,
        AsyncSupplier<ResolvedIndices> resolvedIndicesAsyncSupplier,
        ProjectMetadata projectMetadata,
        String requestId,
        ActionListener<Void> listener
    ) {
        final Authentication authentication = requestInfo.getAuthentication();
        final AuthorizationInfo authzInfo = bulkAuthzContext.getAuthorizationInfo();
        final BulkShardRequest request = (BulkShardRequest) requestInfo.getRequest();
        // Maps original-index -> expanded-index-name (expands date-math, but not aliases)
        final Map<String, String> resolvedIndexNames = new HashMap<>();
        // Maps action -> resolved indices set (there are 4 action types total)
        final Map<String, Set<String>> actionToIndicesMap = new HashMap<>(4);
        final AuditTrail auditTrail = auditTrailService.get();

        resolvedIndicesAsyncSupplier.getAsync().addListener(ActionListener.wrap(overallResolvedIndices -> {
            final Set<String> localIndices = new HashSet<>(overallResolvedIndices.getLocal());
            for (BulkItemRequest item : request.items()) {
                final String itemAction = getAction(item);
                final String resolvedIndex = resolvedIndexNames.computeIfAbsent(item.index(), key -> {
                    final String resolved = resolveIndexNameDateMath(item);
                    if (localIndices.contains(resolved) == false) {
                        throw illegalArgument(
                            "Found bulk item that writes to index " + resolved + " but the request writes to " + localIndices
                        );
                    }
                    return resolved;
                });
                actionToIndicesMap.computeIfAbsent(itemAction, k -> new HashSet<>()).add(resolvedIndex);
            }

            final ActionListener<Collection<Tuple<String, IndexAuthorizationResult>>> bulkAuthzListener = ActionListener.wrap(
                collection -> {
                    final Map<String, IndicesAccessControl> actionToIndicesAccessControl = new HashMap<>(4);
                    collection.forEach(tuple -> {
                        final IndicesAccessControl existing = actionToIndicesAccessControl.putIfAbsent(
                            tuple.v1(),
                            tuple.v2().getIndicesAccessControl()
                        );
                        if (existing != null) {
                            throw new IllegalStateException("a value already exists for action " + tuple.v1());
                        }
                    });

                    final Map<String, Set<String>> actionToGrantedIndicesMap = new HashMap<>(4);
                    final Map<String, Set<String>> actionToDeniedIndicesMap = new HashMap<>(4);
                    for (BulkItemRequest item : request.items()) {
                        final String resolvedIndex = resolvedIndexNames.get(item.index());
                        final String itemAction = getAction(item);
                        if (actionToIndicesAccessControl.get(itemAction).hasIndexPermissions(resolvedIndex)) {
                            actionToGrantedIndicesMap.computeIfAbsent(itemAction, ignore -> new HashSet<>()).add(resolvedIndex);
                        } else {
                            actionToDeniedIndicesMap.computeIfAbsent(itemAction, ignore -> new HashSet<>()).add(resolvedIndex);
                            item.abort(
                                resolvedIndex,
                                actionDenied(
                                    authentication,
                                    authzInfo,
                                    itemAction,
                                    request,
                                    IndexAuthorizationResult.getFailureDescription(List.of(resolvedIndex), restrictedIndices),
                                    null
                                )
                            );
                        }
                    }
                    actionToDeniedIndicesMap.forEach((action, resolvedIndicesSet) -> {
                        auditTrail.explicitIndexAccessEvent(
                            requestId,
                            AuditLevel.ACCESS_DENIED,
                            authentication,
                            action,
                            resolvedIndicesSet.toArray(new String[0]),
                            BulkItemRequest.class.getSimpleName(),
                            request.remoteAddress(),
                            authzInfo
                        );
                    });
                    actionToGrantedIndicesMap.forEach((action, resolvedIndicesSet) -> {
                        auditTrail.explicitIndexAccessEvent(
                            requestId,
                            AuditLevel.ACCESS_GRANTED,
                            authentication,
                            action,
                            resolvedIndicesSet.toArray(new String[0]),
                            BulkItemRequest.class.getSimpleName(),
                            request.remoteAddress(),
                            authzInfo
                        );
                    });
                    listener.onResponse(null);
                },
                listener::onFailure
            );
            final ActionListener<Tuple<String, IndexAuthorizationResult>> groupedActionListener = wrapPreservingContext(
                new GroupedActionListener<>(actionToIndicesMap.size(), bulkAuthzListener),
                threadContext
            );

            actionToIndicesMap.forEach((bulkItemAction, indices) -> {
                final RequestInfo bulkItemInfo = new RequestInfo(
                    requestInfo.getAuthentication(),
                    requestInfo.getRequest(),
                    bulkItemAction,
                    bulkAuthzContext,
                    requestInfo.getParentAuthorization()
                );
                authzEngine.authorizeIndexAction(
                    bulkItemInfo,
                    authzInfo,
                    () -> SubscribableListener.newSucceeded(new ResolvedIndices(new ArrayList<>(indices), Collections.emptyList())),
                    projectMetadata
                )
                    .addListener(
                        groupedActionListener.delegateFailureAndWrap(
                            (l, indexAuthorizationResult) -> l.onResponse(new Tuple<>(bulkItemAction, indexAuthorizationResult))
                        )
                    );
            });
        }, listener::onFailure));
    }

    private String resolveIndexNameDateMath(BulkItemRequest bulkItemRequest) {
        final ResolvedIndices resolvedIndices = indicesAndAliasesResolver.resolveIndicesAndAliasesWithoutWildcards(
            getAction(bulkItemRequest),
            bulkItemRequest.request()
        );
        if (resolvedIndices.getRemote().size() != 0) {
            throw illegalArgument(
                "Bulk item should not write to remote indices, but request writes to " + String.join(",", resolvedIndices.getRemote())
            );
        }
        if (resolvedIndices.getLocal().size() != 1) {
            throw illegalArgument(
                "Bulk item should write to exactly 1 index, but request writes to " + String.join(",", resolvedIndices.getLocal())
            );
        }
        return resolvedIndices.getLocal().get(0);
    }

    private static IllegalArgumentException illegalArgument(String message) {
        assert false : message;
        return new IllegalArgumentException(message);
    }

    static boolean isIndexAction(String action) {
        return IndexPrivilege.ACTION_MATCHER.test(action);
    }

    private static String getAction(BulkItemRequest item) {
        final DocWriteRequest<?> docWriteRequest = item.request();
        return switch (docWriteRequest.opType()) {
            case INDEX -> IMPLIED_INDEX_ACTION;
            case CREATE -> IMPLIED_CREATE_ACTION;
            case UPDATE -> TransportUpdateAction.NAME;
            case DELETE -> TransportDeleteAction.NAME;
        };
    }

    private void putTransientIfNonExisting(String key, Object value) {
        Object existing = threadContext.getTransient(key);
        if (existing == null) {
            threadContext.putTransient(key, value);
        }
    }

    private ElasticsearchSecurityException runAsDenied(
        Authentication authentication,
        @Nullable AuthorizationInfo authorizationInfo,
        String action
    ) {
        return denialException(
            authentication,
            action,
            () -> authorizationDenialMessages.runAsDenied(authentication, authorizationInfo, action),
            null
        );
    }

    public ElasticsearchSecurityException remoteActionDenied(Authentication authentication, String action, String clusterAlias) {
        final AuthorizationInfo authorizationInfo = AUTHORIZATION_INFO_VALUE.get(threadContext);
        return denialException(
            authentication,
            action,
            () -> authorizationDenialMessages.remoteActionDenied(authentication, authorizationInfo, action, clusterAlias),
            null
        );
    }

    ElasticsearchSecurityException actionDenied(
        Authentication authentication,
        @Nullable AuthorizationInfo authorizationInfo,
        String action,
        TransportRequest request
    ) {
        return actionDenied(authentication, authorizationInfo, action, request, null);
    }

    private ElasticsearchSecurityException actionDenied(
        Authentication authentication,
        @Nullable AuthorizationInfo authorizationInfo,
        String action,
        TransportRequest request,
        Exception cause
    ) {
        return actionDenied(authentication, authorizationInfo, action, request, null, cause);
    }

    private ElasticsearchSecurityException actionDenied(
        Authentication authentication,
        @Nullable AuthorizationInfo authorizationInfo,
        String action,
        TransportRequest request,
        @Nullable String context,
        Exception cause
    ) {
        return denialException(
            authentication,
            action,
            () -> authorizationDenialMessages.actionDenied(authentication, authorizationInfo, action, request, context),
            cause
        );
    }

    private ElasticsearchSecurityException denialException(
        Authentication authentication,
        String action,
        Supplier<String> authzDenialMessageSupplier,
        Exception cause
    ) {
        // Special case for anonymous user
        if (isAnonymousEnabled
            && anonymousUser.equals(authentication.getAuthenticatingSubject().getUser())
            && anonymousAuthzExceptionEnabled == false) {
            return authcFailureHandler.authenticationRequired(action, threadContext);
        }

        String message = authzDenialMessageSupplier.get();
        logger.debug(message);
        return authorizationError(message, cause);
    }

    private class AuthorizationResultListener<T extends AuthorizationResult> implements ActionListener<T> {

        private final Consumer<T> responseConsumer;
        private final Consumer<Exception> failureConsumer;
        private final RequestInfo requestInfo;
        private final String requestId;
        private final AuthorizationInfo authzInfo;

        private AuthorizationResultListener(
            Consumer<T> responseConsumer,
            Consumer<Exception> failureConsumer,
            RequestInfo requestInfo,
            String requestId,
            AuthorizationInfo authzInfo
        ) {
            this.responseConsumer = responseConsumer;
            this.failureConsumer = failureConsumer;
            this.requestInfo = requestInfo;
            this.requestId = requestId;
            this.authzInfo = authzInfo;
        }

        @Override
        public void onResponse(T result) {
            if (result.isGranted()) {
                auditTrailService.get()
                    .accessGranted(
                        requestId,
                        requestInfo.getAuthentication(),
                        requestInfo.getAction(),
                        requestInfo.getRequest(),
                        authzInfo
                    );
                try {
                    responseConsumer.accept(result);
                } catch (Exception e) {
                    failureConsumer.accept(e);
                }
            } else {
                handleFailure(result.getFailureContext(requestInfo, restrictedIndices), null);
            }
        }

        @Override
        public void onFailure(Exception e) {
            handleFailure(null, e);
        }

        private void handleFailure(@Nullable String context, @Nullable Exception e) {
            Authentication authentication = requestInfo.getAuthentication();
            String action = requestInfo.getAction();
            TransportRequest request = requestInfo.getRequest();
            auditTrailService.get().accessDenied(requestId, authentication, action, request, authzInfo);
            failureConsumer.accept(actionDenied(authentication, authzInfo, action, request, context, e));
        }
    }

    private static class CachingAsyncSupplier<V> implements AsyncSupplier<V> {

        private final AsyncSupplier<V> asyncSupplier;
        private volatile ListenableFuture<V> valueFuture = null;

        private CachingAsyncSupplier(AsyncSupplier<V> supplier) {
            this.asyncSupplier = supplier;
        }

        @Override
        public SubscribableListener<V> getAsync() {
            if (valueFuture == null) {
                boolean firstInvocation = false;
                synchronized (this) {
                    if (valueFuture == null) {
                        valueFuture = new ListenableFuture<>();
                        firstInvocation = true;
                    }
                }
                if (firstInvocation) {
                    asyncSupplier.getAsync().addListener(valueFuture);
                }
            }
            return valueFuture;
        }
    }

    /**
     * Thin wrapper so that authorization denial messages and audit events reference the names checked by an additional
     * authorization pass instead of the {@code indices()} of the original request. The audit trail logs the simple class name of the
     * request, so each kind of pass has its own subclass.
     */
    private abstract static class SecondaryAuthorizationRequest extends AbstractTransportRequest implements IndicesRequest {

        private final String[] names;
        private final IndicesOptions indicesOptions;

        SecondaryAuthorizationRequest(String[] names) {
            // Rollover and resize names have already been resolved. Treat any wildcard characters as literal.
            this(names, IndicesOptions.strictNoExpandForbidClosed());
        }

        SecondaryAuthorizationRequest(String[] names, IndicesOptions indicesOptions) {
            this.names = names;
            this.indicesOptions = indicesOptions;
        }

        /**
         * The request that is audited for an additional authorization pass of a rollover or a resize, so that the audit trail names the
         * kind of pass.
         */
        static SecondaryAuthorizationRequest forRolloverOrResize(TransportRequest request, List<String> names) {
            final String[] namesArray = names.toArray(String[]::new);
            if (request instanceof RolloverRequest) {
                return new RolloverAuthorizationRequest(namesArray);
            }
            assert request instanceof ResizeRequest : "unexpected request type [" + request.getClass() + "]";
            return new ResizeAuthorizationRequest(namesArray);
        }

        @Override
        public String[] indices() {
            return names;
        }

        @Override
        public IndicesOptions indicesOptions() {
            return indicesOptions;
        }

        @Override
        public boolean includeDataStreams() {
            return true;
        }
    }

    /**
     * Thin wrapper so that authorization denial messages reference data stream names
     * instead of the indices being added or removed returned by {@link ModifyDataStreamsAction.Request#indices()}.
     */
    private static final class DataStreamAuthorizationRequest extends SecondaryAuthorizationRequest {

        DataStreamAuthorizationRequest(ModifyDataStreamsAction.Request delegate, String[] dataStreamNames) {
            super(dataStreamNames, delegate.indicesOptions());
        }
    }

    /**
     * Identifies an additional rollover authorization pass in the audit trail.
     */
    private static final class RolloverAuthorizationRequest extends SecondaryAuthorizationRequest {

        RolloverAuthorizationRequest(String[] names) {
            super(names);
        }
    }

    /**
     * Identifies an additional resize authorization pass in the audit trail.
     */
    private static final class ResizeAuthorizationRequest extends SecondaryAuthorizationRequest {

        ResizeAuthorizationRequest(String[] names) {
            super(names);
        }
    }

    /**
     * Identifies an additional authorization pass for the template of an unmanaged system data stream in the audit trail.
     */
    private static final class SystemDataStreamTemplateAuthorizationRequest extends SecondaryAuthorizationRequest {

        SystemDataStreamTemplateAuthorizationRequest(String[] dataStreamNames) {
            super(dataStreamNames);
        }
    }

    public static void addSettings(List<Setting<?>> settings) {
        settings.add(ANONYMOUS_AUTHORIZATION_EXCEPTION_SETTING);
        settings.addAll(LoadAuthorizedIndicesTimeChecker.Factory.getSettings());
    }
}
