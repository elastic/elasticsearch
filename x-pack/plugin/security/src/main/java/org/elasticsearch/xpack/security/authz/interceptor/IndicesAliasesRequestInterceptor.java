/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.security.authz.interceptor;

import org.elasticsearch.ElasticsearchSecurityException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.admin.indices.alias.IndicesAliasesRequest;
import org.elasticsearch.action.admin.indices.create.CreateIndexRequest;
import org.elasticsearch.action.admin.indices.rollover.RolloverRequest;
import org.elasticsearch.action.admin.indices.shrink.ResizeRequest;
import org.elasticsearch.cluster.metadata.IndexNameExpressionResolver;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Tuple;
import org.elasticsearch.license.XPackLicenseState;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.xpack.core.security.authz.AuthorizationEngine;
import org.elasticsearch.xpack.core.security.authz.AuthorizationEngine.AuthorizationInfo;
import org.elasticsearch.xpack.core.security.authz.AuthorizationEngine.RequestInfo;
import org.elasticsearch.xpack.core.security.authz.AuthorizationServiceField;
import org.elasticsearch.xpack.core.security.authz.accesscontrol.IndicesAccessControl;
import org.elasticsearch.xpack.core.security.support.Exceptions;
import org.elasticsearch.xpack.security.audit.AuditTrail;
import org.elasticsearch.xpack.security.audit.AuditTrailService;
import org.elasticsearch.xpack.security.audit.AuditUtil;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.elasticsearch.action.support.ContextPreservingActionListener.wrapPreservingContext;
import static org.elasticsearch.xpack.core.security.SecurityField.DOCUMENT_LEVEL_SECURITY_FEATURE;
import static org.elasticsearch.xpack.core.security.SecurityField.FIELD_LEVEL_SECURITY_FEATURE;

public final class IndicesAliasesRequestInterceptor implements RequestInterceptor {

    private final ThreadContext threadContext;
    private final XPackLicenseState licenseState;
    private final AuditTrailService auditTrailService;
    private final boolean dlsFlsEnabled;

    public IndicesAliasesRequestInterceptor(
        ThreadContext threadContext,
        XPackLicenseState licenseState,
        AuditTrailService auditTrailService,
        boolean dlsFlsEnabled
    ) {
        this.threadContext = threadContext;
        this.licenseState = licenseState;
        this.auditTrailService = auditTrailService;
        this.dlsFlsEnabled = dlsFlsEnabled;
    }

    @Override
    public void intercept(
        RequestInfo requestInfo,
        AuthorizationEngine authorizationEngine,
        AuthorizationInfo authorizationInfo,
        ActionListener<Void> listener
    ) {
        if (requestInfo.getRequest() instanceof IndicesAliasesRequest request) {
            validateAliases(requestInfo, authorizationEngine, authorizationInfo, addedAliasesByIndex(request), listener);
            return;
        }
        // a request that creates an index can attach it to the aliases in its body, which have to be checked like added aliases
        if (requestInfo.getRequest() instanceof RolloverRequest request) {
            // the new index receives the documents written through the rollover target
            final Map<String, List<String>> bodyAliasesByIndex = bodyAliasesByIndex(
                request.getRolloverTarget(),
                request.getCreateIndexRequest()
            );
            if (bodyAliasesByIndex.isEmpty()) {
                listener.onResponse(null);
            } else {
                validateAliases(requestInfo, authorizationEngine, authorizationInfo, bodyAliasesByIndex, listener);
            }
            return;
        }
        if (requestInfo.getRequest() instanceof ResizeRequest request) {
            // no access control exists for the target (the first pass covers the source), and the resize interceptor rejects DLS or FLS on
            // the source
            final Map<String, List<String>> bodyAliasesByIndex = bodyAliasesByIndex(
                request.getTargetIndexRequest().index(),
                request.getTargetIndexRequest()
            );
            if (bodyAliasesByIndex.isEmpty()) {
                listener.onResponse(null);
            } else {
                validateAliasPermissionsAreSubset(requestInfo, authorizationEngine, authorizationInfo, bodyAliasesByIndex, listener);
            }
            return;
        }
        listener.onResponse(null);
    }

    /**
     * Checks that the aliases that are added to each index do not give access to more than the index itself. The index must not have
     * DLS or FLS restrictions, because the permissions comparison only compares actions, so an alias without those restrictions would
     * expose the documents unfiltered. The caller's permissions on each alias must also be a subset of their permissions on the index.
     */
    private void validateAliases(
        RequestInfo requestInfo,
        AuthorizationEngine authorizationEngine,
        AuthorizationInfo authorizationInfo,
        Map<String, List<String>> indexToAliases,
        ActionListener<Void> listener
    ) {
        final boolean isDlsLicensed = DOCUMENT_LEVEL_SECURITY_FEATURE.checkWithoutTracking(licenseState);
        final boolean isFlsLicensed = FIELD_LEVEL_SECURITY_FEATURE.checkWithoutTracking(licenseState);
        if (dlsFlsEnabled && (isDlsLicensed || isFlsLicensed)) {
            final IndicesAccessControl indicesAccessControl = threadContext.getTransient(AuthorizationServiceField.INDICES_PERMISSIONS_KEY);
            for (String index : indexToAliases.keySet()) {
                if (hasDlsOrFls(indicesAccessControl.getIndexPermissions(index))) {
                    listener.onFailure(dlsFlsNotAllowed());
                    return;
                }
            }
        }
        validateAliasPermissionsAreSubset(requestInfo, authorizationEngine, authorizationInfo, indexToAliases, listener);
    }

    /**
     * Checks that the caller's permissions on each alias are a subset of their permissions on the index it is added to. A denial is
     * audited and fails the listener.
     */
    private void validateAliasPermissionsAreSubset(
        RequestInfo requestInfo,
        AuthorizationEngine authorizationEngine,
        AuthorizationInfo authorizationInfo,
        Map<String, List<String>> indexToAliases,
        ActionListener<Void> listener
    ) {
        final AuditTrail auditTrail = auditTrailService.get();
        authorizationEngine.validateIndexPermissionsAreSubset(
            requestInfo,
            authorizationInfo,
            indexToAliases,
            wrapPreservingContext(ActionListener.wrap(authzResult -> {
                if (authzResult.isGranted()) {
                    // do not audit success again
                    listener.onResponse(null);
                } else {
                    auditTrail.accessDenied(
                        AuditUtil.extractRequestId(threadContext),
                        requestInfo.getAuthentication(),
                        requestInfo.getAction(),
                        requestInfo.getRequest(),
                        authorizationInfo
                    );
                    listener.onFailure(
                        Exceptions.authorizationError(
                            "Adding an alias is not allowed when the alias has more permissions than any of the indices"
                        )
                    );
                }
            }, listener::onFailure), threadContext)
        );
    }

    /**
     * The aliases that an aliases request adds, grouped by the index they are added to.
     */
    private static Map<String, List<String>> addedAliasesByIndex(IndicesAliasesRequest request) {
        return request.getAliasActions()
            .stream()
            .filter(aliasAction -> aliasAction.actionType() == IndicesAliasesRequest.AliasActions.Type.ADD)
            .flatMap(
                aliasActions -> Arrays.stream(aliasActions.indices())
                    .map(indexName -> new Tuple<>(indexName, Arrays.asList(aliasActions.aliases())))
            )
            .collect(Collectors.toMap(Tuple::v1, Tuple::v2, (existing, toMerge) -> {
                List<String> list = new ArrayList<>(existing.size() + toMerge.size());
                list.addAll(existing);
                list.addAll(toMerge);
                return list;
            }));
    }

    /**
     * The aliases in the body of a request that creates an index, grouped by the index that they are checked against. Date math is
     * resolved, because the name that ends up attached to the index is the one permissions have to be compared for. This is empty if
     * the body has no aliases.
     */
    private static Map<String, List<String>> bodyAliasesByIndex(String index, CreateIndexRequest createIndexRequest) {
        final List<String> aliasNames = createIndexRequest.aliases()
            .stream()
            .map(alias -> IndexNameExpressionResolver.resolveDateMathExpression(alias.name()))
            .toList();
        if (aliasNames.isEmpty()) {
            return Map.of();
        }
        // the access control of the first pass is keyed by the index name, without a selector
        final String indexName = IndexNameExpressionResolver.resolveDateMathExpression(
            IndexNameExpressionResolver.splitSelectorExpression(index).v1()
        );
        return Map.of(indexName, aliasNames);
    }

    private static boolean hasDlsOrFls(@Nullable IndicesAccessControl.IndexAccessControl indexAccessControl) {
        return indexAccessControl != null
            && (indexAccessControl.getFieldPermissions().hasFieldLevelSecurity()
                || indexAccessControl.getDocumentPermissions().hasDocumentLevelPermissions());
    }

    private static ElasticsearchSecurityException dlsFlsNotAllowed() {
        return new ElasticsearchSecurityException(
            "Alias requests are not allowed for users who have field or document level security enabled on one of the indices",
            RestStatus.BAD_REQUEST
        );
    }
}
