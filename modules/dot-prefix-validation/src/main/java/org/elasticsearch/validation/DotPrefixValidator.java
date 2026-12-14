/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.validation;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionRequest;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.support.ActionFilterChain;
import org.elasticsearch.action.support.MappedActionFilter;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.logging.DeprecationCategory;
import org.elasticsearch.common.logging.DeprecationLogger;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.indices.SystemIndices;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.tasks.Task;

import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;
import java.util.stream.Collectors;

/**
 * DotPrefixValidator provides an abstract class implementing a mapped action filter.
 *
 * This class then implements the {@link #apply(Task, String, ActionRequest, ActionListener, ActionFilterChain)}
 * method which checks for indices in the request that begin with a dot, emitting a deprecation
 * warning if they do and we are _not_ in stateless mode, or throwing an IllegalArgumentException if they do and we _are_ in stateless mode.
 * The check is skipped for internal requests as defined by {@link #isInternalRequest()}, and in non-stateless mode also for
 * requests carrying the {@link Task#X_ELASTIC_PRODUCT_ORIGIN_HTTP_HEADER} header.
 *
 * The indices for consideration are returned by the abstract {@link #getIndicesFromRequest(Object)}
 * method, which subclasses must implement.
 *
 * Some built-in index names and patterns are also elided from the check, as defined in
 * {@link #IGNORED_INDEX_NAMES} and {@link #IGNORED_INDEX_PATTERNS_SETTING}.
 */
public abstract class DotPrefixValidator<RequestType> implements MappedActionFilter {
    public static final Setting<Boolean> VALIDATE_DOT_PREFIXES = Setting.boolSetting(
        "cluster.indices.validate_dot_prefixes",
        true,
        Setting.Property.NodeScope
    );

    /**
     * Names and patterns for indexes where no deprecation should be emitted.
     * Normally we would want to transition these to either system indices, or
     * to use an internal origin for the client. These are shorter-term
     * workarounds until that work can be completed.
     * Note that system indices do not need to be included here, as they are automatically ignored by the validator.
     *
     * .elastic-connectors-* is used by enterprise search
     * .ml-* is used by ML
     * .slo-observability-* is used by Observability
     */
    private static Set<String> IGNORED_INDEX_NAMES = Set.of(".elastic-connectors-v1", ".elastic-connectors-sync-jobs-v1", ".ml-state");
    public static final Setting<List<String>> IGNORED_INDEX_PATTERNS_SETTING = Setting.stringListSetting(
        "cluster.indices.validate_ignored_dot_patterns",
        List.of(
            // indices defined in files in x-pack/plugin/core/template-resources/src/main/resources/ml:
            "\\.ml-anomalies-.*",
            "\\.ml-annotations-\\d+",
            "\\.ml-notifications-.*",
            "\\.ml-state.*",
            "\\.ml-stats-.*",
            // Observability indices:
            "\\.slo-observability\\.sli-v\\d+.*",
            "\\.slo-observability\\.summary-v\\d+.*",
            // Evaluation indices:
            "\\.evaluation-.*",
            // Security index:
            "\\.entities\\.v\\d+\\..*",
            // AI indices (Context Engine):
            "\\.ai-index-.*",
            // data streams defined in files in x-pack/plugin/core/template-resources/src/main/resources/context-engine-session-*:
            "\\.context-engine-session-.*",
            // indices or data streams defined in files in x-pack/plugin/core/template-resources/src/main/resources/monitoring-*:
            "\\.monitoring-es-8-.*",
            "\\.monitoring-logstash-8-.*",
            "\\.monitoring-kibana-8-.*",
            "\\.monitoring-beats-8-.*",
            "\\.monitoring-ent-search-8-.*",
            // data streams defined in files in x-pack/plugin/core/template-resources/src/main/resources/fleet-*:
            "\\.fleet-fileds-fromhost-data-.*",
            "\\.fleet-fileds-fromhost-meta-.*",
            "\\.fleet-fileds-tohost-data-.*",
            "\\.fleet-fileds-tohost-meta-.*",
            // data stream definied in x-pack/plugin/core/template-resources/src/main/resources/kibana-reporting@template.json:
            "\\.kibana-reporting.*",
            // data stream defined in x-pack/plugin/core/template-resources/src/main/resources/slm-history.json:
            "\\.slm-history-7.*",
            // index defined in
            // x-pack/plugin/ent-search/src/main/java/org/elasticsearch/xpack/application/connector/ConnectorTemplateRegistry.java
            "\\.search-acl-filter-.*"
        ),
        (patternList) -> patternList.forEach(pattern -> {
            try {
                Pattern.compile(pattern);
            } catch (PatternSyntaxException e) {
                throw new IllegalArgumentException("invalid dot validation exception pattern: [" + pattern + "]", e);
            }
        }),
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    private static final Logger logger = LogManager.getLogger(DotPrefixValidator.class);

    DeprecationLogger deprecationLogger = DeprecationLogger.getLogger(DotPrefixValidator.class);

    private final ThreadContext threadContext;
    private final SystemIndices systemIndices;
    private final boolean isEnabled;
    private final boolean isStateless;
    private volatile Set<Pattern> ignoredIndexPatterns;

    public DotPrefixValidator(ThreadContext threadContext, ClusterService clusterService, SystemIndices systemIndices) {
        this.threadContext = threadContext;
        this.systemIndices = systemIndices;
        this.isEnabled = VALIDATE_DOT_PREFIXES.get(clusterService.getSettings());
        this.isStateless = DiscoveryNode.isStateless(clusterService.getSettings());
        this.ignoredIndexPatterns = IGNORED_INDEX_PATTERNS_SETTING.get(clusterService.getSettings())
            .stream()
            .map(Pattern::compile)
            .collect(Collectors.toSet());
        clusterService.getClusterSettings().addSettingsUpdateConsumer(IGNORED_INDEX_PATTERNS_SETTING, this::updateIgnoredIndexPatterns);
    }

    private void updateIgnoredIndexPatterns(List<String> patterns) {
        this.ignoredIndexPatterns = patterns.stream().map(Pattern::compile).collect(Collectors.toSet());
    }

    protected abstract Set<String> getIndicesFromRequest(RequestType request);

    @SuppressWarnings("unchecked")
    @Override
    public <Request extends ActionRequest, Response extends ActionResponse> void apply(
        Task task,
        String action,
        Request request,
        ActionListener<Response> listener,
        ActionFilterChain<Request, Response> chain
    ) {
        Set<String> indices = getIndicesFromRequest((RequestType) request);
        if (isEnabled) {
            validateIndices(indices);
        }
        chain.proceed(task, action, request, listener);
    }

    void validateIndices(@Nullable Set<String> indices) {
        if (indices == null || isInternalRequest()) {
            return;
        }
        final String productOrigin = getProductOrigin();
        if (isStateless == false && productOrigin != null) {
            // The header only suppresses deprecation warnings for Elastic products in stateful mode.
            return;
        }
        for (String index : indices) {
            if (Strings.hasLength(index)) {
                char c = getFirstChar(index);
                if (c == '.') {
                    final String strippedName = stripDateMath(index);
                    if (IGNORED_INDEX_NAMES.contains(strippedName)) {
                        continue;
                    }
                    if (systemIndices.isSystemName(strippedName)) {
                        continue;
                    }
                    if (this.ignoredIndexPatterns.stream().anyMatch(p -> p.matcher(strippedName).matches())) {
                        continue;
                    }
                    if (isStateless) {
                        if (productOrigin != null) {
                            // The product origin header is user-controlled and must not bypass this check. Until we are certain
                            // that no Elastic product relies on it, log a warning instead of rejecting the request.
                            // TODO: throw an IllegalArgumentException here as well
                            logger.warn(
                                "Index [{}] name beginning with a dot (.) is allowed only because of the [{}] header [{}]; "
                                    + "this will be rejected in the future",
                                index,
                                Task.X_ELASTIC_PRODUCT_ORIGIN_HTTP_HEADER,
                                productOrigin
                            );
                            continue;
                        }
                        throw new IllegalArgumentException("Index [" + index + "] name beginning with a dot (.) is not allowed");
                    } else {
                        deprecationLogger.warn(
                            DeprecationCategory.INDICES,
                            "dot-prefix",
                            "Index [{}] name begins with a dot (.), which is deprecated, "
                                + "and will not be allowed in a future Elasticsearch version.",
                            index
                        );
                    }
                }
            }
        }
    }

    private static char getFirstChar(String index) {
        char c = index.charAt(0);
        if (c == '<') {
            // Date-math is being used for the index, we need to
            // consider it by stripping the first '<' before we
            // check for a dot-prefix
            String strippedLeading = index.substring(1);
            if (Strings.hasLength(strippedLeading)) {
                c = strippedLeading.charAt(0);
            }
        }
        return c;
    }

    private static String stripDateMath(String index) {
        char c = index.charAt(0);
        if (c == '<') {
            assert index.charAt(index.length() - 1) == '>'
                : "expected index name with date math to start with < and end with >, how did this pass request validation? " + index;
            return index.substring(1, index.length() - 1);
        } else {
            return index;
        }
    }

    boolean isInternalRequest() {
        final String actionOrigin = threadContext.getTransient(ThreadContext.ACTION_ORIGIN_TRANSIENT_NAME);
        final boolean isSystemContext = threadContext.isSystemContext();
        final boolean isInternalOrigin = Optional.ofNullable(actionOrigin).map(Strings::hasText).orElse(false);
        final boolean isOperator = "operator".equals(threadContext.getHeader("_security_privilege_category"));
        return isSystemContext || isInternalOrigin || isOperator;
    }

    @Nullable
    String getProductOrigin() {
        final String productOrigin = threadContext.getHeader(Task.X_ELASTIC_PRODUCT_ORIGIN_HTTP_HEADER);
        return Strings.hasText(productOrigin) ? productOrigin : null;
    }

}
