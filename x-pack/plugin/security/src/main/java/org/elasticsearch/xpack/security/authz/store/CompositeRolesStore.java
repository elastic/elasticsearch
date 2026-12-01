/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.security.authz.store;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionRunnable;
import org.elasticsearch.action.support.ContextPreservingActionListener;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.project.ProjectDeletedListener;
import org.elasticsearch.cluster.project.ProjectResolver;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.cache.Cache;
import org.elasticsearch.common.cache.CacheBuilder;
import org.elasticsearch.common.logging.DeprecationCategory;
import org.elasticsearch.common.logging.DeprecationLogger;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Setting.Property;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.Maps;
import org.elasticsearch.common.util.concurrent.ReleasableLock;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.common.util.set.Sets;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Tuple;
import org.elasticsearch.license.XPackLicenseState;
import org.elasticsearch.xpack.core.XPackSettings;
import org.elasticsearch.xpack.core.security.authc.Authentication;
import org.elasticsearch.xpack.core.security.authc.Subject;
import org.elasticsearch.xpack.core.security.authz.RestrictedIndices;
import org.elasticsearch.xpack.core.security.authz.RoleDescriptor;
import org.elasticsearch.xpack.core.security.authz.RoleDescriptor.IndicesPrivileges;
import org.elasticsearch.xpack.core.security.authz.RoleDescriptor.RemoteIndicesPrivileges;
import org.elasticsearch.xpack.core.security.authz.accesscontrol.DocumentSubsetBitsetCache;
import org.elasticsearch.xpack.core.security.authz.permission.FieldPermissionsCache;
import org.elasticsearch.xpack.core.security.authz.permission.FieldPermissionsDefinition;
import org.elasticsearch.xpack.core.security.authz.permission.FieldPermissionsDefinition.FieldGrantExcludeGroup;
import org.elasticsearch.xpack.core.security.authz.permission.RemoteClusterPermissionGroup;
import org.elasticsearch.xpack.core.security.authz.permission.RemoteClusterPermissions;
import org.elasticsearch.xpack.core.security.authz.permission.Role;
import org.elasticsearch.xpack.core.security.authz.privilege.ApplicationPrivilege;
import org.elasticsearch.xpack.core.security.authz.privilege.ApplicationPrivilegeDescriptor;
import org.elasticsearch.xpack.core.security.authz.privilege.ConfigurableClusterPrivilege;
import org.elasticsearch.xpack.core.security.authz.privilege.ImplicitPrivilegesProvider;
import org.elasticsearch.xpack.core.security.authz.privilege.IndexPrivilege;
import org.elasticsearch.xpack.core.security.authz.privilege.Privilege;
import org.elasticsearch.xpack.core.security.authz.privilege.ResolvedApplicationPrivilege;
import org.elasticsearch.xpack.core.security.authz.store.ReservedRolesStore;
import org.elasticsearch.xpack.core.security.authz.store.RoleKey;
import org.elasticsearch.xpack.core.security.authz.store.RoleReference;
import org.elasticsearch.xpack.core.security.authz.store.RoleReferenceIntersection;
import org.elasticsearch.xpack.core.security.authz.store.RolesRetrievalResult;
import org.elasticsearch.xpack.core.security.authz.store.RolesRetrievalResult.RoleDeprecation;
import org.elasticsearch.xpack.core.security.user.AnonymousUser;
import org.elasticsearch.xpack.core.security.user.InternalUser;
import org.elasticsearch.xpack.core.security.user.InternalUsers;
import org.elasticsearch.xpack.core.security.user.User;
import org.elasticsearch.xpack.security.authc.ApiKeyService;
import org.elasticsearch.xpack.security.authc.service.ServiceAccountService;
import org.elasticsearch.xpack.security.authz.restriction.WorkflowService;
import org.elasticsearch.xpack.security.support.SecurityIndexManager;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.elasticsearch.common.util.set.Sets.newHashSet;
import static org.elasticsearch.core.Strings.format;
import static org.elasticsearch.xpack.security.support.SecurityIndexManager.isIndexDeleted;
import static org.elasticsearch.xpack.security.support.SecurityIndexManager.isMoveFromRedToNonRed;

/**
 * A composite roles store that can retrieve roles from multiple sources.
 * @see RoleProviders
 */
public class CompositeRolesStore {

    static final Setting<Integer> NEGATIVE_LOOKUP_CACHE_SIZE_SETTING = Setting.intSetting(
        "xpack.security.authz.store.roles.negative_lookup_cache.max_size",
        10000,
        Property.NodeScope
    );
    private static final Setting<Integer> CACHE_SIZE_SETTING = Setting.intSetting(
        "xpack.security.authz.store.roles.cache.max_size",
        10000,
        Property.NodeScope
    );
    private static final Logger logger = LogManager.getLogger(CompositeRolesStore.class);
    private static final DeprecationLogger deprecationLogger = DeprecationLogger.getLogger(CompositeRolesStore.class);
    /**
     * See {@link #shouldForkRoleBuilding(Set)}
     */
    private static final int ROLE_DESCRIPTOR_FORK_THRESHOLD = 100;
    private static final int INDEX_PRIVILEGE_FORK_THRESHOLD = 1000;

    private final RoleProviders roleProviders;
    private final NativePrivilegeStore privilegeStore;
    private final ProjectResolver projectResolver;
    private final FieldPermissionsCache fieldPermissionsCache;
    private final Cache<ProjectScoped<RoleKey>, SubscribableListener<Role>> roleCache;
    private final Cache<ProjectScoped<String>, Boolean> negativeLookupCache;
    private final ReleasableLock cacheUpdateLock;
    private final ReleasableLock cacheInvalidationLock;
    private final DocumentSubsetBitsetCache dlsBitsetCache;
    private final AnonymousUser anonymousUser;

    private final Map<ProjectId, Long> numInvalidation = new ConcurrentHashMap<>();
    private final AtomicLong numGlobalInvalidation = new AtomicLong(0);
    private final RoleDescriptorStore roleReferenceResolver;
    private final Role superuserRole;
    private final Map<String, Role> internalUserRoles;
    private final RestrictedIndices restrictedIndices;
    private final ThreadContext threadContext;
    private final Executor roleBuildingExecutor;
    private final List<ImplicitPrivilegesProvider> implicitPrivilegesProviders;
    private final boolean dlsFlsEnabled;

    public CompositeRolesStore(
        Settings settings,
        ClusterService clusterService,
        RoleProviders roleProviders,
        NativePrivilegeStore privilegeStore,
        ThreadContext threadContext,
        XPackLicenseState licenseState,
        FieldPermissionsCache fieldPermissionsCache,
        ApiKeyService apiKeyService,
        ServiceAccountService serviceAccountService,
        ProjectResolver projectResolver,
        DocumentSubsetBitsetCache dlsBitsetCache,
        RestrictedIndices restrictedIndices,
        Executor roleBuildingExecutor,
        Consumer<Collection<RoleDescriptor>> effectiveRoleDescriptorsConsumer,
        List<ImplicitPrivilegesProvider> implicitPrivilegesProviders
    ) {
        new ProjectDeletedListener(this::removeProject).attach(clusterService);

        this.roleProviders = roleProviders;
        roleProviders.addChangeListener(new RoleProviders.ChangeListener() {
            @Override
            public void clusterScopedRolesChanged(Set<String> roles) {
                CompositeRolesStore.this.invalidateClusterScopedRoles(roles);
            }

            @Override
            public void providersChanged() {
                CompositeRolesStore.this.invalidateAll();
            }
        });

        this.privilegeStore = Objects.requireNonNull(privilegeStore);
        this.projectResolver = projectResolver;
        this.dlsBitsetCache = Objects.requireNonNull(dlsBitsetCache);
        this.fieldPermissionsCache = Objects.requireNonNull(fieldPermissionsCache);
        CacheBuilder<ProjectScoped<RoleKey>, SubscribableListener<Role>> builder = CacheBuilder.builder();
        final int cacheSize = CACHE_SIZE_SETTING.get(settings);
        if (cacheSize >= 0) {
            builder.setMaximumWeight(cacheSize);
        }
        this.roleCache = builder.build();
        CacheBuilder<ProjectScoped<String>, Boolean> nlcBuilder = CacheBuilder.builder();
        final int nlcCacheSize = NEGATIVE_LOOKUP_CACHE_SIZE_SETTING.get(settings);
        if (nlcCacheSize >= 0) {
            nlcBuilder.setMaximumWeight(nlcCacheSize);
        }
        this.negativeLookupCache = nlcBuilder.build();
        final ReentrantReadWriteLock cacheLock = new ReentrantReadWriteLock();
        this.cacheUpdateLock = new ReleasableLock(cacheLock.readLock());
        this.cacheInvalidationLock = new ReleasableLock(cacheLock.writeLock());
        this.restrictedIndices = restrictedIndices;
        this.superuserRole = Role.buildFromRoleDescriptor(
            ReservedRolesStore.SUPERUSER_ROLE_DESCRIPTOR,
            fieldPermissionsCache,
            this.restrictedIndices
        );
        this.internalUserRoles = InternalUsers.get()
            .stream()
            .filter(u -> u.getLocalClusterRoleDescriptor().isPresent())
            .collect(
                Collectors.toMap(
                    u -> u.principal(),
                    u -> Role.buildFromRoleDescriptor(
                        u.getLocalClusterRoleDescriptor().get(),
                        fieldPermissionsCache,
                        this.restrictedIndices
                    )
                )
            );
        this.roleReferenceResolver = new RoleDescriptorStore(
            roleProviders,
            apiKeyService,
            serviceAccountService,
            projectResolver,
            negativeLookupCache,
            licenseState,
            threadContext,
            effectiveRoleDescriptorsConsumer
        );
        this.anonymousUser = new AnonymousUser(settings);
        this.threadContext = threadContext;
        this.roleBuildingExecutor = roleBuildingExecutor;
        this.implicitPrivilegesProviders = implicitPrivilegesProviders;
        this.dlsFlsEnabled = XPackSettings.DLS_FLS_ENABLED.get(settings);
    }

    public void getRoles(Authentication authentication, ActionListener<Tuple<Role, Role>> roleActionListener) {
        getRole(authentication.getEffectiveSubject(), roleActionListener.delegateFailureAndWrap((delegate, role) -> {
            if (authentication.isRunAs()) {
                getRole(
                    authentication.getAuthenticatingSubject(),
                    delegate.delegateFailureAndWrap((l, authenticatingRole) -> l.onResponse(new Tuple<>(role, authenticatingRole)))
                );
            } else {
                delegate.onResponse(new Tuple<>(role, role));
            }
        }));
    }

    public void getRole(Subject subject, ActionListener<Role> roleActionListener) {
        final Role internalUserRole = tryGetRoleForInternalUser(subject);
        if (internalUserRole != null) {
            roleActionListener.onResponse(internalUserRole);
            return;
        }

        assert false == subject.getUser() instanceof InternalUser : "Internal user [" + subject.getUser() + "] should not pass here";

        final RoleReferenceIntersection roleReferenceIntersection = subject.getRoleReferenceIntersection(anonymousUser);
        final String workflow = WorkflowService.readWorkflowFromThreadContext(threadContext);
        final ProjectId projectId = projectResolver.getProjectId();
        final ActionListener<Role> workflowListener = roleActionListener.delegateFailureAndWrap(
            (l, role) -> l.onResponse(role.forWorkflow(workflow))
        );
        if (roleReferenceIntersection.getRoleReferences().size() == 1) {
            roleReferenceIntersection.buildRole(
                (roleReference, listener) -> buildRoleFromRoleReference(roleReference, projectId, listener),
                workflowListener
            );
        } else {
            // Resolution headers are recorded by the submitting thread before each reference can notify the group.
            // Replay them when the whole intersection completes, regardless of which reference finishes last.
            final List<Map<String, List<String>>> resolutionHeaders = new ArrayList<>();
            roleReferenceIntersection.buildRole(
                (roleReference, listener) -> buildRoleFromRoleReference(roleReference, projectId, resolutionHeaders::add, listener),
                ActionListener.runBefore(workflowListener, () -> resolutionHeaders.forEach(this::addResolutionResponseHeaders))
            );
        }
    }

    // Accessible by tests
    Role tryGetRoleForInternalUser(Subject subject) {
        // we need to special case the internal users in this method, if we apply the anonymous roles to every user including these system
        // user accounts then we run into the chance of a deadlock because then we need to get a role that we may be trying to get as the
        // internal user.
        // The SystemUser is special cased as it has special privileges to execute internal actions and should never be passed into this
        // method.
        // The other internal users have directly assigned roles that are handled with special cases here
        final User user = subject.getUser();
        if (user instanceof InternalUser internal) {
            return getInternalUserRole(internal);
        }
        return null;
    }

    // Accessible for testing
    protected Role getInternalUserRole(InternalUser user) {
        String name = user.principal();
        final Role role = this.internalUserRoles.get(name);
        if (role == null) {
            throw new IllegalArgumentException("the internal user [" + name + "] should never have its roles resolved");
        }
        return role;
    }

    public void buildRoleFromRoleReference(RoleReference roleReference, ProjectId projectId, ActionListener<Role> roleActionListener) {
        buildRoleFromRoleReference(roleReference, projectId, this::addResolutionResponseHeaders, roleActionListener);
    }

    private void buildRoleFromRoleReference(
        RoleReference roleReference,
        ProjectId projectId,
        Consumer<Map<String, List<String>>> resolutionHeadersConsumer,
        ActionListener<Role> roleActionListener
    ) {
        final RoleKey roleKey = roleReference.id();
        if (roleKey == RoleKey.ROLE_KEY_SUPERUSER) {
            roleActionListener.onResponse(superuserRole);
            return;
        }
        if (roleKey == RoleKey.ROLE_KEY_EMPTY) {
            roleActionListener.onResponse(Role.EMPTY);
            return;
        }

        final var cacheKey = new ProjectScoped<>(projectId, roleKey);
        final SubscribableListener<Role> newLookup = new SubscribableListener<>();
        final SubscribableListener<Role> sharedLookup;
        final InvalidationCounters invalidationCounters;
        try (ReleasableLock ignored = cacheUpdateLock.acquire()) {
            invalidationCounters = new InvalidationCounters(numInvalidation.getOrDefault(projectId, 0L), numGlobalInvalidation.get());
            // Register the listener before resolution can complete synchronously.
            sharedLookup = roleCache.computeIfAbsent(cacheKey, key -> newLookup);
        } catch (ExecutionException e) {
            roleActionListener.onFailure(e);
            return;
        }
        // Callers restore their own context without merging response headers from the completing thread.
        if (sharedLookup != newLookup) {
            // Joiners do not log role deprecations, like cache hits.
            sharedLookup.addListener(new ContextPreservingActionListener<>(threadContext.newRestorableContext(false), roleActionListener));
            return;
        }
        final AtomicReference<List<RoleDeprecation>> roleDeprecations = new AtomicReference<>(List.of());

        // Detach the shared lookup from caller authentication while preserving project and tracing headers.
        final Map<String, List<String>> resolutionResponseHeaders;
        try (ThreadContext.StoredContext ignored = threadContext.stashContext()) {
            final ActionListener<Role> lookupResultListener = sharedLookup.delegateResponse((subscribers, e) -> {
                // Evict before notifying subscribers so a retry starts a fresh lookup instead of joining the failed one.
                invalidateRoleCache(cacheKey, sharedLookup);
                // Because superuser does not have write access to restricted indices, it is valid to mix superuser with other roles to
                // gain addition access. However, if retrieving those roles fails for some reason, then that could leave admins in a
                // situation where they are unable to administer their cluster (in order to resolve the problem that is leading to failures
                // in role retrieval). So if a role reference includes superuser, but role retrieval failed, we fallback to the static
                // superuser role.
                if (includesSuperuserRole(roleReference)) {
                    logger.warn(
                        () -> format(
                            "there was a failure resolving the roles [%s], falling back to the [%s] role instead",
                            roleReference.id(),
                            Strings.arrayToCommaDelimitedString(superuserRole.names())
                        ),
                        e
                    );
                    subscribers.onResponse(superuserRole);
                } else {
                    subscribers.onFailure(e);
                }
            });
            ActionListener.run(lookupResultListener.<RolesRetrievalResult>delegateFailureAndWrap((resultListener, rolesRetrievalResult) -> {
                roleDeprecations.set(rolesRetrievalResult.getRoleDeprecations());
                if (rolesRetrievalResult == RolesRetrievalResult.EMPTY) {
                    invalidateRoleCache(cacheKey, sharedLookup);
                    resultListener.onResponse(Role.EMPTY);
                    return;
                }
                if (rolesRetrievalResult == RolesRetrievalResult.SUPERUSER) {
                    invalidateRoleCache(cacheKey, sharedLookup);
                    resultListener.onResponse(superuserRole);
                    return;
                }
                if (rolesRetrievalResult.isSuccess() == false) {
                    // Partial results are returned to current subscribers but not kept in the cache.
                    invalidateRoleCache(cacheKey, sharedLookup);
                }

                final ActionRunnable<Role> buildRole = ActionRunnable.wrap(
                    resultListener,
                    buildListener -> buildRoleAndCacheMissingRoles(cacheKey, rolesRetrievalResult, invalidationCounters, buildListener)
                );
                if (shouldForkRoleBuilding(rolesRetrievalResult.getRoleDescriptors())) {
                    roleBuildingExecutor.execute(buildRole);
                } else {
                    buildRole.run();
                }
            }), retrievalListener -> roleReference.resolve(roleReferenceResolver, retrievalListener));
            // Relies on API key parsing, which emits deprecation warnings, being synchronous; later async headers are not captured.
            resolutionResponseHeaders = threadContext.getResponseHeaders();
        }
        // The shared lookup retains its result if it completes inline. Register the initiating request once its context is restored
        // and the resolution headers are available, so its continuation sees the warnings on either completion path.
        if (resolutionResponseHeaders.isEmpty() == false) {
            resolutionHeadersConsumer.accept(resolutionResponseHeaders);
        }
        sharedLookup.addListener(
            new ContextPreservingActionListener<>(
                threadContext.newRestorableContext(false),
                ActionListener.runBefore(roleActionListener, () -> logRoleDeprecations(roleDeprecations.get()))
            )
        );
    }

    private void addResolutionResponseHeaders(Map<String, List<String>> headers) {
        headers.forEach((name, values) -> values.forEach(value -> threadContext.addResponseHeader(name, value)));
    }

    private void invalidateRoleCache(ProjectScoped<RoleKey> cacheKey, SubscribableListener<Role> sharedLookup) {
        try (ReleasableLock ignored = cacheUpdateLock.acquire()) {
            // Remove only this lookup's entry, leaving any replacement intact.
            roleCache.invalidate(cacheKey, sharedLookup);
        }
    }

    /**
     * Uses heuristics such as presence of application privileges to determine if role building will be expensive
     * and therefore warrants forking.
     * Package-private for testing.
     */
    boolean shouldForkRoleBuilding(Set<RoleDescriptor> roleDescriptors) {
        // A role with many role descriptors is likely expensive to build
        if (roleDescriptors.size() > ROLE_DESCRIPTOR_FORK_THRESHOLD) {
            return true;
        }
        int totalIndexPrivileges = 0;
        int totalRemoteIndexPrivileges = 0;
        for (RoleDescriptor roleDescriptor : roleDescriptors) {
            // Application privileges can also result in big automata; it's difficult to determine how big application privileges
            // are so err on the side of caution
            if (roleDescriptor.hasApplicationPrivileges()) {
                return true;
            }
            // Index privilege names or remote index privilege names can result in big and complex automata
            totalIndexPrivileges += roleDescriptor.getIndicesPrivileges().length;
            totalRemoteIndexPrivileges += roleDescriptor.getRemoteIndicesPrivileges().length;
            if (totalIndexPrivileges > INDEX_PRIVILEGE_FORK_THRESHOLD || totalRemoteIndexPrivileges > INDEX_PRIVILEGE_FORK_THRESHOLD) {
                return true;
            }
            // Likewise for FLS/DLS
            if (roleDescriptor.isUsingDocumentOrFieldLevelSecurity()) {
                return true;
            }
        }
        return false;
    }

    private static boolean includesSuperuserRole(RoleReference roleReference) {
        if (roleReference instanceof RoleReference.NamedRoleReference namedRoles) {
            return Arrays.asList(namedRoles.getRoleNames()).contains(ReservedRolesStore.SUPERUSER_ROLE_DESCRIPTOR.getName());
        } else {
            return false;
        }
    }

    private static void logRoleDeprecations(List<RoleDeprecation> roleDeprecations) {
        for (RoleDeprecation deprecation : roleDeprecations) {
            deprecationLogger.critical(
                DeprecationCategory.SECURITY,
                "deprecated_role-" + deprecation.name(),
                "The role [{}] is deprecated and will be removed in a future version of Elasticsearch. {}",
                deprecation.name(),
                deprecation.reason()
            );
        }
    }

    private void buildRoleAndCacheMissingRoles(
        ProjectScoped<RoleKey> cacheKey,
        RolesRetrievalResult rolesRetrievalResult,
        InvalidationCounters invalidationCounters,
        ActionListener<Role> listener
    ) {
        final Set<RoleDescriptor> roleDescriptors = rolesRetrievalResult.getRoleDescriptors();
        logger.trace(
            "Building role from descriptors [{}] for names [{}] from source [{}] in project [{}] on [{}]",
            roleDescriptors,
            cacheKey.value().getNames(),
            cacheKey.value().getSource(),
            cacheKey.projectId(),
            Thread.currentThread().getName()
        );
        buildRoleFromDescriptors(
            roleDescriptors,
            fieldPermissionsCache,
            privilegeStore,
            restrictedIndices,
            listener.delegateFailureAndWrap((delegate, role) -> {
                if (rolesRetrievalResult.isSuccess() && rolesRetrievalResult.getMissingRoles().isEmpty() == false) {
                    // Counter changes guard negative-cache writes; matching role listeners are removed by invalidation.
                    try (ReleasableLock ignored = cacheUpdateLock.acquire()) {
                        /* The role was built asynchronously, so an invalidation may have completed since this resolution
                         * captured the invalidation counters. Holding the read side of the shared cache lock makes this
                         * check-then-write atomic with respect to invalidations, which clear both caches and bump the
                         * counters under the write side (see invalidateCachesThenBumpCounter): if an invalidation
                         * completed after the counters were captured, the check below fails and we skip writing the
                         * missing-role markers rather than cache a potentially stale negative lookup.
                         *
                         * Per-project invalidation counter and the global invalidation counter must be unchanged before we cache
                         */
                        if (invalidationCounters.projectInvalidation() == numInvalidation.getOrDefault(cacheKey.projectId(), 0L)
                            && invalidationCounters.globalInvalidation() == numGlobalInvalidation.get()) {
                            for (String missingRole : rolesRetrievalResult.getMissingRoles()) {
                                negativeLookupCache.computeIfAbsent(
                                    new ProjectScoped<>(cacheKey.projectId(), missingRole),
                                    s -> Boolean.TRUE
                                );
                            }
                        }
                    }
                }
                delegate.onResponse(role);
            }),
            implicitPrivilegesProviders,
            dlsFlsEnabled
        );
    }

    public void getRoleDescriptors(Subject subject, ActionListener<Set<RoleDescriptor>> listener) {
        tryGetRoleDescriptorForInternalUser(subject).ifPresentOrElse(roleDescriptor -> listener.onResponse(Set.of(roleDescriptor)), () -> {
            final List<RoleReference> roleReferences = subject.getRoleReferenceIntersection(anonymousUser).getRoleReferences();
            assert roleReferences.size() == 1; // we only handle the singleton case today, but that may change with derived API keys

            ActionListener.run(listener.<RolesRetrievalResult>map(rolesRetrievalResult -> {
                logRoleDeprecations(rolesRetrievalResult.getRoleDeprecations());
                if (rolesRetrievalResult.isSuccess() == false) {
                    throw new ElasticsearchException("role retrieval had one or more failures");
                }
                return rolesRetrievalResult.getRoleDescriptors();
            }), l -> roleReferences.iterator().next().resolve(roleReferenceResolver, l));
        });
    }

    // Package private for testing
    static Optional<RoleDescriptor> tryGetRoleDescriptorForInternalUser(Subject subject) {
        if (subject.getUser() instanceof InternalUser internalUser) {
            final Optional<RoleDescriptor> roleDescriptor = internalUser.getLocalClusterRoleDescriptor();
            if (roleDescriptor.isEmpty()) {
                throw new IllegalArgumentException(
                    "should never try to get the roles for internal user [" + internalUser.principal() + "]"
                );
            }
            return roleDescriptor;
        } else {
            return Optional.empty();
        }
    }

    private static IllegalArgumentException validateRoleDescriptorRestrictions(Collection<RoleDescriptor> roleDescriptors) {
        if (roleDescriptors.size() <= 1) {
            return null;
        }
        long numberOfRoleDescriptorsWithRestriction = roleDescriptors.stream().filter(RoleDescriptor::hasRestriction).count();
        if (numberOfRoleDescriptorsWithRestriction > 0L) {
            // It's only allowed to define a single role descriptor with restriction.
            if (numberOfRoleDescriptorsWithRestriction != 1L) {
                return new IllegalArgumentException(
                    "more than one role descriptor with restriction is not allowed: "
                        + roleDescriptors.stream().map(RoleDescriptor::getName).toList()
                );
            }
            // Combining roles with and without restriction is not allowed either.
            if (numberOfRoleDescriptorsWithRestriction != roleDescriptors.size()) {
                return new IllegalArgumentException(
                    "combining role descriptors with and without restriction is not allowed: "
                        + roleDescriptors.stream().map(RoleDescriptor::getName).toList()
                );
            }
        }
        return null;
    }

    public static void buildRoleFromDescriptors(
        Collection<RoleDescriptor> roleDescriptors,
        FieldPermissionsCache fieldPermissionsCache,
        NativePrivilegeStore privilegeStore,
        RestrictedIndices restrictedIndices,
        ActionListener<Role> listener,
        List<ImplicitPrivilegesProvider> implicitPrivilegesProviders,
        boolean dlsFlsEnabled
    ) {
        if (roleDescriptors.isEmpty()) {
            listener.onResponse(Role.EMPTY);
            return;
        }

        final IllegalArgumentException validationException = validateRoleDescriptorRestrictions(roleDescriptors);
        if (validationException != null) {
            listener.onFailure(validationException);
            return;
        }

        final Set<String> clusterPrivileges = new HashSet<>();
        final List<ConfigurableClusterPrivilege> configurableClusterPrivileges = new ArrayList<>();
        final Set<String> runAs = new HashSet<>();

        final Map<Set<String>, MergeableIndicesPrivilege> indicesPrivilegesMap = new HashMap<>();
        final Map<Set<String>, MergeableIndicesPrivilege> restrictedIndicesPrivilegesMap = new HashMap<>();

        final Map<Set<String>, Set<IndicesPrivileges>> remoteIndicesPrivilegesByCluster = new HashMap<>();

        // Keyed by application + resource
        final Map<Tuple<String, Set<String>>, Set<String>> applicationPrivilegesMap = new HashMap<>();
        final Set<String> workflows = new HashSet<>();
        final List<String> roleNames = new ArrayList<>(roleDescriptors.size());
        final RemoteClusterPermissions remoteClusterPermissions = new RemoteClusterPermissions();
        for (RoleDescriptor descriptor : roleDescriptors) {
            roleNames.add(descriptor.getName());
            if (descriptor.getClusterPrivileges() != null) {
                clusterPrivileges.addAll(Arrays.asList(descriptor.getClusterPrivileges()));
            }
            if (descriptor.getConditionalClusterPrivileges() != null) {
                configurableClusterPrivileges.addAll(Arrays.asList(descriptor.getConditionalClusterPrivileges()));
            }
            if (descriptor.getRunAs() != null) {
                runAs.addAll(Arrays.asList(descriptor.getRunAs()));
            }

            MergeableIndicesPrivilege.collatePrivilegesByIndices(descriptor.getIndicesPrivileges(), true, restrictedIndicesPrivilegesMap);
            MergeableIndicesPrivilege.collatePrivilegesByIndices(descriptor.getIndicesPrivileges(), false, indicesPrivilegesMap);

            if (descriptor.hasRemoteIndicesPrivileges()) {
                groupIndexPrivilegesByCluster(descriptor.getRemoteIndicesPrivileges(), remoteIndicesPrivilegesByCluster);
            }

            if (descriptor.hasRemoteClusterPermissions()) {
                for (RemoteClusterPermissionGroup groups : descriptor.getRemoteClusterPermissions().groups()) {
                    remoteClusterPermissions.addGroup(groups);
                }
            }

            for (RoleDescriptor.ApplicationResourcePrivileges appPrivilege : descriptor.getApplicationPrivileges()) {
                Tuple<String, Set<String>> key = new Tuple<>(appPrivilege.getApplication(), newHashSet(appPrivilege.getResources()));
                applicationPrivilegesMap.compute(key, (k, v) -> {
                    if (v == null) {
                        return newHashSet(appPrivilege.getPrivileges());
                    } else {
                        v.addAll(Arrays.asList(appPrivilege.getPrivileges()));
                        return v;
                    }
                });
            }

            if (descriptor.hasWorkflowsRestriction()) {
                workflows.addAll(List.of(descriptor.getRestriction().getWorkflows()));
            }
        }

        final Privilege runAsPrivilege = runAs.isEmpty() ? Privilege.NONE : new Privilege(runAs, runAs.toArray(Strings.EMPTY_ARRAY));
        final Role.Builder builder = Role.builder(restrictedIndices, roleNames.toArray(Strings.EMPTY_ARRAY))
            .cluster(clusterPrivileges, configurableClusterPrivileges)
            .runAs(runAsPrivilege);

        addIndicesPrivilegesToBuilder(builder, fieldPermissionsCache, indicesPrivilegesMap, restrictedIndicesPrivilegesMap, false);

        remoteIndicesPrivilegesByCluster.forEach((clusterAliasKey, remoteIndicesPrivilegesForCluster) -> {
            remoteIndicesPrivilegesForCluster.forEach(
                (privilege) -> builder.addRemoteIndicesGroup(
                    clusterAliasKey,
                    fieldPermissionsCache.getFieldPermissions(
                        new FieldPermissionsDefinition(privilege.getGrantedFields(), privilege.getDeniedFields())
                    ),
                    privilege.getQuery() == null ? null : newHashSet(privilege.getQuery()),
                    IndexPrivilege.resolveBySelectorAccess(newHashSet(Objects.requireNonNull(privilege.getPrivileges()))),
                    privilege.allowRestrictedIndices(),
                    newHashSet(Objects.requireNonNull(privilege.getIndices())).toArray(new String[0])
                )
            );
        });

        if (remoteClusterPermissions.hasAnyPrivileges()) {
            builder.addRemoteClusterPermissions(remoteClusterPermissions);
        } else {
            builder.addRemoteClusterPermissions(RemoteClusterPermissions.NONE);
        }

        if (false == workflows.isEmpty()) {
            builder.workflows(workflows);
        }
        if (applicationPrivilegesMap.isEmpty()) {
            // No application privileges means implicit-privilege providers have nothing to resolve against, so skip them.
            listener.onResponse(builder.build());
        } else {
            final Set<String> applicationNames = applicationPrivilegesMap.keySet().stream().map(Tuple::v1).collect(Collectors.toSet());
            final Set<String> applicationPrivilegeNames = applicationPrivilegesMap.values()
                .stream()
                .flatMap(Collection::stream)
                .collect(Collectors.toSet());
            privilegeStore.getPrivileges(
                applicationNames,
                applicationPrivilegeNames,
                false, // TODO revisit if we should also wait for an available security index here
                listener.delegateFailureAndWrap((delegate, appPrivileges) -> {
                    // Resolve each (application, resources) grant once, add it to the builder, and reuse the very same
                    // resolved ApplicationPrivilege instances (which already carry the cached action automaton) for the
                    // implicit-privilege providers, so providers need not rebuild a matcher over the stored actions.
                    final List<ResolvedApplicationPrivilege> resolvedApplicationPrivileges = new ArrayList<>();
                    applicationPrivilegesMap.forEach(
                        (key, names) -> ApplicationPrivilege.get(key.v1(), names, appPrivileges).forEach(priv -> {
                            builder.addApplicationPrivilege(priv, key.v2());
                            resolvedApplicationPrivileges.add(new ResolvedApplicationPrivilege(priv, key.v2()));
                        })
                    );
                    addImplicitPrivileges(
                        resolvedApplicationPrivileges,
                        fieldPermissionsCache,
                        implicitPrivilegesProviders,
                        builder,
                        dlsFlsEnabled
                    );
                    delegate.onResponse(builder.build());
                })
            );
        }
    }

    /**
     * Folds {@code indicesPrivilegesMap} and {@code restrictedIndicesPrivilegesMap} into the role
     * builder. The {@code implicitlyGranted} flag flows through to IndexAccessControl
     * and gates whether downstream DLS/FLS license checks and feature-usage tracking apply: explicit
     * grants ({@code false}) follow the standard license-enforcement path; implicit grants ({@code true})
     * bypass it.
     */
    private static void addIndicesPrivilegesToBuilder(
        Role.Builder builder,
        FieldPermissionsCache fieldPermissionsCache,
        Map<Set<String>, MergeableIndicesPrivilege> indicesPrivilegesMap,
        Map<Set<String>, MergeableIndicesPrivilege> restrictedIndicesPrivilegesMap,
        boolean implicitlyGranted
    ) {
        indicesPrivilegesMap.forEach(
            (key, privilege) -> builder.add(
                fieldPermissionsCache.getFieldPermissions(privilege.fieldPermissionsDefinition),
                privilege.query,
                IndexPrivilege.resolveBySelectorAccess(privilege.privileges),
                false,
                implicitlyGranted,
                privilege.indices.toArray(Strings.EMPTY_ARRAY)
            )
        );
        restrictedIndicesPrivilegesMap.forEach(
            (key, privilege) -> builder.add(
                fieldPermissionsCache.getFieldPermissions(privilege.fieldPermissionsDefinition),
                privilege.query,
                IndexPrivilege.resolveBySelectorAccess(privilege.privileges),
                true,
                implicitlyGranted,
                privilege.indices.toArray(Strings.EMPTY_ARRAY)
            )
        );
    }

    /**
     * Invokes each {@link ImplicitPrivilegesProvider} once with the resolved application-privilege grants and folds the
     * returned {@link IndicesPrivileges} into {@code builder} as implicit grants.
     *
     * <p>On this runtime path the provided {@link ResolvedApplicationPrivilege}s are the union across all of the user's
     * role descriptors, which are being combined into one effective role. This is the whole-role counterpart to the
     * per-descriptor invocation performed by {@link #addImplicitPrivilegesToRoles}. Each grant carries the already-built
     * action automaton, so providers can test the actions a role is authorized for without reconstructing a matcher. If
     * {@code dlsFlsEnabled} is {@code false}, any returned privilege that uses DLS or FLS is suppressed.
     */
    private static void addImplicitPrivileges(
        Collection<ResolvedApplicationPrivilege> resolvedApplicationPrivileges,
        FieldPermissionsCache fieldPermissionsCache,
        List<ImplicitPrivilegesProvider> implicitPrivilegesProviders,
        Role.Builder builder,
        boolean dlsFlsEnabled
    ) {
        if (implicitPrivilegesProviders.isEmpty()) {
            return;
        }
        final Map<Set<String>, MergeableIndicesPrivilege> indicesPrivilegesMap = new HashMap<>();
        final Map<Set<String>, MergeableIndicesPrivilege> restrictedIndicesPrivilegesMap = new HashMap<>();
        for (ImplicitPrivilegesProvider provider : implicitPrivilegesProviders) {
            final Collection<IndicesPrivileges> implicit = provider.getImplicitIndicesPrivileges(resolvedApplicationPrivileges);
            final IndicesPrivileges[] kept = implicit.stream()
                .filter(ip -> dlsFlsEnabled || !ip.isUsingDocumentOrFieldLevelSecurity())
                .toArray(IndicesPrivileges[]::new);
            final int suppressed = implicit.size() - kept.length;
            if (suppressed > 0) {
                logger.debug(
                    "Suppressed [{}] implicit privilege(s) from provider [{}] because DLS/FLS is disabled",
                    suppressed,
                    provider.getClass().getName()
                );
            }
            MergeableIndicesPrivilege.collatePrivilegesByIndices(kept, true, restrictedIndicesPrivilegesMap);
            MergeableIndicesPrivilege.collatePrivilegesByIndices(kept, false, indicesPrivilegesMap);
        }
        addIndicesPrivilegesToBuilder(builder, fieldPermissionsCache, indicesPrivilegesMap, restrictedIndicesPrivilegesMap, true);
    }

    /**
     * Resolves a single role descriptor's declared application privileges into {@link ResolvedApplicationPrivilege}s,
     * pairing each resolved {@link ApplicationPrivilege} with the resources of the block it came from. This exists for the
     * role-decoration path, which needs the resolved privileges purely to feed the implicit-privilege providers;
     * {@link #buildRoleFromDescriptors} instead resolves them inline while building the role.
     */
    static List<ResolvedApplicationPrivilege> resolveApplicationPrivileges(
        RoleDescriptor roleDescriptor,
        Collection<ApplicationPrivilegeDescriptor> storedApplicationPrivileges
    ) {
        if (roleDescriptor.getApplicationPrivileges().length == 0) {
            return List.of();
        }
        final List<ResolvedApplicationPrivilege> resolved = new ArrayList<>();
        for (RoleDescriptor.ApplicationResourcePrivileges arp : roleDescriptor.getApplicationPrivileges()) {
            final Set<String> resources = newHashSet(arp.getResources());
            ApplicationPrivilege.get(arp.getApplication(), newHashSet(arp.getPrivileges()), storedApplicationPrivileges)
                .forEach(priv -> resolved.add(new ResolvedApplicationPrivilege(priv, resources)));
        }
        return resolved;
    }

    /**
     * Decorates each of the given role descriptors with the implicit index privileges its own application privileges
     * would yield, returning a descriptor per input role. This backs the {@code include_implicit} option of the get-role
     * API, whose response lists each role separately, so implicit privileges must be attributable to an individual role.
     * <p>
     * Accordingly, {@link ImplicitPrivilegesProvider}s are invoked <em>per role descriptor</em> here — each sees only that
     * descriptor's resolved application privileges. This differs from runtime role building (see
     * {@link #buildRoleFromDescriptors}), where a provider is invoked once with the union of application privileges across
     * all of the user's roles. For a provider whose grants depend on combining application privileges from different
     * roles, the implicit privileges reported for a role in isolation may therefore be a subset of what the user is
     * granted at runtime. This divergence is intentional and part of the get-role API contract; see
     * {@link ImplicitPrivilegesProvider}.
     */
    public void addImplicitPrivilegesToRoles(
        Collection<RoleDescriptor> roleDescriptors,
        ActionListener<Collection<RoleDescriptor>> listener
    ) {
        if (implicitPrivilegesProviders.isEmpty()) {
            listener.onResponse(roleDescriptors);
            return;
        }
        Set<String> applicationNames = roleDescriptors.stream()
            .flatMap(rd -> Stream.of(rd.getApplicationPrivileges()))
            .map(RoleDescriptor.ApplicationResourcePrivileges::getApplication)
            .collect(Collectors.toSet());
        Set<String> privilegeNames = roleDescriptors.stream()
            .flatMap(rd -> Stream.of(rd.getApplicationPrivileges()))
            .flatMap(arp -> Stream.of(arp.getPrivileges()))
            .collect(Collectors.toSet());
        if (applicationNames.isEmpty() || privilegeNames.isEmpty()) {
            // No application privileges to resolve means providers can grant nothing, so return the roles undecorated.
            listener.onResponse(roleDescriptors);
            return;
        }
        privilegeStore.getPrivileges(
            applicationNames,
            privilegeNames,
            false,
            ActionListener.wrap(
                appPrivileges -> listener.onResponse(decorateWithImplicitPrivileges(roleDescriptors, appPrivileges)),
                listener::onFailure
            )
        );
    }

    private Collection<RoleDescriptor> decorateWithImplicitPrivileges(
        Collection<RoleDescriptor> roleDescriptors,
        Collection<ApplicationPrivilegeDescriptor> appPrivileges
    ) {
        List<RoleDescriptor> result = new ArrayList<>();
        for (RoleDescriptor rd : roleDescriptors) {
            List<ResolvedApplicationPrivilege> resolvedAppPrivs = resolveApplicationPrivileges(rd, appPrivileges);
            List<IndicesPrivileges> implicitPrivileges = implicitPrivilegesProviders.stream()
                .flatMap(p -> p.getImplicitIndicesPrivileges(resolvedAppPrivs).stream())
                .<IndicesPrivileges>map(IndicesPrivileges.ImplicitlyGranted::new)
                // always include implicit permissions that do not rely on DLS/FLS; omit ones that do if DLS/FLS is disabled
                .filter(ip -> dlsFlsEnabled || !ip.isUsingDocumentOrFieldLevelSecurity())
                .toList();
            if (implicitPrivileges.isEmpty()) {
                result.add(rd);
                continue;
            }
            IndicesPrivileges[] ips = Stream.concat(Stream.of(rd.getIndicesPrivileges()), implicitPrivileges.stream())
                .toArray(IndicesPrivileges[]::new);
            result.add(
                new RoleDescriptor(
                    rd.getName(),
                    rd.getClusterPrivileges(),
                    ips,
                    rd.getApplicationPrivileges(),
                    rd.getConditionalClusterPrivileges(),
                    rd.getRunAs(),
                    rd.getMetadata(),
                    rd.getTransientMetadata(),
                    rd.getRemoteIndicesPrivileges(),
                    rd.getRemoteClusterPermissions(),
                    rd.getRestriction(),
                    rd.getDescription()
                )
            );
        }
        return result;
    }

    public void invalidateProject() {
        invalidateProject(projectResolver.getProjectId());
    }

    public void invalidateProject(ProjectId projectId) {
        if (projectResolver.supportsMultipleProjects()) {
            invalidateCachesThenBumpCounter(
                () -> roleCache.removeIf(key -> key.projectId().equals(projectId)),
                () -> negativeLookupCache.removeIf(key -> key.projectId().equals(projectId)),
                () -> numInvalidation.compute(projectId, (p, num) -> num == null ? 1 : num + 1)
            );
        } else {
            invalidateAll();
        }
    }

    final void removeProject(ProjectId projectId) {
        invalidateCachesThenBumpCounter(
            () -> roleCache.removeIf(key -> key.projectId().equals(projectId)),
            () -> negativeLookupCache.removeIf(key -> key.projectId().equals(projectId)),
            () -> {
                numInvalidation.remove(projectId);
                // Prevent old lookups from treating the removed project counter as unchanged.
                numGlobalInvalidation.incrementAndGet();
            }
        );
    }

    public void invalidateAll() {
        invalidateCachesThenBumpCounter(
            roleCache::invalidateAll,
            negativeLookupCache::invalidateAll,
            numGlobalInvalidation::incrementAndGet
        );
        dlsBitsetCache.clear("role store invalidation");
    }

    public void invalidate(String role) {
        final ProjectId projectId = Objects.requireNonNull(projectResolver.getProjectId());
        invalidateCachesThenBumpCounter(
            () -> roleCache.removeIf(key -> projectId.equals(key.projectId()) && key.value().getNames().contains(role)),
            () -> negativeLookupCache.invalidate(new ProjectScoped<>(projectId, role)),
            () -> numInvalidation.compute(projectId, (p, num) -> num == null ? 1 : num + 1)
        );
    }

    public void invalidateClusterScopedRoles(Set<String> roles) {
        invalidateCachesThenBumpCounter(
            () -> roleCache.removeIf(key -> Sets.haveEmptyIntersection(key.value().getNames(), roles) == false),
            () -> negativeLookupCache.removeIf(key -> roles.contains(key.value())),
            numGlobalInvalidation::incrementAndGet
        );
    }

    /**
     * Clears the matching entries from the role cache and the negative-lookup cache and then bumps the relevant invalidation
     * counter, holding {@link #cacheInvalidationLock} (the exclusive/write side of the shared cache lock) for the entire
     * operation and bumping the counter <em>last</em>.
     * <p>
     * Register pending listeners and guard negative-cache writes under {@link #cacheUpdateLock} to serialize with invalidation.
     * <p>
     * Without this, a resolution could observe a half-applied invalidation - for example the role cache cleared but the negative
     * cache not yet cleared - read a stale negative-cache entry, and re-cache an empty role that survives indefinitely, because
     * the subsequent negative-cache clear never re-clears the role cache.
     *
     * @param clearRoleCache          clears the relevant entries from the role cache
     * @param clearNegativeCache      clears the relevant entries from the negative-lookup cache
     * @param bumpInvalidationCounter updates the relevant invalidation counter; must run last so that observing the new counter
     *                                value implies observing both cache clears
     */
    private void invalidateCachesThenBumpCounter(Runnable clearRoleCache, Runnable clearNegativeCache, Runnable bumpInvalidationCounter) {
        try (ReleasableLock ignored = cacheInvalidationLock.acquire()) {
            clearRoleCache.run();
            clearNegativeCache.run();
            bumpInvalidationCounter.run();
        }
    }

    // for testing
    Iterable<ProjectScoped<RoleKey>> cachedRoles() {
        return this.roleCache.keys();
    }

    public Map<String, Object> usageStatsWithJustDls() {
        final Map<String, Object> usageStats = Maps.newLinkedHashMapWithExpectedSize(1);
        usageStats.put("dls", Map.of("bit_set_cache", dlsBitsetCache.usageStats()));
        return usageStats; // return LinkedHashMap for deterministic order in transport
    }

    public void usageStats(ActionListener<Map<String, Object>> listener) {
        final Map<String, Object> usage = new HashMap<>();
        usage.put("dls", Map.of("bit_set_cache", dlsBitsetCache.usageStats()));
        roleProviders.usageStats(listener.map(roleUsage -> {
            usage.putAll(roleUsage);
            return usage;
        }));
    }

    public void onSecurityIndexStateChange(
        ProjectId projectId,
        SecurityIndexManager.IndexState previousState,
        SecurityIndexManager.IndexState currentState
    ) {
        if (isMoveFromRedToNonRed(previousState, currentState)
            || isIndexDeleted(previousState, currentState)
            || Objects.equals(previousState.indexUUID, currentState.indexUUID) == false
            || previousState.isIndexUpToDate != currentState.isIndexUpToDate) {
            invalidateProject(projectId);
        }
    }

    // pkg - private for testing
    boolean isValueInNegativeLookupCache(String key, ProjectId projectId) {
        return negativeLookupCache.get(new ProjectScoped<>(projectId, key)) != null;
    }

    private static void groupIndexPrivilegesByCluster(
        final RemoteIndicesPrivileges[] remoteIndicesPrivileges,
        final Map<Set<String>, Set<IndicesPrivileges>> remoteIndexPrivilegesByCluster
    ) {
        assert remoteIndicesPrivileges != null;
        // if a remote index privilege is an explicit denial, then we treat it as non-existent to stay consistent with local index
        // privileges
        final boolean isExplicitDenial = remoteIndicesPrivileges.length == 1
            && "none".equalsIgnoreCase(remoteIndicesPrivileges[0].indicesPrivileges().getPrivileges()[0]);
        if (isExplicitDenial) {
            return;
        }
        for (final RemoteIndicesPrivileges remoteIndicesPrivilege : remoteIndicesPrivileges) {
            final IndicesPrivileges indicesPrivilege = remoteIndicesPrivilege.indicesPrivileges();
            final Set<String> clusterAliasKey = newHashSet(remoteIndicesPrivilege.remoteClusters());
            remoteIndexPrivilegesByCluster.computeIfAbsent(clusterAliasKey, k -> new HashSet<>()).add(indicesPrivilege);
        }
    }

    /**
     * A mutable class that can be used to represent the combination of one or more {@link IndicesPrivileges}
     */
    private static class MergeableIndicesPrivilege {
        private final Set<String> indices;
        private final Set<String> privileges;
        private FieldPermissionsDefinition fieldPermissionsDefinition;
        private Set<BytesReference> query = null;

        MergeableIndicesPrivilege(
            String[] indices,
            String[] privileges,
            @Nullable String[] grantedFields,
            @Nullable String[] deniedFields,
            @Nullable BytesReference query
        ) {
            this.indices = newHashSet(Objects.requireNonNull(indices));
            this.privileges = newHashSet(Objects.requireNonNull(privileges));
            this.fieldPermissionsDefinition = new FieldPermissionsDefinition(grantedFields, deniedFields);
            if (query != null) {
                this.query = newHashSet(query);
            }
        }

        void merge(MergeableIndicesPrivilege other) {
            assert indices.equals(other.indices) : "index names must be equivalent in order to merge";
            Set<FieldGrantExcludeGroup> groups = new HashSet<>();
            groups.addAll(this.fieldPermissionsDefinition.getFieldGrantExcludeGroups());
            groups.addAll(other.fieldPermissionsDefinition.getFieldGrantExcludeGroups());
            this.fieldPermissionsDefinition = new FieldPermissionsDefinition(groups);
            this.privileges.addAll(other.privileges);

            if (this.query == null || other.query == null) {
                this.query = null;
            } else {
                this.query.addAll(other.query);
            }
        }

        private static void collatePrivilegesByIndices(
            final IndicesPrivileges[] indicesPrivileges,
            final boolean allowsRestrictedIndices,
            final Map<Set<String>, MergeableIndicesPrivilege> indicesPrivilegesMap
        ) {
            // if an index privilege is an explicit denial, then we treat it as non-existent since we skipped these in the past when
            // merging
            final boolean isExplicitDenial = indicesPrivileges.length == 1
                && "none".equalsIgnoreCase(indicesPrivileges[0].getPrivileges()[0]);
            if (isExplicitDenial) {
                return;
            }
            for (final IndicesPrivileges indicesPrivilege : indicesPrivileges) {
                if (indicesPrivilege.allowRestrictedIndices() != allowsRestrictedIndices) {
                    continue;
                }
                final Set<String> key = newHashSet(indicesPrivilege.getIndices());
                indicesPrivilegesMap.compute(key, (k, value) -> {
                    if (value == null) {
                        return new MergeableIndicesPrivilege(
                            indicesPrivilege.getIndices(),
                            indicesPrivilege.getPrivileges(),
                            indicesPrivilege.getGrantedFields(),
                            indicesPrivilege.getDeniedFields(),
                            indicesPrivilege.getQuery()
                        );
                    } else {
                        value.merge(
                            new MergeableIndicesPrivilege(
                                indicesPrivilege.getIndices(),
                                indicesPrivilege.getPrivileges(),
                                indicesPrivilege.getGrantedFields(),
                                indicesPrivilege.getDeniedFields(),
                                indicesPrivilege.getQuery()
                            )
                        );
                        return value;
                    }
                });
            }
        }
    }

    public static List<Setting<?>> getSettings() {
        return Arrays.asList(CACHE_SIZE_SETTING, NEGATIVE_LOOKUP_CACHE_SIZE_SETTING);
    }

    /**
     * A wrapper class to apply a project-id to another object.
     */
    protected record ProjectScoped<T>(ProjectId projectId, T value) {

        protected ProjectScoped {
            Objects.requireNonNull(projectId);
        }

        @Override
        public String toString() {
            return getClass().getSimpleName() + '<' + projectId + ">{" + value + "}";
        }
    }

    // Guards negative-cache writes against invalidation during role resolution.
    private record InvalidationCounters(long projectInvalidation, long globalInvalidation) {}
}
