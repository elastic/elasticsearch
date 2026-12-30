/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.core.security.action.service;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.test.AbstractWireSerializingTestCase;
import org.elasticsearch.test.TransportVersionUtils;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentFactory;
import org.elasticsearch.xpack.core.security.authz.RoleDescriptor;

import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasKey;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;

public class ServiceAccountInfoTests extends AbstractWireSerializingTestCase<ServiceAccountInfo> {

    @Override
    protected Writeable.Reader<ServiceAccountInfo> instanceReader() {
        return ServiceAccountInfo::readFrom;
    }

    @Override
    protected ServiceAccountInfo createTestInstance() {
        return randomBoolean() ? randomBuiltIn() : randomUserManaged();
    }

    @Override
    protected ServiceAccountInfo mutateInstance(ServiceAccountInfo instance) {
        return switch (instance) {
            // Mutating within a kind as well as across kinds, so that the fields only one kind carries take part.
            case ServiceAccountInfo.BuiltIn builtIn -> randomFrom(
                new ServiceAccountInfo.BuiltIn(randomValueOtherThan(builtIn.principal(), this::randomPrincipal), builtIn.roleDescriptor()),
                new ServiceAccountInfo.BuiltIn(builtIn.principal(), roleDescriptorWithCluster(builtIn.principal(), "manage_security")),
                randomUserManaged()
            );
            case ServiceAccountInfo.UserManaged userManaged -> randomFrom(
                withPrincipal(userManaged, randomValueOtherThan(userManaged.principal(), this::randomPrincipal)),
                withRoles(
                    userManaged,
                    randomValueOtherThan(userManaged.roles(), () -> randomList(0, 3, () -> randomAlphaOfLengthBetween(3, 8)))
                ),
                withEnabled(userManaged, userManaged.enabled() == false),
                withDescription(userManaged, randomValueOtherThan(userManaged.description(), ServiceAccountInfoTests::randomDescription)),
                withFullName(userManaged, randomValueOtherThan(userManaged.fullName(), ServiceAccountInfoTests::randomFullName)),
                withInitials(userManaged, randomValueOtherThan(userManaged.initials(), ServiceAccountInfoTests::randomInitials)),
                withColor(userManaged, randomValueOtherThan(userManaged.color(), ServiceAccountInfoTests::randomColor)),
                withCreatedBy(userManaged, randomValueOtherThan(userManaged.createdBy(), ServiceAccountInfoTests::randomOptionalAuthor)),
                withCreatedAt(userManaged, randomValueOtherThan(userManaged.createdAt(), ServiceAccountInfoTests::randomOptionalInstant)),
                withUpdatedBy(userManaged, randomValueOtherThan(userManaged.updatedBy(), ServiceAccountInfoTests::randomOptionalAuthor)),
                withUpdatedAt(userManaged, randomValueOtherThan(userManaged.updatedAt(), ServiceAccountInfoTests::randomOptionalInstant)),
                withCreatedByProfileUid(
                    userManaged,
                    randomValueOtherThan(userManaged.createdByProfileUid(), ServiceAccountInfoTests::randomOptionalProfileUid)
                ),
                withUpdatedByProfileUid(
                    userManaged,
                    randomValueOtherThan(userManaged.updatedByProfileUid(), ServiceAccountInfoTests::randomOptionalProfileUid)
                ),
                randomBuiltIn()
            );
        };
    }

    private static ServiceAccountInfo.UserManaged withPrincipal(ServiceAccountInfo.UserManaged info, String principal) {
        return new ServiceAccountInfo.UserManaged(
            principal,
            info.roles(),
            info.enabled(),
            info.description(),
            info.fullName(),
            info.initials(),
            info.color(),
            info.createdBy(),
            info.createdAt(),
            info.updatedBy(),
            info.updatedAt(),
            info.createdByProfileUid(),
            info.updatedByProfileUid()
        );
    }

    private static ServiceAccountInfo.UserManaged withRoles(ServiceAccountInfo.UserManaged info, List<String> roles) {
        return new ServiceAccountInfo.UserManaged(
            info.principal(),
            roles,
            info.enabled(),
            info.description(),
            info.fullName(),
            info.initials(),
            info.color(),
            info.createdBy(),
            info.createdAt(),
            info.updatedBy(),
            info.updatedAt(),
            info.createdByProfileUid(),
            info.updatedByProfileUid()
        );
    }

    private static ServiceAccountInfo.UserManaged withEnabled(ServiceAccountInfo.UserManaged info, boolean enabled) {
        return new ServiceAccountInfo.UserManaged(
            info.principal(),
            info.roles(),
            enabled,
            info.description(),
            info.fullName(),
            info.initials(),
            info.color(),
            info.createdBy(),
            info.createdAt(),
            info.updatedBy(),
            info.updatedAt(),
            info.createdByProfileUid(),
            info.updatedByProfileUid()
        );
    }

    private static ServiceAccountInfo.UserManaged withDescription(ServiceAccountInfo.UserManaged info, String description) {
        return new ServiceAccountInfo.UserManaged(
            info.principal(),
            info.roles(),
            info.enabled(),
            description,
            info.fullName(),
            info.initials(),
            info.color(),
            info.createdBy(),
            info.createdAt(),
            info.updatedBy(),
            info.updatedAt(),
            info.createdByProfileUid(),
            info.updatedByProfileUid()
        );
    }

    private static ServiceAccountInfo.UserManaged withFullName(ServiceAccountInfo.UserManaged info, String fullName) {
        return new ServiceAccountInfo.UserManaged(
            info.principal(),
            info.roles(),
            info.enabled(),
            info.description(),
            fullName,
            info.initials(),
            info.color(),
            info.createdBy(),
            info.createdAt(),
            info.updatedBy(),
            info.updatedAt(),
            info.createdByProfileUid(),
            info.updatedByProfileUid()
        );
    }

    private static ServiceAccountInfo.UserManaged withInitials(ServiceAccountInfo.UserManaged info, String initials) {
        return new ServiceAccountInfo.UserManaged(
            info.principal(),
            info.roles(),
            info.enabled(),
            info.description(),
            info.fullName(),
            initials,
            info.color(),
            info.createdBy(),
            info.createdAt(),
            info.updatedBy(),
            info.updatedAt(),
            info.createdByProfileUid(),
            info.updatedByProfileUid()
        );
    }

    private static ServiceAccountInfo.UserManaged withColor(ServiceAccountInfo.UserManaged info, String color) {
        return new ServiceAccountInfo.UserManaged(
            info.principal(),
            info.roles(),
            info.enabled(),
            info.description(),
            info.fullName(),
            info.initials(),
            color,
            info.createdBy(),
            info.createdAt(),
            info.updatedBy(),
            info.updatedAt(),
            info.createdByProfileUid(),
            info.updatedByProfileUid()
        );
    }

    private static ServiceAccountInfo.UserManaged withCreatedBy(ServiceAccountInfo.UserManaged info, ServiceAccountAuthor createdBy) {
        return new ServiceAccountInfo.UserManaged(
            info.principal(),
            info.roles(),
            info.enabled(),
            info.description(),
            info.fullName(),
            info.initials(),
            info.color(),
            createdBy,
            info.createdAt(),
            info.updatedBy(),
            info.updatedAt(),
            info.createdByProfileUid(),
            info.updatedByProfileUid()
        );
    }

    private static ServiceAccountInfo.UserManaged withCreatedAt(ServiceAccountInfo.UserManaged info, Instant createdAt) {
        return new ServiceAccountInfo.UserManaged(
            info.principal(),
            info.roles(),
            info.enabled(),
            info.description(),
            info.fullName(),
            info.initials(),
            info.color(),
            info.createdBy(),
            createdAt,
            info.updatedBy(),
            info.updatedAt(),
            info.createdByProfileUid(),
            info.updatedByProfileUid()
        );
    }

    private static ServiceAccountInfo.UserManaged withUpdatedBy(ServiceAccountInfo.UserManaged info, ServiceAccountAuthor updatedBy) {
        return new ServiceAccountInfo.UserManaged(
            info.principal(),
            info.roles(),
            info.enabled(),
            info.description(),
            info.fullName(),
            info.initials(),
            info.color(),
            info.createdBy(),
            info.createdAt(),
            updatedBy,
            info.updatedAt(),
            info.createdByProfileUid(),
            info.updatedByProfileUid()
        );
    }

    private static ServiceAccountInfo.UserManaged withCreatedByProfileUid(ServiceAccountInfo.UserManaged info, String createdByProfileUid) {
        return new ServiceAccountInfo.UserManaged(
            info.principal(),
            info.roles(),
            info.enabled(),
            info.description(),
            info.fullName(),
            info.initials(),
            info.color(),
            info.createdBy(),
            info.createdAt(),
            info.updatedBy(),
            info.updatedAt(),
            createdByProfileUid,
            info.updatedByProfileUid()
        );
    }

    private static ServiceAccountInfo.UserManaged withUpdatedByProfileUid(ServiceAccountInfo.UserManaged info, String updatedByProfileUid) {
        return new ServiceAccountInfo.UserManaged(
            info.principal(),
            info.roles(),
            info.enabled(),
            info.description(),
            info.fullName(),
            info.initials(),
            info.color(),
            info.createdBy(),
            info.createdAt(),
            info.updatedBy(),
            info.updatedAt(),
            info.createdByProfileUid(),
            updatedByProfileUid
        );
    }

    private static ServiceAccountInfo.UserManaged withUpdatedAt(ServiceAccountInfo.UserManaged info, Instant updatedAt) {
        return new ServiceAccountInfo.UserManaged(
            info.principal(),
            info.roles(),
            info.enabled(),
            info.description(),
            info.fullName(),
            info.initials(),
            info.color(),
            info.createdBy(),
            info.createdAt(),
            info.updatedBy(),
            updatedAt,
            info.createdByProfileUid(),
            info.updatedByProfileUid()
        );
    }

    public void testTypeNamesTheKind() {
        assertThat(randomBuiltIn().type(), equalTo(ServiceAccountType.BUILT_IN));
        assertThat(randomUserManaged().type(), equalTo(ServiceAccountType.USER_MANAGED));
    }

    public void testRolesAreCopiedOnConstruction() {
        final List<String> roles = new ArrayList<>(List.of("role-a"));
        final ServiceAccountInfo.UserManaged info = new ServiceAccountInfo.UserManaged("my-team/worker", roles, true, null);
        roles.add("role-b");
        assertThat(info.roles(), equalTo(List.of("role-a")));
    }

    public void testBuiltInAccountsStillSerializeToNodesWithoutUserManagedAccounts() throws IOException {
        final ServiceAccountInfo.BuiltIn builtIn = randomBuiltIn();
        assertThat(copyInstance(builtIn, beforeUserManagedAccountInfo()), equalTo(builtIn));
    }

    public void testUserManagedAccountsRefuseToSerializeToNodesWithoutThem() {
        final ServiceAccountInfo.UserManaged userManaged = randomUserManaged();
        final IllegalStateException e = expectThrows(
            IllegalStateException.class,
            () -> copyInstance(userManaged, beforeUserManagedAccountInfo())
        );
        assertThat(
            e.getMessage(),
            equalTo(
                "cannot send information about the user-managed service account ["
                    + userManaged.principal()
                    + "] to a node that does not support user-managed service accounts"
            )
        );
    }

    /**
     * A node that knows user-managed accounts but not their descriptions is sent the account without one, rather than
     * being refused the account altogether: the description carries no meaning, so the account is still whole.
     */
    public void testTheDescriptionIsDroppedForNodesThatDoNotKnowIt() throws IOException {
        final ServiceAccountInfo.UserManaged userManaged = new ServiceAccountInfo.UserManaged(
            randomPrincipal(),
            randomList(0, 3, () -> randomAlphaOfLengthBetween(3, 8)),
            randomBoolean(),
            randomAlphaOfLengthBetween(1, 20)
        );
        // The version just before the description was added still knows user-managed accounts.
        final TransportVersion beforeDescription = TransportVersionUtils.getPreviousVersion(
            ServiceAccountInfo.USER_MANAGED_SERVICE_ACCOUNT_DESCRIPTION
        );
        assertTrue(beforeDescription.supports(ServiceAccountInfo.USER_MANAGED_SERVICE_ACCOUNT_INFO));
        final ServiceAccountInfo copy = copyInstance(userManaged, beforeDescription);
        assertThat(
            copy,
            equalTo(new ServiceAccountInfo.UserManaged(userManaged.principal(), userManaged.roles(), userManaged.enabled(), null))
        );
        assertThat(((ServiceAccountInfo.UserManaged) copy).description(), nullValue());
    }

    /**
     * As with the description, a node that does not know the attribution is sent the account without it.
     */
    public void testTheAttributionIsDroppedForNodesThatDoNotKnowIt() throws IOException {
        final ServiceAccountInfo.UserManaged userManaged = new ServiceAccountInfo.UserManaged(
            randomPrincipal(),
            randomList(0, 3, () -> randomAlphaOfLengthBetween(3, 8)),
            randomBoolean(),
            randomDescription(),
            null,
            null,
            null,
            ServiceAccountAuthorTests.randomAuthor(),
            randomInstant(),
            ServiceAccountAuthorTests.randomAuthor(),
            randomInstant(),
            randomOptionalProfileUid(),
            randomOptionalProfileUid()
        );
        final TransportVersion beforeAttribution = TransportVersionUtils.getPreviousVersion(
            ServiceAccountInfo.USER_MANAGED_SERVICE_ACCOUNT_ATTRIBUTION
        );
        assertTrue(beforeAttribution.supports(ServiceAccountInfo.USER_MANAGED_SERVICE_ACCOUNT_DESCRIPTION));
        final ServiceAccountInfo copy = copyInstance(userManaged, beforeAttribution);
        assertThat(
            copy,
            equalTo(
                new ServiceAccountInfo.UserManaged(
                    userManaged.principal(),
                    userManaged.roles(),
                    userManaged.enabled(),
                    userManaged.description()
                )
            )
        );
    }

    /**
     * As with the description and attribution, a node that does not know the full name and initials is sent the
     * account without them, and keeps everything that came before them.
     */
    public void testTheFullNameAndInitialsAreDroppedForNodesThatDoNotKnowThem() throws IOException {
        final ServiceAccountAuthor createdBy = new ServiceAccountAuthor("alice", "Alice", null, "native1", "native", null);
        final Instant createdAt = Instant.ofEpochMilli(1_700_000_000_000L);
        final ServiceAccountInfo.UserManaged userManaged = new ServiceAccountInfo.UserManaged(
            "soc/alert_zero",
            List.of("viewer"),
            true,
            "Triages alerts for the SOC",
            "AlertZero",
            "AZ",
            null,
            createdBy,
            createdAt,
            null,
            null,
            "u_alice",
            null
        );
        final TransportVersion beforeFullName = TransportVersionUtils.getPreviousVersion(
            ServiceAccountInfo.USER_MANAGED_SERVICE_ACCOUNT_FULL_NAME
        );
        assertTrue(beforeFullName.supports(ServiceAccountInfo.USER_MANAGED_SERVICE_ACCOUNT_ATTRIBUTION));
        assertThat(
            copyInstance(userManaged, beforeFullName),
            equalTo(
                new ServiceAccountInfo.UserManaged(
                    "soc/alert_zero",
                    List.of("viewer"),
                    true,
                    "Triages alerts for the SOC",
                    null,
                    null,
                    null,
                    createdBy,
                    createdAt,
                    null,
                    null,
                    "u_alice",
                    null
                )
            )
        );
    }

    public void testTheFullNameAndInitialsAreKeptForNodesThatKnowThem() throws IOException {
        final ServiceAccountInfo.UserManaged userManaged = new ServiceAccountInfo.UserManaged(
            "soc/alert_zero",
            List.of("viewer"),
            true,
            null,
            "AlertZero",
            "AZ",
            null,
            null,
            null,
            null,
            null
        );
        assertThat(copyInstance(userManaged, ServiceAccountInfo.USER_MANAGED_SERVICE_ACCOUNT_FULL_NAME), equalTo(userManaged));
    }

    /**
     * As with the full name and initials, a node that does not know the color is sent the account without it, and
     * keeps everything that came before it.
     */
    public void testTheColorIsDroppedForNodesThatDoNotKnowIt() throws IOException {
        final ServiceAccountAuthor createdBy = new ServiceAccountAuthor("alice", "Alice", null, "native1", "native", null);
        final Instant createdAt = Instant.ofEpochMilli(1_700_000_000_000L);
        final ServiceAccountInfo.UserManaged userManaged = new ServiceAccountInfo.UserManaged(
            "soc/alert_zero",
            List.of("viewer"),
            true,
            "Triages alerts for the SOC",
            "AlertZero",
            "AZ",
            "#E7664C",
            createdBy,
            createdAt,
            null,
            null,
            "u_alice",
            null
        );
        final TransportVersion beforeColor = TransportVersionUtils.getPreviousVersion(
            ServiceAccountInfo.USER_MANAGED_SERVICE_ACCOUNT_COLOR
        );
        assertTrue(beforeColor.supports(ServiceAccountInfo.USER_MANAGED_SERVICE_ACCOUNT_FULL_NAME));
        assertThat(
            copyInstance(userManaged, beforeColor),
            equalTo(
                new ServiceAccountInfo.UserManaged(
                    "soc/alert_zero",
                    List.of("viewer"),
                    true,
                    "Triages alerts for the SOC",
                    "AlertZero",
                    "AZ",
                    null,
                    createdBy,
                    createdAt,
                    null,
                    null,
                    "u_alice",
                    null
                )
            )
        );
    }

    public void testTheColorIsKeptForNodesThatKnowIt() throws IOException {
        final ServiceAccountInfo.UserManaged userManaged = new ServiceAccountInfo.UserManaged(
            "soc/alert_zero",
            List.of("viewer"),
            true,
            null,
            null,
            null,
            "#E7664C",
            null,
            null,
            null,
            null
        );
        assertThat(copyInstance(userManaged, ServiceAccountInfo.USER_MANAGED_SERVICE_ACCOUNT_COLOR), equalTo(userManaged));
    }

    public void testTheFullNameInitialsAndColorAreRenderedAsGiven() throws IOException {
        final Map<String, Object> rendered = innerToMap(
            new ServiceAccountInfo.UserManaged(
                "soc/alert_zero",
                List.of("viewer"),
                true,
                "Triages alerts for the SOC",
                "AlertZero",
                "AZ",
                "#aBc",
                null,
                null,
                null,
                null
            )
        );
        assertThat(
            rendered,
            equalTo(
                Map.of(
                    "type",
                    "user_managed",
                    "roles",
                    List.of("viewer"),
                    "enabled",
                    true,
                    "description",
                    "Triages alerts for the SOC",
                    "full_name",
                    "AlertZero",
                    "initials",
                    "AZ",
                    "color",
                    "#aBc"
                )
            )
        );
    }

    public void testTheFullNameInitialsAndColorAreLeftOutWhenUnset() throws IOException {
        final Map<String, Object> rendered = innerToMap(new ServiceAccountInfo.UserManaged("soc/alert_zero", List.of(), true, null));
        assertThat(rendered, not(hasKey("full_name")));
        assertThat(rendered, not(hasKey("initials")));
        assertThat(rendered, not(hasKey("color")));
    }

    /**
     * The two authors are rendered as nested objects, the timestamps as epoch milliseconds, and whatever is
     * unknown is left out.
     */
    public void testAttributionIsRenderedAsNestedObjectsAndEpochMillis() throws IOException {
        final ServiceAccountAuthor createdBy = new ServiceAccountAuthor("alice", "Alice", null, "native1", "native", null);
        final Instant createdAt = Instant.ofEpochMilli(1_700_000_000_000L);
        final ServiceAccountInfo.UserManaged created = new ServiceAccountInfo.UserManaged(
            "apps/worker",
            List.of("role-a"),
            true,
            null,
            null,
            null,
            null,
            createdBy,
            createdAt,
            null,
            null
        );
        final Map<String, Object> createdMap = innerToMap(created);
        // The creator's full name and the updater's email below are stored with the account but not reported.
        assertThat(
            createdMap,
            equalTo(
                Map.of(
                    "type",
                    "user_managed",
                    "roles",
                    List.of("role-a"),
                    "enabled",
                    true,
                    "created_by",
                    Map.of("username", "alice", "realm", "native1", "realm_type", "native"),
                    "created_at",
                    1_700_000_000_000L
                )
            )
        );
        assertThat(createdMap, not(hasKey("updated_by")));
        assertThat(createdMap, not(hasKey("updated_at")));

        final ServiceAccountAuthor updatedBy = new ServiceAccountAuthor("bob", null, "bob@example.com", "ldap1", "ldap", null);
        final Map<String, Object> editedMap = innerToMap(
            new ServiceAccountInfo.UserManaged(
                "apps/worker",
                List.of("role-a"),
                true,
                null,
                null,
                null,
                null,
                createdBy,
                createdAt,
                updatedBy,
                Instant.ofEpochMilli(1_700_000_001_000L)
            )
        );
        assertThat(editedMap.get("updated_by"), equalTo(Map.of("username", "bob", "realm", "ldap1", "realm_type", "ldap")));
        assertThat(editedMap.get("updated_at"), equalTo(1_700_000_001_000L));
        assertThat(editedMap.get("created_by"), equalTo(createdMap.get("created_by")));

        final Map<String, Object> unattributed = innerToMap(new ServiceAccountInfo.UserManaged("apps/worker", List.of(), false, null));
        assertThat(unattributed, equalTo(Map.of("type", "user_managed", "roles", List.of(), "enabled", false)));
    }

    /**
     * Profile uids are attached beside whichever authors the account has, as flat siblings of the author objects, and
     * a uid for an author the account does not have is dropped. The rest of the account is kept as it was.
     */
    public void testProfileUidsAreReportedBesideTheAuthorsTheAccountHas() throws IOException {
        final ServiceAccountAuthor createdBy = new ServiceAccountAuthor("alice", null, null, "native1", "native", null);
        final ServiceAccountInfo.UserManaged created = new ServiceAccountInfo.UserManaged(
            "apps/worker",
            List.of(),
            true,
            "Ships alerts",
            "Alert Worker",
            "AW",
            "#E7664C",
            createdBy,
            Instant.ofEpochMilli(1_700_000_000_000L),
            null,
            null
        );
        assertThat(created.createdByProfileUid(), nullValue());
        assertThat(innerToMap(created), not(hasKey("created_by_profile_uid")));

        final ServiceAccountInfo.UserManaged resolved = created.withProfileUids("u_alice", "u_nobody");
        assertThat(resolved.createdByProfileUid(), equalTo("u_alice"));
        assertThat(resolved.updatedByProfileUid(), nullValue());
        assertThat(resolved.description(), equalTo("Ships alerts"));
        assertThat(resolved.fullName(), equalTo("Alert Worker"));
        assertThat(resolved.initials(), equalTo("AW"));
        assertThat(resolved.color(), equalTo("#E7664C"));
        final Map<String, Object> rendered = innerToMap(resolved);
        assertThat(rendered.get("color"), equalTo("#E7664C"));
        assertThat(rendered.get("created_by_profile_uid"), equalTo("u_alice"));
        assertThat(rendered.get("created_by"), equalTo(Map.of("username", "alice", "realm", "native1", "realm_type", "native")));
        assertThat(rendered, not(hasKey("updated_by_profile_uid")));
        assertThat(innerToMap(created.withProfileUids(null, null)), equalTo(innerToMap(created)));

        final ServiceAccountInfo.UserManaged unattributed = new ServiceAccountInfo.UserManaged("apps/worker", List.of(), true, null);
        assertThat(unattributed.withProfileUids("u_alice", "u_bob"), equalTo(unattributed));
    }

    private static Map<String, Object> innerToMap(ServiceAccountInfo info) throws IOException {
        final XContentBuilder builder = XContentFactory.jsonBuilder().startObject();
        info.innerToXContent(builder, ToXContent.EMPTY_PARAMS);
        builder.endObject();
        return XContentHelper.convertToMap(BytesReference.bytes(builder), false, builder.contentType()).v2();
    }

    private static TransportVersion beforeUserManagedAccountInfo() {
        return TransportVersionUtils.getPreviousVersion(ServiceAccountInfo.USER_MANAGED_SERVICE_ACCOUNT_INFO);
    }

    private ServiceAccountInfo.BuiltIn randomBuiltIn() {
        final String principal = randomPrincipal();
        return new ServiceAccountInfo.BuiltIn(principal, roleDescriptorWithCluster(principal, "monitor"));
    }

    private ServiceAccountInfo.UserManaged randomUserManaged() {
        return new ServiceAccountInfo.UserManaged(
            randomPrincipal(),
            randomList(0, 3, () -> randomAlphaOfLengthBetween(3, 8)),
            randomBoolean(),
            randomDescription(),
            randomFullName(),
            randomInitials(),
            randomColor(),
            randomOptionalAuthor(),
            randomOptionalInstant(),
            randomOptionalAuthor(),
            randomOptionalInstant(),
            randomOptionalProfileUid(),
            randomOptionalProfileUid()
        );
    }

    private static String randomOptionalProfileUid() {
        return randomBoolean() ? null : "u_" + randomAlphaOfLengthBetween(5, 10);
    }

    private static String randomDescription() {
        return randomBoolean() ? null : randomAlphaOfLengthBetween(1, 20);
    }

    private static String randomFullName() {
        return randomBoolean() ? null : randomAlphaOfLengthBetween(1, 20);
    }

    private static String randomInitials() {
        return randomBoolean() ? null : randomAlphaOfLengthBetween(1, 2);
    }

    private static String randomColor() {
        return randomBoolean() ? null : randomFrom("#ABC", "#abc", "#E7664C", "#54b399", "#6092C0");
    }

    private static ServiceAccountAuthor randomOptionalAuthor() {
        return randomBoolean() ? null : ServiceAccountAuthorTests.randomAuthor();
    }

    private static Instant randomOptionalInstant() {
        return randomBoolean() ? null : randomInstant();
    }

    private static Instant randomInstant() {
        return Instant.ofEpochMilli(randomLongBetween(0, 4_000_000_000_000L));
    }

    private String randomPrincipal() {
        return randomAlphaOfLengthBetween(3, 8) + "/" + randomAlphaOfLengthBetween(3, 8);
    }

    private static RoleDescriptor roleDescriptorWithCluster(String name, String clusterPrivilege) {
        return new RoleDescriptor(name, new String[] { clusterPrivilege }, null, null);
    }
}
