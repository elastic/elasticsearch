---
id: kibana-implicit-privileges
description: Reviews Kibana ImplicitPrivilegesProvider implementations, which turn Kibana application privileges into Elasticsearch index privileges, for widened data access, broken DLS/FLS scoping, placement, and test coverage
apply_to:
  - "x-pack/plugin/kibana/**"
  - "**/*ImplicitPrivilegesProvider.java"
can_block: false
---

Review changed implementations of `ImplicitPrivilegesProvider` and their tests. A provider turns Kibana application privileges into real index privileges at role-build time. A wrong action match, a missing DLS filter, or a wide index pattern is a data-exposure bug that no Kibana-side check catches.

## Scope and severity

- Review provider implementations, their registration, and their tests. When the only matched files are the SPI interface (`ImplicitPrivilegesProvider.java`) or other platform code such as `CompositeRolesStore`, finish without findings from this guidance.
- Report only what the diff introduces. Use Libra's severity rubric:
  - P1: any change that lets a user read documents, fields, or indices that their Kibana privileges do not cover (a missing or voided DLS/FLS filter, a missing application check, an over-broad action or index pattern, a scope leak across spaces or another dimension), and a provider that can throw during role building. P0 only when every authenticated Kibana user gets unfiltered access in a default deployment.
  - P2: a grant that fails closed where the feature needs access (documents meant to be visible are hidden), or a provider that is never registered.
  - P3: missing tests for a scoping branch the diff adds, and redundant work on the role-build path.
- Kibana source is not readable during this review. For every action string, index name, and document field the provider depends on, check that a code comment names the Kibana source file it mirrors (this comment is the drift guard between the two repositories) and that unit tests pin the value. A value that only the PR description asserts deserves a question, not a confirmed finding.

## Placement and registration

- A provider class outside `x-pack/plugin/kibana` is a finding. The right home is `x-pack/plugin/kibana/src/main/java/org/elasticsearch/xpack/kibana/`, where CODEOWNERS routes it to `@elastic/kibana-security`. `x-pack/plugin/security` is the platform plugin and holds no Kibana feature knowledge. `modules/kibana` is under a different license than the x-pack SPI types.
- The class implements `ImplicitPrivilegesProvider` and is not a `Plugin`. `KibanaSecurityPlugin` is the only plugin class in the module.
- The provider must be added to the `PROVIDERS` list in `KibanaSecurityPlugin`. An unregistered provider grants nothing, and its unit tests still pass.

## SPI contract and hot path

- The method receives `Collection<ResolvedApplicationPrivilege>`. Each record pairs a resolved `ApplicationPrivilege` with the resources of the grant it came from. `privilege().predicate()` already covers the actions of stored privileges referenced by name and any raw action patterns written under `privileges[]`.
- Flag code built against the old SPI: a `StringMatcher` or `Automatons.predicate(...)` built over the role's actions (use `privilege().predicate().test(action)`), a two-pass match over stored descriptor names and then raw patterns, or helpers that take `RoleDescriptor` or `ApplicationResourcePrivileges[]`. `Automatons.predicate(application)` for a residual wildcard application name is fine.
- Do not request a guard for empty application privileges. `CompositeRolesStore` does not call providers when the role has none.
- The provider runs during role building. It must do no I/O, no per-grant logging, and no caching of its own. It must not throw on any role input: an exception fails authorization for every affected user. Wrapping the `IOException` of an `XContentBuilder` in `UncheckedIOException` is the accepted pattern.
- Providers are called in two places. Role building passes the union of grants across all of the user's role descriptors. `GET /_security/role/<name>?include_implicit=true` calls the provider once per role descriptor (`CompositeRolesStore#addImplicitPrivilegesToRoles`). A provider that combines grants, such as one that requires two actions in the same space, therefore reports less in that response than the user really holds. This is documented platform behavior, so do not report it as a defect.

## Action and application match

- The provider must check that the application is `kibana-.kibana`: equality for a concrete name, and `Automatons.predicate(application).test(KIBANA_APPLICATION)` when the name contains `*`. Without this check, privileges of any application grant the index (P1).
- Use `predicate().test(action)` for a closed set of known actions. Filtering `privilege().getPatterns()` by prefix is only justified when the action namespace is open-ended and the action strings must go into the DLS query, as in `ElasticAiIndexImplicitPrivilegesProvider`, and the Javadoc should say why. The two styles treat wildcards differently: `predicate()` matches a raw `*` or `<ns>:*` grant, while prefix filtering ignores a raw `*` and carries `<ns>:*` into the query as a literal term. The tests must pin whichever behavior the provider intends.
- The action must express the intent to read this feature's data. An action that every Kibana user holds, such as anything under `login:`, grants the index to everyone (P1).

## Resources and scoping

- Resource forms are `*` (all spaces), `space:<id>` (strip the prefix and filter on the id), and anything else, which is ignored. When no space ids remain, return no privilege.
- The `*` branch may drop only the space filter. Other scoping dimensions must stay in place: Cases keeps its `owner` term under `*`, and Workflows keeps its `managed` filter. A `*` branch that returns an unfiltered grant for a provider with another dimension leaks that dimension (P1).
- Resources are unioned per key across grants. Check that this union cannot cross a dimension, for example that one owner's spaces never reach another owner's documents.
- Wildcard space resources such as `space:*` or `space:d*` are literal ids in a `terms` filter, so they match nothing. Any code that builds a name pattern from a space id must reject ids that are not literal space ids, as `KibanaNightshiftImplicitPrivilegesProvider` does with its `VALID_SPACE_ID` check. Otherwise `space:d*` widens the grant to other spaces (P1).

## DLS and FLS: the union rule

Index access is a union. For each concrete index, if any matching index group has no query, DLS is not applied at all, and the queries of the remaining groups are OR'd. This covers the user's explicit roles and the grants of every provider, not only one provider's own entries (`IndicesPermission`). `CompositeRolesStore` also collates all providers' grants by exact index-pattern set, and a merge with a query-less entry drops the query.

- Every grant a provider returns must carry a DLS query, unless the user genuinely holds the feature without restriction. One query-less grant voids the filtering of every sibling grant that matches the same indices (P1).
- Separate `IndicesPrivileges` entries give OR, never AND. Two conditions that must both hold belong in one `bool` filter. Check that the entry count matches the intent. Cases emits one entry per owner on purpose; Workflows computes the AND across two actions in Java (the intersection of their resources) before it builds a grant.
- FLS follows the same rule: every grant over the same indices carries the same field allowlist (Workflows uses `GRANTED_FIELDS` on all three). One grant without the allowlist reopens every field.
- A broad explicit grant, such as `read` on `*`, already voids implicit DLS for that user. That is expected, so do not report it as a provider defect.

### Fail closed

- A root-level `must_not exists` on a subfield of a `nested` field matches every document and voids the query. The branch for documents without nested permission elements must be `must_not` of `nested` with `match_all`. A `must_not exists` inside the nested query, or on a non-nested field, is fine.
- `ignore_unmapped` stays `false` on `nested` queries, so a missing mapping fails the search instead of failing open.
- `terms_set` is a Lucene `CoveringQuery`. A candidate document must have at least one of the query's terms, so an element with no value in the field never matches, whatever its required count. An element that requires nothing (`count: 0`) needs its own clause. Conversely, a `count: 0` element that names a held action matches `terms_set` trivially, so gate the `terms_set` clause on `count >= 1`.
- Ask what happens when a document lacks the scoping field. The default must be "invisible". Showing such documents to everyone is acceptable only when that is the Kibana-side semantics and the Javadoc says so. `KibanaNightshiftImplicitPrivilegesProvider` shows space-agnostic documents to every space on purpose. `KibanaWorkflowsImplicitPrivilegesProvider` requires `managed:false` on step documents so that legacy documents stay hidden.
- The DLS field name differs per feature (`space_id`, `spaceId`, `kibana.space_ids`). Check it against the feature's mapping comment, not against a sibling provider.

### Query construction

Simple `term` and `terms` queries are hand-rolled with `XContentBuilder`, because `QueryBuilders` always serializes `"boost":1.0` into the query persisted on the role and returned by `include_implicit`. `QueryBuilders` is accepted for deeply nested queries. Neither choice is a finding by itself.

## Index patterns

- Patterns end in `*` so that ES|QL `FROM .foo*` and data-stream backing indices (`.ds-.foo-*`) match. A bare data-stream name does not cover its backing indices.
- The pattern must not reach beyond the feature. Ask what a future sibling index under the same prefix would inherit. `allowRestrictedIndices` stays `false`.
- An Elastic-managed index or view name that does not start with `.` already falls inside the `viewer` and `editor` reserved-role pattern `/~(([.]|ilm-history-).*)/` (`ReservedRolesStore`). That pattern grants `read` and `read_view_metadata` without DLS, so any implicit DLS on such a name does nothing for those roles. This is why `ElasticAiIndexImplicitPrivilegesProvider` moved to `.ai-index-*` patterns. A `$.`-prefixed view name is also inside that pattern.

## Resource kinds that are not indices

A grant is a name pattern, so a provider can target ES|QL views. `ViewAndDatasetDlsFlsRequestInterceptor` rejects with `403` any request for a view or dataset whose access carries DLS or FLS. The Nightshift view grant is the shipped precedent:

- A view grant must be query-free and have no field allowlist. A DLS or FLS grant whose pattern can also match view or dataset names breaks queries of those views (P2).
- Scoping must be part of the name and use a literal separator: `<prefix><spaceId>.*` is correct, while `<prefix><spaceId>*` also matches other spaces whose id starts with the same text (P1). Accept only space ids that cannot contain the separator or a wildcard.
- Grant only read-side privileges (`read`, and `read_view_metadata` where the feature needs it). An implicit `create_view`, `delete_view`, `manage_view`, or `manage` lets an application privilege change cluster state. Nightshift leaves writes to `kibana_system`.
- `resources: ["*"]` produces the flat `<prefix>*` grant, so a per-space view grant narrows access only for roles that list their spaces.

## Already handled by the platform

Do not ask a provider PR for any of the following:

- With `xpack.security.dls_fls.enabled: false`, `CompositeRolesStore` drops every returned privilege that uses DLS or FLS.
- Implicit grants bypass DLS/FLS license enforcement and feature-usage tracking through the `implicitlyGranted` flag on the index group. DLS therefore works on a basic license.
- A user whose roles resolve to `superuser` alone gets a prebuilt role, and providers are never called. For other broad roles, providers still run, and the grant has no effect. A provider cannot tell these roles apart, because index access and application privileges can come from different role descriptors.
- `ImplicitPrivilegesIntegTests` covers the platform cases: `GET _security/user/_privileges`, DLS/FLS on search, the license bypass, DLS/FLS on every data-stream backing index, API keys (limited-by composition), workflow restrictions, and `GET _security/api_key`. A new provider needs no coverage there.
- Cross-cluster API keys cannot carry application privileges, so RCS 2.0 is out of scope.

## Tests

Report missing tests only for branches that the diff adds and that scope access (P3):

- Unit tests should cover: one space, and several spaces merged; `*`, and `*` with a space; a resource without the `space:` prefix; a non-matching application and a non-matching wildcard application, plus a matching wildcard application; a non-matching action; a stored privilege that bundles the target action with others; raw `<ns>:*` and `*` action patterns; an empty collection; the serialized form of each DLS query; and one no-leak case per extra scoping dimension.
- The `javaRestTest` runs against the default distribution with `xpack.license.self_generated.type: basic`. It creates a role that holds only the application privilege, with no index privileges, and indexes documents across every combination of the scoping dimensions. It asserts the grant through `include_implicit` and asserts search visibility through both the query DSL and ES|QL. For a view grant, it also asserts that the view grant alone does not return the data behind the view.
- Integration tests should pin index names as literals. Importing the provider's constant lets an accidental rename pass silently.
