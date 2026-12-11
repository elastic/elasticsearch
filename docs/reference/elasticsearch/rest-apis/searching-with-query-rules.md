---
navigation_title: "Searching with query rules"
mapped_pages:
  - https://www.elastic.co/guide/en/elasticsearch/reference/current/search-using-query-rules.html
applies_to:
  stack: all
---

# Searching with query rules [search-using-query-rules]


$$$query-rules$$$
*Query rules* allow customization of search results for queries that match specified criteria metadata. This allows for more control over results, for example ensuring that promoted documents that match defined criteria are returned at the top of the result list. Metadata is defined in the query rule, and is matched against the query criteria. Query rules use metadata to match a query. Metadata is provided as part of the search request as an object and can be anything that helps differentiate the query, for example:

* A user-entered query string
* Personalized metadata about users (e.g. country, language, etc)
* A particular topic
* A referring site


Query rules define a metadata key that will be used to match the metadata provided in the [rule retriever](/reference/elasticsearch/rest-apis/retrievers/rule-retriever.md) with the criteria specified in the rule.

When a query rule matches the rule metadata according to its defined criteria, the query rule action is applied to the underlying `organic` query.

For example, a query rule could be defined to match a user-entered query string of `pugs` and a country `us` and promote adoptable shelter dogs if the rule query met both criteria.

You can create and manage query rules using either:
- [Query rules API]({{es-apis}}v9/group/endpoint-query_rules)
- [Query Rules UI](docs-content://solutions/search/query-rules-ui.md)

You can search with query rules using either:
- [Retrievers syntax](/reference/elasticsearch/rest-apis/retrievers/rule-retriever.md)
- [Query DSL syntax](/reference/query-languages/query-dsl/query-dsl-rule-query.md)

## Rule definition [query-rule-definition]

When defining a rule, consider the following:


### Rule type [query-rule-type]

The type of rule we want to apply. We support the following rule types:

* `pinned` will re-write the query into a [pinned query](/reference/query-languages/query-dsl/query-dsl-pinned-query.md), pinning specified results matching the query rule at the top of the returned result set.
* `exclude` will exclude specified results from the returned result set.


### Rule criteria [query-rule-criteria]

The criteria for which this rule will match. Criteria is defined as `type`, `metadata`, and `values`. Allowed criteria types are:

| Type | Match Requirements |
| --- | --- |
| `exact` | Rule metadata matches the specified value exactly. |
| `fuzzy` | Rule metadata matches the specified value within an allowed [Levenshtein edit distance](https://en.wikipedia.org/wiki/Levenshtein_distance). |
| `prefix` | Rule metadata starts with the specified value. |
| `suffix` | Rule metadata ends with the specified value. |
| `contains` | Rule metadata contains the specified value. |
| `lt` | Rule metadata is less than the specified value. |
| `lte` | Rule metadata is less than or equal to the specified value. |
| `gt` | Rule metadata is greater than the specified value. |
| `gte` | Rule metadata is greater than or equal to the specified value. |
| `always` | Always matches for all rule queries. |


### Rule actions [query-rule-actions]

The actions to take when the rule matches a query:

* `ids` will select the specified [`_id`](/reference/elasticsearch/mapping-reference/mapping-id-field.md)s.
* `docs` will select the specified documents in the specified indices.

Use `ids` when searching over a single index, and `docs` when searching over multiple indices. `ids` and `docs` cannot be combined in the same query.


## Manage query rules [manage-query-rules]

You can add query rules using the [Create or update query ruleset](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-query-rules-put-ruleset) call. This adds a ruleset containing one or more query rules that will be applied to queries that match their specified criteria.

The following command will create a query ruleset called `my-ruleset` with two query rules:

* The first rule will generate a [Pinned Query](/reference/query-languages/query-dsl/query-dsl-pinned-query.md) pinning the [`_id`](/reference/elasticsearch/mapping-reference/mapping-id-field.md)s `id1` and `id2` when the `query_string` metadata value is a fuzzy match to either `puggles` or `pugs` *and* the user’s location is in the US.
* The second rule will generate a query that excludes the [`_id`](/reference/elasticsearch/mapping-reference/mapping-id-field.md) `id3` specifically from the `my-index-000001` index and `id4` from the `my-index-000002` index when the `query_string` metadata value contains `beagles`.

<!--
```console
PUT /my-index-000001
```
% TESTSETUP
-->

```console
PUT /_query_rules/my-ruleset
{
  "rules": [
    {
      "rule_id": "rule1",
      "type": "pinned",
      "criteria": [
        {
          "type": "fuzzy",
          "metadata": "query_string",
          "values": [ "puggles", "pugs" ]
        },
        {
          "type": "exact",
          "metadata": "user_country",
          "values": [ "us" ]
        }
      ],
      "actions": {
        "ids": [
          "id1",
          "id2"
        ]
      }
    },
    {
      "rule_id": "rule2",
      "type": "exclude",
      "criteria": [
        {
          "type": "contains",
          "metadata": "query_string",
          "values": [ "beagles" ]
        }
      ],
      "actions": {
        "docs": [
          {
            "_index": "my-index-000001",
            "_id": "id3"
          },
          {
            "_index": "my-index-000002",
            "_id": "id4"
          }
        ]
      }
    }
  ]
}
```

The API response returns a results of `created` or `updated` depending on whether this was a new or edited ruleset.

::::{note}
There is a limit of 100 rules per ruleset. This can be increased up to 1000 using the `xpack.applications.rules.max_rules_per_ruleset` cluster setting.
::::


```console-result
{
  "result": "created"
}
```
% TEST[continued]

If a ruleset with the same ID already exists, this call replaces the whole ruleset and deletes any rules that aren't in the request body. To add or update one rule without changing the others, use the [Create or update query rule](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-query-rules-put-rule) call.

You can use the [Get query ruleset](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-query-rules-get-ruleset) call to retrieve the ruleset you just created, the [List query rulesets](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-query-rules-list-rulesets) call to retrieve a summary of all query rulesets, and the [Delete query ruleset](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-query-rules-delete-ruleset) call to delete a query ruleset.

To manage rules using the Query Rules UI, refer to [Manage query rules](https://www.elastic.co/docs/solutions/search/query-rules-ui#manage-existing-rules).


## Search using query rules [rule-query-search]

Once you have defined one or more query rulesets, you can search using these rulesets using the [rule retriever](/reference/elasticsearch/rest-apis/retrievers/rule-retriever.md) or the [rule query](/reference/query-languages/query-dsl/query-dsl-rule-query.md). Retrievers are the recommended way to use rule queries, as they will work out of the box with other reranking retrievers such as [Reciprocal rank fusion](/reference/elasticsearch/rest-apis/reciprocal-rank-fusion.md).

Rulesets are evaluated in order, so rules in the first ruleset you specify will be applied before any subsequent rulesets.

An example query for the `my-ruleset` defined above is:

```console
GET /my-index-000001/_search
{
  "retriever": {
    "rule": {
      "retriever": {
        "standard": {
          "query": {
            "query_string": {
              "query": "puggles"
            }
          }
        }
      },
      "match_criteria": {
        "query_string": "puggles",
        "user_country": "us"
      },
      "ruleset_ids": [ "my-ruleset" ]
    }
  }
}
```
% TEST[continued]

This rule query will match against `rule1` in the defined query ruleset, and will convert the organic query into a pinned query with `id1` and `id2` pinned as the top hits. Any other matches from the organic query will be returned below the pinned results.

It’s possible to have multiple rules in a ruleset match a single [rule query](/reference/query-languages/query-dsl/query-dsl-rule-query.md). In this case, the rules are applied in the following order:

* By `priority`, in ascending order, for rules that have one. Rules without a `priority` come next, in the order they appear in the ruleset.
* If multiple documents are specified in a single rule, in the order they are specified
* If a document is matched by both a `pinned` rule and an `exclude` rule, the `exclude` rule will take precedence

If a rule has no `priority`, updating it with the [Create or update query rule](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-query-rules-put-rule) call moves it to the end of the ruleset. If the order of these rules matters, set a `priority` on them.

You can specify reranking retrievers such as [rrf](/reference/elasticsearch/rest-apis/retrievers/rrf-retriever.md) or [text_similarity_reranker](/reference/elasticsearch/rest-apis/retrievers/text-similarity-reranker-retriever.md) in the rule query to apply query rules on already-reranked results. Here is an example:

```console
GET my-index-000001/_search
{
  "retriever": {
    "rule": {
      "match_criteria": {
        "query_string": "puggles",
        "user_country": "us"
      },
      "ruleset_ids": [
        "my-ruleset"
      ],
      "retriever": {
        "rrf": {
          "retrievers": [
            {
              "standard": {
                "query": {
                  "query_string": {
                    "query": "pugs"
                  }
                }
              }
            },
            {
              "standard": {
                "query": {
                  "query_string": {
                    "query": "puggles"
                  }
                }
              }
            }
          ]
        }
      }
    }
  }
}
```
% TEST[continued]

This will apply pinned and excluded query rules on top of the content that was reranked by RRF.

