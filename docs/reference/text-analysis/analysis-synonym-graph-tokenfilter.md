---
navigation_title: "Synonym graph"
mapped_pages:
  - https://www.elastic.co/guide/en/elasticsearch/reference/current/analysis-synonym-graph-tokenfilter.html
applies_to:
  stack: ga
  serverless: ga
---

# Synonym graph token filter [analysis-synonym-graph-tokenfilter]


The `synonym_graph` token filter allows to easily handle [synonyms](docs-content://solutions/search/full-text/search-with-synonyms.md), including multi-word synonyms correctly during the analysis process.

In order to properly handle multi-word synonyms this token filter creates a [graph token stream](docs-content://manage-data/data-store/text-analysis/token-graphs.md) during processing. For more information, refer to [Synonym token filter](/reference/text-analysis/analysis-synonym-tokenfilter.md).

::::{note}
:name: synonym-graph-index-note

This token filter is designed to be used as part of a search analyzer only. If you want to apply synonyms during indexing please use the standard [synonym token filter](/reference/text-analysis/analysis-synonym-tokenfilter.md).

::::



## Define synonym sets [analysis-synonym-graph-define-synonyms]

Synonyms in a synonym set are defined using **synonym rules**. Each synonym rule contains words that are synonyms.

You can use two formats to define synonym rules: Solr and WordNet.


### Solr format [_solr_format_2]

This format uses two different definitions:

* Equivalent synonyms: Define groups of words that are equivalent. Words are separated by commas. Example:

    ```text
    ipod, i-pod, i pod
    computer, pc, laptop
    ```

* Explicit synonyms: Matches a group of words to other words. Words on the left hand side of the rule definition are expanded into all the possibilities described on the right hand side. Example:

    ```text
    personal computer => pc
    sea biscuit, sea biscit => seabiscuit
    ```



### WordNet format [_wordnet_format_2]

[WordNet](https://wordnet.princeton.edu/) defines synonym sets spanning multiple lines. Each line contains the following information:

* Synonym set numeric identifier
* Ordinal of the synonym in the synonym set
* Synonym word
* Word type identifier: Noun (n), verb (v), adjective (a) or adverb (b).
* Depth of the word in the synonym net

The following example defines a synonym set for the words "come", "advance" and "approach":

```text
s(100000002,1,'come',v,1,0).
s(100000002,2,'advance',v,1,0).
s(100000002,3,'approach',v,1,0).""";
```


## Configure synonym sets [analysis-synonym-graph-configure-sets]

You can configure synonyms with a managed synonym set or inline rules. In {{stack}}, you can also load synonym rules from a file.

### Managed synonym sets

You can create managed synonym sets from the **Synonyms** page in {{kib}} or by using the synonyms API. For instructions, refer to [Configure synonyms in {{es}}](docs-content://solutions/search/full-text/search-with-synonyms.md#synonyms-store-synonyms).

Use `synonyms_set` to reference a managed synonym set in a search analyzer.

```JSON
  "filter": {
    "synonyms_filter": {
      "type": "synonym_graph",
      "synonyms_set": "my-synonym-set",
      "updateable": true
    }
  }
```

{applies_to}`stack: ga 9.5+` To combine rules from multiple synonym sets, provide them as an array:

```JSON
  "filter": {
    "synonyms_filter": {
      "type": "synonym_graph",
      "synonyms_set": ["my-synonym-set", "my-other-synonym-set"],
      "updateable": true
    }
  }
```

A maximum of 100 synonym sets may be specified per filter.

::::{tip}
Use multiple synonym sets in a single filter instead of chaining multiple `synonym_graph` filters. Chaining can produce indeterminate search-time behavior.
::::

::::{note}
:applies_to: stack: ga 9.5+
Synonym sets are limited to 100,000 rules per set by default.

{applies_to}`serverless: unavailable` To change the limit, set `synonyms.max_synonym_rules`.
::::

::::{warning}
Synonym sets must exist before they can be added to indices. If an index is created referencing a nonexistent synonym set, the index can remain in a partially created and inoperable state.

To recover, create the missing synonym set. If the index remains unavailable, use one of the following options:

* {applies_to}`serverless: unavailable` Close and reopen the index.
* As a last resort, delete and recreate the index.

::::


### Synonym files
```{applies_to}
serverless: unavailable
```

Use `synonyms_path` to provide a synonym file.

```JSON
  "filter": {
    "synonyms_filter": {
      "type": "synonym_graph",
      "synonyms_path": "analysis/synonym-set.txt"
    }
  }
```

This example configures a `synonym_graph` filter with a path of `analysis/synonym-set.txt` (relative to the `config` location). The file must be available on every node in the cluster. How you add it depends on where you run {{es}}: refer to the [custom configuration file instructions for your deployment type](docs-content://deploy-manage/plugins-and-custom-configuration-files.md#plugins-by-deployment-type).

### Inline synonym rules

Use `synonyms` to define inline rules for a search analyzer.

```JSON
  "filter": {
    "synonyms_filter": {
      "type": "synonym_graph",
      "synonyms": ["pc => personal computer", "computer, pc, laptop"]
    }
  }
```

### Additional settings

* `updateable` (defaults to `false`). Set to `true` on a token filter used in a search analyzer to allow synonym rules to reload.

    For managed synonym sets, updating a set or rule through the synonyms API reloads the associated search analyzers by default. In {{serverless-full}} and in {{stack}} 9.1 or later, pass `refresh=false` as a query parameter to defer the reload. On the final update to the same set, pass `refresh=true` or omit `refresh` to apply the changes.

    For file-based rules, call the [reload search analyzers API](https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-indices-reload-search-analyzers) after updating the file.

* `expand` (defaults to `true`). Expands definitions for equivalent synonym rules. See [expand equivalent synonyms](#synonym-graph-tokenizer-expand-equivalent-synonyms).
* `lenient` (defaults to the value of the `updateable` setting). If `true` ignores errors while parsing the synonym rules. It is important to note that only those synonym rules which cannot get parsed are ignored. See [synonyms and stop token filters](#synonym-graph-tokenizer-stop-token-filter) for an example of `lenient` behaviour for invalid synonym rules.


### `expand` equivalent synonym rules [synonym-graph-tokenizer-expand-equivalent-synonyms]

The `expand` parameter controls whether to expand equivalent synonym rules. Consider a synonym defined like:

`foo, bar, baz`

Using `expand: true`, the synonym rule would be expanded into:

```
foo => foo
foo => bar
foo => baz
bar => foo
bar => bar
bar => baz
baz => foo
baz => bar
baz => baz
```

When `expand` is set to `false`, the synonym rule is not expanded and the first synonym is treated as the canonical representation. The synonym would be equivalent to:

```
foo => foo
bar => foo
baz => foo
```

The `expand` parameter does not affect explicit synonym rules, like `foo, bar => baz`.


### `tokenizer` and `ignore_case` are deprecated [synonym-graph-tokenizer-ignore_case-deprecated]

The `tokenizer` parameter controls the tokenizers that will be used to tokenize the synonym, this parameter is for backwards compatibility for indices that created before 6.0. The `ignore_case` parameter works with `tokenizer` parameter only.


## Configure analyzers with synonym graph token filters [analysis-synonym-graph-analizers-configure]

To apply synonyms, include a synonym graph token filter in an analyzer:

```JSON
      "analyzer": {
        "my_analyzer": {
          "type": "custom",
          "tokenizer": "standard",
          "filter": ["stemmer", "synonym_graph"]
        }
      }
```


### Token filters ordering [analysis-synonym-graph-token-order]

Order is important for your token filters. Text will be processed first through filters preceding the synonym filter before being processed by the synonym filter.

{{es}} will also use the token filters preceding the synonym filter in a tokenizer chain to parse the entries in a synonym file or synonym set. In the above example, the synonyms graph token filter is placed after a stemmer. The stemmer will also be applied to the synonym entries.

Because entries in the synonym map cannot have stacked positions, some token filters may cause issues here. Token filters that produce multiple versions of a token may choose which version of the token to emit when parsing synonyms. For example, `asciifolding` will only produce the folded version of the token. Others, like `multiplexer`, `word_delimiter_graph` or `ngram` will throw an error.

If you need to build analyzers that include both multi-token filters and synonym filters, consider using the [multiplexer](/reference/text-analysis/analysis-multiplexer-tokenfilter.md) filter, with the multi-token filters in one branch and the synonym filter in the other.


### Synonyms and `stop` token filters [synonym-graph-tokenizer-stop-token-filter]

Synonyms and [stop token filters](/reference/text-analysis/analysis-stop-tokenfilter.md) interact with each other in the following ways:


#### Stop token filter **before** synonym token filter [_stop_token_filter_before_synonym_token_filter_2]

Stop words will be removed from the synonym rule definition. This can can cause errors on the synonym rule.

::::{warning}
If `lenient` is set to `false`, invalid synonym rules can cause errors when applying analyzer changes. For reloadable analyzers, this prevents reloading and applying changes. You must correct errors in the synonym rules and reload the analyzer.

When `lenient` is set to `false`, an index with invalid synonym rules cannot be reopened, making it inoperable when:

* A node containing the index starts
* The index is opened from a closed state
* A node restart occurs (which reopens the node assigned shards)

::::


For **explicit synonym rules** like `foo, bar => baz` with a stop filter that removes `bar`:

* If `lenient` is set to `false`, an error will be raised as `bar` would be removed from the left hand side of the synonym rule.
* If `lenient` is set to `true`, the rule `foo => baz` will be added and `bar => baz` will be ignored.

If the stop filter removed `baz` instead:

* If `lenient` is set to `false`, an error will be raised as `baz` would be removed from the right hand side of the synonym rule.
* If `lenient` is set to `true`, the synonym will have no effect as the target word is removed.

For **equivalent synonym rules** like `foo, bar, baz` and `expand: true, with a stop filter that removes `bar`:

* If `lenient` is set to `false`, an error will be raised as `bar` would be removed from the synonym rule.
* If `lenient` is set to `true`, the synonyms added would be equivalent to the following synonym rules, which do not contain the removed word:

```
foo => foo
foo => baz
baz => foo
baz => baz
```


#### Stop token filter **after** synonym token filter [_stop_token_filter_after_synonym_token_filter_2]

The stop filter will remove the terms from the resulting synonym expansion.

For example, a synonym rule like `foo, bar => baz` and a stop filter that removes `baz` will get no matches for `foo` or `bar`, as both would get expanded to `baz` which is removed by the stop filter.

If the stop filter removed `foo` instead, then searching for `foo` would get expanded to `baz`, which is not removed by the stop filter thus potentially providing matches for `baz`.


## Memory circuit breaker [synonym-graph-tokenizer-circuit-breaker]

```{applies_to}
stack: ga 9.4
serverless: ga
```

When building the synonyms map, {{es}} checks available heap memory using a circuit breaker to prevent synonym graph token filters from causing out-of-memory errors when processing large numbers of synonym rules. By default, the circuit breaker trips when more than 95% of heap memory is in use.

The threshold is configurable using the [`indices.breaker.total.limit` parent circuit breaker setting](/reference/elasticsearch/configuration-reference/circuit-breaker-settings.md#parent-circuit-breaker). {applies_to}`serverless: unavailable`

When the circuit breaker trips, the behavior is determined by the `lenient` parameter. The `lenient` parameter defaults to the value of the `updateable` setting. When `updateable` is `true`, `lenient` also defaults to `true`.

* If `lenient` is `true`, an empty synonym map is used and the event is logged in the {{es}} logs.
* If `lenient` is `false`, the affected index enters a red state.
