# ES|QL documentation

> [!NOTE]
> This directory contains the source files for the [ES|QL documentation](https://www.elastic.co/docs/reference/query-languages/esql).

This README covers how the ES|QL docs are structured, what's hand-written vs. auto-generated, and how to add or update commands and functions correctly.

**Adding a new command or function:**
- [Add a new command](#add-a-new-command)
- [Add a new function](#add-a-new-function)
- [Add version metadata](#add-version-metadata)
- [Publish your docs](#publish-your-docs)
- If you add a cluster setting, see [Settings](#settings)

**Promoting an existing command or function to GA:**
- [Promote a feature to GA](#promote-a-feature-to-ga)
- [Update list files](#update-list-files)

**Reference:**
- [Regenerate content](#regenerate-content)
- [Understand how generated content works](#understand-how-generated-content-works)
- [Docs checks](#docs-checks)
- [PromQL docs](#generate-promql-definitions)

**Learn about the docs system**
- [Elastic docs resources](#elastic-docs-resources)

## Add a new command

Each command has its own standalone page under [`commands/`](https://github.com/elastic/elasticsearch/tree/main/docs/reference/query-languages/esql/commands) that includes a layout snippet from [`_snippets/commands/layout/`](https://github.com/elastic/elasticsearch/tree/main/docs/reference/query-languages/esql/_snippets/commands/layout).

To add a new processing command called `<my_command>`:

1. Create the layout snippet `_snippets/commands/layout/<my_command>.md`
   - Write the command's content here
   - See existing files in that directory for examples
   - Don't add a page-level `{applies_to}` block here: it goes in the page's front matter in step 3
2. Add the command to [`_snippets/lists/processing-commands.md`](https://github.com/elastic/elasticsearch/blob/main/docs/reference/query-languages/esql/_snippets/lists/processing-commands.md) or [`_snippets/lists/source-commands.md`](https://github.com/elastic/elasticsearch/blob/main/docs/reference/query-languages/esql/_snippets/lists/source-commands.md)
   - Link to the new standalone page path
   - Add [version tags](#update-list-files)
3. Create the standalone wrapper page `commands/<my-command>.md`
   - Add frontmatter with `applies_to` as the first key, naming both `serverless` and `stack`, then `navigation_title`. Search and the docs MCP server only read `applies_to` from front matter.
   - Add an H1 heading with an anchor
   - Add an `:::{include}` of the layout snippet
   - See [`commands/change-point.md`](https://github.com/elastic/elasticsearch/blob/main/docs/reference/query-languages/esql/commands/change-point.md) as a template
4. Add the page to [`docs/reference/query-languages/toc.yml`](https://github.com/elastic/elasticsearch/blob/main/docs/reference/query-languages/toc.yml)
   - As a child of `processing-commands.md` or `source-commands.md`
   - See [Publish your docs](#publish-your-docs) if the page isn't ready to go live yet
5. Add tested examples
   - See [Add examples to a command](#add-examples-to-a-command) below

## Add examples to a command

When adding tested examples to a command, for example adding an example to the `CHANGE_POINT` command, do the following:
* Make sure you have an example in an appropriate csv-spec file in the [`x-pack/plugin/esql/qa/testFixtures/src/main/resources/`](https://github.com/elastic/elasticsearch/tree/main/x-pack/plugin/esql/qa/testFixtures/src/main/resources) directory.
* Make sure the example has a tag that is unique in that file, and matches the intent of the test, or the docs reason for including that test.
* If you only want to show the query, and no results, then do not tag the results table,
  otherwise tag the results table with a tag that has the same name as the query tag, but with the suffix `-result`.
* Create a file with the name of the tag in a subdirectory with the name of the csv-spec file
  in the [`_snippets/generated/x-pack-esql/commands/examples`](https://github.com/elastic/elasticsearch/tree/main/docs/reference/query-languages/esql/_snippets/generated/x-pack-esql/commands/examples) directory. While you could add the content to that file, it is not necessary, merely that the file exists
* Run the test `CommandDocsTests` in the `x-pack/plugin/esql` module to generate the content.

For example, we tag the following test in change_point.csv-spec:

```
example for docs
required_capability: change_point

// tag::changePointForDocs[]
ROW key=[1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19,20,21,22,23,24,25]
| MV_EXPAND key
| EVAL value = CASE(key<13, 0, 42)
| CHANGE_POINT value ON key
| WHERE type IS NOT NULL
// end::changePointForDocs[]
;

// tag::changePointForDocs-result[]
key:integer | value:integer | type:keyword | pvalue:double
13          | 42            | step_change  | 0.0
// end::changePointForDocs-result[]
;
```

Then we create the file [`_snippets/generated/x-pack-esql/commands/examples/change_point.csv-spec/changePointForDocs.md`](https://github.com/elastic/elasticsearch/blob/main/docs/reference/query-languages/esql/_snippets/generated/x-pack-esql/commands/examples/change_point.csv-spec/changePointForDocs.md) with the content:
```
This should be overwritten
```

Then we run the test `CommandDocsTests` in the `x-pack/plugin/esql` module to generate the content.

Now the content of the changePointForDocs.md file should have been updated:

```
% This is generated by ESQL's AbstractFunctionTestCase. Do no edit it. See ../README.md for how to regenerate it.

\```esql
ROW key=[1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19,20,21,22,23,24,25]
| MV_EXPAND key
| EVAL value = CASE(key<13, 0, 42)
| CHANGE_POINT value ON key
| WHERE type IS NOT NULL
\```

| key:integer | value:integer | type:keyword | pvalue:double |
| --- | --- | --- | --- |
| 13 | 42 | step_change | 0.0 |
```

Finally include this file in the `CHANGE_POINT` command file [`_snippets/commands/layout/change_point.md`](https://github.com/elastic/elasticsearch/blob/main/docs/reference/query-languages/esql/_snippets/commands/layout/change_point.md):

```
## Examples

The following example shows the detection of a step change:

:::{include} ../examples/change_point.csv-spec/changePointForDocs.md
:::
```

## Add a new function

Each function has its own standalone page under `functions-operators/<group>/` that includes a generated layout snippet from `_snippets/generated/<plugin-name>/functions/layout/`.

The layout's Syntax section shows a railroad diagram, then the same signature as text in an `esql` code block. Both are generated from the function's arguments by `RailRoadDiagram`. In the text signature, `[ ]` marks optional arguments and `...` marks arguments that can repeat. `CASE` and `JSON_STRING` repeat pairs of arguments, so their text signatures are written by hand in `RailRoadDiagram`. The notation is explained for readers in [Syntax conventions](esql-syntax.md#esql-syntax-conventions).

Generated snippets are organized by the Elasticsearch plugin that provides the function. The `<plugin-name>` matches the `name` field in the module's `esplugin { }` block in `build.gradle` (e.g. `x-pack-esql` for the core plugin, `x-pack-esql-function-math` for the math function plugin).

To add a new function called `<my_func>` to the `<group>` group (e.g. `string-functions`):

> [!TIP]
> For a full walkthrough of the Java implementation, see the [guide in `package-info.java`](https://github.com/elastic/elasticsearch/blob/main/x-pack/plugin/esql/src/main/java/org/elasticsearch/xpack/esql/expression/function/scalar/package-info.java).

1. Implement the function's Java class in the appropriate module
   - Add `@FunctionInfo` and `@Param` annotations
   - Add version metadata: see [Add version metadata](#add-version-metadata)
   - If the function name doesn't start with a known prefix (`mv_`, `st_`, `to_`, `date_`, `is_`),
     add it to the switch statement in `DocsV3Support.functionGroupFor()`.
     This maps function names to groups for cross-reference link generation.
      > [!WARNING]
      > Without this, the test in the next step will fail with `Docs Generation Error: Unknown function group`.
2. Create a test class extending `AbstractFunctionTestCase` in the same module
3. Run the test to generate all snippets, using the Gradle path for the module that owns the function:
   - `./gradlew :<module-path>:test -Dtests.class='<MyFunc>Tests'`
   - This generates files in `_snippets/generated/<plugin-name>/functions/` (layout, description, parameters, types, examples) and `images/generated/<plugin-name>/`
4. Add the function to `_snippets/lists/<group>.md`
   - Link to the individual page path: `functions-operators/<group>/<my_func>.md`
   - Add [version tags](#update-list-files)
5. Create the standalone wrapper page `functions-operators/<group>/<my_func>.md`
   - Add frontmatter with `navigation_title`
   - Add an H1 heading with an anchor
   - Add an `:::{include}` of the layout snippet
   - See [`functions-operators/aggregation-functions/avg.md`](https://github.com/elastic/elasticsearch/blob/main/docs/reference/query-languages/esql/functions-operators/aggregation-functions/avg.md) as a template
   - Rerun the test from step 3. It adds the generated `applies_to` to the top of the page's front matter. Don't edit it by hand.
6. Add the page to [`docs/reference/query-languages/toc.yml`](https://github.com/elastic/elasticsearch/blob/main/docs/reference/query-languages/toc.yml)
   - As a child of the group page entry
   - See [Publish your docs](#publish-your-docs) if the page isn't ready to go live yet


## Add version metadata

> [!IMPORTANT]
> Starting with 9.0, we no longer publish separate documentation branches for every minor release (`9.0`, `9.1`, `9.2`, etc.).
> This means there won't be a different page for `9.1`, `9.2`, and so on. Instead, all changes landing in subsequent minor releases **will appear on the same page**.

Because we now publish just one docs set off of the `main` branch, we use the [`applies_to` metadata](https://elastic.github.io/docs-builder/syntax/applies/) to differentiate features and their availability across different versions. This is a [cumulative approach](https://elastic.github.io/docs-builder/contribute/#cumulative-docs): instead of creating separate pages for each product and release, we update a **single page** with product- and version-specific details over time.

`applies_to` allows us to clearly communicate when features are introduced, when they transition from preview to GA, and which versions support specific functionality.
> [!TIP]
> **Simple rule:** If you're documenting new or changed functionality, you almost always need an `applies_to` version tag.

This metadata accepts a lifecycle and an optional version. The version supports three operators:

- `=X.x` applies to that version only, for example `=9.4`
- `X.x-Y.y` applies to a version range, for example `9.4-9.6`
- `X.x+` applies to that version and later, for example `9.5+`

> [!IMPORTANT]
> Unsure which version tag to use? Ask your coding agent to use the [`applies_to` tagging skill](https://github.com/elastic/elastic-docs-skills/blob/main/skills/authoring/applies-to-tagging/SKILL.md). Use the [Elastic docs skills repository](https://github.com/elastic/elastic-docs-skills) for more tools that can help with documentation contributions.

### Annotate functions and operators

Use the `@FunctionAppliesTo` annotation within the `@FunctionInfo` annotation on function and operator classes to specify the lifecycle and version for functions and operators.

> [!NOTE]
> For functions, this annotation generates the `applies_to` at the top of the function page's front matter. Operator reference pages are hand-written (see [Promote a feature to GA](#promote-a-feature-to-ga)), so an operator's page badge is not generated from this annotation and must be set by hand.

For example, to indicate that a function is in technical preview and applies to version 9.0.0, you would use:

```java
@FunctionInfo(
    returnType = "boolean",
    preview = true, // this marks the feature as preview in serverless
    appliesTo = {
        @FunctionAppliesTo(lifeCycle = FunctionAppliesToLifecycle.PREVIEW, version = "9.0.0")
    },
    ...
)
```

When a feature evolves from preview in `9.0` to GA in `9.2`, add a new entry alongside the existing preview entry, remove the `preview = true` boolean, and switch the version strings to range operators:

```java
@FunctionInfo(
    returnType = "boolean",
    preview = false, //  the preview boolean can be removed (or flipped to false) when the function becomes GA
    appliesTo = {
        @FunctionAppliesTo(lifeCycle = FunctionAppliesToLifecycle.PREVIEW, version = "=9.0"),
        @FunctionAppliesTo(lifeCycle = FunctionAppliesToLifecycle.GA, version = "9.2+")
    },
    ...
)
```

The `=9.0` marks that the feature was in preview only in `9.0`. You can only state this at GA time, once you know it went GA in the next release. The generator passes these version strings straight through, so the page front matter gets `stack: preview =9.0, ga 9.2+` to match the list entry.

You can also use `applies_to` for `Param`, `MapParam`, and `MapParamEntry`. In this case `applies_to` is a plain text field that accepts the same format used in [inline](https://elastic.github.io/docs-builder/syntax/applies/#inline-examples-by-product) `applies_to` metadata.
For example, to mark a specific parameter as preview:

```java
@Param(name = "query", type = { "keyword" }, description = "The query.", applies_to = "stack: preview 9.4.0")
```

To mark a whole map parameter as preview:

```java
@MapParam(
    name = "options",
    description = "Optional parameters.",
    optional = true,
    applies_to = "stack: preview 9.5.0",
    params = { ... }
)
```

To mark a specific map entry as preview:

```java
@MapParam(
    name = "options",
    description = "Optional parameters.",
    params = {
        @MapParamEntry(
            name = "my_option",
            type = "keyword",
            description = "Description of my_option.",
            applies_to = "stack: preview 9.2"
        )
    }
)
```

We updated [`DocsV3Support.java`](https://github.com/elastic/elasticsearch/blob/main/x-pack/plugin/esql/qa/testFixtures/src/main/java/org/elasticsearch/xpack/esql/expression/function/DocsV3Support.java) to generate the `applies_to` metadata correctly for functions and operators.

### Annotate supported types

When a function adds support for a new data type in a specific version, the **Supported types** table in the docs needs `applies_to` metadata on those type rows. This is done by annotating the type's `TypedDataSupplier` in the function's `*Tests.java` class.

Use `withAppliesTo(...)` to tag which version introduced the type, and `withPreview()` if the function has `preview = true` on its `@FunctionInfo` annotation:

```java
FunctionAppliesTo histogramAppliesTo = appliesTo(FunctionAppliesToLifecycle.PREVIEW, "9.3.0", "", true);

// In the suppliers list:
MultiRowTestCaseSupplier.exponentialHistogramCases(1, 100)
    .stream()
    .map(s -> s.withAppliesTo(histogramAppliesTo).withPreview())  // withPreview() because the function has preview=true
    .toList()
```

- Call `withAppliesTo(...)` on `TypedDataSupplier` entries for any type that was added after the function's initial release
- Call `withPreview()` only if the data types function's `@FunctionInfo` has `preview = true`

This ensures the generated **Supported types** table includes the correct `{applies_to}` and `serverless: preview` annotations per type row.

### Use inline applies_to metadata

Use [inline annotations](https://elastic.github.io/docs-builder/syntax/applies/#inline-annotations) to specify `applies_to` metadata in descriptions, parameter lists, etc.

For example, the second item in this list is in technical preview as of version 9.2:

```markdown
- Item 1
- Item 2 {applies_to}`stack: preview 9.2.`
```

### Follow these rules

1. **Use the `preview = true` boolean** for any tech preview feature - this is required for the Kibana inline docs
   - **Remove `preview = true`** only when the feature becomes GA on serverless and is _definitely_ going GA in the next minor release
2. **Never delete `appliesTo` entries** - only add new ones as features evolve from preview to GA
3. **Use specific versions** (`9.0.0`, `9.1.0`) when known, or just `PREVIEW` without a version if timing is uncertain
4. **Add `applies_to` to examples** where necessary

> [!IMPORTANT]
> We don't use `applies_to` in the legacy asciidoc system for 8.x and earlier versions.

### Choose a lifecycle value

- `PREVIEW` - Feature is in technical preview
- `GA` - Feature is generally available
- `DEPRECATED` - Feature is deprecated and will be removed in a future release
- `UNAVAILABLE` - Feature is not available in the current version, but may be available in future releases

> [!NOTE]
> Unreleased version information is automatically sanitized in the docs build output. For example, say you specify `preview 9.3.0`:
> - Before `9.3.0` is released, the live documentation will display "Planned for a future release" instead of the specific version number.
>  - This will be updated automatically when the version is released.

### Update list files

List entries in [`_snippets/lists/`](https://github.com/elastic/elasticsearch/tree/main/docs/reference/query-languages/esql/_snippets/lists) are always maintained by hand — they are never auto-generated. Each entry can carry inline `{applies_to}` tags.

> [!IMPORTANT]
> `stack` tags are cumulative — never remove a `stack: preview` tag when adding a `stack: ga` tag. The `serverless: preview` tag is different: replace it with `serverless: ga` when the feature becomes GA.

Tag list entries as described in the [`applies_to` tagging skill](https://github.com/elastic/elastic-docs-skills/blob/main/skills/authoring/docs-applies-to-tagging/SKILL.md), which is the source of truth.

Every entry names both `serverless` and `stack`, with `serverless` first, and the values match the page the entry links to. For example, write `` {applies_to}`serverless: ga` {applies_to}`stack: ga 9.4` ``. An entry that has been GA everywhere since 9.0 still gets `` {applies_to}`serverless: ga` {applies_to}`stack: ga` ``, so readers don't have to know that an untagged entry inherits from the page. If the entry isn't available on Serverless, use `serverless: unavailable`.

Use `9.x` format, not `9.x.0`.

`ListAppliesToDocsTests` checks these rules and fails when a list entry doesn't match the page it links to. Run it with `./gradlew :docs:test`. See [Docs checks](#docs-checks).

#### Promote a feature to GA

**Functions:**

1. In the Java class, add a `GA` entry to `appliesTo`, remove (or set to `false`) `preview = true`, and switch the version strings to range operators:
   ```diff
   @FunctionInfo(
   -   preview = true,
       appliesTo = {
   -       @FunctionAppliesTo(lifeCycle = FunctionAppliesToLifecycle.PREVIEW, version = "9.0.0"),
   +       @FunctionAppliesTo(lifeCycle = FunctionAppliesToLifecycle.PREVIEW, version = "=9.0"),
   +       @FunctionAppliesTo(lifeCycle = FunctionAppliesToLifecycle.GA, version = "9.2+")
       },
   )
   ```
   Use `=9.0` on the preview entry to mark that the feature was in preview only in `9.0`, and `9.2+` on the GA entry. You can only state this at GA time, once you know the next release makes it GA.
2. Run the function's tests to regenerate its docs snippets and the `applies_to` in its page front matter, using the Gradle path for the module that owns the function:
   ```
   ./gradlew :<module-path>:test -Dtests.class='MyFuncTests'
   ```
3. Update the list entry to use the same operators in a single `{applies_to}` tag, and replace `serverless: preview` with `serverless: ga`:
   ```diff
   - * [`MY_FUNC`](path/to/my-func.md) {applies_to}`serverless: preview` {applies_to}`stack: preview 9.0`
   + * [`MY_FUNC`](path/to/my-func.md) {applies_to}`serverless: ga` {applies_to}`stack: preview =9.0, ga 9.2+`
   ```

**Operators:**

Operator reference pages in [`_snippets/operators/layout/`](https://github.com/elastic/elasticsearch/tree/main/docs/reference/query-languages/esql/_snippets/operators/layout) are hand-written and pull in generated snippets (types, examples) with `:::{include}`. The `@FunctionAppliesTo` annotation does not generate the operator page badge, so set the lifecycle by hand.

The syntax diagram's alt text and the text signature are hand-written too. Use the alt text `Syntax diagram for the <name> operator`, and put the signature in an `esql` code block directly after the image.

1. Add or update the `{applies_to}` block directly after the heading in `_snippets/operators/layout/<operator>.md`. Like list entries, the badge names both `stack` and `serverless`:

   ````markdown
   ### My operator `<op>` [esql-my_operator]
   ```{applies_to}
   stack: preview 9.0, ga 9.2
   serverless: ga
   ```
   ````

2. Update the operator's list entry in the relevant [`_snippets/lists/`](https://github.com/elastic/elasticsearch/tree/main/docs/reference/query-languages/esql/_snippets/lists) file (for example `operators.md`), the same way as for functions.

**Commands:**

1. Update the `applies_to` front matter in the command's page, `commands/<my-command>.md`:
   ```diff
     applies_to:
   -   serverless: preview
   -   stack: preview 9.1
   +   serverless: ga
   +   stack: preview 9.1, ga 9.3
   ```
2. Update the list entry in [`_snippets/lists/processing-commands.md`](https://github.com/elastic/elasticsearch/blob/main/docs/reference/query-languages/esql/_snippets/lists/processing-commands.md) (or [`source-commands.md`](https://github.com/elastic/elasticsearch/blob/main/docs/reference/query-languages/esql/_snippets/lists/source-commands.md)):
   ```diff
   - * [`MY_COMMAND`](/reference/.../my-command.md) {applies_to}`serverless: preview` {applies_to}`stack: preview 9.1`
   + * [`MY_COMMAND`](/reference/.../my-command.md) {applies_to}`serverless: ga` {applies_to}`stack: preview 9.1` {applies_to}`stack: ga 9.3`
   ```

## Publish your docs

[`docs/reference/query-languages/toc.yml`](https://github.com/elastic/elasticsearch/blob/main/docs/reference/query-languages/toc.yml) is the source of truth for what gets published. A page that exists on disk but isn't listed there won't appear in the navigation or be published.

### Hide a page before it's ready

To merge docs before a feature is publicly available, use `hidden` instead of `file` in `toc.yml`:

```yaml
- hidden: commands/my-command.md
```

Also comment out the corresponding entry in [`_snippets/lists/`](https://github.com/elastic/elasticsearch/tree/main/docs/reference/query-languages/esql/_snippets/lists) with a `%` prefix:

```markdown
% * [My Command](../commands/my-command.md)
```

> [!NOTE]
> The page stays accessible via direct URL but won't appear in navigation or search. You don't need to change any `.md` content files. See [#142859](https://github.com/elastic/elasticsearch/pull/142859/changes) for an example.

When you're ready to publish, flip both:

```diff
# toc.yml
- - hidden: commands/my-command.md
+ - file: commands/my-command.md

# _snippets/lists/
- % * [My Command](../commands/my-command.md)
+ * [My Command](../commands/my-command.md)
```

> [!TIP]
> If the feature isn't yet available on stack, use `applies_to` version metadata rather than hiding the page. See [Add version metadata](#add-version-metadata).

## Regenerate content

All generated content is produced by running ESQL tests. The section below covers what to run and when.

### Functions and operators

Generated snippets are written to `_snippets/generated/<plugin-name>/functions/` where `<plugin-name>` is the `name` from the module's `esplugin { }` block. Run the test task for whichever module owns the function.

Run a single function's tests to regenerate its snippets (layout, description, parameters, types, examples, syntax diagrams, and Kibana definitions):

```
./gradlew :<module-path>:test -Dtests.class='CaseTests'
```

To regenerate everything for all functions and operators in a module:

```
./gradlew :<module-path>:test
```

### Settings

**Query settings** (see [SET](directives/set.md)) are documented in [`_snippets/generated/x-pack-esql/commands/settings/`](https://github.com/elastic/elasticsearch/tree/main/docs/reference/query-languages/esql/_snippets/generated/x-pack-esql/commands/settings). To regenerate, run `QuerySettingsTests` in the `x-pack/plugin/esql` module. The "Can also be set in" list of each setting (request body, cluster setting, view definition) is generated from the setting declarations. The versions that introduced those places are not part of the declarations, so they are constants in `DocsV3Support.SettingsDocsSupport`, next to the one setting that joined the request body late. The general description of the places in [`_snippets/commands/layout/set.md`](https://github.com/elastic/elasticsearch/blob/main/docs/reference/query-languages/esql/_snippets/commands/layout/set.md) deliberately states no versions, so that they are kept in one place. Markdown docs and the table of contents only include non-snapshot settings; Kibana definitions are generated for all settings, with snapshot-only ones carrying `"snapshotOnly": true`.

**Cluster settings** are documented in [`docs/reference/elasticsearch/configuration-reference/esql-settings.yml`](https://github.com/elastic/elasticsearch/blob/main/docs/reference/elasticsearch/configuration-reference/esql-settings.yml), which [`esql-settings.md`](https://github.com/elastic/elasticsearch/blob/main/docs/reference/elasticsearch/configuration-reference/esql-settings.md) includes. That page is the configuration-reference definition: what the setting does, that it is dynamic, its default, and its allowed range. Feature pages (command layouts, limitations) should not restate those facts; they can describe task-level behavior and link the setting. Mark `serverless: unavailable` unless users can actually change the setting on serverless. For more information about this YML file, see the [automated settings](https://github.com/elastic/docs-builder/blob/main/docs/syntax/automated_settings.md) schema.

### Time series implicit conversions

Inside `TS ... | STATS ...`, a bare field is implicitly wrapped in `last_over_time` (or `histogram_merge_over_time` for histograms) before the outer aggregate sees it, so for example `AVG(counter_double)` is type-checked and executed as `AVG(LAST_OVER_TIME(counter_double))`. The mapping from raw field type to the implicit function and its return type is published for Kibana in [`kibana/generated/x-pack-esql/definition/time_series_aggregates.json`](https://github.com/elastic/elasticsearch/blob/main/docs/reference/query-languages/esql/kibana/generated/x-pack-esql/definition/time_series_aggregates.json); Kibana applies it only in a `TS` context. To regenerate, run:

```
./gradlew :x-pack:plugin:esql:test --tests org.elasticsearch.xpack.esql.expression.function.aggregate.TimeSeriesAggregateKibanaDefinitionTests
```

### Implicit union casts

When a field is mapped as `aggregate_metric_double` in some indices and as a numeric in the others (the shape raw-versus-downsampled indices produce), field discovery reports the column as `unsupported` with both original types, but most aggregations and binary comparisons implicitly convert the field and run anyway; for example `AVG(metric)` reads the field as `double`. The published aggregations are found by running the analyzer over every aggregation, so a new one is published as soon as the analyzer converts it; `earliest`, `first`, `last`, `latest`, `top` and `weighted_avg` convert only after `TS`, where the field is implicitly wrapped in `last_over_time`, so they are not published. The conversions are published for Kibana in [`kibana/generated/x-pack-esql/definition/implicit_union_casts.json`](https://github.com/elastic/elasticsearch/blob/main/docs/reference/query-languages/esql/kibana/generated/x-pack-esql/definition/implicit_union_casts.json) as entries `{ function, inputType, unionType }`: an entry applies when its function is called on a field whose original types are `inputType` (`aggregate_metric_double`) and one or more numeric types (`byte`, `short`, `integer`, `long`, `unsigned_long`, `half_float`, `float`, `double`, `scaled_float`), and nothing else; the field is then read as `unionType`. To regenerate, run:

```
./gradlew :x-pack:plugin:esql:test --tests org.elasticsearch.xpack.esql.analysis.ImplicitUnionCastKibanaDefinitionTests
```

### Profile response schema

The generated draft-7 schema for the ES|QL profile response is published for Kibana in
[`kibana/generated/x-pack-esql/definition/profile/esql_profile.schema.json`](https://github.com/elastic/elasticsearch/blob/main/docs/reference/query-languages/esql/kibana/generated/x-pack-esql/definition/profile/esql_profile.schema.json).
To regenerate it after you change a `PROFILE_SCHEMA` definition or add an operator status (see `EsqlProfileSchemaRegistry`), run:

```
./gradlew :x-pack:plugin:esql:profile-schema:updateProfileSchema
```

### Arrow response schemas

The [Arrow reference](esql-arrow.md) is generated by `ArrowDocsSupport` when `ArrowResponseTests` completes,
using the same write/assert callbacks as the function docs. It reads the existing runtime formatters and shared field construction.
After changing an Arrow formatter or adding an output type, run:

```sh
./gradlew :x-pack:plugin:esql:test --tests 'org.elasticsearch.xpack.esql.formatter.arrow.ArrowResponseTests'
```

This updates `_snippets/generated/x-pack-esql/syntax/arrow-types.md` through the existing snippet generation pipeline.
CI compares the generated Markdown with the committed snippet.
The detailed mappings embed Arrow Java `Schema.toJson()` output using `{schema} arrow-json`; update the
generator, not the generated snippet, if the schema presentation changes.

### Reserved keywords

The reserved-keyword list is generated from identifier-shaped literals in `EsqlBaseLexer.VOCABULARY` by `ReservedKeywordsDocsTests`. Tokens whose ANTLR literal is missing (for example `STATS`) are recovered by lexing the symbolic name. To regenerate:

```
./gradlew :x-pack:plugin:esql:test --tests org.elasticsearch.xpack.esql.ReservedKeywordsDocsTests
```

The snippet is written to [`_snippets/generated/x-pack-esql/syntax/reserved-keywords.md`](https://github.com/elastic/elasticsearch/blob/main/docs/reference/query-languages/esql/_snippets/generated/x-pack-esql/syntax/reserved-keywords.md) and included from [Identifiers](esql-syntax.md#esql-identifiers).

### DEDUP unsupported types

The types `DEDUP` rejects are generated from `DataType.isGroupable()` by `DedupUnsupportedTypesDocsTests`. Types that cannot appear as a `DEDUP` column (widened numerics, `unsupported`, `object`, `_doc`, partial aggregates, time-series metadata) are left out. To regenerate:

```
./gradlew :x-pack:plugin:esql:test --tests org.elasticsearch.xpack.esql.DedupUnsupportedTypesDocsTests
```

The snippet is written to [`_snippets/generated/x-pack-esql/syntax/dedup-unsupported-types.md`](https://github.com/elastic/elasticsearch/blob/main/docs/reference/query-languages/esql/_snippets/generated/x-pack-esql/syntax/dedup-unsupported-types.md) and included from the [`DEDUP`](commands/dedup.md) limitations.

## Understand how generated content works

There are four overlapping mechanisms for generating the content:
* The `AbstractFunctionTestCase` class generates the content for all the functions and most operators.
  This class makes use of the `DocsV3Support` class to generate the content.
  It uses the `@FunctionInfo` and `@Param` annotations on function and operator classes to know what content should be generated.
  All tests that extend this class will automatically generate the content for the functions they test.
  They also write the `applies_to` at the top of each function page's front matter, below a `#` comment that marks it as generated.
  The rest of the page is hand-written, and the tests leave it alone.
* Some operators do not have a clear class or test class, and so the content is generated by custom
  tests that do not extend the `AbstractOperatorTestCase` class. See, for example, operators such as `Cast ::`,
  which uses `CastOperatorTests` to call directly into the `DocsV3Support` class to generate the content.
* Commands do not have dedicated classes or test classes with annotation that can be used.
  For this reason, the command documentation is generated by the `CommandDocsTests` class.
  Currently, this only covers tested examples used in the documentation, and all other commands
  content is static.
  Since there are no annotations to mark which examples to use, the command documentation
  relies on the docs author providing the knowledge of which examples to use by creating subdirectories
  and examples files that match the csv-spec files and tags to include.
* Reserved keywords are generated by `ReservedKeywordsDocsTests` from identifier-shaped
  literals in `EsqlBaseLexer.VOCABULARY`. The snippet is included from the
  [Identifiers](esql-syntax.md#esql-identifiers) section.

To help differentiate between the static and generated content, the generated content is prefixed with a comment:
```
% This is generated by ESQL's AbstractFunctionTestCase. Do no edit it. See ../README.md for how to regenerate it.
```

## Docs checks

These checks fail the build when the ES|QL docs drift from the code or break their own rules.
Docs-only PRs run only the `docs-check` pipeline, so the checks in the `:x-pack:plugin:esql` test task don't run on them.
Those checks run on PRs that change code, and on `main` after merge.

| Check | What it catches | How to run it |
| --- | --- | --- |
| `ListAppliesToDocsTests` | A list entry in `_snippets/lists/` that has no tag or doesn't match the page it links to. It also catches a broken link or anchor and an include that doesn't resolve. See [Update list files](#update-list-files). Runs in `docs-check`. | `./gradlew :docs:test` |
| Generated content in assert mode | Committed generated snippets that are out of date with the code. In CI the ES\|QL tests run with `generateDocs=assert` instead of writing the files. See [Regenerate content](#regenerate-content). | Regenerate locally, then commit the files |
| `check-esql-generated-headers.sh` | A Markdown file without the "This is generated by ESQL" header in a directory the tests regenerate. The tests delete such files on the next run. Runs as a GitHub Actions workflow on PRs that touch `_snippets/`. | `.ci/scripts/check-esql-generated-headers.sh` |
| `FileDataSourceValidatorDocCoverageTests` | A dataset setting the code accepts that has no entry and no `%` comment in `esql-data-federation-dataset-settings.md`. | `./gradlew :x-pack:plugin:esql:test --tests "*FileDataSourceValidatorDocCoverageTests"` |
| `AbstractDataSourceSettingsDocCoverageTests` subclasses | A data source setting the provider accepts that has no entry in its section of `esql-data-federation-data-source-settings.md`. `S3DataSourceSettingsDocCoverageTests` is the first subclass. | Run the provider module's test task |

## Generate PromQL definitions

PromQL reference documentation is auto-generated and stored in:
```
docs/reference/query-languages/promql/_snippets/generated/x-pack-esql/functions/    # function markdown snippets: per-function pages, per-category lists, and the "Not supported yet" list
docs/reference/query-languages/promql/_snippets/generated/x-pack-esql/operators/    # operator markdown snippets: per-operator pages, per-category lists, and the "Not supported yet" list
docs/reference/query-languages/promql/kibana/generated/x-pack-esql/                 # Kibana definition JSON files for functions and operators
```
For functions, the descriptions, examples, and "Differences from Prometheus" notes (`stdDivergence`) come from each function's `PromqlFunctionDefinition` (see `PromqlBuiltinFunctionDefinitions` and the `PROMQL_DEFINITION` fields on the individual function classes). For operators, the same metadata (plus the documentation category and per-operator stack availability) comes from `OPERATOR_DEFS` in `PromqlDocsSupport`, because operators have no runtime registry. Edit those sources rather than the generated files.

The hand-written hub pages (`promql/functions.md`, `promql/operators.md`) and the per-category wrapper pages (`promql/functions/<category>.md`, `promql/operators/<category>.md`) include the generated snippets; update them by hand when adding a category.

For PromQL function and operator documentation, see: https://prometheus.io/docs/prometheus/latest/querying/functions/ and https://prometheus.io/docs/prometheus/latest/querying/operators/

To regenerate these files, run:

```bash
./gradlew :x-pack:plugin:esql:test --tests "PromqlKibanaDefinitionGeneratorTests"
```
Locally this writes the generated files straight into the directories above (`generateDocs=write`). In CI the same test runs with `generateDocs=assert` and fails if the committed files are out of date, so commit the regenerated files.

## Elastic docs resources

- [How to contribute to Elastic docs](https://www.elastic.co/docs/contribute-docs)
- [Elastic markdown syntax reference](https://www.elastic.co/docs/contribute-docs/syntax-quick-reference)
- [Docs tools](https://www.elastic.co/docs/contribute-docs/tools)
- [Elastic docs skills for coding agents](https://github.com/elastic/elastic-docs-skills)
