# Covering arrays

Instructions for changing the generator `CoveringArray`, writing a test built on it, or extending the reference suite in `server/src/test/java/org/elasticsearch/index/mapper/coveringarray/`. What a covering array is and how the generator builds one is in the `CoveringArray` javadoc; what the reference suite checks is in its `package-info.java`.

Use a covering array only when the behaviour depends on many settings that interact and the test can predict the correct result for every combination of them.

## Generator

- `CoveringArray` implements the algorithm only and imports nothing from `org.elasticsearch`. Meet a new need by passing something in (a parameter, a constraint), never by adding an Elasticsearch concept to the generator.
- The constraint is also called on partial rows. A parameter not assigned yet is missing from the map, so `get` returns null: treat null as "not decided yet" and return false only when values already assigned conflict.
- Put the parameters the constraint reads first in the list; it keeps partial rows satisfiable early and the array small.
- `Row.get` throws on a name that is not a parameter, so a misspelt name fails at once; read values through it, not through `values()`.
- Rows depend only on the parameters, the strength and the constraint, never on the test seed, so a row keeps its name across runs. Adding a parameter or a value, or changing the algorithm, changes most row names.
- After changing the generator, run `./gradlew :test:framework:test --tests org.elasticsearch.test.coveringarray.CoveringArrayTests`, then the reference suite.

## Rules for a covering-array test

Tables and columns:
- A parameter that decides which other parameters exist, or replaces the prediction rules for most rows, splits the test into tables: one per value, each with its own parameter list. In the reference suite these are the index mode and the source mode. Every row starts with these values, so the test name states them.
- Every other parameter that needs a new index is a column.
- A parameter that only changes how a built index is read (reader kind, extract preference, a query option) is not a column: the oracle that reads runs every value against each row's index and names the value in its assertion messages.
- One constraint serves every table; a check that depends on the mode takes the mode as an argument.

What a table may contain:
- Every row must produce a working index: a row whose index cannot be created checks nothing, yet counts as covering every combination in it.
- Remove from a parameter a value the table always rejects; remove from the table a parameter that does not exist in it or is left with one value. Exclude with the constraint only a value rejected together with another parameter's value, such as a mapping parameter on a type that does not support it.
- Never use the constraint to hide a bug or to skip combinations that are hard to predict: an excluded combination is never tested. Do not add rows that assert a rejection; the mapper's own unit tests do that.
- What a table contains follows what the index accepts, the same for every oracle; no oracle removes a parameter or value for its own reasons. A value one oracle cannot check yet stays in the table, and that oracle is muted for the rows holding it. The tests have no `assumeTrue` or `assumeFalse`.

Values:
- List every value ES accepts. Use real values (`field.ignore_above=3`, not `small`); name the remaining non-ES values after what they mean (`segments=merged`).
- Give a parameter `ABSENT` (left out of the mapping) only when leaving it out behaves unlike each of its values, as a field parameter that otherwise takes an index setting does; not when its default is one of its values.
- A parameter set both on the field and on the index is two columns, named after where each is set: `field.ignore_malformed` and `index.ignore_malformed`.

Test classes:
- One test instance per row: a `@ParametersFactory(argumentFormatting = "%s")` method returns each `Row` as the only constructor argument, so the test name is the row.
- Read the strength from the system property `tests.covering.strength`; `ReproduceInfoPrinter` adds it to the `REPRODUCE WITH` line. A row name exists only at the strength that generated it.
- Name the input (document shape and source) in assertion messages; the row name only identifies the configuration.
- Send each input on its own, never in a batch with other inputs: one input that makes a code path refuse the batch hides what the path did with the others.
- A class with more than one test method per row sets `@TestCaseOrdering(TestCaseOrdering.AlphabeticOrder.class)`, so tests run one method after the other. When methods are interleaved, the JUnit adapter goes through every test of every other started method each time a test starts, which took minutes at 60,000 tests.
- Do not add the input (the shape) as a second test parameter, and do not exclude tests of these classes with a test filter in a build script: both make the runner go through all tests of the class once per excluded test. A mute in `muted-tests.yml` is also such a filter and has the same cost per muted test; it is accepted because a mute is temporary and selects few tests.

## The reference suite

- `CoveringArrayParameters` holds the tables and parameters: `INDEX_MODES` (each mode, with each source mode it supports, is a table), `COMMON` (parameters every mode accepts), `STRICT_COLUMNAR` (parameters only strict columnar modes accept), `of(indexMode)` (combines the lists a mode accepts and removes the values it rejects), the constraint `typeAcceptsParameters`, and `rows()`.
- One test class per oracle: `SourceRoundTripCoveringArrayTests`, `BlockLoaderCoveringArrayTests`, `BatchPathParityCoveringArrayTests`. Every class runs `CoveringArrayParameters.rows()`, so a row has the same name in every class. The parity class has one test method per document shape (`testBatchPathParitySingle`, `testBatchPathParityArray`, ...), so one shape can be muted for a row; the two read classes have one test method per row.
- Shared code is in helpers the classes call, not in a base class: `CoveringArrayField`, `CoveringArrayIndex`, `CoveringArrayDocuments`. No class depends on a test class.

To add:
- **A parameter:** put it in `COMMON` only if every mode accepts it, otherwise in the list of the modes that do. Write it in `CoveringArrayIndex.settings()` or `mapping()`. Add a constraint check only if the mapping parser rejects it on some type. Update every prediction it changes (`CoveringArrayDocuments.outcome()`, the source and block predictions), or say in a comment why it changes none.
- **A field type:** the `type` values, type sets and constraint in `CoveringArrayParameters`, the type set `NUMERIC_TYPES` in `CoveringArrayDocuments` (it decides the `as_string` shape), and the `switch (type)` methods in `CoveringArrayDocuments` (`randomValue`, `edgeValues`), `CoveringArrayField` (`nullValue`, `canonical`) and `BlockLoaderCoveringArrayTests` (`blockScalar`).
- **A document shape:** add it to `SHAPES` and to the switch in `input()` in `CoveringArrayDocuments`, and add a test method `testBatchPathParity<Shape>` to the parity class; a shape without one fails every parity test of the rows that send it. If only some rows send the shape, add it to `SHAPES_OF_SOME_ROWS` there.
- **An index mode:** add it to `INDEX_MODES` and give it a case in `of()`; stack it on an existing case only if it takes exactly the same parameters and values. The predictions assume strict columnar; check each one against the new mode.
- **An oracle:** a new class whose name ends in `CoveringArrayTests`, with a parameters factory returning `CoveringArrayParameters.rows()`; the `coveringArrayTest` task in `server/build.gradle` selects classes by that suffix. Annotate it with `@TestMethodProviders(CoveringArrayTestMethods.class)`, which leaves out the two test methods such a class inherits from `FieldTypeTestCase` (`testFieldHasValue*`): they check nothing about a row and would run once per row.

## Running and muting

- `./gradlew coveringArrayTest` runs only these suites (registered in `server/build.gradle`); `-Dtests.covering.strength=N` and `-Dtests.iters=N` work as on `:server:test`. CI runs them through `:server:test`.
- Under `-Dtests.iters` the classes have no tests unless `-Dtests.covering.strength` is given (`CoveringArrayParameters.rows()`): the pull request flakiness job runs every test of a changed class 100 times, which at strength 4 neither fits in the test heap nor finishes in time. To repeat rows, pass the strength too: `-Dtests.covering.strength=4 -Dtests.iters=N`. With only a class filter and no strength, `-Dtests.iters` runs nothing and the build still succeeds.
- Unlike `:server:test`, `coveringArrayTest` runs without the entitlement agent, which Gradle attaches only to the tasks `test` and `internalClusterTest` (`ElasticsearchTestBasePlugin.TEST_TASKS_WITH_ENTITLEMENTS`).
- Rerun a failing row with its `REPRODUCE WITH` line. A `--tests` filter on a method needs a trailing `*`, because the row follows the method name: `--tests 'org.elasticsearch.index.mapper.coveringarray.BlockLoaderCoveringArrayTests.testBlockLoader*'`.
- When `--tests` is given, `:server:test` skips every covering-array class that no pattern names by its package or class before the first `*` (`server/build.gradle`). A pattern with a leading wildcard such as `*.FooTests` would otherwise discover every row and exclude it one test at a time, which takes hours. So `--tests '*CoveringArrayTests'` matches no test and fails locally with "No tests found"; name the package or class, or run `coveringArrayTest`.
- `-Ptests.mutes.enabled=false` runs muted rows without editing `muted-tests.yml`.
- Mute rows with a pattern over column values, which matches at any strength and survives row changes. `*` is the only wildcard, and the mute covers the whole test method for those rows: one document shape in the parity class, every shape in the two read classes. End the pattern with `*}`: under `-Dtests.iters` the test name gains ` seed=[...]` before the closing brace, and a pattern ending in a column value then matches nothing:
  ```yaml
  - class: org.elasticsearch.index.mapper.coveringarray.BatchPathParityCoveringArrayTests
    method: "testBatchPathParityUnmappedEmptyObjectSibling {*root_dynamic=strict,*subobject_dynamic=none,*}"
    issue: https://github.com/elastic/elasticsearch/issues/...
  ```
- To disable the suite in CI, mute each class with `tasks: [":server:test"]`; `coveringArrayTest` ignores that mute.
- A class with every row muted fails locally with "No tests found" through `:server:test`; that is the mute, not a broken test (root `AGENTS.md`, "Debugging Missing Tests").

## When a row fails

- Check the prediction first: the predictions re-implement the behaviour under test. Find the code that decides the behaviour, or reproduce the failure outside the covering array.
- A wrong prediction is fixed, with that code as the evidence. A product bug is reported and its rows muted with the issue; the fix PR removes the mute.
- Mute only rows a run showed failing, never rows predicted to fail. Never skip a failure in code or exclude it with the constraint.
