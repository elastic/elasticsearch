The `DECISION` command asks a model one or more questions about each row. It
sends each row to an inference endpoint and appends one answer column for each
question. Use it to classify, score, or flag rows by their meaning, for example
to label support tickets or to flag unhappy customers.

## Syntax

```esql
DECISION <name> = <question> [, <name> = <question>, ...]
  ON <input> [, <input>, ...]
  WITH { "inference_id": "<id>" [, <options>] }
```

## Parameters

`name`
:   (Required) The name of the answer column. If the name matches an existing
    column, the answer column replaces it. Each question needs its own name.

`question`
:   (Required) One of the following. The answer type depends on the question:

    | Question | Answer column |
    | --- | --- |
    | `PREDICATE("<question>")` | `double` between `0` and `1`: the probability that the answer is yes. |
    | `CHOICE("<question>", ["<a>", "<b>", ...])` | `keyword`: the chosen value. |
    | `SCORE("<question>", ["<low>", ..., "<high>"])` | `double`: a score from the ordered levels. |

    For `CHOICE` and `SCORE`, you can describe each value by passing a map
    instead of a list, for example
    `{"billing": "Charges and invoices", "other": null}`.

`input`
:   (Required) One or more columns or expressions the model reads, for example
    `subject` or `published = TO_STRING(year)`. A value that isn't a string is
    converted to one. A single input is sent as text. Several inputs are sent
    as a JSON object keyed by their names, with `null` for a missing value. A
    row whose inputs are all `null` or blank gets `null` answers and isn't
    sent.

## WITH options

`inference_id`
:   (Required) The ID of the
    [inference endpoint](docs-content://explore-analyze/elastic-inference/inference-api.md)
    to ask. It must use the `decision` task type.

`confidence`
:   (Optional) If `true`, adds a `<name>_confidence` column for each `CHOICE`
    and `SCORE` question, with the model's confidence in its answer. A
    `PREDICATE` is already a probability, so it gets no confidence column. A
    confidence column can't have the name of a question or an existing column.
    Defaults to `false`.

`timeout`
:   (Optional) Timeout for each inference request (for example, `"30s"`). It
    applies to each request, not to the whole query. Defaults to 30 seconds.

## Description

`DECISION` preserves the existing columns and appends the answer columns, so
you can filter, sort, or aggregate on the answers like any other column:

```esql
| DECISION urgent = PREDICATE("Is this urgent?") ON subject WITH { "inference_id": ".jina-decision-v1_decision" }
| WHERE urgent > 0.9
```

All the questions of one `DECISION` go in the same request for a row, so extra
questions don't add requests. Use one command for several questions about the
same input.

`DECISION` sends one request per row, so the cost grows with the number of
rows that reach it. Filter, sort, or [`SAMPLE`](/reference/query-languages/esql/commands/sample.md)
the rows before the command, and limit them with `LIMIT`.

`DECISION` processes at most `esql.command.decision.limit` rows, `1000` by
default. Rows past the limit are dropped from the results, without a warning,
so an aggregation after `DECISION` only sees the rows that remain. To choose
which rows are processed, filter, sort, or sample them before `DECISION`. A smaller `LIMIT` in the query lowers the cap, even when it comes
after the command. A larger one doesn't raise it.

If an inference request fails, the query doesn't fail. The rows in that request
get `null` answers, and the query returns a warning.

## Requirements

### Inference endpoints

`DECISION` needs an inference endpoint with the `decision` task type. On the
[Elastic Inference Service (EIS)](docs-content://explore-analyze/elastic-inference/eis.md#decision-on-eis),
the preconfigured `.jina-decision-v1_decision` endpoint answers text questions.
You can also create your own decision endpoint. `DECISION` sends the questions
with each request, so the endpoint doesn't need stored questions.

On hosted and self-managed deployments, calling an inference endpoint requires
an [Enterprise subscription](https://www.elastic.co/subscriptions).

In a [cross-cluster query](/reference/query-languages/esql/esql-cross-clusters.md#ccq-inference-endpoints),
`DECISION` runs on the cluster that receives the query. The inference endpoint
must exist there, even when the documents come from a remote cluster.

## Resource controls

| Setting | Default | Purpose |
| --- | --- | --- |
| `esql.command.decision.enabled` | `true` | Controls whether the command is available. |
| `esql.command.decision.limit` | `1000` | Sets the maximum number of rows the command processes. Rows past the limit are dropped from the results. A smaller `LIMIT` after the command lowers it. |

`DECISION` sends at most 20 requests at a time for each query.

## Examples

The following examples use columns from a `books` index.

### Ask one question

Add the probability that a book is a fantasy book:

:::{include} ../../generated/x-pack-esql/commands/examples/decision.csv-spec/decisionSingleQuestionForDocs.md
:::

### Ask several questions

Ask a yes/no question, a multiple-choice question, and a score question about
the same input in one command:

:::{include} ../../generated/x-pack-esql/commands/examples/decision.csv-spec/decisionSeveralQuestionsForDocs.md
:::

### Read several inputs

List several inputs to give the model more to go on. Name an expression with
`name = expression`:

:::{include} ../../generated/x-pack-esql/commands/examples/decision.csv-spec/decisionSeveralInputsForDocs.md
:::

### Add confidence columns

Set `"confidence": true` to see how sure the model is of each `CHOICE` and
`SCORE` answer:

:::{include} ../../generated/x-pack-esql/commands/examples/decision.csv-spec/decisionConfidenceForDocs.md
:::

### Aggregate on the answers

Limit the rows first, then group by an answer:

:::{include} ../../generated/x-pack-esql/commands/examples/decision.csv-spec/decisionThenStatsForDocs.md
:::
