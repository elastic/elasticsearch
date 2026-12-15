```yaml {applies_to}
serverless: ga
stack: ga
```

`ENRICH` enables you to add data from existing indices as new columns using an
enrich policy.

::::{tip}
Consider using `LOOKUP JOIN` instead of `ENRICH` for your use case.

Learn more:

- [`LOOKUP JOIN` overview](/reference/query-languages/esql/esql-lookup-join.md)
- [`LOOKUP JOIN` command reference](/reference/query-languages/esql/commands/lookup-join.md)
::::

## Syntax

```esql
ENRICH [mode:]policy [ON match_field] [WITH [new_name1 = ]field1, [new_name2 = ]field2, ...]
```

## Parameters

`policy`
:   The name of the enrich policy.
    You need to [create](/reference/query-languages/esql/esql-enrich-data.md#esql-set-up-enrich-policy)
    and [execute](/reference/query-languages/esql/esql-enrich-data.md#esql-execute-enrich-policy)
    the enrich policy first.

`mode`
:   The mode of the enrich command in cross cluster {{esql}}: `_coordinator` or `_remote`.
    Prefix the policy name with the mode and a colon, for example `_coordinator:hosts`.
    See [enrich across clusters](/reference/query-languages/esql/esql-cross-clusters.md#ccq-enrich).

`match_field`
:   The match field. `ENRICH` uses its value to look for records in the enrich
    index. If not specified, the match will be performed on the column with the same
    name as the `match_field` defined in the [enrich policy](/reference/query-languages/esql/esql-enrich-data.md#esql-enrich-policy).

`fieldX`
:   The enrich fields from the enrich index that are added to the result as new
    columns. Each field must be a leaf field listed in the enrich policy. Refer to
    [Limitations](#esql-enrich-limitations).
    If a column with the same name as the enrich field already exists, the
    existing column will be replaced by the new column. If not specified, each of
    the enrich fields defined in the policy is added.
    A column with the same name as the enrich field will be dropped unless the
    enrich field is renamed.

`new_nameX`
:   Enables you to change the name of the column that's added for each of the enrich
    fields. Defaults to the enrich field name.
    If a column has the same name as the new name, it will be discarded.
    If a name (new or original) occurs more than once, only the rightmost duplicate
    creates a new column.

## Description

`ENRICH` enables you to add data from existing indices as new columns using an
enrich policy.
Refer to [Data enrichment](/reference/query-languages/esql/esql-enrich-data.md)
for information about setting up a policy.

:::{image} /reference/query-languages/images/esql-enrich.png
:alt: esql enrich
:::

::::{tip}
Before you can use `ENRICH`, you need to [create and execute an enrich policy](/reference/query-languages/esql/esql-enrich-data.md#esql-set-up-enrich-policy).
::::

In case of name collisions, the newly created columns will override existing columns.

## Limitations [esql-enrich-limitations]

A mapped field is either an [object field](/reference/elasticsearch/mapping-reference/object.md) or a leaf field.
An object field is a container: it has `properties` (subfields) and no value of its own.
A leaf field is a subfield that holds a value and has a mapping `type`, such as `keyword` or `long`.
`ENRICH` adds a column only for each leaf field.
If the policy lists an object field and you run `ENRICH ... WITH` that field, the query fails with a `verification_exception` that the enrich field is not found in the policy.
List each leaf field in the policy instead.
The ingest [enrich processor](/reference/ingest-processor/enrich-processor.md) can copy an object field as a whole, including its leaf fields.

An enrich policy cannot traverse a [`nested`](/reference/elasticsearch/mapping-reference/nested.md) field. {{esql}} also does not support the `nested` field type. Refer to [{{esql}} limitations](/reference/query-languages/esql/limitations.md#_unsupported_types).

## Examples

The following examples show common `ENRICH` patterns.

### Use the default match field

`ENRICH` looks for records in the [enrich index](/reference/query-languages/esql/esql-enrich-data.md#esql-enrich-index)
using the `match_field` defined in the [enrich policy](/reference/query-languages/esql/esql-enrich-data.md#esql-enrich-policy).
The input table must have a column with the same name (`language_code` in this example):

:::{include} ../../generated/x-pack-esql/commands/examples/enrich.csv-spec/enrich.md
:::

### Match on a different field using ON

To use a column with a different name than the `match_field` defined in the
policy as the match field, use `ON <column-name>`:

:::{include} ../../generated/x-pack-esql/commands/examples/enrich.csv-spec/enrich_on.md
:::

### Select specific enrich fields using WITH

By default, each of the enrich fields defined in the policy is added as a
column. To explicitly select the enrich fields that are added, use
`WITH <field1>, <field2>, ...`:

:::{include} ../../generated/x-pack-esql/commands/examples/enrich.csv-spec/enrich_with.md
:::

### Rename enrich fields using WITH

Rename the columns that are added using `WITH new_name=<field1>`:

:::{include} ../../generated/x-pack-esql/commands/examples/enrich.csv-spec/enrich_rename.md
:::
