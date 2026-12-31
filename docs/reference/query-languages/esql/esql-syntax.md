---
applies_to:
  stack:
  serverless:
navigation_title: "Basic syntax"
mapped_pages:
  - https://www.elastic.co/guide/en/elasticsearch/reference/current/esql-syntax.html
---

# Basic {{esql}} syntax [esql-syntax]

## Query structure [esql-basic-syntax]

An {{esql}} query can optionally start with [query directives](/reference/query-languages/esql/directives/directives.md) to define query settings and general behavior. After any directives, a query is composed of a [source command](/reference/query-languages/esql/esql-commands.md) followed by an optional series of [processing commands](/reference/query-languages/esql/esql-commands.md), separated by a pipe character: `|`. For example:

```esql
query-directive
source-command
| processing-command1
| processing-command2
```

For example, this query sets the `time_zone` directive, then retrieves and filters logs:

```esql
SET time_zone = "America/New_York";
FROM logs
| WHERE host.name == "my-host"
| KEEP @timestamp, host.name, message
```

The result of a query is the table produced by the final processing command.

For an overview of all supported commands, functions, and operators, refer to [Commands](/reference/query-languages/esql/esql-commands.md) and [Functions and operators](/reference/query-languages/esql/esql-functions-operators.md).

::::{note}
For readability, this documentation puts each processing command on a new line. However, you can write an {{esql}} query as a single line:

```esql
SET time_zone = "America/New_York"; FROM logs | WHERE host.name == "my-host" | KEEP @timestamp, host.name, message
```

::::

::::{note}
In many cases, the {{esql}} optimizer makes the exact order of processing commands irrelevant. For example, the following two queries are optimized and executed the same:

```esql
FROM idx | EVAL x = 2*y | WHERE y > 0
```

```esql
FROM idx | WHERE y > 0 | EVAL x = 2*y
```

::::



### Identifiers [esql-identifiers]

Identifiers need to be quoted with backticks (```) if:

* they don’t start with a letter, `_` or `@`
* any of the other characters is not a letter, number, or `_`
* they clash with a [reserved keyword](#esql-reserved-keywords), including when that word is a segment of a dotted name

For example:

```esql
FROM index
| KEEP `1.field`
```

`in` is the `IN` operator, so a dotted name such as `field.in.other` must be quoted:

```esql
FROM index
| WHERE `field.in.other` == "value"
```

Quoting with backticks always works, even when it is not required.

When referencing a function alias that itself uses a quoted identifier, the backticks of the quoted identifier need to be escaped with another backtick. For example:

```esql
FROM index
| STATS COUNT(`1.field`)
| EVAL my_count = `COUNT(``1.field``)`
```

#### Names starting with `_` [esql-underscore-names]

Column names that start with `_` are reserved for columns that {{esql}} provides itself. These include [metadata fields](/reference/query-languages/esql/esql-metadata-fields.md) such as `_index`, `_id`, and `_score`, and columns that commands add, such as the `_fork` column of [`FORK`](/reference/query-languages/esql/commands/fork.md). Avoid giving your own columns names that start with `_`. Such a column can clash with an internal column, either one that exists today or one that a later version adds. Fields in your indices whose names start with `_` can clash in the same way.

Assigning to an internal column, as in `EVAL _score = ...`, doesn't update it. It defines a new column with that name after the existing ones, which replaces the internal column. Use a different name for your own value.

#### Reserved keywords [esql-reserved-keywords]

{{esql}} keywords are case-insensitive, so `in`, `IN`, and `In` are the same token.

These words are not reserved in every command. They are treated as keywords only in the corresponding context. If you use one as an identifier or as a segment of a dotted name, quote it with backticks. Quoting always works.

::::{dropdown} Reserved keywords
:::{include} _snippets/generated/x-pack-esql/syntax/reserved-keywords.md
:::
::::


### Literals [esql-literals]

{{esql}} currently supports numeric and string literals. String literals can also be implicitly converted to other types such as dates, IPs, and versions. Refer to [Implicit casting](/reference/query-languages/esql/esql-implicit-casting.md) for details.


#### String literals [esql-string-literals]

A string literal is a sequence of unicode characters delimited by double quotes (`"`).

```esql
// Filter by a string value
FROM index
| WHERE first_name == "Georgi"
```

If the literal string itself contains quotes, these need to be escaped (`\"`). In a string delimited by single double quotes, the special characters CR, LF and TAB can be provided with the usual escaping: `\r`, `\n`, `\t`, respectively. Such a string cannot contain a raw line break.

{{esql}} also supports the triple-quotes (`"""`) delimiter, for convenience:

```esql
ROW name = """Indiana "Indy" Jones"""
```

Triple-quoted strings are raw: backslashes are not interpreted as escapes, so `\n` stays a backslash followed by an `n`.

{applies_to}`stack: ga 9.7+` {applies_to}`serverless: ga` They can span several lines, and the line breaks become part of the string. This is convenient for multi-line patterns, scripts or prompts.

```esql
ROW pattern = """first line
second line"""
```

#### Numerical literals [esql-numeric-literals]

The numeric literals are accepted in decimal and in the scientific notation with the exponent marker (`e` or `E`), starting either with a digit, decimal point `.` or the negative sign `-`:

```sql
1969    -- integer notation
3.14    -- decimal notation
.1234   -- decimal notation starting with decimal point
4E5     -- scientific notation (with exponent marker)
1.2e-3  -- scientific notation with decimal point
-.1e2   -- scientific notation starting with the negative sign
```

The integer numeric literals are implicitly converted to the `integer`, `long` or the `double` type, whichever can first accommodate the literal’s value.

The floating point literals are implicitly converted the `double` type.

To obtain constant values of different types, use one of the numeric [conversion functions](/reference/query-languages/esql/functions-operators/type-conversion-functions.md).


### Cast operator (`::`) [esql-cast-operator]

The `::` operator provides a concise syntax for type conversion, as an alternative to the `TO_<type>` [conversion functions](/reference/query-languages/esql/functions-operators/type-conversion-functions.md):

:::{include} _snippets/generated/x-pack-esql/operators/examples/cast.md
:::

For the full list of supported types, refer to [Cast (`::`)](/reference/query-languages/esql/functions-operators/operators.md#esql-cast-operator).


### Comments [esql-comments]

{{esql}} uses C++ style comments:

* double slash `//` for single line comments
* `/*` and `*/` for block comments

```esql
// Query the employees index
FROM employees
| WHERE height > 2
```

```esql
FROM /* Query the employees index */ employees
| WHERE height > 2
```

```esql
FROM employees
/* Query the
 * employees
 * index */
| WHERE height > 2
```


### Timespan literals [esql-timespan-literals]

Datetime intervals and timespans can be expressed using timespan literals. Timespan literals are a combination of a number and a temporal unit. The supported temporal units are listed in [time span unit](/reference/query-languages/esql/esql-time-spans.md#esql-time-spans-table). More examples of the usages of time spans can be found in [Use time spans in ES|QL](/reference/query-languages/esql/esql-time-spans.md).

Timespan literals are not whitespace sensitive. These expressions are all valid:

* `1day`
* `1 day`
* `1       day`


### Function named parameters [esql-function-named-params]

Some functions like [match](/reference/query-languages/esql/functions-operators/search-functions/match.md) use named parameters to provide additional options.

Named parameters allow specifying name value pairs, using the following syntax:

`{"option_name": option_value, "another_option_name": another_value}`

Valid value types are strings, numbers and booleans.

An example using [match](/reference/query-languages/esql/functions-operators/search-functions/match.md):

```console
POST /_query
{
"query": """
FROM library
| WHERE match(author, "Frank Herbert", {"minimum_should_match": 2, "operator": "AND"})
| LIMIT 5
"""
}
```
% TEST[setup:library]

You can also use [query parameters](/reference/query-languages/esql/esql-rest.md#esql-rest-params) in function named parameters:

```console
POST /_query
{
"query": """
FROM library
| EVAL year = DATE_EXTRACT("year", release_date)
| WHERE page_count > ? AND match(author, ?, {"minimum_should_match": ?})
| LIMIT 5
""",
"params": [300, "Frank Herbert", 2]
}
```
% TEST[setup:library]

## Syntax conventions [esql-syntax-conventions]

The reference pages for [commands](/reference/query-languages/esql/esql-commands.md) and [functions and operators](/reference/query-languages/esql/esql-functions-operators.md) describe syntax with the following notation.

| Notation | Meaning |
| --- | --- |
| `UPPERCASE` | A keyword or a function name. Type it as shown. Keywords are case-insensitive. |
| `lowercase` or `<name>` | A placeholder. Replace it with your own value, such as a column name or a literal. |
| `[ ]` | An optional part. Don't type the brackets. |
| `/` | A choice between alternatives, such as `[ASC/DESC]`. Type one of them. |
| `...` or `[ ]*` | The preceding item can repeat. Don't type the dots or the asterisk. |
| A leading `...` | The commands that come earlier in the query. |

For example, this is the syntax of the [`ROUND`](/reference/query-languages/esql/functions-operators/math-functions/round.md) function:

```esql
ROUND(number[, decimals])
```

`number` is required and `decimals` is optional, so you can call `ROUND` with one or two arguments:

```esql
ROW height = 1.756
| EVAL rounded = ROUND(height), one_decimal = ROUND(height, 1)
```

:::{note}
Type other punctuation as shown, such as parentheses, commas, quotes, and curly braces.
Some syntax also uses literal square brackets.
For example, [`ROW`](/reference/query-languages/esql/commands/row.md) uses them to create a column with multiple values.
The page says so when brackets are part of the syntax.
:::

Function and operator pages also show a syntax diagram.
Read it from left to right.
A path that bypasses an item means the item is optional.
A path that loops back means the item can repeat.
