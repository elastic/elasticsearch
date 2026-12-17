/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
parser grammar Join;

// `LEFT JOIN` is short for `LEFT OUTER JOIN`, and a bare `JOIN` for `INNER JOIN`.
joinCommand
    : type=(JOIN_LOOKUP | DEV_JOIN_RIGHT) JOIN lookupJoinTarget joinCondition
    | type=DEV_JOIN_LEFT DEV_JOIN_OUTER? JOIN subqueryJoinTarget joinCondition
    | type=DEV_JOIN_INNER JOIN subqueryJoinTarget joinCondition
    | type=DEV_JOIN_BARE subqueryJoinTarget joinCondition
    ;

// A bare index pattern is shorthand for a subquery that only reads it: `JOIN x` is the same as `JOIN (FROM x)`. As with
// FROM, x can name an index, alias, data stream, view, dataset or named subquery. Unlike FROM, x is one name, not a list:
// LogicalPlanBuilder rejects a quoted list, and joining more than one takes a subquery.
subqueryJoinTarget
    : subquery
    | indexPattern
    ;

lookupJoinTarget
    // Cannot use UNQUOTED_IDENTIFIER for the qualifier because the lexer will confuse it with an UNQUOTED_SOURCE; would
    // require pushing a mode to the lexer to disambiguate.
    : {this.isDevVersion()}? index=indexPattern AS? qualifier=UNQUOTED_SOURCE
    | index=indexPattern
    ;

joinCondition
    : ON booleanExpression (COMMA booleanExpression)*
    ;



