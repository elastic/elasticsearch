/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
lexer grammar Join;

//
// JOIN-related commands
//
JOIN_LOOKUP : 'lookup'        -> pushMode(JOIN_MODE);
DEV_JOIN_FULL :   'full' {this.isDevVersion()}?          -> pushMode(JOIN_MODE);
DEV_JOIN_LEFT :   'left' {this.isDevVersion()}?          -> pushMode(JOIN_MODE);
DEV_JOIN_INNER :  'inner' {this.isDevVersion()}?         -> pushMode(JOIN_MODE);
DEV_JOIN_RIGHT :  'right' {this.isDevVersion()}?         -> pushMode(JOIN_MODE);
// A bare `join` is short for `inner join`. It enters JOIN_MODE itself, so its target follows it directly.
DEV_JOIN_BARE :   'join' {this.isDevVersion()}?          -> pushMode(JOIN_MODE);

mode JOIN_MODE;
JOIN_PIPE : PIPE -> type(PIPE), popMode;
JOIN : 'join';
DEV_JOIN_OUTER : 'outer' {this.isDevVersion()}?;
JOIN_AS : AS -> type(AS);
JOIN_ON : ON -> type(ON), popMode, pushMode(EXPRESSION_MODE);
USING : 'USING' -> popMode, pushMode(EXPRESSION_MODE);

JOIN_LP : LP -> type(LP), pushMode(DEFAULT_MODE);

JOIN_UNQUOTED_SOURCE: UNQUOTED_SOURCE -> type(UNQUOTED_SOURCE);
JOIN_QUOTED_SOURCE : QUOTED_STRING -> type(QUOTED_STRING);
JOIN_COLON : COLON -> type(COLON);

JOIN_LINE_COMMENT
    : LINE_COMMENT -> channel(HIDDEN)
    ;

JOIN_MULTILINE_COMMENT
    : MULTILINE_COMMENT -> channel(HIDDEN)
    ;

JOIN_WS
    : WS -> channel(HIDDEN)
    ;
