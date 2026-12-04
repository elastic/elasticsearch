/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
lexer grammar Decision;

//
// DECISION command
//
DEV_DECISION : 'decision' {this.isDevVersion()}? -> pushMode(EXPRESSION_MODE);
