/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
parser grammar Expression;

booleanExpression
    : NOT booleanExpression                                                                    #logicalNot
    | valueExpression                                                                          #booleanDefault
    | regexBooleanExpression                                                                   #regexExpression
    | left=booleanExpression operator=AND right=booleanExpression                              #logicalBinary
    | left=booleanExpression operator=OR right=booleanExpression                               #logicalBinary
    | valueExpression (NOT)? IN LP valueExpression (COMMA valueExpression)* RP                 #logicalIn
    | LP valueExpression (COMMA valueExpression)+ RP (NOT)? IN subquery                        #logicalInMultiColumnSubquery
    | valueExpression (NOT)? IN subquery                                                       #logicalInSubquery
    | valueExpression IS NOT? NULL                                                             #isNull
    | matchBooleanExpression                                                                   #matchExpression
    ;

regexBooleanExpression
    : valueExpression (NOT)? LIKE primaryExpression                                     #likeExpression
    | valueExpression (NOT)? RLIKE primaryExpression                                    #rlikeExpression
    | valueExpression (NOT)? LIKE LP stringOrParameter (COMMA stringOrParameter )* RP   #likeListExpression
    | valueExpression (NOT)? RLIKE LP stringOrParameter (COMMA stringOrParameter )* RP  #rlikeListExpression
    ;

matchBooleanExpression
    : fieldExp=primaryExpression COLON matchQuery=constant
    ;

valueExpression
    : operatorExpression                                                                      #valueExpressionDefault
    | left=operatorExpression comparisonOperator right=operatorExpression                     #comparison
    ;

operatorExpression
    : primaryExpression                                                                       #operatorExpressionDefault
    | operator=(MINUS | PLUS) operatorExpression                                              #arithmeticUnary
    | left=operatorExpression operator=(ASTERISK | SLASH | PERCENT) right=operatorExpression  #arithmeticBinary
    | left=operatorExpression operator=(PLUS | MINUS) right=operatorExpression                #arithmeticBinary
    ;

primaryExpression
    : constant                                                                          #constantDefault
    | qualifiedName                                                                     #dereference
    | functionExpression                                                                #function
    | LP booleanExpression RP                                                           #parenthesizedExpression
    | primaryExpression CAST_OP dataType                                                #inlineCast
    ;

functionExpression
    : functionName LP (ASTERISK | ((booleanExpression | lambda) (COMMA (booleanExpression | lambda))* (COMMA mapExpression)?))? RP
    ;

functionName
    : identifierOrParameter
    | FIRST
    | LAST
    ;

lambda
    : {this.isDevVersion()}? LP (identifier (COMMA identifier)*)? RP ARROW booleanExpression
    | {this.isDevVersion()}? identifier ARROW booleanExpression
    ;

mapExpression
    : LEFT_BRACES (entryExpression (COMMA entryExpression)*)? RIGHT_BRACES
    ;

entryExpression
    : key=string COLON value=mapValue
    ;

mapValue
    : constant
    | mapExpression
    ;

constant
    : NULL                                                                              #nullLiteral
    | integerValue UNQUOTED_IDENTIFIER                                                  #qualifiedIntegerLiteral
    | decimalValue                                                                      #decimalLiteral
    | integerValue                                                                      #integerLiteral
    | booleanValue                                                                      #booleanLiteral
    | parameter                                                                         #inputParameter
    | string                                                                            #stringLiteral
    | OPENING_BRACKET numericArrayElement (COMMA numericArrayElement)* CLOSING_BRACKET  #numericArrayLiteral
    | OPENING_BRACKET booleanArrayElement (COMMA booleanArrayElement)* CLOSING_BRACKET  #booleanArrayLiteral
    | OPENING_BRACKET stringArrayElement (COMMA stringArrayElement)* CLOSING_BRACKET    #stringArrayLiteral
    ;

// An element of a multivalue literal may be null; the verifier refuses one unless the mv_null_elements setting is on.
// The builder rejects a literal whose elements are all null, which has no type.
numericArrayElement
    : numericValue
    | NULL
    ;

booleanArrayElement
    : booleanValue
    | NULL
    ;

stringArrayElement
    : string
    | NULL
    ;

booleanValue
    : TRUE | FALSE
    ;

numericValue
    : decimalValue
    | integerValue
    ;

decimalValue
    : (PLUS | MINUS)? DECIMAL_LITERAL
    ;

integerValue
    : (PLUS | MINUS)? INTEGER_LITERAL
    ;

string
    : QUOTED_STRING
    ;

comparisonOperator
    : EQ | NEQ | LT | LTE | GT | GTE
    ;
