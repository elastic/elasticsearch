/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.kql.parser;

import org.antlr.v4.runtime.ParserRuleContext;
import org.antlr.v4.runtime.Token;
import org.antlr.v4.runtime.tree.ParseTree;
import org.antlr.v4.runtime.tree.ParseTreeVisitor;
import org.antlr.v4.runtime.tree.TerminalNode;
import org.apache.lucene.queryparser.classic.QueryParser;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

/**
 * Utility class for parsing and processing KQL expressions.
 * Provides methods for type-safe parsing, text extraction, and string escaping/unescaping.
 */
public final class ParserUtils {

    private static final String UNQUOTED_LITERAL_TERM_DELIMITER = " ";
    private static final char ESCAPE_CHAR = '\\';
    private static final char QUOTE_CHAR = '"';
    private static final char WILDCARD_CHAR = '*';
    private static final char SINGLE_CHAR_WILDCARD_CHAR = '?';

    private ParserUtils() {
        throw new UnsupportedOperationException("No need to instantiate this class");
    }

    /**
     * Performs type-safe parsing using the provided visitor.
     *
     * @param visitor The visitor to use to do the parsing
     * @param ctx The parser tree context to visit
     * @param type The expected return type class
     * @return The parsed result, casted to the expected type
     */
    @SuppressWarnings("unchecked")
    public static <T> T typedParsing(ParseTreeVisitor<?> visitor, ParserRuleContext ctx, Class<T> type) {
        Object result = ctx.accept(visitor);

        if (type.isInstance(result)) {
            return (T) result;
        }

        throw new KqlParsingException(
            "Invalid query '{}'[{}] given; expected {} but found {}",
            ctx.start.getLine(),
            ctx.start.getCharPositionInLine(),
            ctx.getText(),
            ctx.getClass().getSimpleName(),
            type.getSimpleName(),
            (result != null ? result.getClass().getSimpleName() : "null")
        );
    }

    /**
     * Extracts text from a parser tree context by joining all terminal nodes with a space delimiter.
     *
     * @param ctx The parser tree context
     *
     * @return The extracted text
     */
    public static String extractText(ParserRuleContext ctx) {
        return String.join(UNQUOTED_LITERAL_TERM_DELIMITER, extractTextTokens(ctx));
    }

    /**
     * Extracts a wildcard pattern from a parser tree context that contains at least one unescaped wildcard.
     *
     * <p>{@link #extractText(ParserRuleContext)} unescapes {@code \*} to {@code *}, which makes an escaped asterisk
     * indistinguishable from a wildcard. This method keeps the difference: unescaped {@code *} characters are kept as
     * wildcards, while any character that is a literal in the KQL query (including {@code *} from an escaped sequence or
     * from a quoted string) is written escaped with a backslash when it has a special meaning in a wildcard pattern
     * ({@code *}, {@code ?} and {@code \}).
     *
     * <p>The result can be used as is for a {@code wildcard} query, and converted with
     * {@link #wildcardPatternToQueryString(String)} for a {@code query_string} query.
     *
     * @param ctx The parser tree context
     *
     * @return The wildcard pattern
     */
    public static String extractWildcardPattern(ParserRuleContext ctx) {
        return String.join(UNQUOTED_LITERAL_TERM_DELIMITER, extractWildcardPatternTokens(ctx));
    }

    /**
     * Checks if the given context contains any unescaped wildcard characters.
     *
     * @param ctx The tree context to check
     * @return true if wildcards are present, false otherwise
     */
    public static boolean hasWildcard(ParserRuleContext ctx) {
        return ctx.children.stream().anyMatch(childNode -> {
            if (childNode instanceof TerminalNode terminalNode) {
                Token token = terminalNode.getSymbol();
                return switch (token.getType()) {
                    case KqlBaseParser.WILDCARD -> true;
                    case KqlBaseParser.UNQUOTED_LITERAL -> containsUnescapedWildcard(token.getText());
                    default -> false;
                };
            } else if (childNode instanceof ParserRuleContext childCtx && hasWildcard(childCtx)) {
                return true;
            }

            return false;
        });
    }

    /**
     * Checks if the text contains a wildcard character that is not escaped by a preceding backslash.
     * An escaped backslash does not escape the character that follows it (e.g. {@code foo\\*} contains a wildcard).
     */
    private static boolean containsUnescapedWildcard(String text) {
        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            if (c == ESCAPE_CHAR) {
                i++; // skip the escaped character
            } else if (c == WILDCARD_CHAR) {
                return true;
            }
        }
        return false;
    }

    /**
     * Escapes special characters in a query string for use in Lucene queries.
     *
     * @param queryText The query text to escape
     * @param preserveWildcards If true, does not escape wildcard characters (*)
     * @return The escaped query string
     */
    public static String escapeLuceneQueryString(String queryText, boolean preserveWildcards) {
        if (preserveWildcards) {
            StringBuilder escapedQuery = new StringBuilder(queryText.length());
            StringBuilder subpart = new StringBuilder(queryText.length());

            for (char currentChar : queryText.toCharArray()) {
                if (currentChar == WILDCARD_CHAR) {
                    escapedQuery.append(QueryParser.escape(subpart.toString())).append(currentChar);
                    subpart.setLength(0);
                } else {
                    subpart.append(currentChar);
                }
            }

            return escapedQuery.append(QueryParser.escape(subpart.toString())).toString();
        }

        return QueryParser.escape(queryText);
    }

    /**
     * Converts a wildcard pattern (see {@link #extractWildcardPattern(ParserRuleContext)}) to a Lucene query string.
     * Unescaped {@code *} characters are kept as wildcards, every other character (including the ones escaped with a
     * backslash in the pattern) is a literal and is escaped for the Lucene query parser.
     *
     * @param wildcardPattern The wildcard pattern
     * @return The query string
     */
    public static String wildcardPatternToQueryString(String wildcardPattern) {
        StringBuilder queryString = new StringBuilder(wildcardPattern.length());
        StringBuilder literal = new StringBuilder(wildcardPattern.length());

        for (int i = 0; i < wildcardPattern.length(); i++) {
            char currentChar = wildcardPattern.charAt(i);
            if (currentChar == ESCAPE_CHAR && i + 1 < wildcardPattern.length()) {
                literal.append(wildcardPattern.charAt(++i));
            } else if (currentChar == WILDCARD_CHAR) {
                queryString.append(QueryParser.escape(literal.toString())).append(WILDCARD_CHAR);
                literal.setLength(0);
            } else {
                literal.append(currentChar);
            }
        }

        return queryString.append(QueryParser.escape(literal.toString())).toString();
    }

    private static List<String> extractWildcardPatternTokens(ParserRuleContext ctx) {
        assert ctx.children != null;
        List<String> patternTokens = new ArrayList<>(ctx.children.size());

        for (ParseTree currentNode : ctx.children) {
            if (currentNode instanceof TerminalNode terminalNode) {
                patternTokens.add(extractWildcardPattern(terminalNode));
            } else if (currentNode instanceof ParserRuleContext childCtx) {
                patternTokens.addAll(extractWildcardPatternTokens(childCtx));
            } else {
                throw new KqlParsingException("Unable to extract text from ctx", ctx.start.getLine(), ctx.start.getCharPositionInLine());
            }
        }

        return patternTokens;
    }

    private static String extractWildcardPattern(TerminalNode node) {
        return switch (node.getSymbol().getType()) {
            case KqlBaseParser.WILDCARD -> String.valueOf(WILDCARD_CHAR);
            case KqlBaseParser.QUOTED_STRING -> escapeWildcardLiteral(unescapeQuotedString(node));
            case KqlBaseParser.UNQUOTED_LITERAL -> {
                // Only the unescaped wildcards are wildcards: split on them, unescape the parts and join them back.
                String inputText = node.getText();
                StringBuilder pattern = new StringBuilder(inputText.length());
                int partStart = 0;
                for (int i = 0; i < inputText.length(); i++) {
                    char currentChar = inputText.charAt(i);
                    if (currentChar == ESCAPE_CHAR) {
                        i++; // skip the escaped character
                    } else if (currentChar == WILDCARD_CHAR) {
                        pattern.append(escapeWildcardLiteral(unescapeUnquotedLiteral(node, inputText.substring(partStart, i), partStart)));
                        pattern.append(WILDCARD_CHAR);
                        partStart = i + 1;
                    }
                }
                yield pattern.append(escapeWildcardLiteral(unescapeUnquotedLiteral(node, inputText.substring(partStart), partStart)))
                    .toString();
            }
            default -> escapeWildcardLiteral(node.getText());
        };
    }

    /**
     * Escapes the characters that have a special meaning in a wildcard pattern so they are matched literally.
     */
    private static String escapeWildcardLiteral(String text) {
        StringBuilder sb = new StringBuilder(text.length());
        for (int i = 0; i < text.length(); i++) {
            char currentChar = text.charAt(i);
            if (currentChar == ESCAPE_CHAR || currentChar == WILDCARD_CHAR || currentChar == SINGLE_CHAR_WILDCARD_CHAR) {
                sb.append(ESCAPE_CHAR);
            }
            sb.append(currentChar);
        }
        return sb.toString();
    }

    private static List<String> extractTextTokens(ParserRuleContext ctx) {
        assert ctx.children != null;
        List<String> textTokens = new ArrayList<>(ctx.children.size());

        for (ParseTree currentNode : ctx.children) {
            if (currentNode instanceof TerminalNode terminalNode) {
                textTokens.add(extractText(terminalNode));
            } else if (currentNode instanceof ParserRuleContext childCtx) {
                textTokens.addAll(extractTextTokens(childCtx));
            } else {
                throw new KqlParsingException("Unable to extract text from ctx", ctx.start.getLine(), ctx.start.getCharPositionInLine());
            }
        }

        return textTokens;
    }

    private static String extractText(TerminalNode node) {
        if (node.getSymbol().getType() == KqlBaseParser.QUOTED_STRING) {
            return unescapeQuotedString(node);
        } else if (node.getSymbol().getType() == KqlBaseParser.UNQUOTED_LITERAL) {
            return unescapeUnquotedLiteral(node);
        }

        return node.getText();
    }

    private static String unescapeQuotedString(TerminalNode ctx) {
        String inputText = ctx.getText();

        assert inputText.length() >= 2 && inputText.charAt(0) == QUOTE_CHAR && inputText.charAt(inputText.length() - 1) == QUOTE_CHAR;
        StringBuilder sb = new StringBuilder();

        for (int i = 1; i < inputText.length() - 1;) {
            char currentChar = inputText.charAt(i++);
            if (currentChar == ESCAPE_CHAR && i + 1 < inputText.length()) {
                currentChar = inputText.charAt(i++);
                switch (currentChar) {
                    case 't' -> sb.append('\t');
                    case 'n' -> sb.append('\n');
                    case 'r' -> sb.append('\r');
                    case 'u' -> i = handleUnicodeSequemce(ctx, sb, inputText, i, 0);
                    case QUOTE_CHAR -> sb.append('\"');
                    case ESCAPE_CHAR -> sb.append(ESCAPE_CHAR);
                    default -> sb.append(ESCAPE_CHAR).append(currentChar);
                }
            } else {
                sb.append(currentChar);
            }
        }

        return sb.toString();
    }

    private static String unescapeUnquotedLiteral(TerminalNode ctx) {
        return unescapeUnquotedLiteral(ctx, ctx.getText(), 0);
    }

    /**
     * Unescapes a part of an unquoted literal.
     *
     * @param ctx The node of the literal
     * @param inputText The part of the literal text to unescape
     * @param offset The position of the part in the literal text, used to report errors
     */
    private static String unescapeUnquotedLiteral(TerminalNode ctx, String inputText, int offset) {

        if (inputText == null || inputText.isEmpty()) {
            return inputText;
        }
        StringBuilder sb = new StringBuilder(inputText.length());

        for (int i = 0; i < inputText.length();) {
            char currentChar = inputText.charAt(i++);
            if (currentChar == ESCAPE_CHAR && i < inputText.length()) {
                if (isEscapedKeywordSequence(inputText, i)) {
                    String sequence = handleKeywordSequence(inputText, i);
                    sb.append(sequence);
                    i += sequence.length();
                } else {
                    currentChar = inputText.charAt(i++);
                    switch (currentChar) {
                        case 't' -> sb.append('\t');
                        case 'n' -> sb.append('\n');
                        case 'r' -> sb.append('\r');
                        case 'u' -> i = handleUnicodeSequemce(ctx, sb, inputText, i, offset);
                        case QUOTE_CHAR -> sb.append('\"');
                        case ESCAPE_CHAR -> sb.append(ESCAPE_CHAR);
                        case '(', ')', ':', '<', '>', '*', '{', '}' -> sb.append(currentChar);
                        default -> sb.append(ESCAPE_CHAR).append(currentChar);
                    }
                }
            } else {
                sb.append(currentChar);
            }
        }

        return sb.toString();
    }

    private static boolean isEscapedKeywordSequence(String input, int startIndex) {
        if (startIndex + 1 >= input.length()) {
            return false;
        }
        String remaining = input.substring(startIndex).toLowerCase(Locale.ROOT);
        return remaining.startsWith("and") || remaining.startsWith("or") || remaining.startsWith("not");
    }

    private static String handleKeywordSequence(String input, int startIndex) {
        String remaining = input.substring(startIndex);
        if (remaining.toLowerCase(Locale.ROOT).startsWith("and")) return remaining.substring(0, 3);
        if (remaining.toLowerCase(Locale.ROOT).startsWith("or")) return remaining.substring(0, 2);
        if (remaining.toLowerCase(Locale.ROOT).startsWith("not")) return remaining.substring(0, 3);
        return "";
    }

    private static int handleUnicodeSequemce(TerminalNode ctx, StringBuilder sb, String text, int startIdx, int offset) {
        int endIdx = startIdx + 4;
        String hex = text.substring(startIdx, endIdx);

        try {
            int code = Integer.parseInt(hex, 16);

            if (code >= 0xD800 && code <= 0xDFFF) {
                // U+D800—U+DFFF can only be used as surrogate pairs and are not valid character codes.
                throw new KqlParsingException(
                    "Invalid unicode character code, [{}] is a surrogate code",
                    ctx.getSymbol().getLine(),
                    ctx.getSymbol().getCharPositionInLine() + offset + startIdx,
                    hex
                );
            }
            sb.append(String.valueOf(Character.toChars(code)));
        } catch (IllegalArgumentException e) {
            throw new KqlParsingException(
                "Invalid unicode character code [{}]",
                ctx.getSymbol().getLine(),
                ctx.getSymbol().getCharPositionInLine() + offset + startIdx,
                hex
            );
        }

        return endIdx;
    }
}
