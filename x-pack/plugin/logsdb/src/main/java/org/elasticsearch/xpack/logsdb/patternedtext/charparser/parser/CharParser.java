/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.logsdb.patternedtext.charparser.parser;

import org.elasticsearch.xpack.logsdb.patternedtext.charparser.api.Argument;
import org.elasticsearch.xpack.logsdb.patternedtext.charparser.api.DoubleArgument;
import org.elasticsearch.xpack.logsdb.patternedtext.charparser.api.HexadecimalArgument;
import org.elasticsearch.xpack.logsdb.patternedtext.charparser.api.IPv4Argument;
import org.elasticsearch.xpack.logsdb.patternedtext.charparser.api.IntegerArgument;
import org.elasticsearch.xpack.logsdb.patternedtext.charparser.api.KeywordArgument;
import org.elasticsearch.xpack.logsdb.patternedtext.charparser.api.LocalTimeArgument;
import org.elasticsearch.xpack.logsdb.patternedtext.charparser.api.ParseException;
import org.elasticsearch.xpack.logsdb.patternedtext.charparser.api.Parser;
import org.elasticsearch.xpack.logsdb.patternedtext.charparser.api.Sign;
import org.elasticsearch.xpack.logsdb.patternedtext.charparser.api.TemplateId;
import org.elasticsearch.xpack.logsdb.patternedtext.charparser.api.Timestamp;
import org.elasticsearch.xpack.logsdb.patternedtext.charparser.api.UUIDArgument;
import org.elasticsearch.xpack.logsdb.patternedtext.charparser.common.EncodingType;
import org.elasticsearch.xpack.logsdb.patternedtext.charparser.compiler.CompiledSchema;

import java.time.DateTimeException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.function.ToIntFunction;

import static org.elasticsearch.xpack.logsdb.patternedtext.charparser.common.CharCodes.ALPHABETIC_CHAR_CODE;
import static org.elasticsearch.xpack.logsdb.patternedtext.charparser.common.CharCodes.DIGIT_CHAR_CODE;
import static org.elasticsearch.xpack.logsdb.patternedtext.charparser.common.CharCodes.LINE_END_CODE;
import static org.elasticsearch.xpack.logsdb.patternedtext.charparser.common.CharCodes.OTHER_CHAR_CODE;
import static org.elasticsearch.xpack.logsdb.patternedtext.charparser.common.CharCodes.SUBTOKEN_DELIMITER_CHAR_CODE;
import static org.elasticsearch.xpack.logsdb.patternedtext.charparser.common.CharCodes.TOKEN_BOUNDARY_CHAR_CODE;
import static org.elasticsearch.xpack.logsdb.patternedtext.charparser.common.CharCodes.TOKEN_DELIMITER_CHAR_CODE;
import static org.elasticsearch.xpack.logsdb.patternedtext.charparser.compiler.SchemaCompiler.ASCII_RANGE;

/**
 * During parsing, the different current bitmasks represent a superset of all applicable types for the currently parsed entity (subToken,
 * token, or multi-token).
 * Entity types are excluded through elimination, meaning that the bitmasks are reset to contain all possible entity types at the start of
 * each entity parsing, and then are updated through AND operations.
 */
@SuppressWarnings("ExtractMethodRecommender")
public final class CharParser implements Parser {

    // bounds for accumulating a digit run into a long without wrapping: one more digit overflows when the value so far
    // exceeds MAX_LONG_DIV_10, or equals it and the next digit exceeds MAX_LONG_LAST_DIGIT
    private static final long MAX_LONG_DIV_10 = Long.MAX_VALUE / 10;
    private static final int MAX_LONG_LAST_DIGIT = (int) (Long.MAX_VALUE % 10);

    // used for the simple-decimal fast path: a table lookup replaces a per-decimal Math.pow(10, n) (10^i is exact
    // as a double for i <= 22). Sized past MAX_FAST_DECIMAL_DIGITS so POW10[fractionalLength] is always in range.
    private static final int MAX_FAST_DECIMAL_DIGITS = 9; // max digits that fit an int (10^9 < Integer.MAX_VALUE)
    private static final double[] POW10 = new double[MAX_FAST_DECIMAL_DIGITS + 1];
    static {
        POW10[0] = 1.0;
        for (int i = 1; i < POW10.length; i++) {
            POW10[i] = POW10[i - 1] * 10.0;
        }
    }

    // this is the compiled schema information
    // a fast lookup table for subToken bitmasks based on the character
    // a fast lookup table for character types based on the character
    // a fast lookup table for all valid multi-token bitmasks based on the length of the concatenated delimiter parts
    // special bitmasks
    // current subToken state
    // current token state
    // true when the previous scanned character was an exponent marker ('e'/'E'); a sign immediately after it is a
    // valid exponent sign (e.g. "1e-5"), whereas any other interior sign means the token is not a double (e.g. "0-23").
    private final CompiledSchema compiledSchema;

    private final BitmaskRegistry<SubTokenType> subTokenBitmaskRegistry;
    private final BitmaskRegistry<TokenType> tokenBitmaskRegistry;
    private final BitmaskRegistry<MultiTokenType> multiTokenBitmaskRegistry;

    private final int[] charToSubTokenBitmask;

    private final byte[] charToCharType;

    private final CharSpecificParsingInfo[] charSpecificParsingInfos;
    private final boolean[] isSpecialSubTokenDelimiter;
    private final SubstringToIntegerMap subTokenNumericValueRepresentationMap;

    private final int[] delimiterPartsLengthToMultiTokenBitmask;

    private final int intSubTokenBitmask;
    private final int genericSubTokenTypesBitmask;
    private final int allSubTokenBitmask;
    private final int allTokenBitmask;
    private final int allMultiTokenBitmask;
    private final int maxSubTokensPerMultiToken;
    private final int maxTokensPerMultiToken;
    private final int smallIntegerSubTokenUpperBound;
    private final int[] charLengthToAllowedSubTokenBitmask;
    private final int charLengthGateMaxIndex;

    private int currentSubTokenStartIndex;
    private int currentSubTokenBitmask;
    private long currentSubTokenIntValue;
    /** Set when the digit run cannot be represented as a long, so it must not be reported as a number. */
    private boolean currentSubTokenIntOverflow;
    private boolean isCurSubTokenContainsDigits;
    private int currentSubTokenPrefixEndIndex;
    private int currentSubTokenSuffixStartIndex;
    private Sign currentSubTokenSignPrefix;

    private int currentTokenBitmask;
    private int currentTokenStartIndex;
    private int currentTokenSubTokenStartIndex;
    private int currentTokenSubTokenIndex;
    private boolean isPotentialDecimalNumber;
    private boolean previousCharWasExponent;
    private boolean currentTokenValidDouble;

    // current multi-token state
    private int currentMultiTokenStartIndex;
    private int currentMultiTokenBitmask;
    private int currentDelimiterPartPosition;

    // sub-token buffers
    private int bufferedSubTokensIndex;
    private final int[] bufferedSubTokenBitmasks;
    private final long[] bufferedSubTokenIntValues;
    private final Sign[] bufferedSubTokenSigns;
    private final int[] bufferedSubTokenStartIndexes;
    private final int[] bufferedSubTokenLengths;
    private final boolean[] bufferedSubTokenContainsDigits;

    // token buffers
    private int bufferedTokensIndex;
    private final TokenType[] bufferedTokens;
    private final int[] bufferedTokenStartIndexes;
    private final int[] bufferedTokenLengths;
    private final boolean[] isBufferedTokenDecimalNumber;
    private final boolean[] bufferedTokenValidDouble;
    // the index of the first sub-token and number of sub-tokens for each buffered token
    private final int[] bufferedTokenSubTokenFirstIndexes;
    private final int[] bufferedTokenSubTokenLastIndexes;

    // The typed template of the current message (see Parser#constructTemplate), built as UTF-8 while arguments are emitted. Arguments
    // are emitted in message order and never overlap, so the literal text between them is copied as soon as each argument is known,
    // and the id is hashed once at the end of the message - no second pass over the message or the arguments.
    private byte[] templateUtf8 = new byte[256];
    private int templateUtf8Length;
    // index in the raw message of the first character not yet copied to the template
    private int templateCursor;
    private final TemplateId templateId = new TemplateId();
    // whether the current message produced a keyword argument; only then can it hold an opaque compound
    private boolean emittedKeyword;

    public CharParser(CompiledSchema compiledSchema) {
        this.compiledSchema = compiledSchema;
        this.subTokenBitmaskRegistry = compiledSchema.subTokenBitmaskRegistry;
        this.tokenBitmaskRegistry = compiledSchema.tokenBitmaskRegistry;
        this.multiTokenBitmaskRegistry = compiledSchema.multiTokenBitmaskRegistry;
        this.charToSubTokenBitmask = compiledSchema.charToSubTokenBitmask;
        this.charToCharType = compiledSchema.charToCharType;
        this.charSpecificParsingInfos = compiledSchema.charSpecificParsingInfos;
        this.isSpecialSubTokenDelimiter = compiledSchema.isSpecialSubTokenDelimiter;
        this.subTokenNumericValueRepresentationMap = compiledSchema.subTokenNumericValueRepresentation;
        this.delimiterPartsLengthToMultiTokenBitmask = compiledSchema.delimiterPartsTotalLengthToMultiTokenBitmask;
        this.intSubTokenBitmask = compiledSchema.intSubTokenBitmask;
        this.genericSubTokenTypesBitmask = compiledSchema.genericSubTokenTypesBitmask;
        this.allSubTokenBitmask = subTokenBitmaskRegistry.getCombinedBitmask();
        this.allTokenBitmask = tokenBitmaskRegistry.getCombinedBitmask();
        this.allMultiTokenBitmask = multiTokenBitmaskRegistry.getCombinedBitmask();
        this.maxSubTokensPerMultiToken = compiledSchema.maxSubTokensPerMultiToken;
        this.maxTokensPerMultiToken = compiledSchema.maxTokensPerMultiToken;
        this.smallIntegerSubTokenUpperBound = compiledSchema.smallIntegerSubTokenBitmasks.length;
        this.charLengthToAllowedSubTokenBitmask = compiledSchema.charLengthToAllowedSubTokenBitmask;
        this.charLengthGateMaxIndex = this.charLengthToAllowedSubTokenBitmask.length - 1;

        bufferedSubTokenBitmasks = new int[maxSubTokensPerMultiToken];
        bufferedSubTokenIntValues = new long[maxSubTokensPerMultiToken];
        bufferedSubTokenSigns = new Sign[maxSubTokensPerMultiToken];
        bufferedSubTokenStartIndexes = new int[maxSubTokensPerMultiToken];
        bufferedSubTokenLengths = new int[maxSubTokensPerMultiToken];
        bufferedSubTokenContainsDigits = new boolean[maxSubTokensPerMultiToken];

        bufferedTokens = new TokenType[maxTokensPerMultiToken];
        bufferedTokenStartIndexes = new int[maxTokensPerMultiToken];
        bufferedTokenLengths = new int[maxTokensPerMultiToken];
        isBufferedTokenDecimalNumber = new boolean[maxTokensPerMultiToken];
        bufferedTokenValidDouble = new boolean[maxTokensPerMultiToken];
        bufferedTokenSubTokenFirstIndexes = new int[maxTokensPerMultiToken];
        bufferedTokenSubTokenLastIndexes = new int[maxTokensPerMultiToken];
    }

    private void resetSubTokenState() {
        currentSubTokenBitmask = allSubTokenBitmask;
        currentSubTokenStartIndex = -1;
        currentSubTokenIntValue = 0;
        currentSubTokenIntOverflow = false;
        isCurSubTokenContainsDigits = false;
        currentSubTokenPrefixEndIndex = -1;
        currentSubTokenSuffixStartIndex = -1;
        currentSubTokenSignPrefix = null;
    }

    private void resetTokenState() {
        currentTokenBitmask = allTokenBitmask;
        currentTokenStartIndex = -1;
        currentTokenSubTokenStartIndex = -1;
        currentTokenSubTokenIndex = -1;
        isPotentialDecimalNumber = false;
        currentTokenValidDouble = true;
        previousCharWasExponent = false;
    }

    private void resetMultiTokenState() {
        currentMultiTokenBitmask = allMultiTokenBitmask;
        currentMultiTokenStartIndex = -1;
        currentDelimiterPartPosition = -1;
    }

    private void resetBuffers() {
        // no need to actually reset buffers, enough to reset the indexes
        bufferedSubTokensIndex = -1;
        bufferedTokensIndex = -1;
    }

    private void reset() {
        resetSubTokenState();
        resetTokenState();
        resetMultiTokenState();
        resetBuffers();
        templateUtf8Length = 0;
        templateCursor = 0;
        emittedKeyword = false;
    }

    /**
     * The UTF-8 bytes of the typed template of the last parsed message, in {@code [0, templateUtf8Length())}. The buffer is reused:
     * it is valid only until the next call to {@link #parse}.
     */
    public byte[] templateUtf8() {
        return templateUtf8;
    }

    public int templateUtf8Length() {
        return templateUtf8Length;
    }

    /** The id of the last parsed message's template, computed as {@code pattern_text} computes it. Reused across calls. */
    public TemplateId templateId() {
        return templateId;
    }

    /**
     * Emits the buffered sub-tokens {@code [from, to]} as generic arguments: a sub-token with a generic type becomes a typed argument,
     * one holding digits becomes a keyword, and any other stays literal template text.
     */
    private void emitBufferedSubTokens(List<Argument<?>> templateArguments, String rawMessage, int from, int to) {
        for (int i = from; i <= to; i++) {
            Argument<?> argument = null;
            // this is not about specific subToken types, here we are only dealing with generic subToken types, so we
            // must switch off all specific subToken types, otherwise they have precedence
            int subTokenBitmask = bufferedSubTokenBitmasks[i] & genericSubTokenTypesBitmask;
            if (subTokenBitmask != 0) {
                SubTokenType subTokenType = subTokenBitmaskRegistry.getHighestPriorityType(subTokenBitmask);
                try {
                    argument = switch (subTokenType.encodingType) {
                        case INTEGER -> new IntegerArgument(
                            bufferedSubTokenStartIndexes[i],
                            bufferedSubTokenLengths[i],
                            bufferedSubTokenIntValues[i],
                            bufferedSubTokenSigns[i]
                        );
                        case DOUBLE -> new DoubleArgument(rawMessage, bufferedSubTokenStartIndexes[i], bufferedSubTokenLengths[i]);
                        // A hex value must contain a digit. Without this, words and level letters spelled only with
                        // a-f ("added", "a", "bad", "D") became variables; letters-only sub-tokens stay literal.
                        case HEX -> bufferedSubTokenContainsDigits[i]
                            ? new HexadecimalArgument(rawMessage, bufferedSubTokenStartIndexes[i], bufferedSubTokenLengths[i])
                            : null;
                        default -> null;
                    };
                } catch (IllegalArgumentException e) {
                    // same policy as for tokens: an undecodable value (e.g. a sign inside a hex shape, or a double
                    // shape that does not parse) becomes a keyword over the same text
                    argument = new KeywordArgument(rawMessage, bufferedSubTokenStartIndexes[i], bufferedSubTokenLengths[i]);
                }
            } else if (bufferedSubTokenContainsDigits[i]) {
                argument = new KeywordArgument(rawMessage, bufferedSubTokenStartIndexes[i], bufferedSubTokenLengths[i]);
            }

            if (argument != null) {
                emitArgument(templateArguments, rawMessage, argument);
            }
        }
    }

    /**
     * Whether the characters from {@code from} up to the next token delimiter or the line end are all sub-token delimiters or
     * boundary characters, i.e. whether a sub-token delimiter just before {@code from} trails its token.
     */
    private boolean isTrailingDelimiterRun(String rawMessage, int from) {
        for (int j = from; j < rawMessage.length(); j++) {
            char c = rawMessage.charAt(j);
            if (c >= ASCII_RANGE) {
                return false;
            }
            byte type = charToCharType[c];
            if (type == TOKEN_DELIMITER_CHAR_CODE) {
                return true;
            }
            if (type != SUBTOKEN_DELIMITER_CHAR_CODE && type != TOKEN_BOUNDARY_CHAR_CODE) {
                return false;
            }
        }
        return true;
    }

    /** Adds an argument and extends the template with the literal text before it and its placeholder. */
    private void emitArgument(List<Argument<?>> templateArguments, String rawMessage, Argument<?> argument) {
        assert argument.startPosition() >= templateCursor : "arguments must be emitted in message order without overlap";
        appendTemplatePlaceholder(rawMessage, argument);
        if (argument.type() == EncodingType.TEXT) {
            emittedKeyword = true;
        }
        templateArguments.addLast(argument);
    }

    private void appendTemplatePlaceholder(String rawMessage, Argument<?> argument) {
        appendTemplateLiteral(rawMessage, argument.startPosition());
        ensureTemplateCapacity(2);
        templateUtf8[templateUtf8Length++] = (byte) Parser.PLACEHOLDER_PREFIX;
        templateUtf8[templateUtf8Length++] = (byte) argument.type().getSymbol();
        templateCursor = argument.startPosition() + argument.length();
    }

    /** Completes the template after all arguments are final: the literal tail, then the id. */
    private void finishTemplate(String rawMessage, List<Argument<?>> templateArguments) {
        appendTemplateLiteral(rawMessage, rawMessage.length());
        // Only a line with a keyword can hold an opaque compound, so other lines skip the check. When a compound collapses, the
        // template built so far is stale and is rebuilt from the final arguments (rare: a few percent of lines at most).
        if (emittedKeyword && collapseOpaqueCompounds(rawMessage, templateArguments)) {
            templateUtf8Length = 0;
            templateCursor = 0;
            for (Argument<?> argument : templateArguments) {
                appendTemplatePlaceholder(rawMessage, argument);
            }
            appendTemplateLiteral(rawMessage, rawMessage.length());
        }
        templateId.compute(templateUtf8, 0, templateUtf8Length);
    }

    /**
     * Replaces each opaque compound with a single keyword argument. A compound is the maximal stretch of ASCII letters, digits and
     * {@code -._:+/} around a keyword argument, such as the BGL node address {@code R02-M1-N0-C:J12-U11}. Typed piece by piece, such
     * a value yields a different template for every combination of piece kinds; as one keyword, all its variants share a template.
     * See {@link #isOpaqueCompound} for when a compound qualifies.
     *
     * <p>This runs after the parse on purpose: deciding during the scan would suppress the flush-and-reset that lets the parser
     * recognize a structured value later in the same token (e.g. the UUID in {@code req-<uuid>}), which fragments templates.
     *
     * @return whether any compound was collapsed
     */
    private static boolean collapseOpaqueCompounds(String rawMessage, List<Argument<?>> arguments) {
        boolean collapsed = false;
        for (int i = 0; i < arguments.size(); i++) {
            Argument<?> seed = arguments.get(i);
            if (seed.type() != EncodingType.TEXT) {
                continue;
            }
            int start = seed.startPosition();
            while (start > 0 && isCompoundChar(rawMessage.charAt(start - 1))) {
                start--;
            }
            int end = seed.startPosition() + seed.length();
            while (end < rawMessage.length() && isCompoundChar(rawMessage.charAt(end))) {
                end++;
            }
            int first = i;
            while (first > 0 && arguments.get(first - 1).startPosition() + arguments.get(first - 1).length() > start) {
                first--;
            }
            int last = i;
            while (last + 1 < arguments.size() && arguments.get(last + 1).startPosition() < end) {
                last++;
            }
            if (isOpaqueCompound(rawMessage, arguments, first, last, start, end)) {
                // leading and trailing delimiters stay literal (e.g. the ':' in "R02-M1-N0-C: failed")
                while (start < arguments.get(first).startPosition() && isCompoundDelimiter(rawMessage.charAt(start))) {
                    start++;
                }
                Argument<?> lastArgument = arguments.get(last);
                while (end > lastArgument.startPosition() + lastArgument.length() && isCompoundDelimiter(rawMessage.charAt(end - 1))) {
                    end--;
                }
                arguments.subList(first + 1, last + 1).clear();
                arguments.set(first, new KeywordArgument(rawMessage, start, end - start));
                collapsed = true;
                i = first;
            } else {
                i = last;
            }
        }
        return collapsed;
    }

    private static final int INTEGER_KIND = 1;
    private static final int DOUBLE_KIND = 1 << 1;
    private static final int HEX_KIND = 1 << 2;
    private static final int KEYWORD_KIND = 1 << 3;
    private static final int LITERAL_KIND = 1 << 4;
    private static final int MIN_WORD_LENGTH = 3;

    /**
     * A compound is opaque when all the arguments in it are generic (integer, double, hex or keyword) and lie inside it, there are
     * at least two of them and at least one is a keyword, its pieces are of at least two kinds (a short literal piece such as
     * {@code C} or {@code NE} counts as a kind), and no literal piece is a word of {@value #MIN_WORD_LENGTH} or more characters.
     * So {@code 0-23} and {@code 1.2.3} (no keyword), {@code R02-M1} (one kind) and {@code worker-5z} (a word) keep their pieces.
     */
    private static boolean isOpaqueCompound(String rawMessage, List<Argument<?>> arguments, int first, int last, int start, int end) {
        if (last == first) {
            return false;
        }
        int kinds = 0;
        int cursor = start;
        for (int i = first; i <= last; i++) {
            Argument<?> argument = arguments.get(i);
            int argumentStart = argument.startPosition();
            int argumentEnd = argumentStart + argument.length();
            if (argumentStart < start || argumentEnd > end) {
                return false;
            }
            switch (argument.type()) {
                case INTEGER -> kinds |= INTEGER_KIND;
                case DOUBLE -> kinds |= DOUBLE_KIND;
                case HEX -> kinds |= HEX_KIND;
                case TEXT -> kinds |= KEYWORD_KIND;
                // a structured value is never absorbed into a keyword
                case IPV4, IPV4_ADDRESS, UUID, TIMESTAMP, LOCAL_TIME -> {
                    return false;
                }
            }
            int literalKind = literalPiecesKind(rawMessage, cursor, argumentStart);
            if (literalKind < 0) {
                return false;
            }
            kinds |= literalKind;
            cursor = argumentEnd;
        }
        int literalKind = literalPiecesKind(rawMessage, cursor, end);
        if (literalKind < 0) {
            return false;
        }
        kinds |= literalKind;
        return (kinds & KEYWORD_KIND) != 0 && Integer.bitCount(kinds) >= 2;
    }

    /**
     * Inspects the literal text between two arguments of a compound: returns {@link #LITERAL_KIND} if it holds a short letter or
     * digit piece, 0 if it holds only delimiters, and -1 if a piece is a word of {@value #MIN_WORD_LENGTH} or more characters.
     */
    private static int literalPiecesKind(String rawMessage, int start, int end) {
        int kind = 0;
        int pieceLength = 0;
        for (int i = start; i < end; i++) {
            if (isCompoundDelimiter(rawMessage.charAt(i))) {
                pieceLength = 0;
            } else {
                kind = LITERAL_KIND;
                if (++pieceLength >= MIN_WORD_LENGTH) {
                    return -1;
                }
            }
        }
        return kind;
    }

    private static boolean isCompoundChar(char c) {
        return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || isCompoundDelimiter(c);
    }

    private static boolean isCompoundDelimiter(char c) {
        return c == '-' || c == '.' || c == '_' || c == ':' || c == '+' || c == '/';
    }

    /**
     * Copies {@code rawMessage[templateCursor, end)} to the template as UTF-8, writing a literal '%' as "%%". Encodes like
     * {@code String.getBytes(UTF_8)}, including '?' for an unpaired surrogate, so the id matches one computed from the string.
     */
    private void appendTemplateLiteral(String rawMessage, int end) {
        // at most 3 bytes per char: a surrogate pair is 2 chars and 4 bytes, and an escaped '%' is 2 bytes
        ensureTemplateCapacity((end - templateCursor) * 3);
        byte[] out = templateUtf8;
        int length = templateUtf8Length;
        for (int i = templateCursor; i < end; i++) {
            char c = rawMessage.charAt(i);
            if (c < 0x80) {
                if (c == Parser.PLACEHOLDER_PREFIX) {
                    out[length++] = (byte) Parser.PLACEHOLDER_PREFIX;
                }
                out[length++] = (byte) c;
            } else if (c < 0x800) {
                out[length++] = (byte) (0xC0 | (c >> 6));
                out[length++] = (byte) (0x80 | (c & 0x3F));
            } else if (Character.isSurrogate(c)) {
                char low;
                if (Character.isHighSurrogate(c) && i + 1 < end && Character.isLowSurrogate(low = rawMessage.charAt(i + 1))) {
                    int codePoint = Character.toCodePoint(c, low);
                    i++;
                    out[length++] = (byte) (0xF0 | (codePoint >> 18));
                    out[length++] = (byte) (0x80 | ((codePoint >> 12) & 0x3F));
                    out[length++] = (byte) (0x80 | ((codePoint >> 6) & 0x3F));
                    out[length++] = (byte) (0x80 | (codePoint & 0x3F));
                } else {
                    out[length++] = (byte) '?';
                }
            } else {
                out[length++] = (byte) (0xE0 | (c >> 12));
                out[length++] = (byte) (0x80 | ((c >> 6) & 0x3F));
                out[length++] = (byte) (0x80 | (c & 0x3F));
            }
        }
        templateUtf8Length = length;
        templateCursor = end;
    }

    private void ensureTemplateCapacity(int extraBytes) {
        if (templateUtf8Length + extraBytes > templateUtf8.length) {
            templateUtf8 = Arrays.copyOf(templateUtf8, Math.max(templateUtf8Length + extraBytes, templateUtf8.length * 2));
        }
    }

    /**
     * Parses a raw text message and extracts an ordered list of typed arguments.
     *
     * <p>The algorithm operates on three levels: sub-tokens → tokens → multi-tokens, using bitmasks to track
     * which entity types remain valid as parsing progresses. Each level eliminates invalid possibilities
     * through intersection (AND) operations on bitmasks.
     *
     * <p><strong>Overall Algorithm:</strong>
     * <ol>
     * <li>Initialize all bitmasks to include all possible entity types</li>
     * <li>Process each character, updating current sub-token state and bitmasks</li>
     * <li>On delimiter encounters, finalize entities in order: sub-token → token → multi-token</li>
     * <li>When entities become invalid (bitmask = 0), flush buffered content as pattern text or arguments</li>
     * <li>Continue until end of message, then create final PatternedMessage</li>
     * </ol>
     *
     * <p><strong>Entity Finalization Process:</strong>
     *
     * <p><em>Sub-token Finalization (on any delimiter):</em>
     * <ul>
     * <li>Validate sub-token length and content against schema constraints</li>
     * <li>For integer sub-tokens: lookup bitmask based on numeric value</li>
     * <li>For string sub-tokens: evaluate against constraint functions</li>
     * <li>Update token bitmask based on sub-token validity and position</li>
     * <li>Buffer sub-token data for potential token/multi-token creation</li>
     * </ul>
     *
     * <p><em>Token Finalization (on token/line delimiters):</em>
     * <ul>
     * <li>Validate token against sub-token count constraints</li>
     * <li>If valid: determine token type, buffer for multi-token evaluation</li>
     * <li>Update multi-token bitmask based on token type and position</li>
     * <li>Copy sub-token values to multi-token buffer for timestamp creation</li>
     * </ul>
     *
     * <p><em>Multi-token Finalization (when bitmask becomes invalid):</em>
     * <ul>
     * <li>Attempt to create multi-token from buffered tokens (e.g., timestamps)</li>
     * <li>If successful: create typed argument, add to result</li>
     * <li>If failed: process each buffered token individually as arguments</li>
     * <li>Process remaining sub-tokens as either typed arguments or literal text</li>
     * </ul>
     *
     * <p><strong>Bitmask Strategy:</strong>
     * <p>Each entity maintains a bitmask representing valid types. As parsing progresses:
     * <ul>
     * <li>Character validation: {@code bitmask &= charToSubTokenBitmask[char]}</li>
     * <li>Position validation: {@code bitmask &= validTypesForPosition[position]}</li>
     * <li>Constraint validation: {@code bitmask &= constraintEvaluationResult}</li>
     * <li>When bitmask becomes 0, the entity is invalid and triggers buffer flushing</li>
     * </ul>
     *
     * @param rawMessage the input message to parse
     * @return an ordered list of typed arguments extracted from the message
     */
    @SuppressWarnings("fallthrough")
    public List<Argument<?>> parse(String rawMessage) throws ParseException {
        reset();
        if (rawMessage == null || rawMessage.isEmpty()) {
            templateId.compute(templateUtf8, 0, 0);
            return Collections.emptyList();
        }
        SubstringView substringView = new SubstringView(rawMessage);
        List<Argument<?>> templateArguments = new ArrayList<>();
        for (int indexWithinRawMessage = 0; indexWithinRawMessage <= rawMessage.length(); indexWithinRawMessage++) {
            byte charType;
            char currentChar;
            // The per-character lookup tables cover ASCII only, and the schema's recognition alphabet is
            // ASCII-only, so a non-ASCII character can never match any type. Test it once here and gate
            // every table lookup below on it, rather than bounds-checking each lookup separately.
            boolean isAsciiChar = true;
            if (indexWithinRawMessage == rawMessage.length()) {
                currentChar = ' ';
                charType = LINE_END_CODE;
            } else {
                currentChar = rawMessage.charAt(indexWithinRawMessage);
                if (currentChar < ASCII_RANGE) {
                    charType = charToCharType[currentChar];
                } else {
                    // todo - decide how non-ASCII input should be handled. For now it is opaque content:
                    // typed as OTHER and narrowing every bitmask to nothing, so it matches no schema type
                    // and cannot become a typed argument. A digit-bearing token containing it therefore
                    // degrades to a single keyword argument covering the whole token.
                    isAsciiChar = false;
                    charType = OTHER_CHAR_CODE;
                }
            }

            // exponent-aware double validity: capture whether the PREVIOUS char was e/E before we may treat the current
            // char as an interior sign below, then record the current char for the next iteration. O(1), no rescan.
            boolean isPotentiallyExponent = previousCharWasExponent;
            previousCharWasExponent = currentChar == 'e' || currentChar == 'E';

            if (currentSubTokenStartIndex < 0) {
                currentSubTokenStartIndex = indexWithinRawMessage;
            }

            // A token-boundary character that occurs after content is only tentatively a trailing suffix: we cannot yet know (without
            // looking ahead) whether it trails the sub-token or is interior to it. We therefore defer the decision - the boundary char just
            // marks currentSubTokenSuffixStartIndex and parsing continues. The role is resolved retroactively here, from what came after:
            // if a delimiter/line-end follows, the suffix was genuinely trailing (handled by the normal finalization below, unchanged); if
            // CONTENT resumes instead, the boundary run was interior (e.g. the '[' in "sshd[24200]"). An interior boundary finalizes the
            // current sub-token at the boundary and starts a fresh one at this content char, so the wrapped value (a process id and the
            // like) is isolated and extracted. We must resolve this BEFORE the content char narrows the preceding sub-token's bitmask, so
            // each split sub-token keeps a clean bitmask (this is what makes multi-group tokens like "ab[12]cd[34]" split correctly).
            boolean interiorBoundarySplit = false;
            if (currentSubTokenSuffixStartIndex >= 0
                && (charType == DIGIT_CHAR_CODE || charType == ALPHABETIC_CHAR_CODE || charType == OTHER_CHAR_CODE)) {
                // route the current sub-token through the single sub-token finalization site, treating the pending boundary run as its
                // delimiter (the sub-token ends at currentSubTokenSuffixStartIndex). Whether this interior boundary invalidates the token
                // or keeps it valid is decided by the SCHEMA in that finalization: the boundary char's tokenBitmaskPerDelimiterPosition is
                // consulted (all-zero today, since no token format declares an interior boundary, so the token is narrowed to zero - which
                // also correctly stops "2017[12[25" being read as a date; a future format like "[8744][33]" would populate real bits).
                interiorBoundarySplit = true;
                charType = SUBTOKEN_DELIMITER_CHAR_CODE;
            }

            // The current character normally narrows the sub-token bitmask (a no-op AND for delimiter/boundary characters, which map to
            // the all-ones bitmask). A character declared via special_sub_token_delimiters is the exception: within the specific token type
            // and position that declares it, it must instead END the current sub-token WITHOUT being folded into its bitmask - this matters
            // for content-character delimiters such as ISO-8601 'T', whose (alphabetic) sub-token bitmask would otherwise clear the numeric
            // bits of the preceding sub-token before we even recognize it as a delimiter.
            // When splitting on an interior boundary the current char belongs to the NEXT sub-token, not the one being finalized, so we
            // must
            // not fold it into the current (preceding) sub-token's bitmask here - it is applied to the fresh sub-token after finalization.
            // noinspection StatementWithEmptyBody
            if (interiorBoundarySplit) {
                // no-op: preserve the preceding sub-token's bitmask untouched
            } else if (isAsciiChar == false) {
                currentSubTokenBitmask = currentTokenBitmask = currentMultiTokenBitmask = 0;
            } else if (isSpecialSubTokenDelimiter[currentChar] == false
                || currentTokenBitmask == 0
                || currentSubTokenStartIndex == indexWithinRawMessage) {
                    currentSubTokenBitmask &= charToSubTokenBitmask[currentChar];
                } else {
                    int[] specialTokenBitmaskPerDelimiterPosition = charSpecificParsingInfos[currentChar].tokenBitmaskPerDelimiterPosition;
                    int candidateSubTokenIndex = currentTokenSubTokenIndex + 1;
                    if (candidateSubTokenIndex < specialTokenBitmaskPerDelimiterPosition.length
                        && (currentTokenBitmask & specialTokenBitmaskPerDelimiterPosition[candidateSubTokenIndex]) != 0) {
                        // the character acts as a sub-token delimiter here: end the current sub-token WITHOUT folding it into the bitmask
                        charType = SUBTOKEN_DELIMITER_CHAR_CODE;
                    } else {
                        // a special-delimiter character that is not acting as a delimiter at this position is an ordinary content character
                        currentSubTokenBitmask &= charToSubTokenBitmask[currentChar];
                    }
                }

            // A sub-token delimiter that ends a non-empty token is a trailing suffix, like a trailing boundary character ("10.0.0.1."
            // or "12:30:45:" at the end of a sentence or before a separator). It must not end the sub-token as a delimiter: that adds an
            // empty last sub-token, which invalidates the token, so its typed value would be lost. It is a suffix only when every
            // character up to the token delimiter or the line end is a sub-token delimiter or a boundary character. This runs after the
            // special delimiter resolution above, so a ',' that separates milliseconds ("09:00:55,123") keeps its role.
            if (charType == SUBTOKEN_DELIMITER_CHAR_CODE
                && interiorBoundarySplit == false
                && currentSubTokenStartIndex != indexWithinRawMessage
                && isTrailingDelimiterRun(rawMessage, indexWithinRawMessage + 1)) {
                charType = TOKEN_BOUNDARY_CHAR_CODE;
            }

            switch (charType) {
                case DIGIT_CHAR_CODE:
                    isCurSubTokenContainsDigits = true;
                    if (currentSubTokenIntValue > MAX_LONG_DIV_10
                        || (currentSubTokenIntValue == MAX_LONG_DIV_10 && (currentChar - '0') > MAX_LONG_LAST_DIGIT)) {
                        // the digit run exceeds long range; remember it so the sub-token is not reported
                        // as a number (it previously wrapped, silently producing a value not in the input)
                        currentSubTokenIntOverflow = true;
                    } else {
                        currentSubTokenIntValue = currentSubTokenIntValue * 10 + currentChar - '0';
                    }
                    break;
                case SUBTOKEN_DELIMITER_CHAR_CODE:
                    if (currentChar == '-') {
                        if (currentSubTokenStartIndex == indexWithinRawMessage) {
                            currentSubTokenSignPrefix = Sign.MINUS;
                            // don't treat as a delimiter but as a sign prefix - continue parsing next character
                            break;
                        }
                        // interior '-': valid in a double only as an exponent sign (right after e/E); otherwise the
                        // token is not a double (e.g. a range "0-23") even though its chars are all in [0-9.\-+eE].
                        if (isPotentiallyExponent == false) {
                            currentTokenValidDouble = false;
                        }
                    } else if (currentChar == '+') {
                        if (currentSubTokenStartIndex == indexWithinRawMessage) {
                            currentSubTokenSignPrefix = Sign.PLUS;
                            // don't treat as a delimiter but as a sign prefix - continue parsing next character
                            break;
                        }
                        if (isPotentiallyExponent == false) {
                            currentTokenValidDouble = false;
                        }
                    } else if (currentChar == '.') {
                        isPotentialDecimalNumber = currentTokenSubTokenIndex < 0 && (currentSubTokenBitmask & intSubTokenBitmask) != 0;
                    }

                    // everything we need to do at the end of a sub-token we also must do at the end of a token, so we share the logic
                    // in the next case - fallthrough is intended
                case TOKEN_DELIMITER_CHAR_CODE:
                    // everything we need to do at the end of a token we also must do at the end of a line, so we share the logic
                    // in the next case - fallthrough is intended
                case LINE_END_CODE:
                    boolean flushBufferedInfo = false;

                    // whether we are processing a subToken delimiter or a token delimiter, once we encounter a state that invalidates
                    // the current parsed entity, we abort and write all buffered info (tokens and subTokens) to the pattern and/or
                    // as arguments in the right order: multi-token, token, subTokens.
                    // breaking from this case without writing the buffered info should happen only when we are still within a token
                    // parsing, or within a multi-token parsing.

                    // currentSubTokenEndIndex is exclusive, meaning it points to the first character after the current subToken
                    int currentSubTokenEndIndex = (currentSubTokenSuffixStartIndex >= 0)
                        ? currentSubTokenSuffixStartIndex
                        : indexWithinRawMessage;
                    int currentSubTokenLength = currentSubTokenEndIndex - currentSubTokenStartIndex;

                    if (currentSubTokenLength == 0 || currentSubTokenLength == 1 && currentSubTokenSignPrefix != null) {
                        // empty subtokens, like `-`
                        currentSubTokenBitmask = 0;
                    }

                    currentTokenSubTokenIndex++;
                    if (currentSubTokenBitmask == 0 || currentTokenSubTokenIndex == compiledSchema.maxSubTokensPerToken) {
                        // we either already passed the maximum number of subTokens for any known token, or the current subToken is
                        // invalid - both indication that the current token is invalid
                        currentTokenBitmask = 0;
                    }

                    if (currentSubTokenSignPrefix == Sign.MINUS) {
                        currentSubTokenIntValue = -currentSubTokenIntValue;
                    }

                    CharSpecificParsingInfo delimiterParsingInfo = null;
                    if (currentTokenBitmask == 0) {
                        // no need to evaluate specific subToken types, the generic type would be enough to create generic arguments
                        flushBufferedInfo = true;
                    } else {
                        // on an interior-boundary split the delimiter is the boundary char at currentSubTokenSuffixStartIndex, NOT
                        // currentChar (which is the first content char of the next sub-token) - attribute the finalization to it so the
                        // schema decides whether the token survives the interior boundary
                        delimiterParsingInfo = charSpecificParsingInfos[interiorBoundarySplit
                            ? rawMessage.charAt(currentSubTokenSuffixStartIndex)
                            : currentChar];

                        // update the current token bitmask to include only valid tokens with the current delimiter character in the
                        // current subToken position
                        currentTokenBitmask &= delimiterParsingInfo.tokenBitmaskPerDelimiterPosition[currentTokenSubTokenIndex];

                        // here we enforce subToken specific constraints (numeric or string) to update the current subToken bitmask.
                        // We evaluate the position's string/hex subToken generator once and consult it in BOTH cases: a numeric subToken
                        // is also a valid hexadecimal subToken (digits are a subset of hex characters), so a length-constrained hex group
                        // (e.g. a UUID group like "426614174000") must still be recognized here, otherwise higher-level (token) matching
                        // would be prematurely eliminated. Where no token type expects a string/hex subToken for this (delimiter,
                        // position),
                        // the generator is null and behavior is unchanged.
                        ToIntFunction<SubstringView> subTokenBitmaskGenerator = delimiterParsingInfo.bitmaskGeneratorPerPosition == null
                            ? null
                            : delimiterParsingInfo.bitmaskGeneratorPerPosition[currentTokenSubTokenIndex];
                        int generatedSubTokenBitmask = 0;
                        if (subTokenBitmaskGenerator != null) {
                            substringView.set(currentSubTokenStartIndex, currentSubTokenEndIndex);
                            generatedSubTokenBitmask = subTokenBitmaskGenerator.applyAsInt(substringView);
                        }

                        if (currentSubTokenIntOverflow) {
                            // cannot be any integer-based type; keep only the non-numeric candidates so the
                            // token degrades to a keyword rather than reporting a wrapped value
                            currentSubTokenBitmask &= ~compiledSchema.allIntegerSubTokenBitmask;
                        }
                        if ((currentSubTokenBitmask & intSubTokenBitmask) != 0) {
                            // integer subToken: value-based subToken types, unioned with any hex/string subToken types the digits also
                            // match
                            int intSubTokenBitmaskValue;
                            if (currentSubTokenIntValue >= 0 && currentSubTokenIntValue < smallIntegerSubTokenUpperBound) {
                                // faster bitmask lookup for small integers
                                intSubTokenBitmaskValue = compiledSchema.smallIntegerSubTokenBitmasks[(int) currentSubTokenIntValue];
                            } else {
                                intSubTokenBitmaskValue = findBitmaskForInteger(
                                    currentSubTokenIntValue,
                                    compiledSchema.integerSubTokenBitmaskArrayRanges,
                                    compiledSchema.integerSubTokenBitmasks
                                );
                            }
                            currentSubTokenBitmask = intSubTokenBitmaskValue | generatedSubTokenBitmask;
                        } else if (subTokenBitmaskGenerator != null) {
                            // general string subToken
                            if (generatedSubTokenBitmask == 0) {
                                // not a specific subToken, so we keep only the generic subToken types
                                currentSubTokenBitmask &= genericSubTokenTypesBitmask;
                            } else {
                                // the subToken is valid, so we narrow it to the evaluated subToken types
                                currentSubTokenBitmask &= generatedSubTokenBitmask;
                                currentSubTokenIntValue = subTokenNumericValueRepresentationMap.applyAsInt(substringView);
                            }
                        } else {
                            // No structured format declares a specific sub-token after this delimiter at this position. Keep only the
                            // generic sub-token types (int/double/hex) instead of clearing outright, so a double part can survive across a
                            // double-class delimiter that no structured format uses as an interior delimiter (e.g. '+' in "1e+5"). Any
                            // non-generic token candidate is still eliminated by the higher-level narrowing below.
                            currentSubTokenBitmask &= genericSubTokenTypesBitmask;
                        }

                        // enforce exact character-length constraints ({n} on numeric subTokens): a length-constrained subToken type keeps
                        // its bit only when the actual character count matches (so leading zeros count, e.g. "080609" is a valid 6-digit
                        // compact date but "1109" is not).
                        currentSubTokenBitmask &= charLengthToAllowedSubTokenBitmask[Math.min(
                            currentSubTokenLength,
                            charLengthGateMaxIndex
                        )];

                        // update the current token bitmask based on all "on" bits in the current sub-token bitmask
                        currentTokenBitmask &= subTokenBitmaskRegistry.getHigherLevelBitmaskByPosition(
                            currentSubTokenBitmask,
                            currentTokenSubTokenIndex
                        );
                    }

                    // buffer the current subToken info. We also buffer a subToken whose bitmask is zero when it contains digits: such a
                    // token matched no specific type (its bitmask was cleared by mixing digits with letters or with a character outside
                    // every subToken charset, e.g. '#'), but a token that contains digits must never leak into the template as a literal -
                    // it falls back to a keyword placeholder in the emit loop below.
                    if (currentSubTokenBitmask != 0 || isCurSubTokenContainsDigits) {
                        bufferedSubTokensIndex++;
                        bufferedSubTokenBitmasks[bufferedSubTokensIndex] = currentSubTokenBitmask;
                        bufferedSubTokenStartIndexes[bufferedSubTokensIndex] = currentSubTokenStartIndex;
                        bufferedSubTokenIntValues[bufferedSubTokensIndex] = currentSubTokenIntValue;
                        bufferedSubTokenLengths[bufferedSubTokensIndex] = currentSubTokenLength;
                        bufferedSubTokenSigns[bufferedSubTokensIndex] = currentSubTokenSignPrefix;
                        bufferedSubTokenContainsDigits[bufferedSubTokensIndex] = isCurSubTokenContainsDigits;
                        if (bufferedSubTokensIndex == maxSubTokensPerMultiToken - 1) {
                            // we are at the maximum number of subTokens for any known multi-token so we must flush the buffered info
                            flushBufferedInfo = true;
                        }
                    }

                    if (currentTokenStartIndex < 0) {
                        // ending the first sub-token of the current token
                        currentTokenStartIndex = currentSubTokenStartIndex;
                        currentTokenSubTokenStartIndex = bufferedSubTokensIndex;
                    }

                    boolean finalizeMultiToken = false;
                    if (charType == TOKEN_DELIMITER_CHAR_CODE || charType == LINE_END_CODE) {
                        int currentTokenLength = currentSubTokenEndIndex - currentTokenStartIndex;
                        if (currentTokenLength == 0
                            && charType == TOKEN_DELIMITER_CHAR_CODE
                            && bufferedTokensIndex >= 0
                            && currentMultiTokenBitmask != 0) {
                            // Absorb empty tokens cause by consecutive token-delimiters: skip them token without breaking the
                            // multi-token and without counting an extra delimiter part, so the following real token continues
                            // the multi-token. The extra delimiter char stays inside the multi-token's contiguous span, so the emitted %T
                            // reconstructs over the actual padding.
                            resetSubTokenState();
                            resetTokenState();
                            break;
                        }
                        if (currentTokenLength == 0) {
                            // empty tokens (consecutive white spaces) should have a zero bitmask, so we must change from the default
                            // non-zero
                            currentTokenBitmask = 0;
                        }

                        // eliminate token types with the wrong number of subTokens/tokens
                        currentTokenBitmask &= compiledSchema.subTokenCountToTokenBitmask[currentTokenSubTokenIndex];

                        if (currentTokenBitmask != 0) {
                            TokenType currentToken = tokenBitmaskRegistry.getHighestPriorityType(currentTokenBitmask);
                            bufferedTokensIndex++;
                            bufferedTokens[bufferedTokensIndex] = currentToken;
                            bufferedTokenStartIndexes[bufferedTokensIndex] = currentTokenStartIndex;
                            bufferedTokenLengths[bufferedTokensIndex] = currentTokenLength;
                            bufferedTokenSubTokenFirstIndexes[bufferedTokensIndex] = currentTokenSubTokenStartIndex;
                            bufferedTokenSubTokenLastIndexes[bufferedTokensIndex] = bufferedSubTokensIndex;

                            isBufferedTokenDecimalNumber[bufferedTokensIndex] = isPotentialDecimalNumber
                                && currentToken.encodingType() == EncodingType.DOUBLE
                                && currentTokenSubTokenIndex == 1
                                && (currentSubTokenBitmask & intSubTokenBitmask) != 0;
                            bufferedTokenValidDouble[bufferedTokensIndex] = currentTokenValidDouble;

                            if (bufferedTokensIndex == 0) {
                                currentMultiTokenStartIndex = currentTokenStartIndex;
                            } else if (bufferedTokensIndex == maxTokensPerMultiToken - 1) {
                                // we reached the maximum number of tokens for any known multi-token, so we must flush the buffered info
                                flushBufferedInfo = true;
                            }

                            // update the current multi-token bitmask based on the current token
                            currentMultiTokenBitmask &= tokenBitmaskRegistry.getHigherLevelBitmaskByPosition(
                                currentTokenBitmask,
                                bufferedTokensIndex
                            );

                            if (currentMultiTokenBitmask != 0) {
                                // finalizing the current delimiter part, which would provide the indication whether it is
                                // time to finalize the current multi-token
                                int tmpDelimiterPartPosition = currentDelimiterPartPosition;
                                int tmpMultiTokenBitmask = currentMultiTokenBitmask;
                                if (currentSubTokenSuffixStartIndex >= 0) {
                                    for (int i = currentSubTokenSuffixStartIndex; i < indexWithinRawMessage; i++) {
                                        tmpDelimiterPartPosition++;
                                        CharSpecificParsingInfo suffixCharParsingInfo = charSpecificParsingInfos[rawMessage.charAt(i)];
                                        if (suffixCharParsingInfo != null) {
                                            int[] mtb2dpp = suffixCharParsingInfo.multiTokenBitmaskPerDelimiterPartPosition;
                                            if (mtb2dpp != null && tmpDelimiterPartPosition < mtb2dpp.length) {
                                                tmpMultiTokenBitmask &= mtb2dpp[tmpDelimiterPartPosition];
                                            } else {
                                                tmpMultiTokenBitmask = 0;
                                            }
                                        } else {
                                            tmpMultiTokenBitmask = 0;
                                        }
                                    }
                                }
                                tmpDelimiterPartPosition++;
                                if (delimiterParsingInfo.multiTokenBitmaskPerDelimiterPartPosition != null
                                    && tmpDelimiterPartPosition < delimiterParsingInfo.multiTokenBitmaskPerDelimiterPartPosition.length) {
                                    tmpMultiTokenBitmask &=
                                        delimiterParsingInfo.multiTokenBitmaskPerDelimiterPartPosition[tmpDelimiterPartPosition];
                                } else {
                                    tmpMultiTokenBitmask = 0;
                                }

                                if (tmpMultiTokenBitmask != 0) {
                                    // we are still within a valid multi-token parsing, so we can proceed to parse the next token
                                    currentMultiTokenBitmask = tmpMultiTokenBitmask;
                                    currentDelimiterPartPosition = tmpDelimiterPartPosition;

                                    if (charType == LINE_END_CODE) {
                                        // end of line reached - time to finalize the multi-token
                                        finalizeMultiToken = true;
                                    }
                                } else {
                                    if (bufferedTokensIndex > 0) {
                                        // having more that one token buffered and the switch from non-zero multi-token bitmask to zero
                                        // indicates that we should try to finalize the multi-token now
                                        finalizeMultiToken = true;
                                    }
                                    flushBufferedInfo = true;
                                }
                            } else {
                                flushBufferedInfo = true;
                            }
                        } else {
                            currentMultiTokenBitmask = 0;
                            flushBufferedInfo = true;
                        }
                        resetTokenState();
                    }

                    if (flushBufferedInfo || charType == LINE_END_CODE) {
                        int flushedTokens = 0;
                        int flushedSubTokens = 0;
                        if (finalizeMultiToken) {
                            // eliminate multi-token types with the wrong number of tokens or subTokens
                            currentMultiTokenBitmask &= compiledSchema.tokenCountToMultiTokenBitmask[bufferedTokensIndex];
                            currentMultiTokenBitmask &= compiledSchema.subTokenCountToMultiTokenBitmask[bufferedSubTokensIndex];

                            // eliminate multi-token types with the wrong delimiter parts total length
                            if (currentDelimiterPartPosition < delimiterPartsLengthToMultiTokenBitmask.length) {
                                currentMultiTokenBitmask &= delimiterPartsLengthToMultiTokenBitmask[currentDelimiterPartPosition];
                            } else {
                                currentMultiTokenBitmask = 0;
                            }

                            // todo - instead of all these thrown exceptions, we should log errors and continue parsing the best we can
                            if (currentMultiTokenBitmask != 0) {
                                MultiTokenType multiTokenType = multiTokenBitmaskRegistry.getUniqueType(currentMultiTokenBitmask);
                                if (multiTokenType != null) {
                                    Argument<?> argument = null;
                                    if (multiTokenType.getNumSubTokens() != bufferedSubTokensIndex + 1) {
                                        throw new IllegalStateException(
                                            String.format(
                                                Locale.ROOT,
                                                "Multi-token type %s expects %d subTokens, but there are only %d buffered subTokens",
                                                multiTokenType.name(),
                                                multiTokenType.getNumSubTokens(),
                                                bufferedSubTokensIndex + 1
                                            )
                                        );
                                    }
                                    if (multiTokenType.encodingType() == EncodingType.TIMESTAMP) {
                                        try {
                                            long timestampMillis = multiTokenType.getTimestampFormat()
                                                .toTimestamp(bufferedSubTokenIntValues);
                                            int currentMultiTokenEndIndex = bufferedTokenStartIndexes[bufferedTokensIndex]
                                                + bufferedTokenLengths[bufferedTokensIndex];
                                            int multiTokenLength = currentMultiTokenEndIndex - currentMultiTokenStartIndex;
                                            argument = new Timestamp(
                                                currentMultiTokenStartIndex,
                                                multiTokenLength,
                                                timestampMillis,
                                                multiTokenType.getTimestampFormat().getJavaTimeFormat()
                                            );
                                        } catch (DateTimeException e) {
                                            // The matched values do not form a valid calendar date/time (e.g. a compact yymmdd/HHMMSS whose
                                            // decomposition is out of range). This is not actually a timestamp: leave argument null so the
                                            // buffered tokens are emitted individually (as their own %I / etc. arguments) instead.
                                        }
                                    } else {
                                        throw new ParseException("Unknown multi-token type: " + multiTokenType.name());
                                    }
                                    if (argument != null) {
                                        emitArgument(templateArguments, rawMessage, argument);
                                        // multi-token generation consumes all buffered tokens and sub-tokens
                                        flushedTokens = bufferedTokensIndex + 1;
                                        flushedSubTokens = bufferedSubTokensIndex + 1;
                                    }
                                } else {
                                    throw new ParseException("Ambiguous multi-token type, schema should be changed");
                                }
                            } else {
                                // todo - invalid multi-token, we need to recalculate the buffered tokens and check if any sequence
                                // of them can form a valid multi-token. We should still
                            }
                            resetMultiTokenState();
                        }

                        // write each buffered token as a pattern argument
                        for (int i = flushedTokens; i <= bufferedTokensIndex; i++) {
                            TokenType tokenType = bufferedTokens[i];
                            Argument<?> argument;
                            try {
                                argument = switch (tokenType.encodingType) {
                                    case TIMESTAMP -> {
                                        if (i > 0) {
                                            // if we are here, it means that a valid multi-token timestamp was not formed and timestamp
                                            // tokens
                                            // cannot be non-first in a multi-token
                                            throw new ParseException(
                                                "Timestamp token cannot be the non-first in a multi-token, but found at position " + i
                                            );
                                        }
                                        try {
                                            long timestampMillis = tokenType.getTimestampFormat().toTimestamp(bufferedSubTokenIntValues);
                                            yield new Timestamp(
                                                bufferedTokenStartIndexes[i],
                                                bufferedTokenLengths[i],
                                                timestampMillis,
                                                tokenType.getTimestampFormat().getJavaTimeFormat()
                                            );
                                        } catch (DateTimeException e) {
                                            // Matched the shape but the values are not a valid calendar date/time (e.g. a compact
                                            // yyyymmdd that decomposes to month 13). Not actually a timestamp: yield null so the
                                            // token's sub-tokens are emitted individually. Mirrors the multi-token handling above.
                                            yield null;
                                        }
                                    }
                                    case INTEGER -> {
                                        int integerSubTokenIndex = bufferedTokenSubTokenFirstIndexes[i];
                                        yield new IntegerArgument(
                                            bufferedTokenStartIndexes[i],
                                            bufferedTokenLengths[i],
                                            bufferedSubTokenIntValues[integerSubTokenIndex],
                                            bufferedSubTokenSigns[integerSubTokenIndex]
                                        );
                                    }
                                    case DOUBLE -> {
                                        int firstSubTokenIndex = bufferedTokenSubTokenFirstIndexes[i];
                                        // Fast path for a simple decimal (int '.' int): compute from the pre-accumulated sub-token int
                                        // values, but ONLY when both parts fit an int (<= MAX_FAST_DECIMAL_DIGITS). A longer decimal would
                                        // overflow the int accumulators and produce a wrong value, so it falls through to parseDouble below
                                        // (correct, and still %F - a long decimal is a real double, not a keyword).
                                        if (isBufferedTokenDecimalNumber[i]
                                            && bufferedSubTokenLengths[firstSubTokenIndex] <= MAX_FAST_DECIMAL_DIGITS
                                            && bufferedSubTokenLengths[firstSubTokenIndex + 1] <= MAX_FAST_DECIMAL_DIGITS) {
                                            int fractionalSubTokenLength = bufferedSubTokenLengths[firstSubTokenIndex + 1];
                                            // guarded above by MAX_FAST_DECIMAL_DIGITS, so this fits an int
                                            long fractionalSubTokenIntValue = bufferedSubTokenIntValues[firstSubTokenIndex + 1];
                                            if (bufferedSubTokenSigns[firstSubTokenIndex] == Sign.MINUS) {
                                                fractionalSubTokenIntValue = -fractionalSubTokenIntValue;
                                            }
                                            // POW10 index is safe: fractionalSubTokenLength <= MAX_FAST_DECIMAL_DIGITS < POW10.length
                                            double doubleValue = bufferedSubTokenIntValues[firstSubTokenIndex] + fractionalSubTokenIntValue
                                                / POW10[fractionalSubTokenLength];
                                            yield new DoubleArgument(bufferedTokenStartIndexes[i], bufferedTokenLengths[i], doubleValue);
                                        } else if (isBufferedTokenDecimalNumber[i] || bufferedTokenValidDouble[i]) {
                                            // General double: a valid non-simple double (e.g. an exponent form), OR a simple decimal too
                                            // long
                                            // for the fast path. Parse directly (correct value, consistent %F). The try/catch is a fallback
                                            // for
                                            // rarer malformed shapes the interior-sign state does not cover (e.g. "1.2.3", "1e") - yield
                                            // null
                                            // so
                                            // the token's sub-tokens are emitted individually.
                                            try {
                                                yield new DoubleArgument(rawMessage, bufferedTokenStartIndexes[i], bufferedTokenLengths[i]);
                                            } catch (NumberFormatException e) {
                                                yield null;
                                            }
                                        } else {
                                            // interior non-exponent sign (e.g. a range "0-23"): not a double. Yield null so the token's
                                            // sub-tokens are emitted individually ("0-23" -> %I-%I). Decided during the scan, no rescan
                                            // here.
                                            yield null;
                                        }
                                    }
                                    case HEX -> new HexadecimalArgument(rawMessage, bufferedTokenStartIndexes[i], bufferedTokenLengths[i]);
                                    case IPV4 -> new IPv4Argument(
                                        bufferedTokenStartIndexes[i],
                                        bufferedTokenLengths[i],
                                        bufferedSubTokenIntValues,
                                        bufferedTokenSubTokenFirstIndexes[i]
                                    );
                                    case IPV4_ADDRESS -> {
                                        // An address with a port is recognized as one token but emitted as two typed arguments, the
                                        // address (%4) and the port (%I), so the template reads "%4:%I" and no combined type is needed
                                        // downstream. The address is added here; the port is yielded like any other single argument.
                                        int firstOctetIndex = bufferedTokenSubTokenFirstIndexes[i];
                                        int lastOctetIndex = firstOctetIndex + 3;
                                        int portIndex = firstOctetIndex + 4;
                                        int addressLength = bufferedSubTokenStartIndexes[lastOctetIndex]
                                            + bufferedSubTokenLengths[lastOctetIndex] - bufferedTokenStartIndexes[i];
                                        emitArgument(
                                            templateArguments,
                                            rawMessage,
                                            new IPv4Argument(
                                                bufferedTokenStartIndexes[i],
                                                addressLength,
                                                bufferedSubTokenIntValues,
                                                firstOctetIndex
                                            )
                                        );
                                        yield new IntegerArgument(
                                            bufferedSubTokenStartIndexes[portIndex],
                                            bufferedSubTokenLengths[portIndex],
                                            bufferedSubTokenIntValues[portIndex],
                                            bufferedSubTokenSigns[portIndex]
                                        );
                                    }
                                    case UUID -> new UUIDArgument(rawMessage, bufferedTokenStartIndexes[i], bufferedTokenLengths[i]);
                                    case LOCAL_TIME -> {
                                        // a time of day that did not become part of a full timestamp; its components follow any
                                        // tokens buffered before it, hence the offset (unlike a timestamp token, it need not be first)
                                        try {
                                            yield new LocalTimeArgument(
                                                bufferedTokenStartIndexes[i],
                                                bufferedTokenLengths[i],
                                                tokenType.getTimestampFormat()
                                                    .toMillisOfDay(bufferedSubTokenIntValues, bufferedTokenSubTokenFirstIndexes[i]),
                                                tokenType.getTimestampFormat().getJavaTimeFormat()
                                            );
                                        } catch (DateTimeException e) {
                                            yield null;
                                        }
                                    }
                                    default -> null;
                                };
                            } catch (IllegalArgumentException e) {
                                // The token matched a typed shape but its value cannot be decoded (e.g. a hex shape holding a
                                // sign). Keep it as a keyword over the same text, so one bad value never fails the message and
                                // never yields a wrong typed value.
                                argument = new KeywordArgument(rawMessage, bufferedTokenStartIndexes[i], bufferedTokenLengths[i]);
                            }
                            if (argument != null) {
                                emitArgument(templateArguments, rawMessage, argument);
                                flushedTokens++;
                                flushedSubTokens = bufferedTokenSubTokenLastIndexes[i] + 1;
                            } else if (i < bufferedTokensIndex) {
                                // A token with no argument of its own (e.g. a date that started a multi-token which did not
                                // complete) still yields its sub-tokens, before the next token's argument. Otherwise the next
                                // emitted token skips them, and they stay in the template as literal text (a template per day).
                                emitBufferedSubTokens(templateArguments, rawMessage, flushedSubTokens, bufferedTokenSubTokenLastIndexes[i]);
                                flushedSubTokens = bufferedTokenSubTokenLastIndexes[i] + 1;
                            }
                        }

                        emitBufferedSubTokens(templateArguments, rawMessage, flushedSubTokens, bufferedSubTokensIndex);
                        resetMultiTokenState();
                        resetTokenState();
                        resetBuffers();
                    }
                    resetSubTokenState();
                    break;
                case TOKEN_BOUNDARY_CHAR_CODE:
                    if (currentSubTokenStartIndex == indexWithinRawMessage) {
                        // this is a sub-token prefix
                        currentSubTokenPrefixEndIndex = indexWithinRawMessage;
                        currentSubTokenStartIndex = -1;
                    } else if (currentSubTokenSuffixStartIndex < 0) {
                        // this is the first sub-token boundary suffix character
                        currentSubTokenSuffixStartIndex = indexWithinRawMessage;
                    }
                    break;
                default:
            }

            if (interiorBoundarySplit) {
                // the sub-token before the interior boundary has just been finalized (and sub-token state reset); the current content
                // char is the first char of the fresh sub-token that follows the boundary. Apply its per-char contribution here, mirroring
                // the normal narrowing/digit handling that the switch performed for the (now finalized) preceding sub-token.
                currentSubTokenStartIndex = indexWithinRawMessage;
                if (isAsciiChar == false) {
                    currentSubTokenBitmask = 0;
                } else {
                    currentSubTokenBitmask &= charToSubTokenBitmask[currentChar];
                }
                if (isAsciiChar && charToCharType[currentChar] == DIGIT_CHAR_CODE) {
                    isCurSubTokenContainsDigits = true;
                    if (currentSubTokenIntValue > MAX_LONG_DIV_10
                        || (currentSubTokenIntValue == MAX_LONG_DIV_10 && (currentChar - '0') > MAX_LONG_LAST_DIGIT)) {
                        // the digit run exceeds long range; remember it so the sub-token is not reported
                        // as a number (it previously wrapped, silently producing a value not in the input)
                        currentSubTokenIntOverflow = true;
                    } else {
                        currentSubTokenIntValue = currentSubTokenIntValue * 10 + currentChar - '0';
                    }
                }
            }
        }
        finishTemplate(rawMessage, templateArguments);
        return templateArguments;
    }

    /**
     * Finds the bitmask for the current integer value in the compiled schema through binary search.
     * See {@link CompiledSchema#integerSubTokenBitmaskArrayRanges} for details.
     * This method is separated so that it would be easily testable. It is very likely to be inlined by the JIT compiler, but consider
     * adding it directly to the parsing loop.
     * This algorithm assumest that the last entry in the integerSubTokenBitmaskArrayRanges is always {@link Integer#MAX_VALUE}.
     * @param value the integer value to find the bitmask for
     * @return the bitmask for the given integer value.
     */
    static int findBitmaskForInteger(final long value, final int[] integerSubTokenBitmaskArrayRanges, final int[] integerSubTokenBitmasks) {
        int low = 0;
        int high = integerSubTokenBitmaskArrayRanges.length - 1;
        while (low < high) {
            int mid = (low + high) / 2;
            if (integerSubTokenBitmaskArrayRanges[mid] < value) {
                low = mid + 1;
            } else {
                high = mid;
            }
        }
        return integerSubTokenBitmasks[low];
    }
}
