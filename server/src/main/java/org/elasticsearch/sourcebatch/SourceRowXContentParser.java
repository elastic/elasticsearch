/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.sourcebatch;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.core.RestApiVersion;
import org.elasticsearch.xcontent.DeprecationHandler;
import org.elasticsearch.xcontent.NamedXContentRegistry;
import org.elasticsearch.xcontent.Text;
import org.elasticsearch.xcontent.XContentLocation;
import org.elasticsearch.xcontent.XContentParseException;
import org.elasticsearch.xcontent.XContentString;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xcontent.support.AbstractXContentParser;

import java.io.IOException;
import java.nio.CharBuffer;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;

/**
 * An {@link org.elasticsearch.xcontent.XContentParser} that walks a pre-built {@link SchemaNode} tree,
 * reading values directly from a {@link SourceRow} without intermediate allocations.
 *
 * <p>The {@link SchemaNode} tree is built once per batch from the {@link SourceSchema} and reused
 * across all rows. Each parser instance holds a reference to a specific row's data.
 *
 * <p>The parser emits tokens by walking the tree depth-first: for each object node it emits
 * {@code FIELD_NAME, START_OBJECT}, then recurses into children, then {@code END_OBJECT}.
 * For leaf nodes it emits {@code FIELD_NAME} then the value token.
 */
public final class SourceRowXContentParser extends AbstractXContentParser {

    /**
     * A node in the schema tree. Built once per batch from {@link SourceSchema}.
     * Object nodes have children; leaf nodes have a column index into the row data.
     */
    public static final class SchemaNode {
        final String name;
        final int leafColumnIndex; // -1 for object nodes
        final SchemaNode[] children; // null for leaf nodes

        private SchemaNode(String name, int leafColumnIndex, SchemaNode[] children) {
            this.name = name;
            this.leafColumnIndex = leafColumnIndex;
            this.children = children;
        }

        static SchemaNode leaf(String name, int columnIndex) {
            return new SchemaNode(name, columnIndex, null);
        }

        static SchemaNode object(String name, SchemaNode[] children) {
            return new SchemaNode(name, -1, children);
        }

        public String name() {
            return name;
        }

        public int leafColumnIndex() {
            return leafColumnIndex;
        }

        public SchemaNode[] children() {
            return children;
        }

        public boolean isLeaf() {
            return children == null;
        }
    }

    /**
     * Builds a schema tree from an {@link SourceSchema}. Call once per batch, reuse across rows.
     */
    public static SchemaNode buildSchemaTree(SourceSchema schema) {
        // Group children by parent index in a single pass over each level
        int nonLeafCount = schema.nonLeafCount();
        int leafCount = schema.leafCount();

        @SuppressWarnings("unchecked")
        List<Integer>[] nonLeafChildren = (List<Integer>[]) new List<?>[nonLeafCount];
        for (int i = 1; i < nonLeafCount; i++) {
            int parent = schema.getNonLeafParent(i);
            if (nonLeafChildren[parent] == null) {
                nonLeafChildren[parent] = new ArrayList<>();
            }
            nonLeafChildren[parent].add(i);
        }

        @SuppressWarnings("unchecked")
        List<Integer>[] leafChildren = (List<Integer>[]) new List<?>[nonLeafCount];
        for (int leafIdx = 0; leafIdx < leafCount; leafIdx++) {
            int parent = schema.getLeafParent(leafIdx);
            if (leafChildren[parent] == null) {
                leafChildren[parent] = new ArrayList<>();
            }
            leafChildren[parent].add(leafIdx);
        }

        return buildObjectNode("", 0, schema, nonLeafChildren, leafChildren);
    }

    private static SchemaNode buildObjectNode(
        String name,
        int nonLeafIdx,
        SourceSchema schema,
        List<Integer>[] nonLeafChildren,
        List<Integer>[] leafChildren
    ) {
        List<SchemaNode> childList = new ArrayList<>();

        List<Integer> objectChildren = nonLeafChildren[nonLeafIdx];
        if (objectChildren != null) {
            for (int childIdx : objectChildren) {
                childList.add(buildObjectNode(schema.getNonLeafName(childIdx), childIdx, schema, nonLeafChildren, leafChildren));
            }
        }

        List<Integer> leafChildList = leafChildren[nonLeafIdx];
        if (leafChildList != null) {
            for (int leafIdx : leafChildList) {
                childList.add(SchemaNode.leaf(schema.getLeafName(leafIdx), leafIdx));
            }
        }

        return SchemaNode.object(name, childList.toArray(new SchemaNode[0]));
    }

    // Tree and row data
    private final SchemaNode root;
    private final SourceRow row;

    // Walk state: stack of (node, childIndex) pairs
    private SchemaNode[] nodeStack = new SchemaNode[16];
    private int[] childIdxStack = new int[16];
    private int stackDepth;

    // Current state
    private Token currentToken;
    private String currentName;
    private boolean closed;

    // Cached value for current leaf
    private byte currentType;
    /** The column of the current scalar double, whose dense column may hold the client's spelling; -1 otherwise. */
    private int scalarDoubleCol = -1;
    /** The array reader on the current DOUBLE element, whose text is its stored spelling or its canonical rendering. */
    private ArrayReader doubleElementReader;
    /** The stored spelling of the current key-value double, when it has one; {@code null} otherwise. */
    private String keyValueDoubleText;
    private int cachedInt;
    private long cachedLong;
    private float cachedFloat;
    private double cachedDouble;
    private Text cachedText;
    private BytesRef cachedBinary;

    // Pending child to emit content for after FIELD_NAME
    private SchemaNode pendingChild;

    // Compound iteration stack (arrays and key-value objects within arrays)
    private static final byte COMPOUND_ARRAY = 0;
    private static final byte COMPOUND_KV = 1;
    private Object[] compoundReaders = new Object[4]; // ArrayReader or KeyValueReader
    private byte[] compoundTypes = new byte[4];
    private boolean[] compoundNeedValue = new boolean[4]; // for KV frames: true after emitting FIELD_NAME
    private int compoundDepth;

    // Whether we've emitted the root START_OBJECT yet
    private boolean started;

    public SourceRowXContentParser(SchemaNode root, SourceRow row) {
        this(root, row, NamedXContentRegistry.EMPTY, DeprecationHandler.IGNORE_DEPRECATIONS);
    }

    /**
     * @param registry used to resolve named objects, e.g. the queries a percolator field parses out of the document
     * @param deprecationHandler notified of deprecated usages encountered while parsing
     */
    public SourceRowXContentParser(SchemaNode root, SourceRow row, NamedXContentRegistry registry, DeprecationHandler deprecationHandler) {
        super(registry, deprecationHandler, RestApiVersion.current());
        this.root = root;
        this.row = row;
    }

    /**
     * Position the parser directly at a leaf column's value, as if the tree walk had just
     * emitted the leaf's FIELD_NAME and the caller consumed it. After this call,
     * {@link #currentToken()} is the leaf's VALUE_* token and the typed accessors
     * ({@link #longValue()}, {@link #doubleValue()}, {@link #text()}, {@link #numberValue()},
     * etc.) read from that leaf.
     */
    public Token positionAtLeafValue(int leafColumnIndex) {
        this.stackDepth = 0;
        this.compoundDepth = 0;
        this.pendingChild = null;
        // mark as started so subsequent nextToken() calls don't emit a stray START_OBJECT
        this.started = true;
        return emitLeafValue(leafColumnIndex);
    }

    @Override
    public Token nextToken() throws IOException {
        if (closed) {
            return null;
        }

        if (compoundDepth > 0) {
            return nextCompoundToken();
        }

        // Emit root START_OBJECT first
        if (started == false) {
            started = true;
            push(root);
            currentToken = Token.START_OBJECT;
            return currentToken;
        }

        // If we have a pending child (just emitted its FIELD_NAME), emit its content
        if (pendingChild != null) {
            SchemaNode child = pendingChild;
            pendingChild = null;
            if (child.isLeaf()) {
                return emitLeafValue(child.leafColumnIndex);
            } else {
                push(child);
                currentToken = Token.START_OBJECT;
                return currentToken;
            }
        }

        // Walk the tree
        return walkNext();
    }

    private Token walkNext() {
        while (stackDepth > 0) {
            SchemaNode node = nodeStack[stackDepth - 1];
            int childIdx = childIdxStack[stackDepth - 1];

            if (childIdx < node.children.length) {
                SchemaNode child = node.children[childIdx];
                childIdxStack[stackDepth - 1]++;

                if (child.isLeaf()) {
                    if (row.isAbsent(child.leafColumnIndex)) {
                        continue;
                    }
                } else if (hasAnyPresent(child) == false) {
                    continue;
                }

                // Emit FIELD_NAME, defer content to next call
                currentName = child.name;
                currentToken = Token.FIELD_NAME;
                pendingChild = child;
                return currentToken;
            } else {
                // All children visited — pop and emit END_OBJECT
                pop();
                currentToken = Token.END_OBJECT;
                return currentToken;
            }
        }

        // Stack empty — done
        currentToken = null;
        return null;
    }

    private boolean hasAnyPresent(SchemaNode node) {
        if (node.isLeaf()) {
            return row.isAbsent(node.leafColumnIndex) == false;
        }
        for (SchemaNode child : node.children) {
            if (hasAnyPresent(child)) {
                return true;
            }
        }
        return false;
    }

    private Token emitLeafValue(int colIdx) {
        currentType = row.getTypeByte(colIdx);
        switch (currentType) {
            case SourceValueType.INT -> {
                cachedInt = row.getIntValue(colIdx);
                currentToken = Token.VALUE_NUMBER;
            }
            case SourceValueType.LONG -> {
                cachedLong = row.getLongValue(colIdx);
                currentToken = Token.VALUE_NUMBER;
            }
            case SourceValueType.FLOAT -> {
                cachedFloat = row.getFloatValue(colIdx);
                currentToken = Token.VALUE_NUMBER;
            }
            case SourceValueType.DOUBLE, SourceValueType.DOUBLE_TEXT -> {
                // A DOUBLE_TEXT row is a double that a union row stores with its spelling; the column renders either one
                currentType = SourceValueType.DOUBLE;
                cachedDouble = row.getDoubleValue(colIdx);
                scalarDoubleCol = colIdx;
                doubleElementReader = null;
                keyValueDoubleText = null;
                currentToken = Token.VALUE_NUMBER;
            }
            case SourceValueType.STRING -> {
                cachedText = row.getStringValue(colIdx);
                currentToken = Token.VALUE_STRING;
            }
            case SourceValueType.TRUE, SourceValueType.FALSE -> currentToken = Token.VALUE_BOOLEAN;
            case SourceValueType.BINARY -> {
                cachedBinary = row.getBinaryValue(colIdx);
                currentToken = Token.VALUE_EMBEDDED_OBJECT;
            }
            case SourceValueType.UNION_ARRAY, SourceValueType.FIXED_ARRAY -> {
                pushCompound(row.getArrayValue(colIdx), COMPOUND_ARRAY);
                currentToken = Token.START_ARRAY;
            }
            case SourceValueType.KEY_VALUE -> {
                pushCompound(row.getKeyValue(colIdx), COMPOUND_KV);
                currentToken = Token.START_OBJECT;
            }
            default -> currentToken = Token.VALUE_NULL;
        }
        return currentToken;
    }

    private Token nextCompoundToken() {
        byte frameType = compoundTypes[compoundDepth - 1];
        if (frameType == COMPOUND_ARRAY) {
            return nextArrayFrameToken();
        } else {
            return nextKvFrameToken();
        }
    }

    private Token nextArrayFrameToken() {
        ArrayReader reader = (ArrayReader) compoundReaders[compoundDepth - 1];
        if (reader.next()) {
            return emitArrayElementValue(reader);
        } else {
            popCompound();
            currentToken = Token.END_ARRAY;
            return currentToken;
        }
    }

    private Token emitArrayElementValue(ArrayReader reader) {
        byte elemType = reader.type();
        switch (elemType) {
            case SourceValueType.INT -> {
                currentType = SourceValueType.INT;
                cachedInt = reader.intValue();
                currentToken = Token.VALUE_NUMBER;
            }
            case SourceValueType.LONG -> {
                currentType = SourceValueType.LONG;
                cachedLong = reader.longValue();
                currentToken = Token.VALUE_NUMBER;
            }
            case SourceValueType.FLOAT -> {
                currentType = SourceValueType.FLOAT;
                cachedFloat = reader.floatValue();
                currentToken = Token.VALUE_NUMBER;
            }
            case SourceValueType.DOUBLE, SourceValueType.DOUBLE_TEXT -> {
                // A DOUBLE_TEXT element is a double stored with its spelling; the reader renders either one
                currentType = SourceValueType.DOUBLE;
                cachedDouble = reader.doubleValue();
                scalarDoubleCol = -1;
                doubleElementReader = reader;
                keyValueDoubleText = null;
                currentToken = Token.VALUE_NUMBER;
            }
            case SourceValueType.STRING -> {
                currentType = SourceValueType.STRING;
                cachedText = reader.textValue();
                currentToken = Token.VALUE_STRING;
            }
            case SourceValueType.TRUE, SourceValueType.FALSE -> {
                currentType = elemType;
                currentToken = Token.VALUE_BOOLEAN;
            }
            case SourceValueType.NULL -> {
                currentType = SourceValueType.NULL;
                currentToken = Token.VALUE_NULL;
            }
            case SourceValueType.KEY_VALUE -> {
                pushCompound(reader.nestedKeyValue(), COMPOUND_KV);
                currentToken = Token.START_OBJECT;
            }
            case SourceValueType.UNION_ARRAY, SourceValueType.FIXED_ARRAY -> {
                pushCompound(reader.nestedArray(), COMPOUND_ARRAY);
                currentToken = Token.START_ARRAY;
            }
            default -> throw new IllegalStateException("Unexpected array element type: " + elemType);
        }
        return currentToken;
    }

    private Token nextKvFrameToken() {
        KeyValueReader kv = (KeyValueReader) compoundReaders[compoundDepth - 1];
        if (compoundNeedValue[compoundDepth - 1]) {
            compoundNeedValue[compoundDepth - 1] = false;
            return emitKvValue(kv);
        }
        if (kv.next()) {
            currentName = kv.key();
            currentToken = Token.FIELD_NAME;
            compoundNeedValue[compoundDepth - 1] = true;
        } else {
            popCompound();
            currentToken = Token.END_OBJECT;
        }
        return currentToken;
    }

    private Token emitKvValue(KeyValueReader kv) {
        byte kvType = kv.type();
        switch (kvType) {
            case SourceValueType.INT -> {
                currentType = SourceValueType.INT;
                cachedInt = kv.intValue();
                currentToken = Token.VALUE_NUMBER;
            }
            case SourceValueType.LONG -> {
                currentType = SourceValueType.LONG;
                cachedLong = kv.longValue();
                currentToken = Token.VALUE_NUMBER;
            }
            case SourceValueType.FLOAT -> {
                currentType = SourceValueType.FLOAT;
                cachedFloat = kv.floatValue();
                currentToken = Token.VALUE_NUMBER;
            }
            case SourceValueType.DOUBLE, SourceValueType.DOUBLE_TEXT -> {
                // A DOUBLE_TEXT value is a double stored with its spelling
                currentType = SourceValueType.DOUBLE;
                cachedDouble = kv.doubleValue();
                scalarDoubleCol = -1;
                doubleElementReader = null;
                keyValueDoubleText = kvType == SourceValueType.DOUBLE_TEXT ? kv.stringValue() : null;
                currentToken = Token.VALUE_NUMBER;
            }
            case SourceValueType.STRING -> {
                currentType = SourceValueType.STRING;
                cachedText = new Text(kv.stringValue());
                currentToken = Token.VALUE_STRING;
            }
            case SourceValueType.TRUE, SourceValueType.FALSE -> {
                currentType = kvType;
                currentToken = Token.VALUE_BOOLEAN;
            }
            case SourceValueType.NULL -> {
                currentType = SourceValueType.NULL;
                currentToken = Token.VALUE_NULL;
            }
            case SourceValueType.KEY_VALUE -> {
                pushCompound(kv.nestedKeyValue(), COMPOUND_KV);
                currentToken = Token.START_OBJECT;
            }
            case SourceValueType.UNION_ARRAY, SourceValueType.FIXED_ARRAY -> {
                pushCompound(kv.nestedArray(), COMPOUND_ARRAY);
                currentToken = Token.START_ARRAY;
            }
            default -> throw new IllegalStateException("Unexpected key-value type: " + kvType);
        }
        return currentToken;
    }

    private void pushCompound(Object reader, byte type) {
        if (compoundDepth >= compoundReaders.length) {
            int newLen = compoundReaders.length * 2;
            Object[] newReaders = new Object[newLen];
            byte[] newTypes = new byte[newLen];
            boolean[] newNeedValue = new boolean[newLen];
            System.arraycopy(compoundReaders, 0, newReaders, 0, compoundDepth);
            System.arraycopy(compoundTypes, 0, newTypes, 0, compoundDepth);
            System.arraycopy(compoundNeedValue, 0, newNeedValue, 0, compoundDepth);
            compoundReaders = newReaders;
            compoundTypes = newTypes;
            compoundNeedValue = newNeedValue;
        }
        compoundReaders[compoundDepth] = reader;
        compoundTypes[compoundDepth] = type;
        compoundNeedValue[compoundDepth] = false;
        compoundDepth++;
    }

    private void popCompound() {
        compoundDepth--;
        compoundReaders[compoundDepth] = null;
    }

    private void push(SchemaNode node) {
        if (stackDepth >= nodeStack.length) {
            int newLen = nodeStack.length * 2;
            SchemaNode[] newNodes = new SchemaNode[newLen];
            int[] newIdx = new int[newLen];
            System.arraycopy(nodeStack, 0, newNodes, 0, stackDepth);
            System.arraycopy(childIdxStack, 0, newIdx, 0, stackDepth);
            nodeStack = newNodes;
            childIdxStack = newIdx;
        }
        nodeStack[stackDepth] = node;
        childIdxStack[stackDepth] = 0;
        stackDepth++;
    }

    private void pop() {
        stackDepth--;
        nodeStack[stackDepth] = null;
    }

    @Override
    public Token currentToken() {
        return currentToken;
    }

    @Override
    public String currentName() {
        return currentName;
    }

    @Override
    public String text() {
        // With no current token, before the first token or after the last, this throws NullPointerException, as the JSON parser does.
        if (currentToken.isValue() == false) {
            throw new IllegalArgumentException("Expected text at " + getTokenLocation() + " but found " + currentToken);
        }
        return switch (currentToken) {
            case VALUE_STRING -> cachedText.string();
            case VALUE_NUMBER -> switch (currentType) {
                case SourceValueType.INT -> Integer.toString(cachedInt);
                case SourceValueType.LONG -> Long.toString(cachedLong);
                case SourceValueType.FLOAT -> Float.toString(cachedFloat);
                case SourceValueType.DOUBLE -> doubleText();
                default -> throw new IllegalStateException("Unexpected number type: " + currentType);
            };
            case VALUE_BOOLEAN -> Boolean.toString(currentType == SourceValueType.TRUE);
            case VALUE_NULL -> "null";
            case VALUE_EMBEDDED_OBJECT -> "";
            default -> throw new IllegalStateException("Unexpected token: " + currentToken);
        };
    }

    @Override
    public CharBuffer charBuffer() {
        return CharBuffer.wrap(text());
    }

    @Override
    public Object objectText() {
        return switch (currentToken) {
            case VALUE_STRING -> text();
            case VALUE_NUMBER -> numberValue();
            case VALUE_BOOLEAN -> doBooleanValue();
            case VALUE_NULL -> null;
            default -> text();
        };
    }

    @Override
    public Object objectBytes() {
        return switch (currentToken) {
            case VALUE_STRING -> charBuffer();
            case VALUE_NUMBER -> numberValue();
            case VALUE_BOOLEAN -> doBooleanValue();
            case VALUE_NULL -> null;
            default -> charBuffer();
        };
    }

    /**
     * The text of the current double: the client's spelling when the value was stored with one, else its canonical
     * rendering. A scalar sits in a column that renders it: a dense DOUBLE column from its sidecar (see
     * {@code EscfColumnData#lexicalForms()}), a union from its {@code DOUBLE_TEXT} row. An array element is rendered by its
     * reader, and a key-value value's spelling was read with the value.
     */
    private String doubleText() {
        if (scalarDoubleCol >= 0) {
            return row.getStringValue(scalarDoubleCol).string();
        }
        if (doubleElementReader != null) {
            return doubleElementReader.textValue().string();
        }
        if (keyValueDoubleText != null) {
            return keyValueDoubleText;
        }
        return Double.toString(cachedDouble);
    }

    @Override
    public XContentString optimizedText() {
        if (currentToken.isValue() == false) {
            throw new IllegalArgumentException("Expected text at " + getTokenLocation() + " but found " + currentToken);
        }
        if (currentType == SourceValueType.STRING) {
            return cachedText;
        }
        return new Text(text());
    }

    @Override
    public boolean hasTextCharacters() {
        return false;
    }

    @Override
    public char[] textCharacters() {
        return text().toCharArray();
    }

    @Override
    public int textLength() {
        return text().length();
    }

    @Override
    public int textOffset() {
        return 0;
    }

    /*
     * The typed accessors below are what the row-path mappers call when a field falls back to this parser, and callers such as
     * {@code ignore_malformed} rely on a value of the wrong type or out of range making the parser throw an
     * {@link IllegalArgumentException}, as the JSON parser does ({@link XContentParseException} is one). So they throw that, with
     * messages modelled on the JSON parser's, and never an {@link IllegalStateException} or a silently wrapped value for input a
     * caller can produce.
     */

    /** The exception for a numeric accessor read on a token that is not a number. */
    private XContentParseException notNumeric() {
        return new XContentParseException(
            getTokenLocation(),
            "Current token (" + currentToken + ") not numeric, can not use numeric value accessors"
        );
    }

    /**
     * The error for a number token whose type is none of the four number types, which {@code numericType()} makes unreachable.
     * An internal invariant, not caller input: it asserts in tests and is an {@link IllegalStateException} rather than an
     * {@link Error} in production, so it cannot take the node down.
     */
    private IllegalStateException unexpectedNumberType() {
        final String message = "unexpected number type [" + currentType + "]";
        assert false : message;
        return new IllegalStateException(message);
    }

    private XContentParseException outOfRange(Object value, String type, Object min, Object max) {
        return new XContentParseException(
            getTokenLocation(),
            "Numeric value (" + value + ") out of range of " + type + " (" + min + " - " + max + ")"
        );
    }

    /**
     * The type of the number the parser is on. {@code currentType} is the type of the last value read and is not reset when the parser
     * moves to a token that is not a value, such as a field name or the start of an object, so on any token other than a number it
     * still describes an earlier value, and an accessor reading it would return that value instead of throwing as the JSON parser does.
     */
    private byte numericType() {
        if (currentToken != Token.VALUE_NUMBER) {
            throw notNumeric();
        }
        return currentType;
    }

    @Override
    public Number numberValue() {
        return switch (numericType()) {
            case SourceValueType.INT -> cachedInt;
            case SourceValueType.LONG -> cachedLong;
            case SourceValueType.FLOAT -> cachedFloat;
            case SourceValueType.DOUBLE -> cachedDouble;
            default -> throw unexpectedNumberType();
        };
    }

    @Override
    public NumberType numberType() {
        return switch (numericType()) {
            case SourceValueType.INT -> NumberType.INT;
            case SourceValueType.LONG -> NumberType.LONG;
            case SourceValueType.FLOAT -> NumberType.FLOAT;
            case SourceValueType.DOUBLE -> NumberType.DOUBLE;
            default -> throw unexpectedNumberType();
        };
    }

    @Override
    protected boolean doBooleanValue() {
        if (currentToken != Token.VALUE_BOOLEAN) {
            throw new XContentParseException(getTokenLocation(), "Current token (" + currentToken + ") not of boolean type");
        }
        return currentType == SourceValueType.TRUE;
    }

    @Override
    protected short doShortValue() {
        final int value = doIntValue();
        if (value < Short.MIN_VALUE || value > Short.MAX_VALUE) {
            throw outOfRange(value, "short", Short.MIN_VALUE, Short.MAX_VALUE);
        }
        return (short) value;
    }

    @Override
    protected int doIntValue() {
        return switch (numericType()) {
            case SourceValueType.INT -> cachedInt;
            case SourceValueType.LONG -> toInt(cachedLong);
            case SourceValueType.FLOAT -> toInt(cachedFloat);
            case SourceValueType.DOUBLE -> toInt(cachedDouble);
            default -> throw unexpectedNumberType();
        };
    }

    private int toInt(long value) {
        if (value < Integer.MIN_VALUE || value > Integer.MAX_VALUE) {
            throw outOfRange(value, "int", Integer.MIN_VALUE, Integer.MAX_VALUE);
        }
        return (int) value;
    }

    private int toInt(double value) {
        if (value < Integer.MIN_VALUE || value > Integer.MAX_VALUE) {
            throw outOfRange(value, "int", Integer.MIN_VALUE, Integer.MAX_VALUE);
        }
        return (int) value;
    }

    @Override
    protected long doLongValue() {
        return switch (numericType()) {
            case SourceValueType.LONG -> cachedLong;
            case SourceValueType.INT -> cachedInt;
            case SourceValueType.FLOAT -> toLong(cachedFloat);
            case SourceValueType.DOUBLE -> toLong(cachedDouble);
            default -> throw unexpectedNumberType();
        };
    }

    private long toLong(double value) {
        if (value < Long.MIN_VALUE || value > Long.MAX_VALUE) {
            throw outOfRange(value, "long", Long.MIN_VALUE, Long.MAX_VALUE);
        }
        return (long) value;
    }

    @Override
    protected float doFloatValue() {
        return switch (numericType()) {
            case SourceValueType.FLOAT -> cachedFloat;
            // Narrowing a double near a float midpoint needs its text, so that the float matches the JSON parser's: the
            // client's spelling when the value kept one, else the canonical rendering (see doubleText).
            case SourceValueType.DOUBLE -> FloatNarrowing.isFloatMidpoint(cachedDouble)
                ? Float.parseFloat(doubleText())
                : (float) cachedDouble;
            case SourceValueType.INT -> (float) cachedInt;
            case SourceValueType.LONG -> (float) cachedLong;
            default -> throw unexpectedNumberType();
        };
    }

    @Override
    protected double doDoubleValue() {
        return switch (numericType()) {
            case SourceValueType.DOUBLE -> cachedDouble;
            case SourceValueType.FLOAT -> cachedFloat;
            case SourceValueType.INT -> cachedInt;
            case SourceValueType.LONG -> (double) cachedLong;
            default -> throw unexpectedNumberType();
        };
    }

    @Override
    public byte[] binaryValue() {
        if (currentToken == Token.VALUE_STRING) {
            // Mirror JSON parsers: binary fields are supplied as base64 strings unless the column carries raw bytes.
            return Base64.getDecoder().decode(text());
        }
        return BytesRef.deepCopyOf(cachedBinary).bytes;
    }

    @Override
    public XContentLocation getTokenLocation() {
        // TODO: Handle
        return new XContentLocation(0, 0);
    }

    @Override
    public XContentLocation getCurrentLocation() {
        // TODO: Handle
        return new XContentLocation(0, 0);
    }

    @Override
    public XContentType contentType() {
        // TODO: Handle
        return XContentType.JSON;
    }

    @Override
    public void skipChildren() throws IOException {
        if (currentToken == Token.START_OBJECT || currentToken == Token.START_ARRAY) {
            int depth = 1;
            while (depth > 0) {
                Token t = nextToken();
                if (t == null) break;
                if (t == Token.START_OBJECT || t == Token.START_ARRAY) depth++;
                if (t == Token.END_OBJECT || t == Token.END_ARRAY) depth--;
            }
        }
    }

    @Override
    public boolean isClosed() {
        return closed;
    }

    @Override
    public void close() {
        closed = true;
    }

    @Override
    public void allowDuplicateKeys(boolean allowDuplicateKeys) {
        // no-op
    }
}
