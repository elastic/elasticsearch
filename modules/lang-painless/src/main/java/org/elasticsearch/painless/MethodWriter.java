/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.painless;

import org.elasticsearch.painless.lookup.PainlessCast;
import org.elasticsearch.painless.lookup.PainlessMethod;
import org.elasticsearch.painless.lookup.def;
import org.objectweb.asm.ClassVisitor;
import org.objectweb.asm.Label;
import org.objectweb.asm.Opcodes;
import org.objectweb.asm.Type;
import org.objectweb.asm.commons.GeneratorAdapter;
import org.objectweb.asm.commons.Method;

import java.lang.reflect.Modifier;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.Deque;
import java.util.List;

import static org.elasticsearch.painless.WriterConstants.ARRAY_STORE_BOOLEAN;
import static org.elasticsearch.painless.WriterConstants.ARRAY_STORE_BYTE;
import static org.elasticsearch.painless.WriterConstants.ARRAY_STORE_CHAR;
import static org.elasticsearch.painless.WriterConstants.ARRAY_STORE_DOUBLE;
import static org.elasticsearch.painless.WriterConstants.ARRAY_STORE_FLOAT;
import static org.elasticsearch.painless.WriterConstants.ARRAY_STORE_INT;
import static org.elasticsearch.painless.WriterConstants.ARRAY_STORE_LONG;
import static org.elasticsearch.painless.WriterConstants.ARRAY_STORE_OBJECT;
import static org.elasticsearch.painless.WriterConstants.ARRAY_STORE_SHORT;
import static org.elasticsearch.painless.WriterConstants.CANCELLATION_POLL_INTERVAL;
import static org.elasticsearch.painless.WriterConstants.CANCEL_POLL_FIELD;
import static org.elasticsearch.painless.WriterConstants.CHAR_TO_STRING;
import static org.elasticsearch.painless.WriterConstants.CLASS_TYPE;
import static org.elasticsearch.painless.WriterConstants.DEF_BOOTSTRAP_HANDLE;
import static org.elasticsearch.painless.WriterConstants.DEF_TO_B_BOOLEAN;
import static org.elasticsearch.painless.WriterConstants.DEF_TO_B_BYTE_EXPLICIT;
import static org.elasticsearch.painless.WriterConstants.DEF_TO_B_BYTE_IMPLICIT;
import static org.elasticsearch.painless.WriterConstants.DEF_TO_B_CHARACTER_EXPLICIT;
import static org.elasticsearch.painless.WriterConstants.DEF_TO_B_CHARACTER_IMPLICIT;
import static org.elasticsearch.painless.WriterConstants.DEF_TO_B_DOUBLE_EXPLICIT;
import static org.elasticsearch.painless.WriterConstants.DEF_TO_B_DOUBLE_IMPLICIT;
import static org.elasticsearch.painless.WriterConstants.DEF_TO_B_FLOAT_EXPLICIT;
import static org.elasticsearch.painless.WriterConstants.DEF_TO_B_FLOAT_IMPLICIT;
import static org.elasticsearch.painless.WriterConstants.DEF_TO_B_INTEGER_EXPLICIT;
import static org.elasticsearch.painless.WriterConstants.DEF_TO_B_INTEGER_IMPLICIT;
import static org.elasticsearch.painless.WriterConstants.DEF_TO_B_LONG_EXPLICIT;
import static org.elasticsearch.painless.WriterConstants.DEF_TO_B_LONG_IMPLICIT;
import static org.elasticsearch.painless.WriterConstants.DEF_TO_B_SHORT_EXPLICIT;
import static org.elasticsearch.painless.WriterConstants.DEF_TO_B_SHORT_IMPLICIT;
import static org.elasticsearch.painless.WriterConstants.DEF_TO_P_BOOLEAN;
import static org.elasticsearch.painless.WriterConstants.DEF_TO_P_BYTE_EXPLICIT;
import static org.elasticsearch.painless.WriterConstants.DEF_TO_P_BYTE_IMPLICIT;
import static org.elasticsearch.painless.WriterConstants.DEF_TO_P_CHAR_EXPLICIT;
import static org.elasticsearch.painless.WriterConstants.DEF_TO_P_CHAR_IMPLICIT;
import static org.elasticsearch.painless.WriterConstants.DEF_TO_P_DOUBLE_EXPLICIT;
import static org.elasticsearch.painless.WriterConstants.DEF_TO_P_DOUBLE_IMPLICIT;
import static org.elasticsearch.painless.WriterConstants.DEF_TO_P_FLOAT_EXPLICIT;
import static org.elasticsearch.painless.WriterConstants.DEF_TO_P_FLOAT_IMPLICIT;
import static org.elasticsearch.painless.WriterConstants.DEF_TO_P_INT_EXPLICIT;
import static org.elasticsearch.painless.WriterConstants.DEF_TO_P_INT_IMPLICIT;
import static org.elasticsearch.painless.WriterConstants.DEF_TO_P_LONG_EXPLICIT;
import static org.elasticsearch.painless.WriterConstants.DEF_TO_P_LONG_IMPLICIT;
import static org.elasticsearch.painless.WriterConstants.DEF_TO_P_SHORT_EXPLICIT;
import static org.elasticsearch.painless.WriterConstants.DEF_TO_P_SHORT_IMPLICIT;
import static org.elasticsearch.painless.WriterConstants.DEF_TO_STRING_EXPLICIT;
import static org.elasticsearch.painless.WriterConstants.DEF_TO_STRING_IMPLICIT;
import static org.elasticsearch.painless.WriterConstants.DEF_UTIL_TYPE;
import static org.elasticsearch.painless.WriterConstants.LAMBDA_ALLOC_BOOTSTRAP_HANDLE;
import static org.elasticsearch.painless.WriterConstants.LAMBDA_BOOTSTRAP_HANDLE;
import static org.elasticsearch.painless.WriterConstants.MAX_STRING_CONCAT_ARGS;
import static org.elasticsearch.painless.WriterConstants.NOT_INLINED_ARRAY_ACCESS_TYPE;
import static org.elasticsearch.painless.WriterConstants.NOT_INLINED_METHODS_TYPE;
import static org.elasticsearch.painless.WriterConstants.PAINLESS_ERROR_TYPE;
import static org.elasticsearch.painless.WriterConstants.RUNNABLE_RUN;
import static org.elasticsearch.painless.WriterConstants.RUNNABLE_TYPE;
import static org.elasticsearch.painless.WriterConstants.STRING_CONCAT_BOOTSTRAP_HANDLE;
import static org.elasticsearch.painless.WriterConstants.STRING_TO_CHAR;
import static org.elasticsearch.painless.WriterConstants.STRING_TYPE;
import static org.elasticsearch.painless.WriterConstants.TO_STRING_BYTE;
import static org.elasticsearch.painless.WriterConstants.TO_STRING_INT;
import static org.elasticsearch.painless.WriterConstants.TO_STRING_LONG;
import static org.elasticsearch.painless.WriterConstants.TO_STRING_SHORT;
import static org.elasticsearch.painless.WriterConstants.UTILITY_TYPE;

/**
 * Extension of {@link GeneratorAdapter} with some utility methods.
 * <p>
 * Set of methods used during the writing phase of compilation
 * shared by the nodes of the Painless tree.
 */
public final class MethodWriter extends GeneratorAdapter {
    private final BitSet statements;
    private final CompilerSettings settings;

    private final Deque<List<Type>> stringConcatArgs = new ArrayDeque<>();

    public MethodWriter(int access, Method method, ClassVisitor cw, BitSet statements, CompilerSettings settings) {
        super(
            Opcodes.ASM5,
            cw.visitMethod(access, method.getName(), method.getDescriptor(), null, null),
            access,
            method.getName(),
            method.getDescriptor()
        );

        this.statements = statements;
        this.settings = settings;
    }

    /**
     * Marks a new statement boundary.
     * <p>
     * This is invoked for each statement boundary (leaf {@code S*} nodes).
     */
    public void writeStatementOffset(Location location) {
        int offset = location.getOffset();
        // ensure we don't have duplicate stuff going in here. can catch bugs
        // (e.g. nodes get assigned wrong offsets by antlr walker)
        // TODO: introduce a way to ignore internal statements so this assert is not triggered
        // TODO: https://github.com/elastic/elasticsearch/issues/51836
        // assert statements.get(offset) == false;
        statements.set(offset);
    }

    /**
     * Encodes the offset into the line number table as {@code offset + 1}.
     * <p>
     * This is invoked before instructions that can hit exceptions.
     */
    public void writeDebugInfo(Location location) {
        // TODO: maybe track these in bitsets too? this is trickier...
        Label label = new Label();
        visitLabel(label);
        visitLineNumber(location.getOffset() + 1, label);
    }

    public void writeLoopCounter(int slot, Location location) {
        assert slot != -1;
        writeDebugInfo(location);
        final Label end = new Label();

        iinc(slot, -1);
        visitVarInsn(Opcodes.ILOAD, slot);
        push(0);
        ifICmp(GeneratorAdapter.GT, end);
        throwException(PAINLESS_ERROR_TYPE, "The maximum number of statements that can be executed in a loop has been reached.");
        mark(end);
    }

    /**
     * Emits a decrement of the script's persistent {@code $cancelPoll} counter and, when it reaches
     * zero, invokes the cancel {@link Runnable} and resets the counter to {@link
     * WriterConstants#CANCELLATION_POLL_INTERVAL}. This is the low-level counterpart to {@link
     * #writeLoopCounter(int, Location)}: the caller is responsible for resolving the slots and for
     * guarding against a null runnable. The script receiver in {@code scriptThisSlot} must already
     * hold a {@code $cancelPoll} field of type {@code int}.
     *
     * @param scriptThisSlot slot holding the script receiver that owns the {@code $cancelPoll} field
     * @param runnableSlot   slot holding the non-null cancel {@link Runnable}
     */
    public void writeCancellationPoll(int scriptThisSlot, int runnableSlot) {
        Label skip = new Label();

        visitVarInsn(Opcodes.ALOAD, scriptThisSlot);
        dup();
        getField(CLASS_TYPE, CANCEL_POLL_FIELD, Type.INT_TYPE);
        push(-1);
        math(MethodWriter.ADD, Type.INT_TYPE);
        dupX1();
        putField(CLASS_TYPE, CANCEL_POLL_FIELD, Type.INT_TYPE);
        ifZCmp(MethodWriter.GT, skip);

        visitVarInsn(Opcodes.ALOAD, runnableSlot);
        invokeInterface(RUNNABLE_TYPE, RUNNABLE_RUN);
        visitVarInsn(Opcodes.ALOAD, scriptThisSlot);
        push(CANCELLATION_POLL_INTERVAL);
        putField(CLASS_TYPE, CANCEL_POLL_FIELD, Type.INT_TYPE);

        mark(skip);
    }

    public void writeCast(PainlessCast cast) {
        if (cast == null) {
            return;
        }
        if (cast.originalType == char.class && cast.targetType == String.class) {
            invokeStatic(UTILITY_TYPE, CHAR_TO_STRING);
        } else if (cast.originalType == String.class && cast.targetType == char.class) {
            invokeStatic(UTILITY_TYPE, STRING_TO_CHAR);
        } else if (cast.unboxOriginalType != null && cast.boxTargetType != null) {
            unbox(getType(cast.unboxOriginalType));
            writeCast(cast.unboxOriginalType, cast.boxTargetType);
            box(getType(cast.boxTargetType));
        } else if (cast.unboxOriginalType != null) {
            unbox(getType(cast.unboxOriginalType));
            writeCast(cast.originalType, cast.targetType);
        } else if (cast.unboxTargetType != null) {
            writeCast(cast.originalType, cast.targetType);
            unbox(getType(cast.unboxTargetType));
        } else if (cast.boxOriginalType != null) {
            box(getType(cast.boxOriginalType));
            writeCast(cast.originalType, cast.targetType);
        } else if (cast.boxTargetType != null) {
            writeCast(cast.originalType, cast.targetType);
            box(getType(cast.boxTargetType));
        } else if (cast.originalType == def.class) {
            if (cast.explicitCast) {
                if (cast.targetType == boolean.class) invokeStatic(DEF_UTIL_TYPE, DEF_TO_P_BOOLEAN);
                else if (cast.targetType == byte.class) invokeStatic(DEF_UTIL_TYPE, DEF_TO_P_BYTE_EXPLICIT);
                else if (cast.targetType == short.class) invokeStatic(DEF_UTIL_TYPE, DEF_TO_P_SHORT_EXPLICIT);
                else if (cast.targetType == char.class) invokeStatic(DEF_UTIL_TYPE, DEF_TO_P_CHAR_EXPLICIT);
                else if (cast.targetType == int.class) invokeStatic(DEF_UTIL_TYPE, DEF_TO_P_INT_EXPLICIT);
                else if (cast.targetType == long.class) invokeStatic(DEF_UTIL_TYPE, DEF_TO_P_LONG_EXPLICIT);
                else if (cast.targetType == float.class) invokeStatic(DEF_UTIL_TYPE, DEF_TO_P_FLOAT_EXPLICIT);
                else if (cast.targetType == double.class) invokeStatic(DEF_UTIL_TYPE, DEF_TO_P_DOUBLE_EXPLICIT);
                else if (cast.targetType == Boolean.class) invokeStatic(DEF_UTIL_TYPE, DEF_TO_B_BOOLEAN);
                else if (cast.targetType == Byte.class) invokeStatic(DEF_UTIL_TYPE, DEF_TO_B_BYTE_EXPLICIT);
                else if (cast.targetType == Short.class) invokeStatic(DEF_UTIL_TYPE, DEF_TO_B_SHORT_EXPLICIT);
                else if (cast.targetType == Character.class) invokeStatic(DEF_UTIL_TYPE, DEF_TO_B_CHARACTER_EXPLICIT);
                else if (cast.targetType == Integer.class) invokeStatic(DEF_UTIL_TYPE, DEF_TO_B_INTEGER_EXPLICIT);
                else if (cast.targetType == Long.class) invokeStatic(DEF_UTIL_TYPE, DEF_TO_B_LONG_EXPLICIT);
                else if (cast.targetType == Float.class) invokeStatic(DEF_UTIL_TYPE, DEF_TO_B_FLOAT_EXPLICIT);
                else if (cast.targetType == Double.class) invokeStatic(DEF_UTIL_TYPE, DEF_TO_B_DOUBLE_EXPLICIT);
                else if (cast.targetType == String.class) invokeStatic(DEF_UTIL_TYPE, DEF_TO_STRING_EXPLICIT);
                else {
                    writeCast(cast.originalType, cast.targetType);
                }
            } else {
                if (cast.targetType == boolean.class) invokeStatic(DEF_UTIL_TYPE, DEF_TO_P_BOOLEAN);
                else if (cast.targetType == byte.class) invokeStatic(DEF_UTIL_TYPE, DEF_TO_P_BYTE_IMPLICIT);
                else if (cast.targetType == short.class) invokeStatic(DEF_UTIL_TYPE, DEF_TO_P_SHORT_IMPLICIT);
                else if (cast.targetType == char.class) invokeStatic(DEF_UTIL_TYPE, DEF_TO_P_CHAR_IMPLICIT);
                else if (cast.targetType == int.class) invokeStatic(DEF_UTIL_TYPE, DEF_TO_P_INT_IMPLICIT);
                else if (cast.targetType == long.class) invokeStatic(DEF_UTIL_TYPE, DEF_TO_P_LONG_IMPLICIT);
                else if (cast.targetType == float.class) invokeStatic(DEF_UTIL_TYPE, DEF_TO_P_FLOAT_IMPLICIT);
                else if (cast.targetType == double.class) invokeStatic(DEF_UTIL_TYPE, DEF_TO_P_DOUBLE_IMPLICIT);
                else if (cast.targetType == Boolean.class) invokeStatic(DEF_UTIL_TYPE, DEF_TO_B_BOOLEAN);
                else if (cast.targetType == Byte.class) invokeStatic(DEF_UTIL_TYPE, DEF_TO_B_BYTE_IMPLICIT);
                else if (cast.targetType == Short.class) invokeStatic(DEF_UTIL_TYPE, DEF_TO_B_SHORT_IMPLICIT);
                else if (cast.targetType == Character.class) invokeStatic(DEF_UTIL_TYPE, DEF_TO_B_CHARACTER_IMPLICIT);
                else if (cast.targetType == Integer.class) invokeStatic(DEF_UTIL_TYPE, DEF_TO_B_INTEGER_IMPLICIT);
                else if (cast.targetType == Long.class) invokeStatic(DEF_UTIL_TYPE, DEF_TO_B_LONG_IMPLICIT);
                else if (cast.targetType == Float.class) invokeStatic(DEF_UTIL_TYPE, DEF_TO_B_FLOAT_IMPLICIT);
                else if (cast.targetType == Double.class) invokeStatic(DEF_UTIL_TYPE, DEF_TO_B_DOUBLE_IMPLICIT);
                else if (cast.targetType == String.class) invokeStatic(DEF_UTIL_TYPE, DEF_TO_STRING_IMPLICIT);
                else {
                    writeCast(cast.originalType, cast.targetType);
                }
            }
        } else {
            writeCast(cast.originalType, cast.targetType);
        }
    }

    private void writeCast(Class<?> from, Class<?> to) {
        if (from.equals(to)) {
            return;
        }

        if (from != boolean.class && from.isPrimitive() && to != boolean.class && to.isPrimitive()) {
            cast(getType(from), getType(to));
        } else {
            if (to.isAssignableFrom(from) == false) {
                checkCast(getType(to));
            }
        }
    }

    /**
     * Proxy the box method to use valueOf instead to ensure that the modern boxing methods are used.
     */
    @Override
    public void box(Type type) {
        valueOf(type);
    }

    public static Type getType(Class<?> clazz) {
        if (clazz.isArray()) {
            Class<?> component = clazz.getComponentType();
            int dimensions = 1;

            while (component.isArray()) {
                component = component.getComponentType();
                ++dimensions;
            }

            if (component == def.class) {
                char[] braces = new char[dimensions];
                Arrays.fill(braces, '[');

                return Type.getType(new String(braces) + Type.getType(Object.class).getDescriptor());
            }
        } else if (clazz == def.class) {
            return Type.getType(Object.class);
        }

        return Type.getType(clazz);
    }

    /**
     * Writes a store into an array at an index that the script computes. The stack holds the array, the index and the value.
     *
     * @param elementType the type of the elements of the array
     */
    public void storeArrayElement(Type elementType) {
        Method store = switch (elementType.getSort()) {
            case Type.BOOLEAN -> ARRAY_STORE_BOOLEAN;
            case Type.BYTE -> ARRAY_STORE_BYTE;
            case Type.SHORT -> ARRAY_STORE_SHORT;
            case Type.CHAR -> ARRAY_STORE_CHAR;
            case Type.INT -> ARRAY_STORE_INT;
            case Type.LONG -> ARRAY_STORE_LONG;
            case Type.FLOAT -> ARRAY_STORE_FLOAT;
            case Type.DOUBLE -> ARRAY_STORE_DOUBLE;
            case Type.OBJECT, Type.ARRAY -> ARRAY_STORE_OBJECT;
            default -> throw new IllegalStateException("cannot store into an array with elements of type [" + elementType + "]");
        };
        invokeStatic(NOT_INLINED_ARRAY_ACCESS_TYPE, store);
    }

    /** Starts a new string concat.
     * @return the size of arguments pushed to stack (the object that does string concats, e.g. a StringBuilder)
     */
    public List<Type> writeNewStrings() {
        List<Type> list = new ArrayList<>();
        stringConcatArgs.push(list);
        return list;
    }

    /**
     * Adds the value on top of the stack as an operand of the current string concat. A {@code byte}, {@code short}, {@code int} or
     * {@code long} operand is converted to a string first, by a method that the JVM does not inline.
     */
    public void writeAppendStrings(Class<?> clazz) {
        List<Type> currentConcat = stringConcatArgs.peek();
        Method toString = clazz == byte.class ? TO_STRING_BYTE
            : clazz == short.class ? TO_STRING_SHORT
            : clazz == int.class ? TO_STRING_INT
            : clazz == long.class ? TO_STRING_LONG
            : null;
        if (toString == null) {
            currentConcat.add(getType(clazz));
        } else {
            invokeStatic(NOT_INLINED_METHODS_TYPE, toString);
            currentConcat.add(STRING_TYPE);
        }
        // prevent too many concat args.
        // If there are too many, do the actual concat:
        if (currentConcat.size() >= MAX_STRING_CONCAT_ARGS) {
            writeToStrings();
            currentConcat = writeNewStrings();
            // add the return value type as new first param for next concat:
            currentConcat.add(STRING_TYPE);
        }
    }

    public void writeToStrings() {
        final String desc = Type.getMethodDescriptor(STRING_TYPE, stringConcatArgs.pop().toArray(Type[]::new));
        invokeDynamic("concat", desc, STRING_CONCAT_BOOTSTRAP_HANDLE);
    }

    /** Writes a dynamic binary instruction: returnType, lhs, and rhs can be different */
    public void writeDynamicBinaryInstruction(
        Location location,
        Class<?> returnType,
        Class<?> lhs,
        Class<?> rhs,
        Operation operation,
        int flags
    ) {
        Type methodType = Type.getMethodType(getType(returnType), getType(lhs), getType(rhs));

        switch (operation) {
            case MUL -> invokeDefCall("mul", methodType, DefBootstrap.BINARY_OPERATOR, flags);
            case DIV -> invokeDefCall("div", methodType, DefBootstrap.BINARY_OPERATOR, flags);
            case REM -> invokeDefCall("rem", methodType, DefBootstrap.BINARY_OPERATOR, flags);
            case ADD -> {
                // if either side is primitive, then the + operator should always throw NPE on null,
                // so we don't need a special NPE guard.
                // otherwise, we need to allow nulls for possible string concatenation.
                boolean hasPrimitiveArg = lhs.isPrimitive() || rhs.isPrimitive();
                if (hasPrimitiveArg == false) {
                    flags |= DefBootstrap.OPERATOR_ALLOWS_NULL;
                }
                invokeDefCall("add", methodType, DefBootstrap.BINARY_OPERATOR, flags);
            }
            case SUB -> invokeDefCall("sub", methodType, DefBootstrap.BINARY_OPERATOR, flags);
            case LSH -> invokeDefCall("lsh", methodType, DefBootstrap.SHIFT_OPERATOR, flags);
            case USH -> invokeDefCall("ush", methodType, DefBootstrap.SHIFT_OPERATOR, flags);
            case RSH -> invokeDefCall("rsh", methodType, DefBootstrap.SHIFT_OPERATOR, flags);
            case BWAND -> invokeDefCall("and", methodType, DefBootstrap.BINARY_OPERATOR, flags);
            case XOR -> invokeDefCall("xor", methodType, DefBootstrap.BINARY_OPERATOR, flags);
            case BWOR -> invokeDefCall("or", methodType, DefBootstrap.BINARY_OPERATOR, flags);
            default -> throw location.createError(new IllegalStateException("Illegal tree structure."));
        }
    }

    /** Writes a static binary instruction */
    public void writeBinaryInstruction(Location location, Class<?> clazz, Operation operation) {
        if ((clazz == float.class || clazz == double.class)
            && (operation == Operation.LSH
                || operation == Operation.USH
                || operation == Operation.RSH
                || operation == Operation.BWAND
                || operation == Operation.XOR
                || operation == Operation.BWOR)) {
            throw location.createError(new IllegalStateException("Illegal tree structure."));
        }

        switch (operation) {
            case MUL -> math(GeneratorAdapter.MUL, getType(clazz));
            case DIV -> math(GeneratorAdapter.DIV, getType(clazz));
            case REM -> math(GeneratorAdapter.REM, getType(clazz));
            case ADD -> math(GeneratorAdapter.ADD, getType(clazz));
            case SUB -> math(GeneratorAdapter.SUB, getType(clazz));
            case LSH -> math(GeneratorAdapter.SHL, getType(clazz));
            case USH -> math(GeneratorAdapter.USHR, getType(clazz));
            case RSH -> math(GeneratorAdapter.SHR, getType(clazz));
            case BWAND -> math(GeneratorAdapter.AND, getType(clazz));
            case XOR -> math(GeneratorAdapter.XOR, getType(clazz));
            case BWOR -> math(GeneratorAdapter.OR, getType(clazz));
            default -> throw location.createError(new IllegalStateException("Illegal tree structure."));
        }
    }

    public void writeDup(final int size, final int xsize) {
        if (size == 1) {
            if (xsize == 2) {
                dupX2();
            } else if (xsize == 1) {
                dupX1();
            } else {
                dup();
            }
        } else if (size == 2) {
            if (xsize == 2) {
                dup2X2();
            } else if (xsize == 1) {
                dup2X1();
            } else {
                dup2();
            }
        }
    }

    public void writePop(final int size) {
        if (size == 1) {
            pop();
        } else if (size == 2) {
            pop2();
        }
    }

    @Override
    public void endMethod() {
        if (stringConcatArgs != null && stringConcatArgs.isEmpty() == false) {
            throw new IllegalStateException("String concat bytecode not completed.");
        }
        super.endMethod();
    }

    @Override
    public void visitEnd() {
        throw new AssertionError("Should never call this method on MethodWriter, use endMethod() instead");
    }

    /**
     * Writes a dynamic call for a def method.
     * @param name method name
     * @param methodType callsite signature
     * @param flavor type of call
     * @param params flavor-specific parameters
     */
    public void invokeDefCall(String name, Type methodType, int flavor, Object... params) {
        Object[] args = new Object[params.length + 2];
        args[0] = settings.getInitialCallSiteDepth();
        args[1] = flavor;
        System.arraycopy(params, 0, args, 2, params.length);
        invokeDynamic(name, methodType.getDescriptor(), DEF_BOOTSTRAP_HANDLE, args);
    }

    /**
     * Writes a dynamic call for a method reference with a {@code def} receiver, resolved by {@link DefBootstrap#REFERENCE}.
     * <p>
     * A charging reference has pushed the script after the receiver, so the call site takes a trailing {@link WriterConstants#CLASS_TYPE}
     * parameter and passes the charge flag as an extra bootstrap argument. Both are omitted when not charging, which is what keeps
     * call sites byte-for-byte identical while allocation tracking is disabled.
     *
     * @param name method name
     * @param interfaceType the functional interface the reference produces
     * @param receiverType the captured receiver
     * @param interfaceCanonicalTypeName canonical type name of the functional interface, resolved at runtime
     * @param chargesAllocation whether the runtime-resolved target is charged per invocation
     */
    public void invokeDefReferenceCall(
        String name,
        Type interfaceType,
        Type receiverType,
        String interfaceCanonicalTypeName,
        boolean pushesScript,
        boolean chargesAllocation
    ) {
        if (pushesScript) {
            // The script follows the receiver. The flag says whether to charge the target.
            Type methodType = Type.getMethodType(interfaceType, receiverType, CLASS_TYPE);
            invokeDefCall(name, methodType, DefBootstrap.REFERENCE, interfaceCanonicalTypeName, chargesAllocation ? 1 : 0);
        } else {
            invokeDefCall(name, Type.getMethodType(interfaceType, receiverType), DefBootstrap.REFERENCE, interfaceCanonicalTypeName);
        }
    }

    public void invokeMethodCall(PainlessMethod painlessMethod) {
        Type type = Type.getType(painlessMethod.javaMethod().getDeclaringClass());
        Method method = Method.getMethod(painlessMethod.javaMethod());

        if (Modifier.isStatic(painlessMethod.javaMethod().getModifiers())) {
            // invokeStatic assumes that the owner class is not an interface, so this is a
            // special case for interfaces where the interface method boolean needs to be set to
            // true to reference the appropriate class constant when calling a static interface
            // method since java 8 did not check, but java 9 and 10 do
            if (painlessMethod.javaMethod().getDeclaringClass().isInterface()) {
                visitMethodInsn(
                    Opcodes.INVOKESTATIC,
                    type.getInternalName(),
                    painlessMethod.javaMethod().getName(),
                    method.getDescriptor(),
                    true
                );
            } else {
                invokeStatic(type, method);
            }
        } else if (painlessMethod.javaMethod().getDeclaringClass().isInterface()) {
            invokeInterface(type, method);
        } else {
            invokeVirtual(type, method);
        }
    }

    public void invokeLambdaCall(FunctionRef functionRef) {
        // A charging reference threads four extra static args (script capture index + estimator owner/name/descriptor) so the
        // generated lambda charges per invocation. Typed references capture the script first, so the index is 0.
        boolean chargesAllocation = functionRef.chargesAllocation;

        int size = 7 + functionRef.delegateInjections.length;
        if (chargesAllocation) {
            size += 4;
        }

        Object[] args = new Object[size];
        int i = 0;
        args[i++] = Type.getMethodType(functionRef.interfaceMethodType.toMethodDescriptorString());
        args[i++] = functionRef.delegateClassName;
        args[i++] = functionRef.delegateInvokeType;
        args[i++] = functionRef.delegateMethodName;
        args[i++] = Type.getMethodType(functionRef.delegateMethodType.toMethodDescriptorString());
        args[i++] = functionRef.isDelegateInterface ? 1 : 0;
        args[i++] = functionRef.isDelegateAugmented ? 1 : 0;
        if (chargesAllocation) {
            java.lang.reflect.Method estimator = functionRef.allocationEstimator;
            args[i++] = 0;
            args[i++] = Type.getInternalName(estimator.getDeclaringClass());
            args[i++] = estimator.getName();
            args[i++] = Method.getMethod(estimator).getDescriptor();
        }
        System.arraycopy(functionRef.delegateInjections, 0, args, i, functionRef.delegateInjections.length);

        invokeDynamic(
            functionRef.interfaceMethodName,
            functionRef.getFactoryMethodDescriptor(),
            chargesAllocation ? LAMBDA_ALLOC_BOOTSTRAP_HANDLE : LAMBDA_BOOTSTRAP_HANDLE,
            args
        );
    }
}
