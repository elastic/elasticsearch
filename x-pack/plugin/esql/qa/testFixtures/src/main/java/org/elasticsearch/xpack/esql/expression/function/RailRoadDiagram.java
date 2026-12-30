/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function;

import net.nextencia.rrdiagram.grammar.model.Expression;
import net.nextencia.rrdiagram.grammar.model.GrammarToRRDiagram;
import net.nextencia.rrdiagram.grammar.model.Literal;
import net.nextencia.rrdiagram.grammar.model.Repetition;
import net.nextencia.rrdiagram.grammar.model.Rule;
import net.nextencia.rrdiagram.grammar.model.Sequence;
import net.nextencia.rrdiagram.grammar.model.SpecialSequence;
import net.nextencia.rrdiagram.grammar.rrdiagram.RRDiagram;
import net.nextencia.rrdiagram.grammar.rrdiagram.RRDiagramToSVG;
import net.nextencia.rrdiagram.grammar.rrdiagram.RRElement;
import net.nextencia.rrdiagram.grammar.rrdiagram.RRText;

import org.elasticsearch.common.util.LazyInitializable;

import java.awt.Font;
import java.awt.FontFormatException;
import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Set;

/**
 * Generates <a href="https://en.wikipedia.org/wiki/Syntax_diagram">railroad diagrams</a> for docs.
 */
public class RailRoadDiagram {
    /**
     * The font to use in the diagrams. This is loaded from the classpath.
     * If we tried to use the built-in font the rendering would be dependent
     * on whatever fonts you have installed. And, since the world can't agree
     * on fonts, that'd be chaos. So, instead, we load Roboto Mono.
     */
    private static final LazyInitializable<Font, IOException> FONT = new LazyInitializable<>(() -> loadFont().deriveFont(20.0F));

    /**
     * Generate a railroad diagram for a function. The output would look like
     * {@code FOO(a, b, c)}.
     */
    static String functionSignature(FunctionDefinition definition) throws IOException {
        return toSvg(svgSequence(definition));
    }

    /**
     * Generate the text form of a function's signature, like {@code FOO(a[, b])}.
     * Square brackets mark optional arguments and {@code ...} marks arguments
     * that can repeat. The docs show this next to the railroad diagram so that
     * the signature can be copied, and so that it is readable by anything that
     * can't see the image.
     * <p>
     *     The diagram draws all trailing optional arguments as one group, which
     *     reads as "all or none". The text is more precise: it nests the brackets
     *     wherever the function can be called with fewer arguments. So
     *     {@code BUCKET}, which supports two, four or five arguments, renders as
     *     {@code BUCKET(field, buckets[, from, to[, options]])}.
     * </p>
     * @param argCounts the numbers of arguments that the function supports being called with
     */
    static String functionSignatureText(FunctionDefinition definition, Set<Integer> argCounts) {
        String name = definition.name().toUpperCase(Locale.ROOT);
        if (definition.name().equals("case")) {
            // The generic rendering can't show that the condition and the value repeat as a pair
            return name + "(condition1, trueValue1[, condition2, trueValue2, ...][, elseValue])";
        }
        if (definition.name().equals("json_string")) {
            return name + "(key1, value1[, key2, value2, ...])";
        }
        Expression[] expressions = svgSequence(definition).getExpressions();
        StringBuilder text = new StringBuilder();
        int argsBefore = 0;
        for (int i = 0; i < expressions.length; i++) {
            // The last expression is the closing parenthesis, so the one before it holds any trailing optional arguments
            boolean trailing = i == expressions.length - 2;
            if (trailing && expressions[i] instanceof Repetition repetition && isOptionalGroup(repetition)) {
                text.append(optionalGroupText(repetition.getExpression(), argsBefore, argCounts));
            } else {
                text.append(toText(expressions[i]));
            }
            argsBefore += countArgs(expressions[i]);
        }
        return text.toString();
    }

    private static boolean isOptionalGroup(Repetition repetition) {
        return repetition.getMinRepetitionCount() == 0 && Integer.valueOf(1).equals(repetition.getMaxRepetitionCount());
    }

    /**
     * Render a group of trailing optional arguments, opening a nested bracket after
     * each argument that the function supports stopping at.
     */
    private static String optionalGroupText(Expression group, int argsBefore, Set<Integer> argCounts) {
        Expression[] items = group instanceof Sequence sequence && group instanceof RepeatingArg == false
            ? sequence.getExpressions()
            : new Expression[] { group };
        int groupArgs = countArgs(group);
        StringBuilder text = new StringBuilder("[");
        int depth = 1;
        int seen = 0;
        for (Expression item : items) {
            text.append(toText(item));
            if (item instanceof Arg) {
                seen++;
                if (seen < groupArgs && argCounts.contains(argsBefore + seen)) {
                    text.append("[");
                    depth++;
                }
            }
        }
        return text.append("]".repeat(depth)).toString();
    }

    private static int countArgs(Expression expression) {
        if (expression instanceof Arg || expression instanceof RepeatingArg) {
            return 1;
        }
        if (expression instanceof Sequence sequence) {
            int count = 0;
            for (Expression e : sequence.getExpressions()) {
                count += countArgs(e);
            }
            return count;
        }
        if (expression instanceof Repetition repetition) {
            return countArgs(repetition.getExpression());
        }
        return 0;
    }

    /**
     * Render the internal representation of a signature as text. This walks the
     * same representation that we render to SVG so the two can't disagree.
     */
    private static String toText(Expression expression) {
        if (expression instanceof RepeatingArg repeating) {
            return repeating.text + ", ...";
        }
        if (expression instanceof Sequence sequence) {
            StringBuilder text = new StringBuilder();
            for (Expression e : sequence.getExpressions()) {
                text.append(toText(e));
            }
            return text.toString();
        }
        if (expression instanceof Repetition repetition) {
            String text = toText(repetition.getExpression());
            if (repetition.getMaxRepetitionCount() == null) {
                text += ", ...";
            }
            return repetition.getMinRepetitionCount() == 0 ? "[" + text + "]" : text;
        }
        if (expression instanceof Syntax syntax) {
            return syntax.text.equals(",") ? ", " : syntax.text;
        }
        if (expression instanceof Name name) {
            return name.text;
        }
        if (expression instanceof Arg arg) {
            return arg.text;
        }
        throw new IllegalArgumentException("can't render [" + expression + "] as text");
    }

    /**
     * Create the internal representation of a function signature.
     * Useful for unit testing the SVG output without having to parse SVG.
     */
    static Sequence svgSequence(FunctionDefinition definition) {
        List<Expression> expressions = new ArrayList<>();
        expressions.add(new Name(definition.name().toUpperCase(Locale.ROOT)));
        expressions.add(new Syntax("("));

        if (definition.name().equals("case")) {
            // CASE is so weird let's just hack this together manually
            Sequence seq = new Sequence(new Literal("condition"), new Syntax(","), new Literal("trueValue"));
            expressions.add(new Repetition(seq, 1, null));
            expressions.add(new Repetition(new Literal("elseValue"), 0, 1));
        } else if (definition.name().equals("json_string")) {
            // Arguments are alternating key/value pairs, not a repeating value list.
            Sequence seq = new Sequence(new Literal("key"), new Syntax(","), new Literal("value"));
            expressions.add(new Repetition(seq, 1, null));
        } else {
            List<Expression> argExpressions = new ArrayList<>();
            List<Expression> repetitionExpressions = new ArrayList<>();
            List<EsqlFunctionRegistry.ArgSignature> args = EsqlFunctionRegistry.description(definition).args();
            for (int i = 0; i < args.size(); i++) {
                EsqlFunctionRegistry.ArgSignature arg = args.get(i);
                String argName = arg.name();
                if (arg.variadic) {
                    if (argName.endsWith("...")) {
                        argName = argName.substring(0, argName.length() - 3);
                    }
                    if (i == 0) {
                        // There is nothing before the first argument to separate it from, so the separator only goes between repeats
                        Expression repeating = new RepeatingArg(argName);
                        argExpressions.add(arg.optional ? new Repetition(repeating, 0, 1) : repeating);
                    } else {
                        argExpressions.add(new Repetition(new Sequence(new Syntax(","), new Arg(argName)), arg.optional ? 0 : 1, null));
                    }
                } else {
                    List<Expression> currentExpressions;
                    if (arg.optional) {
                        currentExpressions = repetitionExpressions;
                    } else {
                        currentExpressions = argExpressions;
                        if (i > 0 && args.get(i - 1).optional) {
                            repetitionExpressions.add(new Syntax(","));
                        }
                        checkRepetition(argExpressions, repetitionExpressions);
                    }
                    if (i > 0 && (arg.optional || args.get(i - 1).optional == false)) {
                        currentExpressions.add(new Syntax(","));
                    }
                    currentExpressions.add(new Arg(argName));
                }
            }
            checkRepetition(argExpressions, repetitionExpressions);
            expressions.addAll(argExpressions);
        }
        expressions.add(new Syntax(")"));
        return new Sequence(expressions.toArray(Expression[]::new));
    }

    private static void checkRepetition(List<Expression> argExpressions, List<Expression> repetitionExpressions) {
        if (repetitionExpressions.isEmpty() == false) {
            // We have collected some optional args, add them as a group
            argExpressions.add(new Repetition(new Sequence(repetitionExpressions.toArray(Expression[]::new)), 0, 1));
            repetitionExpressions.clear();
        }
    }

    /**
     * Generate a railroad diagram for an infix operator like the binary operators, search operator or cast operator.
     * Example output would look like:
     * <dl>
     *     <dt>Addition (binary operator)</dt>
     *     <dd>{@code lhs + rhs}</dd>
     *     <dt>Search</dt>
     *     <dd>{@code field : query}</dd>
     *     <dt>Cast</dt>
     *     <dd>{@code field :: type}</dd>
     * </dl>
     */
    static String infixOperator(String lhs, String operator, String rhs) throws IOException {
        List<Expression> expressions = new ArrayList<>();
        expressions.add(new Literal(lhs));
        expressions.add(new Syntax(operator));
        expressions.add(new Literal(rhs));
        return toSvg(new Sequence(expressions.toArray(Expression[]::new)));
    }

    /**
     * Generate a railroad diagram for prefix operators like the unary operators.
     * For example, for negation the output would look like {@code -v}.
     */
    static String prefixOperator(String operator, String suffix) throws IOException {
        List<Expression> expressions = new ArrayList<>();
        expressions.add(new Syntax(operator));
        expressions.add(new Literal(suffix));
        return toSvg(new Sequence(expressions.toArray(Expression[]::new)));
    }

    /**
     * Generate a railroad diagram for suffix operators like the NULL predicates.
     * For example, for null checks the output would look like {@code field IS NOT NULL}.
     */
    static String suffixOperator(String prefix, String operator) throws IOException {
        List<Expression> expressions = new ArrayList<>();
        expressions.add(new Literal(prefix));
        expressions.add(new Syntax(operator));
        return toSvg(new Sequence(expressions.toArray(Expression[]::new)));
    }

    private static String toSvg(Expression exp) throws IOException {
        RRDiagram rrDiagram = new GrammarToRRDiagram().convert(new Rule("", exp));

        RRDiagramToSVG toSvg = new RRDiagramToSVG();
        toSvg.setSpecialSequenceShape(RRDiagramToSVG.BoxShape.RECTANGLE);
        toSvg.setSpecialSequenceFont(FONT.getOrCompute());

        toSvg.setLiteralFillColor(toSvg.getSpecialSequenceFillColor());
        toSvg.setLiteralFont(FONT.getOrCompute());

        toSvg.setRuleFont(FONT.getOrCompute());
        return toSvg.convert(rrDiagram);
    }

    /**
     * The name of a function. It keeps its text so we can render the signature as text.
     */
    private static class Name extends SpecialSequence {
        private final String text;

        private Name(String text) {
            super(text);
            this.text = text;
        }
    }

    /**
     * The name of an argument. It keeps its text so we can render the signature as text.
     */
    private static class Arg extends Literal {
        private final String text;

        private Arg(String text) {
            super(text);
            this.text = text;
        }
    }

    /**
     * An argument that repeats and has no argument before it, like {@code dimension} in
     * {@code WITHOUT(dimension, dimension)}. It draws the argument once, followed by
     * any number of separator and argument pairs.
     */
    private static class RepeatingArg extends Sequence {
        private final String text;

        private RepeatingArg(String text) {
            super(new Arg(text), new Repetition(new Sequence(new Syntax(","), new Arg(text)), 0, null));
            this.text = text;
        }
    }

    /**
     * Like a literal but with light grey text for a more muted appearance for syntax.
     */
    private static class Syntax extends Literal {
        private static final String LITERAL_CLASS = "l";
        private static final String SYNTAX_CLASS = "lsyn";
        private static final String LITERAL_TEXT_CLASS = "j";
        private static final String SYNTAX_TEXT_CLASS = "syn";
        private static final String SYNTAX_GREY = "8D8D8D";

        private final String text;

        private Syntax(String text) {
            super(text);
            this.text = text;
        }

        @Override
        protected RRElement toRRElement(GrammarToRRDiagram grammarToRRDiagram) {
            /*
             * This performs a monumentally rude hack to replace the text color of this element.
             * It renders a "literal" element but intercepts the layer that defines it's css class
             * and replaces it with our own.
             */
            return new RRText(RRText.Type.LITERAL, text, null) {
                @Override
                protected void toSVG(RRDiagramToSVG rrDiagramToSVG, int xOffset, int yOffset, RRDiagram.SvgContent svgContent) {
                    super.toSVG(rrDiagramToSVG, xOffset, yOffset, new RRDiagram.SvgContent() {
                        @Override
                        public String getDefinedCSSClass(String style) {
                            if (style.equals(LITERAL_CLASS)) {
                                return svgContent.getDefinedCSSClass(SYNTAX_CLASS);
                            }
                            if (style.equals(LITERAL_TEXT_CLASS)) {
                                return svgContent.getDefinedCSSClass(SYNTAX_TEXT_CLASS);
                            }
                            return svgContent.getDefinedCSSClass(style);
                        }

                        @Override
                        public String setCSSClass(String cssClass, String definition) {
                            if (cssClass.equals(LITERAL_CLASS)) {
                                svgContent.setCSSClass(cssClass, definition);
                                return svgContent.setCSSClass(SYNTAX_CLASS, definition);
                            }
                            if (cssClass.equals(LITERAL_TEXT_CLASS)) {
                                svgContent.setCSSClass(cssClass, definition);
                                return svgContent.setCSSClass(
                                    SYNTAX_TEXT_CLASS,
                                    definition.replace("fill:#000000", "fill:#" + SYNTAX_GREY)
                                );
                            }
                            return svgContent.setCSSClass(cssClass, definition);
                        }

                        @Override
                        public void addPathConnector(int x1, int y1, String path, int x2, int y2) {
                            svgContent.addPathConnector(x1, y1, path, x2, y2);
                        }

                        @Override
                        public void addLineConnector(int x1, int y1, int x2, int y2) {
                            svgContent.addLineConnector(x1, y1, x2, y2);
                        }

                        @Override
                        public void addElement(String element) {
                            svgContent.addElement(element);
                        }
                    });
                }
            };
        }
    }

    private static Font loadFont() throws IOException {
        try {
            InputStream woff = RailRoadDiagram.class.getClassLoader()
                .getResourceAsStream("META-INF/resources/webjars/fontsource__roboto-mono/4.5.7/files/roboto-mono-latin-400-normal.woff");
            if (woff == null) {
                throw new IllegalArgumentException("can't find roboto mono");
            }
            return Font.createFont(Font.TRUETYPE_FONT, new WoffConverter().convertToTTFOutputStream(woff));
        } catch (FontFormatException e) {
            throw new IOException(e);
        }
    }
}
