/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.analysis;

import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Expressions;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.expression.UnresolvedAttribute;
import org.elasticsearch.xpack.esql.core.expression.UnresolvedTimestamp;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Count;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Not;
import org.elasticsearch.xpack.esql.expression.predicate.nulls.IsNull;
import org.elasticsearch.xpack.esql.plan.logical.Aggregate;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.Rename;
import org.elasticsearch.xpack.esql.plan.logical.Row;
import org.elasticsearch.xpack.esql.plan.logical.local.EmptyLocalSupplier;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalRelation;
import org.elasticsearch.xpack.esql.plan.logical.local.ResolvingProject;

import java.util.ArrayList;
import java.util.List;

import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.not;

/**
 * What the names of a command see at their place in it, see {@link Scope}. The plans are built by hand, as the analyzer leaves
 * none behind in which a command is resolved halfway.
 */
public class ScopeTests extends ESTestCase {

    private static final Logger log = LogManager.getLogger(ScopeTests.class);

    public void testADefinitionHidesTheColumnOfItsName() {
        Attribute x = column("x");
        Scope scope = Scope.of(List.of(x, column("y")), false);
        Alias redefined = alias("x", one());
        scope.define(redefined);

        assertThat(Expressions.names(scope.columns()), contains("y", "x"));
        assertThat(scope.columns(), hasItem(redefined.toAttribute()));
        assertThat(scope.columns(), not(hasItem(x)));
        assertThat(scope.defined(), contains(redefined.toAttribute()));
        assertThat(scope.meaning(unresolved("x")), not(instanceOf(Scope.Nothing.class)));
        assertThat(scope.meaning(unresolved("z")), instanceOf(Scope.Nothing.class));
    }

    public void testADefinitionThatIsNotResolvedIsPendingAndHidesNothing() {
        Attribute x = column("x");
        Scope scope = Scope.of(List.of(x), false);
        scope.define(alias("a", unresolved("missing")));
        scope.define(alias("x", unresolved("missing")));

        assertThat(scope.meaning(unresolved("a")), instanceOf(Scope.Pending.class));
        assertThat(scope.meaning(unresolved("x")), instanceOf(Scope.Pending.class));
        assertThat(scope.meaning(unresolved("a")), not(instanceOf(Scope.Nothing.class)));
        assertThat(scope.columns(), contains(x));
        assertThat(scope.defined(), empty());

        scope.define(alias("a", one()));
        assertThat(scope.meaning(unresolved("a")), instanceOf(Scope.Column.class));
        assertThat(Expressions.names(scope.columns()), contains("x", "a"));
    }

    /**
     * A definition that cannot be resolved at all, here for the type of its argument, is a name of the command all the same.
     */
    public void testADefinitionThatCannotBeResolvedIsPendingToo() {
        Scope scope = Scope.of(List.of(column("x")), false);
        Alias notOfAKeyword = alias("a", new Not(Source.EMPTY, column("x", DataType.KEYWORD)));
        assertThat(notOfAKeyword.resolved(), equalTo(false));
        scope.define(notOfAKeyword);
        assertThat(scope.meaning(unresolved("a")), instanceOf(Scope.Pending.class));
        assertThat(scope.meaning(unresolved("a")), not(instanceOf(Scope.Nothing.class)));
    }

    /**
     * The order in which a name is answered: what the command defines under it, the column of that name, the child of the most
     * specific map, and else nothing.
     */
    public void testTheMeaningOfAName() {
        Attribute map = column("map", DataType.FLATTENED);
        Attribute key = column("map.key", DataType.KEYWORD);
        Scope scope = Scope.of(List.of(map, key, column("keyword", DataType.KEYWORD)), true);

        assertThat(scope.meaning(unresolved("map")), equalTo(new Scope.Column(map)));
        assertThat(scope.meaning(unresolved("map.key")), equalTo(new Scope.Column(key)));
        assertThat(scope.meaning(unresolved("map.other")), equalTo(new Scope.Child(map, "other")));
        assertThat(scope.meaning(unresolved("map.key.sub")), equalTo(new Scope.Child(map, "key.sub")));
        assertThat(scope.meaning(unresolved("keyword.key")), instanceOf(Scope.Nothing.class));
        assertThat(scope.meaning(unresolved("missing")), instanceOf(Scope.Nothing.class));
        // Without the setting no name is a child
        Scope withoutChildren = Scope.of(scope.columns(), false);
        assertThat(withoutChildren.meaning(unresolved("map.other")), instanceOf(Scope.Nothing.class));
        assertThat(withoutChildren.meaning(unresolved("map.key")), equalTo(new Scope.Column(key)));
    }

    public void testTheMostSpecificMapAnswers() {
        Attribute outer = column("a", DataType.FLATTENED);
        Attribute inner = column("a.b", DataType.FLATTENED);
        Scope scope = Scope.of(List.of(outer, inner), true);
        assertThat(scope.meaning(unresolved("a.b.c")), equalTo(new Scope.Child(inner, "c")));
        assertThat(scope.meaning(unresolved("a.x")), equalTo(new Scope.Child(outer, "x")));
    }

    /**
     * A child is looked up in an index of the columns by their name, and not by going through the columns, so that a wide
     * command over a wide index stays cheap. The index is built at the first lookup and kept up with what is defined after it:
     * it has to be the index of, and to answer as, a scope that is built from the columns as they are.
     */
    public void testTheChildLookupKeepsUpWithDefinitions() {
        List<String> names = List.of("a", "a.b", "a.b.c", "d");
        List<String> lookups = List.of("a.k", "a.b.k", "a.b.c.k", "a.b.c.d.k", "d.k", "d.e.k");
        Scope scope = Scope.of(List.of(column("a", DataType.FLATTENED), column("d", DataType.KEYWORD)), true);
        for (int i = 0; i < 50; i++) {
            if (i > 0 || randomBoolean()) {
                scope.define(alias(randomFrom(names), column("x", randomFrom(DataType.FLATTENED, DataType.KEYWORD))));
            }
            Scope fresh = Scope.of(scope.columns(), true);
            assertThat(scope.columnsByName(), equalTo(fresh.columnsByName()));
            for (String lookup : lookups) {
                assertThat(lookup, scope.meaning(unresolved(lookup)), equalTo(fresh.meaning(unresolved(lookup))));
            }
        }
    }

    /**
     * What is under a name that is not resolved yet is only known once it is resolved. Until then the name is in the place of the
     * column that it will hide.
     */
    public void testANameUnderAPendingNameIsPending() {
        Attribute map = column("map", DataType.FLATTENED);
        Scope scope = Scope.of(List.of(map, column("keyword", DataType.KEYWORD)), true);
        Scope withoutChildren = Scope.of(scope.columns(), false);
        assertThat(scope.meaning(unresolved("pending.key")), instanceOf(Scope.Nothing.class));

        scope.define(alias("pending", unresolved("missing")));
        withoutChildren.define(alias("pending", unresolved("missing")));
        scope.define(alias("keyword", unresolved("missing")));
        scope.define(alias("map", unresolved("missing")));
        scope.define(alias("map.exact", unresolved("missing")));
        assertThat(scope.meaning(unresolved("pending.key")), instanceOf(Scope.Pending.class));
        assertThat(scope.meaning(unresolved("keyword.key")), instanceOf(Scope.Pending.class));
        assertThat(scope.meaning(unresolved("map.key")), instanceOf(Scope.Pending.class));
        assertThat(scope.meaning(unresolved("map.exact")), instanceOf(Scope.Pending.class));
        assertThat(withoutChildren.meaning(unresolved("pending.key")), instanceOf(Scope.Nothing.class));

        scope.define(alias("pending", one()));
        assertThat(scope.meaning(unresolved("pending.key")), instanceOf(Scope.Nothing.class));
    }

    /**
     * The scope of one branch of a union, a view or a FORK is its output. It says what the name of a column of another branch
     * means in this one: its own column of that name, the child of its map, or nothing.
     */
    public void testWhatTheColumnOfASiblingBranchMeansInABranch() {
        UnresolvedAttribute ofTheSibling = unresolved("attrs.host");
        Attribute map = column("attrs", DataType.FLATTENED);
        Attribute host = column("attrs.host", DataType.KEYWORD);

        assertThat(Scope.of(input(column("id"), map).output(), true).meaning(ofTheSibling), equalTo(new Scope.Child(map, "host")));
        assertThat(Scope.of(input(column("id"), map, host).output(), true).meaning(ofTheSibling), equalTo(new Scope.Column(host)));
        assertThat(Scope.of(input(column("id")).output(), true).meaning(ofTheSibling), instanceOf(Scope.Nothing.class));
        assertThat(Scope.of(input(column("id"), map).output(), false).meaning(ofTheSibling), instanceOf(Scope.Nothing.class));
    }

    public void testAggregatesSeeTheGroupingsBeforeTheInput() {
        List<Attribute> input = List.of(column("g"), column("x"));
        Alias grouping = alias("g", one());
        Scope resolved = Scope.of(input, false).ofAggregates(List.of(grouping));
        assertThat(resolved.defined(), contains(grouping.toAttribute()));
        assertThat(resolved.columns(), hasItem(grouping.toAttribute()));
        assertThat(resolved.columns(), not(hasItem(input.get(0))));
        assertThat(resolved.meaning(unresolved("g")), instanceOf(Scope.Column.class));

        // A grouping that is not resolved yet hides the column of its name, so that no aggregate binds to the column
        Scope pending = Scope.of(input, false).ofAggregates(List.of(alias("g", unresolved("missing"))));
        assertThat(pending.defined(), empty());
        assertThat(Expressions.names(pending.columns()), contains("x"));
        assertThat(pending.meaning(unresolved("g")), instanceOf(Scope.Pending.class));
        assertThat(pending.meaning(unresolved("g")), not(instanceOf(Scope.Nothing.class)));

        // The last grouping of a name is what the name means
        Scope last = Scope.of(input, false).ofAggregates(List.of(grouping, alias("g", unresolved("missing"))));
        assertThat(last.defined(), empty());
        assertThat(last.meaning(unresolved("g")), instanceOf(Scope.Pending.class));
        Scope lastIsResolved = Scope.of(input, false).ofAggregates(List.of(alias("g", unresolved("missing")), grouping));
        assertThat(lastIsResolved.defined(), contains(grouping.toAttribute()));
        assertThat(lastIsResolved.meaning(unresolved("g")), equalTo(new Scope.Column(grouping.toAttribute())));
    }

    public void testAFieldOfAnEvalSeesTheInputAndTheFieldsBeforeIt() {
        LogicalPlan eval = new Eval(
            Source.EMPTY,
            input(column("x")),
            List.of(
                alias("a", unresolved("missing")),
                alias("b", unresolved("a")),
                alias("c", unresolved("x")),
                alias("d", unresolved("e")),
                alias("e", one()),
                alias("f", unresolved("e"))
            )
        );
        assertThat(walk(eval), contains("missing: unknown", "a: answered", "x: answered", "e: unknown", "e: answered"));
    }

    public void testAFieldOfARowSeesTheFieldsBeforeIt() {
        LogicalPlan row = new Row(Source.EMPTY, List.of(alias("a", unresolved("missing")), alias("b", unresolved("a"))));
        assertThat(walk(row), contains("missing: unknown", "a: answered"));
    }

    public void testAnAggregateSeesTheGroupingsAndAGroupingDoesNot() {
        Alias grouping = alias("g", new IsNull(Source.EMPTY, unresolved("g")));
        // An INLINE STATS has the grouping in its aggregates a second time, and not always as the same object
        Alias copy = grouping.replaceChildren(List.of(new IsNull(Source.EMPTY, unresolved("g"))));
        LogicalPlan aggregate = new Aggregate(
            Source.EMPTY,
            input(column("x")),
            List.of(grouping, unresolved("bare")),
            List.of(alias("c", new Count(Source.EMPTY, unresolved("g"))), alias("d", new Count(Source.EMPTY, unresolved("bare"))), copy)
        );
        assertThat(walk(aggregate), contains("g: unknown", "bare: unknown", "g: answered", "bare: answered", "g: unknown"));
    }

    public void testTheImplicitTimestampOfAnAggregationIsThatOfTheInput() {
        LogicalPlan aggregate = new Aggregate(
            Source.EMPTY,
            input(column("x")),
            List.of(alias("@timestamp", unresolved("missing"))),
            List.of(
                alias("implicit", new Count(Source.EMPTY, new UnresolvedTimestamp(Source.EMPTY))),
                alias("explicit", new Count(Source.EMPTY, unresolved("@timestamp")))
            )
        );
        assertThat(walk(aggregate), contains("missing: unknown", "@timestamp: unknown", "@timestamp: answered"));
    }

    /**
     * The renamings resolve what they can by themselves, so only the names that they leave unresolved are walked. Such a name is
     * resolved against the input of the command, or is what a renaming before it is yet to define.
     */
    public void testARenamingSeesTheInputAndWhatARenamingBeforeItIsYetToDefine() {
        // [a] is a column no more where it is renamed to [c], and the input has no [a]
        assertThat(
            walk(rename(input(column("emp_no")), renaming("emp_no", "a"), renaming("a", "b"), renaming("a", "c"))),
            contains("a: unknown")
        );
        // The input has an [a], which the first renaming hides, and which is what is left for the last one
        assertThat(
            walk(rename(input(column("emp_no"), column("a")), renaming("emp_no", "a"), renaming("a", "b"), renaming("a", "c"))),
            contains("a: answered")
        );
        // [b] is yet to be defined where it is renamed to [c], which takes its place, so there is no [b] to rename to [d]
        assertThat(
            walk(rename(input(column("x")), renaming("missing", "b"), renaming("b", "c"), renaming("b", "d"))),
            contains("missing: unknown", "b: answered", "b: unknown")
        );
        assertThat(walk(rename(input(column("x")), renaming("x", "x"))), empty());
    }

    public void testARenamingSeesTheMapUnderItsNewName() {
        LogicalPlan input = input(column("attrs", DataType.FLATTENED));
        assertThat(children(rename(input, renaming("attrs", "a"), renaming("a.host", "h"))), contains("a.host: child"));
        assertThat(children(rename(input, renaming("a.host", "h"), renaming("attrs", "a"))), contains("a.host: no child"));
        // The first [a.host] is renamed before [a] is the map, the second one after
        assertThat(
            children(rename(input, renaming("a.host", "x"), renaming("attrs", "a"), renaming("a.host", "y"))),
            contains("a.host: no child", "a.host: child")
        );
    }

    public void testAnyOtherCommandSeesItsInput() {
        LogicalPlan input = input(column("x"));
        assertThat(walk(new Filter(Source.EMPTY, input, new IsNull(Source.EMPTY, unresolved("x")))), contains("x: answered"));
        assertThat(walk(new Filter(Source.EMPTY, input, new IsNull(Source.EMPTY, unresolved("missing")))), contains("missing: unknown"));
        assertThat(Scope.ofInputs(new Filter(Source.EMPTY, input, new IsNull(Source.EMPTY, unresolved("x"))), false).size(), equalTo(1));
    }

    public void testACommandWithoutUnresolvedNamesIsNotWalked() {
        assertThat(walk(new Eval(Source.EMPTY, input(column("x")), List.of(alias("a", one()), alias("b", column("x"))))), empty());
    }

    /** The names that the walk of {@code plan} hands out, each with whether one of its scopes answers it. */
    private static List<String> walk(LogicalPlan plan) {
        List<String> names = new ArrayList<>();
        Scope.forEachName(plan, false, (name, scopes) -> {
            boolean answered = scopes.stream().anyMatch(scope -> scope.meaning(name) instanceof Scope.Nothing == false);
            names.add(name.name() + (answered ? ": answered" : ": unknown"));
        });
        return names;
    }

    /** The names that the walk of {@code plan} hands out, each with whether it may be a child in one of its scopes. */
    private static List<String> children(LogicalPlan plan) {
        List<String> names = new ArrayList<>();
        Scope.forEachName(plan, true, (name, scopes) -> {
            boolean child = scopes.stream().anyMatch(scope -> scope.meaning(name) instanceof Scope.Child);
            names.add(name.name() + (child ? ": child" : ": no child"));
        });
        return names;
    }

    /** A {@code RENAME} as ResolveRefs leaves it under {@code unmapped_fields}: with the projections that its renamings resolve to. */
    private static ResolvingProject rename(LogicalPlan child, Alias... renamings) {
        Rename rename = new Rename(Source.EMPTY, child, List.of(renamings));
        return new ResolvingProject(
            Source.EMPTY,
            child,
            new ResolvingProject.Command(
                ResolvingProject.Kind.RENAME,
                rename.renamings(),
                input -> Analyzer.ResolveRefs.projectionsForRename(rename, input, log)
            )
        );
    }

    private static Alias renaming(String from, String to) {
        return alias(to, unresolved(from));
    }

    private static LogicalPlan input(Attribute... columns) {
        return new LocalRelation(Source.EMPTY, List.of(columns), EmptyLocalSupplier.EMPTY);
    }

    private static Attribute column(String name) {
        return column(name, DataType.INTEGER);
    }

    private static Attribute column(String name, DataType type) {
        return new ReferenceAttribute(Source.EMPTY, name, type);
    }

    private static Alias alias(String name, Expression child) {
        return new Alias(Source.EMPTY, name, child);
    }

    private static UnresolvedAttribute unresolved(String name) {
        return new UnresolvedAttribute(Source.EMPTY, name);
    }

    private static Literal one() {
        return new Literal(Source.EMPTY, 1, DataType.INTEGER);
    }
}
