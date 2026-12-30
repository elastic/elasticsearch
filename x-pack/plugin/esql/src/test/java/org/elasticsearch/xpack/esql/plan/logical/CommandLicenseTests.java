/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.logical;

import org.elasticsearch.license.License;
import org.elasticsearch.license.XPackLicenseState;
import org.elasticsearch.license.internal.XPackLicenseStatus;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.LicenseAware;
import org.elasticsearch.xpack.esql.SupportsObservabilityTier;
import org.elasticsearch.xpack.esql.SupportsObservabilityTier.ObservabilityTier;
import org.elasticsearch.xpack.esql.core.tree.Node;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.expression.function.DocsV3Support;
import org.elasticsearch.xpack.esql.parser.EsqlBaseParserVisitor;
import org.elasticsearch.xpack.esql.plan.logical.ExecutesOn.ExecuteLocation;
import org.elasticsearch.xpack.esql.plan.logical.join.LookupJoin;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalRelation;
import org.elasticsearch.xpack.esql.tree.EsqlNodeSubclassTests;

import java.lang.reflect.Constructor;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public class CommandLicenseTests extends ESTestCase {
    private static final Logger log = LogManager.getLogger(CommandLicenseTests.class);

    public void testLicenseCheck() {
        var sourceCommand = new LocalRelation(Source.EMPTY, List.of(), null);
        for (var commandName : getCommandClasses().keySet()) {
            Class<? extends LogicalPlan> commandClass = getCommandClasses().get(commandName);
            try {
                var arg = (commandClass == InlineStats.class) ? new Aggregate(Source.EMPTY, sourceCommand, null, null) : sourceCommand;
                checkLicense(commandName, createInstance(commandClass, arg));
            } catch (Exception e) {
                Throwable c = e.getCause();
                log.error("Failed to create instance of command class: " + commandClass.getName() + " - " + e.getMessage() + " - " + c, e);
                fail("Failed to create instance of command class: " + commandClass.getName() + " - " + e.getMessage() + " - " + c);
            }
        }
    }

    public static class TestCheckLicense {
        XPackLicenseState basicLicense = makeLicenseState(License.OperationMode.BASIC);
        XPackLicenseState platinumLicense = makeLicenseState(License.OperationMode.PLATINUM);
        XPackLicenseState enterpriseLicense = makeLicenseState(License.OperationMode.ENTERPRISE);

        private XPackLicenseState licenseLevel(LicenseAware licenseAware) {
            for (XPackLicenseState license : List.of(basicLicense, platinumLicense, enterpriseLicense)) {
                if (licenseAware.licenseCheck(license)) {
                    return license;
                }
            }
            throw new IllegalArgumentException("No license level is supported by " + licenseAware.getClass().getName());
        }
    }

    private static XPackLicenseState makeLicenseState(License.OperationMode mode) {
        return new XPackLicenseState(System::currentTimeMillis, new XPackLicenseStatus(mode, true, null));
    }

    private static void checkLicense(String commandName, LogicalPlan command) throws Exception {
        log.info("Running function license checks");
        TestCheckLicense checkLicense = new TestCheckLicense();
        ObservabilityTier observabilityTier = null;
        SupportsObservabilityTier supportsObservabilityTier = command.getClass().getAnnotation(SupportsObservabilityTier.class);
        if (supportsObservabilityTier != null) {
            observabilityTier = supportsObservabilityTier.tier();
        }
        if (command instanceof LicenseAware licenseAware) {
            log.info("Command " + commandName + " implements LicenseAware.");
            saveLicenseState(commandName, command, checkLicense.licenseLevel(licenseAware), observabilityTier);
        } else {
            log.info("Command " + commandName + " does not implement LicenseAware.");
            saveLicenseState(commandName, command, checkLicense.basicLicense, observabilityTier);
        }
    }

    private static void saveLicenseState(
        String name,
        LogicalPlan command,
        XPackLicenseState licenseState,
        SupportsObservabilityTier.ObservabilityTier observabilityTier
    ) throws Exception {
        DocsV3Support.CommandsDocsSupport docs = new DocsV3Support.CommandsDocsSupport(
            name.toLowerCase(Locale.ROOT),
            CommandLicenseTests.class,
            command,
            licenseState,
            observabilityTier,
            DocsV3Support.callbacksFromSystemProperty()
        );
        docs.renderDocs();
    }

    // Find all command classes, by looking at the public methods of the EsqlBaseParserVisitor
    private static Map<String, Class<? extends LogicalPlan>> getCommandClasses() {
        Map<String, Class<? extends LogicalPlan>> commandClasses = new TreeMap<>();
        Pattern pattern = Pattern.compile("visit(\\w+)Command");
        String planPackage = "org.elasticsearch.xpack.esql.plan.logical";
        Map<String, String> commandClassNameMapper = Map.of(
            "Where",
            "Filter",
            "Inline",
            "InlineStats",
            "Rrf",
            "RrfScoreEval",
            "Sort",
            "OrderBy",
            "Stats",
            "Aggregate",
            "Join",
            "LookupJoin",
            // Acronym class name; no camelCase grammar rule can produce it.
            "Mmr",
            "MMR"
        );
        Map<String, String> commandNameMapper = Map.ofEntries(
            Map.entry("DenseVector", "DENSE_VECTOR"),
            Map.entry("ChangePoint", "CHANGE_POINT"),
            Map.entry("LookupJoin", "LOOKUP_JOIN"),
            Map.entry("MvExpand", "MV_EXPAND"),
            Map.entry("NestedExpand", "NESTED_EXPAND"),
            Map.entry("InlineStats", "INLINE_STATS"),
            Map.entry("RegisteredDomain", "REGISTERED_DOMAIN"),
            Map.entry("UriParts", "URI_PARTS"),
            Map.entry("MetricsInfo", "METRICS_INFO"),
            Map.entry("TsInfo", "TS_INFO"),
            Map.entry("UserAgent", "USER_AGENT"),
            Map.entry("IpLocation", "IP_LOCATION")
        );
        Map<String, String> commandPackageMapper = Map.of(
            "Rerank",
            planPackage + ".inference",
            "DenseVector",
            planPackage + ".inference",
            "Decision",
            planPackage + ".inference",
            "LookupJoin",
            planPackage + ".join"
        );
        Set<String> ignoredClasses = Set.of("Processing", "TimeSeries", "Completion", "Source", "From", "Row");

        for (Method method : EsqlBaseParserVisitor.class.getMethods()) {
            String methodName = method.getName();
            Matcher matcher = pattern.matcher(methodName);
            if (matcher.matches()) {
                String className = matcher.group(1);
                if (ignoredClasses.contains(className)) {
                    continue;
                }
                String commandName = commandNameMapper.getOrDefault(className, className.toUpperCase(Locale.ROOT));
                if (commandClassNameMapper.containsKey(className)) {
                    className = commandClassNameMapper.get(className);
                    if (commandNameMapper.containsKey(className)) {
                        commandName = commandNameMapper.get(className);
                    }
                }
                try {
                    String fullClassName = commandPackageMapper.getOrDefault(className, planPackage) + "." + className;
                    Class<?> candidateClass = Class.forName(fullClassName);

                    if (LogicalPlan.class.isAssignableFrom(candidateClass)) {
                        commandClasses.put(commandName, candidateClass.asSubclass(LogicalPlan.class));
                    } else {
                        log.info("Class " + className + " does NOT extend LogicalPlan.");
                    }
                } catch (ClassNotFoundException e) {
                    // No such class at all - the visitor method has no plan class (e.g. a parser-only construct).
                    log.info("Class " + className + " not found.");
                } catch (NoClassDefFoundError e) {
                    // The class file exists but its name differs only by case, so commandClassNameMapper is missing an
                    // entry. Only a case-insensitive filesystem gets here; elsewhere it is a ClassNotFoundException and
                    // the command is silently skipped. Always a bug, so fail on the platform that can see it.
                    throw new AssertionError(
                        "["
                            + className
                            + "] resolves to a differently-cased class; add a commandClassNameMapper entry for it. "
                            + e.getMessage(),
                        e
                    );
                }
            }
        }
        return commandClasses;
    }

    private static LogicalPlan createInstance(Class<? extends LogicalPlan> clazz, LogicalPlan child) throws InvocationTargetException,
        InstantiationException, IllegalAccessException {
        Source source = Source.EMPTY;

        // hard coded cases where the first two parameters are not Source and child LogicalPlan
        switch (clazz.getSimpleName()) {
            case "Grok" -> {
                return new Grok(source, child, null, null, List.of());
            }
            case "Fork" -> {
                return new Fork(source, List.of(child, child), List.of());
            }
            case "Sample" -> {
                return new Sample(source, null, child);
            }
            case "LookupJoin" -> {
                return new LookupJoin(source, child, child, List.of(), null, ExecuteLocation.ANY);
            }
            case "Limit" -> {
                return new Limit(source, null, child);
            }
        }

        // For all others, find the constructor that takes Source and LogicalPlan as the first two parameters
        Constructor<?>[] constructors = clazz.getConstructors();

        Constructor<?> constructor = Arrays.stream(constructors).filter(c -> {
            Class<?>[] params = c.getParameterTypes();
            return params.length > 1 && Source.class.isAssignableFrom(params[0]) && LogicalPlan.class.isAssignableFrom(params[1]);
        })
            .min(Comparator.comparingInt(c -> c.getParameterTypes().length))
            .orElseThrow(() -> new IllegalArgumentException("No suitable constructor found for class " + clazz.getName()));

        @SuppressWarnings("unchecked")
        Object[] args = EsqlNodeSubclassTests.ctorArgs((Constructor<? extends Node<?>>) constructor);
        args[1] = child;
        log.info("Creating instance of " + clazz.getName() + " with constructor: " + constructor);
        return (LogicalPlan) constructor.newInstance(args);
    }
}
