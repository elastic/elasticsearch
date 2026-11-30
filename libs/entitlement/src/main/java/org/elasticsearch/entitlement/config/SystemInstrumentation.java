/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.entitlement.config;

import org.elasticsearch.entitlement.bridge.SystemPropertiesWrapper;
import org.elasticsearch.entitlement.rules.EntitlementRulesBuilder;
import org.elasticsearch.entitlement.rules.Policies;
import org.elasticsearch.entitlement.rules.TypeToken;
import org.elasticsearch.entitlement.runtime.registry.InternalInstrumentationRegistry;

import java.io.IOException;
import java.io.InputStream;
import java.io.PrintStream;
import java.lang.foreign.AddressLayout;
import java.lang.foreign.Arena;
import java.lang.foreign.FunctionDescriptor;
import java.lang.foreign.Linker;
import java.lang.foreign.MemoryLayout;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.SymbolLookup;
import java.lang.invoke.MethodHandle;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import java.util.function.Function;

public class SystemInstrumentation implements InstrumentationConfig {
    @Override
    public void init(InternalInstrumentationRegistry registry) {
        EntitlementRulesBuilder builder = new EntitlementRulesBuilder(registry);
        Properties systemPropertiesWrapper = new SystemPropertiesWrapper(System::getProperties);

        builder.on(Runtime.class, rule -> {
            rule.callingVoid(Runtime::exit, Integer.class).enforce(Policies::exitVM).elseThrowNotEntitled();
            rule.callingVoid(Runtime::halt, Integer.class).enforce(Policies::exitVM).elseThrowNotEntitled();
            rule.callingVoid(Runtime::addShutdownHook, Thread.class).enforce(Policies::changeJvmGlobalState).elseReturnEarly();
            rule.calling(Runtime::removeShutdownHook, Thread.class).enforce(Policies::changeJvmGlobalState).elseReturn(false);
            rule.callingVoid(Runtime::load, String.class)
                .enforce((_, path) -> Policies.fileRead(Path.of(path)).and(Policies.loadingNativeLibraries()))
                .elseThrowNotEntitled();
            rule.callingVoid(Runtime::loadLibrary, String.class).enforce(Policies::loadingNativeLibraries).elseThrowNotEntitled();
        });

        builder.on(System.class, rule -> {
            rule.callingVoidStatic(System::exit, Integer.class).enforce(Policies::exitVM).elseThrowNotEntitled();
            rule.callingStatic(System::setProperty, String.class, String.class).enforce(Policies::writeProperty).elseReturn(null);
            // the returned object is live, so callers that may not change global state get a wrapper that checks each write
            rule.callingStatic(System::getProperties).enforce(Policies::changeJvmGlobalState).elseReturn(systemPropertiesWrapper);
            rule.callingVoidStatic(System::setProperties, Properties.class).enforce(Policies::changeJvmGlobalState).elseThrowNotEntitled();
            rule.callingStatic(System::clearProperty, String.class).enforce(Policies::writeProperty).elseReturn(null);
            rule.callingVoidStatic(System::setIn, InputStream.class).enforce(Policies::changeJvmGlobalState).elseThrowNotEntitled();
            rule.callingVoidStatic(System::setOut, PrintStream.class).enforce(Policies::changeJvmGlobalState).elseThrowNotEntitled();
            rule.callingVoidStatic(System::setErr, PrintStream.class).enforce(Policies::changeJvmGlobalState).elseThrowNotEntitled();
            rule.callingVoidStatic(System::load, String.class)
                .enforce(path -> Policies.fileRead(Path.of(path)).and(Policies.loadingNativeLibraries()))
                .elseThrowNotEntitled();
            rule.callingVoidStatic(System::loadLibrary, String.class).enforce(Policies::loadingNativeLibraries).elseThrowNotEntitled();
        });

        // Trusted code can call the wrapper, so these checks find the caller from the stack.
        // The methods that write many keys check all keys first, so that a denied call writes nothing.
        // They then write through the methods that write one key, which check again in case the keys changed.
        builder.on(SystemPropertiesWrapper.class, rule -> {
            TypeToken<Object> object = TypeToken.of(Object.class);
            TypeToken<BiFunction<? super Object, ? super Object, ?>> biFunction = new TypeToken<>() {};
            rule.calling(SystemPropertiesWrapper::setProperty, String.class, String.class)
                .enforce((_, key) -> Policies.writePropertyFromStack(key))
                .elseThrowNotEntitled();
            rule.calling(SystemPropertiesWrapper::put, Object.class, Object.class)
                .enforce((_, key) -> Policies.writePropertyFromStack(key))
                .elseThrowNotEntitled();
            rule.calling(SystemPropertiesWrapper::remove, Object.class)
                .enforce((_, key) -> Policies.writePropertyFromStack(key))
                .elseThrowNotEntitled();
            rule.calling(SystemPropertiesWrapper::remove, Object.class, Object.class)
                .enforce((_, key) -> Policies.writePropertyFromStack(key))
                .elseThrowNotEntitled();
            rule.calling(SystemPropertiesWrapper::putIfAbsent, Object.class, Object.class)
                .enforce((_, key) -> Policies.writePropertyFromStack(key))
                .elseThrowNotEntitled();
            rule.calling(SystemPropertiesWrapper::replace, Object.class, Object.class)
                .enforce((_, key) -> Policies.writePropertyFromStack(key))
                .elseThrowNotEntitled();
            rule.calling(SystemPropertiesWrapper::replace, Object.class, Object.class, Object.class)
                .enforce((_, key) -> Policies.writePropertyFromStack(key))
                .elseThrowNotEntitled();
            rule.calling(SystemPropertiesWrapper::computeIfAbsent, object, new TypeToken<Function<? super Object, ?>>() {})
                .enforce((_, key) -> Policies.writePropertyFromStack(key))
                .elseThrowNotEntitled();
            rule.calling(SystemPropertiesWrapper::computeIfPresent, object, biFunction)
                .enforce((_, key) -> Policies.writePropertyFromStack(key))
                .elseThrowNotEntitled();
            rule.calling(SystemPropertiesWrapper::compute, object, biFunction)
                .enforce((_, key) -> Policies.writePropertyFromStack(key))
                .elseThrowNotEntitled();
            rule.calling(SystemPropertiesWrapper::merge, object, object, biFunction)
                .enforce((_, key) -> Policies.writePropertyFromStack(key))
                .elseThrowNotEntitled();
            rule.callingVoid(SystemPropertiesWrapper::putAll, new TypeToken<Map<?, ?>>() {})
                .enforce((_, map) -> Policies.writePropertiesFromStack(map.keySet()))
                .elseThrowNotEntitled();
            rule.callingVoid(SystemPropertiesWrapper::clear)
                .enforce(wrapper -> Policies.writePropertiesFromStack(wrapper.keySet()))
                .elseThrowNotEntitled();
            rule.callingVoid(SystemPropertiesWrapper::replaceAll, biFunction)
                .enforce((wrapper, _) -> Policies.writePropertiesFromStack(wrapper.keySet()))
                .elseThrowNotEntitled();
        });

        builder.on(ProcessBuilder.class, rule -> {
            rule.calling(ProcessBuilder::start).enforce(Policies::startProcess).elseThrow(IOException::new);
            rule.callingStatic(ProcessBuilder::startPipeline, new TypeToken<List<ProcessBuilder>>() {})
                .enforce(Policies::startProcess)
                .elseThrow(IOException::new);
        });

        builder.on(Linker.class, rule -> {
            rule.calling(Linker::downcallHandle, MemorySegment.class, FunctionDescriptor.class, Linker.Option[].class)
                .enforce(Policies::loadingNativeLibraries)
                .elseThrowNotEntitled();
            rule.calling(Linker::downcallHandle, FunctionDescriptor.class, Linker.Option[].class)
                .enforce(Policies::loadingNativeLibraries)
                .elseThrowNotEntitled();
            rule.calling(Linker::upcallStub, MethodHandle.class, FunctionDescriptor.class, Arena.class, Linker.Option[].class)
                .enforce(Policies::loadingNativeLibraries)
                .elseThrowNotEntitled();
        });

        builder.on(MemorySegment.class, rule -> {
            rule.calling(MemorySegment::reinterpret, Long.class).enforce(Policies::loadingNativeLibraries).elseThrowNotEntitled();
            rule.calling(MemorySegment::reinterpret, TypeToken.of(Arena.class), new TypeToken<Consumer<MemorySegment>>() {})
                .enforce(Policies::loadingNativeLibraries)
                .elseThrowNotEntitled();
            rule.calling(
                MemorySegment::reinterpret,
                TypeToken.of(Long.class),
                TypeToken.of(Arena.class),
                new TypeToken<Consumer<MemorySegment>>() {}
            ).enforce(Policies::loadingNativeLibraries).elseThrowNotEntitled();
        });

        builder.on(SymbolLookup.class, rule -> {
            rule.callingStatic(SymbolLookup::libraryLookup, String.class, Arena.class)
                .enforce(Policies::loadingNativeLibraries)
                .elseThrowNotEntitled();
            rule.callingStatic(SymbolLookup::libraryLookup, Path.class, Arena.class)
                .enforce((path) -> Policies.fileRead(path).and(Policies.loadingNativeLibraries()))
                .elseThrowNotEntitled();
        });

        builder.on(AddressLayout.class, rule -> {
            rule.calling(AddressLayout::withTargetLayout, MemoryLayout.class)
                .enforce(Policies::loadingNativeLibraries)
                .elseThrowNotEntitled();
        });

        builder.on(ModuleLayer.Controller.class, rule -> {
            rule.callingVoid(ModuleLayer.Controller::enableNativeAccess, Module.class)
                .enforce(Policies::changeJvmGlobalState)
                .elseThrowNotEntitled();
        });
    }
}
