/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.utils;

import org.elasticsearch.common.util.set.Sets;
import org.elasticsearch.core.Nullable;

import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BinaryOperator;

/// A thread-safe set that is _released_ exactly once, by exactly one thread, when it is found empty.
///
/// This is meant for tracking the holders of a resource (e.g. the local commits, the search nodes or the generational files that keep a
/// blob alive): the resource must be released when the last holder goes away, even when many threads concurrently remove holders.
///
/// The set goes through the following lifecycle:
/// 1. it is created with its initial elements (or already [released][#released()]),
/// 2. elements are added and removed with [#addAll], [#removeAll] and [#retainAll],
/// 3. once it is empty, [#releaseIfEmpty()] atomically moves it to the _released_ terminal state. The single thread for which that call
///    returns `true` is responsible for releasing the underlying resource.
///
/// The released state is terminal: it is represented by a `null` content, every update becomes a no-op, and it can never be left.
/// This also means that elements can't be added back to a released set, which is what makes releasing safe against concurrent updates.
///
/// Note that the released state is reached with an explicit call to [#releaseIfEmpty()], and not as a side effect of
/// [#removeAll(Set)]: callers may need to run extra checks between emptying the set and releasing it.
///
/// @param <T> the type of the elements
public final class ReleasableSet<T> {

    /// The current elements, or `null` once released. The sets held here are never mutated, every update installs a new one.
    private final AtomicReference<Set<T>> elements;

    /// Creates a set holding a copy of the given elements.
    public ReleasableSet(Set<T> initial) {
        this.elements = new AtomicReference<>(Set.copyOf(initial));
    }

    private ReleasableSet() {
        this.elements = new AtomicReference<>(null);
    }

    /// Creates a set that is already released, for resources that have no holder to track in the first place.
    public static <T> ReleasableSet<T> released() {
        return new ReleasableSet<>();
    }

    /// Returns the current elements, or `null` if the set is released.
    @Nullable
    public Set<T> get() {
        return elements.get();
    }

    /// Returns whether the set has been released, in which case it stays released forever.
    public boolean isReleased() {
        return elements.get() == null;
    }

    /// Adds the given elements, unless the set is released.
    ///
    /// @return the elements after the update, or `null` if the set is released
    @Nullable
    public Set<T> addAll(Set<T> toAdd) {
        return update(toAdd, Sets::union);
    }

    /// Removes the given elements, unless the set is released.
    ///
    /// @return the elements after the update, or `null` if the set is released
    @Nullable
    public Set<T> removeAll(Set<T> toRemove) {
        return update(toRemove, Sets::difference);
    }

    /// Keeps only the given elements, unless the set is released.
    ///
    /// @return the elements after the update, or `null` if the set is released
    @Nullable
    public Set<T> retainAll(Set<T> toRetain) {
        return update(toRetain, Sets::intersection);
    }

    /// Releases the set if it is empty, unless some other thread already released it or added elements in the meantime.
    ///
    /// Only the thread that actually moves the set from empty to released gets `true`: it, and only it, must release the resource the set
    /// was tracking.
    ///
    /// @return `true` if this call released the set
    public boolean releaseIfEmpty() {
        // The update is conditional because AtomicReference compares with ==, so it can't be told "set to null if currently an empty set"
        // with compareAndSet. And a concurrent addAll() may have made the set non-empty again, in which case it must be left untouched.
        final Set<T> previous = elements.getAndUpdate(existing -> existing != null && existing.isEmpty() ? null : existing);
        return previous != null && previous.isEmpty();
    }

    private Set<T> update(Set<T> argument, BinaryOperator<Set<T>> operator) {
        return elements.accumulateAndGet(argument, (existing, arg) -> {
            if (existing == null) {
                return null; // released is the terminal state, it can no longer change
            }
            return operator.apply(existing, arg);
        });
    }

    @Override
    public String toString() {
        final Set<T> current = elements.get();
        return current == null ? "released" : current.toString();
    }
}
