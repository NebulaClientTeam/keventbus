package zip.nebula.eventbus;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import kotlin.jvm.functions.Function1;

/**
 * Per-event-class dispatch slot and direct {@link EventChannel} implementation.
 * All hot-path {@code post} operations are lock-free and allocation-free.
 */
final class EventSlot<T> implements EventChannel<T> {
    private static final int MAX_CACHED_POLY_KEYS = 1024;

    record PolyKeyEntry(Class<?> keyClass, Subscriber[] subscribers) {
    }

    static final class KeyedDispatchState {
        final FlatLookupMaps.KeyedMap exactMap;
        final PolyKeyEntry[] polyEntries;
        final ConcurrentHashMap<Class<?>, DispatchTable> polyCache;
        final DispatchTable baseUnkeyed;

        KeyedDispatchState(
                FlatLookupMaps.KeyedMap exactMap,
                PolyKeyEntry[] polyEntries,
                DispatchTable baseUnkeyed
        ) {
            this.exactMap = exactMap;
            this.polyEntries = polyEntries;
            this.polyCache = polyEntries != null ? new ConcurrentHashMap<>() : null;
            this.baseUnkeyed = baseUnkeyed;
        }
    }

    final EventBusCore core;
    final Class<T> eventClass;
    final boolean canBeCancelled;
    final boolean isKeyed;
    final ExceptionHandler exceptionHandler;
    final CancellationCheck cancellationCheck;
    final boolean compiledDispatchEnabled;

    // Cold mutable state, guarded exclusively by bus.lock.
    final ArrayList<Subscriber> directUnkeyed = new ArrayList<>();
    HashMap<Object, ArrayList<Subscriber>> directKeyed;

    // Hot lock-free snapshots.
    volatile DispatchTable unkeyedTable = DispatchTable.EMPTY;
    volatile KeyedDispatchState keyedState;

    EventSlot(
            EventBusCore core,
            Class<T> eventClass,
            boolean canBeCancelled,
            ExceptionHandler exceptionHandler,
            CancellationCheck cancellationCheck,
            boolean compiledDispatchEnabled
    ) {
        this.core = core;
        this.eventClass = eventClass;
        this.canBeCancelled = canBeCancelled;
        this.isKeyed = KeyedEvent.class.isAssignableFrom(eventClass);
        this.exceptionHandler = exceptionHandler;
        this.cancellationCheck = cancellationCheck;
        this.compiledDispatchEnabled = compiledDispatchEnabled;
    }

    @Override
    public Class<T> getEventClass() {
        return eventClass;
    }

    @Override
    public boolean getHasSubscribers() {
        return unkeyedTable.subscribers.length > 0 || keyedState != null;
    }

    @Override
    public boolean hasSubscribers(Object key) {
        KeyedDispatchState ks = this.keyedState;
        if (ks == null) {
            return unkeyedTable.subscribers.length > 0;
        }
        return resolveKeyedTable(ks, key).subscribers.length > 0;
    }

    @Override
    public List<Subscriber> getSubscribers() {
        Subscriber[] subs = unkeyedTable.subscribers;
        return subs.length == 0 ? List.of() : List.of(subs);
    }

    @Override
    public List<Subscriber> subscribers(Object key) {
        KeyedDispatchState ks = this.keyedState;
        Subscriber[] subs = (ks == null ? unkeyedTable : resolveKeyedTable(ks, key)).subscribers;
        return subs.length == 0 ? List.of() : List.of(subs);
    }

    @Override
    public boolean post(T event) {
        DispatchTable table;
        if (isKeyed) {
            KeyedDispatchState ks = this.keyedState;
            table = ks != null ? resolveKeyedTable(ks, ((KeyedEvent<?>) event).getEventKey()) : this.unkeyedTable;
        } else {
            table = this.unkeyedTable;
        }
        return dispatchTable(table, event);
    }

    @Override
    public boolean post(T event, Object key) {
        KeyedDispatchState ks = this.keyedState;
        DispatchTable table = ks != null ? resolveKeyedTable(ks, key) : this.unkeyedTable;
        return dispatchTable(table, event);
    }

    @Override
    public boolean postFiltered(T event, Function1<? super Subscriber, Boolean> filter) {
        KeyedDispatchState ks = this.keyedState;
        DispatchTable table;
        if (ks != null && isKeyed) {
            Object key = ((KeyedEvent<?>) event).getEventKey();
            table = resolveKeyedTable(ks, key);
        } else {
            table = this.unkeyedTable;
        }
        return dispatchFiltered(table, event, filter);
    }

    @Override
    public boolean postFiltered(T event, Object key, Function1<? super Subscriber, Boolean> filter) {
        KeyedDispatchState ks = this.keyedState;
        DispatchTable table = ks != null ? resolveKeyedTable(ks, key) : this.unkeyedTable;
        return dispatchFiltered(table, event, filter);
    }

    @Override
    public Subscription subscribe(
            int priority,
            boolean receiveCancelled,
            Object key,
            Object owner,
            EventHandler<T> handler
    ) {
        return core.subscribe(eventClass, priority, receiveCancelled, key, owner, false, null, handler);
    }

    @Override
    public Subscription subscribeOnce(
            int priority,
            boolean receiveCancelled,
            Object key,
            Object owner,
            EventPredicate<T> predicate,
            EventHandler<T> handler
    ) {
        return core.subscribe(eventClass, priority, receiveCancelled, key, owner, true, predicate, handler);
    }

    boolean postRaw(Object event) {
        DispatchTable table;
        if (isKeyed) {
            KeyedDispatchState ks = this.keyedState;
            table = ks != null ? resolveKeyedTable(ks, ((KeyedEvent<?>) event).getEventKey()) : this.unkeyedTable;
        } else {
            table = this.unkeyedTable;
        }
        return dispatchTable(table, event);
    }

    boolean postRawWithKey(Object event, Object key) {
        KeyedDispatchState ks = this.keyedState;
        DispatchTable table = ks != null ? resolveKeyedTable(ks, key) : this.unkeyedTable;
        return dispatchTable(table, event);
    }

    boolean postRawFiltered(Object event, Function1<? super Subscriber, Boolean> filter) {
        KeyedDispatchState ks = this.keyedState;
        DispatchTable table;
        if (ks != null && isKeyed) {
            Object key = ((KeyedEvent<?>) event).getEventKey();
            table = resolveKeyedTable(ks, key);
        } else {
            table = this.unkeyedTable;
        }
        return dispatchFiltered(table, event, filter);
    }

    boolean postRawFilteredWithKey(Object event, Object key, Function1<? super Subscriber, Boolean> filter) {
        KeyedDispatchState ks = this.keyedState;
        DispatchTable table = ks != null ? resolveKeyedTable(ks, key) : this.unkeyedTable;
        return dispatchFiltered(table, event, filter);
    }

    private boolean dispatchTable(DispatchTable table, Object event) {
        CompiledDispatcher compiled = table.compiled;
        if (compiled != null) {
            compiled.dispatch(event);
            return canBeCancelled && cancellationCheck != null && cancellationCheck.isCancelled(event);
        }
        Subscriber[] subs = table.subscribers;
        if (subs.length != 0) {
            dispatchLoop(table, subs, event);
        }
        return canBeCancelled && cancellationCheck != null && cancellationCheck.isCancelled(event);
    }

    private void dispatchLoop(DispatchTable table, Subscriber[] subs, Object event) {
        boolean checkCancel = canBeCancelled && cancellationCheck != null && table.hasCancellationFilter;
        boolean hasOnce = table.hasOnce;

        if (!checkCancel && !hasOnce) {
            for (Subscriber sub : subs) {
                if (sub.state != Subscriber.ACTIVE) {
                    continue;
                }
                try {
                    sub.invoke(event);
                } catch (Exception ex) {
                    exceptionHandler.handle(event, sub, ex);
                }
            }
        } else {
            for (Subscriber sub : subs) {
                if (sub.state != Subscriber.ACTIVE) {
                    continue;
                }
                if (checkCancel && !sub.receiveCancelled && cancellationCheck.isCancelled(event)) {
                    continue;
                }
                if (sub.once) {
                    invokeOnce(sub, event);
                } else {
                    try {
                        sub.invoke(event);
                    } catch (Exception ex) {
                        exceptionHandler.handle(event, sub, ex);
                    }
                }
            }
        }

        if (compiledDispatchEnabled
                && !hasOnce
                && table.compiling == 0
                && subs.length <= CompiledDispatcherGenerator.MAX_COMPILED_SUBSCRIBERS) {
            int count = table.dispatchCount + 1;
            table.dispatchCount = count;
            if (count >= DispatchTable.COMPILE_THRESHOLD && table.tryClaimCompile()) {
                CompiledDispatcher cd = CompiledDispatcherGenerator.compile(
                        subs, exceptionHandler, cancellationCheck, canBeCancelled
                );
                if (cd != null) {
                    table.compiled = cd;
                }
            }
        }
    }

    private boolean dispatchFiltered(
            DispatchTable table,
            Object event,
            Function1<? super Subscriber, Boolean> filter
    ) {
        Subscriber[] subs = table.subscribers;
        boolean checkCancel = canBeCancelled && cancellationCheck != null && table.hasCancellationFilter;

        for (Subscriber sub : subs) {
            if (sub.state != Subscriber.ACTIVE) {
                continue;
            }
            if (!Boolean.TRUE.equals(filter.invoke(sub))) {
                continue;
            }
            if (checkCancel && !sub.receiveCancelled && cancellationCheck.isCancelled(event)) {
                continue;
            }
            if (sub.once) {
                invokeOnce(sub, event);
            } else {
                try {
                    sub.invoke(event);
                } catch (Exception ex) {
                    exceptionHandler.handle(event, sub, ex);
                }
            }
        }
        return canBeCancelled && cancellationCheck != null && cancellationCheck.isCancelled(event);
    }

    private void invokeOnce(Subscriber sub, Object event) {
        try {
            if (sub.hasPredicate && !sub.matches(event)) {
                return;
            }
            if (!sub.tryConsumeOnce()) {
                return;
            }
            core.detachSubscriber(sub, null);
            sub.invoke(event);
        } catch (Exception ex) {
            exceptionHandler.handle(event, sub, ex);
        }
    }

    private DispatchTable resolveKeyedTable(KeyedDispatchState ks, Object key) {
        if (key == null) {
            return ks.baseUnkeyed;
        }
        DispatchTable table = ks.exactMap.get(key);
        if (table != null) {
            return table;
        }
        PolyKeyEntry[] poly = ks.polyEntries;
        if (poly == null || !(key instanceof Class<?> keyClass)) {
            return ks.baseUnkeyed;
        }
        return resolvePolymorphicClassKey(ks, keyClass);
    }

    private DispatchTable resolvePolymorphicClassKey(KeyedDispatchState ks, Class<?> keyClass) {
        DispatchTable cached = ks.polyCache.get(keyClass);
        if (cached != null) {
            return cached;
        }
        ArrayList<Subscriber> extra = null;
        for (PolyKeyEntry entry : ks.polyEntries) {
            if (entry.keyClass().isAssignableFrom(keyClass)) {
                if (extra == null) {
                    extra = new ArrayList<>();
                }
                extra.addAll(Arrays.asList(entry.subscribers()));
            }
        }
        if (extra == null) {
            return ks.baseUnkeyed;
        }
        Subscriber[] base = ks.baseUnkeyed.subscribers;
        Subscriber[] merged = new Subscriber[base.length + extra.size()];
        System.arraycopy(base, 0, merged, 0, base.length);
        for (int i = 0; i < extra.size(); i++) {
            merged[base.length + i] = extra.get(i);
        }
        Arrays.sort(merged, Subscriber::compareOrder);
        DispatchTable computed = DispatchTable.of(merged);
        if (ks.polyCache.size() < MAX_CACHED_POLY_KEYS) {
            DispatchTable existing = ks.polyCache.putIfAbsent(keyClass, computed);
            if (existing != null) {
                return existing;
            }
        }
        return computed;
    }

    void addDirectLocked(Subscriber sub) {
        if (sub.key == null) {
            directUnkeyed.add(sub);
        } else {
            if (directKeyed == null) {
                directKeyed = new HashMap<>();
            }
            directKeyed.computeIfAbsent(sub.key, _ -> new ArrayList<>()).add(sub);
        }
    }

    boolean removeDirectLocked(Subscriber sub) {
        if (sub.key == null) {
            return removeByIdentity(directUnkeyed, sub);
        }
        if (directKeyed == null) {
            return false;
        }
        ArrayList<Subscriber> list = directKeyed.get(sub.key);
        if (list == null) {
            return false;
        }
        boolean removed = removeByIdentity(list, sub);
        if (list.isEmpty()) {
            directKeyed.remove(sub.key);
            if (directKeyed.isEmpty()) {
                directKeyed = null;
            }
        }
        return removed;
    }

    void clearDirectLocked() {
        directUnkeyed.clear();
        directKeyed = null;
    }

    private static boolean removeByIdentity(ArrayList<Subscriber> list, Subscriber target) {
        for (int i = 0; i < list.size(); i++) {
            if (list.get(i) == target) {
                list.remove(i);
                return true;
            }
        }
        return false;
    }
}
