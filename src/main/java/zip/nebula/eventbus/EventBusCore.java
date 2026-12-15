package zip.nebula.eventbus;

import java.lang.reflect.Modifier;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.locks.ReentrantLock;
import kotlin.jvm.functions.Function1;

/**
 * Internal thread-safe state and lock-free dispatch engine behind {@link EventBus}.
 */
final class EventBusCore {
    private final ExceptionHandler exceptionHandler;
    private final CancellationCheck cancellationCheck;
    private final Class<?> cancellableBaseType;
    private final boolean compiledDispatchEnabled;

    private final ReentrantLock lock = new ReentrantLock();
    private final IdentityHashMap<Object, Subscriber[]> registeredObjects = new IdentityHashMap<>();
    private final HashMap<Class<?>, Subscriber[]> registeredStatics = new HashMap<>();
    private final IdentityHashMap<Object, ArrayList<Subscriber>> ownedSubscriptions = new IdentityHashMap<>();
    private long nextSequence = 0L;

    private volatile FlatLookupMaps.SlotMap slotMap = FlatLookupMaps.SlotMap.EMPTY;
    private volatile boolean hasPolymorphicSubscribers = false;

    EventBusCore(
            ExceptionHandler exceptionHandler,
            CancellationCheck cancellationCheck,
            Class<?> cancellableBaseType,
            boolean compiledDispatchEnabled
    ) {
        this.exceptionHandler = exceptionHandler;
        this.cancellationCheck = cancellationCheck;
        this.cancellableBaseType = cancellableBaseType;
        this.compiledDispatchEnabled = compiledDispatchEnabled;
    }

    boolean post(Object event) {
        Class<?> clazz = event.getClass();
        EventSlot<?> slot = this.slotMap.get(clazz);
        if (slot == null) {
            if (!this.hasPolymorphicSubscribers) {
                return isCancelledCold(event);
            }
            slot = getOrCreateSlot(clazz);
        }
        return slot.postRaw(event);
    }

    boolean post(Object event, Object key) {
        Class<?> clazz = event.getClass();
        EventSlot<?> slot = this.slotMap.get(clazz);
        if (slot == null) {
            if (!this.hasPolymorphicSubscribers) {
                return isCancelledCold(event);
            }
            slot = getOrCreateSlot(clazz);
        }
        return slot.postRawWithKey(event, key);
    }

    boolean postFiltered(Object event, Function1<? super Subscriber, Boolean> filter) {
        Class<?> clazz = event.getClass();
        EventSlot<?> slot = this.slotMap.get(clazz);
        if (slot == null) {
            if (!this.hasPolymorphicSubscribers) {
                return isCancelledCold(event);
            }
            slot = getOrCreateSlot(clazz);
        }
        return slot.postRawFiltered(event, filter);
    }

    boolean postFiltered(Object event, Object key, Function1<? super Subscriber, Boolean> filter) {
        Class<?> clazz = event.getClass();
        EventSlot<?> slot = this.slotMap.get(clazz);
        if (slot == null) {
            if (!this.hasPolymorphicSubscribers) {
                return isCancelledCold(event);
            }
            slot = getOrCreateSlot(clazz);
        }
        return slot.postRawFilteredWithKey(event, key, filter);
    }

    private boolean isCancelledCold(Object event) {
        CancellationCheck check = this.cancellationCheck;
        if (check == null) {
            return false;
        }
        if (check == CancellationCheck.DEFAULT) {
            return event instanceof Cancellable c && c.getCancelled();
        }
        Class<?> base = this.cancellableBaseType;
        if (base != null && !base.isInstance(event)) {
            return false;
        }
        return check.isCancelled(event);
    }

    @SuppressWarnings("unchecked")
    <T> EventSlot<T> getSlot(Class<T> eventClass) {
        EventSlot<?> slot = this.slotMap.get(eventClass);
        if (slot != null) {
            return (EventSlot<T>) slot;
        }
        return getOrCreateSlot(eventClass);
    }

    private EventSlot<?> getExistingSlotLocked(Class<?> eventClass) {
        return this.slotMap.get(eventClass);
    }

    private <T> EventSlot<T> getOrCreateSlot(Class<T> eventClass) {
        lock.lock();
        try {
            return getOrCreateSlotLocked(eventClass);
        } finally {
            lock.unlock();
        }
    }

    boolean register(Object obj) {
        MethodScanner.ClassMetadata meta = MethodScanner.metadataFor(obj.getClass());
        boolean includeStatics = (meta.kotlinSingletonInstance == obj);
        int methodCount = meta.instanceMethods.length + (includeStatics ? meta.staticMethods.length : 0);
        if (methodCount == 0) {
            return false;
        }

        lock.lock();
        try {
            if (registeredObjects.containsKey(obj)) {
                return false;
            }
            if (methodCount == 1 && meta.instanceMethods.length == 1 && meta.instanceMethods[0].keys.length == 0) {
                MethodScanner.MethodEntry entry = meta.instanceMethods[0];
                EventSlot<?> slot = getOrCreateSlotLocked(entry.eventClass);
                Subscriber sub = entry.factory.create(
                        obj, entry.eventClass, null, entry.priority, nextSequence++, entry.receiveCancelled
                );
                slot.addDirectLocked(sub);
                if (!Modifier.isFinal(entry.eventClass.getModifiers())) {
                    this.hasPolymorphicSubscribers = true;
                }
                registeredObjects.put(obj, new Subscriber[]{sub});
                rebuildAffectedSingleLocked(entry.eventClass);
                return true;
            }
            ArrayList<Subscriber> created = new ArrayList<>(methodCount);
            Set<Class<?>> touched = new HashSet<>();
            addEntriesLocked(obj, meta.instanceMethods, created, touched);
            if (includeStatics) {
                addEntriesLocked(obj, meta.staticMethods, created, touched);
            }
            registeredObjects.put(obj, created.toArray(Subscriber[]::new));
            rebuildAffectedLocked(touched);
            return true;
        } finally {
            lock.unlock();
        }
    }

    boolean registerStatic(Class<?> clazz) {
        MethodScanner.ClassMetadata meta = MethodScanner.metadataFor(clazz);
        if (meta.staticMethods.length == 0) {
            return false;
        }

        lock.lock();
        try {
            if (registeredStatics.containsKey(clazz)) {
                return false;
            }
            ArrayList<Subscriber> created = new ArrayList<>(meta.staticMethods.length);
            Set<Class<?>> touched = new HashSet<>();
            addEntriesLocked(clazz, meta.staticMethods, created, touched);
            registeredStatics.put(clazz, created.toArray(Subscriber[]::new));
            rebuildAffectedLocked(touched);
            return true;
        } finally {
            lock.unlock();
        }
    }

    private void addEntriesLocked(
            Object owner,
            MethodScanner.MethodEntry[] entries,
            ArrayList<Subscriber> created,
            Set<Class<?>> touched
    ) {
        for (MethodScanner.MethodEntry entry : entries) {
            EventSlot<?> slot = getOrCreateSlotLocked(entry.eventClass);
            if (entry.keys.length == 0) {
                Subscriber sub = entry.factory.create(
                        owner, entry.eventClass, null, entry.priority, nextSequence++, entry.receiveCancelled
                );
                slot.addDirectLocked(sub);
                created.add(sub);
            } else {
                for (Object key : entry.keys) {
                    Subscriber sub = entry.factory.create(
                            owner, entry.eventClass, key, entry.priority, nextSequence++, entry.receiveCancelled
                    );
                    slot.addDirectLocked(sub);
                    created.add(sub);
                }
            }
            if (!Modifier.isFinal(entry.eventClass.getModifiers())) {
                this.hasPolymorphicSubscribers = true;
            }
            touched.add(entry.eventClass);
        }
    }

    boolean unregister(Object obj) {
        lock.lock();
        try {
            Subscriber[] regSubs = registeredObjects.remove(obj);
            ArrayList<Subscriber> ownedSubs = ownedSubscriptions.remove(obj);
            if (regSubs == null && (ownedSubs == null || ownedSubs.isEmpty())) {
                return false;
            }

            if (regSubs != null && regSubs.length == 1 && (ownedSubs == null || ownedSubs.isEmpty())) {
                Subscriber sub = regSubs[0];
                sub.cancel();
                EventSlot<?> slot = getExistingSlotLocked(sub.eventClass);
                if (slot != null && slot.removeDirectLocked(sub)) {
                    rebuildAffectedSingleLocked(sub.eventClass);
                }
                return true;
            }

            Set<Class<?>> touched = new HashSet<>();
            if (regSubs != null) {
                for (Subscriber sub : regSubs) {
                    sub.cancel();
                }
                for (Subscriber sub : regSubs) {
                    EventSlot<?> slot = getExistingSlotLocked(sub.eventClass);
                    if (slot != null && slot.removeDirectLocked(sub)) {
                        touched.add(sub.eventClass);
                    }
                }
            }
            if (ownedSubs != null) {
                for (Subscriber sub : ownedSubs) {
                    sub.cancel();
                }
                for (Subscriber sub : ownedSubs) {
                    EventSlot<?> slot = getExistingSlotLocked(sub.eventClass);
                    if (slot != null && slot.removeDirectLocked(sub)) {
                        touched.add(sub.eventClass);
                    }
                }
            }

            if (!touched.isEmpty()) {
                rebuildAffectedLocked(touched);
            }
            return true;
        } finally {
            lock.unlock();
        }
    }

    boolean unregisterStatic(Class<?> clazz) {
        lock.lock();
        try {
            Subscriber[] subs = registeredStatics.remove(clazz);
            if (subs == null) {
                return false;
            }
            for (Subscriber sub : subs) {
                sub.cancel();
            }
            Set<Class<?>> touched = new HashSet<>();
            for (Subscriber sub : subs) {
                EventSlot<?> slot = getExistingSlotLocked(sub.eventClass);
                if (slot != null && slot.removeDirectLocked(sub)) {
                    touched.add(sub.eventClass);
                }
            }
            if (!touched.isEmpty()) {
                rebuildAffectedLocked(touched);
            }
            return true;
        } finally {
            lock.unlock();
        }
    }

    boolean isRegistered(Object obj) {
        lock.lock();
        try {
            if (registeredObjects.containsKey(obj)) {
                return true;
            }
            ArrayList<Subscriber> owned = ownedSubscriptions.get(obj);
            return owned != null && !owned.isEmpty();
        } finally {
            lock.unlock();
        }
    }

    boolean isStaticRegistered(Class<?> clazz) {
        lock.lock();
        try {
            return registeredStatics.containsKey(clazz);
        } finally {
            lock.unlock();
        }
    }

    <T> Subscription subscribe(
            Class<T> eventClass,
            int priority,
            boolean receiveCancelled,
            Object key,
            Object owner,
            boolean once,
            EventPredicate<T> predicate,
            EventHandler<T> handler
    ) {
        Object effectiveOwner = owner != null ? owner : handler;
        lock.lock();
        try {
            EventSlot<T> slot = getOrCreateSlotLocked(eventClass);
            Subscriber sub = new LambdaSubscriber<>(
                    effectiveOwner,
                    eventClass,
                    key,
                    priority,
                    nextSequence++,
                    receiveCancelled,
                    once,
                    predicate,
                    handler
            );
            slot.addDirectLocked(sub);
            if (!Modifier.isFinal(eventClass.getModifiers())) {
                this.hasPolymorphicSubscribers = true;
            }
            if (owner != null) {
                ownedSubscriptions.computeIfAbsent(owner, _ -> new ArrayList<>()).add(sub);
            }
            rebuildAffectedSingleLocked(eventClass);
            return new SingleSubscription(this, sub, owner);
        } finally {
            lock.unlock();
        }
    }

    <T> Subscription subscribeKeys(
            Class<T> eventClass,
            Collection<?> keys,
            int priority,
            boolean receiveCancelled,
            Object owner,
            EventHandler<T> handler
    ) {
        if (keys.isEmpty()) {
            return subscribe(eventClass, priority, receiveCancelled, null, owner, false, null, handler);
        }
        Object effectiveOwner = owner != null ? owner : handler;
        ArrayList<Object> uniqueKeys = new ArrayList<>(keys.size());
        Set<Object> seen = new HashSet<>(keys.size());
        for (Object k : keys) {
            if (seen.add(k)) {
                uniqueKeys.add(k);
            }
        }
        if (uniqueKeys.size() == 1) {
            return subscribe(eventClass, priority, receiveCancelled, uniqueKeys.get(0), owner, false, null, handler);
        }

        lock.lock();
        try {
            EventSlot<T> slot = getOrCreateSlotLocked(eventClass);
            Subscriber[] subs = new Subscriber[uniqueKeys.size()];
            ArrayList<Subscriber> ownerList = owner != null
                    ? ownedSubscriptions.computeIfAbsent(owner, _ -> new ArrayList<>())
                    : null;
            for (int i = 0; i < uniqueKeys.size(); i++) {
                Subscriber sub = new LambdaSubscriber<>(
                        effectiveOwner,
                        eventClass,
                        uniqueKeys.get(i),
                        priority,
                        nextSequence++,
                        receiveCancelled,
                        false,
                        null,
                        handler
                );
                slot.addDirectLocked(sub);
                subs[i] = sub;
                if (ownerList != null) {
                    ownerList.add(sub);
                }
            }
            if (!Modifier.isFinal(eventClass.getModifiers())) {
                this.hasPolymorphicSubscribers = true;
            }
            rebuildAffectedSingleLocked(eventClass);
            return new MultiSubscription(this, subs, owner);
        } finally {
            lock.unlock();
        }
    }

    void detachSubscriber(Subscriber sub, Object explicitOwner) {
        sub.cancel();
        lock.lock();
        try {
            EventSlot<?> slot = getExistingSlotLocked(sub.eventClass);
            boolean removed = slot != null && slot.removeDirectLocked(sub);
            Object ownerKey = explicitOwner != null ? explicitOwner : sub.owner;
            removeOwnedLocked(ownerKey, sub);
            if (removed) {
                rebuildAffectedSingleLocked(sub.eventClass);
            }
        } finally {
            lock.unlock();
        }
    }

    void detachSubscribers(Subscriber[] subs, Object explicitOwner) {
        for (Subscriber sub : subs) {
            sub.cancel();
        }
        lock.lock();
        try {
            Set<Class<?>> touched = new HashSet<>();
            for (Subscriber sub : subs) {
                EventSlot<?> slot = getExistingSlotLocked(sub.eventClass);
                if (slot != null && slot.removeDirectLocked(sub)) {
                    touched.add(sub.eventClass);
                }
                if (explicitOwner != null) {
                    removeOwnedLocked(explicitOwner, sub);
                }
            }
            if (!touched.isEmpty()) {
                rebuildAffectedLocked(touched);
            }
        } finally {
            lock.unlock();
        }
    }

    void clear() {
        lock.lock();
        try {
            for (EventSlot<?> slot : this.slotMap.allSlots) {
                for (Subscriber s : slot.directUnkeyed) {
                    s.cancel();
                }
                if (slot.directKeyed != null) {
                    for (ArrayList<Subscriber> list : slot.directKeyed.values()) {
                        for (Subscriber s : list) {
                            s.cancel();
                        }
                    }
                }
                slot.clearDirectLocked();
                slot.unkeyedTable = DispatchTable.EMPTY;
                slot.keyedState = null;
            }
            registeredObjects.clear();
            registeredStatics.clear();
            ownedSubscriptions.clear();
            this.hasPolymorphicSubscribers = false;
        } finally {
            lock.unlock();
        }
    }

    private void removeOwnedLocked(Object ownerKey, Subscriber sub) {
        if (ownerKey == null) {
            return;
        }
        ArrayList<Subscriber> list = ownedSubscriptions.get(ownerKey);
        if (list == null) {
            return;
        }
        for (int i = 0; i < list.size(); i++) {
            if (list.get(i) == sub) {
                list.remove(i);
                break;
            }
        }
        if (list.isEmpty()) {
            ownedSubscriptions.remove(ownerKey);
        }
    }

    @SuppressWarnings("unchecked")
    private <T> EventSlot<T> getOrCreateSlotLocked(Class<T> eventClass) {
        FlatLookupMaps.SlotMap current = this.slotMap;
        EventSlot<?> existing = current.get(eventClass);
        if (existing != null) {
            return (EventSlot<T>) existing;
        }
        boolean canBeCancelled = cancellationCheck != null
                && (cancellableBaseType == null || cancellableBaseType.isAssignableFrom(eventClass));
        EventSlot<T> slot = new EventSlot<>(
                this,
                eventClass,
                canBeCancelled,
                exceptionHandler,
                cancellationCheck,
                compiledDispatchEnabled
        );
        rebuildSlotLocked(slot);
        this.slotMap = current.with(eventClass, slot);
        return slot;
    }

    private void rebuildAffectedSingleLocked(Class<?> eventClass) {
        EventSlot<?> direct = getExistingSlotLocked(eventClass);
        if (direct != null) {
            rebuildSlotLocked(direct);
        }
        if (!Modifier.isFinal(eventClass.getModifiers())) {
            for (EventSlot<?> slot : this.slotMap.allSlots) {
                if (slot != direct && eventClass.isAssignableFrom(slot.eventClass)) {
                    rebuildSlotLocked(slot);
                }
            }
        }
    }

    private void rebuildAffectedLocked(Set<Class<?>> touchedEventClasses) {
        Set<EventSlot<?>> toRebuild = new HashSet<>();
        boolean hasNonFinal = false;
        for (Class<?> ec : touchedEventClasses) {
            EventSlot<?> direct = getExistingSlotLocked(ec);
            if (direct != null) {
                toRebuild.add(direct);
            }
            if (!Modifier.isFinal(ec.getModifiers())) {
                hasNonFinal = true;
            }
        }
        if (hasNonFinal) {
            for (EventSlot<?> slot : this.slotMap.allSlots) {
                if (toRebuild.contains(slot)) {
                    continue;
                }
                for (Class<?> ec : touchedEventClasses) {
                    if (!Modifier.isFinal(ec.getModifiers()) && ec.isAssignableFrom(slot.eventClass)) {
                        toRebuild.add(slot);
                        break;
                    }
                }
            }
        }
        for (EventSlot<?> slot : toRebuild) {
            rebuildSlotLocked(slot);
        }
    }

    private void rebuildSlotLocked(EventSlot<?> slot) {
        Class<?>[] supertypes = TypeHierarchy.SUPERTYPES.get(slot.eventClass);
        ArrayList<Subscriber> unkeyed = null;
        HashMap<Object, ArrayList<Subscriber>> allKeyed = null;

        for (Class<?> supertype : supertypes) {
            EventSlot<?> superSlot = (supertype == slot.eventClass) ? slot : getExistingSlotLocked(supertype);
            if (superSlot == null) {
                continue;
            }
            if (!superSlot.directUnkeyed.isEmpty()) {
                if (unkeyed == null) {
                    unkeyed = new ArrayList<>(superSlot.directUnkeyed.size());
                }
                unkeyed.addAll(superSlot.directUnkeyed);
            }
            if (superSlot.directKeyed != null) {
                if (allKeyed == null) {
                    allKeyed = new HashMap<>();
                }
                for (Map.Entry<Object, ArrayList<Subscriber>> entry : superSlot.directKeyed.entrySet()) {
                    allKeyed.computeIfAbsent(entry.getKey(), _ -> new ArrayList<>()).addAll(entry.getValue());
                }
            }
        }

        Subscriber[] unkeyedArr;
        if (unkeyed == null || unkeyed.isEmpty()) {
            unkeyedArr = new Subscriber[0];
        } else {
            unkeyedArr = unkeyed.toArray(Subscriber[]::new);
            Arrays.sort(unkeyedArr, Subscriber::compareOrder);
        }
        DispatchTable newUnkeyed = DispatchTable.of(unkeyedArr);

        if (allKeyed == null || allKeyed.isEmpty()) {
            slot.unkeyedTable = newUnkeyed;
            slot.keyedState = null;
            return;
        }

        ArrayList<EventSlot.PolyKeyEntry> polyList = null;
        for (Map.Entry<Object, ArrayList<Subscriber>> entry : allKeyed.entrySet()) {
            if (entry.getKey() instanceof Class<?> keyClass && !Modifier.isFinal(keyClass.getModifiers())) {
                if (polyList == null) {
                    polyList = new ArrayList<>();
                }
                polyList.add(new EventSlot.PolyKeyEntry(keyClass, entry.getValue().toArray(Subscriber[]::new)));
            }
        }
        EventSlot.PolyKeyEntry[] polyEntries = polyList == null
                ? null
                : polyList.toArray(EventSlot.PolyKeyEntry[]::new);

        HashMap<Object, DispatchTable> tables = new HashMap<>(Math.max(4, allKeyed.size() * 2));
        for (Map.Entry<Object, ArrayList<Subscriber>> entry : allKeyed.entrySet()) {
            Object key = entry.getKey();
            ArrayList<Subscriber> merged = new ArrayList<>(unkeyedArr.length + entry.getValue().size());
            if (unkeyedArr.length > 0) {
                merged.addAll(List.of(unkeyedArr));
            }
            merged.addAll(entry.getValue());

            if (polyEntries != null && key instanceof Class<?> keyClass) {
                for (EventSlot.PolyKeyEntry poly : polyEntries) {
                    if (poly.keyClass() != keyClass && poly.keyClass().isAssignableFrom(keyClass)) {
                        merged.addAll(List.of(poly.subscribers()));
                    }
                }
            }
            Subscriber[] mergedArr = merged.toArray(Subscriber[]::new);
            Arrays.sort(mergedArr, Subscriber::compareOrder);
            tables.put(key, DispatchTable.of(mergedArr));
        }

        slot.unkeyedTable = newUnkeyed;
        slot.keyedState = new EventSlot.KeyedDispatchState(
                FlatLookupMaps.KeyedMap.of(tables),
                polyEntries,
                newUnkeyed
        );
    }

    private static final class SingleSubscription implements Subscription {
        private final EventBusCore core;
        private final Subscriber subscriber;
        private final Object explicitOwner;

        SingleSubscription(EventBusCore core, Subscriber subscriber, Object explicitOwner) {
            this.core = core;
            this.subscriber = subscriber;
            this.explicitOwner = explicitOwner;
        }

        @Override
        public boolean isActive() {
            return subscriber.isActive();
        }

        @Override
        public void unsubscribe() {
            if (subscriber.isActive()) {
                core.detachSubscriber(subscriber, explicitOwner);
            }
        }
    }

    private static final class MultiSubscription implements Subscription {
        private final EventBusCore core;
        private final Subscriber[] subscribers;
        private final Object explicitOwner;

        MultiSubscription(EventBusCore core, Subscriber[] subscribers, Object explicitOwner) {
            this.core = core;
            this.subscribers = subscribers;
            this.explicitOwner = explicitOwner;
        }

        @Override
        public boolean isActive() {
            for (Subscriber s : subscribers) {
                if (s.isActive()) {
                    return true;
                }
            }
            return false;
        }

        @Override
        public void unsubscribe() {
            if (isActive()) {
                core.detachSubscribers(subscribers, explicitOwner);
            }
        }
    }
}
