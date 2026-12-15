package zip.nebula.eventbus;

import java.util.Map;

/**
 * Immutable, lock-free, open-addressed flat lookup tables with interleaved key/value storage
 * so each probe reads both key and value from a single CPU cache line.
 */
final class FlatLookupMaps {
    private static final int PHI = 0x9E3779B9;

    static int mix(int h) {
        int x = h * PHI;
        return x ^ (x >>> 16);
    }

    static int tableCapacityFor(int size) {
        if (size <= 2) {
            return 8;
        }
        // Target <= 33% load factor for near-100% first-probe hits
        int minCap = size * 3;
        int cap = Integer.highestOneBit(minCap - 1) << 1;
        return Math.max(8, cap);
    }

    /**
     * Identity-keyed map from {@code Class<?>} to {@link EventSlot}.
     */
    static final class SlotMap {
        static final SlotMap EMPTY = new SlotMap(new Object[16], 7, new EventSlot<?>[0]);

        final Object[] table;
        final int mask;
        final EventSlot<?>[] allSlots;

        private SlotMap(Object[] table, int mask, EventSlot<?>[] allSlots) {
            this.table = table;
            this.mask = mask;
            this.allSlots = allSlots;
        }

        EventSlot<?> get(Class<?> key) {
            Object[] t = this.table;
            int m = this.mask;
            int idx = mix(key.hashCode()) & m;
            while (true) {
                Object k = t[idx << 1];
                if (k == key) {
                    return (EventSlot<?>) t[(idx << 1) + 1];
                }
                if (k == null) {
                    return null;
                }
                idx = (idx + 1) & m;
            }
        }

        SlotMap with(Class<?> key, EventSlot<?> slot) {
            int newSize = allSlots.length + 1;
            EventSlot<?>[] nextAll = new EventSlot<?>[newSize];
            System.arraycopy(allSlots, 0, nextAll, 0, allSlots.length);
            nextAll[allSlots.length] = slot;

            int cap = tableCapacityFor(newSize);
            int nextMask = cap - 1;
            Object[] nextTable = new Object[cap << 1];
            for (EventSlot<?> s : nextAll) {
                insert(nextTable, nextMask, s.eventClass, s);
            }
            return new SlotMap(nextTable, nextMask, nextAll);
        }

        private static void insert(Object[] table, int mask, Class<?> key, EventSlot<?> val) {
            int idx = mix(key.hashCode()) & mask;
            while (table[idx << 1] != null) {
                idx = (idx + 1) & mask;
            }
            table[idx << 1] = key;
            table[(idx << 1) + 1] = val;
        }
    }

    /**
     * Equality-keyed (with {@code ==} fast path) immutable map from dispatch key to {@link DispatchTable}.
     */
    static final class KeyedMap {
        final Object[] table;
        final int mask;

        private KeyedMap(Object[] table, int mask) {
            this.table = table;
            this.mask = mask;
        }

        static KeyedMap of(Map<Object, DispatchTable> entries) {
            int cap = tableCapacityFor(entries.size());
            int mask = cap - 1;
            Object[] table = new Object[cap << 1];
            for (Map.Entry<Object, DispatchTable> entry : entries.entrySet()) {
                Object key = entry.getKey();
                int idx = mix(key.hashCode()) & mask;
                while (table[idx << 1] != null) {
                    idx = (idx + 1) & mask;
                }
                table[idx << 1] = key;
                table[(idx << 1) + 1] = entry.getValue();
            }
            return new KeyedMap(table, mask);
        }

        DispatchTable get(Object key) {
            Object[] t = this.table;
            int m = this.mask;
            int idx = mix(key.hashCode()) & m;
            while (true) {
                Object k = t[idx << 1];
                if (k == key) {
                    return (DispatchTable) t[(idx << 1) + 1];
                }
                if (k == null) {
                    return null;
                }
                if (k.equals(key)) {
                    return (DispatchTable) t[(idx << 1) + 1];
                }
                idx = (idx + 1) & m;
            }
        }
    }

    private FlatLookupMaps() {
    }
}
