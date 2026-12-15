package zip.nebula.eventbus;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;

/**
 * Immutable subscriber snapshot for a single dispatch target (an event slot or a specific sub-key).
 * Promotes to a Tier 1 {@link CompiledDispatcher} once hot and steady.
 */
final class DispatchTable {
    static final DispatchTable EMPTY = new DispatchTable(new Subscriber[0], false, false);
    static final int COMPILE_THRESHOLD = 64;

    private static final VarHandle COMPILING;

    static {
        try {
            COMPILING = MethodHandles.lookup().findVarHandle(DispatchTable.class, "compiling", int.class);
        } catch (ReflectiveOperationException e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    final Subscriber[] subscribers;
    final boolean hasCancellationFilter;
    final boolean hasOnce;

    int dispatchCount;
    volatile int compiling;
    volatile CompiledDispatcher compiled;

    private DispatchTable(Subscriber[] subscribers, boolean hasCancellationFilter, boolean hasOnce) {
        this.subscribers = subscribers;
        this.hasCancellationFilter = hasCancellationFilter;
        this.hasOnce = hasOnce;
    }

    static DispatchTable of(Subscriber[] subscribers) {
        if (subscribers.length == 0) {
            return EMPTY;
        }
        boolean hasCancelFilter = false;
        boolean hasOnce = false;
        for (Subscriber s : subscribers) {
            if (!s.receiveCancelled) {
                hasCancelFilter = true;
            }
            if (s.once) {
                hasOnce = true;
            }
        }
        return new DispatchTable(subscribers, hasCancelFilter, hasOnce);
    }

    boolean tryClaimCompile() {
        return COMPILING.compareAndSet(this, 0, 1);
    }
}
