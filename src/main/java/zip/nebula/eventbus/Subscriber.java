package zip.nebula.eventbus;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;

/**
 * Base class for all event subscribers. Generated invokers subclass this directly
 * to avoid double indirection and enable direct virtual dispatch.
 */
public abstract class Subscriber {
    /** Active state for a live subscriber. */
    public static final int ACTIVE = 0;

    /** Cancelled state for an unsubscribed or consumed one-shot subscriber. */
    public static final int CANCELLED = 1;

    private static final VarHandle STATE;

    static {
        try {
            STATE = MethodHandles.lookup().findVarHandle(Subscriber.class, "state", int.class);
        } catch (ReflectiveOperationException e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    final Object owner;
    final Class<?> eventClass;
    final Object key;
    final int priority;
    final long sequence;
    final boolean receiveCancelled;
    final boolean once;
    final boolean hasPredicate;

    volatile int state = ACTIVE;

    /**
     * Creates a subscriber entry.
     *
     * @param owner owner object used for identity-based unregistration
     * @param eventClass subscribed event type
     * @param key optional sub-key for keyed routing, or {@code null} when unkeyed
     * @param priority dispatch priority where higher values execute first
     * @param sequence monotonic registration order used to break priority ties
     * @param receiveCancelled whether this subscriber receives cancelled events
     * @param once whether this subscriber auto-unsubscribes after firing once
     * @param hasPredicate whether {@link #matches(Object)} filters events before invocation
     */
    protected Subscriber(
            Object owner,
            Class<?> eventClass,
            Object key,
            int priority,
            long sequence,
            boolean receiveCancelled,
            boolean once,
            boolean hasPredicate
    ) {
        this.owner = owner;
        this.eventClass = eventClass;
        this.key = key;
        this.priority = priority;
        this.sequence = sequence;
        this.receiveCancelled = receiveCancelled;
        this.once = once;
        this.hasPredicate = hasPredicate;
    }

    /**
     * Invokes the underlying listener for the given event instance.
     *
     * @param event dispatched event
     * @throws Exception if the listener throws an exception
     */
    public abstract void invoke(Object event) throws Exception;

    /**
     * Tests whether this subscriber should accept the given event before consuming a one-shot subscription.
     *
     * @param event dispatched event
     * @return {@code true} if the event matches
     * @throws Exception if the filter throws an exception
     */
    public boolean matches(Object event) throws Exception {
        return true;
    }

    /**
     * Returns the listener owner associated with this subscriber.
     *
     * @return listener owner
     */
    public final Object getOwner() {
        return owner;
    }

    /**
     * Returns the event class this subscriber is registered against.
     *
     * @return subscribed event class
     */
    public final Class<?> getEventClass() {
        return eventClass;
    }

    /**
     * Returns the sub-key for keyed routing, or {@code null} when unkeyed.
     *
     * @return dispatch sub-key, or {@code null}
     */
    public final Object getKey() {
        return key;
    }

    /**
     * Returns the dispatch priority where higher values execute first.
     *
     * @return dispatch priority
     */
    public final int getPriority() {
        return priority;
    }

    /**
     * Returns whether this subscriber receives already-cancelled events.
     *
     * @return {@code true} if cancelled events are still delivered
     */
    public final boolean getReceiveCancelled() {
        return receiveCancelled;
    }

    /**
     * Returns whether this is a one-shot subscriber.
     *
     * @return {@code true} if this subscriber fires at most once
     */
    public final boolean isOnce() {
        return once;
    }

    /**
     * Returns whether this subscriber is currently active.
     *
     * @return {@code true} while not cancelled or consumed
     */
    public final boolean isActive() {
        return state == ACTIVE;
    }

    final void cancel() {
        state = CANCELLED;
    }

    final boolean tryConsumeOnce() {
        return STATE.compareAndSet(this, ACTIVE, CANCELLED);
    }

    static int compareOrder(Subscriber a, Subscriber b) {
        int byPriority = Integer.compare(b.priority, a.priority);
        if (byPriority != 0) {
            return byPriority;
        }
        return Long.compare(a.sequence, b.sequence);
    }
}
