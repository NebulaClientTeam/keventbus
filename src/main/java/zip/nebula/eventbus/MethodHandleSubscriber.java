package zip.nebula.eventbus;

import java.lang.invoke.MethodHandle;

/**
 * Fallback subscriber for exotic classes where hidden nestmate class generation
 * is not permitted (for example, hidden listener classes or closed named JPMS modules).
 */
final class MethodHandleSubscriber extends Subscriber {
    private final MethodHandle handle;
    private final boolean isStatic;

    MethodHandleSubscriber(
            Object owner,
            Class<?> eventClass,
            Object key,
            int priority,
            long sequence,
            boolean receiveCancelled,
            MethodHandle handle,
            boolean isStatic
    ) {
        super(owner, eventClass, key, priority, sequence, receiveCancelled, false, false);
        this.handle = handle;
        this.isStatic = isStatic;
    }

    @Override
    public void invoke(Object event) throws Exception {
        try {
            if (isStatic) {
                handle.invokeExact(event);
            } else {
                handle.invokeExact(owner, event);
            }
        } catch (Exception | Error e) {
            throw e;
        } catch (Throwable t) {
            throw new RuntimeException(t);
        }
    }
}
