package zip.nebula.eventbus;

final class LambdaSubscriber<T> extends Subscriber {
    private final EventHandler<T> handler;
    private final EventPredicate<T> predicate;

    LambdaSubscriber(
            Object owner,
            Class<T> eventClass,
            Object key,
            int priority,
            long sequence,
            boolean receiveCancelled,
            boolean once,
            EventPredicate<T> predicate,
            EventHandler<T> handler
    ) {
        super(owner, eventClass, key, priority, sequence, receiveCancelled, once, predicate != null);
        this.handler = handler;
        this.predicate = predicate;
    }

    @Override
    @SuppressWarnings("unchecked")
    public void invoke(Object event) throws Exception {
        handler.handle((T) event);
    }

    @Override
    @SuppressWarnings("unchecked")
    public boolean matches(Object event) throws Exception {
        return predicate == null || predicate.test((T) event);
    }
}
