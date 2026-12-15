package zip.nebula.eventbus;

/**
 * Tier 1 compiled dispatcher specialized for a snapshot of subscribers.
 * Concrete subclasses are generated at runtime via Java 25 ClassFile API + CONSTANT_Dynamic.
 */
abstract class CompiledDispatcher {
    abstract void dispatch(Object event);
}
