package zip.nebula.eventbus

import kotlin.reflect.KClass

/**
 * Marks a method as an event listener on an [EventBus].
 *
 * @property priority Higher values run first. Equal priorities run in registration order.
 * @property receiveCancelled When false, already-cancelled events are skipped if the bus has a cancellation check.
 * @property keys Optional sub-keys for [KeyedEvent] or explicit-key dispatch. When empty, receives all keys.
 */
@Retention(AnnotationRetention.RUNTIME)
@Target(AnnotationTarget.FUNCTION)
annotation class Subscribe(
    val priority: Int = 0,
    val receiveCancelled: Boolean = true,
    val keys: Array<KClass<*>> = [],
)
