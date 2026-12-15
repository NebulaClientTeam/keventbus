package zip.nebula.eventbus

/**
 * Optional interface for events that support built-in cancellation detection on an [EventBus].
 */
interface Cancellable {
    val cancelled: Boolean
}

/**
 * Optional interface for events that carry a dispatch key for O(1) sub-keyed routing.
 */
interface KeyedEvent<out K : Any> {
    val eventKey: K
}

/**
 * Handle returned by programmatic subscriptions (`subscribe` and `subscribeOnce`).
 * Calling [unsubscribe] or [close] cancels the subscription immediately and detaches it from the bus.
 */
interface Subscription : AutoCloseable {
    val isActive: Boolean

    fun unsubscribe()

    override fun close() = unsubscribe()
}

/**
 * Functional event listener callback.
 */
fun interface EventHandler<T : Any> {
    @Throws(Exception::class)
    fun handle(event: T)
}

/**
 * Filter predicate for one-shot subscriptions.
 * A one-shot subscription is only consumed and invoked when this predicate returns true.
 */
fun interface EventPredicate<T : Any> {
    @Throws(Exception::class)
    fun test(event: T): Boolean
}

/**
 * Handles exceptions thrown by a [Subscriber] during dispatch.
 */
fun interface ExceptionHandler {
    fun handle(event: Any, subscriber: Subscriber, exception: Exception)

    companion object {
        @JvmField
        val RETHROW: ExceptionHandler = ExceptionHandler { _, _, exception -> throw exception }
    }
}

/**
 * Checks whether an event is currently cancelled.
 */
fun interface CancellationCheck {
    fun isCancelled(event: Any): Boolean

    companion object {
        @JvmField
        val DEFAULT: CancellationCheck = CancellationCheck { event -> event is Cancellable && event.cancelled }
    }
}
