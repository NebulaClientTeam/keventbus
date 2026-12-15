package zip.nebula.eventbus

/**
 * Creates an [EventBus] configured with [EventBusBuilder].
 */
inline fun eventBus(configure: EventBusBuilder.() -> Unit = {}): EventBus =
    EventBusBuilder().apply(configure).build()

class EventBusBuilder {
    var exceptionHandler: ExceptionHandler = ExceptionHandler.RETHROW
    var cancellationCheck: CancellationCheck? = CancellationCheck.DEFAULT
    var cancellableBaseType: Class<*>? = Cancellable::class.java
    var compiledDispatch: Boolean = true

    fun exceptionHandler(handler: (event: Any, exception: Exception) -> Unit) {
        exceptionHandler = ExceptionHandler { event, _, exception -> handler(event, exception) }
    }

    fun exceptionHandler(handler: (event: Any, subscriber: Subscriber, exception: Exception) -> Unit) {
        exceptionHandler = ExceptionHandler(handler)
    }

    /**
     * Configures a custom cancellation check limited to subtypes of [T].
     * Non-[T] event classes skip cancellation checks completely on the hot path.
     */
    inline fun <reified T : Any> cancellationCheck(crossinline check: (T) -> Boolean) {
        cancellableBaseType = T::class.java
        cancellationCheck = CancellationCheck { event -> event is T && check(event) }
    }

    /**
     * Configures a custom cancellation check applied to all events.
     */
    fun cancellationCheck(check: CancellationCheck?) {
        cancellableBaseType = null
        cancellationCheck = check
    }

    /**
     * Disables built-in cancellation checks.
     */
    fun disableCancellation() {
        cancellableBaseType = null
        cancellationCheck = null
    }

    fun build(): EventBus = EventBus(
        exceptionHandler = exceptionHandler,
        cancellationCheck = cancellationCheck,
        cancellableBaseType = cancellableBaseType,
        compiledDispatch = compiledDispatch,
    )
}
