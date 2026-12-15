package zip.nebula.eventbus

/**
 * Direct typed handle for a single event class on an [EventBus].
 * Caching a channel avoids per-post event class lookups on hot paths.
 */
interface EventChannel<T : Any> {
    val eventClass: Class<T>

    /**
     * True if at least one unkeyed or keyed subscriber is active on this channel
     * (including inherited polymorphic subscribers).
     */
    val hasSubscribers: Boolean

    /**
     * True if at least one subscriber would receive an event posted with [key].
     */
    fun hasSubscribers(key: Any): Boolean

    /**
     * Snapshot of unkeyed subscribers in dispatch order.
     */
    val subscribers: List<Subscriber>

    /**
     * Snapshot of subscribers that would receive an event posted with [key] in dispatch order.
     */
    fun subscribers(key: Any): List<Subscriber>

    /**
     * Posts [event] to subscribers on this channel.
     * If [event] implements [KeyedEvent] and keyed subscribers exist, routes by `event.eventKey`.
     *
     * @return true if the event is cancelled according to the bus's [CancellationCheck], false otherwise.
     */
    fun post(event: T): Boolean

    /**
     * Posts [event] using an explicit dispatch [key].
     *
     * @return true if the event is cancelled according to the bus's [CancellationCheck], false otherwise.
     */
    fun post(event: T, key: Any): Boolean

    /**
     * Posts [event] only to subscribers accepted by [filter].
     *
     * @return true if the event is cancelled according to the bus's [CancellationCheck], false otherwise.
     */
    fun postFiltered(event: T, filter: (Subscriber) -> Boolean): Boolean

    /**
     * Posts [event] with an explicit [key] only to subscribers accepted by [filter].
     *
     * @return true if the event is cancelled according to the bus's [CancellationCheck], false otherwise.
     */
    fun postFiltered(event: T, key: Any, filter: (Subscriber) -> Boolean): Boolean

    fun subscribe(
        priority: Int = 0,
        receiveCancelled: Boolean = true,
        key: Any? = null,
        owner: Any? = null,
        handler: EventHandler<T>,
    ): Subscription

    fun subscribeOnce(
        priority: Int = 0,
        receiveCancelled: Boolean = true,
        key: Any? = null,
        owner: Any? = null,
        predicate: EventPredicate<T>? = null,
        handler: EventHandler<T>,
    ): Subscription
}

/**
 * Posts an event created lazily by [supplier] only when this channel has active subscribers.
 */
inline fun <T : Any> EventChannel<T>.post(supplier: () -> T): Boolean {
    if (!hasSubscribers) return false
    return post(supplier())
}

/**
 * Posts an event created lazily by [supplier] with explicit [key] only when subscribers exist for [key].
 */
inline fun <T : Any> EventChannel<T>.post(key: Any, supplier: () -> T): Boolean {
    if (!hasSubscribers(key)) return false
    return post(supplier(), key)
}
