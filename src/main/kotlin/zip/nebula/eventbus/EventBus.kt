package zip.nebula.eventbus

/**
 * High-performance, thread-safe JVM event bus built for Java 25.
 *
 * Features lock-free dispatch over immutable subscriber snapshots, Java 25 Class-File API
 * hidden subscriber invokers, tiered CONSTANT_Dynamic monomorphic dispatch compilation,
 * polymorphic supertype dispatch, sub-keyed routing, cancellation awareness, typed
 * [EventChannel] handles, and programmatic lambda/one-shot subscriptions.
 */
class EventBus @JvmOverloads constructor(
    exceptionHandler: ExceptionHandler = ExceptionHandler.RETHROW,
    cancellationCheck: CancellationCheck? = CancellationCheck.DEFAULT,
    cancellableBaseType: Class<*>? = if (cancellationCheck === CancellationCheck.DEFAULT) Cancellable::class.java else null,
    compiledDispatch: Boolean = true,
) {
    private val core = EventBusCore(
        exceptionHandler,
        cancellationCheck,
        cancellableBaseType,
        compiledDispatch,
    )

    /**
     * Registers all `@Subscribe` methods declared on [obj]'s class hierarchy (and implemented interfaces).
     * Idempotent by object identity: registering an already-registered instance is a no-op returning false.
     *
     * @return true if [obj] had at least one `@Subscribe` method and was newly registered.
     */
    fun register(obj: Any): Boolean = core.register(obj)

    /**
     * Registers all static `@Subscribe` methods declared on [clazz].
     * Idempotent: registering an already-registered class returns false.
     */
    fun registerStatic(clazz: Class<*>): Boolean = core.registerStatic(clazz)

    /**
     * Unregisters all `@Subscribe` methods and any programmatic subscriptions attached to [obj] via `owner`.
     * Cancelled subscribers are skipped immediately, including during an in-progress dispatch.
     *
     * @return true if any subscription for [obj] was removed.
     */
    fun unregister(obj: Any): Boolean = core.unregister(obj)

    /**
     * Unregisters all static `@Subscribe` methods previously registered via [registerStatic].
     */
    fun unregisterStatic(clazz: Class<*>): Boolean = core.unregisterStatic(clazz)

    /**
     * True if [obj] currently has active annotated or `owner`-attached subscriptions on this bus.
     */
    fun isRegistered(obj: Any): Boolean = core.isRegistered(obj)

    /**
     * True if [clazz] currently has static subscriptions registered via [registerStatic].
     */
    fun isStaticRegistered(clazz: Class<*>): Boolean = core.isStaticRegistered(clazz)

    /**
     * Cancels and removes every subscriber registered on this bus.
     */
    fun clear() = core.clear()

    /**
     * Posts [event] to all matching subscribers (exact type, supertypes, and `eventKey` if [event] is a [KeyedEvent]).
     *
     * @return true if the event is cancelled according to the configured [CancellationCheck], false otherwise.
     */
    fun post(event: Any): Boolean = core.post(event)

    /**
     * Posts [event] using an explicit dispatch [key].
     *
     * @return true if the event is cancelled according to the configured [CancellationCheck], false otherwise.
     */
    fun post(event: Any, key: Any): Boolean = core.post(event, key)

    /**
     * Posts [event] only to subscribers accepted by [filter].
     *
     * @return true if the event is cancelled according to the configured [CancellationCheck], false otherwise.
     */
    fun postFiltered(event: Any, filter: (Subscriber) -> Boolean): Boolean = core.postFiltered(event, filter)

    /**
     * Posts [event] with an explicit [key] only to subscribers accepted by [filter].
     *
     * @return true if the event is cancelled according to the configured [CancellationCheck], false otherwise.
     */
    fun postFiltered(event: Any, key: Any, filter: (Subscriber) -> Boolean): Boolean =
        core.postFiltered(event, key, filter)

    /**
     * Lazily constructs and posts an event of type [T] only when subscribers exist for [T].
     */
    inline fun <reified T : Any> post(supplier: () -> T): Boolean {
        val ch = channel(T::class.java)
        if (!ch.hasSubscribers) return false
        val event = supplier()
        return if (event.javaClass === T::class.java) ch.post(event) else post(event)
    }

    /**
     * Lazily constructs and posts an event of type [T] with explicit [key] only when subscribers exist for ([T], [key]).
     */
    inline fun <reified T : Any> post(key: Any, supplier: () -> T): Boolean {
        val ch = channel(T::class.java)
        if (!ch.hasSubscribers(key)) return false
        val event = supplier()
        return if (event.javaClass === T::class.java) ch.post(event, key) else post(event, key)
    }

    /**
     * Returns the direct [EventChannel] for [eventClass] for zero-lookup hot-path dispatch.
     */
    fun <T : Any> channel(eventClass: Class<T>): EventChannel<T> = core.getSlot(eventClass)

    /**
     * Returns the direct [EventChannel] for [T] for zero-lookup hot-path dispatch.
     */
    inline fun <reified T : Any> channel(): EventChannel<T> = channel(T::class.java)

    /**
     * True if at least one unkeyed or keyed subscriber is active for [eventClass].
     */
    fun hasSubscribers(eventClass: Class<*>): Boolean = core.getSlot(eventClass).hasSubscribers

    /**
     * True if at least one subscriber would receive an event of [eventClass] posted with [key].
     */
    fun hasSubscribers(eventClass: Class<*>, key: Any): Boolean = core.getSlot(eventClass).hasSubscribers(key)

    inline fun <reified T : Any> hasSubscribers(): Boolean = hasSubscribers(T::class.java)

    inline fun <reified T : Any> hasSubscribers(key: Any): Boolean = hasSubscribers(T::class.java, key)

    /**
     * Snapshot of unkeyed subscribers for [eventClass] in dispatch order.
     */
    fun subscribers(eventClass: Class<*>): List<Subscriber> = core.getSlot(eventClass).subscribers

    /**
     * Snapshot of subscribers for [eventClass] and [key] in dispatch order.
     */
    fun subscribers(eventClass: Class<*>, key: Any): List<Subscriber> = core.getSlot(eventClass).subscribers(key)

    inline fun <reified T : Any> subscribers(): List<Subscriber> = subscribers(T::class.java)

    inline fun <reified T : Any> subscribers(key: Any): List<Subscriber> = subscribers(T::class.java, key)

    /**
     * Programmatically subscribes [handler] to [eventClass].
     */
    @JvmOverloads
    fun <T : Any> subscribe(
        eventClass: Class<T>,
        priority: Int = 0,
        receiveCancelled: Boolean = true,
        key: Any? = null,
        owner: Any? = null,
        handler: EventHandler<T>,
    ): Subscription = core.subscribe(eventClass, priority, receiveCancelled, key, owner, false, null, handler)

    /**
     * Programmatically subscribes [handler] to [eventClass] for multiple dispatch [keys].
     */
    @JvmOverloads
    fun <T : Any> subscribe(
        eventClass: Class<T>,
        keys: Collection<Any>,
        priority: Int = 0,
        receiveCancelled: Boolean = true,
        owner: Any? = null,
        handler: EventHandler<T>,
    ): Subscription = core.subscribeKeys(eventClass, keys, priority, receiveCancelled, owner, handler)

    inline fun <reified T : Any> subscribe(
        priority: Int = 0,
        receiveCancelled: Boolean = true,
        key: Any? = null,
        owner: Any? = null,
        handler: EventHandler<T>,
    ): Subscription = subscribe(T::class.java, priority, receiveCancelled, key, owner, handler)

    inline fun <reified T : Any> subscribe(
        keys: Collection<Any>,
        priority: Int = 0,
        receiveCancelled: Boolean = true,
        owner: Any? = null,
        handler: EventHandler<T>,
    ): Subscription = subscribe(T::class.java, keys, priority, receiveCancelled, owner, handler)

    /**
     * Subscribes a one-shot [handler] that fires at most once (thread-safe via CAS) and auto-unsubscribes.
     * When [predicate] is provided, the subscription stays active until an event satisfies [predicate].
     */
    @JvmOverloads
    fun <T : Any> subscribeOnce(
        eventClass: Class<T>,
        priority: Int = 0,
        receiveCancelled: Boolean = true,
        key: Any? = null,
        owner: Any? = null,
        predicate: EventPredicate<T>? = null,
        handler: EventHandler<T>,
    ): Subscription = core.subscribe(eventClass, priority, receiveCancelled, key, owner, true, predicate, handler)

    inline fun <reified T : Any> subscribeOnce(
        priority: Int = 0,
        receiveCancelled: Boolean = true,
        key: Any? = null,
        owner: Any? = null,
        predicate: EventPredicate<T>? = null,
        handler: EventHandler<T>,
    ): Subscription = subscribeOnce(T::class.java, priority, receiveCancelled, key, owner, predicate, handler)
}
