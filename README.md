# KEventBus

A fast, thread-safe JVM event bus built for Java 25 and Kotlin.

## Overview

KEventBus dispatches events to annotated methods and programmatic listeners with lock-free reads, zero `sun.misc.Unsafe` usage, and no runtime dependencies beyond the Kotlin standard library.

- **Java 25 bytecode invokers:** Generates hidden `Subscriber` subclasses directly with the standard Class-File API (`java.lang.classfile`) and `MethodHandles.Lookup.defineHiddenClass`, supporting `private`, `protected`, package-private, `public`, `static`, and `native` listener methods without reflection overhead on dispatch.
- **Tiered dispatch compilation:** Dispatches over immutable `Subscriber[]` snapshots and promotes hot dispatch tables to `CONSTANT_Dynamic`-backed hidden dispatchers so the JIT can devirtualize and inline across distinct listener classes.
- **Cached class scanning:** Scans class hierarchies, validates `@Subscribe` signatures, deduplicates overrides, and builds invoker factories once per class via `ClassValue`.
- **Full inheritance support:** Supports `private` parent handlers, `open`/`override` deduplication (with or without re-declaring `@Subscribe`), generic bridge methods and `TypeVariable` resolution, interface default methods, `@JvmStatic` on Kotlin `object`s, and static class registration.
- **Idempotent identity-based registration:** Tracks listeners by object identity (`===`) so duplicate `register()` calls are safe no-ops and mutable `hashCode()` implementations never break `unregister()`.
- **Polymorphic event dispatch:** Subscribe to concrete classes, `abstract`/`sealed` base classes, or interfaces with pre-merged priority ordering.
- **Sub-keyed routing:** Route events in O(1) by sub-key via `KeyedEvent<K>`, `@Subscribe(keys = [...])`, or explicit `post(event, key)`, including subtype matching for non-final `Class<*>` keys.
- **Cancellation awareness:** Built-in `Cancellable` support, pluggable typed `cancellationCheck<T>`, and `@Subscribe(receiveCancelled = false)`.
- **Typed `EventChannel<T>` handles:** Cache a channel per event class for direct hot-path posting and lazy event construction via `hasSubscribers` or `post { ... }`.
- **Programmatic & one-shot subscriptions:** `subscribe<T>` and thread-safe CAS `subscribeOnce<T>` (with optional predicates and owner binding) returning `AutoCloseable` `Subscription` handles.

## Requirements

- Java 25+

## Usage

### Kotlin

```kotlin
import zip.nebula.eventbus.*

class ChatEvent(val message: String, override var cancelled: Boolean = false) : Cancellable

val bus = eventBus {
    exceptionHandler { event, exception ->
        println("Error handling ${event::class.simpleName}: ${exception.message}")
    }
}

class ChatListener {
    @Subscribe(priority = 10)
    private fun onChat(event: ChatEvent) {
        if (event.message.startsWith("spam")) event.cancelled = true
    }

    @Subscribe(priority = 0, receiveCancelled = false)
    private fun onCleanChat(event: ChatEvent) {
        println(event.message)
    }
}

val listener = ChatListener()
bus.register(listener)
val cancelled = bus.post(ChatEvent("hello"))
bus.unregister(listener)
```

### Typed Channels & Lazy Posting

```kotlin
val tickChannel = bus.channel<TickEvent>()

if (tickChannel.hasSubscribers) {
    tickChannel.post(TickEvent())
}

// Construct only when subscribers exist
tickChannel.post { TickEvent() }
```

### Sub-Keyed Routing

```kotlin
class PacketEvent(val packet: Any) : KeyedEvent<Class<*>> {
    override val eventKey: Class<*> get() = packet.javaClass
}

class BlockListener {
    @Subscribe(keys = [BlockUpdatePacket::class, ChunkPacket::class])
    private fun onBlockPacket(event: PacketEvent) {
        // Invoked only for BlockUpdatePacket and ChunkPacket
    }
}
```

### Lambda & One-Shot Subscriptions

```kotlin
val sub: Subscription = bus.subscribe<ChatEvent>(priority = 5, owner = this) { event ->
    println(event.message)
}
sub.unsubscribe() // Or bus.unregister(this)

bus.subscribeOnce<ChatEvent>(predicate = { it.message.contains("Done") }) { event ->
    println("Matched once: ${event.message}")
}
```

### Java

```java
EventBus bus = new EventBus();
EventChannel<MyEvent> channel = bus.channel(MyEvent.class);

bus.register(listener);
channel.post(new MyEvent());

try (Subscription sub = channel.subscribe(0, true, null, null, event -> {
    // handle event
})) {
    channel.post(new MyEvent());
}
```

## Building & Testing

```bash
./gradlew test
./gradlew jmh
```

## License

MIT — see [LICENSE](LICENSE).
