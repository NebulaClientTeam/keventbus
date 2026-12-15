package zip.nebula.eventbus

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test

class FeaturesTest {

    // Polymorphic event hierarchy
    interface TaggedEvent {
        val tag: String
    }

    sealed class PacketApply(val packet: Any) : KeyedEvent<Class<*>>, TaggedEvent {
        override val eventKey: Class<*> get() = packet.javaClass
        override val tag: String get() = packet.javaClass.simpleName

        class Pre(packet: Any) : PacketApply(packet)
        class Post(packet: Any) : PacketApply(packet)
    }

    // Packet payload hierarchy (simulating Minecraft packets including abstract MovePacket)
    class BlockUpdatePacket(val id: Int)
    class SoundPacket(val name: String)
    class KeepAlivePacket

    abstract class MovePacket {
        class Pos(val x: Double) : MovePacket()
        class Rot(val yaw: Float) : MovePacket()
    }

    class MyCancellable(val name: String, override var cancelled: Boolean = false) : Cancellable
    class CustomCancellable(var stopped: Boolean = false)
    class StringKeyedEvent(override val eventKey: String, val payload: Int) : KeyedEvent<String>
    class PlainEvent(val value: Int)

    // --- Polymorphic / supertype dispatch ---

    @Test
    fun `polymorphic dispatch handles abstract, sealed, and interface supertypes in global priority order`() {
        val bus = eventBus()
        val order = mutableListOf<String>()

        val listener = object {
            @Subscribe(priority = 5)
            private fun onSealedBase(e: PacketApply) {
                order += "base:${e.tag}"
            }

            @Subscribe(priority = 20)
            private fun onConcretePre(e: PacketApply.Pre) {
                order += "pre:${e.tag}"
            }

            @Subscribe(priority = 10)
            private fun onInterface(e: TaggedEvent) {
                order += "iface:${e.tag}"
            }
        }

        bus.register(listener)
        assertTrue(bus.hasSubscribers<PacketApply.Pre>())
        assertTrue(bus.hasSubscribers<PacketApply.Post>())

        bus.post(PacketApply.Pre(BlockUpdatePacket(1)))
        assertEquals(listOf("pre:BlockUpdatePacket", "iface:BlockUpdatePacket", "base:BlockUpdatePacket"), order)

        order.clear()
        bus.post(PacketApply.Post(SoundPacket("ding")))
        assertEquals(listOf("iface:SoundPacket", "base:SoundPacket"), order)
    }

    @Test
    fun `registering supertype listener after child slot is already hot updates child slot`() {
        val bus = eventBus()
        val log = mutableListOf<String>()

        bus.subscribe<PacketApply.Pre>(priority = 10) { log += "child" }

        // Warm child slot into Tier 1 compiled dispatch
        repeat(80) { bus.post(PacketApply.Pre(KeepAlivePacket())) }
        log.clear()

        // Now add a supertype listener dynamically
        val parentSub = bus.subscribe<PacketApply>(priority = 20) { log += "parent" }

        bus.post(PacketApply.Pre(KeepAlivePacket()))
        assertEquals(listOf("parent", "child"), log)

        // Unsubscribe parent and confirm child stops receiving it
        parentSub.unsubscribe()
        log.clear()
        bus.post(PacketApply.Pre(KeepAlivePacket()))
        assertEquals(listOf("child"), log)
    }

    // --- Sub-keyed dispatch ---

    @Test
    fun `keyed dispatch routes O(1) by KeyedEvent key without waking unrelated listeners`() {
        val bus = eventBus()
        val order = mutableListOf<String>()
        var soundWokeUp = 0

        val listener = object {
            @Subscribe(priority = Int.MAX_VALUE)
            private fun onAllFirst(e: PacketApply.Pre) {
                order += "unkeyed-max"
            }

            @Subscribe(priority = 50, keys = [BlockUpdatePacket::class])
            private fun onBlockUpdate(e: PacketApply.Pre) {
                order += "block:${(e.packet as BlockUpdatePacket).id}"
            }

            @Subscribe(priority = 50, keys = [SoundPacket::class])
            private fun onSound(e: PacketApply.Pre) {
                soundWokeUp++
                order += "sound"
            }

            @Subscribe(priority = 10, keys = [BlockUpdatePacket::class, SoundPacket::class])
            private fun onBoth(e: PacketApply.Pre) {
                order += "both:${e.tag}"
            }

            @Subscribe(priority = Int.MIN_VALUE)
            private fun onAllLast(e: PacketApply.Pre) {
                order += "unkeyed-min"
            }
        }

        bus.register(listener)

        // Test across both Tier 0 and Tier 1 compiled dispatch
        for (i in 1..80) {
            order.clear()
            bus.post(PacketApply.Pre(BlockUpdatePacket(i)))
            assertEquals(
                listOf("unkeyed-max", "block:$i", "both:BlockUpdatePacket", "unkeyed-min"),
                order
            )
        }
        assertEquals(0, soundWokeUp, "SoundPacket listener must never wake up for BlockUpdatePacket")

        // Unrelated packet only fires unkeyed listeners
        order.clear()
        bus.post(PacketApply.Pre(KeepAlivePacket()))
        assertEquals(listOf("unkeyed-max", "unkeyed-min"), order)
        assertEquals(0, soundWokeUp)
    }

    @Test
    fun `polymorphic class keys match concrete subtypes and merge with concrete keys`() {
        val bus = eventBus()
        val order = mutableListOf<String>()

        val listener = object {
            @Subscribe(priority = 20, keys = [MovePacket::class])
            private fun onAnyMove(e: PacketApply.Pre) {
                order += "anyMove:${e.tag}"
            }

            @Subscribe(priority = 30, keys = [MovePacket.Pos::class])
            private fun onPosMove(e: PacketApply.Pre) {
                order += "pos:${(e.packet as MovePacket.Pos).x}"
            }

            @Subscribe(priority = 10)
            private fun onUnkeyed(e: PacketApply.Pre) {
                order += "unkeyed"
            }
        }

        bus.register(listener)

        repeat(80) {
            order.clear()
            bus.post(PacketApply.Pre(MovePacket.Pos(3.5)))
            assertEquals(listOf("pos:3.5", "anyMove:Pos", "unkeyed"), order)

            order.clear()
            bus.post(PacketApply.Pre(MovePacket.Rot(90f)))
            assertEquals(listOf("anyMove:Rot", "unkeyed"), order)
        }
    }

    @Test
    fun `keyed subscribers on polymorphic supertype event inherit into concrete child events`() {
        val bus = eventBus()
        val log = mutableListOf<String>()

        val listener = object {
            @Subscribe(priority = 10, keys = [BlockUpdatePacket::class])
            private fun onAnyPhaseBlock(e: PacketApply) {
                log += "base:${e::class.simpleName}"
            }
        }

        bus.register(listener)

        assertTrue(bus.hasSubscribers<PacketApply.Pre>(BlockUpdatePacket::class.java))
        assertFalse(bus.hasSubscribers<PacketApply.Pre>(SoundPacket::class.java))

        bus.post(PacketApply.Pre(BlockUpdatePacket(1)))
        bus.post(PacketApply.Post(BlockUpdatePacket(2)))
        bus.post(PacketApply.Pre(SoundPacket("nope")))

        assertEquals(listOf("base:Pre", "base:Post"), log)
    }

    @Test
    fun `string keys and explicit key posting work with lazy suppliers`() {
        val bus = eventBus()
        val log = mutableListOf<Int>()

        bus.subscribe<StringKeyedEvent>(key = "alpha") { log += it.payload }
        bus.subscribe<PlainEvent>(keys = listOf("k1", "k2")) { log += it.value }

        bus.post(StringKeyedEvent("alpha", 1))
        bus.post(StringKeyedEvent("beta", 2))

        var lazyBuilt = 0
        bus.post<PlainEvent>("k3") {
            lazyBuilt++
            PlainEvent(99)
        }
        assertEquals(0, lazyBuilt)

        bus.post<PlainEvent>("k2") {
            lazyBuilt++
            PlainEvent(42)
        }
        assertEquals(1, lazyBuilt)
        assertEquals(listOf(1, 42), log)
    }

    // --- Cancellation awareness ---

    @Test
    fun `built-in Cancellable respects receiveCancelled in both Tier 0 and Tier 1`() {
        val bus = eventBus()
        val log = mutableListOf<String>()

        val listener = object {
            @Subscribe(priority = 30)
            private fun canceller(e: MyCancellable) {
                log += "canceller"
                e.cancelled = true
            }

            @Subscribe(priority = 20, receiveCancelled = false)
            private fun skipped(e: MyCancellable) {
                log += "skipped"
            }

            @Subscribe(priority = 10, receiveCancelled = true)
            private fun observer(e: MyCancellable) {
                log += "observer:${e.cancelled}"
            }
        }

        bus.register(listener)

        for (i in 1..80) {
            log.clear()
            val cancelled = bus.post(MyCancellable("ev$i"))
            assertTrue(cancelled)
            assertEquals(listOf("canceller", "observer:true"), log)
        }
    }

    @Test
    fun `uncancelling an event allows downstream receiveCancelled=false listeners to run`() {
        val bus = eventBus()
        val log = mutableListOf<String>()

        bus.subscribe<MyCancellable>(priority = 30) {
            it.cancelled = true
            log += "cancel"
        }
        bus.subscribe<MyCancellable>(priority = 20, receiveCancelled = true) {
            it.cancelled = false
            log += "uncancel"
        }
        bus.subscribe<MyCancellable>(priority = 10, receiveCancelled = false) {
            log += "final"
        }

        repeat(80) {
            log.clear()
            assertFalse(bus.post(MyCancellable("re-enable")))
            assertEquals(listOf("cancel", "uncancel", "final"), log)
        }
    }

    @Test
    fun `custom typed cancellationCheck and disableCancellation work`() {
        val customBus = eventBus {
            cancellationCheck<CustomCancellable> { it.stopped }
        }
        var ran = false
        customBus.subscribe<CustomCancellable>(priority = 10) { it.stopped = true }
        customBus.subscribe<CustomCancellable>(priority = 0, receiveCancelled = false) { ran = true }

        assertTrue(customBus.post(CustomCancellable()))
        assertFalse(ran)

        val disabledBus = eventBus {
            disableCancellation()
        }
        var ranWhenDisabled = false
        disabledBus.subscribe<MyCancellable>(priority = 10) { it.cancelled = true }
        disabledBus.subscribe<MyCancellable>(priority = 0, receiveCancelled = false) { ranWhenDisabled = true }

        assertFalse(disabledBus.post(MyCancellable("no-check")))
        assertTrue(ranWhenDisabled)
    }

    // --- Lambda, owner, and one-shot subscriptions ---

    @Test
    fun `lambda subscriptions support AutoCloseable, multi-key, and owner unregister`() {
        val bus = eventBus()
        val owner = Any()
        val received = mutableListOf<Int>()

        val sub = bus.subscribe<PlainEvent>(owner = owner) { received += it.value }
        assertTrue(sub.isActive)
        assertTrue(bus.isRegistered(owner))

        bus.post(PlainEvent(1))
        assertEquals(listOf(1), received)

        // Unregistering owner removes owned lambda subscriptions too
        assertTrue(bus.unregister(owner))
        assertFalse(sub.isActive)
        assertFalse(bus.isRegistered(owner))

        bus.post(PlainEvent(2))
        assertEquals(listOf(1), received)

        // AutoCloseable use block
        bus.subscribe<PlainEvent> { received += it.value }.use { handle ->
            assertTrue(handle.isActive)
            bus.post(PlainEvent(3))
        }
        bus.post(PlainEvent(4))
        assertEquals(listOf(1, 3), received)
    }

    @Test
    fun `subscribeOnce fires once, handles re-entrancy, predicates, and receiveCancelled=false`() {
        val bus = eventBus()
        val log = mutableListOf<String>()

        lateinit var reentrantSub: Subscription
        reentrantSub = bus.subscribeOnce<PlainEvent> { ev ->
            assertFalse(reentrantSub.isActive, "One-shot must already be inactive inside its own handler")
            log += "once:${ev.value}"
            // Re-entrant post must NOT invoke this one-shot a second time
            bus.post(PlainEvent(999))
        }

        bus.post(PlainEvent(1))
        bus.post(PlainEvent(2))
        assertEquals(listOf("once:1"), log)

        // Predicate one-shot ignores non-matching events and consumes on first match
        val matched = mutableListOf<Int>()
        val predSub = bus.subscribeOnce<PlainEvent>(predicate = { it.value >= 10 }) {
            matched += it.value
        }
        bus.post(PlainEvent(5))
        assertTrue(predSub.isActive)
        bus.post(PlainEvent(10))
        assertFalse(predSub.isActive)
        bus.post(PlainEvent(20))
        assertEquals(listOf(10), matched)

        // receiveCancelled = false does NOT consume one-shot on a cancelled event
        var nonCancelledCalls = 0
        val cancelAwareOnce = bus.subscribeOnce<MyCancellable>(receiveCancelled = false) {
            nonCancelledCalls++
        }
        bus.post(MyCancellable("already-cancelled", cancelled = true))
        assertTrue(cancelAwareOnce.isActive)
        assertEquals(0, nonCancelledCalls)

        bus.post(MyCancellable("fresh", cancelled = false))
        assertFalse(cancelAwareOnce.isActive)
        assertEquals(1, nonCancelledCalls)
    }

    // --- EventChannel ---

    @Test
    fun `EventChannel caches slot and supports direct posting, lazy suppliers, and subscriptions`() {
        val bus = eventBus()
        val ch1 = bus.channel<PlainEvent>()
        val ch2 = bus.channel(PlainEvent::class.java)
        assertSame(ch1, ch2)

        assertFalse(ch1.hasSubscribers)
        var built = 0
        ch1.post {
            built++
            PlainEvent(1)
        }
        assertEquals(0, built)

        var sum = 0
        val sub = ch1.subscribe { sum += it.value }
        assertTrue(ch1.hasSubscribers)
        assertEquals(1, ch1.subscribers.size)

        repeat(80) { i ->
            ch1.post {
                built++
                PlainEvent(1)
            }
        }
        assertEquals(80, built)
        assertEquals(80, sum)

        sub.unsubscribe()
        assertFalse(ch1.hasSubscribers)
    }
}
