package zip.nebula.eventbus

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import java.io.IOException

class CoreEventBusTest {

    class SimpleEvent(val value: String)
    class CounterEvent(var count: Int = 0)
    class CancellableEvent(override var cancelled: Boolean = false) : Cancellable

    @Test
    fun `basic register post unregister lifecycle`() {
        val bus = eventBus()
        val received = mutableListOf<String>()

        val listener = object {
            @Subscribe
            private fun onEvent(event: SimpleEvent) {
                received += event.value
            }
        }

        assertFalse(bus.isRegistered(listener))
        assertFalse(bus.hasSubscribers<SimpleEvent>())

        assertTrue(bus.register(listener))
        assertTrue(bus.isRegistered(listener))
        assertTrue(bus.hasSubscribers<SimpleEvent>())

        bus.post(SimpleEvent("hello"))
        assertEquals(listOf("hello"), received)

        assertTrue(bus.unregister(listener))
        assertFalse(bus.isRegistered(listener))
        assertFalse(bus.hasSubscribers<SimpleEvent>())

        bus.post(SimpleEvent("ignored"))
        assertEquals(listOf("hello"), received)
        assertFalse(bus.unregister(listener))
    }

    @Test
    fun `register is idempotent by object identity`() {
        val bus = eventBus()
        var calls = 0
        val listener = object {
            @Subscribe
            private fun onEvent(event: SimpleEvent) {
                calls++
            }
        }

        assertTrue(bus.register(listener))
        assertFalse(bus.register(listener))
        assertFalse(bus.register(listener))

        bus.post(SimpleEvent("once"))
        assertEquals(1, calls)

        assertTrue(bus.unregister(listener))
        bus.post(SimpleEvent("none"))
        assertEquals(1, calls)
    }

    @Test
    fun `subscriber identity ignores equals and mutable hashCode`() {
        class CollidingListener(var tag: Int) {
            var calls = 0

            @Subscribe
            private fun onEvent(event: SimpleEvent) {
                calls++
            }

            override fun equals(other: Any?): Boolean = other is CollidingListener && tag == other.tag
            override fun hashCode(): Int = tag
        }

        val bus = eventBus()
        val a = CollidingListener(42)
        val b = CollidingListener(42)

        assertTrue(bus.register(a))
        assertTrue(bus.register(b))

        // Mutate hashCode after registration
        a.tag = 999
        bus.post(SimpleEvent("ping"))
        assertEquals(1, a.calls)
        assertEquals(1, b.calls)

        // Unregistering 'a' must remove only 'a', never 'b'
        assertTrue(bus.unregister(a))
        bus.post(SimpleEvent("ping2"))
        assertEquals(1, a.calls)
        assertEquals(2, b.calls)

        assertTrue(bus.unregister(b))
        bus.post(SimpleEvent("ping3"))
        assertEquals(2, b.calls)
    }

    @Test
    fun `multiple subscribe methods for same event and extreme priorities without overflow`() {
        val bus = eventBus()
        val order = mutableListOf<String>()

        val listener = object {
            @Subscribe(priority = Int.MIN_VALUE)
            private fun onMin(event: SimpleEvent) {
                order += "min"
            }

            @Subscribe(priority = Int.MAX_VALUE)
            private fun onMax(event: SimpleEvent) {
                order += "max"
            }

            @Subscribe(priority = 0)
            private fun onMid(event: SimpleEvent) {
                order += "mid"
            }

            @Subscribe(priority = Int.MAX_VALUE - 1)
            private fun onMaxMinusOne(event: SimpleEvent) {
                order += "max-1"
            }

            @Subscribe(priority = Int.MIN_VALUE + 1)
            private fun onMinPlusOne(event: SimpleEvent) {
                order += "min+1"
            }
        }

        bus.register(listener)
        bus.post(SimpleEvent("go"))
        assertEquals(listOf("max", "max-1", "mid", "min+1", "min"), order)

        bus.unregister(listener)
        assertFalse(bus.hasSubscribers<SimpleEvent>())
        order.clear()
        bus.post(SimpleEvent("after"))
        assertTrue(order.isEmpty())
    }

    @Test
    fun `equal priorities run in deterministic registration order`() {
        val bus = eventBus()
        val order = mutableListOf<Int>()

        for (i in 1..10) {
            bus.subscribe<SimpleEvent>(priority = 0) { order += i }
        }
        bus.post(SimpleEvent("fifo"))
        assertEquals((1..10).toList(), order)
    }

    @Test
    fun `validation checks parameter count, return type, primitive, and leaves no partial state`() {
        val bus = eventBus()

        val zeroArg = object {
            @Subscribe
            private fun bad() {}
        }
        assertThrows(IllegalArgumentException::class.java) { bus.register(zeroArg) }

        val twoArgs = object {
            @Subscribe
            private fun bad(a: SimpleEvent, b: SimpleEvent) {}
        }
        assertThrows(IllegalArgumentException::class.java) { bus.register(twoArgs) }

        val nonVoid = object {
            @Subscribe
            private fun bad(a: SimpleEvent): Int = 1
        }
        assertThrows(IllegalArgumentException::class.java) { bus.register(nonVoid) }

        val primitiveParam = object {
            @Subscribe
            private fun bad(x: Int) {}
        }
        assertThrows(IllegalArgumentException::class.java) { bus.register(primitiveParam) }

        val partiallyBad = object {
            @Subscribe
            private fun good(e: SimpleEvent) {}

            @Subscribe
            private fun bad() {}
        }
        assertThrows(IllegalArgumentException::class.java) { bus.register(partiallyBad) }
        assertFalse(bus.hasSubscribers<SimpleEvent>())
        assertFalse(bus.isRegistered(partiallyBad))
    }

    @Test
    fun `empty object registration returns false cleanly`() {
        val bus = eventBus()
        val empty = Any()
        assertFalse(bus.register(empty))
        assertFalse(bus.isRegistered(empty))
        assertFalse(bus.unregister(empty))
    }

    @Test
    fun `unregistering another subscriber during dispatch skips it in both Tier 0 and Tier 1`() {
        for (warmupPosts in listOf(0, 100)) {
            val bus = eventBus()
            var secondCalled = 0
            var thirdCalled = 0
            var triggerUnregister = false

            val sub2 = object {
                @Subscribe(priority = 0)
                private fun onEvent(e: SimpleEvent) {
                    secondCalled++
                }
            }
            val sub3 = object {
                @Subscribe(priority = -10)
                private fun onEvent(e: SimpleEvent) {
                    thirdCalled++
                }
            }
            val sub1 = object {
                @Subscribe(priority = 10)
                private fun onEvent(e: SimpleEvent) {
                    if (triggerUnregister) {
                        bus.unregister(sub2)
                    }
                }
            }

            bus.register(sub1)
            bus.register(sub2)
            bus.register(sub3)

            repeat(warmupPosts) { bus.post(SimpleEvent("warmup")) }
            assertEquals(warmupPosts, secondCalled)
            assertEquals(warmupPosts, thirdCalled)

            triggerUnregister = true
            bus.post(SimpleEvent("kill"))

            assertEquals(warmupPosts, secondCalled, "Unregistered subscriber must not run in same dispatch (warmup=$warmupPosts)")
            assertEquals(warmupPosts + 1, thirdCalled, "Remaining subscriber must still run (warmup=$warmupPosts)")
        }
    }

    @Test
    fun `registering during dispatch does not throw CME or run in same snapshot`() {
        val bus = eventBus()
        var addedCalls = 0
        val dynamic = object {
            @Subscribe
            private fun onEvent(e: SimpleEvent) {
                addedCalls++
            }
        }
        val adder = object {
            @Subscribe(priority = 10)
            private fun onEvent(e: SimpleEvent) {
                bus.register(dynamic)
            }
        }
        bus.register(adder)

        bus.post(SimpleEvent("first"))
        assertEquals(0, addedCalls)

        bus.post(SimpleEvent("second"))
        assertEquals(1, addedCalls)
    }

    @Test
    fun `exception handling works consistently across post, lazy post, Tier 0, and Tier 1`() {
        val caught = mutableListOf<String>()
        val bus = eventBus {
            exceptionHandler { event, subscriber, ex ->
                caught += "${(event as SimpleEvent).value}:${subscriber.priority}:${ex.message}"
            }
        }

        var afterErrorCalls = 0
        var shouldThrow = false

        val failing = object {
            @Subscribe(priority = 10)
            private fun onEvent(e: SimpleEvent) {
                if (shouldThrow) throw IOException("boom")
            }
        }
        val survivor = object {
            @Subscribe(priority = 0)
            private fun onEvent(e: SimpleEvent) {
                afterErrorCalls++
            }
        }

        bus.register(failing)
        bus.register(survivor)

        // Tier 0 exception
        shouldThrow = true
        bus.post(SimpleEvent("t0"))
        bus.post { SimpleEvent("t0-lazy") }
        assertEquals(2, afterErrorCalls)
        assertEquals(listOf("t0:10:boom", "t0-lazy:10:boom"), caught)

        // Warm into Tier 1 compiled dispatch
        shouldThrow = false
        repeat(80) { bus.post(SimpleEvent("warm")) }
        assertEquals(82, afterErrorCalls)

        // Tier 1 exception
        shouldThrow = true
        bus.post(SimpleEvent("t1"))
        assertEquals(83, afterErrorCalls)
        assertEquals("t1:10:boom", caught.last())
    }

    @Test
    fun `default exception handler rethrows in Tier 0 and Tier 1`() {
        val bus = eventBus()
        var shouldThrow = false
        var secondCalled = false

        bus.subscribe<SimpleEvent>(priority = 10) {
            if (shouldThrow) throw IllegalStateException("fail")
        }
        bus.subscribe<SimpleEvent>(priority = 0) {
            secondCalled = true
        }

        // Warm into Tier 1
        repeat(80) { bus.post(SimpleEvent("ok")) }
        secondCalled = false
        shouldThrow = true

        assertThrows(IllegalStateException::class.java) { bus.post(SimpleEvent("die")) }
        assertFalse(secondCalled)
    }

    @Test
    fun `lazy supplier post skips construction when no subscribers exist`() {
        val bus = eventBus()
        var constructed = 0

        assertFalse(bus.post<CancellableEvent> {
            constructed++
            CancellableEvent()
        })
        assertEquals(0, constructed)

        bus.subscribe<CancellableEvent> { it.cancelled = true }
        assertTrue(bus.post<CancellableEvent> {
            constructed++
            CancellableEvent()
        })
        assertEquals(1, constructed)
    }

    @Test
    fun `postFiltered invokes only matching subscribers and respects cancelled and exceptions`() {
        val errors = mutableListOf<String>()
        val bus = eventBus {
            exceptionHandler { _, ex -> errors += ex.message ?: "" }
        }

        val allowed = mutableListOf<String>()
        val blocked = mutableListOf<String>()

        val goodOwner = Any()
        val badOwner = Any()

        bus.subscribe<SimpleEvent>(priority = 10, owner = goodOwner) {
            allowed += it.value
            throw RuntimeException("ok-err")
        }
        bus.subscribe<SimpleEvent>(priority = 5, owner = badOwner) {
            blocked += it.value
        }

        bus.postFiltered(SimpleEvent("sim")) { it.owner === goodOwner }
        assertEquals(listOf("sim"), allowed)
        assertTrue(blocked.isEmpty())
        assertEquals(listOf("ok-err"), errors)
    }

    @Test
    fun `tiered compiled dispatch works across single, chunk boundary, and multi-chunk subscriber counts`() {
        for (count in listOf(1, 5, 32, 33, 64, 100)) {
            val bus = eventBus()
            for (i in 0 until count) {
                val listener = object {
                    @Subscribe
                    private fun onCounter(e: CounterEvent) {
                        e.count++
                    }
                }
                bus.register(listener)
            }

            // Cross compile threshold (64) and verify every post before and after
            for (postIdx in 0 until 120) {
                val ev = CounterEvent()
                bus.post(ev)
                assertEquals(count, ev.count, "Mismatch for count=$count at post=$postIdx")
            }
        }
    }

    @Test
    fun `clear removes all annotated and programmatic subscribers`() {
        val bus = eventBus()
        var calls = 0
        val obj = object {
            @Subscribe
            private fun onEvent(e: SimpleEvent) {
                calls++
            }
        }
        bus.register(obj)
        val sub = bus.subscribe<SimpleEvent> { calls++ }

        bus.post(SimpleEvent("before"))
        assertEquals(2, calls)

        bus.clear()
        assertFalse(bus.isRegistered(obj))
        assertFalse(sub.isActive)
        assertFalse(bus.hasSubscribers<SimpleEvent>())

        bus.post(SimpleEvent("after"))
        assertEquals(2, calls)
    }
}
