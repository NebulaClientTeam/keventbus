import me.kbrewster.eventbus.EventBus
import me.kbrewster.eventbus.Subscribe
import me.kbrewster.eventbus.eventbus
import me.kbrewster.eventbus.invokers.LMFInvoker
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test

class TickEvent

/**
 * Tests that when a subscriber unregisters another subscriber during event dispatch,
 * the unregistered subscriber should NOT receive the event.
 */
class UnregisterDuringDispatchTest {

    @Test
    fun `unregistered subscriber should not be called during same dispatch`() {
        val eventBus = eventbus {
            invoker { LMFInvoker() }
            threadSaftey { true }
        }

        var class2Called = false

        val class2 = object : Any() {
            @Subscribe
            private fun onTick(event: TickEvent) {
                class2Called = true
            }
        }

        // Class1 has higher priority so it executes first and unregisters class2
        val class1 = object : Any() {
            @Subscribe(priority = 10)
            private fun onTick(event: TickEvent) {
                eventBus.unregister(class2)
            }
        }

        eventBus.register(class1)
        eventBus.register(class2)

        eventBus.post(TickEvent())

        assertFalse(class2Called, "Class2 should NOT have been called after being unregistered by Class1")
    }

    @Test
    fun `unregistered subscriber should not be called - non thread safe`() {
        val eventBus = eventbus {
            invoker { LMFInvoker() }
            threadSaftey { false }
        }

        var class2Called = false

        val class2 = object : Any() {
            @Subscribe
            private fun onTick(event: TickEvent) {
                class2Called = true
            }
        }

        val class1 = object : Any() {
            @Subscribe(priority = 10)
            private fun onTick(event: TickEvent) {
                eventBus.unregister(class2)
            }
        }

        eventBus.register(class1)
        eventBus.register(class2)

        eventBus.post(TickEvent())

        assertFalse(class2Called, "Class2 should NOT have been called after being unregistered by Class1")
    }

    @Test
    fun `normal unregister still works`() {
        val eventBus = eventbus {
            invoker { LMFInvoker() }
            threadSaftey { true }
        }

        var callCount = 0

        val subscriber = object : Any() {
            @Subscribe
            private fun onTick(event: TickEvent) {
                callCount++
            }
        }

        eventBus.register(subscriber)
        eventBus.post(TickEvent())
        assertEquals(1, callCount)

        eventBus.unregister(subscriber)
        eventBus.post(TickEvent())
        assertEquals(1, callCount, "Subscriber should not be called after unregister")
    }
}
