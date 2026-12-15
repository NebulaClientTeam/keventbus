package zip.nebula.eventbus

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicReference

class ConcurrencyStressTest {

    class StressEvent(val id: Int)
    class KeyedStressEvent(override val eventKey: Int) : KeyedEvent<Int>

    @Test
    fun `concurrent register, unregister, subscribe, and post never throws or corrupts state`() {
        val bus = eventBus()
        val channel = bus.channel<StressEvent>()
        val failure = AtomicReference<Throwable?>()
        val stop = AtomicBoolean(false)
        val totalDispatches = AtomicInteger(0)

        val pool = Executors.newFixedThreadPool(8)
        val ready = CountDownLatch(8)
        val start = CountDownLatch(1)
        val done = CountDownLatch(8)

        // 4 poster threads hammering bus.post and channel.post
        for (t in 0 until 4) {
            pool.submit {
                ready.countDown()
                try {
                    start.await()
                    var i = 0
                    while (!stop.get() && failure.get() == null) {
                        val ev = StressEvent(i++)
                        if ((i and 1) == 0) bus.post(ev) else channel.post(ev)
                        bus.post(KeyedStressEvent(i and 7))
                    }
                } catch (e: Throwable) {
                    failure.compareAndSet(null, e)
                } finally {
                    done.countDown()
                }
            }
        }

        // 4 mutator threads rapidly registering/unregistering annotated and lambda listeners
        for (t in 0 until 4) {
            pool.submit {
                ready.countDown()
                try {
                    start.await()
                    var iter = 0
                    while (!stop.get() && failure.get() == null) {
                        val listener = object {
                            @Subscribe
                            private fun onStress(e: StressEvent) {
                                totalDispatches.incrementAndGet()
                            }
                        }
                        bus.register(listener)
                        val sub = bus.subscribe<KeyedStressEvent>(key = iter and 7) {
                            totalDispatches.incrementAndGet()
                        }
                        if ((iter and 3) == 0) {
                            bus.post(StressEvent(iter))
                        }
                        bus.unregister(listener)
                        sub.unsubscribe()
                        iter++
                    }
                } catch (e: Throwable) {
                    failure.compareAndSet(null, e)
                } finally {
                    done.countDown()
                }
            }
        }

        assertTrue(ready.await(5, TimeUnit.SECONDS))
        start.countDown()
        Thread.sleep(600)
        stop.set(true)
        assertTrue(done.await(10, TimeUnit.SECONDS))
        pool.shutdownNow()

        failure.get()?.let { throw AssertionError("Concurrency failure", it) }
        assertTrue(totalDispatches.get() > 0)
        assertFalse(bus.hasSubscribers<StressEvent>())
        assertFalse(bus.hasSubscribers<KeyedStressEvent>())
    }

    @Test
    fun `subscribeOnce fires at most once even under heavy multi-threaded contention`() {
        val bus = eventBus()
        val pool = Executors.newFixedThreadPool(8)

        try {
            val totalRounds = 500
            val counts = Array(totalRounds) { AtomicInteger(0) }

            for (round in 0 until totalRounds) {
                val counter = counts[round]
                bus.subscribeOnce<StressEvent> { counter.incrementAndGet() }

                val ready = CountDownLatch(8)
                val go = CountDownLatch(1)
                val done = CountDownLatch(8)

                for (t in 0 until 8) {
                    pool.submit {
                        ready.countDown()
                        try {
                            go.await()
                            bus.post(StressEvent(round))
                        } finally {
                            done.countDown()
                        }
                    }
                }

                assertTrue(ready.await(5, TimeUnit.SECONDS))
                go.countDown()
                assertTrue(done.await(5, TimeUnit.SECONDS))
                assertEquals(1, counter.get(), "One-shot fired ${counter.get()} times in round $round")
            }

            assertFalse(bus.hasSubscribers<StressEvent>())
        } finally {
            pool.shutdownNow()
        }
    }
}
