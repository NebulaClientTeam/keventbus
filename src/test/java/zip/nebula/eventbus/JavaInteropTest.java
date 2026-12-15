package zip.nebula.eventbus;

import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class JavaInteropTest {
    static final class JavaEvent implements Cancellable, KeyedEvent<Class<?>> {
        final Object payload;
        boolean cancelled;

        JavaEvent(Object payload) {
            this.payload = payload;
        }

        @Override
        public boolean getCancelled() {
            return cancelled;
        }

        @Override
        public Class<?> getEventKey() {
            return payload.getClass();
        }
    }

    static final class PayloadA {}
    static final class PayloadB {}

    static class JavaListener {
        final List<String> log = new ArrayList<>();

        @Subscribe(priority = 10, keys = PayloadA.class)
        private void onA(JavaEvent event) {
            log.add("A");
            event.cancelled = true;
        }

        @Subscribe(priority = 0, receiveCancelled = false)
        private void onAllNonCancelled(JavaEvent event) {
            log.add("all");
        }
    }

    @Test
    void javaApiWorksCleanly() {
        EventBus bus = new EventBus();
        EventChannel<JavaEvent> channel = bus.channel(JavaEvent.class);
        JavaListener listener = new JavaListener();
        assertTrue(bus.register(listener));

        assertTrue(channel.post(new JavaEvent(new PayloadA())));
        assertFalse(channel.post(new JavaEvent(new PayloadB())));
        assertEquals(List.of("A", "all"), listener.log);

        List<String> lambdaLog = new ArrayList<>();
        try (Subscription sub = channel.subscribe(0, true, PayloadB.class, null, e -> lambdaLog.add("lambdaB"))) {
            assertTrue(sub.isActive());
            channel.post(new JavaEvent(new PayloadB()));
        }
        channel.post(new JavaEvent(new PayloadB()));
        assertEquals(List.of("lambdaB"), lambdaLog);
    }
}
