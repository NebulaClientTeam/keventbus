package zip.nebula.eventbus;

import java.lang.classfile.Annotation;
import java.lang.classfile.AnnotationElement;
import java.lang.classfile.AnnotationValue;
import java.lang.classfile.ClassFile;
import java.lang.classfile.attribute.RuntimeVisibleAnnotationsAttribute;
import java.lang.constant.ClassDesc;
import java.lang.constant.ConstantDescs;
import java.lang.constant.MethodTypeDesc;
import java.lang.invoke.CallSite;
import java.lang.invoke.LambdaMetafactory;
import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;
import java.lang.reflect.AccessFlag;
import java.lang.reflect.Method;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;

@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@Warmup(iterations = 4, time = 1, timeUnit = TimeUnit.SECONDS)
@Measurement(iterations = 5, time = 1, timeUnit = TimeUnit.SECONDS)
@Fork(value = 2, jvmArgs = {"-Xms512m", "-Xmx512m"})
public class EventBusBenchmark {

    public static final class BenchEvent {
        public int acc;
    }

    public static final class EmptyEvent {
    }

    public static final class PacketBenchEvent implements KeyedEvent<Class<?>> {
        public final Object packet;
        public int acc;

        public PacketBenchEvent(Object packet) {
            this.packet = packet;
        }

        @Override
        public Class<?> getEventKey() {
            return packet.getClass();
        }
    }

    /**
     * Faithful mirror of the original keventbus hot path (ConcurrentHashMap + CopyOnWriteArrayList +
     * LambdaMetafactory interface dispatch + per-register metafactory generation).
     */
    static final class LegacyEventBus {
        @FunctionalInterface
        interface SubscriberMethod {
            void invoke(Object event) throws Exception;
        }

        static final class LegacySubscriber {
            final Object obj;
            final int priority;
            final SubscriberMethod invoker;
            volatile boolean cancelled = false;

            LegacySubscriber(Object obj, int priority, SubscriberMethod invoker) {
                this.obj = obj;
                this.priority = priority;
                this.invoker = invoker;
            }

            @Override
            public boolean equals(Object other) {
                return other == this || (other != null && other.hashCode() == this.hashCode());
            }

            @Override
            public int hashCode() {
                return obj.hashCode();
            }
        }

        private static final MethodHandles.Lookup LOOKUP = MethodHandles.lookup();
        private final ConcurrentHashMap<Class<?>, CopyOnWriteArrayList<LegacySubscriber>> map = new ConcurrentHashMap<>();

        void register(Object obj) {
            for (Method m : obj.getClass().getDeclaredMethods()) {
                Subscribe sub = m.getAnnotation(Subscribe.class);
                if (sub == null) continue;
                Class<?> param = m.getParameterTypes()[0];
                try {
                    MethodType mt = MethodType.methodType(void.class, param);
                    MethodHandle target = LOOKUP.findVirtual(obj.getClass(), m.getName(), mt);
                    CallSite site = LambdaMetafactory.metafactory(
                            LOOKUP,
                            "invoke",
                            MethodType.methodType(SubscriberMethod.class, obj.getClass()),
                            mt.changeParameterType(0, Object.class),
                            target,
                            mt
                    );
                    SubscriberMethod sm = (SubscriberMethod) site.getTarget().bindTo(obj).invokeExact();
                    CopyOnWriteArrayList<LegacySubscriber> list =
                            map.computeIfAbsent(param, _ -> new CopyOnWriteArrayList<>());
                    LegacySubscriber entry = new LegacySubscriber(obj, sub.priority(), sm);
                    if (list.isEmpty()) {
                        list.add(entry);
                    } else {
                        int idx = java.util.Collections.binarySearch(
                                list, entry, Comparator.comparingInt((LegacySubscriber s) -> s.priority).reversed()
                        );
                        if (idx < 0) idx = -(idx + 1);
                        list.add(idx, entry);
                    }
                } catch (Throwable t) {
                    throw new RuntimeException(t);
                }
            }
        }

        void unregister(Object obj) {
            for (Method m : obj.getClass().getDeclaredMethods()) {
                if (m.getAnnotation(Subscribe.class) == null) continue;
                CopyOnWriteArrayList<LegacySubscriber> list = map.get(m.getParameterTypes()[0]);
                if (list == null) continue;
                int idx = list.indexOf(new LegacySubscriber(obj, -1, null));
                if (idx >= 0) {
                    list.get(idx).cancelled = true;
                    list.remove(idx);
                }
            }
        }

        void post(Object event) {
            CopyOnWriteArrayList<LegacySubscriber> list = map.get(event.getClass());
            if (list == null || list.isEmpty()) return;
            for (LegacySubscriber s : list) {
                if (s.cancelled) continue;
                try {
                    s.invoker.invoke(event);
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
            }
        }
    }

    private static final MethodHandles.Lookup BENCH_LOOKUP = MethodHandles.lookup();

    private static Object[] createDistinctListeners(int count, String prefix) {
        ClassDesc eventDesc = ClassDesc.ofDescriptor(BenchEvent.class.descriptorString());
        ClassDesc subDesc = ClassDesc.of("zip.nebula.eventbus.Subscribe");
        Object[] out = new Object[count];
        for (int i = 0; i < count; i++) {
            String name = "zip.nebula.eventbus." + prefix + i;
            ClassDesc clsDesc = ClassDesc.of(name);
            byte[] bytes = ClassFile.of().build(clsDesc, cb -> {
                cb.withVersion(ClassFile.JAVA_25_VERSION, 0);
                cb.withFlags(AccessFlag.PUBLIC, AccessFlag.FINAL);
                cb.withMethodBody(ConstantDescs.INIT_NAME, MethodTypeDesc.of(ConstantDescs.CD_void), ClassFile.ACC_PUBLIC, code ->
                        code.aload(0)
                                .invokespecial(ConstantDescs.CD_Object, ConstantDescs.INIT_NAME, MethodTypeDesc.of(ConstantDescs.CD_void))
                                .return_()
                );
                cb.withMethod("onEvent", MethodTypeDesc.of(ConstantDescs.CD_void, eventDesc), ClassFile.ACC_PUBLIC | ClassFile.ACC_FINAL, mb -> {
                    mb.with(RuntimeVisibleAnnotationsAttribute.of(Annotation.of(subDesc)));
                    mb.withCode(code -> code
                            .aload(1)
                            .dup()
                            .getfield(eventDesc, "acc", ConstantDescs.CD_int)
                            .iconst_1()
                            .iadd()
                            .putfield(eventDesc, "acc", ConstantDescs.CD_int)
                            .return_()
                    );
                });
            });
            try {
                Class<?> c = BENCH_LOOKUP.defineClass(bytes);
                out[i] = c.getDeclaredConstructor().newInstance();
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        }
        return out;
    }

    private static Class<?>[] createDistinctPackets(int count) {
        Class<?>[] out = new Class<?>[count];
        for (int i = 0; i < count; i++) {
            String name = "zip.nebula.eventbus.BenchFakePacket" + i;
            ClassDesc clsDesc = ClassDesc.of(name);
            byte[] bytes = ClassFile.of().build(clsDesc, cb -> {
                cb.withVersion(ClassFile.JAVA_25_VERSION, 0);
                cb.withFlags(AccessFlag.PUBLIC, AccessFlag.FINAL);
                cb.withMethodBody(ConstantDescs.INIT_NAME, MethodTypeDesc.of(ConstantDescs.CD_void), ClassFile.ACC_PUBLIC, code ->
                        code.aload(0)
                                .invokespecial(ConstantDescs.CD_Object, ConstantDescs.INIT_NAME, MethodTypeDesc.of(ConstantDescs.CD_void))
                                .return_()
                );
            });
            try {
                out[i] = BENCH_LOOKUP.defineClass(bytes);
            } catch (IllegalAccessException e) {
                throw new RuntimeException(e);
            }
        }
        return out;
    }

    private static Object[] createKeyedPacketListeners(
            Class<?>[] packetClasses,
            boolean useKeyAnnotation
    ) {
        ClassDesc eventDesc = ClassDesc.ofDescriptor(PacketBenchEvent.class.descriptorString());
        ClassDesc subDesc = ClassDesc.of("zip.nebula.eventbus.Subscribe");
        Object[] out = new Object[packetClasses.length];
        for (int i = 0; i < packetClasses.length; i++) {
            Class<?> pkt = packetClasses[i];
            ClassDesc pktDesc = ClassDesc.ofDescriptor(pkt.descriptorString());
            String name = "zip.nebula.eventbus.BenchPktListener" + (useKeyAnnotation ? "Keyed" : "Manual") + i;
            ClassDesc clsDesc = ClassDesc.of(name);
            byte[] bytes = ClassFile.of().build(clsDesc, cb -> {
                cb.withVersion(ClassFile.JAVA_25_VERSION, 0);
                cb.withFlags(AccessFlag.PUBLIC, AccessFlag.FINAL);
                cb.withMethodBody(ConstantDescs.INIT_NAME, MethodTypeDesc.of(ConstantDescs.CD_void), ClassFile.ACC_PUBLIC, code ->
                        code.aload(0)
                                .invokespecial(ConstantDescs.CD_Object, ConstantDescs.INIT_NAME, MethodTypeDesc.of(ConstantDescs.CD_void))
                                .return_()
                );
                cb.withMethod("onPacket", MethodTypeDesc.of(ConstantDescs.CD_void, eventDesc), ClassFile.ACC_PUBLIC | ClassFile.ACC_FINAL, mb -> {
                    Annotation anno = useKeyAnnotation
                            ? Annotation.of(subDesc, AnnotationElement.of("keys", AnnotationValue.ofArray(List.of(AnnotationValue.ofClass(pktDesc)))))
                            : Annotation.of(subDesc);
                    mb.with(RuntimeVisibleAnnotationsAttribute.of(anno));
                    mb.withCode(code -> {
                        if (useKeyAnnotation) {
                            code.aload(1)
                                    .dup()
                                    .getfield(eventDesc, "acc", ConstantDescs.CD_int)
                                    .iconst_1()
                                    .iadd()
                                    .putfield(eventDesc, "acc", ConstantDescs.CD_int)
                                    .return_();
                        } else {
                            var done = code.newLabel();
                            code.aload(1)
                                    .getfield(eventDesc, "packet", ConstantDescs.CD_Object)
                                    .instanceOf(pktDesc)
                                    .ifeq(done)
                                    .aload(1)
                                    .dup()
                                    .getfield(eventDesc, "acc", ConstantDescs.CD_int)
                                    .iconst_1()
                                    .iadd()
                                    .putfield(eventDesc, "acc", ConstantDescs.CD_int)
                                    .labelBinding(done)
                                    .return_();
                        }
                    });
                });
            });
            try {
                out[i] = BENCH_LOOKUP.defineClass(bytes).getDeclaredConstructor().newInstance();
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        }
        return out;
    }

    @State(Scope.Benchmark)
    public static class DispatchState {
        @Param({"1", "10", "50"})
        public int subscribers;

        LegacyEventBus legacyBus;
        EventBus tier0Bus;
        EventBus tier1Bus;
        EventChannel<BenchEvent> tier1Channel;
        BenchEvent event;

        @Setup(Level.Trial)
        public void setup() {
            Object[] listeners = createDistinctListeners(subscribers, "BenchSub" + subscribers + "_");

            legacyBus = new LegacyEventBus();
            tier0Bus = new EventBus(ExceptionHandler.RETHROW, CancellationCheck.DEFAULT, Cancellable.class, false);
            tier1Bus = new EventBus(ExceptionHandler.RETHROW, CancellationCheck.DEFAULT, Cancellable.class, true);
            tier1Channel = tier1Bus.channel(BenchEvent.class);

            for (Object l : listeners) {
                legacyBus.register(l);
                tier0Bus.register(l);
                tier1Bus.register(l);
            }

            event = new BenchEvent();

            // Prime Tier 1 compilation before measurement
            for (int i = 0; i < 100; i++) {
                tier1Bus.post(event);
            }
        }
    }

    @State(Scope.Benchmark)
    public static class EmptyState {
        LegacyEventBus legacyBus;
        EventBus newBus;
        EventChannel<EmptyEvent> emptyChannel;
        EmptyEvent emptyEvent;

        @Setup(Level.Trial)
        public void setup() {
            legacyBus = new LegacyEventBus();
            newBus = new EventBus();
            // Register another event type so legacy ConcurrentHashMap is realistically non-empty
            Object other = new LifecycleState.SampleListener();
            legacyBus.register(other);
            newBus.register(other);
            emptyChannel = newBus.channel(EmptyEvent.class);
            emptyEvent = new EmptyEvent();
        }
    }

    @State(Scope.Benchmark)
    public static class PacketState {
        LegacyEventBus legacyManualBus;
        EventBus newKeyedBus;
        EventChannel<PacketBenchEvent> newKeyedChannel;
        PacketBenchEvent[] events;
        int idx;

        @Setup(Level.Trial)
        public void setup() throws Exception {
            Class<?>[] packets = createDistinctPackets(50);
            Object[] manualListeners = createKeyedPacketListeners(packets, false);
            Object[] keyedListeners = createKeyedPacketListeners(packets, true);

            legacyManualBus = new LegacyEventBus();
            newKeyedBus = new EventBus();
            newKeyedChannel = newKeyedBus.channel(PacketBenchEvent.class);

            for (Object l : manualListeners) {
                legacyManualBus.register(l);
            }
            for (Object l : keyedListeners) {
                newKeyedBus.register(l);
            }

            events = new PacketBenchEvent[packets.length];
            for (int i = 0; i < packets.length; i++) {
                events[i] = new PacketBenchEvent(packets[i].getDeclaredConstructor().newInstance());
            }

            // Prime Tier 1 compilation for all 50 keyed buckets
            for (int round = 0; round < 100; round++) {
                for (PacketBenchEvent ev : events) {
                    newKeyedBus.post(ev);
                }
            }
        }
    }

    @State(Scope.Benchmark)
    public static class LifecycleState {
        LegacyEventBus legacyBus;
        EventBus newBus;
        Object listener;

        public static final class SampleListener {
            @Subscribe
            public final void onEvent(BenchEvent e) {
                e.acc++;
            }
        }

        @Setup(Level.Trial)
        public void setup() {
            legacyBus = new LegacyEventBus();
            newBus = new EventBus();
            listener = new SampleListener();
            // Warm class metadata cache once (steady-state macro pause/unpause)
            newBus.register(listener);
            newBus.unregister(listener);
        }
    }

    @Benchmark
    public int legacy_post(DispatchState s) {
        s.event.acc = 0;
        s.legacyBus.post(s.event);
        return s.event.acc;
    }

    @Benchmark
    public int new_tier0_post(DispatchState s) {
        s.event.acc = 0;
        s.tier0Bus.post(s.event);
        return s.event.acc;
    }

    @Benchmark
    public int new_tier1_post(DispatchState s) {
        s.event.acc = 0;
        s.tier1Bus.post(s.event);
        return s.event.acc;
    }

    @Benchmark
    public int new_tier1_channelPost(DispatchState s) {
        s.event.acc = 0;
        s.tier1Channel.post(s.event);
        return s.event.acc;
    }

    @Benchmark
    public void legacy_postEmpty(EmptyState s) {
        s.legacyBus.post(s.emptyEvent);
    }

    @Benchmark
    public boolean new_postEmpty(EmptyState s) {
        return s.newBus.post(s.emptyEvent);
    }

    @Benchmark
    public boolean new_channelPostEmpty(EmptyState s) {
        return s.emptyChannel.post(s.emptyEvent);
    }

    @Benchmark
    public int packet50_legacyManualCheck(PacketState s) {
        PacketBenchEvent ev = s.events[s.idx++ % s.events.length];
        ev.acc = 0;
        s.legacyManualBus.post(ev);
        return ev.acc;
    }

    @Benchmark
    public int packet50_newKeyedBus(PacketState s) {
        PacketBenchEvent ev = s.events[s.idx++ % s.events.length];
        ev.acc = 0;
        s.newKeyedBus.post(ev);
        return ev.acc;
    }

    @Benchmark
    public int packet50_newKeyedChannel(PacketState s) {
        PacketBenchEvent ev = s.events[s.idx++ % s.events.length];
        ev.acc = 0;
        s.newKeyedChannel.post(ev);
        return ev.acc;
    }

    @Benchmark
    public void lifecycle_legacy_regUnreg(LifecycleState s) {
        s.legacyBus.register(s.listener);
        s.legacyBus.unregister(s.listener);
    }

    @Benchmark
    public void lifecycle_new_regUnreg(LifecycleState s) {
        s.newBus.register(s.listener);
        s.newBus.unregister(s.listener);
    }
}
