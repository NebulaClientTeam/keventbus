package zip.nebula.eventbus;

import java.lang.classfile.ClassFile;
import java.lang.classfile.CodeBuilder;
import java.lang.classfile.Label;
import java.lang.constant.ClassDesc;
import java.lang.constant.ConstantDescs;
import java.lang.constant.DirectMethodHandleDesc;
import java.lang.constant.DynamicConstantDesc;
import java.lang.constant.MethodTypeDesc;
import java.lang.invoke.MethodHandles;
import java.lang.reflect.AccessFlag;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Generates Tier 1 monomorphic fused dispatchers using Java 25 {@link ClassFile},
 * {@link MethodHandles.Lookup#defineHiddenClassWithClassData}, and {@code CONSTANT_Dynamic}.
 *
 * Each subscriber reference is loaded through {@code MethodHandles.classDataAt}, giving HotSpot C2
 * its exact concrete runtime class as a compile-time constant so every call site can devirtualize
 * and inline even across dozens of distinct hidden subscriber subclasses and classloaders.
 */
final class CompiledDispatcherGenerator {
    static final int MAX_COMPILED_SUBSCRIBERS = 512;
    private static final int CHUNK_SIZE = 32;

    private static final MethodHandles.Lookup LOOKUP = MethodHandles.lookup();
    private static final AtomicLong CLASS_COUNTER = new AtomicLong(0);

    private static final ClassDesc COMPILED_DISPATCHER_DESC = ClassDesc.of("zip.nebula.eventbus.CompiledDispatcher");
    private static final ClassDesc SUBSCRIBER_DESC = ClassDesc.of("zip.nebula.eventbus.Subscriber");
    private static final ClassDesc EXCEPTION_HANDLER_DESC = ClassDesc.of("zip.nebula.eventbus.ExceptionHandler");
    private static final ClassDesc CANCELLATION_CHECK_DESC = ClassDesc.of("zip.nebula.eventbus.CancellationCheck");
    private static final ClassDesc CD_EXCEPTION = ClassDesc.of("java.lang.Exception");
    private static final ClassDesc CD_METHOD_HANDLES = ClassDesc.of("java.lang.invoke.MethodHandles");

    private static final MethodTypeDesc VOID_NO_ARGS = MethodTypeDesc.of(ConstantDescs.CD_void);
    private static final MethodTypeDesc VOID_OBJECT = MethodTypeDesc.of(ConstantDescs.CD_void, ConstantDescs.CD_Object);
    private static final MethodTypeDesc IS_CANCELLED_DESC = MethodTypeDesc.of(
            ConstantDescs.CD_boolean,
            ConstantDescs.CD_Object
    );
    private static final MethodTypeDesc HANDLE_EXCEPTION_DESC = MethodTypeDesc.of(
            ConstantDescs.CD_void,
            ConstantDescs.CD_Object,
            SUBSCRIBER_DESC,
            CD_EXCEPTION
    );

    private static final DirectMethodHandleDesc BSM_CLASS_DATA_AT = ConstantDescs.ofConstantBootstrap(
            CD_METHOD_HANDLES,
            "classDataAt",
            ConstantDescs.CD_Object,
            ConstantDescs.CD_int
    );

    static CompiledDispatcher compile(
            Subscriber[] subscribers,
            ExceptionHandler exceptionHandler,
            CancellationCheck cancellationCheck,
            boolean canBeCancelled
    ) {
        int n = subscribers.length;
        if (n == 0 || n > MAX_COMPILED_SUBSCRIBERS) {
            return null;
        }

        Object[] classDataArray = new Object[n + 2];
        System.arraycopy(subscribers, 0, classDataArray, 0, n);
        classDataArray[n] = exceptionHandler;
        classDataArray[n + 1] = cancellationCheck;
        List<Object> classData = Arrays.asList(classDataArray);

        boolean rethrowOnly = (exceptionHandler == ExceptionHandler.RETHROW);
        DynamicConstantDesc<?> exHandlerCondy = DynamicConstantDesc.ofNamed(
                BSM_CLASS_DATA_AT, "_", EXCEPTION_HANDLER_DESC, n
        );
        DynamicConstantDesc<?> cancelCondy = DynamicConstantDesc.ofNamed(
                BSM_CLASS_DATA_AT, "_", CANCELLATION_CHECK_DESC, n + 1
        );

        String internalName = "zip/nebula/eventbus/KEventBusDispatcher$" + CLASS_COUNTER.getAndIncrement();
        ClassDesc generatedDesc = ClassDesc.ofInternalName(internalName);

        byte[] bytes = ClassFile.of().build(generatedDesc, cb -> {
            cb.withVersion(ClassFile.JAVA_25_VERSION, 0);
            cb.withFlags(AccessFlag.PUBLIC, AccessFlag.FINAL);
            cb.withSuperclass(COMPILED_DISPATCHER_DESC);

            cb.withMethodBody(ConstantDescs.INIT_NAME, VOID_NO_ARGS, ClassFile.ACC_PUBLIC, code -> {
                code.aload(0)
                        .invokespecial(COMPILED_DISPATCHER_DESC, ConstantDescs.INIT_NAME, VOID_NO_ARGS)
                        .return_();
            });

            if (n <= CHUNK_SIZE) {
                cb.withMethodBody("dispatch", VOID_OBJECT, ClassFile.ACC_PUBLIC | ClassFile.ACC_FINAL, code -> {
                    emitRange(
                            code, subscribers, 0, n, 1, 2,
                            canBeCancelled, cancellationCheck != null, rethrowOnly,
                            exHandlerCondy, cancelCondy
                    );
                    code.return_();
                });
            } else {
                int chunks = (n + CHUNK_SIZE - 1) / CHUNK_SIZE;
                for (int c = 0; c < chunks; c++) {
                    int start = c * CHUNK_SIZE;
                    int end = Math.min(start + CHUNK_SIZE, n);
                    String chunkName = "c" + c;
                    cb.withMethodBody(chunkName, VOID_OBJECT, ClassFile.ACC_PRIVATE | ClassFile.ACC_STATIC, code -> {
                        emitRange(
                                code, subscribers, start, end, 0, 1,
                                canBeCancelled, cancellationCheck != null, rethrowOnly,
                                exHandlerCondy, cancelCondy
                        );
                        code.return_();
                    });
                }
                cb.withMethodBody("dispatch", VOID_OBJECT, ClassFile.ACC_PUBLIC | ClassFile.ACC_FINAL, code -> {
                    for (int c = 0; c < chunks; c++) {
                        code.aload(1)
                                .invokestatic(generatedDesc, "c" + c, VOID_OBJECT);
                    }
                    code.return_();
                });
            }
        });

        try {
            MethodHandles.Lookup hiddenLookup = LOOKUP.defineHiddenClassWithClassData(bytes, classData, false);
            return (CompiledDispatcher) hiddenLookup.lookupClass().getDeclaredConstructor().newInstance();
        } catch (Throwable t) {
            return null;
        }
    }

    private static void emitRange(
            CodeBuilder code,
            Subscriber[] subscribers,
            int start,
            int end,
            int eventSlot,
            int exSlot,
            boolean canBeCancelled,
            boolean hasCancelCheck,
            boolean rethrowOnly,
            DynamicConstantDesc<?> exHandlerCondy,
            DynamicConstantDesc<?> cancelCondy
    ) {
        for (int i = start; i < end; i++) {
            Subscriber sub = subscribers[i];
            DynamicConstantDesc<?> subCondy = DynamicConstantDesc.ofNamed(
                    BSM_CLASS_DATA_AT, "_", SUBSCRIBER_DESC, i
            );
            boolean checkCancel = canBeCancelled && hasCancelCheck && !sub.receiveCancelled;

            Label skipPop = code.newLabel();
            Label next = code.newLabel();

            code.ldc(subCondy)
                    .dup()
                    .getfield(SUBSCRIBER_DESC, "state", ConstantDescs.CD_int)
                    .ifne(skipPop);

            if (checkCancel) {
                code.ldc(cancelCondy)
                        .aload(eventSlot)
                        .invokeinterface(CANCELLATION_CHECK_DESC, "isCancelled", IS_CANCELLED_DESC)
                        .ifne(skipPop);
            }

            if (rethrowOnly) {
                code.aload(eventSlot)
                        .invokevirtual(SUBSCRIBER_DESC, "invoke", VOID_OBJECT)
                        .goto_(next);
            } else {
                Label tryStart = code.newLabel();
                Label tryEnd = code.newLabel();
                Label catchHandler = code.newLabel();

                code.labelBinding(tryStart)
                        .aload(eventSlot)
                        .invokevirtual(SUBSCRIBER_DESC, "invoke", VOID_OBJECT)
                        .labelBinding(tryEnd)
                        .goto_(next)
                        .labelBinding(catchHandler)
                        .astore(exSlot)
                        .ldc(exHandlerCondy)
                        .aload(eventSlot)
                        .ldc(subCondy)
                        .aload(exSlot)
                        .invokeinterface(EXCEPTION_HANDLER_DESC, "handle", HANDLE_EXCEPTION_DESC)
                        .goto_(next);
                code.exceptionCatch(tryStart, tryEnd, catchHandler, CD_EXCEPTION);
            }

            code.labelBinding(skipPop)
                    .pop()
                    .labelBinding(next);
        }
    }

    private CompiledDispatcherGenerator() {
    }
}
