package zip.nebula.eventbus;

import java.lang.classfile.ClassFile;
import java.lang.constant.ClassDesc;
import java.lang.constant.ConstantDescs;
import java.lang.constant.MethodTypeDesc;
import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;
import java.lang.reflect.AccessFlag;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Generates hidden {@link Subscriber} subclasses using the Java 25 Class-File API (JEP 484)
 * and {@link MethodHandles.Lookup#defineHiddenClass} without any {@code sun.misc.Unsafe} usage.
 */
final class ClassFileInvokerGenerator {
    private static final MethodHandles.Lookup LOOKUP = MethodHandles.lookup();
    private static final AtomicLong CLASS_COUNTER = new AtomicLong(0);

    private static final ClassDesc SUBSCRIBER_DESC = ClassDesc.of("zip.nebula.eventbus.Subscriber");
    private static final MethodTypeDesc SUBSCRIBER_INIT_DESC = MethodTypeDesc.of(
            ConstantDescs.CD_void,
            ConstantDescs.CD_Object,
            ConstantDescs.CD_Class,
            ConstantDescs.CD_Object,
            ConstantDescs.CD_int,
            ConstantDescs.CD_long,
            ConstantDescs.CD_boolean,
            ConstantDescs.CD_boolean,
            ConstantDescs.CD_boolean
    );
    private static final MethodTypeDesc GENERATED_INIT_DESC = MethodTypeDesc.of(
            ConstantDescs.CD_void,
            ConstantDescs.CD_Object,
            ConstantDescs.CD_Class,
            ConstantDescs.CD_Object,
            ConstantDescs.CD_int,
            ConstantDescs.CD_long,
            ConstantDescs.CD_boolean
    );
    private static final MethodTypeDesc INVOKE_DESC = MethodTypeDesc.of(
            ConstantDescs.CD_void,
            ConstantDescs.CD_Object
    );
    private static final MethodType GENERATED_CTOR_TYPE = MethodType.methodType(
            void.class,
            Object.class,
            Class.class,
            Object.class,
            int.class,
            long.class,
            boolean.class
    );
    private static final MethodType FACTORY_TYPE = MethodType.methodType(
            Subscriber.class,
            Object.class,
            Class.class,
            Object.class,
            int.class,
            long.class,
            boolean.class
    );

    @FunctionalInterface
    interface SubscriberFactory {
        Subscriber create(
                Object owner,
                Class<?> eventClass,
                Object key,
                int priority,
                long sequence,
                boolean receiveCancelled
        );
    }

    static SubscriberFactory createFactory(Class<?> declaringClass, Method method, Class<?> eventClass) {
        if (!declaringClass.isHidden() && !eventClass.isHidden()) {
            SubscriberFactory generated = tryGenerateClassFileFactory(declaringClass, method, eventClass);
            if (generated != null) {
                return generated;
            }
        }
        return createMethodHandleFactory(declaringClass, method);
    }

    private static SubscriberFactory tryGenerateClassFileFactory(
            Class<?> declaringClass,
            Method method,
            Class<?> eventClass
    ) {
        boolean isStatic = Modifier.isStatic(method.getModifiers());
        MethodHandles.Lookup defineLookup = null;
        boolean nestmate = false;

        try {
            defineLookup = MethodHandles.privateLookupIn(declaringClass, LOOKUP);
            nestmate = true;
        } catch (IllegalAccessException e) {
            boolean allPublic = Modifier.isPublic(declaringClass.getModifiers())
                    && Modifier.isPublic(method.getModifiers())
                    && Modifier.isPublic(eventClass.getModifiers());
            if (!allPublic) {
                return null;
            }
            defineLookup = LOOKUP;
        }

        String pkg = nestmate ? declaringClass.getPackageName() : LOOKUP.lookupClass().getPackageName();
        String internalName = (pkg.isEmpty() ? "" : pkg.replace('.', '/') + "/")
                + "KEventBusInvoker$" + CLASS_COUNTER.getAndIncrement();
        ClassDesc generatedDesc = ClassDesc.ofInternalName(internalName);
        ClassDesc targetDesc = ClassDesc.ofDescriptor(declaringClass.descriptorString());
        ClassDesc eventDesc = ClassDesc.ofDescriptor(eventClass.descriptorString());
        MethodTypeDesc targetMethodDesc = MethodTypeDesc.of(ConstantDescs.CD_void, eventDesc);
        boolean isInterface = declaringClass.isInterface();

        byte[] bytes = ClassFile.of().build(generatedDesc, cb -> {
            cb.withVersion(ClassFile.JAVA_25_VERSION, 0);
            cb.withFlags(AccessFlag.PUBLIC, AccessFlag.FINAL);
            cb.withSuperclass(SUBSCRIBER_DESC);

            if (!isStatic) {
                cb.withField("target", targetDesc, ClassFile.ACC_PRIVATE | ClassFile.ACC_FINAL);
            }

            cb.withMethodBody(ConstantDescs.INIT_NAME, GENERATED_INIT_DESC, ClassFile.ACC_PUBLIC, code -> {
                code.aload(0)
                        .aload(1)
                        .aload(2)
                        .aload(3)
                        .iload(4)
                        .lload(5)
                        .iload(7)
                        .iconst_0()
                        .iconst_0()
                        .invokespecial(SUBSCRIBER_DESC, ConstantDescs.INIT_NAME, SUBSCRIBER_INIT_DESC);
                if (!isStatic) {
                    code.aload(0)
                            .aload(1)
                            .checkcast(targetDesc)
                            .putfield(generatedDesc, "target", targetDesc);
                }
                code.return_();
            });

            cb.withMethodBody("invoke", INVOKE_DESC, ClassFile.ACC_PUBLIC | ClassFile.ACC_FINAL, code -> {
                if (isStatic) {
                    code.aload(1);
                    if (eventClass != Object.class) {
                        code.checkcast(eventDesc);
                    }
                    code.invokestatic(targetDesc, method.getName(), targetMethodDesc, isInterface);
                } else {
                    code.aload(0)
                            .getfield(generatedDesc, "target", targetDesc)
                            .aload(1);
                    if (eventClass != Object.class) {
                        code.checkcast(eventDesc);
                    }
                    if (isInterface) {
                        code.invokeinterface(targetDesc, method.getName(), targetMethodDesc);
                    } else {
                        code.invokevirtual(targetDesc, method.getName(), targetMethodDesc);
                    }
                }
                code.return_();
            });
        });

        try {
            MethodHandles.Lookup hiddenLookup = nestmate
                    ? defineLookup.defineHiddenClass(bytes, false, MethodHandles.Lookup.ClassOption.NESTMATE)
                    : defineLookup.defineHiddenClass(bytes, false);
            MethodHandle ctor = hiddenLookup.findConstructor(hiddenLookup.lookupClass(), GENERATED_CTOR_TYPE)
                    .asType(FACTORY_TYPE);
            return (owner, evClass, key, priority, sequence, receiveCancelled) -> {
                try {
                    return (Subscriber) ctor.invokeExact(owner, evClass, key, priority, sequence, receiveCancelled);
                } catch (RuntimeException | Error e) {
                    throw e;
                } catch (Throwable t) {
                    throw new RuntimeException("Failed to instantiate generated subscriber", t);
                }
            };
        } catch (Throwable t) {
            return null;
        }
    }

    private static SubscriberFactory createMethodHandleFactory(Class<?> declaringClass, Method method) {
        boolean isStatic = Modifier.isStatic(method.getModifiers());
        try {
            MethodHandle raw;
            try {
                MethodHandles.Lookup privateLookup = MethodHandles.privateLookupIn(declaringClass, LOOKUP);
                raw = privateLookup.unreflect(method);
            } catch (IllegalAccessException e) {
                method.setAccessible(true);
                raw = LOOKUP.unreflect(method);
            }
            MethodHandle adapted = isStatic
                    ? raw.asType(MethodType.methodType(void.class, Object.class))
                    : raw.asType(MethodType.methodType(void.class, Object.class, Object.class));
            return (owner, evClass, key, priority, sequence, receiveCancelled) ->
                    new MethodHandleSubscriber(
                            owner, evClass, key, priority, sequence, receiveCancelled, adapted, isStatic
                    );
        } catch (IllegalAccessException e) {
            throw new IllegalStateException(
                    "Cannot access @Subscribe method " + declaringClass.getName() + "#" + method.getName()
                            + ". If it lives in a named module, open its package to zip.nebula.eventbus.",
                    e
            );
        }
    }

    private ClassFileInvokerGenerator() {
    }
}
