package zip.nebula.eventbus;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.lang.reflect.ParameterizedType;
import java.lang.reflect.Type;
import java.lang.reflect.TypeVariable;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Scans, validates, and caches {@link Subscribe}-annotated method metadata and generated
 * factories once per listener {@link Class} via {@link ClassValue}.
 */
final class MethodScanner {
    static final class MethodEntry {
        final Class<?> eventClass;
        final Object[] keys; // empty array means unkeyed
        final int priority;
        final boolean receiveCancelled;
        final ClassFileInvokerGenerator.SubscriberFactory factory;

        MethodEntry(
                Class<?> eventClass,
                Object[] keys,
                int priority,
                boolean receiveCancelled,
                ClassFileInvokerGenerator.SubscriberFactory factory
        ) {
            this.eventClass = eventClass;
            this.keys = keys;
            this.priority = priority;
            this.receiveCancelled = receiveCancelled;
            this.factory = factory;
        }
    }

    static final class ClassMetadata {
        final MethodEntry[] instanceMethods;
        final MethodEntry[] staticMethods;
        final Object kotlinSingletonInstance;

        ClassMetadata(MethodEntry[] instanceMethods, MethodEntry[] staticMethods, Object kotlinSingletonInstance) {
            this.instanceMethods = instanceMethods;
            this.staticMethods = staticMethods;
            this.kotlinSingletonInstance = kotlinSingletonInstance;
        }
    }

    private record ValidatedMethod(
            Class<?> declaringClass,
            Method method,
            Class<?> eventClass,
            Class<?> erasedParamClass,
            Object[] keys,
            int priority,
            boolean receiveCancelled,
            boolean isStatic
    ) {
    }

    private static final ClassValue<ClassMetadata> CACHE = new ClassValue<>() {
        @Override
        protected ClassMetadata computeValue(Class<?> type) {
            return scan(type);
        }
    };

    static ClassMetadata metadataFor(Class<?> type) {
        return CACHE.get(type);
    }

    private static ClassMetadata scan(Class<?> rootClass) {
        List<ValidatedMethod> validatedInstance = new ArrayList<>();
        List<ValidatedMethod> validatedStatic = new ArrayList<>();
        List<Method> subscribedOverrides = new ArrayList<>();

        // Walk class hierarchy bottom-up so child @Subscribe overrides shadow parent @Subscribe declarations.
        List<Class<?>> classChain = new ArrayList<>();
        for (Class<?> c = rootClass; c != null && c != Object.class; c = c.getSuperclass()) {
            classChain.add(c);
        }
        Map<TypeVariable<?>, Class<?>> resolvedTypeVars = resolveTypeVariables(rootClass);

        for (int chainIndex = 0; chainIndex < classChain.size(); chainIndex++) {
            Class<?> current = classChain.get(chainIndex);
            for (Method method : current.getDeclaredMethods()) {
                if (method.isSynthetic() || method.isBridge()) {
                    continue;
                }
                Subscribe sub = method.getAnnotation(Subscribe.class);
                if (sub == null) {
                    continue;
                }

                ValidatedMethod vm = validate(current, method, sub, resolvedTypeVars);
                if (vm.isStatic()) {
                    if (chainIndex == 0) {
                        validatedStatic.add(vm);
                    }
                    continue;
                }

                if (!Modifier.isPrivate(method.getModifiers())) {
                    if (isOverriddenByAny(subscribedOverrides, method, classChain, chainIndex)) {
                        continue;
                    }
                    subscribedOverrides.add(method);
                }
                validatedInstance.add(vm);
            }
        }

        // Walk implemented interfaces (BFS) for default @Subscribe methods not already overridden.
        Set<Class<?>> visitedInterfaces = new HashSet<>();
        ArrayDeque<Class<?>> ifaceQueue = new ArrayDeque<>();
        for (Class<?> c : classChain) {
            for (Class<?> iface : c.getInterfaces()) {
                if (visitedInterfaces.add(iface)) {
                    ifaceQueue.add(iface);
                }
            }
        }

        while (!ifaceQueue.isEmpty()) {
            Class<?> iface = ifaceQueue.poll();
            for (Method method : iface.getDeclaredMethods()) {
                if (method.isSynthetic() || method.isBridge()) {
                    continue;
                }
                Subscribe sub = method.getAnnotation(Subscribe.class);
                if (sub == null) {
                    continue;
                }
                ValidatedMethod vm = validate(iface, method, sub, resolvedTypeVars);
                if (vm.isStatic()) {
                    continue;
                }
                if (Modifier.isAbstract(method.getModifiers())) {
                    // Abstract interface @Subscribe is invoked via virtual dispatch on the concrete implementation
                    // unless an implementation already declared its own @Subscribe override.
                    if (isOverriddenByAny(subscribedOverrides, method, classChain, classChain.size())) {
                        continue;
                    }
                    subscribedOverrides.add(method);
                    validatedInstance.add(vm);
                } else {
                    if (!Modifier.isPrivate(method.getModifiers())) {
                        if (isOverriddenByAny(subscribedOverrides, method, classChain, classChain.size())) {
                            continue;
                        }
                        subscribedOverrides.add(method);
                    }
                    validatedInstance.add(vm);
                }
            }
            for (Class<?> parentIface : iface.getInterfaces()) {
                if (visitedInterfaces.add(parentIface)) {
                    ifaceQueue.add(parentIface);
                }
            }
        }

        // Generate invokers only after all methods on the class passed validation.
        MethodEntry[] instanceEntries = toEntries(validatedInstance);
        MethodEntry[] staticEntries = toEntries(validatedStatic);
        Object kotlinSingleton = detectKotlinSingleton(rootClass);
        return new ClassMetadata(instanceEntries, staticEntries, kotlinSingleton);
    }

    private static MethodEntry[] toEntries(List<ValidatedMethod> validated) {
        if (validated.isEmpty()) {
            return new MethodEntry[0];
        }
        MethodEntry[] entries = new MethodEntry[validated.size()];
        for (int i = 0; i < validated.size(); i++) {
            ValidatedMethod vm = validated.get(i);
            ClassFileInvokerGenerator.SubscriberFactory factory =
                    ClassFileInvokerGenerator.createFactory(vm.declaringClass(), vm.method(), vm.erasedParamClass());
            entries[i] = new MethodEntry(vm.eventClass(), vm.keys(), vm.priority(), vm.receiveCancelled(), factory);
        }
        return entries;
    }

    private static ValidatedMethod validate(
            Class<?> declaringClass,
            Method method,
            Subscribe sub,
            Map<TypeVariable<?>, Class<?>> resolvedTypeVars
    ) {
        if (method.getParameterCount() != 1) {
            throw new IllegalArgumentException(
                    "Subscribed method " + declaringClass.getName() + "#" + method.getName()
                            + " must have exactly one parameter, found " + method.getParameterCount() + "."
            );
        }
        if (method.getReturnType() != void.class) {
            throw new IllegalArgumentException(
                    "Subscribed method " + declaringClass.getName() + "#" + method.getName()
                            + " must return void, found " + method.getReturnType().getName() + "."
            );
        }
        Class<?> erasedParam = method.getParameterTypes()[0];
        if (erasedParam.isPrimitive()) {
            throw new IllegalArgumentException(
                    "Cannot subscribe method " + declaringClass.getName() + "#" + method.getName()
                            + " to primitive type " + erasedParam.getName() + "."
            );
        }
        Class<?> eventClass = erasedParam;
        Type genericParam = method.getGenericParameterTypes()[0];
        if (genericParam instanceof TypeVariable<?> tv) {
            Class<?> resolved = resolvedTypeVars.get(tv);
            if (resolved != null && erasedParam.isAssignableFrom(resolved)) {
                eventClass = resolved;
            }
        }

        Class<?>[] rawKeys = sub.keys();
        Object[] keys;
        if (rawKeys.length == 0) {
            keys = EMPTY_KEYS;
        } else {
            Set<Class<?>> deduped = new LinkedHashSet<>(rawKeys.length);
            for (Class<?> keyClass : rawKeys) {
                deduped.add(keyClass);
            }
            keys = deduped.toArray();
        }

        return new ValidatedMethod(
                declaringClass,
                method,
                eventClass,
                erasedParam,
                keys,
                sub.priority(),
                sub.receiveCancelled(),
                Modifier.isStatic(method.getModifiers())
        );
    }

    private static Map<TypeVariable<?>, Class<?>> resolveTypeVariables(Class<?> rootClass) {
        Map<TypeVariable<?>, Class<?>> map = new HashMap<>();
        ArrayDeque<Type> queue = new ArrayDeque<>();
        Set<Class<?>> visited = new HashSet<>();
        queue.add(rootClass);
        while (!queue.isEmpty()) {
            Type current = queue.poll();
            Class<?> raw;
            if (current instanceof Class<?> c) {
                raw = c;
            } else if (current instanceof ParameterizedType pt && pt.getRawType() instanceof Class<?> c) {
                raw = c;
                TypeVariable<?>[] vars = c.getTypeParameters();
                Type[] args = pt.getActualTypeArguments();
                for (int i = 0; i < Math.min(vars.length, args.length); i++) {
                    Type arg = args[i];
                    if (arg instanceof Class<?> argClass) {
                        map.putIfAbsent(vars[i], argClass);
                    } else if (arg instanceof ParameterizedType argPt && argPt.getRawType() instanceof Class<?> argClass) {
                        map.putIfAbsent(vars[i], argClass);
                    } else if (arg instanceof TypeVariable<?> argTv) {
                        Class<?> resolved = map.get(argTv);
                        if (resolved != null) {
                            map.putIfAbsent(vars[i], resolved);
                        }
                    }
                }
            } else {
                continue;
            }
            if (!visited.add(raw)) {
                continue;
            }
            Type superType = raw.getGenericSuperclass();
            if (superType != null && superType != Object.class) {
                queue.add(superType);
            }
            for (Type iface : raw.getGenericInterfaces()) {
                queue.add(iface);
            }
        }
        return map;
    }

    private static boolean isOverriddenByAny(
            List<Method> subMethods,
            Method superMethod,
            List<Class<?>> classChain,
            int superIndex
    ) {
        String name = superMethod.getName();
        Class<?> superParam = superMethod.getParameterTypes()[0];
        int superMods = superMethod.getModifiers();
        boolean superPublicOrProtected = Modifier.isPublic(superMods) || Modifier.isProtected(superMods);
        String superPkg = superMethod.getDeclaringClass().getPackageName();

        for (Method sub : subMethods) {
            if (!sub.getName().equals(name)) {
                continue;
            }
            if (!superMethod.getDeclaringClass().isAssignableFrom(sub.getDeclaringClass())) {
                continue;
            }
            Class<?> subParam = sub.getParameterTypes()[0];
            if (subParam != superParam) {
                if (!superParam.isAssignableFrom(subParam) || !hasBridgeOverride(sub.getDeclaringClass(), name, superParam)) {
                    continue;
                }
            }
            if (superPublicOrProtected) {
                return true;
            }
            // Package-private method: overridden if sub is in the same package, or if any intermediate class
            // in the chain overrides superMethod in the same package and widens visibility.
            if (sub.getDeclaringClass().getPackageName().equals(superPkg)) {
                return true;
            }
            for (int i = superIndex - 1; i >= 0; i--) {
                Class<?> mid = classChain.get(i);
                if (mid == sub.getDeclaringClass()) {
                    break;
                }
                if (!mid.getPackageName().equals(superPkg)) {
                    continue;
                }
                try {
                    Method midMethod = mid.getDeclaredMethod(name, superParam);
                    int midMods = midMethod.getModifiers();
                    if (!Modifier.isPrivate(midMods) && !Modifier.isStatic(midMods)
                            && (Modifier.isPublic(midMods) || Modifier.isProtected(midMods))) {
                        return true;
                    }
                } catch (NoSuchMethodException ignored) {
                    // Not declared on intermediate class
                }
            }
        }
        return false;
    }

    private static boolean hasBridgeOverride(Class<?> subClass, String name, Class<?> erasedParam) {
        for (Method m : subClass.getDeclaredMethods()) {
            if (m.isBridge() && m.getName().equals(name)
                    && m.getParameterCount() == 1 && m.getParameterTypes()[0] == erasedParam) {
                return true;
            }
        }
        return false;
    }

    private static Object detectKotlinSingleton(Class<?> clazz) {
        try {
            Field instanceField = clazz.getDeclaredField("INSTANCE");
            int mods = instanceField.getModifiers();
            if (Modifier.isPublic(mods) && Modifier.isStatic(mods) && Modifier.isFinal(mods)
                    && instanceField.getType() == clazz) {
                return instanceField.get(null);
            }
        } catch (ReflectiveOperationException ignored) {
            // Not a Kotlin object singleton
        }
        return null;
    }

    private static final Object[] EMPTY_KEYS = new Object[0];

    private MethodScanner() {
    }
}
