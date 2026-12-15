package zip.nebula.eventbus;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

final class TypeHierarchy {
    /**
     * All supertypes of a class including itself, all superclasses up to Object,
     * and all transitively implemented interfaces.
     */
    static final ClassValue<Class<?>[]> SUPERTYPES = new ClassValue<>() {
        @Override
        protected Class<?>[] computeValue(Class<?> type) {
            List<Class<?>> result = new ArrayList<>();
            Set<Class<?>> seen = new HashSet<>();
            ArrayDeque<Class<?>> queue = new ArrayDeque<>();
            queue.add(type);
            seen.add(type);

            while (!queue.isEmpty()) {
                Class<?> current = queue.poll();
                result.add(current);
                Class<?> superClass = current.getSuperclass();
                if (superClass != null && seen.add(superClass)) {
                    queue.add(superClass);
                }
                for (Class<?> iface : current.getInterfaces()) {
                    if (seen.add(iface)) {
                        queue.add(iface);
                    }
                }
            }
            return result.toArray(Class<?>[]::new);
        }
    };

    private TypeHierarchy() {
    }
}
