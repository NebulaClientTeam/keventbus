package zip.nebula.eventbus

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import zip.nebula.eventbus.otherpkg.SamePackageChild
import zip.nebula.eventbus.otherpkg.StaticJavaListener
import zip.nebula.eventbus.otherpkg2.OtherPackageChild
import java.lang.classfile.ClassFile
import java.lang.constant.ClassDesc
import java.lang.constant.ConstantDescs
import java.lang.constant.MethodTypeDesc
import java.lang.reflect.AccessFlag

class InheritanceAndVisibilityTest {

    class PingEvent(val tag: String)
    class PongEvent(val count: Int)

    open class PrivateParent {
        val log = mutableListOf<String>()

        @Subscribe(priority = 5)
        private fun onPing(event: PingEvent) {
            log += "parent:${event.tag}"
        }
    }

    class PrivateChild : PrivateParent() {
        @Subscribe(priority = 10)
        private fun onPing(event: PingEvent) {
            log += "child:${event.tag}"
        }

        @Subscribe
        private fun onPong(event: PongEvent) {
            log += "pong:${event.count}"
        }
    }

    open class OpenParent {
        val log = mutableListOf<String>()

        @Subscribe(priority = 5)
        open fun onPing(event: PingEvent) {
            log += "openParent:${event.tag}"
        }
    }

    class OverridingWithSubscribeChild : OpenParent() {
        @Subscribe(priority = 20)
        override fun onPing(event: PingEvent) {
            log += "overrideWithSub:${event.tag}"
        }
    }

    class OverridingWithoutSubscribeChild : OpenParent() {
        override fun onPing(event: PingEvent) {
            log += "overrideNoSub:${event.tag}"
        }
    }

    open class ThreeLevelMid : OpenParent() {
        override fun onPing(event: PingEvent) {
            log += "mid:${event.tag}"
        }
    }

    class ThreeLevelChild : ThreeLevelMid() {
        @Subscribe(priority = 30)
        override fun onPing(event: PingEvent) {
            log += "leaf:${event.tag}"
        }
    }

    open class GenericBase<T> {
        val log = mutableListOf<String>()

        @Subscribe
        open fun onEvent(event: T) {
            log += "base:$event"
        }
    }

    class GenericConcrete : GenericBase<PingEvent>() {
        @Subscribe
        override fun onEvent(event: PingEvent) {
            log += "concrete:${event.tag}"
        }
    }

    class GenericInheritor : GenericBase<PingEvent>()

    interface RootInterface {
        val ifaceLog: MutableList<String>

        @Subscribe(priority = 10)
        fun onPing(event: PingEvent) {
            ifaceLog += "root:${event.tag}"
        }
    }

    interface LeftInterface : RootInterface
    interface RightInterface : RootInterface

    class DiamondListener : LeftInterface, RightInterface {
        override val ifaceLog = mutableListOf<String>()
    }

    class InterfaceOverrider : RootInterface {
        override val ifaceLog = mutableListOf<String>()

        override fun onPing(event: PingEvent) {
            ifaceLog += "overridden:${event.tag}"
        }
    }

    object KotlinObjectListener {
        val log = mutableListOf<String>()

        @JvmStatic
        @Subscribe(priority = 10)
        fun onStaticPing(event: PingEvent) {
            log += "jvmStatic:${event.tag}"
        }

        @Subscribe(priority = 5)
        private fun onInstancePing(event: PingEvent) {
            log += "instance:${event.tag}"
        }
    }

    @Test
    fun `private methods in parent and child with same name both fire`() {
        val bus = eventBus()
        val child = PrivateChild()
        bus.register(child)

        bus.post(PingEvent("x"))
        bus.post(PongEvent(7))

        assertEquals(listOf("child:x", "parent:x", "pong:7"), child.log)

        bus.unregister(child)
        child.log.clear()
        bus.post(PingEvent("y"))
        assertTrue(child.log.isEmpty())
    }

    @Test
    fun `overridden open method with Subscribe deduplicates and uses child priority`() {
        val bus = eventBus()
        val child = OverridingWithSubscribeChild()
        bus.register(child)

        val order = mutableListOf<String>()
        bus.subscribe<PingEvent>(priority = 10) { order += "between" }

        bus.post(PingEvent("a"))
        assertEquals(listOf("overrideWithSub:a"), child.log)
        assertEquals(1, bus.subscribers<PingEvent>().count { it.owner === child })
        assertEquals(20, bus.subscribers<PingEvent>().first { it.owner === child }.priority)
    }

    @Test
    fun `overridden open method without Subscribe inherits parent subscription and calls child override once`() {
        val bus = eventBus()
        val child = OverridingWithoutSubscribeChild()
        bus.register(child)

        bus.post(PingEvent("b"))
        assertEquals(listOf("overrideNoSub:b"), child.log)
        assertEquals(5, bus.subscribers<PingEvent>().single().priority)
    }

    @Test
    fun `three-level hierarchy deduplicates cleanly`() {
        val bus = eventBus()
        val leaf = ThreeLevelChild()
        bus.register(leaf)

        bus.post(PingEvent("c"))
        assertEquals(listOf("leaf:c"), leaf.log)
        assertEquals(30, bus.subscribers<PingEvent>().single().priority)
    }

    @Test
    fun `generic subclass skips bridge method and fires once`() {
        val bus = eventBus()
        val listener = GenericConcrete()
        bus.register(listener)

        bus.post(PingEvent("gen"))
        assertEquals(listOf("concrete:gen"), listener.log)

        // Unrelated event must NOT trigger GenericInheritor<PingEvent>
        val inheritor = GenericInheritor()
        bus.register(inheritor)
        bus.post(PongEvent(1))
        assertTrue(inheritor.log.isEmpty())
        bus.post(PingEvent("resolved"))
        assertEquals(1, inheritor.log.size)
    }

    @Test
    fun `diamond interface default method fires once and can be overridden`() {
        val bus = eventBus()
        val diamond = DiamondListener()
        bus.register(diamond)
        bus.post(PingEvent("d"))
        assertEquals(listOf("root:d"), diamond.ifaceLog)

        val overrider = InterfaceOverrider()
        bus.register(overrider)
        bus.post(PingEvent("e"))
        assertEquals(listOf("overridden:e"), overrider.ifaceLog)
    }

    @Test
    fun `kotlin object supports both JvmStatic and private instance Subscribe methods`() {
        KotlinObjectListener.log.clear()
        val bus = eventBus()
        assertTrue(bus.register(KotlinObjectListener))

        bus.post(PingEvent("obj"))
        assertEquals(listOf("jvmStatic:obj", "instance:obj"), KotlinObjectListener.log)

        assertTrue(bus.unregister(KotlinObjectListener))
        KotlinObjectListener.log.clear()
        bus.post(PingEvent("after"))
        assertTrue(KotlinObjectListener.log.isEmpty())
    }

    @Test
    fun `java static listener registration and unregistration`() {
        StaticJavaListener.calls.clear()
        val bus = eventBus()
        assertTrue(bus.registerStatic(StaticJavaListener::class.java))
        assertFalse(bus.registerStatic(StaticJavaListener::class.java))
        assertTrue(bus.isStaticRegistered(StaticJavaListener::class.java))

        bus.post(PingEvent("stat"))
        assertEquals(listOf("static:stat"), StaticJavaListener.calls)

        assertTrue(bus.unregisterStatic(StaticJavaListener::class.java))
        assertFalse(bus.isStaticRegistered(StaticJavaListener::class.java))
        StaticJavaListener.calls.clear()
        bus.post(PingEvent("after"))
        assertTrue(StaticJavaListener.calls.isEmpty())
    }

    @Test
    fun `java package-private override rules match JLS 8-4-8-1`() {
        val bus = eventBus()

        // Same-package subclass overrides package-private parent method
        val samePkg = SamePackageChild()
        bus.register(samePkg)
        bus.post(PingEvent("same"))
        assertEquals(listOf("samePkgChild:same"), samePkg.log)
        bus.unregister(samePkg)

        // Different-package subclass does NOT override package-private parent method, so both are distinct
        val diffPkg = OtherPackageChild()
        bus.register(diffPkg)
        bus.post(PingEvent("diff"))
        assertEquals(listOf("otherPkgChild:diff", "parentPkgPrivate:diff"), diffPkg.log)
        bus.unregister(diffPkg)
    }

    @Test
    fun `listener in default unnamed package and separate classloader works in Tier 0 and Tier 1`() {
        // Dynamically build a class in the default (unnamed) package loaded in an isolated child ClassLoader
        val classDesc = ClassDesc.ofInternalName("DefaultPkgTestListener")
        val pingDesc = ClassDesc.ofDescriptor(PingEvent::class.java.descriptorString())
        val subAnnoDesc = ClassDesc.of("zip.nebula.eventbus.Subscribe")

        val bytes = ClassFile.of().build(classDesc) { cb ->
            cb.withVersion(ClassFile.JAVA_25_VERSION, 0)
            cb.withFlags(AccessFlag.PUBLIC)
            cb.withField("count", ConstantDescs.CD_int, ClassFile.ACC_PUBLIC)
            cb.withMethodBody(ConstantDescs.INIT_NAME, MethodTypeDesc.of(ConstantDescs.CD_void), ClassFile.ACC_PUBLIC) { code ->
                code.aload(0)
                    .invokespecial(ConstantDescs.CD_Object, ConstantDescs.INIT_NAME, MethodTypeDesc.of(ConstantDescs.CD_void))
                    .return_()
            }
            cb.withMethod("onPing", MethodTypeDesc.of(ConstantDescs.CD_void, pingDesc), ClassFile.ACC_PRIVATE) { mb ->
                mb.with(
                    java.lang.classfile.attribute.RuntimeVisibleAnnotationsAttribute.of(
                        java.lang.classfile.Annotation.of(subAnnoDesc)
                    )
                )
                mb.withCode { code ->
                    code.aload(0)
                        .dup()
                        .getfield(classDesc, "count", ConstantDescs.CD_int)
                        .iconst_1()
                        .iadd()
                        .putfield(classDesc, "count", ConstantDescs.CD_int)
                        .return_()
                }
            }
        }

        val childLoader = object : ClassLoader(this::class.java.classLoader) {
            fun define(name: String, data: ByteArray): Class<*> = defineClass(name, data, 0, data.size)
        }
        val listenerClass = childLoader.define("DefaultPkgTestListener", bytes)
        assertEquals("", listenerClass.packageName)

        val listener = listenerClass.getDeclaredConstructor().newInstance()
        val countField = listenerClass.getField("count")

        val bus = eventBus()
        assertTrue(bus.register(listener))

        // Exercise both Tier 0 and Tier 1 compiled dispatch across classloaders
        repeat(100) {
            bus.post(PingEvent("cross-cl"))
        }
        assertEquals(100, countField.getInt(listener))
        assertTrue(bus.unregister(listener))
    }
}
