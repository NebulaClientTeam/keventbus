import org.jetbrains.kotlin.gradle.dsl.JvmTarget

plugins {
    `java-library`
    `maven-publish`
    kotlin("jvm") version "2.5.0"
}

group = "zip.nebula"
val baseVersion = "2.0"
version = when {
    System.getenv("GITHUB_REF_TYPE") == "tag" && System.getenv("GITHUB_REF_NAME")?.startsWith("v") == true ->
        System.getenv("GITHUB_REF_NAME").removePrefix("v")
    else -> System.getenv("BUILD_NUMBER")?.let { "$baseVersion.$it" } ?: "$baseVersion.0-SNAPSHOT"
}

repositories {
    mavenCentral()
}

val jmhSourceSet: SourceSet = sourceSets.create("jmh") {
    compileClasspath += sourceSets.main.get().output
    runtimeClasspath += sourceSets.main.get().output
}

configurations.named(jmhSourceSet.implementationConfigurationName) {
    extendsFrom(configurations.implementation.get())
}

dependencies {
    testImplementation(platform("org.junit:junit-bom:5.12.2"))
    testImplementation("org.junit.jupiter:junit-jupiter")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")

    add(jmhSourceSet.implementationConfigurationName, "org.openjdk.jmh:jmh-core:1.37")
    add(jmhSourceSet.annotationProcessorConfigurationName, "org.openjdk.jmh:jmh-generator-annprocess:1.37")
}

java {
    sourceCompatibility = JavaVersion.VERSION_25
    targetCompatibility = JavaVersion.VERSION_25
    toolchain {
        languageVersion.set(JavaLanguageVersion.of(25))
    }
    withJavadocJar()
    withSourcesJar()
}

kotlin {
    jvmToolchain(25)
    compilerOptions {
        jvmTarget.set(JvmTarget.JVM_25)
    }
}

tasks.withType<JavaCompile>().configureEach {
    options.encoding = "UTF-8"
    options.release.set(25)
}

tasks.test {
    useJUnitPlatform()
    jvmArgs("-XX:+EnableDynamicAgentLoading")
}

publishing {
    publications {
        create<MavenPublication>("keventbus") {
            groupId = "$group"
            artifactId = "keventbus"
            from(components["java"])
        }
    }
    repositories {
        maven {
            name = "nebula"
            url = uri("https://maven.nebulaclient.net/repo")
            credentials(PasswordCredentials::class)
        }
    }
}

tasks.register<JavaExec>("jmh") {
    group = "benchmark"
    description = "Runs JMH benchmarks."
    dependsOn("jmhClasses")
    mainClass.set("org.openjdk.jmh.Main")
    classpath = jmhSourceSet.runtimeClasspath
    val extraArgs = providers.gradleProperty("jmh.args").orNull
    if (!extraArgs.isNullOrBlank()) {
        args(extraArgs.trim().split(Regex("\\s+")))
    }
    val includes = providers.gradleProperty("jmh.includes").orNull
    if (!includes.isNullOrBlank()) {
        args(includes)
    }
}
