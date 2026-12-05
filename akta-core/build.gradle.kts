plugins {
    alias(libs.plugins.kotlin.jvm)
    alias(libs.plugins.kotlin.serialization)       // for the tests' @Serializable data
    `java-library`
    alias(libs.plugins.maven.publish)             // to Maven Central: configured once, in the root build
}

kotlin {
    jvmToolchain(21)
    // A library: every public declaration says so, with its type. Nothing becomes public by accident.
    explicitApi()
    // The public API, recorded in api/: a change to it fails the build until the record is updated on purpose.
    @OptIn(org.jetbrains.kotlin.gradle.dsl.abi.ExperimentalAbiValidation::class)
    abiValidation()
}

description = "A saga engine for Kotlin services that call external systems: the engine, its DSL, and an in-memory store for tests."

dependencies {
    api(libs.kotlinx.coroutines.core)
    // The format of saga inputs and step outputs (SagaSerializer).
    api(libs.kotlinx.serialization.json)

    testImplementation(kotlin("test"))
    testImplementation(platform(libs.junit.bom))
    testImplementation(libs.junit.jupiter)
    testRuntimeOnly(libs.junit.platform.launcher)
}

tasks.test {
    useJUnitPlatform()
}
