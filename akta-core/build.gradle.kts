plugins {
    alias(libs.plugins.kotlin.jvm)
    alias(libs.plugins.kotlin.serialization)       // for the tests' @Serializable data
    `java-library`
    `maven-publish`
}

kotlin {
    jvmToolchain(17)
    // A library: every public declaration says so, with its type. Nothing becomes public by accident.
    explicitApi()
    // The public API, recorded in api/: a change to it fails the build until the record is updated on purpose.
    @OptIn(org.jetbrains.kotlin.gradle.dsl.abi.ExperimentalAbiValidation::class)
    abiValidation()
}

java {
    withSourcesJar()
}

dependencies {
    api(libs.kotlinx.coroutines.core)
    // The format of saga inputs and step outputs (SagaSerializer).
    api(libs.kotlinx.serialization.json)

    testImplementation(kotlin("test"))
    // The simulation: one thread and virtual time (SagaSimulation); its property test shrinks a failing run.
    testImplementation(libs.kotlinx.coroutines.test)
    testImplementation(libs.kotest.property)
    testImplementation(platform(libs.junit.bom))
    testImplementation(libs.junit.jupiter)
    testRuntimeOnly(libs.junit.platform.launcher)
}

tasks.test {
    useJUnitPlatform()
    // Forward -Dsaga.* options to the simulation (e.g. -Dsaga.runs=2000, -Dsaga.seed=42): see SagaSimulationTest.
    System.getProperties().filterKeys { (it as String).startsWith("saga.") }
        .forEach { (k, v) -> systemProperty(k as String, v) }
    if (System.getProperties().keys.any { (it as String).startsWith("saga.") }) outputs.upToDateWhen { false }
}

publishing {
    publications {
        create<MavenPublication>("maven") {
            artifactId = "akta-core"
            from(components["java"])
        }
    }
}
