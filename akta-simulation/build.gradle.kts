// The world of the stress tests, shared: SagaWorld, run in memory here (SagaSimulation, SagaSimulationTest,
// SagaPropertyTest) and against PostgreSQL by akta-exposed's SagaStressIT. Not published.
//
//   ./gradlew :akta-simulation:test                                   a few seeds and scripts (seconds)
//   ./gradlew :akta-simulation:test -Dsaga.runs=20000                  a long hunt (minutes)
//   ./gradlew :akta-simulation:test -Dsaga.seed=42 -Dsaga.runs=1      replays one seed exactly
plugins {
    alias(libs.plugins.kotlin.jvm)
    alias(libs.plugins.kotlin.serialization)       // the world's @Serializable data
}

kotlin {
    jvmToolchain(21)
}

dependencies {
    api(project(":akta-core"))
    // SagaSimulation: one thread and virtual time.
    implementation(libs.kotlinx.coroutines.test)

    testImplementation(kotlin("test"))
    testImplementation(platform(libs.junit.bom))
    testImplementation(libs.junit.jupiter)
    testRuntimeOnly(libs.junit.platform.launcher)
    // SagaPropertyTest generates the choices.
    testImplementation(libs.kotest.property)
}

tasks.test {
    useJUnitPlatform()
    // Forward -Dsaga.* options (e.g. -Dsaga.runs=20000, -Dsaga.seed=42): see SagaSimulationTest and SagaPropertyTest.
    System.getProperties().filterKeys { (it as String).startsWith("saga.") }
        .forEach { (k, v) -> systemProperty(k as String, v) }
    if (System.getProperties().keys.any { (it as String).startsWith("saga.") }) outputs.upToDateWhen { false }
}
