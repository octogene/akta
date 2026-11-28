// JMH benchmarks of the engine. Not published. Sources in src/jmh/kotlin.
//
//   ./gradlew :akta-benchmarks:jmh                                  every benchmark (Docker required for PostgreSQL)
//   ./gradlew :akta-benchmarks:jmh -Pjmh.includes=InMemory          only those whose name matches the regex
//   ./gradlew :akta-benchmarks:jmh -Pjmh.includes=Postgres -Pjmh.threads=8
//   ./gradlew :akta-benchmarks:jmh -Pjmh.profilers=gc               allocations per operation (also: stack, jfr, async...)
//
// Results: printed, and written to build/results/jmh/results.json (open it in https://jmh.morethan.io to compare runs).
plugins {
    alias(libs.plugins.kotlin.jvm)
    alias(libs.plugins.kotlin.serialization)       // the benchmarks' @Serializable data
    alias(libs.plugins.jmh)
}

kotlin {
    jvmToolchain(17)
}

dependencies {
    jmhImplementation(project(":akta-exposed"))
    jmhImplementation(libs.testcontainers.postgresql)
    jmhImplementation(libs.hikaricp)
    jmhRuntimeOnly(libs.postgresql)
}

jmh {
    jmhVersion = libs.versions.jmh.asProvider()
    // Forks, warmup and measurement are set on each benchmark class; these options override them for one run.
    providers.gradleProperty("jmh.includes").orNull?.let { includes = it.split(",") }
    providers.gradleProperty("jmh.threads").orNull?.let { threads = it.toInt() }
    providers.gradleProperty("jmh.fork").orNull?.let { fork = it.toInt() }
    providers.gradleProperty("jmh.iterations").orNull?.let { iterations = it.toInt() }
    providers.gradleProperty("jmh.warmupIterations").orNull?.let { warmupIterations = it.toInt() }
    providers.gradleProperty("jmh.profilers").orNull?.let { profilers = it.split(",") }
    resultFormat = "JSON"
    resultsFile = layout.buildDirectory.file("results/jmh/results.json")
    failOnError = true
}
