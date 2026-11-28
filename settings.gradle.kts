rootProject.name = "akta"

dependencyResolutionManagement {
    repositories {
        mavenCentral()
    }
}

// akta-core: the engine, the DSL and an in-memory store for tests. No database dependency.
// akta-exposed: the PostgreSQL store, with Exposed, and its schema.
// akta-ktor: an admin API for operators, mounted in a Ktor application.
// akta-ktor-console: an operators' console, HTML pages with htmx, mounted the same way.
// akta-opentelemetry: a span per step call, and the engine's events as metrics, with OpenTelemetry.
include("akta-core", "akta-exposed", "akta-ktor", "akta-ktor-console", "akta-opentelemetry")
