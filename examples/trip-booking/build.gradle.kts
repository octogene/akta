plugins {
    alias(libs.plugins.kotlin.jvm)
    alias(libs.plugins.kotlin.serialization)       // the sagas' input and outputs are @Serializable
    application
}

kotlin {
    jvmToolchain(21)
}

application {
    mainClass.set("dev.octogene.akta.example.MainKt")
}

val ktor = libs.versions.ktor.get()

dependencies {
    // akta: the engine with its PostgreSQL store, the admin API, the operators' console.
    implementation("dev.octogene.akta:akta-exposed:0.1.0")
    implementation("dev.octogene.akta:akta-ktor:0.1.0")
    implementation("dev.octogene.akta:akta-ktor-console:0.1.0")

    // PostgreSQL, through Exposed, as akta-exposed uses it.
    implementation(libs.exposed.jdbc)
    implementation(libs.hikaricp)
    runtimeOnly(libs.postgresql)

    // The service.
    implementation("io.ktor:ktor-server-cio:$ktor")
    implementation("io.ktor:ktor-server-auth:$ktor")
    implementation("io.ktor:ktor-server-content-negotiation:$ktor")
    implementation("io.ktor:ktor-serialization-kotlinx-json:$ktor")

    // Its calls to the external systems.
    implementation("io.ktor:ktor-client-cio:$ktor")
    implementation("io.ktor:ktor-client-content-negotiation:$ktor")

    runtimeOnly("ch.qos.logback:logback-classic:1.6.8")
}
