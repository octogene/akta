// An example of akta: a small Ktor service that books trips across free public APIs. See README.md.
rootProject.name = "trip-booking"

dependencyResolutionManagement {
    repositories {
        mavenCentral()
    }
    // The same versions as the library's own build.
    versionCatalogs {
        create("libs") { from(files("../../gradle/libs.versions.toml")) }
    }
}

// The libraries, built from this repository: dev.octogene.akta:akta-* resolve to its modules. Remove this line to
// use the versions published on Maven Central instead, as a project of your own does.
includeBuild("../..")
