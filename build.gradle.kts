// The modules' own builds are in akta-core/ and akta-exposed/.
plugins {
    alias(libs.plugins.kotlin.jvm) apply false
    alias(libs.plugins.kotlin.serialization) apply false
    alias(libs.plugins.ktlint) apply false
    alias(libs.plugins.maven.publish) apply false
}

allprojects {
    group = "dev.octogene.akta"
    version = "0.1.0"
}

// ktlint on every module: `./gradlew ktlintCheck` (part of `check`), `./gradlew ktlintFormat` to fix. Style in .editorconfig.
val ktlintPlugin = libs.plugins.ktlint.get().pluginId
val ktlintVersion = libs.versions.ktlint.cli.get()
subprojects {
    apply(plugin = ktlintPlugin)
    configure<org.jlleitschuh.gradle.ktlint.KtlintExtension> {
        version.set(ktlintVersion)
    }
}

// Publishing to Maven Central, for the modules that apply com.vanniktech.maven.publish (not akta-benchmarks).
// Each module gives its own description. Sources jar from the Kotlin sources, an empty javadoc jar: the API is
// documented on the site. The release itself: RELEASING.md.
subprojects {
    pluginManager.withPlugin("com.vanniktech.maven.publish") {
        configure<com.vanniktech.maven.publish.MavenPublishBaseExtension> {
            // Uploaded, then validated: released by hand on central.sonatype.com, unless mavenCentralAutomaticPublishing.
            publishToMavenCentral()
            // Maven Central refuses what is not signed. The key, given as signingInMemoryKey (the release workflow does),
            // is not needed for publishToMavenLocal.
            if (providers.gradleProperty("signingInMemoryKey").isPresent) signAllPublications()
            coordinates(group.toString(), project.name, version.toString())
            pom {
                name.set(project.name)
                description.set(provider { project.description })
                inceptionYear.set("2026")
                url.set("https://octogene.github.io/akta/")
                licenses {
                    license {
                        name.set("MIT License")
                        url.set("https://opensource.org/license/mit")
                        distribution.set("repo")
                    }
                }
                developers {
                    developer {
                        id.set("octogene")
                        name.set("Octogene")
                        url.set("https://github.com/octogene")
                    }
                }
                scm {
                    url.set("https://github.com/octogene/akta")
                    connection.set("scm:git:https://github.com/octogene/akta.git")
                    developerConnection.set("scm:git:ssh://git@github.com/octogene/akta.git")
                }
                issueManagement {
                    system.set("GitHub")
                    url.set("https://github.com/octogene/akta/issues")
                }
            }
        }
    }
}
