# Releasing

The libraries `akta-core`, `akta-exposed`, `akta-ktor` and `akta-ktor-console` are published to Maven Central
under `dev.octogene`, with the [vanniktech Maven Publish plugin](https://vanniktech.github.io/gradle-maven-publish-plugin/).
Their POM is configured once, in `build.gradle.kts`; each module gives its own `description`. `akta-benchmarks`
is not published.

## Once

1. **The namespace.** On [central.sonatype.com](https://central.sonatype.com), sign in, then *Namespaces* →
   *Add namespace* → `dev.octogene`. Central gives a verification key: add it as a DNS `TXT` record of
   `octogene.dev`, then *Verify*.
2. **A user token.** *Account* → *Generate user token*: a username and a password, not those of the account.
3. **A signing key.** Central refuses artifacts that are not signed with a key published on a key server.

   ```sh
   gpg --quick-gen-key "Octogene (akta releases)" ed25519 sign 3y
   gpg --keyserver keys.openpgp.org --send-keys <KEY ID>
   gpg --armor --export-secret-keys <KEY ID>     # the value of SIGNING_KEY
   ```

   keys.openpgp.org publishes the key's user ID only once its email address is confirmed; Central needs only the key.
4. **The secrets.** On GitHub: *Settings* → *Environments* → *New environment* `maven-central` (restrict it
   to tags `v*` if you like), with these secrets:

   | Secret | Value |
   |---|---|
   | `MAVEN_CENTRAL_USERNAME` | the token's username |
   | `MAVEN_CENTRAL_PASSWORD` | the token's password |
   | `SIGNING_KEY` | the armored secret key, `-----BEGIN PGP PRIVATE KEY BLOCK-----` included |
   | `SIGNING_KEY_PASSWORD` | its passphrase |

## Each release

1. Set `version` in `build.gradle.kts` (`allprojects`) to the release's, on master, through a pull request.
   The first release: check `gradle/libs.versions.toml` for newer versions, and change "There is no published
   release yet" in `README.md` and `docs/getting-started/index.md`.
2. Tag the merged commit and push the tag:

   ```sh
   git tag -a v0.1.0 -m "akta 0.1.0"
   git push origin v0.1.0
   ```

3. The *Release* workflow checks that the tag is the build's version, runs the checks and the tests, then uploads
   the four libraries, signed, as one deployment.
4. On [central.sonatype.com](https://central.sonatype.com) → *Deployments*: once it is *Validated*, *Publish*
   (or *Drop* to abandon it). It reaches Maven Central within about half an hour.

## Locally

`./gradlew publishToMavenLocal` publishes to `~/.m2`, unsigned: no key is needed. To publish from a
workstation as the workflow does, give the same values as environment variables (the key is several lines,
which a `gradle.properties` file cannot hold):

```sh
export ORG_GRADLE_PROJECT_mavenCentralUsername=... ORG_GRADLE_PROJECT_mavenCentralPassword=...
export ORG_GRADLE_PROJECT_signingInMemoryKey="$(gpg --armor --export-secret-keys <KEY ID>)"
export ORG_GRADLE_PROJECT_signingInMemoryKeyPassword=...
./gradlew publishToMavenCentral --no-configuration-cache
```
