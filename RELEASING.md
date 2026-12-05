# Releasing

The libraries `akta-core`, `akta-exposed`, `akta-ktor` and `akta-ktor-console` are published to Maven Central
under the group `dev.octogene.akta` (in the namespace `dev.octogene`), with the [vanniktech Maven Publish plugin](https://vanniktech.github.io/gradle-maven-publish-plugin/).
Their POM is configured once, in `build.gradle.kts`; each module gives its own `description`. `akta-benchmarks`
is not published.

## Once

1. **The namespace.** On [central.sonatype.com](https://central.sonatype.com), sign in, then *Namespaces* →
   *Add namespace* → `dev.octogene`. Central gives a verification key: add it as a DNS `TXT` record of
   `octogene.dev`, then *Verify*.
2. **A user token.** *Account* → *Generate user token*: a username and a password, not those of the account.
3. **A signing key.** Central refuses artifacts that are not signed with a key published on a key server. Use
   **RSA 4096**: the NSA advisory of December 2026 flags 256-bit elliptic curves and EdDSA, so P-256 and Ed25519
   ([an analysis](https://words.filippo.io/nsa-advisory/)).

   The release workflow should hold as little as it can: best, a **signing subkey** of a key of your own, exported
   alone, with a passphrase of its own. Its primary key never leaves your machine, and a leak costs only the subkey.

   ```sh
   gpg --quick-add-key <PRIMARY FINGERPRINT> rsa4096 sign 3y
   gpg --list-secret-keys --keyid-format long        # the new ssb ... [S] line: its 16-character id
   gpg --keyserver keys.openpgp.org --send-keys <PRIMARY FINGERPRINT>
   gpg --keyserver keyserver.ubuntu.com --send-keys <PRIMARY FINGERPRINT>

   # The subkey alone, re-protected in a throwaway keyring: the value of SIGNING_KEY, and its new passphrase
   TMP=$(mktemp -d)
   gpg --armor --export-secret-subkeys '<SUBKEY ID>!' | gpg --homedir "$TMP" --import
   gpg --homedir "$TMP" --passwd <PRIMARY FINGERPRINT>
   gpg --homedir "$TMP" --armor --export-secret-subkeys '<SUBKEY ID>!' | gh secret set SIGNING_KEY --env production
   gpgconf --homedir "$TMP" --kill all && rm -rf "$TMP"
   ```

   Without a key of your own, a key just for releases does too: `gpg --quick-gen-key "Octogene (akta releases)"
   rsa4096 sign 3y`, sent to the key servers the same way, and `gpg --armor --export-secret-keys <KEY ID>` for
   `SIGNING_KEY` (no `SIGNING_KEY_ID` then).

   Check that a key server has the key, subkey included (keys.openpgp.org publishes the user ID only once its email
   address is confirmed; Central needs only the key):

   ```sh
   curl -s https://keys.openpgp.org/vks/v1/by-fingerprint/<PRIMARY FINGERPRINT> | gpg --show-keys
   ```
4. **The secrets.** On GitHub: *Settings* → *Environments* → `production` (restrict it to tags `v*` if you like),
   with these secrets:

   | Secret | Value |
   |---|---|
   | `MAVEN_CENTRAL_USERNAME` | the token's username |
   | `MAVEN_CENTRAL_PASSWORD` | the token's password |
   | `SIGNING_KEY` | the armored secret key or subkey, `-----BEGIN PGP PRIVATE KEY BLOCK-----` included |
   | `SIGNING_KEY_PASSWORD` | its passphrase |
   | `SIGNING_KEY_ID` | for a subkey only: the last 8 characters of its id |

## Each release

1. Set `version` in `build.gradle.kts` (`allprojects`) to the release's, on master, through a pull request, with
   the version in the snippets that show it (`README.md`, `docs/`: `grep -rn 'akta-[a-z-]*:[0-9]' README.md docs`).
   Check `gradle/libs.versions.toml` for newer versions; keep the Kotlin compiler's unless there is a reason: it
   decides which Kotlin versions can use the libraries.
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
export ORG_GRADLE_PROJECT_signingInMemoryKey="$(gpg --armor --export-secret-subkeys '<SUBKEY ID>!')"   # or --export-secret-keys <KEY ID>
export ORG_GRADLE_PROJECT_signingInMemoryKeyPassword=...
export ORG_GRADLE_PROJECT_signingInMemoryKeyId=...     # a subkey only: the last 8 characters of its id
./gradlew publishToMavenCentral --no-configuration-cache
```
