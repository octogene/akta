package dev.octogene.akta.console

import dev.octogene.akta.CheckResult
import dev.octogene.akta.KotlinxJsonSagaSerializer
import dev.octogene.akta.SagaConfig
import dev.octogene.akta.SagaDefinition
import dev.octogene.akta.SagaEngine
import dev.octogene.akta.SagaRepository
import dev.octogene.akta.StepNotSent
import dev.octogene.akta.StepRejected
import dev.octogene.akta.memory.InMemorySagaRepository
import dev.octogene.akta.memory.InMemorySagaTransactions
import dev.octogene.akta.saga
import io.ktor.server.cio.CIO
import io.ktor.server.engine.embeddedServer
import io.ktor.server.response.respondRedirect
import io.ktor.server.routing.get
import io.ktor.server.routing.route
import io.ktor.server.routing.routing
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import java.io.IOException
import java.sql.SQLTransientConnectionException
import java.util.concurrent.ConcurrentHashMap
import kotlin.time.Clock
import kotlin.time.Duration
import kotlin.time.Duration.Companion.hours
import kotlin.time.Duration.Companion.minutes
import kotlin.time.Duration.Companion.seconds
import kotlin.time.Instant
import kotlin.uuid.Uuid

/*
 * A console to look at: an in-memory engine with sagas in every state an operator meets. Each external system fails
 * the first time a saga calls it, then works: retry and the other actions can be tried for real.
 *
 *   ./gradlew :akta-ktor-console:runDemo      then open http://127.0.0.1:8089/admin/console/
 */

/** Keys whose first call failed already: the next one succeeds. */
private val failedOnce = ConcurrentHashMap.newKeySet<String>()

private fun firstTime(what: String, key: String) = failedOnce.add("$what/$key")

private val reservation = saga("RESERVATION") {
    step<String>("hold-items") { execute { "H-881" }; compensate { }; logAs { it } }
    step<String>("create-payment") {
        execute { if (firstTime("payment", key)) throw IOException("read timeout after 30 s") else "P-123" }
        check { CheckResult.CannotTell }                                     // the provider's lookup is down
        compensate { }
        logAs { it }
    }
    step("confirm") { execute { } }
}

private val itemSetup = saga("ITEM_SETUP") {
    step<String>("register-item") {
        execute { if (firstTime("catalog", key)) throw StepNotSent("catalog unavailable: connection refused") else "ITM-42" }
        compensate { }
        logAs { it }
    }
    step("publish") { execute { } }
}

private val booking = saga("BOOKING") {
    step<String>("reserve-room") {
        execute { "R-12" }
        compensate { if (firstTime("release", key)) throw IOException("hotel API: 503 Service Unavailable") }
        logAs { it }
    }
    step("charge") { execute { throw StepRejected("card declined") } }
}

/** A long saga: ten steps, stuck on the seventh, to see how the console shows many steps. */
private val onboarding = saga("ONBOARDING") {
    step<String>("verify-identity") { execute { "KYC-301" }; compensate { }; logAs { it } }
    step<String>("screen-sanctions") { execute { "SCR-88" }; logAs { it } }
    step<String>("create-customer") { execute { "CUS-5120" }; compensate { }; logAs { it } }
    step<String>("open-account") { execute { "ACC-7781" }; compensate { }; logAs { it } }
    step<String>("issue-iban") { execute { "FR76-3000-6000" }; compensate { }; logAs { it } }
    step<String>("order-card") { execute { "CRD-4410" }; compensate { }; logAs { it } }
    step<String>("set-card-limits") {
        execute { if (firstTime("cards", key)) throw StepNotSent("card platform: 504 Gateway Timeout") else "LIM-2" }
        compensate { }
        logAs { it }
    }
    step<String>("enroll-3ds") { execute { "3DS-19" }; compensate { }; logAs { it } }
    step("send-welcome-email") { execute { } }
    step("notify-crm") { execute { } }
}

/** A ledger entry posted, then the database lost while recording it: see [DatabaseOutage]. */
private val ledger = saga("LEDGER") {
    step<String>("post-entry") { execute { "LED-90412" }; compensate { }; logAs { it } }
    step("notify-accounting") { execute { } }
}

/**
 * The store, with the database lost for a moment: the first two writes of the ledger's entry fail, as with a pool that
 * cannot get a connection. The engine records an outcome in up to three transactions (with the next claim, alone, then
 * the saga stopped): the third gets through, and the saga stops on RECORD_FAILED, the entry's output kept.
 */
private class DatabaseOutage(private val store: SagaRepository) : SagaRepository by store {
    private var failures = 0

    override fun saveResult(sagaId: Uuid, stepIndex: Int, stepName: String, output: String?, now: Instant) {
        if (stepName == "post-entry" && failures < 2) {
            failures++
            throw SQLTransientConnectionException("HikariPool-1 - Connection is not available, request timed out after 30000ms")
        }
        store.saveResult(sagaId, stepIndex, stepName, output, now)
    }
}

private val approval = saga("APPROVAL") {
    step<String>("request") { execute { "REQ-7" }; compensate { }; logAs { it } }
    // Two minutes: NO_SIGNAL two minutes after the start, and a retry leaves time to try mark done ("yes", or not).
    awaitSignal<String>("await-approval", signal = "approval", timeout = 2.minutes) {
        onSignal { if (it != "yes") throw StepRejected("not approved: $it") }
        logAs { it }
    }
}

private val export = saga("EXPORT") {
    step<String>("build-report") { execute { "x".repeat(20_000) } }           // over maxDataBytes
}

private val invoice = saga("INVOICE") {
    step<String>("issue") { execute { "INV-2026-118" }; compensate { }; logAs { it } }
    onCompleted { if (firstTime("ledger", key)) error("ledger table locked") }
}

private val subscription = saga("SUBSCRIPTION") {
    step<String>("create-account") { execute { "ACC-9" }; compensate { }; logAs { it } }
    awaitSignal<String>("await-confirmation", signal = "confirmed", timeout = 24.hours) { logAs { it } }
}

private val payout = saga("PAYOUT") {
    step<String>("send-transfer") {
        // The bank remembers keys for 36 s only: the replay after backoff comes too late.
        idempotent(keyRetention = 36.seconds)
        execute { throw IOException("bank: read timeout") }
        compensate { }
        logAs { it }
    }
}

/*
 * A shipment, in the version deployed before a rollback: three steps. The demo's engine runs the version rolled back
 * to, which has two, and a saga v2 left stuck on its third step is shown and refused as such.
 */
private val shipmentV2 = saga("SHIPMENT") {
    step<String>("pack") { execute { "PK-5" }; compensate { }; logAs { it } }
    step<String>("print-label") { execute { "LBL-5" }; compensate { }; logAs { it } }
    step("notify-carrier") { execute { throw StepNotSent("carrier API: 502 Bad Gateway") } }
}

private val shipment = saga("SHIPMENT") {
    step<String>("pack") { execute { "PK-5" }; compensate { }; logAs { it } }
    step<String>("print-label") { execute { "LBL-5" }; compensate { }; logAs { it } }
}

public fun main() {
    val repository = InMemorySagaRepository()
    val transactions = InMemorySagaTransactions(repository)
    val definitions = listOf(reservation, onboarding, ledger, itemSetup, booking, approval, export, invoice, subscription, payout, shipment)
    val config = SagaConfig(maxAttempts = 1, settleDelay = Duration.ZERO, checkRetryDelay = 5.seconds)
    val engine = SagaEngine(transactions, DatabaseOutage(repository), definitions, KotlinxJsonSagaSerializer(), config)

    fun start(definition: SagaDefinition<Unit>, key: String, on: SagaEngine = engine) = runBlocking {
        val id = transactions.inTransaction { on.create(definition, key) }
        on.run(id, Clock.System.now() + 5.seconds)
    }
    start(reservation, "order:3034")                                         // CANNOT_TELL
    start(ledger, "ledger:2026-11-29")                                        // RECORD_FAILED, the database lost
    start(onboarding, "customer:5120")                                       // TOO_MANY_ATTEMPTS on step 7 of 10
    start(itemSetup, "item:3034257BF7194E4000001A85")                         // TOO_MANY_ATTEMPTS
    start(itemSetup, "item:3034257BF7194E4000001A86")                         // TOO_MANY_ATTEMPTS
    start(booking, "booking:77")                                              // a compensation stuck
    start(approval, "approval:5")                                             // NO_SIGNAL, after its 2-minute timeout
    start(export, "export:2026-11")                                           // OUTPUT_UNSTORABLE
    start(invoice, "invoice:118")                                             // HOOK_FAILED
    start(subscription, "customer:12")                                        // WAITING, for a day
    start(payout, "payout:31")                                                // KEY_EXPIRED, within a minute or so
    // TOO_MANY_ATTEMPTS on step 2, by the version before the rollback: this engine has no step 2 of SHIPMENT.
    val beforeRollback = SagaEngine(transactions, repository, listOf(shipmentV2), KotlinxJsonSagaSerializer(), config)
    start(shipmentV2, "shipment:5", on = beforeRollback)
    failedOnce.add("catalog/item:done")
    start(itemSetup, "item:done")                                             // COMPLETED

    // The recovery job, as an application runs it.
    CoroutineScope(Dispatchers.Default).launch {
        while (true) {
            delay(5.seconds)
            runCatching { engine.resumeDue() }
        }
    }

    println("The console: http://127.0.0.1:8089/admin/console")
    embeddedServer(CIO, host = "127.0.0.1", port = 8089) {
        routing {
            get("/") { call.respondRedirect("/admin/console") }
            route("/admin/console") { sagaConsole(engine, actor = { "demo-operator" }) }
        }
    }.start(wait = true)
}
