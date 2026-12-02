package dev.octogene.akta.simulation

import dev.octogene.akta.CheckResult
import dev.octogene.akta.Idempotency
import dev.octogene.akta.KotlinxJsonSagaSerializer
import dev.octogene.akta.OutputNeed
import dev.octogene.akta.SagaConfig
import dev.octogene.akta.SagaContext
import dev.octogene.akta.SagaDefinition
import dev.octogene.akta.SagaEngine
import dev.octogene.akta.SagaEvent
import dev.octogene.akta.SagaEvents
import dev.octogene.akta.SagaListener
import dev.octogene.akta.SagaLogEntry
import dev.octogene.akta.SagaRecord
import dev.octogene.akta.SagaRepository
import dev.octogene.akta.SagaState
import dev.octogene.akta.SagaStep
import dev.octogene.akta.SagaTransactions
import dev.octogene.akta.SignalResult
import dev.octogene.akta.SignalStep
import dev.octogene.akta.StepNotSent
import dev.octogene.akta.StepProgress
import dev.octogene.akta.StepRejected
import dev.octogene.akta.StepStatus
import dev.octogene.akta.StuckCursor
import dev.octogene.akta.StuckReason
import dev.octogene.akta.memory.InMemorySagaRepository
import dev.octogene.akta.memory.InMemorySagaTransactions
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.cancel
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.delay
import kotlinx.coroutines.isActive
import kotlinx.coroutines.job
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Semaphore
import kotlinx.coroutines.test.TestScope
import kotlinx.coroutines.test.runTest
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeoutOrNull
import kotlinx.serialization.Serializable
import kotlinx.serialization.json.Json
import java.io.IOException
import java.sql.SQLException
import kotlin.coroutines.AbstractCoroutineContextElement
import kotlin.coroutines.CoroutineContext
import kotlin.coroutines.cancellation.CancellationException
import kotlin.math.roundToInt
import kotlin.random.Random
import kotlin.reflect.typeOf
import kotlin.time.Clock
import kotlin.time.Duration
import kotlin.time.Duration.Companion.hours
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.minutes
import kotlin.time.Duration.Companion.seconds
import kotlin.time.Instant
import kotlin.uuid.Uuid

/** Where every choice of a simulation comes from: the same choices, the same run. */
internal fun interface Choices {
    /** A number in `0 until bound`. */
    fun next(bound: Int): Int
}

/** Choices drawn from a seeded [Random]: a seed replays its run exactly. */
internal class SeededChoices(seed: Long) : Choices {
    private val random = Random(seed)

    override fun next(bound: Int) = random.nextInt(bound)
}

/**
 * Choices read from [script], then 0 once it is used up. 0 is the uneventful choice everywhere (see [Dice]), so a
 * shorter script, or smaller numbers in it, is a calmer run: what a property test shrinks a failure towards.
 */
internal class ScriptedChoices(private val script: List<Int>) : Choices {
    var used = 0
        private set

    override fun next(bound: Int) = if (used < script.size) Math.floorMod(script[used++], bound) else 0
}

/**
 * The simulation's decisions, from [choices]. A 0 drawn means: nothing happens, no delay, the first option. Each other
 * decision is noted in [events], in order: what a failing run went through, in words.
 */
internal class Dice(private val choices: Choices) {
    val events = mutableListOf<String>()

    /** True with probability [p]: then [what] happened. */
    fun chance(p: Double, what: String): Boolean =
        (choices.next(1000) >= 1000 - (p * 1000).roundToInt()).also { if (it) events += what }

    fun millis(max: Int): Long = choices.next(max + 1).toLong()

    /** Picks a key with probability proportional to its weight; the first key is the uneventful one. */
    fun <T> pick(weights: Map<T, Int>, what: String): T {
        var n = choices.next(weights.values.sum())
        for ((value, weight) in weights) {
            n -= weight
            if (n < 0) return value.also { if (it != weights.keys.first()) events += "$what: $it" }
        }
        error("unreachable")
    }
}

/** What a run of [SagaSimulation] found. */
internal class SimulationResult(
    /** Invariants broken, with the history of the first sagas that broke them. Empty when the run is correct. */
    val problems: List<String>,
    /** Everything that happened, saga ids replaced by keys: two runs with the same choices have the same trace. */
    val trace: String,
    /** How often each shape of interest was reached (see [SagaSimulation.shapes]). */
    val shapes: Map<String, Int>,
    val summary: String,
    /** Every decision of the run but the uneventful ones, in order (see [Dice.events]). */
    val events: List<String>,
)

/**
 * The world of SagaStressIT, in memory, on one thread and in virtual time: many sagas, several pods resuming them,
 * an operator resolving the stuck ones from what the external systems hold, a listener delivering providers' events
 * (early, late, twice or never), customers cancelling, and everything failing at random: rejections, requests not
 * sent, lost requests and responses, calls outliving their lock, failing checks and compensations, throwing hooks
 * and onSignal, database failures, and pods dying mid-call.
 *
 * Every choice comes from [choices], and nothing else varies: coroutines run on a single-threaded test dispatcher, and
 * time is the dispatcher's virtual time. So the same choices replay the same run, exactly, in a fraction of a
 * second: a seed that breaks an invariant can be replayed and debugged, and a property test can shrink a failing
 * script. Transactions never interleave here (each is a plain block on the only thread), unlike PostgreSQL's: the
 * interleavings explored are those between transactions and around calls, where the engine's claim, call and record
 * cycle can race. SagaStressIT keeps covering the real database.
 *
 * The external systems record the truth: what was really applied. At the end, every invariant is checked against it.
 */
internal class SagaSimulation(
    choices: Choices,
    private val sagaCount: Int,
    private val podCount: Int,
    /** How long the sagas have, in virtual time, to finish. */
    private val timeLimit: Duration = 6.hours,
) {
    private val dice = Dice(choices)

    private val config = SagaConfig(
        callLock = 1.seconds,
        settleDelay = 500.milliseconds,
        checkRetryDelay = 100.milliseconds,
        maxAttempts = 4,
        maxBackoff = 200.milliseconds,
        resumeFailureDelay = 300.milliseconds,
    )

    private val violations = mutableListOf<String>()
    private val counters = sortedMapOf<String, Int>()
    private fun count(what: String) = counters.merge(what, 1, Int::plus)

    /** Every event the listeners were told about, from every engine. */
    private val reported = mutableListOf<SagaEvent>()

    private val repository = InMemorySagaRepository()
    private val database = InMemorySagaTransactions(repository)

    /** The sagas created so far, in order: (id, type, key). */
    private val created = mutableListOf<Triple<Uuid, String, String>>()

    // ---- The business data -------------------------------------------------------------------------

    /** The item table of SagaStressIT: written by the hooks, in the engine's transactions. */
    private data class Item(val status: String, val hookRuns: Int = 0)

    private var items = HashMap<String, Item>()

    /** The database's transactions, the items included: a block that throws leaves both as they were. */
    private inner class WithItems(private val inner: SagaTransactions) : SagaTransactions {
        override suspend fun <T> inTransaction(block: () -> T): T = inner.inTransaction {
            val before = HashMap(items)
            try {
                block()
            } catch (e: Throwable) {
                items = before
                throw e
            }
        }
    }

    private val business = WithItems(database)

    // ---- The simulated world ----------------------------------------------------------------------

    /** A saga's input: the request, with a customer marked as personal data (it must never be logged). */
    @Serializable
    data class ItemRequest(val customer: String, val nonce: Long)

    /** What an external system returns for a call: a step's output. */
    @Serializable
    data class Effect(val ref: String, val customer: String)

    /**
     * An external system. It knows what is really applied, for each item. With [keys], it accepts an
     * idempotency key: a request with a key it remembers returns the first result, applying nothing.
     * Without [undoable], what it applied stays (a notification): its step has nothing to undo.
     */
    private inner class ExternalSystem(val name: String, val keys: Boolean = false, val undoable: Boolean = true) {
        private val refused = HashSet<String>()
        private val applied = HashMap<String, Effect>()
        private val remembered = HashMap<String, Effect>()
        private var counter = 0

        fun apply(key: String, request: ItemRequest, idempotencyKey: String? = null): Effect {
            if (keys) remembered[checkNotNull(idempotencyKey)]?.let { return it }
            applied[key]?.let { violations += "$key: $name applied a second time (already ${it.ref}): duplicate" }
            return Effect("$name-${++counter}", request.customer).also {
                applied[key] = it
                refused -= key
                if (keys) remembered[idempotencyKey!!] = it
            }
        }

        fun remove(key: String) {
            applied.remove(key)
        }

        fun remembers(idempotencyKey: String) = keys && idempotencyKey in remembered

        fun lookup(key: String): Effect? = applied[key]

        /** A refusal the system keeps a record of: a check finds it. */
        fun refuse(key: String) {
            if (key !in applied) refused += key
        }

        fun refuses(key: String) = key in refused
    }

    /** The coroutine of a pod (or of a request): a crash cancels all of it. */
    private class Pod(val job: Job) : AbstractCoroutineContextElement(Pod) {
        companion object Key : CoroutineContext.Key<Pod>
    }

    /** The process dies: a fatal JVM error, which the engine never catches. Caught where the pod ends. */
    private class SimulatedCrash : VirtualMachineError("simulated crash: the pod died")

    /**
     * The pod dies during this call. The call dies with it: its step stays IN_PROGRESS until its lock
     * expires. The pod is cancelled too: its other calls in flight end and are recorded (the engine
     * finishes a call it started), and it starts nothing new.
     */
    private suspend fun crash(): Nothing {
        count("pod crashes")
        currentCoroutineContext()[Pod]!!.job.cancel()
        throw SimulatedCrash()
    }

    /** Runs [block] as a pod, in its own coroutine. A crash ends the pod, not the run. */
    private fun CoroutineScope.launchPod(block: suspend () -> Unit) = launch {
        withContext(Pod(coroutineContext.job)) {
            try {
                block()
            } catch (_: SimulatedCrash) {
                // The pod is gone; what it left IN_PROGRESS is for the others to recover.
            }
        }
    }

    private suspend fun pause() = delay(dice.millis(5))

    private enum class Call { OK, REJECTED, NOT_SENT, LOST_REQUEST, LOST_RESPONSE, LOST_REFUSAL, OUTLIVES_LOCK, CRASH, JVM_ERROR }
    private enum class Undo { OK, FAILS_BEFORE, FAILS_AFTER, CRASH }
    private enum class Lookup { TRUTH, FAILS, CANNOT_TELL, CRASH }

    private val callWeights = mapOf(
        Call.OK to 70, Call.REJECTED to 3, Call.NOT_SENT to 8, Call.LOST_REQUEST to 5,
        Call.LOST_RESPONSE to 6, Call.LOST_REFUSAL to 3, Call.OUTLIVES_LOCK to 3, Call.CRASH to 5, Call.JVM_ERROR to 2,
    )
    private val undoWeights = mapOf(Undo.OK to 80, Undo.FAILS_BEFORE to 8, Undo.FAILS_AFTER to 7, Undo.CRASH to 5)
    private val lookupWeights = mapOf(Lookup.TRUTH to 80, Lookup.FAILS to 10, Lookup.CANNOT_TELL to 7, Lookup.CRASH to 3)
    private val hookFailure = 0.1
    private val onSignalFailure = 0.08
    private val dbFailure = 0.02

    /** About 1 item in 25 per system has a lookup that always throws: its check can never answer. */
    private fun lookupBroken(system: ExternalSystem, key: String) = Math.floorMod("${system.name}/$key".hashCode(), 25) == 0

    /** A step calling [system]. It also checks that it sees the output of the previous step. */
    private inner class ChaosStep(val system: ExternalSystem, private val previous: ChaosStep?) : SagaStep<ItemRequest, Effect> {
        override val name = system.name
        override val outputType = typeOf<Effect>()
        override val compensates = system.undoable

        // A short window (3 calls' locks): retries after crashes and slow calls sometimes outlive it.
        override val idempotency = if (system.keys) Idempotency(keyRetention = 3.seconds) else null

        private fun apply(ctx: SagaContext<ItemRequest>) =
            system.apply(ctx.key, ctx.input, if (system.keys) ctx.idempotencyKey else null)

        override fun describe(output: Effect) = output.ref // never the customer

        override suspend fun execute(ctx: SagaContext<ItemRequest>): Effect {
            previous?.let {
                val seen = ctx.result(it.ref)
                val truth = it.system.lookup(ctx.key)
                if (seen != truth) violations += "${ctx.key}: $name saw ${it.name}=$seen, but the system has $truth"
            }
            pause()
            return when (dice.pick(callWeights, "${ctx.key} calls $name")) {
                Call.OK -> apply(ctx).also { pause() }
                // A service that remembers the key answers a replay with its first result: never a refusal.
                Call.REJECTED -> if (system.remembers(ctx.idempotencyKey)) apply(ctx) else throw StepRejected("refused")
                Call.NOT_SENT -> throw StepNotSent("connection refused")
                // A message PostgreSQL would refuse (U+0000), and a character cut in two by a truncation.
                Call.LOST_REQUEST -> throw IOException("read timeout (request lost, not applied) \u0000 " + "\uD83D\uDE00".repeat(1200))
                Call.LOST_RESPONSE -> {
                    apply(ctx)
                    pause()
                    throw IOException("read timeout (applied)")
                }
                // Refused, and recorded there; but the answer is lost. A check finds the refusal. With keys, a replay
                // is simply a new call.
                Call.LOST_REFUSAL -> {
                    if (!system.keys) system.refuse(ctx.key)
                    throw IOException("read timeout (refused)")
                }
                Call.OUTLIVES_LOCK -> apply(ctx).also { delay(config.callLock + 200.milliseconds) }
                Call.CRASH -> {
                    if (dice.chance(0.5, "${ctx.key}: $name applied before the crash")) apply(ctx)
                    crash()
                }
                // A JVM Error, not an Exception (a TODO() or an assertion in a client), applied or not.
                Call.JVM_ERROR -> {
                    if (dice.chance(0.5, "${ctx.key}: $name applied before the error")) apply(ctx)
                    throw NotImplementedError("client bug")
                }
            }
        }

        override suspend fun compensate(ctx: SagaContext<ItemRequest>, own: Effect?) {
            pause()
            when (dice.pick(undoWeights, "${ctx.key} undoes $name")) {
                Undo.OK -> system.remove(ctx.key)
                Undo.FAILS_BEFORE -> throw IOException("undo failed (nothing done)")
                Undo.FAILS_AFTER -> {
                    system.remove(ctx.key)
                    throw IOException("undo failed (after removing)")
                }
                Undo.CRASH -> {
                    if (dice.chance(0.5, "${ctx.key}: $name removed before the crash")) system.remove(ctx.key)
                    crash()
                }
            }
        }

        override suspend fun check(ctx: SagaContext<ItemRequest>): CheckResult<Effect> {
            pause()
            if (lookupBroken(system, ctx.key)) throw IOException("lookup broken for ${ctx.key}")
            return when (dice.pick(lookupWeights, "${ctx.key} checks $name")) {
                Lookup.TRUTH -> system.lookup(ctx.key)?.let { CheckResult.Done(it) }
                    ?: if (system.refuses(ctx.key)) throw StepRejected("found refused") else CheckResult.NotDone
                Lookup.FAILS -> throw IOException("lookup unavailable \u0000")
                Lookup.CANNOT_TELL -> CheckResult.CannotTell
                Lookup.CRASH -> crash()
            }
        }
    }

    /**
     * Steps calling one system each; each step checks the reference of the one before it. A name ending with `+keys`
     * is a system that accepts idempotency keys; with `+final`, one whose effect is not undone.
     */
    private fun chain(vararg systems: String) =
        systems.map { ExternalSystem(it.substringBefore('+'), keys = it.endsWith("+keys"), undoable = !it.endsWith("+final")) }
            .fold(emptyList<ChaosStep>()) { acc, s -> acc + ChaosStep(s, acc.lastOrNull()) }

    /** The first type is the one a calm script creates (see [ScriptedChoices]). */
    private val stepsByType = linkedMapOf(
        "ITEM_SETUP" to chain("stock", "booking+keys", "promo"), // booking: replayed, never checked
        "ITEM_EXIT" to chain("unstock", "archive"), // the type an old pod does not know (rolling deploy)
        "ITEM_PAY" to chain("charge", "ship"), // with a wait for the payment between them
        "ITEM_NOTIFY" to chain("notify+final", "label"), // a refusal of label: nothing to undo, then onFailed
        "ITEM_APPROVE" to chain("grant"), // between two waits: the first and the last step are signals
    )
    private val typeWeights = mapOf("ITEM_SETUP" to 35, "ITEM_EXIT" to 15, "ITEM_PAY" to 20, "ITEM_NOTIFY" to 15, "ITEM_APPROVE" to 15)

    /** A payment provider's event: the outcome of the payment of an item. */
    @Serializable
    data class PaymentEvent(val paymentId: String, val succeeded: Boolean, val customer: String)

    /** The provider of a kind of event: it decides each item once; its events say so (see [listener]). */
    private inner class EventProvider(private val prefix: String) {
        private val decided = HashMap<String, PaymentEvent>()
        private var counter = 0

        /** Decides the event of [key] the first time: null when it was already decided. */
        fun decide(key: String, customer: String): PaymentEvent? {
            if (key in decided) return null
            return PaymentEvent("$prefix-${++counter}", succeeded = !dice.chance(0.15, "$key: $prefix declined"), customer).also { decided[key] = it }
        }

        fun lookup(key: String): PaymentEvent? = decided[key]
    }

    /**
     * Waits for an event. At its timeout, asks the provider (which fails like any lookup). The event of an item comes
     * once [ready]: when what it follows was done.
     */
    private inner class EventWait(override val signal: String, val ready: (key: String) -> Boolean) : SignalStep<ItemRequest, PaymentEvent> {
        val provider = EventProvider(signal)
        override val name = "await-$signal"
        override val timeout = 1500.milliseconds
        override val checksOnTimeout = true
        override val outputType = typeOf<PaymentEvent>()
        override fun describe(output: PaymentEvent) = output.paymentId // never the customer

        override fun accept(ctx: SagaContext<ItemRequest>, value: PaymentEvent) {
            if (dice.chance(onSignalFailure, "${ctx.key}: onSignal throws")) error("onSignal failed for ${ctx.key}")
            if (!value.succeeded) throw StepRejected("$signal ${value.paymentId} declined")
        }

        override suspend fun check(ctx: SagaContext<ItemRequest>): CheckResult<PaymentEvent> {
            pause()
            return when (dice.pick(lookupWeights, "${ctx.key} checks $signal")) {
                Lookup.TRUTH -> provider.lookup(ctx.key)?.let { CheckResult.Done(it) } ?: CheckResult.NotDone
                Lookup.FAILS -> throw IOException("$signal lookup unavailable")
                Lookup.CANNOT_TELL -> CheckResult.CannotTell
                Lookup.CRASH -> crash()
            }
        }
    }

    private fun applied(type: String): (String) -> Boolean = { key -> stepsByType.getValue(type).first().system.lookup(key) != null }

    /** The waits of each saga type that has some. */
    private val waitsByType = linkedMapOf(
        "ITEM_PAY" to listOf(EventWait("payment", ready = applied("ITEM_PAY"))),
        "ITEM_APPROVE" to listOf(EventWait("approval", ready = { true }), EventWait("receipt", ready = applied("ITEM_APPROVE"))),
    )

    /** The steps of a saga type: those calling systems, and its waits. */
    private fun stepsOf(type: String): List<SagaStep<ItemRequest, *>> {
        val calls = stepsByType.getValue(type)
        val waits = waitsByType[type].orEmpty()
        return when (type) {
            "ITEM_PAY" -> listOf(calls[0], waits[0], calls[1])
            "ITEM_APPROVE" -> listOf(waits[0], calls[0], waits[1])
            else -> calls
        }
    }

    /** The business change of the hooks, in the engine's transaction; throws sometimes, after writing. */
    private fun hook(key: String, status: String) {
        val item = items.getValue(key)
        items[key] = item.copy(status = status, hookRuns = item.hookRuns + 1)
        if (dice.chance(hookFailure, "$key: the hook throws")) error("hook failed for $key")
    }

    private val definitions = stepsByType.keys.associateWith { type ->
        SagaDefinition(type, typeOf<ItemRequest>(), stepsOf(type), onCompleted = { hook(key, "DONE") }, onFailed = { hook(key, "FAILED") })
    }

    private val serializer = KotlinxJsonSagaSerializer()

    /** A database failure injected by [FlakyTransactions]. */
    private class InjectedDatabaseFailure(message: String) : SQLException(message)

    /** A hook's failure, in a transaction it rolled back. */
    private fun Throwable.isHook() = this is IllegalStateException && message.orEmpty().startsWith("hook failed")

    private fun Throwable.isInjected() = generateSequence(this) { it.cause }.any { it is InjectedDatabaseFailure }

    /**
     * The database failing under the engine: a transaction is rolled back after doing its work, or
     * commits but reports an error (the connection drops before the acknowledgement).
     */
    private inner class FlakyTransactions(private val inner: SagaTransactions) : SagaTransactions {
        override suspend fun <T> inTransaction(block: () -> T): T {
            val result = inner.inTransaction {
                val result = block()
                if (dice.chance(dbFailure, "database: rolled back")) fail("connection lost: rolled back")
                result
            }
            if (dice.chance(dbFailure, "database: commit reported failed")) fail("connection lost after commit")
            return result
        }

        private fun fail(message: String): Nothing {
            count("database failures: $message")
            throw InjectedDatabaseFailure(message)
        }
    }

    // ---- The run ------------------------------------------------------------------------------------

    /** Runs the simulation to its end, and checks every invariant. */
    fun run(): SimulationResult {
        var finished = false
        runTest(timeout = 5.minutes) {
            val start = Instant.parse("2026-01-01T00:00:00Z")
            // The dispatcher's virtual time: delays and withTimeout move it, and only they do.
            val clock = object : Clock {
                override fun now() = start + testScheduler.currentTime.milliseconds
            }
            finished = simulate(clock)
        }
        if (!finished) violations += "Not every saga finished within $timeLimit of virtual time:\n${stateHistogram()}"
        return SimulationResult(checkInvariants(), trace(), shapes(), summary(), dice.events.toList())
    }

    /** An engine as deployed in one pod: [types] are the saga types its version knows. */
    private fun newEngine(clock: Clock, types: Set<String> = stepsByType.keys) = SagaEngine(
        FlakyTransactions(business), repository, definitions.filterKeys { it in types }.values.toList(), serializer, config,
        clock = clock, listeners = listOf(SagaListener { reported += it }),
    )

    private suspend fun TestScope.simulate(clock: Clock): Boolean = coroutineScope {
        val requests = launch { requests(clock) }
        // pod-1 runs the previous version, which does not know ITEM_EXIT yet.
        val workers = (1..podCount).map { n ->
            val types = if (n == 1 && podCount > 1) setOf("ITEM_SETUP") else stepsByType.keys
            launch { restarting { pod(newEngine(clock, types)) } }
        } +
            launch { restarting { operator(newEngine(clock)) } } +
            launch { listener(newEngine(clock), clock) }
        val done = withTimeoutOrNull(timeLimit) {
            requests.join()
            while (unfinished() > 0) delay(200)
        }
        workers.forEach { it.cancelAndJoin() }
        done != null
    }

    /** Runs [body] in a pod; when the pod crashes, starts a new one, until cancelled. */
    private suspend fun restarting(body: suspend () -> Unit) = coroutineScope {
        while (isActive) {
            launchPod { body() }.join()
        }
    }

    /** HTTP requests: create the item and its saga in one transaction, then run inline briefly. */
    private suspend fun requests(clock: Clock) = coroutineScope {
        val engine = newEngine(clock)
        val permits = Semaphore(16)
        repeat(sagaCount) { i ->
            permits.acquire()
            launch {
                try {
                    val type = dice.pick(typeWeights, "saga $i")
                    val key = "$type-$i"
                    val id = business.inTransaction {
                        items[key] = Item("PENDING")
                        engine.create(definitions.getValue(type), key, ItemRequest("PII-customer-$i", dice.millis(1_000_000)))
                    }
                    created += Triple(id, type, key)
                    val request = launchPod {
                        try {
                            engine.run(id, clock.now() + dice.millis(100).milliseconds)
                        } catch (e: CancellationException) {
                            throw e
                        } catch (e: Exception) {
                            if (!e.isInjected() && !e.isHook()) violations += "$key: the request failed: $e"
                        }
                    }
                    request.join()
                    if (dice.chance(0.1, "$key: the customer will cancel")) launch { customerCancels(engine, id, key) }
                } finally {
                    permits.release()
                }
            }
            delay(dice.millis(20))
        }
    }

    /** Runs [block] as a pod of its own: a crash ends [block] only. Errors other than injected ones are violations. */
    private suspend fun inOwnPod(what: String, block: suspend () -> Unit) = coroutineScope {
        launchPod {
            try {
                block()
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                if (!e.isInjected() && !e.isHook()) violations += "$what failed: $e"
            }
        }.join()
    }

    /**
     * The Kafka listener of the events. A provider decides an item's event once what it follows was done; the event
     * then arrives after a random delay (often after the step's timeout, sometimes before the step waits), twice, or
     * never.
     */
    private suspend fun listener(engine: SagaEngine, clock: Clock): Unit = coroutineScope {
        while (true) {
            for ((id, type, key) in created.toList()) {
                val waits = waitsByType[type] ?: continue
                val saga = repository.find(id) ?: continue
                if (saga.state != SagaState.RUNNING) continue
                val input = Json.decodeFromString<ItemRequest>(saga.input!!)
                for (wait in waits) {
                    if (!wait.ready(key)) continue // nothing charged: no payment
                    val event = wait.provider.decide(key, input.customer) ?: continue
                    if (dice.chance(0.1, "$key: ${wait.signal} lost")) {
                        count("events lost")
                        continue
                    }
                    repeat(if (dice.chance(0.2, "$key: ${wait.signal} delivered twice")) 2 else 1) {
                        val after = dice.millis(2000)
                        launch {
                            delay(after)
                            deliver(engine, id, key, wait.signal, event, clock)
                        }
                    }
                }
            }
            delay(30)
        }
    }

    /** Delivers one event: redelivered while the database fails, as Kafka does until the offset is committed. */
    private suspend fun deliver(engine: SagaEngine, id: Uuid, key: String, signal: String, event: PaymentEvent, clock: Clock) {
        while (true) {
            val result = try {
                engine.signal(id, signal, event)
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                if (!e.isInjected()) return run { violations += "$key: the signal failed: $e" }
                count("events: failed (database)")
                delay(dice.millis(50))
                continue
            }
            count("events: ${result::class.simpleName}")
            if (result is SignalResult.Delivered && dice.chance(0.5, "$key: run after $signal")) {
                inOwnPod("$key: the run after the signal") { engine.run(id, clock.now() + 100.milliseconds) }
            }
            return
        }
    }

    /** A customer who cancels at a random moment, and tries again when it fails. */
    private suspend fun customerCancels(engine: SagaEngine, id: Uuid, key: String) {
        delay(dice.millis(3000))
        repeat(3) {
            var outcome = "crashed"
            inOwnPod("$key: the cancel") {
                outcome = try {
                    engine.cancel(id, "customer cancelled", "customer")
                    "cancelled"
                } catch (e: IllegalArgumentException) {
                    if (!e.message.orEmpty().contains("is finished") && !e.message.orEmpty().contains("is finishing")) throw e
                    "too late"
                } catch (e: IllegalStateException) {
                    if (!e.isHook()) throw e
                    "failed (hook)" // rolled back: try again
                } catch (e: Exception) {
                    if (!e.isInjected()) throw e
                    "failed (database)"
                }
            }
            count("cancellations: $outcome")
            if (!outcome.startsWith("failed")) return
            delay(dice.millis(200))
        }
    }

    /** A pod's recovery job. */
    private suspend fun pod(engine: SagaEngine) {
        while (true) {
            try {
                val result = engine.resumeDue(limit = 20, budgetPerSaga = 5.seconds, concurrency = 8)
                // A hook may throw as a claim ends the saga (nothing left to undo): postponed, then RESUME_FAILING.
                result.failures.filterValues { !it.isInjected() && !it.isHook() }
                    .forEach { (id, e) -> violations += "${keyOf(id)}: resumeDue failed: $e" }
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                // The batch query itself failed: a job runner logs it and tries again on its next tick.
                if (!e.isInjected()) violations += "resumeDue failed: $e"
            }
            delay(20)
        }
    }

    // Whether markDone takes a value on the saga's current step, as its page says: not when a signal is kept.
    private suspend fun markDoneTakesValue(engine: SagaEngine, id: Uuid): Boolean =
        engine.detail(id, historyLimit = 1)?.steps?.firstOrNull { it.progress == StepProgress.CURRENT }?.output?.markDone != OutputNeed.NONE

    /** Every stuck saga, paged through as an admin screen does; in the order of their keys, which does not vary. */
    private suspend fun allStuck(engine: SagaEngine): List<SagaRecord> {
        val all = mutableListOf<SagaRecord>()
        var page = engine.findStuck(limit = 20)
        while (true) {
            all += page
            if (page.size < 20) break
            page = engine.findStuck(limit = 20, after = StuckCursor.after(page.last()))
        }
        return all.sortedBy { it.key }
    }

    /** A human: looks at stuck sagas and resolves them from what the external systems really hold. */
    private suspend fun operator(engine: SagaEngine) {
        while (true) {
            val stuck = try {
                allStuck(engine)
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                if (!e.isInjected()) violations += "findStuck failed: $e"
                emptyList()
            }
            for (saga in stuck) {
                val (id, state, key) = Triple(saga.id, saga.state, saga.key)
                if (saga.stuckReason == null || saga.stuckAt == null) violations += "$key: stuck without a reason"
                count("stuck: ${saga.stuckReason}")
                val step = definitions.getValue(saga.type).steps[saga.stepIndex]
                // The truth: what the step's system holds, or for a wait what its provider decided.
                val (truth, json) = when (step) {
                    is ChaosStep -> step.system.lookup(key).let { it to it?.let { e -> Json.encodeToString(e) } }
                    else -> (step as EventWait).provider.lookup(key).let { it to it?.let { e -> Json.encodeToString(e) } }
                }
                val action = when {
                    // Every step is done or undone: only the hook is left, which retry runs again.
                    state == SagaState.FINISHING -> "retry"
                    // An undo's key may be forgotten: effect gone → undone by hand; still there → a fresh key.
                    state == SagaState.COMPENSATING && saga.stuckReason == StuckReason.KEY_EXPIRED ->
                        if (truth == null) "markCompensated" else "retry(newKey)"
                    // A compensation stuck while its effect is already gone (removed, then the undo failed): done by hand.
                    state == SagaState.COMPENSATING -> if (truth == null && dice.chance(0.6, "$key: operator")) "markCompensated" else "retry"
                    truth is PaymentEvent && !truth.succeeded -> "abort" // declined: the saga gives up
                    // onSignal threw on a signal: kept, and used by retry once "fixed".
                    step is EventWait && saga.stuckReason == StuckReason.RECORD_FAILED && dice.chance(0.6, "$key: operator") -> "retry"
                    // The key may be forgotten: not applied → a fresh key; applied → as any applied step, below.
                    saga.stuckReason == StuckReason.KEY_EXPIRED && truth == null -> "retry(newKey)"
                    truth != null -> if (dice.chance(0.7, "$key: operator")) "markDone" else "abort(applied)"
                    else -> if (dice.chance(0.7, "$key: operator")) "retry" else "abort"
                }
                count("operator: $action")
                try {
                    when (action) {
                        "retry" -> engine.retry(id, "operator")
                        "retry(newKey)" -> engine.retry(id, "operator", newKey = true)
                        "markCompensated" -> engine.markCompensated(id, "operator")
                        // As the console does: a value only where the step takes one (none when a signal is kept).
                        "markDone" -> engine.markDone(id, json.takeIf { markDoneTakesValue(engine, id) }, "operator")
                        "abort(applied)" -> engine.abort(id, "operator", currentStepApplied = true, output = json)
                        else -> engine.abort(id, "operator", currentStepApplied = false)
                    }
                } catch (e: CancellationException) {
                    throw e
                } catch (e: Exception) {
                    // Expected: a hook threw inside the manual action (rolled back, still stuck: try again later),
                    // or an injected database failure. Anything else is an engine error.
                    if (e.isHook()) {
                        count("operator: failed (hook)")
                    } else if (e.isInjected()) {
                        count("operator: failed (database)")
                    } else {
                        violations += "$key: $action failed: $e"
                    }
                }
            }
            delay(100)
        }
    }

    private fun sagas(): List<SagaRecord> = created.mapNotNull { repository.find(it.first) }

    private fun unfinished() = sagas().count { !it.state.isFinished } + (sagaCount - created.size)

    private fun keyOf(id: Uuid) = created.firstOrNull { it.first == id }?.third ?: id.toString()

    // ---- Invariants ---------------------------------------------------------------------------------

    private fun checkInvariants(): List<String> {
        val problems = violations.toMutableList()
        val rows = sagas()
        if (rows.size != sagaCount) problems += "expected $sagaCount sagas, found ${rows.size}"
        for (r in rows) {
            val item = items.getValue(r.key)
            // step name -> (output, compensated)
            val stored = repository.storedResults(r.id).associate { it.stepName to (it.output to (it.compensatedAt != null)) }
            val steps = stepsByType.getValue(r.type)
            val input = Json.decodeFromString<ItemRequest>(r.input!!)
            if (r.lockedUntil != null || r.stepStatus == StepStatus.IN_PROGRESS) {
                problems += "${r.key}: finished with a lock (${r.stepStatus})"
            }
            if (item.hookRuns != 1) problems += "${r.key}: hook ran ${item.hookRuns} times, expected exactly once"
            if (r.cancelRequestedAt != null && r.state != SagaState.FAILED) problems += "${r.key}: cancelled but ${r.state}"
            when (r.state) {
                SagaState.COMPLETED -> {
                    if (item.status != "DONE") problems += "${r.key}: COMPLETED but item is ${item.status}"
                    for (step in steps) {
                        val truth = step.system.lookup(r.key)
                        val (text, compensated) = stored[step.name] ?: (null to false)
                        val output = text?.let { Json.decodeFromString<Effect>(it) }
                        if (truth == null) problems += "${r.key}: COMPLETED but ${step.name} is not applied"
                        if (output != truth) problems += "${r.key}: stored ${step.name}=$output, system has $truth"
                        if (truth != null && truth.customer != input.customer) {
                            problems += "${r.key}: ${step.name} was applied for ${truth.customer}, the saga's input is ${input.customer}"
                        }
                        if (compensated) problems += "${r.key}: COMPLETED but ${step.name} is marked compensated"
                    }
                    for (wait in waitsByType[r.type].orEmpty()) {
                        val event = stored[wait.name]?.first?.let { Json.decodeFromString<PaymentEvent>(it) }
                        val truth = wait.provider.lookup(r.key)
                        if (event == null || event != truth || !event.succeeded) {
                            problems += "${r.key}: COMPLETED with ${wait.signal} $event, the provider has $truth"
                        }
                    }
                }
                SagaState.FAILED -> {
                    if (item.status != "FAILED") problems += "${r.key}: FAILED but item is ${item.status}"
                    for (step in steps.filter { it.system.undoable }) {
                        step.system.lookup(r.key)?.let { problems += "${r.key}: FAILED but ${step.name} is still applied ($it)" }
                    }
                    stored.filterValues { !it.second }.keys.forEach {
                        problems += "${r.key}: FAILED but the result of $it is not marked compensated"
                    }
                }
                else -> problems += "${r.key}: not finished (${r.state} / ${r.stepStatus})"
            }
        }

        val log = repository.log
        // Inputs and outputs may hold personal data: none of it may reach the history or the errors.
        val leaks = log.count { "PII-" in it.detail.orEmpty() } + rows.count { "PII-" in it.lastError.orEmpty() }
        if (leaks > 0) problems += "$leaks log entries or errors contain an input or output value (PII-)"

        val known = setOf(
            SagaEvents.CREATED, SagaEvents.LOCK_EXPIRED, SagaEvents.LATE_RESULT_IGNORED, SagaEvents.RECORD_FAILED,
            SagaEvents.RESUME_FAILED,
            SagaEvents.MANUAL_RETRY, SagaEvents.MANUAL_DONE, SagaEvents.MANUAL_ABORT, SagaEvents.MANUAL_COMPENSATED,
            SagaEvents.WAIT_STARTED, SagaEvents.WAIT_TIMED_OUT, SagaEvents.SIGNAL_RECEIVED, SagaEvents.CANCEL_REQUESTED,
            SagaEvents.KEY_EXPIRED, SagaEvents.FINISHED, SagaEvents.HOOK_FAILED, SagaEvents.CANCELLED, SagaEvents.NOT_CALLED,
            SagaEvents.NOTHING_TO_UNDO,
        )
        val outcome = Regex("(EXECUTE|CHECK|COMPENSATE):[A-Za-z]+")
        log.map { it.event }.distinct().filterNot { it in known || outcome.matches(it) }
            .forEach { problems += "unknown event in the log: $it" }

        // The listeners were told only what was committed: each event is a log entry, at most once. Except an
        // ignored signal that repeats the saga's latest entry: reported, but not written again (see SagaListener).
        // It must repeat an entry that was written: the same saga, step and detail, no later than it.
        // Matched on the detail too: virtual time stands still between two delays, so two events of a saga often
        // share an instant (an ignored repeat and the signal consumed, say).
        fun SagaLogEntry.id() = "$sagaId|$at|$stepIndex|$event|${detail?.take(SagaRepository.MAX_TEXT)}"
        val written = log.groupingBy { it.id() }.eachCount()
        val signalsWritten = log.filter { it.event == SagaEvents.SIGNAL_RECEIVED }
            .groupBy({ "${it.sagaId}|${it.stepIndex}|${it.detail}" }, { it.at })
        fun repeatsWritten(e: SagaEvent) =
            e.entry.event == SagaEvents.SIGNAL_RECEIVED && e.entry.detail.orEmpty().startsWith("ignored:") &&
                signalsWritten["${e.entry.sagaId}|${e.entry.stepIndex}|${e.entry.detail}"].orEmpty().any { it <= e.entry.at }
        reported.groupBy { it.entry.id() }.forEach { (key, events) ->
            val entries = written[key] ?: 0
            // Reported more often than written: the extra ones must be repeats (one may share its instant with the
            // entry it repeats).
            if (events.size > entries && !events.all(::repeatsWritten)) {
                problems += "${keyOf(events.first().entry.sagaId)}: reported ${events.size} times, but $entries log entries: $key"
            }
        }
        if (reported.any { "PII-" in it.entry.detail.orEmpty() }) problems += "a reported event contains a value (PII-)"
        if (reported.any { it.entry.event == SagaEvents.CREATED }) problems += "a creation was reported"

        val createdEvents = log.count { it.event == SagaEvents.CREATED }
        if (createdEvents != sagaCount) problems += "expected $sagaCount CREATED events, found $createdEvents"

        // To investigate a failed run: the history of the first sagas that broke an invariant.
        val histories = problems.mapNotNull { Regex("^(ITEM_[A-Z]+-[0-9]+):").find(it)?.groupValues?.get(1) }.distinct().take(2)
            .map { k ->
                val id = created.first { it.third == k }.first
                "History of $k:\n" + repository.history(id).joinToString("\n") {
                    "  ${it.at} ${it.stepIndex} ${it.event} ${it.actor ?: ""} ${it.detail?.take(150)}"
                }
            }
        return problems + histories
    }

    /** The shapes the runs must reach between them, or the invariants checked prove little. */
    private fun shapes(): Map<String, Int> {
        val log = repository.log
        return mapOf(
            "a check that finds a refusal" to log.count { it.event == "CHECK:Rejected" && "found refused" in it.detail.orEmpty() },
            "a step with nothing to undo" to log.count { it.event == SagaEvents.NOTHING_TO_UNDO && it.stepName == "notify" },
            "a bug in onSignal" to log.count { "onSignal failed" in it.detail.orEmpty() },
            "an error with a NUL" to log.count { "request lost, not applied" in it.detail.orEmpty() },
            "a lock expired" to log.count { it.event == SagaEvents.LOCK_EXPIRED },
            "a key expired" to log.count { it.event == SagaEvents.KEY_EXPIRED },
            "a late result ignored" to log.count { it.event == SagaEvents.LATE_RESULT_IGNORED },
            "a hook failed" to log.count { it.event == SagaEvents.HOOK_FAILED },
            "a cancellation" to log.count { it.event == SagaEvents.CANCEL_REQUESTED },
            "a cancellation that waited for a call" to log.count { it.event == SagaEvents.CANCELLED },
        )
    }

    /** Everything that happened, in order, with each saga id replaced by its key: ids are the only random part. */
    private fun trace(): String {
        val keys = created.associate { it.first.toString() to it.third }
        fun String.keyed() = keys.entries.fold(this) { text, (id, key) -> text.replace(id, key) }
        return buildString {
            repository.log.forEach { appendLine("${keyOf(it.sagaId)} ${it.at} ${it.stepIndex} ${it.event} ${it.actor} ${it.detail?.keyed()}") }
            sagas().forEach { appendLine("${it.key} ${it.state} ${it.stepStatus} ${it.lastError?.keyed()}") }
            appendLine(items.toSortedMap())
        }
    }

    private fun stateHistogram() = sagas().groupBy { it.state to it.stepStatus }
        .entries.joinToString("\n") { (k, v) -> "  ${k.first} / ${k.second}: ${v.size} (e.g. ${v.first().lastError?.take(100)})" }

    private fun summary() = buildString {
        appendLine("Sagas:\n${stateHistogram()}")
        counters.forEach { (what, n) -> appendLine("  %-40s %6d".format(what, n)) }
        appendLine("Events:")
        repository.log.groupingBy { it.event }.eachCount().entries.sortedByDescending { it.value }
            .forEach { (event, n) -> appendLine("  %-40s %6d".format(event, n)) }
    }
}
