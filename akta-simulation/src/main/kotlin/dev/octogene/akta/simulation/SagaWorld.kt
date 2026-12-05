package dev.octogene.akta.simulation

import dev.octogene.akta.KotlinxJsonSagaSerializer
import dev.octogene.akta.OutputNeed
import dev.octogene.akta.SagaConfig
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
import dev.octogene.akta.StepProgress
import dev.octogene.akta.StepResultRecord
import dev.octogene.akta.StuckCursor
import dev.octogene.akta.StuckReason
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Semaphore
import kotlinx.coroutines.withTimeoutOrNull
import kotlinx.serialization.json.Json
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.CopyOnWriteArrayList
import kotlin.coroutines.cancellation.CancellationException
import kotlin.reflect.typeOf
import kotlin.time.Clock
import kotlin.time.Duration
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds
import kotlin.uuid.Uuid

/**
 * The store under a [SagaWorld]: the engine's tables, and the item table its hooks write. In memory for
 * SagaSimulation, PostgreSQL for SagaStressIT.
 */
interface WorldDatabase {
    /** The engine's transactions, also the requests' business ones: the items written in one roll back with it. */
    val transactions: SagaTransactions

    /**
     * Whether transactions run one at a time, each committed before the next begins: then the world sees them in
     * commit order, and checks the invariants of each one ([StepInvariants]). True in memory on one thread.
     */
    val inOrder: Boolean get() = false

    /** The repository of one engine: each pod has its own. */
    fun repository(): SagaRepository

    /** In a transaction of [transactions]: the item a saga is created for, PENDING. */
    fun insertItem(key: String)

    /** In a transaction of [transactions]: a hook's business change, the item's new [status], one more hook run. */
    fun hookRan(key: String, status: String)

    /** Which of [ids] are RUNNING: the sagas the providers may send events to. */
    fun running(ids: List<Uuid>): Set<Uuid>

    /** How many of [ids] are unfinished. */
    fun unfinished(ids: List<Uuid>): Int

    // At the end of a run, for the checks.
    fun sagas(ids: List<Uuid>): List<SagaRecord>
    fun stepResults(id: Uuid): List<StepResultRecord>
    fun history(id: Uuid): List<SagaLogEntry>
    fun items(): Map<String, Item>
}

/** A row of the item table. */
data class Item(val status: String, val hookRuns: Int = 0)

/**
 * Many sagas, several pods resuming them, an operator resolving the stuck ones from what the external systems hold,
 * a listener delivering providers' events (early, late, twice or never), customers cancelling, and everything failing
 * at random: rejections, requests not sent, lost requests and responses, calls outliving their lock, failing checks
 * and compensations, throwing hooks and onSignal, database failures, and pods dying mid-call (see WorldSystems.kt,
 * and [Odds] for how often).
 *
 * Every choice comes from [choices]. Run on one thread in virtual time and in memory ([SagaSimulation]), the same
 * choices replay the same run exactly; run on several threads against PostgreSQL (SagaStressIT), it explores the
 * database's interleavings too, and a seed reproduces the mix of failures, not the run.
 *
 * The external systems record the truth: what was really applied. At the end, every invariant is checked against it
 * ([result], [Invariants]). A new failure, step shape or invariant added here is covered by both.
 */
class SagaWorld(
    choices: Choices,
    private val sagaCount: Int,
    private val podCount: Int,
    private val db: WorldDatabase,
) {
    private val world = WorldContext(Dice(choices))
    private val dice = world.dice

    private val config = SagaConfig(
        callLock = 1.seconds,
        settleDelay = 500.milliseconds,
        checkRetryDelay = 100.milliseconds,
        maxAttempts = 4,
        maxBackoff = 200.milliseconds,
        resumeFailureDelay = 300.milliseconds,
    )

    /** Every event the listeners were told about, from every engine. */
    private val reported = ConcurrentLinkedQueue<SagaEvent>()

    /** A saga created by a request. */
    private class Created(val id: Uuid, val type: String, val key: String, val request: ItemRequest)

    /** The sagas created so far, in order. */
    private val created = CopyOnWriteArrayList<Created>()

    private val ids get() = created.map { it.id }

    private fun keyOf(id: Uuid) = created.firstOrNull { it.id == id }?.key ?: id.toString()

    // ---- The saga types ---------------------------------------------------------------------------

    private fun type(name: String, weight: Int, vararg steps: StepSpec) = sagaType(name, weight, world, config.callLock, *steps)

    /** The first type is the one a calm script creates (see [ScriptedChoices]). */
    private val types = listOf(
        type("ITEM_SETUP", weight = 35, call("stock"), call("booking", keys = true), call("promo")), // booking: replayed, never checked
        type("ITEM_EXIT", weight = 15, call("unstock"), call("archive")), // new: the previous version does not know it
        type("ITEM_PAY", weight = 20, call("charge"), waitFor("payment", after = "charge"), call("ship")),
        type("ITEM_NOTIFY", weight = 15, call("notify", final = true), call("label")), // a refusal of label: nothing to undo, then onFailed
        type("ITEM_APPROVE", weight = 15, waitFor("approval"), call("grant"), waitFor("receipt", after = "grant")),
    ).associateBy { it.name }

    /**
     * The types pod-1 knows: it runs the previous version, from before ITEM_EXIT (a rolling deploy). It leaves those
     * sagas to the other pods.
     */
    private val previousVersionTypes = types.keys - "ITEM_EXIT"

    /** The business change of the hooks, in the engine's transaction; throws sometimes, after writing. */
    private fun hook(key: String, status: String) {
        db.hookRan(key, status)
        if (dice.chance(Odds.HOOK_THROWS, "$key: the hook throws")) throw HookFailure(key)
    }

    private val definitions = types.mapValues { (name, type) ->
        SagaDefinition(name, typeOf<ItemRequest>(), type.steps, onCompleted = { hook(key, "DONE") }, onFailed = { hook(key, "FAILED") })
    }

    private val serializer = KotlinxJsonSagaSerializer()

    /** The invariants of each committed transaction, and the engine's branches it went through: see [inOrder]. */
    private val stepInvariants = StepInvariants(config.maxAttempts) { type, index ->
        definitions[type]?.steps?.getOrNull(index) is EventWait
    }

    /** What the transactions open so far wrote, for [stepInvariants] once they commit. */
    private val writes = mutableListOf<Write>()

    /** The engines' and the requests' transactions: handed to [stepInvariants] as they commit, when in order. */
    private val transactions: SagaTransactions = if (!db.inOrder) {
        db.transactions
    } else {
        object : SagaTransactions {
            override suspend fun <T> inTransaction(block: () -> T): T {
                writes.clear()
                val result = try {
                    db.transactions.inTransaction(block)
                } catch (e: Throwable) {
                    writes.clear()        // rolled back: nothing was written
                    throw e
                }
                stepInvariants.committed(writes.toList())
                writes.clear()
                return result
            }
        }
    }

    // ---- The run ------------------------------------------------------------------------------------

    /**
     * Runs the sagas until every one has finished, or [timeLimit] has passed on [clock]'s dispatcher: true if they
     * all finished. Then call [result].
     */
    suspend fun simulate(clock: Clock, timeLimit: Duration): Boolean = coroutineScope {
        // Each machine reads its own clock (see skewed); the time limit is [clock]'s.
        val requestsClock = skewed(clock, "the requests' pod")
        val requests = launch { requests(requestsClock) }
        val workers = (1..podCount).map { n ->
            val known = if (n == 1 && podCount > 1) previousVersionTypes else types.keys
            val podClock = skewed(clock, "pod-$n")
            launch { restarting { pod(newEngine(podClock, known)) } }
        } + skewed(clock, "the operator's pod").let { operatorClock ->
            launch { restarting { operator(newEngine(operatorClock)) } }
        } + skewed(clock, "the listener's pod").let { listenerClock ->
            launch { listener(newEngine(listenerClock), listenerClock) }
        }
        val done = withTimeoutOrNull(timeLimit) {
            requests.join()
            while (whilePoolExhausted { db.unfinished(ids) } + (sagaCount - created.size) > 0) delay(200)
        }
        workers.forEach { it.cancelAndJoin() }
        done != null
    }

    /**
     * The clock of a [machine]: [clock], off by up to [Odds.MAX_CLOCK_SKEW] either way, as NTP keeps machines only
     * roughly in step. Locks are compared with times other pods wrote, so a pod ahead sees them expire early.
     */
    private fun skewed(clock: Clock, machine: String): Clock {
        val skew = dice.millis(Odds.MAX_CLOCK_SKEW.inWholeMilliseconds.toInt()).milliseconds
        if (skew == Duration.ZERO) return clock
        val offset = if (dice.chance(0.5, "$machine's clock is behind")) -skew else skew
        return object : Clock {
            override fun now() = clock.now() + offset
        }
    }

    /** Every invariant checked, once [simulate] has returned [finished]. */
    fun result(finished: Boolean): SimulationResult {
        val sagas = db.sagas(ids)
        val log = ids.flatMap { db.history(it) }
        val items = db.items()
        val problems = buildList {
            if (!finished) add(Violation(null, "Not every saga finished in time:\n${stateHistogram(sagas)}"))
            // A violation raised in a polling loop is raised at every tick: once is enough.
            addAll(world.violations.distinct())
            addAll(Invariants(sagaCount, types, db, ::keyOf).check(sagas, log, items, reported))
            addAll(stepInvariants.violations.distinct())
        }
        return SimulationResult(
            problems.map { it.toString() } + histories(problems), shapes(log), summary(sagas, log), dice.events,
            branches = if (db.inOrder) stepInvariants.branches else emptyMap(),
        ) { trace(sagas, log, items) }
    }

    /** An engine as deployed in one pod: [known] are the saga types its version knows. */
    private fun newEngine(clock: Clock, known: Set<String> = types.keys): SagaEngine {
        val repository = db.repository().let { if (db.inOrder) RecordingRepository(it, writes) else it }
        return SagaEngine(
            FlakyTransactions(transactions, world), repository, definitions.filterKeys { it in known }.values.toList(),
            serializer, config, clock = clock, listeners = listOf(SagaListener { reported += it }),
        )
    }

    /** Runs [body] in a pod; when the pod crashes, starts a new one, until cancelled. */
    private suspend fun restarting(body: suspend () -> Unit) = coroutineScope {
        while (isActive) {
            launchPod { body() }.join()
        }
    }

    /**
     * Runs [block], which calls the engine. A database failure is expected (see [isDatabaseFailure]), and a hook's
     * when [hooksMayFail]: it goes to [onExpected]. Any other exception is the engine's: a violation, "[what]: the
     * exception", of the saga [key]. Returns null on an exception.
     */
    private suspend fun <T : Any> expectingOnlyDatabaseFailures(
        key: String?,
        what: String,
        hooksMayFail: Boolean = false,
        onExpected: (Exception) -> Unit = {},
        block: suspend () -> T,
    ): T? = try {
        block()
    } catch (e: CancellationException) {
        throw e
    } catch (e: Exception) {
        if (e.isPoolExhausted()) world.count("database: no connection in time")
        if (e.isDatabaseFailure() || (hooksMayFail && e is HookFailure)) onExpected(e) else world.violation(key, "$what: $e")
        null
    }

    /**
     * The world's own use of the database (a request, the listener's query, the wait for the end), retried while the
     * pool has no connection to give, as an HTTP client or a Kafka consumer would.
     */
    private suspend fun <T> whilePoolExhausted(block: suspend () -> T): T {
        while (true) {
            try {
                return block()
            } catch (e: Exception) {
                if (!e.isPoolExhausted()) throw e
                world.count("database: no connection in time (the world's)")
                delay(50)
            }
        }
    }

    /** Runs [block] as a pod of its own: a crash ends [block] only. */
    private suspend fun inOwnPod(key: String, what: String, block: suspend () -> Unit) = coroutineScope {
        launchPod { expectingOnlyDatabaseFailures(key, "$what failed", hooksMayFail = true) { block() } }.join()
    }

    // ---- The actors ---------------------------------------------------------------------------------

    /** HTTP requests: create the item and its saga in one transaction, then run inline briefly. */
    private suspend fun requests(clock: Clock) = coroutineScope {
        val engine = newEngine(clock)
        val permits = Semaphore(16)
        repeat(sagaCount) { i ->
            permits.acquire()
            launch {
                try {
                    val type = dice.pick(types.mapValues { it.value.weight }, "saga $i")
                    val key = "$type-$i"
                    val request = ItemRequest("PII-customer-$i", dice.millis(1_000_000))
                    val id = whilePoolExhausted {
                        transactions.inTransaction {
                            db.insertItem(key)
                            engine.create(definitions.getValue(type), key, request)
                        }
                    }
                    created += Created(id, type, key, request)
                    launchPod {
                        expectingOnlyDatabaseFailures(key, "the request failed", hooksMayFail = true) {
                            engine.run(id, clock.now() + dice.millis(100).milliseconds)
                        }
                    }.join()
                    if (dice.chance(Odds.CUSTOMER_CANCELS, "$key: the customer will cancel")) launch { customerCancels(engine, id, key) }
                } finally {
                    permits.release()
                }
            }
            delay(dice.millis(20))
        }
    }

    /**
     * The Kafka listener of the events. A provider decides an item's event once what it follows was done; the event
     * then arrives after a random delay (often after the step's timeout, sometimes before the step waits), twice, or
     * never.
     */
    private suspend fun listener(engine: SagaEngine, clock: Clock): Unit = coroutineScope {
        while (true) {
            val sagas = created.filter { types.getValue(it.type).waits.isNotEmpty() }
            val running = whilePoolExhausted { db.running(sagas.map { it.id }) }
            for (saga in sagas.filter { it.id in running }) {
                val (id, key) = saga.id to saga.key
                for (wait in types.getValue(saga.type).waits) {
                    if (!wait.ready(key)) continue // nothing charged: no payment
                    val event = wait.provider.decide(key, saga.request.customer) ?: continue
                    if (dice.chance(Odds.EVENT_LOST, "$key: ${wait.signal} lost")) {
                        world.count("events lost")
                        continue
                    }
                    repeat(if (dice.chance(Odds.EVENT_DELIVERED_TWICE, "$key: ${wait.signal} delivered twice")) 2 else 1) {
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
                if (!e.isDatabaseFailure()) {
                    world.violation(key, "the signal failed: $e")
                    return
                }
                world.count("events: failed (database)")
                delay(dice.millis(50))
                continue
            }
            world.count("events: ${result::class.simpleName}")
            if (result is SignalResult.Delivered && dice.chance(Odds.RUN_AFTER_SIGNAL, "$key: run after $signal")) {
                inOwnPod(key, "the run after the signal") { engine.run(id, clock.now() + 100.milliseconds) }
            }
            return
        }
    }

    /** A customer who cancels at a random moment, and tries again when it fails. */
    private suspend fun customerCancels(engine: SagaEngine, id: Uuid, key: String) {
        delay(dice.millis(3000))
        repeat(3) {
            var outcome = "crashed"
            inOwnPod(key, "the cancel") {
                outcome = try {
                    engine.cancel(id, "customer cancelled", "customer")
                    "cancelled"
                } catch (e: IllegalArgumentException) {
                    if (!e.message.orEmpty().contains("is finished") && !e.message.orEmpty().contains("is finishing")) throw e
                    "too late"
                } catch (_: HookFailure) {
                    "failed (hook)" // rolled back: try again
                } catch (e: Exception) {
                    if (!e.isDatabaseFailure()) throw e
                    "failed (database)"
                }
            }
            world.count("cancellations: $outcome")
            if (!outcome.startsWith("failed")) return
            delay(dice.millis(200))
        }
    }

    /** A pod's recovery job. */
    private suspend fun pod(engine: SagaEngine) {
        while (true) {
            // When the batch query itself fails, a job runner logs it and tries again on its next tick.
            expectingOnlyDatabaseFailures(null, "resumeDue failed") {
                val result = engine.resumeDue(limit = 20, budgetPerSaga = 5.seconds, concurrency = 8)
                // A hook may throw as a claim ends the saga (nothing left to undo): postponed, then RESUME_FAILING.
                result.failures.filterValues { !it.isDatabaseFailure() && it !is HookFailure }
                    .forEach { (id, e) -> world.violation(keyOf(id), "resumeDue failed: $e") }
            }
            delay(20)
        }
    }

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

    /** What the operator can do to a stuck saga. */
    private enum class Action(private val label: String) {
        RETRY("retry"),
        RETRY_WITH_NEW_KEY("retry(newKey)"),
        MARK_COMPENSATED("markCompensated"),
        MARK_DONE("markDone"),
        ABORT_APPLIED("abort(applied)"),
        ABORT("abort"),
        ;

        override fun toString() = label
    }

    /** A human: looks at stuck sagas and resolves them from what the external systems really hold. */
    private suspend fun operator(engine: SagaEngine) {
        while (true) {
            for (saga in expectingOnlyDatabaseFailures(null, "findStuck failed") { allStuck(engine) }.orEmpty()) {
                val key = saga.key
                if (saga.stuckReason == null || saga.stuckAt == null) world.violation(key, "stuck without a reason")
                world.count("stuck: ${saga.stuckReason}")
                val step = definitions.getValue(saga.type).steps[saga.stepIndex]
                // The truth: what the step's system holds, or for a wait what its provider decided.
                val truth = when (step) {
                    is ChaosStep -> step.system.lookup(key)
                    else -> (step as EventWait).provider.lookup(key)
                }
                val action = decide(saga, step, truth)
                world.count("operator: $action")
                // A hook that throws inside the manual action rolls it back: still stuck, tried again later.
                val failed = { e: Exception -> world.count(if (e is HookFailure) "operator: failed (hook)" else "operator: failed (database)") }
                expectingOnlyDatabaseFailures(key, "$action failed", hooksMayFail = true, onExpected = failed) {
                    perform(engine, saga.id, action, truth)
                }
            }
            delay(100)
        }
    }

    /** What a human would do with a stuck [saga], knowing what its current [step]'s system or provider holds: [truth]. */
    private fun decide(saga: SagaRecord, step: SagaStep<ItemRequest, *>, truth: Any?): Action {
        val (state, key) = saga.state to saga.key
        return when {
            // Every step is done or undone: only the hook is left, which retry runs again.
            state == SagaState.FINISHING -> Action.RETRY
            // An undo's key may be forgotten: effect gone → undone by hand; still there → a fresh key.
            state == SagaState.COMPENSATING && saga.stuckReason == StuckReason.KEY_EXPIRED ->
                if (truth == null) Action.MARK_COMPENSATED else Action.RETRY_WITH_NEW_KEY
            // A compensation stuck while its effect is already gone (removed, then the undo failed): done by hand.
            state == SagaState.COMPENSATING ->
                if (truth == null && dice.chance(Odds.OPERATOR_RESOLVES_BY_HAND, "$key: operator")) Action.MARK_COMPENSATED else Action.RETRY
            truth is PaymentEvent && !truth.succeeded -> Action.ABORT // declined: the saga gives up
            // onSignal threw on a signal: kept, and used by retry once "fixed".
            step is EventWait && saga.stuckReason == StuckReason.RECORD_FAILED &&
                dice.chance(Odds.OPERATOR_RESOLVES_BY_HAND, "$key: operator") -> Action.RETRY
            // The key may be forgotten: not applied → a fresh key; applied → as any applied step, below.
            saga.stuckReason == StuckReason.KEY_EXPIRED && truth == null -> Action.RETRY_WITH_NEW_KEY
            truth != null -> if (dice.chance(Odds.OPERATOR_CONTINUES, "$key: operator")) Action.MARK_DONE else Action.ABORT_APPLIED
            else -> if (dice.chance(Odds.OPERATOR_CONTINUES, "$key: operator")) Action.RETRY else Action.ABORT
        }
    }

    private suspend fun perform(engine: SagaEngine, id: Uuid, action: Action, truth: Any?) {
        val json = when (truth) {
            is Effect -> Json.encodeToString(truth)
            is PaymentEvent -> Json.encodeToString(truth)
            else -> null
        }
        when (action) {
            Action.RETRY -> engine.retry(id, "operator")
            Action.RETRY_WITH_NEW_KEY -> engine.retry(id, "operator", newKey = true)
            Action.MARK_COMPENSATED -> engine.markCompensated(id, "operator")
            // As the console does: a value only where the step takes one (none when a signal is kept).
            Action.MARK_DONE -> {
                val value = json.takeIf { markDoneTakesValue(engine, id) }
                try {
                    engine.markDone(id, value, "operator")
                } catch (e: IllegalArgumentException) {
                    // The page said a value was needed, then the signal arrived: refused, as the console's form would
                    // be, since the engine never replaces a signal it received. Done without a value next time.
                    if (value == null || "keeps the signal" !in e.message.orEmpty()) throw e
                    world.count("operator: refused (the signal arrived meanwhile)")
                }
            }
            Action.ABORT_APPLIED -> engine.abort(id, "operator", currentStepApplied = true, output = json)
            Action.ABORT -> engine.abort(id, "operator", currentStepApplied = false)
        }
    }

    // Whether markDone takes a value on the saga's current step, as its page says: not when a signal is kept.
    private suspend fun markDoneTakesValue(engine: SagaEngine, id: Uuid): Boolean =
        engine.detail(id, historyLimit = 1)?.steps?.firstOrNull { it.progress == StepProgress.CURRENT }?.output?.markDone != OutputNeed.NONE

    // ---- The report ---------------------------------------------------------------------------------

    companion object {
        /**
         * The shapes every run of 300 sagas reaches, which SagaStressIT requires: per run of 300, about 36 errors with a
         * NUL, 15 checks that find a refusal and 11 bugs in onSignal, so that a run without one is about 1 in 50,000.
         * Not "a step with nothing to undo": about 4 per run, missing in 2% of them. The in-memory hunts require it
         * (see SagaSimulationTest), with every shape.
         */
        val commonShapes = setOf("a check that finds a refusal", "a bug in onSignal", "an error with a NUL")
    }

    /** To investigate a failed run: the history of the first sagas that broke an invariant. */
    private fun histories(problems: List<Violation>) = problems.mapNotNull { it.key }.distinct()
        .mapNotNull { key -> created.firstOrNull { it.key == key } }.take(2)
        .map { saga ->
            "History of ${saga.key}:\n" + db.history(saga.id).joinToString("\n") {
                "  ${it.at} ${it.stepIndex} ${it.event} ${it.actor ?: ""} ${it.detail?.take(150)}"
            }
        }

    /**
     * The shapes the runs must reach between them, or the invariants checked prove little. Those in [commonShapes]
     * come in every run of a few hundred sagas; the others are rarer.
     */
    private fun shapes(log: List<SagaLogEntry>): Map<String, Int> = mapOf(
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

    /** Everything that happened, in order, with each saga id replaced by its key: ids are the only random part. */
    private fun trace(sagas: List<SagaRecord>, log: List<SagaLogEntry>, items: Map<String, Item>): String {
        val keys = created.associate { it.id.toString() to it.key }
        fun String.keyed() = keys.entries.fold(this) { text, (id, key) -> text.replace(id, key) }
        return buildString {
            log.forEach { appendLine("${keyOf(it.sagaId)} ${it.at} ${it.stepIndex} ${it.event} ${it.actor} ${it.detail?.keyed()}") }
            sagas.forEach { appendLine("${it.key} ${it.state} ${it.stepStatus} ${it.lastError?.keyed()}") }
            appendLine(items.toSortedMap())
        }
    }

    private fun stateHistogram(sagas: List<SagaRecord>) = sagas.groupBy { it.state to it.stepStatus }
        .entries.joinToString("\n") { (k, v) -> "  ${k.first} / ${k.second}: ${v.size} (e.g. ${v.first().lastError?.take(100)})" }

    private fun summary(sagas: List<SagaRecord>, log: List<SagaLogEntry>) = buildString {
        appendLine("Sagas:\n${stateHistogram(sagas)}")
        world.counters.toSortedMap().forEach { (what, n) -> appendLine("  %-40s %6d".format(what, n.get())) }
        val checksFailing = log.filter { it.detail.orEmpty().startsWith("Check keeps failing") }.distinctBy { it.sagaId }.size
        appendLine("  %-40s %6d".format("sagas stuck by a check that kept failing", checksFailing))
        appendLine("Events:")
        log.groupingBy { it.event }.eachCount().entries.sortedByDescending { it.value }
            .forEach { (event, n) -> appendLine("  %-40s %6d".format(event, n)) }
    }
}
