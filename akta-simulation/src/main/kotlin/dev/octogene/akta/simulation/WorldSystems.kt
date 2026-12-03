package dev.octogene.akta.simulation

import dev.octogene.akta.CheckResult
import dev.octogene.akta.Idempotency
import dev.octogene.akta.SagaContext
import dev.octogene.akta.SagaStep
import dev.octogene.akta.SagaTransactions
import dev.octogene.akta.SignalStep
import dev.octogene.akta.StepNotSent
import dev.octogene.akta.StepRejected
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.cancel
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.delay
import kotlinx.coroutines.job
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import kotlinx.serialization.Serializable
import java.io.IOException
import java.sql.SQLException
import java.sql.SQLTransientConnectionException
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.AtomicInteger
import kotlin.coroutines.AbstractCoroutineContextElement
import kotlin.coroutines.CoroutineContext
import kotlin.reflect.typeOf
import kotlin.time.Duration
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds

// The parts of a SagaWorld: the external systems and providers that record the truth, the steps that call them and
// fail at random, the database failing under the engine, and the pods that die.

/** A saga's input: the request, with a customer marked as personal data (it must never be logged). */
@Serializable
internal data class ItemRequest(val customer: String, val nonce: Long)

/** What an external system returns for a call: a step's output. */
@Serializable
internal data class Effect(val ref: String, val customer: String)

/** A payment provider's event: the outcome of the payment of an item. */
@Serializable
internal data class PaymentEvent(val paymentId: String, val succeeded: Boolean, val customer: String)

/** An invariant broken: by the saga of [key], or by the run as a whole when null. */
internal data class Violation(val key: String?, val what: String) {
    override fun toString() = if (key == null) what else "$key: $what"
}

/**
 * How often each thing goes wrong. A weight's first key, and a chance not taken, are the uneventful choice (see
 * [Dice]).
 */
internal object Odds {
    enum class Call { OK, REJECTED, NOT_SENT, LOST_REQUEST, LOST_RESPONSE, LOST_REFUSAL, OUTLIVES_LOCK, CRASH, JVM_ERROR }
    enum class Undo { OK, FAILS_BEFORE, FAILS_AFTER, CRASH }
    enum class Lookup { TRUTH, FAILS, CANNOT_TELL, CRASH }

    val call = mapOf(
        Call.OK to 70, Call.REJECTED to 3, Call.NOT_SENT to 8, Call.LOST_REQUEST to 5,
        Call.LOST_RESPONSE to 6, Call.LOST_REFUSAL to 3, Call.OUTLIVES_LOCK to 3, Call.CRASH to 5, Call.JVM_ERROR to 2,
    )
    val undo = mapOf(Undo.OK to 80, Undo.FAILS_BEFORE to 8, Undo.FAILS_AFTER to 7, Undo.CRASH to 5)
    val lookup = mapOf(Lookup.TRUTH to 80, Lookup.FAILS to 10, Lookup.CANNOT_TELL to 7, Lookup.CRASH to 3)

    /** A call or an undo that crashes or hits a client bug did its work first. */
    const val DONE_BEFORE_FAILING = 0.5
    const val HOOK_THROWS = 0.1
    const val ON_SIGNAL_THROWS = 0.08
    const val PAYMENT_DECLINED = 0.15

    /** Each way, for each transaction: rolled back, or committed but reported failed. */
    const val DATABASE_FAILS = 0.02

    const val CUSTOMER_CANCELS = 0.1
    const val EVENT_LOST = 0.1
    const val EVENT_DELIVERED_TWICE = 0.2
    const val RUN_AFTER_SIGNAL = 0.5

    /** The operator, on a compensation stuck with its effect gone, or on an onSignal that threw: rather than retry. */
    const val OPERATOR_RESOLVES_BY_HAND = 0.6

    /** The operator, on a step: markDone when applied, retry when not; rather than abort. */
    const val OPERATOR_CONTINUES = 0.7

    /**
     * How far apart two machines' clocks may be: a fifth of the world's 1-second callLock, as a drift of a few
     * seconds next to the default 35-second one, which docs/operations/timing.md calls harmless.
     */
    val MAX_CLOCK_SKEW = 200.milliseconds
}

/** What the parts of a world share: its [dice], and what they note as the run goes. Thread-safe. */
internal class WorldContext(val dice: Dice) {
    val violations = ConcurrentLinkedQueue<Violation>()
    val counters = ConcurrentHashMap<String, AtomicInteger>()

    fun violation(key: String?, what: String) {
        violations += Violation(key, what)
    }

    /** Counts [what], for the run's summary. */
    fun count(what: String) {
        counters.computeIfAbsent(what) { AtomicInteger() }.incrementAndGet()
    }

    suspend fun pause() = delay(dice.millis(5))

    /**
     * The pod dies during this call. The call dies with it: its step stays IN_PROGRESS until its lock
     * expires. The pod is cancelled too: its other calls in flight end and are recorded (the engine
     * finishes a call it started), and it starts nothing new.
     */
    suspend fun crash(): Nothing {
        count("pod crashes")
        currentCoroutineContext()[Pod]!!.job.cancel()
        throw SimulatedCrash()
    }
}

/** The coroutine of a pod (or of a request): a crash cancels all of it. */
private class Pod(val job: Job) : AbstractCoroutineContextElement(Pod) {
    companion object Key : CoroutineContext.Key<Pod>
}

/** The process dies: a fatal JVM error, which the engine never catches. Caught where the pod ends. */
private class SimulatedCrash : VirtualMachineError("simulated crash: the pod died")

/** Runs [block] as a pod, in its own coroutine. A crash ends the pod, not the run. */
internal fun CoroutineScope.launchPod(block: suspend () -> Unit) = launch {
    withContext(Pod(coroutineContext.job)) {
        try {
            block()
        } catch (_: SimulatedCrash) {
            // The pod is gone; what it left IN_PROGRESS is for the others to recover.
        }
    }
}

/** A database failure injected by [FlakyTransactions]. */
private class InjectedDatabaseFailure(message: String) : SQLException(message)

/** A hook's failure, in a transaction it rolled back. */
internal class HookFailure(key: String) : IllegalStateException("hook failed for $key")

/**
 * A failure of the database, which the engine must survive: one injected by [FlakyTransactions], or a connection the
 * pool could not give in time (SagaStressIT's pool can be far smaller than its pods need).
 */
internal fun Throwable.isDatabaseFailure() = generateSequence(this) { it.cause }.any { it is InjectedDatabaseFailure || it is SQLTransientConnectionException }

/** No connection to be had in time: the pool is exhausted. */
internal fun Throwable.isPoolExhausted() = generateSequence(this) { it.cause }.any { it is SQLTransientConnectionException }

/**
 * The database failing under the engine: a transaction is rolled back after doing its work, or
 * commits but reports an error (the connection drops before the acknowledgement).
 */
internal class FlakyTransactions(private val inner: SagaTransactions, private val world: WorldContext) : SagaTransactions {
    override suspend fun <T> inTransaction(block: () -> T): T {
        val result = inner.inTransaction {
            val result = block()
            if (world.dice.chance(Odds.DATABASE_FAILS, "database: rolled back")) fail("connection lost: rolled back")
            result
        }
        if (world.dice.chance(Odds.DATABASE_FAILS, "database: commit reported failed")) fail("connection lost after commit")
        return result
    }

    private fun fail(message: String): Nothing {
        world.count("database failures: $message")
        throw InjectedDatabaseFailure(message)
    }
}

/**
 * An external system. It knows what is really applied, for each item: the truth the invariants are checked against.
 * With [keys], it accepts an idempotency key: a request with a key it remembers returns the first result, applying
 * nothing. Without [undoable], what it applied stays (a notification): its step has nothing to undo.
 *
 * Applying an item twice is the one violation it sees itself, as it happens.
 */
internal class ExternalSystem(val name: String, val keys: Boolean, val undoable: Boolean, private val world: WorldContext) {
    private val refused = HashSet<String>()
    private val applied = HashMap<String, Effect>()
    private val remembered = HashMap<String, Effect>()
    private var counter = 0

    @Synchronized
    fun apply(key: String, request: ItemRequest, idempotencyKey: String? = null): Effect {
        if (keys) remembered[checkNotNull(idempotencyKey)]?.let { return it }
        applied[key]?.let { world.violation(key, "$name applied a second time (already ${it.ref}): duplicate") }
        return Effect("$name-${++counter}", request.customer).also {
            applied[key] = it
            refused -= key
            if (keys) remembered[idempotencyKey!!] = it
        }
    }

    @Synchronized
    fun remove(key: String) {
        applied.remove(key)
    }

    @Synchronized
    fun remembers(idempotencyKey: String) = keys && idempotencyKey in remembered

    @Synchronized
    fun lookup(key: String): Effect? = applied[key]

    /** A refusal the system keeps a record of: a check finds it. */
    @Synchronized
    fun refuse(key: String) {
        if (key !in applied) refused += key
    }

    @Synchronized
    fun refuses(key: String) = key in refused

    /** About 1 item in 25 has a lookup that always throws: its check can never answer. */
    fun lookupBroken(key: String) = Math.floorMod("$name/$key".hashCode(), 25) == 0
}

/**
 * A step calling [system], failing at random. It also checks that it sees the output of the [previous] call, as the
 * system holds it.
 */
internal class ChaosStep(
    val system: ExternalSystem,
    private val previous: ChaosStep?,
    private val world: WorldContext,
    private val callLock: Duration,
) : SagaStep<ItemRequest, Effect> {
    override val name = system.name
    override val outputType = typeOf<Effect>()
    override val compensates = system.undoable

    // A short window (3 calls' locks): retries after crashes and slow calls sometimes outlive it.
    override val idempotency = if (system.keys) Idempotency(keyRetention = 3.seconds) else null

    private val dice get() = world.dice

    private fun apply(ctx: SagaContext<ItemRequest>) =
        system.apply(ctx.key, ctx.input, if (system.keys) ctx.idempotencyKey else null)

    override fun describe(output: Effect) = output.ref // never the customer

    override suspend fun execute(ctx: SagaContext<ItemRequest>): Effect {
        previous?.let {
            val seen = ctx.result(it.ref)
            val truth = it.system.lookup(ctx.key)
            if (seen != truth) world.violation(ctx.key, "$name saw ${it.name}=$seen, but the system has $truth")
        }
        world.pause()
        return when (dice.pick(Odds.call, "${ctx.key} calls $name")) {
            Odds.Call.OK -> apply(ctx).also { world.pause() }
            // A service that remembers the key answers a replay with its first result: never a refusal.
            Odds.Call.REJECTED -> if (system.remembers(ctx.idempotencyKey)) apply(ctx) else throw StepRejected("refused")
            Odds.Call.NOT_SENT -> throw StepNotSent("connection refused")
            // A message PostgreSQL would refuse (U+0000), and a character cut in two by a truncation.
            Odds.Call.LOST_REQUEST -> throw IOException("read timeout (request lost, not applied) \u0000 " + "😀".repeat(1200))
            Odds.Call.LOST_RESPONSE -> {
                apply(ctx)
                world.pause()
                throw IOException("read timeout (applied)")
            }
            // Refused, and recorded there; but the answer is lost. A check finds the refusal. With keys, a replay
            // is simply a new call.
            Odds.Call.LOST_REFUSAL -> {
                if (!system.keys) system.refuse(ctx.key)
                throw IOException("read timeout (refused)")
            }
            Odds.Call.OUTLIVES_LOCK -> apply(ctx).also { delay(callLock + 200.milliseconds) }
            Odds.Call.CRASH -> {
                if (dice.chance(Odds.DONE_BEFORE_FAILING, "${ctx.key}: $name applied before the crash")) apply(ctx)
                world.crash()
            }
            // A JVM Error, not an Exception (a TODO() or an assertion in a client), applied or not.
            Odds.Call.JVM_ERROR -> {
                if (dice.chance(Odds.DONE_BEFORE_FAILING, "${ctx.key}: $name applied before the error")) apply(ctx)
                throw NotImplementedError("client bug")
            }
        }
    }

    override suspend fun compensate(ctx: SagaContext<ItemRequest>, own: Effect?) {
        world.pause()
        when (dice.pick(Odds.undo, "${ctx.key} undoes $name")) {
            Odds.Undo.OK -> system.remove(ctx.key)
            Odds.Undo.FAILS_BEFORE -> throw IOException("undo failed (nothing done)")
            Odds.Undo.FAILS_AFTER -> {
                system.remove(ctx.key)
                throw IOException("undo failed (after removing)")
            }
            Odds.Undo.CRASH -> {
                if (dice.chance(Odds.DONE_BEFORE_FAILING, "${ctx.key}: $name removed before the crash")) system.remove(ctx.key)
                world.crash()
            }
        }
    }

    override suspend fun check(ctx: SagaContext<ItemRequest>): CheckResult<Effect> {
        world.pause()
        if (system.lookupBroken(ctx.key)) throw IOException("lookup broken for ${ctx.key}")
        return when (dice.pick(Odds.lookup, "${ctx.key} checks $name")) {
            Odds.Lookup.TRUTH -> system.lookup(ctx.key)?.let { CheckResult.Done(it) }
                ?: if (system.refuses(ctx.key)) throw StepRejected("found refused") else CheckResult.NotDone
            Odds.Lookup.FAILS -> throw IOException("lookup unavailable \u0000")
            Odds.Lookup.CANNOT_TELL -> CheckResult.CannotTell
            Odds.Lookup.CRASH -> world.crash()
        }
    }
}

/** The provider of a kind of event: it decides each item once, which its events report (see SagaWorld's listener). */
internal class EventProvider(private val prefix: String, private val dice: Dice) {
    private val decided = HashMap<String, PaymentEvent>()
    private var counter = 0

    /** Decides the event of [key] the first time: null when it was already decided. */
    @Synchronized
    fun decide(key: String, customer: String): PaymentEvent? {
        if (key in decided) return null
        val succeeded = !dice.chance(Odds.PAYMENT_DECLINED, "$key: $prefix declined")
        return PaymentEvent("$prefix-${++counter}", succeeded, customer).also { decided[key] = it }
    }

    @Synchronized
    fun lookup(key: String): PaymentEvent? = decided[key]
}

/**
 * Waits for an event. At its timeout, asks the provider (which fails like any lookup). The event of an item comes
 * once [ready]: when what it follows was done.
 */
internal class EventWait(
    override val signal: String,
    val ready: (key: String) -> Boolean,
    private val world: WorldContext,
) : SignalStep<ItemRequest, PaymentEvent> {
    val provider = EventProvider(signal, world.dice)
    override val name = "await-$signal"
    override val timeout = 1500.milliseconds
    override val checksOnTimeout = true
    override val outputType = typeOf<PaymentEvent>()
    override fun describe(output: PaymentEvent) = output.paymentId // never the customer

    override fun accept(ctx: SagaContext<ItemRequest>, value: PaymentEvent) {
        if (world.dice.chance(Odds.ON_SIGNAL_THROWS, "${ctx.key}: onSignal throws")) error("onSignal failed for ${ctx.key}")
        if (!value.succeeded) throw StepRejected("$signal ${value.paymentId} declined")
    }

    override suspend fun check(ctx: SagaContext<ItemRequest>): CheckResult<PaymentEvent> {
        world.pause()
        return when (world.dice.pick(Odds.lookup, "${ctx.key} checks $signal")) {
            Odds.Lookup.TRUTH -> provider.lookup(ctx.key)?.let { CheckResult.Done(it) } ?: CheckResult.NotDone
            Odds.Lookup.FAILS -> throw IOException("$signal lookup unavailable")
            Odds.Lookup.CANNOT_TELL -> CheckResult.CannotTell
            Odds.Lookup.CRASH -> world.crash()
        }
    }
}

/** A saga type of the world: its steps in order, and how often a request creates one (relative to the others). */
internal class SagaType(val name: String, val weight: Int, val steps: List<SagaStep<ItemRequest, *>>) {
    /** The steps calling a system. */
    val calls = steps.filterIsInstance<ChaosStep>()

    /** The steps waiting for an event. */
    val waits = steps.filterIsInstance<EventWait>()
}

/** A step of a saga type, as declared: see [call] and [waitFor]. */
internal sealed interface StepSpec

private class CallSpec(val system: String, val keys: Boolean, val final: Boolean) : StepSpec

private class WaitSpec(val signal: String, val after: String?) : StepSpec

/** A step calling a system of its own: with [keys], one that accepts idempotency keys; when [final], one never undone. */
internal fun call(system: String, keys: Boolean = false, final: Boolean = false): StepSpec = CallSpec(system, keys, final)

/** A step waiting for an event, which its provider sends once the call [after] is applied (at once without it). */
internal fun waitFor(signal: String, after: String? = null): StepSpec = WaitSpec(signal, after)

/** The saga type [name] with [steps], in order. Each call checks that it sees the output of the call before it. */
internal fun sagaType(name: String, weight: Int, world: WorldContext, callLock: Duration, vararg steps: StepSpec): SagaType {
    val built = mutableListOf<SagaStep<ItemRequest, *>>()
    fun calls() = built.filterIsInstance<ChaosStep>()
    for (spec in steps) {
        built += when (spec) {
            is CallSpec -> ChaosStep(ExternalSystem(spec.system, spec.keys, undoable = !spec.final, world), calls().lastOrNull(), world, callLock)
            is WaitSpec -> {
                val system = spec.after?.let { after -> calls().single { it.name == after }.system }
                EventWait(spec.signal, ready = { key -> system == null || system.lookup(key) != null }, world)
            }
        }
    }
    return SagaType(name, weight, built)
}
