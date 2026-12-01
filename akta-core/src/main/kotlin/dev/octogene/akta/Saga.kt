package dev.octogene.akta

import java.security.MessageDigest
import kotlin.reflect.KType
import kotlin.time.Duration
import kotlin.uuid.Uuid

/*
 * Public API for defining sagas.
 *
 * A saga is an ordered list of steps. Each step calls an external system. The engine records
 * where every saga stands and decides what to do next from the outcome of each step. It knows
 * nothing about the business meaning of the steps.
 *
 * A saga may carry an input of type I, given once to create and read by every step. Each step may
 * return an output of its own type O, stored with its result and read by the steps after it, by its
 * own compensation and by the hooks. Both are stored as text by the engine's SagaSerializer.
 */

/**
 * Thrown by a step to say "the external system refused, nothing was applied".
 * The engine undoes the previous steps (compensation).
 */
public class StepRejected(message: String, cause: Throwable? = null) : Exception(message, cause)

/**
 * Thrown by a step to say "the request never left" (connection refused, DNS failure,
 * connect timeout, rate limited…). The engine retries later, with no risk of a duplicate.
 */
public class StepNotSent(message: String, cause: Throwable? = null) : Exception(message, cause)

// Any other exception means the outcome is unknown: the call may have been applied, and is checked (or replayed).

/** A step's answer to "were you already done?", asked after an unknown outcome. */
public sealed interface CheckResult<out O> {
    /** The effect was found. [output] is what the call would have returned: it is stored as the step's output. */
    public data class Done<out O>(val output: O) : CheckResult<O>
    /** The effect was not found: the engine executes the step again. */
    public data object NotDone : CheckResult<Nothing>
    /** Cannot decide (no lookup available, several candidates…): a human must step in. */
    public data object CannotTell : CheckResult<Nothing>
}

/** Typed handle on a step, to read its output: `requireResult(hold)`. */
public class StepRef<out O>(public val name: String) {
    /** Two refs of the same step are equal: a step's name is unique in its saga. */
    override fun equals(other: Any?): Boolean = other is StepRef<*> && other.name == name
    override fun hashCode(): Int = name.hashCode()
    override fun toString(): String = "StepRef($name)"
}

/**
 * What a step sees: the saga's business key, its input, and the outputs of the steps done so far.
 *
 * Treat the input and the outputs as read-only: within one run of the saga, the steps that follow share the values
 * decoded, so a change one step makes to them would be seen by the next ones, and never stored.
 */
public class SagaContext<out I>(
    public val sagaId: Uuid,
    /** Business key given at creation, e.g. the id of the item being set up. */
    public val key: String,
    /** The input given at creation. Fixed for the whole life of the saga. */
    public val input: I,
    private val outputs: Map<String, Any?>,
) {
    /** Output of [step], or null if it has not completed (or was compensated). */
    @Suppress("UNCHECKED_CAST")
    public fun <O> result(step: StepRef<O>): O? = outputs[step.name] as O?

    /** Output of [step], which must have completed. */
    @Suppress("UNCHECKED_CAST")
    public fun <O> requireResult(step: StepRef<O>): O {
        check(step.name in outputs) { "Step '${step.name}' has no result in saga $sagaId" }
        return outputs[step.name] as O
    }

    internal fun output(stepName: String): Any? = outputs[stepName]

    private var callKey: String? = null

    /**
     * The idempotency key of this call, for a service that accepts one: the same for every attempt of
     * the call, on every pod, for the life of the saga (`<saga id>/<step name>/execute`, or `/compensate`
     * for an undo; a check gets its step's execute key), until an operator asks for a fresh one with
     * `retry(newKey = true)`, which appends `/<generation>`. Only inside execute, check and compensate.
     */
    public val idempotencyKey: String
        get() = callKey ?: throw IllegalStateException("No idempotency key outside a step's execute, check or compensate")

    /** [idempotencyKey] as a name-based UUID (version 5), for a service that wants a UUID. Stable as the key. */
    public val idempotencyUuid: Uuid
        get() = nameUuid(sagaId, idempotencyKey)

    /** This context, for one call with [key]. */
    internal fun forCall(key: String): SagaContext<I> =
        SagaContext(sagaId, this.key, input, outputs).also { it.callKey = key }
}

/** RFC 9562 version 5: SHA-1 of the namespace's bytes and the name, with the version and variant bits set. */
private fun nameUuid(namespace: Uuid, name: String): Uuid {
    val digest = MessageDigest.getInstance("SHA-1").run {
        update(namespace.toByteArray())
        digest(name.encodeToByteArray())
    }
    val bytes = digest.copyOf(16)
    bytes[6] = ((bytes[6].toInt() and 0x0f) or 0x50).toByte()
    bytes[8] = ((bytes[8].toInt() and 0x3f) or 0x80).toByte()
    return Uuid.fromByteArray(bytes)
}

/**
 * A step whose service accepts an idempotency key: replaying a call with the same key returns the first
 * result instead of applying it twice. The engine then replays it after an unknown outcome, instead of
 * waiting and checking. [keyRetention] is how long the service remembers a key: the engine never sends a
 * key it may have outlived (the step becomes stuck with [StuckReason.KEY_EXPIRED]).
 */
public data class Idempotency(val keyRetention: Duration) {
    init {
        require(keyRetention.isPositive()) { "keyRetention must be positive" }
    }
}

/**
 * One step of a saga with input [I], whose call returns an [O]. The DSL (`step<O>(…) { … }`) builds
 * these; a hand-written step implements the interface and declares [outputType] as `typeOf<O>()`.
 */
public interface SagaStep<I, O> {
    /** Unique within its saga. Stored in the database: do not rename a step that has running sagas. */
    public val name: String

    /**
     * The type of the output, for the engine's serializer. Null when the step has no output (O is Unit):
     * `typeOf<Unit>()` is refused, since it would store `{}` for a step that returns nothing.
     */
    public val outputType: KType?

    /**
     * Set when the step's service accepts an idempotency key, which the step sends from
     * [SagaContext.idempotencyKey]. Default: none, an unknown outcome is checked.
     */
    public val idempotency: Idempotency? get() = null

    /**
     * Performs the call and returns its output.
     * Throw [StepRejected] or [StepNotSent] when you know nothing was applied.
     */
    public suspend fun execute(ctx: SagaContext<I>): O

    /**
     * Undoes the step, given its own output ([own], null when it stored none). MUST be safe to run
     * more than once (e.g. "move back to stock if still there", "delete if present"): on any error
     * the engine simply runs it again. Default: nothing to undo.
     */
    public suspend fun compensate(ctx: SagaContext<I>, own: O?) {}

    /**
     * Called after an unknown outcome, once the settle delay has passed: was the step applied?
     * Throw [StepRejected] when the external system shows the call was refused (a record of the attempt,
     * rejected): the saga compensates, as after a refusal from [execute]. Any other exception means the
     * lookup failed: it is tried again, then the saga stops (CHECK_FAILING). Default: cannot tell, the saga
     * waits for a human.
     */
    public suspend fun check(ctx: SagaContext<I>): CheckResult<O> = CheckResult.CannotTell

    /**
     * What `saga_log` records about an output: an identifier, never personal data. Default: nothing.
     * The value itself is never logged.
     */
    public fun describe(output: O): String? = null

    /**
     * Whether the step has anything to undo. False: compensation passes over it without calling
     * [compensate], in the same transaction (logged as NOTHING_TO_UNDO). Default: true. The DSL sets it
     * from whether `compensate { … }` was declared.
     */
    public val compensates: Boolean get() = true

    /** A handle to read this step's output from the steps after it. */
    public val ref: StepRef<O> get() = StepRef(name)
}

/**
 * A step that makes no call: it waits for a signal named [signal], delivered from outside through
 * [SagaEngine.signal] (a Kafka listener, an HTTP call). The signal's value, of type [S], becomes the
 * step's output. While it waits, the saga is only a row that is not due: no thread, connection or lock.
 *
 * At [timeout], the step's [check] decides, if [checksOnTimeout]: the value it finds means accepted,
 * NotDone means rejected (the saga compensates), CannotTell means stuck. A signal received while the
 * check runs, or after it failed, is used instead, even of a value found: the timeout is a fallback
 * for a lost event, not a deadline (a business deadline belongs in [accept]). Without a check, a timeout
 * makes the saga stuck. The DSL (`awaitSignal<S>(…) { … }`) builds these.
 */
public interface SignalStep<I, S> : SagaStep<I, S> {
    /** The name a listener signals: it describes the event (`payment`), not the step. Unique in a saga. */
    public val signal: String

    /** How long to wait, from the moment the step starts waiting. */
    public val timeout: Duration

    /** Whether [check] asks the external system at the timeout. False: a timeout makes the saga stuck. */
    public val checksOnTimeout: Boolean

    /**
     * Decides on a received value: return to accept it, throw [StepRejected] to fail the saga and
     * compensate. Runs inside a claim transaction of its own, wherever the value comes from (a signal delivered or
     * stored, a value [check] found): no external calls. Anything else it throws is a bug: the saga stops
     * (RECORD_FAILED) with the signal kept, until fixed and retried. Default: accept.
     */
    public fun accept(ctx: SagaContext<I>, value: S) {}

    /** A signal step makes no call, so it has nothing to undo. Override with [compensate] if yours has. */
    override val compensates: Boolean get() = false

    /** A signal step makes no call. */
    override suspend fun execute(ctx: SagaContext<I>): S =
        throw UnsupportedOperationException("Signal step '$name' makes no call: it waits for signal '$signal'")
}

/** What [SagaEngine.signal] did with a signal. */
public sealed interface SignalResult {
    /**
     * The step was waiting for it: stored, the step due at once. Its onSignal decides (the saga moves on, or it
     * compensates) when the saga next runs: `run` it now, or the recovery job will.
     */
    public data class Delivered(val sagaId: Uuid) : SignalResult
    /** The step does not wait yet (or its timeout check is in flight): kept, used when it waits. */
    public data class Stored(val sagaId: Uuid) : SignalResult
    /**
     * A signal of that name was already received, or the step is done, the saga compensates or finished, or its
     * cancellation is pending: nothing changes.
     */
    public data class Ignored(val sagaId: Uuid) : SignalResult
    /** No saga with that id. */
    public data object NoSaga : SignalResult
}

public class SagaDefinition<I>(
    /** Saga type, stored in the database (e.g. "ITEM_SETUP"). */
    public val type: String,
    inputType: KType?,
    public val steps: List<SagaStep<I, *>>,
    /**
     * Runs INSIDE the transaction that completes the saga, its own: after the last step's outcome is committed (the
     * saga is FINISHING meanwhile). Must not call external systems. The saga's row already reads COMPLETED: the hook
     * may start the next saga for the same key. If it throws, nothing it wrote is kept: it runs again later, then the
     * saga stops (HOOK_FAILED).
     */
    public val onCompleted: SagaContext<I>.() -> Unit = noHook(),
    /** As [onCompleted], once every completed step is undone: the row already reads FAILED. */
    public val onFailed: SagaContext<I>.() -> Unit = noHook(),
) {
    /**
     * The type of the input, for the engine's serializer. Null when the saga has no input (I is Unit):
     * `typeOf<Unit>()` becomes null, so a saga without input never stores `{}`.
     */
    public val inputType: KType? = inputType?.unlessUnit()

    /** Which hooks the saga has: a saga without one ends at once, without a FINISHING transaction of its own. */
    internal val hooks: Hooks get() = Hooks(completed = onCompleted !== NO_HOOK, failed = onFailed !== NO_HOOK)

    init {
        require(type.isNotBlank()) { "Saga type must not be blank" }
        require(steps.isNotEmpty()) { "Saga $type has no steps" }
        steps.forEach { require(it.name.isNotBlank()) { "A step of saga $type has a blank name" } }
        val duplicates = steps.groupBy { it.name }.filterValues { it.size > 1 }.keys
        require(duplicates.isEmpty()) { "Duplicate step names in saga $type: $duplicates" }
        val signals = steps.filterIsInstance<SignalStep<*, *>>()
        signals.forEach { require(it.signal.isNotBlank()) { "Signal step '${it.name}' of saga $type waits for a blank signal name" } }
        val duplicateSignals = signals.groupBy { it.signal }.filterValues { it.size > 1 }.keys
        require(duplicateSignals.isEmpty()) { "Signal names used by several steps in saga $type: $duplicateSignals" }
        signals.forEach { require(it.outputType != null) { "Signal step '${it.name}' of saga $type needs a value type" } }
        signals.forEach { require(it.idempotency == null) { "Signal step '${it.name}' of saga $type makes no call: it cannot be idempotent" } }
        steps.filter { it !is SignalStep<*, *> }.forEach {
            require(it.outputType?.unlessUnit() == it.outputType) {
                "Step '${it.name}' of saga $type declares Unit as its output type: declare null, a step without output stores nothing"
            }
        }
        // The name is part of the idempotency key, which services limit in length.
        steps.forEach { require(it.name.length <= MAX_STEP_NAME) { "Step name '${it.name}' of saga $type is over $MAX_STEP_NAME characters" } }
    }
}

private const val MAX_STEP_NAME = 100

/** No hook declared: the default, told apart from `{}` by identity. */
private val NO_HOOK: SagaContext<Any?>.() -> Unit = {}

@Suppress("UNCHECKED_CAST")
internal fun <I> noHook(): SagaContext<I>.() -> Unit = NO_HOOK as SagaContext<I>.() -> Unit

/** Whether a saga has an `onCompleted` and an `onFailed` hook. */
internal data class Hooks(val completed: Boolean, val failed: Boolean)

/** Null for `Unit`, which carries no data: nothing to store, rather than `{}`. `Unit?` is kept. */
@PublishedApi
internal fun KType.unlessUnit(): KType? = takeUnless { it.classifier == Unit::class && !it.isMarkedNullable }
