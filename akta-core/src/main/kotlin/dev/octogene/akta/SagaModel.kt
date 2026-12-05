package dev.octogene.akta

import kotlin.time.Duration
import kotlin.time.Duration.Companion.hours
import kotlin.time.Duration.Companion.minutes
import kotlin.time.Duration.Companion.seconds
import kotlin.time.Instant
import kotlin.uuid.Uuid

/** Direction of the saga, or its end. */
public enum class SagaState {
    /** Executing steps forward. */
    RUNNING,
    /** A step was rejected: undoing the completed steps, last to first. */
    COMPENSATING,
    /**
     * Every step is done, or every completed step undone, and the saga's `onCompleted` or `onFailed` hook is still to
     * run, in a transaction of its own: COMPLETED or FAILED once it has. A saga without that hook skips it.
     */
    FINISHING,
    /** Every step is done. */
    COMPLETED,
    /** Every completed step was undone. */
    FAILED,
    ;

    public val isFinished: Boolean get() = this == COMPLETED || this == FAILED
}

/** Status of the current step. */
public enum class StepStatus {
    /** Ready to run (or to be undone) from `nextAttemptAt`. */
    READY,
    /** A call is in flight until `lockedUntil`. */
    IN_PROGRESS,
    /** A signal step waits for its signal, until `nextAttemptAt` (its timeout). No call is in flight. */
    WAITING,
    /** The outcome of the last call is unknown (it may have been applied): the step's check runs at `nextAttemptAt`. */
    CHECKING,
    /**
     * The outcome of the last call is unknown (it may have been applied), and the step is idempotent: it is executed
     * again with the same key at `nextAttemptAt`, which its service answers with the first result.
     */
    REPLAYING,
    /** Blocked: a human must step in (retry, mark as done, or abort). Why: [SagaRecord.stuckReason]. */
    STUCK,
}

/** Why a saga is STUCK. What an operator should do depends on it. Stored: never rename one. */
public enum class StuckReason {
    /** A check could not tell whether the step was applied. Look in the external system: `markDone` or `retry`. */
    CANNOT_TELL,
    /** A check kept throwing, or never recorded its outcome. As [CANNOT_TELL], once the lookup works again. */
    CHECK_FAILING,
    /** [SagaConfig.maxAttempts] reached (not sent, re-executed, failing compensations…). Fix the cause, then `retry`. */
    TOO_MANY_ATTEMPTS,
    /**
     * The call was made, but its output could not be encoded or is too large. `markDone` with the output, or `abort`.
     * `retry` is refused: it would call the step again (an idempotent step whose key was used replays instead).
     */
    OUTPUT_UNSTORABLE,
    /**
     * The outcome could not be recorded (onSignal threw, a constraint or the database failed). What it established is kept, and
     * lastError says what follows: after a success, `markDone(id, null)` (the output is saved); after an undo,
     * `markCompensated`; after a refusal, `abort(currentStepApplied = false)` (markDone is refused).
     */
    RECORD_FAILED,
    /** A signal step's timeout passed, and it has no check. Deliver the signal and `retry`, or `abort`. */
    NO_SIGNAL,
    /**
     * An idempotent step's key may be forgotten by its service: a replay could duplicate. Look in the
     * service: applied → `markDone`; not applied → `retry(newKey = true)`; or `abort`. For its undo
     * (COMPENSATING), the same with its compensation key: undone → `markCompensated`; not → `retry(newKey = true)`.
     */
    KEY_EXPIRED,
    /**
     * FINISHING: the `onCompleted` or `onFailed` hook threw [SagaConfig.maxAttempts] times in a row. Every step is
     * already done (or undone): only the hook is left. Fix it, then `retry`, which runs it again; after `onCompleted`,
     * `abort` undoes every step instead.
     */
    HOOK_FAILED,
    /**
     * The saga itself could not be run, [SagaConfig.maxAttempts] times in a row (data that cannot be read, a
     * step removed from its definition, a type this engine does not know…): each try is a `RESUME_FAILED`
     * in its log. The step is not at fault and is left as it was. Fix the cause, then `retry`: a step that may
     * have been called is checked first. Or `markDone`, or `abort`.
     */
    RESUME_FAILING,
}

/**
 * The persisted state of a saga: one row. The engine reads it (an admin screen too), and a [SagaRepository]
 * builds it from its rows and saves it.
 *
 * Stability: fields are added as the engine grows (failureReason was), each with a default, but for one a
 * repository must store (stepNames). Build it with
 * named arguments and read it by name: its constructor, `copy` and `componentN` change with every field
 * added, which recompiling absorbs but already compiled code does not. Until 1.0, a new field may come in
 * any version.
 */
public data class SagaRecord(
    val id: Uuid,
    val type: String,
    /** Business key, e.g. the id of the item. Only one unfinished saga per key. */
    val key: String,
    val state: SagaState,
    /** Index of the current step in the definition. */
    val stepIndex: Int,
    val stepStatus: StepStatus,
    /** Calls of the current step: executions, or compensations. Limited by [SagaConfig.maxAttempts]. */
    val attempts: Int,
    /** When the engine should look at this saga again. While a call is in flight, equals [lockedUntil]. */
    val nextAttemptAt: Instant,
    val lockedUntil: Instant?,
    /**
     * The latest problem: why the current step is retried, checked or stuck. Cleared when a step is done.
     * For why a saga failed, read [failureReason]: a compensation that fails and is retried overwrites this.
     */
    val lastError: String?,
    /** W3C traceparent of the request that started the saga. */
    val traceparent: String?,
    val createdAt: Instant,
    /**
     * Consecutive failed checks of the current step (the lookup itself threw, or its lock expired before it
     * recorded an outcome), the one in flight included. Counted apart from [attempts], so that a lookup outage
     * does not use up the step's executions. Limited by [SagaConfig.maxAttempts]: past it the step is STUCK,
     * like a check that cannot tell.
     */
    val checkFailures: Int = 0,
    /** The saga's input, as written by the engine's [SagaSerializer]. Null when the saga has none. Never changes. */
    val input: String? = null,
    /** Set by [SagaEngine.cancel]: the saga compensates as soon as no call of it is in flight. */
    val cancelRequestedAt: Instant? = null,
    /**
     * Why the saga was cancelled, as given to [SagaEngine.cancel]; set with [cancelRequestedAt] and never
     * changed, unlike [lastError]. Who cancelled is in `saga_log` (`CANCEL_REQUESTED`).
     */
    val cancelReason: String? = null,
    /**
     * Why the saga compensates, then ended FAILED: the refusal of a step or signal (`StepRejected`), a signal
     * that never came, `Cancelled: <cancelReason>`, or `Aborted by <actor>`. Set when compensation starts and
     * never changed, unlike [lastError], which a compensation that fails and is retried overwrites. Null while
     * the saga runs forward, and when it completes; except on a running saga stuck with `RECORD_FAILED` after
     * a refusal, which keeps the refusal here until an operator aborts (it stays the reason) or retries.
     */
    val failureReason: String? = null,
    /** Why the saga is STUCK; null when it is not. */
    val stuckReason: StuckReason? = null,
    /** When the saga became STUCK; null when it is not. */
    val stuckAt: Instant? = null,
    /**
     * First use of the current step's idempotency key, for an idempotent step: its retention starts here. While
     * compensating, the key of the step's undo, whose window starts afresh.
     */
    val keySince: Instant? = null,
    /** Bumped by `retry(newKey = true)`: part of the current step's key. Reset when the saga moves to another step. */
    val keyGeneration: Int = 0,
    /**
     * Consecutive failures to run the saga at all (`RESUME_FAILED`), whatever its step. Reset when it runs
     * again. Limited by [SagaConfig.maxAttempts]: past it the saga is STUCK ([StuckReason.RESUME_FAILING]).
     */
    val resumeFailures: Int = 0,
    /** What the step was when [StuckReason.RESUME_FAILING] stopped the saga, for `retry` to resume it; null otherwise. */
    val stuckFrom: StepStatus? = null,
    /** The call in flight, while the step is IN_PROGRESS (until [lockedUntil]); null otherwise. */
    val callAction: CallAction? = null,
    /**
     * The names of its definition's steps when the saga was created, in order. Never changes. The engine runs the
     * saga only while the deployed definition starts with these names: steps appended at the end are the one change
     * safe for a running saga. Required, unlike the other fields: a repository that does not store it must fail to
     * compile, not on every saga it reads (the engine refuses a row without step names).
     */
    val stepNames: List<String>,
)

/** What a call in flight does. Stored: never rename one. */
public enum class CallAction {
    /** The step's first execution, or another one after a request not sent or a check that found nothing. */
    EXECUTE,
    /** An idempotent step executed again with the same key: an earlier attempt may have been applied. */
    REPLAY,
    /** The step's check: was an earlier execution applied? Also a signal step's check at its timeout. */
    CHECK,
    /** The step's compensation. */
    COMPENSATE,
}

/**
 * Where [SagaEngine.findStuck] continues: after this saga. As text (a page's link, an API's `next`), it is
 * [toString], which [parse] reads back.
 */
public data class StuckCursor(val stuckAt: Instant, val id: Uuid) {
    /** The cursor as text, `<stuckAt>_<id>`: opaque to whoever passes it back, for [parse]. */
    override fun toString(): String = "${stuckAt}_$id"

    public companion object {
        /** The cursor after [record], the last stuck saga of a page. */
        public fun after(record: SagaRecord): StuckCursor =
            StuckCursor(checkNotNull(record.stuckAt) { "Saga ${record.id} is not stuck" }, record.id)

        /** The cursor [text] was written as by [toString]. Throws IllegalArgumentException for any other text. */
        public fun parse(text: String): StuckCursor {
            val at = text.substringBefore('_')
            val id = text.substringAfter('_', missingDelimiterValue = "")
            return try {
                StuckCursor(Instant.parse(at), Uuid.parse(id))
            } catch (e: IllegalArgumentException) {
                throw IllegalArgumentException("Not a stuck cursor: $text", e)
            }
        }
    }
}

/** What [SagaEngine.stats] measures, for gauges and alerts. Finished sagas are not counted. */
public data class SagaStats(
    /** Unfinished sagas by state and step status, e.g. (RUNNING, WAITING) to 12. */
    val unfinished: Map<Pair<SagaState, StepStatus>, Long>,
    val stuckByReason: Map<StuckReason, Long>,
    /** When the oldest unfinished saga that is not stuck was created. Waiting sagas count. */
    val oldestUnfinishedAt: Instant?,
    /** The oldest `nextAttemptAt` already due: how far behind the recovery job is. Null when none is due. */
    val oldestDueAt: Instant?,
)

/** One line of the saga history. */
public data class SagaLogEntry(
    val sagaId: Uuid,
    val at: Instant,
    val stepIndex: Int,
    val stepName: String?,
    /** One of [SagaEvents]. */
    val event: String,
    val detail: String?,
    /** Author of a manual action. */
    val actor: String? = null,
    val traceId: String? = null,
)

/**
 * Values of [SagaLogEntry.event]. They are stored in the database and read by queries and
 * dashboards: never rename one.
 */
public object SagaEvents {
    public const val CREATED: String = "CREATED"
    public const val LOCK_EXPIRED: String = "LOCK_EXPIRED"
    /** A call ended after its lock expired and another instance took over. */
    public const val LATE_RESULT_IGNORED: String = "LATE_RESULT_IGNORED"
    /**
     * The outcome of a call (or a signal onSignal threw on) could not be saved: the saga is STUCK; what it established is
     * kept (a successful call's output with its result). Never a hook's failure: see [HOOK_FAILED].
     */
    public const val RECORD_FAILED: String = "RECORD_FAILED"
    /**
     * resumeDue, or the run after a manual action, could not run the saga (database error, bug…): postponed by
     * [SagaConfig.resumeFailureDelay], or STUCK ([StuckReason.RESUME_FAILING]) after [SagaConfig.maxAttempts]
     * in a row. The manual action itself is committed.
     */
    public const val RESUME_FAILED: String = "RESUME_FAILED"
    public const val MANUAL_RETRY: String = "MANUAL_RETRY"
    public const val MANUAL_DONE: String = "MANUAL_DONE"
    public const val MANUAL_ABORT: String = "MANUAL_ABORT"
    /** A stuck compensation was done by hand ([SagaEngine.markCompensated]). */
    public const val MANUAL_COMPENSATED: String = "MANUAL_COMPENSATED"
    /** A signal step started waiting; the detail gives the signal and the deadline. */
    public const val WAIT_STARTED: String = "WAIT_STARTED"
    /** A signal step's timeout passed without its signal: checked, or stuck. */
    public const val WAIT_TIMED_OUT: String = "WAIT_TIMED_OUT"
    /** A signal arrived; the detail says delivered (its step woken), stored, consumed (onSignal ran on it) or ignored. */
    public const val SIGNAL_RECEIVED: String = "SIGNAL_RECEIVED"
    /** An idempotent step's key may be forgotten by its service: STUCK ([StuckReason.KEY_EXPIRED]), no call made. */
    public const val KEY_EXPIRED: String = "KEY_EXPIRED"
    /**
     * A claimed step was not called: too long a pause after the claim (GC, a stalled thread) left no time
     * before its lock expires. It is released as it was, due at once; no attempt is used.
     */
    public const val NOT_CALLED: String = "NOT_CALLED"
    /** Compensation passed over a step with nothing to undo ([SagaStep.compensates] false): no call made. */
    public const val NOTHING_TO_UNDO: String = "NOTHING_TO_UNDO"
    /** The saga's hook ran and it ended, COMPLETED or FAILED (the detail): only for a saga that has the hook. */
    public const val FINISHED: String = "FINISHED"
    /** The saga's `onCompleted` or `onFailed` hook threw: tried again later, or stuck ([StuckReason.HOOK_FAILED]). */
    public const val HOOK_FAILED: String = "HOOK_FAILED"
    /** [SagaEngine.cancel] was called; the detail gives the reason. */
    public const val CANCEL_REQUESTED: String = "CANCEL_REQUESTED"
    /**
     * A cancellation that waited took effect when the saga was next claimed (after a manual retry, for
     * example): it compensates. The detail gives the reason. A cancellation applied at once, or when a
     * call's outcome is recorded, shows in that entry instead (CANCEL_REQUESTED, or the call's outcome).
     */
    public const val CANCELLED: String = "CANCELLED"

    /*
     * Outcomes of a call are logged as "<action>:<outcome>":
     *   EXECUTE:Done, EXECUTE:Rejected, EXECUTE:NotSent, EXECUTE:Unknown,
     *   CHECK:Done, CHECK:NotDone, CHECK:CannotTell, CHECK:CheckFailed, CHECK:Rejected (the check found the call
     *   refused, or a signal step's timeout check found nothing: the saga compensates),
     *   COMPENSATE:Compensated, COMPENSATE:CompensationFailed,
     *   EXECUTE:OutputUnstorable, CHECK:OutputUnstorable (the call was made but its output could not be
     *   encoded, or is over SagaConfig.maxDataBytes: the step is STUCK).
     */
}

/** A step's saved result, as a [SagaRepository] keeps it: done at [doneAt], and undone at [compensatedAt] if it was. */
public data class StepResultRecord(
    val stepIndex: Int,
    val stepName: String,
    /** Encoded, as the serializer wrote it. */
    val output: String?,
    val doneAt: Instant,
    val compensatedAt: Instant?,
)

/** Where a step of a saga stands, as [SagaEngine.steps] reports it. */
public enum class StepProgress {
    /** Applied, and not undone. */
    DONE,

    /** The step the saga is on: running, waiting, checked, undone, or stuck. */
    CURRENT,

    /** Not reached yet: the saga runs forward and will get to it. */
    PENDING,

    /** Applied, then undone (or found with nothing to undo). */
    UNDONE,

    /** Never applied, and never will be: the step that refused, or one the saga gave up before reaching. */
    NOT_APPLIED,
}

/**
 * One step of a saga, in the order of its definition: what an operator's screen draws as a line. [ref] is what the
 * step's `logAs` says of its output (an identifier to look up in the external system), never the output itself.
 */
public data class SagaStepProgress(
    val index: Int,
    val name: String,
    val progress: StepProgress,
    val ref: String?,
    val doneAt: Instant?,
    val compensatedAt: Instant?,
    /** On the current step of a saga running forward: the output markDone and abort may need. Null elsewhere. */
    val output: ManualOutput? = null,
)

/** Whether an action needs an output from the operator: see [ManualOutput]. */
public enum class OutputNeed {
    /** Give none, it would be refused: the step has no output, or (markDone) the signal it received is used. */
    NONE,

    /** Left out, the action uses what it has: the output or signal already saved, or null for a nullable type. */
    OPTIONAL,

    /** Left out, the action is refused. */
    REQUIRED,
}

/**
 * The output an operator gives [SagaEngine.markDone] or [SagaEngine.abort] (`currentStepApplied = true`) for the
 * current step, so that a screen asks for it only where it is needed. The same rules the actions apply.
 */
public data class ManualOutput(
    /** The step's output type, as the actions check the output against it: `String`, `Payment?`, `List<Payment>`. */
    val type: String?,
    /** What markDone needs. For a signal step, the output is the signal's value, which onSignal accepts or refuses. */
    val markDone: OutputNeed,
    /** What abort with `currentStepApplied = true` needs: the output the step's compensation receives. */
    val abort: OutputNeed,
    /** An output is saved for the step already (after RECORD_FAILED): left out, it is used. */
    val saved: Boolean,
    /** For a signal step, its signal's name. */
    val signal: String?,
    /** The signal was received and is kept: markDone uses it, and refuses any value given ([markDone] is NONE). */
    val signalKept: Boolean,
)

/** A saga and what its detail page shows, read by [SagaEngine.detail] in one transaction. */
public data class SagaDetail(
    val saga: SagaRecord,
    /** Its steps, as [SagaEngine.steps] gives them; null where steps() throws, or for a row it cannot read. */
    val steps: List<SagaStepProgress>?,
    val actions: List<ManualActionCheck>,
    /** The latest entries of its log, oldest first. */
    val history: List<SagaLogEntry>,
    /** Its log has entries before [history], not read. */
    val earlierHistory: Boolean,
)

/** The manual actions on a saga, as [SagaEngine.actions] reports them. */
public enum class ManualAction {
    /** [SagaEngine.retry]. */
    RETRY,

    /** [SagaEngine.retry] with `newKey = true`. */
    RETRY_WITH_NEW_KEY,

    /** [SagaEngine.markDone]. */
    MARK_DONE,

    /** [SagaEngine.abort] with `currentStepApplied = false`. */
    ABORT,

    /** [SagaEngine.abort] with `currentStepApplied = true`. */
    ABORT_CURRENT_STEP_APPLIED,

    /** [SagaEngine.markCompensated]. */
    MARK_COMPENSATED,

    /** [SagaEngine.cancel]. */
    CANCEL,
}

/**
 * Whether a saga takes [action] in its current state: [refusal] is null if it does, else why not, in the words the
 * action itself would refuse with.
 */
public data class ManualActionCheck(val action: ManualAction, val refusal: String?) {
    public val allowed: Boolean get() = refusal == null
}

public data class SagaConfig(
    /** How long a call may take before it is considered interrupted: HTTP timeout + margin. */
    val callLock: Duration = 35.seconds,
    /**
     * Wait before checking an unknown outcome. Must be longer than the time the external system
     * may still spend processing a request, otherwise the check could miss it and cause a duplicate.
     */
    val settleDelay: Duration = 2.minutes,
    /** Wait before a new check when the check itself failed. */
    val checkRetryDelay: Duration = 1.minutes,
    /**
     * Calls of one step (executions or compensations), consecutive failed checks, consecutive failures to run the
     * saga at all (`RESUME_FAILED`), and consecutive failures of its `onCompleted` or `onFailed` hook, before it
     * becomes STUCK.
     */
    val maxAttempts: Int = 10,
    val maxBackoff: Duration = 1.hours,
    /** Wait before resumeDue tries again a saga whose run threw, so that it does not block the others. */
    val resumeFailureDelay: Duration = 1.minutes,
    /**
     * Largest encoded input or step output, in UTF-8 bytes. Inputs and outputs are for parameters and
     * identifiers: anything large belongs in a business table, referenced by id.
     */
    val maxDataBytes: Int = 16 * 1024,
) {
    init {
        // Every call is cut a tenth of callLock (at most 5 s) before it expires, to record its outcome.
        require(callLock >= 1.seconds) { "callLock must be at least 1 second" }
        require(!settleDelay.isNegative()) { "settleDelay must not be negative" }
        require(!checkRetryDelay.isNegative()) { "checkRetryDelay must not be negative" }
        require(maxBackoff.isPositive()) { "maxBackoff must be positive" }
        require(!resumeFailureDelay.isNegative()) { "resumeFailureDelay must not be negative" }
        require(maxAttempts >= 1) { "maxAttempts must be at least 1" }
        require(maxDataBytes >= 1) { "maxDataBytes must be at least 1" }
    }

    /** 1, 2, 4… minutes, capped at [maxBackoff]. */
    public fun backoff(attempts: Int): Duration =
        (1 shl (attempts - 1).coerceIn(0, 20)).minutes.coerceAtMost(maxBackoff)
}
