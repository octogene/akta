package dev.octogene.akta.console

import dev.octogene.akta.ManualAction
import dev.octogene.akta.SagaEvents
import dev.octogene.akta.SagaLogEntry
import dev.octogene.akta.SagaRecord
import dev.octogene.akta.SagaState
import dev.octogene.akta.SagaStepProgress
import dev.octogene.akta.StepProgress
import dev.octogene.akta.StuckReason

/*
 * What the console says to an operator: what happened to a stuck saga, what to check, and what each action does.
 * The words of docs/operations/stuck-sagas.md, shortened for a screen.
 */

/** What happened, and what to check before acting, for a saga stuck for [reason] on the step [step]. */
internal fun guidance(reason: StuckReason, step: String): Pair<String, String> = when (reason) {
    StuckReason.CANNOT_TELL ->
        "The check could not tell whether '$step' was applied." to
            "Look in the external system. Applied: mark it done, with its output. Not applied: retry."
    StuckReason.CHECK_FAILING ->
        "The check of '$step' kept failing: the step may have been applied." to
            "Once the lookup works, look yourself. Applied: mark it done. Not applied: retry."
    StuckReason.TOO_MANY_ATTEMPTS ->
        "'$step' kept failing, up to the attempts allowed." to
            "Fix the cause, then retry. A compensation you did by hand: mark it compensated."
    StuckReason.OUTPUT_UNSTORABLE ->
        "'$step' was called, but its output could not be stored (it cannot be encoded, or is too large)." to
            "Mark it done with an output that fits, or abort with the current step applied."
    StuckReason.RECORD_FAILED ->
        "The outcome of '$step' could not be recorded. What it established is kept." to
            "The last error says which action follows, once the cause is fixed."
    StuckReason.NO_SIGNAL ->
        "No signal arrived for '$step' before its timeout, and the step has no check." to
            "Deliver the value by hand with mark done (onSignal still decides), or abort."
    StuckReason.KEY_EXPIRED ->
        "The service of '$step' may have forgotten its idempotency key: sending it again could duplicate the call." to
            "Look in the service. Applied: mark it done. Not applied: retry with a new key."
    StuckReason.RESUME_FAILING ->
        "The saga itself could not be run, again and again: a deployment to finish, data that cannot be read." to
            "Fix the cause, then retry: the step resumes as it was, checked first if it may have been called."
    StuckReason.HOOK_FAILED ->
        "Every step is done (or undone), but the saga's onCompleted or onFailed kept throwing." to
            "Fix the hook, then retry: it runs the hook alone, never a step."
}

/** The path segment of [action]'s form, under `saga/{id}/`. */
internal val ManualAction.slug: String
    get() = when (this) {
        ManualAction.RETRY -> "retry"
        ManualAction.RETRY_WITH_NEW_KEY -> "retry-new-key"
        ManualAction.MARK_DONE -> "mark-done"
        ManualAction.ABORT -> "abort"
        ManualAction.ABORT_CURRENT_STEP_APPLIED -> "abort-applied"
        ManualAction.MARK_COMPENSATED -> "mark-compensated"
        ManualAction.CANCEL -> "cancel"
    }

internal fun actionOf(slug: String): ManualAction? = ManualAction.entries.firstOrNull { it.slug == slug }

internal val ManualAction.label: String
    get() = when (this) {
        ManualAction.RETRY -> "Retry"
        ManualAction.RETRY_WITH_NEW_KEY -> "Retry with a new key"
        ManualAction.MARK_DONE -> "Mark done"
        ManualAction.ABORT -> "Abort"
        ManualAction.ABORT_CURRENT_STEP_APPLIED -> "Abort, the current step applied"
        ManualAction.MARK_COMPENSATED -> "Mark compensated"
        ManualAction.CANCEL -> "Cancel"
    }

/**
 * Whether [action] may call a step that was applied, and apply it twice: a retry of a step whose outcome is not
 * known (the check cannot tell, or it could not be recorded) or was a success not recorded. The console outlines it
 * as it does the actions that give up, and [consequence] says why. A success whose output could not be stored at all
 * (OUTPUT_UNSTORABLE) is not here: the engine refuses that retry, unless it replays the step with its key.
 */
internal fun mayApplyTwice(action: ManualAction, saga: SagaRecord, steps: List<SagaStepProgress>?): Boolean {
    if (action != ManualAction.RETRY || saga.state != SagaState.RUNNING) return false
    val signal = steps?.firstOrNull { it.progress == StepProgress.CURRENT }?.output?.signal
    return when (saga.stuckReason) {
        StuckReason.CANNOT_TELL, StuckReason.CHECK_FAILING -> signal == null
        // A refusal kept: nothing was applied. A signal kept: retry is what uses it.
        StuckReason.RECORD_FAILED -> saga.failureReason == null && signal == null
        else -> false
    }
}

/** What [action] does to [saga], said before it is done: the line under its button, and its confirmation. */
internal fun consequence(action: ManualAction, saga: SagaRecord, steps: List<SagaStepProgress>?): String {
    val currentStep = steps?.firstOrNull { it.progress == StepProgress.CURRENT }
    val current = currentStep?.name ?: "the current step"
    // A signal step's: markDone delivers the value as its signal, and onSignal decides on it.
    val signal = currentStep?.output?.signal
    val done = steps.orEmpty().filter { it.progress == StepProgress.DONE }.map { it.name }.reversed()
    fun undoes(vararg first: String) = (first.toList() + done).let { if (it.isEmpty()) "nothing to undo" else "undoes ${it.joinToString(", ")}" }
    val unknown = saga.stuckReason == StuckReason.CANNOT_TELL || saga.stuckReason == StuckReason.CHECK_FAILING
    val recordFailed = saga.stuckReason == StuckReason.RECORD_FAILED && saga.state == SagaState.RUNNING
    return when (action) {
        ManualAction.RETRY -> when {
            saga.state == SagaState.FINISHING -> "Runs the hook again, alone."
            saga.state == SagaState.COMPENSATING -> "Runs the undo of '$current' again."
            // The step succeeded, only its outcome was not recorded: calling it again may apply it twice.
            recordFailed && currentStep?.output?.saved == true ->
                "Calls '$current' again, though it SUCCEEDED (its output is saved): it may be applied twice, unless its " +
                    "service recognises the key it was sent. Mark done continues with the saved output instead."
            recordFailed && saga.failureReason != null -> "Calls '$current' again: it was refused, nothing was applied."
            // Allowed only for an idempotent step whose key was used: the engine refuses any other.
            saga.stuckReason == StuckReason.OUTPUT_UNSTORABLE ->
                "Replays '$current' with its key: its service answers with the same output, which still cannot be stored."
            signal != null -> "Waits for the '$signal' signal again, until the step's timeout: one received meanwhile is used at once."
            // Nothing known of what the call did: the same as an outcome the check cannot tell.
            unknown || recordFailed -> "Calls '$current' again WITHOUT checking: only if you confirmed it was not applied."
            else -> "Runs '$current' again, as it was (replayed with its key if it has one)."
        }
        ManualAction.RETRY_WITH_NEW_KEY -> "Calls '$current' with a fresh key, as a new request: only if you confirmed it was not applied."
        ManualAction.MARK_DONE -> if (signal != null) {
            "Delivers the value as the '$signal' signal. onSignal decides: if it accepts it, the saga goes on; if it refuses it, " +
                "the saga gives up and ${undoes()}."
        } else {
            "The saga goes on as if '$current' had succeeded: only if you confirmed it was applied."
        }
        ManualAction.ABORT -> if (saga.state == SagaState.FINISHING) {
            "Gives up: ${undoes()}."
        } else {
            "Gives up, '$current' taken as not applied: ${undoes()}."
        }
        ManualAction.ABORT_CURRENT_STEP_APPLIED -> "Gives up, '$current' taken as applied: ${undoes(current)}."
        ManualAction.MARK_COMPENSATED -> "The undo of '$current' is taken as done (by hand, or nothing to undo): the saga undoes the steps before."
        ManualAction.CANCEL -> "Abandons the saga: it undoes what it did, once no call is in flight."
    }
}

/** How the timeline shows a history entry: its dot's colour. */
internal enum class EventKind { OK, FAILED, WARNING, REFUSED, MANUAL, INFO }

internal fun kindOf(event: String): EventKind {
    val outcome = event.substringAfter(':', missingDelimiterValue = "")
    return when {
        event.startsWith("MANUAL_") || event == SagaEvents.CANCEL_REQUESTED -> EventKind.MANUAL
        outcome == "Rejected" || event == SagaEvents.CANCELLED -> EventKind.REFUSED
        outcome == "Done" || outcome == "Compensated" -> EventKind.OK
        event in setOf(SagaEvents.CREATED, SagaEvents.FINISHED, SagaEvents.SIGNAL_RECEIVED, SagaEvents.NOTHING_TO_UNDO) -> EventKind.OK
        outcome in setOf("Unknown", "NotSent", "CheckFailed", "CompensationFailed", "OutputUnstorable", "CannotTell") -> EventKind.FAILED
        event in setOf(SagaEvents.RECORD_FAILED, SagaEvents.RESUME_FAILED, SagaEvents.HOOK_FAILED, SagaEvents.KEY_EXPIRED) -> EventKind.FAILED
        event in setOf(SagaEvents.LOCK_EXPIRED, SagaEvents.WAIT_TIMED_OUT, SagaEvents.LATE_RESULT_IGNORED, SagaEvents.NOT_CALLED) -> EventKind.WARNING
        else -> EventKind.INFO
    }
}

/** What onSignal made of a signal: shown on the history entry that consumed it. */
internal enum class SignalVerdict(val label: String, val kind: EventKind) {
    ACCEPTED("Signal accepted", EventKind.OK),
    REFUSED("Signal refused", EventKind.REFUSED),
}

/**
 * The verdict on the signal [entry] consumed, read from where its step stands in [steps]: a signal is consumed once per
 * step, through onSignal, which accepts it (the step done, or undone later) or refuses it (the step not applied, and
 * the saga compensates). Null for any other entry, or when the steps cannot be read.
 */
internal fun signalVerdict(entry: SagaLogEntry, steps: List<SagaStepProgress>?): SignalVerdict? {
    if (entry.event != SagaEvents.SIGNAL_RECEIVED || entry.detail?.startsWith("consumed") != true) return null
    val step = steps?.getOrNull(entry.stepIndex)?.takeIf { it.name == entry.stepName } ?: return null
    return when (step.progress) {
        StepProgress.NOT_APPLIED -> SignalVerdict.REFUSED
        StepProgress.DONE, StepProgress.UNDONE -> SignalVerdict.ACCEPTED
        StepProgress.CURRENT, StepProgress.PENDING -> null
    }
}

/** A history event in words: `EXECUTE:Unknown` is "Call · outcome unknown", `MANUAL_RETRY` "Retried". */
internal fun labelOf(event: String): String {
    val action = event.substringBefore(':')
    val outcome = event.substringAfter(':', missingDelimiterValue = "")
    if (outcome.isNotEmpty()) {
        val what = when (action) {
            "EXECUTE" -> "Call"
            "CHECK" -> "Check"
            "COMPENSATE" -> "Undo"
            else -> action.lowercase().replaceFirstChar { it.uppercase() }
        }
        val how = when (outcome) {
            "Done" -> if (action == "CHECK") "found applied" else "done"
            "Compensated" -> "done"
            "Unknown" -> "outcome unknown"
            "NotSent" -> "not sent"
            "Rejected" -> "refused"
            "NotDone" -> "not applied"
            "CannotTell" -> "cannot tell"
            "CheckFailed", "CompensationFailed" -> "failed"
            "OutputUnstorable" -> "output not stored"
            else -> outcome
        }
        return "$what · $how"
    }
    return when (event) {
        SagaEvents.CREATED -> "Created"
        SagaEvents.FINISHED -> "Finished"
        SagaEvents.MANUAL_RETRY -> "Retried"
        SagaEvents.MANUAL_DONE -> "Marked done"
        SagaEvents.MANUAL_ABORT -> "Aborted"
        SagaEvents.MANUAL_COMPENSATED -> "Marked compensated"
        SagaEvents.CANCEL_REQUESTED -> "Cancellation requested"
        SagaEvents.CANCELLED -> "Cancelled"
        SagaEvents.WAIT_STARTED -> "Waiting for its signal"
        SagaEvents.WAIT_TIMED_OUT -> "Wait timed out"
        SagaEvents.SIGNAL_RECEIVED -> "Signal received"
        SagaEvents.LOCK_EXPIRED -> "Lock expired: the call's pod stopped"
        SagaEvents.LATE_RESULT_IGNORED -> "Late result ignored"
        SagaEvents.NOT_CALLED -> "Not called: no time left"
        SagaEvents.NOTHING_TO_UNDO -> "Nothing to undo"
        SagaEvents.RECORD_FAILED -> "Outcome could not be recorded"
        SagaEvents.RESUME_FAILED -> "Could not run"
        SagaEvents.HOOK_FAILED -> "Hook failed"
        SagaEvents.KEY_EXPIRED -> "Idempotency key expired"
        else -> event.lowercase().replace('_', ' ').replaceFirstChar { it.uppercase() }
    }
}
