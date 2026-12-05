package dev.octogene.akta.simulation

import dev.octogene.akta.CallAction
import dev.octogene.akta.SagaEvents
import dev.octogene.akta.SagaLogEntry
import dev.octogene.akta.SagaRecord
import dev.octogene.akta.SagaRepository
import dev.octogene.akta.SagaState
import dev.octogene.akta.StepStatus
import dev.octogene.akta.StuckReason
import kotlin.time.Instant
import kotlin.uuid.Uuid

/**
 * What one transaction wrote, in order, as a [RecordingRepository] saw it: committed together, or not at all. The
 * engine writes a saga's results and log entries as it goes, and its row once, when the transaction's block ends.
 */
internal sealed interface Write {
    val sagaId: Uuid

    class Row(val row: SagaRecord) : Write {
        override val sagaId get() = row.id
    }

    class Result(override val sagaId: Uuid, val stepIndex: Int) : Write

    class Compensated(override val sagaId: Uuid, val stepIndex: Int) : Write

    class Log(val entry: SagaLogEntry) : Write {
        override val sagaId get() = entry.sagaId
    }
}

/** [inner], with each write it is asked for noted in [writes], for the transaction that makes it to hand on. */
internal class RecordingRepository(private val inner: SagaRepository, private val writes: MutableList<Write>) : SagaRepository by inner {
    override fun insert(record: SagaRecord, now: Instant) {
        inner.insert(record, now)
        writes += Write.Row(record)
    }

    override fun save(record: SagaRecord, now: Instant) {
        inner.save(record, now)
        writes += Write.Row(record)
    }

    override fun saveResult(sagaId: Uuid, stepIndex: Int, stepName: String, output: String?, now: Instant) {
        inner.saveResult(sagaId, stepIndex, stepName, output, now)
        writes += Write.Result(sagaId, stepIndex)
    }

    override fun markCompensated(sagaId: Uuid, stepIndex: Int, now: Instant) {
        inner.markCompensated(sagaId, stepIndex, now)
        writes += Write.Compensated(sagaId, stepIndex)
    }

    override fun log(entry: SagaLogEntry) {
        inner.log(entry)
        writes += Write.Log(entry)
    }
}

/**
 * The invariants of every committed transaction, where [Invariants] checks how each saga ended: a run that ends well
 * can pass through a state that must never exist. Fed each transaction's writes as it commits ([committed]), in
 * commit order: so only where transactions do not interleave, in memory on one thread (SagaSimulation).
 *
 * It also counts the engine's [branches] that the run went through, read from what each transaction wrote: a branch
 * no run reaches is one these invariants say nothing about.
 */
internal class StepInvariants(
    private val maxAttempts: Int,
    /** Whether step [index] of saga type [type] waits for a signal. */
    private val isSignalStep: (type: String, index: Int) -> Boolean,
) {
    val violations = mutableListOf<Violation>()

    /** How often each of the engine's branches was taken: every one of [BRANCHES], and any other seen. */
    val branches: Map<String, Int> get() = BRANCHES.associateWith { 0 } + taken

    private val taken = HashMap<String, Int>()

    /** Each saga's row as last committed. */
    private val rows = HashMap<Uuid, SagaRecord>()

    /** Each saga's step results as last committed, by step index: true once marked compensated. */
    private val results = HashMap<Uuid, MutableMap<Int, Boolean>>()

    /**
     * The undos a RECORD_FAILED kept marked: the step is undone, and markCompensated, or a retry that runs the undo
     * again, marks it once more.
     */
    private val undoKept = HashSet<Pair<Uuid, Int>>()

    /** The sagas whose current step may have been applied, with no check, replay or human since: never executed again. */
    private val maybeApplied = HashSet<Uuid>()

    fun committed(writes: List<Write>) {
        for ((id, mine) in writes.groupBy { it.sagaId }) {
            val before = rows[id]
            val logs = mine.filterIsInstance<Write.Log>().map { it.entry }
            val after = mine.filterIsInstance<Write.Row>().lastOrNull()?.row
            val key = (after ?: before)?.key
            fun violation(what: String) = violations.add(Violation(key, what))

            count(before, logs, after)
            neverGuessed(id, before, logs, after, ::violation)
            val recordFailed = logs.any { it.event == SagaEvents.RECORD_FAILED }
            for (write in mine) {
                val saved = results.getOrPut(id) { HashMap() }
                when (write) {
                    is Write.Result -> {
                        if (saved[write.stepIndex] == true) violation("the result of step ${write.stepIndex} written again once compensated")
                        saved[write.stepIndex] = false
                    }
                    is Write.Compensated -> {
                        when (saved[write.stepIndex]) {
                            null -> violation("step ${write.stepIndex} marked compensated, but it has no result")
                            true -> if (!undoKept.remove(id to write.stepIndex)) violation("step ${write.stepIndex} marked compensated twice")
                            false -> saved[write.stepIndex] = true
                        }
                        if (recordFailed) undoKept += id to write.stepIndex
                    }
                    else -> Unit
                }
            }
            if (after != null) {
                moved(before, after, ::violation)
                bounded(after, ::violation)
                resultsMatchPosition(after, results[id].orEmpty(), ::violation)
                rows[id] = after
            }
        }
    }

    // ---- The invariants -------------------------------------------------------------------------------

    /**
     * An execution whose outcome may have been applied (unknown, a lock that expired, a replay in progress) is never
     * followed by another execution of the same step, unless a check answered NotDone, or a human decided: the
     * engine's first rule, "an unknown outcome is checked, never replayed blindly", checked directly.
     */
    private fun neverGuessed(id: Uuid, before: SagaRecord?, logs: List<SagaLogEntry>, after: SagaRecord?, violation: (String) -> Unit) {
        val forward = before?.state == SagaState.RUNNING
        for (entry in logs) {
            when {
                forward && entry.event == "EXECUTE:Unknown" -> maybeApplied += id
                forward && entry.event == SagaEvents.LOCK_EXPIRED && before?.callAction != CallAction.COMPENSATE -> maybeApplied += id
                entry.event == "CHECK:NotDone" -> maybeApplied -= id
                entry.event in MANUAL -> maybeApplied -= id
            }
        }
        if (after == null) return
        // On another step, or no longer running forward: what the earlier step may have done no longer matters.
        if (after.state != SagaState.RUNNING || after.stepIndex != before?.stepIndex) maybeApplied -= id
        val claimedNow = after.stepStatus == StepStatus.IN_PROGRESS &&
            (before?.stepStatus != StepStatus.IN_PROGRESS || before.lockedUntil != after.lockedUntil)
        if (claimedNow && after.callAction == CallAction.EXECUTE && id in maybeApplied) {
            violation("step ${after.stepIndex} executed again, though its last call may have been applied and nothing checked")
        }
        val unknown = after.stepStatus == StepStatus.CHECKING || after.stepStatus == StepStatus.REPLAYING ||
            (after.stepStatus == StepStatus.IN_PROGRESS && after.callAction in setOf(CallAction.CHECK, CallAction.REPLAY))
        if (after.state == SagaState.RUNNING && unknown) maybeApplied += id
    }

    /**
     * A saga only moves as its states allow: forward one step at a time while running, backward while compensating,
     * never back to running once it compensates or finishes, and never again once finished.
     */
    private fun moved(before: SagaRecord?, after: SagaRecord, violation: (String) -> Unit) {
        if (before == null) {
            if (after.state != SagaState.RUNNING || after.stepIndex != 0) violation("created ${after.state} at step ${after.stepIndex}")
            return
        }
        val (from, to) = before.state to after.state
        val (i, j) = before.stepIndex to after.stepIndex
        val ok = when {
            from.isFinished -> false
            from == SagaState.RUNNING && to == SagaState.RUNNING -> j == i || j == i + 1
            from == SagaState.RUNNING && to == SagaState.COMPENSATING -> j <= i
            from == SagaState.COMPENSATING && to == SagaState.COMPENSATING -> j <= i
            to == SagaState.RUNNING -> false // back to running, from compensating or finishing
            from == SagaState.FINISHING && to == SagaState.COMPENSATING -> true // abort of a stuck onCompleted
            from == SagaState.COMPENSATING && to == SagaState.FINISHING -> before.failureReason != null
            else -> true // on to FINISHING, COMPLETED or FAILED, checked by resultsMatchPosition
        }
        if (!ok) violation("moved from $from at step $i to $to at step $j")
    }

    /** No counter runs past maxAttempts: past it, the saga stops for a human. */
    private fun bounded(row: SagaRecord, violation: (String) -> Unit) {
        if (row.attempts > maxAttempts) violation("${row.attempts} attempts, over maxAttempts ($maxAttempts)")
        if (row.checkFailures > maxAttempts) violation("${row.checkFailures} failed checks in a row, over maxAttempts ($maxAttempts)")
        if (row.resumeFailures > maxAttempts) violation("${row.resumeFailures} resume failures in a row, over maxAttempts ($maxAttempts)")
    }

    /**
     * The saved results say where the saga is: running at step j, every step before it done and none undone, none after
     * it; compensating at step j, every step after it undone and none before it; completed, nothing undone; failed,
     * everything undone. A result at the current step while running only while its outcome could not be recorded.
     */
    private fun resultsMatchPosition(row: SagaRecord, saved: Map<Int, Boolean>, violation: (String) -> Unit) {
        val j = row.stepIndex
        val wrong = when (row.state) {
            SagaState.RUNNING -> saved.filter { (i, undone) ->
                undone || i > j || (i == j && row.stuckReason != StuckReason.RECORD_FAILED)
            }
            SagaState.COMPENSATING -> saved.filter { (i, undone) -> (i > j && !undone) || (i < j && undone) }
            SagaState.FINISHING, SagaState.COMPLETED, SagaState.FAILED ->
                saved.filter { (_, undone) -> undone != (row.failureReason != null) }
        }
        if (wrong.isNotEmpty()) violation("${row.state} at step $j, but results ${saved.toSortedMap()} (true = undone)")
    }

    // ---- Branches ---------------------------------------------------------------------------------------

    private fun take(branch: String) {
        taken.merge(branch, 1, Int::plus)
    }

    /** The branches this transaction went through, from what it wrote. */
    private fun count(before: SagaRecord?, logs: List<SagaLogEntry>, after: SagaRecord?) {
        for (entry in logs) {
            val event = entry.event
            val detail = entry.detail.orEmpty()
            val outcome = Regex("(EXECUTE|CHECK|COMPENSATE):([A-Za-z]+)").matchEntire(event)
            when {
                outcome != null -> {
                    val (action, result) = outcome.destructured
                    when {
                        action == "EXECUTE" && before?.callAction == CallAction.REPLAY -> take("replay → $result")
                        action == "EXECUTE" -> take("execute → $result")
                        action == "CHECK" && before != null && isSignalStep(before.type, entry.stepIndex) -> {
                            take("timeout check → $result")
                            // A signal received meanwhile answers instead: the step is due at once, to consume it.
                            val answered = after?.state == SagaState.RUNNING && after.stepStatus == StepStatus.READY &&
                                after.stepIndex == entry.stepIndex
                            if (result != "Done" && answered) take("timeout check answered by a signal received meanwhile")
                        }
                        action == "CHECK" -> take("check → $result")
                        else -> take("compensate → $result")
                    }
                }
                event == SagaEvents.LOCK_EXPIRED -> take("lock expired during ${before?.callAction}")
                event == SagaEvents.KEY_EXPIRED -> take(if (after?.state == SagaState.COMPENSATING) "key expired (undo)" else "key expired (call)")
                event == SagaEvents.SIGNAL_RECEIVED -> {
                    val what = detail.substringBefore(" ref=").substringBefore(" (")
                    take("signal $what")
                    if (what == "delivered" && before?.stepStatus == StepStatus.CHECKING) take("signal delivered between two timeout checks")
                }
                event == SagaEvents.FINISHED -> take("hook ran: $detail")
                event == SagaEvents.MANUAL_RETRY -> take(
                    when {
                        detail.startsWith("newKey") -> "retry with a new key"
                        else -> "retry after ${before?.stuckReason}"
                    },
                )
                event == SagaEvents.MANUAL_DONE -> take(
                    if (before != null &&
                        isSignalStep(before.type, before.stepIndex)
                    ) {
                        "markDone on a signal step"
                    } else {
                        "markDone"
                    },
                )
                event == SagaEvents.MANUAL_ABORT -> take(
                    when {
                        before?.state == SagaState.FINISHING -> "abort of a stuck onCompleted"
                        "currentStepApplied=true" in detail -> "abort, the current step applied"
                        else -> "abort"
                    },
                )
                event == SagaEvents.CANCEL_REQUESTED -> take(
                    when {
                        "already compensating" in detail -> "cancel while compensating"
                        before?.stepStatus == StepStatus.IN_PROGRESS -> "cancel during a call"
                        else -> "cancel"
                    },
                )
                else -> take(BRANCH_OF_EVENT[event] ?: event)
            }
        }
        if (after != null && after.stepStatus == StepStatus.STUCK && before?.stepStatus != StepStatus.STUCK) {
            take("stuck: ${after.stuckReason}")
        }
    }

    companion object {
        private val MANUAL = setOf(SagaEvents.MANUAL_RETRY, SagaEvents.MANUAL_DONE, SagaEvents.MANUAL_ABORT)

        private val BRANCH_OF_EVENT = mapOf(
            SagaEvents.NOT_CALLED to "a claim undone, no time left to call",
            SagaEvents.LATE_RESULT_IGNORED to "a late result ignored",
            SagaEvents.RECORD_FAILED to "an outcome that could not be recorded",
            SagaEvents.RESUME_FAILED to "a saga that could not be run, postponed",
            SagaEvents.HOOK_FAILED to "a hook that threw",
            SagaEvents.NOTHING_TO_UNDO to "a step with nothing to undo",
            SagaEvents.CANCELLED to "a cancellation applied once its call ended",
            SagaEvents.WAIT_STARTED to "a signal step starts waiting",
            SagaEvents.WAIT_TIMED_OUT to "a signal step timed out",
            SagaEvents.MANUAL_COMPENSATED to "markCompensated",
            SagaEvents.CREATED to "created",
        )

        /** Every branch a run should go through: of SagaMachine's decide, move and claim, and of each manual action. */
        val BRANCHES: List<String> = buildList {
            listOf("Done", "Rejected", "NotSent", "Unknown").forEach { add("execute → $it") }
            listOf("Done", "Rejected", "NotSent", "Unknown").forEach { add("replay → $it") }
            listOf("Done", "NotDone", "CannotTell", "CheckFailed", "Rejected").forEach { add("check → $it") }
            listOf("Done", "CannotTell", "CheckFailed", "Rejected").forEach { add("timeout check → $it") }
            add("timeout check answered by a signal received meanwhile")
            add("signal delivered between two timeout checks")
            listOf("Compensated", "CompensationFailed").forEach { add("compensate → $it") }
            listOf("EXECUTE", "REPLAY", "CHECK", "COMPENSATE").forEach { add("lock expired during $it") }
            add("key expired (call)")
            add("key expired (undo)")
            listOf("delivered", "stored", "consumed", "ignored: too late", "ignored: cancelled", "ignored: already received")
                .forEach { add("signal $it") }
            add("hook ran: COMPLETED")
            add("hook ran: FAILED")
            addAll(BRANCH_OF_EVENT.values)
            listOf("CANNOT_TELL", "CHECK_FAILING", "TOO_MANY_ATTEMPTS", "RECORD_FAILED", "NO_SIGNAL", "KEY_EXPIRED", "HOOK_FAILED", "RESUME_FAILING")
                .forEach { add("stuck: $it") }
            listOf("CANNOT_TELL", "CHECK_FAILING", "TOO_MANY_ATTEMPTS", "RECORD_FAILED", "NO_SIGNAL", "HOOK_FAILED", "RESUME_FAILING")
                .forEach { add("retry after $it") }
            add("retry with a new key")
            add("markDone")
            add("markDone on a signal step")
            add("abort")
            add("abort, the current step applied")
            add("abort of a stuck onCompleted")
            add("cancel")
            add("cancel during a call")
            add("cancel while compensating")
        }

        /**
         * The branches the world never takes, and why: holes in the simulation, which the invariants say nothing about.
         * A long hunt fails on any other branch never taken (but [RARELY_TAKEN]), and on one of these once taken, so that
         * the list stays true.
         */
        val KNOWN_HOLES: Map<String, String> = mapOf(
            "a claim undone, no time left to call" to "no pod stalls between a claim and its call (a GC pause of callLock)",
            "abort of a stuck onCompleted" to "the operator only retries a stuck hook",
            "stuck: NO_SIGNAL" to "every signal step of the world has a timeout check",
            "retry after NO_SIGNAL" to "every signal step of the world has a timeout check",
            "timeout check → Rejected" to "a provider decides as soon as its step can wait: a timeout check always finds the event",
        )

        /**
         * The branches the world takes, but too rarely for even the nightly hunt to be sure of them: reported, never
         * required. With why.
         */
        val RARELY_TAKEN: Map<String, String> = mapOf(
            "timeout check answered by a signal received meanwhile" to
                "a timeout check takes at most 5 ms, and an event must arrive within it while the check finds nothing",
            "stuck: RESUME_FAILING" to "a saga fails to run only on database failures, which must come maxAttempts times in a row",
            "retry after RESUME_FAILING" to "a saga fails to run only on database failures, which must come maxAttempts times in a row",
        )
    }
}
