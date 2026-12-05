package dev.octogene.akta.simulation

import dev.octogene.akta.CallAction
import dev.octogene.akta.SagaEvents
import dev.octogene.akta.SagaLogEntry
import dev.octogene.akta.SagaRecord
import dev.octogene.akta.SagaState
import dev.octogene.akta.StepStatus
import dev.octogene.akta.StuckReason
import org.junit.jupiter.api.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue
import kotlin.time.Duration.Companion.seconds
import kotlin.time.Instant
import kotlin.uuid.Uuid

/** Each invariant of [StepInvariants] catches the state it forbids, and lets the engine's own paths through. */
class StepInvariantsTest {
    private val now = Instant.parse("2026-01-01T00:00:00Z")
    private val id = Uuid.parse("01900000-0000-7000-8000-000000000001")
    private val invariants = StepInvariants(maxAttempts = 4) { _, index -> index == 2 }

    private fun row(
        index: Int = 0,
        status: StepStatus = StepStatus.READY,
        state: SagaState = SagaState.RUNNING,
        call: CallAction? = null,
        attempts: Int = 0,
        failureReason: String? = null,
        stuck: StuckReason? = null,
    ) = SagaRecord(
        id = id, type = "T", key = "item-1", state = state, stepIndex = index, stepStatus = status, attempts = attempts,
        nextAttemptAt = now, lockedUntil = if (status == StepStatus.IN_PROGRESS) now + attempts.seconds else null,
        lastError = null, traceparent = null, createdAt = now, callAction = call, failureReason = failureReason,
        stuckReason = stuck, stuckAt = stuck?.let { now }, stepNames = listOf("step-0", "step-1", "step-2"),
    )

    private fun log(event: String, index: Int = 0, detail: String? = null) =
        Write.Log(SagaLogEntry(id, now, index, "step-$index", event, detail))

    private fun commit(vararg writes: Write) = invariants.committed(writes.toList())

    private val violations get() = invariants.violations.map { it.what }

    @Test
    fun `an execution after an unknown outcome, with nothing checked, is caught`() {
        commit(Write.Row(row()))
        commit(Write.Row(row(status = StepStatus.IN_PROGRESS, call = CallAction.EXECUTE, attempts = 1)))
        commit(log("EXECUTE:Unknown"), Write.Row(row(status = StepStatus.READY, attempts = 1)))   // a bug: not CHECKING
        commit(Write.Row(row(status = StepStatus.IN_PROGRESS, call = CallAction.EXECUTE, attempts = 2)))

        assertEquals(listOf("step 0 executed again, though its last call may have been applied and nothing checked"), violations)
    }

    @Test
    fun `an execution after a check that found nothing, or a human's retry, is the engine's own path`() {
        commit(Write.Row(row()))
        commit(Write.Row(row(status = StepStatus.IN_PROGRESS, call = CallAction.EXECUTE, attempts = 1)))
        commit(log("EXECUTE:Unknown"), Write.Row(row(status = StepStatus.CHECKING, attempts = 1)))
        commit(Write.Row(row(status = StepStatus.IN_PROGRESS, call = CallAction.CHECK, attempts = 1)))
        commit(log("CHECK:NotDone"), Write.Row(row(status = StepStatus.IN_PROGRESS, call = CallAction.EXECUTE, attempts = 2)))
        commit(log("EXECUTE:Unknown"), Write.Row(row(status = StepStatus.STUCK, attempts = 2, stuck = StuckReason.CANNOT_TELL)))
        commit(log(SagaEvents.MANUAL_RETRY), Write.Row(row()))
        commit(Write.Row(row(status = StepStatus.IN_PROGRESS, call = CallAction.EXECUTE, attempts = 1)))

        assertEquals(emptyList(), violations)
        assertTrue(invariants.branches.getValue("check → NotDone") == 1)
        assertTrue(invariants.branches.getValue("retry after CANNOT_TELL") == 1)
    }

    @Test
    fun `a saga that moves back, skips a step or changes once finished is caught`() {
        commit(Write.Row(row()))
        commit(Write.Row(row(index = 2)))                                                         // skipped step 1
        commit(Write.Row(row(index = 1, state = SagaState.COMPENSATING, failureReason = "refused")))
        commit(Write.Row(row(index = 1)))                                                         // back to running
        commit(Write.Row(row(state = SagaState.FAILED, failureReason = "refused")))
        commit(Write.Row(row(state = SagaState.FAILED, failureReason = "refused", attempts = 1)))   // changed once finished

        assertEquals(
            listOf(
                "moved from RUNNING at step 0 to RUNNING at step 2",
                "moved from COMPENSATING at step 1 to RUNNING at step 1",
                "moved from FAILED at step 0 to FAILED at step 0",
            ),
            violations,
        )
    }

    @Test
    fun `counters past maxAttempts, and results that do not match the position, are caught`() {
        commit(Write.Row(row()))
        commit(Write.Result(id, 0), Write.Row(row(index = 1, attempts = 5)))
        commit(Write.Compensated(id, 0), Write.Row(row(index = 1)))                               // undone while running
        commit(Write.Compensated(id, 0))                                                           // twice

        assertEquals(
            listOf(
                "5 attempts, over maxAttempts (4)",
                "RUNNING at step 1, but results {0=true} (true = undone)",
                "step 0 marked compensated twice",
            ),
            violations,
        )
    }

    @Test
    fun `an undo kept by RECORD_FAILED may be marked once more, by markCompensated or a retry`() {
        commit(Write.Row(row()))
        commit(Write.Result(id, 0), Write.Row(row(index = 1)))
        commit(Write.Row(row(state = SagaState.COMPENSATING, failureReason = "refused")))
        commit(
            log(SagaEvents.RECORD_FAILED), Write.Compensated(id, 0),
            Write.Row(row(state = SagaState.COMPENSATING, failureReason = "refused", status = StepStatus.STUCK, stuck = StuckReason.RECORD_FAILED)),
        )
        commit(log(SagaEvents.MANUAL_COMPENSATED), Write.Compensated(id, 0), Write.Row(row(state = SagaState.FAILED, failureReason = "refused")))

        assertEquals(emptyList(), violations)
    }
}
