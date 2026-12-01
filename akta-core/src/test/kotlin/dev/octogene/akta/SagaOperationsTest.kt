package dev.octogene.akta

import dev.octogene.akta.memory.InMemorySagaRepository
import dev.octogene.akta.memory.InMemorySagaTransactions
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Timeout
import java.io.IOException
import java.sql.SQLException
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue
import kotlin.time.Clock
import kotlin.time.Duration
import kotlin.time.Duration.Companion.hours
import kotlin.time.Duration.Companion.minutes
import kotlin.time.Duration.Companion.seconds
import kotlin.time.Instant
import kotlin.uuid.Uuid

/** What operators use: stuck reasons, the reads, stats, the listener and markCompensated. */
@Timeout(10)
class SagaOperationsTest {

    private class MutableClock(var now: Instant = Instant.parse("2026-11-21T10:00:00Z")) : Clock {
        override fun now(): Instant = now
        fun advance(d: Duration) { now += d }
    }

    /** Rolls back the [failAt]-th transaction from now (1 = the next one) after its work, as a lost connection would. */
    private class FlakyTransactions(private val inner: SagaTransactions) : SagaTransactions {
        var failAt = 0
        override suspend fun <T> inTransaction(block: () -> T): T = inner.inTransaction {
            val result = block()
            if (failAt > 0 && --failAt == 0) throw SQLException("connection lost: rolled back")
            result
        }
    }

    private val clock = MutableClock()
    private val repository = InMemorySagaRepository()
    private val transactions = FlakyTransactions(InMemorySagaTransactions(repository))
    private val events = mutableListOf<SagaEvent>()
    private var trace: String? = null

    private fun engine(vararg definitions: SagaDefinition<Unit>, config: SagaConfig = SagaConfig(), listeners: List<SagaListener>? = null) =
        SagaEngine(
            transactions, repository, definitions.toList(), KotlinxJsonSagaSerializer(), config, clock,
            traceId = { trace }, listeners = listeners ?: listOf(SagaListener { events += it }),
        )

    private fun SagaEngine.run(id: Uuid) = runBlocking { run(id, clock.now + 10.seconds) }
    private fun SagaEngine.stored(id: Uuid) = runBlocking { find(id)!! }
    private fun SagaEngine.resumeAfter(d: Duration) {
        clock.advance(d)
        runBlocking { resumeDue() }
    }

    /** One step that is never sent: with maxAttempts = 1, the saga is stuck at its first run. */
    private fun notSent(type: String = "NOT_SENT") = saga(type) {
        step("call") { execute { throw StepNotSent("connection refused") } }
    }

    private val once = SagaConfig(maxAttempts = 1)

    // ---- Stuck reasons ------------------------------------------------------------------------

    @Test
    fun `each path to a stuck saga gives its reason and the time it got stuck`() {
        val unknown = saga("CANNOT_TELL") {
            step("call") { execute { throw IOException("read timeout") }; check { CheckResult.CannotTell } }
        }
        val failingCheck = saga("CHECK_FAILING") {
            step("call") { execute { throw IOException("read timeout") }; check { throw IOException("lookup down") } }
        }
        val tooBig = saga("OUTPUT_UNSTORABLE") { step<String>("call") { execute { "x".repeat(100) } } }
        val hook = saga("HOOK_FAILED") {
            step("call") { execute { } }
            onCompleted { error("hook failed") }
        }
        val unrecordable = saga("RECORD_FAILED") {
            awaitSignal<String>("wait", signal = "payment", timeout = 1.hours) { onSignal { error("onSignal bug") } }
        }
        val signal = saga("NO_SIGNAL") { awaitSignal<String>("wait", signal = "payment", timeout = 1.minutes) }
        val definitions = arrayOf(unknown, failingCheck, tooBig, hook, unrecordable, signal, notSent())
        val engine = engine(
            *definitions,
            config = SagaConfig(maxAttempts = 1, settleDelay = 1.seconds, checkRetryDelay = 1.seconds, maxDataBytes = 50),
        )
        val ids = definitions.associate { it.type to engine.create(it, "K-${it.type}") }
        val started = clock.now
        ids.values.forEach { engine.run(it) }
        runBlocking { engine.signal(ids.getValue("RECORD_FAILED"), "payment", "paid") }
        engine.resumeAfter(2.minutes)                                           // checks and the signal timeout

        val reasons = ids.mapValues { (_, id) -> engine.stored(id).stuckReason }
        assertEquals(
            mapOf(
                "CANNOT_TELL" to StuckReason.CANNOT_TELL, "CHECK_FAILING" to StuckReason.CHECK_FAILING,
                "OUTPUT_UNSTORABLE" to StuckReason.OUTPUT_UNSTORABLE, "RECORD_FAILED" to StuckReason.RECORD_FAILED,
                "HOOK_FAILED" to StuckReason.HOOK_FAILED,
                "NO_SIGNAL" to StuckReason.NO_SIGNAL, "NOT_SENT" to StuckReason.TOO_MANY_ATTEMPTS,
            ),
            reasons,
        )
        assertEquals(started, engine.stored(ids.getValue("NOT_SENT")).stuckAt)    // stuck at once
        assertEquals(clock.now, engine.stored(ids.getValue("CANNOT_TELL")).stuckAt)
    }

    @Test
    fun `the actions reported for a saga are exactly those its actions accept`() {
        val unknown = saga("CANNOT_TELL") {
            step("call") { execute { throw IOException("read timeout") }; check { CheckResult.CannotTell } }
        }
        val tooBig = saga("OUTPUT_UNSTORABLE") { step<String>("call") { execute { "x".repeat(100) } } }
        val hook = saga("HOOK_FAILED") {
            step("call") { execute { } }
            onCompleted { error("hook failed") }
        }
        val unrecordable = saga("RECORD_FAILED") {
            awaitSignal<String>("wait", signal = "payment", timeout = 1.hours) { onSignal { error("onSignal bug") } }
        }
        val noSignal = saga("NO_SIGNAL") { awaitSignal<String>("wait", signal = "payment", timeout = 1.minutes) }
        val waiting = saga("WAITING") { awaitSignal<String>("wait", signal = "payment", timeout = 10.hours) }
        val undo = saga("UNDO_STUCK") {
            step("first") { execute { }; compensate { throw IOException("undo failed") } }
            step("second") { execute { throw StepRejected("no") } }
        }
        val idempotent = saga("IDEMPOTENT") {
            step("call") { idempotent(24.hours); execute { throw StepNotSent("connection refused") } }
        }
        val checking = saga("CHECKING") {
            step("call") { execute { throw IOException("read timeout") }; check { CheckResult.CannotTell } }
        }
        val done = saga("COMPLETED") { step("call") { execute { } } }
        val definitions = arrayOf(unknown, tooBig, hook, unrecordable, noSignal, waiting, undo, idempotent, checking, done, notSent())
        val engine = engine(*definitions, config = SagaConfig(maxAttempts = 1, settleDelay = 1.seconds, maxDataBytes = 50))
        val ids = definitions.associate { it.type to engine.create(it, "K-${it.type}") }
        (ids - "CHECKING").values.forEach { engine.run(it) }
        runBlocking { engine.signal(ids.getValue("RECORD_FAILED"), "payment", "paid") }
        engine.resumeAfter(2.minutes)                                           // checks and the signal timeout
        engine.run(ids.getValue("CHECKING"))                                    // CHECKING, not due before a second
        // The output an action needs for each saga's current step, where it needs one.
        val outputs = mapOf("OUTPUT_UNSTORABLE" to "\"x\"", "NO_SIGNAL" to "\"paid\"", "RECORD_FAILED" to "\"paid\"")

        for ((type, id) in ids) {
            val saga = engine.stored(id)
            val reported = engine.actions(saga).associate { it.action to it.allowed }
            val output = outputs[type]
            val accepted = ManualAction.entries.associateWith { action ->
                val before = repository.snapshot()
                try {
                    runBlocking {
                        when (action) {
                            ManualAction.RETRY -> engine.retry(id, "op", runFor = Duration.ZERO)
                            ManualAction.RETRY_WITH_NEW_KEY -> engine.retry(id, "op", newKey = true, runFor = Duration.ZERO)
                            // RECORD_FAILED keeps the signal received: markDone uses it, and takes no value.
                            ManualAction.MARK_DONE -> engine.markDone(id, output.takeIf { type != "RECORD_FAILED" }, "op", runFor = Duration.ZERO)
                            ManualAction.ABORT -> engine.abort(id, "op", currentStepApplied = false, runFor = Duration.ZERO)
                            ManualAction.ABORT_CURRENT_STEP_APPLIED ->
                                engine.abort(id, "op", currentStepApplied = true, output = output, runFor = Duration.ZERO)
                            ManualAction.MARK_COMPENSATED -> engine.markCompensated(id, "op", runFor = Duration.ZERO)
                            ManualAction.CANCEL -> engine.cancel(id, "changed my mind", "op", runFor = Duration.ZERO)
                        }
                    }
                    true
                } catch (_: IllegalArgumentException) {
                    false
                } finally {
                    repository.restore(before)
                }
            }
            // Accepted, but changing nothing, so reported refused: cancel on a saga already compensating, and
            // currentStepApplied on a finishing saga (abort undoes every step either way).
            val expected = when (saga.state) {
                SagaState.COMPENSATING -> accepted + (ManualAction.CANCEL to false)
                SagaState.FINISHING -> accepted + (ManualAction.ABORT_CURRENT_STEP_APPLIED to false)
                else -> accepted
            }
            assertEquals(expected, reported, "$type (${saga.state}, ${saga.stepStatus}, ${saga.stuckReason})")
        }
        // A few that matter on a screen.
        fun allowed(type: String) = engine.actions(engine.stored(ids.getValue(type))).filter { it.allowed }.map { it.action }.toSet()
        assertEquals(
            setOf(ManualAction.RETRY, ManualAction.MARK_DONE, ManualAction.ABORT, ManualAction.ABORT_CURRENT_STEP_APPLIED, ManualAction.CANCEL),
            allowed("CANNOT_TELL"),
        )
        assertEquals(setOf(ManualAction.RETRY, ManualAction.MARK_COMPENSATED), allowed("UNDO_STUCK"))
        assertTrue(ManualAction.RETRY_WITH_NEW_KEY in allowed("IDEMPOTENT"))
        assertEquals(setOf(ManualAction.CANCEL), allowed("CHECKING"))                      // an outcome is unknown: no abort
        assertEquals(setOf(ManualAction.ABORT, ManualAction.CANCEL), allowed("WAITING"))
        assertEquals(emptySet(), allowed("COMPLETED"))
        assertTrue(engine.actions(engine.stored(ids.getValue("COMPLETED"))).all { it.refusal!!.isNotBlank() })
    }

    @Test
    fun `the steps of a saga say where each stands, with what logAs says of its output`() {
        val definition = saga("T") {
            step<String>("hold") { execute { "H-1" }; compensate { throw IOException("stock down") }; logAs { it } }
            step<String>("pay") { execute { "P-1" }; compensate { }; logAs { it } }
            step("confirm") { execute { throw StepRejected("no slot") } }
            step("notify") { execute { } }
        }
        val engine = engine(definition, config = once)
        val id = engine.create(definition, "K-1")
        engine.run(id)                                                          // pay undone, hold's undo stuck

        val steps = runBlocking { engine.steps(id) }!!
        assertEquals(listOf("hold", "pay", "confirm", "notify"), steps.map { it.name })
        assertEquals(
            listOf(StepProgress.CURRENT, StepProgress.UNDONE, StepProgress.NOT_APPLIED, StepProgress.NOT_APPLIED),
            steps.map { it.progress },
        )
        assertEquals(listOf("H-1", "P-1", null, null), steps.map { it.ref })
        assertEquals(clock.now, steps[1].compensatedAt)
        assertNull(steps[0].compensatedAt)                                       // its undo is the one stuck
        assertNull(runBlocking { engine.steps(Uuid.random()) })
    }

    @Test
    fun `the output a stuck step needs is exactly what markDone and abort accept`() {
        val definitions = arrayOf(
            saga("NO_OUTPUT") { step("call") { execute { throw StepNotSent("down") } } },
            saga("REQUIRED") { step<String>("call") { execute { throw StepNotSent("down") } } },
            saga("NULLABLE") { step<String?>("call") { execute { throw StepNotSent("down") } } },
            saga("SAVED") { step<String>("call") { execute { throw StepNotSent("down") } } },
            saga("SIGNAL") { awaitSignal<String>("wait", signal = "payment", timeout = 1.minutes) },
            saga("SIGNAL_KEPT") {
                awaitSignal<String>("wait", signal = "payment", timeout = 1.hours) { onSignal { error("onSignal bug") } }
            },
        )
        val engine = engine(*definitions, config = once)
        val ids = definitions.associate { it.type to engine.create(it, "K-${it.type}") }
        ids.values.forEach { engine.run(it) }
        runBlocking { engine.signal(ids.getValue("SIGNAL_KEPT"), "payment", "paid") }
        engine.resumeAfter(2.minutes)                                           // the signal's timeout, the bug
        // An output saved for the stuck step, as after RECORD_FAILED.
        runBlocking { transactions.inTransaction { repository.saveResult(ids.getValue("SAVED"), 0, "call", "\"found\"", clock.now) } }

        fun accepted(action: suspend () -> Any?): Boolean {
            val before = repository.snapshot()
            return try {
                runBlocking { action() }
                true
            } catch (_: IllegalArgumentException) {
                false
            } finally {
                repository.restore(before)
            }
        }
        val reported = ids.mapValues { (type, id) ->
            val output = runBlocking { engine.steps(id) }!!.single { it.progress == StepProgress.CURRENT }.output
            assertNotNull(output, type)
            val value = "\"given\""
            fun markDone(output: String?) = accepted { engine.markDone(id, output, "op", runFor = Duration.ZERO) }
            fun abort(output: String?) = accepted { engine.abort(id, "op", currentStepApplied = true, output = output, runFor = Duration.ZERO) }
            assertEquals(output.markDone != OutputNeed.REQUIRED, markDone(null), "$type: markDone without an output")
            assertEquals(output.abort != OutputNeed.REQUIRED, abort(null), "$type: abort without an output")
            assertEquals(output.abort != OutputNeed.NONE, abort(value), "$type: abort with an output")
            if (output.signal == null) assertEquals(output.markDone != OutputNeed.NONE, markDone(value), "$type: markDone with an output")
            output.markDone to output.abort
        }
        assertEquals(
            mapOf(
                "NO_OUTPUT" to (OutputNeed.NONE to OutputNeed.NONE),
                "REQUIRED" to (OutputNeed.REQUIRED to OutputNeed.REQUIRED),
                "NULLABLE" to (OutputNeed.OPTIONAL to OutputNeed.OPTIONAL),
                "SAVED" to (OutputNeed.OPTIONAL to OutputNeed.OPTIONAL),
                "SIGNAL" to (OutputNeed.REQUIRED to OutputNeed.REQUIRED),         // no value received: give it
                "SIGNAL_KEPT" to (OutputNeed.NONE to OutputNeed.REQUIRED),        // markDone uses the signal kept
            ),
            reported,
        )
        val kept = runBlocking { engine.steps(ids.getValue("SIGNAL_KEPT")) }!!.single().output!!
        assertEquals("payment" to true, kept.signal to kept.signalKept)
        assertEquals("String", kept.type)
        val nullable = runBlocking { engine.steps(ids.getValue("NULLABLE")) }!!.single().output!!
        assertEquals("String?", nullable.type)
        // A step that is not the current one, or a saga not running forward, has none to give.
        assertNull(runBlocking { engine.steps(ids.getValue("NO_OUTPUT")) }!!.single().output?.type)
    }

    @Test
    fun `a saga's detail is read in one transaction, its history cut to the latest entries`() {
        var count = 0
        val counting = object : SagaTransactions {
            override suspend fun <T> inTransaction(block: () -> T): T = transactions.inTransaction { count++; block() }
        }
        val definition = notSent()
        val engine = SagaEngine(counting, repository, listOf(definition), KotlinxJsonSagaSerializer(), once, clock)
        val id = engine.create(definition, "K-1")
        engine.run(id)
        repeat(10) { runBlocking { counting.inTransaction { repository.log(SagaLogEntry(id, clock.now, 0, "call", SagaEvents.RESUME_FAILED, "n=$it")) } } }
        val all = runBlocking { engine.history(id) }

        count = 0
        val detail = runBlocking { engine.detail(id, historyLimit = 5) }!!
        assertEquals(1, count)
        assertEquals(all.takeLast(5), detail.history)                           // the latest, oldest first
        assertTrue(detail.earlierHistory)
        assertEquals(StuckReason.TOO_MANY_ATTEMPTS, detail.saga.stuckReason)
        assertEquals(listOf(StepProgress.CURRENT), detail.steps!!.map { it.progress })
        assertTrue(detail.actions.any { it.action == ManualAction.RETRY && it.allowed })
        val whole = runBlocking { engine.detail(id, historyLimit = 500) }!!
        assertEquals(all, whole.history)
        assertEquals(false, whole.earlierHistory)
        assertEquals(all.takeLast(3), runBlocking { engine.history(id, limit = 3) })

        // Several sagas, one transaction: those that exist, in the order asked.
        val other = engine.create(definition, "K-2")
        count = 0
        assertEquals(listOf(other, id), runBlocking { engine.findAll(listOf(other, Uuid.random(), id)) }.map { it.id })
        assertEquals(1, count)
        assertNull(runBlocking { engine.detail(Uuid.random()) })
        // A type this engine does not know: no steps, rather than an error.
        val stranger = SagaEngine(transactions, repository, listOf(saga("OTHER") { step("s") { execute { } } }), KotlinxJsonSagaSerializer())
        assertNull(runBlocking { stranger.detail(id) }!!.steps)
    }

    @Test
    fun `leaving STUCK clears the reason, by retry or by markDone`() {
        var fail = true
        val definition = saga("T") {
            step("call") { execute { if (fail) throw StepNotSent("down") } }
            step("next") { execute { } }
        }
        val engine = engine(definition, config = once)
        val retried = engine.create(definition, "K-1")
        val marked = engine.create(definition, "K-2")
        engine.run(retried)
        engine.run(marked)
        assertEquals(StuckReason.TOO_MANY_ATTEMPTS, engine.stored(retried).stuckReason)

        fail = false
        val afterRetry = runBlocking { engine.retry(retried, "operator") }
        val afterMarkDone = runBlocking { engine.markDone(marked, null, "operator") }

        for (saga in listOf(afterRetry, afterMarkDone)) {
            assertEquals(SagaState.COMPLETED, saga.state)
            assertNull(saga.stuckReason)
            assertNull(saga.stuckAt)
        }
    }

    // ---- Reads --------------------------------------------------------------------------------

    @Test
    fun `findStuck lists stuck sagas oldest first, by page and by type`() {
        val a = notSent("A")
        val b = notSent("B")
        val engine = engine(a, b, config = once)
        val early = engine.create(a, "K-0").also { engine.run(it) }
        clock.advance(1.seconds)
        // Stuck at the same instant: the cursor must go on by id.
        val sameInstant = (1..4).map { i -> engine.create(if (i == 2) b else a, "K-$i").also { engine.run(it) } }
        val ids = listOf(early) + sameInstant.sorted()

        val first = runBlocking { engine.findStuck(limit = 2) }
        // As text, the way a page passes it on: read back as the same cursor.
        val cursor = StuckCursor.parse(StuckCursor.after(first.last()).toString())
        assertEquals(StuckCursor.after(first.last()), cursor)
        val second = runBlocking { engine.findStuck(limit = 2, after = cursor) }
        val third = runBlocking { engine.findStuck(limit = 2, after = StuckCursor.after(second.last())) }

        assertEquals(ids, (first + second + third).map { it.id })
        assertEquals(ids - sameInstant[1], runBlocking { engine.findStuck(types = listOf("A")) }.map { it.id })
        for (text in listOf("", "nonsense", "2026-11-22T10:00:00Z", "2026-11-22T10:00:00Z_not-an-id")) {
            assertFailsWith<IllegalArgumentException>(text) { StuckCursor.parse(text) }
        }
    }

    @Test
    fun `history gives a saga's log in order, and historyByTrace a request's`() {
        val definition = saga("T") { step("one") { execute { } }; step("two") { execute { } } }
        val engine = engine(definition)
        trace = "trace-1"
        val id = engine.create(definition, "K-1")
        engine.run(id)
        trace = "trace-2"
        val other = engine.create(definition, "K-2")
        engine.run(other)

        assertEquals(
            listOf(SagaEvents.CREATED, "EXECUTE:Done", "EXECUTE:Done"),
            runBlocking { engine.history(id) }.map { it.event },
        )
        assertTrue(runBlocking { engine.historyByTrace("trace-1") }.all { it.sagaId == id })
        assertEquals(3, runBlocking { engine.historyByTrace("trace-1") }.size)
    }

    @Test
    fun `stats counts unfinished sagas, stuck ones by reason, and the recovery lag`() {
        val stuck = notSent("STUCK")
        val waiting = saga("WAITING") { awaitSignal<String>("wait", signal = "payment", timeout = 30.minutes) }
        val done = saga("DONE") { step("call") { execute { } } }
        val engine = engine(stuck, waiting, done, config = once)
        val created = clock.now
        engine.run(engine.create(stuck, "K-1"))
        engine.run(engine.create(waiting, "K-2"))
        engine.run(engine.create(done, "K-3"))
        engine.create(done, "K-4")                                              // due, never run
        clock.advance(5.minutes)

        val stats = runBlocking { engine.stats() }

        assertEquals(
            mapOf(
                (SagaState.RUNNING to StepStatus.STUCK) to 1L,
                (SagaState.RUNNING to StepStatus.WAITING) to 1L,
                (SagaState.RUNNING to StepStatus.READY) to 1L,
            ),
            stats.unfinished,
        )
        assertEquals(mapOf(StuckReason.TOO_MANY_ATTEMPTS to 1L), stats.stuckByReason)
        assertEquals(created, stats.oldestUnfinishedAt)
        assertEquals(created, stats.oldestDueAt)                                // K-4, waiting 5 minutes
        assertEquals(mapOf((SagaState.RUNNING to StepStatus.WAITING) to 1L), runBlocking { engine.stats(listOf("WAITING")) }.unfinished)
    }

    // ---- Listener -----------------------------------------------------------------------------

    @Test
    fun `the listener gets the log entries after commit, with the saga as it then stood`() {
        val definition = saga("T") {
            step("call") { execute { throw IOException("read timeout") }; check { CheckResult.CannotTell } }
        }
        val engine = engine(definition, config = SagaConfig(settleDelay = 1.seconds))
        val id = engine.create(definition, "K-1")
        engine.run(id)
        engine.resumeAfter(2.seconds)

        val logged = repository.log.filter { it.event != SagaEvents.CREATED }  // create is not reported
        assertEquals(logged, events.map { it.entry })
        val stuck = events.last()
        assertEquals("CHECK:CannotTell", stuck.entry.event)
        assertEquals("T", stuck.sagaType)
        assertEquals(StepStatus.STUCK, stuck.stepStatus)
        assertEquals(StuckReason.CANNOT_TELL, stuck.stuckReason)
        assertEquals(StepStatus.CHECKING, events.first().stepStatus)             // EXECUTE:Unknown
    }

    @Test
    fun `a stored signal that ends the saga is reported with the saga's final state`() {
        val paid = saga("PAID") { awaitSignal<String>("wait", signal = "payment", timeout = 1.minutes) { logAs { it } } }
        val declined = saga("DECLINED") {
            awaitSignal<String>("wait", signal = "payment", timeout = 1.minutes) { onSignal { throw StepRejected("declined") } }
        }
        val engine = engine(paid, declined)
        for ((definition, expected) in listOf(paid to SagaState.COMPLETED, declined to SagaState.FAILED)) {
            val id = engine.create(definition, "K-${definition.type}")
            assertEquals(SignalResult.Stored(id), runBlocking { engine.signal(id, "payment", "P-1") })   // before it waits

            assertEquals(expected, engine.run(id).state)

            val last = events.last { it.entry.sagaId == id }
            assertEquals(SagaEvents.SIGNAL_RECEIVED, last.entry.event)
            assertEquals(expected, last.state)                                  // not RUNNING, as before the signal
            assertTrue(last.entry.detail!!.startsWith("consumed (stored earlier)"))
        }
    }

    @Test
    fun `a cancellation that waited is logged when it takes effect`() {
        val definition = notSent()
        val engine = engine(definition, config = once)
        val id = engine.create(definition, "K-1")
        engine.run(id)                                                          // stuck
        runBlocking { engine.cancel(id, "customer cancelled", "support") }      // waits: the saga stays stuck

        val failed = runBlocking { engine.retry(id, "operator") }               // the claim applies it

        assertEquals(SagaState.FAILED, failed.state)
        val cancelled = repository.log.single { it.event == SagaEvents.CANCELLED }
        assertEquals("customer cancelled", cancelled.detail)
        assertEquals(SagaState.FAILED, events.single { it.entry == cancelled }.state)
    }

    @Test
    fun `a transaction that rolls back reports nothing`() {
        val definition = saga("T") { step("call") { execute { } } }
        val engine = engine(definition)
        val id = engine.create(definition, "K-1")

        transactions.failAt = 2                     // the record transaction: it logged EXECUTE:Done, then rolled back
        assertEquals(SagaState.COMPLETED, engine.run(id).state)                 // recorded again, alone

        assertEquals(listOf("EXECUTE:Done"), events.map { it.entry.event })    // once: the committed one
        assertEquals(1, repository.log.count { it.event == "EXECUTE:Done" })
    }

    @Test
    fun `a listener that throws does not affect the saga`() {
        val definition = saga("T") { step("one") { execute { } }; step("two") { execute { } } }
        val engine = engine(definition, listeners = listOf(SagaListener { error("broken listener") }, SagaListener { events += it }))
        val id = engine.create(definition, "K-1")

        assertEquals(SagaState.COMPLETED, engine.run(id).state)
        assertEquals(2, events.size)                                            // the next listener still runs
    }

    // ---- markCompensated ----------------------------------------------------------------------

    @Test
    fun `markCompensated ends a stuck compensation, and goes on undoing`() {
        val undone = mutableListOf<String>()
        var failed = false
        val definition = saga("T") {
            step("one") { execute { }; compensate { undone += "one" } }
            step("two") { execute { }; compensate { throw IOException("undo failed") } }
            step("three") { execute { throw StepRejected("refused") } }
            onFailed { failed = true }
        }
        val engine = engine(definition, config = once)
        val id = engine.create(definition, "K-1")
        val stuck = engine.run(id)
        assertEquals(SagaState.COMPENSATING to StuckReason.TOO_MANY_ATTEMPTS, stuck.state to stuck.stuckReason)
        assertFailsWith<IllegalArgumentException> { runBlocking { engine.markDone(id, null, "operator") } }

        val done = runBlocking { engine.markCompensated(id, "operator") }       // "two" was undone by hand

        assertEquals(SagaState.FAILED, done.state)
        assertEquals(listOf("one"), undone)
        assertTrue(failed)
        assertTrue(repository.storedResults(id).all { it.compensatedAt != null })
        assertEquals("operator", repository.log.single { it.event == SagaEvents.MANUAL_COMPENSATED }.actor)
    }

    @Test
    fun `markCompensated is refused unless a compensation is stuck`() {
        val definition = notSent()
        val engine = engine(definition, config = once)
        val id = engine.create(definition, "K-1")
        engine.run(id)                                                          // stuck, but forward

        assertFailsWith<IllegalArgumentException> { runBlocking { engine.markCompensated(id, "operator") } }
    }
}
