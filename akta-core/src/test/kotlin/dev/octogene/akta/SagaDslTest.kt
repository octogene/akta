package dev.octogene.akta

import dev.octogene.akta.memory.InMemorySagaRepository
import dev.octogene.akta.memory.InMemorySagaTransactions
import kotlinx.coroutines.runBlocking
import kotlinx.serialization.ExperimentalSerializationApi
import kotlinx.serialization.Serializable
import kotlinx.serialization.SerializationException
import kotlinx.serialization.json.Json
import org.junit.jupiter.api.Test
import kotlin.reflect.typeOf
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNull
import kotlin.test.assertTrue
import kotlin.time.Clock
import kotlin.time.Duration
import kotlin.time.Duration.Companion.hours
import kotlin.time.Duration.Companion.minutes
import kotlin.time.Duration.Companion.seconds
import kotlin.time.Instant
import kotlin.uuid.ExperimentalUuidApi
import kotlin.uuid.Uuid

/** The DSL, and the typed data it declares: saga inputs and step outputs. */
class SagaDslTest {

    @Serializable
    data class BookingRequest(val customerId: String, val start: String, val end: String)

    @Serializable
    data class Hold(val id: String, val warehouse: String)

    /** Not @Serializable: the engine must refuse it at startup. */
    data class Unserializable(val id: String)

    private var now = Instant.parse("2026-11-19T10:00:00Z")
    private val clock = object : Clock {
        override fun now() = now
    }
    private val repository = InMemorySagaRepository()
    private val serializer = KotlinxJsonSagaSerializer()

    private fun engine(vararg definitions: SagaDefinition<*>, config: SagaConfig = SagaConfig()) =
        SagaEngine(InMemorySagaTransactions(repository), repository, definitions.toList(), serializer, config, clock)

    private fun SagaDefinition<Unit>.runFor(key: String): SagaRecord = runBlocking {
        val engine = engine(this@runFor)
        engine.run(engine.create(this@runFor, key), now + 10.seconds)
    }

    // ---- Building sagas ---------------------------------------------------------------------

    @Test
    fun `builds steps in order and passes outputs between them`() {
        val calls = mutableListOf<String>()
        val completed = mutableListOf<String>()
        val definition = saga("ITEM_SETUP") {
            val stock = step<String>("stock") {
                execute { calls += "stock:$key"; "STK-1" }
            }
            step<String>("booking") {
                execute { calls += "booking:${requireResult(stock)}"; "RES-1" }
            }
            onCompleted { completed += key }
        }

        val saga = definition.runFor("item-1")

        assertEquals(SagaState.COMPLETED, saga.state)
        assertEquals(listOf("stock:item-1", "booking:STK-1"), calls)
        assertEquals(listOf("item-1"), completed)
        assertEquals(listOf("stock", "booking"), definition.steps.map { it.name })
        assertEquals(mapOf("stock" to "\"STK-1\"", "booking" to "\"RES-1\""), repository.results(saga.id))  // JSON
    }

    @Test
    fun `a step without a type argument has no output`() {
        val definition = saga("NOTIFY") {
            step("notify") { execute { } }
        }
        val saga = definition.runFor("item-1")

        assertEquals(SagaState.COMPLETED, saga.state)
        assertEquals(mapOf("notify" to null), repository.results(saga.id))
        assertNull(definition.steps.single().outputType)
    }

    @Test
    fun `step of Unit and saga of Unit store nothing, like the forms without a type argument`() {
        val definition = saga<Unit>("NOTIFY") {
            step<Unit>("notify") { execute { } }
        }
        assertNull(definition.inputType)
        assertNull(definition.steps.single().outputType)

        val saga = definition.runFor("item-1")

        assertEquals(SagaState.COMPLETED, saga.state)
        assertNull(saga.input)
        assertEquals(mapOf("notify" to null), repository.results(saga.id))
    }

    @Test
    fun `a definition built by hand drops a Unit input, and refuses a step with a Unit output`() {
        val noOutput = saga("T") { step("x") { execute { } } }.steps.single()
        assertNull(SagaDefinition("T", typeOf<Unit>(), listOf(noOutput)).inputType)
        assertEquals(typeOf<Unit?>(), SagaDefinition("T", typeOf<Unit?>(), listOf(noOutput)).inputType)

        val unitOutput = object : SagaStep<Unit, Unit> by noOutput as SagaStep<Unit, Unit> {
            override val outputType = typeOf<Unit>()
        }
        val error = assertFailsWith<IllegalArgumentException> { SagaDefinition("T", null, listOf(unitOutput)) }
        assertTrue("declares Unit" in error.message!!, error.message)
    }

    @Test
    fun `compensation passes over a step with nothing to undo, without calling it`() {
        val undone = mutableListOf<String?>()
        val failed = mutableListOf<String>()
        val definition = saga("ITEM_SETUP") {
            step("notify") { execute { } }                                    // no compensate: nothing to undo
            step<String>("hold") {
                execute { "H-1" }
                compensate { own -> undone += own }
            }
            step("book") { execute { throw StepRejected("no slot") } }
            onFailed { failed += key }
        }
        assertEquals(listOf(false, true, false), definition.steps.map { it.compensates })

        val saga = definition.runFor("item-1")

        assertEquals(SagaState.FAILED, saga.state)
        assertEquals(listOf<String?>("H-1"), undone)
        assertEquals(listOf("item-1"), failed)                               // reached FAILED through the skip
        assertEquals(emptyMap(), repository.results(saga.id))                // every result marked compensated
        val undo = repository.log.filter { it.event.startsWith("COMPENSATE") || it.event == SagaEvents.NOTHING_TO_UNDO }
        assertEquals(listOf("COMPENSATE:Compensated" to "hold", SagaEvents.NOTHING_TO_UNDO to "notify"), undo.map { it.event to it.stepName })
    }

    @Test
    fun `compensation receives the step's own output`() {
        val released = mutableListOf<Hold?>()
        val failed = mutableListOf<String>()
        val definition = saga("ITEM_SETUP") {
            step<Hold>("hold") {
                execute { Hold("H-1", "north") }
                compensate { own -> released += own }
            }
            step("booking") {
                execute { throw StepRejected("not bookable") }
            }
            onFailed { failed += key }
        }

        val saga = definition.runFor("item-1")

        assertEquals(SagaState.FAILED, saga.state)
        assertEquals(listOf<Hold?>(Hold("H-1", "north")), released)
        assertEquals(listOf("item-1"), failed)
    }

    @Test
    fun `the input and the outputs reach every step, check, compensation and hook, typed`() {
        val seen = mutableListOf<String>()
        var confirmed: Pair<BookingRequest, Hold>? = null
        var checks = 0
        val definition = saga<BookingRequest>("BOOKING") {
            val hold = step<Hold>("hold") {
                execute { seen += "execute ${input.start}"; throw RuntimeException("read timeout") }   // unknown
                checkByLookup { checks++; seen += "check ${input.start}"; listOf(Hold("H-7", "south")) }
            }
            step<String>("booking") {
                execute { seen += "book ${input.customerId} at ${requireResult(hold).warehouse}"; "B-1" }
            }
            onCompleted { confirmed = input to requireResult(hold) }
        }
        val engine = engine(definition)
        val request = BookingRequest("C-1", "2026-12-01", "2026-12-03")
        val id = engine.create(definition, "item-1", request)

        runBlocking { engine.run(id, now + 10.seconds) }
        now += 2.minutes
        runBlocking { engine.resumeDue() }

        assertEquals(SagaState.COMPLETED, repository.find(id)!!.state)
        assertEquals(listOf("execute 2026-12-01", "check 2026-12-01", "book C-1 at south"), seen)
        assertEquals(request to Hold("H-7", "south"), confirmed)              // the check's output was stored
        assertEquals(1, checks)
    }

    @Test
    fun `saga_log records what logAs returns, never the value`() {
        val definition = saga<BookingRequest>("BOOKING") {
            step<Hold>("hold") {
                execute { Hold("H-1", "warehouse with a customer name in it") }
                logAs { it.id }
            }
            step<Hold>("silent") { execute { Hold("H-2", "secret") } }               // no logAs: nothing
            step<String>("token") { execute { "tok-secret" } }                       // a String too: nothing
            step<String>("ref") {
                execute { "R-1" }
                logAs { it }                                                        // an identifier, said so
            }
        }
        val engine = engine(definition)
        val id = engine.create(definition, "item-1", BookingRequest("C-1", "2026-12-01", "2026-12-03"))
        runBlocking { engine.run(id, now + 10.seconds) }

        val details = repository.log.filter { it.event == "EXECUTE:Done" }.map { it.stepName to it.detail }
        assertEquals(listOf("hold" to "ref=H-1", "silent" to null, "token" to null, "ref" to "ref=R-1"), details)
        val everything = repository.log.joinToString { "${it.detail}" }
        assertTrue("C-1" !in everything && "secret" !in everything && "warehouse" !in everything, everything)
    }

    @OptIn(ExperimentalUuidApi::class)
    @Test
    fun `checkByLookup cannot tell when several matches exist`() {
        val step = saga("T") {
            step<String>("stock") {
                execute { "x" }
                checkByLookup { listOf("STK-1", "STK-2") }
            }
        }.steps.single()
        val ctx = SagaContext(Uuid.generateV7(), "item-1", Unit, emptyMap())
        assertEquals(CheckResult.CannotTell, runBlocking { step.check(ctx) })
    }

    @Test
    fun `a step without execute is refused`() {
        assertFailsWith<IllegalArgumentException> {
            saga("T") { step<String>("stock") { checkByLookup { emptyList() } } }
        }
    }

    @Test
    fun `duplicate step names are refused`() {
        assertFailsWith<IllegalArgumentException> {
            saga("T") {
                step("stock") { execute { } }
                step("stock") { execute { } }
            }
        }
    }

    // ---- The engine and the data ------------------------------------------------------------

    @Test
    fun `a type that cannot be serialized is refused when the engine is built`() {
        val definition = saga("T") { step<Unserializable>("stock") { execute { Unserializable("x") } } }
        val error = assertFailsWith<IllegalArgumentException> { engine(definition) }
        assertTrue("step stock" in error.message!!, error.message)
    }

    @Test
    fun `an input over the size limit is refused by create, and nothing is written`() {
        val definition = saga<BookingRequest>("BOOKING") { step("x") { execute { } } }
        val engine = engine(definition, config = SagaConfig(maxDataBytes = 50))

        assertFailsWith<IllegalArgumentException> {
            engine.create(definition, "item-1", BookingRequest("C-1", "2026-12-01", "a".repeat(100)))
        }
        assertTrue(repository.log.isEmpty())
    }

    @Test
    fun `an output that cannot be stored makes the step stuck without calling again`() {
        var calls = 0
        val definition = saga("T") {
            step<String>("stock") { execute { calls++; "x".repeat(100) } }
        }
        val engine = engine(definition, config = SagaConfig(maxDataBytes = 50))
        val saga = runBlocking { engine.run(engine.create(definition, "item-1"), now + 10.seconds) }

        assertEquals(StepStatus.STUCK, saga.stepStatus)
        assertTrue(saga.lastError!!.startsWith("The call was made, but its output could not be stored"))
        assertTrue("xxxx" !in saga.lastError)                                // the value is not in the error
        now += 1.minutes
        runBlocking { engine.resumeDue() }
        assertEquals(1, calls)
    }

    @Test
    @OptIn(ExperimentalUuidApi::class)
    fun `data that cannot be read makes no call, and the saga is postponed`() {
        var calls = 0
        val definition = saga<BookingRequest>("BOOKING") { step("x") { execute { calls++ } } }
        val engine = engine(definition)
        // A saga written by "another version": its input cannot be read as a BookingRequest.
        val id = Uuid.generateV7()
        repository.insert(
            SagaRecord(
                id = id, type = "BOOKING", key = "item-1", state = SagaState.RUNNING, stepIndex = 0,
                stepStatus = StepStatus.READY, attempts = 0, nextAttemptAt = now, lockedUntil = null, lastError = null,
                traceparent = null, createdAt = now, input = """{"customerId": 42""", stepNames = listOf("x"),
            ),
            now,
        )

        val result = runBlocking { engine.resumeDue() }

        assertTrue(result.failures.getValue(id) is SagaDataException)
        assertEquals(0, calls)
        assertEquals(StepStatus.READY, repository.find(id)!!.stepStatus)
        assertEquals(1, repository.log.count { it.event == SagaEvents.RESUME_FAILED })
    }

    @Serializable
    data class Order(val email: String, val note: String, val quantity: Int)

    /**
     * A saga of "another version", whose input [input] cannot be read as an [Order], resumed until it stops
     * (RESUME_FAILING), with [json]. Returns the saga, and every error the engine gave on the way.
     */
    @OptIn(ExperimentalUuidApi::class)
    private fun unreadableOrder(input: String, json: Json): Pair<SagaRecord, List<Throwable>> {
        val definition = saga<Order>("ORDER") { step("x") { execute { } } }
        val config = SagaConfig(maxAttempts = 2)
        val engine = SagaEngine(
            InMemorySagaTransactions(repository), repository, listOf(definition), KotlinxJsonSagaSerializer(json), config, clock,
        )
        val id = Uuid.generateV7()
        repository.insert(
            SagaRecord(
                id = id, type = "ORDER", key = "order-1", state = SagaState.RUNNING, stepIndex = 0,
                stepStatus = StepStatus.READY, attempts = 0, nextAttemptAt = now, lockedUntil = null, lastError = null,
                traceparent = null, createdAt = now, input = input, stepNames = listOf("x"),
            ),
            now,
        )
        val errors = (1..config.maxAttempts).map {
            runBlocking { engine.resumeDue() }.failures.getValue(id).also { now += 1.hours }
        }
        val saga = repository.find(id)!!
        assertEquals(StuckReason.RESUME_FAILING, saga.stuckReason)
        return saga to errors
    }

    /** Everything about [errors] and [saga] that operators and logs see: messages, causes, traces, history. */
    private fun seen(saga: SagaRecord, errors: List<Throwable>): List<String> =
        listOfNotNull(saga.lastError) +
            repository.log.filter { it.sagaId == saga.id }.mapNotNull { it.detail } +
            errors.flatMap { e -> generateSequence(e) { it.cause }.map { it.toString() } + e.stackTraceToString() }

    private val personal = """{"email":"jane.doe@example.com","note":"call after 6pm, door code 4512","quantity":"""

    @Test
    fun `an error reading data says what and where, never the data, at most the value it could not read`() {
        val (saga, errors) = unreadableOrder(personal + """99999999999}""", KotlinxJsonSagaSerializer.DefaultJson)

        val lastError = saga.lastError!!
        assertTrue("the input of saga ${saga.id}" in lastError, lastError)
        assertTrue("\$.quantity" in lastError, lastError)                     // where
        assertTrue("99999999999" in lastError, lastError)                      // the one value it could not read
        for (text in seen(saga, errors)) {
            assertTrue("jane.doe" !in text && "door code" !in text, text)        // never the rest of the input
            assertTrue("JSON input" !in text, text)
        }
    }

    @Test
    @OptIn(ExperimentalSerializationApi::class)
    fun `the input stays out of the errors with a Json of the application's in debug mode`() {
        val debug = Json { exceptionsWithDebugInfo = true }
        // As kotlinx itself reports it: the excerpt of the input is in the message.
        val raw = assertFailsWith<SerializationException> { debug.decodeFromString<Order>(personal + "99999999999}") }
        assertTrue("jane.doe" in raw.message.orEmpty(), raw.message)

        val (saga, errors) = unreadableOrder(personal + """99999999999}""", debug)

        assertTrue("\$.quantity" in saga.lastError!!, saga.lastError)
        for (text in seen(saga, errors)) {
            assertTrue("jane.doe" !in text && "door code" !in text, text)
            assertTrue("JSON input" !in text, text)
        }
    }

    // ---- Steps changed under running sagas --------------------------------------------------

    private val labels = mutableListOf<String>()
    private var carrierUp = false

    /** A shipment of [steps] names, in that order: print-label counts its calls, notify-carrier fails until [carrierUp]. */
    private fun shipment(vararg steps: String) = saga("SHIPMENT") {
        for (name in steps) {
            step<String>(name) {
                execute {
                    when (name) {
                        "print-label", "create-label" -> "LBL-${labels.size + 1}".also { labels += it }
                        "notify-carrier", "call-carrier" -> if (carrierUp) "CAR-1" else throw StepNotSent("carrier API: 502")
                        else -> name.uppercase()
                    }
                }
                compensate { }
            }
        }
    }

    /**
     * A shipment the version with [steps] left stuck on notify-carrier, retried there (left due, not run), then picked
     * up by the recovery job of the version with [now].
     */
    private fun retriedAfterDeploy(steps: List<String>, now: List<String>): SagaRecord {
        val before = shipment(*steps.toTypedArray())
        val config = SagaConfig(maxAttempts = 1)
        val id = engine(before, config = config).create(before, "shipment:5")
        runBlocking { engine(before, config = config).run(id, this@SagaDslTest.now + 10.seconds) }
        assertEquals(StepStatus.STUCK, repository.find(id)!!.stepStatus)
        runBlocking { engine(before, config = config).retry(id, "alice", runFor = Duration.ZERO) }
        carrierUp = true
        runBlocking { engine(shipment(*now.toTypedArray()), config = config).resumeDue() }
        return repository.find(id)!!
    }

    /** The saga stopped on [saga], RESUME_FAILING, by a definition whose step [index] is no longer [was]. */
    private fun assertStoppedByChange(saga: SagaRecord, index: Int, was: String, now: String) {
        assertEquals(StuckReason.RESUME_FAILING, saga.stuckReason, saga.lastError)
        val lastError = saga.lastError!!
        assertTrue("was created with step $index '$was', but saga type SHIPMENT now has $now there" in lastError, lastError)
        assertTrue("only steps appended at the end are safe" in lastError, lastError)
    }

    @Test
    fun `a step inserted before the current one stops the saga, instead of running a step it did again`() {
        val saga = retriedAfterDeploy(
            steps = listOf("pack", "print-label", "notify-carrier"),
            now = listOf("pack", "weigh", "print-label", "notify-carrier"),
        )

        assertStoppedByChange(saga, 1, "print-label", "'weigh'")
        assertEquals(listOf("LBL-1"), labels)                                   // no second label, no weighing
    }

    @Test
    fun `a step renamed before the current one stops the saga, instead of losing its output`() {
        val saga = retriedAfterDeploy(
            steps = listOf("pack", "print-label", "notify-carrier"),
            now = listOf("pack", "create-label", "notify-carrier"),
        )

        assertStoppedByChange(saga, 1, "print-label", "'create-label'")
    }

    @Test
    fun `a saga keeps the step names of its creation, whatever step it is on`() {
        val shipment = shipment("pack", "print-label", "notify-carrier")
        val engine = engine(shipment, config = SagaConfig(maxAttempts = 1))
        val id = engine.create(shipment, "shipment:5")
        val names = listOf("pack", "print-label", "notify-carrier")
        assertEquals(names, repository.find(id)!!.stepNames)

        val stuck = runBlocking { engine.run(id, now + 10.seconds) }
        assertEquals(2 to names, stuck.stepIndex to stuck.stepNames)

        carrierUp = true
        val done = runBlocking { engine.retry(id, "alice") }
        assertEquals(SagaState.COMPLETED, done.state)
        assertEquals(names, done.stepNames)
    }

    @Test
    fun `the current step renamed stops the saga, even before anything was sent`() {
        val saga = retriedAfterDeploy(
            steps = listOf("pack", "print-label", "notify-carrier"),                  // StepNotSent: never sent
            now = listOf("pack", "print-label", "call-carrier"),
        )

        assertStoppedByChange(saga, 2, "notify-carrier", "'call-carrier'")
        assertEquals(listOf("pack", "print-label"), repository.storedResults(saga.id).map { it.stepName })   // call-carrier not called
    }

    @Test
    fun `the current step renamed after a call may have been sent stops the saga, and resumes on the version it ran with`() {
        val before = shipment("pack", "print-label", "notify-carrier")
        val config = SagaConfig(maxAttempts = 1)
        val id = engine(before, config = config).create(before, "shipment:5")
        runBlocking { engine(before, config = config).run(id, now + 10.seconds) }
        // As a call of unknown outcome leaves it: to be checked, the old step's call may have been applied.
        val stuck = repository.find(id)!!
        repository.save(stuck.copy(stepStatus = StepStatus.CHECKING, stuckReason = null, stuckAt = null, nextAttemptAt = now), now)
        carrierUp = true

        val after = engine(shipment("pack", "print-label", "call-carrier"), config = config)
        assertEquals(setOf(id), runBlocking { after.resumeDue() }.failures.keys)

        val saga = repository.find(id)!!
        assertStoppedByChange(saga, 2, "notify-carrier", "'call-carrier'")
        assertEquals(StepStatus.CHECKING, saga.stuckFrom)
        assertEquals(listOf("pack", "print-label"), repository.storedResults(id).map { it.stepName })  // call-carrier not called

        // The version it ran with, deployed again: the saga resumes its check (none here: an operator decides).
        val resumed = runBlocking { engine(before, config = config).retry(id, "alice") }
        assertEquals(StuckReason.CANNOT_TELL, resumed.stuckReason, resumed.lastError)
    }

    @Test
    fun `a step changed after the current one stops the saga too, before it gets there`() {
        val saga = retriedAfterDeploy(
            steps = listOf("pack", "print-label", "notify-carrier", "track"),
            now = listOf("pack", "print-label", "notify-carrier", "insure", "track"),
        )

        assertStoppedByChange(saga, 3, "track", "'insure'")
        assertEquals(listOf("pack", "print-label"), repository.storedResults(saga.id).map { it.stepName })
    }

    @Test
    fun `a step removed from the end stops the saga, instead of finishing without it`() {
        val saga = retriedAfterDeploy(
            steps = listOf("pack", "print-label", "notify-carrier", "track"),
            now = listOf("pack", "print-label", "notify-carrier"),
        )

        assertStoppedByChange(saga, 3, "track", "no step")
    }

    @Test
    fun `no manual action is taken on a saga whose steps changed, and its page says why`() {
        val saga = retriedAfterDeploy(
            steps = listOf("pack", "print-label", "notify-carrier"),
            now = listOf("pack", "create-label", "notify-carrier"),
        )
        assertStoppedByChange(saga, 1, "print-label", "'create-label'")
        val after = engine(shipment("pack", "create-label", "notify-carrier"), config = SagaConfig(maxAttempts = 1))
        val logged = repository.log.size

        // Each would act on the deployed step at the saga's index, which is not the saga's: refused, nothing written.
        val refusals = listOf(
            assertFailsWith<IllegalArgumentException> { runBlocking { after.retry(saga.id, "alice") } },
            assertFailsWith<IllegalArgumentException> { runBlocking { after.markDone(saga.id, "\"LBL-9\"", "alice") } },
            assertFailsWith<IllegalArgumentException> { runBlocking { after.abort(saga.id, "alice", currentStepApplied = true, output = "\"CAR-1\"") } },
            assertFailsWith<IllegalArgumentException> { runBlocking { after.abort(saga.id, "alice", currentStepApplied = false) } },
        )
        refusals.forEach { assertTrue("its steps changed under the saga" in it.message.orEmpty(), it.message) }
        assertEquals(logged, repository.log.size)
        assertEquals(listOf("pack", "print-label"), repository.storedResults(saga.id).map { it.stepName })

        // The screen offers none of them, for the same reason; cancel only records the request.
        val offered = after.actions(repository.find(saga.id)!!).filter { it.allowed }.map { it.action }
        assertEquals(listOf(ManualAction.CANCEL), offered)

        // The version it was created with, deployed again: the saga is resumed.
        val resumed = runBlocking { engine(shipment("pack", "print-label", "notify-carrier"), config = SagaConfig(maxAttempts = 1)).retry(saga.id, "alice") }
        assertEquals(SagaState.COMPLETED, resumed.state, resumed.lastError)
    }

    @Test
    fun `a compensating saga whose steps changed is stopped, not passed over a step with nothing to undo`() {
        val refunds = mutableListOf<String>()
        var refundUp = false
        /** A payment: charge has an undo (a refund, down at first); reserve and notify none, and notify refuses. */
        fun payment(vararg steps: String) = saga("PAYMENT") {
            for (name in steps) {
                when (name) {
                    "charge" -> step<String>("charge") {
                        execute { "PAY-1" }
                        compensate { if (refundUp) refunds += "PAY-1" else throw RuntimeException("refunds down") }
                    }
                    "notify" -> step<String>("notify") { execute { throw StepRejected("no address") } }
                    else -> step<String>(name) { execute { name } }
                }
            }
        }
        val before = payment("reserve", "charge", "notify")
        val config = SagaConfig(maxAttempts = 3)
        val id = engine(before, config = config).create(before, "order:7")
        val undoing = runBlocking { engine(before, config = config).run(id, now + 10.seconds) }
        assertEquals(SagaState.COMPENSATING to 1, undoing.state to undoing.stepIndex)           // charge's refund failed

        // A deploy reorders the steps: at index 1 is now notify, and before it reserve, both with nothing to undo.
        refundUp = true
        now += 2.minutes
        val failures = runBlocking { engine(payment("reserve", "notify", "charge"), config = config).resumeDue() }.failures

        assertTrue(failures.getValue(id) is SagaDataException)
        val saga = repository.find(id)!!
        assertEquals(SagaState.COMPENSATING to 1, saga.state to saga.stepIndex)                 // not passed over
        assertTrue(repository.log.none { it.event == SagaEvents.NOTHING_TO_UNDO })
        assertEquals(null, repository.storedResults(id).single { it.stepName == "charge" }.compensatedAt)

        // The version it was created with refunds the charge, then goes on.
        now += 2.minutes
        runBlocking { engine(before, config = config).resumeDue() }
        assertEquals(SagaState.FAILED, repository.find(id)!!.state)
        assertEquals(listOf("PAY-1"), refunds)
    }

    @Test
    fun `a finishing saga runs its hook whatever changed in its steps, since it calls none of them`() {
        var hookRuns = 0
        /** A shipment refused at notify, whose onFailed throws the first time. */
        fun shipment(last: String) = saga("SHIPMENT") {
            step<String>("pack") { execute { "PACK" }; compensate { } }
            step<String>("notify") { execute { throw StepRejected("no address") } }
            step<String>(last) { execute { last } }
            onFailed { if (++hookRuns == 1) throw IllegalStateException("items table locked") }
        }
        val before = shipment("ship")
        val id = engine(before).create(before, "shipment:8")
        val finishing = runBlocking { engine(before).run(id, now + 10.seconds) }
        assertEquals(SagaState.FINISHING, finishing.state)                                        // onFailed threw

        // A deploy renames a step the saga never reached. Its hook reads outputs by name, and calls no step.
        now += 2.minutes
        val failures = runBlocking { engine(shipment("deliver")).resumeDue() }.failures

        assertEquals(emptyMap(), failures)
        assertEquals(SagaState.FAILED, repository.find(id)!!.state)
        assertEquals(2, hookRuns)
    }

    @Test
    fun `a saga created by a version that appended a step is left to that version, and stopped after a rollback`() {
        carrierUp = true
        val v1 = shipment("pack", "print-label", "notify-carrier")
        val v2 = shipment("pack", "print-label", "notify-carrier", "track")

        // A rolling deploy: a pod still on v1 picks up a saga v2 created. It postpones it, calling nothing; v2 runs it.
        val rolling = engine(v2).create(v2, "shipment:9")
        assertEquals(setOf(rolling), runBlocking { engine(v1).resumeDue() }.failures.keys)
        assertEquals(emptyList(), labels)
        now += 2.minutes
        runBlocking { engine(v2).resumeDue() }
        assertEquals(SagaState.COMPLETED, repository.find(rolling)!!.state)

        // A rollback to v1: the sagas v2 created stop (RESUME_FAILING), saying why, until v2 is deployed again. Run on,
        // v1 would complete them without their last step.
        val config = SagaConfig(maxAttempts = 1)
        val stranded = engine(v2, config = config).create(v2, "shipment:10")
        runBlocking { engine(v1, config = config).resumeDue() }
        assertStoppedByChange(repository.find(stranded)!!, 3, "track", "no step")
        val resumed = runBlocking { engine(v2, config = config).retry(stranded, "alice") }
        assertEquals(SagaState.COMPLETED, resumed.state)
        assertEquals(setOf("pack", "print-label", "notify-carrier", "track"), repository.storedResults(stranded).map { it.stepName }.toSet())
    }

    @Test
    fun `steps appended at the end are run, the one change safe for running sagas`() {
        val saga = retriedAfterDeploy(
            steps = listOf("pack", "print-label", "notify-carrier"),
            now = listOf("pack", "print-label", "notify-carrier", "track"),
        )

        assertEquals(SagaState.COMPLETED, saga.state)
        assertEquals(listOf("LBL-1"), labels)
        assertEquals(setOf("pack", "print-label", "notify-carrier", "track"), repository.storedResults(saga.id).map { it.stepName }.toSet())
        assertEquals(listOf("pack", "print-label", "notify-carrier"), saga.stepNames)   // as created: appending is not a change
    }

    @Test
    fun `markDone checks the output against the step's type`() {
        val definition = saga("T") {
            val hold = step<Hold>("hold") { execute { throw RuntimeException("timeout") } }   // no check: stuck
            step<String>("next") { execute { requireResult(hold).id } }
        }
        val engine = engine(definition)
        val id = engine.create(definition, "item-1")
        runBlocking { engine.run(id, now + 10.seconds) }
        now += 2.minutes
        runBlocking { engine.resumeDue() }
        assertEquals(StepStatus.STUCK, repository.find(id)!!.stepStatus)

        assertFailsWith<IllegalArgumentException> { runBlocking { engine.markDone(id, """{"id":"H-1"}""", "alice") } }
        assertFailsWith<IllegalArgumentException> { runBlocking { engine.markDone(id, null, "alice") } }
        // Written by hand: other spacing and key order. Stored as the engine encodes the step's own output.
        val done = runBlocking { engine.markDone(id, """{ "warehouse": "north", "id": "H-1" }""", "alice") }

        assertEquals(SagaState.COMPLETED, done.state)
        assertEquals("\"H-1\"", repository.results(id)["next"])              // the next step read it, typed
        assertEquals(serializer.encode(Hold("H-1", "north"), typeOf<Hold>()), repository.results(id)["hold"])
    }

    @Test
    fun `after a record failure the output is kept, and markDone continues with it`() {
        val definition = saga("T") { step<Hold>("hold") { execute { Hold("H-1", "north") } } }
        val store = RefusingLog(repository, "EXECUTE:Done")
        val engine = SagaEngine(InMemorySagaTransactions(repository), store, listOf(definition), KotlinxJsonSagaSerializer(), SagaConfig(), clock)
        val saga = runBlocking { engine.run(engine.create(definition, "item-1"), now + 10.seconds) }
        assertEquals(StepStatus.STUCK, saga.stepStatus)
        assertTrue("H-1" !in saga.lastError!!)                                 // not in the error text

        store.refusing = false
        val done = runBlocking { engine.markDone(saga.id, output = null, actor = "alice") }
        assertEquals(SagaState.COMPLETED, done.state)
        assertEquals("""{"id":"H-1","warehouse":"north"}""", repository.results(saga.id)["hold"])
    }

    @Test
    fun `a block declared twice is refused, instead of silently replacing the first`() {
        fun refused(block: StepBuilder<Unit, String>.() -> Unit) =
            assertFailsWith<IllegalStateException> { saga("T") { step<String>("s") { execute { "x" }; block() } } }.message!!
        assertTrue(refused { execute { "y" } }.contains("execute already declared for step 's'"))
        assertTrue(refused { compensate { }; compensate { } }.contains("compensate"))
        assertTrue(refused { check { CheckResult.NotDone }; checkByLookup { emptyList() } }.contains("check"))
        assertTrue(refused { logAs { it }; logAs { null } }.contains("logAs"))
        assertTrue(refused { idempotent(1.hours); idempotent(2.hours) }.contains("idempotent"))
        assertFailsWith<IllegalStateException> {
            saga("T") { awaitSignal<String>("w", "payment", 1.hours) { onSignal { }; onSignal { } } }
        }
        assertFailsWith<IllegalStateException> { saga("T") { step("s") { execute { } }; onCompleted { }; onCompleted { } } }
        assertFailsWith<IllegalStateException> { saga("T") { step("s") { execute { } }; onFailed { }; onFailed { } } }
    }

    @Test
    fun `blank step names, signal names and keys are refused`() {
        assertFailsWith<IllegalArgumentException> { saga("T") { step(" ") { execute { } } } }
        assertFailsWith<IllegalArgumentException> { saga("T") { awaitSignal<String>("w", signal = "", timeout = 1.hours) } }
        val definition = saga("T") { step("s") { execute { } } }
        assertFailsWith<IllegalArgumentException> { engine(definition).create(definition, "  ") }
    }

    @Test
    fun `two refs of the same step are equal`() {
        lateinit var first: StepRef<String>
        val definition = saga("T") { first = step<String>("s") { execute { "x" } } }
        assertEquals<StepRef<*>>(first, definition.steps.single().ref)
        assertEquals(setOf<StepRef<*>>(StepRef<String>("s")), setOf(first, StepRef<String>("s")))
    }
}
