package dev.octogene.akta.simulation

import dev.octogene.akta.SagaLogEntry
import dev.octogene.akta.SagaRecord
import dev.octogene.akta.SagaRepository
import dev.octogene.akta.SagaState
import dev.octogene.akta.SagaTransactions
import dev.octogene.akta.StepResultRecord
import dev.octogene.akta.memory.InMemorySagaRepository
import dev.octogene.akta.memory.InMemorySagaTransactions
import kotlinx.coroutines.test.runTest
import kotlin.time.Clock
import kotlin.time.Duration
import kotlin.time.Duration.Companion.hours
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.minutes
import kotlin.time.Instant
import kotlin.uuid.Uuid

/**
 * [SagaWorld] in memory, on one thread and in virtual time. Nothing varies but the [choices]: coroutines run on a
 * single-threaded test dispatcher, and time is the dispatcher's virtual time. So the same choices replay the same run,
 * exactly, in milliseconds: a seed that breaks an invariant can be replayed and debugged, and a property test can
 * shrink a failing script.
 *
 * Transactions never interleave here (each is a plain block on the only thread), unlike PostgreSQL's: the
 * interleavings explored are those between transactions and around calls, where the engine's claim, call and record
 * cycle can race. SagaStressIT runs the same world against PostgreSQL.
 */
class SagaSimulation(
    private val choices: Choices,
    private val sagaCount: Int,
    private val podCount: Int,
    /** How long the sagas have, in virtual time, to finish. */
    private val timeLimit: Duration = 6.hours,
) {
    /** Runs the world to its end, and checks every invariant. */
    fun run(): SimulationResult {
        val world = SagaWorld(choices, sagaCount, podCount, InMemoryDatabase())
        var finished = false
        runTest(timeout = 5.minutes) {
            val start = Instant.parse("2026-01-01T00:00:00Z")
            // The dispatcher's virtual time: delays and withTimeout move it, and only they do.
            val clock = object : Clock {
                override fun now() = start + testScheduler.currentTime.milliseconds
            }
            finished = world.simulate(clock, timeLimit)
        }
        return world.result(finished)
    }
}

/** The engine's tables in an [InMemorySagaRepository], and the items in a map rolled back with them. */
private class InMemoryDatabase : WorldDatabase {
    private val repository = InMemorySagaRepository()

    override val inOrder = true
    private var items = HashMap<String, Item>()

    override val transactions = object : SagaTransactions {
        private val inner = InMemorySagaTransactions(repository)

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

    override fun repository(): SagaRepository = repository

    override fun insertItem(key: String) {
        items[key] = Item("PENDING")
    }

    override fun hookRan(key: String, status: String) {
        val item = items.getValue(key)
        items[key] = item.copy(status = status, hookRuns = item.hookRuns + 1)
    }

    override fun running(ids: List<Uuid>) = ids.filter { repository.find(it)?.state == SagaState.RUNNING }.toSet()

    override fun unfinished(ids: List<Uuid>) = ids.count { repository.find(it)?.state?.isFinished == false }

    override fun sagas(ids: List<Uuid>): List<SagaRecord> = ids.mapNotNull { repository.find(it) }

    override fun stepResults(id: Uuid): List<StepResultRecord> = repository.stepResults(id)

    override fun history(id: Uuid): List<SagaLogEntry> = repository.history(id)

    override fun items(): Map<String, Item> = items.toSortedMap()
}
