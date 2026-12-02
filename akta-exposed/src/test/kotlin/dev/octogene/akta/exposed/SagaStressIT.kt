package dev.octogene.akta.exposed

import dev.octogene.akta.SagaLogEntry
import dev.octogene.akta.SagaRecord
import dev.octogene.akta.SagaRepository
import dev.octogene.akta.StepResultRecord
import dev.octogene.akta.simulation.Item
import dev.octogene.akta.simulation.SagaWorld
import dev.octogene.akta.simulation.SeededChoices
import dev.octogene.akta.simulation.WorldDatabase
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.runBlocking
import org.jetbrains.exposed.v1.jdbc.transactions.TransactionManager
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance
import kotlin.random.Random
import kotlin.test.fail
import kotlin.time.Clock
import kotlin.time.Duration.Companion.seconds
import kotlin.uuid.Uuid

/**
 * The world of akta-simulation ([SagaWorld]) against PostgreSQL: many sagas, several pods resuming them concurrently,
 * an operator, a listener, customers cancelling, and everything failing at random, pods dying mid-call included. Here
 * the pods run on several threads and the transactions are PostgreSQL's, so the engine's row locks, SKIP LOCKED and
 * READ COMMITTED are exercised too; the in-memory runs (SagaSimulationTest) cannot cover those.
 *
 * Run with `./gradlew stressTest` (Docker required). Options: -Dsaga.sagas=300 -Dsaga.pods=3
 * -Dsaga.seed=42 -Dsaga.timeout=180 (seconds) -Dsaga.pool=40 (connections shared by every pod: a small pool makes
 * them wait for one, as many pods on one database do). Runs are concurrent, so a seed does not replay a
 * run exactly, but it reproduces the same mix of failures.
 */
@Tag("stress")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class SagaStressIT {
    private val sagaCount = System.getProperty("saga.sagas")?.toInt() ?: 300
    private val podCount = System.getProperty("saga.pods")?.toInt() ?: 3
    private val seed = System.getProperty("saga.seed")?.toLong() ?: Random.nextLong()
    private val timeout = (System.getProperty("saga.timeout")?.toLong() ?: 180).seconds
    private val poolSize = System.getProperty("saga.pool")?.toInt() ?: 40

    private val pg = PostgresFixture(durable = false)

    @BeforeAll
    fun start() {
        pg.start(poolSize = poolSize)
        pg.resetSchema(
            "CREATE TABLE item (key text PRIMARY KEY, status text NOT NULL, hook_runs int NOT NULL DEFAULT 0)",
        )
    }

    @AfterAll
    fun stop() = pg.close()

    /** The engine's tables and the item table, in PostgreSQL. The hooks write items in the engine's transaction. */
    private inner class PostgresDatabase : WorldDatabase {
        override val transactions = ExposedSagaTransactions(pg.database)

        override fun repository(): SagaRepository = ExposedSagaRepository()

        override fun insertItem(key: String) {
            TransactionManager.current().exec("INSERT INTO item (key, status) VALUES ('$key', 'PENDING')")
        }

        override fun hookRan(key: String, status: String) {
            TransactionManager.current().exec(
                "UPDATE item SET status = '$status', hook_runs = hook_runs + 1 WHERE key = '$key'",
            )
        }

        // Every saga in the table is one of this run's.
        override fun running(ids: List<Uuid>): Set<Uuid> =
            pg.query("SELECT id FROM saga WHERE state = 'RUNNING'") { Uuid.parse(it.getString(1)) }.toSet()

        override fun unfinished(ids: List<Uuid>): Int =
            pg.long("SELECT count(*) FROM saga WHERE state IN ('RUNNING', 'COMPENSATING', 'FINISHING')").toInt()

        override fun sagas(ids: List<Uuid>): List<SagaRecord> = pg.sql { ids.mapNotNull { ExposedSagaRepository().find(it) } }

        override fun stepResults(id: Uuid): List<StepResultRecord> = pg.sql { ExposedSagaRepository().stepResults(id) }

        override fun history(id: Uuid): List<SagaLogEntry> = pg.sql { ExposedSagaRepository().history(id) }

        override fun items(): Map<String, Item> =
            pg.query("SELECT key, status, hook_runs FROM item") { it.getString(1) to Item(it.getString(2), it.getInt(3)) }.toMap()
    }

    @Test
    fun `random failures never break the invariants`() {
        println("SagaStressIT: $sagaCount sagas, $podCount pods, $poolSize connections, seed $seed (rerun with -Dsaga.seed=$seed)")
        val world = SagaWorld(SeededChoices(seed), sagaCount, podCount, PostgresDatabase())
        val started = System.nanoTime()
        // Several threads, as on a real server.
        val finished = runBlocking(Dispatchers.Default) { world.simulate(Clock.System, timeout) }
        val result = world.result(finished)
        println("SagaStressIT finished in %.1f s (seed $seed)\n%s".format((System.nanoTime() - started) / 1e9, result.summary))

        val problems = result.problems.toMutableList()
        if (sagaCount >= 300) {
            // The common shapes must have been reached, or the invariants prove nothing about them.
            SagaWorld.commonShapes.filter { result.shapes[it] == 0 }.forEach { problems += "never happened, a hole in the test: $it" }
        }
        if (problems.isNotEmpty()) fail("${problems.size} invariant violations (seed $seed):\n" + problems.take(50).joinToString("\n"))
    }
}
