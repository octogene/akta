package dev.octogene.akta.exposed

import org.jetbrains.exposed.v1.core.DatabaseConfig
import org.jetbrains.exposed.v1.jdbc.Database
import org.jetbrains.exposed.v1.jdbc.transactions.transaction
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance
import java.sql.SQLTransientConnectionException
import java.util.concurrent.CountDownLatch
import java.util.concurrent.atomic.AtomicReference
import kotlin.concurrent.thread
import kotlin.test.assertIs
import kotlin.test.assertNull
import kotlin.uuid.Uuid

/**
 * Exposed initializes a [Database]'s metadata (identifierManager, needed to build most queries) lazily, under a lock,
 * over the current transaction's connection, which Exposed itself takes lazily, at the first statement. A transaction
 * that builds its first query takes that lock, then waits for the pool; transactions that hold every connection then
 * wait for the lock, and nothing moves until the pool's connection timeout. See docs/internals/exposed-lazy-metadata.md.
 *
 * Both tests set the deadlock up deterministically, on a new Database (its metadata not initialized yet, as in a pod
 * that just started) and a pool of 2: both connections held by transactions about to build a query, and a repository
 * query that starts without a connection.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class ExposedLazyMetadataIT {
    private val pg = PostgresFixture(durable = false)

    @BeforeAll
    fun start() {
        pg.start(poolSize = 2)
        pg.resetSchema()
    }

    @AfterAll
    fun stop() = pg.close()

    @Test
    fun `without the warm-up, Exposed deadlocks until the connection timeout`() {
        // If this fails, Exposed no longer deadlocks here: the warm-up can go (and the documentation be updated).
        val failure = deadlockSetup(warmUp = false)
        assertIs<SQLTransientConnectionException>(generateSequence(failure) { it.cause }.last(), "expected Exposed's deadlock")
    }

    @Test
    fun `after warmUp, the same queries never wait for each other`() {
        assertNull(deadlockSetup(warmUp = true), "the warm-up did not prevent Exposed's deadlock")
    }

    /** Runs the deadlock's setup: what the query that started without a connection threw, if anything. */
    private fun deadlockSetup(warmUp: Boolean): Throwable? = pg.separatePool(poolSize = 2, connectionTimeoutMillis = 3_000).use { pool ->
        val db = Database.connect(pool, databaseConfig = DatabaseConfig { defaultMaxAttempts = 1 })
        if (warmUp) ExposedSagaTransactions(db).warmUp()
        val connected = CountDownLatch(2)
        val release = CountDownLatch(1)
        val failure = AtomicReference<Throwable>()

        // Two transactions take both connections (a raw statement needs no metadata), then build a query.
        val holders = List(2) {
            thread {
                transaction(db) {
                    exec("SELECT 1")
                    connected.countDown()
                    release.await()
                    ExposedSagaRepository().find(Uuid.random())
                }
            }
        }
        connected.await()

        // A query in a transaction with no connection yet: building it takes the metadata lock (unless initialized),
        // then it waits for a connection.
        val waiter = thread {
            try {
                transaction(db) { ExposedSagaRepository().find(Uuid.random()) }
            } catch (e: Throwable) {
                failure.set(e)
            }
        }
        while (pool.hikariPoolMXBean.threadsAwaitingConnection < 1) Thread.sleep(5)

        // The holders build their query now: they wait for the lock, if the waiter holds it, until its timeout.
        release.countDown()
        holders.forEach { it.join() }
        waiter.join()
        failure.get()
    }
}
