package dev.octogene.akta.exposed

import org.jetbrains.exposed.v1.core.DatabaseConfig
import org.jetbrains.exposed.v1.jdbc.Database
import org.jetbrains.exposed.v1.jdbc.transactions.transaction
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance
import java.util.concurrent.CountDownLatch
import java.util.concurrent.atomic.AtomicReference
import kotlin.concurrent.thread
import kotlin.test.assertNull
import kotlin.uuid.Uuid

/**
 * Exposed initializes a [Database]'s metadata (identifierManager, needed to build most queries) lazily, under a lock,
 * over the current transaction's connection, which Exposed itself takes lazily, at the first statement. A transaction
 * that builds a query before it has a connection can so hold that lock while it waits for the pool, while the
 * transactions that hold every connection wait for the lock: nothing moves until the pool's connection timeout. See
 * docs/internals/exposed-lazy-metadata.md.
 *
 * The repository takes its connection before building any query, so it never waits for the pool while holding that
 * lock. This test sets up the deadlock deterministically: a pool of 2, both connections held by transactions that
 * will build a query next, and a repository query that starts while they hold them.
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
    fun `a repository query never waits for a connection while holding Exposed's metadata lock`() {
        pg.separatePool(poolSize = 2, connectionTimeoutMillis = 3_000).use { pool ->
            // A new Database: its metadata is not initialized yet, as in a pod that just started.
            val db = Database.connect(pool, databaseConfig = DatabaseConfig { defaultMaxAttempts = 1 })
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

            // A repository query in a transaction that has no connection yet: it must wait for one.
            val waiter = thread {
                try {
                    transaction(db) { ExposedSagaRepository().find(Uuid.random()) }
                } catch (e: Throwable) {
                    failure.set(e)
                }
            }
            while (pool.hikariPoolMXBean.threadsAwaitingConnection < 1) Thread.sleep(5)

            // The holders now build their query. Had the waiter taken the metadata lock before its connection, they
            // would wait for it, and it for their connections, until the 3-second timeout.
            release.countDown()
            holders.forEach { it.join() }
            waiter.join()
            assertNull(failure.get(), "the repository waited for a connection while holding Exposed's metadata lock")
        }
    }
}
