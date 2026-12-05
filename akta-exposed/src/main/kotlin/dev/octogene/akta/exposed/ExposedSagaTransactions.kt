package dev.octogene.akta.exposed

import dev.octogene.akta.SagaTransactions
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import org.jetbrains.exposed.v1.jdbc.Database
import org.jetbrains.exposed.v1.jdbc.transactions.TransactionManager
import org.jetbrains.exposed.v1.jdbc.transactions.currentOrNull
import org.jetbrains.exposed.v1.jdbc.transactions.transaction
import org.jetbrains.exposed.v1.jdbc.transactions.transactionManager
import java.sql.Connection

/**
 * Short Exposed transactions on [dispatcher], [Dispatchers.IO] by default, so Ktor threads are never blocked.
 *
 * Exposed retries a transaction up to 3 times on any SQLException by default. Connect the
 * [database] with `DatabaseConfig { defaultMaxAttempts = 1 }` to keep failures visible.
 * If your application already has its own transaction helper, implement [SagaTransactions] with it instead.
 *
 * Each transaction is the engine's own, committed before any call: the engine is never called inside one of your
 * Exposed transactions. Exposed would have joined it (a `suspendTransaction` follows its coroutine, onto
 * [dispatcher] too), and nothing would be committed before the call: a rollback of yours would undo the claim and
 * the outcome of a call already made, and the step would be made again. So [inTransaction] throws
 * [IllegalStateException] when it finds one: create the saga in your transaction, run it after the commit.
 *
 * [dispatcher] is where the blocking JDBC work runs. On Java 21+, an application that runs on virtual threads
 * can pass `Executors.newVirtualThreadPerTaskExecutor().asCoroutineDispatcher()`. Unlike [Dispatchers.IO], it
 * sets no limit on threads: under load, transactions then queue for a connection in the pool (and fail after its
 * connection timeout) instead of for a thread, so keep the engine's callers bounded, as `resumeDue` is. The engine
 * needs each transaction's block to run on one thread, which any dispatcher does: the block does not suspend.
 */
public class ExposedSagaTransactions @JvmOverloads constructor(
    private val database: Database? = null,
    private val dispatcher: CoroutineDispatcher = Dispatchers.IO,
) : SagaTransactions {
    override suspend fun <T> inTransaction(block: () -> T): T =
        withContext(dispatcher) {
            // Looked up here, on the dispatcher's thread: a suspendTransaction's context element puts its
            // transaction back on whichever thread runs the coroutine. Without a database, Exposed joins any.
            val outer = if (database != null) database.transactionManager.currentOrNull() else TransactionManager.currentOrNull()
            check(outer == null) {
                "The saga engine was called inside an Exposed transaction: its own must commit before each call. " +
                    "Create the saga in your transaction, then run it (or signal it, or act on it) after the commit."
            }
            // The engine's row locking relies on READ COMMITTED: under REPEATABLE READ, a SELECT FOR UPDATE
            // that waits for another transaction fails with a serialization error instead of waiting.
            transaction(db = database, transactionIsolation = Connection.TRANSACTION_READ_COMMITTED) { block() }
        }

    /**
     * Initializes, once, the metadata Exposed reads lazily to build queries (`identifierManager`, `dialect`, ...). Call
     * it at startup, after the migrations, before the application takes traffic or runs `resumeDue`. Calling it again
     * costs one short transaction.
     *
     * Exposed initializes that metadata under a lock, over the current transaction's connection, which it takes only at
     * the first statement. Under load, before it is initialized, a transaction can hold that lock while it waits for
     * the pool, and the transactions holding every connection wait for the lock: nothing moves until the pool's
     * connection timeout. Initialized here, with nothing else running, the lock is never contended. See "A deadlock in
     * Exposed's lazy metadata" in the documentation.
     */
    public fun warmUp() {
        transaction(db = database) {
            connection
            with(db) {
                listOf(
                    url, vendor, dialect, dialectMetadata, dialectMode, version, fullVersion, identifierManager,
                    supportsSelectForUpdate, supportsMultipleResultSets, supportsAlterTableWithAddColumn,
                    supportsAlterTableWithDropColumn,
                )
            }
        }
    }
}
