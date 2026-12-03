# A deadlock in Exposed's lazy metadata

Exposed can deadlock the first time a `Database` builds a query, when the connection pool is fully used. Nothing moves until the pool's connection timeout (HikariCP: 30 seconds by default). Then one transaction fails and the others go on. It happens at most once per `Database`, typically when a pod starts under load.

**To avoid it,** call `ExposedSagaTransactions.warmUp()` once at startup: after the migrations, before the application takes traffic or runs `resumeDue`. See [What to do](#what-to-do).

Found with Exposed 1.6.0, PostgreSQL 16 and HikariCP.

## What you would see

- A pod that has just started freezes for exactly the pool's `connectionTimeout`, then recovers by itself.
- One transaction fails with `SQLTransientConnectionException: … Connection is not available, request timed out after 30000ms (total=N, active=N, idle=0, waiting=…)`.
- A thread dump taken during the freeze shows many threads `BLOCKED` here, inside transactions:

  ```
  at kotlin.SynchronizedLazyImpl.getValue(LazyJVM.kt)
  at org.jetbrains.exposed.v1.jdbc.Database.getIdentifierManager(Database.kt:79)
  at org.jetbrains.exposed.v1.core.Transaction.fullIdentity(Transaction.kt)
  at org.jetbrains.exposed.v1.core.Column.toQueryBuilder(Column.kt)
  at org.jetbrains.exposed.v1.core.AbstractQuery.prepareSQL(AbstractQuery.kt)
  ```

  One thread waits in `HikariPool.getConnection` while it holds the lock they wait for. Its stack goes through `Database.identifierManager`, then `Database.metadata`.

For akta, a failed transaction is a database failure like any other: it is retried, and no saga is harmed. The stress test confirms that the invariants hold through the freeze. The cost is the freeze itself.

## The bug in Exposed

Two things in Exposed are each reasonable, but together they take two locks in opposite orders.

**1. A transaction connects lazily.** `transaction { }` asks the pool for a connection only when something first needs it: usually the first statement executed (`TransactionManager`'s `connectionLazy`).

**2. A `Database`'s metadata is initialized lazily, under a lock, over the current transaction's connection.** In `Database.kt`:

```kotlin
override val identifierManager: IdentifierManagerApi by lazy { metadata { identifierManager } }

internal fun <T> metadata(body: JdbcExposedDatabaseMetadata.() -> T): T {
    val transaction = TransactionManager.currentOrNull()
    return if (transaction == null) {
        val connection = connector()
        try { connection.metadata(body) } finally { connection.close() }
    } else {
        transaction.connection.metadata(body)   // connects the current transaction, if it has not yet
    }
}
```

`by lazy` is `LazyThreadSafetyMode.SYNCHRONIZED`: the first thread to read `identifierManager` takes a lock and holds it while it computes the value. All other threads wait on that lock.

`identifierManager` is read while a query is being *built*, before it runs. `Column.toQueryBuilder` calls `Transaction.fullIdentity`, which needs it to quote identifiers. So does `FunctionProvider.insert`. `dialect`, `version`, `supportsSelectForUpdate` and the other metadata are `lazy` the same way.

### Two kinds of transaction

Until the metadata is initialized, a transaction meets the lock and the pool in one of two orders:

- **Lock first:** its first statement is a query built with the DSL (`select`, `insert`, `update`…). It reaches the metadata lock while building that query, before it has a connection. It takes the lock, then waits for a connection to read the metadata. This is the usual case.
- **Connection first:** it has a connection before it builds any query, because its first statement was raw SQL (`exec("…")`), or because something used `connection` directly. Its next DSL query then waits for the lock, while it holds a connection.

The deadlock needs **both kinds at once**, with a pool of N connections:

| | Holds | Waits for |
|---|---|---|
| One "lock first" transaction | the metadata lock | a connection |
| N "connection first" transactions | the pool's N connections | the metadata lock |

Neither side can move. HikariCP breaks the deadlock when the "lock first" transaction's wait reaches `connectionTimeout`: it fails and releases the lock, and the others go on.

If every transaction is "lock first", there is no deadlock. They queue on the lock without holding connections, so the transaction holding the lock always finds one. If every transaction is "connection first", there is none either. They hold connections, but the lock is only ever taken by a transaction that already has one, so it finishes. Only the mix deadlocks.

**When it can happen:**
- The metadata has not been initialized yet for this `Database`. That only happens once per `Database`, usually in a pod that has just started.
- Every connection of the pool is held by a "connection first" transaction that is about to build a query.
- At that moment, a "lock first" transaction starts building its query.

A pool much larger than the transactions running at startup makes the second condition unlikely, but not impossible. A pod restarting during a peak can have far more transactions than connections:
- webhooks waiting to be delivered;
- `resumeDue` catching up;
- request threads (Ktor's are many more than HikariCP's 10 connections by default).

**How Exposed could fix it,** in order of preference:
- **Connect first.** `metadata { }` could connect the current transaction *before* taking the lazy lock, so the thread that initializes the value never waits for the pool while holding the lock.
- **Use `LazyThreadSafetyMode.PUBLICATION`** for the metadata values. The values are idempotent, and computing one twice is harmless. No thread would wait for another's computation, so the cycle can't form.
- **Initialize the metadata eagerly**, in `Database.connect` or at the first transaction, before any concurrency.

## Why akta doesn't fix it in its own queries

akta's queries are built with the DSL, so its transactions are "lock first", like most applications' queries. That's safe alongside them. They can only deadlock with "connection first" transactions of the application.

Making akta "connection first" was tried: every repository method took its connection before building its query. That removed the deadlock from the stress test, whose simulated requests start with raw SQL. But it would create the mix in a typical application: a burst of engine transactions (signals from webhooks, `resumeDue`, runs after `create`) could fill the pool while one of the application's own DSL queries holds the lock.

No order of akta's own queries is right for every application, because the deadlock depends on the application's transactions too. Initializing the metadata before any concurrency is the one fix that holds whatever the application does.

## What to do

Initialize the metadata once, at startup, with nothing else running:

```kotlin
val database = Database.connect(dataSource, databaseConfig = DatabaseConfig { defaultMaxAttempts = 1 })
val transactions = ExposedSagaTransactions(database)
transactions.warmUp()    // after the migrations; before taking traffic or running resumeDue
```

`warmUp()` opens one transaction, takes its connection, then reads every lazy metadata value of the `Database` (`identifierManager`, `dialect`, `version`…). Once they are initialized, the lock is never taken again, whatever kind the transactions are. It also protects the application's own Exposed queries on that `Database`. Call it for every `Database` the application connects to.

Without akta, the same lines do it:

```kotlin
transaction(database) {
    connection                    // connected first
    database.identifierManager    // then the metadata, over that connection
    database.dialect
}
```

## How it was found

The stress test (SagaStressIT) was run with 20 pods sharing a pool of 4 connections, to test the engine under contention. It took either about 20 seconds or about 50 seconds, never anything in between. Each slow run had exactly one connection timeout in the engine and a few in the simulation's own queries, all at the start of the run. Plain overload would give a spread of run times and many timeouts.

Thread dumps taken from outside the JVM every few seconds made the freeze disappear: pausing the JVM changed the timing. So the test took a dump of its own threads at its first connection timeout, while the freeze was still in progress. That dump showed 23 threads `BLOCKED` on `Database.getIdentifierManager`, all of them inside transactions.

In the stress test:
- the simulated requests insert their business row with raw SQL: "connection first";
- akta's queries are "lock first".

**Confirmation:** reading the metadata once before the load started removed every freeze, 8 runs out of 8, against about 3 runs in 5 before.

## The reproduction

`ExposedLazyMetadataIT` sets the deadlock up deterministically, with a new `Database` on a pool of 2 connections and a 3-second timeout:

1. Two "connection first" transactions each run `exec("SELECT 1")`. They take both connections and wait.
2. A "lock first" transaction calls `ExposedSagaRepository().find(…)`, so it has to wait for the pool.
3. Once it waits, the two holders call `find(…)` as well.

It runs that setup twice:
- **Without `warmUp()`:** the third transaction holds the metadata lock and waits for a connection, and the holders wait for the lock. After 3 seconds the third transaction fails with `SQLTransientConnectionException (total=2, active=2)`. This test also checks that the bug is still in Exposed: it will fail the day Exposed fixes it, and then the warm-up can go.
- **With `warmUp()` first:** nobody needs the lock, and everything finishes in about 0.1 seconds.
