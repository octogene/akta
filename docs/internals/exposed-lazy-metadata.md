# A deadlock in Exposed's lazy metadata

Exposed can deadlock the first time a `Database` builds a query, when the connection pool is fully used. Nothing moves until the pool's connection timeout (HikariCP: 30 seconds by default). Then one transaction fails and the others go on. It happens at most once per `Database`, usually just after a pod starts under load.

akta avoids it in its own queries: its repository takes a transaction's connection before it builds any query (see [What akta does](#what-akta-does)). Your application's own Exposed queries can still hit it: see [In your application](#in-your-application).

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

**The inversion.** Take a pool of N connections, used to the full:

| | Holds | Waits for |
|---|---|---|
| Transaction A: its first statement is a DSL query, and it has no connection yet | the `identifierManager` lock (it is building its query) | a connection, to read the metadata |
| Transactions B₁…B_N: they connected through a statement that needs no metadata, and now build a DSL query | the pool's N connections | the `identifierManager` lock |

A waits for a connection that B₁…B_N hold. They wait for a lock that A holds. Neither side can move. HikariCP breaks the deadlock when A's wait reaches `connectionTimeout`: A fails and releases the lock, and B₁…B_N go on.

**When it can happen:**
- `identifierManager` (or another lazy metadata value) has not been initialized yet for this `Database`. That only happens once per `Database`, usually in a pod that has just started.
- Every connection of the pool is held by a transaction that connected without needing the metadata: raw SQL through `exec("…")`, or code that used `connection` directly. That transaction must then build a DSL query.
- At that moment, another transaction builds a DSL query before it has a connection.

**How Exposed could fix it,** in order of preference:
- **Connect first.** `metadata { }` could connect the current transaction *before* taking the lazy lock, so the thread that initializes the value never waits for the pool while holding the lock. That's what akta does from outside, below.
- **Use `LazyThreadSafetyMode.PUBLICATION`** for the metadata values. The values are idempotent, and computing one twice is harmless. No thread would wait for another's computation, so the cycle can't form.
- **Initialize the metadata eagerly**, in `Database.connect` or at the first transaction, before any concurrency.

## How it was found

The stress test (SagaStressIT) was run with 20 pods sharing a pool of 4 connections, to test the engine under contention. It took either about 20 seconds or about 50 seconds, never anything in between. Each slow run had exactly one connection timeout in the engine and a few in the simulation's own queries, all at the start of the run. Plain overload would give a spread of run times and many timeouts.

Thread dumps taken from outside the JVM every few seconds made the freeze disappear: pausing the JVM changed the timing. So the test took a dump of its own threads at its first connection timeout, while the freeze was still in progress. That dump showed 23 threads `BLOCKED` on `Database.getIdentifierManager`, all of them inside transactions.

In the stress test:
- the simulated requests insert their business row with raw SQL (`exec`), which connects them without metadata, and then create the saga with a DSL insert;
- the pods' first query of each transaction (`findDue`, `lock`, `findStuck`) is a DSL query.

**Confirmation:** reading `identifierManager` once before the load started removed every freeze, 8 runs out of 8, against about 3 runs in 5 before.

## The reproduction

`ExposedLazyMetadataIT` reproduces it deterministically, with a new `Database` on a pool of 2 connections and a 3-second timeout:

1. Two transactions each run `exec("SELECT 1")`. That connects them and needs no metadata. They take both connections and wait.
2. A third transaction calls `ExposedSagaRepository().find(…)`. It has no connection yet, so it has to wait for the pool.
3. Once it waits, the two holders call `find(…)` as well.

**Without the fix:** the third transaction builds its query first, takes the `identifierManager` lock, and waits for a connection. The holders block on the lock. After 3 seconds the third transaction fails with `SQLTransientConnectionException (total=2, active=2)`.

**With the fix:** the third transaction waits for a connection *before* building anything, so it holds no lock. One holder initializes `identifierManager` over its own connection, and both finish and release their connections. The third transaction then runs.

## What akta does

Every method of `ExposedSagaRepository` first takes the current transaction's connection, then builds its query:

```kotlin
private fun connected() {
    TransactionManager.current().connection
}

override fun find(id: Uuid): SagaRecord? = connected {
    SagaTable.selectAll().where { SagaTable.id eq id }.singleOrNull()?.toRecord()
}
```

A thread running akta's queries therefore never reaches the metadata lock without a connection. It may still wait for the lock, but whoever holds the lock has a connection and finishes.

This is done in the repository, not only in `ExposedSagaTransactions`, so it also covers:
- `SagaEngine.create` called inside your own transaction, possibly as its first statement;
- a `SagaTransactions` that you implement yourself.

The cost is none: every repository method runs a statement on that connection anyway.

## In your application

Your own Exposed transactions can hit the same deadlock, between themselves or with akta's. One transaction that reaches the lock without a connection is enough. To rule it out, initialize the metadata once at startup, before the application takes traffic or starts `resumeDue`:

```kotlin
transaction(database) {
    connection                    // connected first
    database.identifierManager    // and the metadata, read once, over that connection
    database.dialect
}
```
