# Running sagas

A saga is started from the request that needs it, runs inline for a few seconds, and is finished by a recovery job if it needs longer. Both use the same engine.

## Start it from a request

Create the saga **in the same transaction** as the business change, then run it once that transaction has committed:

```kotlin
suspend fun registerItem(epc: String, storeId: String): HttpStatusCode {
    val sagaId = db.tx {
        val item = items.insert(epc, storeId)                     // status SETTING_UP
        engine.create(itemSetup, key = item.id.toString(), input = SetupRequest(epc, storeId))
    }

    val saga = engine.run(sagaId, deadline = Clock.System.now() + 8.seconds)

    return when (saga.state) {
        SagaState.COMPLETED -> HttpStatusCode.Created              // 201: done
        SagaState.FAILED -> HttpStatusCode.UnprocessableEntity     // 422: refused, reason in saga.failureReason
        else -> HttpStatusCode.Accepted                            // 202: the recovery job finishes it
    }
}
```

- **`create`** writes the saga row in your transaction: either the item and its saga both exist, or neither does. Nothing is called yet.
- **Never inside your transaction.** `run`, `signal` and the manual actions open the engine's own transactions, each committed before a call is made. Inside yours, Exposed would join them (a `suspendTransaction` follows its coroutine onto another dispatcher too) and nothing would be committed before the call: your rollback would undo the claim and the outcome of a call already made, and the step would be made again. `ExposedSagaTransactions` refuses it with an `IllegalStateException`.
- **`run`** moves the saga forward until it ends, blocks (a retry later, an outcome to check, a human), or the deadline passes. The deadline is checked between calls: the answer comes within the deadline plus one call at most.
- **A cancelled request does not interrupt a call.** If the client disconnects, Ktor cancels the handler's coroutine. `run` still lets the call in flight end and records its outcome (it waits at most `callLock`), then stops and passes the cancellation on. The recovery job takes the saga on from there. An interrupted call would have been an unknown outcome: checked after a delay, or stuck.
- **The business key** (`key`) says what the saga is about. At most one unfinished saga per key: `create` throws `DuplicateSagaException` otherwise, for example when an item is removed while it is still being set up. Your transaction stays usable after it, so you can answer 409. Its `existingSagaId` is the saga that holds the key: an endpoint that should be idempotent can run it, or answer with its state, instead. This holds under READ COMMITTED, PostgreSQL's default. Under REPEATABLE READ or SERIALIZABLE, a saga for the key committed after your transaction began aborts it with a serialization failure (SQLSTATE `40001`) instead: retry the transaction, as for any serialization failure, and the retry gets the `DuplicateSagaException` if that saga still holds the key.
- **Keys are shared by every saga type.** That is what lets an item's exit wait for its setup, two types with the same key. It also means two unrelated types whose ids can be equal collide: an order `123` and a user `123` would block each other. Prefix keys by what they identify, `order:123` and `user:123`, unless the types are meant to exclude each other.

```mermaid
sequenceDiagram
    participant C as Client
    participant H as HTTP handler
    participant E as SagaEngine
    participant DB as PostgreSQL
    participant X as External systems
    C->>H: POST /items
    H->>DB: insert item + create saga (one transaction)
    H->>E: run(sagaId, deadline = now + 8 s)
    loop each step, while before the deadline
        E->>DB: claim the step (short transaction)
        E->>X: call
        E->>DB: record the outcome, claim the next step
    end
    E-->>H: the saga's state
    H-->>C: 201, 422 or 202
```

## Finish it with a recovery job

Call `resumeDue` periodically, every 30 seconds for example, from your job runner or scheduler:

```kotlin
val result = engine.resumeDue(limit = 50)
result.failures.forEach { (id, e) -> logger.error("Saga $id could not be resumed", e) }
```

It picks up every saga with something to do: a retry that is due, an outcome to check, a call whose pod died, a signal's timeout. It is safe on several pods at once: each saga is claimed with `FOR UPDATE SKIP LOCKED`, so two pods never run the same saga. See [Recovery and concurrency](../how-it-works/recovery.md).

## Clean up finished sagas

Finished sagas are kept for investigation, then deleted. Call this once a day:

```kotlin
engine.purgeFinished(olderThan = 30.days)
```

It deletes sagas that finished more than 30 days ago with their results, signals and history, in batches of 1,000. Unfinished and stuck sagas are never deleted.

Next: [test it](testing.md).
