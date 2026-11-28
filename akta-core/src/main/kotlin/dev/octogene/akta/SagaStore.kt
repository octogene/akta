package dev.octogene.akta

import kotlin.time.Clock
import kotlin.time.Instant
import kotlin.uuid.Uuid

/**
 * The engine's transactions, and what it reads and writes in them: a saga's row read as a [SagaPhase] and written
 * back as a [SagaRecord], its log, and the events reported to the [listeners] once a transaction commits.
 *
 * Within a transaction ([tx]), [save] does not write at once: each saga it changed is written once, when the block
 * ends (or at [flush]). Nothing in a transaction reads a saga row back after changing it: each works on the phase it
 * locked.
 */
internal class SagaStore(
    private val transactions: SagaTransactions,
    val repository: SagaRepository,
    private val listeners: List<SagaListener>,
    private val clock: Clock,
) {
    /**
     * The transaction running on this thread: the sagas it touched as it last read or wrote them, its log
     * entries, and the sagas it changed, written once each when its block ends (see [save]).
     */
    private class Pending {
        val latest = HashMap<Uuid, SagaRecord>()
        val events = ArrayList<SagaEvent>()
        val unsaved = LinkedHashMap<Uuid, Pair<SagaRecord, Instant>>()
    }

    /**
     * Set while the engine's transaction block runs. The block is plain blocking code on one thread
     * ([SagaTransactions.inTransaction] takes a non-suspending block), so a thread local is safe here.
     */
    private val current = ThreadLocal<Pending?>()

    /** Truncated to microseconds: the precision of timestamptz, and recording an outcome compares lockedUntil. */
    fun now(): Instant = clock.now().let {
        Instant.fromEpochSeconds(it.epochSeconds, it.nanosecondsOfSecond / 1_000 * 1_000)
    }

    /**
     * One transaction; its events go to the listeners once it has committed. A retried attempt starts afresh.
     *
     * Never inside another one: the engine does not nest its transactions, so one opened in another means that user
     * code running in a transaction (onSignal, onCompleted, onFailed) called the engine. Through Dispatchers.IO it
     * would wait on the row the outer transaction locks; joined to the outer transaction, its events would be
     * reported before that one commits, or rolls back. Refused instead, checked on the calling thread (where a
     * runBlocking in a hook runs) and on the one that runs the block (where a SagaTransactions that joins runs it).
     */
    suspend fun <T> tx(block: () -> T): T {
        checkNotNested()
        var committed: Pending? = null
        val result = transactions.inTransaction {
            checkNotNested()
            val pending = Pending()
            committed = pending
            current.set(pending)
            try {
                block().also {
                    // Each saga the block changed, written once: a step recorded and the next one claimed in the
                    // same transaction is one UPDATE, not two (each is a new row version, a dead one to vacuum).
                    writeUnsaved(pending)
                }
            } finally {
                // remove(), not set(null): pooled threads are left exactly as they were found.
                current.remove()
            }
        }
        committed?.let { emit(it.events) }
        return result
    }

    private fun checkNotNested() = check(current.get() == null) {
        "The engine was called inside one of its own transactions: onSignal, onCompleted and onFailed must not call " +
            "it (create excepted, which joins their transaction)"
    }

    /**
     * Writes now the sagas this transaction changed so far, instead of when its block ends: before a hook, which may
     * read the saga table, or create the next saga for the same key.
     */
    fun flush() {
        current.get()?.let(::writeUnsaved)
    }

    /** Locks the saga's row and reads it as a phase: a row the engine must never have written throws here. */
    fun lock(id: Uuid, skipLocked: Boolean = false): SagaPhase? =
        repository.lock(id, skipLocked)?.also { current.get()?.latest?.put(it.id, it) }?.phase()

    /**
     * Saves [saga], as its row, when the transaction's block ends, so that a saga changed several times in one
     * transaction is written once. Outside the engine's transactions (none today), it writes at once.
     */
    fun save(saga: SagaPhase, now: Instant) {
        val row = saga.record()
        val stored = row.copy(
            lastError = row.lastError?.storable(),
            failureReason = row.failureReason?.storable(),
            cancelReason = row.cancelReason?.storable(),
        )
        val pending = current.get()
        if (pending == null) {
            repository.save(stored, now)
            return
        }
        pending.unsaved[stored.id] = stored to now
        pending.latest[stored.id] = stored
    }

    /** What a decision writes besides the row, for the current step of [saga] (its name is only read to save a result). */
    fun write(effects: List<Effect>, saga: SagaPhase, now: Instant, stepName: () -> String) {
        for (effect in effects) {
            when (effect) {
                is Effect.SaveResult -> repository.saveResult(saga.id, saga.stepIndex, stepName(), effect.output, now)
                is Effect.SaveSignal -> repository.saveSignal(saga.id, effect.signal, effect.value, now)
                Effect.MarkCompensated -> repository.markCompensated(saga.id, saga.stepIndex, now)
            }
        }
    }

    fun log(
        sagaId: Uuid,
        stepIndex: Int,
        stepName: String?,
        event: String,
        detail: String?,
        now: Instant,
        trace: String?,
        actor: String? = null,
    ) {
        log(SagaLogEntry(sagaId, now, stepIndex, stepName, event, detail?.storable(), actor, trace), written = true)
    }

    /**
     * As [log], but an entry that only repeats the saga's latest one (the same event, step and detail, as a producer
     * that sends a signal again and again makes) is not written again: listeners still get it. The log grows by one
     * entry per change, not per delivery.
     */
    fun logUnlessRepeated(sagaId: Uuid, stepIndex: Int, stepName: String?, event: String, detail: String?, now: Instant, trace: String?) {
        val entry = SagaLogEntry(sagaId, now, stepIndex, stepName, event, detail?.storable(), null, trace)
        val latest = repository.recentHistory(sagaId, 1).lastOrNull()
        val repeated = latest != null && latest.event == entry.event && latest.stepIndex == entry.stepIndex &&
            latest.detail == entry.detail && latest.actor == null
        log(entry, written = !repeated)
    }

    private fun log(entry: SagaLogEntry, written: Boolean) {
        val sagaId = entry.sagaId
        if (written) repository.log(entry)
        // Reported after commit, with the saga as this transaction last read or wrote it. None from create(),
        // which runs in the caller's transaction.
        val pending = current.get() ?: return
        val row = pending.latest[sagaId] ?: return
        pending.events += SagaEvent(entry, row.type, row.state, row.stepStatus, row.stuckReason)
    }

    /** Writes the sagas the transaction changed and has not written yet, once each. */
    private fun writeUnsaved(pending: Pending) {
        for ((record, at) in pending.unsaved.values) repository.save(record, at)
        pending.unsaved.clear()
    }

    private fun emit(events: List<SagaEvent>) {
        for (event in events) {
            for (listener in listeners) {
                try {
                    listener.onEvent(event)
                } catch (e: Throwable) {
                    if (e.isFatal()) throw e        // anything else: ignored, the saga is not affected
                }
            }
        }
    }

    /**
     * Free text (an error message, a reason, what describe() returned) as a database can keep it: PostgreSQL
     * refuses U+0000, which an exception quoting a binary response may carry. Refused, the text would prevent
     * the outcome it describes from being recorded at all, RECORD_FAILED included.
     */
    private fun String.storable(): String = replace('\u0000', '�')
}
