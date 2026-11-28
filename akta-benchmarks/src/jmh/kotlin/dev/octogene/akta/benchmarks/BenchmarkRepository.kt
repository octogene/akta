package dev.octogene.akta.benchmarks

import dev.octogene.akta.DuplicateSagaException
import dev.octogene.akta.SagaLogEntry
import dev.octogene.akta.SagaRecord
import dev.octogene.akta.SagaRepository
import dev.octogene.akta.SagaStats
import dev.octogene.akta.SagaTransactions
import dev.octogene.akta.StepResultRecord
import dev.octogene.akta.StuckCursor
import java.util.TreeMap
import kotlin.time.Instant
import kotlin.uuid.Uuid

/**
 * A store that costs next to nothing, so that a benchmark measures the engine, not its store: every
 * operation the engine makes while running a saga is a hash map access. Unlike the in-memory store for
 * tests, it checks no constraint and scans nothing.
 *
 * It keeps the last [capacity] sagas, so memory stays flat however long a benchmark runs, and counts the
 * log entries without keeping them. The operators' queries (due, stuck, by key, history, stats, purge)
 * are not supported: running a saga never makes them. Single-threaded, like [DirectTransactions].
 */
class BenchmarkRepository(private val capacity: Int = 1024) : SagaRepository {
    private class Stored(var record: SagaRecord, val results: TreeMap<Int, StepResultRecord> = TreeMap())

    private val sagas = object : LinkedHashMap<Uuid, Stored>() {
        override fun removeEldestEntry(eldest: Map.Entry<Uuid, Stored>): Boolean = size > capacity
    }

    /** The unfinished saga of each key. */
    private val unfinished = HashMap<String, Uuid>()
    private val signals = HashMap<Pair<Uuid, String>, String>()

    /** Log entries written: read, so that writing them is not optimized away. */
    var logEntries: Long = 0
        private set

    override fun insert(record: SagaRecord, now: Instant) {
        unfinished.putIfAbsent(record.key, record.id)?.let { throw DuplicateSagaException(record.key, existingSagaId = it) }
        sagas[record.id] = Stored(record)
    }

    override fun lock(id: Uuid, skipLocked: Boolean): SagaRecord? = find(id)

    override fun find(id: Uuid): SagaRecord? = sagas[id]?.record

    override fun save(record: SagaRecord, now: Instant) {
        val stored = sagas[record.id] ?: return
        stored.record = record.copy(type = stored.record.type, key = stored.record.key, input = stored.record.input, createdAt = stored.record.createdAt)
        if (record.state.isFinished) unfinished.remove(record.key, record.id)
    }

    override fun results(sagaId: Uuid): Map<String, String?> =
        sagas[sagaId]?.results?.values?.filter { it.compensatedAt == null }?.associate { it.stepName to it.output }.orEmpty()

    override fun stepResults(sagaId: Uuid): List<StepResultRecord> = sagas[sagaId]?.results?.values?.toList().orEmpty()

    override fun saveResult(sagaId: Uuid, stepIndex: Int, stepName: String, output: String?, now: Instant) {
        sagas[sagaId]?.results?.put(stepIndex, StepResultRecord(stepIndex, stepName, output, now, null))
    }

    override fun markCompensated(sagaId: Uuid, stepIndex: Int, now: Instant) {
        val results = sagas[sagaId]?.results ?: return
        results.computeIfPresent(stepIndex) { _, result -> result.copy(compensatedAt = now) }
    }

    override fun log(entry: SagaLogEntry) { logEntries++ }

    override fun saveSignal(sagaId: Uuid, name: String, value: String, now: Instant): Boolean = signals.putIfAbsent(sagaId to name, value) == null

    override fun signal(sagaId: Uuid, name: String): String? = signals[sagaId to name]

    override fun findDue(now: Instant, limit: Int, types: Collection<String>): List<Uuid> = unsupported()

    override fun purgeFinished(before: Instant, limit: Int): Int = unsupported()

    override fun findStuck(limit: Int, types: Collection<String>?, after: StuckCursor?): List<SagaRecord> = unsupported()

    override fun findByKey(key: String, limit: Int): List<SagaRecord> = unsupported()

    override fun history(sagaId: Uuid): List<SagaLogEntry> = unsupported()

    override fun historyByTrace(traceId: String, limit: Int): List<SagaLogEntry> = unsupported()

    override fun stats(now: Instant, types: Collection<String>?): SagaStats = unsupported()

    private fun unsupported(): Nothing = throw UnsupportedOperationException("not needed to run a saga: not supported by BenchmarkRepository")
}

/** Each block runs as it is: [BenchmarkRepository] has nothing to roll back, and no step fails unexpectedly here. */
object DirectTransactions : SagaTransactions {
    override suspend fun <T> inTransaction(block: () -> T): T = block()
}
