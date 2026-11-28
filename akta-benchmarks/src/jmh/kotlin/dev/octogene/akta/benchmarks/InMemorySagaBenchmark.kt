package dev.octogene.akta.benchmarks

import dev.octogene.akta.SagaDefinition
import dev.octogene.akta.SagaEngine
import dev.octogene.akta.SagaRecord
import dev.octogene.akta.SagaTransactions
import dev.octogene.akta.memory.InMemorySagaRepository
import kotlinx.coroutines.runBlocking
import org.openjdk.jmh.annotations.Benchmark
import org.openjdk.jmh.annotations.BenchmarkMode
import org.openjdk.jmh.annotations.Fork
import org.openjdk.jmh.annotations.Level
import org.openjdk.jmh.annotations.Measurement
import org.openjdk.jmh.annotations.Mode
import org.openjdk.jmh.annotations.OutputTimeUnit
import org.openjdk.jmh.annotations.Param
import org.openjdk.jmh.annotations.Scope
import org.openjdk.jmh.annotations.Setup
import org.openjdk.jmh.annotations.State
import org.openjdk.jmh.annotations.Warmup
import java.util.concurrent.TimeUnit
import kotlin.time.Instant

/**
 * The engine's own cost, without a database: the state machine, serialization, the log entries and the
 * listener-free store, for one saga created and run to its end. Single-threaded: the in-memory store is.
 *
 * The in-memory store is a test tool, with linear scans: so that it does not dominate, its transactions
 * run without the snapshot taken for rollback (no step fails unexpectedly here), and it is emptied
 * every [PURGE_EVERY] sagas. That purge is measured, amortized over those sagas.
 */
@State(Scope.Thread)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@Fork(1, jvmArgsAppend = ["-Xmx1g"])
@Warmup(iterations = 3, time = 2)
@Measurement(iterations = 5, time = 2)
open class InMemorySagaBenchmark {
    @Param("1", "3", "10")
    var steps: Int = 0

    @Param("0", "1024")
    var dataBytes: Int = 0

    @Param("COMPLETED", "FAILED")
    var outcome: Outcome = Outcome.COMPLETED

    private lateinit var definition: SagaDefinition<Payload>
    private lateinit var input: Payload
    private lateinit var repository: InMemorySagaRepository
    private lateinit var transactions: SagaTransactions
    private lateinit var engine: SagaEngine
    private var sagas = 0L

    @Setup(Level.Trial)
    fun setup() {
        definition = benchmarkSaga(steps, outcome)
        input = payload(dataBytes)
        repository = InMemorySagaRepository()
        transactions = DirectTransactions
        engine = benchmarkEngine(transactions, repository, definition, dataBytes)
        createAndRun().expect(outcome)
    }

    @Benchmark
    fun createAndRun(): SagaRecord {
        if (++sagas % PURGE_EVERY == 0L) repository.purgeFinished(Instant.DISTANT_FUTURE, Int.MAX_VALUE)
        return runBlocking { engine.createAndRun(transactions, definition, "saga-$sagas", input) }
    }

    /** No rollback: the in-memory store's snapshot copies everything it holds. */
    private object DirectTransactions : SagaTransactions {
        override suspend fun <T> inTransaction(block: () -> T): T = block()
    }

    private companion object {
        const val PURGE_EVERY = 64
    }
}
