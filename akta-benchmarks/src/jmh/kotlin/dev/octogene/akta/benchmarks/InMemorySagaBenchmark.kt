package dev.octogene.akta.benchmarks

import dev.octogene.akta.SagaDefinition
import dev.octogene.akta.SagaEngine
import dev.octogene.akta.SagaRecord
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

/**
 * The engine's own cost, without a database: the state machine, serialization and the log entries, for
 * one saga created and run to its end. The store is [BenchmarkRepository], whose operations are hash map
 * accesses, so what is measured is the engine. Single-threaded, like that store.
 *
 * Each call pays for a `runBlocking`, which a handler already running in a coroutine does not:
 * [BaselineBenchmark] measures it, to subtract.
 *
 * Read the numbers as a comparison between two versions on the same machine, not as what an application
 * gets: here there is one saga type, with trivial steps and no listener, so the JIT specializes every
 * call site, which it cannot do in an application with many saga types.
 */
@State(Scope.Thread)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@Fork(3, jvmArgsAppend = ["-Xmx1g"])
@Warmup(iterations = 5, time = 1)
@Measurement(iterations = 5, time = 1)
open class InMemorySagaBenchmark {
    @Param("1", "3", "10")
    var steps: Int = 0

    @Param("0", "1024")
    var dataBytes: Int = 0

    @Param("COMPLETED", "FAILED")
    var outcome: Outcome = Outcome.COMPLETED

    private lateinit var definition: SagaDefinition<Payload>
    private lateinit var input: Payload
    private lateinit var engine: SagaEngine
    private var sagas = 0L

    @Setup(Level.Trial)
    fun setup() {
        definition = benchmarkSaga(steps, outcome)
        input = payload(dataBytes)
        engine = benchmarkEngine(DirectTransactions, BenchmarkRepository(), definition, dataBytes)
        createAndRun().expect(outcome)
    }

    @Benchmark
    fun createAndRun(): SagaRecord = runBlocking { engine.createAndRun(DirectTransactions, definition, "saga-${++sagas}", input) }
}
