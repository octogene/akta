package dev.octogene.akta.benchmarks

import kotlinx.coroutines.runBlocking
import org.openjdk.jmh.annotations.Benchmark
import org.openjdk.jmh.annotations.BenchmarkMode
import org.openjdk.jmh.annotations.Fork
import org.openjdk.jmh.annotations.Measurement
import org.openjdk.jmh.annotations.Mode
import org.openjdk.jmh.annotations.OutputTimeUnit
import org.openjdk.jmh.annotations.Scope
import org.openjdk.jmh.annotations.State
import org.openjdk.jmh.annotations.Warmup
import java.util.concurrent.TimeUnit

/**
 * What the other benchmarks pay around the engine, to subtract from their numbers: a `runBlocking` with
 * nothing in it, and the key they build for each saga. Same settings as [InMemorySagaBenchmark].
 */
@State(Scope.Thread)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@Fork(3, jvmArgsAppend = ["-Xmx1g"])
@Warmup(iterations = 5, time = 1)
@Measurement(iterations = 5, time = 1)
open class BaselineBenchmark {
    private var sagas = 0L

    @Benchmark
    fun runBlockingWithKey(): String = runBlocking { "saga-${++sagas}" }
}
