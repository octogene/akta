package dev.octogene.akta.benchmarks

import dev.octogene.akta.KotlinxJsonSagaSerializer
import org.openjdk.jmh.annotations.Benchmark
import org.openjdk.jmh.annotations.BenchmarkMode
import org.openjdk.jmh.annotations.Fork
import org.openjdk.jmh.annotations.Measurement
import org.openjdk.jmh.annotations.Mode
import org.openjdk.jmh.annotations.OutputTimeUnit
import org.openjdk.jmh.annotations.Param
import org.openjdk.jmh.annotations.Scope
import org.openjdk.jmh.annotations.Setup
import org.openjdk.jmh.annotations.State
import org.openjdk.jmh.annotations.Warmup
import java.util.concurrent.TimeUnit
import kotlin.reflect.KType
import kotlin.reflect.typeOf

/**
 * One value encoded or decoded by the engine's serializer, as the engine calls it: by [KType], so that each
 * call also looks up the value's serializer. The engine does this for every input and output it reads.
 */
@State(Scope.Thread)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@Fork(3)
@Warmup(iterations = 5, time = 1)
@Measurement(iterations = 5, time = 1)
open class SerializerBenchmark {
    @Param("0", "1024")
    var dataBytes: Int = 0

    private val serializer = KotlinxJsonSagaSerializer()
    private val type: KType = typeOf<Payload>()
    private lateinit var value: Payload
    private lateinit var text: String

    @Setup
    fun setup() {
        value = payload(dataBytes)
        text = serializer.encode(value, type)
    }

    @Benchmark
    fun encode(): String = serializer.encode(value, type)

    @Benchmark
    fun decode(): Any? = serializer.decode(text, type)
}
