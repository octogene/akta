package dev.octogene.akta

import dev.octogene.akta.memory.InMemorySagaRepository
import dev.octogene.akta.memory.InMemorySagaTransactions
import kotlinx.coroutines.runBlocking
import kotlinx.serialization.Serializable
import org.junit.jupiter.api.Test
import kotlin.reflect.KType
import kotlin.reflect.typeOf
import kotlin.test.assertEquals
import kotlin.test.assertSame
import kotlin.time.Clock
import kotlin.time.Duration.Companion.seconds

/** A run decodes each stored value once, however many steps read it after: not once per step. */
class SagaDecodingTest {
    @Serializable
    data class Ref(val value: String)

    /** Counts what it decodes, by the text it is given. */
    private class CountingSerializer : SagaSerializer {
        private val json = KotlinxJsonSagaSerializer()
        val decoded = mutableListOf<String>()

        override fun supports(type: KType) = json.supports(type)
        override fun encode(value: Any?, type: KType) = json.encode(value, type)
        override fun decode(text: String, type: KType): Any? = json.decode(text, type).also { decoded += text }
    }

    @Test
    fun `a run decodes the input and each output once, and every step sees them`() {
        val seen = mutableListOf<String>()
        val steps = 5
        val definition = saga<Ref>("DECODE") {
            val refs = mutableListOf<StepRef<Ref>>()
            for (i in 1..steps) {
                val earlier = refs.toList()
                refs += step<Ref>("step-$i") {
                    execute {
                        seen += "step-$i saw ${input.value} " + earlier.joinToString(",") { requireResult(it).value }
                        Ref("out-$i")
                    }
                }
            }
            onCompleted { seen += "hook saw " + refs.joinToString(",") { requireResult(it).value } }
        }
        val serializer = CountingSerializer()
        val repository = InMemorySagaRepository()
        val transactions = InMemorySagaTransactions(repository)
        val engine = SagaEngine(transactions, repository, listOf(definition), serializer)

        val record = runBlocking {
            val id = transactions.inTransaction { engine.create(definition, "item-1", Ref("in")) }
            engine.run(id, Clock.System.now() + 10.seconds)
        }

        assertEquals(SagaState.COMPLETED, record.state)
        assertEquals(
            listOf(
                "step-1 saw in ",
                "step-2 saw in out-1",
                "step-3 saw in out-1,out-2",
                "step-4 saw in out-1,out-2,out-3",
                "step-5 saw in out-1,out-2,out-3,out-4",
                "hook saw out-1,out-2,out-3,out-4,out-5",
            ),
            seen,
        )
        // The input, then each output: once each. Without the run's cache, 1 + 2 + ... + 6 = 21 decodes.
        assertEquals(steps + 1, serializer.decoded.size, "decoded: ${serializer.decoded}")
        assertEquals(serializer.decoded.distinct(), serializer.decoded)
    }

    @Test
    fun `a value is reused only for the same text`() {
        val serializer = CountingSerializer()
        val decoded = DecodedData(serializer)
        val type = typeOf<Ref>()
        val what = { "the output" }

        val first = decoded.output("stock", """{"value":"STK-1"}""", type, what)
        assertSame(first, decoded.output("stock", """{"value":"STK-1"}""", type, what))
        // Another text for the same step (a retry, an operator's markDone): read again.
        assertEquals(Ref("STK-2"), decoded.output("stock", """{"value":"STK-2"}""", type, what))
        assertEquals(2, serializer.decoded.size)
    }

    @Test
    fun `a null value is kept like any other`() {
        val serializer = CountingSerializer()
        val decoded = DecodedData(serializer)
        val type = typeOf<Ref?>()

        repeat(3) { assertEquals(null, decoded.input("null", type) { "the input" }) }
        assertEquals(1, serializer.decoded.size)
    }
}
