package dev.octogene.akta.benchmarks

import dev.octogene.akta.KotlinxJsonSagaSerializer
import dev.octogene.akta.SagaConfig
import dev.octogene.akta.SagaDefinition
import dev.octogene.akta.SagaEngine
import dev.octogene.akta.SagaRecord
import dev.octogene.akta.SagaRepository
import dev.octogene.akta.SagaState
import dev.octogene.akta.SagaTransactions
import dev.octogene.akta.StepRejected
import dev.octogene.akta.saga
import kotlinx.serialization.Serializable
import kotlin.random.Random
import kotlin.time.Clock
import kotlin.time.Duration.Companion.seconds

/** A saga's input and each step's output. */
@Serializable
data class Payload(val data: String)

/** How a saga ends: every step done, or the last one rejected and the others undone. */
enum class Outcome(val state: SagaState) { COMPLETED(SagaState.COMPLETED), FAILED(SagaState.FAILED) }

/**
 * The saga every benchmark runs: [steps] steps that return at once (their input as their output) and undo
 * nothing, so what is measured is the engine's own work. With [Outcome.FAILED], the last step is rejected
 * and the steps before it are compensated, last to first.
 */
fun benchmarkSaga(steps: Int, outcome: Outcome): SagaDefinition<Payload> = saga<Payload>("BENCHMARK") {
    for (i in 1..steps) {
        val rejects = outcome == Outcome.FAILED && i == steps
        step<Payload>("step-$i") {
            execute { if (rejects) throw StepRejected("rejected") else input }
            compensate { }
        }
    }
}

/** Random letters: real data barely compresses, and repeated characters would hide the cost of storing it. */
fun payload(bytes: Int): Payload = Random(42).let { r -> Payload(String(CharArray(bytes) { 'a' + r.nextInt(26) })) }

fun benchmarkEngine(transactions: SagaTransactions, repository: SagaRepository, definition: SagaDefinition<Payload>, dataBytes: Int) =
    SagaEngine(
        transactions, repository, listOf(definition), KotlinxJsonSagaSerializer(),
        SagaConfig(maxDataBytes = maxOf(16 * 1024, dataBytes + 64)),
    )

/** Like an HTTP handler: create the saga in its own transaction, then run it inline to its end. */
suspend fun SagaEngine.createAndRun(transactions: SagaTransactions, definition: SagaDefinition<Payload>, key: String, input: Payload): SagaRecord {
    val id = transactions.inTransaction { create(definition, key, input) }
    return run(id, Clock.System.now() + 10.seconds)
}

/** Fails the benchmark at setup, not with a meaningless number, if the saga does not end as expected. */
fun SagaRecord.expect(outcome: Outcome) = check(state == outcome.state) { "saga ended $state, expected ${outcome.state}: $lastError" }
