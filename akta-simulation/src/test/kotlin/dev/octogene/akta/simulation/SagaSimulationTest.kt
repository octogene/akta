package dev.octogene.akta.simulation

import org.junit.jupiter.api.Test
import kotlin.random.Random
import kotlin.test.assertEquals
import kotlin.test.fail

/**
 * Many runs of [SagaSimulation], each from its own seed: the stress test's random failures, without a database, and
 * replayable. A run that breaks an invariant names its seed; `-Dsaga.seed=<seed> -Dsaga.runs=1` (with the same
 * `saga.sagas` and `saga.pods`) replays it exactly, as often as needed to debug it.
 *
 * Options: -Dsaga.runs=40 -Dsaga.sagas=40 -Dsaga.pods=3 -Dsaga.seed=42 (the first seed; run n uses seed + n).
 * For a long hunt: `./gradlew :akta-simulation:test --tests '*SagaSimulationTest*' -Dsaga.runs=5000`.
 */
class SagaSimulationTest {
    private val runs = System.getProperty("saga.runs")?.toInt() ?: 40
    private val sagas = System.getProperty("saga.sagas")?.toInt() ?: 40
    private val pods = System.getProperty("saga.pods")?.toInt() ?: 3
    private val firstSeed = System.getProperty("saga.seed")?.toLong() ?: Random.nextLong()

    @Test
    fun `random failures never break the invariants, whatever the seed`() {
        println("SagaSimulationTest: $runs runs of $sagas sagas and $pods pods, seeds from $firstSeed")
        val reached = sortedMapOf<String, Int>()
        val failed = mutableListOf<String>()
        val started = System.nanoTime()
        for (n in 0 until runs) {
            val seed = firstSeed + n
            val replay = "Seed $seed: replay with -Dsaga.seed=$seed -Dsaga.runs=1 -Dsaga.sagas=$sagas -Dsaga.pods=$pods"
            // A run that throws (runTest's timeout, an exception out of the world) fails its seed too, and names it.
            val result = try {
                SagaSimulation(SeededChoices(seed), sagaCount = sagas, podCount = pods).run()
            } catch (e: Throwable) {
                failed += "$replay\nthe run threw: ${e.stackTraceToString().take(4000)}"
                if (failed.size >= 3) break else continue
            }
            result.shapes.forEach { (shape, count) -> reached.merge(shape, count, Int::plus) }
            if (result.problems.isNotEmpty()) {
                failed += "$replay\n" + result.problems.take(30).joinToString("\n") + "\n" + result.summary
                if (failed.size >= 3) break
            }
        }
        println("%d runs in %.1f s; shapes reached: %s".format(runs, (System.nanoTime() - started) / 1e9, reached))
        if (failed.isNotEmpty()) fail("${failed.size} runs broke an invariant:\n\n" + failed.joinToString("\n\n"))
        // Every shape must have been reached by some run, or the invariants above prove little about it. Checked on
        // long hunts only: the rarest (a cancel that waits for a call) comes about once in 1,000 sagas.
        if (runs * sagas >= 10_000) {
            val never = reached.filterValues { it == 0 }.keys
            if (never.isNotEmpty()) fail("Never happened, a hole in the simulation: $never")
        }
    }

    @Test
    fun `a seed replays its run exactly`() {
        val seed = firstSeed
        val first = SagaSimulation(SeededChoices(seed), sagaCount = 20, podCount = 3).run()
        val second = SagaSimulation(SeededChoices(seed), sagaCount = 20, podCount = 3).run()
        assertEquals(first.trace, second.trace, "Seed $seed: two runs differ, so a failing seed would not replay")
    }
}
