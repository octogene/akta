package dev.octogene.akta.simulation

import io.kotest.property.Arb
import io.kotest.property.PropTestConfig
import io.kotest.property.ShrinkingMode
import io.kotest.property.arbitrary.int
import io.kotest.property.arbitrary.list
import io.kotest.property.checkAll
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Test
import kotlin.random.Random
import kotlin.time.Duration
import kotlin.time.Duration.Companion.minutes
import kotlin.time.TimeSource

/**
 * [SagaSimulation] driven by a script of choices that kotest generates: which call fails and how, which pod
 * crashes, when an event arrives, what the operator does, … (see [ScriptedChoices]). Once the script is used up,
 * nothing more goes wrong, and the sagas finish.
 *
 * Where [SagaSimulationTest] finds a failing run among many, this one makes it small: on a failure, [minimize] calms
 * the script choice by choice, and lowers the number of sagas and pods, for as long as the run still breaks an
 * invariant. It reports the smallest run it found as the few faults it went through, and the saga's history.
 *
 * Options: -Dsaga.iterations=300 -Dsaga.seed=42 (kotest's seed, printed on a failure).
 */
class SagaPropertyTest {
    private val iterations = System.getProperty("saga.iterations")?.toInt() ?: 300
    private val seed = System.getProperty("saga.seed")?.toLong() ?: Random.nextLong()

    @Test
    fun `no script of failures breaks the invariants`() = runBlocking {
        println("SagaPropertyTest: $iterations scripts, seed $seed")
        checkAll(
            // Kotest's shrinking removes choices, which moves every later one to another decision: a different run.
            // minimize() calms them in place instead.
            PropTestConfig(seed = seed, iterations = iterations, shrinkingMode = ShrinkingMode.Off),
            Arb.int(1..4), // sagas
            Arb.int(1..3), // pods
            Arb.list(Arb.int(0..999), 0..400), // the script: 0 is the uneventful choice
        ) { sagas, pods, script ->
            if (fails(Scenario(sagas, pods, script))) {
                val (smallest, complete) = minimize(Scenario(sagas, pods, script))
                val header = "${smallest.sagas} sagas, ${smallest.pods} pods" +
                    (if (complete) "" else " (not fully minimized: out of time)")
                val details = try {
                    val result = run(smallest)
                    ", after these faults:\n" + result.events.joinToString("\n") { "  $it" } +
                        "\n\nInvariants broken:\n" + result.problems.take(50).joinToString("\n")
                } catch (e: Throwable) {
                    ": the run threw ${e.stackTraceToString().take(4000)}"
                }
                throw AssertionError("$header$details\n\nScript: ${smallest.script}")
            }
        }
        Unit
    }

    private data class Scenario(val sagas: Int, val pods: Int, val script: List<Int>)

    private fun run(scenario: Scenario) =
        SagaSimulation(ScriptedChoices(scenario.script), sagaCount = scenario.sagas, podCount = scenario.pods).run()

    /** Whether [scenario] breaks an invariant, or throws (runTest's timeout, an exception out of the world). */
    private fun fails(scenario: Scenario) = try {
        run(scenario).problems.isNotEmpty()
    } catch (_: Throwable) {
        true
    }

    /**
     * A failing [scenario] made as small as it can be while it still fails: fewer sagas and pods, then each choice
     * set to 0 (uneventful) in turn, until nothing more can be calmed. A choice is calmed in place, so the ones after
     * it still make the same decisions. Most runs take milliseconds, but one where a saga never finishes runs to the
     * simulation's time limit: so minimizing stops after [budget], with the smallest scenario found so far. Returns
     * it, and whether it was minimized to the end.
     */
    private fun minimize(scenario: Scenario, budget: Duration = 3.minutes): Pair<Scenario, Boolean> {
        val deadline = TimeSource.Monotonic.markNow() + budget
        var best = scenario
        var changed = true
        while (changed) {
            changed = false
            // Each candidate from the current best, so a reduction accepted is kept.
            for (smaller in listOf<(Scenario) -> Scenario>({ it.copy(sagas = it.sagas - 1) }, { it.copy(pods = it.pods - 1) })) {
                if (deadline.hasPassedNow()) return best.trimmed() to false
                val candidate = smaller(best)
                if (candidate.sagas >= 1 && candidate.pods >= 1 && fails(candidate)) {
                    best = candidate
                    changed = true
                }
            }
            for (i in best.script.indices.reversed()) {
                if (best.script[i] == 0) continue
                if (deadline.hasPassedNow()) return best.trimmed() to false
                val calmer = best.copy(script = best.script.toMutableList().also { it[i] = 0 })
                if (fails(calmer)) {
                    best = calmer
                    changed = true
                }
            }
        }
        return best.trimmed() to true
    }

    private fun Scenario.trimmed() = copy(script = script.dropLastWhile { it == 0 })
}
