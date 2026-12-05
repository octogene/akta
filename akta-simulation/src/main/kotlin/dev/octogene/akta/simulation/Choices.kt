package dev.octogene.akta.simulation

import kotlin.math.roundToInt
import kotlin.random.Random

/** Where every choice of a [SagaWorld] comes from: on one thread, the same choices make the same run. */
fun interface Choices {
    /** A number in `0 until bound`. */
    fun next(bound: Int): Int
}

/** Choices drawn from a seeded [Random]: a seed replays its run exactly, on one thread. */
class SeededChoices(seed: Long) : Choices {
    private val random = Random(seed)

    override fun next(bound: Int) = random.nextInt(bound)
}

/**
 * Choices read from [script], then 0 once it is used up. 0 is the uneventful choice everywhere (see [Dice]), so a
 * shorter script, or smaller numbers in it, is a calmer run: what a property test shrinks a failure towards.
 */
class ScriptedChoices(private val script: List<Int>) : Choices {
    override fun next(bound: Int) = if (used < script.size) Math.floorMod(script[used++], bound) else 0

    private var used = 0
}

/**
 * The world's decisions, from [choices]. A 0 drawn means: nothing happens, no delay, the first option. Each other
 * decision is noted in [events], in order: what a failing run went through, in words. Thread-safe: the stress test
 * runs the world on several threads.
 */
class Dice(private val choices: Choices) {
    private val noted = mutableListOf<String>()

    val events: List<String> @Synchronized get() = noted.toList()

    /** True with probability [p]: then [what] happened. */
    @Synchronized
    fun chance(p: Double, what: String): Boolean =
        (choices.next(1000) >= 1000 - (p * 1000).roundToInt()).also { if (it) noted += what }

    @Synchronized
    fun millis(max: Int): Long = choices.next(max + 1).toLong()

    /** Picks a key with probability proportional to its weight; the first key is the uneventful one. */
    @Synchronized
    fun <T> pick(weights: Map<T, Int>, what: String): T {
        var n = choices.next(weights.values.sum())
        for ((value, weight) in weights) {
            n -= weight
            if (n < 0) return value.also { if (it != weights.keys.first()) noted += "$what: $it" }
        }
        error("unreachable")
    }
}

/** What a run of [SagaWorld] found. */
class SimulationResult(
    /** Invariants broken, with the history of the first sagas that broke them. Empty when the run is correct. */
    val problems: List<String>,
    /** How often each shape of interest was reached (see [SagaWorld.shapes]). */
    val shapes: Map<String, Int>,
    val summary: String,
    /** Every decision of the run but the uneventful ones, in order (see [Dice.events]). */
    val events: List<String>,
    /** How often the run went through each of the engine's branches (see [StepInvariants.BRANCHES]); empty unless in order. */
    val branches: Map<String, Int> = emptyMap(),
    traceOf: () -> String,
) {
    /** Everything that happened, saga ids replaced by keys: two runs with the same choices have the same trace. */
    val trace: String by lazy(traceOf)
}
