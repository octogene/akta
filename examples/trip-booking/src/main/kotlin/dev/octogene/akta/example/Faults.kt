package dev.octogene.akta.example

import dev.octogene.akta.StepNotSent
import dev.octogene.akta.StepRejected
import java.io.IOException
import java.util.concurrent.ConcurrentHashMap

/**
 * What can go wrong with a call to an external system, on demand. The free APIs this example calls rarely fail when
 * you want them to: set a fault for a step (PUT /faults/{step}), and the step's next call (an execution, a check or an
 * undo) goes through it, once.
 */
enum class Fault(val what: String) {
    /** The request never left: the engine retries later, after a backoff. */
    NOT_SENT("the request never leaves (connection refused)"),

    /** The system refuses it, nothing applied: the saga undoes the steps before. */
    REFUSED("the system refuses it, nothing applied"),

    /** The call is applied, then its response is lost: an unknown outcome, which the engine checks, or replays. */
    TIMEOUT_AFTER_APPLY("the call is applied, then its response is lost (read timeout)"),

    /** The request times out before reaching the system: an unknown outcome too, but nothing was applied. */
    TIMEOUT_NOT_APPLIED("the request times out, and nothing was applied"),
}

/** The faults set, by step name. */
class Faults {
    private val pending = ConcurrentHashMap<String, Fault>()

    fun set(step: String, fault: Fault?) {
        if (fault == null) pending.remove(step) else pending[step] = fault
    }

    fun all(): Map<String, Fault> = pending.toSortedMap()

    /**
     * Runs [call], the step's call to its system, through the fault set for [step], if any: then the fault is used up.
     * The exceptions are those of a real client, classified as akta needs them (see [Http]).
     */
    suspend fun <T> around(step: String, call: suspend () -> T): T =
        when (pending.remove(step)) {
            null -> call()
            Fault.NOT_SENT -> throw StepNotSent("$step: connection refused (injected)")
            Fault.REFUSED -> throw StepRejected("$step: refused by the system (injected)")
            Fault.TIMEOUT_AFTER_APPLY -> {
                call()
                throw IOException("$step: read timed out, after the call was applied (injected)")
            }
            Fault.TIMEOUT_NOT_APPLIED -> throw IOException("$step: read timed out (injected)")
        }
}
