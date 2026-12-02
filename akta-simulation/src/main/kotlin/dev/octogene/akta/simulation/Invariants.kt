package dev.octogene.akta.simulation

import dev.octogene.akta.SagaEvent
import dev.octogene.akta.SagaEvents
import dev.octogene.akta.SagaLogEntry
import dev.octogene.akta.SagaRecord
import dev.octogene.akta.SagaRepository
import dev.octogene.akta.SagaState
import dev.octogene.akta.StepResultRecord
import dev.octogene.akta.StepStatus
import kotlinx.serialization.json.Json
import kotlin.uuid.Uuid

/**
 * The invariants of a [SagaWorld], checked once its run is over: what the engine recorded (the sagas, their results
 * and history, the items its hooks wrote, the events its listeners were told) against the truth that the external
 * systems and the providers hold.
 */
internal class Invariants(
    private val sagaCount: Int,
    private val types: Map<String, SagaType>,
    private val db: WorldDatabase,
    private val keyOf: (Uuid) -> String,
) {
    /** Every invariant broken, in a stable order. */
    fun check(sagas: List<SagaRecord>, log: List<SagaLogEntry>, items: Map<String, Item>, reported: Collection<SagaEvent>) =
        buildList {
            if (sagas.size != sagaCount) add(Violation(null, "expected $sagaCount sagas, found ${sagas.size}"))
            for (saga in sagas) addAll(sagaFinishedConsistently(saga, items.getValue(saga.key)))
            addAll(noPersonalData(sagas, log))
            addAll(onlyKnownEvents(log))
            addAll(listenersToldOnlyWhatWasCommitted(log, reported))
            val createdEvents = log.count { it.event == SagaEvents.CREATED }
            if (createdEvents != sagaCount) add(Violation(null, "expected $sagaCount CREATED events, found $createdEvents"))
        }

    /**
     * A saga ended, without a lock, its hook run exactly once, and its outcome is what the systems hold: see
     * [completedMatchesTheSystems] and [failedLeftNothingApplied].
     */
    private fun sagaFinishedConsistently(saga: SagaRecord, item: Item) = buildList {
        fun add(what: String) = add(Violation(saga.key, what))
        if (saga.lockedUntil != null || saga.stepStatus == StepStatus.IN_PROGRESS) add("finished with a lock (${saga.stepStatus})")
        if (item.hookRuns != 1) add("hook ran ${item.hookRuns} times, expected exactly once")
        if (saga.cancelRequestedAt != null && saga.state != SagaState.FAILED) add("cancelled but ${saga.state}")
        val results = db.stepResults(saga.id).associateBy { it.stepName }
        when (saga.state) {
            SagaState.COMPLETED -> completedMatchesTheSystems(saga, item, results).forEach(::add)
            SagaState.FAILED -> failedLeftNothingApplied(saga, item, results).forEach(::add)
            else -> add("not finished (${saga.state} / ${saga.stepStatus})")
        }
    }

    /**
     * COMPLETED: every call applied, once, for the saga's customer, and its stored output is what the system returned;
     * every event stored is the provider's, a success; nothing marked compensated; the hook wrote DONE.
     */
    private fun completedMatchesTheSystems(saga: SagaRecord, item: Item, results: Map<String, StepResultRecord>) = buildList {
        val type = types.getValue(saga.type)
        val input = Json.decodeFromString<ItemRequest>(saga.input!!)
        if (item.status != "DONE") add("COMPLETED but item is ${item.status}")
        for (step in type.calls) {
            val truth = step.system.lookup(saga.key)
            val result = results[step.name]
            val output = result?.output?.let { Json.decodeFromString<Effect>(it) }
            if (truth == null) add("COMPLETED but ${step.name} is not applied")
            if (output != truth) add("stored ${step.name}=$output, system has $truth")
            if (truth != null && truth.customer != input.customer) {
                add("${step.name} was applied for ${truth.customer}, the saga's input is ${input.customer}")
            }
            if (result?.compensatedAt != null) add("COMPLETED but ${step.name} is marked compensated")
        }
        for (wait in type.waits) {
            val event = results[wait.name]?.output?.let { Json.decodeFromString<PaymentEvent>(it) }
            val truth = wait.provider.lookup(saga.key)
            if (event == null || event != truth || !event.succeeded) add("COMPLETED with ${wait.signal} $event, the provider has $truth")
        }
    }

    /** FAILED: no system still holds an effect it could undo, every stored result is marked compensated, the hook wrote FAILED. */
    private fun failedLeftNothingApplied(saga: SagaRecord, item: Item, results: Map<String, StepResultRecord>) = buildList {
        if (item.status != "FAILED") add("FAILED but item is ${item.status}")
        for (step in types.getValue(saga.type).calls.filter { it.system.undoable }) {
            step.system.lookup(saga.key)?.let { add("FAILED but ${step.name} is still applied ($it)") }
        }
        results.values.filter { it.compensatedAt == null }.forEach { add("FAILED but the result of ${it.stepName} is not marked compensated") }
    }

    /** Inputs and outputs may hold personal data (each customer is marked `PII-`): none of it may reach the history or the errors. */
    private fun noPersonalData(sagas: List<SagaRecord>, log: List<SagaLogEntry>): List<Violation> {
        val leaks = log.count { "PII-" in it.detail.orEmpty() } + sagas.count { "PII-" in it.lastError.orEmpty() }
        return if (leaks > 0) listOf(Violation(null, "$leaks log entries or errors contain an input or output value (PII-)")) else emptyList()
    }

    /** The history holds only the events documented in [SagaEvents], and the outcomes of calls. */
    private fun onlyKnownEvents(log: List<SagaLogEntry>): List<Violation> {
        val known = setOf(
            SagaEvents.CREATED, SagaEvents.LOCK_EXPIRED, SagaEvents.LATE_RESULT_IGNORED, SagaEvents.RECORD_FAILED,
            SagaEvents.RESUME_FAILED,
            SagaEvents.MANUAL_RETRY, SagaEvents.MANUAL_DONE, SagaEvents.MANUAL_ABORT, SagaEvents.MANUAL_COMPENSATED,
            SagaEvents.WAIT_STARTED, SagaEvents.WAIT_TIMED_OUT, SagaEvents.SIGNAL_RECEIVED, SagaEvents.CANCEL_REQUESTED,
            SagaEvents.KEY_EXPIRED, SagaEvents.FINISHED, SagaEvents.HOOK_FAILED, SagaEvents.CANCELLED, SagaEvents.NOT_CALLED,
            SagaEvents.NOTHING_TO_UNDO,
        )
        val outcome = Regex("(EXECUTE|CHECK|COMPENSATE):[A-Za-z]+")
        return log.map { it.event }.distinct().filterNot { it in known || outcome.matches(it) }
            .map { Violation(null, "unknown event in the log: $it") }
    }

    /**
     * The listeners were told only what was committed: each event is a log entry, at most once. Except an ignored
     * signal that repeats the saga's latest entry: reported, but not written again (see SagaListener). It must repeat
     * an entry that was written: the same saga, step and detail, no later than it. And never a creation, nor
     * personal data.
     */
    private fun listenersToldOnlyWhatWasCommitted(log: List<SagaLogEntry>, reported: Collection<SagaEvent>) = buildList {
        val written = log.groupingBy { it.id() }.eachCount()
        val signalsWritten = log.filter { it.event == SagaEvents.SIGNAL_RECEIVED }
            .groupBy({ "${it.sagaId}|${it.stepIndex}|${it.detail}" }, { it.at })
        fun repeatsWritten(e: SagaEvent) =
            e.entry.event == SagaEvents.SIGNAL_RECEIVED && e.entry.detail.orEmpty().startsWith("ignored:") &&
                signalsWritten["${e.entry.sagaId}|${e.entry.stepIndex}|${e.entry.detail}"].orEmpty().any { it <= e.entry.at }
        reported.groupBy { it.entry.id() }.forEach { (id, events) ->
            val entries = written[id] ?: 0
            // Reported more often than written: the extra ones must be repeats (one may share its instant with the
            // entry it repeats).
            if (events.size > entries && !events.all(::repeatsWritten)) {
                add(Violation(keyOf(events.first().entry.sagaId), "reported ${events.size} times, but $entries log entries: $id"))
            }
        }
        if (reported.any { "PII-" in it.entry.detail.orEmpty() }) add(Violation(null, "a reported event contains a value (PII-)"))
        if (reported.any { it.entry.event == SagaEvents.CREATED }) add(Violation(null, "a creation was reported"))
    }

    /**
     * A log entry, as a reported event and its row are matched. On the detail too: virtual time stands still between
     * two delays, so two events of a saga often share an instant (an ignored repeat and the signal consumed, say).
     * The cut at MAX_TEXT can split a surrogate pair, whose lone half PostgreSQL's driver stores as '?': so a detail
     * cut there is matched without its last character.
     */
    private fun SagaLogEntry.id(): String {
        val cut = detail?.take(SagaRepository.MAX_TEXT)?.let { if (it.length == SagaRepository.MAX_TEXT) it.dropLast(1) else it }
        return "$sagaId|$at|$stepIndex|$event|$cut"
    }
}
