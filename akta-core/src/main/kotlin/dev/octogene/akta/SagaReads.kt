package dev.octogene.akta

import kotlin.time.Instant
import kotlin.uuid.Uuid

/**
 * The reads for operators, documented on [SagaEngine]: one saga, its steps and its detail, the stuck ones, a key's,
 * a trace's, the history, the stats, and the actions a saga takes. They change nothing, and take no lock: plain reads,
 * each in a transaction of its own (a saga's detail in one, whatever it reads).
 */
internal class SagaReads(
    private val store: SagaStore,
    private val machine: SagaMachine,
    private val serializer: SagaSerializer,
    private val definitions: Map<String, AnyDefinition>,
    /** What markDone and abort need as output on a step: see [SagaManualActions.outputFor]. */
    private val outputFor: (step: AnyStep, saved: Boolean, signalKept: Boolean) -> ManualOutput,
) {
    private val repository: SagaRepository get() = store.repository

    suspend fun find(id: Uuid): SagaRecord? = store.tx { repository.find(id) }

    suspend fun findAll(ids: Collection<Uuid>): List<SagaRecord> =
        if (ids.isEmpty()) emptyList() else store.tx { ids.mapNotNull { repository.find(it) } }

    suspend fun findStuck(limit: Int, types: Collection<String>?, after: StuckCursor?): List<SagaRecord> {
        require(limit >= 1) { "limit must be at least 1" }
        return store.tx { repository.findStuck(limit, types, after) }
    }

    suspend fun findByKey(key: String, limit: Int): List<SagaRecord> {
        require(limit >= 1) { "limit must be at least 1" }
        return store.tx { repository.findByKey(key, limit) }
    }

    suspend fun history(sagaId: Uuid): List<SagaLogEntry> = store.tx { repository.history(sagaId) }

    suspend fun history(sagaId: Uuid, limit: Int): List<SagaLogEntry> {
        require(limit >= 1) { "limit must be at least 1" }
        return store.tx { repository.recentHistory(sagaId, limit) }
    }

    suspend fun historyByTrace(traceId: String, limit: Int): List<SagaLogEntry> {
        require(limit >= 1) { "limit must be at least 1" }
        return store.tx { repository.historyByTrace(traceId, limit) }
    }

    suspend fun stats(types: Collection<String>?): SagaStats = store.tx { repository.stats(store.now(), types) }

    /** Reads nothing: the actions' own guards, run on [saga]. A row that cannot be read refuses them all. */
    fun actions(saga: SagaRecord, now: Instant): List<ManualActionCheck> {
        val phase = try {
            saga.phase()
        } catch (e: IllegalStateException) {
            return ManualAction.entries.map { ManualActionCheck(it, e.message ?: e.toString()) }
        }
        return machine.actions(phase, now)
    }

    /** Throws for a type this engine does not know, or a step it no longer has, as [SagaEngine.steps] says. */
    suspend fun steps(id: Uuid): List<SagaStepProgress>? {
        val (saga, read) = store.tx {
            val saga = repository.find(id) ?: return@tx null
            definition(saga.type).existingStep(saga.stepIndex)
            saga to readSteps(saga)
        } ?: return null
        return progressOf(saga, definition(saga.type), read)
    }

    /** Everything in one transaction. A type this engine does not know, or a row it cannot read: no steps. */
    suspend fun detail(id: Uuid, historyLimit: Int): SagaDetail? {
        require(historyLimit >= 1) { "historyLimit must be at least 1" }
        val read = store.tx {
            val saga = repository.find(id) ?: return@tx null
            val steps = if (saga.type in definitions) readSteps(saga) else null
            // One more than shown: whether earlier entries were left out.
            Triple(saga, steps, repository.recentHistory(id, historyLimit + 1))
        } ?: return null
        val (saga, stepsRead, history) = read
        val def = definitions[saga.type]
        val steps = if (def == null || stepsRead == null || saga.stepIndex >= def.steps.size) {
            null                                                        // unknown type, or a step it no longer has
        } else {
            try {
                progressOf(saga, def, stepsRead)
            } catch (_: IllegalStateException) {
                null                                                    // a row the engine must never have written
            }
        }
        val actions = actions(saga, store.now())
        return SagaDetail(saga, steps, actions, history.takeLast(historyLimit), earlierHistory = history.size > historyLimit)
    }

    /** What [progressOf] needs, read in the caller's transaction: the saga's step results, and whether its signal is kept. */
    private class StepsRead(val results: List<StepResultRecord>, val signalKept: Boolean)

    private fun readSteps(saga: SagaRecord): StepsRead {
        val current = definitions[saga.type]?.steps?.getOrNull(saga.stepIndex) as? SignalStep<*, *>
        val signalKept = current != null && repository.signal(saga.id, current.signal) != null
        return StepsRead(repository.stepResults(saga.id), signalKept)
    }

    private fun progressOf(saga: SagaRecord, def: AnyDefinition, read: StepsRead): List<SagaStepProgress> {
        val phase = saga.phase()
        val byIndex = read.results.associateBy { it.stepIndex }
        val progress = machine.progress(phase, def.steps.size, byIndex.mapValues { it.value.compensatedAt != null })
        return def.steps.indices.map { index ->
            val step = def.stepAt(index)
            val result = byIndex[index]
            // markDone and abort take an output only on the current step of a saga running forward.
            val output = if (phase is SagaPhase.Running && progress[index] == StepProgress.CURRENT) {
                outputFor(step, result != null && result.compensatedAt == null, read.signalKept)
            } else {
                null
            }
            SagaStepProgress(
                index, step.name, progress[index], ref = result?.let { ref(step, it) }, doneAt = result?.doneAt,
                compensatedAt = result?.compensatedAt, output = output,
            )
        }
    }

    /** What the step's `logAs` says of its saved output; null if it says nothing, or the output cannot be read. */
    private fun ref(step: AnyStep, result: StepResultRecord): String? {
        val type = step.outputType ?: return describe(step, Unit)
        val text = result.output ?: return describe(step, null)
        val value = try {
            serializer.decodeSaved(text, type) { "the output of step '${step.name}'" }
        } catch (_: SagaDataException) {
            return null
        }
        return describe(step, value)
    }

    private fun definition(type: String): AnyDefinition =
        definitions[type] ?: throw IllegalArgumentException("Unknown saga type: $type")
}
