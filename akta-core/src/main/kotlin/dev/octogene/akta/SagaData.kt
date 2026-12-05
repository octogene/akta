package dev.octogene.akta

import kotlin.reflect.KClass
import kotlin.reflect.KType

/*
 * Small helpers shared by the engine's parts (SagaEngine, SagaManualActions, SagaStore): the erased types the engine
 * handles every saga through, and how it reads stored data.
 */

internal typealias AnyDefinition = SagaDefinition<Any?>
internal typealias AnyStep = SagaStep<Any?, Any?>
internal typealias AnySignalStep = SignalStep<Any?, Any?>

/** The engine handles every step through its erased type: each one only ever sees its own values. */
@Suppress("UNCHECKED_CAST")
internal fun AnyDefinition.stepAt(index: Int): AnyStep = existingStep(index) as AnyStep

@Suppress("UNCHECKED_CAST")
internal fun AnyDefinition.signalStepAt(index: Int): AnySignalStep = existingStep(index) as AnySignalStep

/**
 * The step at [index], or [IllegalArgumentException] for one this definition no longer has: a saga written by a
 * version with more steps, which an action refuses (409) rather than failing on.
 */
internal fun SagaDefinition<*>.existingStep(index: Int): SagaStep<*, *> =
    steps.getOrNull(index) ?: throw IllegalArgumentException(
        "Saga type $type has no step $index (it has ${steps.size}): the saga was written by a version with more steps",
    )

/**
 * Why [saga] cannot be run on this definition, or null when it can. A saga runs its steps by index, and finds the
 * outputs of those before by name: with a step inserted, removed, renamed or reordered, it could run a step again that
 * it did already, another one in its place, or undo one it never did. So the deployed steps must start with those it
 * was created with: steps appended at the end are the one change safe for a running saga.
 */
internal fun SagaDefinition<*>.changedUnder(saga: SagaPhase): String? {
    val created = saga.identity.stepNames
    val deployed = steps.map { it.name }
    if (deployed.take(created.size) == created) return null
    val at = created.indices.first { created[it] != deployed.getOrNull(it) }
    val there = deployed.getOrNull(at)?.let { "'$it'" } ?: "no step"
    return "Saga ${saga.id} was created with step $at '${created[at]}', but saga type $type now has $there there " +
        "(created with $created, deployed $deployed): its steps changed under the saga. Deploy the version it was " +
        "created with; only steps appended at the end are safe for running sagas, any other change takes a new saga type"
}

/** [text], stored as [type], decoded; [what] names it in the [SagaDataException] thrown when it cannot be read. */
internal fun SagaSerializer.decodeSaved(text: String, type: KType, what: () -> String): Any? =
    try {
        decode(text, type)
    } catch (e: Exception) {
        throw SagaDataException("Cannot read ${what()} as $type: $e", e)
    }

/**
 * The values decoded during one [SagaEngine.run], kept with the text they were decoded from: each step's context
 * decodes only what this run has not read yet, so a saga decodes each output once, not once per later step.
 *
 * A value is reused only when the stored text is still the same. What changes it (a transaction rolled back, a step
 * retried with a new output, an operator's markDone) is decoded again, and a compensated step is not read at all, so
 * there is nothing to invalidate. One run at a time holds the saga's row: an instance is never shared between runs.
 */
internal class DecodedData(private val serializer: SagaSerializer) {
    /** A value and the text it was decoded from. */
    private class Decoded(val text: String, val value: Any?)

    private var input: Decoded? = null
    private val outputs = HashMap<String, Decoded>()

    fun input(text: String, type: KType, what: () -> String): Any? {
        input?.let { if (it.text == text) return it.value }
        return serializer.decodeSaved(text, type, what).also { input = Decoded(text, it) }
    }

    fun output(stepName: String, text: String, type: KType, what: () -> String): Any? {
        outputs[stepName]?.let { if (it.text == text) return it.value }
        return serializer.decodeSaved(text, type, what).also { outputs[stepName] = Decoded(text, it) }
    }
}

/** What saga_log may record about [output]: the step's describe(), never the value. Null if describe() throws. */
internal fun describe(step: AnyStep, output: Any?): String? =
    try {
        step.describe(output)
    } catch (_: Exception) {
        null
    }

internal fun String.utf8Size(): Int = encodeToByteArray().size

/**
 * The type as an operator reads it: `String`, `Payment?`, `List<Payment>`. Built from its classes' simple names:
 * [KType.toString] needs kotlin-reflect for that, and says so instead.
 */
internal fun KType.displayName(): String {
    val name = (classifier as? KClass<*>)?.simpleName ?: classifier.toString()
    val arguments = if (arguments.isEmpty()) "" else arguments.joinToString(", ", "<", ">") { it.type?.displayName() ?: "*" }
    return name + arguments + if (isMarkedNullable) "?" else ""
}

/** The refusal of a saga type this engine was not given: the same words wherever a type is looked up. */
internal fun unknownType(type: String): Nothing = throw IllegalArgumentException("Unknown saga type: $type")

/** Errors the JVM cannot recover from (out of memory, stack overflow): never caught. */
internal fun Throwable.isFatal(): Boolean = this is VirtualMachineError

/**
 * A saga's input or a step's output cannot be read: it was written by another version of the code, or
 * the serializer's configuration changed. Thrown before any call is made, so nothing is left half done.
 */
public class SagaDataException(message: String, cause: Throwable? = null) : IllegalStateException(message, cause)
