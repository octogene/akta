package dev.octogene.akta

import kotlinx.serialization.ExperimentalSerializationApi
import kotlinx.serialization.SerializationException
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonDecodingException
import kotlinx.serialization.serializer
import kotlinx.serialization.serializerOrNull
import kotlin.reflect.KType

/**
 * Turns saga inputs and step outputs into text and back: the one format of all saga data, given to
 * the [SagaEngine]. The engine asks [supports] for every declared type when it is built, so a type
 * it cannot handle fails at startup, not in a running saga.
 */
public interface SagaSerializer {
    /** Whether values of [type] can be written and read. */
    public fun supports(type: KType): Boolean
    public fun encode(value: Any?, type: KType): String
    /**
     * [text] read as [type]. Its errors go where operators and logs see them (the saga's last error, its
     * history, listener events): they say what could not be read and where, never [text] itself, at most the one
     * value that could not be read.
     */
    public fun decode(text: String, type: KType): Any?
}

/**
 * JSON through kotlinx.serialization: the types need `@Serializable`, or a serializer registered in
 * the [json]'s `serializersModule` (for a type with its own representation).
 *
 * The default [Json] ignores unknown keys, so data written by a newer version (a field added) can
 * still be read by the previous one during a rolling deploy. Give added fields a default value, so
 * the newer version can read data written by the previous one.
 *
 * A decoding error keeps kotlinx's diagnosis (the offset, what was wrong, the JSON path, at most the one value that
 * could not be read) without the excerpt of the input it adds in debug mode, whatever the [json]'s configuration.
 */
public class KotlinxJsonSagaSerializer(private val json: Json = DefaultJson) : SagaSerializer {
    override fun supports(type: KType): Boolean = json.serializersModule.serializerOrNull(type) != null

    override fun encode(value: Any?, type: KType): String =
        json.encodeToString(json.serializersModule.serializer(type), value)

    override fun decode(text: String, type: KType): Any? =
        try {
            json.decodeFromString(json.serializersModule.serializer(type), text)
        } catch (e: JsonDecodingException) {
            throw e.withoutInput()
        }

    public companion object {
        /** No excerpt of the input in decoding errors: none is computed (see [decode]). */
        @OptIn(ExperimentalSerializationApi::class)
        public val DefaultJson: Json = Json {
            ignoreUnknownKeys = true
            exceptionsWithDebugInfo = false
        }
    }
}

/**
 * This error without the excerpt of the input that kotlinx adds to it in debug mode: its message rebuilt from the
 * same parts, in the same form. Its cause, if any, is about the one value that could not be read.
 */
@OptIn(ExperimentalSerializationApi::class)
private fun JsonDecodingException.withoutInput(): SerializationException {
    if (input == null) return this
    val message = buildString {
        if (offset >= 0) append("Unexpected JSON token at offset $offset: ")
        append(shortMessage)
        if (!path.isNullOrBlank()) append(" at path: ").append(path)
        if (!hint.isNullOrBlank()) append('\n').append(hint)
    }
    return SerializationException(message, cause)
}
