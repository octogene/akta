package dev.octogene.akta.example

import org.jetbrains.exposed.v1.core.Table
import org.jetbrains.exposed.v1.core.eq
import org.jetbrains.exposed.v1.jdbc.insert
import org.jetbrains.exposed.v1.jdbc.selectAll
import org.jetbrains.exposed.v1.jdbc.update
import kotlin.uuid.ExperimentalUuidApi
import kotlin.uuid.Uuid

/** The business table: one row per trip. Its status hides the saga's steps from the rest of the application. */
@OptIn(ExperimentalUuidApi::class)
object TripTable : Table("trip") {
    val id = long("id").autoIncrement()
    val guest = text("guest")
    val checkIn = text("check_in")
    val checkOut = text("check_out")
    val status = text("status")                 // BOOKING, then CONFIRMED or CANCELLED
    val sagaId = uuid("saga_id").nullable()
    override val primaryKey = PrimaryKey(id)
}

@OptIn(ExperimentalUuidApi::class)
data class Trip(val id: Long, val guest: String, val checkIn: String, val checkOut: String, val status: String, val sagaId: Uuid?)

/**
 * The trips, in the current Exposed transaction: never one of their own. A trip is created in the same transaction as
 * its saga, and the saga's hooks change it in the saga's last transaction: both happen together, or not at all.
 */
@OptIn(ExperimentalUuidApi::class)
class Trips {
    fun insert(request: TripRequest): Long =
        TripTable.insert {
            it[guest] = request.guest
            it[checkIn] = request.checkIn
            it[checkOut] = request.checkOut
            it[status] = "BOOKING"
        }[TripTable.id]

    fun attach(tripId: Long, sagaId: Uuid) {
        TripTable.update({ TripTable.id eq tripId }) { it[TripTable.sagaId] = sagaId }
    }

    fun find(tripId: Long): Trip? =
        TripTable.selectAll().where { TripTable.id eq tripId }.singleOrNull()?.let {
            Trip(it[TripTable.id], it[TripTable.guest], it[TripTable.checkIn], it[TripTable.checkOut], it[TripTable.status], it[TripTable.sagaId])
        }

    /** From a saga's hook: [key] is its business key, `trip:<id>`. */
    fun finish(key: String, status: String) {
        TripTable.update({ TripTable.id eq tripId(key) }) { it[TripTable.status] = status }
    }

    companion object {
        fun key(tripId: Long) = "trip:$tripId"

        fun tripId(key: String) = key.removePrefix("trip:").toLong()

        const val DDL = """
            CREATE TABLE IF NOT EXISTS trip (
                id        bigserial PRIMARY KEY,
                guest     text NOT NULL,
                check_in  text NOT NULL,
                check_out text NOT NULL,
                status    text NOT NULL,
                saga_id   uuid
            )
        """
    }
}
