package dev.octogene.akta.example

import dev.octogene.akta.CheckResult
import dev.octogene.akta.SagaDefinition
import dev.octogene.akta.StepRejected
import dev.octogene.akta.saga
import kotlinx.serialization.Serializable
import kotlin.math.ceil
import kotlin.time.Duration.Companion.days
import kotlin.time.Duration.Companion.minutes
import kotlin.uuid.ExperimentalUuidApi
import kotlin.uuid.Uuid

// ---- The data: the saga's input, and what each step returns ---------------------------------------------------
// Parameters and identifiers only: akta stores them as JSON, at most 16 KB each.

/** What the customer asked for: fixed when the saga is created, the same for every step, check and undo. */
@Serializable
data class TripRequest(
    val guest: String,
    val checkIn: String,
    val checkOut: String,
    val nights: Int,
    val nightlyEur: Int,
    val currency: String,
)

/** The price, in the customer's currency, at today's rate: fixed once, so a retry an hour later charges the same. */
@Serializable
data class Quote(val currency: String, val rate: Double, val total: Int)

@Serializable
data class Room(val bookingId: Long)

/** The payment provider's answer, delivered as a signal (POST /trips/{id}/payment). */
@Serializable
data class Payment(val paid: Boolean, val reference: String)

@Serializable
data class LoyaltyCard(val cardId: Long)

// ---- The saga -------------------------------------------------------------------------------------------------

/**
 * Books a trip: a price quote, a hotel room, the customer's payment, then a loyalty card. If anything is refused, or
 * the customer cancels, what was done is undone, last to first. Every external call goes through [faults], so that a
 * timeout or a refusal can be had on demand.
 *
 * Each step shows a different way to answer the question akta asks after a timeout: "was I applied?"
 */
@OptIn(ExperimentalUuidApi::class)
fun tripSaga(rates: Rates, hotel: Hotel, loyalty: Loyalty, faults: Faults, trips: Trips): SagaDefinition<TripRequest> =
    saga<TripRequest>("TRIP") {
        // A read: it applies nothing. After an unknown outcome, the answer to "was I applied?" is "no": run it again.
        // No compensate: nothing to undo.
        val quote = step<Quote>("quote") {
            execute {
                faults.around("quote") {
                    val rate = rates.eurTo(input.currency)
                    Quote(input.currency, rate, ceil(input.nightlyEur * input.nights * rate).toInt())
                }
            }
            check { CheckResult.NotDone }
            logAs { "${it.total} ${it.currency}" }
        }

        // No idempotency key, but a lookup: the booking carries the saga's id as its last name, so after a timeout
        // the engine searches for it. None found: not applied, booked again. One: applied, it becomes the output.
        step<Room>("hotel") {
            execute {
                faults.around("hotel") {
                    val total = requireResult(quote).total
                    Room(hotel.book(Hotel.Booking(input.guest, reference(sagaId), total, false, Hotel.BookingDates(input.checkIn, input.checkOut), "akta example")))
                }
            }
            checkByLookup { faults.around("hotel") { hotel.find(input.guest, reference(sagaId)).map(::Room) } }
            compensate { own -> own?.let { faults.around("hotel") { hotel.cancel(it.bookingId) } } }
            logAs { "booking ${it.bookingId}" }
        }

        // No call: the saga waits for the payment provider's answer, a signal, holding no thread or connection.
        // Without an answer in 3 minutes, it stops for a human, who delivers it from the console (mark done).
        awaitSignal<Payment>("payment", signal = "payment", timeout = 3.minutes) {
            onSignal { if (!it.paid) throw StepRejected("payment declined (${it.reference})") }
            logAs { it.reference }
        }

        // An idempotent step: the card's id is derived from akta's idempotency key, the same for every attempt, and
        // the system ignores a card written again with the same id. So after a timeout the engine replays the call at
        // once, instead of waiting and checking.
        step<LoyaltyCard>("loyalty") {
            idempotent(keyRetention = 7.days)
            execute {
                faults.around("loyalty") {
                    val cardId = idempotencyUuid.toLongs { high, _ -> high and Long.MAX_VALUE }
                    loyalty.issue(cardId, holder = reference(sagaId))
                    LoyaltyCard(cardId)
                }
            }
            compensate { own -> own?.let { faults.around("loyalty") { loyalty.revoke(it.cardId) } } }
            logAs { "card ${it.cardId}" }
        }

        // The business change at the end, in the same transaction as the saga's: no external call here.
        onCompleted { trips.finish(key, "CONFIRMED") }
        onFailed { trips.finish(key, "CANCELLED") }
    }

/** The saga's reference in the external systems: its id, which is how a lookup finds what it did. */
@OptIn(ExperimentalUuidApi::class)
fun reference(sagaId: Uuid): String = "akta-$sagaId"
