package dev.octogene.akta.example

import dev.octogene.akta.StepNotSent
import dev.octogene.akta.StepRejected
import io.ktor.client.HttpClient
import io.ktor.client.call.body
import io.ktor.client.engine.cio.CIO
import io.ktor.client.network.sockets.ConnectTimeoutException
import io.ktor.client.plugins.HttpTimeout
import io.ktor.client.plugins.contentnegotiation.ContentNegotiation
import io.ktor.client.request.delete
import io.ktor.client.request.get
import io.ktor.client.request.header
import io.ktor.client.request.parameter
import io.ktor.client.request.post
import io.ktor.client.request.setBody
import io.ktor.client.statement.HttpResponse
import io.ktor.http.ContentType
import io.ktor.http.HttpStatusCode
import io.ktor.http.contentType
import io.ktor.http.isSuccess
import io.ktor.serialization.kotlinx.json.json
import kotlinx.serialization.Serializable
import kotlinx.serialization.json.Json
import java.io.IOException
import java.net.ConnectException
import java.net.UnknownHostException
import java.nio.channels.UnresolvedAddressException

/**
 * One HTTP client for the three systems, with timeouts well under the engine's callLock: the engine cuts a call that
 * runs too long, but a client that times out first says what happened.
 */
object Http {
    val client = HttpClient(CIO) {
        install(ContentNegotiation) { json(Json { ignoreUnknownKeys = true }) }
        install(HttpTimeout) {
            connectTimeoutMillis = 5_000
            requestTimeoutMillis = 10_000
        }
        followRedirects = true
    }

    /**
     * Sends [request] and tells akta what its failure means, which is the one thing a step must get right:
     * - the request never left (no connection, unknown host, connect timeout, 429): [StepNotSent], retried later;
     * - the system refused it (another 4xx): [StepRejected], nothing applied, the saga undoes the steps before;
     * - anything else (a read timeout, a reset, a 5xx): the exception goes through, an unknown outcome, which the
     *   engine checks, or replays with the step's idempotency key. When in doubt, unknown: it is the safe answer.
     */
    suspend fun send(what: String, request: suspend HttpClient.() -> HttpResponse): HttpResponse {
        val response = try {
            client.request()
        } catch (e: ConnectException) {
            throw StepNotSent("$what: unreachable", e)
        } catch (e: ConnectTimeoutException) {
            throw StepNotSent("$what: no connection in time", e)
        } catch (e: UnresolvedAddressException) {
            throw StepNotSent("$what: unknown host", e)
        } catch (e: UnknownHostException) {
            throw StepNotSent("$what: unknown host", e)
        }
        return when {
            response.status.isSuccess() -> response
            response.status == HttpStatusCode.TooManyRequests -> throw StepNotSent("$what: rate limited")
            response.status.value in 400..499 -> throw StepRejected("$what: refused (${response.status})")
            else -> throw IOException("$what: answered ${response.status}")
        }
    }
}

// ---- Frankfurter: exchange rates (read only) ------------------------------------------------------------------

/** Exchange rates of the European Central Bank, from frankfurter.dev: free, no key. */
class Rates {
    @Serializable
    private class Latest(val rates: Map<String, Double>)

    /** How many [to] one euro buys today. */
    suspend fun eurTo(to: String): Double {
        if (to == "EUR") return 1.0
        val latest = Http.send("rates") { get("https://api.frankfurter.dev/v1/latest") { parameter("from", "EUR"); parameter("to", to) } }
            .body<Latest>()
        return latest.rates[to] ?: throw StepRejected("rates: no rate for $to")
    }
}

// ---- Restful Booker: hotel bookings --------------------------------------------------------------------------

/**
 * Hotel bookings, from restful-booker.herokuapp.com: a public demo API, free, no key, reset from time to time. It takes
 * no idempotency key, but it can be searched by guest name: that is what lets akta check a booking after a timeout.
 */
class Hotel {
    private val base = "https://restful-booker.herokuapp.com"

    @Serializable
    class BookingDates(val checkin: String, val checkout: String)

    @Serializable
    class Booking(
        val firstname: String,
        val lastname: String,
        val totalprice: Int,
        val depositpaid: Boolean,
        val bookingdates: BookingDates,
        val additionalneeds: String,
    )

    @Serializable
    private class Created(val bookingid: Long)

    @Serializable
    private class Found(val bookingid: Long)

    @Serializable
    private class Credentials(val username: String, val password: String)

    @Serializable
    private class Token(val token: String)

    suspend fun book(booking: Booking): Long =
        Http.send("hotel") {
            post("$base/booking") {
                contentType(ContentType.Application.Json)
                header("Accept", "application/json")
                setBody(booking)
            }
        }.body<Created>().bookingid

    /** The bookings of a guest: none, one, or several. */
    suspend fun find(firstname: String, lastname: String): List<Long> =
        Http.send("hotel lookup") {
            get("$base/booking") { parameter("firstname", firstname); parameter("lastname", lastname) }
        }.body<List<Found>>().map { it.bookingid }

    /** Cancels a booking; one already gone is fine: an undo must be safe to repeat. */
    suspend fun cancel(bookingId: Long) {
        val token = Http.send("hotel login") {
            post("$base/auth") {
                contentType(ContentType.Application.Json)
                setBody(Credentials("admin", "password123"))       // the demo API's published credentials
            }
        }.body<Token>().token
        try {
            Http.send("hotel cancel") { delete("$base/booking/$bookingId") { header("Cookie", "token=$token") } }
        } catch (e: StepRejected) {
            // 404 or 405: no such booking any more. Cancelled already (by an earlier attempt), or reset by the demo.
            if ("404" !in e.message.orEmpty() && "405" !in e.message.orEmpty()) throw e
        }
    }
}

// ---- Swagger Petstore: a loyalty card -------------------------------------------------------------------------

/**
 * Loyalty cards, kept as pets in petstore.swagger.io: a public demo API, free, no key, standing in for a loyalty
 * system. Its useful trait: the caller chooses the record's id, and writing the same id again changes nothing. So an
 * id derived from akta's idempotency key makes the call safe to replay: an idempotent step.
 */
class Loyalty {
    private val base = "https://petstore.swagger.io/v2"

    @Serializable
    private class Pet(val id: Long, val name: String, val status: String)

    suspend fun issue(cardId: Long, holder: String) {
        Http.send("loyalty") {
            post("$base/pet") {
                contentType(ContentType.Application.Json)
                setBody(Pet(cardId, "akta-card-$holder", "available"))
            }
        }
    }

    /** Revokes a card; one already gone is fine. */
    suspend fun revoke(cardId: Long) {
        try {
            Http.send("loyalty revoke") { delete("$base/pet/$cardId") }
        } catch (e: StepRejected) {
            if ("404" !in e.message.orEmpty()) throw e
        }
    }
}
