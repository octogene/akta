package dev.octogene.akta.example

import com.zaxxer.hikari.HikariConfig
import com.zaxxer.hikari.HikariDataSource
import dev.octogene.akta.KotlinxJsonSagaSerializer
import dev.octogene.akta.SagaConfig
import dev.octogene.akta.SagaDefinition
import dev.octogene.akta.SagaEngine
import dev.octogene.akta.SagaListener
import dev.octogene.akta.SagaRecord
import dev.octogene.akta.SagaState
import dev.octogene.akta.SignalResult
import dev.octogene.akta.console.sagaConsole
import dev.octogene.akta.exposed.ExposedSagaRepository
import dev.octogene.akta.exposed.ExposedSagaTransactions
import dev.octogene.akta.ktor.sagaAdminActions
import dev.octogene.akta.ktor.sagaAdminRead
import io.ktor.http.HttpStatusCode
import io.ktor.serialization.kotlinx.json.json
import io.ktor.server.application.Application
import io.ktor.server.application.ApplicationStopping
import io.ktor.server.application.install
import io.ktor.server.auth.Authentication
import io.ktor.server.auth.UserIdPrincipal
import io.ktor.server.auth.authenticate
import io.ktor.server.auth.basic
import io.ktor.server.auth.principal
import io.ktor.server.cio.CIO
import io.ktor.server.engine.embeddedServer
import io.ktor.server.plugins.contentnegotiation.ContentNegotiation
import io.ktor.server.request.receive
import io.ktor.server.response.respond
import io.ktor.server.response.respondText
import io.ktor.server.routing.Route
import io.ktor.server.routing.delete
import io.ktor.server.routing.get
import io.ktor.server.routing.post
import io.ktor.server.routing.put
import io.ktor.server.routing.route
import io.ktor.server.routing.routing
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.delay
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlinx.serialization.Serializable
import org.jetbrains.exposed.v1.core.DatabaseConfig
import org.jetbrains.exposed.v1.jdbc.Database
import org.jetbrains.exposed.v1.jdbc.transactions.transaction
import org.slf4j.LoggerFactory
import java.time.LocalDate
import java.time.temporal.ChronoUnit
import kotlin.random.Random
import kotlin.time.Clock
import kotlin.time.Duration.Companion.days
import kotlin.time.Duration.Companion.minutes
import kotlin.time.Duration.Companion.seconds
import kotlin.uuid.ExperimentalUuidApi

private val log = LoggerFactory.getLogger("trip-booking")

fun main() {
    val port = System.getenv("PORT")?.toInt() ?: 8080
    val dataSource = HikariDataSource(
        HikariConfig().apply {
            jdbcUrl = System.getenv("DATABASE_URL") ?: "jdbc:postgresql://localhost:5433/trips"
            username = System.getenv("DATABASE_USER") ?: "akta"
            password = System.getenv("DATABASE_PASSWORD") ?: "akta"
            maximumPoolSize = 10
        },
    )
    // No automatic retries from Exposed: the engine decides itself what to do after a failure, and must see it.
    val database = Database.connect(dataSource, databaseConfig = DatabaseConfig { defaultMaxAttempts = 1 })
    createSchema(database)

    val transactions = ExposedSagaTransactions(database)
    val trips = Trips()
    val faults = Faults()
    val trip = tripSaga(Rates(), Hotel(), Loyalty(), faults, trips)
    val engine = SagaEngine(
        transactions = transactions,
        repository = ExposedSagaRepository(),
        definitions = listOf(trip),
        serializer = KotlinxJsonSagaSerializer(),
        // Short delays, to watch a saga recover in a demo. In production: a settle delay above the longest time an
        // external system may still apply a request, and a callLock above the clients' timeouts (10 s here).
        config = SagaConfig(callLock = 15.seconds, settleDelay = 20.seconds, maxAttempts = 5, maxBackoff = 1.minutes),
        // Every entry of a saga's history, as it commits: what a metrics counter would listen to.
        listeners = listOf(
            SagaListener { e ->
                log.info("{} {} {} {}", e.entry.sagaId, e.entry.stepName ?: "-", e.entry.event, e.entry.detail.orEmpty())
            },
        ),
    )

    log.info("Trips on http://localhost:$port/ , the console on http://localhost:$port/admin/console (operator / operator)")
    embeddedServer(CIO, port = port) { tripService(engine, transactions, trip, trips, faults) }.start(wait = true)
}

/** akta's four tables, from the schema.sql that akta-exposed ships (a Flyway migration, in a real service), and ours. */
private fun createSchema(database: Database) = transaction(database) {
    val installed = exec("SELECT to_regclass('saga') IS NOT NULL") { rs -> rs.next() && rs.getBoolean(1) } ?: false
    if (!installed) exec(object {}.javaClass.getResource("/dev/octogene/akta/schema.sql")!!.readText())
    exec(Trips.DDL)
}

// ---- The HTTP service -----------------------------------------------------------------------------------------

@Serializable
data class TripForm(val guest: String, val checkIn: String, val checkOut: String, val nightlyEur: Int = 120, val currency: String = "EUR")

@Serializable
data class PaymentForm(val paid: Boolean = true)

@Serializable
data class FaultForm(val fault: Fault)

/** A trip, with where its saga stands: what a client polls after a 202. */
@Serializable
data class TripView(
    val id: Long,
    val status: String,
    val saga: String?,
    val step: String?,
    val stepStatus: String?,
    val stuckReason: String?,
    val failureReason: String?,
    val lastError: String?,
    val next: String,
)

@OptIn(ExperimentalUuidApi::class)
fun Application.tripService(
    engine: SagaEngine,
    transactions: ExposedSagaTransactions,
    tripSaga: SagaDefinition<TripRequest>,
    trips: Trips,
    faults: Faults,
) {
    install(ContentNegotiation) { json() }
    install(Authentication) {
        // A demo login for the operators. Your own authentication in a real service: the console and the admin API
        // run inside whatever authenticate block they are given.
        basic("operators") {
            realm = "akta example"
            validate { if (it.name == "operator" && it.password == "operator") UserIdPrincipal(it.name) else null }
        }
    }
    recoveryJob(engine)

    suspend fun view(trip: Trip): TripView {
        val saga = trip.sagaId?.let { engine.find(it) }
        return TripView(
            trip.id, trip.status, saga?.state?.name, saga?.stepName(tripSaga), saga?.stepStatus?.name,
            saga?.stuckReason?.name, saga?.failureReason, saga?.lastError, nextStep(trip, saga),
        )
    }

    suspend fun tripOf(call: io.ktor.server.application.ApplicationCall): Trip? =
        call.parameters["id"]?.toLongOrNull()?.let { id -> transactions.inTransaction { trips.find(id) } }

    routing {
        get("/") { call.respondText(HELP) }

        // Book a trip: the trip and its saga are created in one transaction, then the saga runs here, for a few
        // seconds at most. 201: done; 422: refused; 202: it goes on in the background (here: waiting for the payment).
        post("/trips") {
            val form = call.receive<TripForm>()
            val nights = try {
                ChronoUnit.DAYS.between(LocalDate.parse(form.checkIn), LocalDate.parse(form.checkOut)).toInt()
            } catch (e: Exception) {
                return@post call.respond(HttpStatusCode.BadRequest, "checkIn and checkOut are dates, as 2027-01-10")
            }
            if (nights < 1) return@post call.respond(HttpStatusCode.BadRequest, "checkOut is after checkIn")
            val request = TripRequest(form.guest, form.checkIn, form.checkOut, nights, form.nightlyEur, form.currency.uppercase())

            val (tripId, sagaId) = transactions.inTransaction {
                val tripId = trips.insert(request)
                val sagaId = engine.create(tripSaga, Trips.key(tripId), request)
                trips.attach(tripId, sagaId)
                tripId to sagaId
            }
            // After the commit, never inside it: each call is made between two committed transactions.
            val saga = engine.run(sagaId, deadline = Clock.System.now() + 8.seconds)
            val code = when (saga.state) {
                SagaState.COMPLETED -> HttpStatusCode.Created
                SagaState.FAILED -> HttpStatusCode.UnprocessableEntity
                else -> HttpStatusCode.Accepted
            }
            call.respond(code, view(transactions.inTransaction { trips.find(tripId)!! }))
        }

        get("/trips/{id}") {
            val trip = tripOf(call) ?: return@get call.respond(HttpStatusCode.NotFound, "No such trip")
            call.respond(view(trip))
        }

        // The payment provider's webhook: a signal for the saga. Stored at once (a redelivery changes nothing), then
        // the saga runs on in the background; the recovery job would, too.
        post("/trips/{id}/payment") {
            val trip = tripOf(call) ?: return@post call.respond(HttpStatusCode.NotFound, "No such trip")
            val form = call.receive<PaymentForm>()
            val sagaId = trip.sagaId!!
            val result = engine.signal(sagaId, "payment", Payment(form.paid, "PAY-${trip.id}-${Random.nextInt(1000, 9999)}"))
            if (result is SignalResult.Delivered) {
                launch {
                    try {
                        engine.run(sagaId, Clock.System.now() + 10.seconds, skipLocked = true)
                    } catch (e: CancellationException) {
                        throw e
                    } catch (e: Exception) {
                        log.warn("Trip ${trip.id} is left to the recovery job", e)
                    }
                }
            }
            call.respond(HttpStatusCode.Accepted, mapOf("signal" to result::class.simpleName!!))
        }

        // The customer gives up: everything done so far is undone, a call in flight included once it ends.
        post("/trips/{id}/cancel") {
            val trip = tripOf(call) ?: return@post call.respond(HttpStatusCode.NotFound, "No such trip")
            try {
                engine.cancel(trip.sagaId!!, reason = "customer cancelled", actor = "customer:${trip.guest}")
            } catch (e: IllegalArgumentException) {
                return@post call.respond(HttpStatusCode.Conflict, e.message.orEmpty())
            }
            call.respond(view(transactions.inTransaction { trips.find(trip.id)!! }))
        }

        faultRoutes(faults)

        // The operators' console and the HTTP admin API, behind the operators' login.
        authenticate("operators") {
            route("/admin/console") { sagaConsole(engine, actor = { it.principal<UserIdPrincipal>()?.name }) }
            route("/admin/sagas") {
                sagaAdminRead(engine)
                sagaAdminActions(engine, actor = { it.principal<UserIdPrincipal>()?.name })
            }
        }
    }
}

private fun Route.faultRoutes(faults: Faults) {
    get("/faults") { call.respond(faults.all().mapValues { it.value.name }) }
    put("/faults/{step}") {
        val step = call.parameters["step"]!!
        if (step !in STEPS) return@put call.respond(HttpStatusCode.NotFound, "Steps with calls: $STEPS")
        val fault = call.receive<FaultForm>().fault
        faults.set(step, fault)
        call.respond(mapOf("step" to step, "next call" to fault.what))
    }
    delete("/faults/{step}") {
        faults.set(call.parameters["step"]!!, null)
        call.respond(HttpStatusCode.NoContent)
    }
}

private val STEPS = setOf("quote", "hotel", "loyalty")

private fun SagaRecord.stepName(definition: SagaDefinition<*>): String? =
    if (state.isFinished || state == SagaState.FINISHING) null else definition.steps.getOrNull(stepIndex)?.name

@OptIn(ExperimentalUuidApi::class)
private fun nextStep(trip: Trip, saga: SagaRecord?): String = when {
    saga == null -> "no saga"
    saga.state == SagaState.COMPLETED -> "booked"
    saga.state == SagaState.FAILED -> "cancelled: ${saga.failureReason}"
    saga.stuckReason != null -> "stuck (${saga.stuckReason}): an operator resolves it at /admin/console/saga/${saga.id}"
    saga.stepStatus.name == "WAITING" -> "waiting for the payment: POST /trips/${trip.id}/payment {\"paid\": true}"
    else -> "in progress (${saga.stepStatus}): the recovery job goes on with it"
}

/**
 * The recovery job: every few seconds, the sagas that are due (a retry, an outcome to check, a timeout, a call whose
 * pod died). From a random offset, so that pods do not all read the same batch. Finished sagas are purged daily.
 */
private fun Application.recoveryJob(engine: SagaEngine) {
    val job = launch {
        launch {
            delay(Random.nextLong(5_000))
            while (isActive) {
                try {
                    engine.resumeDue().failures.forEach { (id, e) -> log.error("Saga $id could not be resumed", e) }
                } catch (e: CancellationException) {
                    throw e
                } catch (e: Exception) {
                    log.error("resumeDue failed", e)
                }
                delay(5.seconds)
            }
        }
        launch {
            while (isActive) {
                try {
                    engine.purgeFinished(olderThan = 30.days)
                } catch (e: CancellationException) {
                    throw e
                } catch (e: Exception) {
                    log.error("purgeFinished failed", e)
                }
                delay(1.days)
            }
        }
    }
    monitor.subscribe(ApplicationStopping) { job.cancel() }
}

private val HELP = """
    akta example: trip booking. See examples/trip-booking/README.md.

      POST /trips                {"guest": "Ada", "checkIn": "2027-01-10", "checkOut": "2027-01-12", "currency": "USD"}
      GET  /trips/{id}
      POST /trips/{id}/payment   {"paid": true}
      POST /trips/{id}/cancel
      PUT  /faults/{step}        {"fault": "TIMEOUT_AFTER_APPLY"}   steps: quote, hotel, loyalty
      GET  /admin/console        operator / operator

""".trimIndent()
