package dev.octogene.akta.console

import dev.octogene.akta.KotlinxJsonSagaSerializer
import dev.octogene.akta.SagaConfig
import dev.octogene.akta.SagaEngine
import dev.octogene.akta.SagaLogEntry
import dev.octogene.akta.SagaRepository
import dev.octogene.akta.SagaState
import dev.octogene.akta.StepNotSent
import dev.octogene.akta.StepRejected
import dev.octogene.akta.StuckReason
import dev.octogene.akta.memory.InMemorySagaRepository
import dev.octogene.akta.memory.InMemorySagaTransactions
import dev.octogene.akta.saga
import io.ktor.client.request.forms.FormDataContent
import io.ktor.client.request.get
import io.ktor.client.request.header
import io.ktor.client.request.post
import io.ktor.client.request.setBody
import io.ktor.client.statement.HttpResponse
import io.ktor.client.statement.bodyAsText
import io.ktor.http.HttpHeaders
import io.ktor.http.HttpStatusCode
import io.ktor.http.encodedPath
import io.ktor.http.parameters
import io.ktor.server.application.ApplicationCall
import io.ktor.server.routing.route
import io.ktor.server.routing.routing
import io.ktor.server.testing.ApplicationTestBuilder
import io.ktor.server.testing.testApplication
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Test
import java.sql.SQLTransientConnectionException
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue
import kotlin.time.Clock
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds
import kotlin.time.Instant
import kotlin.uuid.ExperimentalUuidApi
import kotlin.uuid.Uuid

@OptIn(ExperimentalUuidApi::class)
class SagaConsoleTest {

    private val repository = InMemorySagaRepository()
    private var down = true
    private var error = "stock unavailable"

    private val stock = saga("STOCK") {
        step<String>("hold") {
            execute { if (down) throw StepNotSent(error) else "STK-1" }
            compensate { }
            logAs { it }
        }
        step("confirm") { execute { } }
    }

    /** An approval whose timeout passes at once, and has no check: stuck, for a human to deliver the answer. */
    private val approval = saga("APPROVAL") {
        step<String>("request") { execute { "REQ-7" }; compensate { } }
        awaitSignal<String>("await-approval", signal = "approval", timeout = 1.milliseconds) {
            onSignal { if (it != "yes") throw StepRejected("not approved: $it") }
        }
    }

    private val engine = SagaEngine(
        InMemorySagaTransactions(repository), repository, listOf(stock, approval), KotlinxJsonSagaSerializer(), SagaConfig(maxAttempts = 1),
    )

    private fun stuck(key: String): Uuid = runBlocking {
        val id = InMemorySagaTransactions(repository).inTransaction { engine.create(stock, key) }
        engine.run(id, Clock.System.now() + 10.seconds)
        id
    }

    private fun console(actor: ((ApplicationCall) -> String?)? = { it.request.headers["X-Operator"] }, test: suspend ApplicationTestBuilder.() -> Unit) =
        testApplication {
            routing { route("/admin/console") { sagaConsole(engine, actor) } }
            test()
        }

    private suspend fun ApplicationTestBuilder.page(path: String, status: HttpStatusCode = HttpStatusCode.OK): String {
        val response = client.get("/admin/console$path")
        val text = response.bodyAsText()
        assertEquals(status, response.status, text)
        return text
    }

    private suspend fun ApplicationTestBuilder.act(
        path: String,
        form: Map<String, String> = emptyMap(),
        htmx: Boolean = true,
        operator: String? = "alice",
    ): HttpResponse = client.post("/admin/console$path") {
        if (htmx) header("HX-Request", "true")
        operator?.let { header("X-Operator", it) }
        setBody(FormDataContent(parameters { form.forEach { (k, v) -> append(k, v) } }))
    }

    @Test
    fun `the overview counts the stuck sagas by reason, and every page forbids inline code and framing`() = console {
        stuck("item-1")
        val response = client.get("/admin/console")
        val text = response.bodyAsText()
        assertTrue("TOO_MANY_ATTEMPTS" in text && "/admin/console/queue#TOO_MANY_ATTEMPTS" in text, text)
        assertTrue("Counted just now." in text, text)
        val csp = response.headers["Content-Security-Policy"].orEmpty()
        assertTrue("script-src 'self'" in csp && "frame-ancestors 'none'" in csp, csp)
        assertEquals("no-store", response.headers[HttpHeaders.CacheControl])
        // With a trailing slash too, and its links still point inside the console.
        val slash = page("/")
        assertTrue("""href="/admin/console/queue"""" in slash, slash)
    }

    /** Every link, form and asset of [html]: none starts with two slashes, which a browser takes for another host. */
    private fun assertSameSite(html: String) {
        val targets = Regex("""(?:href|src|action|hx-post)="([^"]*)"""").findAll(html).map { it.groupValues[1] }.toList()
        assertTrue(targets.isNotEmpty(), html)
        for (target in targets) assertTrue(target.startsWith("/") && !target.startsWith("//"), "$target in $html")
    }

    @Test
    fun `mounted at the application's root, links and redirects stay on the site`() = testApplication {
        routing { sagaConsole(engine) { "alice" } }
        val id = stuck("item-9")
        val noRedirect = createClient { followRedirects = false }

        for (path in listOf("/", "/queue", "/saga/$id", "/search?q=item-9")) {
            val response = client.get(path)
            assertEquals(HttpStatusCode.OK, response.status, path)
            assertSameSite(response.bodyAsText())
        }
        val queue = client.get("/queue").bodyAsText()
        assertTrue("""href="/saga/$id"""" in queue && """<a href="/" class="brand">""" in queue, queue)
        // An empty search goes back to the overview: "/", not an empty Location.
        assertEquals("/", noRedirect.get("/search?q=").headers[HttpHeaders.Location])
        assertEquals("/saga/$id", noRedirect.get("/search?q=$id").headers[HttpHeaders.Location])

        // Routing ignores repeated slashes, and serves these pages: their links must not keep them, "//queue" being
        // the host "queue".
        for (path in listOf("//queue", "///queue", "//saga/$id")) {
            val response = client.get { url { encodedPath = path } }
            assertEquals(HttpStatusCode.OK, response.status, path)
            assertSameSite(response.bodyAsText())
        }
        val repeated = noRedirect.get {
            url {
                encodedPath = "///search"
                parameters.append("q", "")
            }
        }
        assertEquals(HttpStatusCode.Found, repeated.status)
        assertEquals("/", repeated.headers[HttpHeaders.Location])
    }

    @Test
    fun `the console's path is its route's, without the empty segments of the request`() {
        assertEquals("", consoleBase("/", depth = 0))
        assertEquals("", consoleBase("///queue", depth = 1))
        assertEquals("", consoleBase("//saga/x/retry", depth = 3))
        assertEquals("/admin/console", consoleBase("/admin/console/", depth = 0))
        assertEquals("/admin/console", consoleBase("/admin//console//queue", depth = 1))
        assertEquals("/admin/console", consoleBase("/admin/console/saga/x", depth = 2))
    }

    @Test
    fun `under a path, an empty search goes back to the overview`() = console {
        val response = createClient { followRedirects = false }.get("/admin/console/search?q=")
        assertEquals("/admin/console/", response.headers[HttpHeaders.Location])
        assertTrue("""<a href="/admin/console/" class="brand">""" in page("/queue"))
        assertEquals(HttpStatusCode.OK, client.get("/admin/console/").status)
    }

    @Test
    fun `the queue groups stuck sagas by reason, and search finds them by key or id`() = console {
        val id = stuck("item-2")
        val queue = page("/queue")
        assertTrue("""id="TOO_MANY_ATTEMPTS"""" in queue && "/admin/console/saga/$id" in queue, queue)

        assertTrue("/admin/console/saga/$id" in page("/search?q=item-2"))
        val byId = createClient { followRedirects = false }.get("/admin/console/search?q=$id")
        assertEquals(HttpStatusCode.Found, byId.status)
        assertEquals("/admin/console/saga/$id", byId.headers[HttpHeaders.Location])
        assertTrue("None found" in page("/search?q=nothing-here"))
    }

    @Test
    fun `a saga's page shows its steps, what happened, and only the actions it takes`() = console {
        val id = stuck("item-3")
        val text = page("/saga/$id")
        assertTrue("hold" in text && "confirm" in text && "current, 1 attempt(s)" in text, text)
        assertTrue("kept failing" in text && "Fix the cause, then retry" in text, text)              // the guidance
        assertTrue("""hx-post="/admin/console/saga/$id/retry"""" in text, text)
        assertTrue("""hx-post="/admin/console/saga/$id/mark-done"""" in text, text)
        // htmx 4's names: hx-disabled-elt would be ignored, and an answer in error would replace the saga.
        assertTrue("""hx-disable="find button"""" in text && "hx-disabled-elt" !in text, text)
        assertTrue("&quot;noSwap&quot;:[204,304,&quot;4xx&quot;,&quot;5xx&quot;]" in text, text)
        // mark-done needs hold's String output: required, and asked for.
        assertTrue("Output, as JSON (String)" in text && """name="output" required="required"""" in text, text)
        // Refused ones are listed with why, not offered.
        assertFalse("""hx-post="/admin/console/saga/$id/retry-new-key"""" in text, text)
        assertTrue("sends no idempotency key" in text, text)
    }

    @Test
    fun `retry warns, and is outlined, when the step may have been applied, and is not offered when it was`() {
        // The ledger's entry posted, then its outcome not recorded: the first two writes of its output fail, the third
        // (the saga stopped) gets through. RECORD_FAILED, the output saved.
        val ledger = saga("LEDGER") {
            step<String>("post-entry") { execute { "LED-1" }; compensate { } }
            step("notify") { execute { } }
        }
        var failures = 0
        val outage = object : SagaRepository by repository {
            override fun saveResult(sagaId: Uuid, stepIndex: Int, stepName: String, output: String?, now: Instant) {
                if (failures++ < 2) throw SQLTransientConnectionException("no connection")
                repository.saveResult(sagaId, stepIndex, stepName, output, now)
            }
        }
        val engine = SagaEngine(InMemorySagaTransactions(repository), outage, listOf(ledger), KotlinxJsonSagaSerializer(), SagaConfig(maxAttempts = 1))
        val id = runBlocking {
            val id = InMemorySagaTransactions(repository).inTransaction { engine.create(ledger, "ledger-1") }
            engine.run(id, Clock.System.now() + 10.seconds)
            id
        }
        assertEquals(StuckReason.RECORD_FAILED, runBlocking { engine.find(id) }!!.stuckReason)
        fun retryForm(text: String) = text.substringAfter("""hx-post="/admin/console/saga/$id/retry"""").substringBefore("</form>")

        testApplication {
            routing { route("/admin/console") { sagaConsole(engine, actor = { "alice" }) } }
            val text = client.get("/admin/console/saga/$id").bodyAsText()
            val retry = retryForm(text)
            assertTrue("though it SUCCEEDED (its output is saved): it may be applied twice" in retry, retry)
            assertTrue("button danger" in retry, retry)
            assertTrue("though it SUCCEEDED" in retry.substringAfter("hx-confirm=").substringBefore("hx-disabled-elt"), retry)
        }
        // The call was made, its output too large to store: a retry would call it again, so it is not offered.
        val export = saga("EXPORT") { step<String>("export") { execute { "x".repeat(100) } } }
        val small = SagaEngine(
            InMemorySagaTransactions(repository), repository, listOf(export), KotlinxJsonSagaSerializer(), SagaConfig(maxDataBytes = 10),
        )
        val tooBig = runBlocking {
            val id = InMemorySagaTransactions(repository).inTransaction { small.create(export, "export-1") }
            small.run(id, Clock.System.now() + 10.seconds)
            id
        }
        assertEquals(StuckReason.OUTPUT_UNSTORABLE, runBlocking { small.find(tooBig) }!!.stuckReason)
        testApplication {
            routing { route("/admin/console") { sagaConsole(small, actor = { "alice" }) } }
            val text = client.get("/admin/console/saga/$tooBig").bodyAsText()
            assertFalse("""hx-post="/admin/console/saga/$tooBig/retry"""" in text, text)
            assertTrue("only its output could not be stored. A retry would call it again" in text, text)
        }
        // A step that kept failing was never applied: its retry is the ordinary one.
        console {
            val stuckId = stuck("item-plain-retry")
            val retry = page("/saga/$stuckId").substringAfter("""hx-post="/admin/console/saga/$stuckId/retry"""").substringBefore("</form>")
            assertTrue("button primary" in retry && "Runs 'hold' again, as it was" in retry, retry)
        }
    }

    @Test
    fun `a saga on a step its definition no longer has is shown, offering only what can still be done`() = console {
        val id = stuck("item-rollback")
        // As a version with more steps left it, before a rollback: on its third step, which this one does not have.
        repository.save(repository.find(id)!!.copy(stepIndex = 2), Clock.System.now())

        val text = page("/saga/$id")
        assertTrue("Its steps cannot be shown" in text && "its step 2" in text, text)
        assertTrue("Saga type STOCK has no step 2 (it has 2)" in text, text)             // why retry is refused
        for (refused in listOf("retry", "mark-done", "abort-applied")) {
            assertFalse("""hx-post="/admin/console/saga/$id/$refused"""" in text, refused)
        }
        // Giving up still works: the steps it has are undone by their compensations.
        assertTrue("""hx-post="/admin/console/saga/$id/abort"""" in text, text)
        val aborted = act("/saga/$id/abort").bodyAsText()
        assertTrue("Abort: done, by alice." in aborted, aborted)
        assertEquals(SagaState.FAILED, engine.find(id)!!.state)
    }

    @Test
    fun `on a signal step, mark done says onSignal decides, and that a refusal undoes the steps before`() = console {
        val id = runBlocking {
            val id = InMemorySagaTransactions(repository).inTransaction { engine.create(approval, "approval-1") }
            engine.run(id, Clock.System.now() + 10.seconds)
            delay(5)                                                                         // past its timeout
            engine.resumeDue()
            id
        }
        val text = page("/saga/$id")
        assertTrue("Delivers the value as the 'approval' signal" in text, text)
        assertTrue("if it refuses it, the saga gives up and undoes request" in text, text)
        assertTrue("Waits for the 'approval' signal again" in text, text)
        assertFalse("STK-1" in text, text)                                                  // no example to take for a value

        // A value onSignal refuses: the saga compensates, as the page said.
        act("/saga/$id/mark-done", mapOf("output" to "\"no\""))
        assertEquals(SagaState.FAILED, runBlocking { engine.find(id)!!.state })
    }

    @Test
    fun `the history shows whether a signal was accepted or refused, as its step does`() = console {
        fun approved(key: String, answer: String): Uuid = runBlocking {
            val id = InMemorySagaTransactions(repository).inTransaction { engine.create(approval, key) }
            engine.run(id, Clock.System.now() + 10.seconds)                                 // waiting for its signal
            engine.signal(id, "approval", answer)
            engine.run(id, Clock.System.now() + 10.seconds)                                 // onSignal decides
            id
        }
        val accepted = approved("approval-yes", "yes")
        val refused = approved("approval-no", "no")
        assertEquals(SagaState.COMPLETED, runBlocking { engine.find(accepted)!!.state })
        assertEquals(SagaState.FAILED, runBlocking { engine.find(refused)!!.state })

        fun timeline(text: String) = text.substringAfter("""<ol class="timeline">""").substringBefore("</ol>")
        val yes = timeline(page("/saga/$accepted"))
        assertTrue("Signal accepted" in yes && "Signal refused" !in yes, yes)
        val no = timeline(page("/saga/$refused"))
        assertTrue("Signal refused" in no && "Signal accepted" !in no, no)
        // Shown as a refusal, as a refused call is, not as one more signal received.
        val entry = no.substringBefore("Signal refused").substringAfterLast("<li ")
        assertTrue("""class="event refused"""" in entry, entry)
        assertTrue("Signal received" in no, no)                                             // its arrival, before
    }

    @Test
    fun `a finished saga shows no step status, and a cancelled one says so, in neutral`() = console {
        fun pills(id: Uuid): String = runBlocking { page("/saga/$id") }.substringAfter("""<span class="pills">""").substringBefore("</span></span>")
        fun approval(key: String, then: suspend (Uuid) -> Unit): Uuid = runBlocking {
            val id = InMemorySagaTransactions(repository).inTransaction { engine.create(approval, key) }
            engine.run(id, Clock.System.now() + 10.seconds)                                 // waiting for its signal
            then(id)
            id
        }
        down = false
        val completed = runBlocking {
            val id = InMemorySagaTransactions(repository).inTransaction { engine.create(stock, "item-done") }
            engine.run(id, Clock.System.now() + 10.seconds)
            id
        }
        val cancelled = approval("approval-cancelled") { engine.cancel(it, "customer left", "customer") }
        val refused = approval("approval-refused") {
            engine.signal(it, "approval", "no")
            engine.run(it, Clock.System.now() + 10.seconds)
        }
        down = true
        val stuck = stuck("item-stuck")

        // Finished: the state alone, no READY that would read as about to run again.
        assertTrue("Completed" in pills(completed) && "Ready" !in pills(completed), pills(completed))
        // Cancelled: FAILED as stored (its title), but said "Cancelled", not a red "Failed".
        val cancel = pills(cancelled)
        assertTrue("""class="pill neutral" title="FAILED">Cancelled""" in cancel && "Failed" !in cancel, cancel)
        assertTrue("Ready" !in cancel, cancel)
        // Failed by a refusal: still a red "Failed".
        assertTrue("""class="pill bad" title="FAILED">Failed""" in pills(refused), pills(refused))
        // Unfinished: the step's status stays, here stuck.
        assertTrue("""title="STUCK">Stuck""" in pills(stuck), pills(stuck))
    }

    @Test
    fun `the history is a timeline, the latest first, in words, with repeats as one`() = console {
        val id = stuck("item-timeline")
        runBlocking {
            InMemorySagaTransactions(repository).inTransaction {
                repeat(3) { repository.log(SagaLogEntry(id, Clock.System.now(), 0, "hold", "RESUME_FAILED", "database down")) }
            }
        }
        down = false
        act("/saga/$id/retry")
        val text = page("/saga/$id")
        val timeline = text.substringAfter("""<ol class="timeline">""").substringBefore("</ol>")
        // The latest first: the run after the retry, then the retry, the repeats, the first call, the creation.
        val order = listOf("Call · done", "Retried", "Could not run", "Call · not sent", "Created").map { timeline.indexOf(it) }
        assertTrue(order.all { it >= 0 } && order == order.sorted(), "$order in $timeline")
        assertTrue("×3, since" in timeline, timeline)                                       // three alike, as one
        assertTrue("""class="event manual"""" in timeline && "by alice" in timeline, timeline)
        assertTrue("""class="event failed"""" in timeline && """class="event ok"""" in timeline, timeline)
        assertTrue("<code>EXECUTE:NotSent</code>" in timeline, timeline)                    // the event as stored, too
    }

    @Test
    fun `a long history shows its latest entries, and says the earlier ones are not shown`() = console {
        val id = stuck("item-long")
        runBlocking {
            InMemorySagaTransactions(repository).inTransaction {
                repeat(HISTORY_SHOWN + 10) { repository.log(SagaLogEntry(id, Clock.System.now(), 0, "hold", "RESUME_FAILED", "try $it")) }
            }
        }
        val text = page("/saga/$id")
        assertTrue("The latest $HISTORY_SHOWN entries: earlier ones are not shown." in text, text.take(500))
        assertTrue("try ${HISTORY_SHOWN + 9}" in text)                                      // the latest is there
        assertFalse(">CREATED<" in text)                                                  // the first one is not
    }

    @Test
    fun `an action posted by htmx is taken, and answers the saga's block alone, with what happened`() = console {
        val id = stuck("item-4")
        down = false
        val response = act("/saga/$id/retry")
        val text = response.bodyAsText()
        assertEquals(HttpStatusCode.OK, response.status, text)
        assertTrue(text.startsWith("""<div id="saga">"""), text)                                    // swapped in place
        assertTrue("Retry: done, by alice." in text, text)
        assertEquals(SagaState.COMPLETED, runBlocking { engine.find(id)!!.state })
        assertEquals("alice", runBlocking { engine.history(id) }.single { it.event == "MANUAL_RETRY" }.actor)
    }

    @Test
    fun `an action the engine refuses says why, and changes nothing`() = console {
        val id = stuck("item-5")
        val text = act("/saga/$id/mark-done").bodyAsText()                                        // no output given
        assertTrue("Mark done refused" in text && "needs an output" in text, text)
        assertEquals(SagaState.RUNNING, runBlocking { engine.find(id)!!.state })
    }

    @Test
    fun `an action not sent by htmx, or without an operator, is refused`() = console {
        val id = stuck("item-6")
        down = false
        assertEquals(HttpStatusCode.Forbidden, act("/saga/$id/retry", htmx = false).status)        // a form from another site
        assertEquals(HttpStatusCode.Unauthorized, act("/saga/$id/retry", operator = null).status)
        assertEquals(SagaState.RUNNING, runBlocking { engine.find(id)!!.state })
    }

    @Test
    fun `read-only, the console offers no action and takes none`() = console(actor = null) {
        val id = stuck("item-7")
        val text = page("/saga/$id")
        assertFalse("hx-post" in text, text)
        assertFalse("What to do" in text, text)
        down = false
        assertTrue(act("/saga/$id/retry").status.value in setOf(404, 405))
        assertEquals(SagaState.RUNNING, runBlocking { engine.find(id)!!.state })
    }

    @Test
    fun `what a saga says is escaped, never markup`() = console {
        error = """<script>alert("x")</script>"""
        val id = stuck("item-<b>8</b>")
        val text = page("/saga/$id")
        assertFalse("<script>alert" in text, text)
        assertFalse("<b>8</b>" in text, text)
        assertTrue("&lt;script&gt;" in text, text)
    }

    @Test
    fun `htmx is served from the console, with the page's own stylesheet`() = console {
        val js = client.get("/admin/console/assets/$HTMX")
        assertEquals(HttpStatusCode.OK, js.status)
        assertTrue(js.headers[HttpHeaders.ContentType].orEmpty().contains("javascript"))
        assertTrue(js.bodyAsText().contains("htmx"))
        assertEquals(HttpStatusCode.OK, client.get("/admin/console/assets/console.css").status)
        assertEquals(HttpStatusCode.NotFound, client.get("/admin/console/assets/../../secret").status)
    }

    @Test
    fun `an unknown saga, or a malformed id, has a page that says so`() = console {
        assertTrue("No saga" in page("/saga/${Uuid.random()}", HttpStatusCode.NotFound))
        assertTrue("Not a saga id" in page("/saga/not-an-id", HttpStatusCode.BadRequest))
    }
}
