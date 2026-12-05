package dev.octogene.akta.console

import dev.octogene.akta.ManualAction
import dev.octogene.akta.ManualActionCheck
import dev.octogene.akta.OutputNeed
import dev.octogene.akta.SagaDetail
import dev.octogene.akta.SagaLogEntry
import dev.octogene.akta.SagaRecord
import dev.octogene.akta.SagaState
import dev.octogene.akta.SagaStats
import dev.octogene.akta.SagaStepProgress
import dev.octogene.akta.StepProgress
import dev.octogene.akta.StepStatus
import kotlinx.html.ButtonType
import kotlinx.html.DIV
import kotlinx.html.FlowContent
import kotlinx.html.FormMethod
import kotlinx.html.HtmlBlockTag
import kotlinx.html.InputType
import kotlinx.html.MAIN
import kotlinx.html.a
import kotlinx.html.body
import kotlinx.html.button
import kotlinx.html.code
import kotlinx.html.dd
import kotlinx.html.details
import kotlinx.html.div
import kotlinx.html.dl
import kotlinx.html.dt
import kotlinx.html.form
import kotlinx.html.h1
import kotlinx.html.h2
import kotlinx.html.head
import kotlinx.html.header
import kotlinx.html.html
import kotlinx.html.id
import kotlinx.html.input
import kotlinx.html.label
import kotlinx.html.lang
import kotlinx.html.li
import kotlinx.html.link
import kotlinx.html.main
import kotlinx.html.meta
import kotlinx.html.nav
import kotlinx.html.ol
import kotlinx.html.p
import kotlinx.html.pre
import kotlinx.html.progress
import kotlinx.html.script
import kotlinx.html.section
import kotlinx.html.span
import kotlinx.html.stream.createHTML
import kotlinx.html.strong
import kotlinx.html.summary
import kotlinx.html.table
import kotlinx.html.tbody
import kotlinx.html.td
import kotlinx.html.textArea
import kotlinx.html.th
import kotlinx.html.thead
import kotlinx.html.title
import kotlinx.html.tr
import kotlinx.html.ul
import kotlinx.html.unsafe
import kotlin.time.Clock
import kotlin.time.Duration
import kotlin.time.Duration.Companion.seconds
import kotlin.time.Instant

/*
 * The console's HTML, built with kotlinx.html: every text it writes is escaped, attributes included. No saga input
 * or step output is ever shown, only what saga_log and the saga row show (logAs references, errors, reasons).
 * No inline style either: the Content-Security-Policy forbids it, so every look is a class of console.css.
 */

internal const val HTMX = "htmx-4.0.2.min.js"

/**
 * The docs' logo (Material Design Icons' transit-connection-variant, Apache 2.0): a constant, so written as is. An
 * inline SVG, not a file: the stylesheet colours it.
 */
private const val LOGO = "<svg xmlns=\"http://www.w3.org/2000/svg\" viewBox=\"0 0 24 24\"><path d=\"" +
    "M18 11h-3.18C14.4 9.84 13.3 9 12 9s-2.4.84-2.82 2H6c-.33 0-2-.1-2-2V8c0-1.83 1.54-2 2-2h10.18C16.6 7.16 17.7 8" +
    " 19 8a3 3 0 0 0 3-3 3 3 0 0 0-3-3c-1.3 0-2.4.84-2.82 2H6C4.39 4 2 5.06 2 8v1c0 2.94 2.39 4 4 4h3.18c.42 1.16 1" +
    ".52 2 2.82 2s2.4-.84 2.82-2H18c.33 0 2 .1 2 2v1c0 1.83-1.54 2-2 2H7.82C7.4 16.84 6.3 16 5 16a3 3 0 0 0-3 3 3 3" +
    " 0 0 0 3 3c1.3 0 2.4-.84 2.82-2H18c1.61 0 4-1.07 4-4v-1c0-2.93-2.39-4-4-4m1-7a1 1 0 0 1 1 1 1 1 0 0 1-1 1 1 1 " +
    "0 0 1-1-1 1 1 0 0 1 1-1M5 20a1 1 0 0 1-1-1 1 1 0 0 1 1-1 1 1 0 0 1 1 1 1 1 0 0 1-1 1" +
    "\"/></svg>"

/** The page of the header's navigation a page belongs to, marked as the current one. */
internal enum class Section { SAGAS, STUCK }

/** A message above the saga, after an action: what happened, or why the engine refused it. */
internal class Flash(val ok: Boolean, val text: String)

/** Everything the saga's page shows. [steps] is null for a type this engine does not know, or a step it no longer has. */
internal class SagaPanel(
    val saga: SagaRecord,
    val steps: List<SagaStepProgress>?,
    val actions: List<ManualActionCheck>,
    val history: List<SagaLogEntry>,
    /** The history has older entries, not shown. */
    val earlierHistory: Boolean,
) {
    constructor(detail: SagaDetail) : this(detail.saga, detail.steps, detail.actions, detail.history, detail.earlierHistory)
}

internal fun page(base: String, title: String, section: Section? = null, content: MAIN.() -> Unit): String = "<!doctype html>\n" + createHTML().html {
    lang = "en"
    head {
        meta(charset = "utf-8")
        meta(name = "viewport", content = "width=device-width, initial-scale=1")
        // No indicator stylesheet: the console has its own. htmx 4 evaluates code only for hx-on and js: attributes,
        // which the console does not use, and the Content-Security-Policy forbids anyway. An answer in error (a 403,
        // a 404) is not swapped in place of the saga, as in htmx 2: htmx 4 swaps every answer by default.
        meta(name = "htmx-config", content = """{"includeIndicatorCSS":false,"noSwap":[204,304,"4xx","5xx"]}""")
        title { +"$title · akta" }
        link(rel = "stylesheet", href = "$base/assets/$CSS_HREF")
        script(src = "$base/assets/$HTMX") { defer = true }
    }
    body {
        header(classes = "top") {
            div(classes = "top-inner") {
                a(href = "$base/", classes = "brand") {
                    span(classes = "logo") {
                        attributes["aria-hidden"] = "true"
                        unsafe { +LOGO }
                    }
                    +"akta"
                    span(classes = "product") { +"console" }
                }
                nav {
                    navLink("$base/", "Sagas", section == Section.SAGAS)
                    navLink("$base/queue", "Stuck", section == Section.STUCK)
                }
                form(action = "$base/search", method = FormMethod.get, classes = "search") {
                    attributes["role"] = "search"
                    input(type = InputType.search, name = "q") {
                        placeholder = "Business key, saga id or trace id"
                        required = true
                        attributes["aria-label"] = "Search"
                    }
                    button(type = ButtonType.submit, classes = "button") { +"Search" }
                }
            }
        }
        main { content() }
    }
}

private fun FlowContent.navLink(href: String, text: String, current: Boolean) {
    a(href = href) {
        if (current) attributes["aria-current"] = "page"
        +text
    }
}

/** A page's title, with a line under it. */
private fun FlowContent.pageHead(title: String, subtitle: String? = null) {
    div(classes = "page-head") {
        h1 { +title }
        subtitle?.let { p(classes = "quiet") { +it } }
    }
}

internal fun MAIN.overview(base: String, stats: SagaStats, age: Duration, now: Instant) {
    pageHead("Sagas", if (age < 1.seconds) "Counted just now." else "Counted ${shortly(age)} ago: counts are kept 15 s.")
    val stuck = stats.stuckByReason.values.sum()
    val unfinished = stats.unfinished.values.sum()
    div(classes = "tiles") {
        tile("Stuck", stuck.toString(), if (stuck == 0L) "none" else "waiting for an operator", if (stuck > 0L) "bad" else "ok", "$base/queue")
        tile("Unfinished", unfinished.toString(), "running, undoing or finishing")
        tile(
            "Behind by",
            stats.oldestDueAt?.let { shortly(now - it) } ?: "—",
            if (stats.oldestDueAt == null) "nothing due" else "the oldest saga due",
            if (stats.oldestDueAt != null && now - stats.oldestDueAt!! > 60.seconds) "warn" else null,
        )
        tile("Oldest unfinished", stats.oldestUnfinishedAt?.let { shortly(now - it) } ?: "—", stats.oldestUnfinishedAt?.let { moment(it) } ?: "none")
    }
    div(classes = "columns") {
        section(classes = "card") {
            h2 { +"Stuck, by reason" }
            if (stats.stuckByReason.isEmpty()) {
                empty("No saga is stuck.")
            } else {
                val most = stats.stuckByReason.values.max()
                ul(classes = "bars") {
                    for ((reason, count) in stats.stuckByReason.entries.sortedByDescending { it.value }) {
                        li {
                            a(href = "$base/queue#$reason") {
                                span(classes = "bar-label") {
                                    +humane(reason.name)
                                    code { +reason.name }
                                }
                                span(classes = "bar-count") { +count.toString() }
                                progress(classes = "bar") {
                                    attributes["max"] = most.toString()
                                    attributes["value"] = count.toString()
                                    attributes["aria-hidden"] = "true"
                                }
                            }
                        }
                    }
                }
            }
        }
        section(classes = "card") {
            h2 { +"Unfinished, by state" }
            if (stats.unfinished.isEmpty()) {
                empty("None.")
            } else {
                table(classes = "plain") {
                    thead { tr { th { +"State" }; th { +"Step" }; th(classes = "number") { +"Sagas" } } }
                    tbody {
                        for ((status, count) in stats.unfinished.entries.sortedWith(compareBy({ it.key.first }, { it.key.second }))) {
                            tr {
                                td { pill(status.first) }
                                td { pill(status.second) }
                                td(classes = "number") { +count.toString() }
                            }
                        }
                    }
                }
            }
        }
    }
}

private fun FlowContent.tile(label: String, value: String, note: String, tone: String? = null, href: String? = null) {
    div(classes = listOfNotNull("tile", tone).joinToString(" ")) {
        span(classes = "tile-label") { +label }
        if (href != null) a(href = href, classes = "tile-value") { +value } else span(classes = "tile-value") { +value }
        span(classes = "tile-note") { +note }
    }
}

private fun FlowContent.empty(text: String) {
    p(classes = "empty") { +text }
}

internal fun MAIN.queue(base: String, sagas: List<SagaRecord>, next: String?, now: Instant) {
    if (sagas.isEmpty()) {
        pageHead("Stuck sagas")
        div(classes = "card") { empty("No saga is stuck.") }
        return
    }
    pageHead("Stuck sagas", "Stuck longest first, grouped by reason: sagas stuck for the same cause are often handled together.")
    for ((reason, group) in sagas.groupBy { it.stuckReason }) {
        section(classes = "card flush") {
            h2(classes = "group") {
                id = reason?.name ?: "UNKNOWN"
                +humane(reason?.name ?: "Unknown")
                reason?.let { code { +it.name } }
                span(classes = "count") { +group.size.toString() }
            }
            sagaTable(base, group, now, stuck = true)
        }
    }
    if (next != null) p(classes = "pager") { a(href = "$base/queue?after=$next", classes = "button secondary") { +"Next page →" } }
}

internal fun MAIN.searchResults(base: String, query: String, sagas: List<SagaRecord>, now: Instant) {
    div(classes = "page-head") {
        h1 { +"Search" }
        p(classes = "quiet") {
            +"Sagas for "
            code { +query }
            +": by business key, newest first, then those a trace touched."
        }
    }
    if (sagas.isEmpty()) {
        div(classes = "card") { empty("None found.") }
    } else {
        section(classes = "card flush") { sagaTable(base, sagas, now, stuck = false) }
    }
}

private fun FlowContent.sagaTable(base: String, sagas: List<SagaRecord>, now: Instant, stuck: Boolean) {
    div(classes = "scroll") {
        table(classes = "sagas") {
            thead {
                tr {
                    th { +"Saga" }
                    th { +"State" }
                    th { +(if (stuck) "Stuck for" else "Created") }
                    th { +"Last error" }
                }
            }
            tbody {
                for (saga in sagas) {
                    tr {
                        td(classes = "saga") {
                            a(href = "$base/saga/${saga.id}") {
                                span(classes = "type") { +saga.type }
                                code(classes = "key") { +saga.key }
                            }
                        }
                        td(classes = "state") { sagaPills(saga) }
                        td(classes = "when") {
                            val instant = if (stuck) saga.stuckAt ?: saga.createdAt else saga.createdAt
                            span {
                                attributes["title"] = moment(instant)
                                +(if (stuck) shortly(now - instant) else ago(instant, now))
                            }
                        }
                        td(classes = "error") { +(saga.lastError?.let { if (it.length > 140) it.take(140) + "…" else it } ?: "") }
                    }
                }
            }
        }
    }
}

/**
 * The saga's state, its step's status, and why it is stuck, as coloured pills. A saga cancelled is FAILED as the engine
 * stores it (its steps undone), but it says "Cancelled", in neutral: nothing went wrong. A finished saga shows no step
 * status: none is in progress, and its stored READY would read as about to run again.
 */
private fun FlowContent.sagaPills(saga: SagaRecord) {
    span(classes = "pills") {
        if (saga.state == SagaState.FAILED && saga.cancelRequestedAt != null) {
            pill("Cancelled", "neutral", saga.state.name)
        } else {
            pill(saga.state)
        }
        if (!saga.state.isFinished) pill(saga.stepStatus)
        saga.stuckReason?.let { pill(humane(it.name), "bad", it.name) }
    }
}

private fun HtmlBlockTag.pill(state: SagaState) = pill(humane(state.name), tone(state), state.name)

private fun HtmlBlockTag.pill(status: StepStatus) = pill(humane(status.name), tone(status), status.name)

private fun HtmlBlockTag.pill(text: String, tone: String, name: String) {
    span(classes = "pill $tone") {
        attributes["title"] = name
        +text
    }
}

private fun tone(state: SagaState) = when (state) {
    SagaState.RUNNING, SagaState.FINISHING -> "info"
    SagaState.COMPENSATING -> "warn"
    SagaState.COMPLETED -> "ok"
    SagaState.FAILED -> "bad"
}

private fun tone(status: StepStatus) = when (status) {
    StepStatus.STUCK -> "bad"
    StepStatus.WAITING -> "manual"
    StepStatus.CHECKING, StepStatus.REPLAYING -> "warn"
    StepStatus.IN_PROGRESS -> "info"
    StepStatus.READY -> "neutral"
}

/** An enum's name in words: `TOO_MANY_ATTEMPTS` is "Too many attempts". */
private fun humane(name: String) = name.lowercase().replace('_', ' ').replaceFirstChar { it.uppercase() }

/** The saga's page, as one block htmx swaps after an action. [canAct]: the operator may change sagas. */
internal fun FlowContent.sagaPanel(base: String, panel: SagaPanel, canAct: Boolean, flash: Flash?, now: Instant) {
    div { sagaBlock(base, panel, canAct, flash, now) }
}

/** The same block alone, as the answer to an action: htmx puts it in place of the one on the page. */
internal fun sagaFragment(base: String, panel: SagaPanel, canAct: Boolean, flash: Flash?, now: Instant): String =
    createHTML().div { sagaBlock(base, panel, canAct, flash, now) }

private fun DIV.sagaBlock(base: String, panel: SagaPanel, canAct: Boolean, flash: Flash?, now: Instant) {
    val saga = panel.saga
    run {
        id = "saga"
        if (flash != null) {
            p(classes = if (flash.ok) "flash ok" else "flash refused") {
                attributes["role"] = "status"
                +flash.text
            }
        }
        div(classes = "saga-head") {
            p(classes = "eyebrow") { +saga.type }
            h1 { code { +saga.key } }
            sagaPills(saga)
            dl(classes = "meta") {
                dt { +"Saga" }
                dd { code { +saga.id.toString() } }
                dt { +"Created" }
                dd { +at(saga.createdAt, now) }
            }
        }
        steps(panel.steps, saga)
        happened(saga, panel.steps, now)
        if (canAct) actions(base, panel, now)
        history(panel.history, panel.steps, panel.earlierHistory, now)
    }
}

private fun FlowContent.steps(steps: List<SagaStepProgress>?, saga: SagaRecord) {
    section(classes = "card") {
        h2 { +"Steps" }
        if (steps == null) {
            p(classes = "empty") {
                +"Its steps cannot be shown: this engine does not know the type ${saga.type}, or its step ${saga.stepIndex}. "
                +"The saga was written by another version of the application: deploy one that has it."
            }
            return@section
        }
        ol(classes = "stepper") {
            for ((index, step) in steps.withIndex()) {
                li(classes = "stage ${step.progress.name.lowercase()}") {
                    span(classes = "mark") {
                        attributes["aria-hidden"] = "true"
                        +(if (step.progress == StepProgress.PENDING) "${index + 1}" else mark(step.progress))
                    }
                    span(classes = "stage-text") {
                        span(classes = "name") { +step.name }
                        span(classes = "progress") {
                            val current = step.progress == StepProgress.CURRENT
                            +(if (current) "current, ${saga.attempts} attempt(s)" else step.progress.name.lowercase().replace('_', ' '))
                        }
                        step.ref?.let { span(classes = "ref") { +"ref=$it" } }
                    }
                }
            }
        }
    }
}

private fun mark(progress: StepProgress) = when (progress) {
    StepProgress.DONE -> "✓"
    StepProgress.CURRENT -> "●"
    StepProgress.PENDING -> "○"
    StepProgress.UNDONE -> "↶"
    StepProgress.NOT_APPLIED -> "–"
}

private fun FlowContent.happened(saga: SagaRecord, steps: List<SagaStepProgress>?, now: Instant) {
    section(classes = "card") {
        h2 { +"What happened" }
        val current = steps?.firstOrNull { it.progress == StepProgress.CURRENT }?.name ?: "step ${saga.stepIndex}"
        saga.stuckReason?.let { reason ->
            val (what, check) = guidance(reason, current)
            div(classes = "callout") {
                p(classes = "what") { +what }
                p(classes = "check") {
                    strong { +"Before acting: " }
                    +check
                }
            }
        }
        dl(classes = "facts") {
            saga.lastError?.let {
                dt { +"Last error" }
                dd { pre(classes = "error-box") { +it } }
            }
            saga.failureReason?.let {
                dt { +"Failed because" }
                dd { +it }
            }
            saga.cancelReason?.let {
                dt { +"Cancelled" }
                dd { +"$it (${saga.cancelRequestedAt?.let { at -> at(at, now) } ?: ""})" }
            }
            saga.lockedUntil?.let {
                dt { +"Call in flight" }
                dd { +"${saga.callAction ?: "a call"}, its lock until ${at(it, now)}" }
            }
            if (!saga.state.isFinished && saga.stuckReason == null && saga.lockedUntil == null) {
                dt { +"Next attempt" }
                dd { +at(saga.nextAttemptAt, now) }
            }
            if (saga.state.isFinished && saga.lastError == null && saga.failureReason == null && saga.cancelReason == null) {
                dt { +"Finished" }
                dd { +humane(saga.state.name) }
            }
        }
    }
}

private fun FlowContent.actions(base: String, panel: SagaPanel, now: Instant) {
    val saga = panel.saga
    val allowed = panel.actions.filter { it.allowed }
    val output = panel.steps?.firstOrNull { it.progress == StepProgress.CURRENT }?.output
    section(classes = "card") {
        h2 { +"What to do" }
        if (allowed.isEmpty()) empty("No action can be taken now.")
        div(classes = "actions") {
            for (check in allowed) {
                val action = check.action
                val consequence = consequence(action, saga, panel.steps)
                form(classes = "action") {
                    attributes["hx-post"] = "$base/saga/${saga.id}/${action.slug}"
                    attributes["hx-target"] = "#saga"
                    attributes["hx-swap"] = "outerHTML"
                    attributes["hx-confirm"] = "${action.label}: $consequence"
                    attributes["hx-disable"] = "find button"
                    val risky = action.undoes || mayApplyTwice(action, saga, panel.steps)
                    button(type = ButtonType.submit, classes = "button ${if (risky) "danger" else "primary"}") { +action.label }
                    p(classes = "consequence") { +consequence }
                    when (action) {
                        ManualAction.MARK_DONE -> outputField(output?.markDone, output?.type, output?.saved == true)
                        ManualAction.ABORT_CURRENT_STEP_APPLIED -> outputField(output?.abort, output?.type, output?.saved == true)
                        ManualAction.CANCEL -> label(classes = "field") {
                            span { +"Reason" }
                            input(type = InputType.text, name = "reason") { required = true }
                        }
                        else -> Unit
                    }
                }
            }
        }
        val refused = panel.actions.filter { !it.allowed }
        if (refused.isNotEmpty()) {
            details(classes = "refused") {
                summary { +"Not available now (${refused.size})" }
                ul {
                    for (check in refused) {
                        li {
                            span(classes = "name") { +check.action.label }
                            +": ${check.refusal}"
                        }
                    }
                }
            }
        }
    }
}

/** The actions that give up on the saga, shown as such. */
private val ManualAction.undoes: Boolean
    get() = this == ManualAction.ABORT || this == ManualAction.ABORT_CURRENT_STEP_APPLIED || this == ManualAction.CANCEL

/** The output an action needs, as the engine said: none, optional, or required. */
private fun FlowContent.outputField(need: OutputNeed?, type: String?, saved: Boolean) {
    if (need == null || need == OutputNeed.NONE) return
    label(classes = "field") {
        span { +"Output, as JSON${type?.let { " ($it)" } ?: ""}" }
        textArea(rows = "3") {
            name = "output"
            if (need == OutputNeed.REQUIRED) required = true
            // The shape, never a value: an example would be taken for one, and sent as is.
            placeholder = if (type?.removeSuffix("?") == "String") "\"…\"" else "{ … }"
        }
    }
    if (need == OutputNeed.OPTIONAL) {
        p(classes = "hint") {
            +if (saved) "Leave it empty to keep the output already saved." else "Leave it empty for none."
        }
    }
}

/**
 * The history as a timeline, the latest first: what happened last is what an operator reads first. Entries that
 * repeat (the same event, step, detail and author in a row: a saga retried again and again) are one, with how many.
 */
private fun FlowContent.history(entries: List<SagaLogEntry>, steps: List<SagaStepProgress>?, earlier: Boolean, now: Instant) {
    section(classes = "card") {
        h2 { +"History" }
        ol(classes = "timeline") {
            for (run in repeats(entries.asReversed())) {
                val entry = run.first()
                // A signal consumed: accepted or refused, as its step shows, rather than one more signal received.
                val verdict = signalVerdict(entry, steps)
                li(classes = "event ${(verdict?.kind ?: kindOf(entry.event)).name.lowercase()}") {
                    div(classes = "when") {
                        +ago(entry.at, now)
                        span(classes = "at") { +moment(entry.at) }
                    }
                    div(classes = "what") {
                        p(classes = "title") {
                            span(classes = "label") { +(verdict?.label ?: labelOf(entry.event)) }
                            entry.stepName?.let { span(classes = "step") { +it } }
                            if (run.size > 1) span(classes = "repeat") { +"×${run.size}, since ${ago(run.last().at, now)}" }
                            entry.actor?.let { span(classes = "by") { +"by $it" } }
                        }
                        entry.detail?.let { p(classes = "detail") { +it } }
                        p(classes = "raw") {
                            code { +entry.event }
                            entry.traceId?.let { code { +"trace $it" } }
                        }
                    }
                }
            }
        }
        if (earlier) p(classes = "quiet") { +"The latest ${entries.size} entries: earlier ones are not shown." }
    }
}

/** [entries] in runs of the same event, step, detail and author, in the order given. */
private fun repeats(entries: List<SagaLogEntry>): List<List<SagaLogEntry>> {
    val runs = mutableListOf<MutableList<SagaLogEntry>>()
    for (entry in entries) {
        val last = runs.lastOrNull()?.first()
        val same = last != null && last.event == entry.event && last.stepName == entry.stepName &&
            last.detail == entry.detail && last.actor == entry.actor
        if (same) runs.last() += entry else runs += mutableListOf(entry)
    }
    return runs
}

/** An instant to the second, in UTC. */
private fun moment(instant: Instant): String = instant.toString().substringBefore('.').removeSuffix("Z").replace('T', ' ') + " UTC"

/** How long ago [instant] was: "just now", "4 min ago". */
private fun ago(instant: Instant, now: Instant): String {
    val ago = now - instant
    return when {
        ago.absoluteValue < 1.seconds -> "just now"
        ago.isNegative() -> "in ${shortly(-ago)}"
        else -> "${shortly(ago)} ago"
    }
}

internal fun MAIN.problem(title: String, text: String) {
    div(classes = "card problem") {
        h1 { +title }
        p { +text }
    }
}

/** An instant to the second, in UTC, with how long ago it was. */
internal fun at(instant: Instant, now: Instant): String = "${moment(instant)} (${ago(instant, now)})"

private fun shortly(d: Duration): String = when {
    d < 1.seconds -> "now"
    d.inWholeMinutes < 1 -> "${d.inWholeSeconds} s"
    d.inWholeHours < 1 -> "${d.inWholeMinutes} min"
    d.inWholeDays < 1 -> "${d.inWholeHours} h"
    else -> "${d.inWholeDays} d"
}

internal fun now(): Instant = Clock.System.now()
