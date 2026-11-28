package dev.octogene.akta.benchmarks

import com.zaxxer.hikari.HikariConfig
import com.zaxxer.hikari.HikariDataSource
import dev.octogene.akta.SagaDefinition
import dev.octogene.akta.SagaEngine
import dev.octogene.akta.SagaRecord
import dev.octogene.akta.exposed.ExposedSagaRepository
import dev.octogene.akta.exposed.ExposedSagaTransactions
import kotlinx.coroutines.runBlocking
import org.jetbrains.exposed.v1.core.DatabaseConfig
import org.jetbrains.exposed.v1.jdbc.Database
import org.jetbrains.exposed.v1.jdbc.transactions.transaction
import org.openjdk.jmh.annotations.Benchmark
import org.openjdk.jmh.annotations.BenchmarkMode
import org.openjdk.jmh.annotations.Fork
import org.openjdk.jmh.annotations.Level
import org.openjdk.jmh.annotations.Measurement
import org.openjdk.jmh.annotations.Mode
import org.openjdk.jmh.annotations.OutputTimeUnit
import org.openjdk.jmh.annotations.Param
import org.openjdk.jmh.annotations.Scope
import org.openjdk.jmh.annotations.Setup
import org.openjdk.jmh.annotations.State
import org.openjdk.jmh.annotations.TearDown
import org.openjdk.jmh.annotations.Warmup
import org.testcontainers.postgresql.PostgreSQLContainer
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicLong

/**
 * One saga created and run to its end against PostgreSQL 16 in Docker (Testcontainers), as an HTTP handler
 * would: what a request pays. SampleTime gives the percentiles of that latency; run with -Pjmh.threads=8
 * for concurrent requests, which share the engine and a pool of [POOL_SIZE] connections.
 *
 * [durable] true keeps PostgreSQL's real commit cost (fsync, synchronous_commit), which dominates on most
 * disks; false leaves the engine's statements and round trips. The tables are emptied before each iteration,
 * so that their growth does not drift the numbers.
 *
 * Limits, to read the numbers right: they compare two versions on the same machine, they do not say what
 * production can take.
 * - PostgreSQL runs in Docker on the same machine, and shares its CPUs with the benchmark.
 * - With fsync on, the commit cost is that of this machine's disk.
 * - A closed loop: each thread starts a saga when its previous one has ended, so a slow saga delays the next
 *   instead of piling requests up. The tail latency is lower than under requests that arrive on their own.
 */
@State(Scope.Benchmark)
@BenchmarkMode(Mode.SampleTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@Fork(3)
@Warmup(iterations = 3, time = 3)
@Measurement(iterations = 5, time = 2)
open class PostgresSagaBenchmark {
    @Param("3")
    var steps: Int = 0

    @Param("0")
    var dataBytes: Int = 0

    @Param("COMPLETED", "FAILED")
    var outcome: Outcome = Outcome.COMPLETED

    @Param("true", "false")
    var durable: Boolean = true

    private lateinit var container: PostgreSQLContainer
    private lateinit var dataSource: HikariDataSource
    private lateinit var database: Database
    private lateinit var definition: SagaDefinition<Payload>
    private lateinit var input: Payload
    private lateinit var transactions: ExposedSagaTransactions
    private lateinit var engine: SagaEngine
    private val sagas = AtomicLong()

    @Setup(Level.Trial)
    fun start() {
        container = PostgreSQLContainer("postgres:16-alpine").withCommand(
            "postgres",
            "-c", "max_connections=200",
            "-c", "fsync=${if (durable) "on" else "off"}",
            "-c", "synchronous_commit=${if (durable) "on" else "off"}",
        )
        container.start()
        dataSource = HikariDataSource(
            HikariConfig().apply {
                jdbcUrl = container.jdbcUrl
                driverClassName = "org.postgresql.Driver"   // the JMH jar may not keep the driver's META-INF/services entry
                username = container.username
                password = container.password
                maximumPoolSize = POOL_SIZE
            },
        )
        database = Database.connect(dataSource, databaseConfig = DatabaseConfig { defaultMaxAttempts = 1 })
        val schema = checkNotNull(ExposedSagaRepository::class.java.getResource("/dev/octogene/akta/schema.sql")).readText()
        transaction(database) { exec(schema) }

        definition = benchmarkSaga(steps, outcome)
        input = payload(dataBytes)
        transactions = ExposedSagaTransactions(database)
        engine = benchmarkEngine(transactions, ExposedSagaRepository(), definition, dataBytes)
        createAndRun().expect(outcome)
    }

    @Setup(Level.Iteration)
    fun emptyTables() {
        transaction(database) { exec("TRUNCATE saga_log, saga_signal, saga_step_result, saga") }
    }

    @TearDown(Level.Trial)
    fun stop() {
        if (::dataSource.isInitialized) dataSource.close()
        if (::container.isInitialized) container.stop()
    }

    @Benchmark
    fun createAndRun(): SagaRecord =
        runBlocking { engine.createAndRun(transactions, definition, "saga-${sagas.incrementAndGet()}", input) }

    private companion object {
        const val POOL_SIZE = 32
    }
}
