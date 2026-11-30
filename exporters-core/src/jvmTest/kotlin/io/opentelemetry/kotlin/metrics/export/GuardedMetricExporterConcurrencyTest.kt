package io.opentelemetry.kotlin.metrics.export

import io.opentelemetry.kotlin.error.NoopSdkErrorHandler
import io.opentelemetry.kotlin.export.OperationResultCode
import io.opentelemetry.kotlin.metrics.data.FakeMetricData
import io.opentelemetry.kotlin.metrics.data.MetricData
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.yield
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.time.Duration.Companion.seconds

/**
 * Hammers one guard from several threads while it shuts down. The exporter must be shut down
 * once, no export may begin once its shutdown has begun, none may still be running when it
 * begins, and an export that starts after shutdown has returned must fail. The exports here are
 * quick, so the drain bound never expires; once it does, the guard no longer promises this.
 */
@Suppress("InjectDispatcher")
internal class GuardedMetricExporterConcurrencyTest {

    private class CountingExporter : MetricExporter {
        val shutdowns = AtomicInteger()
        val running = AtomicInteger()
        val exportsAfterShutdownBegan = AtomicInteger()
        val exportsRunningWhenShutdownBegan = AtomicInteger()
        private val shutdownBegan = AtomicBoolean(false)

        override suspend fun export(telemetry: List<MetricData>): OperationResultCode {
            running.incrementAndGet()
            try {
                if (shutdownBegan.get()) {
                    exportsAfterShutdownBegan.incrementAndGet()
                }
                yield()
                return OperationResultCode.Success
            } finally {
                running.decrementAndGet()
            }
        }

        override suspend fun forceFlush(): OperationResultCode = OperationResultCode.Success

        override suspend fun shutdown(): OperationResultCode {
            shutdownBegan.set(true)
            shutdowns.incrementAndGet()
            exportsRunningWhenShutdownBegan.addAndGet(running.get())
            yield()
            return OperationResultCode.Success
        }
    }

    private val batch = listOf(FakeMetricData())

    @Test
    fun racingShutdownsShutTheExporterDownOnceAndLaterExportsFail() = runBlocking {
        withTimeout(120.seconds) {
            repeat(ITERATIONS) {
                val delegate = CountingExporter()
                val guarded = GuardedMetricExporter(delegate, NoopSdkErrorHandler)
                val shutdownReturned = AtomicBoolean(false)
                val lateSuccesses = AtomicInteger()
                val failedFlushes = AtomicInteger()
                coroutineScope {
                    repeat(8) {
                        launch(Dispatchers.Default) {
                            repeat(200) {
                                val startedAfterShutdown = shutdownReturned.get()
                                val result = guarded.export(batch)
                                if (startedAfterShutdown && result != OperationResultCode.Failure) {
                                    lateSuccesses.incrementAndGet()
                                }
                            }
                        }
                    }
                    repeat(3) {
                        launch(Dispatchers.Default) {
                            guarded.shutdown()
                            shutdownReturned.set(true)
                        }
                    }
                    launch(Dispatchers.Default) {
                        repeat(50) {
                            if (guarded.forceFlush() != OperationResultCode.Success) {
                                failedFlushes.incrementAndGet()
                            }
                        }
                    }
                }
                assertEquals(1, delegate.shutdowns.get())
                assertEquals(0, delegate.exportsAfterShutdownBegan.get())
                assertEquals(0, delegate.exportsRunningWhenShutdownBegan.get())
                assertEquals(0, lateSuccesses.get())
                assertEquals(0, failedFlushes.get())
                assertEquals(OperationResultCode.Failure, guarded.export(batch))
            }
        }
    }

    private companion object {
        const val ITERATIONS = 300
    }
}
