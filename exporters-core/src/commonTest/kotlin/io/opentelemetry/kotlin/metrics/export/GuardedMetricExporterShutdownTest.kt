package io.opentelemetry.kotlin.metrics.export

import io.opentelemetry.kotlin.error.FakeSdkErrorHandler
import io.opentelemetry.kotlin.export.OperationResultCode
import io.opentelemetry.kotlin.metrics.data.FakeMetricData
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.TimeoutCancellationException
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.test.advanceUntilIdle
import kotlinx.coroutines.test.runCurrent
import kotlinx.coroutines.test.runTest
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertTrue

/**
 * How [GuardedMetricExporter.shutdown] treats exports that are already running or that arrive
 * while it runs.
 */
@OptIn(ExperimentalCoroutinesApi::class)
internal class GuardedMetricExporterShutdownTest {

    private val handler = FakeSdkErrorHandler()
    private val events = mutableListOf<String>()
    private val batch = listOf(FakeMetricData(name = "a"))

    private fun exporter(
        export: suspend () -> OperationResultCode = { OperationResultCode.Success },
        shutdown: suspend () -> OperationResultCode = { OperationResultCode.Success },
    ): Pair<FakeMetricExporter, GuardedMetricExporter> {
        val delegate = FakeMetricExporter(
            events = events,
            exportReturnValue = { export() },
            shutdownReturnValue = shutdown,
        )
        return delegate to GuardedMetricExporter(delegate, handler)
    }

    private fun slowExport(ms: Long): suspend () -> OperationResultCode = {
        delay(ms)
        events.add("exporter:exportEnd")
        OperationResultCode.Success
    }

    @Test
    fun shutdownWaitsForAnExportThatIsAlreadyRunning() = runTest {
        val (_, guarded) = exporter(export = slowExport(500))
        val export = async { guarded.export(batch) }
        runCurrent()
        assertEquals(OperationResultCode.Success, guarded.shutdown())
        assertEquals(listOf("exporter:export", "exporter:exportEnd", "exporter:shutdown"), events)
        assertEquals(500, testScheduler.currentTime)
        assertEquals(OperationResultCode.Success, export.await())
    }

    @Test
    fun anExportThatFinishesJustBeforeTheDrainBoundIsWaitedFor() = runTest {
        val (_, guarded) = exporter(export = slowExport(1_999))
        val export = async { guarded.export(batch) }
        runCurrent()
        guarded.shutdown()
        assertEquals(listOf("exporter:export", "exporter:exportEnd", "exporter:shutdown"), events)
        assertEquals(1_999, testScheduler.currentTime)
        export.await()
    }

    @Test
    fun anExportThatOutlastsTheDrainBoundIsNotWaitedFor() = runTest {
        val (_, guarded) = exporter(export = slowExport(2_001))
        val export = async { guarded.export(batch) }
        runCurrent()
        guarded.shutdown()
        assertEquals(listOf("exporter:export", "exporter:shutdown"), events)
        assertEquals(2_000, testScheduler.currentTime)
        export.await()
        assertEquals(listOf("exporter:export", "exporter:shutdown", "exporter:exportEnd"), events)
    }

    @Test
    fun aHungExportDelaysShutdownByTheDrainBoundOnlyAndReturnsTheDelegatesResult() = runTest {
        val (delegate, guarded) = exporter(
            export = { awaitCancellation() },
            shutdown = { OperationResultCode.Failure },
        )
        val export = async { guarded.export(batch) }
        runCurrent()
        assertEquals(OperationResultCode.Failure, guarded.shutdown())
        assertEquals(2_000, testScheduler.currentTime)
        assertEquals(1, delegate.shutdownCalls)
        assertEquals(OperationResultCode.Timeout, export.await())
        assertEquals(30_000, testScheduler.currentTime)
        assertFalse(handler.hasErrors())
    }

    @Test
    fun aHungExportAndAHungShutdownStillEndWithinSevenSeconds() = runTest {
        val (_, guarded) = exporter(export = { awaitCancellation() }, shutdown = { awaitCancellation() })
        val export = async { guarded.export(batch) }
        runCurrent()
        assertEquals(OperationResultCode.Timeout, guarded.shutdown())
        assertEquals(7_000, testScheduler.currentTime)
        export.cancel()
    }

    @Test
    fun anExportArrivingWhileShutdownIsDrainingFailsWithoutCallingTheDelegate() = runTest {
        val (delegate, guarded) = exporter(export = slowExport(500))
        val first = async { guarded.export(batch) }
        runCurrent()
        val shutdown = async { guarded.shutdown() }
        delay(100)
        assertEquals(OperationResultCode.Failure, guarded.export(batch))
        assertEquals(1, delegate.exportCalls.size)
        shutdown.await()
        first.await()
    }

    @Test
    fun exportsArrivingAfterCloseDoNotExtendTheDrain() = runTest {
        val (_, guarded) = exporter(export = slowExport(500))
        val first = async { guarded.export(batch) }
        runCurrent()
        val shutdown = async { guarded.shutdown() }
        runCurrent()
        repeat(40) {
            delay(10)
            assertEquals(OperationResultCode.Failure, guarded.export(batch))
        }
        shutdown.await()
        assertEquals(500, testScheduler.currentTime)
        first.await()
    }

    @Test
    fun cancellingTheCallerDuringTheDrainReturnsAtOnceButStillShutsTheDelegateDown() = runTest {
        val (delegate, guarded) = exporter(export = slowExport(1_500))
        val export = async { guarded.export(batch) }
        runCurrent()
        val shutdown = launch { guarded.shutdown() }
        runCurrent()
        shutdown.cancel()
        shutdown.join()
        assertTrue(shutdown.isCancelled)
        assertEquals(0, testScheduler.currentTime)
        assertEquals(0, delegate.shutdownCalls)
        advanceUntilIdle()
        assertEquals(1, delegate.shutdownCalls)
        assertEquals(1_500, testScheduler.currentTime)
        assertEquals(OperationResultCode.Failure, guarded.export(batch))
        assertEquals(OperationResultCode.Success, guarded.shutdown())
        export.await()
    }

    @Test
    fun cancellingTheCallerDuringTheDelegatesShutdownLetsItFinish() = runTest {
        val (delegate, guarded) = exporter(
            shutdown = {
                delay(1_000)
                events.add("exporter:shutdownEnd")
                OperationResultCode.Success
            }
        )
        val shutdown = launch { guarded.shutdown() }
        runCurrent()
        assertEquals(1, delegate.shutdownCalls)
        shutdown.cancel()
        shutdown.join()
        assertEquals(0, testScheduler.currentTime)
        assertFalse(events.contains("exporter:shutdownEnd"))
        advanceUntilIdle()
        assertTrue(events.contains("exporter:shutdownEnd"))
        assertEquals(1_000, testScheduler.currentTime)
    }

    @Test
    fun aCallersOwnTimeoutPropagatesInsteadOfBecomingATimeoutResult() = runTest {
        val (delegate, guarded) = exporter(shutdown = { awaitCancellation() })
        assertFailsWith<TimeoutCancellationException> {
            withTimeout(1_000) { guarded.shutdown() }
        }
        assertEquals(1_000, testScheduler.currentTime)
        assertEquals(1, delegate.shutdownCalls)
        advanceUntilIdle()
        assertEquals(OperationResultCode.Failure, guarded.export(batch))
        assertFalse(handler.hasErrors())
    }

    @Test
    fun aConcurrentSecondShutdownWaitsForTheFirst() = runTest {
        val (delegate, guarded) = exporter(
            shutdown = {
                delay(100)
                OperationResultCode.Failure
            }
        )
        val first = async { guarded.shutdown() }
        runCurrent()
        val second = async {
            val result = guarded.shutdown()
            result to testScheduler.currentTime
        }
        assertEquals(OperationResultCode.Failure, first.await())
        assertEquals(OperationResultCode.Success to 100L, second.await())
        assertEquals(1, delegate.shutdownCalls)
    }

    @Test
    fun exportsThatFailedThrewTimedOutOrWereCancelledDoNotHoldShutdownUp() = runTest {
        var mode = 0
        val started = CompletableDeferred<Unit>()
        val (_, guarded) = exporter(
            export = {
                when (mode) {
                    0 -> {
                        OperationResultCode.Failure
                    }
                    1 -> {
                        error("boom")
                    }
                    2 -> {
                        awaitCancellation()
                    }
                    else -> {
                        started.complete(Unit)
                        awaitCancellation()
                    }
                }
            }
        )
        repeat(3) {
            guarded.export(batch)
            mode++
        }
        val cancelled = launch { guarded.export(batch) }
        started.await()
        cancelled.cancel()
        cancelled.join()
        val before = testScheduler.currentTime
        guarded.shutdown()
        assertEquals(before, testScheduler.currentTime)
    }

    @Test
    fun anExporterThatShutsItselfDownFromInsideExportStillTerminates() = runTest {
        lateinit var guarded: GuardedMetricExporter
        val delegate = FakeMetricExporter(exportReturnValue = { guarded.shutdown() })
        guarded = GuardedMetricExporter(delegate, handler)
        assertEquals(OperationResultCode.Success, guarded.export(batch))
        assertEquals(1, delegate.shutdownCalls)
        assertTrue(testScheduler.currentTime <= 7_000)
    }

    @Test
    fun aDelegateThatIgnoresCancellationDoesNotHoldTheCallersUpForever() = runTest {
        val (delegate, guarded) = exporter(
            shutdown = {
                withContext(NonCancellable) { delay(1_000_000) }
                OperationResultCode.Success
            }
        )
        val first = async { guarded.shutdown() }
        runCurrent()
        val second = async { guarded.shutdown() }
        assertEquals(OperationResultCode.Timeout, first.await())
        assertEquals(8_000, testScheduler.currentTime)
        assertEquals(OperationResultCode.Success, second.await())
        assertEquals(1, delegate.shutdownCalls)
        advanceUntilIdle()
    }

    @Test
    fun aDelegateShutdownThatWaitsOnTheGuardsShutdownEndsWithItsOwnBound() = runTest {
        lateinit var guarded: GuardedMetricExporter
        val delegate = FakeMetricExporter(shutdownReturnValue = { guarded.shutdown() })
        guarded = GuardedMetricExporter(delegate, handler)
        assertEquals(OperationResultCode.Timeout, guarded.shutdown())
        assertEquals(5_000, testScheduler.currentTime)
        assertEquals(1, delegate.shutdownCalls)
    }
}
