package io.opentelemetry.kotlin.metrics.export

import io.opentelemetry.kotlin.error.FakeSdkErrorHandler
import io.opentelemetry.kotlin.export.OperationResultCode
import io.opentelemetry.kotlin.metrics.data.FakeMetricData
import io.opentelemetry.kotlin.metrics.data.MetricData
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.test.TestScope
import kotlinx.coroutines.test.runTest
import kotlin.coroutines.cancellation.CancellationException
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertNotSame
import kotlin.test.assertTrue

@OptIn(ExperimentalCoroutinesApi::class)
internal class GuardedMetricExporterTest {

    private val handler = FakeSdkErrorHandler()
    private val batch: MutableList<MetricData> = mutableListOf(FakeMetricData(name = "a"), FakeMetricData(name = "b"))

    private fun guarded(delegate: MetricExporter) = GuardedMetricExporter(delegate, handler)

    private fun TestScope.assertTimedOut(result: OperationResultCode, expectedMs: Long) {
        assertEquals(OperationResultCode.Timeout, result)
        assertEquals(expectedMs, testScheduler.currentTime)
        assertFalse(handler.hasErrors())
    }

    private fun assertOneUserCodeError() {
        assertEquals(1, handler.userCodeErrors.size)
        assertTrue(handler.sdkCodeErrors.isEmpty())
    }

    @Test
    fun resultsAndCallsPassThrough() = runTest {
        val delegate = FakeMetricExporter()
        val exporter = guarded(delegate)
        assertEquals(OperationResultCode.Success, exporter.export(batch))
        assertEquals(OperationResultCode.Success, exporter.forceFlush())
        assertEquals(OperationResultCode.Success, exporter.shutdown())
        assertEquals(1, delegate.exportCalls.size)
        assertEquals(1, delegate.forceFlushCalls)
        assertEquals(1, delegate.shutdownCalls)
        assertFalse(handler.hasErrors())
    }

    @Test
    fun delegateFailuresAreReturnedWithoutReportingErrors() = runTest {
        val delegate = FakeMetricExporter(
            exportReturnValue = { OperationResultCode.Failure },
            forceFlushReturnValue = { OperationResultCode.Failure },
            shutdownReturnValue = { OperationResultCode.Failure },
        )
        val exporter = guarded(delegate)
        assertEquals(OperationResultCode.Failure, exporter.export(batch))
        assertEquals(OperationResultCode.Failure, exporter.forceFlush())
        assertEquals(OperationResultCode.Failure, exporter.shutdown())
        assertFalse(handler.hasErrors())
    }

    @Test
    fun delegateThrowingInExportIsReportedAsFailure() = runTest {
        val exporter = guarded(FakeMetricExporter(exportReturnValue = { throw IllegalStateException("boom") }))
        assertEquals(OperationResultCode.Failure, exporter.export(batch))
        assertOneUserCodeError()
    }

    @Test
    fun delegateThrowingInFlushIsReportedAsFailure() = runTest {
        val exporter = guarded(FakeMetricExporter(forceFlushReturnValue = { throw IllegalStateException("boom") }))
        assertEquals(OperationResultCode.Failure, exporter.forceFlush())
        assertOneUserCodeError()
    }

    @Test
    fun delegateThrowingInShutdownIsReportedAsFailure() = runTest {
        val exporter = guarded(FakeMetricExporter(shutdownReturnValue = { throw IllegalStateException("boom") }))
        assertEquals(OperationResultCode.Failure, exporter.shutdown())
        assertOneUserCodeError()
    }

    @Test
    fun delegateThrowingCancellationWhileCallerIsActiveIsReported() = runTest {
        val exporter = guarded(FakeMetricExporter(exportReturnValue = { throw CancellationException("boom") }))
        assertEquals(OperationResultCode.Failure, exporter.export(batch))
        assertOneUserCodeError()
    }

    @Test
    fun cancellingTheCallerPropagatesAndReportsNothing() = runTest {
        val started = CompletableDeferred<Unit>()
        val delegate = FakeMetricExporter(
            exportReturnValue = {
                started.complete(Unit)
                awaitCancellation()
            }
        )
        var returned = false
        val job = launch {
            guarded(delegate).export(batch)
            returned = true
        }
        started.await()
        job.cancel()
        job.join()
        assertTrue(job.isCancelled)
        assertFalse(returned)
        assertFalse(handler.hasErrors())
    }

    @Test
    fun hungExportTimesOutAfterThirtySeconds() = runTest {
        val exporter = guarded(FakeMetricExporter(exportReturnValue = { awaitCancellation() }))
        assertTimedOut(exporter.export(batch), 30_000)
    }

    @Test
    fun hungFlushTimesOutAfterFiveSeconds() = runTest {
        val exporter = guarded(FakeMetricExporter(forceFlushReturnValue = { awaitCancellation() }))
        assertTimedOut(exporter.forceFlush(), 5_000)
    }

    @Test
    fun hungShutdownTimesOutAfterFiveSeconds() = runTest {
        val exporter = guarded(FakeMetricExporter(shutdownReturnValue = { awaitCancellation() }))
        assertTimedOut(exporter.shutdown(), 5_000)
    }

    @Test
    fun exportAfterAShutdownThatTimedOutStillFailsWithoutCallingTheDelegate() = runTest {
        val delegate = FakeMetricExporter(shutdownReturnValue = { awaitCancellation() })
        val exporter = guarded(delegate)
        assertEquals(OperationResultCode.Timeout, exporter.shutdown())
        assertEquals(OperationResultCode.Failure, exporter.export(batch))
        assertTrue(delegate.exportCalls.isEmpty())
    }

    @Test
    fun errorsThatAreNotExceptionsAreContainedToo() = runTest {
        val exporter = guarded(FakeMetricExporter(exportReturnValue = { throw AssertionError("boom") }))
        assertEquals(OperationResultCode.Failure, exporter.export(batch))
        assertOneUserCodeError()
    }

    @Test
    fun reportedErrorCarriesTheThrownException() = runTest {
        val exporter = guarded(FakeMetricExporter(exportReturnValue = { throw IllegalStateException("boom") }))
        exporter.export(batch)
        val cause = handler.userCodeErrors.single().cause
        assertTrue(cause is IllegalStateException)
        assertEquals("boom", cause.message)
    }

    @Test
    fun failureAfterSuspendingIsContainedToo() = runTest {
        val late: suspend () -> Nothing = {
            delay(10)
            error("late")
        }
        val exporter = guarded(
            FakeMetricExporter(
                exportReturnValue = { late() },
                forceFlushReturnValue = { late() },
                shutdownReturnValue = { late() },
            )
        )
        assertEquals(OperationResultCode.Failure, exporter.export(batch))
        assertEquals(OperationResultCode.Failure, exporter.forceFlush())
        assertEquals(OperationResultCode.Failure, exporter.shutdown())
        assertEquals(3, handler.userCodeErrors.size)
        assertTrue(handler.sdkCodeErrors.isEmpty())
    }

    @Test
    fun exportArrivingWhileShutdownIsRunningFailsWithoutCallingTheDelegate() = runTest {
        val delegate = FakeMetricExporter(
            shutdownReturnValue = {
                delay(100)
                OperationResultCode.Success
            }
        )
        val exporter = guarded(delegate)
        val shutdown = async { exporter.shutdown() }
        delay(10)
        assertEquals(OperationResultCode.Failure, exporter.export(batch))
        assertTrue(delegate.exportCalls.isEmpty())
        assertEquals(OperationResultCode.Success, shutdown.await())
    }

    @Test
    fun slowButFinishingExportSucceeds() = runTest {
        val exporter = guarded(
            FakeMetricExporter(
                exportReturnValue = {
                    delay(20_000)
                    OperationResultCode.Success
                }
            )
        )
        assertEquals(OperationResultCode.Success, exporter.export(batch))
        assertEquals(20_000, testScheduler.currentTime)
    }

    @Test
    fun exportAfterShutdownFailsWithoutCallingTheDelegate() = runTest {
        val delegate = FakeMetricExporter()
        val exporter = guarded(delegate)
        exporter.shutdown()
        assertEquals(OperationResultCode.Failure, exporter.export(batch))
        assertTrue(delegate.exportCalls.isEmpty())
        assertFalse(handler.hasErrors())
    }

    @Test
    fun secondShutdownSucceedsWithoutShuttingTheDelegateDownAgain() = runTest {
        val delegate = FakeMetricExporter(shutdownReturnValue = { OperationResultCode.Failure })
        val exporter = guarded(delegate)
        assertEquals(OperationResultCode.Failure, exporter.shutdown())
        assertEquals(OperationResultCode.Success, exporter.shutdown())
        assertEquals(1, delegate.shutdownCalls)
    }

    @Test
    fun concurrentShutdownsShutTheDelegateDownOnce() = runTest {
        val delegate = FakeMetricExporter(
            shutdownReturnValue = {
                delay(100)
                OperationResultCode.Success
            }
        )
        val exporter = guarded(delegate)
        val results = listOf(async { exporter.shutdown() }, async { exporter.shutdown() }).awaitAll()
        assertEquals(listOf(OperationResultCode.Success, OperationResultCode.Success), results)
        assertEquals(1, delegate.shutdownCalls)
    }

    @Test
    fun flushAfterShutdownStillReachesTheDelegate() = runTest {
        val delegate = FakeMetricExporter()
        val exporter = guarded(delegate)
        exporter.shutdown()
        assertEquals(OperationResultCode.Success, exporter.forceFlush())
        assertEquals(1, delegate.forceFlushCalls)
    }

    @Test
    fun delegateReceivesASnapshotOfTheBatch() = runTest {
        val delegate = FakeMetricExporter()
        val expected = batch.toList()
        guarded(delegate).export(batch)
        val received = delegate.exportCalls.single()
        assertNotSame(batch, received)
        assertEquals(expected, received)
        batch.clear()
        assertEquals(expected, received)
    }

    @Test
    fun delegateMutatingItsBatchCannotChangeTheCallers() = runTest {
        for (size in 1..3) {
            val callerList: MutableList<MetricData> = MutableList(size) { FakeMetricData(name = "m$it") }
            val delegate = FakeMetricExporter(
                exportReturnValue = { list ->
                    (list as? MutableList<*>)?.clear()
                    OperationResultCode.Success
                }
            )
            guarded(delegate).export(callerList)
            assertEquals(size, callerList.size)
        }
    }
}
