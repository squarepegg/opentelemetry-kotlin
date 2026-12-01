package io.opentelemetry.kotlin.metrics.export

import io.opentelemetry.kotlin.error.FakeSdkErrorHandler
import io.opentelemetry.kotlin.export.OperationResultCode
import io.opentelemetry.kotlin.metrics.data.FakeMetricData
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.InternalCoroutinesApi
import kotlinx.coroutines.TimeoutCancellationException
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.delay
import kotlinx.coroutines.test.runTest
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.withTimeoutOrNull
import kotlin.coroutines.cancellation.CancellationException
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNull
import kotlin.test.assertTrue

/**
 * Faults injected into the delegate and around the guard: the caller's own timeout or cancellation
 * landing on an operation, odd exception types thrown by the delegate, and whether anything is
 * left running once [GuardedMetricExporter.shutdown] has returned.
 */
@OptIn(ExperimentalCoroutinesApi::class, InternalCoroutinesApi::class)
internal class GuardedMetricExporterFaultTest {

    private val handler = FakeSdkErrorHandler()
    private val batch = listOf(FakeMetricData(name = "a"))

    private class CustomCancellation : CancellationException("custom")

    /** A [TimeoutCancellationException] that did not come from the guard's own timeout. */
    private suspend fun leakedTimeout(): TimeoutCancellationException =
        assertFailsWith<TimeoutCancellationException> { withTimeout(1) { awaitCancellation() } }

    @Test
    fun aCallersTimeoutAroundExportEndsTheCallAtItsDeadlineAndFreesTheDrain() = runTest {
        val delegate = FakeMetricExporter(exportReturnValue = { awaitCancellation() })
        val guarded = GuardedMetricExporter(delegate, handler)
        assertFailsWith<TimeoutCancellationException> { withTimeout(10_000) { guarded.export(batch) } }
        assertEquals(10_000, testScheduler.currentTime)
        // The cancelled export must not count as in flight, or shutdown would wait out the drain.
        assertEquals(OperationResultCode.Success, guarded.shutdown())
        assertEquals(10_000, testScheduler.currentTime)
        assertFalse(handler.hasErrors())
    }

    @Test
    fun aCallersTimeoutAroundFlushEndsTheCallAtItsDeadline() = runTest {
        val delegate = FakeMetricExporter(forceFlushReturnValue = { awaitCancellation() })
        val guarded = GuardedMetricExporter(delegate, handler)
        assertFailsWith<TimeoutCancellationException> { withTimeout(2_000) { guarded.forceFlush() } }
        assertEquals(2_000, testScheduler.currentTime)
        assertFalse(handler.hasErrors())
    }

    @Test
    fun aCallersTimeoutOrNullAroundExportGivesNull() = runTest {
        val delegate = FakeMetricExporter(exportReturnValue = { awaitCancellation() })
        val guarded = GuardedMetricExporter(delegate, handler)
        assertNull(withTimeoutOrNull(10_000) { guarded.export(batch) })
        assertEquals(10_000, testScheduler.currentTime)
    }

    @Test
    fun aCallersTimeoutBeyondTheGuardsBoundNeverFires() = runTest {
        val delegate = FakeMetricExporter(exportReturnValue = { awaitCancellation() })
        val guarded = GuardedMetricExporter(delegate, handler)
        assertEquals(OperationResultCode.Timeout, withTimeout(60_000) { guarded.export(batch) })
        assertEquals(30_000, testScheduler.currentTime)
    }

    @Test
    fun aTimeoutExceptionLeakedByTheDelegateIsATimeoutResultNotACrash() = runTest {
        val leaked = leakedTimeout()
        val guarded = GuardedMetricExporter(FakeMetricExporter(exportReturnValue = { throw leaked }), handler)
        assertEquals(OperationResultCode.Timeout, guarded.export(batch))
        assertFalse(handler.hasErrors())
        // The caller is not cancelled by it.
        delay(1)
        assertEquals(OperationResultCode.Success, GuardedMetricExporter(FakeMetricExporter(), handler).export(batch))
    }

    @Test
    fun aCancellationSubclassThrownByTheDelegateWhileTheCallerIsActiveIsFailure() = runTest {
        val guarded = GuardedMetricExporter(
            FakeMetricExporter(
                exportReturnValue = { throw CustomCancellation() },
                forceFlushReturnValue = { throw CustomCancellation() },
                shutdownReturnValue = { throw CustomCancellation() },
            ),
            handler,
        )
        assertEquals(OperationResultCode.Failure, guarded.export(batch))
        assertEquals(OperationResultCode.Failure, guarded.forceFlush())
        assertEquals(OperationResultCode.Failure, guarded.shutdown())
        assertEquals(3, handler.userCodeErrors.size)
        assertTrue(handler.sdkCodeErrors.isEmpty())
    }

    @Test
    fun aDelegateThatThrowsFromItsShutdownAfterAnExportThrewStillGetsShutDownOnce() = runTest {
        val delegate = FakeMetricExporter(
            exportReturnValue = { throw IllegalStateException("export") },
            shutdownReturnValue = { throw IllegalStateException("shutdown") },
        )
        val guarded = GuardedMetricExporter(delegate, handler)
        assertEquals(OperationResultCode.Failure, guarded.export(batch))
        assertEquals(OperationResultCode.Failure, guarded.shutdown())
        assertEquals(OperationResultCode.Success, guarded.shutdown())
        assertEquals(1, delegate.shutdownCalls)
        assertEquals(2, handler.userCodeErrors.size)
    }
}
