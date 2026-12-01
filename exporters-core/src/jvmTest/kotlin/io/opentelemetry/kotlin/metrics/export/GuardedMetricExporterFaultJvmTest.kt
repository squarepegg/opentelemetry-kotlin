package io.opentelemetry.kotlin.metrics.export

import io.opentelemetry.kotlin.error.FakeSdkErrorHandler
import io.opentelemetry.kotlin.export.OperationResultCode
import io.opentelemetry.kotlin.metrics.data.FakeMetricData
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Delay
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.InternalCoroutinesApi
import kotlinx.coroutines.asCoroutineDispatcher
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.test.TestScope
import kotlinx.coroutines.test.advanceUntilIdle
import kotlinx.coroutines.test.runTest
import kotlinx.coroutines.withContext
import java.util.concurrent.Executors
import kotlin.coroutines.AbstractCoroutineContextElement
import kotlin.coroutines.Continuation
import kotlin.coroutines.ContinuationInterceptor
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/**
 * Faults that only the JVM can produce, a rejecting executor and a real stack overflow, and the
 * check that nothing is left running after shutdown, which relies on how the JVM releases
 * intercepted continuations.
 */
@OptIn(ExperimentalCoroutinesApi::class, InternalCoroutinesApi::class)
internal class GuardedMetricExporterFaultJvmTest {

    private val handler = FakeSdkErrorHandler()
    private val batch = listOf(FakeMetricData(name = "a"))

    @Test
    fun shutdownStillReachesTheDelegateWhenTheCallersDispatcherRejectsNewWork() {
        val executor = Executors.newSingleThreadExecutor()
        val dispatcher = executor.asCoroutineDispatcher()
        val delegate = FakeMetricExporter()
        val guarded = GuardedMetricExporter(delegate, handler)
        try {
            runBlocking {
                runCatching {
                    withContext(dispatcher) {
                        // New tasks are refused from here on, including the guard's own shutdown
                        // coroutine and the caller's resumption.
                        executor.shutdown()
                        guarded.shutdown()
                    }
                }
            }
            val deadline = System.nanoTime() + 5_000_000_000L
            while (delegate.shutdownCalls == 0 && System.nanoTime() < deadline) {
                Thread.sleep(10)
            }
            assertEquals(1, delegate.shutdownCalls)
        } finally {
            executor.shutdownNow()
        }
    }

    private fun recurse(depth: Int): Int {
        return if (depth < 0) {
            0
        } else {
            1 + recurse(depth + 1)
        }
    }

    @Test
    fun aStackOverflowInTheDelegateIsFailureNotACrash() = runBlocking {
        val guarded = GuardedMetricExporter(
            FakeMetricExporter(
                exportReturnValue = { OperationResultCode.Success.also { recurse(0) } },
                forceFlushReturnValue = {
                    recurse(0)
                    OperationResultCode.Success
                },
                shutdownReturnValue = {
                    recurse(0)
                    OperationResultCode.Success
                },
            ),
            handler,
        )
        assertEquals(OperationResultCode.Failure, guarded.export(batch))
        assertEquals(OperationResultCode.Failure, guarded.forceFlush())
        assertEquals(OperationResultCode.Failure, guarded.shutdown())
        assertEquals(3, handler.userCodeErrors.size)
        assertTrue(handler.userCodeErrors.all { it.cause is StackOverflowError })
        assertEquals(OperationResultCode.Failure, guarded.export(batch))
    }

    private suspend fun TestScope.withLiveFrames(
        block: suspend (frames: LiveFrames, before: Int) -> Unit,
    ) {
        val frames = LiveFrames(coroutineContext[ContinuationInterceptor]!!)
        withContext(frames) {
            val before = frames.live
            block(frames, before)
            advanceUntilIdle()
            assertEquals(before, frames.live, "coroutine frames left running")
        }
    }

    @Test
    fun theFrameCounterSeesACoroutineThatNeverEnds() = runTest {
        val frames = LiveFrames(coroutineContext[ContinuationInterceptor]!!)
        withContext(frames) {
            val before = frames.live
            val job = CoroutineScope(frames).launch { awaitCancellation() }
            advanceUntilIdle()
            assertTrue(frames.live > before)
            job.cancel()
            advanceUntilIdle()
            assertEquals(before, frames.live)
        }
    }

    @Test
    fun nothingIsLeftRunningAfterAPlainShutdown() = runTest {
        withLiveFrames { _, _ ->
            val guarded = GuardedMetricExporter(FakeMetricExporter(), handler)
            guarded.export(batch)
            guarded.shutdown()
            guarded.shutdown()
        }
    }

    @Test
    fun nothingIsLeftRunningAfterAShutdownThatTimedOut() = runTest {
        withLiveFrames { _, _ ->
            val guarded =
                GuardedMetricExporter(FakeMetricExporter(shutdownReturnValue = { awaitCancellation() }), handler)
            assertEquals(OperationResultCode.Timeout, guarded.shutdown())
        }
    }

    @Test
    fun nothingIsLeftRunningWhenAHungExportOutlastsTheDrain() = runTest {
        withLiveFrames { _, _ ->
            val guarded =
                GuardedMetricExporter(FakeMetricExporter(exportReturnValue = { awaitCancellation() }), handler)
            val export = launch { guarded.export(batch) }
            testScheduler.runCurrent()
            assertEquals(OperationResultCode.Success, guarded.shutdown())
            export.join()
        }
    }

    @Test
    fun nothingIsLeftRunningWhenTheCallerIsCancelledDuringShutdown() = runTest {
        withLiveFrames { _, _ ->
            val guarded = GuardedMetricExporter(
                FakeMetricExporter(
                    exportReturnValue = { awaitCancellation() },
                    shutdownReturnValue = {
                        delay(3_000)
                        OperationResultCode.Success
                    },
                ),
                handler,
            )
            launch { guarded.export(batch) }
            testScheduler.runCurrent()
            val caller = launch { guarded.shutdown() }
            testScheduler.runCurrent()
            delay(500)
            caller.cancel()
            caller.join()
        }
    }

    @Test
    fun nothingIsLeftRunningWhenTheDelegateThrows() = runTest {
        withLiveFrames { _, _ ->
            val guarded = GuardedMetricExporter(
                FakeMetricExporter(
                    exportReturnValue = { error("boom") },
                    shutdownReturnValue = { error("boom") },
                ),
                handler,
            )
            guarded.export(batch)
            guarded.shutdown()
        }
    }

    /**
     * Counts the coroutine frames that have been intercepted and not yet released, by wrapping the
     * test dispatcher. A frame that never completes stays counted.
     */
    private class LiveFrames(private val inner: ContinuationInterceptor) :
        AbstractCoroutineContextElement(ContinuationInterceptor), ContinuationInterceptor, Delay by (inner as Delay) {
        var live = 0
            private set

        override fun <T> interceptContinuation(continuation: Continuation<T>): Continuation<T> {
            live++
            return inner.interceptContinuation(continuation)
        }

        override fun releaseInterceptedContinuation(continuation: Continuation<*>) {
            live--
            inner.releaseInterceptedContinuation(continuation)
        }
    }
}
