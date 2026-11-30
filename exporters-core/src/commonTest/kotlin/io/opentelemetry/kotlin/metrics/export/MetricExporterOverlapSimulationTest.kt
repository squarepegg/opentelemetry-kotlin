package io.opentelemetry.kotlin.metrics.export

import io.opentelemetry.kotlin.error.FakeSdkErrorHandler
import io.opentelemetry.kotlin.export.OperationResultCode
import io.opentelemetry.kotlin.metrics.data.FakeMetricData
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.test.TestScope
import kotlinx.coroutines.test.advanceUntilIdle
import kotlinx.coroutines.test.runTest
import kotlin.random.Random
import kotlin.test.Test
import kotlin.test.assertEquals

/**
 * Seeded scenarios in which calls overlap on virtual time: several exports and flushes start at
 * random moments, one or two shutdowns arrive somewhere among them, and the delegate's behaviour
 * for each call is random. A small model predicts, for every call, its result and the moment it
 * returns, and when the delegate's shutdown starts (after the drain of at most 2s). A failure names
 * the seed. The sequential [MetricExporterSimulationTest] cannot reach these interleavings.
 */
@OptIn(ExperimentalCoroutinesApi::class)
internal class MetricExporterOverlapSimulationTest {

    private enum class Behavior { SUCCESS, FAILURE, THROW, SLOW, HANG }

    private class Step(val behavior: Behavior, val delayMs: Long)

    private class Outcome(val result: OperationResultCode, val durationMs: Long, val errors: Int)

    private class Call(val name: String, val startMs: Long, val step: Step)

    private class Observed(val result: OperationResultCode, val endMs: Long)

    @Test
    fun overlappingCallsMatchTheModelSeeds0To99() = runTest { simulateAll(0 until 100) }

    @Test
    fun overlappingCallsMatchTheModelSeeds100To199() = runTest { simulateAll(100 until 200) }

    @Test
    fun overlappingCallsMatchTheModelSeeds200To299() = runTest { simulateAll(200 until 300) }

    private suspend fun TestScope.simulateAll(seeds: IntRange) {
        for (seed in seeds) {
            simulate(seed)
        }
    }

    private suspend fun TestScope.simulate(seed: Int) {
        val random = Random(seed)
        val handler = FakeSdkErrorHandler()
        val base = testScheduler.currentTime

        // Distinct start times, so that no two calls are ordered by a tie.
        val usedTimes = mutableSetOf<Long>()
        fun uniqueTime(): Long {
            while (true) {
                val t = random.nextLong(0, 6_000)
                if (usedTimes.add(t)) {
                    return t
                }
            }
        }

        val exports = List(random.nextInt(0, 7)) { Call("e$it", uniqueTime(), exportStep(random)) }
        val flushStep = shortStep(random)
        val flushes = List(random.nextInt(0, 3)) { Call("f$it", uniqueTime(), flushStep) }
        val shutdownStep = shortStep(random)
        val shutdowns = List(random.nextInt(1, 3)) { Call("s$it", uniqueTime(), shutdownStep) }
        val first = shutdowns.minBy { it.startMs }
        val closeAt = first.startMs

        val delegateShutdownStart = mutableListOf<Long>()
        val exportCalls = mutableListOf<String>()
        val byName = exports.associateBy { it.name }
        val delegate = FakeMetricExporter(
            exportReturnValue = { batch ->
                val name = (batch.single() as FakeMetricData).name
                exportCalls += name
                act(byName.getValue(name).step)
            },
            forceFlushReturnValue = { act(flushStep) },
            shutdownReturnValue = {
                delegateShutdownStart += testScheduler.currentTime - base
                act(shutdownStep)
            },
        )
        val guarded = GuardedMetricExporter(delegate, handler)

        val observed = mutableMapOf<String, Observed>()
        fun launchCall(call: Call, block: suspend () -> OperationResultCode) {
            launch {
                delay(call.startMs)
                val result = block()
                observed[call.name] = Observed(result, testScheduler.currentTime - base)
            }
        }
        exports.forEach { c -> launchCall(c) { guarded.export(listOf(FakeMetricData(name = c.name))) } }
        flushes.forEach { c -> launchCall(c) { guarded.forceFlush() } }
        shutdowns.forEach { c -> launchCall(c) { guarded.shutdown() } }
        advanceUntilIdle()

        val label = "seed=$seed"
        var expectedErrors = 0

        // Exports begun before the first shutdown are admitted and behave as the delegate says.
        var drainEnd = closeAt
        var admittedCount = 0
        for (c in exports) {
            val seen = observed.getValue(c.name)
            if (c.startMs < closeAt) {
                val outcome = exportOutcome(c.step)
                assertEquals(outcome.result, seen.result, "$label ${c.name} result")
                assertEquals(c.startMs + outcome.durationMs, seen.endMs, "$label ${c.name} end")
                expectedErrors += outcome.errors
                admittedCount++
                drainEnd = maxOf(drainEnd, c.startMs + outcome.durationMs)
            } else {
                assertEquals(OperationResultCode.Failure, seen.result, "$label ${c.name} after close")
                assertEquals(c.startMs, seen.endMs, "$label ${c.name} after close, time")
            }
        }
        assertEquals(admittedCount, exportCalls.size, "$label delegate export calls")

        // Flushes are never gated by shutdown.
        for (c in flushes) {
            val seen = observed.getValue(c.name)
            val outcome = flushOutcome(c.step)
            assertEquals(outcome.result, seen.result, "$label ${c.name} result")
            assertEquals(c.startMs + outcome.durationMs, seen.endMs, "$label ${c.name} end")
            expectedErrors += outcome.errors
        }

        // The delegate is shut down once, after the drain, which is cut at 2s.
        val shutdownStart = minOf(drainEnd, closeAt + DRAIN_MS)
        assertEquals(listOf(shutdownStart), delegateShutdownStart, "$label delegate shutdown start")
        val shutdownOutcome = flushOutcome(shutdownStep)
        expectedErrors += shutdownOutcome.errors
        val winnerEnd = shutdownStart + shutdownOutcome.durationMs
        for (c in shutdowns) {
            val seen = observed.getValue(c.name)
            if (c === first) {
                assertEquals(shutdownOutcome.result, seen.result, "$label ${c.name} result")
                assertEquals(winnerEnd, seen.endMs, "$label ${c.name} end")
            } else {
                assertEquals(OperationResultCode.Success, seen.result, "$label ${c.name} result")
                assertEquals(maxOf(c.startMs, winnerEnd), seen.endMs, "$label ${c.name} waits for the first")
            }
        }
        assertEquals(expectedErrors, handler.userCodeErrors.size, "$label reported errors")
        assertEquals(0, handler.sdkCodeErrors.size, "$label sdk errors")
        assertEquals(1, delegate.shutdownCalls, "$label shutdown calls")
        assertEquals(flushes.size, delegate.forceFlushCalls, "$label flush calls")
    }

    private fun exportStep(random: Random): Step = when (random.nextInt(5)) {
        0 -> {
            Step(Behavior.SUCCESS, 0)
        }
        1 -> {
            Step(Behavior.FAILURE, 0)
        }
        2 -> {
            Step(Behavior.THROW, 0)
        }
        3 -> {
            Step(Behavior.SLOW, random.nextLong(100, 6_000))
        }
        else -> {
            Step(Behavior.HANG, 0)
        }
    }

    /** Behaviours for flush and shutdown, which are bounded at 5s; never exactly on the bound. */
    private fun shortStep(random: Random): Step = when (random.nextInt(5)) {
        0 -> {
            Step(Behavior.SUCCESS, 0)
        }
        1 -> {
            Step(Behavior.FAILURE, 0)
        }
        2 -> {
            Step(Behavior.THROW, 0)
        }
        3 -> {
            val delayMs = if (random.nextBoolean()) {
                random.nextLong(1, 4_990)
            } else {
                random.nextLong(5_010, 6_000)
            }
            Step(Behavior.SLOW, delayMs)
        }
        else -> {
            Step(Behavior.HANG, 0)
        }
    }

    private suspend fun act(step: Step): OperationResultCode = when (step.behavior) {
        Behavior.SUCCESS -> {
            OperationResultCode.Success
        }
        Behavior.FAILURE -> {
            OperationResultCode.Failure
        }
        Behavior.THROW -> {
            error("boom")
        }
        Behavior.SLOW -> {
            delay(step.delayMs)
            OperationResultCode.Success
        }
        Behavior.HANG -> {
            awaitCancellation()
        }
    }

    private fun exportOutcome(step: Step): Outcome = outcome(step, EXPORT_BOUND_MS)

    private fun flushOutcome(step: Step): Outcome = outcome(step, SHORT_BOUND_MS)

    private fun outcome(step: Step, bound: Long): Outcome = when (step.behavior) {
        Behavior.SUCCESS -> Outcome(OperationResultCode.Success, 0, 0)
        Behavior.FAILURE -> Outcome(OperationResultCode.Failure, 0, 0)
        Behavior.THROW -> Outcome(OperationResultCode.Failure, 0, 1)
        Behavior.SLOW ->
            if (step.delayMs > bound) {
                Outcome(OperationResultCode.Timeout, bound, 0)
            } else {
                Outcome(OperationResultCode.Success, step.delayMs, 0)
            }
        Behavior.HANG -> Outcome(OperationResultCode.Timeout, bound, 0)
    }

    private companion object {
        const val DRAIN_MS = 2_000L
        const val EXPORT_BOUND_MS = 30_000L
        const val SHORT_BOUND_MS = 5_000L
    }
}
