package io.opentelemetry.kotlin.metrics.export

import io.opentelemetry.kotlin.error.FakeSdkErrorHandler
import io.opentelemetry.kotlin.export.OperationResultCode
import io.opentelemetry.kotlin.metrics.data.FakeMetricData
import io.opentelemetry.kotlin.metrics.data.MetricData
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.delay
import kotlinx.coroutines.test.TestScope
import kotlinx.coroutines.test.runTest
import kotlin.random.Random
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/**
 * Runs seeded random scenarios against one guarded exporter, and against a composite of up to three,
 * where each exporter succeeds, fails, throws, hangs or is slow (sometimes slower than the bound).
 * Every result, the virtual time taken, the errors reported and the calls each exporter received
 * are compared with a small model of how the guard should behave. A failure names the seed, which
 * can be replayed by calling [simulateAll] with just that seed. Each test covers 100 seeds so that
 * none outlasts a JavaScript test timeout.
 */
@OptIn(ExperimentalCoroutinesApi::class)
internal class MetricExporterSimulationTest {

    private enum class Behavior { SUCCESS, FAILURE, THROW, THROW_LATE, HANG, SLOW_OK }

    private enum class Op(val boundMs: Long) { EXPORT(30_000), FLUSH(5_000), SHUTDOWN(5_000) }

    private class Step(val behavior: Behavior, val delayMs: Long)

    private class Outcome(val result: OperationResultCode, val timeMs: Long, val errors: Int)

    private class ModelExporter(val steps: Map<Op, Step>) {
        var shutDown = false
        val calls = mutableMapOf(Op.EXPORT to 0, Op.FLUSH to 0, Op.SHUTDOWN to 0)
    }

    private val batch: List<MetricData> = listOf(FakeMetricData(name = "a"), FakeMetricData(name = "b"))

    @Test
    fun randomScenariosMatchTheModelSeeds0To99() = runTest { simulateAll(0 until 100) }

    @Test
    fun randomScenariosMatchTheModelSeeds100To199() = runTest { simulateAll(100 until 200) }

    @Test
    fun randomScenariosMatchTheModelSeeds200To299() = runTest { simulateAll(200 until 300) }

    private suspend fun TestScope.simulateAll(seeds: IntRange) {
        for (seed in seeds) {
            simulate(seed, single = true)
            simulate(seed, single = false)
        }
    }

    private suspend fun TestScope.simulate(seed: Int, single: Boolean) {
        val random = Random(seed)
        val handler = FakeSdkErrorHandler()
        val exporterCount = if (single) { 1 } else { random.nextInt(1, 4) }
        val models = List(exporterCount) {
            ModelExporter(
                Op.entries.associateWith {
                    Step(Behavior.entries[random.nextInt(Behavior.entries.size)], randomDelay(random))
                }
            )
        }
        val fakes = models.map { model ->
            FakeMetricExporter(
                exportReturnValue = { act(model.steps.getValue(Op.EXPORT)) },
                forceFlushReturnValue = { act(model.steps.getValue(Op.FLUSH)) },
                shutdownReturnValue = { act(model.steps.getValue(Op.SHUTDOWN)) },
            )
        }
        val exporter: MetricExporter = if (single) {
            GuardedMetricExporter(fakes.single(), handler)
        } else {
            CompositeMetricExporter(fakes, handler)
        }

        var expectedErrors = 0
        repeat(random.nextInt(1, 9)) { index ->
            val op = Op.entries[random.nextInt(Op.entries.size)]
            val label = "seed=$seed step=$index op=$op"
            val outcomes = models.map { model -> model.run(op) }
            val expected = aggregate(outcomes.map { it.result })
            expectedErrors += outcomes.sumOf { it.errors }

            val start = testScheduler.currentTime
            val actual = when (op) {
                Op.EXPORT -> exporter.export(batch)
                Op.FLUSH -> exporter.forceFlush()
                Op.SHUTDOWN -> exporter.shutdown()
            }

            assertEquals(expected, actual, "$label result")
            val expectedTime = if (op == Op.SHUTDOWN) {
                outcomes.maxOf { it.timeMs }
            } else {
                outcomes.sumOf { it.timeMs }
            }
            assertEquals(expectedTime, testScheduler.currentTime - start, "$label time")
            assertEquals(expectedErrors, handler.userCodeErrors.size, "$label user code errors")
            assertTrue(handler.sdkCodeErrors.isEmpty(), "$label sdk code errors")
            models.zip(fakes).forEachIndexed { i, (model, fake) ->
                assertEquals(model.calls.getValue(Op.EXPORT), fake.exportCalls.size, "$label exporter $i export calls")
                assertEquals(model.calls.getValue(Op.FLUSH), fake.forceFlushCalls, "$label exporter $i flush calls")
                assertEquals(model.calls.getValue(Op.SHUTDOWN), fake.shutdownCalls, "$label exporter $i shutdown calls")
                assertTrue(fake.exportCalls.all { it == batch && it !== batch }, "$label exporter $i got a bad batch")
            }
        }
    }

    private suspend fun act(step: Step): OperationResultCode = when (step.behavior) {
        Behavior.SUCCESS -> OperationResultCode.Success
        Behavior.FAILURE -> OperationResultCode.Failure
        Behavior.THROW -> error("boom")
        Behavior.THROW_LATE -> throwLate(step.delayMs)
        Behavior.HANG -> awaitCancellation()
        Behavior.SLOW_OK -> succeedLate(step.delayMs)
    }

    private suspend fun throwLate(delayMs: Long): Nothing {
        delay(delayMs)
        error("late boom")
    }

    private suspend fun succeedLate(delayMs: Long): OperationResultCode {
        delay(delayMs)
        return OperationResultCode.Success
    }

    /** What one guarded exporter should do for [op], updating the model's state and call counts. */
    private fun ModelExporter.run(op: Op): Outcome {
        if (op == Op.EXPORT && shutDown) {
            return Outcome(OperationResultCode.Failure, 0, 0)
        }
        if (op == Op.SHUTDOWN) {
            if (shutDown) {
                return Outcome(OperationResultCode.Success, 0, 0)
            }
            shutDown = true
        }
        calls[op] = calls.getValue(op) + 1
        val step = steps.getValue(op)
        return when (step.behavior) {
            Behavior.SUCCESS -> Outcome(OperationResultCode.Success, 0, 0)
            Behavior.FAILURE -> Outcome(OperationResultCode.Failure, 0, 0)
            Behavior.THROW -> Outcome(OperationResultCode.Failure, 0, 1)
            Behavior.THROW_LATE -> late(op, step, Outcome(OperationResultCode.Failure, step.delayMs, 1))
            Behavior.HANG -> Outcome(OperationResultCode.Timeout, op.boundMs, 0)
            Behavior.SLOW_OK -> late(op, step, Outcome(OperationResultCode.Success, step.delayMs, 0))
        }
    }

    /** A delayed step finishes with [onTime] unless the delay outlasts the bound of [op]. */
    private fun late(op: Op, step: Step, onTime: Outcome): Outcome {
        return if (step.delayMs > op.boundMs) {
            Outcome(OperationResultCode.Timeout, op.boundMs, 0)
        } else {
            onTime
        }
    }

    /** A delay either well under 5s or well over it, never exactly on the bound. */
    private fun randomDelay(random: Random): Long {
        return if (random.nextBoolean()) {
            random.nextLong(1, 4_999)
        } else {
            random.nextLong(5_001, 6_000)
        }
    }

    private fun aggregate(results: List<OperationResultCode>): OperationResultCode = when {
        results.all { it == OperationResultCode.Success } -> OperationResultCode.Success
        results.any { it == OperationResultCode.Timeout } -> OperationResultCode.Timeout
        else -> OperationResultCode.Failure
    }
}
