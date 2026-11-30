package io.opentelemetry.kotlin.metrics.export

import io.opentelemetry.kotlin.error.SdkErrorHandler
import io.opentelemetry.kotlin.export.BatchTelemetryDefaults
import io.opentelemetry.kotlin.export.OperationResultCode
import io.opentelemetry.kotlin.export.guardExporterCode
import io.opentelemetry.kotlin.export.runWithTimeout
import io.opentelemetry.kotlin.metrics.data.MetricData
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.DelicateCoroutinesApi
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.flow.getAndUpdate
import kotlinx.coroutines.flow.update
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeoutOrNull
import kotlin.coroutines.ContinuationInterceptor
import kotlin.coroutines.EmptyCoroutineContext

/**
 * Protects the SDK from a user-supplied [MetricExporter]. Anything the exporter throws is reported
 * to the [SdkErrorHandler] and turned into a failure result, and the exporter is handed its own
 * copy of each batch's list, so it cannot change the caller's list. The copy is shallow.
 *
 * Calls are bounded by a timeout (30s for [export], 5s for [forceFlush]), which returns
 * [OperationResultCode.Timeout]. A timeout is returned but not reported to the [SdkErrorHandler],
 * like the span and log paths. The timeout works by cancelling the coroutine, so it can only
 * interrupt an exporter that suspends or checks for cancellation. One that blocks its thread
 * cannot be stopped.
 *
 * Once [shutdown] has started, further calls to [export] return [OperationResultCode.Failure]
 * without calling the exporter, and further calls to [shutdown] wait for the first one to finish
 * and return [OperationResultCode.Success], whatever the first returned. [forceFlush] is not
 * affected by [shutdown].
 *
 * [shutdown] first waits up to 2s for exports that had already been admitted, then gives the
 * exporter's own shutdown up to 5s, so it takes at most 7s when the exporter cooperates. Exports
 * admitted before [shutdown] started therefore finish before the exporter is shut down, and no
 * export begins after it, unless an export outlasts the 2s wait. In that case the exporter is shut
 * down anyway, so that its resources are released, and it can still see that export while or just
 * after it shuts down. Callers should not overlap them. Nothing is reported to the
 * [SdkErrorHandler] in that case.
 *
 * The shutdown itself runs on its own coroutine, started with the caller's dispatcher but not its
 * job. If the caller is cancelled, including by its own timeout, [shutdown] throws straight away
 * and the shutdown still completes in the background.
 *
 * https://opentelemetry.io/docs/specs/otel/metrics/sdk/#metricexporter
 */
internal class GuardedMetricExporter(
    private val delegate: MetricExporter,
    private val sdkErrorHandler: SdkErrorHandler,
) : MetricExporter {

    /**
     * One atomic word holds both whether shutdown has started ([CLOSED]) and how many exports have
     * been admitted and not yet finished (the low bits). An export is either counted while the
     * guard is open or sees it closed in the same step, so nothing is admitted after the close and
     * the count only falls once the guard is closed.
     */
    private val state = MutableStateFlow(0)
    private val shutdownResult = CompletableDeferred<OperationResultCode>()

    override suspend fun export(telemetry: List<MetricData>): OperationResultCode {
        if (!admit()) {
            return OperationResultCode.Failure
        }
        try {
            return sdkErrorHandler.guardExporterCode("Metric export failed") {
                runWithTimeout(BatchTelemetryDefaults.EXPORT_TIMEOUT_MS) {
                    delegate.export(telemetry.toList())
                }
            }
        } finally {
            state.update { it - 1 }
        }
    }

    override suspend fun forceFlush(): OperationResultCode =
        sdkErrorHandler.guardExporterCode("Metric exporter forceFlush failed") {
            runWithTimeout(BatchTelemetryDefaults.FORCE_FLUSH_TIMEOUT_MS) {
                delegate.forceFlush()
            }
        }

    @OptIn(DelicateCoroutinesApi::class)
    override suspend fun shutdown(): OperationResultCode {
        val first = state.getAndUpdate { it or CLOSED } >= 0
        if (first) {
            val dispatcher = currentCoroutineContext()[ContinuationInterceptor] ?: EmptyCoroutineContext
            val job = CoroutineScope(SupervisorJob() + dispatcher).launch(start = CoroutineStart.ATOMIC) {
                var result: OperationResultCode = OperationResultCode.Failure
                try {
                    // A dispatcher that refuses the launch cancels this job before it starts, and
                    // ATOMIC only guarantees the body begins, so it must not observe that.
                    result = withContext(NonCancellable) {
                        sdkErrorHandler.guardExporterCode("Metric exporter shutdown failed") {
                            withTimeoutOrNull(DRAIN_TIMEOUT_MS) { state.first { it == CLOSED } }
                            runWithTimeout(BatchTelemetryDefaults.SHUTDOWN_TIMEOUT_MS) { delegate.shutdown() }
                        }
                    }
                } finally {
                    shutdownResult.complete(result)
                }
            }
            job.invokeOnCompletion { shutdownResult.complete(OperationResultCode.Failure) }
        }
        val result = withTimeoutOrNull(SHUTDOWN_WAIT_MS) { shutdownResult.await() }
        return if (first) {
            result ?: OperationResultCode.Timeout
        } else {
            OperationResultCode.Success
        }
    }

    /** Counts an export in, unless the guard has been closed. */
    private fun admit(): Boolean {
        while (true) {
            val current = state.value
            if (current < 0) {
                return false
            }
            if (state.compareAndSet(current, current + 1)) {
                return true
            }
        }
    }

    private companion object {
        const val CLOSED = Int.MIN_VALUE
        const val DRAIN_TIMEOUT_MS = 2_000L

        /** The drain and the exporter's own shutdown, plus a second so they finish first. */
        const val SHUTDOWN_WAIT_MS = DRAIN_TIMEOUT_MS + BatchTelemetryDefaults.SHUTDOWN_TIMEOUT_MS + 1_000L
    }
}
