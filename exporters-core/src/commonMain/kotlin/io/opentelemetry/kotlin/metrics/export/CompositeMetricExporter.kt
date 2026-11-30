package io.opentelemetry.kotlin.metrics.export

import io.opentelemetry.kotlin.error.SdkErrorHandler
import io.opentelemetry.kotlin.export.OperationResultCode
import io.opentelemetry.kotlin.export.batchExportOperationSuspend
import io.opentelemetry.kotlin.metrics.data.MetricData
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.async
import kotlinx.coroutines.supervisorScope

/**
 * Delegates to several [MetricExporter]s, calling them one after another in the order given. Each
 * one is guarded by a [GuardedMetricExporter] (a nested composite already is), and every one is
 * called even if an earlier one fails or times out. An operation succeeds only if every exporter succeeds, and returns
 * [OperationResultCode.Timeout] if any of them timed out.
 *
 * Because the exporters run in turn, each with its own bound, the time an export or flush can take
 * is the sum of their bounds. [shutdown] is the exception: it starts shutting every exporter down
 * at once, so it takes as long as the slowest one, and it still reaches all of them if the caller
 * is cancelled. An exporter that appears more than once is only used once. Exporters that are
 * already guarded, such as a nested composite, are not wrapped again, so an outer bound cannot cut
 * short the exporters inside them.
 */
internal class CompositeMetricExporter(
    exporters: List<MetricExporter>,
    private val sdkErrorHandler: SdkErrorHandler,
) : MetricExporter {

    private val guardedExporters = exporters
        .filterIndexed { index, exporter -> exporters.indexOfFirst { it === exporter } == index }
        .map { guard(it) }

    override suspend fun export(telemetry: List<MetricData>): OperationResultCode =
        batchExportOperationSuspend(guardedExporters, sdkErrorHandler) {
            it.export(telemetry)
        }

    override suspend fun forceFlush(): OperationResultCode =
        batchExportOperationSuspend(guardedExporters, sdkErrorHandler) {
            it.forceFlush()
        }

    override suspend fun shutdown(): OperationResultCode = supervisorScope {
        // Every exporter starts shutting down before any is awaited, so a caller that is cancelled
        // part way through cannot leave the later ones open.
        val pending = guardedExporters.map { async(start = CoroutineStart.UNDISPATCHED) { it.shutdown() } }
        batchExportOperationSuspend(pending, sdkErrorHandler) { it.await() }
    }

    private fun guard(exporter: MetricExporter): MetricExporter =
        when (exporter) {
            is GuardedMetricExporter, is CompositeMetricExporter -> exporter
            else -> GuardedMetricExporter(exporter, sdkErrorHandler)
        }
}
