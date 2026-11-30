# Spec notes

This repo aims to follow the [OpenTelemetry specification](https://opentelemetry.io/docs/specs/otel/).
Where the specification leaves a choice open (for example a `MAY` or `SHOULD` requirement), this
document records which choice the project made and why.

## Global state is discouraged

The specification allows SDKs to offer global accessors, such as a global `OpenTelemetry` instance,
global `TracerProvider` or `LoggerProvider` instances, or global propagators. opentelemetry-kotlin
deliberately doesn't provide them.

Instead, an app creates a single instance with `createOpenTelemetry` (or `createCompatOpenTelemetry`)
and passes it to the code that needs it, e.g. as a constructor parameter. Instrumentation and
libraries should take an `OpenTelemetry` parameter and read its `tracerProvider`, `loggerProvider`
and `propagator` from that, rather than looking them up from somewhere global.

This approach:

- Makes testing easier. Each test can create its own instance, e.g. one that exports to memory,
  without state leaking between tests or needing to be reset.
- Keeps dependencies explicit, so it's clear which code produces telemetry.
- Leaves the app in control of how telemetry is configured, rather than whichever code happened
  to register a global first.

If you want a singleton, you can wrap the instance you created in your own code, e.g. an `object`
in your app that holds it.

The current context is the exception. The specification requires it to be tracked implicitly, so
the SDK manages it for you. See the [context guide](docs/context.md).

New public APIs should follow this approach and not add global state.

## Metric exporters

Temporality and aggregation are chosen by the metric reader that an exporter is paired with. The
specification says they "are determined when registering Metric Exporters through their associated
MetricReader", so `MetricExporter` has no members for them. Other SDKs, such as opentelemetry-java,
ask the exporter instead. We follow the specification text because:

- Exporters you write have nothing extra to implement. The contributing guidelines strongly
  discourage default method bodies in interfaces, so a new abstract member would break every
  existing implementation.
- A composite exporter doesn't have to pick one preference when its exporters disagree.
- There is no preference callback to guard against throwing.

If a reader later needs to ask an exporter for its preference, that can be added as a separate,
optional interface without breaking existing exporters.

Each exporter passed to `compositeMetricExporter` is called through a guard; an exporter used any
other way is not guarded. The guard reports anything the exporter throws as a user code error and
returns a failure, although cancelling the caller still cancels the call. It bounds `export` at 30
seconds and `forceFlush` at 5 seconds. A bound that elapses returns
`OperationResultCode.Timeout`, a kind of failure, and is not reported to the error handler, as for
the span and log processors. The bound cancels the coroutine, so it only stops an exporter that
suspends or checks for cancellation.

A composite calls its exporters one after another for `export` and `forceFlush`, each with its own
bound, so a call can take as long as the sum of their bounds. `shutdown` starts every exporter at
once, so it takes as long as the slowest, and it still reaches all of them if the caller is
cancelled. An exporter passed to a composite more than once is only used once.

After `shutdown` has started, `export` returns a failure without reaching the exporter, as the
specification says. Whether an export is admitted and whether shutdown has started are decided in
one atomic step, so an export admitted before `shutdown` is either finished before the exporter is
shut down or, if it outlasts a 2 second wait, still running when the exporter is shut down anyway,
so that its resources are always released. `shutdown` then gives the exporter 5 seconds, so it
takes at most 7 seconds when the exporter cooperates. The shutdown runs on its own coroutine, so a
cancelled caller returns at once and the exporter is still shut down. A second `shutdown` waits for
the first and returns success. `forceFlush` is not blocked after `shutdown` and still reaches the
exporter, because the specification doesn't say what it should do. Callers should still not
overlap `export` and `shutdown`.
