from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

from analytics.telemetry import configure_tracing


def test_disabled_tracing_does_not_export_spans() -> None:
    exporter = InMemorySpanExporter()
    tracer, shutdown = configure_tracing(False, "test", exporter)
    with tracer.start_as_current_span("spark.job"):
        pass
    shutdown()
    assert exporter.get_finished_spans() == ()


def test_enabled_tracing_exports_job_span() -> None:
    exporter = InMemorySpanExporter()
    tracer, shutdown = configure_tracing(True, "test", exporter)
    with tracer.start_as_current_span("spark.job"):
        pass
    assert [span.name for span in exporter.get_finished_spans()] == ["spark.job"]
    shutdown()
