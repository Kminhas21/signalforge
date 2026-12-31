"""Small opt-in OpenTelemetry setup shared by the Spark job and its tests."""

from typing import Callable, Optional, Tuple

from opentelemetry import trace
from opentelemetry.sdk.resources import SERVICE_NAME, Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import ConsoleSpanExporter, SimpleSpanProcessor, SpanExporter


def configure_tracing(
    enabled: bool, service_name: str, exporter: Optional[SpanExporter] = None
) -> Tuple[trace.Tracer, Callable[[], None]]:
    """Return a disabled no-op tracer unless explicitly enabled."""
    if not enabled:
        return trace.NoOpTracerProvider().get_tracer(service_name), lambda: None
    provider = TracerProvider(resource=Resource.create({SERVICE_NAME: service_name}))
    provider.add_span_processor(SimpleSpanProcessor(exporter or ConsoleSpanExporter()))
    return provider.get_tracer(service_name), provider.shutdown
