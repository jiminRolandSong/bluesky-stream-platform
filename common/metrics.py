"""OpenTelemetry 지표 내보내기의 시작과 끝 (ADR-002, ADR-012).

지표 자체는 producer/metrics.py와 consumer/metrics.py에 있다. 여기서는 보내는 길만 연다.
"""

import os
import socket

from opentelemetry import metrics
from opentelemetry.exporter.otlp.proto.http.metric_exporter import OTLPMetricExporter
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import PeriodicExportingMetricReader
from opentelemetry.sdk.resources import SERVICE_INSTANCE_ID, SERVICE_NAME, Resource

from common.jsonlog import log

# SLO를 1분 창으로 세므로 1분마다 보낸다. 더 자주 보내면 저장량만 는다.
EXPORT_INTERVAL_MS = 60_000
# 종료할 때 마지막 값을 보내며 기다리는 최대 시간. Collector가 죽어 있어도 종료를 붙잡지 않는다.
SHUTDOWN_TIMEOUT_MS = 3_000


def start_metrics(service: str) -> MeterProvider | None:
    """1분마다 Collector로 지표를 보내기 시작한다.

    OTEL_EXPORTER_OTLP_ENDPOINT가 없으면 아무것도 보내지 않는다. 그때 지표 기록은 빈 동작이다.
    주소는 exporter가 같은 환경 변수에서 직접 읽는다(OpenTelemetry 표준 이름).
    """
    if not os.environ.get("OTEL_EXPORTER_OTLP_ENDPOINT"):
        log("metrics_disabled")
        return None
    reader = PeriodicExportingMetricReader(
        OTLPMetricExporter(), export_interval_millis=EXPORT_INTERVAL_MS
    )
    provider = MeterProvider(
        metric_readers=[reader],
        # instance를 파드 이름으로 고정한다. SDK 기본값은 시작할 때마다 바뀌는 난수라,
        # 재시작이 반복되면 그때마다 새 시계열이 쌓여 무료 한도를 쓴다.
        resource=Resource.create(
            {SERVICE_NAME: service, SERVICE_INSTANCE_ID: socket.gethostname()}
        ),
        # 기본값은 프로세스가 끝날 때 최대 30초 기다린다. 우리가 정한 시간만 기다리게 직접 닫는다.
        shutdown_on_exit=False,
    )
    metrics.set_meter_provider(provider)
    log("metrics_started", service=service)
    return provider


def stop_metrics(provider: MeterProvider | None) -> None:
    """남은 값을 보내고 닫는다. 지표를 못 보내도 본래 일은 끝났으므로 로그만 남긴다."""
    if provider is None:
        return
    try:
        provider.shutdown(timeout_millis=SHUTDOWN_TIMEOUT_MS)
    except Exception as exc:
        log("metrics_shutdown_failed", error=repr(exc))
