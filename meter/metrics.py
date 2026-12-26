"""측정 도구 지표 (접두사 jetstream_, CLAUDE.md §6). Grafana에서 시간대별 양을 그린다."""

from opentelemetry.metrics import get_meter

meter = get_meter("meter")

EVENTS = meter.create_counter(
    "jetstream_meter_events", description="측정 연결이 받은 이벤트 수. collection, operation별"
)
BYTES = meter.create_counter(
    "jetstream_meter_bytes",
    unit="By",
    description="측정 연결이 받은 원본 메시지 바이트. collection별",
)
REV_COMPARE = meter.create_counter(
    "jetstream_meter_rev_compare",
    description="us-east·us-west 비교 결과 건수. result = rev_equal, rev_different 등",
)
