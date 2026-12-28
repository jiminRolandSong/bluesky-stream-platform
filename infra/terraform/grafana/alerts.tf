# ADR-015의 메일 알림. 규칙마다 다른 것은 locals.alerts의 PromQL과 문구뿐이다.
#
# PromQL이 조건까지 담는다. 문제가 있을 때만 값이 나오고, 없으면 결과가 비어 정상으로 본다.
# 그래서 Grafana 쪽 조건은 "값이 나왔는가(> 0)" 하나다. 식을 Explore에 그대로 붙여 확인할 수 있다.

locals {
  # 신선도 실패율: 새로 저장한 게시물 중 30초를 넘긴 비율. 새 게시물이 없으면 계산되지 않는다.
  # 그 빈틈은 "저장 멈춤"이 맡는다.
  freshness_failure = {
    for window in ["5m", "30m", "1h", "6h"] : window =>
    "(1 - sum(increase(consumer_freshness_seconds_bucket{le=\"30\"}[${window}])) / sum(increase(consumer_freshness_seconds_count[${window}])))"
  }

  # 수집 실패율: Kafka에 1건도 저장되지 않은 분의 비율. 지표가 없는 분도 0으로 채워 실패로 센다.
  # 지표가 1분마다 오므로 increase에는 표본 2개가 들어가는 2분 창이 필요하다.
  ingest_failure = {
    for window in ["5m", "30m", "1h", "6h"] : window =>
    "(1 - avg_over_time(((sum(increase(jetstream_kafka_acks_total{topic=\"jetstream.events\"}[2m])) or vector(0)) > bool 0)[${window}:1m]))"
  }

  loss_metrics = "{__name__=~\"jetstream_gaps_total|consumer_lost_messages_total\"}"

  alerts = {
    load-stopped = {
      title   = "저장이 멈춤"
      expr    = "max(consumer_last_event_age_seconds) > 1200"
      summary = "DB에 마지막으로 저장한 이벤트가 20분보다 오래됐다. 수집이나 저장이 멈췄거나 크게 밀렸다."
      check   = "kubectl -n bluesky get pods 에서 producer와 consumer의 RESTARTS를 보고, 늘고 있으면 logs --previous 로 원인을 찾는다."
    }
    metrics-missing = {
      title = "지표가 끊김"
      # 적재한 적이 없는 consumer는 last_event_age를 내보내지 않는다. 그래서 저장이 멈춘 채
      # consumer가 재시작해 위의 "저장 멈춤"이 못 보는 경우도 여기서 잡힌다.
      expr    = "absent_over_time(jetstream_connected[20m]) or absent_over_time(consumer_last_event_age_seconds[20m]) or absent_over_time(system_filesystem_usage_bytes[20m])"
      summary = "producer, consumer, 디스크 중 하나의 지표가 20분 동안 없다. 노드가 꺼졌거나, 프로그램이 반복해서 죽거나, Collector가 멈췄다."
      check   = "EC2에서 노드가 켜져 있는지 먼저 본다. 켜져 있으면 kubectl -n bluesky get pods 로 어느 파드가 문제인지 본다."
    }
    data-loss = {
      title = "데이터 유실"
      # 뒤쪽 절: 새 파드의 첫 값이 이미 1 이상이면 increase는 늘어난 양을 모른다.
      # 유실은 재시작 직후에 기록되기 쉬워서, 15분 전에 없던 시계열이 0보다 크면 그것도 유실로 본다.
      expr    = <<-EOT
        sum by (job, instance) (increase(${local.loss_metrics}[15m])) > 0
        or (
          sum by (job, instance) (last_over_time(${local.loss_metrics}[15m])) > 0
          unless sum by (job, instance) (last_over_time(${local.loss_metrics}[15m] offset 15m))
        )
      EOT
      summary = "되돌릴 수 없는 유실이 ingest_gaps에 기록됐다."
      check   = "ingest_gaps의 새 행에서 구간과 사유를 보고, docs/results/에 원인을 남긴다."
    }
    disk-low = {
      title = "디스크 부족"
      # 파티션 삭제 직전의 가장 낮은 여유(약 11GB, 16%)보다 낮게 잡아 평소에는 울리지 않는다.
      # 삭제가 실패하면 하루 9~13GB씩 차므로, 울린 뒤 다 찰 때까지 대략 반나절이 남는다.
      expr    = "max by (mountpoint) (1 - system_filesystem_usage_bytes{state=\"free\"} / ignoring(state) sum without (state) (system_filesystem_usage_bytes)) > 0.88"
      summary = "노드 디스크가 88% 넘게 찼다. mountpoint가 /disk/data면 DB와 Kafka, /disk/root면 OS 디스크다."
      check   = "kubectl -n bluesky get jobs 에서 파티션 정리가 실패했는지 먼저 본다. 성공했으면 데이터가 평소보다 빨리 늘어난 것이다."
    }
    freshness-fast = {
      title   = "신선도 예산을 빠르게 씀"
      expr    = "${local.freshness_failure["1h"]} > 0.432 and ${local.freshness_failure["5m"]} > 0.432"
      summary = "최근 1시간과 5분 모두 새 게시물의 43.2% 넘게 저장에 30초를 넘겼다."
      check   = "대시보드에서 consumer lag와 배치 시간을 본다. 회수 뒤 밀린 데이터를 따라잡는 중이면 lag가 줄고 있다."
    }
    freshness-slow = {
      title   = "신선도 예산을 천천히 씀"
      expr    = "${local.freshness_failure["6h"]} > 0.18 and ${local.freshness_failure["30m"]} > 0.18"
      summary = "최근 6시간과 30분 모두 새 게시물의 18% 넘게 저장에 30초를 넘겼다."
      check   = "대시보드에서 consumer lag와 배치 시간이 언제부터 나빠졌는지 본다."
    }
    ingest-fast = {
      title   = "수집 예산을 빠르게 씀"
      expr    = "${local.ingest_failure["1h"]} > 0.432 and ${local.ingest_failure["5m"]} > 0.432"
      summary = "최근 1시간과 5분 모두 Kafka에 1건도 저장되지 않은 분이 43.2%를 넘었다."
      check   = "producer 로그에서 연결 끊김과 재시작을 보고, EC2에서 Spot 회수가 있었는지 본다."
    }
    ingest-slow = {
      title   = "수집 예산을 천천히 씀"
      expr    = "${local.ingest_failure["6h"]} > 0.18 and ${local.ingest_failure["30m"]} > 0.18"
      summary = "최근 6시간과 30분 모두 Kafka에 1건도 저장되지 않은 분이 18%를 넘었다."
      check   = "짧은 끊김이 되풀이되는지 대시보드에서 보고, Spot 회수 횟수를 확인한다."
    }
  }
}

resource "grafana_rule_group" "slo" {
  name             = "slo"
  folder_uid       = grafana_folder.bluesky.uid
  interval_seconds = 60

  dynamic "rule" {
    for_each = local.alerts

    content {
      # name = 메일 제목에 나오는 이름
      name      = rule.value.title
      condition = "firing"
      for       = "0s" # 식의 창이 이미 지속 시간을 담고 있다

      # 값이 없으면 문제가 없는 것이다. 지표 자체가 없는 경우는 metrics-missing이 따로 알린다.
      no_data_state  = "OK"
      exec_err_state = "Error"

      labels = {
        alert   = rule.key
        project = "bluesky-stream-platform"
      }
      annotations = {
        summary     = rule.value.summary
        description = rule.value.check
      }

      data {
        ref_id         = "query"
        datasource_uid = var.prometheus_uid
        relative_time_range {
          from = 600
          to   = 0
        }
        model = jsonencode({
          refId   = "query"
          expr    = rule.value.expr
          instant = true
        })
      }

      data {
        ref_id         = "firing"
        datasource_uid = "__expr__"
        relative_time_range {
          from = 0
          to   = 0
        }
        model = jsonencode({
          refId      = "firing"
          type       = "threshold"
          expression = "query"
          conditions = [{ evaluator = { type = "gt", params = [0] } }]
        })
      }

      # 규칙에 수신자를 직접 적는다. 스택 전체의 기본 알림 정책은 건드리지 않는다.
      notification_settings {
        contact_point = grafana_apps_notifications_receiver_v1beta1.email.spec.title
        group_by      = ["grafana_folder"]
        # 풀리지 않으면 하루에 한 번만 다시 보낸다.
        repeat_interval = "1d"
      }
    }
  }
}
