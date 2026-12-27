# 알림과 대시보드가 들어가는 폴더, 메일 수신자, 대시보드 (ADR-015).

resource "grafana_folder" "bluesky" {
  title = "bluesky-stream-platform"
  uid   = "bluesky"
}

# grafana_contact_point는 Grafana 14에서 없어질 예정이라 새 리소스를 쓴다.
resource "grafana_apps_notifications_receiver_v1beta1" "email" {
  metadata {
    uid = "bluesky-email"
  }

  spec {
    title = "bluesky-email"

    email_v1 {
      uid       = "bluesky-email-1"
      addresses = [var.alert_email]
    }
  }
}

resource "grafana_dashboard" "pipeline" {
  folder      = grafana_folder.bluesky.uid
  config_json = file("${path.module}/dashboard.json")
}
