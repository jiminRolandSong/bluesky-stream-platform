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

# README의 live demo 링크: 로그인 없이 읽기만 되는 대시보드.
# access_token은 비밀값이 아니라 공개 주소의 일부다. 저장소 주소로 계산해 고정하면 다시 만들어도 README 링크가 유지된다.
# 공개를 멈추려면 is_enabled = false로 바꿔 apply한다.
resource "grafana_dashboard_public" "demo" {
  dashboard_uid          = grafana_dashboard.pipeline.uid
  uid                    = "bluesky-demo"
  access_token           = replace(uuidv5("url", "https://github.com/jiminRolandSong/bluesky-stream-platform"), "-", "")
  share                  = "public"
  is_enabled             = true
  time_selection_enabled = true
  annotations_enabled    = false
}

output "demo_path" {
  description = "공개 대시보드 주소. GRAFANA_URL 뒤에 붙인다"
  value       = "/public-dashboards/${grafana_dashboard_public.demo.access_token}"
}
