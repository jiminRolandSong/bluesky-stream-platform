output "ci_role_arn" {
  description = "GitHub Actions가 빌리는 역할"
  value       = aws_iam_role.ci.arn
}

output "node_instance_id" {
  description = "k3s 노드. 접속: aws ssm start-session --target <이 값>"
  value       = aws_instance.node.id
}

output "data_volume_id" {
  description = "k3s 데이터 볼륨 (/var/lib/rancher)"
  value       = aws_ebs_volume.data.id
}
