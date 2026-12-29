output "instance_id" {
  description = "임시 서버. 접속: aws ssm start-session --target <이 값>"
  value       = aws_instance.restore.id
}
