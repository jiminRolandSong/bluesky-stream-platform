output "state_bucket_name" {
  description = "main/의 backend.hcl에 넣을 버킷 이름"
  value       = aws_s3_bucket.tfstate.bucket
}
