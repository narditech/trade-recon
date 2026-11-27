output "ecr_repository_url" {
  value = aws_ecr_repository.app.repository_url
}

output "kafka_bootstrap_brokers" {
  value = aws_msk_serverless_cluster.trades.bootstrap_brokers_sasl_iam
}

output "db_endpoint" {
  value = aws_db_instance.recon.address
}
