output "certificate_arn" {
  description = "The console's validated certificate, which hack/platform-apply.sh gives its Ingress."
  value       = aws_acm_certificate_validation.console.certificate_arn
}

output "load_balancer" {
  description = "DNS name of the console's load balancer, which the console's record points at; null until the platform's apply has created it."
  value       = one(data.aws_lb.console[*].dns_name)
}
