output "cluster_name" {
  description = "Name of the EKS cluster: aws eks update-kubeconfig --name <this>."
  value       = module.eks.cluster_name
}

output "cluster_endpoint" {
  description = "Endpoint of the Kubernetes API."
  value       = module.eks.cluster_endpoint
}

output "customer_node_role_name" {
  description = "IAM role of the customers' nodes, which eksDedicatedNodes in internal/provisioning/spec.go names."
  value       = module.eks.customer_node_role_name
}

output "vpc_id" {
  description = "ID of the environment's VPC."
  value       = module.vpc.vpc_id
}

output "nat_public_ips" {
  description = "Where the platform connects to customers' databases from, which they allowlist: the console's CHANGEPORT_EGRESS_IPS."
  value       = module.vpc.nat_public_ips
}

output "tiered_storage_bucket" {
  description = "The tiered storage bucket, the Bucket of eksTieredStorage in internal/provisioning/spec.go."
  value       = module.s3.tiered_storage_bucket
}

output "kafka_broker_role_name" {
  description = "The brokers' role, the RoleName of eksTieredStorage in internal/provisioning/spec.go."
  value       = module.iam.kafka_broker_role_name
}

output "image_registry" {
  description = "The registry of the platform's images, which the image workflow publishes to."
  value       = module.ecr.registry
}

output "image_push_role_arn" {
  description = "The role the image workflow assumes: set it as the ECR_PUSH_ROLE_ARN repository variable on GitHub."
  value       = module.ecr.push_role_arn
}

output "terraform_plan_role_arn" {
  description = "The role CI plans this account with: set it as the TERRAFORM_PLAN_ROLE_ARN_PROD repository variable on GitHub."
  value       = module.github_oidc.plan_role_arn
}

output "terraform_apply_role_arn" {
  description = "The role the Terraform workflow applies this account with: set it as the TERRAFORM_APPLY_ROLE_ARN variable of the GitHub environment prod."
  value       = module.github_oidc.apply_role_arn
}

output "site_publishing" {
  description = "What the site workflow needs: set each as the repository variable of its name on GitHub (terraform/README.md)."
  value = {
    SITE_DOMAIN           = local.domain
    SITE_BUCKET           = module.static_site.bucket
    SITE_DISTRIBUTION_ID  = module.static_site.distribution_id
    SITE_PUBLISH_ROLE_ARN = module.static_site.publish_role_arn
  }
}

output "console_certificate_arn" {
  description = "The console's certificate, which hack/platform-apply.sh gives its Ingress."
  value       = module.console.certificate_arn
}

output "console_load_balancer" {
  description = "The console's load balancer, which its record points at; null until hack/platform-apply.sh prod has created it and Terraform has been applied again."
  value       = module.console.load_balancer
}
