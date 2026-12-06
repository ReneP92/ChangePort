# The console's address in an environment, such as console.changeport.app:
# its certificate in ACM, validated through the domain's zone on Cloudflare,
# and the record there that points the name at the console's load balancer.
#
# The load balancer is not Terraform's. EKS Auto Mode creates it for the
# console's Ingress (deploy/components/eks-console), which serves this
# certificate; a load balancer Terraform made could only reach the console's
# pods through a TargetGroupBinding, whose target group Auto Mode deletes
# with the binding. So the record follows the load balancer: it is written by
# the first apply after the platform's (hack/platform-apply.sh) has created
# it, and follows it if it is ever made anew.

locals {
  # The record that proves the name to ACM.
  validation = one(aws_acm_certificate.console.domain_validation_options)
  # Set on the load balancer by the Ingress's IngressClassParams, and by Auto
  # Mode, which tags what it creates with its cluster's name.
  load_balancer_tags = {
    "changeport.io/endpoint" = "console"
    "eks:eks-cluster-name"   = var.cluster_name
  }
}

resource "aws_acm_certificate" "console" {
  domain_name       = var.hostname
  validation_method = "DNS"

  lifecycle {
    create_before_destroy = true
  }
}

resource "cloudflare_dns_record" "certificate_validation" {
  zone_id = var.cloudflare_zone_id
  name    = trimsuffix(local.validation.resource_record_name, ".")
  type    = local.validation.resource_record_type
  content = trimsuffix(local.validation.resource_record_value, ".")
  ttl     = 300
  proxied = false
  comment = "Proves the console's certificate to ACM (Changeport's Terraform)"
}

resource "aws_acm_certificate_validation" "console" {
  certificate_arn         = aws_acm_certificate.console.arn
  validation_record_fqdns = [cloudflare_dns_record.certificate_validation.name]
}

data "aws_lbs" "console" {
  tags = local.load_balancer_tags

  lifecycle {
    postcondition {
      condition     = length(self.arns) <= 1
      error_message = "More than one load balancer is tagged as the console's in ${var.cluster_name}; delete the one no Ingress owns."
    }
  }
}

data "aws_lb" "console" {
  count = length(data.aws_lbs.console.arns)

  arn = one(data.aws_lbs.console.arns)
}

# Not proxied: browsers reach the load balancer itself, which holds the
# certificate, so no one else sees the console's sessions.
resource "cloudflare_dns_record" "console" {
  count = length(data.aws_lb.console)

  zone_id = var.cloudflare_zone_id
  name    = var.hostname
  type    = "CNAME"
  content = data.aws_lb.console[0].dns_name
  ttl     = 300
  proxied = false
  comment = "The console's load balancer (Changeport's Terraform)"
}
