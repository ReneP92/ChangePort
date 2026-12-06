# Applies the module to mocked AWS and Cloudflare providers and checks the
# console's certificate and its record, before and after the platform has
# created the console's load balancer, without an AWS account or a Cloudflare
# token.

mock_provider "cloudflare" {}

mock_provider "aws" {
  mock_resource "aws_acm_certificate" {
    defaults = {
      arn = "arn:aws:acm:us-east-1:123456789012:certificate/mocked"
      domain_validation_options = [{
        domain_name           = "console.changeport.example"
        resource_record_name  = "_a.console.changeport.example."
        resource_record_type  = "CNAME"
        resource_record_value = "_a.acm-validations.aws."
      }]
    }
  }
  mock_resource "aws_acm_certificate_validation" {
    defaults = {
      certificate_arn = "arn:aws:acm:us-east-1:123456789012:certificate/mocked"
    }
  }
  mock_data "aws_lbs" {
    defaults = {
      arns = []
    }
  }
}

variables {
  hostname           = "console.changeport.example"
  cloudflare_zone_id = "023e105f4ecef8ad9ca31a8372d0c353"
  cluster_name       = "changeport-test"
}

run "certificate_before_the_load_balancer" {
  command = apply

  assert {
    condition     = aws_acm_certificate.console.domain_name == "console.changeport.example" && aws_acm_certificate.console.validation_method == "DNS"
    error_message = "The certificate names the console's address and is validated through DNS."
  }
  assert {
    condition = (
      cloudflare_dns_record.certificate_validation.name == "_a.console.changeport.example" &&
      cloudflare_dns_record.certificate_validation.type == "CNAME" &&
      cloudflare_dns_record.certificate_validation.content == "_a.acm-validations.aws" &&
      cloudflare_dns_record.certificate_validation.zone_id == "023e105f4ecef8ad9ca31a8372d0c353" &&
      !cloudflare_dns_record.certificate_validation.proxied
    )
    error_message = "The record ACM asks for is in the domain's zone, without trailing dots and not proxied."
  }
  assert {
    condition     = data.aws_lbs.console.tags == tomap({ "changeport.io/endpoint" = "console", "eks:eks-cluster-name" = "changeport-test" })
    error_message = "The load balancer is found by the tag of the console's IngressClassParams and the cluster Auto Mode tags it with."
  }
  assert {
    condition     = length(cloudflare_dns_record.console) == 0 && output.load_balancer == null
    error_message = "Until the platform's apply has created the load balancer, there is no record to point at it."
  }
  assert {
    condition     = output.certificate_arn == "arn:aws:acm:us-east-1:123456789012:certificate/mocked"
    error_message = "The Ingress gets the certificate once it is validated."
  }
}

run "record_follows_the_load_balancer" {
  command = apply

  override_data {
    target = data.aws_lbs.console
    values = {
      arns = ["arn:aws:elasticloadbalancing:us-east-1:123456789012:loadbalancer/app/changeport-test-console/50dc6c495c0c9188"]
    }
  }
  override_data {
    target = data.aws_lb.console[0]
    values = {
      dns_name = "changeport-test-console-1234567890.us-east-1.elb.amazonaws.com"
    }
  }

  assert {
    condition     = data.aws_lb.console[0].arn == "arn:aws:elasticloadbalancing:us-east-1:123456789012:loadbalancer/app/changeport-test-console/50dc6c495c0c9188"
    error_message = "The load balancer is read by the ARN the tags found."
  }
  assert {
    condition = (
      cloudflare_dns_record.console[0].name == "console.changeport.example" &&
      cloudflare_dns_record.console[0].type == "CNAME" &&
      cloudflare_dns_record.console[0].content == "changeport-test-console-1234567890.us-east-1.elb.amazonaws.com" &&
      !cloudflare_dns_record.console[0].proxied
    )
    error_message = "The console's address points at its load balancer, which serves the certificate itself."
  }
  assert {
    condition     = output.load_balancer == "changeport-test-console-1234567890.us-east-1.elb.amazonaws.com"
    error_message = "The load balancer's name is an output."
  }
}

run "two_load_balancers_are_refused" {
  command = plan

  override_data {
    target = data.aws_lbs.console
    values = {
      arns = [
        "arn:aws:elasticloadbalancing:us-east-1:123456789012:loadbalancer/app/changeport-test-console/50dc6c495c0c9188",
        "arn:aws:elasticloadbalancing:us-east-1:123456789012:loadbalancer/app/changeport-test-console/7a3b1c2d4e5f6a7b",
      ]
    }
  }

  expect_failures = [data.aws_lbs.console]
}
