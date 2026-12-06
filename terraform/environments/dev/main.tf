# Base infrastructure of the dev environment, in its own AWS account of the
# Organization (terraform/environments/management). Nothing here has been
# applied yet; terraform/README.md lists the steps.

provider "aws" {
  region = var.region

  default_tags {
    tags = {
      Project     = "changeport"
      Environment = "dev"
    }
  }
}

# The domain's zone on Cloudflare, with the token in CLOUDFLARE_API_TOKEN
# (terraform/README.md).
provider "cloudflare" {}

locals {
  name = "changeport-dev"
  # Registered at Cloudflare, which keeps its zone (docs/PROJECT_PLAN.md,
  # Domain).
  domain = "changeport.app"
  # The repository as its OpenID Connect tokens name it, which the roles for
  # GitHub Actions trust: immutable subjects carry the owner's and the
  # repository's IDs (gh api repos/ReneP92/ChangePort/actions/oidc/customization/sub).
  github_repository_subject = "ReneP92@40995280/ChangePort@1412834684"
}

# The state of this account, which `just tf-bootstrap dev` creates.
module "state_backend" {
  source = "../../modules/state-backend"

  name = local.name
}

module "github_oidc" {
  source = "../../modules/github-oidc"

  name                      = local.name
  github_repository_subject = local.github_repository_subject
  state_bucket_arn          = module.state_backend.bucket_arn
  # The Terraform workflow applies this account from main (terraform/README.md).
  github_environment = "dev"
}

module "vpc" {
  source = "../../modules/vpc"

  name               = local.name
  cidr_block         = var.vpc_cidr_block
  availability_zones = var.availability_zones

  # One NAT gateway for the whole VPC: dev can live with a zone outage
  # cutting it off from the internet.
  nat_gateway_per_zone = false
}

data "cloudflare_zone" "domain" {
  filter = {
    name = local.domain
  }
}

# The zone of dev's customer endpoints, delegated from the domain's zone.
module "kafka_zone" {
  source = "../../modules/kafka-zone"

  name               = "kafka.dev.${local.domain}"
  cloudflare_zone_id = data.cloudflare_zone.domain.zone_id
  # Dev can be torn down and rebuilt, records and all.
  force_destroy = true
}

module "eks" {
  source = "../../modules/eks"

  name               = local.name
  kubernetes_version = var.kubernetes_version
  vpc_id             = module.vpc.vpc_id
  subnet_ids         = module.vpc.private_subnet_ids

  api_allowed_cidrs             = var.api_allowed_cidrs
  administrator_permission_sets = var.administrator_permission_sets
  kafka_dns_zone_ids            = [module.kafka_zone.zone_id]
  kms_key_administrators        = [module.github_oidc.apply_role_arn]

  # Dev can be torn down and rebuilt.
  deletion_protection = false
}

module "s3" {
  source = "../../modules/s3"

  name       = local.name
  versioning = false
}

module "iam" {
  source = "../../modules/iam"

  name                      = local.name
  cluster_arn               = module.eks.cluster_arn
  cluster_name              = module.eks.cluster_name
  tiered_storage_bucket_arn = module.s3.tiered_storage_bucket_arn
}

# The console's address, its certificate and its record (terraform/README.md,
# Console).
module "console" {
  source = "../../modules/console"

  hostname           = "console.dev.${local.domain}"
  cloudflare_zone_id = data.cloudflare_zone.domain.zone_id
  cluster_name       = module.eks.cluster_name
}
