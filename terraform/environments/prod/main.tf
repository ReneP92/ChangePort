# Base infrastructure of the prod environment, in its own AWS account of the
# Organization (terraform/environments/management). Nothing here has been
# applied yet; terraform/README.md lists the steps.

provider "aws" {
  region = var.region

  default_tags {
    tags = {
      Project     = "changeport"
      Environment = "prod"
    }
  }
}

# The domain's zone on Cloudflare, with the token in CLOUDFLARE_API_TOKEN
# (terraform/README.md).
provider "cloudflare" {}

locals {
  name = "changeport-prod"
  # Registered at Cloudflare, which keeps its zone (docs/PROJECT_PLAN.md,
  # Domain).
  domain = "changeport.app"
  # The repository as its OpenID Connect tokens name it, which the roles for
  # GitHub Actions trust: immutable subjects carry the owner's and the
  # repository's IDs (gh api repos/ReneP92/ChangePort/actions/oidc/customization/sub).
  github_repository_subject = "ReneP92@40995280/ChangePort@1412834684"
}

# The state of this account, which `just tf-bootstrap prod` creates.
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
  github_environment = "prod"
}

module "vpc" {
  source = "../../modules/vpc"

  name               = local.name
  cidr_block         = var.vpc_cidr_block
  availability_zones = var.availability_zones

  # A NAT gateway per zone, so the loss of one zone leaves the others
  # their way to the internet.
  nat_gateway_per_zone = true
}

# The domain's own records on Cloudflare, which prod keeps.
module "domain" {
  source = "../../modules/domain"

  domain        = local.domain
  clerk_records = var.clerk_records
}

# The zone of the customers' endpoints, delegated from the domain's zone.
module "kafka_zone" {
  source = "../../modules/kafka-zone"

  name               = "kafka.${local.domain}"
  cloudflare_zone_id = module.domain.cloudflare_zone_id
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

  # The customers' clusters run here.
  deletion_protection = true
}

module "s3" {
  source = "../../modules/s3"

  name = local.name
  # Old versions of deleted or overwritten segments are kept for a week.
  versioning = true
}

module "iam" {
  source = "../../modules/iam"

  name                      = local.name
  cluster_arn               = module.eks.cluster_arn
  cluster_name              = module.eks.cluster_name
  tiered_storage_bucket_arn = module.s3.tiered_storage_bucket_arn
}

# The platform's own images, which every account in the organization pulls.
module "ecr" {
  source = "../../modules/ecr"

  name                      = local.name
  github_repository_subject = local.github_repository_subject
  github_oidc_provider_arn  = module.github_oidc.provider_arn
}

# The landing site at the domain's root.
module "static_site" {
  source = "../../modules/static-site"

  name                      = local.name
  domain                    = local.domain
  cloudflare_zone_id        = module.domain.cloudflare_zone_id
  github_repository_subject = local.github_repository_subject
  github_oidc_provider_arn  = module.github_oidc.provider_arn
}

# The console's address, its certificate and its record (terraform/README.md,
# Console).
module "console" {
  source = "../../modules/console"

  hostname           = "console.${local.domain}"
  cloudflare_zone_id = module.domain.cloudflare_zone_id
  cluster_name       = module.eks.cluster_name
}
