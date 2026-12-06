# Changeport's domain, registered at Cloudflare, which keeps its zone: a
# registrar's domains use its name servers (docs/PROJECT_PLAN.md, Domain).
# Terraform writes the records it needs there with an API token
# (terraform/README.md); the customer endpoints' zones are delegated to
# Route 53 (terraform/modules/kafka-zone).

data "cloudflare_zone" "domain" {
  filter = {
    name = var.domain
  }
}

# Who may issue certificates for the domain and its names: Let's Encrypt,
# which cert-manager uses; Amazon, whose ACM certificates the landing site's
# distribution and the consoles' load balancers serve
# (terraform/modules/static-site, terraform/modules/console); and Google Trust
# Services, from which, or from Let's Encrypt, Clerk serves its names below.
# Cloudflare adds its own certificate authorities to the answer while its
# Universal SSL is on; another vendor that serves one of the domain's names
# with a certificate of its own needs its authority here too. The zones
# delegated to Route 53 say their own.
resource "cloudflare_dns_record" "caa" {
  for_each = toset(["letsencrypt.org", "amazon.com", "pki.goog"])

  zone_id = data.cloudflare_zone.domain.zone_id
  name    = var.domain
  type    = "CAA"
  ttl     = 3600
  proxied = false
  data = {
    flags = 0
    tag   = "issue"
    value = each.key
  }
  comment = "Changeport's Terraform"
}

# The names Clerk's production instance serves for the console's sign-in, as
# its dashboard's Domains page lists them: its Frontend API at clerk.<domain>,
# its account pages at accounts.<domain>, and the records that let its emails
# come from the domain. Clerk checks them and serves its names with
# certificates of its own, so they are not proxied.
resource "cloudflare_dns_record" "clerk" {
  for_each = var.clerk_records

  zone_id = data.cloudflare_zone.domain.zone_id
  name    = "${each.key}.${var.domain}"
  type    = "CNAME"
  content = each.value
  ttl     = 3600
  proxied = false
  comment = "Clerk's production instance (Changeport's Terraform)"
}
