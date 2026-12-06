# Applies the module to a mocked Cloudflare provider and checks who may
# issue certificates for the domain, and Clerk's records, without a
# Cloudflare token.

mock_provider "cloudflare" {
  mock_data "cloudflare_zone" {
    defaults = {
      zone_id = "023e105f4ecef8ad9ca31a8372d0c353"
    }
  }
}

variables {
  domain = "changeport.example"
}

run "lets_encrypt_amazon_and_google_issue_certificates" {
  command = apply

  assert {
    condition     = toset([for record in cloudflare_dns_record.caa : "${record.data.flags} ${record.data.tag} ${record.data.value}"]) == toset(["0 issue letsencrypt.org", "0 issue amazon.com", "0 issue pki.goog"])
    error_message = "Let's Encrypt, for cert-manager, Amazon, for the ACM certificates, and Google Trust Services, for Clerk's names, may issue certificates, and no one else."
  }
  assert {
    condition     = alltrue([for record in cloudflare_dns_record.caa : record.type == "CAA" && record.name == "changeport.example" && record.zone_id == "023e105f4ecef8ad9ca31a8372d0c353"])
    error_message = "The records are the domain's own, in its zone on Cloudflare."
  }
  assert {
    condition     = output.cloudflare_zone_id == "023e105f4ecef8ad9ca31a8372d0c353"
    error_message = "The zone is found by the domain's name."
  }
  assert {
    condition     = length(cloudflare_dns_record.clerk) == 0
    error_message = "Clerk's records wait for its production instance."
  }
}

run "clerk_records" {
  command = apply

  variables {
    clerk_records = {
      clerk            = "frontend-api.clerk.services"
      accounts         = "accounts.clerk.services"
      "clk._domainkey" = "dkim1.abc123.clerk.services"
    }
  }

  assert {
    condition = { for record in cloudflare_dns_record.clerk : record.name => record.content } == {
      "clerk.changeport.example"          = "frontend-api.clerk.services"
      "accounts.changeport.example"       = "accounts.clerk.services"
      "clk._domainkey.changeport.example" = "dkim1.abc123.clerk.services"
    }
    error_message = "Each of Clerk's records is a name under the domain pointing at Clerk's."
  }
  assert {
    condition     = alltrue([for record in cloudflare_dns_record.clerk : record.type == "CNAME" && !record.proxied && record.zone_id == "023e105f4ecef8ad9ca31a8372d0c353"])
    error_message = "Clerk's records are CNAMEs in the domain's zone, not proxied, as Clerk serves its names itself."
  }
}

run "clerk_records_are_named_without_the_domain" {
  command = plan

  variables {
    clerk_records = {
      "clerk.changeport.example" = "frontend-api.clerk.services"
    }
  }

  expect_failures = [var.clerk_records]
}

run "clerk_records_point_at_clerk_only" {
  command = plan

  variables {
    clerk_records = {
      accounts = "accounts.example.com"
    }
  }

  expect_failures = [var.clerk_records]
}
