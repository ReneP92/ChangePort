variable "domain" {
  description = "Changeport's domain, such as changeport.app, whose zone is on Cloudflare, its registrar."
  type        = string

  validation {
    condition     = can(regex("^([a-z0-9]([a-z0-9-]*[a-z0-9])?\\.)+[a-z]{2,}$", var.domain))
    error_message = "Name the domain in lowercase, without a scheme or a trailing dot, such as changeport.app."
  }
}

variable "clerk_records" {
  description = "The CNAME records of Clerk's production instance, by name under the domain, as its dashboard's Domains page lists them: such as clerk = frontend-api.clerk.services. Empty until the instance exists."
  type        = map(string)
  default     = {}

  validation {
    condition     = alltrue([for name, target in var.clerk_records : can(regex("^[a-z0-9_]([a-z0-9_.-]*[a-z0-9])?$", name)) && !endswith(name, ".${var.domain}") && endswith(target, ".clerk.services")])
    error_message = "Name each record under the domain without it, such as clerk or clk._domainkey, and point it at a name under clerk.services."
  }
}
