variable "hostname" {
  description = "The console's address, such as console.changeport.app, under the domain whose zone is on Cloudflare."
  type        = string

  validation {
    condition     = can(regex("^([a-z0-9]([a-z0-9-]*[a-z0-9])?\\.)+[a-z]{2,}$", var.hostname))
    error_message = "Name the address in lowercase, without a scheme or a trailing dot, such as console.changeport.app."
  }
}

variable "cloudflare_zone_id" {
  description = "ID of the domain's zone on Cloudflare, where the console's record and the certificate's validation go."
  type        = string
}

variable "cluster_name" {
  description = "Name of the environment's EKS cluster, whose Auto Mode creates the console's load balancer."
  type        = string
}
