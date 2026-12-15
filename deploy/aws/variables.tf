# ── Identity ─────────────────────────────────────────────────────────────────

variable "cell_id" {
  type        = string
  default     = "cheaptable-dev"
  description = "Names everything: resources, SSM paths (/cheaptable/<cell_id>/), the private zone <cell_id>.cheaptable.internal."

  validation {
    condition     = can(regex("^[a-z0-9]([-a-z0-9]{0,30}[a-z0-9])?$", var.cell_id))
    error_message = "cell_id is one short DNS label: lowercase letters, digits and hyphens."
  }
}

variable "aws_region" {
  type    = string
  default = "us-west-2"
}

# ── Network ──────────────────────────────────────────────────────────────────

variable "vpc_cidr" {
  type    = string
  default = "10.60.0.0/16"
}

variable "az_count" {
  type        = number
  default     = null
  description = "Availability zones. Default: 3 (HA tables need 3, spec FR-1.1), or 1 when single_node = true (Non-HA only)."

  validation {
    condition     = var.az_count == null || contains([1, 3], var.az_count)
    error_message = "az_count is 3 (HA) or 1 (Non-HA only)."
  }
}

# ── Machines ─────────────────────────────────────────────────────────────────

variable "single_node" {
  type        = bool
  default     = false
  description = "Dev cell on one instance (controller-0): runs Valkvork, etcd, cheaptable-control, cheaptable-node and valkv-apg together. Non-HA tables only; no per-service IAM isolation. Defaults to 1 AZ and controller = t4g.medium, and ignores etcd, storage and edge."
}

variable "architecture" {
  type        = string
  default     = "arm64"
  description = "arm64 (Graviton, the spec's target) or amd64. Every instance type, and `make images`, must match."

  validation {
    condition     = contains(["arm64", "amd64"], var.architecture)
    error_message = "architecture is arm64 or amd64."
  }
}

variable "ami_id" {
  type        = string
  default     = ""
  description = "Empty: the current Canonical Ubuntu 24.04 image for the architecture. Changing it does not replace running nodes (ignore_changes)."
}

variable "valkvork_version" {
  type        = string
  default     = "0.2.21"
  description = "Valkvork release installed on every node (github.com/VALKV-LABS/valkvork/releases), verified against its SHA256SUMS."
}

variable "controller" {
  type = object({
    instance_type  = optional(string, null)
    root_volume_gb = optional(number, 30)
  })
  default     = {}
  description = "The Valkvork controller node, which also runs cheaptable-control (class controller), or all services when single_node = true. Default instance_type is t4g.small (t4g.medium when single_node = true). Its SQLite database is on the root volume."
}

variable "etcd" {
  type = object({
    instance_type  = optional(string, "t4g.small")
    root_volume_gb = optional(number, 30)
  })
  default     = {}
  description = "Three etcd nodes, one per AZ (class etcd). With az_count = 1 all three share the zone."
}

variable "storage" {
  type = object({
    count          = optional(number, 3)
    instance_type  = optional(string, "i4g.large")
    root_volume_gb = optional(number, 30)
  })
  default     = {}
  description = "Partition nodes (class storage), round-robin over the AZs. The instance type must have instance-store NVMe: it is formatted and mounted at /nvme for the WAL and FoyerCache. A type without one (a t4g dev cell) keeps /nvme on the root volume."
}

variable "edge" {
  type = object({
    count          = optional(number, 2)
    instance_type  = optional(string, "t4g.small")
    root_volume_gb = optional(number, 20)
  })
  default     = {}
  description = "valkv-apg gateway nodes behind the NLB (class edge)."
}

# ── Access ───────────────────────────────────────────────────────────────────

variable "public_ingress_cidrs" {
  type        = list(string)
  default     = ["0.0.0.0/0"]
  description = "Who may reach the NLB on 80/443."
}

variable "admin_cidrs" {
  type        = list(string)
  default     = []
  description = "Break-glass SSH to every node. Empty: Session Manager only (also how the Valkvork UI is reached)."
}

variable "ssh_key_name" {
  type        = string
  default     = ""
  description = "An existing EC2 key pair, for admin_cidrs."
}

# ── Storage ──────────────────────────────────────────────────────────────────

variable "data_bucket_force_destroy" {
  type        = bool
  default     = false
  description = "Let `destroy` delete a non-empty data bucket. True only for throwaway cells."
}

variable "ecr_force_delete" {
  type        = bool
  default     = false
  description = "Let `destroy` delete ECR repositories that still hold images."
}
