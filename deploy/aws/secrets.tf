# =============================================================================
# Valkvork's secrets, generated here and stored in SSM, where each node's
# bootstrap reads them at every boot:
#
#   <prefix>/ca_cert                 CA of the controller certificate   every node
#   <prefix>/join_token              agent join token                   every node
#   <prefix>/controller/cert         controller certificate             controller
#   <prefix>/controller/key          controller private key             controller
#   <prefix>/controller/admin_token  admin API and web UI token         controller
#
# <prefix> is /cheaptable/<cell_id>/valkvork. These values are in the state:
# protect it (backend.tf.example).
# =============================================================================

resource "tls_private_key" "ca" {
  algorithm   = "ECDSA"
  ecdsa_curve = "P256"
}

resource "tls_self_signed_cert" "ca" {
  private_key_pem       = tls_private_key.ca.private_key_pem
  is_ca_certificate     = true
  validity_period_hours = 87600 # 10 years

  subject {
    common_name  = "Valkvork CA ${var.cell_id}"
    organization = "CheapTable"
  }

  allowed_uses = ["cert_signing", "crl_signing", "digital_signature"]
}

resource "tls_private_key" "controller" {
  algorithm   = "ECDSA"
  ecdsa_curve = "P256"
}

resource "tls_cert_request" "controller" {
  private_key_pem = tls_private_key.controller.private_key_pem
  dns_names       = ["controlplane.${local.zone_name}", "localhost"]
  ip_addresses    = ["127.0.0.1"]

  subject {
    common_name = "controlplane.${local.zone_name}"
  }
}

# Renewed within 30 days of expiry by the next apply; the controller loads it
# at its next boot (or `systemctl restart cheaptable-valkvork-bootstrap`).
resource "tls_locally_signed_cert" "controller" {
  cert_request_pem      = tls_cert_request.controller.cert_request_pem
  ca_private_key_pem    = tls_private_key.ca.private_key_pem
  ca_cert_pem           = tls_self_signed_cert.ca.cert_pem
  validity_period_hours = 8760
  early_renewal_hours   = 720

  allowed_uses = ["digital_signature", "key_encipherment", "server_auth"]
}

resource "random_id" "join_token" {
  byte_length = 24
}

resource "random_id" "admin_token" {
  byte_length = 32
}

locals {
  valkvork_secrets = {
    "ca_cert"                = tls_self_signed_cert.ca.cert_pem
    "join_token"             = random_id.join_token.hex
    "controller/cert"        = tls_locally_signed_cert.controller.cert_pem
    "controller/key"         = tls_private_key.controller.private_key_pem
    "controller/admin_token" = random_id.admin_token.hex
  }
}

resource "aws_ssm_parameter" "valkvork" {
  for_each = toset(keys(local.valkvork_secrets))

  name  = "${local.ssm_prefix}/${each.key}"
  type  = "SecureString"
  value = local.valkvork_secrets[each.key]
}

# ── Workload secrets (Valkvork ssm: references) ─────────────────────────────
#
#   <workloads>/apg/secret_key   valkv-apg's APG_SECRET_KEY: seals certificate
#                                keys and the ACME account in etcd; the same on
#                                every edge node.

resource "random_bytes" "apg_secret_key" {
  length = 32
}

resource "aws_ssm_parameter" "apg_secret_key" {
  name  = "${local.workloads_ssm}/apg/secret_key"
  type  = "SecureString"
  value = random_bytes.apg_secret_key.base64
}
