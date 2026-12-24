# =============================================================================
# A CheapTable cell on AWS, run by Valkvork (github.com/VALKV-LABS/valkvork).
#
# Infrastructure only: this root builds the network, the machines, their
# identity and secrets, the NLB, S3 and ECR. It starts no CheapTable service.
# Services are Valkvork manifests (workloads/templates/), applied by
# scripts/deploy.sh (`make deploy`) through a Session Manager port forward.
#
#   controller  1        Valkvork controller + agent; runs cheaptable-control
#   etcd        3        one per AZ; the cluster's metadata (/cheaptable/v1/)
#   storage     3+       cheaptable-node; WAL + cache on instance-store NVMe
#                        (on the root volume for types without one)
#   edge        2+       valkv-apg behind the NLB
#   (or single_node = true: 1 instance controller-0 running all of the above)
#
# Nodes boot stock Ubuntu 24.04; user data installs Docker and a pinned,
# checksum-verified Valkvork release, and installs a bootstrap that runs at
# every boot (templates/bootstrap.sh).
# =============================================================================

data "aws_availability_zones" "available" {
  state = "available"
}

data "aws_caller_identity" "current" {}

data "aws_ssm_parameter" "ubuntu" {
  count = var.ami_id == "" ? 1 : 0
  name  = "/aws/service/canonical/ubuntu/server/24.04/stable/current/${var.architecture}/hvm/ebs-gp3/ami-id"
}

locals {
  name                     = var.cell_id
  az_count                 = coalesce(var.az_count, var.single_node ? 1 : 3)
  controller_instance_type = coalesce(var.controller.instance_type, var.single_node ? "t4g.medium" : "t4g.small")
  azs                      = slice(data.aws_availability_zones.available.names, 0, local.az_count)
  ami_id                   = var.ami_id != "" ? var.ami_id : nonsensitive(data.aws_ssm_parameter.ubuntu[0].value)
  ssm_prefix               = "/cheaptable/${var.cell_id}/valkvork"
  # Secrets the workloads read through Valkvork's ssm: references.
  workloads_ssm = "/cheaptable/${var.cell_id}/workloads"
  zone_name     = "${var.cell_id}.cheaptable.internal"
  # Fixed, so controlplane.<zone> is known before any node boots.
  controller_ip = cidrhost(aws_subnet.public[0].cidr_block, 10)

  # One entry per node group. host_volumes: name=/path[:uid=N:gid=N:mode=NNNN],
  # comma separated.
  groups = var.single_node ? {
    controller = {
      count         = 1
      instance_type = local.controller_instance_type
      root_gb       = var.controller.root_volume_gb
      roles         = "controller,agent"
      # All workload host volumes on the single node: etcd, cheaptable-node, valkv-apg.
      host_volumes = "etcd=/data/etcd:mode=0700,nvme=/nvme/cheaptable:uid=65532:gid=65532:mode=0750,apg=/data/apg:uid=10001:gid=10001:mode=0700"
      nvme         = data.aws_ec2_instance_type.storage.instance_storage_supported
    }
    } : {
    controller = {
      count         = 1
      instance_type = local.controller_instance_type
      root_gb       = var.controller.root_volume_gb
      roles         = "controller,agent"
      host_volumes  = ""
      nvme          = false
    }
    etcd = {
      count         = 3
      instance_type = var.etcd.instance_type
      root_gb       = var.etcd.root_volume_gb
      roles         = "agent"
      host_volumes  = "etcd=/data/etcd:mode=0700"
      nvme          = false
    }
    storage = {
      count         = var.storage.count
      instance_type = var.storage.instance_type
      root_gb       = var.storage.root_volume_gb
      roles         = "agent"
      # The distroless images run as uid 65532.
      host_volumes = "nvme=/nvme/cheaptable:uid=65532:gid=65532:mode=0750"
      # Without instance store (e.g. t4g for a dev cell), /nvme is a directory
      # on the root volume: slower fsyncs, and it survives a stop/start.
      nvme = data.aws_ec2_instance_type.storage.instance_storage_supported
    }
    edge = {
      count         = var.edge.count
      instance_type = var.edge.instance_type
      root_gb       = var.edge.root_volume_gb
      roles         = "agent"
      # valkv-apg runs as uid 10001 and keeps its fjall copy and certificates here.
      host_volumes = "apg=/data/apg:uid=10001:gid=10001:mode=0700"
      nvme         = false
    }
  }

  # controller-0, etcd-0..2, storage-0.., edge-0..: round-robin over the AZs.
  nodes = merge([
    for g, spec in local.groups : {
      for i in range(spec.count) : "${g}-${i}" => merge(spec, {
        group     = g
        index     = i
        az        = local.azs[i % length(local.azs)]
        subnet_id = aws_subnet.public[i % length(local.azs)].id
      })
    }
  ]...)
}

data "aws_ec2_instance_type" "storage" {
  instance_type = var.single_node ? local.controller_instance_type : var.storage.instance_type
}

# Fail the plan when an instance type cannot run the image's architecture.
data "aws_ec2_instance_type" "node" {
  for_each      = toset([for g in values(local.groups) : g.instance_type])
  instance_type = each.value

  lifecycle {
    postcondition {
      condition     = contains(self.supported_architectures, var.architecture == "arm64" ? "arm64" : "x86_64")
      error_message = "Instance type ${self.instance_type} does not support ${var.architecture}."
    }
  }
}

resource "aws_instance" "node" {
  for_each = local.nodes

  ami                         = local.ami_id
  instance_type               = each.value.instance_type
  subnet_id                   = each.value.subnet_id
  private_ip                  = each.key == "controller-0" ? local.controller_ip : null
  vpc_security_group_ids      = concat([aws_security_group.cell.id], each.value.group == "edge" || var.single_node ? [aws_security_group.edge.id] : [])
  iam_instance_profile        = aws_iam_instance_profile.node[each.value.group].name
  key_name                    = var.ssh_key_name != "" ? var.ssh_key_name : null
  associate_public_ip_address = true # outbound only (no NAT); the security groups admit nothing from the internet

  metadata_options {
    http_tokens                 = "required"
    http_put_response_hop_limit = 2 # containers that opt in ([security] instance_metadata) use the node's role
    instance_metadata_tags      = "enabled"
  }

  root_block_device {
    volume_type = "gp3"
    volume_size = each.value.root_gb
    encrypted   = true
  }

  user_data_base64 = base64gzip(templatefile("${path.module}/templates/userdata.sh.tftpl", {
    valkvork_version    = var.valkvork_version
    arch                = var.architecture == "arm64" ? "aarch64" : "x86_64"
    roles               = each.value.roles
    cell_id             = var.cell_id
    region              = var.aws_region
    az                  = each.value.az
    ssm_prefix          = local.ssm_prefix
    controller_endpoint = "https://controlplane.${local.zone_name}:50051"
    tls_domain          = "controlplane.${local.zone_name}"
    node_class          = each.value.group
    host_volumes        = each.value.host_volumes
    nvme                = each.value.nvme ? "true" : "false"
    bootstrap           = file("${path.module}/templates/bootstrap.sh")
  }))

  tags = {
    Name                  = "${local.name}-${each.key}"
    Group                 = each.value.group
    "valkvork-node-class" = each.value.group
  }

  # A new Ubuntu image or user data never replaces a running node: roll nodes
  # deliberately (`make roll NODE=storage-1`, which drains it first).
  lifecycle {
    ignore_changes = [ami, user_data_base64]
  }

  depends_on = [aws_ssm_parameter.valkvork, aws_route53_record.controlplane]
}

# ── Private names ────────────────────────────────────────────────────────────
# Agents dial controlplane.<zone>; workloads reach etcd and the control plane
# by <group>-<index>.<zone>.

resource "aws_route53_zone" "private" {
  name = local.zone_name

  vpc {
    vpc_id = aws_vpc.cell.id
  }
}

# The controller's address is chosen up front (a fixed private IP), so the name
# exists before any agent boots and survives a replaced instance.
resource "aws_route53_record" "controlplane" {
  zone_id = aws_route53_zone.private.zone_id
  name    = "controlplane.${local.zone_name}"
  type    = "A"
  ttl     = 30
  records = [local.controller_ip]
}

resource "aws_route53_record" "node" {
  for_each = local.nodes

  zone_id = aws_route53_zone.private.zone_id
  name    = "${each.key}.${local.zone_name}"
  type    = "A"
  ttl     = 30
  records = [aws_instance.node[each.key].private_ip]
}

# ── Controller recovery ──────────────────────────────────────────────────────

resource "aws_cloudwatch_metric_alarm" "controller_recover" {
  alarm_name          = "${local.name}-controller-recover"
  alarm_description   = "Recover the Valkvork controller when the EC2 system status check fails."
  namespace           = "AWS/EC2"
  metric_name         = "StatusCheckFailed_System"
  statistic           = "Maximum"
  period              = 60
  evaluation_periods  = 2
  threshold           = 1
  comparison_operator = "GreaterThanOrEqualToThreshold"
  dimensions          = { InstanceId = aws_instance.node["controller-0"].id }
  alarm_actions       = ["arn:aws:automate:${var.aws_region}:ec2:recover"]
}
