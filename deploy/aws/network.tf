# One VPC, one public subnet per AZ, no NAT gateway: nodes get public IPs for
# outbound traffic only (packages, Valkvork releases, ECR, SSM). The security
# groups admit nothing from the internet except 80/443 through the NLB.
# S3 traffic stays on the gateway endpoint (spec §14.1).

resource "aws_vpc" "cell" {
  cidr_block           = var.vpc_cidr
  enable_dns_support   = true
  enable_dns_hostnames = true
  tags                 = { Name = local.name }
}

resource "aws_internet_gateway" "cell" {
  vpc_id = aws_vpc.cell.id
  tags   = { Name = local.name }
}

resource "aws_subnet" "public" {
  count = local.az_count

  vpc_id            = aws_vpc.cell.id
  availability_zone = local.azs[count.index]
  cidr_block        = cidrsubnet(var.vpc_cidr, 4, count.index)
  tags              = { Name = "${local.name}-${local.azs[count.index]}" }
}

resource "aws_route_table" "public" {
  vpc_id = aws_vpc.cell.id

  route {
    cidr_block = "0.0.0.0/0"
    gateway_id = aws_internet_gateway.cell.id
  }

  tags = { Name = local.name }
}

resource "aws_route_table_association" "public" {
  count          = local.az_count
  subnet_id      = aws_subnet.public[count.index].id
  route_table_id = aws_route_table.public.id
}

resource "aws_vpc_endpoint" "s3" {
  vpc_id            = aws_vpc.cell.id
  service_name      = "com.amazonaws.${var.aws_region}.s3"
  vpc_endpoint_type = "Gateway"
  route_table_ids   = [aws_route_table.public.id]
  tags              = { Name = "${local.name}-s3" }
}

# ── Security groups ──────────────────────────────────────────────────────────

# Every node: any TCP/UDP from other nodes of the cell (Valkvork 50051/9400,
# etcd 2379/2380, control 7300, data plane 7400, WAL replication 7401), and
# SSH from admin_cidrs. The Valkvork admin API (50052) listens on the
# controller's localhost only and is reached through Session Manager.
resource "aws_security_group" "cell" {
  name        = "${local.name}-cell"
  description = "CheapTable cell nodes"
  vpc_id      = aws_vpc.cell.id

  ingress {
    description = "Within the cell"
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    self        = true
  }

  dynamic "ingress" {
    for_each = length(var.admin_cidrs) > 0 ? [1] : []
    content {
      description = "Break-glass SSH"
      from_port   = 22
      to_port     = 22
      protocol    = "tcp"
      cidr_blocks = var.admin_cidrs
    }
  }

  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }

  tags = { Name = "${local.name}-cell" }
}

# Edge nodes: 80/443 from the NLB only.
resource "aws_security_group" "edge" {
  name        = "${local.name}-edge"
  description = "valkv-apg nodes: traffic from the NLB"
  vpc_id      = aws_vpc.cell.id

  dynamic "ingress" {
    for_each = [80, 443]
    content {
      description     = "NLB ${ingress.value}"
      from_port       = ingress.value
      to_port         = ingress.value
      protocol        = "tcp"
      security_groups = [aws_security_group.nlb.id]
    }
  }

  tags = { Name = "${local.name}-edge" }
}
