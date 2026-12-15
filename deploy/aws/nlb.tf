# Public entry: TCP passthrough on 80 and 443 to valkv-apg, which terminates
# TLS (ACME, spec §7). Client IPs are preserved; health is the TCP port.

resource "aws_security_group" "nlb" {
  name        = "${local.name}-nlb"
  description = "CheapTable NLB"
  vpc_id      = aws_vpc.cell.id

  dynamic "ingress" {
    for_each = [80, 443]
    content {
      description = "Clients ${ingress.value}"
      from_port   = ingress.value
      to_port     = ingress.value
      protocol    = "tcp"
      cidr_blocks = var.public_ingress_cidrs
    }
  }

  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = [var.vpc_cidr]
  }

  tags = { Name = "${local.name}-nlb" }
}

resource "aws_lb" "edge" {
  name                             = substr("${local.name}-edge", 0, 32)
  load_balancer_type               = "network"
  internal                         = false
  subnets                          = aws_subnet.public[*].id
  security_groups                  = [aws_security_group.nlb.id]
  enable_cross_zone_load_balancing = true
}

resource "aws_lb_target_group" "edge" {
  for_each = toset(["80", "443"])

  name                 = substr("${local.name}-edge-${each.key}", 0, 32)
  port                 = tonumber(each.key)
  protocol             = "TCP"
  vpc_id               = aws_vpc.cell.id
  target_type          = "instance"
  deregistration_delay = 30

  health_check {
    protocol            = "TCP"
    interval            = 10
    healthy_threshold   = 2
    unhealthy_threshold = 2
  }
}

resource "aws_lb_listener" "edge" {
  for_each = aws_lb_target_group.edge

  load_balancer_arn = aws_lb.edge.arn
  port              = tonumber(each.key)
  protocol          = "TCP"

  default_action {
    type             = "forward"
    target_group_arn = each.value.arn
  }
}

resource "aws_lb_target_group_attachment" "edge" {
  for_each = {
    for pair in setproduct(["80", "443"], [for k, n in local.nodes : k if n.group == "edge" || var.single_node]) :
    "${pair[1]}-${pair[0]}" => { port = pair[0], node = pair[1] }
  }

  target_group_arn = aws_lb_target_group.edge[each.value.port].arn
  target_id        = aws_instance.node[each.value.node].id
  port             = tonumber(each.value.port)
}
