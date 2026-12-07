# What scripts/deploy.sh reads; `make outputs` shows it.
output "deploy" {
  value = {
    cell_id       = var.cell_id
    region        = var.aws_region
    ssm_prefix    = local.ssm_prefix
    workloads_ssm = local.workloads_ssm
    zone          = local.zone_name
    controller_id = aws_instance.node["controller-0"].id
    data_bucket   = aws_s3_bucket.data.bucket
    ecr_registry  = "${data.aws_caller_identity.current.account_id}.dkr.ecr.${var.aws_region}.amazonaws.com"
    ecr_prefix    = "${local.name}/"
    architecture  = var.architecture
    vpc_cidr      = var.vpc_cidr
    # etcd members are named by their private address (ETCD_NAME=${node.advertise_ip}).
    etcd_endpoints       = join(",", [for i in range(3) : "http://etcd-${i}.${local.zone_name}:2379"])
    etcd_initial_cluster = join(",", [for i in range(3) : "${aws_instance.node["etcd-${i}"].private_ip}=http://${aws_instance.node["etcd-${i}"].private_ip}:2380"])
    control_endpoint     = "http://controller-0.${local.zone_name}:7300"
    storage_replicas     = var.storage.count
    edge_replicas        = var.edge.count
  }
}

output "instance_ids" {
  value = { for k, n in aws_instance.node : k => n.id }
}

output "private_ips" {
  value = { for k, n in aws_instance.node : k => n.private_ip }
}

output "nlb_dns_name" {
  description = "Point your API hostname (CNAME) here."
  value       = aws_lb.edge.dns_name
}

output "ui_port_forward_command" {
  value = "aws ssm start-session --region ${var.aws_region} --target ${aws_instance.node["controller-0"].id} --document-name AWS-StartPortForwardingSession --parameters portNumber=50052,localPortNumber=50052"
}
