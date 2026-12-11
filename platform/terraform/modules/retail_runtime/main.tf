# Where the retail pipeline runs on AWS: one virtual machine for Airflow and
# Superset (Docker Compose), and the store database on RDS PostgreSQL. The lake,
# the state table and the catalog stay in retail_data; this module only adds
# compute and the store.
#
# Nothing here is reachable from the internet. The VM has no inbound rules at
# all: people reach it through Systems Manager (make vm-shell, vm-airflow-ui,
# vm-superset), and the database accepts connections only from the VM.
#
# The VM's IAM role is created in envs/aws-bootstrap, not here, so CI never
# writes IAM policies; this module only attaches the existing instance profile.

locals {
  tags = merge(
    {
      project     = "data-engineering-portfolio"
      scenario    = "01-retail-ecommerce"
      environment = "aws"
      managed_by  = "terraform"
    },
    var.tags,
  )

  # The VM and the database in the same zone: no cross-zone transfer charges
  zone = coalesce(var.availability_zone, "${data.aws_region.current.region}a")
}

data "aws_region" "current" {}

# --- Network: the account's default VPC -----------------------------------------

data "aws_vpc" "default" {
  default = true
}

data "aws_subnets" "default" {
  filter {
    name   = "vpc-id"
    values = [data.aws_vpc.default.id]
  }
  filter {
    name   = "default-for-az"
    values = ["true"]
  }
}

data "aws_subnet" "vm" {
  vpc_id            = data.aws_vpc.default.id
  availability_zone = local.zone
  default_for_az    = true
}

# The VM: outbound only (packages, images, AWS APIs). No inbound rule.
resource "aws_security_group" "vm" {
  name        = "${var.name}-vm"
  description = "retail runtime VM: no inbound access, reached through Systems Manager"
  vpc_id      = data.aws_vpc.default.id
  tags        = merge(local.tags, { Name = "${var.name}-vm" })
}

resource "aws_vpc_security_group_egress_rule" "vm_ipv4" {
  security_group_id = aws_security_group.vm.id
  description       = "Outbound to the internet and AWS APIs"
  ip_protocol       = "-1"
  cidr_ipv4         = "0.0.0.0/0"
  tags              = local.tags
}

# The database: PostgreSQL from the VM only. No outbound rule.
resource "aws_security_group" "db" {
  name        = "${var.name}-db"
  description = "retail store database: PostgreSQL from the runtime VM only"
  vpc_id      = data.aws_vpc.default.id
  tags        = merge(local.tags, { Name = "${var.name}-db" })
}

resource "aws_vpc_security_group_ingress_rule" "db_from_vm" {
  security_group_id            = aws_security_group.db.id
  description                  = "PostgreSQL from the runtime VM"
  ip_protocol                  = "tcp"
  from_port                    = 5432
  to_port                      = 5432
  referenced_security_group_id = aws_security_group.vm.id
  tags                         = local.tags
}

# --- The VM ----------------------------------------------------------------------

# Latest Amazon Linux 2023 for the instance type's processor. Read once: a
# newer image doesn't replace the running VM (see ignore_changes below).
data "aws_ec2_instance_type" "vm" {
  instance_type = var.instance_type
}

locals {
  arch      = contains(data.aws_ec2_instance_type.vm.supported_architectures, "arm64") ? "arm64" : "x86_64"
  burstable = data.aws_ec2_instance_type.vm.burstable_performance_supported
}

data "aws_ssm_parameter" "ami" {
  name = "/aws/service/ami-amazon-linux-latest/al2023-ami-kernel-default-${local.arch}"
}

resource "aws_instance" "vm" {
  ami                    = data.aws_ssm_parameter.ami.insecure_value
  instance_type          = var.instance_type
  subnet_id              = data.aws_subnet.vm.id
  vpc_security_group_ids = [aws_security_group.vm.id]
  iam_instance_profile   = var.instance_profile_name

  # A public address for outbound traffic only (a NAT gateway would cost ten
  # times more); the security group lets nothing in.
  associate_public_ip_address = true

  # On burstable (t) types, burst only from earned credits: a runaway task
  # slows down instead of adding charges. Flex types have no credits to set.
  dynamic "credit_specification" {
    for_each = local.burstable ? [1] : []
    content {
      cpu_credits = "standard"
    }
  }

  # IMDSv2 only. Hop limit 2 so containers on the VM can reach the role's
  # credentials too.
  metadata_options {
    http_endpoint               = "enabled"
    http_tokens                 = "required"
    http_put_response_hop_limit = 2
  }

  root_block_device {
    volume_type           = "gp3"
    volume_size           = var.disk_gb
    encrypted             = true
    delete_on_termination = true
    tags                  = merge(local.tags, { Name = var.name })
  }

  user_data                   = file("${path.module}/cloud-init.sh")
  user_data_replace_on_change = true

  tags = merge(local.tags, { Name = var.name })

  lifecycle {
    ignore_changes = [ami]
  }
}

# --- The store database ------------------------------------------------------------

resource "aws_db_subnet_group" "store" {
  name        = "${var.name}-store"
  description = "Default VPC subnets for the retail store database"
  subnet_ids  = data.aws_subnets.default.ids
  tags        = local.tags
}

resource "aws_db_instance" "store" {
  identifier     = "${var.name}-store"
  engine         = "postgres"
  engine_version = var.postgres_version
  instance_class = var.db_instance_class

  db_name  = "retail"
  username = "retail"
  # RDS creates the password and keeps it in Secrets Manager; it never
  # appears in Terraform's state or in this code.
  manage_master_user_password = true

  allocated_storage = var.db_storage_gb
  storage_type      = "gp3"
  storage_encrypted = true

  availability_zone      = local.zone
  db_subnet_group_name   = aws_db_subnet_group.store.name
  vpc_security_group_ids = [aws_security_group.db.id]
  publicly_accessible    = false
  multi_az               = false

  backup_retention_period    = 1
  backup_window              = "07:00-07:30"
  maintenance_window         = "sun:07:45-sun:08:30"
  auto_minor_version_upgrade = true
  copy_tags_to_snapshot      = true

  # The store is the source the whole lake is extracted from
  deletion_protection       = !var.allow_destroy
  skip_final_snapshot       = var.allow_destroy
  final_snapshot_identifier = var.allow_destroy ? null : "${var.name}-store-final"

  tags = local.tags
}
