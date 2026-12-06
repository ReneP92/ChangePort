# The role every customer's Kafka brokers assume through EKS Pod Identity for
# tiered storage. The provisioning service associates each customer's broker
# service account with it (internal/provisioning/podidentity.go), with session
# tags on, so each session carries the pod's namespace as the
# kubernetes-namespace tag. The policy matches the tag against the key prefix:
# a customer's brokers may only reach customer-<id>/, their own namespace.
# The provisioning service's own role, which makes those associations, is
# here too. The customers' node role and the DNS roles are in
# terraform/modules/eks.

data "aws_caller_identity" "current" {}

data "aws_partition" "current" {}

data "aws_region" "current" {}

resource "aws_iam_role" "kafka_broker" {
  name        = "${var.name}-kafka-broker"
  description = "Kafka brokers' access to their own prefix of the tiered storage bucket"

  assume_role_policy = jsonencode(local.pod_identity_trust)
}

resource "aws_iam_role_policy" "kafka_broker" {
  name   = "tiered-storage"
  role   = aws_iam_role.kafka_broker.id
  policy = jsonencode(local.kafka_broker_policy)
}

locals {
  # Only EKS Pod Identity of this account's cluster may hand out sessions,
  # of this role and of the provisioner's.
  pod_identity_trust = {
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "pods.eks.amazonaws.com" }
      Action    = ["sts:AssumeRole", "sts:TagSession"]
      Condition = {
        StringEquals = { "aws:SourceAccount" = data.aws_caller_identity.current.account_id }
        ArnEquals    = { "aws:SourceArn" = var.cluster_arn }
      }
    }]
  }

  # $${...} is an IAM policy variable, resolved per session: the namespace of
  # the pod the session is for. Sessions of other namespaces than customers'
  # get nothing.
  own_prefix         = "$${aws:PrincipalTag/kubernetes-namespace}/"
  customer_namespace = { "aws:PrincipalTag/kubernetes-namespace" = "customer-*" }

  kafka_broker_policy = {
    Version = "2012-10-17"
    Statement = [
      {
        # What the Aiven remote storage manager does with segments: multipart
        # uploads, ranged reads, and deletes once retention expires.
        Sid    = "OwnPrefixObjects"
        Effect = "Allow"
        Action = [
          "s3:GetObject",
          "s3:PutObject",
          "s3:DeleteObject",
          "s3:AbortMultipartUpload",
          "s3:ListMultipartUploadParts",
        ]
        Resource  = "${var.tiered_storage_bucket_arn}/${local.own_prefix}*"
        Condition = { StringLike = local.customer_namespace }
      },
      {
        Sid      = "OwnPrefixListing"
        Effect   = "Allow"
        Action   = "s3:ListBucket"
        Resource = var.tiered_storage_bucket_arn
        Condition = {
          StringLike = merge(local.customer_namespace, { "s3:prefix" = "${local.own_prefix}*" })
        }
      },
    ]
  }
}

# The provisioning service (cmd/provisioner, deploy/base/provisioner)
# associates each customer's broker service account with the brokers' role
# and removes the association with the customer. It may hand out no other
# role, and only in this cluster. It reads its own account from
# sts:GetCallerIdentity, which needs no permission. It may change any of the
# cluster's associations, the platform's own too: limiting it to those it
# tagged would need eks:TagResource, with which it could tag the platform's,
# and its Kubernetes role already reaches every customer's cluster.
resource "aws_iam_role" "provisioner" {
  name        = "${var.name}-provisioner"
  description = "The provisioning service's Pod Identity associations for customers' brokers"

  assume_role_policy = jsonencode(local.pod_identity_trust)
}

resource "aws_iam_role_policy" "provisioner" {
  name   = "broker-pod-identity"
  role   = aws_iam_role.provisioner.id
  policy = jsonencode(local.provisioner_policy)
}

resource "aws_eks_pod_identity_association" "provisioner" {
  cluster_name    = var.cluster_name
  namespace       = "changeport"
  service_account = "changeport-provisioner"
  role_arn        = aws_iam_role.provisioner.arn
}

locals {
  # An association's ARN names its cluster, which keeps the provisioner to
  # this cluster's.
  pod_identity_associations = "arn:${data.aws_partition.current.partition}:eks:${data.aws_region.current.region}:${data.aws_caller_identity.current.account_id}:podidentityassociation/${var.cluster_name}/*"

  provisioner_policy = {
    Version = "2012-10-17"
    Statement = [
      {
        Sid      = "ClusterAssociations"
        Effect   = "Allow"
        Action   = ["eks:ListPodIdentityAssociations", "eks:CreatePodIdentityAssociation"]
        Resource = var.cluster_arn
      },
      {
        Sid    = "OwnAssociations"
        Effect = "Allow"
        Action = [
          "eks:DescribePodIdentityAssociation",
          "eks:UpdatePodIdentityAssociation",
          "eks:DeletePodIdentityAssociation",
        ]
        Resource = local.pod_identity_associations
      },
      {
        # Creating or updating an association passes its role.
        Sid       = "BrokerRoleOnly"
        Effect    = "Allow"
        Action    = "iam:PassRole"
        Resource  = aws_iam_role.kafka_broker.arn
        Condition = { StringEquals = { "iam:PassedToService" = "pods.eks.amazonaws.com" } }
      },
    ]
  }
}
