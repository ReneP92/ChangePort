# Plans and applies the module against a mocked AWS provider and checks the brokers' role:
# who may assume it, and that each customer's brokers reach only their own
# key prefix; and the provisioning service's, which may hand out that role
# alone, in its own cluster.

mock_provider "aws" {
  mock_data "aws_caller_identity" {
    defaults = {
      account_id = "123456789012"
    }
  }
  mock_data "aws_partition" {
    defaults = {
      partition = "aws"
    }
  }
  mock_data "aws_region" {
    defaults = {
      region = "us-east-1"
    }
  }
}

variables {
  name                      = "changeport-test"
  cluster_arn               = "arn:aws:eks:us-east-1:123456789012:cluster/changeport-test"
  cluster_name              = "changeport-test"
  tiered_storage_bucket_arn = "arn:aws:s3:::changeport-test-tiered-storage"
}

run "role" {
  command = plan

  assert {
    condition     = aws_iam_role.kafka_broker.name == "changeport-test-kafka-broker"
    error_message = "The role must be named as eksTieredStorage in internal/provisioning/spec.go expects."
  }
  assert {
    condition = jsondecode(aws_iam_role.kafka_broker.assume_role_policy).Statement == [{
      Effect    = "Allow"
      Principal = { Service = "pods.eks.amazonaws.com" }
      Action    = ["sts:AssumeRole", "sts:TagSession"]
      Condition = {
        StringEquals = { "aws:SourceAccount" = "123456789012" }
        ArnEquals    = { "aws:SourceArn" = "arn:aws:eks:us-east-1:123456789012:cluster/changeport-test" }
      }
    }]
    error_message = "Only the environment's cluster's Pod Identity may assume the role, with session tags."
  }
}

run "own_prefix_only" {
  command = plan

  assert {
    condition = [for statement in jsondecode(aws_iam_role_policy.kafka_broker.policy).Statement : statement.Resource] == [
      "arn:aws:s3:::changeport-test-tiered-storage/$${aws:PrincipalTag/kubernetes-namespace}/*",
      "arn:aws:s3:::changeport-test-tiered-storage",
    ]
    error_message = "Objects are reachable under the session's namespace prefix only, and the bucket only for listing."
  }
  assert {
    condition     = jsondecode(aws_iam_role_policy.kafka_broker.policy).Statement[1].Condition.StringLike["s3:prefix"] == "$${aws:PrincipalTag/kubernetes-namespace}/*"
    error_message = "Listing is limited to the session's namespace prefix."
  }
  assert {
    condition = alltrue([for statement in jsondecode(aws_iam_role_policy.kafka_broker.policy).Statement :
      statement.Effect == "Allow" && statement.Condition.StringLike["aws:PrincipalTag/kubernetes-namespace"] == "customer-*"
    ])
    error_message = "Sessions of namespaces other than customers' must get nothing."
  }
  assert {
    condition = alltrue([for statement in jsondecode(aws_iam_role_policy.kafka_broker.policy).Statement :
      alltrue([for action in flatten([statement.Action]) : !strcontains(action, "*")])
    ])
    error_message = "The policy names its actions; no wildcards."
  }
}

run "provisioner_hands_out_the_brokers_role_only" {
  command = apply

  override_resource {
    target = aws_iam_role.kafka_broker
    values = { arn = "arn:aws:iam::123456789012:role/changeport-test-kafka-broker" }
  }
  override_resource {
    target = aws_iam_role.provisioner
    values = { arn = "arn:aws:iam::123456789012:role/changeport-test-provisioner" }
  }

  assert {
    condition = (
      aws_eks_pod_identity_association.provisioner.cluster_name == "changeport-test" &&
      aws_eks_pod_identity_association.provisioner.namespace == "changeport" &&
      aws_eks_pod_identity_association.provisioner.service_account == "changeport-provisioner" &&
      aws_eks_pod_identity_association.provisioner.role_arn == "arn:aws:iam::123456789012:role/changeport-test-provisioner"
    )
    error_message = "The provisioning service's pods (deploy/base/provisioner) assume the role through Pod Identity."
  }
  assert {
    condition     = aws_iam_role.provisioner.assume_role_policy == aws_iam_role.kafka_broker.assume_role_policy
    error_message = "Only the environment's cluster's Pod Identity may assume the role."
  }
  assert {
    condition = { for statement in jsondecode(aws_iam_role_policy.provisioner.policy).Statement : statement.Sid => statement.Resource } == {
      ClusterAssociations = "arn:aws:eks:us-east-1:123456789012:cluster/changeport-test"
      OwnAssociations     = "arn:aws:eks:us-east-1:123456789012:podidentityassociation/changeport-test/*"
      BrokerRoleOnly      = "arn:aws:iam::123456789012:role/changeport-test-kafka-broker"
    }
    error_message = "The provisioner manages associations of its own cluster only, and passes the brokers' role alone."
  }
  assert {
    condition = sort(flatten([for statement in jsondecode(aws_iam_role_policy.provisioner.policy).Statement : statement.Action])) == sort([
      "eks:ListPodIdentityAssociations",
      "eks:CreatePodIdentityAssociation",
      "eks:DescribePodIdentityAssociation",
      "eks:UpdatePodIdentityAssociation",
      "eks:DeletePodIdentityAssociation",
      "iam:PassRole",
    ])
    error_message = "The provisioner may do what internal/provisioning/podidentity.go does, and nothing else."
  }
  assert {
    condition     = jsondecode(aws_iam_role_policy.provisioner.policy).Statement[2].Condition == { StringEquals = { "iam:PassedToService" = "pods.eks.amazonaws.com" } }
    error_message = "The brokers' role may be passed to EKS Pod Identity alone."
  }
}
