# Applies the module to a mocked AWS provider and checks who may assume the
# plan role and what it may read, without an AWS account.

mock_provider "aws" {
  mock_data "aws_partition" {
    defaults = {
      partition = "aws"
    }
  }
  mock_resource "aws_iam_openid_connect_provider" {
    defaults = {
      arn = "arn:aws:iam::123456789012:oidc-provider/token.actions.githubusercontent.com"
    }
  }
}

variables {
  name                      = "changeport-test"
  github_repository_subject = "ReneP92@40995280/ChangePort@1412834684"
  state_bucket_arn          = "arn:aws:s3:::changeport-test-terraform-state"
}

run "pull_requests_and_main_plan" {
  command = apply

  assert {
    condition     = aws_iam_role.plan.name == "changeport-test-terraform-plan"
    error_message = "The plan role is named after the account."
  }
  assert {
    condition = jsondecode(aws_iam_role.plan.assume_role_policy).Statement[0].Condition.StringEquals == {
      "token.actions.githubusercontent.com:aud" = "sts.amazonaws.com"
      "token.actions.githubusercontent.com:sub" = ["repo:ReneP92@40995280/ChangePort@1412834684:pull_request", "repo:ReneP92@40995280/ChangePort@1412834684:ref:refs/heads/main"]
    }
    error_message = "Only pull requests and pushes to main of the repository may assume the plan role."
  }
}

run "reads_only_what_terraform_needs" {
  command = apply

  assert {
    condition     = aws_iam_role_policy_attachment.plan_read_only.policy_arn == "arn:aws:iam::aws:policy/ReadOnlyAccess"
    error_message = "The plan role reads with ReadOnlyAccess."
  }
  assert {
    condition     = alltrue([for statement in jsondecode(aws_iam_role_policy.plan.policy).Statement : statement.Effect == "Deny" || startswith(join(",", statement.Action), "identitystore:Get")])
    error_message = "Beyond ReadOnlyAccess, the plan role may only look up Identity Center users and groups."
  }
  assert {
    condition = anytrue([for statement in jsondecode(aws_iam_role_policy.plan.policy).Statement :
      statement.Effect == "Deny" && try(statement.NotResource, "") == "arn:aws:s3:::changeport-test-terraform-state/*" && contains(statement.Action, "s3:GetObject")
    ])
    error_message = "The plan role may read no objects but the state."
  }
  assert {
    condition = anytrue([for statement in jsondecode(aws_iam_role_policy.plan.policy).Statement :
      statement.Effect == "Deny" && contains(statement.Action, "secretsmanager:GetSecretValue") && contains(statement.Action, "kms:Decrypt")
    ])
    error_message = "The plan role may not read secrets or decrypt."
  }
}

# The management account is applied from a laptop only.
run "no_apply_role_without_an_environment" {
  command = apply

  assert {
    condition     = length(aws_iam_role.apply) == 0 && output.apply_role_arn == null
    error_message = "Without a GitHub environment there is no apply role."
  }
}

run "only_the_environment_applies" {
  command = apply

  variables {
    github_environment = "dev"
  }

  assert {
    condition     = aws_iam_role.apply[0].name == "changeport-test-terraform-apply"
    error_message = "The apply role is named after the account."
  }
  assert {
    condition = jsondecode(aws_iam_role.apply[0].assume_role_policy).Statement[0].Condition.StringEquals == {
      "token.actions.githubusercontent.com:aud" = "sts.amazonaws.com"
      "token.actions.githubusercontent.com:sub" = "repo:ReneP92@40995280/ChangePort@1412834684:environment:dev"
    }
    error_message = "Only jobs in the dev environment of the repository may assume the apply role: no pull request or branch."
  }
  assert {
    condition     = aws_iam_role_policy_attachment.apply_administrator[0].policy_arn == "arn:aws:iam::aws:policy/AdministratorAccess"
    error_message = "The apply role may change anything Terraform manages."
  }
  assert {
    condition     = aws_iam_role.apply[0].max_session_duration == 5400
    error_message = "An apply job's session lasts as long as the job may."
  }
}

run "environments_with_other_characters_are_refused" {
  command = plan

  variables {
    github_environment = "dev:ref:refs/heads/*"
  }

  expect_failures = [var.github_environment]
}

# The plain owner/name is not what this repository's tokens carry, so a role
# trusting it could never be assumed.
run "subjects_without_ids_are_refused" {
  command = plan

  variables {
    github_repository_subject = "ReneP92/ChangePort"
  }

  expect_failures = [var.github_repository_subject]
}
