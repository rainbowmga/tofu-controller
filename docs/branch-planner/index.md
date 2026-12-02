# Branch Planner Overview

The GitOps methodology streamlines infrastructure provisioning and management, using Git as the source of truth. The Branch Planner, a component of TF-Controller, aims to take this a step further by allowing developers and operations teams to plan Terraform configurations on a branch that's separate from the `main` branch. This makes it easier to review and understand the potential impact of your changes before you run `terraform apply`.

The Branch Planner's most important feature is its seamless integration with the Pull Request / Merge Request user interface. When enabled through Helm values, it watches repositories that contain Terraform resources at regular intervals—checking their referenced Source, and polling for Pull Requests (GitHub) or Merge Requests (GitLab) using the provider's API and the provided token. When changes are proposed on a new branch, Branch Planner runs a plan in the cluster and displays the results directly as comments on your PR/MR. Once you're satisfied with the results, you can merge your branch into the `main` branch to trigger the TF-Controller to reconcile the updated code.

Branch Planner supports **GitHub** (including GitHub Enterprise), **GitLab** (including self-hosted), **Bitbucket Cloud**, **Bitbucket Server**, **Gitea**, and **Azure DevOps** (experimental). The provider is automatically detected from the GitRepository source URL.

![branch planner](branch-planner.png)

### Replan commands

On GitHub, the first in-scope plan runs automatically. One planner comment contains results for every affected stack. A change to the PR head or base marks the report **STALE** and pauses planning, including newly affected stacks. Post a comment containing only `!replan` to run once against the current revisions. A conflicting PR needs its conflicts resolved before the command. Failed plans also wait for an explicit retry. `!ack` remains available to pause manually.

Other providers retain their existing per-stack comment workflow.

Now that you know what Branch Planner can do for you, follow the [guide to get started](./branch-planner-getting-started.md).

