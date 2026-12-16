# rainbowmga fork

Branch `rainbow/v0.16.5` is upstream `v0.16.5` plus the patches below. Only the `branch-planner` image is built from it (`ghcr.io/rainbowmga/branch-planner:<tag>`, on tags `v*-rainbow.*`); the controller and runners stay on upstream images.

- Branch planner posts a PR comment when `tofu plan` fails (`TFExecPlanFailed`), not only on init and post-planning webhook failures.
- Branch planner sources track only the pull request branch. A copied `tag`, `semver`, `name` or `commit` used to take precedence over the branch.
- `!replan` clears the error marker for the revision, so a replan that fails again reports its error instead of leaving the "Planning in progress..." placeholder.
- Plan, error and "Planning in progress" comments name the stack they are for, since one pull request can plan several stacks.

- Branch planner plans what the pull request would apply: it renders the stack's Flux Kustomization at the pull request head (patches, components, postBuild substitution) and plans that object, not the one in the cluster. A pull request is in scope when it touches the module or when the rendered object differs from the render at the revision the Kustomization applies, so a manifest change plans the stacks it changes and only those. Needs `get`/`list` on Kustomizations and `update`/`patch` on GitRepositories, a writable `/tmp`, and keeps one render GitRepository per open pull request.
- `!replan` is acted on once: a comment older than the plan copy, its last plan or a replan already requested is ignored, instead of posting "Planning in progress..." on every poll until the plan completes.
- A plan is commented on once: the informer records the plan time it commented on in an `infra.weave.works/commented-plan-at` annotation on the plan copy, so its own annotation writes and other updates of the object no longer post the same plan again. The record is on the object, so a controller restart keeps it.
- Branch planner plan copies carry `event.toolkit.fluxcd.io/branch` and `event.toolkit.fluxcd.io/pull-request` annotations, so Flux alerts on a failed pull request plan name the branch and pull request.
- Plan copies also carry `event.toolkit.fluxcd.io/pull-request-url`, so those alerts link to the pull request.
- GitHub uses one PR report across all stacks. The polling server pins each plan source to the requested head and suspends plan copies after success, failure or a revision change. A standalone `!replan` requests one new attempt for the current head/base pair. `!ack` pauses manually. The report and consumed command survive restarts. Pre-upgrade copies with no recorded base wait for an explicit replan.
- A base move pauses a report only when it changes what a planned stack plans against: a file under the stack's module between the planned base and the current one, or the planned fields of the stack's in-cluster object, whose digest the report records per stack. Image pin bumps and other unrelated commits on a trunk-style base leave the plan standing. A head move still pauses, and so does a base move that a provider cannot list the files of.
- A conflicting PR waits for resolution and a new request. The planner uses the head branch because source-controller cannot reliably fetch GitHub's synthetic merge commit. The report gives the head and base used and indicates when the head was behind.

The fixes are meant to go upstream; drop each patch once a release includes it.
