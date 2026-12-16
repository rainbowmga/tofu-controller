package polling

import (
	"context"
	"errors"
	"fmt"
	"path"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/fluxcd/pkg/apis/meta"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	bpconfig "github.com/flux-iac/tofu-controller/internal/config"
	"github.com/flux-iac/tofu-controller/internal/git/provider"
	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	infrav1 "github.com/flux-iac/tofu-controller/api/v1alpha2"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
)

const DefaultPollingInterval = time.Second * 30

type Server struct {
	log                   logr.Logger
	clusterClient         client.Client
	configMapRef          client.ObjectKey
	pollingInterval       time.Duration
	branchPollingInterval time.Duration
	allowedNamespaces     []string
	noCrossNamespaceRefs  bool
	gitProviderParserFn   provider.URLParserFn

	// render returns a Terraform object as a pull request would apply it.
	// Tests replace it; it defaults to renderForPullRequest.
	render       func(ctx context.Context, original *infrav1.Terraform, source *sourcev1.GitRepository, pr provider.PullRequest, prID string) (*prRender, error)
	renders      renderCache
	threads      map[string]provider.PlannerThread
	repositories map[string]polledRepository
	paths        map[provider.PullRequest]changedPaths
	merges       map[provider.PullRequest]mergeResult
	compares     map[string]changedPaths
}

type mergeResult struct {
	pr  provider.PullRequest
	err error
}

type changedPaths struct {
	files []string
	err   error
}

type polledRepository struct {
	git provider.Provider
	prs []provider.PullRequest
	err error
}

func New(options ...Option) (*Server, error) {
	server := &Server{
		log:                 logr.Discard(),
		gitProviderParserFn: provider.FromURL,
	}

	server.render = server.renderForPullRequest

	for _, opt := range options {
		if err := opt(server); err != nil {
			return nil, err
		}
	}

	return server, nil
}

func (s *Server) beginPoll() {
	s.threads = make(map[string]provider.PlannerThread)
	s.repositories = make(map[string]polledRepository)
	s.paths = make(map[provider.PullRequest]changedPaths)
	s.merges = make(map[provider.PullRequest]mergeResult)
	s.compares = make(map[string]changedPaths)
}

func (s *Server) Start(ctx context.Context) error {
	tick := time.Tick(s.pollingInterval)
	for {
		select {
		case <-ctx.Done():
			return nil

		case <-tick:
			s.beginPoll()
			// Read the config in each iteration. The idea behind this decision is to
			// allow the user to change the list of resources without the need of
			// restart of the pod.
			// It can be a bit smarter like using a time.Ticker and refresh config
			// periodically.
			config, err := s.readConfig(ctx)
			if err != nil {
				return err
			}

			secret, err := s.getSecret(ctx, client.ObjectKey{
				Namespace: config.SecretNamespace,
				Name:      config.SecretName,
			})
			if err != nil {
				s.log.Error(err, "failed to get secret")
			}

			for _, resource := range config.Resources {
				if resource.Namespace == "" {
					resource.Namespace = bpconfig.RuntimeNamespace()
				}

				if !s.isNamespaceAllowed(resource.Namespace) {
					s.log.Info("skip resource because namespace is not allowed", "namespace", resource.Namespace)

					continue
				}

				if resource.Name != "" {
					if err := s.poll(ctx, resource, secret); err != nil {
						s.log.Error(err, "failed to check pull request")
					}

					continue
				}

				s.log.Info("checking all Terraform objects in namespace", "namespace", resource.Namespace)

				resources, err := s.listTerraformObjects(ctx, resource.Namespace, nil)
				if err != nil {
					s.log.Error(err, "failed to list Terraform objects in namespace", "namespace", resource.Namespace)

					continue
				}
				s.log.Info("found Terraform objects", "count", len(resources))

				for _, tf := range resources {
					s.log.Info("checking Terraform object", "namespace", tf.Namespace, "name", tf.Name)

					// Skip if the object is the Terraform planner object
					if tf.Labels[bpconfig.LabelKey] == bpconfig.LabelValue {
						continue
					}

					resource := types.NamespacedName{
						Namespace: tf.Namespace,
						Name:      tf.Name,
					}

					if err := s.poll(ctx, resource, secret); err != nil {
						s.log.Error(err, "failed to check pull request")
					}
				}
			}
		}
	}
}

func (s *Server) poll(ctx context.Context, resource types.NamespacedName, secret *corev1.Secret) error {
	s.log.Info("start polling", "namespace", resource.Namespace, "name", resource.Name)

	if secret == nil {
		err := fmt.Errorf("secret is not defined")
		s.log.Error(err, "failed to get secret")
		return err
	}

	s.log.Info("fetching terraform object", "namespace", resource.Namespace, "name", resource.Name)
	tf, err := s.getTerraformObject(ctx, resource)
	if err != nil {
		s.log.Error(err, "failed to get terraform object", "namespace", resource.Namespace, "name", resource.Name)
		return fmt.Errorf("failed to get terraform object %s/%s: %w", resource.Namespace, resource.Name, err)
	}

	s.log.Info("fetching source object", "namespace", resource.Namespace, "name", resource.Name)
	source, err := s.getSource(ctx, tf)
	if err != nil {
		s.log.Error(err, "failed to get source object")
		return fmt.Errorf("failed to get source object: %w", err)
	}

	repo, ok := s.repositories[source.Spec.URL]
	if !ok {
		repo = s.listRepository(ctx, source.Spec.URL, secret)
		if s.repositories != nil {
			s.repositories[source.Spec.URL] = repo
		}
	}
	if repo.err != nil {
		return repo.err
	}
	return s.reconcile(ctx, tf, source, repo.prs, repo.git)
}

func (s *Server) listRepository(ctx context.Context, url string, secret *corev1.Secret) polledRepository {
	secretOpts, err := provider.OptsFromSecret(secret.Data)
	if err != nil {
		return polledRepository{err: fmt.Errorf("parsing provider secret: %w", err)}
	}
	opts := append([]provider.ProviderOption{provider.WithLogger(s.log)}, secretOpts...)
	git, repo, err := s.gitProviderParserFn(url, opts...)
	if err != nil {
		return polledRepository{err: fmt.Errorf("initializing git provider: %w", err)}
	}
	prs, err := git.ListPullRequests(ctx, repo)
	if err != nil {
		return polledRepository{err: fmt.Errorf("listing pull requests: %w", err)}
	}
	return polledRepository{git: git, prs: prs}
}

// pullRequestInScope reports whether a pull request changes what tf would
// plan: its module, or with a render, the object its manifests define.
func (s *Server) pullRequestInScope(ctx context.Context, tf *infrav1.Terraform, gitProvider provider.Provider, pr provider.PullRequest, render *prRender) (bool, error) {
	if tf.Spec.BranchPlanner == nil || !tf.Spec.BranchPlanner.EnablePathScope {
		return true, nil
	}

	if render != nil && render.changed {
		s.log.Info("has manifest changed", "PR ID", pr.Number, "name", tf.Name, "namespace", tf.Namespace)
		return true, nil
	}

	modules := []string{tf.Spec.Path}
	if render != nil && render.terraform != nil {
		modules = append(modules, render.terraform.Spec.Path)
	}
	prefixes := modulePrefixes(modules...)
	if slices.Contains(prefixes, "/") {
		return true, nil
	}

	paths, cached := s.paths[pr]
	if !cached {
		changes, err := gitProvider.ListPullRequestChanges(ctx, pr)
		if err != nil {
			paths.err = fmt.Errorf("listing pull request changes: %w", err)
		}
		for _, change := range changes {
			if change.Path != "" {
				paths.files = append(paths.files, change.Path)
			}
			if change.PreviousPath != "" {
				paths.files = append(paths.files, change.PreviousPath)
			}
		}
		if s.paths != nil && pr.Link != "" {
			s.paths[pr] = paths
		}
	}
	if paths.err != nil {
		return false, paths.err
	}
	return firstUnder(paths.files, prefixes) != "", nil
}

// modulePrefixes turns module paths as written in a Terraform spec into
// repository-rooted directory prefixes.
func modulePrefixes(modules ...string) []string {
	prefixes := make([]string, 0, len(modules))
	for _, module := range modules {
		prefixes = append(prefixes, path.Clean("/"+module))
	}
	return prefixes
}

// firstUnder returns the first repository-relative file inside one of the
// prefixes, or nothing.
func firstUnder(files, prefixes []string) string {
	for _, file := range files {
		rooted := path.Clean("/" + file)
		for _, prefix := range prefixes {
			if rooted == prefix || strings.HasPrefix(rooted, prefix+"/") {
				return file
			}
		}
	}
	return ""
}

// pathsChangedBetween lists the files that differ between two revisions,
// once per poll.
func (s *Server) pathsChangedBetween(ctx context.Context, git provider.Provider, repo provider.Repository, base, head string) ([]string, error) {
	key := repo.String() + "#" + base + "..." + head
	if cached, ok := s.compares[key]; ok {
		return cached.files, cached.err
	}
	files, err := git.ChangedPaths(ctx, repo, base, head)
	if s.compares != nil {
		s.compares[key] = changedPaths{files: files, err: err}
	}
	return files, err
}

// The list endpoint can omit mergeability until the provider resolves the PR individually.
func (s *Server) resolveMerge(ctx context.Context, git provider.Provider, pr provider.PullRequest) (provider.PullRequest, error) {
	if pr.MergeRef == "" || pr.MergeSha != "" || pr.Conflicting {
		return pr, nil
	}
	if cached, ok := s.merges[pr]; ok {
		return cached.pr, cached.err
	}
	fresh, err := git.GetPullRequest(ctx, pr.Repository, pr.Number)
	if s.merges != nil && pr.Link != "" {
		s.merges[pr] = mergeResult{fresh, err}
	}
	return fresh, err
}

func (s *Server) scopedPlanSpec(ctx context.Context, original *infrav1.Terraform, git provider.Provider, pr provider.PullRequest, render *prRender) (*infrav1.TerraformSpec, error) {
	if render != nil && render.terraform == nil {
		return nil, nil
	}
	inScope, err := s.pullRequestInScope(ctx, original, git, pr, render)
	if err != nil || !inScope {
		return nil, err
	}
	if render == nil {
		return &original.Spec, nil
	}
	spec := plannedSpec(original.Spec, render.terraform.Spec)
	return &spec, nil
}

// commentConflict tells the pull request once per head that it is not planned
// while it conflicts with its base.
func (s *Server) commentConflict(ctx context.Context, gitProvider provider.Provider, pr provider.PullRequest) {
	body := fmt.Sprintf("This pull request conflicts with `%s` at %s, so it is not planned. Resolve the conflicts and the plan will run.", pr.BaseBranch, shortSha(pr.HeadSha))
	comments, err := gitProvider.GetLastComments(ctx, pr, time.Time{})
	if err != nil {
		s.log.Error(err, "unable to list pull request comments", "PR ID", pr.Number)
		return
	}
	for _, comment := range comments {
		if comment != nil && strings.Contains(comment.Body, body) {
			return
		}
	}
	if _, err := gitProvider.AddCommentToPullRequest(ctx, pr, []byte(body)); err != nil {
		s.log.Error(err, "failed to add comment to pull request", "PR ID", pr.Number)
	}
}

func shortSha(sha string) string {
	if len(sha) > 7 {
		return sha[:7]
	}
	return sha
}

// commandSince is the time after which a "!replan" or "!ack" comment counts
// for a plan copy: a comment that predates the copy, its last plan, or a
// replan or acknowledgement already acted on has been handled, or never
// applied to it.
func commandSince(tf *infrav1.Terraform) time.Time {
	since := tf.CreationTimestamp.Time
	if t := tf.Status.LastPlanAt; t != nil && t.After(since) {
		since = t.Time
	}
	for _, key := range []string{meta.ReconcileRequestAnnotation, bpconfig.AnnotationAcknowledgedAt} {
		if t, err := time.Parse(time.RFC3339Nano, tf.Annotations[key]); err == nil && t.After(since) {
			since = t
		}
	}
	return since
}

func (s *Server) reconcile(ctx context.Context, original *infrav1.Terraform, source *sourcev1.GitRepository, prs []provider.PullRequest, gitProvider provider.Provider) error {
	copies, err := s.listTerraformObjects(ctx, original.Namespace, map[string]string{
		bpconfig.LabelKey: bpconfig.LabelValue, bpconfig.LabelPrimaryResourceKey: original.Name,
	})
	if err != nil {
		return fmt.Errorf("listing plan copies: %w", err)
	}
	remaining := map[string]*infrav1.Terraform{}
	for _, tf := range copies {
		remaining[tf.Labels[bpconfig.LabelPRIDKey]] = tf
	}
	open := map[string]bool{}
	reports, sticky := gitProvider.(provider.ReportProvider)
	var errs []error
	for _, pr := range prs {
		if pr.Closed {
			continue
		}
		id := strconv.Itoa(pr.Number)
		open[id] = true
		tf := remaining[id]
		delete(remaining, id)
		if tf != nil && !tf.DeletionTimestamp.IsZero() {
			_, err = s.deleteTerraformAndSource(ctx, tf)
		} else if sticky {
			err = s.planStack(ctx, original, source, tf, pr, id, gitProvider, reports)
		} else {
			err = s.reconcileBranch(ctx, original, source, tf, pr, id, gitProvider)
		}
		if err != nil {
			errs = append(errs, fmt.Errorf("PR %s stack %s: %w", id, original.Name, err))
		}
	}
	for _, tf := range remaining {
		_, err := s.deleteTerraformAndSource(ctx, tf)
		errs = append(errs, err)
	}
	errs = append(errs, s.finishRetiringSources(ctx, original, source.Namespace))
	errs = append(errs, s.deleteStaleRenderSources(ctx, source.Namespace, source.Spec.URL, open))
	return errors.Join(errs...)
}

func (s *Server) reconcileBranch(ctx context.Context, original *infrav1.Terraform, source *sourcev1.GitRepository, tf *infrav1.Terraform, pr provider.PullRequest, id string, gitProvider provider.Provider) error {
	fresh, err := s.resolveMerge(ctx, gitProvider, pr)
	if err != nil {
		s.log.Error(err, "unable to refresh the pull request", "PR ID", id)
	} else {
		pr = fresh
	}
	if pr.Conflicting {
		s.commentConflict(ctx, gitProvider, pr)
	} else {
		render, err := s.render(ctx, original, source, pr, id)
		if errors.Is(err, errRenderPending) {
			if tf != nil {
				return s.handlePlanCommand(ctx, tf, pr, gitProvider)
			}
			return nil
		}
		if err != nil {
			s.log.Error(err, "unable to render the pull request, planning the in-cluster object", "PR ID", id)
			render = nil
		}
		spec, err := s.scopedPlanSpec(ctx, original, gitProvider, pr, render)
		if err != nil {
			return err
		}
		if spec != nil {
			tf, err = s.reconcileTerraform(ctx, original, *spec, source, pr, id, "", s.branchPollingInterval)
			if err != nil {
				return err
			}
			if tf == nil {
				return nil
			}
			return s.handlePlanCommand(ctx, tf, pr, gitProvider)
		}
	}
	if tf != nil {
		_, err := s.deleteTerraformAndSource(ctx, tf)
		return err
	}
	return nil
}

func (s *Server) handlePlanCommand(ctx context.Context, tf *infrav1.Terraform, pr provider.PullRequest, gitProvider provider.Provider) error {
	comments, err := gitProvider.GetLastComments(ctx, pr, commandSince(tf))
	if err != nil {
		return err
	}
	for _, comment := range comments {
		if comment == nil {
			continue
		}
		name := tf.Labels[bpconfig.LabelPrimaryResourceKey]
		if strings.Contains(comment.Body, "!replan") {
			placeholder, err := gitProvider.AddCommentToPullRequest(ctx, pr, []byte(fmt.Sprintf("Planning `%s` in progress...", name)))
			if err != nil {
				return err
			}
			return s.replanTerraform(ctx, tf, placeholder.ID)
		}
		if strings.Contains(comment.Body, "!ack") {
			if err := s.acknowledgeTerraform(ctx, tf, pr.HeadSha); err != nil {
				return err
			}
			body := fmt.Sprintf("Acknowledged: `%s` will not be planned again until this pull request changes. Comment `!replan` to plan it now.", name)
			_, err := gitProvider.AddCommentToPullRequest(ctx, pr, []byte(body))
			return err
		}
	}
	return nil
}

func (s *Server) replanTerraform(ctx context.Context, object *infrav1.Terraform, commentId int) error {
	terraform := &infrav1.Terraform{}
	// TODO use better namespaced name
	if err := s.clusterClient.Get(ctx, types.NamespacedName{Name: object.Name, Namespace: object.Namespace}, terraform); err != nil {
		return fmt.Errorf("failed to get terraform resource: %s", err)
	}
	patch := client.MergeFrom(terraform.DeepCopy())

	// clear the pending plan
	apimeta.SetStatusCondition(&terraform.Status.Conditions, metav1.Condition{
		Type:    meta.ReadyCondition,
		Status:  metav1.ConditionFalse,
		Reason:  "ReplanRequested",
		Message: "Replan requested",
	})

	terraform.Status.Plan.Pending = ""
	terraform.Status.LastPlannedRevision = ""
	terraform.Status.LastAttemptedRevision = ""
	statusOpts := &client.SubResourcePatchOptions{
		PatchOptions: client.PatchOptions{
			FieldManager: "tf-controller",
		},
	}
	if err := s.clusterClient.Status().Patch(ctx, terraform, patch, statusOpts); err != nil {
		return fmt.Errorf("failed to patch status of the terraform resource: %w", err)
	}

	// trigger a new reconcile
	if ann := terraform.GetAnnotations(); ann == nil {
		terraform.SetAnnotations(map[string]string{
			meta.ReconcileRequestAnnotation: time.Now().Format(time.RFC3339Nano),
			bpconfig.AnnotationCommentIDKey: strconv.Itoa(commentId),
		})
	} else {
		ann[meta.ReconcileRequestAnnotation] = time.Now().Format(time.RFC3339Nano)
		ann[bpconfig.AnnotationCommentIDKey] = strconv.Itoa(commentId)
		// The replan runs against the same revision, so an error already
		// reported for it would otherwise suppress the comment for this run.
		delete(ann, bpconfig.AnnotationErrorRevision)
		delete(ann, bpconfig.AnnotationAcknowledgedRevision)
		delete(ann, bpconfig.AnnotationAcknowledgedAt)
		terraform.SetAnnotations(ann)
	}
	terraform.Spec.Suspend = false

	return s.clusterClient.Patch(ctx, terraform, patch)
}

// acknowledgeTerraform suspends a plan copy at the pull request head, so a
// failure that needs new commits stops being retried and alerted on until
// the head moves, or until a "!replan".
func (s *Server) acknowledgeTerraform(ctx context.Context, object *infrav1.Terraform, headSha string) error {
	if headSha == "" {
		return errors.New("pull request has no head revision")
	}
	terraform := &infrav1.Terraform{}
	if err := s.clusterClient.Get(ctx, types.NamespacedName{Name: object.Name, Namespace: object.Namespace}, terraform); err != nil {
		return fmt.Errorf("failed to get terraform resource: %w", err)
	}
	patch := client.MergeFrom(terraform.DeepCopy())

	metav1.SetMetaDataAnnotation(&terraform.ObjectMeta, bpconfig.AnnotationAcknowledgedRevision, headSha)
	metav1.SetMetaDataAnnotation(&terraform.ObjectMeta, bpconfig.AnnotationAcknowledgedAt, time.Now().Format(time.RFC3339Nano))
	terraform.Spec.Suspend = true

	return s.clusterClient.Patch(ctx, terraform, patch)
}

func (s *Server) isNamespaceAllowed(name string) bool {
	if len(s.allowedNamespaces) == 0 {
		return true
	}

	return slices.Contains(s.allowedNamespaces, name)
}
