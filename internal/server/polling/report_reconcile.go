package polling

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"

	infrav1 "github.com/flux-iac/tofu-controller/api/v1alpha2"
	"github.com/flux-iac/tofu-controller/internal/config"
	"github.com/flux-iac/tofu-controller/internal/git/provider"
	branchplanner "github.com/flux-iac/tofu-controller/internal/informer/branch-planner"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func (s *Server) reconcileReports(ctx context.Context, original *infrav1.Terraform, source *sourcev1.GitRepository, prs []provider.PullRequest, git provider.Provider, reports provider.ReportProvider) error {
	copies, err := s.listTerraformObjects(ctx, original.Namespace, map[string]string{config.LabelKey: config.LabelValue, config.LabelPrimaryResourceKey: original.Name})
	if err != nil {
		return err
	}
	byPR := map[string]*infrav1.Terraform{}
	for _, tf := range copies {
		byPR[tf.Labels[config.LabelPRIDKey]] = tf
	}
	open := map[string]bool{}
	var errs []error
	for _, pr := range prs {
		if pr.Closed {
			continue
		}
		id := strconv.Itoa(pr.Number)
		open[id] = true
		if err := s.planStack(ctx, original, source, byPR[id], pr, id, git, reports); err != nil {
			errs = append(errs, fmt.Errorf("PR %s stack %s: %w", id, original.Name, err))
		}
	}
	for id, tf := range byPR {
		if !open[id] {
			errs = append(errs, s.deleteTerraformAndSource(ctx, tf))
		}
	}
	errs = append(errs, s.deleteStaleRenderSources(ctx, source.Namespace, source.Spec.URL, open))
	return errors.Join(errs...)
}

func (s *Server) planStack(ctx context.Context, original *infrav1.Terraform, source *sourcev1.GitRepository, copy *infrav1.Terraform, pr provider.PullRequest, id string, git provider.Provider, reports provider.ReportProvider) error {
	if pr.HeadSha == "" || pr.BaseSha == "" {
		return errors.New("pull request is missing its head or base revision")
	}
	cacheKey := pr.Link
	if cacheKey == "" {
		cacheKey = source.Spec.URL + "#" + id
	}
	thread, cached := s.threads[cacheKey]
	if !cached {
		var err error
		thread, err = reports.PlannerThread(ctx, pr)
		if err != nil {
			return err
		}
		if s.threads != nil {
			s.threads[cacheKey] = thread
		}
	}
	r, replanning, err := reportForPoll(ctx, git, pr, thread, copy != nil && (thread.Report == nil || copy.Annotations[config.AnnotationReportRun] == ""))
	if err != nil {
		return err
	}
	reportID := 0
	if thread.Report != nil {
		reportID = thread.Report.ID
	}
	save := func() error {
		body := r.body()
		if thread.Report != nil && thread.Report.Body == body {
			return nil
		}
		newID, err := reports.WritePlannerReport(ctx, pr, reportID, body)
		if err != nil {
			delete(s.threads, cacheKey)
			return err
		}
		reportID = newID
		thread.Report = &provider.Comment{ID: newID, Body: body}
		if s.threads != nil {
			s.threads[cacheKey] = thread
		}
		return nil
	}

	key := original.Namespace + "/" + original.Name
	run := fmt.Sprintf("%s/%s/%d", r.Head, r.Base, r.Command)
	if r.Paused != "" {
		if copy != nil {
			if err := s.suspendCopy(ctx, copy); err != nil {
				return err
			}
			if r.pending(key) {
				status := "Paused before the result was reported."
				if copy.Annotations[config.AnnotationReportRun] == run {
					body, done, err := s.reportResult(ctx, copy, r.Head)
					if err != nil {
						return err
					}
					if done {
						status = body
					}
				}
				r.section(key, status)
			}
		}
		return save()
	}
	if copy != nil && copy.Annotations[config.AnnotationReportRun] != run {
		// Stop the old runner even if GitHub cannot accept the report update.
		if err := s.suspendCopy(ctx, copy); err != nil {
			return err
		}
		if err := save(); err != nil {
			return err
		}
		if err := s.deleteTerraformAndSource(ctx, copy); err != nil {
			return err
		}
		copy = nil
	}
	if copy != nil {
		if copy.Spec.Suspend && r.sections[key] != "" && !r.pending(key) {
			return nil
		}
		body, done, err := s.reportResult(ctx, copy, pr.HeadSha)
		if err != nil || !done {
			return err
		}
		if err := s.suspendCopy(ctx, copy); err != nil {
			return err
		}
		r.section(key, body)
		return save()
	}

	if r.sections[key] != "" && !r.pending(key) {
		return nil
	}
	// Persist a replan before waiting for a render, including when this stack
	// has left scope. Other stacks must observe the same request.
	if replanning {
		if err := save(); err != nil {
			return err
		}
	}
	render, err := s.render(ctx, original, source, pr, id)
	if errors.Is(err, errRenderPending) {
		return nil
	}
	if err != nil {
		return err
	}
	if render != nil && render.terraform == nil || !s.pullRequestInScope(ctx, original, git, pr, render) {
		return nil
	}
	if reportID == 0 {
		r.Behind, err = git.CommitsBehindBase(ctx, pr)
		if err != nil {
			return err
		}
	}
	spec := original.Spec
	if render != nil {
		spec = plannedSpec(spec, render.terraform.Spec)
	}
	r.section(key, pendingStatus)
	if err := save(); err != nil {
		return err
	}
	return s.reconcileTerraform(ctx, original, spec, source, pr, id, run, s.branchPollingInterval)
}

func (s *Server) suspendCopy(ctx context.Context, tf *infrav1.Terraform) error {
	if tf.Spec.Suspend && tf.Annotations[config.AnnotationReportRun] != "" {
		return nil
	}
	patch := client.MergeFrom(tf.DeepCopy())
	if tf.Annotations[config.AnnotationReportRun] == "" {
		if tf.Annotations == nil {
			tf.Annotations = map[string]string{}
		}
		tf.Annotations[config.AnnotationReportRun] = "legacy"
	}
	tf.Spec.Suspend = true
	return s.clusterClient.Patch(ctx, tf, patch)
}

func (s *Server) reportResult(ctx context.Context, tf *infrav1.Terraform, head string) (string, bool, error) {
	for _, c := range tf.Status.Conditions {
		switch c.Reason {
		case infrav1.TFExecInitFailedReason, infrav1.TFExecPlanFailedReason, infrav1.PostPlanningWebhookFailedReason, infrav1.RetryLimitReachedReason:
			return "**Plan failed** · Comment `!replan` to retry.\n\n```\n" + c.Message + "\n```", true, nil
		}
	}
	if tf.Status.LastPlanAt == nil || !strings.HasSuffix(tf.Status.LastPlannedRevision, head) {
		return "", false, nil
	}
	for _, c := range tf.Status.Conditions {
		if c.Reason == infrav1.PlannedNoChangesReason {
			return "No changes.", true, nil
		}
	}
	output, err := branchplanner.ReadPlan(ctx, s.clusterClient, tf)
	return "```hcl\n" + output + "\n```", true, err
}

func reportForPoll(ctx context.Context, git provider.Provider, pr provider.PullRequest, thread provider.PlannerThread, legacy bool) (planReport, bool, error) {
	r := planReport{reportRevision: reportRevision{Head: pr.HeadSha, Base: pr.BaseSha}, sections: map[string]string{}}
	command := false
	if thread.Report != nil {
		var err error
		r, err = parseReport(thread.Report.Body)
		if err != nil {
			return r, false, err
		}
		command = thread.CommandID > max(r.Command, thread.Report.ID)
		if r.Paused == "" && (r.Head != pr.HeadSha || r.Base != pr.BaseSha) {
			r.Paused = "The PR head or base changed."
		}
	}
	if legacy && r.Command == 0 {
		r.Paused = "An existing plan predates revision tracking."
	}
	if command && thread.Command == "!ack" {
		r.Paused = "Planning was acknowledged."
		r.Command = thread.CommandID
	}
	if r.Paused != "" && !(command && thread.Command == "!replan") {
		return r, false, nil
	}
	if pr.MergeRef != "" && pr.MergeSha == "" && !pr.Conflicting {
		fresh, err := git.GetPullRequest(ctx, pr.Repository, pr.Number)
		if err != nil {
			return r, false, err
		}
		if fresh.HeadSha != pr.HeadSha || fresh.BaseSha != pr.BaseSha {
			return r, false, errors.New("PR revisions changed during polling")
		}
		pr = fresh
	}
	if pr.Conflicting {
		r.Paused = "The PR conflicts with its base. Resolve conflicts before replanning."
		r.Command = max(r.Command, thread.CommandID)
		return r, false, nil
	}
	if command && thread.Command == "!replan" {
		behind, err := git.CommitsBehindBase(ctx, pr)
		if err != nil {
			return r, false, err
		}
		r = planReport{reportRevision: reportRevision{Head: pr.HeadSha, Base: pr.BaseSha, Command: thread.CommandID, Behind: behind}, sections: map[string]string{}}
		return r, true, nil
	}
	return r, false, nil
}
