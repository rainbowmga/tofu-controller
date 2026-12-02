package polling

import (
	"context"
	"errors"
	"strings"
	"testing"

	infrav1 "github.com/flux-iac/tofu-controller/api/v1alpha2"
	"github.com/flux-iac/tofu-controller/internal/config"
	"github.com/flux-iac/tofu-controller/internal/git/provider"
	"github.com/flux-iac/tofu-controller/internal/git/provider/providerfakes"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	"github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

type reportGit struct {
	providerfakes.FakeProvider
	thread         provider.PlannerThread
	creates, edits int
	fail           bool
}

func (f *reportGit) PlannerThread(context.Context, provider.PullRequest) (provider.PlannerThread, error) {
	return f.thread, nil
}
func (f *reportGit) WritePlannerReport(_ context.Context, _ provider.PullRequest, id int, body string) (int, error) {
	if f.fail {
		return 0, errors.New("transient write failure")
	}
	if id == 0 {
		f.creates++
		id = 5850000001
	} else {
		f.edits++
	}
	f.thread.Report = &provider.Comment{ID: id, Body: body}
	return id, nil
}

func TestGitHubOneReportAndExplicitReplan(t *testing.T) {
	g := gomega.NewWithT(t)
	ctx := t.Context()
	ns := newNamespace(t, g)
	src := &sourcev1.GitRepository{ObjectMeta: metav1.ObjectMeta{Name: "repo", Namespace: ns.Name}, Spec: sourcev1.GitRepositorySpec{URL: "https://github.com/example/fleet"}}
	g.Expect(k8sClient.Create(ctx, src)).To(gomega.Succeed())
	git := &reportGit{}
	pr := provider.PullRequest{Number: 8, HeadBranch: "feature", HeadSha: "abc", BaseSha: "def"}
	stacks := []*infrav1.Terraform{}
	for _, name := range []string{"database", "cluster"} {
		tf := &infrav1.Terraform{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns.Name}, Spec: infrav1.TerraformSpec{SourceRef: infrav1.CrossNamespaceSourceReference{Kind: "GitRepository", Name: "repo"}}}
		g.Expect(k8sClient.Create(ctx, tf)).To(gomega.Succeed())
		stacks = append(stacks, tf)
	}
	s, err := New(WithClusterClient(k8sClient))
	g.Expect(err).NotTo(gomega.HaveOccurred())
	renders := 0
	s.render = func(context.Context, *infrav1.Terraform, *sourcev1.GitRepository, provider.PullRequest, string) (*prRender, error) {
		renders++
		return nil, nil
	}
	poll := func() {
		t.Helper()
		s.threads = map[string]provider.PlannerThread{}
		for _, stack := range stacks {
			g.Expect(s.reconcile(ctx, stack, src, []provider.PullRequest{pr}, git)).To(gomega.Succeed())
		}
	}
	get := func(idx int) *infrav1.Terraform { return planCopies(t, g, ns.Name, stacks[idx].Name)["8"] }
	poll()
	g.Expect(git.creates).To(gomega.Equal(1))
	g.Expect(renders).To(gomega.Equal(2))
	old := get(0)
	g.Expect(old.Spec.PlanOnly).To(gomega.BeTrue())
	planSource, err := s.getSource(ctx, old)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(planSource.Spec.Reference.Commit).To(gomega.Equal(pr.HeadSha))
	old.Status.Conditions = []metav1.Condition{{Type: "Ready", Status: "False", Reason: infrav1.TFExecPlanFailedReason, Message: "failed to initialize", LastTransitionTime: metav1.Now()}}
	g.Expect(k8sClient.Status().Update(ctx, old)).To(gomega.Succeed())
	git.fail = true
	g.Expect(s.reconcile(ctx, stacks[0], src, []provider.PullRequest{pr}, git)).To(gomega.HaveOccurred())
	g.Expect(get(0).Spec.Suspend).To(gomega.BeTrue())
	git.fail = false
	poll()
	g.Expect(get(0).Spec.Suspend).To(gomega.BeTrue())
	g.Expect(git.thread.Report.Body).To(gomega.ContainSubstring("failed to initialize"))
	g.Expect(git.thread.Report.Body).To(gomega.ContainSubstring(stacks[1].Name))
	pr.BaseSha = "new-base"
	poll()
	g.Expect(get(1).Spec.Suspend).To(gomega.BeTrue())
	g.Expect(git.thread.Report.Body).To(gomega.ContainSubstring("**STALE"))
	g.Expect(git.thread.Report.Body).To(gomega.ContainSubstring("failed to initialize"))
	edits := git.edits
	pr.HeadSha = "new-head"
	poll()
	g.Expect(git.edits).To(gomega.Equal(edits))
	g.Expect(renders).To(gomega.Equal(2))
	git.thread.Command = "!replan"
	git.thread.CommandID = 5850000002
	poll()
	g.Expect(get(0).UID).NotTo(gomega.Equal(old.UID))
	g.Expect(get(0).Annotations[config.AnnotationReportRun]).To(gomega.ContainSubstring(pr.HeadSha))
	g.Expect(get(1).Spec.Suspend).To(gomega.BeFalse())
	g.Expect(git.thread.Report.Body).NotTo(gomega.ContainSubstring("**STALE"))
	poll()
	g.Expect(renders).To(gomega.Equal(4))
	g.Expect(git.creates).To(gomega.Equal(1))
	success := get(1)
	success.Status.LastPlannedRevision = "feature@sha1:" + pr.HeadSha
	now := metav1.Now()
	success.Status.LastPlanAt = &now
	success.Status.Conditions = []metav1.Condition{{Type: "Ready", Status: "True", Reason: infrav1.PlannedNoChangesReason, LastTransitionTime: now}}
	g.Expect(k8sClient.Status().Update(ctx, success)).To(gomega.Succeed())
	poll()
	g.Expect(get(1).Spec.Suspend).To(gomega.BeTrue())
	g.Expect(git.thread.Report.Body).To(gomega.ContainSubstring("No changes"))
	pr.HeadSha = "another-head"
	poll()
	g.Expect(git.thread.Report.Body).To(gomega.ContainSubstring("**STALE"))
	pr.Closed = true
	poll()
	g.Expect(get(0)).To(gomega.BeNil())
	g.Expect(get(1)).To(gomega.BeNil())
}

func TestPlanReportRoundTrip(t *testing.T) {
	r := planReport{reportRevision: reportRevision{Head: "a", Base: "b"}, sections: map[string]string{}}
	r.section("ns/a", strings.Repeat("界", 30000))
	r.section("ns/b", "plan includes <!-- stack: injected -->")
	body := r.body()
	if len(body) > 65536 {
		t.Fatal("report exceeds comment limit")
	}
	again, err := parseReport(body)
	if err != nil || again.body() != body || len(again.sections) != 2 {
		t.Fatalf("report did not round trip: %v", err)
	}
}

func TestConflictedAndLegacyReportsRequireNewCommand(t *testing.T) {
	g := gomega.NewWithT(t)
	git := &reportGit{}
	pr := provider.PullRequest{HeadSha: "head", BaseSha: "base"}
	s := &Server{}
	r, replan, err := s.reportForPoll(t.Context(), git, pr, git.thread, true)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(replan).To(gomega.BeFalse())
	g.Expect(r.Paused).NotTo(gomega.BeEmpty())
	git.thread.Report = &provider.Comment{ID: 100, Body: r.body()}
	git.thread.CommandID = 101
	git.thread.Command = "!replan"
	pr.Conflicting = true
	r, replan, err = s.reportForPoll(t.Context(), git, pr, git.thread, true)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(replan).To(gomega.BeFalse())
	g.Expect(r.Paused).To(gomega.ContainSubstring("conflicts"))
	git.thread.Report.Body = r.body()
	pr.Conflicting = false
	r, replan, err = s.reportForPoll(t.Context(), git, pr, git.thread, false)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(replan).To(gomega.BeFalse())
	g.Expect(r.Paused).NotTo(gomega.BeEmpty())
	git.thread.CommandID++
	r, replan, err = s.reportForPoll(t.Context(), git, pr, git.thread, false)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(replan).To(gomega.BeTrue())
	g.Expect(r.Paused).To(gomega.BeEmpty())
}
