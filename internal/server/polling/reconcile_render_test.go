package polling

import (
	"context"
	"errors"
	"testing"

	"github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	infrav1 "github.com/flux-iac/tofu-controller/api/v1alpha2"
	bpconfig "github.com/flux-iac/tofu-controller/internal/config"
	"github.com/flux-iac/tofu-controller/internal/git/provider"
	"github.com/flux-iac/tofu-controller/internal/git/provider/providerfakes"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
)

// The plan copy is built from what the pull request would apply, so a
// pull request that only changes the manifest is planned with its inputs.
func Test_reconcile_plansRenderedSpec(t *testing.T) {
	g := gomega.NewWithT(t)
	ns := newNamespace(t, g)
	ctx := t.Context()

	source := &sourcev1.GitRepository{
		ObjectMeta: metav1.ObjectMeta{Name: "release", Namespace: ns.Name},
		Spec: sourcev1.GitRepositorySpec{
			URL:       "https://github.com/tf-controller/helloworld",
			Reference: &sourcev1.GitRepositoryRef{Tag: "v1"},
		},
	}
	expectToSucceed(t, g, k8sClient.Create(ctx, source))

	original := &infrav1.Terraform{
		ObjectMeta: metav1.ObjectMeta{Name: "stack", Namespace: ns.Name},
		Spec: infrav1.TerraformSpec{
			Path:          "./tofu/modules/stack",
			SourceRef:     infrav1.CrossNamespaceSourceReference{Name: source.Name, Kind: "GitRepository"},
			BranchPlanner: &infrav1.BranchPlanner{EnablePathScope: true},
			Vars:          []infrav1.Variable{{Name: "environment", Value: &apiextensionsv1.JSON{Raw: []byte(`"live"`)}}},
		},
	}
	expectToSucceed(t, g, k8sClient.Create(ctx, original))

	repo := provider.Repository{Org: "org", Name: "repo"}
	prs := []provider.PullRequest{
		{Repository: repo, Number: 1, HeadBranch: "manifest-change", HeadSha: "aaa"},
		{Repository: repo, Number: 2, HeadBranch: "pending", HeadSha: "bbb"},
		{Repository: repo, Number: 3, HeadBranch: "removes-stack", HeadSha: "ccc"},
		{Repository: repo, Number: 4, HeadBranch: "unrelated", HeadSha: "ddd"},
	}

	gitProvider := &providerfakes.FakeProvider{}
	gitProvider.ListPullRequestChangesCalls(func(_ context.Context, pr provider.PullRequest) ([]provider.Change, error) {
		if pr.Number == 4 {
			return []provider.Change{{Path: "docs/readme.md"}}, nil
		}
		return []provider.Change{{Path: "infrastructure/prod/stack.yaml"}}, nil
	})

	rendered := original.DeepCopy()
	rendered.Spec.Vars = []infrav1.Variable{{Name: "environment", Value: &apiextensionsv1.JSON{Raw: []byte(`"from-pull-request"`)}}}
	rendered.Spec.ServiceAccountName = "kustomize-controller"
	pending := map[string]bool{"2": true}

	server, err := New(WithClusterClient(k8sClient))
	g.Expect(err).NotTo(gomega.HaveOccurred())
	server.render = func(_ context.Context, _ *infrav1.Terraform, _ *sourcev1.GitRepository, pr provider.PullRequest, prID string) (*prRender, error) {
		switch {
		case pending[prID]:
			return nil, errRenderPending
		case pr.Number == 3:
			return &prRender{changed: true}, nil
		case pr.Number == 4:
			return &prRender{terraform: original.DeepCopy()}, nil
		default:
			return &prRender{terraform: rendered.DeepCopy(), changed: true}, nil
		}
	}

	expectToSucceed(t, g, server.reconcile(ctx, original, source, prs, gitProvider))

	copies := planCopies(t, g, ns.Name, original.Name)
	g.Expect(copies).To(gomega.HaveLen(1), "only the manifest change is planned: #2 waits, #3 removes the stack, #4 renders the stack as it is")
	pr1 := copies["1"]
	g.Expect(pr1).NotTo(gomega.BeNil())
	g.Expect(pr1.Spec.Vars).To(gomega.HaveLen(1))
	g.Expect(string(pr1.Spec.Vars[0].Value.Raw)).To(gomega.Equal(`"from-pull-request"`))
	g.Expect(pr1.Spec.PlanOnly).To(gomega.BeTrue())
	g.Expect(pr1.Spec.ServiceAccountName).To(gomega.Equal(original.Spec.ServiceAccountName), "the runner identity stays as merged")
	g.Expect(pr1.Spec.Plan).NotTo(gomega.BeNil())
	g.Expect(*pr1.Spec.Plan.Lock).To(gomega.BeFalse(), "plan copies never hold the stack's state lock")

	// While a pull request's render is pending, its existing plan copy stays.
	pending["1"] = true
	expectToSucceed(t, g, server.reconcile(ctx, original, source, prs, gitProvider))
	g.Expect(planCopies(t, g, ns.Name, original.Name)).To(gomega.HaveKey("1"))

	server.render = func(context.Context, *infrav1.Terraform, *sourcev1.GitRepository, provider.PullRequest, string) (*prRender, error) {
		return nil, nil
	}
	unavailable := errors.New("changed files temporarily unavailable")
	gitProvider.ListPullRequestChangesReturns(nil, unavailable)
	err = server.reconcile(ctx, original, source, prs, gitProvider)
	g.Expect(errors.Is(err, unavailable)).To(gomega.BeTrue())
	g.Expect(planCopies(t, g, ns.Name, original.Name)["1"].UID).To(gomega.Equal(pr1.UID))
}

func planCopies(t *testing.T, g gomega.Gomega, namespace, primary string) map[string]*infrav1.Terraform {
	t.Helper()
	list := &infrav1.TerraformList{}
	expectToSucceed(t, g, k8sClient.List(t.Context(), list, client.InNamespace(namespace), client.MatchingLabels{
		bpconfig.LabelKey:                bpconfig.LabelValue,
		bpconfig.LabelPrimaryResourceKey: primary,
	}))
	out := map[string]*infrav1.Terraform{}
	for i := range list.Items {
		out[list.Items[i].Labels[bpconfig.LabelPRIDKey]] = &list.Items[i]
	}
	return out
}

func TestPollSharesGitReadsAcrossStacks(t *testing.T) {
	g := gomega.NewWithT(t)
	ctx := t.Context()
	ns := newNamespace(t, g)
	source := &sourcev1.GitRepository{ObjectMeta: metav1.ObjectMeta{Name: "release", Namespace: ns.Name}, Spec: sourcev1.GitRepositorySpec{URL: "https://github.com/example/fleet"}}
	g.Expect(k8sClient.Create(ctx, source)).To(gomega.Succeed())
	git := &providerfakes.FakeProvider{}
	pr := provider.PullRequest{Number: 4, HeadBranch: "feature", Link: "https://github.com/example/fleet/pull/4", MergeRef: "refs/pull/4/merge"}
	git.ListPullRequestsReturns([]provider.PullRequest{pr}, nil)
	git.GetPullRequestReturns(pr, nil)
	git.ListPullRequestChangesReturns([]provider.Change{{Path: "modules/a/main.tf"}}, nil)
	s, err := New(WithClusterClient(k8sClient), WithCustomProviderURLParserFn(func(string, ...provider.ProviderOption) (provider.Provider, provider.Repository, error) {
		return git, provider.Repository{Org: "example", Name: "fleet"}, nil
	}))
	g.Expect(err).NotTo(gomega.HaveOccurred())
	var stacks []*infrav1.Terraform
	for _, name := range []string{"a", "b"} {
		tf := &infrav1.Terraform{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns.Name}, Spec: infrav1.TerraformSpec{Path: "modules/" + name, SourceRef: infrav1.CrossNamespaceSourceReference{Kind: "GitRepository", Name: source.Name}, BranchPlanner: &infrav1.BranchPlanner{EnablePathScope: true}}}
		g.Expect(k8sClient.Create(ctx, tf)).To(gomega.Succeed())
		stacks = append(stacks, tf)
	}
	poll := func() {
		s.beginPoll()
		for _, tf := range stacks {
			g.Expect(s.poll(ctx, client.ObjectKeyFromObject(tf), &corev1.Secret{Data: map[string][]byte{"token": []byte("test")}})).To(gomega.Succeed())
		}
	}
	poll()
	g.Expect(git.ListPullRequestsCallCount()).To(gomega.Equal(1))
	g.Expect(git.GetPullRequestCallCount()).To(gomega.Equal(1))
	g.Expect(git.ListPullRequestChangesCallCount()).To(gomega.Equal(1))
	g.Expect(planCopies(t, g, ns.Name, "a")).To(gomega.HaveKey("4"))
	g.Expect(planCopies(t, g, ns.Name, "b")).To(gomega.BeEmpty())
	git.ListPullRequestChangesReturns([]provider.Change{{Path: "modules/b/main.tf"}}, nil)
	poll()
	g.Expect(git.ListPullRequestsCallCount()).To(gomega.Equal(2))
	g.Expect(git.GetPullRequestCallCount()).To(gomega.Equal(2))
	g.Expect(git.ListPullRequestChangesCallCount()).To(gomega.Equal(2))
	g.Expect(planCopies(t, g, ns.Name, "b")).To(gomega.HaveKey("4"))
}
