package polling

import (
	"context"
	"testing"
	"time"

	infrav1 "github.com/flux-iac/tofu-controller/api/v1alpha2"
	"github.com/flux-iac/tofu-controller/internal/git/provider"
	"github.com/flux-iac/tofu-controller/internal/git/provider/providerfakes"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	"github.com/onsi/gomega"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func TestCleanupResumesAfterPlanFinalization(t *testing.T) {
	g := gomega.NewWithT(t)
	ctx := t.Context()
	stackNS, sourceNS := newNamespace(t, g), newNamespace(t, g)
	source := &sourcev1.GitRepository{ObjectMeta: metav1.ObjectMeta{Name: "release", Namespace: sourceNS.Name}, Spec: sourcev1.GitRepositorySpec{URL: "https://github.com/example/fleet"}}
	g.Expect(k8sClient.Create(ctx, source)).To(gomega.Succeed())
	stack := &infrav1.Terraform{ObjectMeta: metav1.ObjectMeta{Name: "database", Namespace: stackNS.Name}, Spec: infrav1.TerraformSpec{SourceRef: infrav1.CrossNamespaceSourceReference{Kind: "GitRepository", Name: source.Name, Namespace: source.Namespace}}}
	g.Expect(k8sClient.Create(ctx, stack)).To(gomega.Succeed())
	pr := provider.PullRequest{Number: 1, HeadBranch: "change"}
	git := &providerfakes.FakeProvider{}
	server, err := New(WithClusterClient(k8sClient))
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(server.reconcile(ctx, stack, source, []provider.PullRequest{pr}, git)).To(gomega.Succeed())
	tf := planCopies(t, g, stackNS.Name, stack.Name)["1"]
	tf.Finalizers = []string{"test.example.com/hold"}
	tf.Spec.Suspend = true
	g.Expect(k8sClient.Update(ctx, tf)).To(gomega.Succeed())
	src, err := server.getSource(ctx, tf)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	srcKey := client.ObjectKeyFromObject(src)
	// Keep the finalizer installed throughout the poll. A blocking reconciler
	// would exhaust this deadline waiting for the copy to disappear.
	pass, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	g.Expect(server.reconcile(pass, stack, source, nil, git)).To(gomega.Succeed())
	g.Expect(k8sClient.Get(ctx, srcKey, src)).To(gomega.Succeed())
	g.Expect(src.Labels[retiringStackLabel]).NotTo(gomega.BeEmpty())
	g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(tf), tf)).To(gomega.Succeed())
	g.Expect(tf.DeletionTimestamp).NotTo(gomega.BeNil())
	g.Expect(tf.Spec.Suspend).To(gomega.BeFalse())

	tf.Finalizers = nil
	g.Expect(k8sClient.Update(ctx, tf)).To(gomega.Succeed())
	g.Expect(apierrors.IsNotFound(k8sClient.Get(ctx, client.ObjectKeyFromObject(tf), tf))).To(gomega.BeTrue())
	restarted, err := New(WithClusterClient(k8sClient))
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(restarted.reconcile(ctx, stack, source, nil, git)).To(gomega.Succeed())
	g.Expect(apierrors.IsNotFound(k8sClient.Get(ctx, srcKey, src))).To(gomega.BeTrue())
	g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(source), source)).To(gomega.Succeed())
}
