package polling

import (
	"context"
	"fmt"
	"maps"
	"strings"
	"time"

	"github.com/fluxcd/pkg/runtime/acl"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	"github.com/flux-iac/tofu-controller/internal/config"
	bpconfig "github.com/flux-iac/tofu-controller/internal/config"
	"github.com/flux-iac/tofu-controller/internal/git/provider"

	infrav1 "github.com/flux-iac/tofu-controller/api/v1alpha2"
)

func (s *Server) getTerraformObject(ctx context.Context, ref client.ObjectKey) (*infrav1.Terraform, error) {
	obj := &infrav1.Terraform{}
	if err := s.clusterClient.Get(ctx, ref, obj); err != nil {
		return nil, fmt.Errorf("unable to get Terraform: %w", err)
	}

	return obj, nil
}

func (s *Server) listTerraformObjects(ctx context.Context, namespace string, labels map[string]string) ([]*infrav1.Terraform, error) {
	tfList := &infrav1.TerraformList{}

	opts := []client.ListOption{client.InNamespace(namespace)}

	if labels != nil {
		opts = append(opts, client.MatchingLabels(labels))
	}

	if err := s.clusterClient.List(ctx, tfList, opts...); err != nil {
		return nil, fmt.Errorf("unable to list Terraform objects: %w", err)
	}

	result := make([]*infrav1.Terraform, len(tfList.Items))
	for i := range tfList.Items {
		result[i] = &tfList.Items[i]
	}

	return result, nil
}

func (s *Server) getSource(ctx context.Context, tf *infrav1.Terraform) (*sourcev1.GitRepository, error) {
	if tf.Spec.SourceRef.Kind != sourcev1.GitRepositoryKind {
		return nil, fmt.Errorf("branch based planner does not support source kind: %s", tf.Spec.SourceRef.Kind)
	}

	ref := client.ObjectKey{
		Namespace: tf.GetNamespace(),
		Name:      tf.Spec.SourceRef.Name,
	}

	if ns := tf.Spec.SourceRef.Namespace; ns != "" {
		ref.Namespace = ns
	}

	if s.noCrossNamespaceRefs && ref.Namespace != tf.GetNamespace() {
		return nil, acl.AccessDeniedError(
			fmt.Sprintf("cannot access %s/%s, cross-namespace references have been disabled", tf.Spec.SourceRef.Kind, ref),
		)
	}

	obj := &sourcev1.GitRepository{}
	if err := s.clusterClient.Get(ctx, ref, obj); err != nil {
		return nil, fmt.Errorf("unable to get Source: %w", err)
	}

	return obj, nil
}

// reconcileTerraform creates or updates the plan-only copy of originalTF for
// a pull request. spec is what the pull request would apply, which is the
// in-cluster spec when it could not be rendered.
func (s *Server) reconcileTerraform(ctx context.Context, originalTF *infrav1.Terraform, spec infrav1.TerraformSpec, originalSource *sourcev1.GitRepository, pr provider.PullRequest, prID, reportRun string, interval time.Duration) (*infrav1.Terraform, error) {
	branch := pr.HeadBranch
	tfName := config.PullRequestObjectName(originalTF.Name, prID)
	msg := fmt.Sprintf("Terraform object %s in the namespace %s", tfName, originalTF.Namespace)
	ref := planRef(pr)
	if reportRun != "" {
		ref.Commit = pr.HeadSha
	}
	source, err := s.reconcileSource(ctx, originalTF.Name, originalSource, ref, prID, interval)
	if err != nil {
		return nil, fmt.Errorf("unable to reconcile Source for %s: %w", msg, err)
	}

	if !source.DeletionTimestamp.IsZero() {
		return nil, nil
	}
	if artifact := source.GetArtifact(); reportRun != "" && artifact != nil && !strings.HasSuffix(artifact.Revision, pr.HeadSha) {
		// A recreated copy may encounter the previous run's source artifact.
		return nil, nil
	}
	tf := &infrav1.Terraform{
		ObjectMeta: metav1.ObjectMeta{
			Name:      tfName,
			Namespace: originalTF.Namespace,
		},
	}

	branchLabels := s.createLabels(originalTF.Labels, originalTF.Name, prID)
	op, err := controllerutil.CreateOrUpdate(ctx, s.clusterClient, tf, func() error {
		spec := spec.DeepCopy()

		spec.SourceRef.Name = source.Name
		spec.SourceRef.Namespace = source.Namespace

		// DestroyResourcesOnDeletion must be false, otherwise plan deletion will destroy resources
		spec.DestroyResourcesOnDeletion = false
		spec.PlanOnly = true

		// A plan copy only reads state, so it must not hold the lock the
		// stack itself needs to apply.
		lock := false
		spec.Plan = &infrav1.PlanSpec{Lock: &lock}
		spec.StoreReadablePlan = "human"

		// We don't need to examine or use the outputs of the plan
		spec.WriteOutputsToSecret = nil

		spec.ApprovePlan = ""
		spec.Force = false

		// Support branch planning for Terraform Cloud
		// By using local state and a local backend for the branch plan object
		if spec.Cloud != nil || spec.CliConfigSecretRef != nil {
			spec.Cloud = nil
			spec.CliConfigSecretRef = nil
		}

		if spec.BackendConfig == nil {
			spec.BackendConfig = &infrav1.BackendConfigSpec{
				SecretSuffix:    originalTF.Name,
				InClusterConfig: true,
			}
		}

		if reportRun != "" {
			spec.Remediation = &infrav1.Remediation{Retries: 1}
			metav1.SetMetaDataAnnotation(&tf.ObjectMeta, bpconfig.AnnotationReportRun, reportRun)
		}
		tf.Spec = *spec

		tf.SetLabels(branchLabels)

		// The Flux event recorder forwards these annotations as event
		// metadata, so alerts on a plan copy name the pull request it is for.
		metav1.SetMetaDataAnnotation(&tf.ObjectMeta, bpconfig.AnnotationEventBranch, branch)
		metav1.SetMetaDataAnnotation(&tf.ObjectMeta, bpconfig.AnnotationEventPullRequest, prID)
		if pr.Link != "" {
			metav1.SetMetaDataAnnotation(&tf.ObjectMeta, bpconfig.AnnotationEventPullRequestURL, pr.Link)
		}

		// An acknowledged failure keeps the copy suspended while the pull
		// request head it was acknowledged at is still the head. The record
		// stays once the head moves, so the comment it came from is not acted
		// on again.
		if acked := tf.Annotations[bpconfig.AnnotationAcknowledgedRevision]; acked != "" && acked == pr.HeadSha {
			tf.Spec.Suspend = true
		}

		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("reconcile failed for %s: %w", msg, err)
	} else if op != controllerutil.OperationResultNone {
		s.log.Info(fmt.Sprintf("%s successfully reconciled", msg), "operation", op)
	}

	return tf, nil
}

func (s *Server) reconcileSource(ctx context.Context, tfName string, originalSource *sourcev1.GitRepository, ref sourcev1.GitRepositoryRef, prID string, interval time.Duration) (*sourcev1.GitRepository, error) {
	sourceName := config.SourceName(tfName, originalSource.Name, prID)
	msg := fmt.Sprintf("Source %s in the namespace %s", sourceName, originalSource.Namespace)
	source := &sourcev1.GitRepository{
		ObjectMeta: metav1.ObjectMeta{
			Name:      sourceName,
			Namespace: originalSource.Namespace,
		},
		Spec: originalSource.Spec,
	}
	branchLabels := s.createLabels(originalSource.Labels, originalSource.Name, prID)

	op, err := controllerutil.CreateOrUpdate(ctx, s.clusterClient, source, func() error {
		if !source.DeletionTimestamp.IsZero() {
			return nil
		}
		source.SetLabels(branchLabels)

		spec := originalSource.Spec.DeepCopy()

		// Track only the pull request's ref. Flux resolves commit, name, semver
		// and tag ahead of branch, so any of them copied from the original
		// source would pin the plan to that ref instead of the pull request.
		spec.Reference = &ref
		spec.Interval = metav1.Duration{
			Duration: interval,
		}

		source.Spec = *spec

		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("reconcile failed for %s: %w", msg, err)
	} else if op != controllerutil.OperationResultNone {
		s.log.Info(fmt.Sprintf("%s successfully reconciled", msg), "operation", op)
	}

	return source, nil
}

func (s *Server) createLabels(labels map[string]string, originalName string, prID string) map[string]string {
	resultLabels := make(map[string]string)
	maps.Copy(resultLabels, labels)

	resultLabels[bpconfig.LabelKey] = bpconfig.LabelValue
	resultLabels[bpconfig.LabelPrimaryResourceKey] = originalName
	resultLabels[bpconfig.LabelPRIDKey] = prID
	return resultLabels
}

// A plan copy can reference a GitRepository in another namespace. Persist its
// cleanup request on the source before deleting the copy, whose finalizer needs it.
const retiringStackLabel = "infra.weave.works/retiring-stack"

func (s *Server) deleteTerraformAndSource(ctx context.Context, tf *infrav1.Terraform) (bool, error) {
	original := tf.Labels[config.LabelPrimaryResourceKey]
	id := tf.Labels[config.LabelPRIDKey]
	if !tf.Spec.PlanOnly || tf.Labels[config.LabelKey] != config.LabelValue || tf.Name != config.PullRequestObjectName(original, id) {
		return false, fmt.Errorf("refusing to delete unmanaged plan copy %s", client.ObjectKeyFromObject(tf))
	}
	src, err := s.getSource(ctx, tf)
	if err != nil && !errors.IsNotFound(err) {
		return false, err
	}
	if src != nil {
		if src.Labels[config.LabelKey] != config.LabelValue || src.Labels[config.LabelPRIDKey] != id || src.Name != config.SourceName(original, src.Labels[config.LabelPrimaryResourceKey], id) {
			return false, fmt.Errorf("source %s is not owned by plan copy %s", client.ObjectKeyFromObject(src), client.ObjectKeyFromObject(tf))
		}
		stack := config.GenerateUniqueHash(tf.Namespace, original)
		if src.Labels[retiringStackLabel] != stack {
			patch := client.MergeFromWithOptions(src.DeepCopy(), client.MergeFromWithOptimisticLock{})
			src.Labels[retiringStackLabel] = stack
			if err := s.clusterClient.Patch(ctx, src, patch); err != nil {
				return false, err
			}
		}
	}
	if tf.DeletionTimestamp.IsZero() {
		if err := client.IgnoreNotFound(s.clusterClient.Delete(ctx, tf, client.Preconditions{UID: &tf.UID})); err != nil {
			return false, err
		}
	}
	current := &infrav1.Terraform{}
	if err := s.clusterClient.Get(ctx, client.ObjectKeyFromObject(tf), current); !errors.IsNotFound(err) {
		if err != nil {
			return false, err
		}
		// The Terraform controller checks Suspend before processing deletion.
		if current.UID == tf.UID && !current.DeletionTimestamp.IsZero() && current.Spec.Suspend {
			patch := client.MergeFromWithOptions(current.DeepCopy(), client.MergeFromWithOptimisticLock{})
			current.Spec.Suspend = false
			err = s.clusterClient.Patch(ctx, current, patch)
		}
		return false, client.IgnoreNotFound(err)
	}
	if src != nil {
		return true, s.deleteObservedSource(ctx, src)
	}
	return true, nil
}

func (s *Server) deleteObservedSource(ctx context.Context, src *sourcev1.GitRepository) error {
	return client.IgnoreNotFound(s.clusterClient.Delete(ctx, src, client.Preconditions{UID: &src.UID, ResourceVersion: &src.ResourceVersion}))
}

func (s *Server) finishRetiringSources(ctx context.Context, original *infrav1.Terraform, namespace string) error {
	var sources sourcev1.GitRepositoryList
	if err := s.clusterClient.List(ctx, &sources, client.InNamespace(namespace), client.MatchingLabels{
		config.LabelKey:    config.LabelValue,
		retiringStackLabel: config.GenerateUniqueHash(original.Namespace, original.Name),
	}); err != nil {
		return err
	}
	for i := range sources.Items {
		src := &sources.Items[i]
		id := src.Labels[config.LabelPRIDKey]
		if src.Name != config.SourceName(original.Name, src.Labels[config.LabelPrimaryResourceKey], id) {
			continue
		}
		key := client.ObjectKey{Namespace: original.Namespace, Name: config.PullRequestObjectName(original.Name, id)}
		if err := s.clusterClient.Get(ctx, key, &infrav1.Terraform{}); !errors.IsNotFound(err) {
			if err != nil {
				return err
			}
			continue
		}
		if err := s.deleteObservedSource(ctx, src); err != nil {
			return err
		}
	}
	return nil
}

func (s *Server) getSecret(ctx context.Context, ref client.ObjectKey) (*corev1.Secret, error) {
	obj := &corev1.Secret{}
	if err := s.clusterClient.Get(ctx, ref, obj); err != nil {
		return nil, fmt.Errorf("unable to get Secret: %w", err)
	}

	return obj, nil
}
