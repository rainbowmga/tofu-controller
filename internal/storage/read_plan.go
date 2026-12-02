package storage

import (
	"context"
	"fmt"

	"github.com/flux-iac/tofu-controller/api/plan"
	infrav1 "github.com/flux-iac/tofu-controller/api/v1alpha2"
	v1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func ReadPlan(ctx context.Context, reader client.Reader, obj *infrav1.Terraform) (string, error) {
	configMaps := &v1.ConfigMapList{}

	if err := reader.List(ctx, configMaps, client.InNamespace(obj.GetNamespace()), client.MatchingLabels{
		plan.TFPlanNameLabel:      plan.SafeLabelValue(obj.GetName()),
		plan.TFPlanWorkspaceLabel: plan.SafeLabelValue(obj.WorkspaceName()),
	}); err != nil {
		return "", fmt.Errorf("unable to list plan configmaps: %s", err)
	}

	if len(configMaps.Items) == 0 {
		return "Please set `spec.storeReadablePlan: human` to view the plan", nil
	}

	tfPlan, err := plan.NewFromConfigMaps(obj.GetName(), obj.GetNamespace(), string(obj.GetUID()), configMaps.Items)
	if err != nil {
		return "", fmt.Errorf("unable to reconstruct plan from configmaps: %s", err)
	}

	return tfPlan.ToString(), nil
}
