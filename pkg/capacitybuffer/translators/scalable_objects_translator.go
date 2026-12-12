/*
Copyright 2025 The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package translators

import (
	"context"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	apiv1 "k8s.io/autoscaler/cluster-autoscaler/apis/capacitybuffer/autoscaling.x-k8s.io/v1beta1"
	"k8s.io/klog/v2"
	cbclient "sigs.k8s.io/cluster-autoscaler/pkg/capacitybuffer/client"
	"sigs.k8s.io/cluster-autoscaler/pkg/capacitybuffer/common"
	"sigs.k8s.io/cluster-autoscaler/pkg/capacitybuffer/fakepods"
	scalableobject "sigs.k8s.io/cluster-autoscaler/pkg/capacitybuffer/translators/scalable_objects"
)

// ScalableObjectsTranslator translates buffers processors into pod capacity.
type ScalableObjectsTranslator struct {
	client             *cbclient.CapacityBufferClient
	resolver           fakepods.Resolver
	scaleResolver      *scalableobject.ScaleObjectPodResolver
	supportedResolvers map[string]scalableobject.ScalableObjectTemplateResolver
}

// NewDefaultScalableObjectsTranslator creates an instance of ScalableObjectsTranslator.
func NewDefaultScalableObjectsTranslator(client *cbclient.CapacityBufferClient, resolver fakepods.Resolver) *ScalableObjectsTranslator {
	supportedResolvers := map[string]scalableobject.ScalableObjectTemplateResolver{}
	for _, scalableObject := range scalableobject.GetSupportedScalableObjectResolvers(client) {
		supportedResolvers[scalableObject.GetResolverKey()] = scalableObject
	}
	scaleResolver := scalableobject.NewScaleObjectPodResolver(client)

	return &ScalableObjectsTranslator{
		client:             client,
		resolver:           resolver,
		supportedResolvers: supportedResolvers,
		scaleResolver:      scaleResolver,
	}
}

// GetScalableObjectKey returns a key
func GetScalableObjectKey(apiGroup, kind string) string {
	return fmt.Sprintf("%v-%v", apiGroup, kind)
}

func (t *ScalableObjectsTranslator) supportedResolver(buffer *apiv1.CapacityBuffer) (scalableobject.ScalableObjectTemplateResolver, bool) {
	resolverKey := scalableobject.GetResolverKey(buffer.Spec.ScalableRef.APIGroup, buffer.Spec.ScalableRef.Kind)
	scalableObj, found := t.supportedResolvers[resolverKey]
	return scalableObj, found
}

func (t *ScalableObjectsTranslator) useSupportedResolvers(buffer *apiv1.CapacityBuffer) (*corev1.PodTemplateSpec, *int32, error) {
	if scalableObj, found := t.supportedResolver(buffer); found {
		return scalableObj.GetTemplateAndReplicas(buffer.Namespace, buffer.Spec.ScalableRef.Name)
	}
	err := fmt.Errorf("kind %v/%v is not supported to use pod template", buffer.Spec.ScalableRef.APIGroup, buffer.Spec.ScalableRef.Kind)
	return nil, nil, err
}

func (t *ScalableObjectsTranslator) useScaleResolver(buffer *apiv1.CapacityBuffer) (*corev1.PodTemplateSpec, *int32, error) {
	return t.scaleResolver.GetTemplateAndReplicas(buffer.Namespace, buffer.Spec.ScalableRef.APIGroup, buffer.Spec.ScalableRef.Kind, buffer.Spec.ScalableRef.Name)
}

// Translate translates buffers with scalableRef in spec into pod capacity.
func (t *ScalableObjectsTranslator) Translate(buffers []*apiv1.CapacityBuffer) []error {
	errors := []error{}
	for _, buffer := range buffers {
		if !isScalableObjectBuffer(buffer) {
			continue
		}
		if err := t.translateBuffer(context.TODO(), buffer); err != nil {
			errors = append(errors, err)
		}
	}
	return errors
}

func (t *ScalableObjectsTranslator) translateBuffer(ctx context.Context, buffer *apiv1.CapacityBuffer) error {
	spec, replicas, err := t.resolveSpecAndReplicas(ctx, buffer)
	if err != nil {
		common.SetBufferAsNotReadyForProvisioning(buffer, nil, nil, nil, buffer.Spec.ProvisioningStrategy, err)
		return err
	}

	managedTemplate, err := t.ensureManagedPodTemplate(ctx, buffer, spec)
	if err != nil {
		common.SetBufferAsNotReadyForProvisioning(buffer, nil, nil, nil, buffer.Spec.ProvisioningStrategy, err)
		return err
	}

	numberOfPods, err := getBufferNumberOfPods(buffer, managedTemplate.Template, replicas)
	if err != nil {
		conditionErr := fmt.Errorf("couldn't get number of replicas for buffer: %w", err)
		common.SetBufferAsNotReadyForProvisioning(buffer, &apiv1.LocalObjectRef{Name: managedTemplate.Name}, &managedTemplate.Generation, nil, buffer.Spec.ProvisioningStrategy, conditionErr)
		// not returning err here, as it would trigger requeue. Hitting this case means that
		// the buffer is misconfigured and consecutive reconciliations will also fail until
		// the buffer spec or a related object (pod template, scalable object) is fixed.
		return nil
	}

	common.SetBufferAsReadyForProvisioning(buffer, &apiv1.LocalObjectRef{Name: managedTemplate.Name}, &managedTemplate.Generation, &numberOfPods, buffer.Spec.ProvisioningStrategy)
	return nil
}

func (t *ScalableObjectsTranslator) resolveSpecAndReplicas(ctx context.Context, buffer *apiv1.CapacityBuffer) (*corev1.PodTemplateSpec, *int32, error) {
	// The workload's pod template describes the next pod the workload would create, while an existing pod
	// can carry state of that pod only (e.g. claims created from StatefulSet volumeClaimTemplates, its node
	// or hostname) and lags behind template updates. The template is only preferred if the resolver runs it
	// through admission, so it reflects defaulting and mutating webhooks (e.g. VerticalPodAutoscaler) like
	// a live pod does.
	if templateResolver, found := t.supportedResolver(buffer); found && fakepods.RunsAdmission(t.resolver) {
		return t.resolveFromWorkloadTemplate(ctx, buffer, templateResolver)
	}
	return t.resolveFromLivePodFirst(ctx, buffer)
}

func (t *ScalableObjectsTranslator) resolveFromWorkloadTemplate(ctx context.Context, buffer *apiv1.CapacityBuffer, templateResolver scalableobject.ScalableObjectTemplateResolver) (*corev1.PodTemplateSpec, *int32, error) {
	spec, replicas, resolveErr := templateResolver.GetTemplateAndReplicas(buffer.Namespace, buffer.Spec.ScalableRef.Name)
	if resolveErr != nil {
		return nil, nil, fmt.Errorf("failed to resolve scalable object: %w", resolveErr)
	}

	fakePod, err := t.resolver.Resolve(ctx, buffer.Namespace, spec)
	if err == nil {
		return sanitizeScalableObjectPodTemplateSpec(getPodTemplateSpecFromPod(fakePod), fromWorkloadTemplate), replicas, nil
	}

	// Fall back to the most recent live pod when admission rejects CA's dry-run request
	// (e.g. an exhausted ResourceQuota returns 403 or a validating webhook rejects CA's request with 400).
	logger := klog.FromContext(ctx)
	livePodSpec, _, livePodErr := t.useScaleResolver(buffer)
	if livePodSpec == nil {
		if livePodErr != nil {
			logger.V(2).Info("capacity buffer scalable objects translator: no live pod to fall back to", "buffer", klog.KObj(buffer), "err", livePodErr)
		}
		return nil, nil, fmt.Errorf("failed to resolve pod spec: %w", err)
	}

	logger.Error(err, "capacity buffer scalable objects translator: failed to resolve pod from the workload's pod template, falling back to its most recent pod", "buffer", klog.KObj(buffer))
	// TODO: surface the fallback in an Event on the buffer once the translator has an event recorder.
	return sanitizeScalableObjectPodTemplateSpec(livePodSpec, fromLivePod), replicas, nil
}

func (t *ScalableObjectsTranslator) resolveFromLivePodFirst(ctx context.Context, buffer *apiv1.CapacityBuffer) (*corev1.PodTemplateSpec, *int32, error) {
	// 1. Try resolving a live pod.
	// Used for custom scalable resources and resolvers without admission, because a live pod
	// reflects admission-time mutations and is fully defaulted.
	spec, replicas, livePodErr := t.useScaleResolver(buffer)
	// TODO: if fetching the live pod fails, but resolving the scalable object spec
	// succeeds, error from fetching the live pod is hidden from the user. We should
	// record an event here.
	if livePodErr != nil {
		klog.ErrorS(livePodErr, "capacity buffer scalable objects translator: failed to resolve live pod", "buffer", klog.KObj(buffer))
	}
	if spec != nil {
		return sanitizeScalableObjectPodTemplateSpec(spec, fromLivePod), replicas, nil
	}

	// 2. Resolve from scalable resource.
	// If no live pod is available, fetch the spec from the scalable resource and resolve it
	// with t.resolver (e.g. local defaulting).
	spec, replicas, resolveErr := t.useSupportedResolvers(buffer)
	if resolveErr != nil {
		if livePodErr != nil {
			return nil, nil, fmt.Errorf("failed to resolve live pod: %w, failed to resolve scalable object: %w", livePodErr, resolveErr)
		}
		return nil, nil, fmt.Errorf("failed to resolve scalable object: %w", resolveErr)
	}

	fakePod, err := t.resolver.Resolve(ctx, buffer.Namespace, spec)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to resolve pod spec: %w", err)
	}
	finalSpec := sanitizeScalableObjectPodTemplateSpec(getPodTemplateSpecFromPod(fakePod), fromWorkloadTemplate)
	return finalSpec, replicas, nil
}

func (t *ScalableObjectsTranslator) ensureManagedPodTemplate(ctx context.Context, buffer *apiv1.CapacityBuffer, spec *corev1.PodTemplateSpec) (*corev1.PodTemplate, error) {
	targetPodTemplate := getPodTemplateFromSpec(spec, buffer)

	return t.client.EnsurePodTemplate(ctx, targetPodTemplate)
}

func isScalableObjectBuffer(buffer *apiv1.CapacityBuffer) bool {
	return buffer.Spec.ScalableRef != nil
}

// CleanUp cleans up the translator's internal structures.
func (t *ScalableObjectsTranslator) CleanUp() {
}
