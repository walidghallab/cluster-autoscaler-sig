/*
Copyright The Kubernetes Authors.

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
	"slices"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/sets"
	provreqv1 "k8s.io/autoscaler/cluster-autoscaler/apis/provisioningrequest/autoscaling.x-k8s.io/v1"
	provreqpods "sigs.k8s.io/cluster-autoscaler/pkg/provisioningrequest/pods"
)

type podSpecOrigin int

const (
	// fromWorkloadTemplate indicates the spec was resolved from the workload's pod template
	// (optionally through a fakepods.Resolver) and therefore describes the next pod to be created.
	fromWorkloadTemplate podSpecOrigin = iota
	// fromLivePod indicates the spec was copied from an existing pod and may carry runtime or
	// instance-specific state that belongs only to that pod.
	fromLivePod
)

// mirrorPodAnnotationPrefix matches kubelet annotations on mirror pods of static pods;
// keeping kubernetes.io/config.mirror fails PodTemplate validation when nodeName is empty.
const mirrorPodAnnotationPrefix = "kubernetes.io/config."

var perPodLabels = sets.New(
	// Per-pod StatefulSet identity labels; workload templates must not pin all fake pods to one ordinal.
	appsv1.StatefulSetPodNameLabel,
	appsv1.PodIndexLabel,
	// Indexed Jobs record the completion index as both a label and an annotation on each pod.
	batchv1.JobCompletionIndexAnnotation,
)

var perPodAnnotations = sets.New(
	// Per-pod Indexed Job annotations.
	batchv1.JobCompletionIndexAnnotation,
	batchv1.JobIndexFailureCountAnnotation,
	batchv1.JobIndexIgnoredFailureCountAnnotation,
	// ProvisioningRequest consumption annotations cause Cluster Autoscaler to ignore fake pods as
	// belonging to a ProvisioningRequest instead of scaling up for the CapacityBuffer.
	provreqv1.ProvisioningRequestPodAnnotationKey,
	provreqpods.DeprecatedProvisioningRequestPodAnnotationKey,
)

// sanitizeScalableObjectPodTemplateSpec returns a copy of in stripped of fields that either are
// invalid in a managed PodTemplate or would bind simulated fake pods to one pod instance or node:
//   - generic ephemeral volumes (whose claims the ephemeral volume controller never creates for fake
//     pods), service account token volumes (kube-api-access-*), and on specs from a live pod,
//     PersistentVolumeClaim volumes (which can reference per-pod StatefulSet claims). PVCs in the
//     workload's template are shared by all its pods, so they are kept. Matching volumeMounts and
//     volumeDevices are removed from containers and initContainers.
//   - per-pod runtime PodSpec fields (nodeName, hostname, subdomain, hostnameOverride,
//     ephemeralContainers, schedulingGates, schedulingGroup) and single-node required node affinity
//     terms matching metadata.name.
//   - per-pod labels and annotations, kubelet mirror pod annotations, and ProvisioningRequest
//     consumption annotations.
func sanitizeScalableObjectPodTemplateSpec(in *corev1.PodTemplateSpec, origin podSpecOrigin) *corev1.PodTemplateSpec {
	out := in.DeepCopy()

	removeVolumes(&out.Spec, func(v corev1.Volume) bool {
		return v.Ephemeral != nil ||
			strings.HasPrefix(v.Name, serviceAccountVolumeNamePrefix) ||
			(origin == fromLivePod && v.PersistentVolumeClaim != nil)
	})

	out.Spec.NodeName = ""
	out.Spec.Hostname = ""
	out.Spec.Subdomain = ""
	out.Spec.HostnameOverride = nil
	out.Spec.EphemeralContainers = nil
	out.Spec.SchedulingGates = nil
	out.Spec.SchedulingGroup = nil
	removeSingleNodeAffinity(&out.Spec)

	out.Labels = deleteKeys(out.Labels, perPodLabels.Has)
	out.Annotations = deleteKeys(out.Annotations, func(k string) bool {
		return strings.HasPrefix(k, mirrorPodAnnotationPrefix) || perPodAnnotations.Has(k)
	})

	return out
}

func deleteKeys(m map[string]string, shouldDelete func(string) bool) map[string]string {
	deleted := false
	for k := range m {
		if shouldDelete(k) {
			delete(m, k)
			deleted = true
		}
	}
	if deleted && len(m) == 0 {
		return nil
	}
	return m
}

func removeVolumes(spec *corev1.PodSpec, shouldRemove func(corev1.Volume) bool) {
	removed := sets.New[string]()
	for _, v := range spec.Volumes {
		if shouldRemove(v) {
			removed.Insert(v.Name)
		}
	}
	if removed.Len() == 0 {
		return
	}
	spec.Volumes = nilIfEmpty(slices.DeleteFunc(spec.Volumes, func(v corev1.Volume) bool {
		return removed.Has(v.Name)
	}))
	removeVolumeReferences(spec.InitContainers, removed)
	removeVolumeReferences(spec.Containers, removed)
}

func removeVolumeReferences(containers []corev1.Container, removed sets.Set[string]) {
	for i := range containers {
		containers[i].VolumeMounts = nilIfEmpty(slices.DeleteFunc(containers[i].VolumeMounts, func(m corev1.VolumeMount) bool {
			return removed.Has(m.Name)
		}))
		containers[i].VolumeDevices = nilIfEmpty(slices.DeleteFunc(containers[i].VolumeDevices, func(d corev1.VolumeDevice) bool {
			return removed.Has(d.Name)
		}))
	}
}

// removeSingleNodeAffinity removes matchFields targeting metadata.name from required node affinity
// terms so simulated pods are not pinned to a single node. Any term left with neither
// matchExpressions nor matchFields is dropped because an empty term matches no nodes.
func removeSingleNodeAffinity(spec *corev1.PodSpec) {
	if spec.Affinity == nil || spec.Affinity.NodeAffinity == nil || spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution == nil {
		return
	}
	required := spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution
	changed := false
	filteredTerms := make([]corev1.NodeSelectorTerm, 0, len(required.NodeSelectorTerms))
	for _, term := range required.NodeSelectorTerms {
		hasObjectName := slices.ContainsFunc(term.MatchFields, func(req corev1.NodeSelectorRequirement) bool {
			return req.Key == metav1.ObjectNameField
		})
		// Leave terms without metadata.name untouched, including any pre-existing empty terms.
		if !hasObjectName {
			filteredTerms = append(filteredTerms, term)
			continue
		}
		changed = true
		term.MatchFields = nilIfEmpty(slices.DeleteFunc(term.MatchFields, func(req corev1.NodeSelectorRequirement) bool {
			return req.Key == metav1.ObjectNameField
		}))
		if len(term.MatchFields) > 0 || len(term.MatchExpressions) > 0 {
			filteredTerms = append(filteredTerms, term)
		}
	}
	if !changed {
		return
	}
	if len(filteredTerms) == 0 {
		spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution = nil
		if len(spec.Affinity.NodeAffinity.PreferredDuringSchedulingIgnoredDuringExecution) == 0 {
			spec.Affinity.NodeAffinity = nil
			if spec.Affinity.PodAffinity == nil && spec.Affinity.PodAntiAffinity == nil {
				spec.Affinity = nil
			}
		}
		return
	}
	required.NodeSelectorTerms = filteredTerms
}

func nilIfEmpty[S ~[]E, E any](s S) S {
	if len(s) == 0 {
		return nil
	}
	return s
}
