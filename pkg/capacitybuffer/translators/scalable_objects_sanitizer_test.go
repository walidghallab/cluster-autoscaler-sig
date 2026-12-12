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
	"testing"

	"github.com/google/go-cmp/cmp"
	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	provreqv1 "k8s.io/autoscaler/cluster-autoscaler/apis/provisioningrequest/autoscaling.x-k8s.io/v1"
	provreqpods "sigs.k8s.io/cluster-autoscaler/pkg/provisioningrequest/pods"
)

func TestSanitizeScalableObjectPodTemplateSpec(t *testing.T) {
	pvcVolume := corev1.Volume{
		Name:         "data",
		VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "data-db-0"}},
	}
	ephemeralVolume := corev1.Volume{
		Name: "scratch",
		VolumeSource: corev1.VolumeSource{Ephemeral: &corev1.EphemeralVolumeSource{VolumeClaimTemplate: &corev1.PersistentVolumeClaimTemplate{
			Spec: corev1.PersistentVolumeClaimSpec{
				AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
				Resources:   corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")}},
			},
		}}},
	}
	saVolume := corev1.Volume{
		Name:         "kube-api-access-abcde",
		VolumeSource: corev1.VolumeSource{Projected: &corev1.ProjectedVolumeSource{}},
	}
	keptVolumes := []corev1.Volume{
		{Name: "cache", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
		{Name: "cfg", VolumeSource: corev1.VolumeSource{ConfigMap: &corev1.ConfigMapVolumeSource{LocalObjectReference: corev1.LocalObjectReference{Name: "app-cfg"}}}},
		{Name: "pd", VolumeSource: corev1.VolumeSource{GCEPersistentDisk: &corev1.GCEPersistentDiskVolumeSource{PDName: "shared-disk", ReadOnly: false}}},
		{Name: "inline", VolumeSource: corev1.VolumeSource{CSI: &corev1.CSIVolumeSource{Driver: "inline.csi.example.com"}}},
	}

	keptMounts := []corev1.VolumeMount{
		{Name: "cache", MountPath: "/cache"},
		{Name: "cfg", MountPath: "/cfg"},
		{Name: "pd", MountPath: "/pd"},
		{Name: "inline", MountPath: "/inline"},
	}
	allMounts := append([]corev1.VolumeMount{
		{Name: "data", MountPath: "/data"},
		{Name: "scratch", MountPath: "/scratch"},
		{Name: "kube-api-access-abcde", MountPath: "/var/run/secrets/kubernetes.io/serviceaccount"},
	}, keptMounts...)

	keptLabels := map[string]string{
		"app":                                  "db",
		appsv1.DefaultDeploymentUniqueLabelKey: "7f9b8c",
		appsv1.ControllerRevisionHashLabelKey:  "db-6d4b",
		batchv1.JobNameLabel:                   "my-job",
		"job-name":                             "my-job",
		batchv1.ControllerUidLabel:             "job-uid",
		"controller-uid":                       "job-uid",
	}

	makeFullInput := func() *corev1.PodTemplateSpec {
		labels := map[string]string{
			appsv1.StatefulSetPodNameLabel:       "db-0",
			appsv1.PodIndexLabel:                 "0",
			batchv1.JobCompletionIndexAnnotation: "1",
		}
		for k, v := range keptLabels {
			labels[k] = v
		}
		return &corev1.PodTemplateSpec{
			ObjectMeta: metav1.ObjectMeta{
				Labels: labels,
				Annotations: map[string]string{
					"kubernetes.io/config.mirror":                             "mirror-uid",
					"kubernetes.io/config.hash":                               "cfg-hash",
					provreqv1.ProvisioningRequestPodAnnotationKey:             "pr-1",
					provreqpods.DeprecatedProvisioningRequestPodAnnotationKey: "pr-legacy",
					batchv1.JobCompletionIndexAnnotation:                      "1",
					batchv1.JobIndexFailureCountAnnotation:                    "2",
					batchv1.JobIndexIgnoredFailureCountAnnotation:             "0",
					"keep": "me",
				},
			},
			Spec: corev1.PodSpec{
				Volumes: append([]corev1.Volume{pvcVolume, ephemeralVolume, saVolume}, keptVolumes...),
				InitContainers: []corev1.Container{
					{Name: "init", Image: "busybox", VolumeMounts: allMounts},
				},
				Containers: []corev1.Container{
					{
						Name:         "app",
						Image:        "nginx",
						VolumeMounts: allMounts,
						VolumeDevices: []corev1.VolumeDevice{
							{Name: "data", DevicePath: "/dev/data"},
							{Name: "cache", DevicePath: "/dev/cache"},
						},
					},
				},
				EphemeralContainers: []corev1.EphemeralContainer{{EphemeralContainerCommon: corev1.EphemeralContainerCommon{Name: "debug", Image: "busybox"}}},
				NodeName:            "node-1",
				Hostname:            "db-0",
				Subdomain:           "db",
				HostnameOverride:    new("override"),
				SchedulingGates:     []corev1.PodSchedulingGate{{Name: "gate-1"}},
				SchedulingGroup:     &corev1.PodSchedulingGroup{PodGroupName: new("pg-1")},
			},
		}
	}

	cleanInput := &corev1.PodTemplateSpec{
		ObjectMeta: metav1.ObjectMeta{
			Labels:      map[string]string{"app": "web"},
			Annotations: map[string]string{"example.com/custom": "val"},
		},
		Spec: corev1.PodSpec{
			Volumes: []corev1.Volume{{Name: "cache", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}}},
			Containers: []corev1.Container{{
				Name:         "web",
				Image:        "nginx",
				VolumeMounts: []corev1.VolumeMount{{Name: "cache", MountPath: "/cache"}},
			}},
		},
	}

	tests := []struct {
		name   string
		origin podSpecOrigin
		in     *corev1.PodTemplateSpec
		want   *corev1.PodTemplateSpec
	}{
		{
			name:   "live pod origin strips PVC, ephemeral, SA volumes, runtime fields, and per-pod metadata",
			origin: fromLivePod,
			in:     makeFullInput(),
			want: &corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels:      keptLabels,
					Annotations: map[string]string{"keep": "me"},
				},
				Spec: corev1.PodSpec{
					Volumes: keptVolumes,
					InitContainers: []corev1.Container{
						{Name: "init", Image: "busybox", VolumeMounts: keptMounts},
					},
					Containers: []corev1.Container{
						{
							Name:          "app",
							Image:         "nginx",
							VolumeMounts:  keptMounts,
							VolumeDevices: []corev1.VolumeDevice{{Name: "cache", DevicePath: "/dev/cache"}},
						},
					},
				},
			},
		},
		{
			name:   "workload template origin keeps PVC volumes and their mounts/devices while stripping ephemeral, SA, runtime fields, and per-pod metadata",
			origin: fromWorkloadTemplate,
			in:     makeFullInput(),
			want: &corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels:      keptLabels,
					Annotations: map[string]string{"keep": "me"},
				},
				Spec: corev1.PodSpec{
					Volumes: append([]corev1.Volume{pvcVolume}, keptVolumes...),
					InitContainers: []corev1.Container{
						{Name: "init", Image: "busybox", VolumeMounts: append([]corev1.VolumeMount{{Name: "data", MountPath: "/data"}}, keptMounts...)},
					},
					Containers: []corev1.Container{
						{
							Name:         "app",
							Image:        "nginx",
							VolumeMounts: append([]corev1.VolumeMount{{Name: "data", MountPath: "/data"}}, keptMounts...),
							VolumeDevices: []corev1.VolumeDevice{
								{Name: "data", DevicePath: "/dev/data"},
								{Name: "cache", DevicePath: "/dev/cache"},
							},
						},
					},
				},
			},
		},
		{
			name:   "stripping all volumes and metadata normalizes empty slices and maps to nil",
			origin: fromLivePod,
			in: &corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels:      map[string]string{appsv1.StatefulSetPodNameLabel: "db-0"},
					Annotations: map[string]string{"kubernetes.io/config.mirror": "mirror-uid"},
				},
				Spec: corev1.PodSpec{
					Volumes: []corev1.Volume{pvcVolume},
					Containers: []corev1.Container{{
						Name:          "app",
						Image:         "nginx",
						VolumeMounts:  []corev1.VolumeMount{{Name: "data", MountPath: "/data"}},
						VolumeDevices: []corev1.VolumeDevice{{Name: "data", DevicePath: "/dev/data"}},
					}},
				},
			},
			want: &corev1.PodTemplateSpec{
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{Name: "app", Image: "nginx"}},
				},
			},
		},
		{
			name:   "nothing to strip leaves spec identical without nil/empty slice or map churn",
			origin: fromLivePod,
			in:     cleanInput.DeepCopy(),
			want:   cleanInput.DeepCopy(),
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			before := tc.in.DeepCopy()
			got := sanitizeScalableObjectPodTemplateSpec(tc.in, tc.origin)
			if diff := cmp.Diff(tc.want, got); diff != "" {
				t.Errorf("sanitized spec mismatch (-want +got):\n%s", diff)
			}
			if diff := cmp.Diff(before, tc.in); diff != "" {
				t.Errorf("input spec was mutated (-want +got):\n%s", diff)
			}
		})
	}
}

func TestSanitizeScalableObjectPodTemplateSpecNodeAffinity(t *testing.T) {
	zoneReq := corev1.NodeSelectorRequirement{
		Key:      "topology.kubernetes.io/zone",
		Operator: corev1.NodeSelectorOpIn,
		Values:   []string{"us-central1-a"},
	}
	nodeNameField := corev1.NodeSelectorRequirement{
		Key:      metav1.ObjectNameField,
		Operator: corev1.NodeSelectorOpIn,
		Values:   []string{"node-1"},
	}
	otherField := corev1.NodeSelectorRequirement{
		Key:      "metadata.namespace",
		Operator: corev1.NodeSelectorOpIn,
		Values:   []string{"default"},
	}

	tests := []struct {
		name string
		in   *corev1.Affinity
		want *corev1.Affinity
	}{
		{
			name: "single term with only metadata.name and no pod affinity clears Affinity",
			in: &corev1.Affinity{
				NodeAffinity: &corev1.NodeAffinity{
					RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
						NodeSelectorTerms: []corev1.NodeSelectorTerm{{MatchFields: []corev1.NodeSelectorRequirement{nodeNameField}}},
					},
				},
			},
			want: nil,
		},
		{
			name: "single term with only metadata.name keeps PodAntiAffinity and clears NodeAffinity",
			in: &corev1.Affinity{
				NodeAffinity: &corev1.NodeAffinity{
					RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
						NodeSelectorTerms: []corev1.NodeSelectorTerm{{MatchFields: []corev1.NodeSelectorRequirement{nodeNameField}}},
					},
				},
				PodAntiAffinity: &corev1.PodAntiAffinity{
					RequiredDuringSchedulingIgnoredDuringExecution: []corev1.PodAffinityTerm{{TopologyKey: "kubernetes.io/hostname"}},
				},
			},
			want: &corev1.Affinity{
				PodAntiAffinity: &corev1.PodAntiAffinity{
					RequiredDuringSchedulingIgnoredDuringExecution: []corev1.PodAffinityTerm{{TopologyKey: "kubernetes.io/hostname"}},
				},
			},
		},
		{
			name: "term with metadata.name and zone expression keeps term without metadata.name",
			in: &corev1.Affinity{
				NodeAffinity: &corev1.NodeAffinity{
					RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
						NodeSelectorTerms: []corev1.NodeSelectorTerm{{
							MatchExpressions: []corev1.NodeSelectorRequirement{zoneReq},
							MatchFields:      []corev1.NodeSelectorRequirement{nodeNameField, otherField},
						}},
					},
				},
			},
			want: &corev1.Affinity{
				NodeAffinity: &corev1.NodeAffinity{
					RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
						NodeSelectorTerms: []corev1.NodeSelectorTerm{{
							MatchExpressions: []corev1.NodeSelectorRequirement{zoneReq},
							MatchFields:      []corev1.NodeSelectorRequirement{otherField},
						}},
					},
				},
			},
		},
		{
			name: "two terms drops only-name term and keeps zone term",
			in: &corev1.Affinity{
				NodeAffinity: &corev1.NodeAffinity{
					RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
						NodeSelectorTerms: []corev1.NodeSelectorTerm{
							{MatchFields: []corev1.NodeSelectorRequirement{nodeNameField}},
							{MatchExpressions: []corev1.NodeSelectorRequirement{zoneReq}},
						},
					},
				},
			},
			want: &corev1.Affinity{
				NodeAffinity: &corev1.NodeAffinity{
					RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
						NodeSelectorTerms: []corev1.NodeSelectorTerm{
							{MatchExpressions: []corev1.NodeSelectorRequirement{zoneReq}},
						},
					},
				},
			},
		},
		{
			name: "required with no metadata.name fields including empty term is unchanged",
			in: &corev1.Affinity{
				NodeAffinity: &corev1.NodeAffinity{
					RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
						NodeSelectorTerms: []corev1.NodeSelectorTerm{
							{},
							{MatchExpressions: []corev1.NodeSelectorRequirement{zoneReq}},
						},
					},
				},
			},
			want: &corev1.Affinity{
				NodeAffinity: &corev1.NodeAffinity{
					RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
						NodeSelectorTerms: []corev1.NodeSelectorTerm{
							{},
							{MatchExpressions: []corev1.NodeSelectorRequirement{zoneReq}},
						},
					},
				},
			},
		},
		{
			name: "preferred set with only-name required term clears Required and keeps Preferred",
			in: &corev1.Affinity{
				NodeAffinity: &corev1.NodeAffinity{
					RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
						NodeSelectorTerms: []corev1.NodeSelectorTerm{{MatchFields: []corev1.NodeSelectorRequirement{nodeNameField}}},
					},
					PreferredDuringSchedulingIgnoredDuringExecution: []corev1.PreferredSchedulingTerm{{
						Weight:     10,
						Preference: corev1.NodeSelectorTerm{MatchExpressions: []corev1.NodeSelectorRequirement{zoneReq}},
					}},
				},
			},
			want: &corev1.Affinity{
				NodeAffinity: &corev1.NodeAffinity{
					PreferredDuringSchedulingIgnoredDuringExecution: []corev1.PreferredSchedulingTerm{{
						Weight:     10,
						Preference: corev1.NodeSelectorTerm{MatchExpressions: []corev1.NodeSelectorRequirement{zoneReq}},
					}},
				},
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			in := &corev1.PodTemplateSpec{
				Spec: corev1.PodSpec{
					Affinity:   tc.in,
					Containers: []corev1.Container{{Name: "app", Image: "nginx"}},
				},
			}
			before := in.DeepCopy()
			got := sanitizeScalableObjectPodTemplateSpec(in, fromLivePod)
			if diff := cmp.Diff(tc.want, got.Spec.Affinity); diff != "" {
				t.Errorf("Affinity mismatch (-want +got):\n%s", diff)
			}
			if diff := cmp.Diff(before, in); diff != "" {
				t.Errorf("input spec was mutated (-want +got):\n%s", diff)
			}
		})
	}
}
