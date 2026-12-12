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
	"errors"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	"github.com/stretchr/testify/assert"
	appsv1 "k8s.io/api/apps/v1"
	autoscalingv1 "k8s.io/api/autoscaling/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	v1 "k8s.io/autoscaler/cluster-autoscaler/apis/capacitybuffer/autoscaling.x-k8s.io/v1beta1"
	buffersfake "k8s.io/autoscaler/cluster-autoscaler/apis/capacitybuffer/client/clientset/versioned/fake"
	fakeclient "k8s.io/client-go/kubernetes/fake"
	fakescale "k8s.io/client-go/scale/fake"
	ktesting "k8s.io/client-go/testing"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/cluster-autoscaler/pkg/capacitybuffer"
	cbclient "sigs.k8s.io/cluster-autoscaler/pkg/capacitybuffer/client"
	"sigs.k8s.io/cluster-autoscaler/pkg/capacitybuffer/fakepods"
	"sigs.k8s.io/cluster-autoscaler/pkg/capacitybuffer/testutil"
	podutils "sigs.k8s.io/cluster-autoscaler/pkg/utils/pod"
)

const defaultNamespace = "default"

func TestScalableObjectsTranslator(t *testing.T) {
	podTemplate1 := &corev1.PodTemplate{
		ObjectMeta: metav1.ObjectMeta{
			Name:       "podTemp1",
			Namespace:  defaultNamespace,
			Generation: 3,
		},
	}
	podTemplate2 := &corev1.PodTemplate{
		ObjectMeta: metav1.ObjectMeta{
			Name:       "podTemp2",
			Namespace:  defaultNamespace,
			Generation: 4,
		},
	}
	replicaSet1 := &appsv1.ReplicaSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "replicaSet1",
			Namespace: defaultNamespace,
		},
		Spec: appsv1.ReplicaSetSpec{
			Replicas: ptr.To[int32](10),
		},
	}
	replicaSetWithResources := &appsv1.ReplicaSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "replicaSetWithResources",
			Namespace: defaultNamespace,
		},
		Spec: appsv1.ReplicaSetSpec{
			Replicas: ptr.To[int32](10),
			Template: corev1.PodTemplateSpec{
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{
						{
							Resources: corev1.ResourceRequirements{
								Requests: corev1.ResourceList{
									"cpu":    resource.MustParse("100m"),
									"memory": resource.MustParse("4Gi"),
								},
							},
						},
					},
				},
			},
		},
	}
	fakeKubernetesClient := fakeclient.NewSimpleClientset(podTemplate1, podTemplate2, replicaSet1, replicaSetWithResources)
	fakeBuffersClient := buffersfake.NewSimpleClientset()
	fakeCapacityBuffersClient, _ := cbclient.NewCapacityBufferClientFromClients(fakeBuffersClient, fakeKubernetesClient, nil, nil)
	notReadyMsg := "Buffer not ready for provisioning: couldn't get number of replicas for buffer: replicas, percentage and limits are not defined"
	tests := []struct {
		name                   string
		buffers                []*v1.CapacityBuffer
		expectedStatus         []*v1.CapacityBufferStatus
		expectedNumberOfErrors int
	}{
		{
			name: "no scalable ref",
			buffers: []*v1.CapacityBuffer{
				getTestBufferWithScalableAttributes("", nil, nil, nil),
			},
			expectedStatus: []*v1.CapacityBufferStatus{
				testutil.GetBufferStatus(nil, nil, nil, nil, nil),
			},
			expectedNumberOfErrors: 0,
		},
		{
			name: "A buffer referencing replica set with fixed number of replicas",
			buffers: []*v1.CapacityBuffer{
				getTestBufferWithScalableAttributes("buffer1", &v1.ScalableRef{
					Name:     "replicaSet1",
					Kind:     "ReplicaSet",
					APIGroup: "apps",
				}, nil, ptr.To[int32](2)),
			},
			expectedStatus: []*v1.CapacityBufferStatus{
				testutil.GetBufferStatus(&v1.LocalObjectRef{Name: "capacitybuffer-buffer1-pod-template"}, ptr.To[int32](2), ptr.To[int64](0), nil, testutil.GetConditionReady()),
			},
			expectedNumberOfErrors: 0,
		},
		{
			name: "A buffer referencing replica set with percentage 50%",
			buffers: []*v1.CapacityBuffer{
				getTestBufferWithScalableAttributes("buffer1", &v1.ScalableRef{
					Name:     "replicaSet1",
					Kind:     "ReplicaSet",
					APIGroup: "apps",
				}, ptr.To[int32](50), nil),
			},
			expectedStatus: []*v1.CapacityBufferStatus{
				testutil.GetBufferStatus(&v1.LocalObjectRef{Name: "capacitybuffer-buffer1-pod-template"}, ptr.To[int32](5), ptr.To[int64](0), nil, testutil.GetConditionReady()),
			},
			expectedNumberOfErrors: 0,
		},
		{
			name: "A buffer referencing replica set with percentage 200%",
			buffers: []*v1.CapacityBuffer{
				getTestBufferWithScalableAttributes("buffer1", &v1.ScalableRef{
					Name:     "replicaSet1",
					Kind:     "ReplicaSet",
					APIGroup: "apps",
				}, ptr.To[int32](200), nil),
			},
			expectedStatus: []*v1.CapacityBufferStatus{
				testutil.GetBufferStatus(&v1.LocalObjectRef{Name: "capacitybuffer-buffer1-pod-template"}, ptr.To[int32](20), ptr.To[int64](0), nil, testutil.GetConditionReady()),
			},
			expectedNumberOfErrors: 0,
		},
		{
			name: "A buffer referencing replica set with percentage 200% and replicas 15",
			buffers: []*v1.CapacityBuffer{
				getTestBufferWithScalableAttributes("buffer1", &v1.ScalableRef{
					Name:     "replicaSet1",
					Kind:     "ReplicaSet",
					APIGroup: "apps",
				}, ptr.To[int32](200), ptr.To[int32](15)),
			},
			expectedStatus: []*v1.CapacityBufferStatus{
				testutil.GetBufferStatus(&v1.LocalObjectRef{Name: "capacitybuffer-buffer1-pod-template"}, ptr.To[int32](20), ptr.To[int64](0), nil, testutil.GetConditionReady()),
			},
			expectedNumberOfErrors: 0,
		},
		{
			name: "A buffer referencing replica set with percentage 50% and replicas 15",
			buffers: []*v1.CapacityBuffer{
				getTestBufferWithScalableAttributes("buffer1", &v1.ScalableRef{
					Name:     "replicaSet1",
					Kind:     "ReplicaSet",
					APIGroup: "apps",
				}, ptr.To[int32](50), ptr.To[int32](15)),
			},
			expectedStatus: []*v1.CapacityBufferStatus{
				testutil.GetBufferStatus(&v1.LocalObjectRef{Name: "capacitybuffer-buffer1-pod-template"}, ptr.To[int32](15), ptr.To[int64](0), nil, testutil.GetConditionReady()),
			},
			expectedNumberOfErrors: 0,
		},
		{
			name: "A buffer referencing valid replica set with nil percentage and replicas",
			buffers: []*v1.CapacityBuffer{
				getTestBufferWithScalableAttributes("buffer1", &v1.ScalableRef{
					Name:     "replicaSet1",
					Kind:     "ReplicaSet",
					APIGroup: "apps",
				}, nil, nil),
			},
			expectedStatus: []*v1.CapacityBufferStatus{
				testutil.GetBufferStatus(
					&v1.LocalObjectRef{Name: "capacitybuffer-buffer1-pod-template"}, nil, ptr.To[int64](0), nil, testutil.GetConditionNotReadyWithMessage(notReadyMsg),
				),
			},
			expectedNumberOfErrors: 0,
		},
		{
			name: "A buffer referencing replica set with percentage 50% and limits",
			buffers: []*v1.CapacityBuffer{
				getTestBufferWithScalableAttributesAndLimits("buffer1", &v1.ScalableRef{
					Name:     "replicaSetWithResources",
					Kind:     "ReplicaSet",
					APIGroup: "apps",
				}, ptr.To[int32](50), nil, &v1.ResourceList{
					"memory": resource.MustParse("9Gi"),
					"cpu":    resource.MustParse("200m"),
				}),
			},
			expectedStatus: []*v1.CapacityBufferStatus{
				testutil.GetBufferStatus(&v1.LocalObjectRef{Name: "capacitybuffer-buffer1-pod-template"}, ptr.To[int32](2), ptr.To[int64](0), nil, testutil.GetConditionReady()),
			},
			expectedNumberOfErrors: 0,
		},
		{
			name: "Limits exist and no replicas",
			buffers: []*v1.CapacityBuffer{
				getTestBufferWithScalableAttributesAndLimits("buffer1", &v1.ScalableRef{
					Name:     "replicaSetWithResources",
					Kind:     "ReplicaSet",
					APIGroup: "apps",
				}, nil, nil, &v1.ResourceList{
					"memory": resource.MustParse("9Gi"),
					"cpu":    resource.MustParse("200m"),
				}),
			},
			expectedStatus: []*v1.CapacityBufferStatus{
				testutil.GetBufferStatus(&v1.LocalObjectRef{Name: "capacitybuffer-buffer1-pod-template"}, ptr.To[int32](2), ptr.To[int64](0), nil, testutil.GetConditionReady()),
			},
			expectedNumberOfErrors: 0,
		},
		{
			name: "Limits exist with smaller replicas",
			buffers: []*v1.CapacityBuffer{
				getTestBufferWithScalableAttributesAndLimits("buffer1", &v1.ScalableRef{
					Name:     "replicaSetWithResources",
					Kind:     "ReplicaSet",
					APIGroup: "apps",
				}, nil, ptr.To[int32](1), &v1.ResourceList{
					"memory": resource.MustParse("9Gi"),
					"cpu":    resource.MustParse("200m"),
				}),
			},
			expectedStatus: []*v1.CapacityBufferStatus{
				testutil.GetBufferStatus(&v1.LocalObjectRef{Name: "capacitybuffer-buffer1-pod-template"}, ptr.To[int32](1), ptr.To[int64](0), nil, testutil.GetConditionReady()),
			},
			expectedNumberOfErrors: 0,
		},
		{
			name: "Limits exist with bigger replicas",
			buffers: []*v1.CapacityBuffer{
				getTestBufferWithScalableAttributesAndLimits("buffer1", &v1.ScalableRef{
					Name:     "replicaSetWithResources",
					Kind:     "ReplicaSet",
					APIGroup: "apps",
				}, nil, ptr.To[int32](5), &v1.ResourceList{
					"memory": resource.MustParse("9Gi"),
					"cpu":    resource.MustParse("200m"),
				}),
			},
			expectedStatus: []*v1.CapacityBufferStatus{
				testutil.GetBufferStatus(&v1.LocalObjectRef{Name: "capacitybuffer-buffer1-pod-template"}, ptr.To[int32](2), ptr.To[int64](0), nil, testutil.GetConditionReady()),
			},
			expectedNumberOfErrors: 0,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			resolver := fakepods.NewDefaultingResolver()
			translator := NewDefaultScalableObjectsTranslator(fakeCapacityBuffersClient, resolver)
			errors := translator.Translate(test.buffers)
			assert.Equal(t, test.expectedNumberOfErrors, len(errors))
			for i, buffer := range test.buffers {
				wantStatus := test.expectedStatus[i]
				if diff := cmp.Diff(wantStatus, &buffer.Status, cmpopts.IgnoreFields(metav1.Condition{}, "LastTransitionTime")); diff != "" {
					t.Errorf("buffer status mismatch (-want +got):\n%s", diff)
				}
			}
		})
	}
}

func getTestBufferWithScalableAttributesAndLimits(bufferName string, scalableRef *v1.ScalableRef, percentage *int32, replicas *int32, limits *v1.ResourceList) *v1.CapacityBuffer {
	buffer := getTestBufferWithScalableAttributes(bufferName, scalableRef, percentage, replicas)
	buffer.Spec.Limits = limits
	return buffer
}

func getTestBufferWithScalableAttributes(bufferName string, scalableRef *v1.ScalableRef, percentage *int32, replicas *int32) *v1.CapacityBuffer {
	buffer := &v1.CapacityBuffer{}
	buffer.Name = bufferName
	buffer.Namespace = defaultNamespace
	buffer.Spec.ScalableRef = scalableRef
	buffer.Spec.Percentage = percentage
	buffer.Spec.Replicas = replicas
	return buffer
}

func TestScalableObjectsTranslatorDryRunOwnerReference(t *testing.T) {
	deploy := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "my-deploy",
			Namespace: defaultNamespace,
			UID:       types.UID("deploy-uid"),
		},
		Spec: appsv1.DeploymentSpec{
			Replicas: new(int32(3)),
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels: map[string]string{"app": "my-deploy"},
				},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{Name: "app", Image: "nginx"}},
				},
			},
		},
	}

	wantDryRunOwnerRefs := []metav1.OwnerReference{{
		APIVersion: "apps/v1",
		Kind:       "Deployment",
		Name:       "my-deploy",
		UID:        types.UID("deploy-uid"),
		Controller: new(true),
	}}
	mutatedRequests := corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("500m")}

	kubeClient := fakeclient.NewClientset(deploy)
	var capturedDryRunPod *corev1.Pod
	kubeClient.PrependReactor("create", "pods", func(action ktesting.Action) (bool, runtime.Object, error) {
		createAction, ok := action.(ktesting.CreateActionImpl)
		if !ok {
			return false, nil, nil
		}
		dryRun := createAction.GetCreateOptions().DryRun
		if len(dryRun) != 1 || dryRun[0] != metav1.DryRunAll {
			return false, nil, nil
		}
		pod := createAction.GetObject().(*corev1.Pod)
		capturedDryRunPod = pod.DeepCopy()
		// Simulate an owner-aware mutating webhook (e.g. VPA) sizing the Pod when matched by controller OwnerReference.
		if cmp.Equal(wantDryRunOwnerRefs, pod.OwnerReferences) {
			pod.Spec.Containers[0].Resources.Requests = mutatedRequests.DeepCopy()
		}
		return true, pod, nil
	})

	cbClient, err := cbclient.NewCapacityBufferClientFromClients(buffersfake.NewClientset(), kubeClient, nil, nil)
	if err != nil {
		t.Fatalf("failed to create CapacityBufferClient: %v", err)
	}

	buffer := getTestBufferWithScalableAttributes(
		"buf",
		&v1.ScalableRef{APIGroup: "apps", Kind: "Deployment", Name: "my-deploy"},
		new(int32(100)),
		nil,
	)
	buffer.UID = types.UID("buf-uid")

	translator := NewDefaultScalableObjectsTranslator(cbClient, fakepods.NewDryRunResolver(kubeClient))
	errs := translator.Translate([]*v1.CapacityBuffer{buffer})
	if len(errs) != 0 {
		t.Fatalf("Translate() returned errors: %v", errs)
	}

	if capturedDryRunPod == nil {
		t.Fatal("expected dry-run Pod create to be called")
	}
	if diff := cmp.Diff(wantDryRunOwnerRefs, capturedDryRunPod.OwnerReferences); diff != "" {
		t.Errorf("dry-run Pod OwnerReferences mismatch (-want +got):\n%s", diff)
	}

	pt, err := kubeClient.CoreV1().PodTemplates(defaultNamespace).Get(t.Context(), "capacitybuffer-buf-pod-template", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("failed to get managed PodTemplate: %v", err)
	}
	wantTemplateOwnerRefs := []metav1.OwnerReference{{
		APIVersion: capacitybuffer.CapacityBufferApiVersion,
		Kind:       capacitybuffer.CapacityBufferKind,
		Name:       "buf",
		UID:        types.UID("buf-uid"),
		Controller: new(true),
	}}
	if diff := cmp.Diff(wantTemplateOwnerRefs, pt.OwnerReferences); diff != "" {
		t.Errorf("managed PodTemplate OwnerReferences mismatch (-want +got):\n%s", diff)
	}
	if len(pt.Template.OwnerReferences) != 0 {
		t.Errorf("managed PodTemplate.Template.OwnerReferences = %v, want empty", pt.Template.OwnerReferences)
	}
	if diff := cmp.Diff(mutatedRequests, pt.Template.Spec.Containers[0].Resources.Requests); diff != "" {
		t.Errorf("managed PodTemplate container requests mismatch (-want +got):\n%s", diff)
	}
}

type fakeAdmissionResolver struct {
	err       error
	templates []*corev1.PodTemplateSpec
}

func (r *fakeAdmissionResolver) Resolve(_ context.Context, ns string, tpl *corev1.PodTemplateSpec) (*corev1.Pod, error) {
	r.templates = append(r.templates, tpl.DeepCopy())
	if r.err != nil {
		return nil, r.err
	}
	pod := podutils.GetPodFromTemplate(tpl.DeepCopy())
	pod.Namespace = ns
	pod.OwnerReferences = append([]metav1.OwnerReference(nil), tpl.OwnerReferences...)
	if pod.Annotations == nil {
		pod.Annotations = map[string]string{}
	}
	pod.Annotations["mutated-by-webhook"] = "true"
	pod.Spec.Volumes = append(pod.Spec.Volumes, corev1.Volume{
		Name:         "kube-api-access-x7k2p",
		VolumeSource: corev1.VolumeSource{Projected: &corev1.ProjectedVolumeSource{}},
	})
	for i := range pod.Spec.Containers {
		pod.Spec.Containers[i].VolumeMounts = append(pod.Spec.Containers[i].VolumeMounts, corev1.VolumeMount{
			Name:      "kube-api-access-x7k2p",
			MountPath: "/var/run/secrets/kubernetes.io/serviceaccount",
		})
	}
	return pod, nil
}

func (r *fakeAdmissionResolver) RunsAdmission() bool { return true }

func TestScalableObjectsTranslatorTemplateFirst(t *testing.T) {
	stsDataClaimSpec := corev1.PersistentVolumeClaimSpec{
		AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOncePod},
		Resources: corev1.VolumeResourceRequirements{
			Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("10Gi")},
		},
	}

	makeStatefulSet := func() *appsv1.StatefulSet {
		return &appsv1.StatefulSet{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "db",
				Namespace: defaultNamespace,
				UID:       types.UID("db-uid"),
			},
			Spec: appsv1.StatefulSetSpec{
				Replicas: new(int32(5)),
				Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "db"}},
				Template: corev1.PodTemplateSpec{
					ObjectMeta: metav1.ObjectMeta{
						Labels: map[string]string{"app": "db"},
					},
					Spec: corev1.PodSpec{
						Containers: []corev1.Container{
							{
								Name:         "db",
								Image:        "db:v2",
								VolumeMounts: []corev1.VolumeMount{{Name: "data", MountPath: "/data"}},
							},
						},
					},
				},
				VolumeClaimTemplates: []corev1.PersistentVolumeClaim{
					{
						ObjectMeta: metav1.ObjectMeta{Name: "data"},
						Spec:       *stsDataClaimSpec.DeepCopy(),
					},
				},
			},
		}
	}

	makeLivePod := func() *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "db-0",
				Namespace: defaultNamespace,
				Labels: map[string]string{
					"app":                                 "db",
					appsv1.StatefulSetPodNameLabel:        "db-0",
					appsv1.PodIndexLabel:                  "0",
					appsv1.ControllerRevisionHashLabelKey: "db-6d4b",
				},
			},
			Spec: corev1.PodSpec{
				NodeName:  "node-1",
				Hostname:  "db-0",
				Subdomain: "db",
				Volumes: []corev1.Volume{
					{
						Name:         "data",
						VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "data-db-0"}},
					},
					{
						Name:         "kube-api-access-abcde",
						VolumeSource: corev1.VolumeSource{Projected: &corev1.ProjectedVolumeSource{}},
					},
				},
				Containers: []corev1.Container{
					{
						Name:  "db",
						Image: "db:v1",
						VolumeMounts: []corev1.VolumeMount{
							{Name: "data", MountPath: "/data"},
							{Name: "kube-api-access-abcde", MountPath: "/var/run/secrets/kubernetes.io/serviceaccount"},
						},
					},
				},
			},
		}
	}

	makeMapper := func() apimeta.RESTMapper {
		exampleGV := schema.GroupVersion{Group: "example.com", Version: "v1"}
		mapper := apimeta.NewDefaultRESTMapper([]schema.GroupVersion{appsv1.SchemeGroupVersion, exampleGV})
		mapper.Add(appsv1.SchemeGroupVersion.WithKind("StatefulSet"), apimeta.RESTScopeNamespace)
		mapper.Add(exampleGV.WithKind("Database"), apimeta.RESTScopeNamespace)
		return mapper
	}

	makeScaleClient := func(resource string, statusReplicas int32) *fakescale.FakeScaleClient {
		scaleClient := &fakescale.FakeScaleClient{}
		scaleClient.AddReactor("get", resource, func(action ktesting.Action) (bool, runtime.Object, error) {
			return true, &autoscalingv1.Scale{
				Status: autoscalingv1.ScaleStatus{Replicas: statusReplicas, Selector: "app=db"},
			}, nil
		})
		return scaleClient
	}

	sanitizedLivePodTemplate := corev1.PodTemplateSpec{
		ObjectMeta: metav1.ObjectMeta{
			Labels: map[string]string{
				"app":                                 "db",
				appsv1.ControllerRevisionHashLabelKey: "db-6d4b",
			},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "db", Image: "db:v1"}},
		},
	}

	tests := []struct {
		name                string
		objects             []runtime.Object
		scaleResource       string
		scaleStatusReplicas int32
		scalableRef         *v1.ScalableRef
		admissionResolver   bool
		dryRunErr           error
		wantErrors          int
		wantErrPrefix       string
		wantReplicas        *int32
		wantTemplate        *corev1.PodTemplateSpec
		checkResolver       func(t *testing.T, r *fakeAdmissionResolver)
	}{
		{
			name:                "dry-run succeeds while live pod exists",
			objects:             []runtime.Object{makeStatefulSet(), makeLivePod()},
			scaleResource:       "statefulsets",
			scaleStatusReplicas: 3,
			scalableRef:         &v1.ScalableRef{APIGroup: "apps", Kind: "StatefulSet", Name: "db"},
			admissionResolver:   true,
			wantErrors:          0,
			wantReplicas:        new(int32(5)),
			wantTemplate: &corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels:      map[string]string{"app": "db"},
					Annotations: map[string]string{"mutated-by-webhook": "true"},
				},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{Name: "db", Image: "db:v2"}},
				},
			},
			checkResolver: func(t *testing.T, r *fakeAdmissionResolver) {
				t.Helper()
				if len(r.templates) != 1 {
					t.Fatalf("expected resolver to be called once, got %d", len(r.templates))
				}
				tpl := r.templates[0]
				if tpl.Spec.Hostname != "" || tpl.Spec.Subdomain != "" {
					t.Errorf("expected empty hostname and subdomain, got %q / %q", tpl.Spec.Hostname, tpl.Spec.Subdomain)
				}
				wantVolumes := []corev1.Volume{{
					Name: "data",
					VolumeSource: corev1.VolumeSource{Ephemeral: &corev1.EphemeralVolumeSource{
						VolumeClaimTemplate: &corev1.PersistentVolumeClaimTemplate{Spec: *stsDataClaimSpec.DeepCopy()},
					}},
				}}
				if diff := cmp.Diff(wantVolumes, tpl.Spec.Volumes); diff != "" {
					t.Errorf("dry-run template Volumes mismatch (-want +got):\n%s", diff)
				}
				wantOwnerRefs := []metav1.OwnerReference{{
					APIVersion: "apps/v1",
					Kind:       "StatefulSet",
					Name:       "db",
					UID:        types.UID("db-uid"),
					Controller: new(true),
				}}
				if diff := cmp.Diff(wantOwnerRefs, tpl.OwnerReferences); diff != "" {
					t.Errorf("dry-run template OwnerReferences mismatch (-want +got):\n%s", diff)
				}
			},
		},
		{
			name:                "dry-run error falls back to sanitized live pod and keeps template replicas",
			objects:             []runtime.Object{makeStatefulSet(), makeLivePod()},
			scaleResource:       "statefulsets",
			scaleStatusReplicas: 3,
			scalableRef:         &v1.ScalableRef{APIGroup: "apps", Kind: "StatefulSet", Name: "db"},
			admissionResolver:   true,
			dryRunErr:           apierrors.NewForbidden(schema.GroupResource{Resource: "pods"}, "fake-pod-", errors.New("exceeded quota")),
			wantErrors:          0,
			wantReplicas:        new(int32(5)),
			wantTemplate:        sanitizedLivePodTemplate.DeepCopy(),
		},
		{
			name:              "dry-run error with no pods returns failed to resolve pod spec",
			objects:           []runtime.Object{makeStatefulSet()},
			scaleResource:     "statefulsets",
			scalableRef:       &v1.ScalableRef{APIGroup: "apps", Kind: "StatefulSet", Name: "db"},
			admissionResolver: true,
			dryRunErr:         apierrors.NewForbidden(schema.GroupResource{Resource: "pods"}, "fake-pod-", errors.New("exceeded quota")),
			wantErrors:        1,
			wantErrPrefix:     "Buffer not ready for provisioning: failed to resolve pod spec:",
		},
		{
			name:              "missing statefulset returns failed to resolve scalable object",
			scaleResource:     "statefulsets",
			scalableRef:       &v1.ScalableRef{APIGroup: "apps", Kind: "StatefulSet", Name: "db"},
			admissionResolver: true,
			wantErrors:        1,
			wantErrPrefix:     "Buffer not ready for provisioning: failed to resolve scalable object:",
		},
		{
			name:                "custom scalableRef uses live pod first without calling admission resolver",
			objects:             []runtime.Object{makeLivePod()},
			scaleResource:       "databases",
			scaleStatusReplicas: 3,
			scalableRef:         &v1.ScalableRef{APIGroup: "example.com", Kind: "Database", Name: "db"},
			admissionResolver:   true,
			wantErrors:          0,
			wantReplicas:        new(int32(3)),
			wantTemplate:        sanitizedLivePodTemplate.DeepCopy(),
			checkResolver: func(t *testing.T, r *fakeAdmissionResolver) {
				t.Helper()
				if len(r.templates) != 0 {
					t.Errorf("expected admission resolver not to be called for custom CRD, got %d calls", len(r.templates))
				}
			},
		},
		{
			name:                "DefaultingResolver with live pod keeps live-pod-first behavior and sanitizes",
			objects:             []runtime.Object{makeStatefulSet(), makeLivePod()},
			scaleResource:       "statefulsets",
			scaleStatusReplicas: 3,
			scalableRef:         &v1.ScalableRef{APIGroup: "apps", Kind: "StatefulSet", Name: "db"},
			admissionResolver:   false,
			wantErrors:          0,
			wantReplicas:        new(int32(3)),
			wantTemplate:        sanitizedLivePodTemplate.DeepCopy(),
		},
		{
			name:              "DefaultingResolver with no live pods strips ephemeral VCT volumes and dangling mounts",
			objects:           []runtime.Object{makeStatefulSet()},
			scaleResource:     "statefulsets",
			scalableRef:       &v1.ScalableRef{APIGroup: "apps", Kind: "StatefulSet", Name: "db"},
			admissionResolver: false,
			wantErrors:        0,
			wantReplicas:      new(int32(5)),
			wantTemplate: &corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels: map[string]string{"app": "db"},
				},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{Name: "db", Image: "db:v2"}},
				},
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			kubeClient := fakeclient.NewClientset(tc.objects...)
			scaleClient := makeScaleClient(tc.scaleResource, tc.scaleStatusReplicas)
			cbClient, err := cbclient.NewCapacityBufferClientFromClients(buffersfake.NewClientset(), kubeClient, scaleClient, makeMapper())
			if err != nil {
				t.Fatalf("failed to create CapacityBufferClient: %v", err)
			}

			var resolver fakepods.Resolver
			var admResolver *fakeAdmissionResolver
			if tc.admissionResolver {
				admResolver = &fakeAdmissionResolver{err: tc.dryRunErr}
				resolver = admResolver
			} else {
				resolver = fakepods.NewDefaultingResolver()
			}

			buffer := getTestBufferWithScalableAttributes("buf", tc.scalableRef, new(int32(100)), nil)
			translator := NewDefaultScalableObjectsTranslator(cbClient, resolver)
			errs := translator.Translate([]*v1.CapacityBuffer{buffer})
			if len(errs) != tc.wantErrors {
				t.Fatalf("Translate() error count = %d (errs=%v), want %d", len(errs), errs, tc.wantErrors)
			}

			if tc.wantErrors > 0 {
				if len(buffer.Status.Conditions) != 1 || buffer.Status.Conditions[0].Status != metav1.ConditionFalse {
					t.Fatalf("expected NotReady condition, got %+v", buffer.Status.Conditions)
				}
				if !strings.HasPrefix(buffer.Status.Conditions[0].Message, tc.wantErrPrefix) {
					t.Errorf("condition message = %q, want prefix %q", buffer.Status.Conditions[0].Message, tc.wantErrPrefix)
				}
				return
			}

			if diff := cmp.Diff(tc.wantReplicas, buffer.Status.Replicas); diff != "" {
				t.Errorf("buffer.Status.Replicas mismatch (-want +got):\n%s", diff)
			}
			if len(buffer.Status.Conditions) != 1 || buffer.Status.Conditions[0].Status != metav1.ConditionTrue {
				t.Errorf("expected Ready condition, got %+v", buffer.Status.Conditions)
			}

			pt, err := kubeClient.CoreV1().PodTemplates(defaultNamespace).Get(t.Context(), "capacitybuffer-buf-pod-template", metav1.GetOptions{})
			if err != nil {
				t.Fatalf("failed to get managed PodTemplate: %v", err)
			}
			if diff := cmp.Diff(*tc.wantTemplate, pt.Template, cmpopts.EquateEmpty()); diff != "" {
				t.Errorf("managed PodTemplate mismatch (-want +got):\n%s", diff)
			}
			if tc.checkResolver != nil && admResolver != nil {
				tc.checkResolver(t, admResolver)
			}
		})
	}
}
