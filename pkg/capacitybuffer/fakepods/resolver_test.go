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

package fakepods

import (
	"context"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/kubernetes/fake"
)

type stubAdmissionResolver struct {
	runsAdmission bool
}

func (r stubAdmissionResolver) Resolve(context.Context, string, *corev1.PodTemplateSpec) (*corev1.Pod, error) {
	return nil, nil
}

func (r stubAdmissionResolver) RunsAdmission() bool { return r.runsAdmission }

func TestRunsAdmission(t *testing.T) {
	tests := []struct {
		name     string
		resolver Resolver
		want     bool
	}{
		{
			name:     "DryRunResolver runs admission",
			resolver: NewDryRunResolver(fake.NewClientset()),
			want:     true,
		},
		{
			name:     "DefaultingResolver does not run admission",
			resolver: NewDefaultingResolver(),
			want:     false,
		},
		{
			name:     "custom resolver reporting false does not run admission",
			resolver: stubAdmissionResolver{runsAdmission: false},
			want:     false,
		},
		{
			name:     "nil resolver does not run admission",
			resolver: nil,
			want:     false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := RunsAdmission(tc.resolver); got != tc.want {
				t.Errorf("RunsAdmission() = %v, want %v", got, tc.want)
			}
		})
	}
}
