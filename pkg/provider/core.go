// Copyright 2025 Google LLC
// Copyright SAP SE or an SAP affiliate company and Gardener contributors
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
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/gardener/machine-controller-manager/pkg/apis/machine/v1alpha1"
	"github.com/gardener/machine-controller-manager/pkg/util/provider/driver"
	"github.com/gardener/machine-controller-manager/pkg/util/provider/machinecodes/codes"
	"github.com/gardener/machine-controller-manager/pkg/util/provider/machinecodes/status"
	vmv1 "github.com/googlecloudplatform/google-distributed-cloud-apis/pkg/apis/public/virtualmachine/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	k8swait "k8s.io/apimachinery/pkg/util/wait"
	klog "k8s.io/klog/v2"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	api "github.com/gardener/machine-controller-manager-provider-gdc/pkg/provider/apis"
)

const GDCNetworkName = "default"
const defaultVMWaitTimeout = 10 * time.Minute
const vmStatusPollInterval = 5 * time.Second

// CreateMachine handles a machine creation request
// REQUIRED METHOD
//
// REQUEST PARAMETERS (driver.CreateMachineRequest)
// Machine               *v1alpha1.Machine        Machine object from whom VM is to be created
// MachineClass          *v1alpha1.MachineClass   MachineClass backing the machine object
// Secret                *corev1.Secret           Kubernetes secret that contains any sensitive data/credentials
//
// RESPONSE PARAMETERS (driver.CreateMachineResponse)
// ProviderID            string                   Unique identification of the VM at the cloud provider. This could be the same/different from req.MachineName.
//
//	ProviderID typically matches with the node.Spec.ProviderID on the node object.
//	Eg: gce://project-name/region/vm-ProviderID
//
// NodeName              string                   Returns the name of the node-object that the VM registers with Kubernetes.
//
//	This could be different from req.MachineName as well
//
// LastKnownState        string                   (Optional) Last known state of VM during the current operation.
//
//	Could be helpful to continue operations in future requests.
//
// OPTIONAL IMPLEMENTATION LOGIC
// It is optionally expected by the safety controller to use an identification mechanism to map the VM Created by a providerSpec.
// These could be done using tag(s)/resource-groups etc.
// This logic is used by safety controller to delete orphan VMs which are not backed by any machine CRD
func (p *Provider) CreateMachine(ctx context.Context, req *driver.CreateMachineRequest) (*driver.CreateMachineResponse, error) {
	// Log messages to track request
	klog.V(2).Infof("Machine creation request has been received for %q", req.Machine.Name)
	defer klog.V(2).Infof("Machine creation request has been processed for %q", req.Machine.Name)

	spec := &api.ProviderSpec{}
	err := json.Unmarshal(req.MachineClass.ProviderSpec.Raw, spec)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, "failed to parse MachineClass")
	}

	kubeClient, err := p.SPI.Client(req.Secret, spec)
	if err != nil {
		return nil, wrapError(err)
	}

	var (
		caInitScriptSecret   *corev1.Secret
		expectedCAInitScript []byte
	)
	// if vm uses image from RegistryURL, need to specify cert to authorize
	if spec.RegistryURL != "" && spec.CAData != "" {
		caInitScript, renderErr := renderCAInitScript(spec.RegistryURL, spec.CAData)
		if renderErr != nil {
			return nil, status.Error(codes.InvalidArgument, fmt.Sprintf("invalid registry configuration in MachineClass %q: %v", req.MachineClass.Name, renderErr))
		}
		expectedCAInitScript = []byte(caInitScript)
		caInitScriptSecret, err = p.createCAInitScriptSecret(ctx, kubeClient, req.Machine, spec, expectedCAInitScript)
		if err != nil {
			return nil, wrapError(err)
		}
	}

	var expectedUserData []byte
	if req.Secret != nil {
		expectedUserData = bytes.Clone(req.Secret.Data["userData"])
	}
	script, err := p.createSecret(ctx, kubeClient, req.Machine, spec, expectedUserData)
	if err != nil {
		return nil, wrapError(err)
	}

	disks := make([]vmv1.DiskAttachment, 0, len(spec.Disks))
	diskSizes := make([]resource.Quantity, 0, len(spec.Disks))
	for _, diskSpec := range spec.Disks {
		disk, diskSize, err := p.createDisk(ctx, kubeClient, req.Machine, spec, diskSpec)
		if err != nil {
			return nil, wrapError(err)
		}
		disks = append(disks, *disk)
		diskSizes = append(diskSizes, diskSize)
	}

	vm, err := p.createMachine(ctx, kubeClient, req.Machine, spec, disks, script.Name, caInitScriptSecret)
	if err != nil {
		return nil, wrapError(err)
	}

	if err := attachOwnerRefToScriptSecret(ctx, kubeClient, vm, req.Machine, spec.Project, script.Name, expectedUserData); err != nil {
		var statusErr *status.Status
		if errors.As(err, &statusErr) {
			return nil, statusErr
		}
		return nil, status.Error(codes.Internal, fmt.Sprintf("failed to set owner reference on init script: %v", err))
	}

	if caInitScriptSecret != nil {
		if err := attachOwnerRefToScriptSecret(ctx, kubeClient, vm, req.Machine, spec.Project, caInitScriptSecret.Name, expectedCAInitScript); err != nil {
			var statusErr *status.Status
			if errors.As(err, &statusErr) {
				return nil, statusErr
			}
			return nil, status.Error(codes.Internal, fmt.Sprintf("failed to set owner reference on ca init script: %v", err))
		}
	}

	for i, disk := range disks {
		if err := attachOwnerRefToDisk(ctx, kubeClient, vm, req.Machine, spec.Project, disk.VirtualMachineDiskRef.Name, spec.Disks[i], diskSizes[i]); err != nil {
			var statusErr *status.Status
			if errors.As(err, &statusErr) {
				return nil, statusErr
			}
			return nil, status.Error(codes.Internal, fmt.Sprintf("failed to set owner reference on disk %s: %v", disk.VirtualMachineDiskRef.Name, err))
		}
	}

	timeout := defaultVMWaitTimeout
	if spec.VMRunningTimeoutSeconds != nil {
		timeout = time.Duration(*spec.VMRunningTimeoutSeconds) * time.Second
	}

	if timeout > 0 {
		var (
			lastState   vmv1.VirtualMachineState
			lastReason  vmv1.VirtualMachineStateReason
			lastMessage string
		)
		if err := k8swait.PollUntilContextTimeout(ctx, vmStatusPollInterval, timeout, true, func(ctx context.Context) (bool, error) {
			currentVM := &vmv1.VirtualMachine{}
			if err := kubeClient.Get(ctx, client.ObjectKey{Name: vm.Name, Namespace: vm.Namespace}, currentVM); err != nil {
				if apierrors.IsNotFound(err) {
					return false, nil
				}
				return false, err
			}
			if vm.UID != "" && currentVM.UID != vm.UID {
				return false, status.Error(codes.AlreadyExists, fmt.Sprintf("VirtualMachine %q in namespace %q was replaced while waiting to run", vm.Name, vm.Namespace))
			}
			lastState = currentVM.Status.State
			lastReason = currentVM.Status.Reason
			lastMessage = currentVM.Status.Message
			if currentVM.Status.State == vmv1.VirtualMachineStateRunning {
				return true, nil
			}
			if stateErr := checkVMErrorState(currentVM); stateErr != nil {
				return false, stateErr
			}
			return false, nil
		}); err != nil {
			if _, ok := status.FromError(err); ok {
				return nil, err
			}
			if errors.Is(err, context.DeadlineExceeded) {
				return nil, status.Error(codes.DeadlineExceeded, fmt.Sprintf("failed to wait for VM %s to be running: still not running after %s (last state: %q, reason: %q, message: %q)", vm.Name, timeout, lastState, lastReason, lastMessage))
			}
			return nil, status.Error(codes.Internal, fmt.Sprintf("failed to wait for VM %s to be running: %v", vm.Name, err))
		}
	}

	return &driver.CreateMachineResponse{
		ProviderID:     vm.Name,
		NodeName:       req.Machine.Name,
		LastKnownState: fmt.Sprintf("Created %s", vm.Name),
	}, nil
}

func (p *Provider) createMachine(ctx context.Context, c client.Client, machine *v1alpha1.Machine, spec *api.ProviderSpec, disks []vmv1.DiskAttachment, secretName string, caInitScriptSecret *corev1.Secret) (*vmv1.VirtualMachine, error) {
	startupScripts := []vmv1.StartupScript{}
	if caInitScriptSecret != nil {
		startupScripts = append(startupScripts, vmv1.StartupScript{
			Name: "caInit",
			ScriptSecretRef: &corev1.LocalObjectReference{
				Name: caInitScriptSecret.Name,
			},
		})
	}
	startupScripts = append(startupScripts, vmv1.StartupScript{
		Name: "userData",
		ScriptSecretRef: &corev1.LocalObjectReference{
			Name: secretName,
		},
	})

	compute := vmv1.Compute{
		VirtualMachineType: spec.MachineType,
	}
	vm := &vmv1.VirtualMachine{
		ObjectMeta: metav1.ObjectMeta{
			Name:      machine.Name,
			Namespace: spec.Project,
			Labels:    expectedVMLabels(machine, spec),
		},
		Spec: vmv1.VirtualMachineSpec{
			Disks:          disks,
			Compute:        compute,
			StartupScripts: startupScripts,
			GuestEnvironment: &vmv1.GuestEnvironment{
				AccessManagement: &vmv1.AccessManagementConfig{
					Enable: spec.AccessEnabled,
				},
			},
			Network: &vmv1.NetworkSpec{
				Interfaces: []vmv1.NetworkInterfaceSpec{
					{
						Network: GDCNetworkName,
						Subnet:  spec.SubnetName,
					},
				},
			},
		},
	}

	alreadyExists := false
	if err := c.Create(ctx, vm); err != nil {
		if !apierrors.IsAlreadyExists(err) {
			return nil, fmt.Errorf("failed to create VirtualMachine for %q in namespace: %q, %w", machine.Name, spec.Project, err)
		}
		alreadyExists = true
	}
	currentVM := &vmv1.VirtualMachine{}
	if err := c.Get(ctx, client.ObjectKey{Namespace: spec.Project, Name: machine.Name}, currentVM); err != nil {
		return nil, fmt.Errorf("failed to get VirtualMachine for %q in namespace: %q, %w", machine.Name, spec.Project, err)
	}
	if alreadyExists {
		if currentVM.DeletionTimestamp != nil {
			return nil, status.Error(codes.Aborted, fmt.Sprintf("existing VirtualMachine %q in namespace %q is currently terminating", machine.Name, spec.Project))
		}
		if err := verifyExistingVM(machine, spec, currentVM, disks, startupScripts); err != nil {
			return nil, status.Error(codes.AlreadyExists, fmt.Sprintf("existing VirtualMachine %q in namespace %q cannot be reused: %v", machine.Name, spec.Project, err))
		}
	} else if err := verifyCreateOwnership(machine, currentVM.Labels); err != nil {
		return nil, status.Error(codes.AlreadyExists, fmt.Sprintf("VirtualMachine %q in namespace %q changed ownership after creation: %v", machine.Name, spec.Project, err))
	}
	return currentVM, nil
}

func (p *Provider) createDisk(ctx context.Context, c client.Client, machine *v1alpha1.Machine, spec *api.ProviderSpec, diskSpec *api.Disk) (*vmv1.DiskAttachment, resource.Quantity, error) {
	diskName := bootDiskName(machine.Name)
	if !diskSpec.Boot {
		diskName = fmt.Sprintf("%s-disk", machine.Name)
	}
	diskSize, err := resource.ParseQuantity(fmt.Sprintf("%dGi", diskSpec.SizeGB))
	if err != nil {
		return nil, resource.Quantity{}, fmt.Errorf("invalid disk size, %w", err)
	}
	disk := &vmv1.VirtualMachineDisk{
		ObjectMeta: metav1.ObjectMeta{
			Name:      diskName,
			Namespace: spec.Project,
			Labels:    expectedDiskLabels(machine, diskSpec),
		},
		Spec: vmv1.VirtualMachineDiskSpec{
			Source: &vmv1.DiskSource{
				Image: &vmv1.ImageDiskSource{
					Name:      diskSpec.Image,
					Namespace: diskSpec.Project,
				},
			},
			Size: diskSize,
			Type: vmv1.DiskType(diskSpec.Type),
		},
	}
	if err := c.Create(ctx, disk); err != nil {
		if !apierrors.IsAlreadyExists(err) {
			return nil, resource.Quantity{}, fmt.Errorf("failed to create VirtualMachineDisk for %q in namespace: %q, %w", diskName, spec.Project, err)
		}
		existing := &vmv1.VirtualMachineDisk{}
		if getErr := c.Get(ctx, client.ObjectKey{Namespace: spec.Project, Name: diskName}, existing); getErr != nil {
			return nil, resource.Quantity{}, fmt.Errorf("failed to get existing VirtualMachineDisk %q in namespace: %q, %w", diskName, spec.Project, getErr)
		}
		if existing.DeletionTimestamp != nil {
			return nil, resource.Quantity{}, status.Error(codes.Aborted, fmt.Sprintf("existing VirtualMachineDisk %q in namespace %q is currently terminating", diskName, spec.Project))
		}
		if verifyErr := verifyDisk(machine, existing, diskSpec, diskSize); verifyErr != nil {
			return nil, resource.Quantity{}, status.Error(codes.AlreadyExists, fmt.Sprintf("existing VirtualMachineDisk %q in namespace %q cannot be reused: %v", diskName, spec.Project, verifyErr))
		}
	}
	return &vmv1.DiskAttachment{
		Boot:       ptr.To(diskSpec.Boot),
		AutoDelete: ptr.To(diskSpec.AutoDelete),
		VirtualMachineDiskRef: corev1.LocalObjectReference{
			Name: diskName,
		},
	}, diskSize, nil
}

func (p *Provider) createSecret(ctx context.Context, c client.Client, machine *v1alpha1.Machine, spec *api.ProviderSpec, expectedUserData []byte) (*corev1.Secret, error) {
	return createOrVerifyScriptSecret(ctx, c, machine, spec.Project, userDataSecretName(machine.Name), expectedUserData, "init script")
}

// caInitScriptTemplate installs the registry CA for containerd before the kubelet starts.
// The script runs as root on every new node, so both values are inserted as single-quoted
// shell words and every expansion is quoted: MachineClass content can neither change the
// control flow of the script nor be split into several words.
const caInitScriptTemplate = `#!/bin/bash
export REGISTRY=%s
export CADATA=%s
mkdir -p "/etc/containerd/certs.d/${REGISTRY}"
echo "${CADATA}" | openssl base64 -A -d > "/etc/containerd/certs.d/${REGISTRY}/ca.crt"`

// renderCAInitScript returns the CA init script for the given registry endpoint and
// base64-encoded CA bundle.
func renderCAInitScript(registryURL, caData string) (string, error) {
	registry := strings.TrimSpace(registryURL)
	for _, element := range strings.Split(registry, "/") {
		if element == ".." {
			return "", errors.New(`registryURL must not contain ".." path elements`)
		}
	}
	// Decode and re-encode so that only canonical base64 characters reach the script.
	decoded, err := base64.StdEncoding.DecodeString(caData)
	if err != nil {
		return "", errors.New("caData must be base64 encoded")
	}
	return fmt.Sprintf(caInitScriptTemplate, shellQuote(registry), shellQuote(base64.StdEncoding.EncodeToString(decoded))), nil
}

// shellQuote returns s as a single-quoted POSIX shell word.
func shellQuote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}

func (p *Provider) createCAInitScriptSecret(ctx context.Context, c client.Client, machine *v1alpha1.Machine, spec *api.ProviderSpec, expectedScript []byte) (*corev1.Secret, error) {
	return createOrVerifyScriptSecret(ctx, c, machine, spec.Project, caInitScriptSecretName(machine.Name), expectedScript, "CA setup secret")
}

// DeleteMachine handles a machine deletion request
//
// REQUEST PARAMETERS (driver.DeleteMachineRequest)
// Machine               *v1alpha1.Machine        Machine object from whom VM is to be deleted
// MachineClass          *v1alpha1.MachineClass   MachineClass backing the machine object
// Secret                *corev1.Secret           Kubernetes secret that contains any sensitive data/credentials
//
// RESPONSE PARAMETERS (driver.DeleteMachineResponse)
// LastKnownState        bytes(blob)              (Optional) Last known state of VM during the current operation.
//
//	Could be helpful to continue operations in future requests.
func (p *Provider) DeleteMachine(ctx context.Context, req *driver.DeleteMachineRequest) (*driver.DeleteMachineResponse, error) {
	// Log messages to track delete request
	klog.V(2).Infof("Machine deletion request has been received for %q", req.Machine.Name)
	defer klog.V(2).Infof("Machine deletion request has been processed for %q", req.Machine.Name)

	spec := &api.ProviderSpec{}
	err := json.Unmarshal(req.MachineClass.ProviderSpec.Raw, spec)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, "failed to parse MachineClass")
	}

	kubeClient, err := p.SPI.Client(req.Secret, spec)
	if err != nil {
		return nil, wrapError(err)
	}
	vm := &vmv1.VirtualMachine{}
	err = kubeClient.Get(ctx, types.NamespacedName{
		Namespace: spec.Project,
		Name:      req.Machine.Name,
	}, vm)
	if err != nil {
		// When the VirtualMachine is not found, clean up any name-derived sidecar
		// resources that are verified to belong to this Machine.
		if apierrors.IsNotFound(err) {
			if sidecarErr := deleteOwnedSidecars(ctx, kubeClient, req.Machine, nil, spec.Project); sidecarErr != nil {
				return nil, wrapError(sidecarErr)
			}
			return &driver.DeleteMachineResponse{}, nil
		}
		return nil, wrapError(err)
	}

	if ownErr := verifyVMDeleteOwnership(req.Machine, spec, vm); ownErr != nil {
		klog.Warningf("Refusing to delete VirtualMachine %q in namespace %q: %v (leaving it in place)", vm.Name, spec.Project, ownErr)
		// Still clean up any partial sidecars explicitly carrying this Machine's UID
		// (for example, created before CreateMachine failed on the colliding VM).
		if req.Machine.UID != "" {
			if sidecarErr := deleteOwnedSidecars(ctx, kubeClient, req.Machine, nil, spec.Project); sidecarErr != nil {
				return nil, wrapError(sidecarErr)
			}
		}
		return nil, status.Error(codes.NotFound, fmt.Sprintf("VirtualMachine %q in namespace %q does not belong to machine %q: %v", vm.Name, spec.Project, req.Machine.Name, ownErr))
	}

	if err := kubeClient.Delete(ctx, vm, deleteOptionsForObject(vm)...); client.IgnoreNotFound(err) != nil {
		return nil, wrapError(fmt.Errorf("failed to delete vm %q in namespace %q, %w", req.Machine.Name, spec.Project, err))
	}

	if sidecarErr := deleteOwnedSidecars(ctx, kubeClient, req.Machine, vm, spec.Project); sidecarErr != nil {
		return nil, wrapError(sidecarErr)
	}

	return &driver.DeleteMachineResponse{}, nil
}

// GetMachineStatus handles a machine get status request
// OPTIONAL METHOD
//
// REQUEST PARAMETERS (driver.GetMachineStatusRequest)
// Machine               *v1alpha1.Machine        Machine object from whom VM status needs to be returned
// MachineClass          *v1alpha1.MachineClass   MachineClass backing the machine object
// Secret                *corev1.Secret           Kubernetes secret that contains any sensitive data/credentials
//
// RESPONSE PARAMETERS (driver.GetMachineStatusResponse)
// ProviderID            string                   Unique identification of the VM at the cloud provider. This could be the same/different from req.MachineName.
//
//	ProviderID typically matches with the node.Spec.ProviderID on the node object.
//	Eg: gce://project-name/region/vm-ProviderID
//
// NodeName             string                    Returns the name of the node-object that the VM registers with Kubernetes.
//
//	This could be different from req.MachineName as well
//
// The request should return a NOT_FOUND (5) status error code if the machine is not existing
func (p *Provider) GetMachineStatus(ctx context.Context, req *driver.GetMachineStatusRequest) (*driver.GetMachineStatusResponse, error) {
	// Log messages to track start and end of request
	klog.V(2).Infof("Get request has been received for %q", req.Machine.Name)
	defer klog.V(2).Infof("Machine get request has been processed for %q", req.Machine.Name)

	spec := &api.ProviderSpec{}
	if err := json.Unmarshal(req.MachineClass.ProviderSpec.Raw, spec); err != nil {
		return nil, status.Error(codes.InvalidArgument, "failed to parse MachineClass")
	}

	// A Machine without a provider ID is not bound to a VM yet, so never adopt an existing VM
	// here. Report NotFound instead: MCM then calls CreateMachine, which verifies the ownership
	// and content of any existing VM, disks, and startup script Secrets before reusing them, and
	// waits for the VM to run.
	if req.Machine.Spec.ProviderID == "" && req.Machine.DeletionTimestamp == nil {
		return nil, status.Error(codes.NotFound, fmt.Sprintf("machine %q is not bound to a VirtualMachine yet", req.Machine.Name))
	}

	kubeClient, err := p.SPI.Client(req.Secret, spec)
	if err != nil {
		return nil, wrapError(err)
	}

	vm := &vmv1.VirtualMachine{}
	err = kubeClient.Get(ctx, types.NamespacedName{
		Namespace: spec.Project,
		Name:      req.Machine.Name,
	}, vm)
	if err != nil {
		if apierrors.IsNotFound(err) {
			return nil, status.Error(codes.NotFound, fmt.Sprintf("VirtualMachine %q in namespace %q not found", req.Machine.Name, spec.Project))
		}
		return nil, wrapError(err)
	}

	if ownErr := verifyVMDeleteOwnership(req.Machine, spec, vm); ownErr != nil {
		// During deletion, treat a foreign VM as NotFound so MCM proceeds to
		// DeleteMachine (which enforces ownership and leaves the foreign VM in place)
		// instead of retrying GetVMStatus indefinitely.
		if req.Machine.DeletionTimestamp != nil {
			klog.Warningf("Ignoring foreign VirtualMachine %q in namespace %q during deletion of machine %q: %v", vm.Name, spec.Project, req.Machine.Name, ownErr)
			return nil, status.Error(codes.NotFound, fmt.Sprintf("VirtualMachine %q in namespace %q does not belong to machine %q: %v", vm.Name, spec.Project, req.Machine.Name, ownErr))
		}
		return nil, status.Error(codes.AlreadyExists, fmt.Sprintf("VirtualMachine %q in namespace %q does not belong to machine %q: %v", vm.Name, spec.Project, req.Machine.Name, ownErr))
	}

	if req.Machine.DeletionTimestamp == nil {
		if vm.DeletionTimestamp != nil {
			return nil, status.Error(codes.Aborted, fmt.Sprintf("VirtualMachine %q in namespace %q is currently terminating", vm.Name, spec.Project))
		}
		if stateErr := checkVMErrorState(vm); stateErr != nil {
			return nil, stateErr
		}
	}

	return &driver.GetMachineStatusResponse{
		ProviderID: vm.Name,
		NodeName:   req.Machine.Name,
	}, nil
}

// ListMachines lists all the machines possibly created by a providerSpec
// Identifying machines created by a given providerSpec depends on the OPTIONAL IMPLEMENTATION LOGIC
// you have used to identify machines created by a providerSpec. It could be tags/resource-groups etc
// OPTIONAL METHOD
//
// REQUEST PARAMETERS (driver.ListMachinesRequest)
// MachineClass          *v1alpha1.MachineClass   MachineClass based on which VMs created have to be listed
// Secret                *corev1.Secret           Kubernetes secret that contains any sensitive data/credentials
//
// RESPONSE PARAMETERS (driver.ListMachinesResponse)
// MachineList           map<string,string>  A map containing the keys as the MachineID and value as the MachineName
//
//	for all machines that were possibly created by this ProviderSpec
func (p *Provider) ListMachines(ctx context.Context, req *driver.ListMachinesRequest) (*driver.ListMachinesResponse, error) {
	// Log messages to track start and end of request
	klog.V(2).Infof("List machines request has been received for %q", req.MachineClass.Name)
	defer klog.V(2).Infof("List machines request has been received for %q", req.MachineClass.Name)

	spec := &api.ProviderSpec{}
	if err := json.Unmarshal(req.MachineClass.ProviderSpec.Raw, spec); err != nil {
		errMsg := "failed to parse MachineClass " + req.MachineClass.Name
		return nil, status.Error(codes.InvalidArgument, errMsg)
	}

	// The labels are the only way to tell which VMs belong to this MachineClass. An empty
	// selector would match every VM in the project, and orphan collection deletes every
	// listed VM that has no Machine object.
	if len(spec.Labels) == 0 {
		return nil, status.Error(codes.InvalidArgument, fmt.Sprintf("MachineClass %q has no providerSpec.labels to identify its VMs", req.MachineClass.Name))
	}

	vmList := &vmv1.VirtualMachineList{}
	vmLabels := spec.Labels

	kubeClient, err := p.SPI.Client(req.Secret, spec)
	if err != nil {
		return nil, wrapError(err)
	}

	// List machines filter by namespace and labels
	if err := kubeClient.List(ctx, vmList, client.InNamespace(spec.Project), client.MatchingLabels(vmLabels)); err != nil {
		return nil, wrapError(fmt.Errorf("failed to list VMs in namespace %q: %w", spec.Project, err))
	}
	machineList := make(map[string]string)
	for _, vm := range vmList.Items {
		machineList[vm.Name] = vm.Name // ProviderID: vm.Name, MachineName: vm.Name
	}

	return &driver.ListMachinesResponse{
		MachineList: machineList,
	}, nil
}

// GetVolumeIDs returns a list of Volume IDs for all PV Specs for whom a provider volume was found
//
// REQUEST PARAMETERS (driver.GetVolumeIDsRequest)
// PVSpecList            []*corev1.PersistentVolumeSpec       PVSpecsList is a list PV specs for whom volume-IDs are required.
//
// RESPONSE PARAMETERS (driver.GetVolumeIDsResponse)
// VolumeIDs             []string                             VolumeIDs is a repeated list of VolumeIDs.
func (p *Provider) GetVolumeIDs(ctx context.Context, req *driver.GetVolumeIDsRequest) (*driver.GetVolumeIDsResponse, error) {
	// Log messages to track start and end of request
	klog.V(2).Infof("GetVolumeIDs request has been received for %q", req.PVSpecs)
	defer klog.V(2).Infof("GetVolumeIDs request has been processed successfully for %q", req.PVSpecs)

	return &driver.GetVolumeIDsResponse{}, status.Error(codes.Unimplemented, "")
}

// GenerateMachineClassForMigration helps in migration of one kind of machineClass CR to another kind.
// For instance a machineClass custom resource of `AWSMachineClass` to `MachineClass`.
// Implement this functionality only if something like this is desired in your setup.
// If you don't require this functionality leave it as is. (return Unimplemented)
//
// The following are the tasks typically expected out of this method
// 1. Validate if the incoming classSpec is valid one for migration (e.g. has the right kind).
// 2. Migrate/Copy over all the fields/spec from req.ProviderSpecificMachineClass to req.MachineClass
// For an example refer
//
//	https://github.com/prashanth26/machine-controller-manager-provider-gcp/blob/migration/pkg/gcp/machine_controller.go#L222-L233
//
// REQUEST PARAMETERS (driver.GenerateMachineClassForMigration)
// ProviderSpecificMachineClass    interface{}                             ProviderSpecificMachineClass is provider specific machine class object (E.g. AWSMachineClass). Typecasting is required here.
// MachineClass 				   *v1alpha1.MachineClass                  MachineClass is the machine class object that is to be filled up by this method.
// ClassSpec                       *v1alpha1.ClassSpec                     Some more classSpec details useful while migration.
//
// RESPONSE PARAMETERS (driver.GenerateMachineClassForMigration)
// NONE
func (p *Provider) GenerateMachineClassForMigration(ctx context.Context, req *driver.GenerateMachineClassForMigrationRequest) (*driver.GenerateMachineClassForMigrationResponse, error) {
	// Log messages to track start and end of request
	klog.V(2).Infof("MigrateMachineClass request has been received for %q", req.ClassSpec)
	defer klog.V(2).Infof("MigrateMachineClass request has been processed successfully for %q", req.ClassSpec)

	return &driver.GenerateMachineClassForMigrationResponse{}, status.Error(codes.Unimplemented, "")
}

// wrapError translates k8s errors to machine error codes that can be understood by machine-controller-manager
func wrapError(err error) error {
	if err == nil {
		return nil
	}
	var statusErr *status.Status
	if errors.As(err, &statusErr) {
		return statusErr
	}
	switch {
	case apierrors.IsInvalid(err):
		return status.Error(codes.InvalidArgument, err.Error())
	case apierrors.IsAlreadyExists(err):
		return status.Error(codes.AlreadyExists, err.Error())
	case apierrors.IsNotFound(err):
		return status.Error(codes.NotFound, err.Error())
	case apierrors.IsForbidden(err):
		return status.Error(codes.PermissionDenied, err.Error())
	case apierrors.IsUnauthorized(err):
		return status.Error(codes.Unauthenticated, err.Error())
	default:
		return status.Error(codes.Internal, err.Error())
	}
}

func bootDiskName(machineName string) string {
	return machineName + "-boot-disk"
}

func caInitScriptSecretName(machineName string) string {
	return machineName + "-cainit-script"
}

func userDataSecretName(machineName string) string {
	return machineName + "-init-script"
}
