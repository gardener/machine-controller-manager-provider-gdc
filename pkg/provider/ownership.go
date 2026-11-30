// Copyright 2026 Google LLC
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
	"errors"
	"fmt"
	"maps"
	"strings"

	"github.com/gardener/machine-controller-manager/pkg/apis/machine/v1alpha1"
	"github.com/gardener/machine-controller-manager/pkg/util/provider/machinecodes/codes"
	"github.com/gardener/machine-controller-manager/pkg/util/provider/machinecodes/status"
	networkingv1 "github.com/googlecloudplatform/google-distributed-cloud-apis/pkg/apis/public/networking/v1"
	vmv1 "github.com/googlecloudplatform/google-distributed-cloud-apis/pkg/apis/public/virtualmachine/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	klog "k8s.io/klog/v2"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	api "github.com/gardener/machine-controller-manager-provider-gdc/pkg/provider/apis"
)

// machineUIDLabel records the UID of the Machine object that created a GDC VirtualMachine,
// VirtualMachineDisk, or startup script Secret. The key is domain-prefixed so that it cannot
// collide with labels taken from providerSpec.labels.
const machineUIDLabel = "mcm.gdc.gardener.cloud/machine-uid"

// expectedVMLabels builds the label map for a VirtualMachine without mutating spec.Labels.
func expectedVMLabels(machine *v1alpha1.Machine, spec *api.ProviderSpec) map[string]string {
	labels := maps.Clone(spec.Labels)
	// EnableEgress controls a legacy NAT label on the VM, which is the inverse of the new flag:
	// - EnableEgress == true: omit the legacy label (Cloud NAT handles egress).
	// - EnableEgress == false: omit the legacy label (egress disabled).
	// - EnableEgress == nil: set the legacy NAT label to preserve existing behavior.
	if spec.EnableEgress == nil {
		if labels == nil {
			labels = make(map[string]string)
		}
		labels[networkingv1.EnableEgressNATLabelKey] = "true"
	}
	if machine.UID != "" {
		if labels == nil {
			labels = make(map[string]string)
		}
		labels[machineUIDLabel] = string(machine.UID)
	}
	return labels
}

// expectedDiskLabels builds the label map for a VirtualMachineDisk without mutating diskSpec.Labels.
func expectedDiskLabels(machine *v1alpha1.Machine, diskSpec *api.Disk) map[string]string {
	labels := maps.Clone(diskSpec.Labels)
	if machine.UID != "" {
		if labels == nil {
			labels = make(map[string]string)
		}
		labels[machineUIDLabel] = string(machine.UID)
	}
	return labels
}

// expectedSecretLabels builds the label map for a startup script Secret.
func expectedSecretLabels(machine *v1alpha1.Machine) map[string]string {
	if machine.UID == "" {
		return nil
	}
	return map[string]string{
		machineUIDLabel: string(machine.UID),
	}
}

// hasAllLabels returns true if every key/value pair in expected is present with the same value in actual.
func hasAllLabels(actual, expected map[string]string) bool {
	for k, v := range expected {
		if actual[k] != v {
			return false
		}
	}
	return true
}

// verifyCreateOwnership verifies that an existing object encountered during CreateMachine
// belongs to machine. When machine.UID is non-empty, the object must carry a matching
// machineUIDLabel; unlabelled or differently-owned objects are rejected. When machine.UID
// is empty, any object carrying a machineUIDLabel is rejected.
func verifyCreateOwnership(machine *v1alpha1.Machine, objLabels map[string]string) error {
	existingUID := objLabels[machineUIDLabel]
	if machine.UID != "" {
		if existingUID == "" {
			return fmt.Errorf("missing ownership label %q (expected %q)", machineUIDLabel, machine.UID)
		}
		if existingUID != string(machine.UID) {
			return fmt.Errorf("ownership label %q is %q, expected %q", machineUIDLabel, existingUID, machine.UID)
		}
		return nil
	}
	if existingUID != "" {
		return fmt.Errorf("ownership label %q is %q, expected none", machineUIDLabel, existingUID)
	}
	return nil
}

// verifyScriptSecretOwner validates ownership and type of an existing startup script Secret.
func verifyScriptSecretOwner(machine *v1alpha1.Machine, existing *corev1.Secret) error {
	if err := verifyCreateOwnership(machine, existing.Labels); err != nil {
		return err
	}
	if existing.Type != "" && existing.Type != corev1.SecretTypeOpaque {
		return fmt.Errorf("secret type is %q, expected %q", existing.Type, corev1.SecretTypeOpaque)
	}
	return nil
}

// scriptSecretMatches reports whether a startup script Secret holds exactly the expected script.
func scriptSecretMatches(s *corev1.Secret, expectedScript []byte) bool {
	got, ok := s.Data["script"]
	return ok && len(s.Data) == 1 && bytes.Equal(got, expectedScript)
}

// verifyDisk validates ownership, labels, image source, size, and type of an existing VirtualMachineDisk.
func verifyDisk(machine *v1alpha1.Machine, existing *vmv1.VirtualMachineDisk, diskSpec *api.Disk, expectedSize resource.Quantity) error {
	if err := verifyCreateOwnership(machine, existing.Labels); err != nil {
		return err
	}
	if !hasAllLabels(existing.Labels, diskSpec.Labels) {
		return errors.New("disk labels do not match expected labels")
	}
	if existing.Spec.Source != nil && existing.Spec.Source.ImageFamily != nil {
		return errors.New("disk uses unexpected imageFamily source")
	}
	var gotImageName, gotImageNamespace string
	if existing.Spec.Source != nil && existing.Spec.Source.Image != nil {
		gotImageName = existing.Spec.Source.Image.Name
		gotImageNamespace = existing.Spec.Source.Image.Namespace
	}
	// GDC defaults an empty image namespace to the disk's own namespace.
	imageNamespaceMatches := gotImageNamespace == diskSpec.Project ||
		(diskSpec.Project == "" && gotImageNamespace == existing.Namespace)
	if gotImageName != diskSpec.Image || !imageNamespaceMatches {
		return fmt.Errorf("disk image source is %q/%q, expected %q/%q", gotImageNamespace, gotImageName, diskSpec.Project, diskSpec.Image)
	}
	// GDC defaults a zero size to the image's minimum disk size, so only an explicit size is compared.
	if !expectedSize.IsZero() && existing.Spec.Size.Cmp(expectedSize) != 0 {
		return fmt.Errorf("disk size is %s, expected %s", existing.Spec.Size.String(), expectedSize.String())
	}
	expectedType := vmv1.DiskType(diskSpec.Type)
	if expectedType != "" {
		if existing.Spec.Type != expectedType {
			return fmt.Errorf("disk type is %q, expected %q", existing.Spec.Type, expectedType)
		}
	} else if existing.Spec.Type != "" && existing.Spec.Type != vmv1.DiskTypeStandard {
		return fmt.Errorf("disk type is %q, expected default (%q)", existing.Spec.Type, vmv1.DiskTypeStandard)
	}
	return nil
}

// verifyExistingVM validates ownership, labels, compute, disks, startup scripts, and network
// configuration of an existing VirtualMachine before CreateMachine reuses it.
func verifyExistingVM(
	machine *v1alpha1.Machine,
	spec *api.ProviderSpec,
	existing *vmv1.VirtualMachine,
	expectedDisks []vmv1.DiskAttachment,
	expectedScripts []vmv1.StartupScript,
) error {
	if err := verifyCreateOwnership(machine, existing.Labels); err != nil {
		return err
	}
	if !hasAllLabels(existing.Labels, expectedVMLabels(machine, spec)) {
		return errors.New("VM labels do not match expected labels")
	}
	if existing.Spec.TemplateRef != nil {
		return errors.New("VM uses unexpected templateRef")
	}
	if existing.Spec.Compute.VirtualMachineType != spec.MachineType {
		return fmt.Errorf("VM machineType is %q, expected %q", existing.Spec.Compute.VirtualMachineType, spec.MachineType)
	}
	if len(existing.Spec.Disks) != len(expectedDisks) {
		return fmt.Errorf("VM has %d disk(s), expected %d", len(existing.Spec.Disks), len(expectedDisks))
	}
	for i, exp := range expectedDisks {
		got := existing.Spec.Disks[i]
		if got.VirtualMachineDiskRef.Name != exp.VirtualMachineDiskRef.Name ||
			ptr.Deref(got.Boot, false) != ptr.Deref(exp.Boot, false) ||
			ptr.Deref(got.AutoDelete, false) != ptr.Deref(exp.AutoDelete, false) {
			return fmt.Errorf("VM disk[%d] (%q) does not match expected attachment (%q)", i, got.VirtualMachineDiskRef.Name, exp.VirtualMachineDiskRef.Name)
		}
	}
	if len(existing.Spec.StartupScripts) != len(expectedScripts) {
		return fmt.Errorf("VM has %d startup script(s), expected %d", len(existing.Spec.StartupScripts), len(expectedScripts))
	}
	for i, exp := range expectedScripts {
		got := existing.Spec.StartupScripts[i]
		if got.Name != exp.Name || got.Script != "" || got.ScriptSecretRef == nil || got.ScriptSecretRef.Name != exp.ScriptSecretRef.Name {
			return fmt.Errorf("VM startupScript[%d] does not match expected secret ref %q", i, exp.ScriptSecretRef.Name)
		}
	}
	if existing.Spec.Network == nil || len(existing.Spec.Network.Interfaces) != 1 {
		return errors.New("VM network interfaces do not match expected configuration")
	}
	iface := existing.Spec.Network.Interfaces[0]
	if iface.Network != GDCNetworkName {
		return fmt.Errorf("VM network is %q, expected %q", iface.Network, GDCNetworkName)
	}
	// Without a subnet in the class, GDC fills in its default subnet and subnet namespace, so the
	// subnet fields are only compared when the class names a subnet.
	if spec.SubnetName != "" {
		if iface.Subnet != spec.SubnetName {
			return fmt.Errorf("VM subnet is %q, expected %q", iface.Subnet, spec.SubnetName)
		}
		if iface.SubnetNamespace != "" && iface.SubnetNamespace != spec.Project {
			return fmt.Errorf("VM subnetNamespace is %q, expected %q", iface.SubnetNamespace, spec.Project)
		}
	}
	return nil
}

// verifyVMDeleteOwnership checks whether vm belongs to machine. DeleteMachine uses it before
// deleting vm, and GetMachineStatus uses it for Machines that are bound or being deleted.
//
//   - A Machine with a UID that is already bound to vm (spec.providerID == vm.Name) owns it, even
//     if vm has no ownership label (created before the label existed) or a stale one (Gardener
//     re-creates Machine objects with new UIDs when a shoot's control plane is migrated). The
//     orphan safety controller passes a Machine without UID, so this rule never applies to it.
//   - Otherwise, when both machine.UID and the ownership label of vm are present, they must match.
//   - Otherwise (an unbound Machine whose VM has no ownership label, or an orphan deletion with an
//     empty machine.UID), non-empty providerSpec.labels are required and every label must match
//     vm.Labels.
func verifyVMDeleteOwnership(machine *v1alpha1.Machine, spec *api.ProviderSpec, vm *vmv1.VirtualMachine) error {
	if machine.UID != "" && machine.Spec.ProviderID != "" && machine.Spec.ProviderID == vm.Name {
		return nil
	}
	existingUID := vm.Labels[machineUIDLabel]
	if machine.UID != "" && existingUID != "" {
		if existingUID != string(machine.UID) {
			return fmt.Errorf("ownership label %q is %q, expected %q", machineUIDLabel, existingUID, machine.UID)
		}
		return nil
	}
	if len(spec.Labels) == 0 {
		return fmt.Errorf("providerSpec.labels is empty; cannot verify ownership of VM without matching %q label", machineUIDLabel)
	}
	if !hasAllLabels(vm.Labels, spec.Labels) {
		return errors.New("VM labels do not match providerSpec.labels")
	}
	return nil
}

// hasOwnerReference reports whether obj carries an OwnerReference pointing to ownerVM.
func hasOwnerReference(obj metav1.Object, ownerVM *vmv1.VirtualMachine) bool {
	if ownerVM == nil || ownerVM.UID == "" {
		return false
	}
	for _, ref := range obj.GetOwnerReferences() {
		if ref.UID == ownerVM.UID && ref.Kind == "VirtualMachine" && ref.Name == ownerVM.Name {
			return true
		}
	}
	return false
}

// isSidecarOwned reports whether DeleteMachine may delete a name-derived sidecar object
// (boot disk or startup script Secret). A sidecar is deleted only if it carries a matching
// machineUIDLabel, or an OwnerReference pointing to a verified owned VM while its
// machineUIDLabel is absent or equal to that VM's own (possibly stale) label. Gardener
// re-creates Machine objects with new UIDs when a shoot's control plane is migrated, so a
// bound VM and its sidecars may still carry the previous Machine UID. Foreign and unowned
// sidecars are left untouched.
func isSidecarOwned(machine *v1alpha1.Machine, ownerVM *vmv1.VirtualMachine, obj metav1.Object) bool {
	sidecarUID := obj.GetLabels()[machineUIDLabel]
	if machine.UID != "" {
		if sidecarUID == string(machine.UID) {
			return true
		}
		if sidecarUID == "" {
			return hasOwnerReference(obj, ownerVM)
		}
		// The label names another Machine UID: accept the sidecar only if it was created
		// together with the verified owned VM, i.e. it carries that VM's own stale label
		// and an OwnerReference to it.
		return ownerVM != nil && sidecarUID == ownerVM.Labels[machineUIDLabel] && hasOwnerReference(obj, ownerVM)
	}
	// Orphan deletion (machine.UID == ""): require a verified ownerVM.
	if ownerVM == nil {
		return false
	}
	vmUID := ownerVM.Labels[machineUIDLabel]
	if sidecarUID != "" && vmUID != "" && sidecarUID != vmUID {
		return false
	}
	if hasOwnerReference(obj, ownerVM) {
		return true
	}
	return sidecarUID != "" && vmUID != "" && sidecarUID == vmUID
}

func deleteOptionsForObject(obj metav1.Object) []client.DeleteOption {
	uid := obj.GetUID()
	if uid == "" {
		return nil
	}
	return []client.DeleteOption{client.Preconditions{UID: &uid}}
}

// deleteOwnedSidecars checks each name-derived sidecar resource (boot disk, CA init script
// Secret, userData init script Secret) and deletes only those verified to belong to machine
// (or ownerVM when non-nil). Foreign or unowned objects are logged and left in place.
func deleteOwnedSidecars(ctx context.Context, c client.Client, machine *v1alpha1.Machine, ownerVM *vmv1.VirtualMachine, namespace string) error {
	diskName := bootDiskName(machine.Name)
	disk := &vmv1.VirtualMachineDisk{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: namespace, Name: diskName}, disk); err != nil {
		if !apierrors.IsNotFound(err) {
			return fmt.Errorf("failed to get boot disk %q in namespace %q: %w", diskName, namespace, err)
		}
	} else if isSidecarOwned(machine, ownerVM, disk) {
		if err := c.Delete(ctx, disk, deleteOptionsForObject(disk)...); client.IgnoreNotFound(err) != nil {
			return fmt.Errorf("failed to delete boot disk %q in namespace %q: %w", diskName, namespace, err)
		}
	} else {
		klog.Warningf("Skipping deletion of unowned boot disk %q in namespace %q for machine %q (leaving it in place)", diskName, namespace, machine.Name)
	}

	secretChecks := []struct {
		name string
		desc string
	}{
		{name: caInitScriptSecretName(machine.Name), desc: "cainit script"},
		{name: userDataSecretName(machine.Name), desc: "userdata script"},
	}
	for _, sc := range secretChecks {
		s := &corev1.Secret{}
		if err := c.Get(ctx, types.NamespacedName{Namespace: namespace, Name: sc.name}, s); err != nil {
			if !apierrors.IsNotFound(err) {
				return fmt.Errorf("failed to get %s %q in namespace %q: %w", sc.desc, sc.name, namespace, err)
			}
			continue
		}
		if !isSidecarOwned(machine, ownerVM, s) {
			klog.Warningf("Skipping deletion of unowned %s secret %q in namespace %q for machine %q (leaving it in place)", sc.desc, sc.name, namespace, machine.Name)
			continue
		}
		if err := c.Delete(ctx, s, deleteOptionsForObject(s)...); client.IgnoreNotFound(err) != nil {
			return fmt.Errorf("failed to delete %s %q in namespace %q: %w", sc.desc, sc.name, namespace, err)
		}
	}

	return nil
}

// createOrVerifyScriptSecret creates a startup script Secret stamped with machine ownership
// labels. On IsAlreadyExists, it fetches the existing Secret and verifies its ownership before
// reusing it. A Secret that carries this Machine's UID label but holds a different script (for
// example, because userData changed between retries) is rewritten with the expected script.
// Unlabelled or foreign Secrets are never modified.
func createOrVerifyScriptSecret(
	ctx context.Context,
	c client.Client,
	machine *v1alpha1.Machine,
	namespace, secretName string,
	expectedScript []byte,
	kindDesc string,
) (*corev1.Secret, error) {
	s := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      secretName,
			Namespace: namespace,
			Labels:    expectedSecretLabels(machine),
		},
		Data: map[string][]byte{
			"script": bytes.Clone(expectedScript),
		},
	}
	err := c.Create(ctx, s)
	if err == nil {
		return s, nil
	}
	if !apierrors.IsAlreadyExists(err) {
		return nil, fmt.Errorf("failed to create %s for %q in namespace: %q, %w", kindDesc, machine.Name, namespace, err)
	}

	var reused *corev1.Secret
	err = retry.RetryOnConflict(retry.DefaultRetry, func() error {
		existing := &corev1.Secret{}
		if getErr := c.Get(ctx, client.ObjectKey{Namespace: namespace, Name: secretName}, existing); getErr != nil {
			return fmt.Errorf("failed to get existing %s %q in namespace: %q, %w", kindDesc, secretName, namespace, getErr)
		}
		if existing.DeletionTimestamp != nil {
			return status.Error(codes.Aborted, fmt.Sprintf("existing %s %q in namespace %q is currently terminating", kindDesc, secretName, namespace))
		}
		if verifyErr := verifyScriptSecretOwner(machine, existing); verifyErr != nil {
			return status.Error(codes.AlreadyExists, fmt.Sprintf("existing %s %q in namespace %q cannot be reused: %v", kindDesc, secretName, namespace, verifyErr))
		}
		if scriptSecretMatches(existing, expectedScript) {
			reused = existing
			return nil
		}
		if machine.UID == "" {
			// Without an ownership label to rely on, only identical content may be reused.
			return status.Error(codes.AlreadyExists, fmt.Sprintf("existing %s %q in namespace %q cannot be reused: secret data does not match expected script content", kindDesc, secretName, namespace))
		}
		existing.Data = map[string][]byte{
			"script": bytes.Clone(expectedScript),
		}
		if updateErr := c.Update(ctx, existing); updateErr != nil {
			return fmt.Errorf("failed to update existing %s %q in namespace: %q, %w", kindDesc, secretName, namespace, updateErr)
		}
		reused = existing
		return nil
	})
	if err != nil {
		return nil, err
	}
	return reused, nil
}

// attachOwnerRefToScriptSecret sets the VM OwnerReference on a startup script Secret while
// verifying ownership of any existing Secret and unconditionally re-asserting ownership labels
// and expected script Data so a race-replaced payload can never survive.
func attachOwnerRefToScriptSecret(
	ctx context.Context,
	c client.Client,
	vm *vmv1.VirtualMachine,
	machine *v1alpha1.Machine,
	namespace, secretName string,
	expectedScript []byte,
) error {
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		s := &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{
				Name:      secretName,
				Namespace: namespace,
			},
		}
		_, err := controllerutil.CreateOrUpdate(ctx, c, s, func() error {
			if s.ResourceVersion != "" {
				if err := verifyCreateOwnership(machine, s.Labels); err != nil {
					return status.Error(codes.AlreadyExists, fmt.Sprintf("existing secret %q in namespace %q cannot be updated: %v", secretName, namespace, err))
				}
			}
			if machine.UID != "" {
				if s.Labels == nil {
					s.Labels = make(map[string]string)
				}
				s.Labels[machineUIDLabel] = string(machine.UID)
			}
			s.Data = map[string][]byte{
				"script": bytes.Clone(expectedScript),
			}
			return controllerutil.SetOwnerReference(vm, s, c.Scheme())
		})
		return err
	})
}

// attachOwnerRefToDisk verifies ownership and spec of an existing VirtualMachineDisk before
// attaching the VM OwnerReference.
func attachOwnerRefToDisk(
	ctx context.Context,
	c client.Client,
	vm *vmv1.VirtualMachine,
	machine *v1alpha1.Machine,
	namespace, diskName string,
	diskSpec *api.Disk,
	expectedSize resource.Quantity,
) error {
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		vmd := &vmv1.VirtualMachineDisk{}
		if err := c.Get(ctx, client.ObjectKey{Namespace: namespace, Name: diskName}, vmd); err != nil {
			return err
		}
		if err := verifyDisk(machine, vmd, diskSpec, expectedSize); err != nil {
			return status.Error(codes.AlreadyExists, fmt.Sprintf("existing VirtualMachineDisk %q in namespace %q cannot be updated: %v", diskName, namespace, err))
		}
		before := vmd.DeepCopy()
		if err := controllerutil.SetOwnerReference(vm, vmd, c.Scheme()); err != nil {
			return err
		}
		if equality.Semantic.DeepEqual(before.OwnerReferences, vmd.OwnerReferences) {
			return nil
		}
		return c.Update(ctx, vmd)
	})
}

// checkVMErrorState translates terminal VirtualMachine error states into MCM status errors.
func checkVMErrorState(vm *vmv1.VirtualMachine) error {
	if vm.Status.State == vmv1.VirtualMachineStateUnschedulable {
		return status.Error(codes.ResourceExhausted, fmt.Sprintf("VM %s could not be scheduled because of resource limitations: %s - %s", vm.Name, vm.Status.Reason, vm.Status.Message))
	}
	switch vm.Status.State {
	case vmv1.VirtualMachineStateErrorConfiguration,
		vmv1.VirtualMachineStateDiskError,
		vmv1.VirtualMachineStateCrashLoopBackoff:
		if strings.Contains(vm.Status.Message, "pending IP from Subnet") {
			return nil
		}
		return status.Error(codes.Internal, fmt.Sprintf("VM %s is in error state %q: %s - %s", vm.Name, vm.Status.State, vm.Status.Reason, vm.Status.Message))
	}
	return nil
}
