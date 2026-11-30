// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
package main

import (
	"bytes"
	"context"
	"fmt"
	"testing"
	"time"

	machinev1alpha1 "github.com/gardener/machine-controller-manager/pkg/apis/machine/v1alpha1"
	vmv1 "github.com/googlecloudplatform/google-distributed-cloud-apis/pkg/apis/public/virtualmachine/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// machineUIDLabel must match the ownership label key used by the provider (pkg/provider).
const machineUIDLabel = "mcm.gdc.gardener.cloud/machine-uid"

// verifyOwnershipLabels checks that the created VirtualMachine, boot disk, init-script Secret,
// and (when configured) CA init-script Secret all carry the machine UID ownership label matching
// the backing Machine CR's UID.
func verifyOwnershipLabels(ctx context.Context, t *testing.T, env *TestEnv) error {
	t.Helper()
	t.Logf("Verifying %s ownership labels on VM, boot disk, and startup script secrets...", machineUIDLabel)

	machineList := &machinev1alpha1.MachineList{}
	if err := env.VucClient.List(ctx, machineList,
		client.InNamespace(env.Namespace),
		client.MatchingLabels{"test-run-id": cfg.CommitHash},
	); err != nil {
		return fmt.Errorf("failed to list Machines: %w", err)
	}
	if len(machineList.Items) == 0 {
		return fmt.Errorf("no Machines found in namespace %q with label test-run-id=%s", env.Namespace, cfg.CommitHash)
	}

	machine := &machineList.Items[0]
	wantUID := string(machine.UID)
	if wantUID == "" {
		return fmt.Errorf("machine %q has empty UID", machine.Name)
	}

	vm := &vmv1.VirtualMachine{}
	if err := env.MgmtClient.Get(ctx, types.NamespacedName{Name: machine.Name, Namespace: env.Project}, vm); err != nil {
		return fmt.Errorf("failed to get VirtualMachine %q: %w", machine.Name, err)
	}
	if got := vm.Labels[machineUIDLabel]; got != wantUID {
		return fmt.Errorf("virtualMachine %q label %q = %q, want %q", vm.Name, machineUIDLabel, got, wantUID)
	}

	bootDiskName := machine.Name + "-boot-disk"
	disk := &vmv1.VirtualMachineDisk{}
	if err := env.MgmtClient.Get(ctx, types.NamespacedName{Name: bootDiskName, Namespace: env.Project}, disk); err != nil {
		return fmt.Errorf("failed to get boot disk %q: %w", bootDiskName, err)
	}
	if got := disk.Labels[machineUIDLabel]; got != wantUID {
		return fmt.Errorf("virtualMachineDisk %q label %q = %q, want %q", disk.Name, machineUIDLabel, got, wantUID)
	}

	initSecretName := machine.Name + "-init-script"
	initSecret := &corev1.Secret{}
	if err := env.MgmtClient.Get(ctx, types.NamespacedName{Name: initSecretName, Namespace: env.Project}, initSecret); err != nil {
		return fmt.Errorf("failed to get init-script Secret %q: %w", initSecretName, err)
	}
	if got := initSecret.Labels[machineUIDLabel]; got != wantUID {
		return fmt.Errorf("secret %q label %q = %q, want %q", initSecret.Name, machineUIDLabel, got, wantUID)
	}

	if cfg.RegistryURL != "" {
		caSecretName := machine.Name + "-cainit-script"
		caSecret := &corev1.Secret{}
		if err := env.MgmtClient.Get(ctx, types.NamespacedName{Name: caSecretName, Namespace: env.Project}, caSecret); err != nil {
			return fmt.Errorf("failed to get cainit-script Secret %q: %w", caSecretName, err)
		}
		if got := caSecret.Labels[machineUIDLabel]; got != wantUID {
			return fmt.Errorf("secret %q label %q = %q, want %q", caSecret.Name, machineUIDLabel, got, wantUID)
		}
	}

	t.Logf("Verified %s=%s on VM %q and its boot disk and startup script secrets.", machineUIDLabel, wantUID, machine.Name)
	return nil
}

// verifyCollisionFailsClosed pre-creates an unowned init-script Secret in the GDC project and
// creates a colliding Machine CR. It verifies that MCM fails closed with AlreadyExists without
// modifying the pre-existing Secret or creating a VM, and that deleting the colliding Machine
// completes cleanly without deleting the pre-existing Secret.
func verifyCollisionFailsClosed(ctx context.Context, t *testing.T, env *TestEnv, mc *machinev1alpha1.MachineClass) error {
	t.Helper()
	t.Log("Verifying Machine creation fails closed against a pre-existing unowned init-script Secret...")

	collidingMachineName := fmt.Sprintf("mcm-collision-%s", cfg.CommitHash)
	squatSecretName := collidingMachineName + "-init-script"
	caSecretName := collidingMachineName + "-cainit-script"
	sentinelPayload := []byte("#!/bin/bash\necho sentinel-unowned-secret\n")

	squatSecret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      squatSecretName,
			Namespace: env.Project,
		},
		Data: map[string][]byte{
			"script": sentinelPayload,
		},
	}

	collidingMachine := &machinev1alpha1.Machine{
		ObjectMeta: metav1.ObjectMeta{
			Name:      collidingMachineName,
			Namespace: env.Namespace,
			Labels: map[string]string{
				"test-case": "ownership-collision",
			},
		},
		Spec: machinev1alpha1.MachineSpec{
			Class: machinev1alpha1.ClassSpec{
				Kind: "MachineClass",
				Name: mc.Name,
			},
		},
	}

	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		_ = env.VucClient.Delete(cleanupCtx, collidingMachine)
		_ = env.MgmtClient.Delete(cleanupCtx, squatSecret)
		_ = env.MgmtClient.Delete(cleanupCtx, &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{
				Name:      caSecretName,
				Namespace: env.Project,
			},
		})
	})

	if err := env.MgmtClient.Create(ctx, squatSecret); err != nil {
		return fmt.Errorf("failed to pre-create unowned Secret %q: %w", squatSecretName, err)
	}
	if err := env.VucClient.Create(ctx, collidingMachine); err != nil {
		return fmt.Errorf("failed to create colliding Machine %q: %w", collidingMachineName, err)
	}

	var lastOp machinev1alpha1.LastOperation
	if err := wait.PollUntilContextTimeout(ctx, 3*time.Second, 3*time.Minute, true, func(ctx context.Context) (bool, error) {
		current := &machinev1alpha1.Machine{}
		if err := env.VucClient.Get(ctx, types.NamespacedName{Name: collidingMachineName, Namespace: env.Namespace}, current); err != nil {
			t.Logf("Transient error getting colliding Machine %q: %v", collidingMachineName, err)
			return false, nil
		}
		lastOp = current.Status.LastOperation
		if lastOp.State == machinev1alpha1.MachineStateFailed && lastOp.ErrorCode == "AlreadyExists" {
			return true, nil
		}
		t.Logf("Waiting for colliding Machine %q to fail with AlreadyExists (current: state=%q code=%q desc=%q)",
			collidingMachineName, lastOp.State, lastOp.ErrorCode, lastOp.Description)
		return false, nil
	}); err != nil {
		return fmt.Errorf("colliding Machine %q did not fail closed with AlreadyExists (lastOp=%+v): %w", collidingMachineName, lastOp, err)
	}

	// Verify the pre-existing Secret is unmodified and unowned, and no VM was created.
	gotSecret := &corev1.Secret{}
	if err := env.MgmtClient.Get(ctx, types.NamespacedName{Name: squatSecretName, Namespace: env.Project}, gotSecret); err != nil {
		return fmt.Errorf("pre-existing Secret %q missing after collision: %w", squatSecretName, err)
	}
	if !bytes.Equal(gotSecret.Data["script"], sentinelPayload) {
		return fmt.Errorf("pre-existing Secret %q data was modified: got %q, want %q", squatSecretName, gotSecret.Data["script"], sentinelPayload)
	}
	if len(gotSecret.OwnerReferences) != 0 {
		return fmt.Errorf("pre-existing Secret %q gained unexpected OwnerReferences: %+v", squatSecretName, gotSecret.OwnerReferences)
	}
	if got := gotSecret.Labels[machineUIDLabel]; got != "" {
		return fmt.Errorf("pre-existing Secret %q gained unexpected %q label: %q", squatSecretName, machineUIDLabel, got)
	}

	vm := &vmv1.VirtualMachine{}
	if err := env.MgmtClient.Get(ctx, types.NamespacedName{Name: collidingMachineName, Namespace: env.Project}, vm); !apierrors.IsNotFound(err) {
		return fmt.Errorf("expected no VirtualMachine %q after collision, got err=%v", collidingMachineName, err)
	}

	// Delete the colliding Machine and verify it terminates cleanly without deleting the unowned Secret.
	if err := env.VucClient.Delete(ctx, collidingMachine); err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("failed to delete colliding Machine %q: %w", collidingMachineName, err)
	}
	if err := wait.PollUntilContextTimeout(ctx, 3*time.Second, 2*time.Minute, true, func(ctx context.Context) (bool, error) {
		current := &machinev1alpha1.Machine{}
		err := env.VucClient.Get(ctx, types.NamespacedName{Name: collidingMachineName, Namespace: env.Namespace}, current)
		if apierrors.IsNotFound(err) {
			return true, nil
		}
		if err != nil {
			t.Logf("Transient error polling colliding Machine deletion: %v", err)
		}
		return false, nil
	}); err != nil {
		return fmt.Errorf("colliding Machine %q failed to terminate cleanly: %w", collidingMachineName, err)
	}

	// Confirm the pre-existing unowned Secret survived Machine deletion untouched.
	afterDeleteSecret := &corev1.Secret{}
	if err := env.MgmtClient.Get(ctx, types.NamespacedName{Name: squatSecretName, Namespace: env.Project}, afterDeleteSecret); err != nil {
		return fmt.Errorf("pre-existing Secret %q was deleted or unreadable after colliding Machine deletion: %w", squatSecretName, err)
	}
	if !bytes.Equal(afterDeleteSecret.Data["script"], sentinelPayload) {
		return fmt.Errorf("pre-existing Secret %q data changed after colliding Machine deletion", squatSecretName)
	}

	if cfg.RegistryURL != "" {
		caSecret := &corev1.Secret{}
		if err := env.MgmtClient.Get(ctx, types.NamespacedName{Name: caSecretName, Namespace: env.Project}, caSecret); !apierrors.IsNotFound(err) {
			return fmt.Errorf("expected owned partial CA init Secret %q to be cleaned up on Machine deletion, got err=%v", caSecretName, err)
		}
	}

	if err := env.MgmtClient.Delete(ctx, squatSecret); client.IgnoreNotFound(err) != nil {
		return fmt.Errorf("failed to clean up pre-existing Secret %q: %w", squatSecretName, err)
	}

	t.Log("Collision fail-closed and ownership-guarded deletion verification passed.")
	return nil
}
