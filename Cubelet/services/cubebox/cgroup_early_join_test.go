// Copyright (c) 2024 Tencent Inc.
// SPDX-License-Identifier: Apache-2.0
//

package cubebox

import (
	"context"
	"testing"

	"github.com/opencontainers/runtime-spec/specs-go"
	"github.com/tencentcloud/CubeSandbox/Cubelet/pkg/constants"
	cubeboxstore "github.com/tencentcloud/CubeSandbox/Cubelet/pkg/store/cubebox"
	"github.com/tencentcloud/CubeSandbox/Cubelet/plugins/cube/internals/cgroup"
	"github.com/tencentcloud/CubeSandbox/Cubelet/plugins/workflow"
	"github.com/tencentcloud/CubeSandbox/pkgs/proto/services/cubebox/v1"
)

func TestSandboxCgroupPathAnnotationFor(t *testing.T) {
	cgInfo := &cgroup.Info{
		CgroupID:  "/cube_sandbox_v2/sandbox/numa0/5",
		UsePoolV2: true,
	}
	anno := sandboxCgroupPathAnnotationFor(cgInfo, true)
	if anno == nil || anno[constants.AnnotationsCgroupPath] != cgInfo.CgroupID {
		t.Fatalf("expected cgroup path annotation %q, got %#v", cgInfo.CgroupID, anno)
	}
	if got := sandboxCgroupPathAnnotationFor(cgInfo, false); got != nil {
		t.Fatalf("expected no annotation when early join is not needed, got %#v", got)
	}
	if got := sandboxCgroupPathAnnotationFor(nil, true); got != nil {
		t.Fatalf("expected no annotation for nil CgroupInfo, got %#v", got)
	}
}

func TestSandboxCgroupPathAnnotationWithoutCgroupInfo(t *testing.T) {
	if got := sandboxCgroupPathAnnotation(context.Background(), &workflow.CreateContext{}); got != nil {
		t.Fatalf("expected no annotation without CgroupInfo, got %#v", got)
	}
}

func TestSandboxCgroupPathAnnotationRequiresPoolV2(t *testing.T) {
	cgInfo := &cgroup.Info{CgroupID: "/cube_sandbox/sandbox/7"}
	if got := sandboxCgroupPathAnnotationFor(cgInfo, true); got != nil {
		t.Fatalf("expected no annotation for the legacy pool, got %#v", got)
	}
}

func TestHostCgroupHasEffectiveCpusetRejectsEmptyPath(t *testing.T) {
	if !hostCgroupHasEffectiveCpuset("") {
		t.Fatal("empty cgroup path must keep the conservative early-join behavior")
	}
}

func TestHostCgroupHasEffectiveCpusetForMissingPath(t *testing.T) {
	if hostCgroupHasEffectiveCpuset("/zz-cube-no-such-cgroup") {
		t.Fatal("a missing cgroup path must not claim an effective cpuset")
	}
}

func TestContainerAnnotationsReserveHostCgroupPath(t *testing.T) {
	req := &cubebox.ContainerConfig{Annotations: map[string]string{
		constants.AnnotationsCgroupPath: "/cube_sandbox_v2/sandbox/numa0/5",
		"custom":                        "value",
	}}
	spec := &specs.Spec{}
	ctx := context.Background()
	opt := genContainerAnnotationReq(ctx, req, &cubeboxstore.Container{IsPod: true})
	if err := opt(ctx, nil, nil, spec); err != nil {
		t.Fatal(err)
	}
	if _, ok := spec.Annotations[constants.AnnotationsCgroupPath]; ok || spec.Annotations["custom"] != "value" {
		t.Fatalf("unexpected pod annotations: %v", spec.Annotations)
	}
}
