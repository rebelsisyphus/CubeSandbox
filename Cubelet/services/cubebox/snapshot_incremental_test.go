// Copyright (c) 2026 Tencent Inc.
// SPDX-License-Identifier: Apache-2.0
//

package cubebox

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tencentcloud/CubeSandbox/Cubelet/pkg/constants"
	cubeboxstore "github.com/tencentcloud/CubeSandbox/Cubelet/pkg/store/cubebox"
	"github.com/tencentcloud/CubeSandbox/Cubelet/storage"
	"github.com/tencentcloud/CubeSandbox/Cubelet/storage/cow"
	"github.com/tencentcloud/CubeSandbox/pkgs/proto/services/cubebox/v1"
)

func TestNormalizeSnapshotTypeAcceptsKnownValues(t *testing.T) {
	cases := []struct {
		in   string
		want string
	}{
		{"", snapshotTypeFull},
		{"full", snapshotTypeFull},
		{"FULL", snapshotTypeFull},
		{" Full ", snapshotTypeFull},
		{"incremental", snapshotTypeIncremental},
		{"INCREMENTAL", snapshotTypeIncremental},
		{"soft-dirty", snapshotTypeSoftDirty},
		{"Soft-Dirty", snapshotTypeSoftDirty},
		{"SOFT-DIRTY", snapshotTypeSoftDirty},
		{" soft-dirty ", snapshotTypeSoftDirty},
		{"weird-value", snapshotTypeFull}, // unknown values must not silently break the CLI
	}
	for _, tc := range cases {
		t.Run(tc.in, func(t *testing.T) {
			assert.Equal(t, tc.want, normalizeSnapshotType(tc.in))
		})
	}
}

func TestBuildCubeRuntimeSnapshotArgsAlwaysIncludesSnapshotType(t *testing.T) {
	spec := &CubeboxSnapshotSpec{
		Resource: json.RawMessage(`{"cpu":1,"memory":1024}`),
	}

	t.Run("incremental for CommitSandbox", func(t *testing.T) {
		args := buildCubeRuntimeSnapshotArgs("sb-1", spec, "/tmp/s.tmp", "/dev/mapper/mem", snapshotTypeIncremental)
		// The flag must appear literally so cube-runtime takes the
		// pagemap_anon path; anything else would silently fall back to
		// full and produce a much larger snapshot.
		assert.Contains(t, args, "--snapshot-type")
		idx := indexOf(args, "--snapshot-type")
		require.GreaterOrEqual(t, idx, 0)
		assert.Equal(t, snapshotTypeIncremental, args[idx+1])
		assert.Contains(t, args, "--memory-vol")
	})

	t.Run("soft-dirty for CommitSandbox", func(t *testing.T) {
		args := buildCubeRuntimeSnapshotArgs("sb-1", spec, "/tmp/s.tmp", "/dev/mapper/mem", snapshotTypeSoftDirty)
		// Verbatim flag value -- the hypervisor's
		// SnapshotType::FromStr must see exactly "soft-dirty",
		// otherwise it falls back to incremental and the per-cycle
		// delta optimization is lost.
		assert.Contains(t, args, "--snapshot-type")
		idx := indexOf(args, "--snapshot-type")
		require.GreaterOrEqual(t, idx, 0)
		assert.Equal(t, snapshotTypeSoftDirty, args[idx+1])
		// memory-vol must still be present: the soft-dirty path
		// requires a destination file holding the previous cycle's
		// memory bytes (Cubelet reflink-clones it on the fast path).
		assert.Contains(t, args, "--memory-vol")
	})

	t.Run("full for AppSnapshot", func(t *testing.T) {
		args := buildCubeRuntimeSnapshotArgs("sb-1", spec, "/tmp/s.tmp", "/dev/mapper/mem", snapshotTypeFull)
		idx := indexOf(args, "--snapshot-type")
		require.GreaterOrEqual(t, idx, 0)
		assert.Equal(t, snapshotTypeFull, args[idx+1])
	})
}

func TestBuildCubeRuntimeSnapshotArgsOmitsMemoryVolWhenEmpty(t *testing.T) {
	args := buildCubeRuntimeSnapshotArgs("sb-1", nil, "/tmp/s.tmp", "", snapshotTypeFull)
	assert.NotContains(t, args, "--memory-vol")
}

func TestDetachedSnapshotWorkContextPreservesDeadlineAndIgnoresCancellation(t *testing.T) {
	parent, cancelParent := context.WithTimeout(context.Background(), 2*time.Minute)
	parentDeadline, ok := parent.Deadline()
	require.True(t, ok)

	workCtx, cancelWork := detachedSnapshotWorkContext(parent)
	defer cancelWork()
	workDeadline, ok := workCtx.Deadline()
	require.True(t, ok)
	assert.WithinDuration(t, parentDeadline, workDeadline, time.Millisecond)

	cancelParent()
	assert.NoError(t, workCtx.Err(), "client cancellation must not interrupt a frozen snapshot")
}

func TestDetachedSnapshotWorkContextUsesDefaultWithoutDeadline(t *testing.T) {
	startedAt := time.Now()
	workCtx, cancelWork := detachedSnapshotWorkContext(context.Background())
	defer cancelWork()
	deadline, ok := workCtx.Deadline()
	require.True(t, ok)
	remaining := deadline.Sub(startedAt)
	assert.Greater(t, remaining, snapshotDefaultWorkTimeout-time.Second)
	assert.LessOrEqual(t, remaining, snapshotDefaultWorkTimeout+time.Second)
}

func TestDetachedSnapshotWorkContextPreservesLongDeadline(t *testing.T) {
	parent, cancelParent := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancelParent()
	workCtx, cancelWork := detachedSnapshotWorkContext(parent)
	defer cancelWork()
	parentDeadline, _ := parent.Deadline()
	workDeadline, ok := workCtx.Deadline()
	require.True(t, ok)
	assert.Equal(t, parentDeadline, workDeadline)
	cancelParent()
	assert.NoError(t, workCtx.Err())
}

func TestResolveBaseSnapshotIDPriority(t *testing.T) {
	// Metadata (labels and create-request annotations) is never a memory
	// base; only the lineage is.
	t.Run("metadata alone yields no base", func(t *testing.T) {
		cb := &cubeboxstore.CubeBox{
			Metadata: cubeboxstore.Metadata{
				Labels: map[string]string{
					constants.MasterAnnotationRuntimeSnapshotID: "rollback-snap",
				},
				Annotations: map[string]string{
					constants.MasterAnnotationRuntimeSnapshotID:     "create-time-snap",
					constants.MasterAnnotationAppSnapshotTemplateID: "tpl-original",
				},
			},
		}
		assert.Empty(t, resolveBaseSnapshotID(cb))
	})

	t.Run("bound runtime base wins", func(t *testing.T) {
		cb := &cubeboxstore.CubeBox{
			Metadata: cubeboxstore.Metadata{
				Annotations: map[string]string{
					constants.MasterAnnotationRuntimeSnapshotID:     "create-time-snap",
					constants.MasterAnnotationAppSnapshotTemplateID: "tpl-original",
				},
			},
		}
		setRuntimeSnapshotBinding(cb, "rollback-snap")
		assert.Equal(t, "rollback-snap", resolveBaseSnapshotID(cb))
	})

	t.Run("returns empty when no binding", func(t *testing.T) {
		cb := &cubeboxstore.CubeBox{Metadata: cubeboxstore.Metadata{}}
		assert.Empty(t, resolveBaseSnapshotID(cb))
	})

	t.Run("nil cubebox is empty", func(t *testing.T) {
		assert.Empty(t, resolveBaseSnapshotID(nil))
	})
}

func TestResolveRollbackTargetsReturnsCatalogMemoryKind(t *testing.T) {
	// All-set request inputs win and the legacy contract (kind defaulted by
	// the storage layer) is preserved by returning an empty kind here.
	t.Run("all-set request returns empty kind for storage default", func(t *testing.T) {
		req := &cubebox.RollbackSandboxRequest{
			RootfsVol: "rfs",
			MemoryVol: "mem",
			MetaDir:   "/tmp/meta",
		}
		targets, err := resolveRollbackTargets(nil, cow.BackendXFS, req, -1, nil)
		require.NoError(t, err)
		assert.Equal(t, "rfs", targets.rootfsVol)
		assert.Equal(t, "mem", targets.restoreMemoryVol)
		assert.Equal(t, "mem", targets.canonicalMemoryVol)
		assert.Empty(t, targets.restoreMemoryKind)
		assert.Equal(t, "/tmp/meta", targets.metaDir)
	})

	// Partial input is rejected: it almost always indicates a master-side
	// bug, and silently filling in defaults would mask it.
	t.Run("partial request is rejected", func(t *testing.T) {
		req := &cubebox.RollbackSandboxRequest{RootfsVol: "rfs"}
		_, err := resolveRollbackTargets(nil, cow.BackendXFS, req, -1, nil)
		require.Error(t, err)
	})
}

func TestResolveRollbackTargetsAfterReplicaLookup(t *testing.T) {
	const snapshotID = "snap-rollback-waiter"
	entry := &storage.SnapshotCatalogEntry{
		SnapshotID: snapshotID, RootfsVol: "rootfs", MemoryVol: "canonical",
		Kind: storage.CatalogKindRuntimeSnapshot, MemoryKind: storage.CowKindVolume,
		MemorySnapshotType: storage.MemorySnapshotTypeFull,
	}
	seedCatalogForTest(t, entry)
	updated := *entry
	updated.NumaMemoryReplicas = map[string]storage.SnapshotMemoryReplica{
		"2": {Volume: "replica", Kind: storage.CowKindSnapshot},
	}
	for _, tc := range []struct {
		name     string
		err      error
		wantVol  string
		wantKind string
	}{
		{"another request registered it", nil, "replica", storage.CowKindSnapshot},
		{"catalog write failed", errors.New("catalog write failed"), "canonical", storage.CowKindVolume},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := &cubebox.RollbackSandboxRequest{SnapshotID: snapshotID}
			calls := 0
			targets, err := resolveRollbackTargets(context.Background(), cow.BackendXFS, req, 2, func(_ context.Context, id string, node int32) (*storage.SnapshotCatalogEntry, bool, error) {
				calls++
				require.Equal(t, snapshotID, id)
				require.Equal(t, int32(2), node)
				return &updated, false, tc.err
			})
			require.NoError(t, err)
			require.Equal(t, 1, calls)
			require.Equal(t, "canonical", targets.canonicalMemoryVol)
			require.Equal(t, tc.wantVol, targets.restoreMemoryVol)
			require.Equal(t, tc.wantKind, targets.restoreMemoryKind)
		})
	}
}

func indexOf(s []string, target string) int {
	for i, v := range s {
		if v == target {
			return i
		}
	}
	return -1
}
