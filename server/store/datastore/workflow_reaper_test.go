// Copyright 2026 Woodpecker Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package datastore

import (
	"sort"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"go.woodpecker-ci.org/woodpecker/v3/server/model"
)

// TestWorkflowListByStates pins the store seam the heartbeat reaper sweeps
// over: it must return exactly the workflows whose state is in the requested
// set — no filtering by finished/started (those guards, C1/C2 of the audit
// spec, belong to the reaper so the write-time re-check sees fresh values).
func TestWorkflowListByStates(t *testing.T) {
	store, closer := newTestStore(t, new(model.Workflow), new(model.Pipeline), new(model.Step))
	defer closer()

	wfs := []*model.Workflow{
		{PipelineID: 1001, PID: 1, Name: "running", State: model.StatusRunning, Started: 100},
		{PipelineID: 1002, PID: 1, Name: "running-old", State: model.StatusRunning, Started: 50, Finished: 60},
		{PipelineID: 1003, PID: 1, Name: "pending", State: model.StatusPending, Started: 0},
		{PipelineID: 1004, PID: 1, Name: "success", State: model.StatusSuccess, Started: 10, Finished: 20},
		{PipelineID: 1005, PID: 1, Name: "error", State: model.StatusError, Started: 10, Finished: 20},
		{PipelineID: 1006, PID: 1, Name: "killed", State: model.StatusKilled, Started: 10, Finished: 20},
	}
	for _, wf := range wfs {
		require.NoError(t, store.WorkflowsCreate([]*model.Workflow{wf}))
	}

	got, err := store.WorkflowListByStates([]model.StatusValue{model.StatusRunning})
	require.NoError(t, err)

	ids := make([]int64, 0, len(got))
	names := map[int64]string{}
	for _, wf := range got {
		ids = append(ids, wf.ID)
		names[wf.ID] = wf.Name
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })

	want := []int64{wfs[0].ID, wfs[1].ID}
	sort.Slice(want, func(i, j int) bool { return want[i] < want[j] })
	assert.Equal(t, want, ids, "only state=running rows, including finished!=0 ones (guarding is the reaper's job)")
	assert.Equal(t, "running", names[wfs[0].ID])
	assert.Equal(t, "running-old", names[wfs[1].ID])

	// Multi-state selection must union the requested states and nothing else.
	got, err = store.WorkflowListByStates([]model.StatusValue{model.StatusPending, model.StatusError})
	require.NoError(t, err)
	names = map[int64]string{}
	for _, wf := range got {
		names[wf.ID] = wf.Name
	}
	assert.Len(t, got, 2)
	assert.Equal(t, "pending", names[wfs[2].ID])
	assert.Equal(t, "error", names[wfs[4].ID])
}
