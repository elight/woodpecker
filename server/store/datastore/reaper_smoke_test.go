// Copyright 2026 Woodpecker Authors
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

package datastore

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"go.woodpecker-ci.org/woodpecker/v3/server/model"
)

// TestReaperFinalizeWorkflowChain is the implementation PR's smoke test for
// the guarded finalize transaction. The regression suite in the stacked tests
// PR builds the full matrix on top of these primitives.
func TestReaperFinalizeWorkflowChain(t *testing.T) {
	store, closer := newTestStore(t, new(model.Repo), new(model.Pipeline), new(model.Workflow), new(model.Step))
	defer closer()

	repo := &model.Repo{UserID: 1, FullName: "elight/test", Owner: "elight", Name: "test"}
	require.NoError(t, store.CreateRepo(repo))

	const errorMessage = "reaper: agent lost (agent id 50, agent row gone)"

	// Ghost chain: pipeline running, workflow running, one step running, one pending.
	pipeline := &model.Pipeline{ID: 7, RepoID: repo.ID, Number: 42, Status: model.StatusRunning}
	require.NoError(t, store.CreatePipeline(pipeline))

	workflows := []*model.Workflow{
		{
			ID: 100, PipelineID: 7, PID: 1, Name: "stage-0",
			State: model.StatusRunning, Started: 1000, AgentID: 50,
			Children: []*model.Step{
				{ID: 1, PipelineID: 7, PPID: 1, PID: 1, Name: "clone", State: model.StatusRunning, Started: 1000},
				{ID: 2, PipelineID: 7, PPID: 1, PID: 2, Name: "test", State: model.StatusPending},
			},
		},
	}
	require.NoError(t, store.WorkflowsCreate(workflows))

	const now int64 = 5000
	finalized, err := store.ReaperFinalizeWorkflow(100, errorMessage, now, "system:reaper")
	require.NoError(t, err)
	assert.True(t, finalized, "a running chain must finalize")

	// Workflow: error + finished + reaper message.
	wf, err := store.WorkflowLoad(100)
	require.NoError(t, err)
	assert.Equal(t, model.StatusError, wf.State)
	assert.EqualValues(t, now, wf.Finished)
	assert.Equal(t, errorMessage, wf.Error)

	// Steps: running -> error with finish time, pending -> canceled with finished untouched.
	steps, err := store.StepList(7)
	require.NoError(t, err)
	require.Len(t, steps, 2)
	assert.Equal(t, model.StatusError, steps[0].State)
	assert.EqualValues(t, now, steps[0].Finished)
	assert.Equal(t, errorMessage, steps[0].Error)
	assert.Equal(t, model.StatusCanceled, steps[1].State)
	assert.EqualValues(t, 0, steps[1].Finished)

	// Pipeline: killed, reaper named in CancelInfo.
	got, err := store.GetPipeline(7)
	require.NoError(t, err)
	assert.Equal(t, model.StatusKilled, got.Status)
	assert.EqualValues(t, now, got.Finished)
	require.NotNil(t, got.CancelInfo)
	assert.Equal(t, "system:reaper", got.CancelInfo.CanceledByUser)

	// Idempotent: second call finds the workflow no longer running -> no-op.
	finalized, err = store.ReaperFinalizeWorkflow(100, errorMessage, now+1, "system:reaper")
	require.NoError(t, err)
	assert.False(t, finalized, "a finalized chain must not finalize again")
	wf, err = store.WorkflowLoad(100)
	require.NoError(t, err)
	assert.EqualValues(t, now, wf.Finished, "second call must not touch finish time")
}

// TestReaperFinalizeWorkflowTerminalPipeline covers the ops-observed case:
// the user canceled the pipeline (killed row) while the workflow row stayed
// orphaned in running. The finalize must close the workflow/steps and leave
// the pipeline's own end state untouched.
func TestReaperFinalizeWorkflowTerminalPipeline(t *testing.T) {
	store, closer := newTestStore(t, new(model.Repo), new(model.Pipeline), new(model.Workflow), new(model.Step))
	defer closer()

	repo := &model.Repo{UserID: 1, FullName: "elight/test2", Owner: "elight", Name: "test2"}
	require.NoError(t, store.CreateRepo(repo))

	pipeline := &model.Pipeline{
		ID: 8, RepoID: repo.ID, Number: 43, Status: model.StatusKilled, Finished: 2000,
		CancelInfo: &model.CancelInfo{CanceledByUser: "alice"},
	}
	require.NoError(t, store.CreatePipeline(pipeline))
	require.NoError(t, store.WorkflowsCreate([]*model.Workflow{
		{
			ID: 200, PipelineID: 8, PID: 1, Name: "stage-0",
			State: model.StatusRunning, Started: 1500, AgentID: 51,
			Children: []*model.Step{
				{ID: 3, PipelineID: 8, PPID: 1, PID: 1, Name: "clone", State: model.StatusRunning, Started: 1500},
			},
		},
	}))

	finalized, err := store.ReaperFinalizeWorkflow(200, "reaper: agent lost", 6000, "system:reaper")
	require.NoError(t, err)
	assert.True(t, finalized)

	got, err := store.GetPipeline(8)
	require.NoError(t, err)
	assert.Equal(t, model.StatusKilled, got.Status)
	assert.EqualValues(t, 2000, got.Finished, "terminal pipeline keeps its own finish time")
	require.NotNil(t, got.CancelInfo)
	assert.Equal(t, "alice", got.CancelInfo.CanceledByUser, "terminal pipeline keeps its own canceller")

	wf, err := store.WorkflowLoad(200)
	require.NoError(t, err)
	assert.Equal(t, model.StatusError, wf.State)

	steps, err := store.StepList(8)
	require.NoError(t, err)
	require.Len(t, steps, 1)
	assert.Equal(t, model.StatusError, steps[0].State)
}
