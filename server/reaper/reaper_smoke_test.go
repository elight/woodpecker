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

package reaper

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"go.woodpecker-ci.org/woodpecker/v3/server/model"
	"go.woodpecker-ci.org/woodpecker/v3/server/queue"
	mocksched "go.woodpecker-ci.org/woodpecker/v3/server/scheduler/mocks"
	mocksstore "go.woodpecker-ci.org/woodpecker/v3/server/store/mocks"
	"go.woodpecker-ci.org/woodpecker/v3/server/store/types"
)

// TestSweepOnceReapsDeadAgentGhostOnly is the implementation PR's smoke test
// proving the sweep reaps a workflow whose agent row is gone while leaving a
// live-agent workflow and an in-queue workflow alone, and that it finalizes
// with the exact reaper message and identity. The stacked tests PR carries the
// full regression matrix.
func TestSweepOnceReapsDeadAgentGhostOnly(t *testing.T) {
	_store := mocksstore.NewMockStore(t)
	_scheduler := mocksched.NewMockScheduler(t)
	now := time.Unix(100000, 0)

	ghost := &model.Workflow{ID: 100, PipelineID: 7, State: model.StatusRunning, Started: now.Unix() - 600, AgentID: 50}
	live := &model.Workflow{ID: 200, PipelineID: 8, State: model.StatusRunning, Started: now.Unix() - 600, AgentID: 51}
	queuedGhost := &model.Workflow{ID: 300, PipelineID: 9, State: model.StatusRunning, Started: now.Unix() - 600, AgentID: 52}

	_store.On("WorkflowListByStates", []model.StatusValue{model.StatusRunning}).
		Return([]*model.Workflow{ghost, live, queuedGhost}, nil).Once()
	_store.On("TaskList").Return([]*model.Task{}, nil).Once()
	// Ghost: agent row gone. Live: fresh heartbeat. queuedGhost: agent gone but
	// the task is still in the in-memory queue, so it is not reapable.
	_store.On("AgentFind", int64(50)).Return(nil, types.ErrRecordNotExist)
	_store.On("AgentFind", int64(51)).Return(&model.Agent{ID: 51, LastContact: now.Unix()}, nil)
	_store.On("AgentFind", int64(52)).Return(nil, types.ErrRecordNotExist)
	_store.On("ReaperFinalizeWorkflow", int64(100),
		"reaper: agent lost (agent id 50, agent row gone)", now.Unix(), "system:reaper").
		Return(true, nil).Once()
	_store.On("GetPipeline", int64(7)).Return(&model.Pipeline{ID: 7, RepoID: 3, Number: 42}, nil).Once()

	// First Info: top-of-sweep snapshot holds only the queued ghost.
	// Second Info: write-time re-check for wf 100 — queue stays clear.
	_scheduler.On("Info", mock.Anything).
		Return(queue.InfoT{Running: []*model.Task{{ID: "300"}}}).Once()
	_scheduler.On("Info", mock.Anything).Return(queue.InfoT{}).Once()

	r := New(_store, _scheduler, DefaultConfig())
	r.now = func() time.Time { return now }

	reaped, err := r.SweepOnce(context.Background())
	require.NoError(t, err)
	assert.Equal(t, 1, reaped)
}

// TestSweepOnceWriteTimeGateBlocksLateArrival proves C6: a workflow that is
// absent from the queue at the top of the sweep but present at write time must
// never be finalized — the finalize method must not even be called.
func TestSweepOnceWriteTimeGateBlocksLateArrival(t *testing.T) {
	_store := mocksstore.NewMockStore(t)
	_scheduler := mocksched.NewMockScheduler(t)
	now := time.Unix(100000, 0)

	wf := &model.Workflow{ID: 101, PipelineID: 11, State: model.StatusRunning, Started: now.Unix() - 600, AgentID: 60}

	_store.On("WorkflowListByStates", []model.StatusValue{model.StatusRunning}).
		Return([]*model.Workflow{wf}, nil).Once()
	_store.On("TaskList").Return([]*model.Task{}, nil).Once()
	_store.On("AgentFind", int64(60)).Return(nil, types.ErrRecordNotExist)

	_scheduler.On("Info", mock.Anything).Return(queue.InfoT{}).Once()
	_scheduler.On("Info", mock.Anything).
		Return(queue.InfoT{Running: []*model.Task{{ID: "101"}}}).Once()

	r := New(_store, _scheduler, DefaultConfig())
	r.now = func() time.Time { return now }

	reaped, err := r.SweepOnce(context.Background())
	require.NoError(t, err)
	assert.Equal(t, 0, reaped)
	_store.AssertNotCalled(t, "ReaperFinalizeWorkflow", mock.Anything, mock.Anything, mock.Anything, mock.Anything)
}

// TestSweepOnceIdempotentAfterGuardMiss proves the (false, nil) path: when the
// store guard reports the chain was already finalized elsewhere, the sweep
// counts nothing and does not treat it as an error.
func TestSweepOnceIdempotentAfterGuardMiss(t *testing.T) {
	_store := mocksstore.NewMockStore(t)
	_scheduler := mocksched.NewMockScheduler(t)
	now := time.Unix(100000, 0)

	wf := &model.Workflow{ID: 102, PipelineID: 12, State: model.StatusRunning, Started: now.Unix() - 600, AgentID: 0}

	_store.On("WorkflowListByStates", []model.StatusValue{model.StatusRunning}).
		Return([]*model.Workflow{wf}, nil).Once()
	_store.On("TaskList").Return([]*model.Task{}, nil).Once()
	// agent id unset is reapable per C3; the store then says the guard missed.
	_store.On("ReaperFinalizeWorkflow", int64(102),
		"reaper: agent lost (no agent assigned)", now.Unix(), "system:reaper").
		Return(false, nil).Once()
	_scheduler.On("Info", mock.Anything).Return(queue.InfoT{})

	r := New(_store, _scheduler, DefaultConfig())
	r.now = func() time.Time { return now }

	reaped, err := r.SweepOnce(context.Background())
	require.NoError(t, err)
	assert.Equal(t, 0, reaped)
}

// TestSweepOnceReapsStartedZeroGhost pins the C2 decision from review
// t_c33beeec: C2 is purely "now - started > grace", so a workflow that never
// recorded a start time (started==0) reads as the epoch, clears any grace,
// and is reapable once C3-C6 hold.
func TestSweepOnceReapsStartedZeroGhost(t *testing.T) {
	_store := mocksstore.NewMockStore(t)
	_scheduler := mocksched.NewMockScheduler(t)
	now := time.Unix(100000, 0)

	epochGhost := &model.Workflow{ID: 103, PipelineID: 13, State: model.StatusRunning, Started: 0, AgentID: 70}

	_store.On("WorkflowListByStates", []model.StatusValue{model.StatusRunning}).
		Return([]*model.Workflow{epochGhost}, nil).Once()
	_store.On("TaskList").Return([]*model.Task{}, nil).Once()
	_store.On("AgentFind", int64(70)).Return(nil, types.ErrRecordNotExist)
	_store.On("ReaperFinalizeWorkflow", int64(103),
		"reaper: agent lost (agent id 70, agent row gone)", now.Unix(), "system:reaper").
		Return(true, nil).Once()
	_store.On("GetPipeline", int64(13)).Return(&model.Pipeline{ID: 13, RepoID: 3, Number: 43}, nil).Once()

	_scheduler.On("Info", mock.Anything).Return(queue.InfoT{})

	r := New(_store, _scheduler, DefaultConfig())
	r.now = func() time.Time { return now }

	reaped, err := r.SweepOnce(context.Background())
	require.NoError(t, err)
	assert.Equal(t, 1, reaped)
}
