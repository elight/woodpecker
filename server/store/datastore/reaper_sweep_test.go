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

// Regression tests for the heartbeat-timeout dead-agent slot reaper
// (audit spec t_b9f5eb1d, reap conditions C1–C6). They live in this package
// because the sweep needs the real store (guarded UPDATEs, one transaction
// per workflow, cancel_info JSON) and this package owns the sqlite test
// harness; the queue side is the real in-memory fifo behind a scripted
// scheduler so the tests can place or hide a workflow's task at will.
//
// Card t_e74a8557. These tests MUST fail on v3.20.1 as-is (no reaper
// package, no WorkflowListByStates) and pass once t_76eee0a0 lands.

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"go.woodpecker-ci.org/woodpecker/v3/rpc"
	"go.woodpecker-ci.org/woodpecker/v3/server/model"
	"go.woodpecker-ci.org/woodpecker/v3/server/pubsub"
	"go.woodpecker-ci.org/woodpecker/v3/server/queue"
	"go.woodpecker-ci.org/woodpecker/v3/server/reaper"
	"go.woodpecker-ci.org/woodpecker/v3/server/scheduler"
)

// scriptScheduler is a scheduler.Scheduler whose ONLY live method is Info(),
// driven by a test-supplied hook (keyed on call count). Every other method is
// recorded and refused: the reaper must finalize ghosts with guarded DB writes
// and must never mutate queue state (no Done/CancelWorkflows on ghosts —
// that is the "state outlives its owner" failure mode this whole card
// exists to kill).
type scriptScheduler struct {
	mu      sync.Mutex
	calls   int
	hook    func(call int) queue.InfoT
	touched []string // names of non-Info methods the reaper called (must stay empty)
}

var _ scheduler.Scheduler = (*scriptScheduler)(nil)

func (s *scriptScheduler) Info(_ context.Context) queue.InfoT {
	s.mu.Lock()
	s.calls++
	call := s.calls
	s.mu.Unlock()
	if s.hook == nil {
		return queue.InfoT{}
	}
	return s.hook(call)
}

func (s *scriptScheduler) mark(name string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.touched = append(s.touched, name)
}

var errScriptSchedulerNoQueueOps = errors.New("scriptScheduler: reaper must not touch queue state")

func (s *scriptScheduler) Poll(_ context.Context, _ int64, _ rpc.Filter, _ func(taskID string) error) (*rpc.Workflow, error) {
	s.mark("Poll")
	return nil, errScriptSchedulerNoQueueOps
}

func (s *scriptScheduler) Extend(_ context.Context, _ int64, _ string) error {
	s.mark("Extend")
	return errScriptSchedulerNoQueueOps
}

func (s *scriptScheduler) Done(_ context.Context, _ string, _ model.StatusValue) error {
	s.mark("Done")
	return errScriptSchedulerNoQueueOps
}

func (s *scriptScheduler) Error(_ context.Context, _ string, _ error) error {
	s.mark("Error")
	return errScriptSchedulerNoQueueOps
}

func (s *scriptScheduler) Wait(_ context.Context, _ string) error {
	s.mark("Wait")
	return errScriptSchedulerNoQueueOps
}

func (s *scriptScheduler) Pause() { s.mark("Pause") }

func (s *scriptScheduler) Resume() { s.mark("Resume") }

func (s *scriptScheduler) KickAgentWorkers(_ int64) { s.mark("KickAgentWorkers") }

func (s *scriptScheduler) Subscribe(_ context.Context, _ pubsub.Topics, _ pubsub.Receiver) error {
	s.mark("Subscribe")
	return errScriptSchedulerNoQueueOps
}

func (s *scriptScheduler) PublishPipelineEvent(_ context.Context, _ *model.Repo, _ *model.Pipeline) error {
	s.mark("PublishPipelineEvent")
	return errScriptSchedulerNoQueueOps
}

func (s *scriptScheduler) StartPipeline(_ context.Context, _ *model.Repo, _ *model.Pipeline, _ []*model.Task) error {
	s.mark("StartPipeline")
	return errScriptSchedulerNoQueueOps
}

func (s *scriptScheduler) CancelWorkflows(_ context.Context, _ []string) error {
	s.mark("CancelWorkflows")
	return errScriptSchedulerNoQueueOps
}

func (s *scriptScheduler) assertQueueUntouched(t *testing.T) {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	assert.Empty(t, s.touched, "reaper must finalize ghosts via guarded DB writes only, never by touching queue state")
}

// runningInfo builds an InfoT with the given workflow ids as running tasks.
func runningInfo(workflowIDs ...int64) queue.InfoT {
	var info queue.InfoT
	for _, id := range workflowIDs {
		info.Running = append(info.Running, &model.Task{ID: strconv.FormatInt(id, 10)})
	}
	info.Stats.Running = len(info.Running)
	return info
}

func reaperTestConfig() reaper.Config {
	return reaper.Config{
		Interval:  time.Hour, // SweepOnce-driven tests never rely on the loop
		DeadAfter: 60 * time.Second,
		Grace:     120 * time.Second,
	}
}

// ghostFixture is one dead-agent build: pipeline row + running workflow + a
// running step + a pending step, i.e. the exact mid-flight shape the ops
// ghosts had (t_8ccb4314).
type ghostFixture struct {
	pipeline *model.Pipeline
	workflow *model.Workflow
	agentID  int64
	stepRun  *model.Step
	stepPend *model.Step
}

type ghostOpts struct {
	repoID     int64
	pipeNumber int64
	agentID    int64             // 0 = workflow has no agent pinned (C3 first arm)
	agentRow   *model.Agent      // nil = agents row absent (C3 second arm)
	started    int64             // workflow/pipeline started epoch seconds
	wfState    model.StatusValue // default running
	pipeStatus model.StatusValue // default running
	pipeCancel *model.CancelInfo // optional pre-existing cancel_info
}

func seedGhost(t *testing.T, store *storage, o ghostOpts) *ghostFixture {
	t.Helper()

	if o.repoID == 0 {
		o.repoID = 4
	}
	if o.pipeNumber == 0 {
		o.pipeNumber = 101
	}
	if o.wfState == "" {
		o.wfState = model.StatusRunning
	}
	if o.pipeStatus == "" {
		o.pipeStatus = model.StatusRunning
	}

	if o.agentRow != nil {
		_, err := store.engine.Insert(o.agentRow)
		require.NoError(t, err)
	}

	// CreatePipeline refuses to insert without an existing repo row.
	repoExists, err := store.engine.Where("id = ?", o.repoID).Exist(new(model.Repo))
	require.NoError(t, err)
	if !repoExists {
		_, err := store.engine.Insert(&model.Repo{ID: o.repoID, UserID: 1, FullName: fmt.Sprintf("ghost/repo-%d", o.repoID)})
		require.NoError(t, err)
	}

	pipe := &model.Pipeline{
		RepoID:     o.repoID,
		Number:     o.pipeNumber,
		Status:     o.pipeStatus,
		Started:    o.started,
		CancelInfo: o.pipeCancel,
		Event:      model.EventPush,
	}
	require.NoError(t, store.CreatePipeline(pipe))

	stepRun := &model.Step{
		UUID:       fmt.Sprintf("run-%d", pipe.ID),
		PipelineID: pipe.ID,
		PID:        2,
		PPID:       1,
		Name:       "build",
		State:      model.StatusRunning,
		Started:    o.started + 5,
	}
	stepPend := &model.Step{
		UUID:       fmt.Sprintf("pend-%d", pipe.ID),
		PipelineID: pipe.ID,
		PID:        3,
		PPID:       1,
		Name:       "test",
		State:      model.StatusPending,
	}
	// Steps ride in Children (WorkflowsCreate inserts them); the production
	// workflow->steps association is steps.ppid = workflow.pid.
	wf := &model.Workflow{
		PipelineID: pipe.ID,
		PID:        1,
		Name:       "woodpecker",
		State:      o.wfState,
		Started:    o.started,
		AgentID:    o.agentID,
		Children:   []*model.Step{stepRun, stepPend},
	}
	require.NoError(t, store.WorkflowsCreate([]*model.Workflow{wf}))

	return &ghostFixture{
		pipeline: pipe,
		workflow: wf,
		agentID:  o.agentID,
		stepRun:  stepRun,
		stepPend: stepPend,
	}
}

// assertReapedChain pins the full-chain finalize (audit spec §4): workflow →
// error with reaper-naming message and finish time; its running step → error
// with finish time; its pending step → canceled with finished left 0; the
// pipeline row → killed with cancel_info.canceled_by_user = "system:reaper"
// and a finish time.
func assertReapedChain(t *testing.T, store *storage, g *ghostFixture) {
	t.Helper()

	wf, err := store.WorkflowLoad(g.workflow.ID)
	require.NoError(t, err)
	assert.Equal(t, model.StatusError, wf.State, "ghost workflow must finalize to error")
	assert.Greater(t, wf.Finished, int64(0), "ghost workflow must carry a finish time")
	assert.GreaterOrEqual(t, wf.Finished, wf.Started)
	assert.Contains(t, wf.Error, "reaper", "error string must name the actor (every actor that touches queue state names itself)")
	assert.Contains(t, wf.Error, "agent lost")

	steps, err := store.StepList(g.pipeline.ID)
	require.NoError(t, err)
	require.Len(t, steps, 2)
	for _, st := range steps {
		switch st.Name {
		case "build":
			assert.Equal(t, model.StatusError, st.State, "running step must finalize to error")
			assert.Greater(t, st.Finished, int64(0), "the step that was running gets a finish time")
		case "test":
			assert.Equal(t, model.StatusCanceled, st.State, "pending step must be canceled")
			assert.Zero(t, st.Finished, "pending steps never ran; finished stays 0 (cancel.go semantics)")
		}
	}

	pipe, err := store.GetPipeline(g.pipeline.ID)
	require.NoError(t, err)
	assert.Equal(t, model.StatusKilled, pipe.Status, "pipeline row must reach killed")
	require.NotNil(t, pipe.CancelInfo, "killed pipeline must carry cancel_info")
	assert.Equal(t, "system:reaper", pipe.CancelInfo.CanceledByUser)
	assert.Greater(t, pipe.Finished, int64(0), "pipeline row needs a consistent finish time")
}

func freshStore(t *testing.T) (*storage, func()) {
	t.Helper()
	return newTestStore(t,
		new(model.Workflow), new(model.Pipeline), new(model.Step),
		new(model.Agent), new(model.Task), new(model.Repo),
	)
}

// ---------------------------------------------------------------------------
// C1–C6: the reap condition itself
// ---------------------------------------------------------------------------

// Ghost class 1: clean-ish unregister deleted the agents row but the workflow
// stayed running (Done-race path). Agent row missing => C3 true.
func TestSweepOnceReapsGhostWithMissingAgentRow(t *testing.T) {
	store, closer := freshStore(t)
	defer closer()

	now := time.Now().Unix()
	g := seedGhost(t, store, ghostOpts{
		agentID: 42, // pinned, but no agents row seeded
		started: now - 3600,
	})

	sched := &scriptScheduler{} // Info() always empty: task absent from queue (C4/C6)
	r := reaper.New(store, sched, reaperTestConfig())

	n, err := r.SweepOnce(context.Background())
	require.NoError(t, err)
	assert.Equal(t, 1, n, "the dead-agent ghost must be reaped in one sweep")

	assertReapedChain(t, store, g)
	sched.assertQueueUntouched(t)
}

// Ghost class 2: hard kill (SIGKILL / power cut). Agents row lives on with a
// frozen last_contact; a stale heartbeat alone makes the owner dead (C3).
func TestSweepOnceReapsGhostWithStaleHeartbeat(t *testing.T) {
	store, closer := freshStore(t)
	defer closer()

	now := time.Now().Unix()
	g := seedGhost(t, store, ghostOpts{
		agentID: 43,
		agentRow: &model.Agent{
			ID:          43,
			Name:        "ghost-agent",
			Token:       "tok-43",
			LastContact: now - 3600, // 60 missed ReportHealth beats
		},
		started: now - 3600,
	})

	sched := &scriptScheduler{}
	r := reaper.New(store, sched, reaperTestConfig())

	n, err := r.SweepOnce(context.Background())
	require.NoError(t, err)
	assert.Equal(t, 1, n)
	assertReapedChain(t, store, g)

	// The reaper must not delete or rewrite the agents row — unregistering
	// agents is UnregisterAgent's job; a reap writes the build chain only.
	agent, err := store.AgentFind(43)
	require.NoError(t, err)
	assert.Equal(t, now-int64(3600), agent.LastContact, "reap must leave the agents row untouched")
	sched.assertQueueUntouched(t)
}

// Ghost class 3: workflow was never even pinned to an agent (agent_id=0) yet
// sits running — the third C3 arm. Its pipeline row is ALREADY terminal
// (ops saw this shape: pipeline killed, workflow row stuck): the pipeline
// UPDATE must be skipped by the "only if still running/pending" guard while
// the workflow+steps still finalize.
func TestSweepOnceReapsAgentIDZeroAndKeepsTerminalPipelineRow(t *testing.T) {
	store, closer := freshStore(t)
	defer closer()

	now := time.Now().Unix()
	g := seedGhost(t, store, ghostOpts{
		agentID:    0,
		started:    now - 3600,
		pipeStatus: model.StatusKilled,
		pipeCancel: &model.CancelInfo{CanceledByUser: "alice"},
	})

	sched := &scriptScheduler{}
	r := reaper.New(store, sched, reaperTestConfig())

	n, err := r.SweepOnce(context.Background())
	require.NoError(t, err)
	assert.Equal(t, 1, n)

	wf, err := store.WorkflowLoad(g.workflow.ID)
	require.NoError(t, err)
	assert.Equal(t, model.StatusError, wf.State)
	assert.Greater(t, wf.Finished, int64(0))

	pipe, err := store.GetPipeline(g.pipeline.ID)
	require.NoError(t, err)
	assert.Equal(t, model.StatusKilled, pipe.Status, "already-terminal pipeline row must not be rewritten")
	require.NotNil(t, pipe.CancelInfo)
	assert.Equal(t, "alice", pipe.CancelInfo.CanceledByUser, "a real user's cancel_info must never be overwritten")
	sched.assertQueueUntouched(t)
}

// ---------------------------------------------------------------------------
// The protection legs: live builds, grace, non-running states, backup rows
// ---------------------------------------------------------------------------

// A build the live agent is holding: agent beats fresh AND its task sits in
// the scheduler's running set. The reaper must not touch it, sweep after
// sweep. (Automation of the ops wf-1785 G1-gate proof.)
func TestSweepNeverKillsLiveBuild(t *testing.T) {
	store, closer := freshStore(t)
	defer closer()

	now := time.Now().Unix()
	g := seedGhost(t, store, ghostOpts{
		agentID: 44,
		agentRow: &model.Agent{
			ID:          44,
			Name:        "live-agent",
			Token:       "tok-44",
			LastContact: now, // healthy heartbeat
		},
		started: now - 3600, // a legitimately long build
	})

	wfID := g.workflow.ID
	sched := &scriptScheduler{hook: func(int) queue.InfoT {
		return runningInfo(wfID) // task present in the in-memory queue (C4 false)
	}}
	r := reaper.New(store, sched, reaperTestConfig())

	for i := 0; i < 3; i++ {
		n, err := r.SweepOnce(context.Background())
		require.NoError(t, err)
		assert.Equal(t, 0, n, "sweep %d must leave the live build alone", i)
	}

	wf, err := store.WorkflowLoad(g.workflow.ID)
	require.NoError(t, err)
	assert.Equal(t, model.StatusRunning, wf.State, "live build must be bit-identical after sweeps")
	assert.Zero(t, wf.Finished)
	assert.Empty(t, wf.Error)

	steps, err := store.StepList(g.pipeline.ID)
	require.NoError(t, err)
	for _, st := range steps {
		switch st.Name {
		case "build":
			assert.Equal(t, model.StatusRunning, st.State)
		case "test":
			assert.Equal(t, model.StatusPending, st.State)
		}
	}
	pipe, err := store.GetPipeline(g.pipeline.ID)
	require.NoError(t, err)
	assert.Equal(t, model.StatusRunning, pipe.Status)
	assert.Nil(t, pipe.CancelInfo)
	sched.assertQueueUntouched(t)
}

// A candidate inside the started-grace window must not be reaped even with a
// fully dead agent and no queue presence: a booting/restarting server must
// never race a mid-flight Init (C2).
func TestSweepSparesGracePeriodWorkflow(t *testing.T) {
	store, closer := freshStore(t)
	defer closer()

	now := time.Now().Unix()
	g := seedGhost(t, store, ghostOpts{
		agentID: 45, // agent row absent — C3 is fully true
		started: now - 60,
	})

	sched := &scriptScheduler{}
	r := reaper.New(store, sched, reaperTestConfig())

	n, err := r.SweepOnce(context.Background())
	require.NoError(t, err)
	assert.Equal(t, 0, n, "started < 120 s grace must block the reap")

	wf, err := store.WorkflowLoad(g.workflow.ID)
	require.NoError(t, err)
	assert.Equal(t, model.StatusRunning, wf.State)
	sched.assertQueueUntouched(t)
}

// Pending (never handed out) workflows are a queue property; C1 excludes them
// even with a dead owner and an old started timestamp.
func TestSweepSparesPendingWorkflows(t *testing.T) {
	store, closer := freshStore(t)
	defer closer()

	now := time.Now().Unix()
	g := seedGhost(t, store, ghostOpts{
		agentID: 0,
		started: now - 3600,
		wfState: model.StatusPending,
	})

	sched := &scriptScheduler{}
	r := reaper.New(store, sched, reaperTestConfig())

	n, err := r.SweepOnce(context.Background())
	require.NoError(t, err)
	assert.Equal(t, 0, n)

	wf, err := store.WorkflowLoad(g.workflow.ID)
	require.NoError(t, err)
	assert.Equal(t, model.StatusPending, wf.State)
	sched.assertQueueUntouched(t)
}

// A backup row in the tasks table means a recovery requeue is intact — the
// boot path may still legitimately hand this workflow out; leave it (C5).
func TestSweepSparesWorkflowWithBackupTaskRow(t *testing.T) {
	store, closer := freshStore(t)
	defer closer()

	now := time.Now().Unix()
	g := seedGhost(t, store, ghostOpts{
		agentID: 46,
		started: now - 3600,
	})
	require.NoError(t, store.TaskInsert(&model.Task{
		ID:  strconv.FormatInt(g.workflow.ID, 10),
		PID: 1,
	}))

	sched := &scriptScheduler{}
	r := reaper.New(store, sched, reaperTestConfig())

	n, err := r.SweepOnce(context.Background())
	require.NoError(t, err)
	assert.Equal(t, 0, n, "a backup tasks row means requeue recovery is intact — never reap")

	wf, err := store.WorkflowLoad(g.workflow.ID)
	require.NoError(t, err)
	assert.Equal(t, model.StatusRunning, wf.State)
	sched.assertQueueUntouched(t)
}

// C6: the queue can adopt the workflow between the scan and the write (a
// resubmit/requeue race). The reaper must take a FRESH Info() immediately
// before its UPDATE and abort on presence. Scripted here: first Info() call
// (the scan) sees nothing; every call after sees the task running. A
// reaper that caches its scan snapshot instead of re-checking writes the
// ghost away and fails this test — which is exactly the behavior the ops G1
// gate was proven to block live (t_8ccb4314 run 1702).
func TestSweepWriteTimeQueueGateAborts(t *testing.T) {
	store, closer := freshStore(t)
	defer closer()

	now := time.Now().Unix()
	g := seedGhost(t, store, ghostOpts{
		agentID: 47,
		started: now - 3600,
	})

	wfID := g.workflow.ID
	sched := &scriptScheduler{hook: func(call int) queue.InfoT {
		if call == 1 {
			return queue.InfoT{} // scan: looks like a ghost
		}
		return runningInfo(wfID) // write-time re-check: it's live now
	}}
	r := reaper.New(store, sched, reaperTestConfig())

	n, err := r.SweepOnce(context.Background())
	require.NoError(t, err)
	assert.Equal(t, 0, n, "write-time queue presence must abort the reap")

	wf, err := store.WorkflowLoad(g.workflow.ID)
	require.NoError(t, err)
	assert.Equal(t, model.StatusRunning, wf.State, "aborted reap must leave the row untouched")
	assert.Zero(t, wf.Finished)
	sched.assertQueueUntouched(t)
}

// ---------------------------------------------------------------------------
// Idempotency, reconnects, re-pushes, and the loop
// ---------------------------------------------------------------------------

// Sweeps are idempotent: the second sweep sees state != running (C1) and
// writes nothing; the finalized row is byte-stable.
func TestSweepsAreIdempotent(t *testing.T) {
	store, closer := freshStore(t)
	defer closer()

	now := time.Now().Unix()
	g := seedGhost(t, store, ghostOpts{
		agentID: 48,
		started: now - 3600,
	})

	sched := &scriptScheduler{}
	r := reaper.New(store, sched, reaperTestConfig())

	n, err := r.SweepOnce(context.Background())
	require.NoError(t, err)
	assert.Equal(t, 1, n)
	assertReapedChain(t, store, g)

	first, err := store.WorkflowLoad(g.workflow.ID)
	require.NoError(t, err)

	for i := 0; i < 3; i++ {
		n, err = r.SweepOnce(context.Background())
		require.NoError(t, err)
		assert.Equal(t, 0, n, "sweep %d after the reap must be a no-op", i+2)
	}

	second, err := store.WorkflowLoad(g.workflow.ID)
	require.NoError(t, err)
	assert.Equal(t, first.State, second.State)
	assert.Equal(t, first.Finished, second.Finished, "finished time must not be rewritten by later sweeps")
	assert.Equal(t, first.Error, second.Error, "error string must not be rewritten by later sweeps")
	sched.assertQueueUntouched(t)
}

// The reconnect story: the ghost's class of agent dies, gets reaped, then an
// agent with a fresh row+heartbeat comes back and the repo gets fresh work
// (a re-push makes NEW pipeline/workflow rows). Later sweeps must find the
// new build untouchable and must not double-process the reaped row.
func TestReconnectAndRepushDoNotCauseDoubleReap(t *testing.T) {
	store, closer := freshStore(t)
	defer closer()

	now := time.Now().Unix()
	ghost := seedGhost(t, store, ghostOpts{
		repoID:     4,
		pipeNumber: 101,
		agentID:    49,
		started:    now - 3600,
	})

	sched := &scriptScheduler{} // empty Info until the new build starts
	r := reaper.New(store, sched, reaperTestConfig())

	n, err := r.SweepOnce(context.Background())
	require.NoError(t, err)
	assert.Equal(t, 1, n)
	assertReapedChain(t, store, ghost)
	ghostAfterReap, err := store.WorkflowLoad(ghost.workflow.ID)
	require.NoError(t, err)

	// Agent reconnects (token-persistent agent: fresh row, fresh beat) and a
	// re-push lands: NEW pipeline + workflow rows on the same repo.
	_, err = store.engine.Insert(&model.Agent{
		ID:          77,
		Name:        "agent-back",
		Token:       "tok-77",
		LastContact: time.Now().Unix(),
	})
	require.NoError(t, err)

	newPipe := &model.Pipeline{RepoID: 4, Number: 102, Status: model.StatusRunning, Started: time.Now().Unix(), Event: model.EventPush}
	require.NoError(t, store.CreatePipeline(newPipe))
	newWf := &model.Workflow{PipelineID: newPipe.ID, PID: 1, Name: "woodpecker", State: model.StatusRunning, Started: time.Now().Unix() - 30, AgentID: 77}
	require.NoError(t, store.WorkflowsCreate([]*model.Workflow{newWf}))

	// The fresh build is live: its task is in the queue now.
	sched.hook = func(int) queue.InfoT { return runningInfo(newWf.ID) }

	n, err = r.SweepOnce(context.Background())
	require.NoError(t, err)
	assert.Equal(t, 0, n, "no double reap: fresh build is live (C4) and fresh (C2); the old row is terminal (C1)")

	liveWf, err := store.WorkflowLoad(newWf.ID)
	require.NoError(t, err)
	assert.Equal(t, model.StatusRunning, liveWf.State, "the re-pushed build must keep running")
	assert.Zero(t, liveWf.Finished)

	reapedAgain, err := store.WorkflowLoad(ghost.workflow.ID)
	require.NoError(t, err)
	assert.Equal(t, ghostAfterReap.State, reapedAgain.State)
	assert.Equal(t, ghostAfterReap.Finished, reapedAgain.Finished)
	assert.Equal(t, ghostAfterReap.Error, reapedAgain.Error)

	// And a sweep where even the fresh build's started-grace has not elapsed
	// but its beat died would STILL be protected by C4 while queued... then
	// once it leaves the queue cleanly, nothing about the old ghost changes.
	n, err = r.SweepOnce(context.Background())
	require.NoError(t, err)
	assert.Equal(t, 0, n)
	sched.assertQueueUntouched(t)
}

// End-to-end acceptance leg: after the sweep finalizes the ghost WITHOUT any
// server restart, the repo holds no running rows and the real in-memory
// queue hands new work to a polling agent immediately.
func TestQueueAdmitsWorkAfterReapWithoutRestart(t *testing.T) {
	store, closer := freshStore(t)
	defer closer()

	now := time.Now().Unix()
	g := seedGhost(t, store, ghostOpts{
		repoID:     7,
		pipeNumber: 900,
		agentID:    50, // row absent: classic ghost
		started:    now - 3600,
	})

	sched := &scriptScheduler{}
	r := reaper.New(store, sched, reaperTestConfig())
	n, err := r.SweepOnce(context.Background())
	require.NoError(t, err)
	require.Equal(t, 1, n)
	assertReapedChain(t, store, g)

	// No restart happened and no rows are stuck: a fresh sweep-list is clean.
	leftover, err := store.WorkflowListByStates([]model.StatusValue{model.StatusRunning})
	require.NoError(t, err)
	assert.Empty(t, leftover, "no running workflow rows may survive the sweep")

	// A brand-new pipeline for the repo flows through the REAL queue and is
	// assigned to a polling agent within seconds.
	q, err := queue.New(context.Background(), queue.Config{Backend: queue.TypeMemory})
	require.NoError(t, err)

	task := &model.Task{ID: "4242", PID: 1, Name: "woodpecker", Labels: map[string]string{}}
	require.NoError(t, q.PushAtOnce(context.Background(), []*model.Task{task}))

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	got, err := q.Poll(ctx, 9, func(*model.Task) (bool, int) { return true, 1 })
	require.NoError(t, err, "queue must admit new work right after the reap (no restart)")
	require.NotNil(t, got)
	assert.Equal(t, "4242", got.ID)
	assert.EqualValues(t, 9, got.AgentID, "task must be pinned to the polling agent")
}

// The loop leg: with WOODPECKER_REAPER_INTERVAL set small, Run() must clear
// the ghost on its own — nobody calls SweepOnce, and there is no restart.
// This is the public contract: dead-agent slots clear by heartbeat-timeout
// sweep alone (default cadence 60 s; test compresses it via env).
func TestRunLoopReapsWithoutManualSweep(t *testing.T) {
	store, closer := freshStore(t)
	defer closer()

	t.Setenv("WOODPECKER_REAPER_INTERVAL", "20ms")
	t.Setenv("WOODPECKER_AGENT_DEAD_AFTER", "30s")
	t.Setenv("WOODPECKER_REAPER_DISABLE", "")
	require.NoError(t, os.Unsetenv("WOODPECKER_REAPER_DISABLE"))

	now := time.Now().Unix()
	g := seedGhost(t, store, ghostOpts{
		agentID: 51,
		started: now - 3600,
	})

	ctx, cancel := context.WithCancel(context.Background())
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		reaper.Run(ctx, store, &scriptScheduler{})
	}()

	require.Eventually(t, func() bool {
		wf, err := store.WorkflowLoad(g.workflow.ID)
		return err == nil && wf.State == model.StatusError
	}, 10*time.Second, 20*time.Millisecond, "Run() must reap the ghost on its own interval, without restart")

	cancel()
	select {
	case <-stopped:
	case <-time.After(5 * time.Second):
		t.Fatal("reaper.Run must return when its context is canceled")
	}
}

// The kill switch: WOODPECKER_REAPER_DISABLE=true means Run() reaps nothing,
// while a direct SweepOnce with a constructed config still would (proving
// the candidate really exists and the loop is what got disabled).
func TestRunDisableKillSwitch(t *testing.T) {
	store, closer := freshStore(t)
	defer closer()

	t.Setenv("WOODPECKER_REAPER_INTERVAL", "20ms")
	t.Setenv("WOODPECKER_REAPER_DISABLE", "true")

	now := time.Now().Unix()
	g := seedGhost(t, store, ghostOpts{
		agentID: 52,
		started: now - 3600,
	})

	ctx, cancel := context.WithCancel(context.Background())
	go reaper.Run(ctx, store, &scriptScheduler{})

	time.Sleep(200 * time.Millisecond) // >> interval
	wf, err := store.WorkflowLoad(g.workflow.ID)
	require.NoError(t, err)
	assert.Equal(t, model.StatusRunning, wf.State, "disabled reaper must not reap")

	cancel()

	// Control: same fixture, config-built reaper, does reap — the candidate
	// is real; only the loop was silenced.
	n, err := reaper.New(store, &scriptScheduler{}, reaperTestConfig()).SweepOnce(context.Background())
	require.NoError(t, err)
	assert.Equal(t, 1, n)
}
