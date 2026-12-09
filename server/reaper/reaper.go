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

// Package reaper periodically sweeps workflows that are still marked as
// running in the database although the agent that owns them is gone, and
// finalizes them to a consistent terminal state.
//
// Background: a workflow enters state "running" when a connected agent claims
// it, and it only leaves that state through the owning agent's Done RPC or a
// cancel signal that a live agent observes. When the agent dies mid-build —
// killed container, host power cut, or a queue lease that expired and got
// dropped without a backup task row — nothing ever finalizes the workflow. It
// keeps holding a workflow slot in the in-memory queue, its steps and pipeline
// stay non-terminal, and the "running" row survives server restarts (a restart
// only clears the in-memory view, never the database rows).
//
// The reaper consumes the liveness mechanisms that already exist but had no
// consumer: the per-agent heartbeat (ReportHealth refreshing
// agents.last_contact every 10 s) and the in-memory queue task set. A running
// workflow is finalized only when its owning agent is dead (row gone, heartbeat
// stale, or never assigned), the queue holds no trace of its task, no backup
// task row exists, and a fresh queue re-check immediately before writing still
// says absent. The finalize chain runs in one guarded transaction, so a live
// build cannot be touched even in a race: any concurrent state change makes a
// guard mismatch and the whole transaction is rolled back and retried on the
// next sweep.
//
// Single-server assumption: the queue's task set lives in this process's
// memory. A second server sharing the database could not see this server's
// running tasks and might reap live work. Only run one Woodpecker server per
// database while the queue backend is the in-process one.
package reaper

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"time"

	"github.com/rs/zerolog/log"

	"go.woodpecker-ci.org/woodpecker/v3/server/metric"
	"go.woodpecker-ci.org/woodpecker/v3/server/model"
	"go.woodpecker-ci.org/woodpecker/v3/server/scheduler"
	"go.woodpecker-ci.org/woodpecker/v3/server/store"
	"go.woodpecker-ci.org/woodpecker/v3/server/store/types"
	"go.woodpecker-ci.org/woodpecker/v3/shared/constant"
)

const (
	// defaultInterval is how long the reaper waits between sweeps when not configured.
	defaultInterval = time.Minute
	// defaultAgentDeadAfter is how long an agent may miss its ReportHealth
	// heartbeat before it counts as dead (6 missed 10 s beats).
	defaultAgentDeadAfter = time.Minute
	// minAgentDeadAfter floors the configured value at 3 missed 10 s beats so
	// a misconfiguration cannot make the sweep twitchy.
	minAgentDeadAfter = 30 * time.Second

	// canceledBy identifies the reaper on pipeline rows it finalizes.
	canceledBy = "system:reaper"
)

// Reasons a workflow's owning agent is considered dead. Used as the label
// value of the woodpecker_reaper_reaps_total metric and in logs.
const (
	ReasonNoAgentID      = "agent-id-unset"
	ReasonAgentRowGone   = "agent-row-gone"
	ReasonHeartbeatStale = "heartbeat-stale"
)

// Config controls the sweep. Zero values fall back to defaults in New.
type Config struct {
	// Interval between sweeps.
	Interval time.Duration
	// DeadAfter is how long an agent may miss its heartbeat. Clamped to
	// a 30 s floor.
	DeadAfter time.Duration
	// Grace is the minimum age (since started) of a candidate workflow.
	Grace time.Duration
	// Disable is a kill switch: Run returns immediately and SweepOnce is a
	// no-op.
	Disable bool
}

// DefaultConfig returns the shipped defaults (sweep every 60 s, treat an
// agent as dead after 60 s without a heartbeat, only consider workflows older
// than two queue leases) with WOODPECKER_REAPER_INTERVAL,
// WOODPECKER_AGENT_DEAD_AFTER (clamped to the 30 s floor) and
// WOODPECKER_REAPER_DISABLE applied when set.
func DefaultConfig() Config {
	cfg := Config{
		Interval:  defaultInterval,
		DeadAfter: defaultAgentDeadAfter,
		// Two full queue leases: a workflow younger than this could still be
		// racing a mid-flight Init on a booting server.
		Grace: 2 * constant.TaskTimeout,
	}
	if v := os.Getenv("WOODPECKER_REAPER_INTERVAL"); v != "" {
		if d, err := time.ParseDuration(v); err == nil && d > 0 {
			cfg.Interval = d
		}
	}
	if v := os.Getenv("WOODPECKER_AGENT_DEAD_AFTER"); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			if d < minAgentDeadAfter {
				d = minAgentDeadAfter
			}
			cfg.DeadAfter = d
		}
	}
	if v := os.Getenv("WOODPECKER_REAPER_DISABLE"); v != "" {
		if b, err := strconv.ParseBool(v); err == nil {
			cfg.Disable = b
		}
	}
	return cfg
}

// Reaper sweeps running workflows with dead owners and finalizes them.
type Reaper struct {
	cfg       Config
	store     store.Store
	scheduler scheduler.Scheduler
	// now is swappable for tests.
	now func() time.Time
}

// New wires a Reaper. Values <= 0 fall back to DefaultConfig values;
// DeadAfter is floored at 30 s.
func New(_store store.Store, _scheduler scheduler.Scheduler, cfg Config) *Reaper {
	def := DefaultConfig()
	if cfg.Interval <= 0 {
		cfg.Interval = def.Interval
	}
	if cfg.DeadAfter <= 0 {
		cfg.DeadAfter = def.DeadAfter
	}
	if cfg.DeadAfter < minAgentDeadAfter {
		cfg.DeadAfter = minAgentDeadAfter
	}
	if cfg.Grace <= 0 {
		cfg.Grace = def.Grace
	}
	return &Reaper{
		cfg:       cfg,
		store:     _store,
		scheduler: _scheduler,
		now:       time.Now,
	}
}

// Run sweeps on the DefaultConfig() schedule until ctx is canceled. This is
// the service entry point used by cmd/server.
func Run(ctx context.Context, _store store.Store, _scheduler scheduler.Scheduler) error {
	return New(_store, _scheduler, DefaultConfig()).Run(ctx)
}

// Run sweeps once per configured interval until ctx is canceled.
func (r *Reaper) Run(ctx context.Context) error {
	if r.cfg.Disable {
		log.Info().Msg("reaper: disabled by configuration, not sweeping dead-agent workflows")
		return nil
	}

	log.Info().
		Dur("interval", r.cfg.Interval).
		Dur("agent-dead-after", r.cfg.DeadAfter).
		Dur("grace", r.cfg.Grace).
		Msg("reaper: starting dead-agent workflow sweep")

	ticker := time.NewTicker(r.cfg.Interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			log.Info().Msg("reaper: stopped")
			return nil
		case <-ticker.C:
			if _, err := r.SweepOnce(ctx); err != nil {
				log.Error().Err(err).Msg("reaper: sweep failed")
			}
		}
	}
}

// SweepOnce runs exactly one sweep and returns the number of workflows it
// finalized. Errors are only for systemic failures (store/scheduler reads);
// per-workflow problems are logged and skipped so one bad row never stalls the
// sweep.
func (r *Reaper) SweepOnce(ctx context.Context) (int, error) {
	if r.cfg.Disable {
		return 0, nil
	}

	now := r.now()

	candidates, err := r.store.WorkflowListByStates([]model.StatusValue{model.StatusRunning})
	if err != nil {
		return 0, fmt.Errorf("reaper: list running workflows: %w", err)
	}
	if len(candidates) == 0 {
		return 0, nil
	}

	queued, err := r.queuedTaskIDs(ctx)
	if err != nil {
		return 0, fmt.Errorf("reaper: queue info: %w", err)
	}

	backup, err := r.backupTaskIDs()
	if err != nil {
		return 0, fmt.Errorf("reaper: backup task list: %w", err)
	}

	reaped := 0
	for _, wf := range candidates {
		if ctx.Err() != nil {
			return reaped, nil
		}

		// C1: only a live-looking running workflow can be reaped. Pending and
		// blocked workflows are queue property and the queue's business, never
		// touched here.
		if wf.State != model.StatusRunning || wf.Finished != 0 {
			continue
		}

		// C2: grace period on started, so booting never races a mid-flight
		// Init. started==0 means the workflow never recorded a start time:
		// that reads as the epoch, i.e. ancient, so it is reapable once the
		// remaining conditions hold.
		if now.Unix()-wf.Started <= int64(r.cfg.Grace.Seconds()) {
			continue
		}

		// C3: the owning agent must be dead. A live agent protects its
		// workflows with a 10 s heartbeat regardless of what else it holds.
		reason, detail, dead, err := r.agentDeadSince(wf.AgentID, now)
		if err != nil {
			log.Error().Err(err).Int64("workflow_id", wf.ID).Int64("agent_id", wf.AgentID).
				Msg("reaper: could not determine agent liveness, skipping")
			continue
		}
		if !dead {
			continue
		}

		taskID := strconv.FormatInt(wf.ID, 10)

		// C4: the in-memory queue must hold no trace of the task. A genuinely
		// live build is always present here (its worker renews the lease every
		// 20 s), whatever the agent heartbeat looks like.
		if queued[taskID] {
			continue
		}

		// C5: a backup task row means a recovery requeue is intact and the
		// task may legitimately be handed out again: leave it to the queue.
		if backup[taskID] {
			continue
		}

		// C6: write-time gate. Re-check the queue immediately before the
		// transaction and abort on presence. A check at the top of the sweep
		// does not count: queue state is not stable across the sweep.
		fresh, err := r.queuedTaskIDs(ctx)
		if err != nil {
			log.Error().Err(err).Int64("workflow_id", wf.ID).
				Msg("reaper: write-time queue re-check failed, skipping")
			continue
		}
		if fresh[taskID] {
			log.Debug().Int64("workflow_id", wf.ID).
				Msg("reaper: workflow appeared in queue at write time, leaving to next sweep")
			continue
		}

		message := "reaper: agent lost (" + detail + ")"
		finalized, err := r.store.ReaperFinalizeWorkflow(wf.ID, message, now.Unix(), canceledBy)
		if err != nil {
			log.Error().Err(err).Int64("workflow_id", wf.ID).
				Msg("reaper: finalize failed")
			continue
		}
		if !finalized {
			// A guard did not hold: something else (a late Done, a user
			// cancel, a previous sweep) finalized the chain first. That is a
			// normal outcome, not an error.
			log.Debug().Int64("workflow_id", wf.ID).
				Msg("reaper: state guard did not hold, workflow already handled elsewhere")
			continue
		}

		reaped++
		r.logReap(wf, reason, message)
	}

	return reaped, nil
}

// agentDeadSince decides C3: whether the agent owning a workflow is dead. It
// returns the machine-readable reason plus a human detail for the workflow
// error message. A store error other than "record does not exist" is returned
// so the caller can skip the candidate instead of reaping on a DB blip.
func (r *Reaper) agentDeadSince(agentID int64, now time.Time) (reason string, detail string, dead bool, err error) {
	if agentID == 0 {
		return ReasonNoAgentID, "no agent assigned", true, nil
	}

	agent, err := r.store.AgentFind(agentID)
	if err != nil {
		if errors.Is(err, types.ErrRecordNotExist) {
			return ReasonAgentRowGone, fmt.Sprintf("agent id %d, agent row gone", agentID), true, nil
		}
		return "", "", false, err
	}

	lastContact := time.Unix(agent.LastContact, 0)
	if now.Sub(lastContact) > r.cfg.DeadAfter {
		return ReasonHeartbeatStale,
			fmt.Sprintf("agent id %d, last contact %s", agentID, lastContact.UTC().Format(time.RFC3339)),
			true, nil
	}

	return "", "", false, nil
}

// queuedTaskIDs snapshots the in-memory queue and returns every task id it
// knows about in any state: running, pending, or waiting on dependencies.
func (r *Reaper) queuedTaskIDs(ctx context.Context) (map[string]bool, error) {
	info := r.scheduler.Info(ctx)
	ids := make(map[string]bool, info.Stats.Running+info.Stats.Pending+info.Stats.WaitingOnDeps)
	for _, task := range info.Running {
		ids[task.ID] = true
	}
	for _, task := range info.Pending {
		ids[task.ID] = true
	}
	for _, task := range info.WaitingOnDeps {
		ids[task.ID] = true
	}
	return ids, nil
}

// backupTaskIDs returns the ids in the queue's backup task store. A present
// row means an orderly requeue path is still in play.
func (r *Reaper) backupTaskIDs() (map[string]bool, error) {
	tasks, err := r.store.TaskList()
	if err != nil {
		return nil, err
	}
	ids := make(map[string]bool, len(tasks))
	for _, task := range tasks {
		ids[task.ID] = true
	}
	return ids, nil
}

// logReap records a reap with one named line: repo, pipeline number, workflow
// id, agent id, reason — plus the metric. The forge is deliberately not
// notified: a reaped workflow's old commit states stay stale on purpose, and
// this line is where that decision is documented per event. Current PRs carry
// newer heads whose checks came from newer pipelines anyway.
func (r *Reaper) logReap(wf *model.Workflow, reason, message string) {
	event := log.Info().
		Str("component", "reaper").
		Str("reason", reason).
		Str("message", message).
		Int64("workflow_id", wf.ID).
		Int64("pipeline_id", wf.PipelineID).
		Int64("agent_id", wf.AgentID)

	if pipeline, err := r.store.GetPipeline(wf.PipelineID); err == nil && pipeline != nil {
		event = event.Int64("repo_id", pipeline.RepoID).Int64("pipeline_number", pipeline.Number)
	}

	event.Msg("reaper: finalized dead-agent workflow (forge not notified; old check states stay stale by design)")

	if metric.ReaperReapCount != nil {
		metric.ReaperReapCount.WithLabelValues(reason).Inc()
	}
}
