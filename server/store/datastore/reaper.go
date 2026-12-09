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
	"errors"
	"fmt"

	"xorm.io/xorm"

	"go.woodpecker-ci.org/woodpecker/v3/server/model"
)

// errReaperAborted is an internal sentinel: a state guard did not hold,
// meaning something else touched the chain concurrently. The transaction is
// rolled back and the reaper retries on the next sweep; to callers this is the
// normal (false, nil) outcome, not an error.
var errReaperAborted = errors.New("reaper finalize aborted by state guard")

// ReaperFinalizeWorkflow atomically moves a workflow chain owned by a dead
// agent into one consistent terminal state. It is the write-time half of the
// reaper contract (see server/reaper); every UPDATE carries its own state
// guard, and any guard mismatch rolls the whole transaction back so a
// concurrent Done/cancel can never be half-overwritten.
//
// The chain:
//   - workflow: running -> error, with finished and the reaper error message,
//     guarded by (state = running AND finished = 0);
//   - its steps still running -> error with a finish time (same semantics as
//     the agent-side finish path);
//   - its steps still pending -> canceled with finished left unset (matching
//     how cancel.go treats pending steps);
//   - its pipeline: running/pending -> killed with CancelInfo naming
//     canceledBy. A pipeline that is already terminal (e.g. the user canceled
//     it while the workflow row was orphaned) is left exactly as it is; that
//     is not a failure and does not abort the workflow finalize.
//
// It reports whether the chain was finalized by this call. (false, nil) means
// "nothing reapable here" — the workflow is gone, no longer running, or was
// finalized concurrently — and nothing was written.
func (s storage) ReaperFinalizeWorkflow(workflowID int64, errorMessage string, now int64, canceledBy string) (bool, error) {
	committed := false

	_, err := s.engine.Transaction(func(sess *xorm.Session) (any, error) {
		workflow := new(model.Workflow)
		found, err := sess.ID(workflowID).Get(workflow)
		if err != nil {
			return nil, err
		}
		if !found || workflow.State != model.StatusRunning || workflow.Finished != 0 {
			// Nothing reapable: gone, already terminal, or still open per
			// the workflow's own bookkeeping.
			return nil, nil
		}

		// Steps of this workflow: running -> error, pending -> canceled.
		steps, err := s.stepListWorkflow(sess, workflow)
		if err != nil {
			return nil, err
		}
		for _, step := range steps {
			switch step.State {
			case model.StatusRunning:
				step.State = model.StatusError
				step.Error = errorMessage
				step.Finished = now
				rows, err := sess.ID(step.ID).
					Where("state = ?", model.StatusRunning).
					AllCols().Update(step)
				if err != nil {
					return nil, err
				}
				if rows == 0 {
					return nil, errReaperAborted
				}
			case model.StatusPending:
				step.State = model.StatusCanceled
				rows, err := sess.ID(step.ID).
					Where("state = ?", model.StatusPending).
					AllCols().Update(step)
				if err != nil {
					return nil, err
				}
				if rows == 0 {
					return nil, errReaperAborted
				}
			}
		}

		// Pipeline row: killed, but only if it is still open. An already
		// terminal pipeline keeps its own end state.
		pipeline := new(model.Pipeline)
		found, err = sess.ID(workflow.PipelineID).Get(pipeline)
		if err != nil {
			return nil, err
		}
		if found && (pipeline.Status == model.StatusRunning || pipeline.Status == model.StatusPending) {
			pipeline.Status = model.StatusKilled
			pipeline.Finished = now
			pipeline.CancelInfo = &model.CancelInfo{CanceledByUser: canceledBy}
			rows, err := sess.ID(pipeline.ID).
				In("status", []string{string(model.StatusRunning), string(model.StatusPending)}).
				AllCols().Update(pipeline)
			if err != nil {
				return nil, err
			}
			if rows == 0 {
				return nil, errReaperAborted
			}
		}

		// Workflow row last, with its own C1 guard. A mismatch here (a late
		// Done committed between our read and this update) aborts everything
		// above so the chain never ends half-moved.
		workflow.State = model.StatusError
		workflow.Error = errorMessage
		workflow.Finished = now
		rows, err := sess.ID(workflow.ID).
			Where("state = ? AND finished = ?", model.StatusRunning, 0).
			AllCols().Update(workflow)
		if err != nil {
			return nil, err
		}
		if rows == 0 {
			return nil, errReaperAborted
		}

		committed = true
		return nil, nil
	})
	if errors.Is(err, errReaperAborted) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("reaper finalize workflow %d: %w", workflowID, err)
	}

	return committed, nil
}
