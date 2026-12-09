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

package reaper_test

import (
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"go.woodpecker-ci.org/woodpecker/v3/server/reaper"
	"go.woodpecker-ci.org/woodpecker/v3/shared/constant"
)

// clearReaperEnv removes the reaper env vars for the duration of the test
// (t.Setenv registers the restore; Unsetenv then gives a clean slate).
func clearReaperEnv(t *testing.T) {
	t.Setenv("WOODPECKER_REAPER_INTERVAL", "")
	t.Setenv("WOODPECKER_AGENT_DEAD_AFTER", "")
	t.Setenv("WOODPECKER_REAPER_DISABLE", "")
	_ = os.Unsetenv("WOODPECKER_REAPER_INTERVAL")
	_ = os.Unsetenv("WOODPECKER_AGENT_DEAD_AFTER")
	_ = os.Unsetenv("WOODPECKER_REAPER_DISABLE")
}

func TestDefaultConfigValues(t *testing.T) {
	clearReaperEnv(t)

	cfg := reaper.DefaultConfig()
	assert.Equal(t, 60*time.Second, cfg.Interval, "WOODPECKER_REAPER_INTERVAL default")
	assert.Equal(t, 60*time.Second, cfg.DeadAfter, "WOODPECKER_AGENT_DEAD_AFTER default")
	assert.Equal(t, 2*constant.TaskTimeout, cfg.Grace, "grace is 2x the queue lease")
	assert.False(t, cfg.Disable)
}

func TestConfigFromEnv(t *testing.T) {
	clearReaperEnv(t)
	t.Setenv("WOODPECKER_REAPER_INTERVAL", "15s")
	t.Setenv("WOODPECKER_AGENT_DEAD_AFTER", "90s")

	cfg := reaper.DefaultConfig()
	assert.Equal(t, 15*time.Second, cfg.Interval)
	assert.Equal(t, 90*time.Second, cfg.DeadAfter)
}

// TestConfigDeadAfterFloor locks the floor clamp: a heartbeat window shorter
// than 3 missed 10 s ReportHealth beats can false-positive on a healthy agent
// (audit spec §4: floor 30 s).
func TestConfigDeadAfterFloor(t *testing.T) {
	clearReaperEnv(t)
	t.Setenv("WOODPECKER_AGENT_DEAD_AFTER", "5s")

	cfg := reaper.DefaultConfig()
	assert.Equal(t, 30*time.Second, cfg.DeadAfter, "dead-after below the 30 s floor must clamp up, not pass through")
}

func TestConfigDisable(t *testing.T) {
	clearReaperEnv(t)
	t.Setenv("WOODPECKER_REAPER_DISABLE", "true")

	cfg := reaper.DefaultConfig()
	assert.True(t, cfg.Disable)
}
