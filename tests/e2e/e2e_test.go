//go:build e2e

/*
 * Copyright 2025 - 2026 Zigflow authors <https://github.com/zigflow/zigflow/graphs/contributors>
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package e2e

import (
	"bytes"
	"context"
	"log"
	"os"
	"os/exec"
	"path"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/zigflow/zigflow/internal/e2etest"
	"github.com/zigflow/zigflow/pkg/zigflow"
	"github.com/zigflow/zigflow/tests/e2e/utils"

	_ "github.com/zigflow/zigflow/tests/e2e/tests"
)

type harness struct {
	Cases []utils.TestCase
}

var h *harness

func setup() (*harness, error) {
	cases := make([]utils.TestCase, 0)

	cwd, err := os.Getwd()
	if err != nil {
		return nil, err
	}

	for _, c := range utils.GetTestCases() {
		c.WorkflowPath = path.Join(cwd, "tests", c.Name, c.WorkflowPath)

		for i, f := range c.ExtraFiles {
			c.ExtraFiles[i] = path.Join(cwd, "tests", c.Name, f)
		}

		workflowDefinition, err := zigflow.LoadFromFile(c.WorkflowPath)
		if err != nil {
			return nil, err
		}
		c.Workflow = workflowDefinition
		cases = append(cases, c)
	}

	return &harness{
		Cases: cases,
	}, nil
}

func TestMain(m *testing.M) {
	logLevel := "info"
	if l, ok := os.LookupEnv("LOG_LEVEL"); ok {
		logLevel = l
	}

	level, err := zerolog.ParseLevel(logLevel)
	if err != nil {
		log.Printf("logger setup failed: %v", err)
		// Non-zero exit so the test run fails clearly.
		os.Exit(1)
	}

	zerolog.SetGlobalLevel(level)

	testHarness, err := setup()
	if err != nil {
		log.Printf("e2e setup failed: %v", err)
		// Non-zero exit so the test run fails clearly.
		os.Exit(1)
	}
	h = testHarness

	code := m.Run()
	os.Exit(code)
}

func TestE2E(t *testing.T) {
	if h == nil {
		t.Fatal("harness is nil - setup not run")
	}

	for _, test := range h.Cases {
		t.Run(test.Name, func(t *testing.T) {
			t.Parallel()

			files := append([]string{test.WorkflowPath}, test.ExtraFiles...)
			address := os.Getenv("TEMPORAL_ADDRESS")
			if address == "" {
				address = "127.0.0.1:7233"
			}
			e2etest.StartWorker(t.Context(), t, address, files...)

			test.Test(t, &test)
		})
	}
}

// TestE2EMultiFileDuplicateRejected asserts that Zigflow exits with a non-zero
// status and emits a clear error when two workflow files define the same
// workflow name on the same task queue. This must be caught at startup, before
// any worker is started.
func TestE2EMultiFileDuplicateRejected(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	var stderr bytes.Buffer
	cmd := exec.CommandContext(
		ctx, "go", "run", ".", "run",
		"--file", "tests/e2e/tests/multi-file-duplicate/workflow-a.yaml",
		"--file", "tests/e2e/tests/multi-file-duplicate/workflow-b.yaml",
		"--health-listen-address", "127.0.0.1:0",
		"--metrics-listen-address", "127.0.0.1:0",
	)
	cmd.Dir = "../.."
	cmd.Stderr = &stderr
	cmd.WaitDelay = time.Second

	err := cmd.Run()
	require.NoError(t, ctx.Err(), "duplicate detection must exit before the timeout")
	assert.Error(t, err, "expected Zigflow to exit with a non-zero status")
	assert.Contains(t, stderr.String(), "Duplicate workflow name on the same task queue")
}
