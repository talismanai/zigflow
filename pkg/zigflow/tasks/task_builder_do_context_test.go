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

package tasks

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/serverlessworkflow/sdk-go/v3/model"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/zigflow/zigflow/pkg/utils"
	"github.com/zigflow/zigflow/pkg/zigflow/metadata"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"
)

// TestDoTaskBuilderIterateTasksInheritsActivityOptions checks that a task gets
// the activity options of the tasks before it, without nesting their contexts.
func TestDoTaskBuilderIterateTasksInheritsActivityOptions(t *testing.T) {
	const seconds, tenant = "seconds", "tenant"
	taskOptions := []map[string]any{
		{"heartbeatTimeout": map[string]any{seconds: 5}, "priority": map[string]any{"priorityKey": 3}, "disableEagerExecution": true},
		nil,
		{"scheduleToStartTimeout": map[string]any{seconds: 7}, "priority": map[string]any{"fairnessKey": tenant}},
		{"heartbeatTimeout": map[string]any{seconds: 9}, "disableEagerExecution": false},
		nil,
	}

	var got []workflow.ActivityOptions
	var depths []int
	tasks := make([]workflowFunc, len(taskOptions))
	for i, options := range taskOptions {
		task := &model.DoTask{}
		if options != nil {
			task.Metadata = map[string]any{metadata.MetadataActivityOptions: options}
		}
		name := fmt.Sprintf("task-%d", i)
		tasks[i] = workflowFunc{
			TaskBuilder: &DoTaskBuilder{builder: builder[*model.DoTask]{name: name, task: task}},
			Name:        name,
			Func: func(ctx workflow.Context, _ any, _ *utils.State) (any, error) {
				got = append(got, workflow.GetActivityOptions(ctx))
				depths = append(depths, strings.Count(fmt.Sprint(ctx), ".WithValue("))
				return nil, nil
			},
		}
	}

	doBuilder := &DoTaskBuilder{
		builder: builder[*model.DoTask]{doc: testWorkflow, eventEmitter: testEvents, name: "test-workflow", task: &model.DoTask{}},
	}
	var s testsuite.WorkflowTestSuite
	env := s.NewTestWorkflowEnvironment()
	env.ExecuteWorkflow(func(ctx workflow.Context) error { return doBuilder.iterateTasks(ctx, tasks, nil, utils.NewState()) })
	require.NoError(t, env.GetWorkflowError())
	require.Len(t, got, len(tasks))

	expected := []struct {
		heartbeat, scheduleToStart time.Duration
		disableEager               bool
		priority                   temporal.Priority
	}{
		{5 * time.Second, 0, true, temporal.Priority{PriorityKey: 3}},
		{5 * time.Second, 0, true, temporal.Priority{PriorityKey: 3}},
		{5 * time.Second, 7 * time.Second, true, temporal.Priority{PriorityKey: 3, FairnessKey: tenant}},
		{9 * time.Second, 7 * time.Second, false, temporal.Priority{PriorityKey: 3, FairnessKey: tenant}},
		{9 * time.Second, 7 * time.Second, false, temporal.Priority{PriorityKey: 3, FairnessKey: tenant}},
	}
	for i, want := range expected {
		assert.Equal(t, want.heartbeat, got[i].HeartbeatTimeout, "task %d", i)
		assert.Equal(t, want.scheduleToStart, got[i].ScheduleToStartTimeout, "task %d", i)
		assert.Equal(t, want.disableEager, got[i].DisableEagerExecution, "task %d", i)
		assert.Equal(t, want.priority, got[i].Priority, "task %d", i)
		assert.Equal(t, tasks[i].Name, got[i].Summary)
		assert.Equal(t, depths[0], depths[i], "task %d must not run in the context of the task before it", i)
	}
}
