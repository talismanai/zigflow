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
	"slices"
	"testing"

	"github.com/serverlessworkflow/sdk-go/v3/model"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/zigflow/zigflow/pkg/utils"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
)

// TestSetTaskReplayKeepsValuesWithTheirKeys replays histories of a Set task. The
// recorded values carry no key, so only the visit order says where they belong.
func TestSetTaskReplayKeepsValuesWithTheirKeys(t *testing.T) {
	const replays = 200
	tests := []struct {
		name      string
		versioned bool
		recorded  []string
		want      func(t *testing.T, right int)
	}{
		{
			name:      "new execution always gives each value to its key",
			versioned: true,
			recorded:  []string{"a", "b.c", "b.d", "e"},
			want:      func(t *testing.T, right int) { t.Helper(); assert.Equal(t, replays, right) },
		},
		{
			name:     "execution from before the change can still replay in the order it recorded",
			recorded: []string{"e", "a", "b.c", "b.d"},
			want:     func(t *testing.T, right int) { t.Helper(); assert.Positive(t, right) },
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			task := &model.SetTask{Set: model.NewObjectOrRuntimeExpr(map[string]any{
				"a": "${ uuid }", "b": map[string]any{"c": "${ uuid }", "d": "${ uuid }"}, "e": "${ uuid }",
			})}
			b, err := NewSetTaskBuilder(nil, task, "set", testWorkflow, testEvents, nil)
			require.NoError(t, err)
			fn, err := b.Build()
			require.NoError(t, err)

			var got any
			replayer := worker.NewWorkflowReplayer()
			replayer.RegisterWorkflowWithOptions(func(ctx workflow.Context) (any, error) {
				got, err = fn(ctx, nil, utils.NewState())
				return got, err
			}, workflow.RegisterOptions{Name: replayWorkflowName})

			right := 0
			for range replays {
				require.NoError(t, replayer.ReplayWorkflowHistory(nil, setHistory(t, tc.versioned, tc.recorded)))
				if assert.ObjectsAreEqual(setHistoryResult, got) {
					right++
				}
			}
			tc.want(t, right)
		})
	}
}

var setHistoryResult = map[string]any{"a": "a", "b": map[string]any{"c": "b.c", "d": "b.d"}, "e": "e"}

// setHistory is the history of a workflow that ran one Set task with the keys a,
// b.c, b.d and e. Each key's value is its own name, recorded in the given order.
func setHistory(t *testing.T, versioned bool, recorded []string) *historypb.History {
	t.Helper()

	payloads := func(v any) *commonpb.Payloads {
		p, err := converter.GetDefaultDataConverter().ToPayloads(v)
		require.NoError(t, err)
		return p
	}
	queue := &taskqueuepb.TaskQueue{Name: "replay-task-queue"}
	events := []*historypb.HistoryEvent{
		{EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED, Attributes: &historypb.HistoryEvent_WorkflowExecutionStartedEventAttributes{
			WorkflowExecutionStartedEventAttributes: &historypb.WorkflowExecutionStartedEventAttributes{
				WorkflowType: &commonpb.WorkflowType{Name: replayWorkflowName}, TaskQueue: queue,
			},
		}},
		{EventType: enumspb.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED, Attributes: &historypb.HistoryEvent_WorkflowTaskScheduledEventAttributes{
			WorkflowTaskScheduledEventAttributes: &historypb.WorkflowTaskScheduledEventAttributes{TaskQueue: queue},
		}},
		{EventType: enumspb.EVENT_TYPE_WORKFLOW_TASK_STARTED, Attributes: &historypb.HistoryEvent_WorkflowTaskStartedEventAttributes{
			WorkflowTaskStartedEventAttributes: &historypb.WorkflowTaskStartedEventAttributes{},
		}},
		{EventType: enumspb.EVENT_TYPE_WORKFLOW_TASK_COMPLETED, Attributes: &historypb.HistoryEvent_WorkflowTaskCompletedEventAttributes{
			WorkflowTaskCompletedEventAttributes: &historypb.WorkflowTaskCompletedEventAttributes{ScheduledEventId: 2, StartedEventId: 3},
		}},
	}
	marker := func(name string, details map[string]*commonpb.Payloads) {
		events = append(events, &historypb.HistoryEvent{
			EventType: enumspb.EVENT_TYPE_MARKER_RECORDED,
			Attributes: &historypb.HistoryEvent_MarkerRecordedEventAttributes{
				MarkerRecordedEventAttributes: &historypb.MarkerRecordedEventAttributes{
					MarkerName: name, Details: details, WorkflowTaskCompletedEventId: 4,
				},
			},
		})
	}
	if versioned {
		marker("Version", map[string]*commonpb.Payloads{
			"change-id": payloads("zigflow.sorted-map-keys"), "version": payloads(1), "version-search-attribute-updated": payloads(false),
		})
	}
	for i, value := range recorded {
		marker("SideEffect", map[string]*commonpb.Payloads{"side-effect-id": payloads(i + 1), "data": payloads(value)})
	}
	events = append(events, &historypb.HistoryEvent{
		EventType: enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED,
		Attributes: &historypb.HistoryEvent_WorkflowExecutionCompletedEventAttributes{
			WorkflowExecutionCompletedEventAttributes: &historypb.WorkflowExecutionCompletedEventAttributes{
				Result: payloads(setHistoryResult), WorkflowTaskCompletedEventId: 4,
			},
		},
	})
	for i, event := range events {
		event.EventId = int64(i + 1)
	}
	return &historypb.History{Events: events}
}

func TestSetTaskRecordsVersionOnlyWhenOrderMatters(t *testing.T) {
	const expression = "${ uuid }"
	for name, tc := range map[string]struct {
		set  any
		want bool
	}{
		"one expression":            {set: map[string]any{"a": expression, "b": "text", "c": []any{1, 2}}},
		"whole field is expression": {set: "${ {a: uuid, b: uuid} }"},
		"two keys":                  {set: map[string]any{"a": expression, "b": expression}, want: true},
		"nested in a list":          {set: map[string]any{"l": []any{map[string]any{"a": expression, "b": expression}}}, want: true},
	} {
		t.Run(name, func(t *testing.T) {
			task := &model.SetTask{Set: model.NewObjectOrRuntimeExpr(tc.set)}
			b, err := NewSetTaskBuilder(nil, task, "set", testWorkflow, testEvents, nil)
			require.NoError(t, err)
			fn, err := b.Build()
			require.NoError(t, err)

			var s testsuite.WorkflowTestSuite
			env := s.NewTestWorkflowEnvironment()
			asked := false
			env.OnGetVersion(mapOrderVersionChangeID, workflow.DefaultVersion, workflow.Version(mapOrderVersion)).
				Return(func(string, workflow.Version, workflow.Version) workflow.Version {
					asked = true
					return mapOrderVersion
				}).Maybe()
			env.ExecuteWorkflow(func(ctx workflow.Context) (any, error) { return fn(ctx, nil, utils.NewState()) })
			require.NoError(t, env.GetWorkflowError())
			assert.Equal(t, tc.want, asked)
		})
	}
}

func TestForTaskVisitsObjectInKeyOrder(t *testing.T) {
	object := map[string]any{}
	for i := range 12 {
		object[fmt.Sprintf("key-%02d", i)] = i
	}

	for name, tc := range map[string]struct {
		version workflow.Version
		sorted  bool
	}{
		"new execution":                    {version: mapOrderVersion, sorted: true},
		"execution from before the change": {version: workflow.DefaultVersion},
	} {
		t.Run(name, func(t *testing.T) {
			var visited []string
			b := &ForTaskBuilder{
				builder: builder[*model.ForTask]{
					doc: testWorkflow, eventEmitter: testEvents, name: "for-object",
					task: &model.ForTask{For: model.ForTaskConfiguration{In: testConstForRefDataItems}, Do: &model.TaskList{}},
				},
				childWorkflowName: "for-object-child",
			}
			fn, err := b.exec()
			require.NoError(t, err)

			var s testsuite.WorkflowTestSuite
			env := s.NewTestWorkflowEnvironment()
			env.RegisterWorkflowWithOptions(func(_ workflow.Context, _ any, st *utils.State) (forChildResult, error) {
				visited = append(visited, st.Data["index"].(string))
				return forChildResult{}, nil
			}, workflow.RegisterOptions{Name: b.childWorkflowName})
			env.OnGetVersion(mapOrderVersionChangeID, workflow.DefaultVersion, workflow.Version(mapOrderVersion)).Return(tc.version)
			state := utils.NewState()
			state.AddData(map[string]any{testConstItems: object})
			env.ExecuteWorkflow(func(ctx workflow.Context) (any, error) { return fn(ctx, nil, state) })
			require.NoError(t, env.GetWorkflowError())

			assert.Len(t, visited, len(object))
			assert.Equal(t, tc.sorted, slices.IsSorted(visited), "%v", visited)
		})
	}
}
