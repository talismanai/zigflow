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

package run

import (
	"fmt"
	"reflect"
	"strings"
	"sync/atomic"

	"github.com/zigflow/zigflow/pkg/zigflow/tasks"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
)

// Compile one file in isolation. DSL builders register generated child workflows
// and per-task activities as well as the root. Never mutate a live SDK registry.
type recordingWorker struct {
	worker.Worker
	handlers map[handlerKey]*recordedHandler
}

type recordedHandler struct {
	fn              reflect.Value
	workflowOptions workflow.RegisterOptions
	activityOptions activity.RegisterOptions
}

type handlerKey struct {
	name     string
	activity bool
}

func (r *recordingWorker) record(key handlerKey, handler *recordedHandler) {
	if key.name == "" || strings.HasPrefix(key.name, "__temporal_") {
		panic(fmt.Sprintf("invalid registration name %q", key.name))
	}
	if _, exists := r.handlers[key]; exists {
		panic(fmt.Sprintf("duplicate registration %q", key.name))
	}
	r.handlers[key] = handler
}

func (r *recordingWorker) RegisterWorkflowWithOptions(fn any, opts workflow.RegisterOptions) {
	r.record(handlerKey{name: opts.Name}, &recordedHandler{fn: reflect.ValueOf(fn), workflowOptions: opts})
}

func (r *recordingWorker) RegisterActivityWithOptions(fn any, opts activity.RegisterOptions) {
	r.record(handlerKey{name: opts.Name, activity: true}, &recordedHandler{fn: reflect.ValueOf(fn), activityOptions: opts})
}

func recordFile(reg *workflowRegistration, envvars map[string]any, opts *runOptions) error {
	recorder := &recordingWorker{handlers: make(map[handlerKey]*recordedHandler)}
	defer tasks.ForgetWorkerActivities(recorder)
	if err := compileWorkflow(recorder, reg, envvars, opts); err != nil {
		return err
	}
	// Top-level do blocks can register several names instead of workflowType.
	for key := range recorder.handlers {
		if !key.activity {
			reg.compiled = recorder
			return nil
		}
	}
	return fmt.Errorf("missing workflow registration for %q", reg.WorkflowType)
}

// A registry can outlive its worker in the SDK sticky cache. Each forwarding
// function captures only a slot and a key. A single store publishes the root,
// generated children and activities together. A suspended call retains its own
// function, never the entire worker or the next revision.
type fileSlot struct {
	atomic.Pointer[workflowRegistration]
}

func (s *fileSlot) forward(key handlerKey, signature reflect.Type) any {
	return reflect.MakeFunc(signature, func(args []reflect.Value) []reflect.Value {
		reg := s.Load()
		if reg == nil {
			panic("Zigflow handler entered after its worker retired")
		}
		return reg.compiled.handlers[key].fn.Call(args)
	}).Interface()
}

func (s *fileSlot) compatible(next *workflowRegistration) bool {
	previous := s.Load()
	if previous.TaskQueue != next.TaskQueue || len(previous.compiled.handlers) != len(next.compiled.handlers) {
		return false
	}
	for key, handler := range next.compiled.handlers {
		old, ok := previous.compiled.handlers[key]
		if !ok || old.fn.Type() != handler.fn.Type() ||
			old.workflowOptions != handler.workflowOptions || old.activityOptions != handler.activityOptions {
			return false
		}
	}
	return true
}

// installFile runs only while constructing a fresh worker. A registration
// rejected by the SDK must discard that generation, not kill the watch loop.
func installFile(w *catalogueWorker, reg *workflowRegistration, envvars map[string]any, opts *runOptions) (err error) {
	defer func() {
		if cause := recover(); cause != nil {
			err = fmt.Errorf("register %s: %v", reg.SourceFile, cause)
		}
	}()
	if reg.compiled == nil {
		if err := recordFile(reg, envvars, opts); err != nil {
			return err
		}
	}
	slot := &fileSlot{}
	slot.Store(reg)
	if w.files == nil {
		w.files = make(map[string]*fileSlot)
	}
	w.files[reg.SourceFile] = slot
	for key, handler := range reg.compiled.handlers {
		forward := slot.forward(key, handler.fn.Type())
		if key.activity {
			w.RegisterActivityWithOptions(forward, handler.activityOptions)
		} else {
			w.Worker.RegisterWorkflowWithOptions(forward, handler.workflowOptions)
		}
	}
	return nil
}
