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
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/fsnotify/fsnotify"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
)

func TestIncrementalReload(t *testing.T) {
	original := newWorker
	t.Cleanup(func() { newWorker = original })
	fail := false
	starts, stops := 0, 0
	newWorker = func(_ client.Client, _ string, _ worker.Options) worker.Worker {
		return &catalogueTestWorker{start: func() error {
			starts++
			if fail {
				return errors.New("start failed")
			}
			return nil
		}, stop: func() { stops++ }}
	}
	opts := &runOptions{Watch: true, WatchIncremental: true, DirectoryPath: t.TempDir(), DirectoryGlob: testDirectoryGlob}
	a := writeTempWorkflow(t, opts.DirectoryPath, "queue", "first")
	b := writeTempWorkflow(t, opts.DirectoryPath, "queue", "second")
	regs, err := prepareRegistrations(opts)
	require.NoError(t, err)
	initial, err := buildWorkersByTaskQueue(nil, regs, nil, opts)
	require.NoError(t, err)
	started, err := startAllWorkers(initial)
	require.NoError(t, err)
	current := &workerGeneration{workers: started}
	defer func() { stopWorkers(current.workers) }()
	slots := current.workers[0].(*catalogueWorker).files
	beforeA, beforeB := slots[a].Load(), slots[b].Load()
	reload := func() {
		t.Helper()
		current, err = reloadIncremental(nil, opts, nil, current)
		require.NoError(t, err)
	}
	reload()
	require.Same(t, beforeA, slots[a].Load())
	require.Same(t, beforeB, slots[b].Load())
	save := func(path, data string) {
		t.Helper()
		require.NoError(t, os.WriteFile(path, []byte(data), 0o600))
	}
	save(a, "document: [")
	save(b, strings.Replace(minimalWorkflowYAML("queue", "second"), "set: {}", "set: true", 1))
	duplicate := filepath.Join(opts.DirectoryPath, "aaa.yaml")
	save(duplicate, minimalWorkflowYAML("queue", "first"))
	reload()
	require.Same(t, beforeA, slots[a].Load())
	require.NotSame(t, beforeB, slots[b].Load())
	require.Equal(t, 1, starts)
	require.Zero(t, stops)
	require.NoError(t, os.Remove(duplicate))
	save(a, minimalWorkflowYAML("queue", "first")+"\n")
	reload()
	updated := slots[a].Load()
	require.NotSame(t, beforeA, updated)
	newFile := writeTempWorkflow(t, opts.DirectoryPath, "another", "new")
	save(a, minimalWorkflowYAML("queue", "first")+"\n\n")
	fail = true
	previous := current
	current, err = reloadIncremental(nil, opts, nil, current)
	require.Error(t, err)
	require.Same(t, previous, current)
	require.Same(t, updated, slots[a].Load(), "failed replacement cannot publish a pending edit")
	fail = false
	cached := slots[b].Load()
	reload()
	require.Len(t, current.workers, 2)
	require.Nil(t, slots[b].Load())
	require.Same(t, cached, current.workers[1].(*catalogueWorker).files[b].Load())
	require.NoError(t, os.Remove(newFile))
	require.NoError(t, os.Remove(a))
	reload()
	require.Len(t, current.workers, 1)
	files := current.workers[0].(*catalogueWorker).files
	require.Len(t, files, 1)
	require.Same(t, cached, files[b].Load())
	save(a, minimalWorkflowYAML("queue", "second"))
	save(b, minimalWorkflowYAML("queue", "first"))
	reload()
	files = current.workers[0].(*catalogueWorker).files
	require.Equal(t, "second", files[a].Load().WorkflowType)
	require.Equal(t, "first", files[b].Load().WorkflowType)
	save(a, minimalWorkflowYAML("queue", "first"))
	save(b, minimalWorkflowYAML("queue", "second"))
	reload()
	files = current.workers[0].(*catalogueWorker).files
	require.Equal(t, "first", files[a].Load().WorkflowType)
	require.Equal(t, "second", files[b].Load().WorkflowType)
}

func TestIncrementalRequiresWatch(t *testing.T) {
	require.ErrorContains(t, runRunCmd(t.Context(), &runOptions{WatchIncremental: true}), "--watch-incremental requires --watch")
}

func TestIncrementalMultipleDoWorkflows(t *testing.T) {
	data := []byte(`document:
  dsl: 1.0.0
  taskQueue: queue
  workflowType: multiple-workflows
  version: 0.0.1
do:
  - first:
      do:
        - a:
            set:
              ok: true
  - second:
      do:
        - b:
            set:
              ok: false
`)
	reg, err := compileCandidate("multi.yaml", data, &runOptions{}, nil, newTestValidator(t))
	require.NoError(t, err)
	require.Contains(t, reg.compiled.handlers, handlerKey{name: "first"})
	require.Contains(t, reg.compiled.handlers, handlerKey{name: "second"})
}

func TestIncrementalWatchRefreshAndRetry(t *testing.T) {
	dir := t.TempDir()
	file := writeTempWorkflow(t, dir, "queue", "watch")
	opts := &runOptions{WatchIncremental: true, DirectoryPath: dir + string(os.PathSeparator), DirectoryGlob: testDirectoryGlob}
	watcher, err := fsnotify.NewWatcher()
	require.NoError(t, err)
	defer func() { require.NoError(t, watcher.Close()) }()
	require.NoError(t, refreshWatcher(watcher, opts))
	require.Contains(t, watcher.WatchList(), filepath.Clean(dir))
	require.NoError(t, os.Remove(file))
	changed := map[string]struct{}{file: {}}
	current := &workerGeneration{}
	next, pending := handleDebounce(watcher, nil, opts, nil, changed, current)
	require.Same(t, current, next)
	require.Contains(t, pending, file)
}
