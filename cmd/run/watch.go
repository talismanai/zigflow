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
	"context"
	"fmt"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/fsnotify/fsnotify"
	"github.com/rs/zerolog/log"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
)

// newStoppedTimer creates a timer and immediately stops it, draining any
// pending tick. Use timer.Reset(d) to arm it for the first time.
func newStoppedTimer(d time.Duration) *time.Timer {
	t := time.NewTimer(d)
	if !t.Stop() {
		<-t.C
	}
	return t
}

// resetDebounce safely stops t and resets it to d, draining any pending tick
// so the timer fires exactly once after d has elapsed.
func resetDebounce(t *time.Timer, d time.Duration) {
	if !t.Stop() {
		select {
		case <-t.C:
		default:
		}
	}
	t.Reset(d)
}

// isWatchableEvent reports whether the fsnotify event should trigger a reload.
// Write covers in-place saves; Create and Rename cover atomic editor patterns
// such as vim's rename-over-original approach.
func isWatchableEvent(e fsnotify.Event) bool {
	return e.Has(fsnotify.Write) || e.Has(fsnotify.Create) || e.Has(fsnotify.Rename)
}

// handleDebounce executes a reload cycle after the debounce timer fires.
// It logs the changed files, attempts to rebuild workers, swaps them on success,
// and always refreshes the watcher to recover inodes lost by rename-style saves.
// Pending changes are returned only when incremental mode needs a retry.
// Failed replacements leave the current generation running.
func handleDebounce(
	watcher *fsnotify.Watcher,
	temporalClient client.Client,
	opts *runOptions,
	envvars map[string]any,
	changedFiles map[string]struct{},
	current *workerGeneration,
) (nextWorkers *workerGeneration, remainingChanges map[string]struct{}) {
	if len(changedFiles) == 0 {
		return current, changedFiles
	}

	names := make([]string, 0, len(changedFiles))
	for f := range changedFiles {
		names = append(names, filepath.Base(f))
	}
	sort.Strings(names)
	log.Warn().Str("files", strings.Join(names, ", ")).Msg("Watch: reloading workers")

	var loadErr error
	if opts.WatchIncremental {
		current, loadErr = reloadIncremental(temporalClient, opts, envvars, current)
	} else {
		var registrations []*workflowRegistration
		registrations, loadErr = prepareRegistrations(opts)
		if loadErr == nil {
			current, loadErr = replaceWorkers(temporalClient, opts, envvars, current, registrations)
		}
	}
	if loadErr != nil {
		log.Error().Err(loadErr).Msg("Watch: reload failed, previous catalogue remains active")
	} else {
		log.Info().Int("count", len(current.workers)).Msg("Watch: workers reloaded successfully")
	}
	refreshErr := refreshWatcher(watcher, opts)
	if refreshErr != nil {
		log.Error().Err(refreshErr).Msg("Watch: failed to refresh file watches")
	}
	if opts.WatchIncremental && (loadErr != nil || refreshErr != nil) {
		return current, changedFiles
	}
	return current, make(map[string]struct{})
}

// refreshWatcher removes all currently watched paths and re-adds the resolved
// workflow files. This is called after every debounce-triggered reload (whether
// it succeeded or failed) to recover watches that were lost because an editor
// replaced a file via a temp-file rename, which causes fsnotify to silently
// drop the watch on the original inode.
//
// Refresh is two-phase: all target files are added first (fsnotify.Add is
// idempotent for already-watched paths), and stale paths are only removed after
// every add succeeds. This means a failed add leaves the previous watch set
// intact rather than leaving watch mode partially disabled.
func refreshWatcher(w *fsnotify.Watcher, opts *runOptions) error {
	// Discover files first. If discovery fails, leave the watcher unchanged so
	// subsequent events can still be received.
	files, err := discoverWorkflowFiles(opts)
	if err != nil {
		return err
	}

	// Phase 1: add all target files. fsnotify.Add is idempotent for paths that
	// are already watched, so this also refreshes inodes lost by rename-style
	// saves. On any failure, return before touching the existing watch list.
	files = watchPaths(files, opts)
	target := make(map[string]struct{}, len(files))
	for _, f := range files {
		target[f] = struct{}{}
		if err := w.Add(f); err != nil {
			return fmt.Errorf("watch: re-add %s: %w", f, err)
		}
	}

	// Phase 2: remove paths that are no longer in the target set.
	for _, p := range w.WatchList() {
		if _, ok := target[p]; !ok {
			_ = w.Remove(p)
		}
	}
	return nil
}

// Observe new files and atomic replacements even before they have file watches.
// Retain individual watches as some platforms only report writes on the file.
func watchPaths(files []string, opts *runOptions) []string {
	if !opts.WatchIncremental {
		return files
	}
	dirs := make(map[string]struct{})
	if opts.DirectoryPath != "" {
		dirs[filepath.Clean(opts.DirectoryPath)] = struct{}{}
	}
	for _, file := range files {
		dirs[filepath.Dir(file)] = struct{}{}
	}
	for dir := range dirs {
		files = append(files, dir)
	}
	return files
}

func openWorkflowWatcher(files []string, opts *runOptions) (*fsnotify.Watcher, error) {
	watcher, err := fsnotify.NewWatcher()
	if err != nil {
		return nil, fmt.Errorf("watch: create watcher: %w", err)
	}
	for _, f := range watchPaths(files, opts) {
		if err := watcher.Add(f); err != nil {
			_ = watcher.Close()
			return nil, fmt.Errorf("watch: add %s: %w", f, err)
		}
	}
	return watcher, nil
}

func noteFileEvent(event fsnotify.Event, opts *runOptions, changed map[string]struct{}, debounce *time.Timer) {
	if isWatchableEvent(event) || (opts.WatchIncremental && event.Has(fsnotify.Remove)) {
		changed[event.Name] = struct{}{}
		log.Debug().Str("file", event.Name).Str("op", event.Op.String()).Msg("Watch: file change detected, debouncing")
		resetDebounce(debounce, opts.WatchDebounce)
	}
}

// runWatchMode watches files for changes and reloads workers on each change.
// It blocks until ctx is cancelled or an interrupt signal is received.
// Invalid replacements and startup failures leave existing workers running.
func runWatchMode(
	ctx context.Context,
	files []string,
	temporalClient client.Client,
	opts *runOptions,
	envvars map[string]any,
	current *workerGeneration,
) error {
	defer func() {
		if current != nil {
			stopWorkerList(current.workers)
		}
	}()
	watcher, err := openWorkflowWatcher(files, opts)
	if err != nil {
		return err
	}
	defer func() { _ = watcher.Close() }()
	log.Info().
		Int("count", len(files)).
		Dur("debounce", opts.WatchDebounce).
		Msg("Watch: watching workflow files for changes")

	debounce := newStoppedTimer(opts.WatchDebounce)
	defer debounce.Stop()

	// List of changed files - use map to autodedupe
	changedFiles := make(map[string]struct{})

	if opts.WatchIncremental {
		// Reconcile saves between the startup snapshot and attaching watches.
		changedFiles["startup"] = struct{}{}
		resetDebounce(debounce, opts.WatchDebounce)
	}
	interrupt := worker.InterruptCh()
	for {
		if ctx.Err() != nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return nil
		case <-interrupt:
			log.Info().Msg("Watch: received interrupt signal")
			return nil
		case event, ok := <-watcher.Events:
			if !ok {
				return nil
			}
			noteFileEvent(event, opts, changedFiles, debounce)
		case watchErr, ok := <-watcher.Errors:
			if !ok {
				return nil
			}
			log.Error().Err(watchErr).Msg("Watch: watcher error")
			if opts.WatchIncremental {
				changedFiles["rescan"] = struct{}{}
				resetDebounce(debounce, opts.WatchDebounce)
			}
		case <-debounce.C:
			current, changedFiles = handleDebounce(watcher, temporalClient, opts, envvars, changedFiles, current)
			// A conditional poll may never touch this revision again. Retry
			// transient failures even when no further file events arrive.
			if len(changedFiles) > 0 {
				resetDebounce(debounce, max(opts.WatchDebounce, 5*time.Second))
			}
		}
	}
}
