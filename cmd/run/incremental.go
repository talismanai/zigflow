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
	"crypto/sha256"
	"fmt"
	"maps"
	"os"
	"path/filepath"

	"github.com/rs/zerolog/log"
	"github.com/zigflow/zigflow/pkg/utils"
	"go.temporal.io/sdk/client"
)

type registrationKey struct {
	queue   string
	handler handlerKey
}

// Resolve the final set, so two files may exchange names in one save. Preserve
// an incumbent on collision. Restoring an old name can invalidate another
// candidate, so repeat until stable. Each pass drops at least one edit.
func resolveConflicts(next map[string]*workflowRegistration, active map[string]*fileSlot) {
	for {
		owners := make(map[registrationKey]string)
		rejected := make(map[string]registrationKey)
		for path, reg := range next {
			for key := range reg.compiled.handlers {
				id := registrationKey{reg.TaskQueue, key}
				owner, exists := owners[id]
				if !exists {
					owners[id] = path
					continue
				}
				for _, file := range []string{owner, path} {
					if !owns(active[file], id) {
						rejected[file] = id
					}
				}
			}
		}
		if len(rejected) == 0 {
			return
		}
		for path, id := range rejected {
			log.Error().Str("file", path).Str("queue", id.queue).Str("name", id.handler.name).Msg("Watch: duplicate registration")
			if slot := active[path]; slot != nil {
				next[path] = slot.Load()
			} else {
				delete(next, path)
			}
		}
	}
}

func owns(slot *fileSlot, id registrationKey) bool {
	if slot == nil || slot.Load().TaskQueue != id.queue {
		return false
	}
	_, ok := slot.Load().compiled.handlers[id.handler]
	return ok
}

func compileCandidate(
	path string,
	data []byte,
	opts *runOptions,
	envvars map[string]any,
	validator *utils.Validator,
) (_ *workflowRegistration, err error) {
	defer func() {
		if cause := recover(); cause != nil {
			err = fmt.Errorf("invalid workflow: %v", cause)
		}
	}()
	reg, err := loadWorkflow(path, data, opts.CloudEventsConfig, validator, opts.Validate)
	if err != nil {
		return nil, err
	}
	if err := recordFile(reg, envvars, opts); err != nil {
		return nil, err
	}
	return reg, nil
}

func stageFiles(
	files []string,
	active map[string]*fileSlot,
	opts *runOptions,
	envvars map[string]any,
) (map[string]*workflowRegistration, error) {
	validator, err := utils.NewValidator()
	if err != nil {
		return nil, err
	}
	next := make(map[string]*workflowRegistration, len(files))
	for _, path := range files {
		data, err := os.ReadFile(filepath.Clean(path))
		if err != nil {
			return nil, err
		}
		slot := active[path]
		// External CloudEvents configuration is another input to every file.
		// Conservatively recompile all handlers when it is in use.
		if slot != nil && opts.CloudEventsConfig == "" && slot.Load().digest == sha256.Sum256(data) {
			next[path] = slot.Load()
			continue
		}
		reg, err := compileCandidate(path, data, opts, envvars, validator)
		if err != nil {
			log.Error().Err(err).Str("file", path).Bool("retained", slot != nil).Msg("Watch: rejected workflow file")
			if slot != nil {
				next[path] = slot.Load()
			}
			continue
		}
		next[path] = reg
	}
	resolveConflicts(next, active)
	if len(next) == 0 {
		return nil, fmt.Errorf("no valid workflows to install")
	}
	return next, nil
}

// Only the watch loop writes slots. Readers are SDK goroutines that may be
// suspended across reloads. Never publish a partial replacement on start error.
func reloadIncremental(tc client.Client, opts *runOptions, envvars map[string]any, current *workerGeneration) (*workerGeneration, error) {
	files, err := discoverWorkflowFiles(opts)
	if err != nil {
		return current, err
	}
	active := make(map[string]*fileSlot)
	for _, w := range current.workers {
		maps.Copy(active, w.(*catalogueWorker).files)
	}
	staged, err := stageFiles(files, active, opts, envvars)
	if err != nil {
		return current, err
	}
	next := make([]*workflowRegistration, 0, len(staged))
	updates := make(map[*fileSlot]*workflowRegistration)
	replace := len(staged) != len(active)
	for _, path := range files {
		reg := staged[path]
		if reg == nil {
			continue
		}
		next = append(next, reg)
		slot := active[path]
		switch {
		case slot == nil:
			replace = true
		case slot.Load() == reg:
			continue
		case !slot.compatible(reg):
			replace = true
		default:
			updates[slot] = reg
		}
	}
	if replace {
		return replaceWorkers(tc, opts, envvars, current, next)
	}
	for slot, reg := range updates {
		slot.Store(reg)
	}
	log.Info().Int("updated", len(updates)).Int("files", len(next)).Msg("Watch: incremental reload complete")
	return current, nil
}
