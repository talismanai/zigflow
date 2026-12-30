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
	"github.com/serverlessworkflow/sdk-go/v3/model"
	"github.com/zigflow/zigflow/pkg/utils"
	"go.temporal.io/sdk/workflow"
)

// mapOrderVersionChangeID is written into workflow histories. It must never
// change once released.
const mapOrderVersionChangeID = "zigflow.sorted-map-keys"

const mapOrderVersion = 1

// mapKeys returns the order in which a workflow visits a map when each visit
// records a command. Go's order is random, so replay could give a recorded
// value to the wrong key.
//
// An execution that recorded commands in random order keeps the random order. If
// a wrong order makes its replay fail, Temporal retries until the order matches.
// With sorted keys it would fail every time. A Set task's wrong order does not
// fail by itself, so those executions can still mix up values.
func mapKeys(ctx workflow.Context) utils.KeysFunc {
	if workflow.GetVersion(ctx, mapOrderVersionChangeID, workflow.DefaultVersion, mapOrderVersion) == workflow.DefaultVersion {
		return utils.RandomKeys
	}
	return utils.SortedKeys
}

// countExpressions returns how many runtime expressions v contains.
func countExpressions(v any) int {
	count := 0
	switch v := v.(type) {
	case map[string]any:
		for _, child := range v {
			count += countExpressions(child)
		}
	case []any:
		for _, child := range v {
			count += countExpressions(child)
		}
	case string:
		if model.IsStrictExpr(v) {
			count = 1
		}
	}
	return count
}
