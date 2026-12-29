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

package utils

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// largeState returns a state with n documents in every field an expression reads.
func largeState(n int) *State {
	docs := func() map[string]any {
		items := make([]any, n)
		for i := range items {
			items[i] = map[string]any{testKeyName: fmt.Sprint(n - i), testKeyValue: nil, testKeyNested: map[string]any{testKeyItems: []any{i}}}
		}
		return map[string]any{testKeyItems: items, testKeyName: testValPlain}
	}

	s := newState(docs(), docs(), docs(), docs())
	s.Env = docs()
	return s
}

// scramble changes every map and slice reachable from v.
func scramble(v any) {
	switch v := v.(type) {
	case map[string]any:
		for k, child := range v {
			scramble(child)
			v[k] = "scrambled"
		}
	case []any:
		for i, child := range v {
			scramble(child)
			v[i] = "scrambled"
		}
	}
}

func TestEvaluateStringResultIsIndependentOfState(t *testing.T) {
	for _, variable := range []string{"$context", "$data", "$env", "$input", "$output"} {
		for _, filter := range []string{
			".", ".items", ".items[0].nested", "[.items[]]", "{copy: .items}", ".items[1:]", ".items | first",
			"del(.name)", "del(.missing)", "del(.. | nulls)", ".items[0].nested.items[0] = 9", ".items |= map(.name)",
			".items | sort_by(.name)", ".items | group_by(.name)", ".items | map(.nested) | add", ". * {name: 1}",
			".items + []", "to_entries", "walk(.)", "reduce .items[] as $i ({}; .[$i.name] = $i)",
		} {
			expr := fmt.Sprintf("${ %s | %s }", variable, filter)
			t.Run(expr, func(t *testing.T) {
				state := largeState(3)

				result, err := EvaluateString(expr, nil, state)
				require.NoError(t, err)
				assert.Equal(t, largeState(3), state, "evaluating must not change the state")

				scramble(result)
				assert.Equal(t, largeState(3), state, "changing the result must not change the state")
			})
		}
	}
}

func TestEvaluateStringDoesNotCopyState(t *testing.T) {
	allocations := func(documents int) float64 {
		state := largeState(documents)
		return testing.AllocsPerRun(20, func() {
			_, err := EvaluateString("${ $input.name }", nil, state)
			require.NoError(t, err)
		})
	}

	assert.InDelta(t, allocations(1), allocations(1000), 5, "the cost of an expression must not depend on the size of the state")
}
