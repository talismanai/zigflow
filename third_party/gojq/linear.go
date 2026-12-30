package gojq

import (
	"strings"
	"unicode/utf8"
)

// This file is not part of gojq. It replaces the slices that builtin.jq took
// from the start of the text for every match. See PATCH.md.

// linearFuncs are the helpers of builtin.jq. Queries cannot call them.
var linearFuncs = map[string]function{
	"_ranges":      argFunc1(funcRanges),
	"_sub":         argFunc0(funcSubstitution),
	"_sub_match":   argFunc2(funcSubstitutionMatch),
	"_sub_add":     argFunc1(funcSubstitutionAdd),
	"_sub_outputs": argFunc0(funcSubstitutionOutputs),
	"_sub_text":    argFunc0(funcSubstitutionText),
}

// cutRunes cuts s after n characters.
func cutRunes(s string, n int) (before, after string) {
	var i int
	for ; n > 0 && i < len(s); n-- {
		_, size := utf8.DecodeRuneInString(s[i:])
		i += size
	}
	return s[:i], s[i:]
}

// textRange is an index of a string that already holds the indexed text.
type textRange struct {
	start, end, next any
	text             string
}

// path returns the index that v0.12.19 reported, including its unused key.
func (r *textRange) path() any {
	return map[string]any{"start": r.start, "end": r.end, "next": r.next}
}

// funcRanges returns the ranges of the string between the matches.
func funcRanges(v, x any) any {
	rest, matches := v.(string), x.([]any)
	ranges := make([]any, 0, len(matches)+1)
	var start any
	var next int
	for _, m := range matches {
		m := m.(map[string]any)
		offset, length := m["offset"].(int), m["length"].(int)
		var text string
		text, rest = cutRunes(rest, offset-next)
		_, rest = cutRunes(rest, length)
		next = offset + length
		ranges = append(ranges, &textRange{start, offset, next, text})
		start = next
	}
	return append(ranges, &textRange{start, nil, nil, rest})
}

// substitution builds the outputs of sub, one for each value of the replacement.
type substitution struct {
	text    any
	before  string // text between the previous match and the current one
	after   string // text after the current match
	next    int    // position of after
	current int    // output that receives the next value
	outputs []*strings.Builder
}

// state returns the value that v0.12.19 named when sub was used as a path. It
// only got that far when there was no match.
func (s *substitution) state() any {
	return map[string]any{"s": s.text, "r": []any{}}
}

// funcSubstitution accepts any value: match rejects what is not a string.
func funcSubstitution(v any) any {
	s, _ := v.(string)
	return &substitution{text: v, after: s}
}

func funcSubstitutionMatch(v, offset, length any) any {
	s, o, l := v.(*substitution), offset.(int), length.(int)
	s.before, s.after = cutRunes(s.after, o-s.next)
	_, s.after = cutRunes(s.after, l)
	s.next, s.current = o+l, 0
	return s
}

func funcSubstitutionAdd(v, x any) any {
	s := v.(*substitution)
	w := funcOpAdd(nil, s.before, x)
	text, ok := w.(string)
	if !ok {
		return w
	}
	if s.current == len(s.outputs) {
		s.outputs = append(s.outputs, new(strings.Builder))
	}
	s.outputs[s.current].WriteString(text)
	s.current++
	return s
}

func funcSubstitutionOutputs(v any) any {
	s := v.(*substitution)
	outputs := make([]any, len(s.outputs))
	for i, o := range s.outputs {
		outputs[i] = o.String() + s.after
	}
	return outputs
}

func funcSubstitutionText(v any) any {
	return v.(*substitution).text
}
