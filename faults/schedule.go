// Package faults parses compact partition schedules so a run can inject more
// than one fault window without extra flags.
package faults

import (
	"fmt"
	"sort"
	"strconv"
	"strings"
)

// Window isolates IDs for the half-open tick range [Start, End).
type Window struct {
	Start int
	End   int
	IDs   []int
}

// Parse reads a schedule such as "10-20:0,1; 30-45:2". Windows must be
// non-overlapping and ordered by start tick, because applying one replaces the
// network's current partition.
func Parse(spec string) ([]Window, error) {
	spec = strings.TrimSpace(spec)
	if spec == "" {
		return nil, nil
	}
	var out []Window
	for _, raw := range strings.Split(spec, ";") {
		raw = strings.TrimSpace(raw)
		if raw == "" {
			continue
		}
		span, idsRaw, ok := strings.Cut(raw, ":")
		if !ok {
			return nil, fmt.Errorf("window %q: want start-end:ids", raw)
		}
		startRaw, endRaw, ok := strings.Cut(span, "-")
		if !ok {
			return nil, fmt.Errorf("window %q: want start-end:ids", raw)
		}
		start, err := tick(startRaw)
		if err != nil {
			return nil, fmt.Errorf("window %q: %w", raw, err)
		}
		end, err := tick(endRaw)
		if err != nil {
			return nil, fmt.Errorf("window %q: %w", raw, err)
		}
		if start >= end {
			return nil, fmt.Errorf("window %q: start must precede end", raw)
		}
		ids, err := parseIDs(idsRaw)
		if err != nil {
			return nil, fmt.Errorf("window %q: %w", raw, err)
		}
		w := Window{Start: start, End: end, IDs: ids}
		if len(out) > 0 && w.Start < out[len(out)-1].End {
			return nil, fmt.Errorf("window %q overlaps the previous one", raw)
		}
		out = append(out, w)
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].Start < out[j].Start })
	return out, nil
}

func tick(raw string) (int, error) {
	v, err := strconv.Atoi(strings.TrimSpace(raw))
	if err != nil || v < 0 {
		return 0, fmt.Errorf("bad tick %q", raw)
	}
	return v, nil
}

func parseIDs(raw string) ([]int, error) {
	var ids []int
	seen := map[int]bool{}
	for _, f := range strings.Split(raw, ",") {
		f = strings.TrimSpace(f)
		if f == "" {
			continue
		}
		id, err := strconv.Atoi(f)
		if err != nil || id < 0 {
			return nil, fmt.Errorf("bad node id %q", f)
		}
		if seen[id] {
			return nil, fmt.Errorf("node %d listed twice", id)
		}
		seen[id] = true
		ids = append(ids, id)
	}
	if len(ids) == 0 {
		return nil, fmt.Errorf("no node ids")
	}
	return ids, nil
}
