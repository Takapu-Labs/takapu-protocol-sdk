package main

import (
	"strings"
	"testing"

	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/oracle"
)

func TestPlanSummary(t *testing.T) {
	out, changed := planSummary([]uint32{1, 2, 3}, []uint16{1, 257, 258}, []oracle.PairPlan{{ID: 1, Group: "a"}, {ID: 2, Group: "b"}, {ID: 4, Group: "a"}}, []uint32{1, 2, 4}, []uint16{1, 2, 3})
	if !changed {
		t.Fatal("missed changed locations")
	}
	if _, changed := planSummary([]uint32{2, 1}, []uint16{2, 1}, nil, []uint32{1, 2}, []uint16{1, 2}); changed {
		t.Fatal("array reorder changed plan")
	}
	for _, want := range []string{"moved from slot=1 position=0", "pair=3 slot=1 position=1 removed", "slot=0 mixed groups: group:a, group:b", "added=1 removed=1 moved=1 unchanged=1 warnings=1"} {
		if !strings.Contains(out, want) {
			t.Fatal(out)
		}
	}
}
