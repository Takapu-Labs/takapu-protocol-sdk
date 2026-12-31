package quote

import (
	"maps"
	"slices"
	"testing"

	"github.com/ethereum/go-ethereum/common"
)

func TestIncrementalPlan(t *testing.T) {
	ids := []uint32{2, 3, 4, 5}
	loc := []uint16{1, 2, 3, 257}
	// Remove 3, fill its hole, add an earlier group and pin a new pair.
	slot, pos := uint8(9), uint8(7)
	desired := []PairPlan{{ID: 5, Group: "ETH"}, {ID: 2, Group: "BTC"}, {ID: 4, Group: "BTC"}, {ID: 6, Group: "BTC"}, {ID: 1, Group: "ADA"}, {ID: 7, Slot: &slot, Position: &pos}}
	want := Layout{0: {2, 6, 4}, 1: {5}, 2: {1}, 9: {7: 7}}
	got, err := PlanSlots(ids, loc, desired)
	if err != nil || !maps.Equal(got, want) {
		t.Fatal(got, err)
	}
	ids, loc, err = got.Encode()
	if err != nil {
		t.Fatal(err)
	}
	slices.Reverse(desired)
	got, err = PlanSlots(ids, loc, desired)
	if err != nil || !maps.Equal(got, want) {
		t.Fatal(got, err)
	}
	slot, pos = 0, 0
	if _, err = PlanSlots(ids, loc, desired); err == nil {
		t.Fatal("silently displaced existing pair")
	}
}

func TestPlanCapacityAndAddressGroups(t *testing.T) {
	desired := []PairPlan{{ID: 10, Base: common.Address{2}}}
	for id := uint32(9); id > 0; id-- {
		desired = append(desired, PairPlan{ID: id, Base: common.Address{1}})
	}
	got, err := PlanSlots(nil, nil, desired)
	want := Layout{0: {1, 2, 3, 4, 5, 6, 7, 8}, 1: {9}, 2: {10}}
	if err != nil || !maps.Equal(got, want) {
		t.Fatal(got, err)
	}
	if _, err = PlanSlots(nil, nil, append(desired, desired[0])); err == nil {
		t.Fatal("duplicate pair")
	}
}
