package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"slices"
	"strings"

	"github.com/Takapu-Labs/takapu-protocol-sdk/v2/pkg/oracle"
)

// Render only on explicit preview, using a single consistent map snapshot.
func previewMap(ctx context.Context, c *oracle.Client, plans []oracle.PairPlan) error {
	snap, err := c.PairMapSnapshot(ctx)
	if err != nil {
		return errors.New("cannot read Pair Map snapshot")
	}
	layout, err := oracle.PlanSlots(snap.IDs, snap.Locations, plans)
	if err != nil {
		return err
	}
	ids, loc, err := layout.Encode()
	if err != nil {
		return err
	}
	summary, changed := planSummary(snap.IDs, snap.Locations, plans, ids, loc)
	log.Printf("Pair Map base=%s changed=%t", snap.Hash, changed)
	log.Print(summary)
	return nil
}

// planSummary compares encoded locations and flags slots that mix groups.
func planSummary(ids []uint32, loc []uint16, plans []oracle.PairPlan, wanted []uint32, positions []uint16) (string, bool) {
	old := map[uint32]uint16{}
	for i, id := range ids {
		old[id] = loc[i]
	}
	groups := map[uint32]string{}
	for _, p := range plans {
		groups[p.ID] = p.GroupName()
	}
	bySlot := map[uint8][]string{}
	var added, moved, unchanged, warnings int
	var out strings.Builder
	for i, id := range wanted {
		slot, pos := uint8(positions[i]>>8), uint8(positions[i])-1
		if !slices.Contains(bySlot[slot], groups[id]) {
			bySlot[slot] = append(bySlot[slot], groups[id])
		}
		fmt.Fprintf(&out, "pair=%d slot=%d position=%d %s ", id, slot, pos, groups[id])
		switch prev := old[id]; {
		case prev == 0:
			added++
			out.WriteString("added\n")
		case prev != positions[i]:
			moved++
			fmt.Fprintf(&out, "moved from slot=%d position=%d\n", prev>>8, uint8(prev)-1)
		default:
			unchanged++
			out.WriteString("unchanged\n")
		}
		delete(old, id)
	}
	for _, id := range ids {
		if prev := old[id]; prev != 0 {
			fmt.Fprintf(&out, "pair=%d slot=%d position=%d removed\n", id, prev>>8, uint8(prev)-1)
		}
	}
	for i := range 256 {
		if g := bySlot[uint8(i)]; len(g) > 1 {
			slices.Sort(g)
			warnings++
			fmt.Fprintf(&out, "warning: slot=%d mixed groups: %s\n", i, strings.Join(g, ", "))
		}
	}
	fmt.Fprintf(&out, "added=%d removed=%d moved=%d unchanged=%d warnings=%d", added, len(old), moved, unchanged, warnings)
	return out.String(), added+moved+len(old) > 0
}
