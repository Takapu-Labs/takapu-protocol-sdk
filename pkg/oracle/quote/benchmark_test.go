package quote

import "testing"

func BenchmarkWholeSlot(b *testing.B) {
	layout := Layout{2: {1, 2, 3, 4, 5, 6, 7, 8}}
	ticks := map[uint32]uint32{1: 1, 2: 2, 3: 3, 4: 4, 5: 5, 6: 6, 7: 7, 8: 0xffffff}
	b.ReportAllocs()
	for b.Loop() {
		word, err := layout.Pack(2, 123, ticks)
		if err != nil {
			b.Fatal(err)
		}
		if _, _, _, err = Unpack(word); err != nil {
			b.Fatal(err)
		}
	}
}
