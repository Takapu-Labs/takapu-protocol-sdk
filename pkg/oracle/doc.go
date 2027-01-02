// Package oracle encodes and signs Takapu Oracle pair maps and price slots
// without network access, clocks or private-key storage.
//
// The Oracle stores one signed price per pair. A pair map places each pair in a
// slot of up to eight pairs; a price update rewrites whole slots, each with one
// shared signed block. The protocol applies a stored price on top of the maker's
// signed frame by replacing the frame's base tick, so an Oracle price has the
// same meaning as the base tick of a frame: the reference tick that the
// frame's bid and ask levels are offsets from.
//
// Slots are updated in fixed groups. A group is one quote stream at the
// relayer: a newer update replaces the pending older one of the same stream.
// A slot belongs to exactly one group and a group is always updated as a
// whole. By default every slot is its own group; PairMap.WithGroups declares
// slots that are updated together in one transaction.
//
// Reading the pair map and submitting it on-chain lives in package protocol;
// sending price updates lives in package maker; package accounts manages the
// accounts that pay for them.
package oracle
