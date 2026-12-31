// Package execution shares Oracle RPC reads and verifies chain history.
package execution

import (
	"cmp"
	"context"
	"errors"

	"golang.org/x/sync/singleflight"
)

// ErrNonceChanged means a successful nonce read disagreed with the lease.
// An unavailable node provides no such evidence against a specific payer.
var ErrNonceChanged = errors.New("gas nonce changed during signing")

// PreviewHeight identifies a pinned, read-only next-block poll. A zero height joins live reads without advancing a preview.
type PreviewHeight struct{}

// MonitorRevision scopes concurrent account reads to one observed branch.
type MonitorRevision struct{}

// JoinRead shares an in-flight read. Only live callers that joined a failed
// preview can reissue the read, once and within their own deadline.
func JoinRead[T any](ctx context.Context, group *singleflight.Group, key string, read func() (T, error)) (zero T, err error) {
	type observation struct {
		value   T
		preview bool
	}
	height, _ := ctx.Value(PreviewHeight{}).(uint64)
	run := func() (any, error) {
		value, err := read()
		return observation{value, height != 0}, err
	}
	for retry := height == 0; ctx.Err() == nil; retry = false {
		select {
		case <-ctx.Done():
			return zero, ctx.Err()
		case r := <-group.DoChan(key, run):
			v := r.Val.(observation)
			if retry && v.preview && r.Err != nil {
				continue
			}
			return v.value, cmp.Or(ctx.Err(), r.Err)
		}
	}
	return zero, ctx.Err()
}
