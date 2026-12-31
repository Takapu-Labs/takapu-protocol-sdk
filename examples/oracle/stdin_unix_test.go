//go:build unix

package main

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"
)

func TestInterruptCommandInputWithOpenWriter(t *testing.T) {
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	defer r.Close()
	// Fd puts the descriptor into the blocking mode inherited by a CLI.
	_ = r.Fd()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	input := commandInput(ctx, r)
	done := make(chan error, 1)
	first := make(chan struct{})
	go func() {
		var b [1]byte
		if _, err := input.Read(b[:]); err != nil {
			done <- err
			return
		}
		close(first)
		_, err := input.Read(b[:])
		done <- err
	}()
	if _, err := w.Write([]byte("x")); err != nil {
		t.Fatal(err)
	}
	select {
	case <-first:
	case err := <-done:
		t.Fatalf("first read: %v", err)
	case <-time.After(time.Second):
		t.Fatal("missing input")
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("stdin held shutdown open")
	}
}
