//go:build unix

package main

import (
	"context"
	"errors"
	"io"
	"os"

	"golang.org/x/sys/unix"
)

// An inherited terminal or pipe can block in read(2) even after File.Close.
// Wait for readability before reading. This process is the sole stdin reader.
// Leave the parent's shared file flags intact.
type consoleInput struct {
	ctx  context.Context
	file *os.File
}

// commandInput keeps signal cancellation effective while waiting for console
// input.
func commandInput(ctx context.Context, f *os.File) io.Reader {
	return consoleInput{ctx, f}
}

// Read checks cancellation between polls and retries interrupted system calls.
func (in consoleInput) Read(p []byte) (int, error) {
	fds := []unix.PollFd{{Fd: int32(in.file.Fd()), Events: unix.POLLIN}}
	for in.ctx.Err() == nil {
		n, err := unix.Poll(fds, 100)
		if errors.Is(err, unix.EINTR) {
			continue
		}
		if err != nil {
			return 0, err
		}
		if n > 0 {
			return in.file.Read(p)
		}
	}
	return 0, in.ctx.Err()
}
