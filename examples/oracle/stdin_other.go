//go:build !unix

package main

import (
	"context"
	"io"
	"os"
)

// commandInput uses the file directly on systems without Unix poll.
func commandInput(_ context.Context, f *os.File) io.Reader { return f }
