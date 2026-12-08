package main

import (
	"context"
	"errors"
	"io"
	"log"
	"os"
	"sync"
	"time"
)

const (
	logChunkSize      = 64 * 1024
	logFlushInterval  = 2 * time.Second
	logChunkTimeout   = 8 * time.Second
	logFinalDrainWait = 5 * time.Second
)

// startLogStream tails stdout/stderr while the slot runs and pushes bounded
// chunks to the control plane. The returned stop function flushes the tail and
// waits for the goroutines to exit.
func (a *Agent) startLogStream(ctx context.Context, slotID, stdoutPath, stderrPath string) func() {
	streamCtx, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		a.tailLogStream(streamCtx, slotID, "stdout", stdoutPath)
	}()
	go func() {
		defer wg.Done()
		a.tailLogStream(streamCtx, slotID, "stderr", stderrPath)
	}()

	return func() {
		cancel()
		done := make(chan struct{})
		go func() {
			wg.Wait()
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(logFinalDrainWait):
			log.Printf("slot %s: log streamer did not stop in %s", slotID, logFinalDrainWait)
		}
	}
}

func (a *Agent) tailLogStream(ctx context.Context, slotID, stream, path string) {
	var offset int64
	buf := make([]byte, logChunkSize)
	ticker := time.NewTicker(logFlushInterval)
	defer ticker.Stop()

	for {
		n, readErr := readAt(path, offset, buf)
		if n > 0 {
			offset += int64(n)
			a.sendLogChunk(slotID, stream, string(buf[:n]), offset)
			continue // keep draining while data is available
		}
		if readErr != nil && !errors.Is(readErr, io.EOF) {
			// File may not exist yet; wait for the next tick.
			if !os.IsNotExist(readErr) {
				log.Printf("slot %s: log read %s error: %v", slotID, stream, readErr)
			}
		}
		select {
		case <-ctx.Done():
			// Final drain: everything written before the process exited.
			for {
				n, _ := readAt(path, offset, buf)
				if n <= 0 {
					return
				}
				offset += int64(n)
				a.sendLogChunk(slotID, stream, string(buf[:n]), offset)
			}
		case <-ticker.C:
		}
	}
}

func readAt(path string, offset int64, buf []byte) (int, error) {
	fh, err := os.Open(path)
	if err != nil {
		return 0, err
	}
	defer fh.Close()
	return fh.ReadAt(buf, offset)
}

func (a *Agent) sendLogChunk(slotID, stream, data string, offset int64) {
	ctx, cancel := context.WithTimeout(context.Background(), logChunkTimeout)
	defer cancel()
	chunk := LogChunk{Stream: stream, Data: data, Offset: &offset}
	if err := a.client.SendLogChunk(ctx, a.cfg.NodeID, slotID, chunk); err != nil {
		log.Printf("slot %s: log chunk (%s, %d bytes) failed: %v", slotID, stream, len(data), err)
	}
}
