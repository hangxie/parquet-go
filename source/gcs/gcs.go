// Package gcs provides Google Cloud Storage file handles. Serialize calls on each handle. Separate handles may be used concurrently.
package gcs

import (
	"context"
	"fmt"
	"sync/atomic"

	"cloud.google.com/go/storage"
)

type gcsFile struct {
	projectID  string
	bucketName string
	filePath   string

	gcsClient  *storage.Client
	clientRefs *atomic.Int64 // nil for a caller-owned client
	object     *storage.ObjectHandle
	ctx        context.Context //nolint:containedctx // Needed to create new readers and writers
}

func (g *gcsFile) ownClient() {
	g.clientRefs = new(atomic.Int64)
	g.clientRefs.Store(1)
}

func (g *gcsFile) retainClient(parent *gcsFile) {
	g.clientRefs = parent.clientRefs
	if g.clientRefs != nil {
		g.clientRefs.Add(1)
	}
}

func (g *gcsFile) closeClient() error {
	if g.clientRefs == nil || g.gcsClient == nil {
		return nil
	}
	client := g.gcsClient
	g.gcsClient = nil
	if g.clientRefs.Add(-1) == 0 {
		if err := client.Close(); err != nil {
			return fmt.Errorf("close GCS client: %w", err)
		}
	}
	return nil
}
