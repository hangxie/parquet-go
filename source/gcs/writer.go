package gcs

import (
	"context"
	"errors"
	"fmt"

	"cloud.google.com/go/storage"

	"github.com/hangxie/parquet-go/v3/source"
)

// Compile time check that *gcsFile implement the source.ParquetFileWriter interface.
var _ source.ParquetFileWriter = (*gcsFileWriter)(nil)

type gcsFileWriter struct {
	gcsFile
	gcsWriter *storage.Writer
}

// NewGcsFileWriter will create a new GCS file writer.
func NewGcsFileWriter(ctx context.Context, projectID, bucketName, name string) (*gcsFileWriter, error) {
	client, err := storage.NewClient(ctx)
	if err != nil {
		return nil, fmt.Errorf("create storage client: %w", err)
	}

	r, err := NewGcsFileWriterWithClient(ctx, client, projectID, bucketName, name)
	if err != nil {
		_ = client.Close()
		return nil, fmt.Errorf("new gcs writer with client: %w", err)
	}

	r.ownClient()

	return r, nil
}

// NewGcsFileWriterWithClient will create a new GCS file writer with the passed client.
func NewGcsFileWriterWithClient(ctx context.Context, client *storage.Client, projectID, bucketName, name string) (*gcsFileWriter, error) {
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("open gcs object: %w", err)
	}

	// The object is only created when Close commits the upload; canceling ctx before that aborts it.
	obj := client.Bucket(bucketName).Object(name)
	writer := obj.NewWriter(ctx)

	return &gcsFileWriter{
		gcsFile: gcsFile{
			projectID:  projectID,
			bucketName: bucketName,
			filePath:   name,
			gcsClient:  client,
			object:     obj,
			ctx:        ctx,
		},
		gcsWriter: writer,
	}, nil
}

// Create will create a new GCS file writer and open the object named as the
// passed named. If name is left empty the same object as currently opened
// will be re-opened.
func (g *gcsFileWriter) Create(name string) (source.ParquetFileWriter, error) {
	return g.CreateContext(g.ctx, name)
}

func (g *gcsFileWriter) CreateContext(ctx context.Context, name string) (source.ParquetFileWriter, error) {
	if g.gcsClient == nil && g.ctx != nil {
		reopened, err := NewGcsFileWriter(ctx, g.projectID, g.bucketName, name)
		if err != nil {
			return nil, fmt.Errorf("open gcs writer: %w", err)
		}
		return reopened, nil
	}
	if g.gcsClient == nil {
		return nil, errors.New("open gcs writer: uninitialized writer")
	}
	w, err := NewGcsFileWriterWithClient(ctx, g.gcsClient, g.projectID, g.bucketName, name)
	if err != nil {
		return nil, fmt.Errorf("open gcs writer with client: %w", err)
	}
	w.retainClient(&g.gcsFile)
	return w, nil
}

// Write implements io.Writer.
func (g *gcsFileWriter) Write(b []byte) (int, error) {
	return g.gcsWriter.Write(b)
}

// Close commits even an empty upload and closes an internally created client when its last handle closes.
func (g *gcsFileWriter) Close() error {
	var uploadErr error

	// Commit the upload before closing the client it runs on.
	if g.gcsWriter != nil {
		if err := g.gcsWriter.Close(); err != nil {
			uploadErr = fmt.Errorf("close GCS writer: %w", err)
		}
	}

	return errors.Join(uploadErr, g.closeClient())
}
