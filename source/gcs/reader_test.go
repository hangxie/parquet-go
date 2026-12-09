package gcs

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/api/option"

	"cloud.google.com/go/storage"

	"github.com/hangxie/parquet-go/v3/common"
)

var (
	// this is public accessible (ie allow anonymouse access) data set
	gcsProjectID     = ""
	gcsBucket        = "cloud-samples-data"
	gcsObjectName    = "bigquery/us-states/us-states.parquet"
	gcsObjectVersion = int64(-1)
)

func TestGcsReader_Close(t *testing.T) {
	t.Run("nil-reader", func(t *testing.T) {
		reader := &gcsReader{
			gcsFile: gcsFile{
				gcsClient: nil,
			},
			gcsReader: nil,
		}

		err := reader.Close()
		require.NoError(t, err)
	})

	ctx := context.Background()

	t.Run("non-nil-reader", func(t *testing.T) {
		client, err := storage.NewClient(ctx, option.WithoutAuthentication())
		require.NoError(t, err)

		reader, err := NewGcsFileReaderWithClient(ctx, client, gcsProjectID, gcsBucket, gcsObjectName, gcsObjectVersion)
		require.NoError(t, err)

		_, err = reader.Open(gcsObjectName)
		require.NoError(t, err)

		err = reader.Close()
		require.NoError(t, err)
	})
}

func startReaderEmulator(t *testing.T) {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/storage/v1/b/test-bucket/o/file":
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"bucket":"test-bucket","name":"file","size":"4"}`)
		case "/test-bucket/file":
			_, _ = io.WriteString(w, common.MagicBytes)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(server.Close)
	t.Setenv("STORAGE_EMULATOR_HOST", server.URL)
}

func TestNewGcsFileReader(t *testing.T) {
	startReaderEmulator(t)
	reader, err := NewGcsFileReader(t.Context(), "", "test-bucket", "file", -1)
	require.NoError(t, err)
	opened, err := reader.Open("file")
	require.NoError(t, err)
	clone, err := opened.Clone()
	require.NoError(t, err)
	require.EqualValues(t, 3, reader.clientRefs.Load())
	require.NoError(t, reader.Close())

	data, err := io.ReadAll(opened)
	require.NoError(t, err)
	require.Equal(t, common.MagicBytes, string(data))
	require.NoError(t, opened.Close())
	require.NoError(t, opened.Close())
	require.EqualValues(t, 1, reader.clientRefs.Load())

	data, err = io.ReadAll(clone)
	require.NoError(t, err)
	require.Equal(t, common.MagicBytes, string(data))
	require.NoError(t, clone.Close())
	require.Zero(t, reader.clientRefs.Load())

	_, err = reader.Clone()
	require.ErrorContains(t, err, "uninitialized")
	missing, err := reader.Open("missing")
	require.ErrorIs(t, err, storage.ErrObjectNotExist)
	require.Nil(t, missing)
	reopened, err := reader.Open("file")
	require.NoError(t, err)
	require.NoError(t, reopened.Close())
}

func TestGcsReader_ConcurrentSiblingClose(t *testing.T) {
	startReaderEmulator(t)
	parent, err := NewGcsFileReader(t.Context(), "", "test-bucket", "file", -1)
	require.NoError(t, err)
	opened, err := parent.Open("file")
	require.NoError(t, err)
	cloned, err := parent.Clone()
	require.NoError(t, err)
	require.NoError(t, parent.Close())
	require.EqualValues(t, 2, parent.clientRefs.Load())

	start := make(chan struct{})
	results := make(chan error, 2)
	for _, sibling := range []io.Closer{opened, cloned} {
		go func() {
			<-start
			results <- sibling.Close()
		}()
	}
	close(start)
	for range 2 {
		require.NoError(t, <-results)
	}
	require.Zero(t, parent.clientRefs.Load())
}

func TestNewGcsFileReaderCanceledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	reader, err := NewGcsFileReader(ctx, gcsProjectID, gcsBucket, gcsObjectName, gcsObjectVersion)
	require.Error(t, err)
	require.Nil(t, reader)
}

func TestGcsReader_Open(t *testing.T) {
	t.Run("internal-client", func(t *testing.T) {
		reader := &gcsReader{}
		_, err := reader.Open(gcsObjectName)
		require.ErrorContains(t, err, "uninitialized")
	})

	t.Run("anonymous-access", func(t *testing.T) {
		ctx := context.Background()

		client, err := storage.NewClient(ctx, option.WithoutAuthentication())
		require.NoError(t, err)

		reader, err := NewGcsFileReaderWithClient(ctx, client, gcsProjectID, gcsBucket, gcsObjectName, gcsObjectVersion)
		require.NoError(t, err)

		pr, err := reader.Open(gcsObjectName)
		require.NoError(t, err)
		require.NotNil(t, pr)
	})

	t.Run("external-client-error", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		client, err := storage.NewClient(context.Background(), option.WithoutAuthentication())
		require.NoError(t, err)

		reader := &gcsReader{
			gcsFile: gcsFile{
				ctx:        ctx,
				gcsClient:  client,
				projectID:  gcsProjectID,
				bucketName: gcsBucket,
			},
		}

		_, err = reader.Open(gcsObjectName)
		require.Error(t, err)
		require.Contains(t, err.Error(), "open gcs reader with client")
		require.ErrorIs(t, err, context.Canceled)
	})
}

func TestGcsReader_Clone(t *testing.T) {
	t.Run("mock", func(t *testing.T) {
		ctx := context.Background()

		client, err := storage.NewClient(ctx, option.WithoutAuthentication())
		require.NoError(t, err)

		reader, err := NewGcsFileReaderWithClient(ctx, client, gcsProjectID, gcsBucket, gcsObjectName, gcsObjectVersion)
		require.NoError(t, err)

		pr, err := reader.Clone()
		require.NoError(t, err)
		require.Equal(t, reader, pr)
	})

	t.Run("real", func(t *testing.T) {
		if testing.Short() {
			t.Skip("Skipping integration test with real GCS file")
		}

		ctx := context.Background()

		client, err := storage.NewClient(ctx, option.WithoutAuthentication())
		require.NoError(t, err)

		bucket := "cloud-samples-data"
		objectName := "bigquery/us-states/us-states.parquet"

		reader1, err := NewGcsFileReaderWithClient(ctx, client, "", bucket, objectName, 0)
		require.NoError(t, err)
		defer func() {
			require.NoError(t, reader1.Close())
		}()

		buf1 := make([]byte, 1024)
		n1, err := reader1.Read(buf1)
		require.NoError(t, err)
		require.Equal(t, 1024, n1)

		reader2, err := reader1.Clone()
		require.NoError(t, err)
		defer func() {
			require.NoError(t, reader2.Close())
		}()

		buf2 := make([]byte, 1024)
		n2, err := reader2.Read(buf2)
		require.NoError(t, err)
		require.Equal(t, 1024, n2)

		require.Equal(t, buf1, buf2)

		buf3 := make([]byte, 512)
		n3, err := reader1.Read(buf3)
		require.NoError(t, err)
		require.Equal(t, 512, n3)

		buf4 := make([]byte, 512)
		n4, err := reader2.Read(buf4)
		require.NoError(t, err)
		require.Equal(t, 512, n4)

		require.Equal(t, buf3, buf4)
	})

	t.Run("error", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		client, err := storage.NewClient(context.Background(), option.WithoutAuthentication())
		require.NoError(t, err)

		reader := gcsReader{
			gcsFile: gcsFile{
				ctx:       ctx,
				gcsClient: client,
				object:    client.Bucket(gcsBucket).Object(gcsObjectName),
			},
		}

		cloned, err := reader.Clone()
		require.Error(t, err)
		require.Nil(t, cloned)
		require.Contains(t, err.Error(), "create new reader")
		require.ErrorIs(t, err, context.Canceled)
	})
}

func TestGcsReader_Seek(t *testing.T) {
	ctx := context.Background()

	client, err := storage.NewClient(ctx, option.WithoutAuthentication())
	require.NoError(t, err)

	reader, err := NewGcsFileReaderWithClient(ctx, client, gcsProjectID, gcsBucket, gcsObjectName, gcsObjectVersion)
	require.NoError(t, err)

	offset, err := reader.Seek(10, io.SeekStart)
	require.NoError(t, err)
	require.Equal(t, int64(10), offset)

	offset, err = reader.Seek(5, io.SeekCurrent)
	require.NoError(t, err)
	require.Equal(t, int64(15), offset)

	offset, err = reader.Seek(-1, io.SeekEnd)
	require.NoError(t, err)
	require.Equal(t, reader.size-1, offset)

	_, err = reader.Seek(0, -1)
	require.ErrorContains(t, err, "illegal whence")
}

func TestGcsReader_Read(t *testing.T) {
	ctx := context.Background()

	client, err := storage.NewClient(ctx, option.WithoutAuthentication())
	require.NoError(t, err)

	reader, err := NewGcsFileReaderWithClient(ctx, client, gcsProjectID, gcsBucket, gcsObjectName, gcsObjectVersion)
	require.NoError(t, err)

	buf := make([]byte, 4)
	bytesRead, err := reader.Read(buf)
	require.NoError(t, err)
	require.Equal(t, 4, bytesRead)
	require.Equal(t, common.MagicBytes, string(buf))

	readCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	bytesRead, err = reader.ReadContext(readCtx, buf)
	require.NoError(t, err)
	require.Equal(t, 4, bytesRead)

	cancel()
	_, err = reader.ReadContext(readCtx, buf)
	require.ErrorIs(t, err, context.Canceled)
}

func TestNewGcsFileReaderWithClient(t *testing.T) {
	ctx := context.Background()

	client, err := storage.NewClient(ctx, option.WithoutAuthentication())
	require.NoError(t, err)

	reader, err := NewGcsFileReaderWithClient(ctx, client, gcsProjectID, gcsBucket, gcsObjectName, gcsObjectVersion)
	require.NoError(t, err)
	require.NotNil(t, reader)

	t.Run("error", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		reader, err := NewGcsFileReaderWithClient(ctx, client, gcsProjectID, gcsBucket, gcsObjectName, gcsObjectVersion)
		require.Error(t, err)
		require.Nil(t, reader)
		require.Contains(t, err.Error(), "create new reader")
		require.ErrorIs(t, err, context.Canceled)
	})
}
