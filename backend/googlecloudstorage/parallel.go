// Parallel composite uploads

package googlecloudstorage

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"fmt"
	"hash"
	"hash/crc32"
	"io"
	"net/http"
	"path"
	"sync"
	"time"

	"github.com/rclone/rclone/fs"
	"golang.org/x/sync/errgroup"
	"google.golang.org/api/googleapi"
	storage "google.golang.org/api/storage/v1"
)

// maxComposeParts is the maximum number of objects a compose request takes
const maxComposeParts = 32

// compositeUpload uploads a file as temporary objects then composes them
type compositeUpload struct {
	f         *Fs
	dest      *storage.Object
	prefix    string // of the names of the temporary objects
	size      int64
	chunkSize int64
	mu        sync.RWMutex // held for reading while uploading a part
	stopped   bool
	// The parts which may exist. The Generation is 0 until the upload is
	// known to have worked.
	parts []*storage.ComposeRequestSourceObjects
}

// OpenChunkWriter returns the chunk size and a ChunkWriter
//
// Pass in the remote and the src object, which must have a known size
// You can also use options to hint at the desired chunk size
func (f *Fs) OpenChunkWriter(ctx context.Context, remote string, src fs.ObjectInfo, options ...fs.OpenOption) (info fs.ChunkWriterInfo, writer fs.ChunkWriter, err error) {
	size := src.Size()
	if size <= 0 {
		return info, nil, errors.New("parallel upload needs a known size bigger than 0")
	}
	o := &Object{fs: f, remote: remote}
	dest, err := o.prepareUpload(ctx, src, options...)
	if err != nil {
		return info, nil, err
	}
	ci := fs.GetConfig(ctx)
	info.ChunkSize = max(int64(ci.MultiThreadChunkSize), 1+(size-1)/maxComposeParts)
	info.Concurrency = max(1, ci.MultiThreadStreams)
	dir, _ := path.Split(dest.Name)
	return info, &compositeUpload{
		f:         f,
		dest:      dest,
		prefix:    dir + ".rclone-" + rand.Text() + "-",
		size:      size,
		chunkSize: info.ChunkSize,
		parts:     make([]*storage.ComposeRequestSourceObjects, 1+(size-1)/info.ChunkSize),
	}, nil
}

// WriteChunk uploads a part and checks its size and CRC32C
func (u *compositeUpload) WriteChunk(ctx context.Context, n int, reader io.ReadSeeker) (int64, error) {
	// Abort can be called by a signal handler while parts are uploading
	u.mu.RLock()
	defer u.mu.RUnlock()
	if u.stopped {
		return 0, errors.New("parallel upload stopped")
	}
	if n < 0 || n >= len(u.parts) {
		return 0, fmt.Errorf("invalid part number %d", n)
	}
	name := fmt.Sprintf("%s%d", u.prefix, n)
	want := min(u.chunkSize, u.size-int64(n)*u.chunkSize)
	source := &storage.ComposeRequestSourceObjects{Name: name}
	u.parts[n] = source

	call := u.f.pacer.Call
	if u.f.opt.ChunkSize == chunkSizeOff {
		// The SDK can carry on reading unbuffered data after a failure
		// so it isn't safe to rewind the reader.
		call = u.f.pacer.CallNoRetry
	}
	var part *storage.Object
	var crc hash.Hash32
	var in *io.LimitedReader
	var body io.Reader
	err := call(func() (bool, error) {
		_, err := reader.Seek(0, io.SeekStart)
		if err != nil {
			return false, err
		}
		in = &io.LimitedReader{R: reader, N: want}
		crc = crc32.New(crc32.MakeTable(crc32.Castagnoli))
		body = io.TeeReader(in, crc)
		insert := u.f.svc.Objects.Insert(u.dest.Bucket, &storage.Object{Name: name, StorageClass: u.dest.StorageClass}).
			Name(name).IfGenerationMatch(0).Media(body, u.f.mediaOptions("application/octet-stream")...)
		if !u.f.opt.BucketPolicyOnly {
			insert.PredefinedAcl("private")
		}
		if u.f.opt.UserProject != "" {
			insert.UserProject(u.f.opt.UserProject)
		}
		part, err = insert.Context(ctx).Do()
		return shouldRetry(ctx, err)
	})
	if apiErr, ok := errors.AsType[*googleapi.Error](err); ok && apiErr.Code == http.StatusPreconditionFailed {
		// An earlier try stored the part but the response was lost
		part, err = u.f.readObjectInfo(ctx, u.dest.Bucket, name)
		if err == nil {
			_, err = io.Copy(io.Discard, body) // finish the checksum
		}
	}
	if err != nil {
		return 0, err
	}
	if in.N != 0 || part.Size != uint64(want) || part.Crc32c != base64.StdEncoding.EncodeToString(crc.Sum(nil)) {
		return 0, fmt.Errorf("size or CRC32C mismatch for part %q", name)
	}
	source.Generation = part.Generation
	return want, nil
}

// Close composes the parts into the final object then deletes them
func (u *compositeUpload) Close(ctx context.Context) error {
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.stopped {
		return errors.New("parallel upload stopped")
	}
	u.stopped = true
	for i, part := range u.parts {
		if part == nil || part.Generation == 0 {
			return fmt.Errorf("missing part %d", i)
		}
	}
	compose := u.f.svc.Objects.Compose(u.dest.Bucket, u.dest.Name, &storage.ComposeRequest{Destination: u.dest, SourceObjects: u.parts})
	if !u.f.opt.BucketPolicyOnly {
		compose.DestinationPredefinedAcl(u.f.opt.ObjectACL)
	}
	if u.f.opt.UserProject != "" {
		compose.UserProject(u.f.opt.UserProject)
	}
	err := u.f.pacer.Call(func() (bool, error) {
		_, err := compose.Context(ctx).Do()
		return shouldRetry(ctx, err)
	})
	if err != nil {
		return fmt.Errorf("failed to compose parts: %w", err)
	}
	if err = u.cleanup(ctx); err != nil {
		fs.Errorf(u.f, "Uploaded %q but failed to delete temporary objects: %v", u.dest.Name, err)
	}
	return nil
}

// Abort waits for the uploads in progress then deletes the parts
func (u *compositeUpload) Abort(ctx context.Context) error {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.stopped = true
	return u.cleanup(ctx)
}

// cleanup deletes all the parts which exist - call with the lock held
func (u *compositeUpload) cleanup(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Minute)
	defer cancel()
	var g errgroup.Group
	g.SetLimit(max(1, fs.GetConfig(ctx).MultiThreadStreams))
	for i, part := range u.parts {
		if part == nil {
			continue
		}
		g.Go(func() error {
			err := u.deletePart(ctx, part)
			if err != nil {
				return fmt.Errorf("delete %q: %w", part.Name, err)
			}
			u.parts[i] = nil
			return nil
		})
	}
	return g.Wait()
}

// deletePart deletes part if it exists
//
// It deletes a specific generation, as otherwise a bucket with object
// versioning would keep it as a noncurrent version.
func (u *compositeUpload) deletePart(ctx context.Context, part *storage.ComposeRequestSourceObjects) error {
	if part.Generation == 0 {
		// A failed or cancelled upload may have been stored all the same
		info, err := u.f.readObjectInfo(ctx, u.dest.Bucket, part.Name)
		if errors.Is(err, fs.ErrorObjectNotFound) {
			return nil
		} else if err != nil {
			return err
		}
		part.Generation = info.Generation
	}
	remove := u.f.svc.Objects.Delete(u.dest.Bucket, part.Name).Generation(part.Generation)
	if u.f.opt.UserProject != "" {
		remove.UserProject(u.f.opt.UserProject)
	}
	err := u.f.pacer.Call(func() (bool, error) {
		err := remove.Context(ctx).Do()
		return shouldRetry(ctx, err)
	})
	if apiErr, ok := errors.AsType[*googleapi.Error](err); ok && apiErr.Code == http.StatusNotFound {
		return nil
	}
	return err
}
