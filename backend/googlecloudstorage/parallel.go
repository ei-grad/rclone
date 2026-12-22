package googlecloudstorage

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"path"
	"sync"
	"time"

	"github.com/rclone/rclone/fs"
	"golang.org/x/sync/errgroup"
	"google.golang.org/api/googleapi"
	storage "google.golang.org/api/storage/v1"
)

type compositeUpload struct {
	f               *Fs
	dest            *storage.Object
	prefix          string
	size, chunkSize int64
	parts           []*storage.ComposeRequestSourceObjects
	mu              sync.RWMutex
	stopped         bool
}

// OpenChunkWriter streams a known-size file into temporary objects for composition.
func (f *Fs) OpenChunkWriter(ctx context.Context, remote string, src fs.ObjectInfo, options ...fs.OpenOption) (fs.ChunkWriterInfo, fs.ChunkWriter, error) {
	var info fs.ChunkWriterInfo
	size := src.Size()
	if !f.opt.ParallelUpload || size <= 0 {
		return info, nil, errors.New("parallel upload must be enabled and requires a known positive size")
	}
	o := &Object{fs: f, remote: remote}
	dest, err := o.uploadObject(ctx, src, options...)
	if err != nil {
		return info, nil, err
	}
	ci := fs.GetConfig(ctx)
	// GCS allows at most 32 source objects in a single compose request.
	info.ChunkSize = max(int64(ci.MultiThreadChunkSize), 1+(size-1)/32)
	info.Concurrency = max(1, ci.MultiThreadStreams)
	dir, _ := path.Split(dest.Name)
	return info, &compositeUpload{
		f: f, dest: dest, size: size, chunkSize: info.ChunkSize,
		prefix: dir + ".rclone-" + rand.Text() + "-",
		parts:  make([]*storage.ComposeRequestSourceObjects, 1+(size-1)/info.ChunkSize),
	}, nil
}

// WriteChunk uploads one part and verifies its size and CRC32C before composition.
func (u *compositeUpload) WriteChunk(ctx context.Context, n int, reader io.ReadSeeker) (int64, error) {
	// Signal handlers may abort before the transfer workers have exited.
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
	in := &io.LimitedReader{R: reader, N: want}
	crc := crc32.New(crc32.MakeTable(crc32.Castagnoli))
	call := u.f.svc.Objects.Insert(u.dest.Bucket, &storage.Object{Name: name, StorageClass: u.dest.StorageClass}).
		Name(name).IfGenerationMatch(0).
		Media(io.TeeReader(in, crc), googleapi.ContentType("application/octet-stream"), googleapi.ChunkSize(0))
	if !u.f.opt.BucketPolicyOnly {
		call.PredefinedAcl("private")
	}
	if project := u.f.opt.UserProject; project != "" {
		call.UserProject(project)
	}
	var part *storage.Object
	err := u.f.pacer.CallNoRetry(func() (bool, error) {
		var err error
		part, err = call.Context(ctx).Do()
		return shouldRetry(ctx, err)
	})
	if err != nil {
		return 0, err
	}
	if part.Generation <= 0 || part.Name != name {
		return 0, fmt.Errorf("missing or unexpected identity for part %q", name)
	}
	// Concurrent writers own distinct indices.
	u.parts[n] = &storage.ComposeRequestSourceObjects{Name: name, Generation: part.Generation}
	if in.N != 0 || part.Size != uint64(want) || part.Crc32c != base64.StdEncoding.EncodeToString(crc.Sum(nil)) {
		return 0, fmt.Errorf("size or CRC32C mismatch for part %q", name)
	}
	return want, nil
}

// Close composes the uploaded generations in order and removes temporary parts.
func (u *compositeUpload) Close(ctx context.Context) error {
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.stopped {
		return errors.New("parallel upload stopped")
	}
	u.stopped = true
	for i, part := range u.parts {
		if part == nil {
			return fmt.Errorf("missing part %d", i)
		}
	}
	call := u.f.svc.Objects.Compose(u.dest.Bucket, u.dest.Name, &storage.ComposeRequest{Destination: u.dest, SourceObjects: u.parts})
	if !u.f.opt.BucketPolicyOnly {
		call.DestinationPredefinedAcl(u.f.opt.ObjectACL)
	}
	if project := u.f.opt.UserProject; project != "" {
		call.UserProject(project)
	}
	err := u.f.pacer.CallNoRetry(func() (bool, error) {
		_, err := call.Context(ctx).Do()
		return shouldRetry(ctx, err)
	})
	if err != nil {
		return err
	}
	if err = u.cleanup(ctx); err != nil {
		fs.Errorf(u.f, "Composed %q but could not clean up temporary parts: %v", u.dest.Name, err)
	}
	return nil
}

// Abort deletes only generations returned by successful part uploads.
func (u *compositeUpload) Abort(ctx context.Context) error {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.stopped = true
	return u.cleanup(ctx)
}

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
			call := u.f.svc.Objects.Delete(u.dest.Bucket, part.Name).Generation(part.Generation).IfGenerationMatch(part.Generation)
			if project := u.f.opt.UserProject; project != "" {
				call.UserProject(project)
			}
			err := u.f.pacer.Call(func() (bool, error) {
				err := call.Context(ctx).Do()
				var apiErr *googleapi.Error
				if errors.As(err, &apiErr) && apiErr.Code == 404 {
					return false, nil
				}
				return shouldRetry(ctx, err)
			})
			if err != nil {
				return fmt.Errorf("delete %q: %w", part.Name, err)
			}
			u.parts[i] = nil
			return nil
		})
	}
	return g.Wait()
}
