package resourcemetrics

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"path/filepath"
	"time"

	"golang.org/x/sys/unix"
)

func (v mountView) boundaries(path string) map[string]bool {
	result := make(map[string]bool)
	localPath := filepath.Join(v.hostRoot, path)
	for _, m := range v.host {
		if m.point != path && containsPath(path, m.point) {
			result[filepath.Join(v.hostRoot, m.point)] = true
		}
	}
	for _, m := range v.agent {
		if m.point != localPath && containsPath(localPath, m.point) {
			result[m.point] = true
		}
	}
	return result
}

func (s *Storage) scan(ctx context.Context, target scanTarget) (measurement, error) {
	view, err := s.mounts()
	if err != nil {
		return measurement{}, err
	}
	fd, m, stat, err := view.open(target.path)
	if err != nil {
		return measurement{}, err
	}
	defer unix.Close(fd)
	if stat.Dev != target.dev || stat.Ino != target.inode || m.source != target.device {
		return measurement{}, errors.New("volume root changed")
	}
	path := filepath.Join(view.hostRoot, target.path)
	size, err := walkVolume(ctx, fd, path, target.dev, view.boundaries(target.path))
	if err != nil {
		return measurement{}, err
	}
	// A removed directory can remain readable through an open descriptor.
	current, _, after, err := view.open(target.path)
	if err != nil {
		return measurement{}, err
	}
	_ = unix.Close(current)
	if after.Dev != stat.Dev || after.Ino != stat.Ino {
		return measurement{}, errors.New("volume root changed")
	}
	return size, nil
}

type volumeWalk struct {
	root       string
	dev        uint64
	boundaries map[string]bool
	links      map[uint64]bool
	size       measurement
	visited    uint64
}

func walkVolume(ctx context.Context, fd int, path string, dev uint64, boundaries map[string]bool) (measurement, error) {
	walk := volumeWalk{root: path, dev: dev, boundaries: boundaries, links: make(map[uint64]bool)}
	pending := []string{"."}
	for len(pending) > 0 {
		if ctx.Err() != nil {
			return measurement{}, ctx.Err()
		}
		dir := pending[len(pending)-1]
		pending = pending[:len(pending)-1]
		if err := walk.directory(ctx, fd, dir, &pending); err != nil {
			return measurement{}, err
		}
	}
	return walk.size, ctx.Err()
}

// Pin one directory at a time. WalkDir alone can follow a directory replaced
// with a symlink between the callback and ReadDir. Openat2 also rejects mounts
// added during a scan, including bind mounts with the same device number.
func (w *volumeWalk) directory(ctx context.Context, rootFD int, dir string, pending *[]string) error {
	fd, err := unix.Openat2(rootFD, dir, &unix.OpenHow{
		Flags:   unix.O_PATH | unix.O_DIRECTORY | unix.O_CLOEXEC,
		Resolve: unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_XDEV | unix.RESOLVE_BENEATH,
	})
	if err != nil {
		return err
	}
	defer unix.Close(fd)
	pinned := fmt.Sprintf("/proc/self/fd/%d/.", fd)
	return filepath.WalkDir(pinned, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if path == pinned && dir != "." {
			return nil
		}
		if pauseErr := w.throttle(ctx); pauseErr != nil {
			return pauseErr
		}

		relative := filepath.Join(dir, d.Name())
		if path == pinned {
			relative = "."
		}
		if w.boundaries[filepath.Join(w.root, relative)] {
			return skipEntry(d)
		}
		if entryErr := w.entry(fd, d); entryErr != nil {
			return entryErr
		}
		if path != pinned && d.IsDir() {
			*pending = append(*pending, relative)
			return filepath.SkipDir
		}
		return nil
	})
}

func (w *volumeWalk) entry(fd int, d fs.DirEntry) error {
	var st unix.Stat_t
	if err := unix.Fstatat(fd, d.Name(), &st, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		return err
	}
	if st.Dev != w.dev {
		return skipEntry(d)
	}
	if d.IsDir() != (st.Mode&unix.S_IFMT == unix.S_IFDIR) || st.Blocks < 0 {
		return errors.New("invalid or changed volume entry")
	}
	w.count(st)
	return nil
}

func skipEntry(entry fs.DirEntry) error {
	if entry.IsDir() {
		return filepath.SkipDir
	}
	return nil
}

func (w *volumeWalk) throttle(ctx context.Context) error {
	const (
		batch = 4096
		delay = 2 * time.Millisecond
	)
	w.visited++
	if w.visited%batch == 0 {
		return pause(ctx, delay)
	}
	return ctx.Err()
}

func (w *volumeWalk) count(st unix.Stat_t) {
	if st.Nlink > 1 && st.Mode&unix.S_IFMT != unix.S_IFDIR {
		if w.links[st.Ino] {
			return
		}
		w.links[st.Ino] = true
	}
	const blockSize = 512
	w.size.bytes += uint64(st.Blocks) * blockSize //nolint:gosec // Negative block counts are rejected by entry.
	w.size.inodes++
}
