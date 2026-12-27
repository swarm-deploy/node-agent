package resourcemetrics

import (
	"bufio"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"golang.org/x/sys/unix"
)

const btrfsType = "btrfs"

type hostMount struct {
	point, root, source, fsType string
	device                      uint64
	readOnly                    bool
}

type mountTable []hostMount

var unescapeMount = strings.NewReplacer(
	"\134134", "\\", "\134040", " ", "\134011", "\t", "\134012", "\n",
)

func parseMount(line string) (hostMount, error) {
	before, after, ok := strings.Cut(line, " - ")
	left, right := strings.Split(before, " "), strings.Split(after, " ")
	const minFields = 6
	const superFields = 3
	if !ok || len(left) < minFields || len(right) != superFields ||
		left[5] == "" || right[0] == "" || right[1] == "" || right[2] == "" {
		return hostMount{}, errors.New("invalid mountinfo fields")
	}
	major, minor, ok := strings.Cut(left[2], ":")
	majorID, majorErr := strconv.ParseUint(major, 10, 32)
	minorID, minorErr := strconv.ParseUint(minor, 10, 32)
	if !ok || majorErr != nil || minorErr != nil {
		return hostMount{}, errors.New("invalid mountinfo device")
	}
	m := hostMount{
		point:    filepath.Clean(unescapeMount.Replace(left[4])),
		root:     filepath.Clean(unescapeMount.Replace(left[3])),
		source:   unescapeMount.Replace(right[1]),
		fsType:   right[0],
		device:   unix.Mkdev(uint32(majorID), uint32(minorID)),
		readOnly: slices.Contains(strings.Split(left[5], ","), "ro") || slices.Contains(strings.Split(right[2], ","), "ro"),
	}
	// nsfs roots are names such as net:[4026532853], not filesystem paths.
	if !filepath.IsAbs(m.point) || (m.local() && !filepath.IsAbs(m.root)) {
		return hostMount{}, errors.New("invalid mountinfo paths")
	}
	return m, nil
}

func parseMounts(r io.Reader) (mountTable, error) {
	scanner := bufio.NewScanner(r)
	const maxLine = 1024 * 1024
	scanner.Buffer(nil, maxLine)
	var table mountTable
	for scanner.Scan() {
		m, err := parseMount(scanner.Text())
		if err != nil {
			return nil, err
		}
		table = append(table, m)
	}
	if err := scanner.Err(); err != nil {
		return nil, err
	}
	if table.parent("/") == nil {
		return nil, errors.New("missing or ambiguous mountinfo root")
	}
	return table, nil
}

func readMounts(path string) (mountTable, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return parseMounts(f)
}

func containsPath(parent, path string) bool {
	return parent == "/" || parent == path || strings.HasPrefix(path, parent+"/")
}

func (t mountTable) parent(path string) *hostMount {
	var best *hostMount
	ambiguous := false
	for i := range t {
		candidate := &t[i]
		if !containsPath(candidate.point, path) {
			continue
		}
		if best == nil || len(candidate.point) > len(best.point) {
			best = candidate
			ambiguous = false
		} else if candidate.point == best.point {
			ambiguous = true
		}
	}
	if ambiguous {
		return nil
	}
	return best
}

func (m hostMount) local() bool {
	switch m.fsType {
	case "ext2", "ext3", "ext4", "xfs", btrfsType, "zfs", "f2fs":
		return m.source != "" && m.source != "none"
	default:
		return false
	}
}

func (m hostMount) preferred(other hostMount) bool {
	if (m.root == "/") != (other.root == "/") {
		return m.root == "/"
	}
	if len(m.point) != len(other.point) {
		return len(m.point) < len(other.point)
	}
	return m.point < other.point
}

func (t mountTable) filesystems() (map[string]hostMount, map[string]bool) {
	result := make(map[string]hostMount)
	ambiguous := make(map[string]bool)
	sources := make(map[uint64]string)
	for _, m := range t {
		if !m.local() {
			continue
		}
		if earlier, ok := sources[m.device]; ok && earlier != m.source {
			ambiguous[earlier] = true
			ambiguous[m.source] = true
		}
		sources[m.device] = m.source
		prev, ok := result[m.source]
		if ok && (m.fsType != prev.fsType || (m.fsType != btrfsType && m.device != prev.device)) {
			ambiguous[m.source] = true
		}
		if !ok || m.preferred(prev) {
			result[m.source] = m
		}
	}
	return result, ambiguous
}

type mountView struct {
	host, agent mountTable
	hostRoot    string
	primary     map[string]hostMount
	ambiguous   map[string]bool
}

func (s *Storage) mounts() (mountView, error) {
	host, err := readMounts(filepath.Join(s.procRoot, "1/mountinfo"))
	if err != nil {
		return mountView{}, err
	}
	agent, err := readMounts("/proc/self/mountinfo")
	if err != nil {
		return mountView{}, err
	}
	primary, ambiguous := host.filesystems()
	return mountView{host: host, agent: agent, hostRoot: s.cfg.HostRoot, primary: primary, ambiguous: ambiguous}, nil
}

func (m hostMount) pathInFS(path string) string {
	return filepath.Join(m.root, strings.TrimPrefix(path, m.point))
}

func (v mountView) match(path string) *hostMount {
	host := v.host.parent(path)
	if host == nil || !host.local() || v.ambiguous[host.source] {
		return nil
	}
	localPath := filepath.Join(v.hostRoot, path)
	local := v.agent.parent(localPath)
	if local == nil || !local.readOnly || local.fsType != host.fsType || local.device != host.device ||
		local.source != host.source || local.pathInFS(localPath) != host.pathInFS(path) {
		return nil
	}
	return host
}

// Check the host and agent mount tables before opening a path. Never follow a
// symlink out of the read-only host tree, including during volume replacement.
func (v mountView) open(path string) (int, *hostMount, unix.Stat_t, error) {
	m := v.match(path)
	var stat unix.Stat_t
	if m == nil {
		return -1, nil, stat, errors.New("unconfirmed host mount")
	}
	fd, err := unix.Openat2(unix.AT_FDCWD, filepath.Join(v.hostRoot, path), &unix.OpenHow{
		Flags:   unix.O_PATH | unix.O_DIRECTORY | unix.O_CLOEXEC,
		Resolve: unix.RESOLVE_NO_SYMLINKS,
	})
	if err != nil {
		return -1, nil, stat, err
	}
	err = unix.Fstat(fd, &stat)
	if err == nil && m.fsType != btrfsType && stat.Dev != m.device {
		err = errors.New("host device changed")
	}
	if err != nil {
		_ = unix.Close(fd)
		return -1, nil, stat, err
	}
	return fd, m, stat, nil
}
