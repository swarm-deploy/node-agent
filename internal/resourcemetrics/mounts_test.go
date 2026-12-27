package resourcemetrics

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"golang.org/x/sys/unix"
)

func mountFixture(t *testing.T, data string) mountTable {
	t.Helper()
	mounts, err := parseMounts(strings.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	return mounts
}

func TestMountSelection(t *testing.T) {
	table := mountFixture(t, `10 1 8:1 / / rw shared:1 - ext4 /dev/sda1 rw
11 10 8:1 /var /a ro - ext4 /dev/sda1 rw
12 10 8:2 /data /x ro - xfs /dev/sda2 rw
13 10 8:2 / /longer\040path rw - xfs /dev/sda2 ro
14 10 0:27 /@ /var rw - btrfs /dev/sdb rw
15 10 0:35 /@docker /var/lib/docker rw - btrfs /dev/sdb rw
16 10 0:28 / /var/lib/docker/data rw - nfs remote:/share rw
17 10 0:29 / /proc rw - proc proc rw
21 10 0:4 net:[4026532853] /run/docker/netns/test rw - nsfs nsfs rw
18 10 0:30 / /pool/a rw - zfs pool/a rw
19 10 0:31 / /pool/b rw - zfs pool/b rw
20 10 0:32 / /tmp\011dir\012x\134z rw - tmpfs tmpfs rw
`)
	primary, ambiguous := table.filesystems()
	const count = 5
	if len(ambiguous) != 0 || len(primary) != count {
		t.Fatal(primary, ambiguous)
	}
	if primary["/dev/sda1"].readOnly || !primary["/dev/sda2"].readOnly ||
		primary["/dev/sda2"].point != "/longer path" || primary["/dev/sdb"].point != "/var" {
		t.Fatal(primary)
	}
	if table.parent("/var/lib/docker/data/v").local() ||
		table.parent("/var/lib/docker/data-old/v").source != "/dev/sdb" ||
		table.parent("/tmp\tdir\nx\\z").fsType != "tmpfs" {
		t.Fatal("incorrect mount lookup")
	}
}

func TestMountVerification(t *testing.T) {
	root := t.TempDir()
	docker := filepath.Join(root, "custom/docker")
	if err := os.MkdirAll(docker, 0700); err != nil {
		t.Fatal(err)
	}
	host := mountFixture(t, "10 1 0:27 /@ / rw - btrfs /dev/sdb rw\n"+
		"11 10 0:27 /@docker /custom/docker rw - btrfs /dev/sdb rw\n")
	agent := mountFixture(t, "1 1 0:1 / / rw - overlay overlay rw\n"+
		"2 1 0:27 /@ "+root+" ro - btrfs /dev/sdb rw\n"+
		"3 2 0:27 /@docker "+docker+" ro - btrfs /dev/sdb rw\n")
	view := mountView{host: host, agent: agent, hostRoot: root}
	fd, m, stat, err := view.open("/custom/docker")
	if err != nil {
		t.Fatal(err)
	}
	_ = unix.Close(fd)
	if stat.Dev == m.device || m.source != "/dev/sdb" || m.readOnly {
		t.Fatal(m, stat)
	}
	view.agent = view.agent[:2]
	if view.match("/custom/docker") != nil {
		t.Fatal("missing host mount accepted")
	}
	view.agent[1].readOnly = false
	if view.match("/") != nil {
		t.Fatal("writable agent mount accepted")
	}
}

func TestFilesystemCounters(t *testing.T) {
	const block = 4096
	m := hostMount{point: "/", source: "/dev/sda", fsType: "ext4"}
	result, err := filesystemSnapshot(m, unix.Statfs_t{Bsize: block, Blocks: 10, Bfree: 3, Bavail: 0})
	if err != nil || result.TotalBytes != 10*block || result.UsedBytes != 7*block ||
		result.AvailableBytes != 0 || result.InodesTotal != 0 || result.InodesUsed != 0 {
		t.Fatal(result, err)
	}
	if _, err = filesystemSnapshot(m, unix.Statfs_t{Bsize: block, Blocks: 1, Bfree: 2}); err == nil {
		t.Fatal("invalid counters accepted")
	}
}

func TestInvalidMountInfo(t *testing.T) {
	for _, input := range []string{"", "10 1 bad / / rw - ext4 /dev/sda rw", "10 1 0:1 / / rw ext4 /dev/sda rw"} {
		if _, err := parseMounts(strings.NewReader(input)); err == nil {
			t.Fatal(input)
		}
	}
}
func TestAmbiguousSource(t *testing.T) {
	table := mountFixture(t, "10 1 8:1 / / rw - ext4 /dev/sda1 rw\n"+
		"11 10 8:2 / /other rw - ext4 /dev/sda1 rw\n"+
		"12 10 8:1 / /alias rw - ext4 /dev/alias rw\n")
	_, ambiguous := table.filesystems()
	if !ambiguous["/dev/sda1"] || !ambiguous["/dev/alias"] {
		t.Fatal(ambiguous)
	}
}
