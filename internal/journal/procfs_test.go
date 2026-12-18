package journal

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/docker/docker/client"
	pb "github.com/swarm-deploy/node-journal/pkg/grpc-api/nodejournal/v1"
	bolt "go.etcd.io/bbolt"
	"google.golang.org/protobuf/proto"
)

const (
	bootA = "5bb560dd-147b-4eb3-bd87-13d51ad4b768"
	bootB = "30adb845-d593-44bc-8082-76b54cbba2c3"
	bootC = "8d7f1552-9fd8-433e-919f-5aed52902060"
)

func writeProcFile(t *testing.T, root, name, data string) {
	t.Helper()
	file := filepath.Join(root, name)
	if err := os.MkdirAll(filepath.Dir(file), 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(file+".new", []byte(data), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(file+".new", file); err != nil {
		t.Fatal(err)
	}
}

func writeBoot(t *testing.T, root, id string) {
	t.Helper()
	writeProcFile(t, root, "sys/kernel/random/boot_id", id+"\n")
}

func procStat(pid uint64, comm string, ticks uint64) string {
	return fmt.Sprintf("%d (%s) S%s %d 23 24\n", pid, comm, strings.Repeat(" 0", startTimeIndex-1), ticks)
}

func writeDockerd(t *testing.T, root string, pid, ticks uint64) {
	t.Helper()
	writeProcFile(t, root, fmt.Sprintf("%d/comm", pid), dockerComm+"\n")
	writeProcFile(t, root, fmt.Sprintf("%d/stat", pid), procStat(pid, dockerComm, ticks))
}

func removeProcPath(t *testing.T, root, name string) {
	t.Helper()
	if err := os.RemoveAll(filepath.Join(root, name)); err != nil {
		t.Fatal(err)
	}
}

func openProcfsSpool(t *testing.T, path string) *Spool {
	t.Helper()
	spool, err := OpenSpool(path, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	return spool
}

func reopenProcfsSpool(t *testing.T, spool *Spool, path string) *Spool {
	t.Helper()
	if err := spool.Close(); err != nil {
		t.Fatal(err)
	}
	return openProcfsSpool(t, path)
}

func pendingProcfs(t *testing.T, spool *Spool) []*pb.IncomingEvent {
	t.Helper()
	pending, err := spool.Pending(20)
	if err != nil {
		t.Fatal(err)
	}
	return pending
}

func TestProcfsTransitionsAcrossSpoolReopen(t *testing.T) {
	root, db := t.TempDir(), filepath.Join(t.TempDir(), "spool.db")
	spool := openProcfsSpool(t, db)
	defer func() { _ = spool.Close() }()
	at := time.Date(2026, 12, 17, 7, 0, 0, 0, time.FixedZone("local", 3600))
	cases := []struct {
		name, boot, node string
		pid, ticks       uint64
		want             string
	}{
		{"missing boot", "", "worker", 10, 100, ""},
		{"initial baseline", bootA, "worker", 10, 100, ""},
		{"unchanged after reopen", bootA, "worker", 10, 100, ""},
		{"new PID", bootA, "worker", 11, 200, "restarted"},
		{"reused PID", bootA, "worker", 11, 300, "restarted"},
		{"new boot and process", bootB, "worker", 20, 200, "rebooted"},
		{"new boot without Docker", bootC, "worker", 0, 0, "rebooted"},
		{"first Docker in that boot", bootC, "worker", 11, 300, ""},
		{"malformed boot", "bad", "worker", 17, 600, ""},
		{"previous boot baseline survives", bootC, "worker", 11, 300, ""},
		{"temporary loss of process", bootC, "worker", 0, 0, ""},
		{"previous process still known", bootC, "worker", 11, 301, "restarted"},
		{"different node starts fresh", bootB, "other", 99, 99, ""},
	}
	var expected uint64
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			for _, name := range []string{"10", "11", "17", "20", "99", "sys"} {
				removeProcPath(t, root, name)
			}
			if tc.boot != "" {
				writeBoot(t, root, tc.boot)
			}
			if tc.pid != 0 {
				writeDockerd(t, root, tc.pid, tc.ticks)
			}
			snapshot := readProcfs(os.DirFS(root), tc.node)
			inserted, err := spool.recordProcfs(snapshot, "engine", procfsTimes{boot: at, daemon: at})
			if err != nil || inserted != (tc.want != "") {
				t.Fatalf("recordProcfs inserted=%v, err=%v, want %q", inserted, err, tc.want)
			}
			if inserted {
				expected++
				verifyProcfsEvent(t, pendingProcfs(t, spool)[expected-1], expected, tc.want, at)
			}
			spool = reopenProcfsSpool(t, spool, db)
		})
	}
	if events := pendingProcfs(t, spool); uint64(len(events)) != expected {
		t.Fatalf("pending after reopen = %d, want %d", len(events), expected)
	}
}

func verifyProcfsEvent(t *testing.T, event *pb.IncomingEvent, sequence uint64, action string, at time.Time) {
	t.Helper()
	objectType, actorID := "daemon", "engine"
	if action == "rebooted" {
		objectType, actorID = "node", "worker"
	}
	if event.Sequence != sequence || event.Source != "procfs" || event.Scope != "local" ||
		event.ObjectType != objectType || event.Action != action || event.ActorId != actorID ||
		!event.OccurredAt.AsTime().Equal(at) || len(event.Attributes) != 0 ||
		!regexp.MustCompile(`^[a-f0-9]{64}$`).MatchString(event.GetSourceEventId()) {
		t.Fatalf("incorrect procfs event: %v", event)
	}
}

type removeStatOnRead struct {
	fs.FS
	remove func()
}

func (f removeStatOnRead) Open(name string) (fs.File, error) {
	if name == "10/stat" {
		f.remove()
	}
	return f.FS.Open(name)
}

func TestReadProcfsProcessIdentity(t *testing.T) {
	root := t.TempDir()
	writeBoot(t, root, bootA)
	writeDockerd(t, root, 10, 101)
	writeProcFile(t, root, "9/comm", "dockerd-helper\n")
	writeProcFile(t, root, "9/stat", procStat(9, "a name ) with ( punctuation", 999))
	proc := os.DirFS(root)
	if got := readProcfs(proc, "worker").Daemon; got != (daemonProcess{10, 101}) {
		t.Fatalf("dockerd identity = %+v", got)
	}
	writeDockerd(t, root, 12, 102)
	if got := readProcfs(proc, "worker"); got.BootID != bootA || got.Daemon.PID != 0 {
		t.Fatalf("ambiguous daemons yielded %+v", got)
	}
	removeProcPath(t, root, "12")
	writeProcFile(t, root, "10/stat", procStat(10, "dockerd ) (other", 101))
	if got := readProcfs(proc, "worker"); got.Daemon.PID != 0 {
		t.Fatalf("mismatched stat comm yielded %+v", got)
	}
	writeProcFile(t, root, "10/stat", "10 (dockerd) malformed\n")
	if got := readProcfs(proc, "worker"); got.Daemon.PID != 0 {
		t.Fatalf("corrupt stat yielded %+v", got)
	}
	writeDockerd(t, root, 10, 101)
	disappearing := removeStatOnRead{proc, func() { removeProcPath(t, root, "10") }}
	if got := readProcfs(disappearing, "worker"); got.BootID != bootA || got.Daemon.PID != 0 {
		t.Fatalf("disappearing process yielded %+v", got)
	}
}

func TestProcfsSpoolFullRollsBackAndRetriesAfterAck(t *testing.T) {
	root := t.TempDir()
	spool := openProcfsSpool(t, filepath.Join(t.TempDir(), "spool.db"))
	defer spool.Close()
	at := time.Now().UTC()
	writeBoot(t, root, bootA)
	writeDockerd(t, root, 10, 100)
	times := procfsTimes{boot: at, daemon: at}
	if _, err := spool.recordProcfs(readProcfs(os.DirFS(root), "worker"), "engine", times); err != nil {
		t.Fatal(err)
	}
	fp := []byte("fingerprint")
	docker := CollectorEvent("gap_detected", at)
	docker.ActorId = strings.Repeat("a", 512)
	if inserted, err := spool.AppendDocker(docker, fp); err != nil || !inserted {
		t.Fatalf("seed Docker event: %v, %v", inserted, err)
	}
	before := procfsSpoolStats(t, spool)
	spool.maxBytes = before.PendingBytes
	writeBoot(t, root, bootB)
	snapshot := readProcfs(os.DirFS(root), "worker")
	if inserted, err := spool.recordProcfs(snapshot, "engine", times); inserted || !errors.Is(err, ErrSpoolFull) {
		t.Fatalf("full spool: %v, %v", inserted, err)
	}
	if after := procfsSpoolStats(t, spool); before != after {
		t.Fatalf("rollback changed stats: before=%+v, after=%+v", before, after)
	}
	writeProcFile(t, root, "stat", "btime 1700000000\n")
	observer := &procfsObserver{root: root, engineID: "engine"}
	recorded := make(chan error, 1)
	go func() { recorded <- observer.record(t.Context(), spool, NewMetrics("procfs", spool), snapshot) }()
	if err := spool.Acknowledge(1); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-recorded:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("procfs append did not resume after ACK")
	}
	events := pendingProcfs(t, spool)
	if len(events) != 1 || events[0].Sequence != 2 || events[0].Action != "rebooted" {
		t.Fatalf("retry pending = %v", events)
	}
	verifyProcfsEvent(t, events[0], 2, "rebooted", time.Unix(1700000000, 0))
	if after := procfsSpoolStats(t, spool); after.PendingBytes != uint64(proto.Size(events[0])) {
		t.Fatalf("incorrect serialized pending bytes: %+v", after)
	}
	verifyProcfsSpoolCursor(t, spool, at, fp)
	differentTime := procfsEvent("node", "rebooted", "worker", snapshot, at.Add(time.Hour))
	if differentTime.GetSourceEventId() != events[0].GetSourceEventId() {
		t.Fatal("source identity depends on detection time")
	}
}

func procfsSpoolStats(t *testing.T, spool *Spool) SpoolStats {
	t.Helper()
	stats, err := spool.Stats()
	if err != nil {
		t.Fatal(err)
	}
	return stats
}

func verifyProcfsSpoolCursor(t *testing.T, spool *Spool, at time.Time, fp []byte) {
	t.Helper()
	if cursor, err := spool.CursorTime(); err != nil || !cursor.Equal(at) {
		t.Fatalf("Docker cursor changed: %v, %v", cursor, err)
	}
	if fingerprint, err := spool.DockerFingerprint(); err != nil || string(fingerprint) != string(fp) {
		t.Fatalf("Docker fingerprint changed: %x, %v", fingerprint, err)
	}
}

func TestProcfsReconnectWithoutDockerMessages(t *testing.T) {
	root := t.TempDir()
	writeBoot(t, root, bootA)
	writeDockerd(t, root, 10, 100)
	spool := openProcfsSpool(t, filepath.Join(t.TempDir(), "spool.db"))
	defer spool.Close()
	// Linux limits filesystem Unix socket addresses to 107 bytes.
	socketDir, dirErr := os.MkdirTemp("", "procfs-")
	if dirErr != nil {
		t.Fatal(dirErr)
	}
	t.Cleanup(func() { _ = os.RemoveAll(socketDir) })
	socket := filepath.Join(socketDir, "docker.sock")
	listener, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	first := make(chan struct{})
	reconnect := make(chan struct{})
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasSuffix(r.URL.Path, "/events") {
			http.NotFound(w, r)
			return
		}
		w.WriteHeader(http.StatusOK)
		if http.NewResponseController(w).Flush() != nil {
			return
		}
		select {
		case <-first:
			<-r.Context().Done()
		default:
			close(first)
			<-reconnect
		}
	})
	server := http.Server{ReadHeaderTimeout: time.Second, Handler: handler}
	go func() { _ = server.Serve(listener) }()
	defer server.Close()
	docker, err := client.NewClientWithOpts(client.WithHost("unix://"+socket), client.WithVersion("1.45"))
	if err != nil {
		t.Fatal(err)
	}
	defer docker.Close()
	collector := NewCollector(docker, spool, NewMetrics("procfs", spool))
	collector.WithProcfs(root, "tcp://remote:2376", "worker", "engine")
	if collector.procfs != nil {
		t.Fatal("remote Docker endpoint enabled host procfs")
	}
	collector.WithProcfs(root, docker.DaemonHost(), "worker", "engine")
	// Drive the observer with stream responses alone, without Run's startup trigger.
	done := make(chan struct{})
	go func() {
		defer close(done)
		collector.procfs.run(ctx, spool, collector.metrics)
	}()
	defer func() {
		cancel()
		<-done
	}()
	streamDone := make(chan error, 1)
	go func() {
		_, streamErr := collector.collectStream(ctx, time.Unix(0, 0), nil)
		streamDone <- streamErr
	}()
	select {
	case <-first:
	case <-time.After(5 * time.Second):
		t.Fatal("first Docker Events subscription was not opened")
	}
	waitProcfsBaseline(t, spool)
	writeDockerd(t, root, 10, 101)
	close(reconnect)
	select {
	case <-streamDone:
	case <-time.After(5 * time.Second):
		t.Fatal("first Docker Events subscription stayed open")
	}
	go func() {
		_, streamErr := collector.collectStream(ctx, time.Unix(0, 0), nil)
		streamDone <- streamErr
	}()
	select {
	case <-spool.changed:
		events := pendingProcfs(t, spool)
		if len(events) != 1 || events[0].Action != "restarted" {
			t.Fatalf("quiet reconnect pending = %v", events)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("quiet reconnect did not detect the new process")
	}
}

func waitProcfsBaseline(t *testing.T, spool *Spool) {
	t.Helper()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	timeout := time.NewTimer(5 * time.Second)
	defer timeout.Stop()
	for {
		found := false
		if err := spool.db.View(func(tx *bolt.Tx) error {
			found = tx.Bucket(metaBucket).Get(procfsSnapshotKey) != nil
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if found {
			return
		}
		select {
		case <-ticker.C:
		case <-timeout.C:
			t.Fatal("quiet subscription did not record a baseline")
		}
	}
}

func TestProcfsLateObservationUsesBootAndDaemonStart(t *testing.T) {
	root := t.TempDir()
	spool := openProcfsSpool(t, filepath.Join(t.TempDir(), "spool.db"))
	defer spool.Close()
	observer := procfsObserver{root: root, nodeID: "worker", engineID: "engine"}
	metrics := NewMetrics("timing", spool)
	boot := time.Unix(1_700_000_000, 0).UTC()
	hz := clockTicksPerSecond()
	if hz == 0 {
		t.Fatal("CLK_TCK unavailable")
	}
	writeBoot(t, root, bootA)
	writeProcFile(t, root, "stat", "btime 1699999000\n")
	writeDockerd(t, root, 10, hz)
	observer.observe(t.Context(), spool, metrics)

	// Docker replay can precede both procfs observations in the spool.
	containerStart := boot.Add(30 * time.Second)
	if _, err := spool.AppendDocker(testEvent(containerStart, "start"), []byte("start")); err != nil {
		t.Fatal(err)
	}
	writeProcFile(t, root, "stat", "cpu  1 1 1 1\nintr 123\nbtime 1700000000\nprocesses 10\n")
	writeBoot(t, root, bootB)
	writeDockerd(t, root, 10, 2*hz)
	observer.observe(t.Context(), spool, metrics)
	writeDockerd(t, root, 10, 12*hz+hz/2)
	observer.observe(t.Context(), spool, metrics)
	// Changing only the wall clock must not produce another event.
	writeProcFile(t, root, "stat", "btime 1700000001\n")
	observer.observe(t.Context(), spool, metrics)
	events := pendingProcfs(t, spool)
	if len(events) != 3 || !events[0].OccurredAt.AsTime().Equal(containerStart) {
		t.Fatalf("unexpected spool: %v", events)
	}
	verifyProcfsEvent(t, events[1], 2, "rebooted", boot)
	verifyProcfsEvent(t, events[2], 3, "restarted", boot.Add(12500*time.Millisecond))
}

func TestProcfsTimeFallback(t *testing.T) {
	root := t.TempDir()
	now := time.Unix(1_700_000_000, 0).UTC()
	for _, stat := range []string{"", "cpu 0 0\n", "btime invalid\n", "btime 0\n", "btime 1700000001\n"} {
		if stat != "" {
			writeProcFile(t, root, "stat", stat)
		}
		times, err := readProcfsTimes(os.DirFS(root), 101, now)
		if err == nil || !times.boot.Equal(now) || !times.daemon.Equal(now) {
			t.Fatalf("stat=%q: times=%v, err=%v", stat, times, err)
		}
	}
	writeProcFile(t, root, "stat", "btime 1699999900\n")
	times, err := readProcfsTimes(os.DirFS(root), 0, now)
	if err != nil || !times.boot.Equal(now.Add(-100*time.Second)) {
		t.Fatalf("boot without dockerd: %v, %v", times, err)
	}
	for _, tc := range []struct{ ticks, hz uint64 }{{1, 0}, {10001, 100}, {^uint64(0), 100}} {
		got, startErr := daemonStartTime(times.boot.Unix(), tc.ticks, tc.hz, now)
		if startErr == nil || !got.Equal(now) {
			t.Fatalf("invalid start %+v: %v, %v", tc, got, startErr)
		}
	}
	start, err := daemonStartTime(times.boot.Unix(), 375, 250, now)
	if err != nil || !start.Equal(times.boot.Add(1500*time.Millisecond)) {
		t.Fatalf("fractional process start: %v, %v", start, err)
	}
}
