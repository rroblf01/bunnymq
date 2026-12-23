package cluster

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/rroblf01/bunnymq/internal/raft"
)

// kvSM is a metadata state machine for tests: "k=v" commands.
type kvSM struct {
	mu sync.Mutex
	kv map[string]string
}

func (s *kvSM) Apply(e raft.Entry) any {
	if e.Type != raft.EntryNormal {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	var k, v string
	fmt.Sscanf(string(e.Data), "%s %s", &k, &v)
	old := s.kv[k]
	s.kv[k] = v
	return []byte("was:" + old)
}

func (s *kvSM) Snapshot() ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return json.Marshal(s.kv)
}

func (s *kvSM) Restore(sn *raft.Snapshot) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.kv = map[string]string{}
	return json.Unmarshal(sn.Data, &s.kv)
}

func (s *kvSM) get(k string) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.kv[k]
}

type testNode struct {
	n   *Node
	tr  *Transport
	st  *raft.Storage
	sm  *kvSM
	dir string
}

type testCluster struct {
	t     *testing.T
	net   *net3
	nodes map[string]*testNode
	names []string
}

func newTestCluster(t *testing.T, names ...string) *testCluster {
	c := &testCluster{t: t, net: &net3{addrs: map[string]string{}}, nodes: map[string]*testNode{}, names: names}
	t.Cleanup(func() {
		for _, name := range names {
			c.stop(name)
		}
	})
	return c
}

func (c *testCluster) start(name string) *testNode {
	tn := c.nodes[name]
	if tn == nil {
		tn = &testNode{dir: c.t.TempDir()}
		c.nodes[name] = tn
	}
	tn.tr = c.net.start(c.t, name, "cookie")
	st, err := raft.OpenStorage(tn.dir, false)
	if err != nil {
		c.t.Fatal(err)
	}
	tn.st, tn.sm = st, &kvSM{kv: map[string]string{}}
	tn.n = NewNode(NodeConfig{Transport: tn.tr, Storage: st, Metadata: tn.sm, Tick: 10 * time.Millisecond,
		Timeout: 5 * time.Second, FormationWait: time.Second, Discover: func() []string { return c.names }})
	return tn
}

func (c *testCluster) stop(name string) {
	tn := c.nodes[name]
	if tn == nil || tn.n == nil {
		return
	}
	tn.n.Stop()
	tn.tr.Close()
	_ = tn.st.Close()
	tn.n = nil
}

func (c *testCluster) startAll() {
	var wg sync.WaitGroup
	errs := make(chan error, len(c.names))
	for _, name := range c.names {
		tn := c.start(name)
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			if err := tn.n.Start(ctx); err != nil {
				errs <- err
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		c.t.Fatal(err)
	}
}

func (c *testCluster) waitMembers(want int) {
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		ok := true
		for _, tn := range c.nodes {
			if tn.n == nil {
				continue
			}
			info := tn.n.Info()
			if len(info.Voters) != want || info.Leader == "" {
				ok = false
			}
		}
		if ok {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	for name, tn := range c.nodes {
		if tn.n != nil {
			c.t.Logf("%s: %+v", name, tn.n.Info())
		}
	}
	c.t.Fatalf("the cluster did not reach %d voters", want)
}

func TestFormationAndProposals(t *testing.T) {
	c := newTestCluster(t, "rabbit@n1", "rabbit@n2", "rabbit@n3")
	c.startAll()
	c.waitMembers(3)
	// Every node proposes; each sees its own write at once.
	for i, name := range c.names {
		tn := c.nodes[name]
		out, err := tn.n.Propose(context.Background(), []byte(fmt.Sprintf("k%d v%d", i, i)))
		if err != nil || string(out) != "was:" {
			t.Fatalf("%s: %q %v", name, out, err)
		}
		if got := tn.sm.get(fmt.Sprintf("k%d", i)); got != fmt.Sprintf("v%d", i) {
			t.Fatalf("%s does not see its write: %q", name, got)
		}
	}
	out, err := c.nodes["rabbit@n2"].n.Propose(context.Background(), []byte("k0 again"))
	if err != nil || string(out) != "was:v0" {
		t.Fatalf("%q %v", out, err)
	}
	if got := c.nodes["rabbit@n1"].n.Running(); !slices.Equal(got, c.names) {
		t.Fatalf("running %v", got)
	}
}

func TestRestartAndForget(t *testing.T) {
	c := newTestCluster(t, "rabbit@n1", "rabbit@n2", "rabbit@n3")
	c.startAll()
	c.waitMembers(3)
	if _, err := c.nodes["rabbit@n1"].n.Propose(context.Background(), []byte("a 1")); err != nil {
		t.Fatal(err)
	}
	// A node restarts from its storage and still sees the data.
	c.stop("rabbit@n3")
	if _, err := c.nodes["rabbit@n2"].n.Propose(context.Background(), []byte("b 2")); err != nil {
		t.Fatalf("a majority could not commit: %v", err)
	}
	tn := c.start("rabbit@n3")
	if err := tn.n.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for tn.sm.get("b") != "2" && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	if tn.sm.get("a") != "1" || tn.sm.get("b") != "2" {
		t.Fatalf("restarted node has %v", tn.sm.kv)
	}
	// With two nodes down, changes time out.
	c.stop("rabbit@n2")
	c.stop("rabbit@n3")
	n1 := c.nodes["rabbit@n1"].n
	n1.cfg.Timeout = 2 * time.Second
	if _, err := n1.Propose(context.Background(), []byte("c 3")); err != ErrTimeout {
		t.Fatalf("a minority committed: %v", err)
	}
	c.start("rabbit@n2").n.Start(context.Background())
	c.waitMembers(3)
	// forget_cluster_node removes the stopped node.
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := c.nodes["rabbit@n2"].n.Forget(ctx, "rabbit@n3"); err != nil {
		t.Fatal(err)
	}
	delete(c.nodes, "rabbit@n3")
	c.waitMembers(2)
	if _, err := n1.Propose(context.Background(), []byte("d 4")); err != nil {
		t.Fatal(err)
	}
}

func TestLateJoiner(t *testing.T) {
	c := newTestCluster(t, "rabbit@n1", "rabbit@n2")
	c.startAll()
	c.waitMembers(2)
	if _, err := c.nodes["rabbit@n1"].n.Propose(context.Background(), []byte("x 1")); err != nil {
		t.Fatal(err)
	}
	// A third node is added to the configuration later and joins.
	c.names = append(c.names, "rabbit@n3")
	tn := c.start("rabbit@n3")
	if err := tn.n.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	c.waitMembers(3)
	deadline := time.Now().Add(5 * time.Second)
	for tn.sm.get("x") != "1" && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	if tn.sm.get("x") != "1" {
		t.Fatal("the joiner did not get the data")
	}
}

// blobSM keeps every entry it applies; its snapshots are files.
type blobSM struct {
	mu    sync.Mutex
	blobs [][]byte
}

func (s *blobSM) Apply(e raft.Entry) any {
	if e.Type == raft.EntryNormal {
		s.mu.Lock()
		s.blobs = append(s.blobs, e.Data)
		s.mu.Unlock()
	}
	return nil
}

func (s *blobSM) Snapshot() ([]byte, error) { return nil, errors.New("snapshots are files") }

func (s *blobSM) WriteSnapshot(w io.Writer) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, b := range s.blobs {
		if _, err := w.Write(binary.AppendUvarint(nil, uint64(len(b)))); err != nil {
			return err
		}
		if _, err := w.Write(b); err != nil {
			return err
		}
	}
	return nil
}

func (s *blobSM) Restore(sn *raft.Snapshot) error {
	data, err := os.ReadFile(sn.File)
	if err != nil {
		return err
	}
	var blobs [][]byte
	for len(data) > 0 {
		n, k := binary.Uvarint(data)
		if k <= 0 || uint64(len(data)-k) < n {
			return errors.New("corrupt snapshot")
		}
		blobs = append(blobs, data[k:k+int(n)])
		data = data[k+int(n):]
	}
	s.mu.Lock()
	s.blobs = blobs
	s.mu.Unlock()
	return nil
}

func (s *blobSM) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.blobs)
}

// TestSnapshotInChunks has a member that starts late receive a snapshot of
// several megabytes, written to a file and sent in chunks.
func TestSnapshotInChunks(t *testing.T) {
	c := newTestCluster(t, "rabbit@n1", "rabbit@n2", "rabbit@n3")
	c.startAll()
	c.waitMembers(3)
	members := c.names
	sms := map[string]*blobSM{}
	start := func(name string) *raft.Group {
		sms[name] = &blobSM{}
		g, err := c.nodes[name].n.StartGroup(GroupSpec{ID: "big", StateMachine: sms[name], Members: members,
			SnapshotAfter: func() uint64 { return 10 }})
		if err != nil {
			t.Fatal(err)
		}
		return g
	}
	start("rabbit@n1")
	start("rabbit@n2")
	blob := bytes.Repeat([]byte("x"), 64<<10)
	const n = 100 // 6.4 MB
	for i := 0; i < n; {
		var leader *raft.Group
		for _, name := range []string{"rabbit@n1", "rabbit@n2"} {
			if g := c.nodes[name].n.group("big"); g != nil && g.Status().Role == raft.Leader {
				leader = g
			}
		}
		if leader == nil {
			time.Sleep(10 * time.Millisecond)
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_, err := leader.Propose(ctx, blob)
		cancel()
		if err == nil {
			i++
		}
	}
	// n3 bootstraps from the same members but the log it needs is gone.
	g3 := start("rabbit@n3")
	deadline := time.Now().Add(30 * time.Second)
	for sms["rabbit@n3"].count() < n && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	if got := sms["rabbit@n3"].count(); got < n {
		t.Fatalf("n3 has %d of %d entries", got, n)
	}
	if g3.Status().Snapshot == 0 {
		t.Fatal("n3 caught up without a snapshot")
	}
}

// Two transfers of the image of one snapshot (another leader's, or the same
// leader's again while the member installs the first) must not share a file:
// the second starts at offset 0 and used to truncate what the first had left
// for the group to adopt, which then installed a short image.
func TestSnapshotTransfersDoNotShareAFile(t *testing.T) {
	st, err := raft.OpenStorage(t.TempDir(), false)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	n := &Node{cfg: NodeConfig{Storage: st}}
	image := bytes.Repeat([]byte("abcdefgh"), 1000)
	half := len(image) / 2
	const idx = 7

	// Transfer A sends all of its image; transfer B of the same snapshot
	// begins before A's image is adopted.
	if p, err := n.receiveSnapChunk("g", idx, 1, uint64(len(image)), true, 0, image[:half], false); p != "" || err != nil {
		t.Fatalf("a first chunk: %q %v", p, err)
	}
	pathA, err := n.receiveSnapChunk("g", idx, 1, uint64(len(image)), true, uint64(half), image[half:], true)
	if err != nil || pathA == "" {
		t.Fatalf("the last chunk of A: %q %v", pathA, err)
	}
	if _, err := n.receiveSnapChunk("g", idx, 2, uint64(len(image)), true, 0, image[:100], false); err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(pathA)
	if err != nil || !bytes.Equal(got, image) {
		t.Fatalf("A's image was disturbed by B: %d bytes, %v", len(got), err)
	}

	// An image that ends short is not handed over, and leaves nothing.
	pathC := st.IncomingSnapshotPath("g", idx) + fmt.Sprintf(".%016x", 3)
	if p, err := n.receiveSnapChunk("g", idx, 3, uint64(len(image)), true, 0, image[:half], true); p != "" || err == nil {
		t.Fatalf("a short image was accepted: %q %v", p, err)
	}
	if _, err := os.Stat(pathC); err == nil {
		t.Fatal("a short image was left on disk")
	}

	// A chunk that does not follow the ones received is refused.
	if _, err := n.receiveSnapChunk("g", idx, 4, uint64(len(image)), true, 0, image[:10], false); err != nil {
		t.Fatal(err)
	}
	if _, err := n.receiveSnapChunk("g", idx, 4, uint64(len(image)), true, 500, image[:10], false); err == nil {
		t.Fatal("a chunk with a gap was accepted")
	}

	// The legacy format (no id, no size) still works.
	pathL, err := n.receiveSnapChunk("g", idx, 0, 0, false, 0, image, true)
	if err != nil || pathL == "" {
		t.Fatalf("legacy: %q %v", pathL, err)
	}
}
