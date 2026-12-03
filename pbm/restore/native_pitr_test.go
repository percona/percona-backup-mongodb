package restore

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/mongodb/mongo-tools/common/db"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/percona/percona-backup-mongodb/pbm/compress"
	"github.com/percona/percona-backup-mongodb/pbm/defs"
	"github.com/percona/percona-backup-mongodb/pbm/log"
	"github.com/percona/percona-backup-mongodb/pbm/oplog"
	"github.com/percona/percona-backup-mongodb/pbm/storage"
	"github.com/percona/percona-backup-mongodb/pbm/storage/fs"
	"github.com/percona/percona-backup-mongodb/pbm/topo"
)

// These tests don't need a mongod: go test ./pbm/restore -bench=NONE -run NativePITR

func nts(t, i uint32) bson.Timestamp { return bson.Timestamp{T: t, I: i} }

func chunk(name string, start, end bson.Timestamp) nativePITRChunk {
	return nativePITRChunk{fname: name, start: start, end: end}
}

func chainNames(c []nativePITRChunk) []string {
	names := make([]string, len(c))
	for i := range c {
		names[i] = c[i].fname
	}
	return names
}

func TestNativePITRChain(t *testing.T) {
	// adjacent PBM chunks share their boundary entry
	a := chunk("a", nts(100, 1), nts(200, 5))
	b := chunk("b", nts(200, 5), nts(300, 2))
	c := chunk("c", nts(300, 2), nts(400, 9))

	cases := []struct {
		name     string
		chunks   []nativePITRChunk
		from, to bson.Timestamp
		want     []string
		wantErr  bool
	}{
		{"contiguous, unsorted input", []nativePITRChunk{c, a, b}, nts(150, 0), nts(350, 0), []string{"a", "b", "c"}, false},
		// a chunk includes its start entry (slicer copies ts >= start)
		{"from on a boundary", []nativePITRChunk{a, b, c}, nts(200, 5), nts(250, 0), []string{"b"}, false},
		{"to on a boundary", []nativePITRChunk{a, b, c}, nts(150, 0), nts(300, 2), []string{"a", "b"}, false},
		{"single chunk", []nativePITRChunk{a, b, c}, nts(110, 0), nts(190, 0), []string{"a"}, false},
		{"overlapping duplicate takes furthest", []nativePITRChunk{a, chunk("a2", nts(100, 1), nts(250, 0)), b, c},
			nts(150, 0), nts(240, 0), []string{"a2"}, false},
		{"gap", []nativePITRChunk{a, c}, nts(150, 0), nts(350, 0), nil, true},
		{"from before first chunk", []nativePITRChunk{a, b, c}, nts(50, 0), nts(150, 0), nil, true},
		{"to after last chunk", []nativePITRChunk{a, b, c}, nts(150, 0), nts(500, 0), nil, true},
		{"no chunks", nil, nts(150, 0), nts(350, 0), nil, true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := nativePITRChain(tc.chunks, tc.from, tc.to)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("expected error, got chain %v", chainNames(got))
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			names := chainNames(got)
			if len(names) != len(tc.want) {
				t.Fatalf("chain %v, want %v", names, tc.want)
			}
			for i := range names {
				if names[i] != tc.want[i] {
					t.Fatalf("chain %v, want %v", names, tc.want)
				}
			}
		})
	}
}

func entry(t *testing.T, at bson.Timestamp) bson.Raw {
	t.Helper()
	b, err := bson.Marshal(bson.D{{"ts", at}, {"op", "n"}, {"ns", ""}, {"o", bson.D{}}})
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func batchTS(t *testing.T, l *nativePITRLoader) []bson.Timestamp {
	t.Helper()
	out := make([]bson.Timestamp, len(l.batch))
	for i, d := range l.batch {
		out[i].T, out[i].I, _ = d.Lookup("ts").TimestampOK()
	}
	return out
}

func op(t *testing.T, at bson.Timestamp, o string) bson.Raw {
	t.Helper()
	b, err := bson.Marshal(bson.D{{"ts", at}, {"t", int64(1)}, {"op", o}, {"ns", "db.c"}, {"o", bson.D{}}})
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestNativePITRLoaderAdd(t *testing.T) {
	// restored oplog top 200-5; target 300-0
	newLoader := func() *nativePITRLoader {
		return &nativePITRLoader{from: nts(200, 5), end: nts(300, 0)}
	}
	feed := func(t *testing.T, l *nativePITRLoader, docs ...bson.Raw) error {
		t.Helper()
		for _, d := range docs {
			done, err := l.add(d)
			if err != nil {
				return err
			}
			if done {
				break
			}
		}
		return nil
	}
	expect := func(t *testing.T, l *nativePITRLoader, want ...bson.Timestamp) {
		t.Helper()
		got := batchTS(t, l)
		if len(got) != len(want) {
			t.Fatalf("loaded %v, want %v", got, want)
		}
		for i := range got {
			if got[i] != want[i] {
				t.Fatalf("loaded %v, want %v", got, want)
			}
		}
	}

	t.Run("skips up to from, loads (from, end], stops after end", func(t *testing.T) {
		l := newLoader()
		err := feed(t, l, op(t, nts(150, 1), "i"), op(t, nts(200, 5), "i"),
			op(t, nts(200, 6), "i"), op(t, nts(250, 1), "d"), op(t, nts(300, 0), "i"), op(t, nts(300, 1), "i"))
		if err != nil {
			t.Fatal(err)
		}
		expect(t, l, nts(200, 6), nts(250, 1), nts(300, 0))
		if l.last != nts(300, 0) {
			t.Fatalf("last %v", l.last)
		}
	})

	t.Run("noops are loaded as is", func(t *testing.T) {
		l := newLoader()
		if err := feed(t, l, op(t, nts(210, 0), "n"), op(t, nts(220, 0), "i")); err != nil {
			t.Fatal(err)
		}
		expect(t, l, nts(210, 0), nts(220, 0))
	})

	t.Run("overlapping chunk heads are deduplicated", func(t *testing.T) {
		l := newLoader()
		// chunk 1
		if err := feed(t, l, op(t, nts(200, 5), "i"), op(t, nts(220, 0), "i"), op(t, nts(240, 0), "i")); err != nil {
			t.Fatal(err)
		}
		// chunk 2 starts before the end of chunk 1
		l.inChunk = false
		if err := feed(t, l, op(t, nts(220, 0), "i"), op(t, nts(240, 0), "i"), op(t, nts(260, 0), "i")); err != nil {
			t.Fatal(err)
		}
		expect(t, l, nts(220, 0), nts(240, 0), nts(260, 0))
	})

	t.Run("timestamps going backwards inside a chunk fail", func(t *testing.T) {
		l := newLoader()
		err := feed(t, l, op(t, nts(200, 5), "i"), op(t, nts(240, 0), "i"), op(t, nts(220, 0), "i"))
		if err == nil {
			t.Fatal("expected error")
		}
	})

	t.Run("entry without ts", func(t *testing.T) {
		l := newLoader()
		b, _ := bson.Marshal(bson.D{{"op", "n"}})
		if _, err := l.add(b); err == nil {
			t.Fatal("expected error")
		}
	})
}

func TestNativePITRCoverage(t *testing.T) {
	a := chunk("a", nts(100, 1), nts(200, 5))
	b := chunk("b", nts(200, 5), nts(300, 2))
	c := chunk("c", nts(300, 2), nts(400, 9))
	old := chunk("old", nts(10, 0), nts(50, 0)) // separate earlier segment

	if from := nativePITRCoverage([]nativePITRChunk{c, old, b, a}, nts(350, 0)); from != nts(100, 1) {
		t.Fatalf("from %v, want start of a", from)
	}
	if from := nativePITRCoverage([]nativePITRChunk{a, c}, nts(350, 0)); from != nts(300, 2) {
		t.Fatalf("gap: from %v, want start of c", from)
	}
	if from := nativePITRCoverage([]nativePITRChunk{a, b}, nts(500, 0)); from != nts(500, 0) {
		t.Fatalf("not covered: from %v, want target", from)
	}
}

func TestNativePITRParseChunkNames(t *testing.T) {
	files := []storage.FileInfo{
		{Name: "20260930/20260930090934-5181.20260930091934-5170.oplog.s2"},
		{Name: "20260930/20260930091934-5170.20260930092934-3.oplog.gz"},
		{Name: "20260930/20260930092934-3.20260930093934-1.oplog"},
		{Name: "20260930/garbage.txt"},
	}
	got := parseNativePITRChunks("rs01", files, log.DiscardEvent)
	want := []nativePITRChunk{
		{
			fname: "pbmPitr/rs01/20260930/20260930090934-5181.20260930091934-5170.oplog.s2",
			start: nts(1790759374, 5181), end: nts(1790759974, 5170), comp: compress.CompressionTypeS2,
		},
		{
			fname: "pbmPitr/rs01/20260930/20260930091934-5170.20260930092934-3.oplog.gz",
			start: nts(1790759974, 5170), end: nts(1790760574, 3), comp: compress.CompressionTypeGZIP,
		},
		{
			fname: "pbmPitr/rs01/20260930/20260930092934-3.20260930093934-1.oplog",
			start: nts(1790760574, 3), end: nts(1790761174, 1), comp: compress.CompressionTypeNone,
		},
	}
	if len(got) != len(want) {
		t.Fatalf("got %d chunks, want %d: %+v", len(got), len(want), got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("chunk %d:\n got %+v\nwant %+v", i, got[i], want[i])
		}
	}
}

// A chunk written the way the slicer writes it must read back through
// loadChunk's decode path with every ts intact.
func TestNativePITRChunkRoundTrip(t *testing.T) {
	dir := t.TempDir()
	stg, err := fs.New(&fs.Config{Path: dir})
	if err != nil {
		t.Fatal(err)
	}

	start, end := nts(1790758174, 5181), nts(1790758174, 5190)
	name := oplog.FormatChunkFilepath("rs01", start, end, compress.CompressionTypeS2)

	var buf bytes.Buffer
	w, err := compress.Compress(&buf, compress.CompressionTypeS2, nil)
	if err != nil {
		t.Fatal(err)
	}
	for i := start.I; i <= end.I; i++ {
		b, _ := bson.Marshal(bson.D{{"ts", nts(start.T, i)}, {"op", "n"}, {"o", bson.D{{"msg", "x"}}}})
		if _, err := w.Write(b); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if err := stg.Save(name, &buf); err != nil {
		t.Fatal(err)
	}

	files, err := stg.List("pbmPitr/rs01", "")
	if err != nil {
		t.Fatal(err)
	}
	chunks := parseNativePITRChunks("rs01", files, log.DiscardEvent)
	if len(chunks) != 1 || chunks[0].fname != name {
		t.Fatalf("chunks %+v, want %s", chunks, name)
	}

	sr, err := stg.SourceReader(chunks[0].fname)
	if err != nil {
		t.Fatal(err)
	}
	defer sr.Close()
	rdr, err := compress.Decompress(sr, chunks[0].comp)
	if err != nil {
		t.Fatal(err)
	}
	src := db.NewBufferlessBSONSource(rdr)
	src.SetMaxBSONSize(nativePITRMaxEntrySize)
	n := 0
	for doc := src.LoadNext(); doc != nil; doc = src.LoadNext() {
		if _, _, ok := bson.Raw(doc).Lookup("ts").TimestampOK(); !ok {
			t.Fatalf("entry %d without ts", n)
		}
		n++
	}
	if src.Err() != nil {
		t.Fatal(src.Err())
	}
	if n != int(end.I-start.I+1) {
		t.Fatalf("read %d entries, want %d", n, end.I-start.I+1)
	}
}

func TestNativeBigDocsSupported(t *testing.T) {
	for _, c := range []struct {
		v    []int
		want bool
	}{
		{[]int{6, 0, 15}, false},
		{[]int{7, 0, 5}, false},
		{[]int{7, 0, 6}, true},
		{[]int{7, 0, 14}, true},
		{[]int{7, 3, 0}, false},
		{[]int{8, 0, 0}, true},
		{nil, false},
	} {
		if got := nativeBigDocsSupported(c.v); got != c.want {
			t.Errorf("%v: got %v, want %v", c.v, got, c.want)
		}
	}
}

// restore-finish after an agent restart rebuilds the restore from ext.dump:
// the native PITR mode must survive it, or the window is silently not loaded.
func TestNativePITRExtDumpRoundTrip(t *testing.T) {
	for _, native := range []bool{true, false} {
		t.Run(fmt.Sprintf("native=%v", native), func(t *testing.T) {
			dir := t.TempDir()
			stg, err := fs.New(&fs.Config{Path: dir})
			if err != nil {
				t.Fatal(err)
			}
			cfgPath := filepath.Join(t.TempDir(), "pbm.yaml")
			cfg := fmt.Sprintf("storage:\n  type: filesystem\n  filesystem:\n    path: %s\n", dir)
			if err := os.WriteFile(cfgPath, []byte(cfg), 0o600); err != nil {
				t.Fatal(err)
			}

			const name, rs, node = "2026-01-01T00:00:00Z", "rs0", "node0:27017"
			r := &PhysRestore{
				stg:           stg,
				name:          name,
				rsConf:        &topo.RSConfig{ID: rs},
				nodeInfo:      &topo.NodeInfo{Me: node, SetName: rs},
				restoreTS:     nts(100, 1),
				syncPathNode:  fmt.Sprintf("%s/%s/rs.%s/node.%s", defs.PhysRestoresDir, name, rs, node),
				nativePITR:    native,
				nativeBigDocs: native,
			}
			if native {
				r.nativePITRTS = nts(200, 2)
			}
			if err := r.extDumpFromPhysRestore(&RestoreMeta{Name: name}); err != nil {
				t.Fatal(err)
			}

			l := log.New(nil, rs, node).NewEvent("restore", name, "", bson.Timestamp{})
			got, _, err := physRestoreFromExtDump(l, &ExtFinishCmd{
				RestoreName: name, CfgPath: cfgPath, RS: rs, Node: node,
			})
			if err != nil {
				t.Fatal(err)
			}
			defer got.closeStorages()

			if got.nativePITR != native || got.nativeBigDocs != native {
				t.Errorf("nativePITR %v, nativeBigDocs %v after restore-finish; want %v",
					got.nativePITR, got.nativeBigDocs, native)
			}
			if got.restoreTS != r.restoreTS {
				t.Errorf("restoreTS %v, want %v", got.restoreTS, r.restoreTS)
			}
			if got.nativePITRTS != r.nativePITRTS {
				t.Errorf("nativePITRTS %v, want %v", got.nativePITRTS, r.nativePITRTS)
			}
		})
	}
}

func TestNativePITRChunkShortRead(t *testing.T) {
	dir := t.TempDir()
	stg, err := fs.New(&fs.Config{Path: dir})
	if err != nil {
		t.Fatal(err)
	}

	start, end := nts(1790758174, 1), nts(1790758174, 20)
	name := oplog.FormatChunkFilepath("rs01", start, end, compress.CompressionTypeS2)

	var buf bytes.Buffer
	w, err := compress.Compress(&buf, compress.CompressionTypeS2, nil)
	if err != nil {
		t.Fatal(err)
	}
	cut := 0 // end of the first s2 block
	for i := start.I; i <= end.I; i++ {
		b, _ := bson.Marshal(bson.D{{"ts", nts(start.T, i)}, {"op", "n"}, {"o", bson.D{{"msg", "x"}}}})
		if _, err := w.Write(b); err != nil {
			t.Fatal(err)
		}
		if i == 10 {
			if err := w.(interface{ Flush() error }).Flush(); err != nil {
				t.Fatal(err)
			}
			cut = buf.Len()
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	full := buf.Bytes()
	if err := stg.Save(name, bytes.NewReader(full)); err != nil {
		t.Fatal(err)
	}

	files, err := stg.List("pbmPitr/rs01", "")
	if err != nil {
		t.Fatal(err)
	}
	chunks := parseNativePITRChunks("rs01", files, log.DiscardEvent)
	if len(chunks) != 1 || chunks[0].size != int64(len(full)) {
		t.Fatalf("chunks %+v, want one of %d bytes", chunks, len(full))
	}

	// every entry is at or before from: read and skipped, nothing inserted
	load := func() error {
		l := &nativePITRLoader{from: nts(1790758175, 0), end: nts(1790758177, 0), lastLog: time.Now()}
		_, err := l.loadChunk(stg, chunks[0], func(string, ...any) {})
		return err
	}

	if err := load(); err != nil {
		t.Fatalf("whole object: %v", err)
	}

	// the read now ends at a block boundary, before the object's listed size
	if err := os.WriteFile(filepath.Join(dir, name), full[:cut], 0o600); err != nil {
		t.Fatal(err)
	}
	err = load()
	if err == nil || !strings.Contains(err.Error(), "short read") {
		t.Fatalf("object cut at a block boundary: want a short read error, got %v", err)
	}
}

func TestNativeReplayApplied(t *testing.T) {
	// log lines as mongod 7.0 writes them
	const (
		other = `{"t":{"$date":"2026-12-03T13:00:00.000+00:00"},"s":"I","c":"REPL","id":21546,` +
			`"ctx":"initandlisten","msg":"Recovering from an unstable checkpoint","attr":{}}`
		noop = `{"t":{"$date":"2026-12-03T13:00:00.000+00:00"},"s":"I","c":"REPL","id":21547,` +
			`"ctx":"initandlisten","msg":"No oplog entries to apply for recovery. appliedThrough is null"}`
		done = `{"t":{"$date":"2026-12-03T13:00:01.000+00:00"},"s":"I","c":"REPL","id":21536,` +
			`"ctx":"initandlisten","msg":"Completed oplog application for recovery","attr":{"numOpsApplied":4111,` +
			`"numBatches":10,"applyThroughOpTime":{"ts":{"$timestamp":{"t":1796305246,"i":2025}},"t":2}}}`
	)
	top := nts(1796305246, 2025)

	cases := []struct {
		name    string
		lines   []string
		top     bson.Timestamp
		wantOps int64
		wantErr bool
	}{
		{"applied up to top", []string{other, done}, top, 4111, false},
		{"applied short of top", []string{other, done}, nts(1796305246, 2026), 0, true},
		{"nothing applied", []string{other, noop}, top, 0, true},
		{"not json", []string{"garbage", done}, top, 4111, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			logpath := filepath.Join(t.TempDir(), "mongod.log")
			if err := os.WriteFile(logpath, []byte(strings.Join(tc.lines, "\n")+"\n"), 0o600); err != nil {
				t.Fatal(err)
			}
			ops, err := nativeReplayApplied(logpath, tc.top)
			if tc.wantErr {
				if err == nil {
					t.Fatal("expected error")
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if ops != tc.wantOps {
				t.Fatalf("ops %d, want %d", ops, tc.wantOps)
			}
		})
	}
}
