package restore

// Native PITR for external restores.
//
// Instead of replaying the PITR window with applyOps after the restore
// (`pbm oplog-replay`), the window's oplog entries are appended to the
// restored node's own local.oplog.rs on a standalone mongod, and mongod's
// native oplog applier (startup recovery) replays them.
//
// PITR chunks are raw copies of oplog.rs entries (see oplog.OplogBackup), so
// the entries are inserted unmodified. The server prepends an _id to each one,
// which OplogEntryBase allows.

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"os"
	"path"
	"sort"
	"time"

	"github.com/mongodb/mongo-tools/common/db"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/percona/percona-backup-mongodb/pbm/compress"
	"github.com/percona/percona-backup-mongodb/pbm/defs"
	"github.com/percona/percona-backup-mongodb/pbm/errors"
	"github.com/percona/percona-backup-mongodb/pbm/log"
	"github.com/percona/percona-backup-mongodb/pbm/oplog"
	"github.com/percona/percona-backup-mongodb/pbm/storage"
	"github.com/percona/percona-backup-mongodb/pbm/util"
)

const (
	nativePITRBatchDocs  = 1000
	nativePITRBatchBytes = 8 << 20
	// oplog entries may exceed the 16MB user document limit by the
	// internal BSON overhead (BSONObjMaxInternalSize)
	nativePITRMaxEntrySize = db.MaxBSONSize + 16*1024
	nativePITRProgressFreq = 30 * time.Second
)

// replayNativePITR applies PITR from restoreTS up to nativePITRTS with
// mongod's native oplog applier. It runs instead of replayPITROnStandalone,
// after recoverStandaloneFromOplog has left the node consistent at restoreTS
// with an unstable checkpoint:
//   - on a standalone mongod, the PITR entries in (restoreTS, nativePITRTS]
//     are appended to the oplog and appliedThrough is set to restoreTS
//   - mongod restarts with recoverFromOplogAsStandalone and
//     startupRecoveryForRestore, so startup recovery applies the oplog from
//     appliedThrough up to its top
//
// Without appliedThrough, recovery from an unstable checkpoint finds nothing to
// apply and mongod starts as is, so the replay is confirmed in mongod's log.
func (r *PhysRestore) replayNativePITR() error {
	if r.nativePITRTS.Compare(r.restoreTS) <= 0 {
		return errors.Errorf("native pitr: PITR time %v is not after the snapshot's restore time %v",
			r.nativePITRTS, r.restoreTS)
	}

	opts := []string{"--dbpath", r.dbpath,
		"--setParameter", "disableLogicalSessionCacheRefresh=true",
		"--setParameter", "takeUnstableCheckpointOnShutdown=true",
		// don't log every oplog insert batch as a slow op
		"--slowms", "100000"}
	if r.nativeBigDocs {
		// oplog entries may be larger than the user document limit
		opts = append(opts, "--setParameter", "allowDocumentsGreaterThanMaxUserSize=true")
	}
	err := r.startMongo(opts...)
	if err != nil {
		return errors.Wrap(err, "start mongo")
	}

	logpath := path.Join(r.dbpath, internalMongodLog)
	c, err := r.tryConnNative(r.tmpPort, logpath, false)
	if err != nil {
		return errors.Wrap(err, "connect to mongo")
	}

	top, err := r.prepareNativePITR(context.Background(), c)
	if err != nil {
		// don't leave the tmp mongod running on the datadir
		if serr := shutdownImpl(c, r.dbpath, true, r.tmpPort, r.mongodShutdownTimeout()); serr != nil {
			r.log.Warning("native pitr: shut down mongod after the failed load: %v", serr)
		}
		return err
	}
	err = r.shutdown(c)
	if err != nil {
		return err
	}
	if top == r.restoreTS {
		r.log.Info("native pitr: no oplog entries in (%v, %v], nothing to replay", r.restoreTS, r.nativePITRTS)
		return nil
	}

	err = r.startMongo("--dbpath", r.dbpath,
		"--setParameter", "recoverFromOplogAsStandalone=true",
		"--setParameter", "takeUnstableCheckpointOnShutdown=true",
		// take unstable checkpoints while recovering instead of pinning
		// history: keeps cache pressure down and lets a restart resume
		"--setParameter", "startupRecoveryForRestore=true",
		// the applier logs every op slower than slowms
		"--slowms", "100000")
	if err != nil {
		return errors.Wrap(err, "start mongo")
	}

	// a non-fatal E line during hours of replay must not fail the restore
	c, err = r.tryConnNative(r.tmpPort, logpath, true)
	if err != nil {
		return errors.Wrap(err, "connect to mongo")
	}

	ops, err := nativeReplayApplied(logpath, top)
	if err != nil {
		if serr := shutdownImpl(c, r.dbpath, true, r.tmpPort, r.mongodShutdownTimeout()); serr != nil {
			r.log.Warning("native pitr: shut down mongod after the failed replay check: %v", serr)
		}
		return errors.Wrap(err, "native pitr")
	}
	r.log.Info("native pitr: replayed %d oplog entries up to %v", ops, top)

	return r.shutdown(c)
}

// prepareNativePITR appends the PITR entries in (restoreTS, nativePITRTS] to
// the oplog and points appliedThrough at restoreTS. It returns the oplog top
// after the load.
func (r *PhysRestore) prepareNativePITR(ctx context.Context, c *mongo.Client) (bson.Timestamp, error) {
	oplogColl := c.Database("local").Collection("oplog.rs")
	topRaw, top, err := oplogEdgeEntry(ctx, oplogColl, -1)
	if err != nil {
		return top, err
	}
	if top != r.restoreTS {
		return top, errors.Errorf("native pitr: oplog top %v doesn't match the restore time %v", top, r.restoreTS)
	}
	term, ok := topRaw.Lookup("t").Int64OK()
	if !ok {
		return top, errors.Errorf("native pitr: oplog top %v has no term", top)
	}

	err = r.loadNativePITR(ctx, c, r.restoreTS, r.nativePITRTS)
	if err != nil {
		return top, err
	}
	_, newTop, err := oplogEdgeEntry(ctx, oplogColl, -1)
	if err != nil || newTop == r.restoreTS {
		return newTop, err
	}

	res, err := c.Database("local").Collection("replset.minvalid").UpdateOne(ctx, bson.D{},
		bson.D{{"$set", bson.D{{"begin", bson.D{{"ts", r.restoreTS}, {"t", term}}}}}})
	if err != nil {
		return newTop, errors.Wrap(err, "native pitr: set appliedThrough")
	}
	if res.MatchedCount != 1 {
		return newTop, errors.New("native pitr: set appliedThrough: no replset.minvalid document")
	}
	r.log.Debug("native pitr: appliedThrough %v (term %d)", r.restoreTS, term)

	return newTop, nil
}

// nativeReplayApplied checks mongod's log for the end of the startup recovery
// oplog application (id 21536) reaching `top`, and returns the number of ops
// applied. mongod writes a new log file on each start during the restore.
func nativeReplayApplied(logpath string, top bson.Timestamp) (int64, error) {
	f, err := os.Open(logpath)
	if err != nil {
		return 0, errors.Wrap(err, "open mongod log")
	}
	defer f.Close()

	type mlog struct {
		ID   int `json:"id"`
		Attr struct {
			NumOpsApplied      int64 `json:"numOpsApplied"`
			ApplyThroughOpTime struct {
				TS struct {
					Timestamp struct {
						T uint32 `json:"t"`
						I uint32 `json:"i"`
					} `json:"$timestamp"`
				} `json:"ts"`
			} `json:"applyThroughOpTime"`
		} `json:"attr"`
	}

	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 64*1024), 16<<20)
	for sc.Scan() {
		var m mlog
		if json.Unmarshal(sc.Bytes(), &m) != nil || m.ID != 21536 {
			continue
		}
		at := m.Attr.ApplyThroughOpTime.TS.Timestamp
		applied := bson.Timestamp{T: at.T, I: at.I}
		if applied != top {
			return m.Attr.NumOpsApplied, errors.Errorf("mongod applied the oplog up to %v, expected %v", applied, top)
		}
		return m.Attr.NumOpsApplied, nil
	}
	if err := sc.Err(); err != nil {
		return 0, errors.Wrap(err, "read mongod log")
	}

	return 0, errors.Errorf("mongod didn't replay the oplog up to %v (no completed oplog application in %s)",
		top, logpath)
}

type nativePITRChunk struct {
	fname string // full path on the storage
	start bson.Timestamp
	end   bson.Timestamp
	comp  compress.CompressionType
	size  int64 // object size on the storage
}

// nativePITRChain picks a contiguous chain of chunks covering [from, to].
// Chunks may overlap (adjacent chunks share their boundary entry). Starting at
// `from`, it repeatedly takes the chunk that starts at or before the covered
// point and reaches furthest, failing on any gap.
func nativePITRChain(chunks []nativePITRChunk, from, to bson.Timestamp) ([]nativePITRChunk, error) {
	sorted := make([]nativePITRChunk, len(chunks))
	copy(sorted, chunks)
	sort.Slice(sorted, func(i, j int) bool {
		return sorted[i].start.Compare(sorted[j].start) == -1
	})

	var chain []nativePITRChunk
	cur := from
	for i := 0; ; {
		best := -1
		for ; i < len(sorted) && sorted[i].start.Compare(cur) <= 0; i++ {
			if best == -1 || sorted[i].end.Compare(sorted[best].end) == 1 {
				best = i
			}
		}
		if best == -1 || sorted[best].end.Compare(cur) == -1 ||
			(len(chain) > 0 && sorted[best].end.Compare(cur) == 0) {
			return nil, errors.Errorf("no PITR chunk covers %v (target %v)", cur, to)
		}
		chain = append(chain, sorted[best])
		cur = sorted[best].end
		if cur.Compare(to) >= 0 {
			return chain, nil
		}
	}
}

// nativePITRChunks lists the replset's PITR chunks on the storage.
func (r *PhysRestore) nativePITRChunks() ([]nativePITRChunk, error) {
	rs := util.MakeReverseRSMapFunc(r.rsMap)(r.nodeInfo.SetName)
	prefix := path.Join(defs.PITRfsPrefix, rs)

	files, err := r.stg.List(prefix, "")
	if err != nil {
		return nil, errors.Wrapf(err, "list %s", prefix)
	}

	return parseNativePITRChunks(rs, files, r.log), nil
}

// parseNativePITRChunks parses PITR chunk names listed under pbmPitr/<rs>
// (<day>/<start>.<end>.oplog[.<compression>]).
func parseNativePITRChunks(rs string, files []storage.FileInfo, l log.LogEvent) []nativePITRChunk {
	chunks := make([]nativePITRChunk, 0, len(files))
	for _, f := range files {
		m := oplog.MakeChunkMetaFromFilepath(path.Join(rs, f.Name))
		if m == nil {
			l.Debug("native pitr: skip %s/%s/%s: not a PITR chunk", defs.PITRfsPrefix, rs, f.Name)
			continue
		}
		chunks = append(chunks, nativePITRChunk{
			fname: m.FName,
			start: m.StartTS,
			end:   m.EndTS,
			comp:  m.Compression,
			size:  f.Size,
		})
	}

	return chunks
}

// nativePITRPreflight runs while the cluster is still up: it fails the restore
// before the datadir is touched if the storage has no chunk chain reaching
// the PITR time, and logs how far back the chain goes (the snapshot's restore
// time must be within that range).
func (r *PhysRestore) nativePITRPreflight() error {
	chunks, err := r.nativePITRChunks()
	if err != nil {
		return err
	}
	if len(chunks) == 0 {
		return errors.New("native pitr: no PITR chunks found on the storage")
	}

	from := nativePITRCoverage(chunks, r.nativePITRTS)
	if _, err := nativePITRChain(chunks, from, r.nativePITRTS); err != nil {
		return errors.Wrap(err, "native pitr")
	}

	r.log.Info("native pitr: %d chunk(s) on the storage, contiguous coverage %v - %v; "+
		"the snapshot's restore time must be within that range", len(chunks), from, r.nativePITRTS)
	return nil
}

// nativePITRCoverage returns the start of the contiguous chunk coverage that
// reaches `to` (or `to` itself if no chunk covers it) in a single sorted pass.
func nativePITRCoverage(chunks []nativePITRChunk, to bson.Timestamp) bson.Timestamp {
	sorted := make([]nativePITRChunk, len(chunks))
	copy(sorted, chunks)
	sort.Slice(sorted, func(i, j int) bool {
		return sorted[i].start.Compare(sorted[j].start) == -1
	})

	from := to
	var segStart, segEnd bson.Timestamp
	for i, c := range sorted {
		if i == 0 || c.start.Compare(segEnd) == 1 {
			segStart, segEnd = c.start, c.end
		} else if c.end.Compare(segEnd) == 1 {
			segEnd = c.end
		}
		if segStart.Compare(to) <= 0 && segEnd.Compare(to) >= 0 {
			from = segStart
		}
	}

	return from
}

// oplogEdgeEntry returns the oplog's last (dir -1) or first (dir 1) entry.
func oplogEdgeEntry(ctx context.Context, oplogColl *mongo.Collection, dir int) (bson.Raw, bson.Timestamp, error) {
	var ts bson.Timestamp
	raw, err := oplogColl.FindOne(ctx, bson.D{},
		options.FindOne().SetSort(bson.D{{"$natural", dir}})).Raw()
	if err != nil {
		return nil, ts, errors.Wrap(err, "get the edge of the oplog")
	}
	var ok bool
	ts.T, ts.I, ok = raw.Lookup("ts").TimestampOK()
	if !ok {
		return nil, ts, errors.Errorf("get the timestamp of record %v", raw)
	}
	return raw, ts, nil
}

// loadNativePITR appends the oplog entries in (from, to] from the PITR chunks
// into local.oplog.rs. Must run on a standalone mongod whose oplog ends at from.
func (r *PhysRestore) loadNativePITR(ctx context.Context, c *mongo.Client, from, to bson.Timestamp) error {
	oplogColl := c.Database("local").Collection("oplog.rs")

	chunks, err := r.nativePITRChunks()
	if err != nil {
		return err
	}
	chain, err := nativePITRChain(chunks, from, to)
	if err != nil {
		return errors.Wrap(err, "native pitr")
	}
	r.log.Info("native pitr: loading oplog (%v, %v] from %d chunk(s)", from, to, len(chain))

	l := &nativePITRLoader{
		ctx:   ctx,
		coll:  oplogColl,
		from:  from,
		end:   to,
		start: time.Now(),
	}
	l.lastLog = l.start

	for _, ch := range chain {
		done, err := l.loadChunk(r.stg, ch, func(msg string, args ...any) {
			r.log.Info(msg, args...)
		})
		if err != nil {
			return errors.Wrapf(err, "native pitr: chunk %s", ch.fname)
		}
		if done {
			break
		}
	}
	if err := l.flush(); err != nil {
		return errors.Wrap(err, "native pitr")
	}

	_, newTop, err := oplogEdgeEntry(ctx, oplogColl, -1)
	if err != nil {
		return err
	}
	want := from
	if l.last.Compare(want) == 1 {
		want = l.last
	}
	if newTop.Compare(want) != 0 {
		return errors.Errorf("native pitr: oplog top after load is %v, expected %v", newTop, want)
	}
	if l.last.Compare(to) == -1 {
		r.log.Warning("native pitr: the last loaded entry %v is before the target %v "+
			"(no writes in between, or the chunks end early)", l.last, to)
	}

	r.log.Info("native pitr: loaded %d oplog entries (%d bytes) in %v, oplog %v -> %v",
		l.inserted, l.bytes, time.Since(l.start).Round(time.Second), from, newTop)
	return nil
}

type nativePITRLoader struct {
	ctx  context.Context
	coll *mongo.Collection

	from bson.Timestamp // oplog top before the load, exclusive
	end  bson.Timestamp // target, inclusive
	seen bson.Timestamp // last chunk entry processed (dedups chunk boundaries)
	last bson.Timestamp // last entry queued for insert

	batch      []bson.Raw
	batchBytes int
	inserted   int64
	bytes      int64

	start   time.Time
	lastLog time.Time

	inChunk bool // an entry above seen was read from the current chunk
}

// loadChunk streams one chunk into the oplog. It returns true once an entry
// beyond the target is reached.
func (l *nativePITRLoader) loadChunk(
	stg storage.Storage,
	ch nativePITRChunk,
	logf func(string, ...any),
) (bool, error) {
	sr, err := stg.SourceReader(ch.fname)
	if err != nil {
		return false, errors.Wrap(err, "get object from the storage")
	}
	defer sr.Close()

	// s2 and snappy streams have no end marker: an object cut at a block
	// boundary decompresses to a clean EOF. Check the whole object was read.
	cr := &countReader{r: sr}
	readAll := func() error {
		if _, err := io.Copy(io.Discard, cr); err != nil {
			return errors.Wrap(err, "read the rest of the object")
		}
		if cr.n != ch.size {
			return errors.Errorf("read %d bytes of the %d-byte object: short read", cr.n, ch.size)
		}
		return nil
	}

	rdr, err := compress.Decompress(cr, ch.comp)
	if err != nil {
		return false, errors.Wrap(err, "decompress object")
	}
	defer rdr.Close()

	src := db.NewBufferlessBSONSource(rdr)
	src.SetMaxBSONSize(nativePITRMaxEntrySize)

	l.inChunk = false
	for {
		doc := src.LoadNext()
		if doc == nil {
			if err := src.Err(); err != nil {
				return false, errors.Wrap(err, "read oplog entry")
			}
			return false, readAll()
		}

		done, err := l.add(bson.Raw(doc))
		if err != nil {
			return false, err
		}
		if done {
			// Read the object to the end: the storage downloader's workers
			// block forever on an abandoned reader, holding the download
			// buffer every later read on this storage waits for.
			return true, readAll()
		}

		if time.Since(l.lastLog) >= nativePITRProgressFreq {
			l.lastLog = time.Now()
			logf("native pitr: loaded %d entries (%d bytes), at %v of %v",
				l.inserted, l.bytes, l.seen, l.end)
		}
	}
}

// add handles one entry read from the chunks: entries in (from, end] are
// queued for insert.
func (l *nativePITRLoader) add(doc bson.Raw) (bool, error) {
	var ts bson.Timestamp
	var ok bool
	ts.T, ts.I, ok = doc.Lookup("ts").TimestampOK()
	if !ok {
		return false, errors.New("oplog entry without ts")
	}

	if !l.seen.IsZero() && ts.Compare(l.seen) <= 0 {
		// the head of a chunk overlaps what the previous one covered
		if !l.inChunk {
			return false, nil
		}
		return false, errors.Errorf("oplog entry %v after %v: timestamps go backwards", ts, l.seen)
	}
	l.seen = ts
	l.inChunk = true

	if ts.Compare(l.end) == 1 {
		return true, nil
	}
	if ts.Compare(l.from) <= 0 {
		// already in the restored oplog
		return false, nil
	}
	l.last = ts

	if len(l.batch) >= nativePITRBatchDocs || l.batchBytes+len(doc) > nativePITRBatchBytes {
		if err := l.flush(); err != nil {
			return false, err
		}
	}
	l.batch = append(l.batch, doc)
	l.batchBytes += len(doc)

	return false, nil
}

// flush inserts the queued entries.
func (l *nativePITRLoader) flush() error {
	if len(l.batch) == 0 {
		return nil
	}
	if err := l.insert(l.batch); err != nil {
		return err
	}
	l.inserted += int64(len(l.batch))
	l.bytes += int64(l.batchBytes)

	l.batch = l.batch[:0]
	l.batchBytes = 0
	return nil
}

// insert uses a raw insert command because the driver's InsertMany would add
// an _id client-side.
func (l *nativePITRLoader) insert(docs []bson.Raw) error {
	res := l.coll.Database().RunCommand(l.ctx, bson.D{
		{"insert", l.coll.Name()},
		{"documents", docs},
		{"ordered", true},
	})
	var reply struct {
		OK          float64       `bson:"ok"`
		N           int           `bson:"n"`
		WriteErrors bson.RawArray `bson:"writeErrors"`
	}
	if err := res.Decode(&reply); err != nil {
		return errors.Wrap(err, "insert oplog entries")
	}
	if len(reply.WriteErrors) > 0 || reply.N != len(docs) {
		return errors.Errorf("insert oplog entries: inserted %d of %d, write errors: %v",
			reply.N, len(docs), reply.WriteErrors)
	}
	return nil
}

// nativeBigDocsSupported reports whether mongod has the
// allowDocumentsGreaterThanMaxUserSize parameter (7.0.6+, 8.0+).
func nativeBigDocsSupported(v []int) bool {
	at := func(i int) int {
		if i < len(v) {
			return v[i]
		}
		return 0
	}
	switch {
	case at(0) >= 8:
		return true
	case at(0) == 7 && at(1) == 0:
		return at(2) >= 6
	default:
		return false
	}
}

type countReader struct {
	r io.Reader
	n int64
}

func (c *countReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n += int64(n)
	return n, err
}
