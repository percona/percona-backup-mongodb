package oplog

import (
	"bytes"
	"context"
	"io"
	"testing"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"

	"github.com/percona/percona-backup-mongodb/pbm/defs"
	"github.com/percona/percona-backup-mongodb/pbm/errors"
)

type catalogTestMDB struct {
	*mdbTestClient
	chunks    map[bson.ObjectID]bson.Binary
	lookups   []bson.ObjectID
	lookupErr error
}

func (d *catalogTestMDB) getChunkUUID(_ context.Context, id bson.ObjectID) (bson.Binary, error) {
	d.lookups = append(d.lookups, id)
	if d.lookupErr != nil {
		return bson.Binary{}, d.lookupErr
	}
	uuid, ok := d.chunks[id]
	if !ok {
		return bson.Binary{}, mongo.ErrNoDocuments
	}
	return uuid, nil
}

func TestConfigCollectionsOpSelectedRequiresNamespaceID(t *testing.T) {
	op := Record{Operation: "u", Namespace: defs.ConfigCollectionsNS}
	_, err := isConfigCollectionsOpSelected(&op, nil)
	require.ErrorContains(t, err, "invalid or missing namespace _id")

	op.Query = bson.D{{"_id", "invalid"}}
	_, err = isConfigCollectionsOpSelected(&op, nil)
	require.ErrorContains(t, err, "invalid or missing namespace _id")
}

func TestConfigChunkUUIDRequiresChunkID(t *testing.T) {
	mdb := &catalogTestMDB{}

	missingID := Record{Operation: "d", Namespace: defs.ConfigChunksNS}
	_, err := configChunkUUID(&missingID, mdb)
	require.ErrorContains(t, err, "invalid or missing chunk _id")

	wrongIDType := Record{
		Operation: "u",
		Namespace: defs.ConfigChunksNS,
		Query:     bson.D{{"_id", "not-an-object-id"}},
	}
	_, err = configChunkUUID(&wrongIDType, mdb)
	require.ErrorContains(t, err, "invalid or missing chunk _id")
	require.Empty(t, mdb.lookups)
}

func TestConfigChunkUUIDRejectsMalformedOplogUUID(t *testing.T) {
	tests := []struct {
		name  string
		value any
	}{
		{"wrong type", "not a UUID"},
		{"wrong subtype", bson.Binary{Subtype: bson.TypeBinaryGeneric, Data: make([]byte, 16)}},
		{"wrong length", bson.Binary{Subtype: bson.TypeBinaryUUID, Data: make([]byte, 15)}},
	}

	for _, operation := range []string{"i", "u"} {
		for _, test := range tests {
			t.Run(operation+"/"+test.name, func(t *testing.T) {
				mdb := &catalogTestMDB{}
				op := Record{
					Operation: operation,
					Namespace: defs.ConfigChunksNS,
					Object:    bson.D{{"uuid", test.value}},
					Query:     bson.D{{"_id", bson.NewObjectID()}},
				}

				_, err := configChunkUUID(&op, mdb)
				require.ErrorContains(t, err, "invalid UUID in config.chunks")
				require.Empty(t, mdb.lookups)
			})
		}
	}
}

func TestConfigChunkUUIDRequiresUUIDOnInsert(t *testing.T) {
	op := Record{Operation: "i", Namespace: defs.ConfigChunksNS}
	_, err := configChunkUUID(&op, &catalogTestMDB{})
	require.ErrorContains(t, err, "missing UUID in config.chunks insert")
}

func TestSelectiveCatalogReplayWithEmptyCatalog(t *testing.T) {
	replay := newCatalogReplayTest(nil)
	op := Record{
		Operation: "i",
		Namespace: defs.ConfigCollectionsNS,
		Object:    bson.D{{"_id", "test.selected"}},
	}

	selected, err := replay.isOpSelected(&op)
	require.NoError(t, err)
	require.False(t, selected)

	replay.ConfigureCatalogReplay(nil)
	selected, err = replay.isOpSelected(&op)
	require.NoError(t, err)
	require.True(t, selected)
}

func TestSelectiveCatalogReplayLearnsExcludedReplacement(t *testing.T) {
	mdb := newMDBTestClient()
	replay := newCatalogReplayTest(mdb)
	replay.ConfigureCatalogReplay(nil)
	excluded := bson.Binary{Subtype: bson.TypeBinaryUUID, Data: []byte("excluded00000000")}

	require.NoError(t, replay.handleOp(Record{
		Operation: "u",
		Namespace: defs.ConfigCollectionsNS,
		Query:     bson.D{{"_id", "test.excluded"}},
		Object:    bson.D{{"_id", "test.excluded"}, {"uuid", excluded}},
	}))
	selected, known := replay.catalogState.filter.lookup(excluded.Data)
	require.True(t, known)
	require.False(t, selected)
	require.Empty(t, mdb.appliedOps)
}

func TestSelectiveCatalogReplayPendingChunksAcrossSlices(t *testing.T) {
	mdb := newMDBTestClient()
	replay := newCatalogReplayTest(mdb)
	replay.ConfigureCatalogReplay(nil)
	selected := bson.Binary{Subtype: bson.TypeBinaryUUID, Data: []byte("selected00000000")}
	sessions := bson.Binary{Subtype: bson.TypeBinaryUUID, Data: []byte("sessions00000000")}
	unknown := bson.Binary{Subtype: bson.TypeBinaryUUID, Data: []byte("unknown000000000")}

	first := configChunkInsert(1, selected)
	second := configChunkInsert(2, selected)
	require.NoError(t, applyCatalogOplog(t, replay, first, second))
	require.Empty(t, mdb.appliedOps)

	// The overlap repeats the second insert. Cleanup then names only the chunk IDs.
	deleteChunk := func(ts uint32, insert Record) Record {
		return Record{
			Timestamp: bson.Timestamp{T: ts},
			Operation: "d",
			Namespace: defs.ConfigChunksNS,
			Object:    insert.Object[:1],
		}
	}
	require.NoError(t, applyCatalogOplog(t, replay, second, deleteChunk(3, second), deleteChunk(4, first)))
	require.Empty(t, replay.catalogState.pendingChunks.byUUID, "removing the last chunk releases its queue")

	retryFirst := configChunkInsert(5, selected)
	retrySecond := configChunkInsert(6, selected)
	require.NoError(t, applyCatalogOplog(t, replay,
		retryFirst, retrySecond, configChunkInsert(7, sessions), configChunkInsert(8, unknown)))
	require.Empty(t, mdb.appliedOps)

	require.NoError(t, applyCatalogOplog(t, replay,
		configCollectionInsert(9, defs.ConfigSystemSessionsNS, sessions), configChunkInsert(10, sessions)))
	require.Len(t, replay.catalogState.pendingChunks.byID, 3, "no session chunks are pending once the owner is known")

	mapping := configCollectionInsert(11, "test.selected", selected)
	require.NoError(t, applyCatalogOplog(t, replay, mapping))
	require.Equal(t, []Record{mapping, retryFirst, retrySecond}, mdb.appliedOps)
	require.Len(t, replay.catalogState.pendingChunks.byID, 1, "only the chunk with no mapping is still pending")
}

func TestSelectiveCatalogReplayFailedCatalogWrite(t *testing.T) {
	mdb := newMDBTestClient()
	replay := newCatalogReplayTest(mdb)
	replay.ConfigureCatalogReplay(nil)
	uuid := bson.Binary{Subtype: bson.TypeBinaryUUID, Data: []byte("selected00000000")}
	require.NoError(t, applyCatalogOplog(t, replay, configChunkInsert(1, uuid)))

	mdb.applyErr = errors.New("catalog write failed")
	mapping := configCollectionInsert(2, "test.selected", uuid)
	require.ErrorIs(t, applyCatalogOplog(t, replay, mapping), mdb.applyErr)
	require.Equal(t, []Record{mapping}, mdb.appliedOps, "only the catalog write should be attempted")

	_, known := replay.catalogState.filter.lookup(uuid.Data)
	require.False(t, known, "a failed catalog write must not publish the UUID")
}

func TestSelectiveCatalogReplayPendingChunksInTransaction(t *testing.T) {
	mdb := newMDBTestClient()
	replay := newCatalogReplayTest(mdb)
	replay.ConfigureCatalogReplay(nil)
	uuid := bson.Binary{Subtype: bson.TypeBinaryUUID, Data: []byte("selected00000000")}
	excluded := bson.Binary{Subtype: bson.TypeBinaryUUID, Data: []byte("excluded00000000")}
	session, err := bson.Marshal(bson.D{{"id", uuid}})
	require.NoError(t, err)

	applyTxnEntry := func(ts uint32, txnNumber int64, command bson.D) {
		t.Helper()
		require.NoError(t, applyCatalogOplog(t, replay, Record{
			Timestamp: bson.Timestamp{T: ts},
			Operation: "c",
			Namespace: "admin.$cmd",
			LSID:      session,
			TxnNumber: &txnNumber,
			Object:    command,
		}))
	}

	abortedWrites := []Record{configChunkInsert(1, uuid), configCollectionInsert(1, "test.selected", uuid)}
	applyTxnEntry(1, 1, bson.D{{"applyOps", abortedWrites}, {"prepare", true}})
	uncommitted, _ := replay.TxnLeftovers()
	require.Len(t, uncommitted, 1, "prepare must buffer the transaction")
	require.Empty(t, replay.catalogState.filter, "prepare must not publish the transaction's UUIDs")

	applyTxnEntry(2, 1, bson.D{{"abortTransaction", 1}})
	uncommitted, _ = replay.TxnLeftovers()
	require.Empty(t, uncommitted, "abort must discard the prepared transaction")
	require.Empty(t, replay.catalogState.filter, "abort must not publish the transaction's UUIDs")

	chunk := configChunkInsert(3, uuid)
	mapping := configCollectionInsert(3, "test.selected", uuid)
	committedWrites := []Record{
		chunk,
		configChunkInsert(3, excluded),
		mapping,
		configCollectionInsert(3, "test.excluded", excluded),
	}
	applyTxnEntry(3, 2, bson.D{{"applyOps", committedWrites}})
	require.Equal(t, []Record{mapping, chunk}, mdb.appliedOps)
	selected, known := replay.catalogState.filter.lookup(excluded.Data)
	require.True(t, known)
	require.False(t, selected)
	require.Empty(t, replay.catalogState.pendingChunks.byID)
}

func newCatalogReplayTest(mdb mDBCl) *OplogRestore {
	replay := newOplogRestoreTest(mdb)
	replay.nodeInfo.SetName = "cfg"
	replay.nodeInfo.ConfigSvr = 2
	replay.SetIncludeNS([]string{"test.selected"})
	replay.txnData = make(map[string]Txn)
	replay.txnCommit = newCQueue(saveLastDistTxns)
	return replay
}

func configChunkInsert(ts uint32, uuid bson.Binary) Record {
	return Record{
		Timestamp: bson.Timestamp{T: ts},
		Operation: "i",
		Namespace: defs.ConfigChunksNS,
		Object:    bson.D{{"_id", bson.NewObjectID()}, {"uuid", uuid}},
	}
}

func configCollectionInsert(ts uint32, ns string, uuid bson.Binary) Record {
	return Record{
		Timestamp: bson.Timestamp{T: ts},
		Operation: "i",
		Namespace: defs.ConfigCollectionsNS,
		Object:    bson.D{{"_id", ns}, {"uuid", uuid}},
	}
}

func applyCatalogOplog(t *testing.T, replay *OplogRestore, entries ...Record) error {
	t.Helper()
	var stream []byte
	for _, entry := range entries {
		data, err := bson.Marshal(entry)
		require.NoError(t, err)
		stream = append(stream, data...)
	}
	_, err := replay.Apply(io.NopCloser(bytes.NewReader(stream)))
	return err
}

func TestSelectiveCatalogReplayLooksUpStandaloneChunkOnce(t *testing.T) {
	uuid := [16]byte{1}
	chunkID := bson.NewObjectID()
	mdb := &catalogTestMDB{
		mdbTestClient: newMDBTestClient(),
		chunks:        map[bson.ObjectID]bson.Binary{chunkID: {Subtype: bson.TypeBinaryUUID, Data: uuid[:]}},
	}
	replay := newCatalogReplayTest(mdb)
	replay.ConfigureCatalogReplay([]CatalogCollection{{Namespace: "test.selected", UUID: uuid}})

	op := Record{
		Timestamp: bson.Timestamp{T: 1},
		Operation: "d",
		Namespace: defs.ConfigChunksNS,
		Object:    bson.D{{"_id", chunkID}},
	}
	require.NoError(t, applyCatalogOplog(t, replay, op))
	require.Equal(t, []bson.ObjectID{chunkID}, mdb.lookups)
	require.Equal(t, []Record{op}, mdb.appliedOps)
}

func TestSelectiveCatalogReplaySplitMerge(t *testing.T) {
	selected := bson.Binary{Subtype: bson.TypeBinaryUUID, Data: []byte("selected00000000")}
	unselected := bson.Binary{Subtype: bson.TypeBinaryUUID, Data: []byte("excluded00000000")}
	first := bson.NewObjectID()
	second := bson.NewObjectID()
	other := bson.NewObjectID()

	mdb := &catalogTestMDB{
		mdbTestClient: newMDBTestClient(),
		chunks:        map[bson.ObjectID]bson.Binary{first: selected, other: unselected},
	}
	replay := newCatalogReplayTest(mdb)
	replay.ConfigureCatalogReplay([]CatalogCollection{
		{Namespace: "test.selected", UUID: [16]byte(selected.Data)},
		{Namespace: "test.excluded", UUID: [16]byte(unselected.Data)},
	})

	session, err := bson.Marshal(bson.D{{"id", selected}})
	require.NoError(t, err)
	splitTxn, mergeTxn := int64(1), int64(2)
	apply := func(entries ...Record) error {
		t.Helper()
		return applyCatalogOplog(t, replay, entries...)
	}

	splitUpdate := Record{
		Timestamp: bson.Timestamp{T: 1},
		Operation: "u",
		Namespace: defs.ConfigChunksNS,
		Object:    bson.D{{"_id", first}, {"uuid", selected}, {"shard", "rs1"}},
		Query:     bson.D{{"_id", first}},
	}
	splitInsert := Record{
		Timestamp: splitUpdate.Timestamp,
		Operation: "i",
		Namespace: defs.ConfigChunksNS,
		Object:    bson.D{{"_id", second}, {"uuid", selected}},
	}
	split := Record{
		Timestamp: splitUpdate.Timestamp,
		Operation: "c",
		Namespace: "admin.$cmd",
		LSID:      session,
		TxnNumber: &splitTxn,
		Object:    bson.D{{"applyOps", []Record{splitUpdate, splitInsert, configChunkInsert(1, unselected)}}},
	}
	require.NoError(t, apply(split))
	require.Equal(t, []Record{splitUpdate, splitInsert}, mdb.appliedOps)
	require.Empty(t, mdb.lookups)
	require.Empty(t, replay.catalogState.pendingChunks.byID, "excluded archived UUIDs are known and skipped")

	// UUID lookups during the merge see the catalog after the split.
	mdb.chunks[second] = selected
	mergeUpdate := Record{
		Timestamp: bson.Timestamp{T: 2},
		Operation: "u",
		Namespace: defs.ConfigChunksNS,
		Object:    bson.D{{"$v", int32(2)}, {"diff", bson.D{{"u", bson.D{{"shard", "rs2"}}}}}},
		Query:     bson.D{{"_id", first}},
	}
	mergeDelete := Record{
		Timestamp: mergeUpdate.Timestamp,
		Operation: "d",
		Namespace: defs.ConfigChunksNS,
		Object:    bson.D{{"_id", second}},
	}
	excludedDelete := mergeDelete
	excludedDelete.Object = bson.D{{"_id", other}}
	merge := Record{
		Timestamp: mergeUpdate.Timestamp,
		Operation: "c",
		Namespace: "admin.$cmd",
		LSID:      session,
		TxnNumber: &mergeTxn,
		Object: bson.D{
			{"applyOps", []Record{mergeUpdate, mergeDelete, excludedDelete}},
			{"prepare", true},
		},
	}
	require.NoError(t, apply(merge))
	require.Len(t, mdb.appliedOps, 2)
	require.Empty(t, mdb.lookups)

	commit := Record{
		Timestamp: bson.Timestamp{T: 3},
		Operation: "c",
		Namespace: "admin.$cmd",
		LSID:      session,
		TxnNumber: &mergeTxn,
		Object: bson.D{
			{"commitTransaction", 1},
			{"commitTimestamp", merge.Timestamp},
		},
	}
	require.NoError(t, apply(commit))
	require.Equal(t, []Record{splitUpdate, splitInsert, mergeUpdate, mergeDelete}, mdb.appliedOps)
	require.Equal(t, []bson.ObjectID{first, second, other}, mdb.lookups)

	delete(mdb.chunks, second)
	repeatedDelete := mergeDelete
	repeatedDelete.Timestamp = bson.Timestamp{T: 4}
	require.NoError(t, apply(repeatedDelete))
	require.Len(t, mdb.appliedOps, 4)
	require.Equal(t, []bson.ObjectID{first, second, other, second}, mdb.lookups)

	mdb.lookupErr = errors.New("lookup failed")
	require.ErrorIs(t, apply(repeatedDelete), mdb.lookupErr)

	failedTxn := int64(3)
	merge.TxnNumber = &failedTxn
	merge.Timestamp = bson.Timestamp{T: 5}
	require.NoError(t, apply(merge))

	commit.TxnNumber = &failedTxn
	commit.Timestamp = bson.Timestamp{T: 6}
	commit.Object = bson.D{{"commitTransaction", 1}, {"commitTimestamp", merge.Timestamp}}
	err = apply(commit)
	require.ErrorIs(t, err, mdb.lookupErr)
	require.ErrorContains(t, err, "applying transaction op")
	require.Len(t, mdb.appliedOps, 4)
}
