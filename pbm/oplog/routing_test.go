package oplog

import (
	"bytes"
	"context"
	"io"
	"testing"

	"github.com/mongodb/mongo-tools/common/bsonutil"
	"github.com/mongodb/mongo-tools/common/db"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/percona/percona-backup-mongodb/pbm/defs"
	"github.com/percona/percona-backup-mongodb/pbm/errors"
)

type routingTestMDB struct {
	*mdbTestClient
	chunks    map[bson.ObjectID]bson.Binary
	lookups   []bson.ObjectID
	lookupErr error
}

func (d *routingTestMDB) getChunkUUID(_ context.Context, id bson.ObjectID) (bson.Binary, error) {
	d.lookups = append(d.lookups, id)
	return d.chunks[id], d.lookupErr
}

func (d *routingTestMDB) applyOps(entries []interface{}) error {
	if err := d.mdbTestClient.applyOps(entries); err != nil {
		return err
	}
	op := entries[0].(db.Oplog)
	if op.Namespace == defs.ConfigChunksNS && (op.Operation == "i" || op.Operation == "d") {
		id, _ := bsonutil.FindValueByKey("_id", &op.Object)
		chunkID := id.(bson.ObjectID)
		switch op.Operation {
		case "i":
			uuid, _ := bsonutil.FindValueByKey("uuid", &op.Object)
			d.chunks[chunkID] = uuid.(bson.Binary)
		case "d":
			delete(d.chunks, chunkID)
		}
	}
	return nil
}

func TestConfigCollectionsOpSelectedRequiresNamespaceID(t *testing.T) {
	op := Record{Operation: "u", Namespace: defs.ConfigCollectionsNS}
	_, err := isConfigCollectionsOpSelected(&op, nil)
	require.ErrorContains(t, err, "invalid or missing namespace _id")

	op.Query = bson.D{{"_id", "invalid"}}
	_, err = isConfigCollectionsOpSelected(&op, nil)
	require.ErrorContains(t, err, "invalid or missing namespace _id")

	op.Query = bson.D{{"_id", "test.unselected"}}
	selected, err := isConfigCollectionsOpSelected(&op, nil)
	require.NoError(t, err)
	require.False(t, selected)
}

func TestConfigChunksOpSelectedRequiresChunkID(t *testing.T) {
	mdb := &routingTestMDB{}
	state := &selectiveCatalogState{}

	missingID := Record{Operation: "d", Namespace: defs.ConfigChunksNS}
	_, err := state.isConfigChunksOpSelected(&missingID, mdb)
	require.ErrorContains(t, err, "invalid or missing chunk _id")

	wrongIDType := Record{
		Operation: "u",
		Namespace: defs.ConfigChunksNS,
		Query:     bson.D{{"_id", "not-an-object-id"}},
	}
	_, err = state.isConfigChunksOpSelected(&wrongIDType, mdb)
	require.ErrorContains(t, err, "invalid or missing chunk _id")
	require.Empty(t, mdb.lookups)
}

func TestSelectiveRoutingReplayWithEmptyCatalog(t *testing.T) {
	replay := newOplogRestoreTest(nil)
	replay.nodeInfo.SetName = "cfg"
	replay.nodeInfo.ConfigSvr = 2
	replay.SetIncludeNS([]string{"test.selected"})
	op := Record{
		Operation: "i",
		Namespace: defs.ConfigCollectionsNS,
		Object:    bson.D{{"_id", "test.selected"}},
	}

	selected, err := replay.isOpSelected(&op)
	require.NoError(t, err)
	require.False(t, selected)

	replay.SetRoutingUUIDs(RoutingUUIDSelection{})
	selected, err = replay.isOpSelected(&op)
	require.NoError(t, err)
	require.True(t, selected)
}

func TestSelectiveRoutingReplayUpdatesUUIDs(t *testing.T) {
	mdb := newMDBTestClient()
	replay := newOplogRestoreTest(mdb)
	replay.nodeInfo.SetName = "cfg"
	replay.nodeInfo.ConfigSvr = 2
	replay.SetIncludeNS([]string{"test.selected"})
	routingUUIDs := make(RoutingUUIDSelection)
	replay.SetRoutingUUIDs(routingUUIDs)
	replay.txnData = make(map[string]Txn)
	replay.txnCommit = newCQueue(saveLastDistTxns)

	requireSelection := func(uuid bson.Binary, wantSelected bool) {
		t.Helper()
		selected, known := routingUUIDs.Lookup(uuid.Data)
		require.True(t, known, "catalog UUID %q", uuid.Data)
		require.Equal(t, wantSelected, selected, "catalog UUID %q", uuid.Data)
	}

	selected := bson.Binary{Subtype: bson.TypeBinaryUUID, Data: []byte("selected00000000")}
	excluded := bson.Binary{Subtype: bson.TypeBinaryUUID, Data: []byte("excluded00000000")}
	txnExcluded := bson.Binary{Subtype: bson.TypeBinaryUUID, Data: []byte("txnexcluded00000")}
	require.NoError(t, replay.handleOp(db.Oplog{
		Operation: "u",
		Namespace: defs.ConfigCollectionsNS,
		Query:     bson.D{{"_id", "test.excluded"}},
		Object:    bson.D{{"_id", "test.excluded"}, {"uuid", excluded}},
	}))
	requireSelection(excluded, false)

	selectedDoc := bson.D{{"_id", "test.selected"}, {"uuid", selected}}
	catalogWrites := bson.A{
		bson.D{{"op", "i"}, {"ns", defs.ConfigCollectionsNS}, {"o", selectedDoc}},
		bson.D{
			{"op", "i"}, {"ns", defs.ConfigCollectionsNS},
			{"o", bson.D{{"_id", "test.other"}, {"uuid", txnExcluded}}},
		},
	}
	session, err := bson.Marshal(bson.D{{"id", selected}})
	require.NoError(t, err)
	replayTxnEntry := func(txnNumber int64, command bson.D) {
		t.Helper()
		require.NoError(t, replay.handleOp(db.Oplog{
			Operation: "c",
			Namespace: "admin.$cmd",
			LSID:      session,
			TxnNumber: &txnNumber,
			Object:    command,
		}))
	}

	replayTxnEntry(1, bson.D{{"applyOps", catalogWrites}, {"prepare", true}})
	require.Len(t, routingUUIDs, 1, "prepare must not publish the transaction's UUIDs")
	replayTxnEntry(1, bson.D{{"abortTransaction", 1}})
	require.Len(t, routingUUIDs, 1, "abort must not publish the transaction's UUIDs")

	replayTxnEntry(2, bson.D{{"applyOps", catalogWrites}})
	requireSelection(selected, true)
	requireSelection(txnExcluded, false)
	require.Len(t, mdb.appliedOps, 1)
	require.Equal(t, selectedDoc, mdb.appliedOps[0].Object)
}

func TestSelectiveRoutingReplayPendingChunksAcrossSlices(t *testing.T) {
	mdb := newMDBTestClient()
	replay := newPendingChunkReplayTest(mdb)
	selected := bson.Binary{Subtype: bson.TypeBinaryUUID, Data: []byte("selected00000000")}
	sessions := bson.Binary{Subtype: bson.TypeBinaryUUID, Data: []byte("sessions00000000")}
	unknown := bson.Binary{Subtype: bson.TypeBinaryUUID, Data: []byte("unknown000000000")}

	first := configChunkInsert(1, selected)
	second := configChunkInsert(2, selected)
	require.NoError(t, applyRoutingOplog(t, replay, first, second))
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
	require.NoError(t, applyRoutingOplog(t, replay, second, deleteChunk(3, second), deleteChunk(4, first)))
	require.Empty(t, replay.catalogState.pendingChunks.byUUID, "removing the last chunk releases its queue")

	retryFirst := configChunkInsert(5, selected)
	retrySecond := configChunkInsert(6, selected)
	require.NoError(t, applyRoutingOplog(t, replay,
		retryFirst, retrySecond, configChunkInsert(7, sessions), configChunkInsert(8, unknown)))
	require.Empty(t, mdb.appliedOps)

	require.NoError(t, applyRoutingOplog(t, replay,
		configCollectionInsert(9, defs.ConfigSystemSessionsNS, sessions), configChunkInsert(10, sessions)))
	require.Empty(t, mdb.appliedOps)
	require.Len(t, replay.catalogState.pendingChunks.byID, 3, "no session chunks are pending once the owner is known")

	mapping := configCollectionInsert(11, "test.selected", selected)
	require.NoError(t, applyRoutingOplog(t, replay, mapping))
	require.Equal(t, []Record{mapping, retryFirst, retrySecond}, mdb.appliedOps)
	require.Len(t, replay.catalogState.pendingChunks.byID, 1, "only the chunk with no mapping is still pending")
}

func TestSelectiveRoutingReplayPendingChunksInTransaction(t *testing.T) {
	mdb := newMDBTestClient()
	replay := newPendingChunkReplayTest(mdb)
	uuid := bson.Binary{Subtype: bson.TypeBinaryUUID, Data: []byte("selected00000000")}
	session, err := bson.Marshal(bson.D{{"id", uuid}})
	require.NoError(t, err)

	applyTxnEntry := func(ts uint32, txnNumber int64, command bson.D) {
		t.Helper()
		require.NoError(t, applyRoutingOplog(t, replay, Record{
			Timestamp: bson.Timestamp{T: ts},
			Operation: "c",
			Namespace: "admin.$cmd",
			LSID:      session,
			TxnNumber: &txnNumber,
			Object:    command,
		}))
	}

	mapping := configCollectionInsert(3, "test.selected", uuid)
	abortedChunk := configChunkInsert(1, uuid)
	applyTxnEntry(1, 1, bson.D{{"applyOps", []Record{abortedChunk, mapping}}, {"prepare", true}})
	applyTxnEntry(2, 1, bson.D{{"abortTransaction", 1}})
	require.Empty(t, mdb.appliedOps)

	chunk := configChunkInsert(3, uuid)
	applyTxnEntry(3, 2, bson.D{{"applyOps", []Record{chunk, mapping}}})
	require.Equal(t, []Record{mapping, chunk}, mdb.appliedOps)
	require.Empty(t, replay.catalogState.pendingChunks.byID)
}

func newPendingChunkReplayTest(mdb mDBCl) *OplogRestore {
	replay := newOplogRestoreTest(mdb)
	replay.nodeInfo.SetName = "cfg"
	replay.nodeInfo.ConfigSvr = 2
	replay.SetIncludeNS([]string{"test.selected"})
	replay.SetRoutingUUIDs(make(RoutingUUIDSelection))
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

func applyRoutingOplog(t *testing.T, replay *OplogRestore, entries ...Record) error {
	t.Helper()
	var stream bytes.Buffer
	for _, entry := range entries {
		data, err := bson.Marshal(entry)
		require.NoError(t, err)
		_, err = stream.Write(data)
		require.NoError(t, err)
	}
	_, err := replay.Apply(io.NopCloser(&stream))
	return err
}

func TestSelectiveRoutingReplaySplitMerge(t *testing.T) {
	selected := bson.Binary{Subtype: bson.TypeBinaryUUID, Data: []byte("selected00000000")}
	unselected := bson.Binary{Subtype: bson.TypeBinaryUUID, Data: []byte("excluded00000000")}
	first := bson.NewObjectID()
	second := bson.NewObjectID()
	other := bson.NewObjectID()

	mdb := &routingTestMDB{
		mdbTestClient: newMDBTestClient(),
		chunks:        map[bson.ObjectID]bson.Binary{first: selected, other: unselected},
	}
	replay := newOplogRestoreTest(mdb)
	replay.nodeInfo.SetName = "cfg"
	replay.nodeInfo.ConfigSvr = 2
	replay.SetIncludeNS([]string{"test.selected"})
	replay.txnData = make(map[string]Txn)
	replay.txnCommit = newCQueue(saveLastDistTxns)

	routingUUIDs := make(RoutingUUIDSelection)
	routingUUIDs.Set(selected.Data, true)
	routingUUIDs.Set(unselected.Data, false)
	replay.SetRoutingUUIDs(routingUUIDs)

	session, err := bson.Marshal(bson.D{{"id", selected}})
	require.NoError(t, err)
	splitTxn, mergeTxn := int64(1), int64(2)
	apply := func(entries ...db.Oplog) error {
		t.Helper()
		return applyRoutingOplog(t, replay, entries...)
	}

	split := db.Oplog{
		Timestamp: bson.Timestamp{T: 1},
		Operation: "c",
		Namespace: "admin.$cmd",
		LSID:      session,
		TxnNumber: &splitTxn,
		Object: bson.D{{"applyOps", []db.Oplog{
			{
				Operation: "u",
				Namespace: defs.ConfigChunksNS,
				Object:    bson.D{{"_id", first}, {"uuid", selected}, {"shard", "rs1"}},
				Query:     bson.D{{"_id", first}},
			},
			{Operation: "i", Namespace: defs.ConfigChunksNS, Object: bson.D{{"_id", second}, {"uuid", selected}}},
			{Operation: "i", Namespace: defs.ConfigChunksNS, Object: bson.D{{"_id", other}, {"uuid", unselected}}},
		}}},
	}
	require.NoError(t, apply(split))
	require.Len(t, mdb.appliedOps, 2)
	require.Empty(t, mdb.lookups)
	require.Equal(t, selected, mdb.chunks[second])

	merge := db.Oplog{
		Timestamp: bson.Timestamp{T: 2},
		Operation: "c",
		Namespace: "admin.$cmd",
		LSID:      session,
		TxnNumber: &mergeTxn,
		Object: bson.D{
			{"applyOps", []db.Oplog{
				{
					Operation: "u",
					Namespace: defs.ConfigChunksNS,
					Object:    bson.D{{"$v", 2}, {"diff", bson.D{{"u", bson.D{{"shard", "rs2"}}}}}},
					Query:     bson.D{{"_id", first}},
				},
				{Operation: "d", Namespace: defs.ConfigChunksNS, Object: bson.D{{"_id", second}}},
				{Operation: "d", Namespace: defs.ConfigChunksNS, Object: bson.D{{"_id", other}}},
			}},
			{"prepare", true},
		},
	}
	require.NoError(t, apply(merge))
	require.Len(t, mdb.appliedOps, 2)
	require.Empty(t, mdb.lookups)

	commit := db.Oplog{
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
	require.Len(t, mdb.appliedOps, 4)
	require.Equal(t, "u", mdb.appliedOps[2].Operation)
	require.Equal(t, bson.D{{"_id", first}}, mdb.appliedOps[2].Query)
	require.Equal(t, "d", mdb.appliedOps[3].Operation)
	require.Equal(t, bson.D{{"_id", second}}, mdb.appliedOps[3].Object)
	require.Equal(t, []bson.ObjectID{first, second, other}, mdb.lookups)
	require.Equal(t, unselected, mdb.chunks[other])

	repeatedDelete := db.Oplog{
		Timestamp: bson.Timestamp{T: 4},
		Operation: "d",
		Namespace: defs.ConfigChunksNS,
		Object:    bson.D{{"_id", second}},
	}
	require.NoError(t, apply(repeatedDelete))
	require.Len(t, mdb.appliedOps, 4)
	require.Equal(t, []bson.ObjectID{first, second, other, second}, mdb.lookups)

	unselectedDelete := repeatedDelete
	unselectedDelete.Object = bson.D{{"_id", other}}
	isSelected, err := replay.isOpSelected(&unselectedDelete)
	require.NoError(t, err)
	require.False(t, isSelected)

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
