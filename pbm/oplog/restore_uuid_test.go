package oplog

import (
	"context"
	"testing"

	"github.com/mongodb/mongo-tools/common/db"
	"github.com/mongodb/mongo-tools/mongorestore/ns"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/percona/percona-backup-mongodb/pbm/errors"
	pbmidx "github.com/percona/percona-backup-mongodb/pbm/idx"
	"github.com/percona/percona-backup-mongodb/pbm/log"
	"github.com/percona/percona-backup-mongodb/pbm/snapshot"
	"github.com/percona/percona-backup-mongodb/pbm/topo"
	"github.com/percona/percona-backup-mongodb/pbm/version"
)

type uuidTestMDB struct {
	appliedOps []db.Oplog
}

func (d *uuidTestMDB) getUUIDForNS(_ context.Context, _ string) (bson.Binary, error) {
	return bson.Binary{}, nil
}

func (d *uuidTestMDB) getChunkUUID(_ context.Context, _ bson.ObjectID) (bson.Binary, error) {
	return bson.Binary{}, errors.New("unexpected chunk UUID lookup")
}

func (d *uuidTestMDB) ensureCollExists(_ string) error {
	return nil
}

func (d *uuidTestMDB) documentExists(_ context.Context, _ string, _ any) (bool, error) {
	return false, errors.New("unexpected documentExists call")
}

func (d *uuidTestMDB) applyOps(entries []interface{}) error {
	if len(entries) != 1 {
		return errors.New("applyOps without single oplog entry")
	}
	d.appliedOps = append(d.appliedOps, entries[0].(db.Oplog))
	return nil
}

func TestSetPreserveUUIDConsecutiveCommands(t *testing.T) {
	mdb := &uuidTestMDB{}
	noUUID, err := ns.NewMatcher(dontPreserveUUID)
	require.NoError(t, err)
	matcher, err := ns.NewMatcher(append(snapshot.ExcludeFromRestore, excludeFromOplog...))
	require.NoError(t, err)

	r := &OplogRestore{
		mdb:          mdb,
		ver:          &db.Version{7, 0, 0},
		excludeNS:    matcher,
		noUUIDns:     noUUID,
		preserveUUID: true,
		indexCatalog: pbmidx.NewCatalog(&version.MongoVersion{Version: []int{7, 0, 0}}),
		nodeInfo:     &topo.NodeInfo{},
		log:          log.DiscardEvent,
	}

	makeUUID := func(b byte) *bson.Binary {
		data := make([]byte, 16)
		data[0] = b
		return &bson.Binary{Subtype: bson.TypeBinaryUUID, Data: data}
	}

	ops := []struct {
		name         string
		op           db.Oplog
		wantPreserve bool
	}{
		{
			name: "create normal collection preserves UI",
			op: db.Oplog{
				Operation: "c",
				Namespace: "mydb.$cmd",
				UI:        makeUUID(1),
				Object:    bson.D{{"create", "coll1"}},
			},
			wantPreserve: true,
		},
		{
			name: "create system.views after normal collection strips UI",
			op: db.Oplog{
				Operation: "c",
				Namespace: "mydb.$cmd",
				UI:        makeUUID(2),
				Object:    bson.D{{"create", "system.views"}},
			},
			wantPreserve: false,
		},
		{
			name: "create normal collection after system.views preserves UI",
			op: db.Oplog{
				Operation: "c",
				Namespace: "mydb.$cmd",
				UI:        makeUUID(3),
				Object:    bson.D{{"create", "coll2"}},
			},
			wantPreserve: true,
		},
		{
			name: "create system.buckets after normal collection strips UI",
			op: db.Oplog{
				Operation: "c",
				Namespace: "mydb.$cmd",
				UI:        makeUUID(4),
				Object:    bson.D{{"create", "system.buckets.ts"}},
			},
			wantPreserve: false,
		},
		{
			name: "create normal collection after system.buckets preserves UI",
			op: db.Oplog{
				Operation: "c",
				Namespace: "mydb.$cmd",
				UI:        makeUUID(5),
				Object:    bson.D{{"create", "coll3"}},
			},
			wantPreserve: true,
		},
		{
			name: "non-command insert on normal collection preserves UI",
			op: db.Oplog{
				Operation: "i",
				Namespace: "mydb.coll3",
				UI:        makeUUID(5),
				Object:    bson.D{{"_id", 1}},
			},
			wantPreserve: true,
		},
		{
			name: "second non-command insert on same normal collection preserves UI",
			op: db.Oplog{
				Operation: "i",
				Namespace: "mydb.coll3",
				UI:        makeUUID(5),
				Object:    bson.D{{"_id", 2}},
			},
			wantPreserve: true,
		},
		{
			name: "non-command insert on system.views strips UI",
			op: db.Oplog{
				Operation: "i",
				Namespace: "mydb.system.views",
				UI:        makeUUID(6),
				Object:    bson.D{{"_id", "mydb.v1"}},
			},
			wantPreserve: false,
		},
	}

	for i, tc := range ops {
		t.Run(tc.name, func(t *testing.T) {
			require.NoError(t, r.handleNonTxnOp(tc.op))
			require.Len(t, mdb.appliedOps, i+1)
			if tc.wantPreserve {
				require.Equal(t, tc.op.UI, mdb.appliedOps[i].UI)
			} else {
				require.Nil(t, mdb.appliedOps[i].UI)
			}
		})
	}

	t.Run("create system.views first then normal collection preserves UI", func(t *testing.T) {
		mdb2 := &uuidTestMDB{}
		r2 := &OplogRestore{
			mdb:          mdb2,
			ver:          &db.Version{7, 0, 0},
			excludeNS:    matcher,
			noUUIDns:     noUUID,
			preserveUUID: true,
			indexCatalog: pbmidx.NewCatalog(&version.MongoVersion{Version: []int{7, 0, 0}}),
			nodeInfo:     &topo.NodeInfo{},
			log:          log.DiscardEvent,
		}

		viewOp := db.Oplog{
			Operation: "c",
			Namespace: "otherdb.$cmd",
			UI:        makeUUID(7),
			Object:    bson.D{{"create", "system.views"}},
		}
		collOp := db.Oplog{
			Operation: "c",
			Namespace: "otherdb.$cmd",
			UI:        makeUUID(8),
			Object:    bson.D{{"create", "normal"}},
		}

		require.NoError(t, r2.handleNonTxnOp(viewOp))
		require.NoError(t, r2.handleNonTxnOp(collOp))
		require.Len(t, mdb2.appliedOps, 2)
		require.Nil(t, mdb2.appliedOps[0].UI)
		require.Equal(t, collOp.UI, mdb2.appliedOps[1].UI)
	})
}
