package oplog

import (
	"context"
	"strings"

	"github.com/mongodb/mongo-tools/common/bsonutil"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/percona/percona-backup-mongodb/pbm/errors"
	"github.com/percona/percona-backup-mongodb/pbm/util"
)

func isConfigDatabasesOpSelected(op *Record, includeNS map[string]map[string]bool) bool {
	// create/drop database and movePrimary ops contain o2._id with the database name
	value, _ := bsonutil.FindValueByKey("_id", &op.Query)
	db, ok := value.(string)
	if !ok {
		return false
	}
	_, selected := includeNS[db]
	return selected
}

func isConfigCollectionsOpSelected(op *Record, includeNS map[string]map[string]bool) (bool, error) {
	var doc *bson.D
	switch op.Operation {
	case "i", "d":
		doc = &op.Object
	case "u":
		doc = &op.Query
	default:
		return false, nil
	}

	value, _ := bsonutil.FindValueByKey("_id", doc)
	ns, _ := value.(string)
	db, coll, ok := strings.Cut(ns, ".")
	if !ok || db == "" || coll == "" {
		return false, errors.Errorf("invalid or missing namespace _id in config.collections %q entry", op.Operation)
	}
	return includeNS[db][""] || includeNS[db][coll], nil
}

func isConfigChunksOpSelected(op *Record, selectedUUIDs util.UuidChunkMap, mdb mDBCl) (bool, error) {
	// Inserts and replacement updates carry the collection UUID.
	if op.Operation == "i" || op.Operation == "u" {
		if value, err := bsonutil.FindValueByKey("uuid", &op.Object); err == nil {
			uuid, ok := value.(bson.Binary)
			return ok && uuid.Subtype == bson.TypeBinaryUUID && selectedUUIDs.ContainsUUID(uuid.Data), nil
		}
	}

	// For an update without a UUID or a delete, look up the chunk by _id.
	var idDoc *bson.D
	switch op.Operation {
	case "u":
		idDoc = &op.Query
	case "d":
		idDoc = &op.Object
	default:
		return false, nil
	}

	value, _ := bsonutil.FindValueByKey("_id", idDoc)
	chunkID, ok := value.(bson.ObjectID)
	if !ok {
		return false, errors.Errorf("invalid or missing chunk _id in config.chunks %q entry", op.Operation)
	}

	uuid, err := mdb.getChunkUUID(context.TODO(), chunkID)
	if err != nil {
		return false, err
	}
	return uuid.Subtype == bson.TypeBinaryUUID && selectedUUIDs.ContainsUUID(uuid.Data), nil
}
