package oplog

import (
	"context"
	"strings"

	"github.com/mongodb/mongo-tools/common/bsonutil"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/percona/percona-backup-mongodb/pbm/errors"
)

// RoutingUUIDSelection maps raw collection UUIDs to their selection status.
// An absent UUID is unresolved. A nil map disables collection and chunk routing selection.
type RoutingUUIDSelection map[string]bool

// Set records the selection decision for a collection UUID.
func (s RoutingUUIDSelection) Set(uuid []byte, selected bool) {
	s[string(uuid)] = selected
}

// Lookup returns the selection decision and whether the collection UUID is known.
func (s RoutingUUIDSelection) Lookup(uuid []byte) (bool, bool) {
	selected, known := s[string(uuid)]
	return selected, known
}

// selectiveCatalogState tracks collection UUID decisions and buffers chunks for unknown owners.
type selectiveCatalogState struct {
	routingUUIDs  RoutingUUIDSelection
	pendingChunks chunkBuffer
}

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

// configCollectionUUID reads the UUID from the catalog document, or returns nil if it is absent or invalid.
func configCollectionUUID(doc bson.D) []byte {
	value, _ := bsonutil.FindValueByKey("uuid", &doc)
	uuid, ok := value.(bson.Binary)
	if !ok || uuid.Subtype != bson.TypeBinaryUUID || len(uuid.Data) != 16 {
		return nil
	}

	return uuid.Data
}

// resolveRoutingUUID records the selection decision and discards or applies pending chunks.
// For a selected collection, call it only after the catalog write succeeds.
func (s *selectiveCatalogState) resolveRoutingUUID(uuid []byte, selected bool, applyOp func(Record) error) error {
	s.routingUUIDs.Set(uuid, selected)
	if !selected {
		s.pendingChunks.discard(uuid)
		return nil
	}

	return s.pendingChunks.apply(uuid, applyOp)
}

func (s *selectiveCatalogState) isConfigChunksOpSelected(op *Record, mdb mDBCl) (bool, error) {
	// Inserts and replacement updates carry the collection UUID.
	if op.Operation == "i" || op.Operation == "u" {
		if value, err := bsonutil.FindValueByKey("uuid", &op.Object); err == nil {
			uuid, ok := value.(bson.Binary)
			if !ok || uuid.Subtype != bson.TypeBinaryUUID {
				return false, nil
			}
			selected, _ := s.routingUUIDs.Lookup(uuid.Data)
			return selected, nil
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
	if uuid.Subtype != bson.TypeBinaryUUID {
		return false, nil
	}
	selected, _ := s.routingUUIDs.Lookup(uuid.Data)
	return selected, nil
}
