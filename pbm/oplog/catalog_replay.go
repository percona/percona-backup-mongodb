package oplog

import (
	"container/list"
	"context"
	"strings"

	"github.com/mongodb/mongo-tools/common/bsonutil"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"

	"github.com/percona/percona-backup-mongodb/pbm/defs"
	"github.com/percona/percona-backup-mongodb/pbm/errors"
)

// selectiveCatalogState tracks collection UUID decisions and buffers chunks for unknown owners.
type selectiveCatalogState struct {
	filter        collectionUUIDFilter
	pendingChunks chunkBuffer
}

func newSelectiveCatalogState(
	catalog []CatalogCollection,
	includeNS map[string]map[string]bool,
) *selectiveCatalogState {
	filter := make(collectionUUIDFilter, len(catalog))
	for _, collection := range catalog {
		db, coll, _ := strings.Cut(collection.Namespace, ".")
		colls := includeNS[db]
		selected := colls[""] || colls[coll]
		filter.set(collection.UUID[:], selected)
	}
	return &selectiveCatalogState{filter: filter}
}

// bufferPendingChunk buffers selective config.chunks inserts only when their collection UUID is unknown.
// It returns true, nil for a buffered insert (including a duplicate) or a delete that removes a pending insert.
// It returns false, nil if the entry should continue through normal replay, and false with an error
// if an insert needs buffering but has no valid chunk ID.
func (s *selectiveCatalogState) bufferPendingChunk(op *Record) (bool, error) {
	switch op.Operation {
	case "i":
		value, _ := bsonutil.FindValueByKey("uuid", &op.Object)
		uuid, ok := value.(bson.Binary)
		if !ok || uuid.Subtype != bson.TypeBinaryUUID || len(uuid.Data) != 16 {
			return false, nil
		}
		if _, known := s.filter.lookup(uuid.Data); known {
			return false, nil
		}

		value, _ = bsonutil.FindValueByKey("_id", &op.Object)
		id, ok := value.(bson.ObjectID)
		if !ok {
			return false, errors.New("invalid or missing chunk _id in config.chunks insert")
		}
		s.pendingChunks.add(uuid.Data, id, *op)
		return true, nil
	case "d":
		value, _ := bsonutil.FindValueByKey("_id", &op.Object)
		id, ok := value.(bson.ObjectID)
		if !ok {
			return false, nil
		}
		return s.pendingChunks.remove(id), nil
	default:
		return false, nil
	}
}

func (s *selectiveCatalogState) isUUIDSelected(uuid []byte) bool {
	selected, _ := s.filter.lookup(uuid)
	return selected
}

// excludeUUID records an excluded collection and discards its pending chunks.
func (s *selectiveCatalogState) excludeUUID(uuid []byte) {
	s.filter.set(uuid, false)
	s.pendingChunks.discard(uuid)
}

// selectUUID records a selected collection and applies its pending chunks.
// Call it only after the catalog write succeeds.
func (s *selectiveCatalogState) selectUUID(uuid []byte, applyOp func(Record) error) error {
	s.filter.set(uuid, true)
	return s.pendingChunks.apply(uuid, applyOp)
}

func (o *OplogRestore) isSelectiveCollectionRoutingEnabled() bool {
	return o.isSelective() && o.nodeInfo.IsConfigSrv() && o.catalogState != nil
}

func (o *OplogRestore) isSelectiveConfigDatabaseOp(op *Record) bool {
	return o.isSelective() && o.nodeInfo.IsConfigSrv() && op.Namespace == defs.ConfigDatabasesNS
}

func (o *OplogRestore) isSelectiveCollectionRoutingOp(op *Record) bool {
	return o.isSelectiveConfigCollectionOp(op) || o.isSelectiveConfigChunkOp(op)
}

func (o *OplogRestore) isSelectiveConfigCollectionOp(op *Record) bool {
	if !o.isSelectiveCollectionRoutingEnabled() {
		return false
	}

	return op.Namespace == defs.ConfigCollectionsNS
}

func (o *OplogRestore) isSelectiveConfigChunkOp(op *Record) bool {
	if !o.isSelectiveCollectionRoutingEnabled() {
		return false
	}

	return op.Namespace == defs.ConfigChunksNS
}

func (o *OplogRestore) isCatalogOpSelected(op *Record) (bool, error) {
	switch op.Namespace {
	case defs.ConfigDatabasesNS:
		return isConfigDatabasesOpSelected(op, o.includeNS), nil
	case defs.ConfigCollectionsNS:
		return isConfigCollectionsOpSelected(op, o.includeNS)
	case defs.ConfigChunksNS:
		return isConfigChunksOpSelected(op, o.catalogState, o.mdb)
	default:
		return false, nil
	}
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
	colls := includeNS[db]
	return colls[""] || colls[coll], nil
}

func isConfigChunksOpSelected(op *Record, state *selectiveCatalogState, mdb mDBCl) (bool, error) {
	uuid, err := configChunkUUID(op, mdb)
	if err != nil {
		return false, err
	}
	if uuid == nil {
		return false, nil
	}
	return state.isUUIDSelected(uuid), nil
}

// configCollectionWriteUUID reads the UUID from a config.collections insert or update during selective replay.
// It returns nil if the entry does not supply a valid collection UUID.
func (o *OplogRestore) configCollectionWriteUUID(op *Record) []byte {
	if !o.isSelectiveConfigCollectionOp(op) {
		return nil
	}
	if op.Operation != "i" && op.Operation != "u" {
		return nil
	}

	value, _ := bsonutil.FindValueByKey("uuid", &op.Object)
	uuid, ok := value.(bson.Binary)
	if !ok || uuid.Subtype != bson.TypeBinaryUUID || len(uuid.Data) != 16 {
		return nil
	}

	return uuid.Data
}

// configChunkUUID returns the collection UUID for a chunk operation, or nil if it cannot be determined.
func configChunkUUID(op *Record, mdb mDBCl) ([]byte, error) {
	// Inserts and replacement updates carry the collection UUID.
	if op.Operation == "i" || op.Operation == "u" {
		if value, err := bsonutil.FindValueByKey("uuid", &op.Object); err == nil {
			uuid, ok := value.(bson.Binary)
			if !ok || uuid.Subtype != bson.TypeBinaryUUID || len(uuid.Data) != 16 {
				return nil, errors.Errorf("invalid UUID in config.chunks %q entry", op.Operation)
			}
			return uuid.Data, nil
		}
	}

	// An insert without a UUID is invalid.
	// For an update without a UUID or a delete, look up the chunk by _id.
	var idDoc *bson.D
	switch op.Operation {
	case "i":
		return nil, errors.New("missing UUID in config.chunks insert")
	case "u":
		idDoc = &op.Query
	case "d":
		idDoc = &op.Object
	default:
		// Other operation types don't need a chunk UUID.
		return nil, nil
	}

	value, _ := bsonutil.FindValueByKey("_id", idDoc)
	chunkID, ok := value.(bson.ObjectID)
	if !ok {
		return nil, errors.Errorf("invalid or missing chunk _id in config.chunks %q entry", op.Operation)
	}

	uuid, err := mdb.getChunkUUID(context.TODO(), chunkID)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return nil, nil
	}
	if err != nil {
		return nil, errors.Wrap(err, "get chunk UUID from live catalog")
	}
	return uuid.Data, nil
}

// CatalogCollection identifies a collection in the backup's config.collections dump.
type CatalogCollection struct {
	Namespace string
	UUID      [16]byte
}

// ConfigureCatalogReplay initializes selective catalog state on the config server.
// Call it after SetIncludeNS so the archive and oplog use the same namespace selection.
// It records excluded collections too, so their chunks are skipped instead of buffered.
// A nil or empty catalog starts replay with no known collection UUIDs.
func (o *OplogRestore) ConfigureCatalogReplay(catalog []CatalogCollection) {
	if !o.nodeInfo.IsConfigSrv() || !o.isSelective() {
		o.catalogState = nil
		return
	}

	o.catalogState = newSelectiveCatalogState(catalog, o.includeNS)
}

// collectionUUIDFilter is keyed by raw collection UUID. False means excluded;
// an absent UUID is unknown.
type collectionUUIDFilter map[string]bool

func (f collectionUUIDFilter) set(uuid []byte, selected bool) {
	f[string(uuid)] = selected
}

func (f collectionUUIDFilter) lookup(uuid []byte) (bool, bool) {
	selected, known := f[string(uuid)]
	return selected, known
}

// chunkBuffer holds chunk inserts until their collection UUID is classified.
// It preserves insert order per collection and supports removal by chunk ID.
type chunkBuffer struct {
	byUUID map[string]*list.List
	byID   map[bson.ObjectID]*list.Element
}

// chunkBufferEntry stores an insert and the keys needed to remove it from both indexes.
type chunkBufferEntry struct {
	collectionUUID string // Raw UUID bytes used as the key in byUUID.
	id             bson.ObjectID
	op             Record
}

// add appends an insert to the collection's queue unless the chunk ID is already pending.
func (p *chunkBuffer) add(uuid []byte, id bson.ObjectID, op Record) {
	// Consecutive oplog slices can share an entry at their boundary.
	if _, exists := p.byID[id]; exists {
		return
	}
	if p.byID == nil {
		p.byID = make(map[bson.ObjectID]*list.Element)
		p.byUUID = make(map[string]*list.List)
	}

	collectionUUID := string(uuid)
	queue := p.byUUID[collectionUUID]
	if queue == nil {
		queue = list.New()
		p.byUUID[collectionUUID] = queue
	}
	p.byID[id] = queue.PushBack(chunkBufferEntry{collectionUUID: collectionUUID, id: id, op: op})
}

// remove drops the insert for the given chunk ID and reports whether it was pending.
func (p *chunkBuffer) remove(id bson.ObjectID) bool {
	element, exists := p.byID[id]
	if !exists {
		return false
	}

	entry := element.Value.(chunkBufferEntry)
	queue := p.byUUID[entry.collectionUUID]
	queue.Remove(element)
	delete(p.byID, id)
	if queue.Len() == 0 {
		delete(p.byUUID, entry.collectionUUID)
	}
	return true
}

// discard drops all pending inserts for the collection without applying them.
func (p *chunkBuffer) discard(uuid []byte) {
	p.removeQueue(uuid)
}

// apply removes the collection's queue and applies its inserts in order.
// It stops at the first apply error.
func (p *chunkBuffer) apply(uuid []byte, applyOp func(Record) error) error {
	queue := p.removeQueue(uuid)
	if queue == nil {
		return nil
	}

	for element := queue.Front(); element != nil; element = element.Next() {
		entry := element.Value.(chunkBufferEntry)
		if err := applyOp(entry.op); err != nil {
			return errors.Wrap(err, "replay pending chunk insert")
		}
	}
	return nil
}

// removeQueue removes the collection's queue and clears its entries from the chunk ID index.
// It returns nil if there is no queue for the UUID.
func (p *chunkBuffer) removeQueue(uuid []byte) *list.List {
	collectionUUID := string(uuid)
	queue := p.byUUID[collectionUUID]
	if queue == nil {
		return nil
	}

	delete(p.byUUID, collectionUUID)
	for element := queue.Front(); element != nil; element = element.Next() {
		entry := element.Value.(chunkBufferEntry)
		delete(p.byID, entry.id)
	}
	return queue
}
