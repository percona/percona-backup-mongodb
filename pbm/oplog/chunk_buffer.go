package oplog

import (
	"container/list"

	"github.com/mongodb/mongo-tools/common/bsonutil"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/percona/percona-backup-mongodb/pbm/errors"
)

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
		if _, known := s.routingUUIDs.Lookup(uuid.Data); known {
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
