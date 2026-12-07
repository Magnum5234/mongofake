// Package mongofake provides an in-memory driver.Deployment for the MongoDB Go driver v2.
// A mongo.Client using it runs commands against documents held in memory; no socket is opened.
package mongofake

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"path"
	"strings"
	"sync"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/address"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/x/bsonx/bsoncore"
	"go.mongodb.org/mongo-driver/v2/x/mongo/driver"
	"go.mongodb.org/mongo-driver/v2/x/mongo/driver/description"
	"go.mongodb.org/mongo-driver/v2/x/mongo/driver/mnet"
	"go.mongodb.org/mongo-driver/v2/x/mongo/driver/wiremessage"
	"go.mongodb.org/mongo-driver/v2/x/mongo/driver/xoptions"
)

const serverAddr = address.Address("127.0.0.1:27017")

var sessionTimeoutMinutes int64 = 30

// serverDescription is reported by every connection. Wire version 21 corresponds to MongoDB 7.0.
var serverDescription = description.Server{
	CanonicalAddr:         serverAddr,
	MaxDocumentSize:       16 << 20,
	MaxMessageSize:        48000000,
	MaxBatchCount:         100000,
	SessionTimeoutMinutes: &sessionTimeoutMinutes,
	Kind:                  description.ServerKindRSPrimary,
	WireVersion:           &description.VersionRange{Max: 21},
}

// Deployment is a driver.Deployment that answers commands from an in-memory document store.
type Deployment struct {
	store    *store
	database string

	updates       chan description.Topology
	subscribeOnce sync.Once
	closeOnce     sync.Once
}

var (
	_ driver.Deployment   = (*Deployment)(nil)
	_ driver.Server       = (*Deployment)(nil)
	_ driver.Connector    = (*Deployment)(nil)
	_ driver.Disconnector = (*Deployment)(nil)
	_ driver.Subscriber   = (*Deployment)(nil)
)

// New returns a Deployment with an empty database. Add documents with AddDocuments,
// AddExtJSON or AddFS.
func New(database string) *Deployment {
	return &Deployment{store: newStore(), database: database}
}

// Database returns the name of the deployment's database.
func (d *Deployment) Database() string { return d.database }

// AddFS adds one collection per .json file in files, named after the file without
// the extension. Subdirectories are searched too; other files are ignored.
func (d *Deployment) AddFS(files fs.FS) error {
	return fs.WalkDir(files, ".", func(name string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() || path.Ext(name) != ".json" {
			return err
		}
		data, err := fs.ReadFile(files, name)
		if err != nil {
			return err
		}
		if err := d.AddExtJSON(strings.TrimSuffix(path.Base(name), ".json"), data); err != nil {
			return fmt.Errorf("%s: %w", name, err)
		}
		return nil
	})
}

// AddExtJSON adds the Extended JSON documents in data to the collection; see ParseExtJSON.
// Plain JSON, such as the output of encoding/json, is valid Extended JSON.
func (d *Deployment) AddExtJSON(collection string, data []byte) error {
	docs, err := ParseExtJSON(data)
	if err != nil {
		return err
	}
	d.add(collection, docs)
	return nil
}

// AddDocuments adds Go values to the collection. docs must be a slice of anything
// the bson package marshals to a document: structs, maps or bson.D.
func (d *Deployment) AddDocuments(collection string, docs any) error {
	converted, err := toDocs(docs)
	if err != nil {
		return err
	}
	d.add(collection, converted)
	return nil
}

// add appends docs to the collection, creating it even if docs is empty.
func (d *Deployment) add(collection string, docs []bson.D) {
	d.store.mu.Lock()
	defer d.store.mu.Unlock()

	c := d.store.coll(d.database, collection, true)
	for _, doc := range docs {
		c.docs = append(c.docs, ensureID(doc))
	}
}

// ClientOptions returns options that connect a client to this deployment.
func (d *Deployment) ClientOptions() (*options.ClientOptions, error) {
	opts := options.Client()
	if err := xoptions.SetInternalClientOptions(opts, "deployment", d); err != nil {
		return nil, err
	}
	return opts, nil
}

// Client returns a mongo.Client that talks to this deployment.
// Extra options (registry, monitors, ...) must not configure hosts or connections.
func (d *Deployment) Client(opts ...*options.ClientOptions) (*mongo.Client, error) {
	base, err := d.ClientOptions()
	if err != nil {
		return nil, err
	}
	return mongo.Connect(append(opts, base)...)
}

// SelectServer implements driver.Deployment.
func (d *Deployment) SelectServer(context.Context, description.ServerSelector) (driver.Server, error) {
	return d, nil
}

// Kind implements driver.Deployment.
func (d *Deployment) Kind() description.TopologyKind { return description.TopologyKindSingle }

// GetServerSelectionTimeout implements driver.Deployment.
func (d *Deployment) GetServerSelectionTimeout() time.Duration { return 0 }

// Connection implements driver.Server. Each call returns its own connection, so concurrent use is safe.
func (d *Deployment) Connection(context.Context) (*mnet.Connection, error) {
	return mnet.NewConnection(&conn{store: d.store}), nil
}

// RTTMonitor implements driver.Server.
func (d *Deployment) RTTMonitor() driver.RTTMonitor { return zeroRTT{} }

// Connect implements driver.Connector.
func (d *Deployment) Connect() error { return nil }

// Disconnect implements driver.Disconnector.
func (d *Deployment) Disconnect(context.Context) error {
	d.closeOnce.Do(func() {
		if d.updates != nil {
			close(d.updates)
		}
	})
	return nil
}

// Subscribe implements driver.Subscriber. The single update enables sessions on the client.
func (d *Deployment) Subscribe() (*driver.Subscription, error) {
	d.subscribeOnce.Do(func() {
		d.updates = make(chan description.Topology, 1)
		d.updates <- description.Topology{SessionTimeoutMinutes: &sessionTimeoutMinutes}
	})
	return &driver.Subscription{Updates: d.updates}, nil
}

// Unsubscribe implements driver.Subscriber.
func (d *Deployment) Unsubscribe(*driver.Subscription) error { return nil }

type zeroRTT struct{}

func (zeroRTT) EWMA() time.Duration { return 0 }
func (zeroRTT) Min() time.Duration  { return 0 }
func (zeroRTT) Stats() string       { return "" }

// conn executes each written command against the store and keeps the reply for the next Read.
type conn struct {
	store *store
	reply []byte
}

var (
	_ mnet.ReadWriteCloser = (*conn)(nil)
	_ mnet.Describer       = (*conn)(nil)
)

func (c *conn) Write(_ context.Context, wm []byte) error {
	requestID, cmd, err := decodeMsg(wm)
	if err != nil {
		return err
	}
	c.reply, err = encodeMsg(requestID, c.store.run(cmd))
	return err
}

func (c *conn) Read(context.Context) ([]byte, error) {
	if c.reply == nil {
		return nil, errors.New("mongofake: read without a pending reply")
	}
	reply := c.reply
	c.reply = nil
	return reply, nil
}

func (*conn) Close() error                    { return nil }
func (*conn) Description() description.Server { return serverDescription }
func (*conn) ID() string                      { return "<mongofake>" }
func (*conn) DriverConnectionID() int64       { return 0 }
func (*conn) Address() address.Address        { return serverAddr }
func (*conn) Stale() bool                     { return false }
func (*conn) OIDCTokenGenID() uint64          { return 0 }
func (*conn) SetOIDCTokenGenID(uint64)        {}
func (*conn) ServerConnectionID() *int64      { id := int64(1); return &id }

// decodeMsg extracts the command from an OP_MSG and folds document sequences into it as arrays.
func decodeMsg(wm []byte) (int32, bson.D, error) {
	malformed := errors.New("mongofake: malformed OP_MSG")

	_, requestID, _, opcode, rem, ok := wiremessage.ReadHeader(wm)
	if !ok || opcode != wiremessage.OpMsg {
		return 0, nil, fmt.Errorf("mongofake: unsupported opcode %v", opcode)
	}
	flags, rem, ok := wiremessage.ReadMsgFlags(rem)
	if !ok {
		return 0, nil, malformed
	}
	if flags&wiremessage.ChecksumPresent != 0 && len(rem) >= 4 {
		rem = rem[:len(rem)-4]
	}

	var cmd, sequences bson.D
	for len(rem) > 0 {
		var stype wiremessage.SectionType
		if stype, rem, ok = wiremessage.ReadMsgSectionType(rem); !ok {
			return 0, nil, malformed
		}
		switch stype {
		case wiremessage.SingleDocument:
			var body bsoncore.Document
			if body, rem, ok = wiremessage.ReadMsgSectionSingleDocument(rem); !ok {
				return 0, nil, malformed
			}
			if err := bson.Unmarshal(body, &cmd); err != nil {
				return 0, nil, err
			}
		case wiremessage.DocumentSequence:
			var id string
			var raws []bsoncore.Document
			if id, raws, rem, ok = wiremessage.ReadMsgSectionDocumentSequence(rem); !ok {
				return 0, nil, malformed
			}
			docs := make(bson.A, 0, len(raws))
			for _, raw := range raws {
				var doc bson.D
				if err := bson.Unmarshal(raw, &doc); err != nil {
					return 0, nil, err
				}
				docs = append(docs, doc)
			}
			sequences = append(sequences, bson.E{Key: id, Value: docs})
		default:
			return 0, nil, malformed
		}
	}
	return requestID, append(cmd, sequences...), nil
}

// encodeMsg wraps a reply document into an OP_MSG answering requestID.
func encodeMsg(requestID int32, reply bson.D) ([]byte, error) {
	body, err := bson.Marshal(reply)
	if err != nil {
		return nil, err
	}
	idx, dst := wiremessage.AppendHeaderStart(nil, wiremessage.NextRequestID(), requestID, wiremessage.OpMsg)
	dst = wiremessage.AppendMsgFlags(dst, 0)
	dst = wiremessage.AppendMsgSectionType(dst, wiremessage.SingleDocument)
	dst = append(dst, body...)
	return bsoncore.UpdateLength(dst, idx, int32(len(dst[idx:]))), nil
}
