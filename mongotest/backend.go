// Package mongotest runs tests against the mongofake deployment and, optionally,
// against a real MongoDB server in a Docker container.
//
//	func TestMain(m *testing.M) { os.Exit(mongotest.Main(m)) }
//
//	func TestRepo(t *testing.T) {
//		mongotest.ForEach(t, func(t *testing.T, b mongotest.Backend) {
//			b.Insert(t, "users", []User{{Name: "Ada"}})
//			db := mongotest.Connect(t, b)
//			// ...
//		})
//	}
package mongotest

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"

	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/Magnum5234/mongofake"
)

// Backend is a server tests run against. Each backend uses a database of its own.
type Backend interface {
	// Insert adds docs, a slice of structs, maps or bson.D, to the collection.
	// An empty slice creates the collection.
	Insert(t testing.TB, collection string, docs any)
	// ClientOptions returns the options of a client connected to the backend.
	ClientOptions(t testing.TB) *options.ClientOptions
	// Database is the name of the database holding the inserted documents.
	Database() string
}

// ClientOpts changes the client options of a backend after the backend has set its own,
// e.g. to set a registry or BSON options. It must not change how the client connects.
type ClientOpts func(opts *options.ClientOptions) (*options.ClientOptions, error)

// ClientOptsFunc matches ClientOpts and any function type of your own with the same signature.
type ClientOptsFunc interface {
	~func(*options.ClientOptions) (*options.ClientOptions, error)
}

// ToClientOpts converts a slice of such functions, e.g. of your own ClientOpts type,
// for NewFake and NewMongo; Go does not convert slices of different element types.
func ToClientOpts[F ClientOptsFunc](fns []F) []ClientOpts {
	out := make([]ClientOpts, len(fns))
	for i, fn := range fns {
		out[i] = ClientOpts(fn)
	}
	return out
}

// InsertExtJSON inserts Extended JSON documents (an array or one object per line) into b.
func InsertExtJSON(t testing.TB, b Backend, collection string, data []byte) {
	t.Helper()
	docs, err := mongofake.ParseExtJSON(data)
	if err != nil {
		t.Fatalf("parse %s: %v", collection, err)
	}
	b.Insert(t, collection, docs)
}

// Connect connects a client with b's options and returns b's database.
// The client is disconnected when the test ends.
func Connect(t testing.TB, b Backend) *mongo.Database {
	t.Helper()
	return connect(t, b.ClientOptions(t)).Database(b.Database())
}

// ForEach runs test as a subtest against the fake and, if Main started a container,
// against MongoDB. Each subtest gets a new backend with the client options given to Main.
func ForEach(t *testing.T, test func(t *testing.T, b Backend)) {
	t.Run("fake", func(t *testing.T) { test(t, NewFake(t, mainState.clientOpts...)) })
	if mainState.uri != "" {
		t.Run("mongodb", func(t *testing.T) { test(t, NewMongo(t, mainState.uri, mainState.clientOpts...)) })
	}
}

// Fake is the in-memory mongofake deployment.
type Fake struct {
	clientBackend
	dep *mongofake.Deployment
}

// NewFake returns a fake backend with an empty database.
func NewFake(t testing.TB, clientOpts ...ClientOpts) *Fake {
	t.Helper()
	dep := mongofake.New(databaseName(t))
	return &Fake{
		clientBackend: newClientBackend(t, dep.Database(), dep.ClientOptions, clientOpts),
		dep:           dep,
	}
}

// Deployment returns the underlying deployment, e.g. for fake-only checks.
func (f *Fake) Deployment() *mongofake.Deployment { return f.dep }

// Mongo is a real MongoDB server.
type Mongo struct {
	clientBackend
}

// NewMongo returns a backend on the server at uri, using a new database named after the test.
func NewMongo(t testing.TB, uri string, clientOpts ...ClientOpts) *Mongo {
	t.Helper()
	base := func() (*options.ClientOptions, error) { return options.Client().ApplyURI(uri), nil }
	return &Mongo{clientBackend: newClientBackend(t, databaseName(t), base, clientOpts)}
}

// clientBackend implements Backend for both backends, which differ only in their base options.
// Data is inserted through a client, so the ClientOpts (e.g. a registry) apply to it too.
type clientBackend struct {
	baseOptions func() (*options.ClientOptions, error)
	clientOpts  []ClientOpts
	db          *mongo.Database // for inserts
}

func newClientBackend(t testing.TB, database string, baseOptions func() (*options.ClientOptions, error), clientOpts []ClientOpts) clientBackend {
	t.Helper()
	b := clientBackend{baseOptions: baseOptions, clientOpts: clientOpts}
	b.db = connect(t, b.ClientOptions(t)).Database(database)
	return b
}

// ClientOptions implements Backend: the base options, then the ClientOpts in order.
func (b *clientBackend) ClientOptions(t testing.TB) *options.ClientOptions {
	t.Helper()
	opts, err := b.baseOptions()
	if err != nil {
		t.Fatalf("client options: %v", err)
	}
	for _, apply := range b.clientOpts {
		if opts, err = apply(opts); err != nil {
			t.Fatalf("client options: %v", err)
		}
	}
	return opts
}

// Database implements Backend.
func (b *clientBackend) Database() string { return b.db.Name() }

// codeNamespaceExists is returned when creating a collection that exists.
const codeNamespaceExists = 48

// Insert implements Backend.
func (b *clientBackend) Insert(t testing.TB, collection string, docs any) {
	t.Helper()
	ctx := context.Background()
	if v := reflect.ValueOf(docs); v.Kind() == reflect.Slice && v.Len() == 0 {
		var cmdErr mongo.CommandError
		if err := b.db.CreateCollection(ctx, collection); err != nil &&
			!(errors.As(err, &cmdErr) && cmdErr.Code == codeNamespaceExists) {
			t.Fatalf("create %s: %v", collection, err)
		}
		return
	}
	if _, err := b.db.Collection(collection).InsertMany(ctx, docs); err != nil {
		t.Fatalf("insert into %s: %v", collection, err)
	}
}

// connect connects a client and disconnects it when the test ends.
func connect(t testing.TB, opts *options.ClientOptions) *mongo.Client {
	t.Helper()
	client, err := mongo.Connect(opts)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(func() {
		if err := client.Disconnect(context.Background()); err != nil {
			t.Errorf("disconnect: %v", err)
		}
	})
	return client
}

var databaseCount atomic.Int64

// databaseName returns a valid database name unique to the test.
func databaseName(t testing.TB) string {
	name := strings.Map(func(r rune) rune {
		if strings.ContainsRune(`/\. "$`, r) {
			return '_'
		}
		return r
	}, t.Name())
	return fmt.Sprintf("%.50s_%d", name, databaseCount.Add(1))
}
