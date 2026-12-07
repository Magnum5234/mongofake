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
	client, err := mongo.Connect(b.ClientOptions(t))
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(func() { disconnect(t, client) })
	return client.Database(b.Database())
}

// ForEach runs test as a subtest against the fake and, if Main started a container,
// against MongoDB. Each subtest gets a new backend.
func ForEach(t *testing.T, test func(t *testing.T, b Backend)) {
	t.Run("fake", func(t *testing.T) { test(t, NewFake(t)) })
	if containerURI != "" {
		t.Run("mongodb", func(t *testing.T) { test(t, NewMongo(t, containerURI)) })
	}
}

// Fake is the in-memory mongofake deployment.
type Fake struct {
	dep *mongofake.Deployment
}

// NewFake returns a fake backend with an empty database.
func NewFake(t testing.TB) *Fake {
	return &Fake{dep: mongofake.New(databaseName(t))}
}

// Deployment returns the underlying deployment, e.g. for fake-only checks.
func (f *Fake) Deployment() *mongofake.Deployment { return f.dep }

// Insert implements Backend.
func (f *Fake) Insert(t testing.TB, collection string, docs any) {
	t.Helper()
	if err := f.dep.AddDocuments(collection, docs); err != nil {
		t.Fatalf("insert into %s: %v", collection, err)
	}
}

// ClientOptions implements Backend.
func (f *Fake) ClientOptions(t testing.TB) *options.ClientOptions {
	t.Helper()
	opts, err := f.dep.ClientOptions()
	if err != nil {
		t.Fatalf("client options: %v", err)
	}
	return opts
}

// Database implements Backend.
func (f *Fake) Database() string { return f.dep.Database() }

// Mongo is a real MongoDB server.
type Mongo struct {
	uri string
	db  *mongo.Database
}

// NewMongo returns a backend on the server at uri, using a new database named after the test.
func NewMongo(t testing.TB, uri string) *Mongo {
	t.Helper()
	client, err := mongo.Connect(options.Client().ApplyURI(uri))
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(func() { disconnect(t, client) })
	return &Mongo{uri: uri, db: client.Database(databaseName(t))}
}

// codeNamespaceExists is returned when creating a collection that exists.
const codeNamespaceExists = 48

// Insert implements Backend.
func (m *Mongo) Insert(t testing.TB, collection string, docs any) {
	t.Helper()
	ctx := context.Background()
	if v := reflect.ValueOf(docs); v.Kind() == reflect.Slice && v.Len() == 0 {
		// Matches the fake, where inserting nothing creates the collection.
		var cmdErr mongo.CommandError
		if err := m.db.CreateCollection(ctx, collection); err != nil &&
			!(errors.As(err, &cmdErr) && cmdErr.Code == codeNamespaceExists) {
			t.Fatalf("create %s: %v", collection, err)
		}
		return
	}
	if _, err := m.db.Collection(collection).InsertMany(ctx, docs); err != nil {
		t.Fatalf("insert into %s: %v", collection, err)
	}
}

// ClientOptions implements Backend.
func (m *Mongo) ClientOptions(testing.TB) *options.ClientOptions {
	return options.Client().ApplyURI(m.uri)
}

// Database implements Backend.
func (m *Mongo) Database() string { return m.db.Name() }

func disconnect(t testing.TB, client *mongo.Client) {
	t.Helper()
	if err := client.Disconnect(context.Background()); err != nil {
		t.Errorf("disconnect: %v", err)
	}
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
