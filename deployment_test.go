package mongofake_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"maps"
	"net"
	"net/netip"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/fstest"
	"time"

	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/network"
	"github.com/moby/moby/client"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/x/mongo/driver/xoptions"

	"github.com/Magnum5234/mongofake"
)

// usersJSON is a JSON array export, settingsJSON a line-delimited one.
const usersJSON = `[
 {"_id": {"$oid": "65a000000000000000000001"}, "name": "Ada", "age": 36, "tags": ["admin", "dev"], "address": {"city": "London"}, "createdAt": {"$date": "2024-01-10T08:00:00Z"}, "__v": 0},
 {"_id": {"$oid": "65a000000000000000000002"}, "name": "Bob", "age": 25, "tags": ["dev"], "address": {"city": "Berlin"}, "createdAt": {"$date": "2024-02-01T08:00:00Z"}, "__v": 0},
 {"_id": {"$oid": "65a000000000000000000003"}, "name": "Cy", "age": 41, "tags": [], "address": {"city": "Berlin"}, "createdAt": {"$date": {"$numberLong": "1709280000000"}}, "__v": 2},
 {"_id": {"$oid": "65a000000000000000000004"}, "name": "Di", "age": 25, "tags": ["ops"], "address": {"city": "Paris"}, "__v": 0},
 {"_id": {"$oid": "65a000000000000000000005"}, "name": "Ed", "age": {"$numberLong": "52"}, "tags": ["ops", "dev"], "address": {"city": "London"}, "__v": 1}
]`

const settingsJSON = `{"_id": "custom123", "key": 24, "__v": 0}
{"_id": "other", "key": 1, "__v": 0}
`

type user struct {
	ID   bson.ObjectID `bson:"_id"`
	Name string        `bson:"name"`
	Age  int           `bson:"age"`
	Tags []string      `bson:"tags"`
	V    int           `bson:"__v"`
}

const (
	mongoImage     = "mongo:7"
	startupTimeout = 2 * time.Minute
)

var mongoPort = network.MustParsePort("27017/tcp")

// mongoURI is the connection string of the MongoDB container; empty when running with -short.
var mongoURI string

// healthcheck initiates a single-node replica set (needed for transactions)
// and succeeds once the node is the writable primary.
const healthcheck = `try { rs.status() } catch (e) { rs.initiate({_id: 'rs0', members: [{_id: 0, host: 'localhost:27017'}]}) }
quit(db.hello().isWritablePrimary ? 0 : 1)`

func TestMain(m *testing.M) {
	flag.Parse() // testing.Short needs parsed flags
	if testing.Short() {
		os.Exit(m.Run())
	}
	os.Exit(runWithMongo(m))
}

// runWithMongo runs the tests against a MongoDB container and returns the exit code.
func runWithMongo(m *testing.M) int {
	ctx := context.Background()

	docker, err := client.New(client.FromEnv)
	if err != nil {
		log.Printf("create docker client: %v", err)
		return 1
	}
	defer func() {
		if err := docker.Close(); err != nil {
			log.Printf("close docker client: %v", err)
		}
	}()

	id, uri, err := startMongo(ctx, docker)
	if id != "" {
		defer stopMongo(ctx, docker, id)
	}
	if err != nil {
		log.Printf("start mongo: %v", err)
		return 1
	}

	mongoURI = uri
	return m.Run()
}

// startMongo starts the container and waits until its healthcheck passes.
// The returned ID is set once the container runs, also if waiting fails.
func startMongo(ctx context.Context, docker *client.Client) (string, string, error) {
	if err := ensureImage(ctx, docker); err != nil {
		return "", "", err
	}

	hostPort, err := freePort()
	if err != nil {
		return "", "", err
	}

	resp, err := docker.ContainerCreate(ctx, client.ContainerCreateOptions{
		Config: &container.Config{
			Image:        mongoImage,
			Cmd:          []string{"--replSet", "rs0"},
			ExposedPorts: network.PortSet{mongoPort: {}},
			Healthcheck: &container.HealthConfig{
				Test:          []string{"CMD", "mongosh", "--quiet", "--eval", healthcheck},
				StartPeriod:   startupTimeout,
				StartInterval: 250 * time.Millisecond, // probe often while starting
				Interval:      time.Second,
				Timeout:       10 * time.Second,
				Retries:       3,
			},
		},
		HostConfig: &container.HostConfig{
			AutoRemove: true, // removed by Docker once stopped
			// Data in memory: faster than the default volumes and nothing to clean up.
			Tmpfs: map[string]string{"/data/db": "", "/data/configdb": ""},
			PortBindings: network.PortMap{mongoPort: {{
				HostIP:   netip.MustParseAddr("127.0.0.1"),
				HostPort: strconv.Itoa(hostPort),
			}}},
		},
	})
	if err != nil {
		return "", "", fmt.Errorf("create container: %w", err)
	}

	if _, err := docker.ContainerStart(ctx, resp.ID, client.ContainerStartOptions{}); err != nil {
		// AutoRemove only applies to containers that ran, so remove this one explicitly.
		if _, rmErr := docker.ContainerRemove(ctx, resp.ID, client.ContainerRemoveOptions{Force: true}); rmErr != nil {
			err = errors.Join(err, rmErr)
		}
		return "", "", fmt.Errorf("start container: %w", err)
	}

	if err := waitHealthy(ctx, docker, resp.ID); err != nil {
		return resp.ID, "", err
	}
	// directConnection: the replica set config names localhost:27017, not the mapped port.
	return resp.ID, fmt.Sprintf("mongodb://127.0.0.1:%d/?directConnection=true", hostPort), nil
}

// ensureImage pulls the image only if it is not available locally.
func ensureImage(ctx context.Context, docker *client.Client) error {
	if _, err := docker.ImageInspect(ctx, mongoImage); err == nil {
		return nil
	}
	pull, err := docker.ImagePull(ctx, mongoImage, client.ImagePullOptions{})
	if err != nil {
		return fmt.Errorf("pull image: %w", err)
	}
	if err := pull.Wait(ctx); err != nil {
		return fmt.Errorf("pull image: %w", err)
	}
	return nil
}

// freePort asks the OS for a free TCP port by binding to port 0.
func freePort() (int, error) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, fmt.Errorf("get free port: %w", err)
	}
	port := l.Addr().(*net.TCPAddr).Port
	if err := l.Close(); err != nil {
		return 0, fmt.Errorf("release free port: %w", err)
	}
	return port, nil
}

// waitHealthy polls the container until Docker reports it healthy.
func waitHealthy(ctx context.Context, docker *client.Client, id string) error {
	ctx, cancel := context.WithTimeout(ctx, startupTimeout)
	defer cancel()

	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()

	for {
		res, err := docker.ContainerInspect(ctx, id, client.ContainerInspectOptions{})
		if err != nil {
			return fmt.Errorf("inspect container: %w", err)
		}
		state := res.Container.State
		if !state.Running {
			return fmt.Errorf("container exited (status %s)", state.Status)
		}
		if state.Health != nil {
			switch state.Health.Status {
			case container.Healthy:
				return nil
			case container.Unhealthy:
				return errors.New("container is unhealthy")
			}
		}

		select {
		case <-ctx.Done():
			return fmt.Errorf("waiting for healthy container: %w", ctx.Err())
		case <-ticker.C:
		}
	}
}

// stopMongo kills the container without a grace period; AutoRemove deletes it afterwards.
func stopMongo(ctx context.Context, docker *client.Client, id string) {
	timeout := 0
	if _, err := docker.ContainerStop(ctx, id, client.ContainerStopOptions{Timeout: &timeout}); err != nil {
		log.Printf("stop container: %v", err)
	}
}

// backend is a server the tests run against. Each test gets a fresh one with its own database.
type backend interface {
	// Insert adds the Extended JSON documents in data (an array or one object per line)
	// to the collection coll. Empty data creates the collection.
	Insert(t *testing.T, coll string, data []byte)
	// ClientOptions returns the options of a client connected to the backend.
	ClientOptions(t *testing.T) *options.ClientOptions
	// Database is the name of the database holding the inserted documents.
	Database() string
}

// forEachBackend runs test against the fake deployment and, unless -short is set,
// against the MongoDB container started by TestMain.
func forEachBackend(t *testing.T, test func(t *testing.T, b backend)) {
	backends := map[string]func(t *testing.T) backend{"fake": newFakeBackend}
	if mongoURI != "" {
		backends["mongodb"] = newMongoBackend
	}
	for _, name := range slices.Sorted(maps.Keys(backends)) {
		t.Run(name, func(t *testing.T) { test(t, backends[name](t)) })
	}
}

// fakeBackend is the in-memory deployment.
type fakeBackend struct {
	dep *mongofake.Deployment
	db  string
}

func newFakeBackend(t *testing.T) backend {
	db := dbName(t)
	dep, err := mongofake.New(db, nil)
	require.NoError(t, err)
	return &fakeBackend{dep: dep, db: db}
}

func (f *fakeBackend) Insert(t *testing.T, coll string, data []byte) {
	t.Helper()
	require.NoError(t, f.dep.AddCollection(coll, data))
}

func (f *fakeBackend) ClientOptions(t *testing.T) *options.ClientOptions {
	t.Helper()
	opts := options.Client()
	require.NoError(t, xoptions.SetInternalClientOptions(opts, "deployment", f.dep))
	return opts
}

func (f *fakeBackend) Database() string { return f.db }

// mongoBackend is the MongoDB container started by TestMain.
type mongoBackend struct {
	db *mongo.Database
}

func newMongoBackend(t *testing.T) backend {
	mc, err := mongo.Connect(options.Client().ApplyURI(mongoURI))
	require.NoError(t, err)
	t.Cleanup(func() { disconnect(t, mc) })
	return &mongoBackend{db: mc.Database(dbName(t))}
}

func (m *mongoBackend) Insert(t *testing.T, coll string, data []byte) {
	t.Helper()
	ctx := context.Background()
	docs := parseExtJSON(t, data)
	if len(docs) == 0 {
		require.NoError(t, m.db.CreateCollection(ctx, coll))
		return
	}
	_, err := m.db.Collection(coll).InsertMany(ctx, docs)
	require.NoError(t, err)
}

func (m *mongoBackend) ClientOptions(*testing.T) *options.ClientOptions {
	return options.Client().ApplyURI(mongoURI)
}

func (m *mongoBackend) Database() string { return m.db.Name() }

func isFake(b backend) bool {
	_, ok := b.(*fakeBackend)
	return ok
}

// parseExtJSON decodes a JSON array or a stream of objects of Extended JSON documents.
func parseExtJSON(t *testing.T, data []byte) []bson.D {
	t.Helper()
	var raws []json.RawMessage
	if trimmed := bytes.TrimSpace(data); len(trimmed) > 0 && trimmed[0] == '[' {
		require.NoError(t, json.Unmarshal(trimmed, &raws))
	} else {
		dec := json.NewDecoder(bytes.NewReader(data))
		for dec.More() {
			var raw json.RawMessage
			require.NoError(t, dec.Decode(&raw))
			raws = append(raws, raw)
		}
	}
	docs := make([]bson.D, len(raws))
	for i, raw := range raws {
		require.NoError(t, bson.UnmarshalExtJSON(raw, false, &docs[i]))
	}
	return docs
}

// connect connects a client with the backend's options and returns its test database.
func connect(t *testing.T, b backend) *mongo.Database {
	t.Helper()
	mc, err := mongo.Connect(b.ClientOptions(t))
	require.NoError(t, err)
	t.Cleanup(func() { disconnect(t, mc) })
	return mc.Database(b.Database())
}

func disconnect(t *testing.T, mc *mongo.Client) {
	t.Helper()
	assert.NoError(t, mc.Disconnect(context.Background()), "disconnect")
}

var dbCount atomic.Int64

// dbName returns a database name unique to the test, so tests on the real server do not share data.
func dbName(t *testing.T) string {
	name := strings.Map(func(r rune) rune {
		if strings.ContainsRune(`/\. "$`, r) {
			return '_'
		}
		return r
	}, t.Name())
	return fmt.Sprintf("%.50s_%d", name, dbCount.Add(1))
}

// setup inserts the shared test data and connects to the backend.
func setup(t *testing.T, b backend) *mongo.Database {
	t.Helper()
	b.Insert(t, "users", []byte(usersJSON))
	b.Insert(t, "settings", []byte(settingsJSON))
	b.Insert(t, "keep", []byte("[]"))
	return connect(t, b)
}

// TestNew loads collections from a file system, which only the fake supports.
func TestNew(t *testing.T) {
	ctx := context.Background()
	files := fstest.MapFS{
		"users.json":           {Data: []byte(usersJSON)},
		"data/settings.json":   {Data: []byte(settingsJSON)},
		"data/ignored.txt":     {Data: []byte("not json")},
		"data/empty/keep.json": {Data: []byte("[]")},
	}
	dep, err := mongofake.New("mydb", files)
	require.NoError(t, err)
	mc, err := dep.Client()
	require.NoError(t, err)
	t.Cleanup(func() { disconnect(t, mc) })

	db := mc.Database("mydb")
	colls, err := db.ListCollectionNames(ctx, bson.D{})
	require.NoError(t, err)
	assert.ElementsMatch(t, []string{"keep", "settings", "users"}, colls)
	n, err := db.Collection("users").CountDocuments(ctx, bson.D{})
	require.NoError(t, err)
	assert.Equal(t, int64(5), n)
}

func names(t *testing.T, cur *mongo.Cursor, err error) []string {
	t.Helper()
	require.NoError(t, err)
	var users []user
	require.NoError(t, cur.All(context.Background(), &users))
	out := []string{}
	for _, u := range users {
		out = append(out, u.Name)
	}
	return out
}

func TestFind(t *testing.T) { forEachBackend(t, testFind) }

func testFind(t *testing.T, b backend) {
	ctx := context.Background()
	users := setup(t, b).Collection("users")
	oid, err := bson.ObjectIDFromHex("65a000000000000000000003")
	require.NoError(t, err)

	cases := []struct {
		name   string
		filter any
		opts   *options.FindOptionsBuilder
		want   []string
	}{
		{"all", bson.D{}, nil, []string{"Ada", "Bob", "Cy", "Di", "Ed"}},
		{"by object id", bson.D{{"_id", oid}}, nil, []string{"Cy"}},
		{"range sorted desc", bson.D{{"age", bson.D{{"$gte", 30}}}}, options.Find().SetSort(bson.D{{"age", -1}}), []string{"Ed", "Cy", "Ada"}},
		{"int64 equals int32", bson.D{{"age", 52}}, nil, []string{"Ed"}},
		{"multi-key sort", bson.D{}, options.Find().SetSort(bson.D{{"age", 1}, {"name", -1}}), []string{"Di", "Bob", "Ada", "Cy", "Ed"}},
		{"skip and limit", bson.D{}, options.Find().SetSort(bson.D{{"name", 1}}).SetSkip(1).SetLimit(2), []string{"Bob", "Cy"}},
		{"nested path", bson.D{{"address.city", "Berlin"}}, nil, []string{"Bob", "Cy"}},
		{"array contains", bson.D{{"tags", "dev"}}, nil, []string{"Ada", "Bob", "Ed"}},
		{"$all", bson.D{{"tags", bson.D{{"$all", bson.A{"ops", "dev"}}}}}, nil, []string{"Ed"}},
		{"$size", bson.D{{"tags", bson.D{{"$size", 0}}}}, nil, []string{"Cy"}},
		{"$in", bson.D{{"name", bson.D{{"$in", bson.A{"Ada", "Ed"}}}}}, nil, []string{"Ada", "Ed"}},
		{"$nin and $ne", bson.D{{"name", bson.D{{"$nin", bson.A{"Ada", "Ed"}}}}, {"age", bson.D{{"$ne", 25}}}}, nil, []string{"Cy"}},
		{"$or", bson.D{{"$or", bson.A{bson.D{{"name", "Ada"}}, bson.D{{"__v", 2}}}}}, nil, []string{"Ada", "Cy"}},
		{"$exists false", bson.D{{"createdAt", bson.D{{"$exists", false}}}}, nil, []string{"Di", "Ed"}},
		{"missing equals null", bson.D{{"createdAt", nil}}, nil, []string{"Di", "Ed"}},
		{"regex", bson.D{{"name", bson.Regex{Pattern: "^[ab]", Options: "i"}}}, nil, []string{"Ada", "Bob"}},
		{"$not", bson.D{{"age", bson.D{{"$not", bson.D{{"$lt", 50}}}}}}, nil, []string{"Ed"}},
		{"date range", bson.D{{"createdAt", bson.D{{"$gt", bson.DateTime(1706000000000)}}}}, nil, []string{"Bob", "Cy"}},
		{"batches", bson.D{}, options.Find().SetBatchSize(2), []string{"Ada", "Bob", "Cy", "Di", "Ed"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var opts []options.Lister[options.FindOptions]
			if tc.opts != nil {
				opts = append(opts, tc.opts)
			}
			cur, err := users.Find(ctx, tc.filter, opts...)
			assert.Equal(t, tc.want, names(t, cur, err))
		})
	}

	// The real server supports $where.
	if isFake(b) {
		_, err = users.Find(ctx, bson.D{{"$where", "true"}})
		assert.Error(t, err, "unsupported operators must fail")
	}
}

func TestProjection(t *testing.T) { forEachBackend(t, testProjection) }

func testProjection(t *testing.T, b backend) {
	ctx := context.Background()
	users := setup(t, b).Collection("users")

	var got bson.D
	opts := options.FindOne().SetProjection(bson.D{{"name", 1}, {"address.city", 1}, {"_id", 0}})
	require.NoError(t, users.FindOne(ctx, bson.D{{"name", "Ada"}}, opts).Decode(&got))
	assert.Equal(t, bson.D{{"name", "Ada"}, {"address", bson.D{{"city", "London"}}}}, got)

	opts = options.FindOne().SetProjection(bson.D{{"tags", 0}, {"address", 0}, {"createdAt", 0}, {"_id", 0}})
	require.NoError(t, users.FindOne(ctx, bson.D{{"name", "Ada"}}, opts).Decode(&got))
	assert.Equal(t, bson.D{{"name", "Ada"}, {"age", int32(36)}, {"__v", int32(0)}}, got)

	assert.ErrorIs(t, users.FindOne(ctx, bson.D{{"name", "nobody"}}).Err(), mongo.ErrNoDocuments)
}

func TestFindOneAndUpdate(t *testing.T) { forEachBackend(t, testFindOneAndUpdate) }

func testFindOneAndUpdate(t *testing.T, b backend) {
	ctx := context.Background()
	settings := setup(t, b).Collection("settings")
	filter := bson.D{{"_id", "custom123"}}
	update := bson.D{{"$set", bson.D{{"key", 42}}}}

	var before, after bson.M
	require.NoError(t, settings.FindOneAndUpdate(ctx, filter, update).Decode(&before))
	assert.Equal(t, int32(24), before["key"])

	opts := options.FindOneAndUpdate().SetReturnDocument(options.After)
	require.NoError(t, settings.FindOneAndUpdate(ctx, filter, bson.D{{"$inc", bson.D{{"key", 1}, {"__v", 1}}}}, opts).Decode(&after))
	assert.Equal(t, bson.M{"_id": "custom123", "key": int32(43), "__v": int32(1)}, after)

	assert.ErrorIs(t, settings.FindOneAndUpdate(ctx, bson.D{{"_id", "missing"}}, update).Err(), mongo.ErrNoDocuments)

	opts.SetUpsert(true)
	var upserted bson.M
	require.NoError(t, settings.FindOneAndUpdate(ctx, bson.D{{"_id", "missing"}}, update, opts).Decode(&upserted))
	assert.Equal(t, bson.M{"_id": "missing", "key": int32(42)}, upserted)

	var deleted bson.M
	require.NoError(t, settings.FindOneAndDelete(ctx, bson.D{}, options.FindOneAndDelete().SetSort(bson.D{{"key", 1}})).Decode(&deleted))
	assert.Equal(t, "other", deleted["_id"])
}

func TestCountAndDistinct(t *testing.T) { forEachBackend(t, testCountAndDistinct) }

func testCountAndDistinct(t *testing.T, b backend) {
	ctx := context.Background()
	users := setup(t, b).Collection("users")

	n, err := users.CountDocuments(ctx, bson.D{{"age", 25}})
	require.NoError(t, err)
	assert.Equal(t, int64(2), n)

	n, err = users.CountDocuments(ctx, bson.D{{"age", 99}})
	require.NoError(t, err)
	assert.Equal(t, int64(0), n)

	n, err = users.EstimatedDocumentCount(ctx)
	require.NoError(t, err)
	assert.Equal(t, int64(5), n)

	var cities, tags []string
	require.NoError(t, users.Distinct(ctx, "address.city", bson.D{}).Decode(&cities))
	assert.ElementsMatch(t, []string{"Berlin", "London", "Paris"}, cities)
	require.NoError(t, users.Distinct(ctx, "tags", bson.D{{"age", bson.D{{"$lt", 40}}}}).Decode(&tags))
	assert.ElementsMatch(t, []string{"admin", "dev", "ops"}, tags)
}

func TestInsert(t *testing.T) { forEachBackend(t, testInsert) }

func testInsert(t *testing.T, b backend) {
	ctx := context.Background()
	settings := setup(t, b).Collection("settings")

	res, err := settings.InsertOne(ctx, bson.D{{"key", 7}})
	require.NoError(t, err)
	assert.IsType(t, bson.ObjectID{}, res.InsertedID)

	_, err = settings.InsertOne(ctx, bson.D{{"_id", "custom123"}})
	assert.True(t, mongo.IsDuplicateKeyError(err), "want duplicate key error, got %v", err)

	// An ordered insert stops at the duplicate, so "c" is not inserted.
	_, err = settings.InsertMany(ctx, []any{bson.D{{"_id", "a"}}, bson.D{{"_id", "other"}}, bson.D{{"_id", "c"}}})
	assert.True(t, mongo.IsDuplicateKeyError(err), "want duplicate key error, got %v", err)
	n, err := settings.CountDocuments(ctx, bson.D{})
	require.NoError(t, err)
	assert.Equal(t, int64(4), n)
}

func TestUpdate(t *testing.T) { forEachBackend(t, testUpdate) }

func testUpdate(t *testing.T, b backend) {
	ctx := context.Background()
	users := setup(t, b).Collection("users")
	find := func(name string) bson.M {
		var doc bson.M
		require.NoError(t, users.FindOne(ctx, bson.D{{"name", name}}, options.FindOne().SetProjection(bson.D{{"_id", 0}, {"createdAt", 0}})).Decode(&doc))
		return doc
	}

	res, err := users.UpdateOne(ctx, bson.D{{"name", "Bob"}}, bson.D{
		{"$set", bson.D{{"address.zip", "10115"}, {"nick.short", "B"}}},
		{"$inc", bson.D{{"age", 1}, {"__v", 1}}},
		{"$push", bson.D{{"tags", "new"}}},
		{"$unset", bson.D{{"missing.path", ""}}},
	})
	require.NoError(t, err)
	assert.Equal(t, []int64{1, 1, 0}, []int64{res.MatchedCount, res.ModifiedCount, res.UpsertedCount})

	// A separate update, as two operators on the same path conflict.
	res, err = users.UpdateOne(ctx, bson.D{{"name", "Bob"}}, bson.D{
		{"$addToSet", bson.D{{"tags", bson.D{{"$each", bson.A{"dev", "x"}}}}}},
	})
	require.NoError(t, err)
	assert.Equal(t, []int64{1, 1}, []int64{res.MatchedCount, res.ModifiedCount})
	assert.Equal(t, bson.M{
		"name": "Bob", "age": int32(26), "__v": int32(1),
		"tags":    bson.A{"dev", "new", "x"},
		"address": bson.D{{"city", "Berlin"}, {"zip", "10115"}},
		"nick":    bson.D{{"short", "B"}},
	}, find("Bob"))

	// Setting the current value matches but does not modify.
	res, err = users.UpdateOne(ctx, bson.D{{"name", "Ada"}}, bson.D{{"$set", bson.D{{"age", 36}}}})
	require.NoError(t, err)
	assert.Equal(t, []int64{1, 0}, []int64{res.MatchedCount, res.ModifiedCount})

	res, err = users.UpdateMany(ctx, bson.D{{"address.city", "London"}}, bson.D{
		{"$pull", bson.D{{"tags", "dev"}}},
		{"$rename", bson.D{{"age", "years"}}},
		{"$max", bson.D{{"__v", 1}}},
	})
	require.NoError(t, err)
	assert.Equal(t, []int64{2, 2}, []int64{res.MatchedCount, res.ModifiedCount})
	assert.Equal(t, bson.M{"name": "Ada", "years": int32(36), "__v": int32(1), "tags": bson.A{"admin"}, "address": bson.D{{"city", "London"}}}, find("Ada"))

	res, err = users.UpdateOne(ctx, bson.D{{"name", "Flo"}}, bson.D{{"$set", bson.D{{"age", 30}}}, {"$setOnInsert", bson.D{{"__v", 0}}}}, options.UpdateOne().SetUpsert(true))
	require.NoError(t, err)
	assert.Equal(t, int64(1), res.UpsertedCount)
	assert.IsType(t, bson.ObjectID{}, res.UpsertedID)
	assert.Equal(t, bson.M{"name": "Flo", "age": int32(30), "__v": int32(0)}, find("Flo"))

	res, err = users.ReplaceOne(ctx, bson.D{{"name", "Di"}}, bson.D{{"name", "Dee"}, {"__v", 1}})
	require.NoError(t, err)
	assert.Equal(t, int64(1), res.ModifiedCount)
	assert.Equal(t, bson.M{"name": "Dee", "__v": int32(1)}, find("Dee"))

	_, err = users.UpdateOne(ctx, bson.D{{"name", "Cy"}}, bson.D{{"$set", bson.D{{"_id", "changed"}}}})
	assert.Error(t, err, "changing _id must fail")
	_, err = users.UpdateOne(ctx, bson.D{{"name", "Cy"}}, bson.D{{"$set", bson.D{{"tags.$", "x"}}}})
	assert.Error(t, err, "positional operators must fail")
}

func TestDeleteAndBulkWrite(t *testing.T) { forEachBackend(t, testDeleteAndBulkWrite) }

func testDeleteAndBulkWrite(t *testing.T, b backend) {
	ctx := context.Background()
	users := setup(t, b).Collection("users")

	one, err := users.DeleteOne(ctx, bson.D{{"age", 25}})
	require.NoError(t, err)
	assert.Equal(t, int64(1), one.DeletedCount)

	many, err := users.DeleteMany(ctx, bson.D{{"address.city", "London"}})
	require.NoError(t, err)
	assert.Equal(t, int64(2), many.DeletedCount)

	res, err := users.BulkWrite(ctx, []mongo.WriteModel{
		mongo.NewInsertOneModel().SetDocument(bson.D{{"name", "Gus"}, {"age", 20}}),
		mongo.NewUpdateManyModel().SetFilter(bson.D{}).SetUpdate(bson.D{{"$inc", bson.D{{"age", 1}}}}),
		mongo.NewDeleteOneModel().SetFilter(bson.D{{"name", "Cy"}}),
	})
	require.NoError(t, err)
	assert.Equal(t, []int64{1, 3, 1}, []int64{res.InsertedCount, res.ModifiedCount, res.DeletedCount})

	cur, err := users.Find(ctx, bson.D{}, options.Find().SetSort(bson.D{{"age", 1}}))
	assert.Equal(t, []string{"Gus", "Di"}, names(t, cur, err))
}

func TestAggregate(t *testing.T) { forEachBackend(t, testAggregate) }

func testAggregate(t *testing.T, b backend) {
	ctx := context.Background()
	users := setup(t, b).Collection("users")

	cur, err := users.Aggregate(ctx, mongo.Pipeline{
		{{"$match", bson.D{{"age", bson.D{{"$gt", 20}}}}}},
		{{"$group", bson.D{
			{"_id", "$address.city"},
			{"count", bson.D{{"$sum", 1}}},
			{"avgAge", bson.D{{"$avg", "$age"}}},
			{"oldest", bson.D{{"$max", "$age"}}},
			{"names", bson.D{{"$push", "$name"}}},
		}}},
		{{"$sort", bson.D{{"count", -1}, {"_id", 1}}}},
	})
	require.NoError(t, err)
	var groups []bson.M
	require.NoError(t, cur.All(ctx, &groups))
	assert.Equal(t, []bson.M{
		{"_id": "Berlin", "count": int32(2), "avgAge": 33.0, "oldest": int32(41), "names": bson.A{"Bob", "Cy"}},
		{"_id": "London", "count": int32(2), "avgAge": 44.0, "oldest": int64(52), "names": bson.A{"Ada", "Ed"}},
		{"_id": "Paris", "count": int32(1), "avgAge": 25.0, "oldest": int32(25), "names": bson.A{"Di"}},
	}, groups)

	cur, err = users.Aggregate(ctx, mongo.Pipeline{
		{{"$unwind", "$tags"}},
		{{"$match", bson.D{{"tags", "dev"}}}},
		{{"$count", "devs"}},
	})
	require.NoError(t, err)
	var counted []bson.M
	require.NoError(t, cur.All(ctx, &counted))
	assert.Equal(t, []bson.M{{"devs": int32(3)}}, counted)

	_, err = users.Aggregate(ctx, mongo.Pipeline{{{"$lookup", bson.D{}}}})
	assert.Error(t, err, "unsupported stages must fail")
}

func TestTransaction(t *testing.T) { forEachBackend(t, testTransaction) }

func testTransaction(t *testing.T, b backend) {
	ctx := context.Background()
	db := setup(t, b)
	settings := db.Collection("settings")
	session, err := db.Client().StartSession()
	require.NoError(t, err)
	defer session.EndSession(ctx)

	run := func(fail bool) error {
		_, err := session.WithTransaction(ctx, func(sc context.Context) (any, error) {
			if _, err := settings.InsertOne(sc, bson.D{{"_id", "tx"}}); err != nil {
				return nil, err
			}
			if _, err := settings.DeleteOne(sc, bson.D{{"_id", "other"}}); err != nil {
				return nil, err
			}
			if fail {
				return nil, errors.New("abort")
			}
			return nil, nil
		})
		return err
	}

	require.Error(t, run(true), "expected the callback error")
	n, err := settings.CountDocuments(ctx, bson.D{{"_id", bson.D{{"$in", bson.A{"tx", "other"}}}}})
	require.NoError(t, err)
	assert.Equal(t, int64(1), n)
	assert.NoError(t, settings.FindOne(ctx, bson.D{{"_id", "other"}}).Err())

	require.NoError(t, run(false))
	assert.NoError(t, settings.FindOne(ctx, bson.D{{"_id", "tx"}}).Err())
	assert.ErrorIs(t, settings.FindOne(ctx, bson.D{{"_id", "other"}}).Err(), mongo.ErrNoDocuments)
}

func TestAdmin(t *testing.T) { forEachBackend(t, testAdmin) }

func testAdmin(t *testing.T, b backend) {
	ctx := context.Background()
	db := setup(t, b)

	require.NoError(t, db.Client().Ping(ctx, nil))
	colls, err := db.ListCollectionNames(ctx, bson.D{})
	require.NoError(t, err)
	assert.ElementsMatch(t, []string{"keep", "settings", "users"}, colls)

	// Filtered, as the real server also lists admin, local and the databases of other tests.
	dbs, err := db.Client().ListDatabaseNames(ctx, bson.D{{"name", db.Name()}})
	require.NoError(t, err)
	assert.Equal(t, []string{db.Name()}, dbs)

	_, err = db.Collection("users").Indexes().CreateOne(ctx, mongo.IndexModel{Keys: bson.D{{"name", 1}}})
	require.NoError(t, err)

	require.NoError(t, db.Collection("users").Drop(ctx))
	require.NoError(t, db.Collection("users").Drop(ctx))
	require.NoError(t, db.CreateCollection(ctx, "fresh"))
	colls, err = db.ListCollectionNames(ctx, bson.D{})
	require.NoError(t, err)
	assert.ElementsMatch(t, []string{"fresh", "keep", "settings"}, colls)

	// The real server supports collStats.
	if isFake(b) {
		var cmdErr mongo.CommandError
		require.ErrorAs(t, db.RunCommand(ctx, bson.D{{"collStats", "users"}}).Err(), &cmdErr)
		assert.Equal(t, int32(59), cmdErr.Code, "want CommandNotFound")
	}
}

func TestConcurrentUse(t *testing.T) { forEachBackend(t, testConcurrentUse) }

func testConcurrentUse(t *testing.T, b backend) {
	ctx := context.Background()
	coll := setup(t, b).Collection("counters")
	_, err := coll.InsertOne(ctx, bson.D{{"_id", "c"}, {"n", 0}})
	require.NoError(t, err)

	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 50; j++ {
				_, err := coll.UpdateByID(ctx, "c", bson.D{{"$inc", bson.D{{"n", 1}}}})
				assert.NoError(t, err)
				assert.NoError(t, coll.FindOne(ctx, bson.D{{"_id", "c"}}).Err())
			}
		}()
	}
	wg.Wait()

	var doc bson.M
	require.NoError(t, coll.FindOne(ctx, bson.D{{"_id", "c"}}).Decode(&doc))
	assert.Equal(t, int32(1000), doc["n"])
}

func TestArrayAndFieldOperators(t *testing.T) { forEachBackend(t, testArrayAndFieldOperators) }

func testArrayAndFieldOperators(t *testing.T, b backend) {
	ctx := context.Background()
	// Canonical Extended JSON, as written by mongoexport --jsonFormat=canonical.
	b.Insert(t, "orders", []byte(
		`{"_id": {"$numberInt": "1"}, "items": [{"sku": "a", "qty": {"$numberInt": "2"}}, {"sku": "b", "qty": {"$numberInt": "9"}}], "scores": [{"$numberInt": "3"}, {"$numberInt": "8"}], "total": {"$numberDouble": "10.5"}, "__v": {"$numberInt": "0"}}`))
	b.Insert(t, "orders", []byte(
		`[{"_id": {"$numberInt": "2"}, "items": [{"sku": "a", "qty": {"$numberInt": "7"}}], "scores": [{"$numberInt": "5"}], "total": {"$numberDouble": "4.0"}, "__v": {"$numberInt": "0"}}]`))
	if f, ok := b.(*fakeBackend); ok {
		assert.Error(t, f.dep.AddCollection("broken", []byte(`{"_id": `)), "invalid JSON must fail")
	}
	orders := connect(t, b).Collection("orders")

	ids := func(filter any, sort bson.D) []int32 {
		opts := options.Find().SetProjection(bson.D{{"_id", 1}})
		if sort != nil {
			opts.SetSort(sort)
		}
		cur, err := orders.Find(ctx, filter, opts)
		require.NoError(t, err)
		var docs []struct {
			ID int32 `bson:"_id"`
		}
		require.NoError(t, cur.All(ctx, &docs))
		out := []int32{}
		for _, d := range docs {
			out = append(out, d.ID)
		}
		return out
	}
	elem := bson.D{{"$elemMatch", bson.D{{"sku", "a"}, {"qty", bson.D{{"$gt", 5}}}}}}
	assert.Equal(t, []int32{2}, ids(bson.D{{"items", elem}}, nil))
	assert.Equal(t, []int32{1}, ids(bson.D{{"items.sku", "b"}}, nil))
	assert.Equal(t, []int32{2}, ids(bson.D{{"items.0.qty", 7}}, nil))
	assert.Equal(t, []int32{2}, ids(bson.D{{"scores", bson.D{{"$elemMatch", bson.D{{"$gt", 4}, {"$lt", 6}}}}}}, nil))
	assert.Equal(t, []int32{1}, ids(bson.D{{"$and", bson.A{bson.D{{"total", bson.D{{"$lte", 10.5}}}}, bson.D{{"scores", bson.D{{"$gte", 8}}}}}}}, nil))
	assert.Equal(t, []int32{1, 2}, ids(bson.D{}, bson.D{{"scores", 1}}))
	assert.Equal(t, []int32{1, 2}, ids(bson.D{}, bson.D{{"scores", -1}}))
	assert.Equal(t, []int32{2, 1}, ids(bson.D{}, bson.D{{"total", 1}}))

	_, err := orders.UpdateByID(ctx, 1, bson.D{
		{"$set", bson.D{{"items.1.qty", 1}, {"meta.tags.2", "z"}}},
		{"$mul", bson.D{{"total", 2}}},
		{"$min", bson.D{{"__v", -1}}},
		{"$pop", bson.D{{"scores", -1}}},
		{"$currentDate", bson.D{{"updatedAt", true}}},
	})
	require.NoError(t, err)
	// A separate update, as items.1.qty and items conflict.
	_, err = orders.UpdateByID(ctx, 1, bson.D{{"$pull", bson.D{{"items", bson.D{{"sku", "a"}}}}}})
	require.NoError(t, err)
	_, err = orders.UpdateByID(ctx, 2, bson.D{
		{"$pullAll", bson.D{{"scores", bson.A{5, 6}}}},
		{"$pull", bson.D{{"items", bson.D{{"qty", bson.D{{"$gte", 7}}}}}}},
		{"$push", bson.D{{"log", bson.D{{"$each", bson.A{"a", "b"}}}}}},
	})
	require.NoError(t, err)

	var one, two bson.M
	require.NoError(t, orders.FindOne(ctx, bson.D{{"_id", 1}}).Decode(&one))
	assert.IsType(t, bson.DateTime(0), one["updatedAt"])
	delete(one, "updatedAt")
	assert.Equal(t, bson.M{
		"_id": int32(1), "total": 21.0, "__v": int32(-1), "scores": bson.A{int32(8)},
		"items": bson.A{bson.D{{"sku", "b"}, {"qty", int32(1)}}},
		"meta":  bson.D{{"tags", bson.D{{"2", "z"}}}},
	}, one)
	require.NoError(t, orders.FindOne(ctx, bson.D{{"_id", 2}}).Decode(&two))
	assert.Equal(t, bson.M{"_id": int32(2), "total": 4.0, "__v": int32(0), "scores": bson.A{}, "items": bson.A{}, "log": bson.A{"a", "b"}}, two)

	// Closing a cursor early kills it on the server side.
	cur, err := orders.Find(ctx, bson.D{}, options.Find().SetBatchSize(1))
	require.NoError(t, err)
	require.NoError(t, cur.Close(ctx))

	// The real server supports update pipelines.
	if isFake(b) {
		_, err = orders.UpdateByID(ctx, 1, mongo.Pipeline{{{"$set", bson.D{{"x", 1}}}}})
		assert.Error(t, err, "update pipelines must fail")
	}
}
