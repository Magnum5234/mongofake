package mongofake_test

import (
	"context"
	"errors"
	"os"
	"sync"
	"testing"
	"testing/fstest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/Magnum5234/mongofake"
	"github.com/Magnum5234/mongofake/mongotest"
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

func TestMain(m *testing.M) { os.Exit(mongotest.Main(m)) }

func isFake(b mongotest.Backend) bool {
	_, ok := b.(*mongotest.Fake)
	return ok
}

// setup inserts the shared test data and connects to the backend.
func setup(t *testing.T, b mongotest.Backend) *mongo.Database {
	t.Helper()
	mongotest.InsertExtJSON(t, b, "users", []byte(usersJSON))
	mongotest.InsertExtJSON(t, b, "settings", []byte(settingsJSON))
	b.Insert(t, "keep", []bson.D{})
	return mongotest.Connect(t, b)
}

// TestAddFS loads collections from a file system, which only the fake supports.
func TestAddFS(t *testing.T) {
	ctx := context.Background()
	dep := mongofake.New("mydb")
	require.NoError(t, dep.AddFS(fstest.MapFS{
		"users.json":           {Data: []byte(usersJSON)},
		"data/settings.json":   {Data: []byte(settingsJSON)},
		"data/ignored.txt":     {Data: []byte("not json")},
		"data/empty/keep.json": {Data: []byte("[]")},
	}))
	mc, err := dep.Client()
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, mc.Disconnect(ctx)) })

	db := mc.Database("mydb")
	colls, err := db.ListCollectionNames(ctx, bson.D{})
	require.NoError(t, err)
	assert.ElementsMatch(t, []string{"keep", "settings", "users"}, colls)
	n, err := db.Collection("users").CountDocuments(ctx, bson.D{})
	require.NoError(t, err)
	assert.Equal(t, int64(5), n)
}

func TestAddDocuments(t *testing.T) { mongotest.ForEach(t, testAddDocuments) }

func testAddDocuments(t *testing.T, b mongotest.Backend) {
	type item struct {
		Name string `bson:"name"`
		Qty  int    `bson:"qty"`
	}
	ctx := context.Background()
	b.Insert(t, "items", []item{{"a", 1}, {"b", 2}})
	b.Insert(t, "items", []bson.M{{"name": "c", "qty": 3}})
	items := mongotest.Connect(t, b).Collection("items")

	cur, err := items.Find(ctx, bson.D{{"qty", bson.D{{"$gte", 2}}}}, options.Find().SetSort(bson.D{{"qty", 1}}))
	require.NoError(t, err)
	var got []item
	require.NoError(t, cur.All(ctx, &got))
	assert.Equal(t, []item{{"b", 2}, {"c", 3}}, got)

	if f, ok := b.(*mongotest.Fake); ok {
		assert.Error(t, f.Deployment().AddDocuments("items", item{"d", 4}), "documents must be a slice")
	}
}

// TestClientOptions checks that client options apply to inserted data and to Connect.
func TestClientOptions(t *testing.T) {
	type item struct {
		Name string `json:"n"`
	}
	// A function type of the caller's own, as an application package would declare it.
	type ownClientOpts func(*options.ClientOptions) (*options.ClientOptions, error)
	own := []ownClientOpts{func(o *options.ClientOptions) (*options.ClientOptions, error) {
		return o.SetBSONOptions(&options.BSONOptions{UseJSONStructTags: true}), nil
	}}
	_ = mongotest.WithClientOptions(own...) // accepts the own type, too

	b := mongotest.NewFake(t, mongotest.ToClientOpts(own)...)
	b.Insert(t, "items", []item{{"a"}})

	var got item
	err := mongotest.Connect(t, b).Collection("items").FindOne(context.Background(), bson.D{{"n", "a"}}).Decode(&got)
	require.NoError(t, err)
	assert.Equal(t, item{"a"}, got)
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

func TestFind(t *testing.T) { mongotest.ForEach(t, testFind) }

func testFind(t *testing.T, b mongotest.Backend) {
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

func TestProjection(t *testing.T) { mongotest.ForEach(t, testProjection) }

func testProjection(t *testing.T, b mongotest.Backend) {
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

func TestFindOneAndUpdate(t *testing.T) { mongotest.ForEach(t, testFindOneAndUpdate) }

func testFindOneAndUpdate(t *testing.T, b mongotest.Backend) {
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

func TestCountAndDistinct(t *testing.T) { mongotest.ForEach(t, testCountAndDistinct) }

func testCountAndDistinct(t *testing.T, b mongotest.Backend) {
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

func TestInsert(t *testing.T) { mongotest.ForEach(t, testInsert) }

func testInsert(t *testing.T, b mongotest.Backend) {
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

func TestUpdate(t *testing.T) { mongotest.ForEach(t, testUpdate) }

func testUpdate(t *testing.T, b mongotest.Backend) {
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

func TestDeleteAndBulkWrite(t *testing.T) { mongotest.ForEach(t, testDeleteAndBulkWrite) }

func testDeleteAndBulkWrite(t *testing.T, b mongotest.Backend) {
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

func TestAggregate(t *testing.T) { mongotest.ForEach(t, testAggregate) }

func testAggregate(t *testing.T, b mongotest.Backend) {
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

func TestTransaction(t *testing.T) { mongotest.ForEach(t, testTransaction) }

func testTransaction(t *testing.T, b mongotest.Backend) {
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

func TestAdmin(t *testing.T) { mongotest.ForEach(t, testAdmin) }

func testAdmin(t *testing.T, b mongotest.Backend) {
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

func TestConcurrentUse(t *testing.T) { mongotest.ForEach(t, testConcurrentUse) }

func testConcurrentUse(t *testing.T, b mongotest.Backend) {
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

func TestArrayAndFieldOperators(t *testing.T) { mongotest.ForEach(t, testArrayAndFieldOperators) }

func testArrayAndFieldOperators(t *testing.T, b mongotest.Backend) {
	ctx := context.Background()
	// Canonical Extended JSON, as written by mongoexport --jsonFormat=canonical.
	mongotest.InsertExtJSON(t, b, "orders", []byte(
		`{"_id": {"$numberInt": "1"}, "items": [{"sku": "a", "qty": {"$numberInt": "2"}}, {"sku": "b", "qty": {"$numberInt": "9"}}], "scores": [{"$numberInt": "3"}, {"$numberInt": "8"}], "total": {"$numberDouble": "10.5"}, "__v": {"$numberInt": "0"}}`))
	mongotest.InsertExtJSON(t, b, "orders", []byte(
		`[{"_id": {"$numberInt": "2"}, "items": [{"sku": "a", "qty": {"$numberInt": "7"}}], "scores": [{"$numberInt": "5"}], "total": {"$numberDouble": "4.0"}, "__v": {"$numberInt": "0"}}]`))
	if f, ok := b.(*mongotest.Fake); ok {
		assert.Error(t, f.Deployment().AddExtJSON("broken", []byte(`{"_id": `)), "invalid JSON must fail")
	}
	orders := mongotest.Connect(t, b).Collection("orders")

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
