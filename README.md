# mongofake

> [!WARNING]
> **AI-generated code.** The code, tests and documentation in this repository
> were written by an AI model under the direction of the best and greatest
> human maintainer.
>
> - It is checked only by its own test suite, which is AI-written as well.
> - MongoDB behaviour is re-implemented, not verified against a real server,
    >   so results can differ from MongoDB in ways the tests do not cover.
> - Use it for tests only, review the code before you depend on it, and confirm
    >   behaviour that matters to you against a real MongoDB instance.
>
> It is provided "as is", without warranty of any kind (see [LICENSE](LICENSE)).

An in-memory deployment for the [MongoDB Go driver v2](https://github.com/mongodb/mongo-go-driver).
It gives you a real `*mongo.Client` whose commands run against documents held in
memory. No server, no container and no socket are involved.

It is meant for unit tests. It is not a database and does not aim for full
MongoDB compatibility.

## Install

```sh
go get github.com/Magnum5234/mongofake
```

## Usage

```go
func TestRepository(t *testing.T) {
	dep := mongofake.New("mydb")
	if err := dep.AddDocuments("users", []User{{Name: "Ada"}}); err != nil {
		t.Fatal(err)
	}
	client, err := dep.Client()
	if err != nil {
		t.Fatal(err)
	}
	defer client.Disconnect(context.Background())

	users := client.Database("mydb").Collection("users")
	// use the collection as usual
}
```

Documents can be added in three ways; each call appends to the collection:

- `AddDocuments(collection, docs)` takes a slice of Go values: structs with
  `bson` tags, maps or `bson.D`.
- `AddExtJSON(collection, data)` takes Extended JSON (see below). Plain JSON, as
  written by `encoding/json`, works too.
- `AddFS(files)` loads every `.json` file of a file system (subdirectories
  included) into a collection named after the file, so `testdata/users.json`
  becomes `users`. Any `fs.FS` works: `embed.FS`, `os.DirFS`, `fstest.MapFS`.

```go
//go:embed testdata/*.json
var testdata embed.FS

dep := mongofake.New("mydb")
err := dep.AddFS(testdata)
```

`ClientOptions` returns the options to connect a client yourself.

### Testing against a real server

The `mongotest` package runs the same test against the fake and against MongoDB
in a Docker container, so you can check that the fake behaves like the server.

```go
func TestMain(m *testing.M) { os.Exit(mongotest.Main(m)) }

func TestRepository(t *testing.T) {
	mongotest.ForEach(t, func(t *testing.T, b mongotest.Backend) {
		b.Insert(t, "users", []User{{Name: "Ada"}})
		db := mongotest.Connect(t, b)
		// use db as usual
	})
}
```

`go test -short` runs only the fake. Without `-short`, `Main` starts a MongoDB
container before the tests and stops it afterwards; `ForEach` then runs each
test twice, as the subtests `fake` and `mongodb`. Docker is reached through the
usual environment (`DOCKER_HOST`, ...) or the default socket.

| Function | Description |
| --- | --- |
| `Main(m, opts...)` | For `TestMain`: starts the container unless `-short` is set, runs the tests, returns the exit code. |
| `ForEach(t, test)` | Runs `test` against a new fake backend and, if `Main` started a container, a new MongoDB backend. |
| `Backend.Insert(t, coll, docs)` | Adds a slice of structs, maps or `bson.D` to a collection; an empty slice creates it. |
| `InsertExtJSON(t, b, coll, data)` | Adds Extended JSON documents, e.g. a fixture file. |
| `Connect(t, b)` | Connects a client and returns the backend's database; disconnects when the test ends. |
| `StartContainer(ctx, opts...)` | Starts a container without `Main`; stop it with `Close` or `Stop`. |
| `NewFake(t, clientOpts...)`, `NewMongo(t, uri, clientOpts...)` | Create a single backend without `ForEach`. `ToClientOpts` converts a slice of your own option type for them. |

Each backend has a database of its own, so tests do not share data. For checks
that only apply to the fake, use a type assertion to `*mongotest.Fake`.

#### Container options

`Main` and `StartContainer` take options. Each one sets a field of
`mongotest.Config`; unset fields keep their defaults.

| Option | `Config` field | Default | Description |
| --- | --- | --- | --- |
| `WithImage(image)` | `Image` | `mongo:7` | Image to start, e.g. `mongo:8.0`. Pulled only if missing. |
| `WithBuild(dir, dockerfile)` | `BuildDir`, `Dockerfile` | `Dockerfile` | Builds the image from the build context `dir` instead; `dockerfile` is relative to it. |
| `WithStartupTimeout(d)` | `StartupTimeout` | 2 minutes | Time from starting the container until it accepts writes. Pulling or building the image does not count. |
| `WithHost(host)` | `Host` | `127.0.0.1` | Address the port is published on and the URI connects to. A host name, e.g. of a remote Docker host, publishes on all interfaces. |
| `WithPort(port)` | `Port` | a free port | Fixed host port. |
| `WithName(name)` | `Name` | chosen by Docker | Container name. A container with this name from an earlier run is removed first. |
| `WithKeep()` | `Keep` | off | Leaves the container running after the tests, e.g. to inspect the data. It is still removed if starting fails. |
| `WithClientOptions(fns...)` | `ClientOptions` | none | Changes the client options of both backends after their own, e.g. a registry or BSON options. They apply to `Insert` too. Accepts any function type with the signature of `ClientOpts`. |
| `WithConfig(cfg)` | all | | Replaces the whole `Config`; options after it change single fields. |

```go
// A newer server version on a fixed port.
mongotest.Main(m, mongotest.WithImage("mongo:8.0"), mongotest.WithPort(27017))

// An own image, built from testdata/mongo/Dockerfile.
mongotest.Main(m, mongotest.WithBuild("testdata/mongo", ""))

// Keep the container for debugging; the next run replaces it.
mongotest.Main(m, mongotest.WithName("myapp-mongo"), mongotest.WithKeep())

// Encode test data and decode results with the json struct tags.
mongotest.Main(m, mongotest.WithClientOptions(func(o *options.ClientOptions) (*options.ClientOptions, error) {
	return o.SetBSONOptions(&options.BSONOptions{UseJSONStructTags: true}), nil
}))

// All settings at once.
mongotest.Main(m, mongotest.WithConfig(mongotest.Config{Image: "mongo:8.0", Host: "docker"}))
```

The container is a single-node replica set, so transactions work, and keeps its
data in memory. Docker removes it once it stops.

A custom image must, like the official ones, accept `mongod` flags as arguments.
If it defines a healthcheck, `Main` waits for that one; otherwise the image
needs `mongosh`, which the default healthcheck uses. The replica set is
initiated after the healthcheck passes, so a healthcheck of your own must not
wait for it.

### Data format

Files contain [Extended JSON](https://www.mongodb.com/docs/manual/reference/mongodb-extended-json/)
(canonical or relaxed), either as one JSON array or as one object per line.
This matches the output of `mongoexport` and of the Compass export.

## Supported features

| Area | Supported |
|---|---|
| Commands | `find`, `getMore`, `killCursors`, `count`, `distinct`, `insert`, `update`, `delete`, `findAndModify`, `aggregate`, `create`, `drop`, `dropDatabase`, `listCollections`, `listDatabases`, `createIndexes`, `ping` |
| Query | equality, dotted paths, array traversal, `$eq $ne $gt $gte $lt $lte $in $nin $exists $regex $not $size $all $elemMatch $and $or $nor` |
| Update | `$set $unset $inc $mul $min $max $rename $push $addToSet $pull $pullAll $pop $currentDate $setOnInsert`, replacement documents, upserts |
| Aggregation | `$match $sort $skip $limit $count $project $unwind $group` |
| Other | sort, skip, limit, inclusion and exclusion projections, cursor batching, sessions, transactions |

`$group` accepts field references and the accumulators
`$sum $avg $min $max $first $last $push $addToSet $count`.

Anything else returns a command error with code 115 (`CommandNotSupported`), so
a test fails instead of passing on a wrong result. This includes `$lookup`,
expression operators, the positional operators (`$`, `$[]`), `arrayFilters`,
update pipelines and `Client.BulkWrite`.

## Differences from a real server

- **Indexes** are accepted but neither stored nor enforced. Only `_id` is unique.
- **Transactions** restore the state from their start when aborted, but there is
  no isolation between sessions.
- **Regular expressions** use Go's `regexp` package, so PCRE-only syntax fails.
- **Decimal128** values are compared and added as `float64`.
- **Collation** and read or write concerns are ignored.

## Compatibility

mongofake implements `driver.Deployment` from the driver's `x/mongo/driver`
packages. The driver does not guarantee stability for these packages, so a
driver upgrade can break this module. It was developed against driver v2.8.2,
and CI also runs the tests against the latest driver release.

## License

Apache License 2.0, see [LICENSE](LICENSE).
