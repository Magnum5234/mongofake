package mongotest

import (
	"archive/tar"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/containerd/errdefs"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/jsonstream"
	"github.com/moby/moby/api/types/network"
	"github.com/moby/moby/client"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// Defaults for the zero values of Config.
const (
	DefaultImage          = "mongo:7"
	DefaultHost           = "127.0.0.1"
	DefaultStartupTimeout = 2 * time.Minute
)

// Config configures the MongoDB container. Zero values use the defaults.
type Config struct {
	// Image is the image to start, unless BuildDir is set. Default: DefaultImage.
	Image string
	// BuildDir, if set, is the build context of the image to start.
	BuildDir string
	// Dockerfile is relative to BuildDir. Default: "Dockerfile".
	Dockerfile string
	// StartupTimeout limits the time from starting the container until the server accepts
	// writes; pulling or building the image does not count. Default: DefaultStartupTimeout.
	StartupTimeout time.Duration
	// Host is the address the port is published on and the URI connects to. Default: DefaultHost.
	// A host name instead of an IP address publishes the port on all interfaces.
	Host string
	// Port is the published host port. Default: a free port.
	Port int
	// Name names the container. A container with this name, e.g. one kept by an earlier
	// run, is removed before the new one starts. Default: a name chosen by Docker.
	Name string
	// Keep leaves the container running after the tests, e.g. to inspect the data.
	// It is still removed if starting fails. Set Name too, so the next run replaces it.
	Keep bool
	// ClientOptions change the client options of the backends ForEach creates, after
	// each backend has set its own. They do not affect the container.
	ClientOptions []ClientOpts
}

// Option changes the Config of the container started by Main or StartContainer.
type Option func(*Config)

// WithConfig replaces the whole Config; options after it change single fields.
func WithConfig(cfg Config) Option {
	return func(c *Config) { *c = cfg }
}

// WithImage starts image, e.g. "mongo:8.0". Like the official images, it must accept
// mongod flags as arguments and, unless it defines a healthcheck, contain mongosh.
func WithImage(image string) Option {
	return func(c *Config) { c.Image = image }
}

// WithBuild builds the image from the build context in dir and starts it.
// dockerfile is relative to dir; empty means "Dockerfile". The image needs what WithImage describes.
func WithBuild(dir, dockerfile string) Option {
	return func(c *Config) { c.BuildDir, c.Dockerfile = dir, dockerfile }
}

// WithStartupTimeout limits the time from starting the container until the server accepts writes.
func WithStartupTimeout(timeout time.Duration) Option {
	return func(c *Config) { c.StartupTimeout = timeout }
}

// WithHost sets the address the port is published on and the URI connects to.
func WithHost(host string) Option {
	return func(c *Config) { c.Host = host }
}

// WithPort publishes the server on a fixed host port.
func WithPort(port int) Option {
	return func(c *Config) { c.Port = port }
}

// WithName names the container and removes an earlier container with that name first.
func WithName(name string) Option {
	return func(c *Config) { c.Name = name }
}

// WithKeep leaves the container running after the tests.
func WithKeep() Option {
	return func(c *Config) { c.Keep = true }
}

// WithClientOptions adds ClientOpts for the backends ForEach creates, e.g.
//
//	mongotest.WithClientOptions(func(o *options.ClientOptions) (*options.ClientOptions, error) {
//		return o.SetBSONOptions(&options.BSONOptions{UseJSONStructTags: true}), nil
//	})
//
// The functions may be of any type matching ClientOptsFunc, e.g. a ClientOpts type of your own.
func WithClientOptions[F ClientOptsFunc](clientOpts ...F) Option {
	converted := ToClientOpts(clientOpts)
	return func(c *Config) { c.ClientOptions = append(c.ClientOptions, converted...) }
}

// newConfig applies opts to an empty Config and fills in the defaults.
func newConfig(opts []Option) Config {
	var cfg Config
	for _, opt := range opts {
		opt(&cfg)
	}
	return cfg.withDefaults()
}

// withDefaults returns c with the defaults filled in.
func (c Config) withDefaults() Config {
	if c.Image == "" {
		c.Image = DefaultImage
	}
	if c.StartupTimeout == 0 {
		c.StartupTimeout = DefaultStartupTimeout
	}
	if c.Host == "" {
		c.Host = DefaultHost
	}
	return c
}

var mongoPort = network.MustParsePort("27017/tcp")

const replicaSet = "rs0"

// healthcheck is used if the image defines none; it succeeds once the server answers.
const healthcheck = `quit(db.adminCommand('ping').ok ? 0 : 1)`

// mainState is set by Main and read by ForEach.
var mainState struct {
	uri        string // empty unless Main started a container
	clientOpts []ClientOpts
}

// Main is meant for TestMain. Unless -short is set, it starts a container, runs the
// tests and stops the container. It returns the exit code.
func Main(m *testing.M, opts ...Option) int {
	flag.Parse() // testing.Short needs parsed flags
	cfg := newConfig(opts)
	mainState.clientOpts = cfg.ClientOptions
	if testing.Short() {
		return m.Run()
	}

	ctx := context.Background()
	c, err := StartContainer(ctx, WithConfig(cfg))
	if err != nil {
		log.Printf("mongotest: %v", err)
		return 1
	}
	defer func() {
		if err := c.Close(ctx); err != nil {
			log.Printf("mongotest: %v", err)
		}
	}()

	mainState.uri = c.URI
	return m.Run()
}

// Container is a MongoDB container: a single-node replica set with its data in memory.
// Docker removes it once it is stopped.
type Container struct {
	// URI is the connection string of the server.
	URI string

	docker *client.Client
	id     string
	keep   bool
}

// StartContainer starts a container and waits until its healthcheck passes and the
// server accepts writes. An image is pulled only if it is missing locally.
func StartContainer(ctx context.Context, opts ...Option) (*Container, error) {
	cfg := newConfig(opts)

	docker, err := client.New(client.FromEnv)
	if err != nil {
		return nil, fmt.Errorf("create docker client: %w", err)
	}
	c := &Container{docker: docker, keep: cfg.Keep}
	if err := c.start(ctx, cfg); err != nil {
		// A container that failed to start is removed even with Keep.
		return nil, errors.Join(err, c.Stop(ctx))
	}
	return c, nil
}

// Close ends the use of the container: it stops it unless Config.Keep is set,
// and closes the Docker client.
func (c *Container) Close(ctx context.Context) error {
	if c.keep {
		return c.closeClient()
	}
	return c.Stop(ctx)
}

// Stop kills the container, whatever Config.Keep says, and closes the Docker client.
func (c *Container) Stop(ctx context.Context) error {
	var err error
	if c.id != "" {
		timeout := 0 // no grace period, the data is thrown away anyway
		if _, stopErr := c.docker.ContainerStop(ctx, c.id, client.ContainerStopOptions{Timeout: &timeout}); stopErr != nil {
			err = fmt.Errorf("stop container: %w", stopErr)
		}
	}
	return errors.Join(err, c.closeClient())
}

func (c *Container) closeClient() error {
	if err := c.docker.Close(); err != nil {
		return fmt.Errorf("close docker client: %w", err)
	}
	return nil
}

// start creates and starts the container and initiates the replica set; c.id is set once it runs.
func (c *Container) start(ctx context.Context, cfg Config) error {
	image := cfg.Image
	if cfg.BuildDir != "" {
		var err error
		if image, err = c.buildImage(ctx, cfg.BuildDir, cfg.Dockerfile); err != nil {
			return err
		}
	} else if err := c.ensureImage(ctx, image); err != nil {
		return err
	}

	ownHealthcheck, err := c.hasHealthcheck(ctx, image)
	if err != nil {
		return err
	}
	var health *container.HealthConfig // nil keeps the image's healthcheck
	if !ownHealthcheck {
		health = &container.HealthConfig{
			Test:          []string{"CMD", "mongosh", "--quiet", "--eval", healthcheck},
			StartPeriod:   cfg.StartupTimeout,
			StartInterval: 250 * time.Millisecond, // probe often while starting
			Interval:      time.Second,
			Timeout:       10 * time.Second,
			Retries:       3,
		}
	}

	port := cfg.Port
	if port == 0 {
		if port, err = freePort(); err != nil {
			return err
		}
	}
	bindIP, err := netip.ParseAddr(cfg.Host)
	if err != nil {
		bindIP = netip.IPv4Unspecified() // a host name: publish on all interfaces
	}

	if cfg.Name != "" {
		if err := c.removeExisting(ctx, cfg.Name, cfg.StartupTimeout); err != nil {
			return err
		}
	}

	resp, err := c.docker.ContainerCreate(ctx, client.ContainerCreateOptions{
		Name: cfg.Name,
		Config: &container.Config{
			Image:        image,
			Cmd:          []string{"--replSet", replicaSet},
			ExposedPorts: network.PortSet{mongoPort: {}},
			Healthcheck:  health,
		},
		HostConfig: &container.HostConfig{
			AutoRemove: true,
			// Data in memory: faster than the default volumes and nothing to clean up.
			Tmpfs: map[string]string{"/data/db": "", "/data/configdb": ""},
			PortBindings: network.PortMap{mongoPort: {{
				HostIP:   bindIP,
				HostPort: strconv.Itoa(port),
			}}},
		},
	})
	if err != nil {
		return fmt.Errorf("create container: %w", err)
	}

	if _, err := c.docker.ContainerStart(ctx, resp.ID, client.ContainerStartOptions{}); err != nil {
		// AutoRemove only applies to containers that ran, so remove this one explicitly.
		if _, rmErr := c.docker.ContainerRemove(ctx, resp.ID, client.ContainerRemoveOptions{Force: true}); rmErr != nil {
			err = errors.Join(err, rmErr)
		}
		return fmt.Errorf("start container: %w", err)
	}
	c.id = resp.ID

	// The timeout starts here, so that pulling or building the image does not count.
	readyCtx, cancel := context.WithTimeout(ctx, cfg.StartupTimeout)
	defer cancel()
	if err := c.waitHealthy(readyCtx); err != nil {
		return err
	}
	// directConnection: the replica set config names localhost:27017, not the published port.
	uri := fmt.Sprintf("mongodb://%s/?directConnection=true", net.JoinHostPort(cfg.Host, strconv.Itoa(port)))
	if err := initReplicaSet(readyCtx, uri); err != nil {
		return err
	}
	c.URI = uri
	return nil
}

// ensureImage pulls the image only if it is not available locally.
func (c *Container) ensureImage(ctx context.Context, image string) error {
	if _, err := c.docker.ImageInspect(ctx, image); err == nil {
		return nil
	}
	pull, err := c.docker.ImagePull(ctx, image, client.ImagePullOptions{})
	if err != nil {
		return fmt.Errorf("pull image: %w", err)
	}
	if err := pull.Wait(ctx); err != nil {
		return fmt.Errorf("pull image: %w", err)
	}
	return nil
}

// removeExisting removes the container with the given name, if there is one,
// and waits until the name is free.
func (c *Container) removeExisting(ctx context.Context, name string, timeout time.Duration) error {
	_, err := c.docker.ContainerRemove(ctx, name, client.ContainerRemoveOptions{Force: true})
	// A conflict means Docker is already removing it, e.g. after a stop with AutoRemove.
	if err != nil && !errdefs.IsNotFound(err) && !errdefs.IsConflict(err) {
		return fmt.Errorf("remove container %s: %w", name, err)
	}

	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	err = poll(ctx, func() (bool, error) {
		_, err := c.docker.ContainerInspect(ctx, name, client.ContainerInspectOptions{})
		switch {
		case err == nil:
			return false, nil
		case errdefs.IsNotFound(err):
			return true, nil
		}
		return false, err
	})
	if err != nil {
		return fmt.Errorf("remove container %s: %w", name, err)
	}
	return nil
}

// hasHealthcheck reports whether the image defines a healthcheck of its own.
func (c *Container) hasHealthcheck(ctx context.Context, image string) (bool, error) {
	res, err := c.docker.ImageInspect(ctx, image)
	if err != nil {
		return false, fmt.Errorf("inspect image: %w", err)
	}
	if res.Config == nil || res.Config.Healthcheck == nil {
		return false, nil
	}
	test := res.Config.Healthcheck.Test
	return len(test) > 0 && test[0] != "NONE", nil
}

// buildImage builds the context in dir and returns the image tag, which is derived from
// dir and dockerfile so that rebuilds replace the previous image.
func (c *Container) buildImage(ctx context.Context, dir, dockerfile string) (tag string, err error) {
	abs, err := filepath.Abs(dir)
	if err != nil {
		return "", fmt.Errorf("build image: %w", err)
	}
	sum := sha256.Sum256([]byte(abs + "\x00" + dockerfile))
	tag = fmt.Sprintf("mongotest-build:%x", sum[:6])

	var buildContext bytes.Buffer
	tw := tar.NewWriter(&buildContext)
	if err := tw.AddFS(os.DirFS(abs)); err != nil {
		return "", fmt.Errorf("build image: pack %s: %w", dir, err)
	}
	if err := tw.Close(); err != nil {
		return "", fmt.Errorf("build image: pack %s: %w", dir, err)
	}

	res, err := c.docker.ImageBuild(ctx, &buildContext, client.ImageBuildOptions{
		Tags:       []string{tag},
		Dockerfile: dockerfile,
		Remove:     true,
	})
	if err != nil {
		return "", fmt.Errorf("build image: %w", err)
	}
	defer func() {
		if closeErr := res.Body.Close(); closeErr != nil && err == nil {
			err = fmt.Errorf("build image: %w", closeErr)
		}
	}()

	// The build reports failures in its output stream, not as an HTTP error.
	dec := json.NewDecoder(res.Body)
	for {
		var msg jsonstream.Message
		if err := dec.Decode(&msg); errors.Is(err, io.EOF) {
			return tag, nil
		} else if err != nil {
			return "", fmt.Errorf("build image: read output: %w", err)
		}
		if msg.Error != nil {
			return "", fmt.Errorf("build image: %s", msg.Error.Message)
		}
	}
}

// waitHealthy polls the container until Docker reports it healthy.
func (c *Container) waitHealthy(ctx context.Context) error {
	err := poll(ctx, func() (bool, error) {
		res, err := c.docker.ContainerInspect(ctx, c.id, client.ContainerInspectOptions{})
		if err != nil {
			return false, fmt.Errorf("inspect container: %w", err)
		}
		state := res.Container.State
		if !state.Running {
			return false, fmt.Errorf("container exited (status %s)", state.Status)
		}
		if state.Health == nil {
			return false, nil
		}
		switch state.Health.Status {
		case container.Healthy:
			return true, nil
		case container.Unhealthy:
			return false, errors.New("container is unhealthy")
		}
		return false, nil
	})
	if err != nil {
		return fmt.Errorf("wait for healthy container: %w", err)
	}
	return nil
}

// codeAlreadyInitialized is returned by replSetInitiate if the replica set exists.
const codeAlreadyInitialized = 23

// initReplicaSet initiates the single-node replica set (needed for transactions)
// and waits until the node is the writable primary.
func initReplicaSet(ctx context.Context, uri string) (err error) {
	mc, err := mongo.Connect(options.Client().ApplyURI(uri))
	if err != nil {
		return fmt.Errorf("connect: %w", err)
	}
	defer func() {
		// The startup context may have expired; disconnecting must still work.
		if closeErr := mc.Disconnect(context.WithoutCancel(ctx)); closeErr != nil {
			err = errors.Join(err, fmt.Errorf("disconnect: %w", closeErr))
		}
	}()

	admin := mc.Database("admin")
	initiate := bson.D{{Key: "replSetInitiate", Value: bson.D{
		{Key: "_id", Value: replicaSet},
		{Key: "members", Value: bson.A{bson.D{{Key: "_id", Value: 0}, {Key: "host", Value: "localhost:27017"}}}},
	}}}
	var cmdErr mongo.CommandError
	if err := admin.RunCommand(ctx, initiate).Err(); err != nil &&
		!(errors.As(err, &cmdErr) && cmdErr.Code == codeAlreadyInitialized) {
		return fmt.Errorf("initiate replica set: %w", err)
	}

	var helloErr error
	err = poll(ctx, func() (bool, error) {
		var hello struct {
			IsWritablePrimary bool `bson:"isWritablePrimary"`
		}
		// Errors are expected while the node elects itself, so they only end the wait at the timeout.
		helloErr = admin.RunCommand(ctx, bson.D{{Key: "hello", Value: 1}}).Decode(&hello)
		return helloErr == nil && hello.IsWritablePrimary, nil
	})
	if err != nil {
		return fmt.Errorf("wait for primary: %w", errors.Join(err, helloErr))
	}
	return nil
}

// poll calls check every 100 ms until it reports done, fails or ctx ends.
func poll(ctx context.Context, check func() (bool, error)) error {
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		done, err := check()
		if done || err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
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
