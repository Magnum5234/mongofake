package mongotest

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"net/netip"
	"strconv"
	"testing"
	"time"

	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/network"
	"github.com/moby/moby/client"
)

// DefaultImage is the image Main starts.
const DefaultImage = "mongo:7"

const startupTimeout = 2 * time.Minute

var mongoPort = network.MustParsePort("27017/tcp")

// containerURI is set by Main once its container is healthy.
var containerURI string

// healthcheck initiates a single-node replica set (needed for transactions)
// and succeeds once the node is the writable primary.
const healthcheck = `try { rs.status() } catch (e) { rs.initiate({_id: 'rs0', members: [{_id: 0, host: 'localhost:27017'}]}) }
quit(db.hello().isWritablePrimary ? 0 : 1)`

// Main is meant for TestMain. Unless -short is set, it starts a container with
// DefaultImage, runs the tests and stops the container. It returns the exit code.
func Main(m *testing.M) int {
	flag.Parse() // testing.Short needs parsed flags
	if testing.Short() {
		return m.Run()
	}

	ctx := context.Background()
	c, err := StartContainer(ctx, DefaultImage)
	if err != nil {
		log.Printf("mongotest: %v", err)
		return 1
	}
	defer func() {
		if err := c.Stop(ctx); err != nil {
			log.Printf("mongotest: %v", err)
		}
	}()

	containerURI = c.URI
	return m.Run()
}

// Container is a MongoDB container: a single-node replica set with its data in memory.
// Docker removes it once it is stopped.
type Container struct {
	// URI is the connection string of the server.
	URI string

	docker *client.Client
	id     string
}

// StartContainer starts a container from image and waits until its healthcheck passes.
// The image is pulled only if it is missing.
func StartContainer(ctx context.Context, image string) (*Container, error) {
	docker, err := client.New(client.FromEnv)
	if err != nil {
		return nil, fmt.Errorf("create docker client: %w", err)
	}
	c := &Container{docker: docker}
	if err := c.start(ctx, image); err != nil {
		return nil, errors.Join(err, c.Stop(ctx))
	}
	return c, nil
}

// Stop kills the container and closes the Docker client.
func (c *Container) Stop(ctx context.Context) error {
	var err error
	if c.id != "" {
		timeout := 0 // no grace period, the data is thrown away anyway
		if _, stopErr := c.docker.ContainerStop(ctx, c.id, client.ContainerStopOptions{Timeout: &timeout}); stopErr != nil {
			err = fmt.Errorf("stop container: %w", stopErr)
		}
	}
	if closeErr := c.docker.Close(); closeErr != nil {
		err = errors.Join(err, fmt.Errorf("close docker client: %w", closeErr))
	}
	return err
}

// start creates and starts the container; c.id is set once it runs.
func (c *Container) start(ctx context.Context, image string) error {
	if err := c.ensureImage(ctx, image); err != nil {
		return err
	}

	hostPort, err := freePort()
	if err != nil {
		return err
	}

	resp, err := c.docker.ContainerCreate(ctx, client.ContainerCreateOptions{
		Config: &container.Config{
			Image:        image,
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
			AutoRemove: true,
			// Data in memory: faster than the default volumes and nothing to clean up.
			Tmpfs: map[string]string{"/data/db": "", "/data/configdb": ""},
			PortBindings: network.PortMap{mongoPort: {{
				HostIP:   netip.MustParseAddr("127.0.0.1"),
				HostPort: strconv.Itoa(hostPort),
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

	if err := c.waitHealthy(ctx); err != nil {
		return err
	}
	// directConnection: the replica set config names localhost:27017, not the mapped port.
	c.URI = fmt.Sprintf("mongodb://127.0.0.1:%d/?directConnection=true", hostPort)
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

// waitHealthy polls the container until Docker reports it healthy.
func (c *Container) waitHealthy(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, startupTimeout)
	defer cancel()

	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()

	for {
		res, err := c.docker.ContainerInspect(ctx, c.id, client.ContainerInspectOptions{})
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
