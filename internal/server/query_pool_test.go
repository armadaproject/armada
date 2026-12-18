package server

import (
	"context"
	"errors"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/armadaproject/armada/internal/common/database"
	"github.com/armadaproject/armada/internal/server/configuration"

	"github.com/armadaproject/armada/internal/common/armadacontext"
	"github.com/armadaproject/armada/internal/common/database/lookout"
	"github.com/armadaproject/armada/internal/server/queue"
)

// lazyPool makes a pool the way database.OpenPgxPool does, without the ping, so that no database is needed: a pool
// does not connect until it is used.
func lazyPool(t *testing.T, config configuration.PostgresConfig) *pgxpool.Pool {
	t.Helper()
	pool, err := pgxpool.New(context.Background(), database.CreateConnectionString(config.Connection))
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	return pool
}

func connection(extra map[string]string) configuration.PostgresConfig {
	c := map[string]string{"host": "localhost", "port": "5432", "dbname": "lookout"}
	for k, v := range extra {
		c[k] = v
	}
	return configuration.PostgresConfig{Connection: c}
}

// isClosed reports whether a pool has been closed. A pool that is open and has no database to reach fails with a
// connection error instead, and one that does reach a database hands out a connection, which is given back at once:
// a connection that stays checked out would make the Close of the pool wait for it for ever. The check has a time of its
// own, so that it cannot wait for a database that does not answer.
func isClosed(pool *pgxpool.Pool) bool {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, err := pool.Acquire(ctx)
	if err == nil {
		conn.Release()
		return false
	}
	return err.Error() == "closed pool"
}

func neverOpen(t *testing.T) func(configuration.PostgresConfig) (*pgxpool.Pool, error) {
	return func(configuration.PostgresConfig) (*pgxpool.Pool, error) {
		t.Fatal("a pool was opened that was not asked for")
		return nil, nil
	}
}

func TestOpenQueryApiPool_SharesThePoolWhenThereAreNoSettingsForOne(t *testing.T) {
	shared := lazyPool(t, connection(nil))

	pool, closePool, err := openQueryApiPool(configuration.QueryApiConfig{}, shared, neverOpen(t))

	require.NoError(t, err)
	assert.Same(t, shared, pool)
	closePool()
	assert.False(t, isClosed(shared), "the shared pool belongs to the caller, which has not finished with it")
}

func TestOpenQueryApiPool_OpensAPoolOfItsOwnFromItsSettings(t *testing.T) {
	shared := lazyPool(t, connection(nil))
	settings := connection(map[string]string{"host": "postgres-replica"})
	var opened []configuration.PostgresConfig

	pool, closePool, err := openQueryApiPool(
		configuration.QueryApiConfig{Postgres: settings},
		shared,
		func(c configuration.PostgresConfig) (*pgxpool.Pool, error) {
			opened = append(opened, c)
			return lazyPool(t, c), nil
		},
	)

	require.NoError(t, err)
	assert.Equal(t, []configuration.PostgresConfig{settings}, opened)
	assert.NotSame(t, shared, pool)
	assert.Equal(t, "postgres-replica", pool.Config().ConnConfig.Host)

	closePool()
	assert.True(t, isClosed(pool), "the pool it opened is closed with it")
	assert.False(t, isClosed(shared))
}

// An operator who asks for a pool of its own has said that the Query API must not take the connections of the others.
func TestOpenQueryApiPool_FailsRatherThanFallBackToTheSharedPool(t *testing.T) {
	shared := lazyPool(t, connection(nil))
	failure := errors.New("no route to host")

	pool, closePool, err := openQueryApiPool(
		configuration.QueryApiConfig{Postgres: connection(nil)},
		shared,
		func(configuration.PostgresConfig) (*pgxpool.Pool, error) { return nil, failure },
	)

	require.ErrorIs(t, err, failure)
	assert.Contains(t, err.Error(), "postgres pool of the query api")
	assert.Nil(t, pool)
	assert.Nil(t, closePool)
}

// The size of each pool is set with pool_max_conns in its connection settings, which are passed on to pgx as they are.
func TestQueryApiPool_ItsSizeIsSetWithPoolMaxConns(t *testing.T) {
	shared := lazyPool(t, connection(map[string]string{"pool_max_conns": "12"}))
	own := connection(map[string]string{"pool_max_conns": "5"})

	pool, closePool, err := openQueryApiPool(
		configuration.QueryApiConfig{Postgres: own},
		shared,
		func(c configuration.PostgresConfig) (*pgxpool.Pool, error) { return lazyPool(t, c), nil },
	)

	require.NoError(t, err)
	defer closePool()
	assert.EqualValues(t, 12, shared.Config().MaxConns)
	assert.EqualValues(t, 5, pool.Config().MaxConns)
}

// poolSettings are the connection settings of a pool of the given size for the database a test pool is connected to.
func poolSettings(db *pgxpool.Pool, maxConns int) configuration.PostgresConfig {
	c := db.Config().ConnConfig
	return configuration.PostgresConfig{Connection: map[string]string{
		"host":           c.Host,
		"port":           strconv.Itoa(int(c.Port)),
		"user":           c.User,
		"password":       c.Password,
		"dbname":         c.Database,
		"sslmode":        "disable",
		"pool_max_conns": strconv.Itoa(maxConns),
	}}
}

// saturate runs slow queries on the pool until every one of its connections is busy with one, as slow Query API
// queries would, and returns a function that stops them.
func saturate(t *testing.T, pool *pgxpool.Pool) (stop func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	conns := pool.Config().MaxConns
	for i := int32(0); i < conns; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _ = pool.Exec(ctx, "SELECT pg_sleep(60)")
		}()
	}
	stop = func() {
		cancel()
		wg.Wait()
	}
	// When the queries do not get every connection in time, they are stopped before the test fails: the pool cannot be
	// closed while they hold connections, and the test would not be done until the 60 seconds of the queries were.
	if !assert.Eventually(t, func() bool { return pool.Stat().AcquiredConns() == conns },
		10*time.Second, 5*time.Millisecond, "the slow queries did not take every connection of the pool") {
		stop()
		t.FailNow()
	}
	return stop
}

// readQueues is what the server does with its own pool all the time, and what would wait for a connection if the Query
// API used them all: it reads the queues, with the time given to get an answer.
func readQueues(db *pgxpool.Pool, within time.Duration) error {
	ctx, cancel := armadacontext.WithTimeout(armadacontext.Background(), within)
	defer cancel()
	_, err := queue.NewPostgresQueueRepository(db).GetAllQueues(ctx)
	return err
}

// The reason for the setting: with one pool, queries of the Query API that are slow leave the queues without a
// connection. The first case shows that this happens, so that the second means something.
func TestQueryApiPool_SlowQueriesStarveTheQueuesOnlyWhenThePoolIsShared(t *testing.T) {
	require.NoError(t, lookout.WithLookoutDb(func(db *pgxpool.Pool) error {
		open := func(c configuration.PostgresConfig) (*pgxpool.Pool, error) { return database.OpenPgxPool(c) }

		t.Run("shared pool", func(t *testing.T) {
			shared, err := open(poolSettings(db, 2))
			require.NoError(t, err)
			defer shared.Close()
			queryPool, closeQueryPool, err := openQueryApiPool(configuration.QueryApiConfig{}, shared, open)
			require.NoError(t, err)
			defer closeQueryPool()
			defer saturate(t, queryPool)()

			assert.ErrorIs(t, readQueues(shared, 500*time.Millisecond), context.DeadlineExceeded,
				"the queues should have had to wait for a connection that the Query API was holding")
		})

		t.Run("pool of its own", func(t *testing.T) {
			main, err := open(poolSettings(db, 2))
			require.NoError(t, err)
			defer main.Close()
			queryPool, closeQueryPool, err := openQueryApiPool(
				configuration.QueryApiConfig{Postgres: poolSettings(db, 2)}, main, open)
			require.NoError(t, err)
			defer closeQueryPool()
			require.NotSame(t, main, queryPool)
			defer saturate(t, queryPool)()

			// The time is far more than a read of the queues takes, so only a wait for a connection can use it up.
			assert.NoError(t, readQueues(main, 5*time.Second))
		})
		return nil
	}))
}

// With a database that answers, isClosed gets a connection, and has to give it back: Close waits for every connection
// that is checked out, so one that is not returned makes the cleanup of a test wait for ever.
func TestIsClosed_GivesBackTheConnectionItGets(t *testing.T) {
	require.NoError(t, lookout.WithLookoutDb(func(db *pgxpool.Pool) error {
		pool, err := database.OpenPgxPool(poolSettings(db, 1))
		require.NoError(t, err)

		assert.False(t, isClosed(pool), "a pool that is open is not closed")

		closed := make(chan struct{})
		go func() {
			pool.Close()
			close(closed)
		}()
		select {
		case <-closed:
		case <-time.After(5 * time.Second):
			t.Fatal("Close is still waiting for a connection that isClosed did not give back")
		}
		assert.True(t, isClosed(pool), "a pool that was closed is")
		return nil
	}))
}
