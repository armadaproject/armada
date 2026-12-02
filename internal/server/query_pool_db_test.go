package server

import (
	"context"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/armadaproject/armada/internal/common/armadacontext"
	"github.com/armadaproject/armada/internal/common/database"
	"github.com/armadaproject/armada/internal/common/database/lookout"
	"github.com/armadaproject/armada/internal/server/configuration"
	"github.com/armadaproject/armada/internal/server/queue"
)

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
