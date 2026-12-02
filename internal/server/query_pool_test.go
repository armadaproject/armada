package server

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/armadaproject/armada/internal/common/database"
	"github.com/armadaproject/armada/internal/server/configuration"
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
