package lookout

import (
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/armadaproject/armada/internal/common/armadacontext"
)

func TestLookoutFixturesHaveDistinctSchemaShapes(t *testing.T) {
	ctx := armadacontext.Background()
	var shapes []string
	err := WithLookoutDb(func(db *pgxpool.Pool) error {
		var shape string
		if err := db.QueryRow(ctx, "SELECT relkind::text FROM pg_class WHERE oid = 'job'::regclass").Scan(&shape); err != nil {
			return err
		}
		shapes = append(shapes, shape)
		return nil
	})
	require.NoError(t, err)
	require.Equal(t, []string{"r", "p"}, shapes)
}
