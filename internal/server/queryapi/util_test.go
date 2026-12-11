package queryapi

import (
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgtype"
	"github.com/stretchr/testify/assert"

	"github.com/armadaproject/armada/internal/lookout/model"
)

func TestTimeToTimestamp(t *testing.T) {
	at := time.Date(2026, 12, 1, 12, 30, 15, 500_000_000, time.UTC)
	other := time.FixedZone("UTC+5", 5*60*60)

	assert.Nil(t, TimeToTimestamp(nil), "no time is no timestamp")
	assert.Nil(t, TimeToTimestamp(&time.Time{}), "a column with no time is read as the zero time, which is no timestamp")
	assert.Equal(t, DbTimeToTimestamp(pgtype.Timestamp{Time: at, Valid: true}), TimeToTimestamp(&at),
		"the same time is the same timestamp, whichever of the two it comes in")

	inOtherZone := at.In(other)
	assert.Equal(t, TimeToTimestamp(&at), TimeToTimestamp(&inOtherZone), "the instant matters, not the zone it is written in")
}

func TestPostgreSQLTimeToTimestamp(t *testing.T) {
	at := time.Date(2026, 12, 1, 12, 30, 15, 0, time.UTC)

	assert.Nil(t, PostgreSQLTimeToTimestamp(nil))
	assert.Equal(t, TimeToTimestamp(&at), PostgreSQLTimeToTimestamp(&model.PostgreSQLTime{Time: at}))
}

func TestInt32Value_NoNumberIsNotZero(t *testing.T) {
	zero := int32(0)
	three := int32(3)

	assert.Nil(t, int32Value(nil))
	assert.EqualValues(t, 0, int32Value(&zero).Value)
	assert.NotNil(t, int32Value(&zero), "an exit code of 0 is a number that is set")
	assert.EqualValues(t, 3, int32Value(&three).Value)
}
