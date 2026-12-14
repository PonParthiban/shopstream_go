package notifier

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestInMemoryDedupRepository_DetectsDuplicates(t *testing.T) {
	repo := NewInMemoryDedupRepository()
	ctx := context.Background()
	eventID := uuid.New()

	// First insert succeeds
	inserted, err := repo.InsertIfNew(ctx, eventID)
	require.NoError(t, err)
	assert.True(t, inserted)

	// Second insert of the same event_id is detected as duplicate
	insertedAgain, err := repo.InsertIfNew(ctx, eventID)
	require.NoError(t, err)
	assert.False(t, insertedAgain)

	// Distinct event_id succeeds
	otherInserted, err := repo.InsertIfNew(ctx, uuid.New())
	require.NoError(t, err)
	assert.True(t, otherInserted)
}

func TestInMemoryDedupRepository_ConcurrentInsertAllowsOnlyOne(t *testing.T) {
	repo := NewInMemoryDedupRepository()
	ctx := context.Background()
	eventID := uuid.New()

	const goroutines = 30
	var (
		wg          sync.WaitGroup
		insertCount atomic.Int64
	)

	start := make(chan struct{})
	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			ok, err := repo.InsertIfNew(ctx, eventID)
			assert.NoError(t, err)
			if ok {
				insertCount.Add(1)
			}
		}()
	}
	close(start)
	wg.Wait()

	assert.Equal(t, int64(1), insertCount.Load())
}
