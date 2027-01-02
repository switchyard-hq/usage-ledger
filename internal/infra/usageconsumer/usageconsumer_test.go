package usageconsumer

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/hammadallauddin/go-service-kit/kafka"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/switchyard-hq/usage-ledger/internal/domain/usage"
)

// fakeStore keeps the events it is given, or fails.
type fakeStore struct {
	events []usage.Event
	err    error
}

func (f *fakeStore) Record(_ context.Context, event usage.Event) (bool, error) {
	if f.err != nil {
		return false, f.err
	}
	f.events = append(f.events, event)
	return true, nil
}

func TestConsumer_StoresTheEvent(t *testing.T) {
	t.Parallel()
	store := &fakeStore{}
	value, err := encode(testEvent())
	require.NoError(t, err)
	require.NoError(t, New(store).Handle(t.Context(), kafka.Message{Value: value}))
	assert.Equal(t, []usage.Event{testEvent()}, store.events)
}

func TestConsumer_ReportsAFailingStore(t *testing.T) {
	t.Parallel()
	down := errors.New("store down")
	value, err := encode(testEvent())
	require.NoError(t, err)
	require.ErrorIs(t, New(&fakeStore{err: down}).Handle(t.Context(), kafka.Message{Value: value}), down)
}

func TestConsumer_RefusesWhatIsNoUsageEvent(t *testing.T) {
	t.Parallel()
	valid, err := encode(testEvent())
	require.NoError(t, err)
	newer := bytes.Replace(valid, []byte(`"schema_version":1`), []byte(`"schema_version":2`), 1)
	for name, test := range map[string]struct {
		value   []byte
		wantErr string
	}{
		"not JSON":     {[]byte("not json"), "decode usage event"},
		"newer schema": {newer, "unknown schema_version 2"},
		"no team":      {[]byte(`{"schema_version":1,"team_id":""}`), "invalid usage event"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			store := &fakeStore{}
			require.ErrorContains(t, New(store).Handle(t.Context(), kafka.Message{Value: test.value}), test.wantErr)
			assert.Empty(t, store.events)
		})
	}
}
