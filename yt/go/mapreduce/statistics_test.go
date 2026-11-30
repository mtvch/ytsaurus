package mapreduce

import (
	"bytes"
	"io"
	"testing"
	"testing/iotest"

	"github.com/stretchr/testify/require"

	"go.ytsaurus.tech/yt/go/yson"
)

func TestWriteStatistics(t *testing.T) {
	var buf bytes.Buffer
	ctx := &jobContext{statistics: &buf}
	require.NoError(t, WriteStatistics(ctx, map[string]int64{"skipped": 42, "zero": 0}))
	require.NoError(t, WriteStatistics(ctx, map[string]int64{"skipped": -2}))
	require.NoError(t, WriteStatistics(ctx, nil))

	reader := yson.NewReaderKind(&buf, yson.StreamListFragment)
	decoder := yson.Decoder{R: reader}
	for _, want := range []map[string]int64{{"skipped": 42, "zero": 0}, {"skipped": -2}} {
		ok, err := reader.NextListItem()
		require.NoError(t, err)
		require.True(t, ok)
		var got map[string]int64
		require.NoError(t, decoder.Decode(&got))
		require.Equal(t, want, got)
	}
	ok, err := reader.NextListItem()
	require.NoError(t, err)
	require.False(t, ok)
}

func TestWriteStatisticsErrors(t *testing.T) {
	sample := map[string]int64{"skipped": 1}
	require.ErrorContains(t, WriteStatistics(nil, sample), "unavailable for this context")
	require.ErrorContains(t, WriteStatistics(&jobContext{}, sample), "pipe is unavailable")

	var buf bytes.Buffer
	err := WriteStatistics(&jobContext{statistics: &buf}, map[string]int64{"": 1})
	require.ErrorContains(t, err, "name must not be empty")
	require.Empty(t, buf.Bytes())

	reader, writer := io.Pipe()
	require.NoError(t, reader.CloseWithError(iotest.ErrTimeout))
	t.Cleanup(func() { _ = writer.Close() })
	require.ErrorIs(t, WriteStatistics(&jobContext{statistics: writer}, sample), iotest.ErrTimeout)
}
