package mapreduce

import (
	"errors"
	"fmt"

	"go.ytsaurus.tech/yt/go/yson"
)

// WriteStatistics sends integer samples from a job to YTsaurus custom job
// statistics. YTsaurus aggregates samples with the same name. Empty samples
// are ignored.
func WriteStatistics(ctx JobContext, samples map[string]int64) error {
	if len(samples) == 0 {
		return nil
	}
	if _, ok := samples[""]; ok {
		return errors.New("job statistic name must not be empty")
	}

	writer, ok := ctx.(interface {
		WriteStatistics(map[string]int64) error
	})
	if !ok {
		return errors.New("job statistics are unavailable for this context")
	}
	return writer.WriteStatistics(samples)
}

func (c *jobContext) WriteStatistics(samples map[string]int64) error {
	if c.statistics == nil {
		return errors.New("job statistics pipe is unavailable")
	}

	sample, err := yson.MarshalFormat(samples, yson.FormatBinary)
	if err != nil {
		return fmt.Errorf("encode job statistics: %w", err)
	}
	// Delimit the map as an item in the YSON list fragment read by JobProxy.
	if _, err := c.statistics.Write(append(sample, ';')); err != nil {
		return fmt.Errorf("write job statistics: %w", err)
	}
	return nil
}
