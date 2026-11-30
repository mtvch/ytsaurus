package yt

import (
	"testing"

	"github.com/stretchr/testify/require"

	"go.ytsaurus.tech/yt/go/yson"
)

func TestOperationJobStatistics(t *testing.T) {
	status := OperationStatus{
		Progress: yson.RawValue(`{
			job_statistics_v2={
				custom={
					"filter/links"={
						"rows.skipped"=[
							{tags={job_state=completed;job_type=partition_map;pool_tree=default};summary={sum=40;count=2;min=12;max=28}};
							{tags={job_state=failed;job_type=partition_map;pool_tree=other};summary={sum=3;count=1;min=3;max=3;last=3}};
						];
					};
				};
			};
		}`),
	}

	statistics, err := status.JobStatistics("custom", "filter/links", "rows.skipped")
	require.NoError(t, err)
	require.Len(t, statistics, 2)
	require.Equal(t, JobStatistic{
		Tags:    JobStatisticTags{JobState: JobCompleted, JobType: JobTypePartitionMap, PoolTree: "default"},
		Summary: JobStatisticSummary{Sum: 40, Count: 2, Min: 12, Max: 28},
	}, statistics[0])
	require.Equal(t, JobStatisticTags{JobState: JobFailed, JobType: JobTypePartitionMap, PoolTree: "other"}, statistics[1].Tags)
	require.NotNil(t, statistics[1].Summary.Last)
	require.EqualValues(t, 3, *statistics[1].Summary.Last)

	missing, err := status.JobStatistics("custom", "filter/links", "rows_written")
	require.NoError(t, err)
	require.Nil(t, missing)
}

func TestOperationJobStatisticsMissingOrInvalid(t *testing.T) {
	for _, progress := range []yson.RawValue{nil, yson.RawValue(`{ready_job_count=0}`)} {
		status := OperationStatus{Progress: progress}
		statistics, err := status.JobStatistics("custom", "rows_skipped")
		require.NoError(t, err)
		require.Nil(t, statistics)
	}

	status := OperationStatus{Progress: yson.RawValue(`{job_statistics_v2={custom={rows_skipped=42}}}`)}
	_, err := status.JobStatistics("custom", "rows_skipped")
	require.ErrorContains(t, err, "decode job statistic")

	_, err = status.JobStatistics()
	require.ErrorContains(t, err, "path must not be empty")
}
