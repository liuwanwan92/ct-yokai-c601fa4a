package lifecycle

import (
	"context"
	"sync/atomic"
)

// TrackingCronJob is a cron job that records its execution count,
// allowing tests to assert that the scheduler actually ran the job.
type TrackingCronJob struct {
	executions atomic.Int64
}

// NewTrackingCronJob returns a new [TrackingCronJob].
func NewTrackingCronJob() *TrackingCronJob {
	return &TrackingCronJob{}
}

// Name returns the cron job name.
func (j *TrackingCronJob) Name() string {
	return "tracking-cron-job"
}

// Run increments the execution counter.
func (j *TrackingCronJob) Run(ctx context.Context) error {
	j.executions.Add(1)

	return nil
}

// Executions returns the number of times this job has been executed.
func (j *TrackingCronJob) Executions() int64 {
	return j.executions.Load()
}
