// Copyright (c) 2025 Palantir Technologies. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package jobs

import (
	"context"
	"time"

	"github.com/palantir/pkg/refreshable/v2"
)

// JobOption is an option that can be used to configure Jobs created using the NewDefaultJob function.
type JobOption interface {
	apply(*defaultJob)
}

type jobOptionFunc func(*defaultJob)

func (f jobOptionFunc) apply(job *defaultJob) {
	f(job)
}

// WithInterval sets the duration between job executions.
// The interval is measured from the end of one execution to the start of the next scheduled execution.
// A run request can cause the next execution to start earlier.
// Default is 1 minute if not specified.
func WithInterval(interval time.Duration) JobOption {
	return jobOptionFunc(func(job *defaultJob) {
		job.interval = interval
	})
}

// WithErrorLogger sets a handler for returned errors and recovered panics.
// Passing nil restores the default logger.
// When the job context is canceled, the default logger uses debug level for
// errors matching context.Canceled. Joined errors and other failures stay at
// error level. Log level does not affect job health.
func WithErrorLogger(errorLogger func(ctx context.Context, err error)) JobOption {
	return jobOptionFunc(func(job *defaultJob) {
		job.logError = errorLogger
	})
}

// WithStartImmediately controls whether the job executes immediately when started.
// If true, the job runs once immediately before waiting for the first interval.
// If false (default), the job waits for the first interval or run request before its first execution.
func WithStartImmediately(startImmediately bool) JobOption {
	return jobOptionFunc(func(job *defaultJob) {
		job.startImmediately = startImmediately
	})
}

// WithRunRequests sets a channel that requests additional job executions.
// The default runner drains pending requests before each execution, including scheduled and startup runs,
// coalescing them into that execution and releasing senders blocked on unbuffered or full channels.
// Requests arriving during execution remain pending for a subsequent execution.
// Requested executions use the runner's usual error and health reporting.
// Executions are serialized, and each execution restarts the periodic interval after it finishes.
// A nil or closed channel leaves only periodic execution enabled. The caller owns the channel.
// Dedicate the channel and returned option to one Job; do not share them between jobs or store
// them for reuse by other jobs. Sharing a channel makes jobs compete for and drain each other's requests.
// Use a channel buffered to one item and non-blocking sends to signal without waiting for the runner.
// The job's Run method should read the current state when executed; requests carry no payload.
func WithRunRequests(requests <-chan struct{}) JobOption {
	return jobOptionFunc(func(job *defaultJob) {
		job.runRequests = requests
	})
}

// WithRunRequestsFromValidated requests job executions when source notifies subscribers,
// including its initial notification and validation failures. Pending requests are coalesced.
// The job's Run method should call source.Validation() to read the current value and error.
// The subscription starts when this option is created and is removed when ctx is canceled;
// ctx should have the same lifetime as the job.
// Call this function separately for each Job. Do not share or store the returned option for reuse,
// because it captures a channel and subscription dedicated to a single job.
func WithRunRequestsFromValidated[T any](ctx context.Context, source refreshable.Validated[T]) JobOption {
	updates := make(chan struct{}, 1)
	unsubscribe := source.SubscribeValidated(func(_ refreshable.Validated[T]) {
		select {
		case updates <- struct{}{}:
		default:
		}
	})
	context.AfterFunc(ctx, unsubscribe)
	return WithRunRequests(updates)
}
