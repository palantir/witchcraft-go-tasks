// Copyright (c) 2026 Palantir Technologies. All rights reserved.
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

// Package cancellation distinguishes shutdown from task failures.
package cancellation

import (
	"context"
	"errors"
	"reflect"
)

// Is reports whether err only describes cancellation of ctx.
func Is(ctx context.Context, err error) bool {
	if err == nil || ctx.Err() == nil {
		return false
	}
	// The cause may itself be a join. Match it before splitting a join
	// that might also contain an independent cleanup error.
	cause := context.Cause(ctx)
	comparableCause := reflect.ValueOf(cause).Comparable()
	for current := err; current != nil; current = errors.Unwrap(current) {
		if comparableCause && current == cause {
			return true
		}
		joined, ok := current.(interface{ Unwrap() []error })
		if !ok {
			continue
		}
		children := joined.Unwrap()
		for _, child := range children {
			if !Is(ctx, child) {
				return false
			}
		}
		return len(children) > 0
	}
	return errors.Is(err, ctx.Err()) || errors.Is(err, cause)
}
