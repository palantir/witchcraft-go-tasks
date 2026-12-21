<p align="right">
<a href="https://autorelease.general.dmz.palantir.tech/palantir/witchcraft-go-tasks"><img src="https://img.shields.io/badge/Perform%20an-Autorelease-success.svg" alt="Autorelease"></a>
</p>

witchcraft-go-tasks
===================

[![](https://godoc.org/github.com/palantir/witchcraft-go-tasks?status.svg)](http://godoc.org/github.com/palantir/witchcraft-go-tasks)

`witchcraft-go-tasks` defines primitives for background task execution, runnable tasks, job scheduling, worker pools, caches and queues.

Supervised runnables
--------------------

Use [`runnable.NewSupervised`](https://pkg.go.dev/github.com/palantir/witchcraft-go-tasks/runnable#NewSupervised)
when a failure in one task should stop the others. **Wrap each long-running worker
with `runnable.MustRunUntilCanceled`** so an unexpected successful exit also
stops its siblings. An ordinary task such as a migration can finish successfully
while the other tasks continue.

```go
func (c *Cache) Tasks(jobHealth window.KeyedErrorHealthCheckSource) []function.NamedRunnable {
    return []function.NamedRunnable{
        runnable.MustRunUntilCanceled(c.watcher),
        jobs.NewScheduledRunnable(c.refresh, jobHealth),
    }
}

func (i *Index) Tasks() []function.NamedRunnable {
    return []function.NamedRunnable{
        i.migration,
        runnable.MustRunUntilCanceled(i.worker),
    }
}

func newSession(cache *Cache, index *Index) (function.NamedRunnable, status.HealthCheckSource) {
    jobHealth := window.MustNewKeyedErrorHealthCheckSource("CACHE_JOBS", window.HealthyIfNoRecentErrors)
    tasks := cache.Tasks(jobHealth)
    checks := []status.HealthCheckSource{cache.health, jobHealth}
    if index != nil {
        tasks = append(tasks, index.Tasks()...)
        checks = append(checks, index.health)
    }
    return runnable.NewSupervised("session", tasks...), status.NewCombinedHealthCheckSource(checks...)
}
```

The caller decides when to publish the combined health check. Each session gets
a fresh job health window. Give jobs sharing a window distinct names and use
distinct check types when combining health sources.

`Run(ctx)` starts tasks concurrently and waits for every started task, including
in-flight jobs. **Return `nil` on clean shutdown.** Canceling the parent asks
tasks to stop. If they all return `nil`, so does `Run`.

The supervisor returns the first worker error unchanged, even if it wraps
`ctx.Err()`. If one worker fails, errors from siblings shutting down cannot
replace that failure.

Scheduled jobs keep running after a failed execution. On cancellation, the
schedule waits for any in-flight execution, reports its result, and returns
`nil`. Job health and custom error handlers receive every failure, including
cancellation errors that the default logger records at debug level.

Each task must respect cancellation and wait for its own goroutines.
A wrapper such as `runnable.WithTimeout` can return before its
work finishes. Keep tasks in one supervisor when they must stop together.
A nested supervisor reports its failure only after its own tasks have stopped.

License
-------
This project is made available under the [Apache 2.0 License](http://www.apache.org/licenses/LICENSE-2.0).
