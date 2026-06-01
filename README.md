# common-utils-concurrency

Part of the common-utils classes, designed to help when writing standalone Java applications.

This subpackage addresses the following needs:

## Parallel tasks execution

`ParallelTaskExecutor` is a thread-safe executor designed for coordinated parallel work:
submit many tasks, wait for all of them, then continue.

It supports:

- Java 21+ virtual threads automatically
- Java 8-20 platform-thread fallback automatically
- pending/active task counters for observability
- graceful and forced shutdown flows

### When to use it

Use `ParallelTaskExecutor` when you need batch-style or coordinated concurrency where completion matters.

Good fit:

- concurrent data processing
- mixed I/O + CPU workloads
- service workflows that must wait for all submitted tasks

Not a good fit:

- fire-and-forget background work
- scheduled/periodic jobs (`ScheduledExecutorService`)
- task-level result/cancellation APIs (no `Future` return from submit methods)

### Pick the right lifecycle

1. Short-lived/scoped execution (recommended default):
   use `createExecutor()` or `createExecutor(int)` with try-with-resources.
2. Long-running app singleton:
   use `getInstance()` (includes JVM shutdown hook, no manual shutdown typically needed).
3. Unit tests:
   prefer `createExecutor(...)` to avoid global singleton state.

### Quick start

```java
import com.threeamigos.common.util.implementations.concurrency.ParallelTaskExecutor;

try (ParallelTaskExecutor executor = ParallelTaskExecutor.createExecutor()) {
    for (Item item : items) {
        executor.submit(() -> process(item)); // defaults to virtual thread when available
    }
    executor.awaitCompletion(); // waits until all pending tasks are done
}
```

### Thread selection cheat sheet

| Method | Thread type | Best for |
| --- | --- | --- |
| `submit(task)` | Virtual (or platform fallback) | General/default usage |
| `scheduleVirtualThread(task)` | Virtual (or platform fallback) | I/O-bound or blocking work (DB, HTTP, file I/O) |
| `schedulePlatformThread(task)` | Platform pool | CPU-bound work (encoding, compression, heavy computation) |

### Waiting and visibility guarantees

- `awaitCompletion()` waits until pending task count reaches zero.
- `awaitCompletion(timeout, unit)` bounds waiting and returns `false` on timeout.
- After `awaitCompletion()` returns, writes done by completed tasks are visible to the waiting thread.
- If other threads keep submitting tasks continuously, `awaitCompletion()` can wait indefinitely; use the timeout variant when needed.

### Monitoring and backpressure

- `getPendingTaskCount()` = queued + running tasks
- `getActiveTaskCount()` = currently running tasks
- `pending - active` approximates queue depth

If producers outpace consumers, use pending count to apply backpressure before submitting more tasks.

### Shutdown patterns

Graceful:

```java
executor.shutdown();
if (!executor.awaitTermination(60, TimeUnit.SECONDS)) {
    executor.shutdownNow();
}
```

Forceful:

- `shutdownNow()` interrupts running tasks and abandons queued tasks.
- running tasks must handle interruption to stop quickly.

### Error handling semantics

- task exceptions are isolated (a failing task does not stop the executor)
- submitting after shutdown throws `IllegalStateException`
- null task or invalid timeout arguments throw `IllegalArgumentException`

### Factory methods and defaults

- `createExecutor()` uses `Runtime.getRuntime().availableProcessors()` for platform pool size.
- `createExecutor(int threadPoolSize)` lets you tune platform pool size.
- virtual-thread support can be checked with `supportsVirtualThreads()`.
