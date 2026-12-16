---
title: Scheduler Garbage Collection
---

# Scheduler Garbage Collection

CTA services claim queued work before they act on it, so that two services never do the same work twice.
If a service dies while holding a claim, for example after a crash or a power cut, that work is left behind: nobody is working on it, and nobody else may take it.
**Garbage collection** finds such abandoned work and puts it back where a live service can pick it up.

Garbage collection is automatic and runs in the [maintenance daemon](../glossary.md#maintenance-daemon) (`cta-maintd`).
For users, its effect is that a crash delays work but does not lose it: affected files may take longer to reach tape or disk, but do not need to be resubmitted.

This page is about work in the [Scheduler DB](../components/scheduler-db.md).
Freeing space on the [disk buffer](../glossary.md#disk-buffer) is a separate mechanism of the disk system; see [EOS Buffer Cleanup](../../ops/run-and-maintain/administration/eos/buffer-cleanup.md).

## The big picture

Every [job](../glossary.md#job) waits in a queue in the Scheduler DB until a service claims it.
The example below follows an archive job whose tape daemon dies in the middle of a [tape mount](../glossary.md#tape-mount).

```mermaid
flowchart LR
--8<-- "docs/includes/mermaid-classes.txt"

  Q[("<b>Queue</b><br/>Scheduler DB")]
  T1["<b>Tape daemon A</b><br/>crashes mid-mount"]
  GC["<b>Maintenance daemon</b><br/>garbage collection"]
  T2["<b>Tape daemon B</b><br/>healthy"]

  Q -->|"(1) claims job"| T1
  T1 -.->|"(2) stops responding"| GC
  GC -->|"(3) returns job"| Q
  Q -->|"(4) claims job"| T2

  class Q amber
  class T1 grey
  class GC blue
  class T2 green
```

1. **Tape daemon A** claims a batch of jobs from the **queue** for its mount. From now on, only A may work on them.
2. **Tape daemon A** dies before finishing. Its jobs are still claimed by A, so no other drive will take them.
3. The **maintenance daemon** notices that A has stopped responding and returns A's unfinished jobs to the **queue**.
4. **Tape daemon B**, or any other drive that can serve the queue, claims the jobs and completes them as usual.

The **disk system** is not involved: it simply receives its result later than it otherwise would.
See [Scheduling](scheduling.md#how-a-request-flows) for the normal path of a request.

## Claims and heartbeats

**A claim records who owns a piece of work.**
A tape daemon claims the jobs of its mount; a maintenance daemon claims the results it is about to report to the disk system.
While a claim exists, other services leave that work alone.

**A heartbeat shows that the owner is still alive.**
Each owner regularly updates a timestamp or counter in the Scheduler DB while it works.
If the heartbeat stops changing for longer than a configured limit, the owner is considered dead and garbage collection may take its work back.

The limit is a trade-off.
Too short, and a slow but healthy owner could lose work it is still doing.
Too long, and work left by a dead owner waits longer before it is retried.

## The life of a claim

A job's ownership moves through a small number of states:

```mermaid
stateDiagram-v2
--8<-- "docs/includes/mermaid-classes.txt"

    direction LR
    [*] --> Queued
    Queued --> Claimed: Service claims it
    Claimed --> Finished: Owner completes it
    Claimed --> Queued: Owner gives it back<br/>(e.g. retry later)
    Claimed --> Abandoned: Owner dies
    Abandoned --> Queued: Garbage collection
    Finished --> [*]

    class Queued amber
    class Claimed blue
    class Abandoned grey
    class Finished green
```

| State | Meaning |
| --- | --- |
| `Queued` | The job waits in its queue; any suitable service may claim it. |
| `Claimed` | One live service owns the job and is working on it. |
| `Abandoned` | The owner has died, but the job is still recorded as claimed. Nobody works on it. |
| `Finished` | The job's outcome is recorded; its result waits to be reported, or has been. |

Please note that these are not actual states that CTA shows by name, but rather describe the way jobs are treated by it.

Reporting a finished job's result to the disk system is itself claimed work, so it can be abandoned and collected in the same way.

The two [Scheduler DB backends](../components/scheduler-db.md#backends) track ownership differently, so they also detect dead owners and release their work differently.
Read the section for the backend that your installation uses.

## Objectstore backend

With the [objectstore](../glossary.md#objectstore) backend, work is owned by an **agent**, which represents a running frontend, tape daemon or maintenance daemon in the Scheduler DB.
The `garbage_collect` routine of the maintenance daemon watches the agents of all other processes.

Garbage collection is part of normal operation with this backend, not only crash recovery.
When a tape session ends early, for example because the tape is full, jobs that it had claimed but not processed are usually left for garbage collection to return to the queue.
The tape daemon starts a new agent after each tape session, so the old agent's heartbeat stops and its remaining jobs are collected even though the daemon is still running.
If `garbage_collect` is not running, those jobs stay stuck.

### How a dead agent is detected

Each agent has a heartbeat counter, which its process increases every 30 seconds.
If the counter does not change for 4 minutes, the agent is declared dead.

### What happens to its work

Garbage collection goes through everything the dead agent owned. What it does depends on how far the work had progressed:

| The agent died while… | Garbage collection… |
| --- | --- |
| Reading a file from tape | Returns the job to its queue; reading again is always safe. |
| Writing a file to tape | Returns the job to its queue, so the copy is written again. |
| Reporting a result to the disk system | Returns the result to the queue of pending reports, so another maintenance daemon (or the same one after a restart) sends it. |

## PostgreSQL backend

With the PostgreSQL backend, jobs being transferred are owned by a **tape mount**, identified by its mount ID.

Garbage collection is a safety net with this backend: when sessions end normally, it usually finds nothing to release.
An archive session that handles an error or reaches the end of a tape returns its unwritten jobs to the queue itself.
Garbage collection releases what a session leaves behind: all of its unfinished jobs after a power cut, the remaining jobs of a retrieve session that fails, and jobs kept for a retry in a mount that has since ended.

Several routines of the maintenance daemon share the cleanup:

| Routines | What they clean up |
| --- | --- |
| `user_active_queue_cleanup`, `repack_active_queue_cleanup` | Jobs that a dead mount had claimed but not finished. The user routine also recovers interrupted reports to the disk system. |
| `user_pending_queue_cleanup`, `repack_pending_queue_cleanup` | Jobs that a dead mount had put back in the queue for itself to retry. |
| `scheduler_maintenance_cleanup` | Old failed jobs and other state that is no longer needed. |

### How a dead mount is detected

Each mount has a heartbeat timestamp, updated when it fetches jobs or reports results.
The limit on its age is `age_for_collection_secs`, set separately for each active and pending cleanup routine; see the [defaults](../../ops/deploy-and-configure/configuration/maintenance-daemon.md#example-configuration).

An old heartbeat is not enough on its own: the [catalogue](../glossary.md#catalogue) must also show that the mount's drive session has ended.
A mount is collected only if **both** conditions hold:

```mermaid
flowchart TD
--8<-- "docs/includes/mermaid-classes.txt"

  M["Mount owning jobs"]
  H{"Heartbeat older<br/>than the limit?"}
  C{"Drive session still<br/>active in the catalogue?"}
  K["Leave it alone"]
  R["<b>Dead mount</b><br/>release its jobs"]

  M --> H
  H -->|"no"| K
  H -->|"yes"| C
  C -->|"yes"| K
  C -->|"no"| R

  class M amber
  class H,C blue
  class K grey
  class R green
```

The catalogue check means that a mount which is slow but still running is never collected, even if its limit is set too low.
The limit for jobs being transferred must still leave room for large batches, which can stream for many minutes between heartbeats.

Reports to the disk system are sent by the maintenance daemon rather than by a mount, so this check does not apply to them.
A report is considered abandoned when its job has not been updated for longer than the limit of `user_active_queue_cleanup`.

### What happens to its work

Jobs are released in batches. What happens to them depends on how far the work had progressed:

| The owner died while… | Garbage collection… |
| --- | --- |
| Reading a file from tape | Returns the job to its queue; reading again is always safe. |
| Writing a file to tape | Returns the job to its queue, so the copy is written again. |
| Holding jobs it had put back for itself to retry | Releases them so that any mount may take them. |
| Reporting a result to the disk system | Makes the result available for reporting again, so another maintenance daemon (or the same one after a restart) sends it. |

The `scheduler_maintenance_cleanup` routine also deletes old mount heartbeats and failed jobs past their [retention period](../../ops/deploy-and-configure/configuration/maintenance-daemon.md#example-configuration).

## At a glance

| | Objectstore | PostgreSQL |
| --- | --- | --- |
| **Who owns work** | An agent | A tape mount |
| **Heartbeat** | Counter, updated every 30 seconds | Timestamp, updated when the mount fetches jobs or reports results |
| **Declared dead after** | 4 minutes without a heartbeat | `age_for_collection_secs` without a heartbeat, and the drive session has ended |
| **Routines** | `garbage_collect` | `*_active_queue_cleanup`, `*_pending_queue_cleanup`, `scheduler_maintenance_cleanup` |

## Where to go next

- [Maintenance Daemon](../components/maintenance-daemon.md): the other responsibilities of `cta-maintd`.
- [Maintenance Daemon Configuration](../../ops/deploy-and-configure/configuration/maintenance-daemon.md#routine-selection-and-placement): enabling garbage collection and tuning its limits.
- [`cta-objectstore-collect-orphaned-object`](../../ops/tools/cta-objectstore-collect-orphaned-object.md): collecting a single orphaned objectstore object by hand.
- [PostgreSQL Garbage Collection](../../dev/internals/shared-state/scheduler-db/postgresql/garbage-collection.md): how the PostgreSQL routines are implemented and why they are safe.
