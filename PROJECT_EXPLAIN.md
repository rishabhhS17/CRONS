# Project Deep-Dive: Distributed Cron Job System

This document explains what this project does, why it exists, how every piece fits together, and the reasoning behind every design decision. It is written to prepare you for a technical interview where you need to explain this system from first principles.

---

## 1. What Problem Does This Solve?

A **cron job** is a task that runs on a schedule — "send a report every Monday at 9am", "clean up old records every night at midnight", "check for expired sessions every 5 minutes". On a single machine, the operating system's `cron` daemon handles this trivially.

The problem starts when you need to **scale**:

- What if one machine isn't enough to run all your scheduled jobs in time?
- What if that machine crashes and your jobs stop running entirely?
- What if you need to add more job-running capacity without downtime?

A single-machine cron is a **single point of failure** and a **single point of capacity**. This project solves both problems by distributing the work across multiple machines.

---

## 2. High-Level Architecture

```
┌─────────────────────────────────────────────────────────┐
│                      MongoDB                            │
│   Job (what to run + cron schedule)                     │
│   JobSchedule (when to run it + current status)         │
└────────────────────┬────────────────────────────────────┘
                     │ read/write
          ┌──────────▼──────────┐
          │   Scheduler Pool    │  ← Multiple instances
          │  (scheduler.js)     │    One elected master
          │                     │    via Redis lock
          └──┬──────────────────┘
             │ Redis: master election
             │ (only master sends distribution messages)
             ▼
     ┌───────────────────┐
     │  Kafka Topic:     │
     │  job_distribution │  ← "Worker 1, take jobs 1–50.
     │                   │    Worker 2, take jobs 51–100."
     └──────────┬────────┘
                │ consumed by all schedulers
                ▼
     ┌──────────────────────┐
     │  Kafka Topic:        │
     │  job_runner          │  ← Individual job execution
     │                      │    messages
     └──────────┬───────────┘
                │ consumed by
       ┌────────▼────────┐
       │  Worker Pool    │  ← Multiple instances
       │  (worker.js)    │    Each runs a job function
       └─────────────────┘
```

---

## 3. The Three Technologies and Why Each Was Chosen

### MongoDB — The Source of Truth

MongoDB stores two things:

**`Job`** — the definition of a repeating task:
- `cronExpression`: when it should run (`"*/5 * * * *"` = every 5 minutes)
- `functionName`: which function to execute (maps to a key in `jobFunctions.js`)
- `payload`: data passed to the function when it runs

**`JobSchedule`** — a concrete upcoming (or past) execution instance:
- `job`: reference to the Job
- `scheduledTime`: the exact datetime this execution should fire
- `status`: `pending` → `processing` → `success` / `failed`

**Why MongoDB?** Flexible schema (payload can be any shape), good querying on date fields with indexes, and Mongoose makes document modeling easy. The `status` field on `JobSchedule` is also used as a distributed lock — only one scheduler can atomically change it from `"pending"` to `"processing"`.

### Redis — The Coordination Layer

Redis is used for one specific purpose: **master election**.

Every scheduler instance tries to `SET schedulerLock <myId> NX EX 5` every 5 seconds.
- `NX` means "only set if the key does NOT already exist"
- `EX 5` means "expire the key after 5 seconds"

The instance that wins the `SET` (gets a non-null response) becomes the **master**. All other instances get null back and become **slaves**. The master is the only one that sends job-distribution messages to Kafka.

Why does this matter? Without a master, ALL scheduler instances would simultaneously query MongoDB and send distribution messages, causing every job to be dispatched multiple times.

The 5-second TTL is the safety net: if the master crashes, its lock expires automatically within 5 seconds, and a new master is elected on the next cycle.

### Kafka — The Work Queue

Kafka carries two types of messages:

**`job_distribution` topic:** The master scheduler sends one message per registered worker: `{ pageNumber: 1, limit: 50 }`, `{ pageNumber: 2, limit: 50 }`, etc. Each scheduler instance (acting as a consumer in the `scheduler` group) receives one of these messages and queries MongoDB for its assigned page of due jobs.

**`job_runner` topic:** For each job it claims, a scheduler sends a message with the full job details. Worker instances (in the `worker` group) consume these messages and execute the actual job function.

**Why Kafka instead of a simpler queue?** Kafka is durable (messages persist on disk, not lost if a consumer crashes), replayable (if a worker crashes after receiving a message but before processing it, Kafka can redeliver), and scales to millions of messages per second.

---

## 4. The Scheduler — Step by Step

`scheduler.js` is the brain of the system. Here's what it does on startup and during operation:

**Startup:**
1. Connects to Redis, MongoDB, and Kafka
2. Registers itself in the `registeredWorkers` Redis set (so the master knows how many workers to distribute to)
3. Connects the Kafka producer (for sending messages)
4. Subscribes to `job_distribution` Kafka topic as a consumer
5. Starts the master-election loop

**Every 5 seconds (master-election loop):**
- Tries to acquire the Redis lock
- **If it wins (master):** calls `distributeJobs()`
  - Counts how many pending due jobs exist in MongoDB
  - Counts how many registered workers exist in Redis
  - Divides: `limit = Math.ceil(totalJobs / totalWorkers)`
  - Sends one Kafka message per worker: `{ pageNumber: i, limit }`
- **If it loses (slave):** does nothing, waits for the next cycle

**When a `job_distribution` message arrives (all schedulers consume):**
- Queries MongoDB for its assigned page of due pending jobs
- For each job, attempts to atomically claim it by updating status from `"pending"` to `"processing"` (filtered by `__v` for optimistic concurrency)
- If claim fails (`modifiedCount === 0`): another scheduler beat us to it, skip
- If claim succeeds: sends a `job_runner` Kafka message with the job details
- On error: marks the job as `"failed"`
- Always (in `finally`): calculates the next run time from the cron expression and saves a new `JobSchedule` for the next occurrence

**On shutdown (SIGINT/SIGTERM):**
- Removes itself from `registeredWorkers` so the master doesn't try to distribute work to a dead instance

---

## 5. The Worker — Step by Step

`worker.js` is much simpler. It is stateless — it doesn't talk to Redis, doesn't participate in master election, and doesn't query MongoDB for scheduling.

**Startup:**
1. Connects to MongoDB (only needed to update job status after execution)
2. Subscribes to the `job_runner` Kafka topic as a consumer in the `worker` group

**When a `job_runner` message arrives:**
1. Parses the message: `{ _id, jobId, functionName, payload, scheduledTime }`
2. Looks up `functionName` in the `jobFunctions.js` registry
3. If the function exists: calls it with the job data, then marks the `JobSchedule` as `"success"`
4. If it throws: marks the `JobSchedule` as `"failed"` and logs the error
5. If the function name doesn't exist at all: logs an error and moves on (does NOT mark as failed — the job can never succeed anyway)

Workers can be scaled to any number. Kafka's consumer group mechanism ensures each message is delivered to exactly one worker — no double execution.

---

## 6. The Data Flow for a Single Job Execution

Let's trace what happens to the `*/1 * * * *` job from creation to execution:

```
1. node addJob.js
   → Creates Job { cronExpression: "*/1 * * * *", functionName: "printMessage", payload: {...} }
   → Creates JobSchedule { job: <id>, scheduledTime: "2026-07-03T06:26:00Z", status: "pending" }

2. Scheduler master election at T=06:25:55
   → Scheduler A wins Redis lock ("I am the master")
   → distributeJobs():
       totalJobs = 1 (one pending job due at 06:26:00 — not yet, skip)
       → no messages sent yet

3. Scheduler master election at T=06:26:00
   → Scheduler A wins again
   → distributeJobs():
       totalJobs = 1 (job is now due: scheduledTime <= now)
       totalWorkers = 1
       limit = 1
       → sends { pageNumber: 1, limit: 1 } to job_distribution topic

4. Scheduler A consumes { pageNumber: 1, limit: 1 } from job_distribution
   → Queries MongoDB: finds the one pending due job
   → updateOne({ _id, __v: 0 }, { status: "processing" }) → modifiedCount: 1
   → sends to job_runner: { _id, functionName: "printMessage", payload: { message: "..." }, ... }
   → finally: calculates next run = 06:27:00, saves new JobSchedule { status: "pending" }

5. Worker consumes from job_runner
   → jobFunctions["printMessage"]({ message: "Hello World...", runAt: "..." })
   → console.log prints the message
   → updateOne({ _id }, { status: "success" })

6. Cycle repeats at 06:27:00 with the new JobSchedule entry
```

---

## 7. Why Not Just Use `node-cron` or `Bull`?

This is a question interviewers often ask. Here's the honest answer:

**`node-cron`** runs jobs inside a single Node.js process. One machine, one process. It crashes, jobs stop. It can't distribute work.

**`Bull` / `BullMQ`** is a Redis-backed job queue — excellent for task queues (do this once, ASAP) but not designed for *recurring scheduled* jobs across a distributed fleet in the same way.

**This architecture** combines recurring scheduling (cron expressions + MongoDB) with distributed execution (Kafka + worker pool) and fault-tolerant coordination (Redis master election). It's designed for a system where:
- You have hundreds of recurring jobs
- Each job may be expensive and need dedicated worker capacity
- You cannot afford a single point of failure
- You need to scale schedulers and workers independently

---

## 8. Interview Talking Points

**"How does the system prevent the same job from running twice?"**
> Two-layer protection: (1) Redis master election ensures only one scheduler distributes jobs at a time. (2) MongoDB atomic `updateOne` with a status filter — only the first scheduler to successfully change status from `"pending"` to `"processing"` will proceed to dispatch the job to Kafka.

**"What happens if the master scheduler crashes?"**
> The Redis lock has a 5-second TTL. If the master crashes, the lock expires automatically. On the next 5-second cycle, one of the remaining slave schedulers will win the lock and become the new master. Maximum downtime: 5 seconds.

**"What happens if a worker crashes mid-job?"**
> The `JobSchedule` status was set to `"processing"` by the scheduler. The job never gets marked `"success"` or `"failed"`. Currently this is a gap — the job is stuck in `"processing"` forever. A production fix would be a watchdog that detects `"processing"` jobs older than N minutes and resets them to `"pending"`.

**"How does it scale?"**
> Horizontally on both axes. Add more scheduler instances — they all participate in master election, and the new master automatically distributes work across the larger pool. Add more worker instances — Kafka automatically rebalances partitions so the new workers start receiving messages immediately. No configuration changes needed.

**"Why use Kafka instead of just having workers poll MongoDB directly?"**
> Direct polling means every worker constantly queries MongoDB with competing read load. Kafka decouples producers (schedulers) from consumers (workers) — the scheduler pushes work once, Kafka delivers it exactly once to one worker. This also enables backpressure: if workers are slow, messages queue in Kafka rather than flooding the database with concurrent queries.

**"What is a cron expression?"**
> A 5-field string representing a schedule: `minute hour day-of-month month day-of-week`. `*/5 * * * *` means "every 5 minutes". `0 9 * * 1` means "at 9:00 AM every Monday". The `cron-parser` library parses these to calculate the next execution datetime.
