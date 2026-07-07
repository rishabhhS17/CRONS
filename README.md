# Distributed Cron Job System

A resilient, horizontally scalable system for running scheduled tasks across multiple machines. If one machine goes down, others take over automatically. Add more machines and the load spreads without any configuration changes.

![Distributed Cron System Architecture](./arch-image.png)

---

## The Problem

A standard cron job runs on a single machine. That gives you two problems:

- **Single point of failure** — if the machine crashes, all scheduled jobs stop running.
- **No scalability** — one machine can only handle so many jobs per minute.

This system solves both by distributing the scheduler and workers across multiple processes (or machines), coordinated via Redis and Kafka.

---

## How It Works

### Components

| Component | What it does |
|---|---|
| **Scheduler** | Participates in master election. The elected master finds due jobs and distributes work across all scheduler instances. |
| **Worker** | Consumes job execution messages from Kafka and runs the job functions. Completely stateless. |
| **MongoDB** | Stores job definitions and every scheduled execution instance. Source of truth. |
| **Redis** | Handles master election (distributed lock) and scheduler registration. |
| **Kafka** | Message bus between schedulers and workers. Decouples them and handles backpressure. |

### Flow

1. You define a job with a cron expression, a function name, and a payload — stored in MongoDB.
2. Every 5 seconds, schedulers compete for a Redis lock (`SET NX EX`). One wins and becomes master.
3. The master counts due jobs in MongoDB, divides them across all registered schedulers, and sends pagination messages to the `job_distribution` Kafka topic.
4. Each scheduler consumes one message, fetches its slice of due jobs, atomically claims each one (status: `pending → processing`), and sends them to the `job_runner` Kafka topic.
5. A worker consumes from `job_runner`, looks up the function in its registry, executes it, and marks the job `success` or `failed` in MongoDB.
6. The scheduler schedules the next run by calculating the next datetime from the cron expression and saving a fresh `pending` entry.

### Kafka Topics

- **`job_distribution`** — carries pagination commands from master to schedulers (`{ pageNumber, limit }`)
- **`job_runner`** — carries individual job execution requests from schedulers to workers (`{ _id, jobId, functionName, payload, scheduledTime }`)

### JobSchedule Status Lifecycle

```
pending → processing → success
                    ↘ failed
```

---

## Prerequisites

- Node.js
- MongoDB (local or remote)
- Redis
- Kafka (Docker setup included)

---

## Setup

**1. Clone and install**

```bash
git clone <your-repo-url>
cd distributed-cron
npm install
```

**2. Configure environment**

```bash
cp .env.example .env
```

Edit `.env` with your MongoDB URI, Redis host/port, and Kafka broker address.

**3. Start Kafka**

```bash
docker compose up -d kafka
```

This starts Kafka in KRaft mode (no ZooKeeper required).

---

## Running the System

Start services in this order:

**Workers first:**
```bash
npm run start-worker
```

**Then schedulers:**
```bash
npm run start-scheduler
```

Both can be scaled by running multiple instances. Kafka and Redis handle coordination automatically — no configuration needed.

**Seed test jobs:**
```bash
node addJob.js
```

This creates two test jobs (one every 5 minutes, one every 1 minute) that print a message to the console.

---

## Adding a New Job Type

1. Open `jobFunctions.js` and add your function:

```js
const jobs = {
  printMessage: (data) => { ... },

  sendEmail: async (data) => {
    // data.payload contains whatever you passed when creating the job
    await emailService.send(data.payload);
  },
};
```

2. Create a job in MongoDB pointing to the new function:

```js
await createNewJob("0 9 * * 1", "sendEmail", { to: "user@example.com", subject: "Weekly update" });
```

3. Restart your workers so they pick up the new function.

---

## Scaling

| To handle more... | Do this |
|---|---|
| More jobs per minute | Run more scheduler instances |
| More concurrent executions | Run more worker instances |
| Higher throughput | Increase Kafka partition count |

No code changes needed. Kafka consumer groups and Redis worker registration handle rebalancing automatically.

---

## Project Structure

```
├── scheduler.js          # Master election + job distribution logic
├── worker.js             # Job execution consumer
├── jobFunctions.js       # Registry of executable job functions
├── addJob.js             # Script to seed test jobs into MongoDB
├── kafka.js              # Kafka client setup and topic names
├── redis.js              # Redis client setup
├── database-connection.js
├── config.js             # Environment variable loading
├── models/
│   ├── Job.js            # Job definition schema (what + when)
│   └── JobSchedule.js    # Execution instance schema (status lifecycle)
└── docker-compose.yml    # Kafka (KRaft mode)
```
