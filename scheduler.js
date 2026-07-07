// Scheduler process — elects a master, distributes due jobs via Kafka, and rescheduling.
// Start with: npm run start-scheduler
// Scale by running multiple instances; Redis master election ensures only one distributes at a time.
const cronParser = require("cron-parser");
const { connectToKafka, jobDistributionTopic, jobTopic } = require("./kafka");
require("./models/Job"); // Register the Job model so JobSchedule.populate("job") works
const JobSchedule = require("./models/JobSchedule");
const connectToRedis = require("./redis");
const connectToMongoDB = require("./database-connection");

// Unique identifier for this scheduler instance: hostname + PID.
// Used as the Redis lock value (so we can tell which instance is master)
// and as the worker registration key.
const workerId = `${require("os").hostname()}-${process.pid}`;

const run = async () => {
  const redis = await connectToRedis();
  await connectToMongoDB();

  // All scheduler instances share Kafka group "scheduler", so job_distribution
  // messages are load-balanced: each message goes to exactly one scheduler.
  const { producer, consumer } = connectToKafka("scheduler");

  // --- Worker Registration ---
  // Registers this scheduler in Redis so the master knows how many
  // instances exist when dividing jobs into pages.
  const registerWorker = async () => {
    await redis.sadd("registeredWorkers", workerId);
  };

  // Removes this scheduler from Redis on clean shutdown.
  // If the process crashes hard, the entry stays until manually cleaned.
  // See FUTURE_IMPROVEMENTS.md (Bug 4) for the heartbeat-based fix.
  const deregisterWorker = async () => {
    await redis.srem("registeredWorkers", workerId);
  };

  // --- Job Distribution (master only) ---
  // Reads the count of due pending jobs and the count of registered schedulers,
  // then sends one Kafka message per scheduler telling it which page of jobs to fetch.
  // This spreads the database query load evenly across all running instances.
  const distributeJobs = async () => {
    const totalWorkers = await redis.scard("registeredWorkers");
    const currentTime = new Date();

    const totalJobs = await JobSchedule.countDocuments({
      status: "pending",
      scheduledTime: { $lte: currentTime },
    });

    // Each scheduler will fetch at most `limit` jobs from its page.
    const limit = Math.ceil(totalJobs / totalWorkers);

    if (limit === 0) {
      return; // No due jobs right now — nothing to distribute
    }

    // Build pagination descriptors: one per registered worker.
    const offsets = [];
    for (let i = 1; i <= totalWorkers; i++) {
      offsets.push({ pageNumber: i, limit });
    }

    // Send all pagination messages to Kafka in one batch.
    // Each scheduler instance (consumer in "scheduler" group) receives one message.
    await producer.send({
      topic: jobDistributionTopic,
      messages: offsets.map((offset) => ({
        value: JSON.stringify(offset),
      })),
    });
  };

  // --- Master Election ---
  // Runs every 5 seconds. Uses a Redis distributed lock (SET NX EX) to elect
  // exactly one master among all running scheduler instances.
  //
  // SET schedulerLock <workerId> NX EX 5:
  //   NX = only set if the key does NOT exist (atomic test-and-set)
  //   EX 5 = key expires after 5 seconds (automatic failover if master crashes)
  //
  // The instance that wins the SET call becomes master and calls distributeJobs().
  // All others do nothing and wait for the next 5-second cycle.
  const becomeMaster = async () => {
    const lock = await redis.set("schedulerLock", workerId, "NX", "EX", 5);

    if (lock) {
      console.log("I am the master");
      await distributeJobs();
    } else {
      console.log("I am the slave");
    }

    // Schedule next election in 5 seconds (matches the lock TTL).
    setTimeout(becomeMaster, 5000);
  };

  // --- Kafka Consumer: job_distribution ---
  // Every scheduler instance (master and slaves alike) consumes from this topic.
  // The master sends N messages; Kafka distributes one message per scheduler.
  // Each scheduler fetches its assigned page of jobs and dispatches them individually.
  const setupKafkaConsumer = async () => {
    console.log("Consuming from topic:", jobDistributionTopic);
    await consumer.connect();
    await consumer.subscribe({ topic: jobDistributionTopic });
    console.log("Scheduler started");

    consumer.run({
      eachMessage: async ({ topic, partition, message }) => {
        // { pageNumber: number, limit: number }
        const pagination = JSON.parse(message.value);
        const currentTime = new Date();

        // Fetch this scheduler's assigned page of due pending jobs.
        // Sorted by scheduledTime so oldest overdue jobs are processed first.
        const jobExecs = await JobSchedule.find({
          status: "pending",
          scheduledTime: { $lte: currentTime },
        })
          .sort("scheduledTime")
          .skip((pagination.pageNumber - 1) * pagination.limit)
          .limit(pagination.limit)
          .populate("job"); // Load the parent Job document (cronExpression, functionName, payload)

        for (const jobExec of jobExecs) {
          // Atomically claim this job by flipping status from "pending" to "processing".
          // `status: "pending"` in the filter IS the concurrency guard: MongoDB applies
          // the update to a single matching document atomically, so only the first
          // scheduler to match "pending" transitions it — everyone else finds it already
          // "processing" and matches nothing.
          //
          // (Previously this filtered on `__v`, but updateOne with $set does not increment
          // Mongoose's __v, so that check never actually changed and gave no protection.)
          //
          // The claim happens BEFORE the try/finally on purpose: if we lose the race
          // and `continue`, we must NOT fall into the `finally` that reschedules the
          // job. Otherwise every scheduler that loses the race would still create a
          // next-run entry, doubling (then quadrupling) the schedules each cycle.
          const claimed = await JobSchedule.findOneAndUpdate(
            { _id: jobExec._id, status: "pending" },
            { status: "processing" }
          );

          if (!claimed) {
            // Another scheduler beat us to this job — skip it. We are not the owner,
            // so we do nothing further (the owning scheduler reschedules the next run).
            console.log(
              `Job ${jobExec._id} was already being processed by another worker`
            );
            continue;
          }

          // We now own this job. Dispatch it to a worker, then schedule its next run.
          // Only the owner reaches this try/finally, so exactly one next-run entry
          // is created per job cycle.
          try {
            // Build the Kafka message for the worker to execute.
            const kafkaMessage = {
              _id: jobExec._id,
              jobId: jobExec.job._id,
              functionName: jobExec.job.functionName,
              payload: jobExec.job.payload,
              scheduledTime: jobExec.scheduledTime,
            };

            console.log("Sending job:", kafkaMessage);

            // Send the job to the job_runner topic. A worker will pick it up and execute it.
            await producer.send({
              topic: jobTopic,
              messages: [{ value: JSON.stringify(kafkaMessage) }],
            });
          } catch (error) {
            // Something went wrong dispatching this job (Kafka error, DB error, etc.).
            // Mark it failed so it doesn't stay stuck in "processing".
            console.error(
              `Error processing job:" ${jobExec.job.id} - ${error.message}`
            );

            await JobSchedule.updateOne(
              { _id: jobExec._id },
              { status: "failed" }
            );
          } finally {
            // Schedule the NEXT occurrence of this job by calculating the next
            // datetime from the cron expression and saving a fresh "pending" entry.
            // Reached only by the scheduler that successfully claimed the job above,
            // so recurring jobs continue whether this run dispatched or errored,
            // without ever creating duplicate schedules.
            const interval = cronParser.parseExpression(
              jobExec.job.cronExpression
            );

            const nextRun = interval.next().toDate();

            const newJobExec = new JobSchedule({
              job: jobExec.job._id,
              scheduledTime: nextRun,
              status: "pending",
            });

            await newJobExec.save();
          }
        }
      },
    });
  };

  // --- Startup sequence ---
  await registerWorker();        // Tell Redis we exist
  await producer.connect();      // Connect Kafka producer before becomeMaster() sends messages
  await setupKafkaConsumer();    // Start consuming job_distribution messages
  becomeMaster();                // Start the master-election loop (runs every 5s)

  // --- Graceful shutdown ---
  process.on("SIGINT", async () => {
    console.log("SIGINT signal received.");
    await deregisterWorker(); // Remove from Redis so master doesn't distribute to us
    process.exit();
  });
  process.on("SIGTERM", async () => {
    console.log("SIGTERM signal received.");
    await deregisterWorker();
    process.exit();
  });
};

run();
