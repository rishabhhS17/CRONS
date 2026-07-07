// Worker process — consumes job execution messages from Kafka and runs them.
// Start with: npm run start-worker
// Scale by running multiple instances; Kafka distributes messages across all of them.
// Workers are completely stateless — they don't talk to Redis and don't schedule anything.
const JobSchedule = require("./models/JobSchedule");
const jobFunctions = require("./jobFunctions");
const connectToMongoDB = require("./database-connection");
const connectToRedis = require("./redis");
const { connectToKafka, jobTopic } = require("./kafka");

// Unique identifier for this worker instance: hostname + PID.
// Used as the Redis registration key so the scheduler can count live workers.
const workerId = `${require("os").hostname()}-${process.pid}`;

const consumeAndRunJobs = async () => {
  // MongoDB is needed only to update JobSchedule status after execution.
  await connectToMongoDB();

  // Register this worker in the shared Redis set so the scheduler knows how many
  // workers exist. Previously only schedulers registered, so the count ignored the
  // actual workers entirely. See FUTURE_IMPROVEMENTS.md (Bug 3).
  const redis = await connectToRedis();
  const registerWorker = async () => {
    await redis.sadd("registeredWorkers", workerId);
  };
  // Removes this worker on clean shutdown. A hard crash leaves the entry behind
  // until manually cleaned — see FUTURE_IMPROVEMENTS.md (Bug 4) for the heartbeat fix.
  const deregisterWorker = async () => {
    await redis.srem("registeredWorkers", workerId);
  };
  await registerWorker();

  // All worker instances use the same Kafka group ID ("worker").
  // Kafka ensures each message is delivered to exactly ONE worker in the group.
  const { consumer } = connectToKafka("worker");
  await consumer.connect();

  console.log("Consuming from topic:", jobTopic);
  await consumer.subscribe({ topic: jobTopic });

  console.log("Worker started");

  // --- Graceful shutdown ---
  // Remove this worker from Redis so the scheduler stops counting it.
  process.on("SIGINT", async () => {
    console.log("SIGINT signal received.");
    await deregisterWorker();
    process.exit();
  });
  process.on("SIGTERM", async () => {
    console.log("SIGTERM signal received.");
    await deregisterWorker();
    process.exit();
  });

  consumer.run({
    // Called once per Kafka message received.
    eachMessage: async ({ topic, partition, message }) => {
      // Message payload: { _id, jobId, functionName, payload, scheduledTime }
      const job = JSON.parse(message.value);

      // Look up the function to run by name in the jobFunctions registry.
      const jobFunction = jobFunctions[job.functionName];

      // If no matching function exists, log and skip.
      // This happens if a job was created with a functionName that was later removed.
      if (!jobFunction) {
        console.error(`No function found for ${job.functionName}`);
        return;
      }

      try {
        // Execute the job function with the full job payload.
        await jobFunction(job);

        // Mark this execution as successfully completed in MongoDB.
        await JobSchedule.updateOne({ _id: job._id }, { status: "success" });
      } catch (error) {
        // The job function threw an error. Log it and mark as failed.
        // NOTE: No retry logic exists — the job stays failed permanently.
        // See FUTURE_IMPROVEMENTS.md for the planned retry mechanism.
        console.error(`Failed to run job ${job._id}:`, error);

        await JobSchedule.updateOne({ _id: job._id }, { status: "failed" });
      }
    },
  });
};

consumeAndRunJobs();
