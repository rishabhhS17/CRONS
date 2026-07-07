// One-shot script to seed test jobs into MongoDB.
// Run with: node addJob.js
// Safe to run multiple times — each run creates additional Job + JobSchedule pairs.
const cronParser = require("cron-parser");

const Job = require("./models/Job");
const JobExecution = require("./models/JobSchedule");
const connectToMongoDB = require("./database-connection");
const jobs = require("./jobFunctions");

// Creates a new recurring Job and its first scheduled execution.
// cronExpression — standard 5-field cron string (e.g. "*/5 * * * *")
// functionName   — must match a key in jobFunctions.js
// payload        — arbitrary data passed to the function at execution time
// Returns [savedJob, firstJobExecution]
const createNewJob = async (cronExpression, functionName, payload) => {
  // Persist the job definition
  const job = new Job({
    cronExpression,
    functionName,
    payload,
  });

  const savedJob = await job.save();

  // Calculate when this job should first fire based on the cron expression.
  // .next() returns the very next occurrence from the current moment.
  const nextExecution = cronParser
    .parseExpression(cronExpression)
    .next()
    .toDate();

  // Create the first execution entry — the scheduler will pick this up
  // on its next cycle when scheduledTime <= now.
  const jobExecution = new JobExecution({
    job: savedJob._id,
    scheduledTime: nextExecution,
    status: "pending",
  });

  await jobExecution.save();

  return [savedJob, jobExecution];
};

// Seeds two test jobs and exits.
(async () => {
  await connectToMongoDB();

  // Job 1: fires every 5 minutes
  const fiveMin = await createNewJob("*/5 * * * *", jobs.printMessage.name, {
    message: "Five minutes have passed!",
  });

  // Job 2: fires every 1 minute
  const newJob = await createNewJob("*/1 * * * *", jobs.printMessage.name, {
    message: "Hello World, in one minute!",
  });

  console.log("Job Created:", newJob);
  console.log("Job Created:", fiveMin);

  process.exit(0);
})();
