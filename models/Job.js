const mongoose = require("mongoose");

// Represents a recurring job definition.
// A Job is created once and lives forever — it describes WHAT runs and WHEN.
// The actual execution instances are tracked in the JobSchedule collection.
const jobSchema = new mongoose.Schema({
  // Standard cron expression (5 fields: minute hour day month weekday).
  // Example: "*/5 * * * *" = every 5 minutes, "0 9 * * 1" = every Monday 9am.
  cronExpression: String,

  // Key into the jobFunctions.js registry. Must match exactly.
  // If the worker can't find this name in the registry, it skips the job.
  functionName: String,

  // Arbitrary data passed to the job function at execution time.
  // Can be any valid JavaScript value: object, string, number, array, etc.
  payload: mongoose.Schema.Types.Mixed,
});

const Job = mongoose.model("Job", jobSchema);

module.exports = Job;
