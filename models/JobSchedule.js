const mongoose = require("mongoose");

// Represents a single upcoming or past execution of a recurring Job.
// A new JobSchedule is created after each execution to schedule the next run.
// This is the table the scheduler queries every cycle to find due jobs.
//
// Status lifecycle:
//   pending → (scheduler claims it) → processing → success
//                                               ↘ failed
const jobScheduleSchema = new mongoose.Schema({
  // Reference to the parent Job document (populated with .populate("job")).
  // Indexed for fast lookup by job ID.
  job: { type: mongoose.Schema.Types.ObjectId, ref: "Job", index: true },

  // The datetime this execution should fire.
  // The scheduler queries: { scheduledTime: { $lte: now }, status: "pending" }
  // Indexed for fast range queries on time.
  scheduledTime: { type: Date, index: true },

  // Current state of this execution attempt.
  // "pending"    — waiting to be picked up by a scheduler
  // "processing" — claimed by a scheduler, Kafka message sent
  // "success"    — worker executed the job function without error
  // "failed"     — worker threw an error, or scheduler failed to dispatch
  // Indexed because the scheduler always filters by status.
  status: { type: String, default: "pending", index: true },
});

const JobSchedule = mongoose.model("JobSchedule", jobScheduleSchema);

module.exports = JobSchedule;
