// Registry of all executable job functions.
// When a worker receives a job from Kafka, it looks up job.functionName here.
// To add a new type of job, add a new key to this object.
// The function receives the full Kafka message payload:
//   { _id, jobId, functionName, payload, scheduledTime }
const jobs = {
  // Logs the job's payload message and a timestamp to the console.
  // Used as a demo/test job to verify the system is working end-to-end.
  printMessage: (data) => {
    console.log({ ...data, runAt: new Date().toISOString() });
    console.log("*".repeat(20));
  },

  // Add more job functions here. Example:
  // sendEmail: async (data) => { ... },
  // generateReport: async (data) => { ... },
};

module.exports = jobs;
