const { Kafka } = require("kafkajs");
const { KAFKA_BROKER, KAFKA_USER } = require("./config");

// Creates and returns a Kafka producer and consumer bound to the given clientId.
// Called once per process:
//   - scheduler.js calls connectToKafka("scheduler")
//   - worker.js calls connectToKafka("worker")
//
// The clientId is also used as the Kafka consumer group ID.
// All scheduler instances share the "scheduler" group, so job_distribution
// messages are load-balanced across them (each message goes to one scheduler).
// All worker instances share the "worker" group, so job_runner messages are
// load-balanced across them (each job goes to one worker).
exports.connectToKafka = (clientId) => {
  const kafka = new Kafka({
    clientId,
    brokers: [KAFKA_BROKER],
  });

  // Producer: used by the scheduler to publish messages to Kafka topics.
  const producer = kafka.producer();

  // Consumer: used to receive messages from Kafka topics.
  // groupId ensures Kafka tracks this consumer's offset independently from others.
  const consumer = kafka.consumer({
    groupId: clientId,
  });

  return { producer, consumer };
};

// Topic the master scheduler sends distribution commands to.
// Message format: { pageNumber: number, limit: number }
// Each scheduler instance consumes one of these and fetches its page of jobs.
exports.jobTopic = "job_runner";

// Topic schedulers send individual job execution requests to.
// Message format: { _id, jobId, functionName, payload, scheduledTime }
// Worker instances consume these and run the actual job functions.
exports.jobDistributionTopic = "job_distribution";
