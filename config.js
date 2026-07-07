// Loads environment variables from .env and exports them as named constants.
// All other files import from here instead of reading process.env directly,
// so there is one place to change configuration and defaults are clearly visible.
require("dotenv").config();

module.exports = {
  // MongoDB connection string. Defaults to a local DB named "jobscheduler".
  MONGODB_URI:
    process.env.MONGODB_URI || "mongodb://localhost:27017/jobscheduler",

  // Kafka broker address (host:port). Defaults to a local Kafka instance.
  KAFKA_BROKER: process.env.KAFKA_BROKER || "localhost:9092",

  // Kafka SASL credentials (currently not wired up in kafka.js — future use).
  KAFKA_USER: process.env.KAFKA_USER || "admin",
  KAFKA_PASSWORD: process.env.KAFKA_PASSWORD || "admin",

  // Redis connection details. Defaults to a local Redis on the standard port.
  REDIS_HOST: process.env.REDIS_HOST || "localhost",
  REDIS_PORT: process.env.REDIS_PORT || 6379,
};
