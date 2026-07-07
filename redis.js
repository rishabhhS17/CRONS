const Redis = require("ioredis");
const config = require("./config");

// Creates a single ioredis client configured from environment variables.
// ioredis automatically reconnects if the connection drops.
const redis = new Redis({
  host: config.REDIS_HOST,
  port: config.REDIS_PORT,
});

// Returns the shared Redis client.
// The scheduler uses this client for two things:
//   1. Master election: SET schedulerLock <id> NX EX 5
//   2. Worker registration: SADD / SREM registeredWorkers <id>
const connectToRedis = async () => {
  return redis;
};

module.exports = connectToRedis;
