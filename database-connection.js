const mongoose = require("mongoose");
const config = require("./config");

// Opens a connection to MongoDB using the URI from config.
// Called once at startup in both scheduler.js and worker.js.
// Returns a promise — callers should await this before querying any models.
const connectToMongoDB = async () => {
  await mongoose.connect(config.MONGODB_URI);
};

module.exports = connectToMongoDB;
