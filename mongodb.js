const mongoose = require("mongoose");
require("dotenv").config();

const localConnection = mongoose.createConnection(process.env.MONGO_URI);

// logs
localConnection.on("connected", () => {
  console.log("✅ Mongo connected:", localConnection.name);
});

localConnection.on("error", (err) => {
  console.error("❌  Mongo error:", err);
});

localConnection.on("disconnected", () => {
  console.warn("⚠️  Mongo disconnected");
});

module.exports = localConnection;