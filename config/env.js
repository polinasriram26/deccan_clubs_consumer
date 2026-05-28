require("dotenv").config();

module.exports = {
  PORT: process.env.PORT || 3000,

  // Kafka
  KAFKA_CLIENT_ID: process.env.KAFKA_CLIENT_ID || "social-app",
  KAFKA_BROKERS: process.env.KAFKA_BROKERS
    ? process.env.KAFKA_BROKERS.split(",")
    : ["localhost:9092"],

  // MySQL
  MYSQL_HOST: process.env.MYSQL_HOST || "localhost",
  MYSQL_USER: process.env.MYSQL_USER || "root",
  MYSQL_PASSWORD: process.env.MYSQL_PASSWORD || "",
  MYSQL_DB: process.env.MYSQL_DB || "social_app",

  // Mongo
  MONGO_URI:
    process.env.MONGO_URI || "mongodb://127.0.0.1:27017/social_app",
};