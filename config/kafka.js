const { Kafka } = require("kafkajs");
const env = require("./env");

const kafka = new Kafka({
  clientId: env.KAFKA_CLIENT_ID,
  brokers: env.KAFKA_BROKERS,
  retry: {
    initialRetryTime: 300,
    retries: 10,
  },
});

let producer;

const getProducer = async () => {
  if (!producer) {
    producer = kafka.producer({
      allowAutoTopicCreation: true,
    });

    await producer.connect();
    console.log("✅ Kafka Producer Connected");
  }
  return producer;
};

const createConsumer = async (groupId) => {
  const consumer = kafka.consumer({ groupId });

  await consumer.connect();
  console.log(`✅ Consumer Connected: ${groupId}`);

  return consumer;
};

module.exports = {
  kafka,
  getProducer,
  createConsumer,
};