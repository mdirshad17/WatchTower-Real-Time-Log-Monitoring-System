const faker = require("@faker-js/faker");
const { Kafka } = require("kafkajs");

const kafka = new Kafka({
  clientId: "log-generator",
  brokers: ["localhost:9092"],
});

const producer = kafka.producer();
const levels = ["info", "warn", "error"];
const services = ["auth", "payment", "notification", "user", "order"];

function generateLog() {
  return {
    timestamp: new Date().toISOString(),
    level: levels[Math.floor(Math.random() * levels.length)],
    service: services[Math.floor(Math.random() * services.length)],
    message: faker.hacker.sentence(),
  };
}

const produce=async () => {
  await producer.connect();
  console.log("Producer connected");

  setInterval(async () => {
    const log = generateLog();
    try {
      await producer.send({
        topic: "logs",
        messages: [{ value: JSON.stringify(log) }],
      });
      console.log(`Sent log: ${JSON.stringify(log)}`);
    } catch (error) {
      console.error("Error sending log:", error);
    }
  }, 1000);
}
produce().catch(console.error);