'use strict';
/**
 * One footprint run: a producer and a consumer in one process, idle and then
 * under load, through the driver named in FOOTPRINT_CLIENT. Spawned by
 * measure.mjs, which samples the process from outside; this side reports only
 * what the process can see of itself. Local-only: it needs a broker
 * (FOOTPRINT_BROKERS, default 127.0.0.1:19094) and the client installed.
 */
const { performance } = require('node:perf_hooks');
const { randomUUID } = require('node:crypto');

const client = process.env.FOOTPRINT_CLIENT;
const brokers = (process.env.FOOTPRINT_BROKERS ?? '127.0.0.1:19094').split(',');
const records = Number(process.env.FOOTPRINT_RECORDS ?? 100_000);
const recordBytes = Number(process.env.FOOTPRINT_RECORD_BYTES ?? 512);
const idleMs = Number(process.env.FOOTPRINT_IDLE_MS ?? 15_000);
const batchSize = 500;
const topic = `footprint.${client}.${randomUUID().slice(0, 8)}`;

function report(event, extra = {}) {
  process.stdout.write(`\nFOOTPRINT ${JSON.stringify({ event, at: performance.now(), ...extra })}\n`);
}

/** The three clients behind one shape: connect, send a batch, consume, close. */
function openClient() {
  const loadStart = performance.now();
  if (client === 'kafkajs') {
    const { Kafka, logLevel } = require('kafkajs');
    const loadMs = performance.now() - loadStart;
    const kafka = new Kafka({ clientId: 'footprint', brokers, logLevel: logLevel.NOTHING });
    return { loadMs, kafka: kafkajsShape(kafka) };
  }
  const { createConfluentDriver } = require('../../packages/kafka/dist/driver');
  const { createPlatformaticDriver } = require('../../packages/kafka/dist/platformatic');
  const factory = client === 'confluent' ? createConfluentDriver : createPlatformaticDriver;
  const driver = factory({ brokers, clientId: 'footprint' }, {});
  const loadMs = performance.now() - loadStart;
  return { loadMs, kafka: driverShape(driver) };
}

function driverShape(driver) {
  return {
    producer: driver.createProducer(),
    consumer: groupId => driver.createConsumer({ groupId, fromBeginning: true }),
    admin: () => driver.createAdmin(),
  };
}

function kafkajsShape(kafka) {
  return {
    producer: kafka.producer(),
    consumer: groupId => {
      const consumer = kafka.consumer({ groupId });
      return {
        connect: () => consumer.connect(),
        subscribe: ({ topics }) => consumer.subscribe({ topics, fromBeginning: true }),
        run: config => consumer.run(config),
        disconnect: () => consumer.disconnect(),
      };
    },
    admin: () => kafka.admin(),
  };
}

async function main() {
  const { loadMs, kafka } = openClient();
  report('loaded', { loadMs });

  // The topic is created with Confluent's client in measure.mjs, so every run
  // starts from the same broker state.
  const { producer } = kafka;
  await producer.connect();
  const consumer = kafka.consumer(`${topic}.group`);
  await consumer.connect();
  await consumer.subscribe({ topics: [process.env.FOOTPRINT_TOPIC] });

  let consumed = 0;
  let allConsumed;
  const done = new Promise(resolve => {
    allConsumed = resolve;
  });
  await consumer.run({
    partitionsConsumedConcurrently: 3,
    eachMessage: async () => {
      consumed += 1;
      if (consumed === records) {
        allConsumed();
      }
    },
  });

  report('idle-start');
  await new Promise(resolve => setTimeout(resolve, idleMs));
  report('idle-end');

  const value = Buffer.alloc(recordBytes, 'x');
  const loadStart = performance.now();
  const cpuStart = process.cpuUsage();
  for (let sent = 0; sent < records; sent += batchSize) {
    const messages = Array.from({ length: Math.min(batchSize, records - sent) }, (_, i) => ({
      key: String(sent + i),
      value,
    }));
    await producer.sendBatch({ topicMessages: [{ topic: process.env.FOOTPRINT_TOPIC, messages }] });
  }
  report('produced', { ms: performance.now() - loadStart });
  await done;
  const cpu = process.cpuUsage(cpuStart);
  report('consumed', {
    ms: performance.now() - loadStart,
    cpuUserMs: cpu.user / 1000,
    cpuSystemMs: cpu.system / 1000,
    maxRssKb: process.resourceUsage().maxRSS,
  });

  await consumer.disconnect();
  await producer.disconnect();
  report('closed');
}

main().then(
  () => process.exit(0),
  error => {
    report('failed', { error: String(error?.stack ?? error) });
    process.exit(1);
  },
);
