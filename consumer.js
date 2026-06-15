// consumer.js
require('dotenv').config();
const { Kafka } = require('kafkajs');
const pool = require('./db');

const kafka = new Kafka({
  clientId: 'tp9-consumer',
  brokers: [process.env.KAFKA_BROKER || 'localhost:9092'],
});

const consumer = kafka.consumer({ groupId: 'test-group' });
const topic = process.env.KAFKA_TOPIC || 'test-topic';

// Fonction pour insérer un message dans PostgreSQL
const saveMessage = async ({ topic, partition, offset, key, payload }) => {
  const query = `
    INSERT INTO kafka_messages (topic, partition, "offset", key, payload)
    VALUES ($1, $2, $3, $4, $5)
    RETURNING id
  `;
  const values = [topic, partition, offset, key, payload];

  try {
    const result = await pool.query(query, values);
    console.log(` Message sauvegardé en base — id: ${result.rows[0].id}`);
  } catch (err) {
    console.error(' Erreur insertion PostgreSQL :', err.message);
  }
};

const run = async () => {
  await consumer.connect();
  console.log(' Consommateur connecté.');

  await consumer.subscribe({ topic, fromBeginning: true });
  console.log(` Abonné au topic : ${topic}`);

  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      const rawValue = message.value?.toString();
      const key      = message.key?.toString();
      const offset   = message.offset;

      console.log(' Message reçu :', {
        topic,
        partition,
        offset,
        key,
        value: rawValue,
      });

      // Parser le JSON
      let payload = null;
      try {
        payload = JSON.parse(rawValue);
      } catch (e) {
        console.warn(' Impossible de parser le JSON :', rawValue);
        payload = { raw: rawValue };
      }

      // Sauvegarder en base
      await saveMessage({ topic, partition, offset, key, payload });
    },
  });
};

// Graceful shutdown
process.on('SIGINT', async () => {
  console.log('\n Arrêt du consommateur...');
  await consumer.disconnect();
  await pool.end();
  process.exit(0);
});

run().catch(console.error);