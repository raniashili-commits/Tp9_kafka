require('dotenv').config();
const { Kafka } = require('kafkajs');
const mongoose  = require('mongoose');

const messageSchema = new mongoose.Schema({
  topic:     String,
  partition: Number,
  offset:    String,
  key:       String,
  payload:   mongoose.Schema.Types.Mixed,
  createdAt: { type: Date, default: Date.now },
});
const Message = mongoose.model('Message', messageSchema);

const kafka = new Kafka({
  clientId: 'tp9-consumer',
  brokers:  [process.env.KAFKA_BROKER || 'localhost:9092'],
});
const consumer = kafka.consumer({ groupId: 'test-group-2' });
const topic    = process.env.KAFKA_TOPIC || 'test-topic';

const run = async () => {
  try {
    await mongoose.connect('mongodb://127.0.0.1:27017/tp9db');
    console.log('MongoDB connecté');
  } catch (err) {
    console.error('Erreur MongoDB:', err.message);
    process.exit(1);
  }

  await consumer.connect();
  await consumer.subscribe({ topic, fromBeginning: true });

  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      const key    = message.key?.toString();
      const rawVal = message.value?.toString();
      let   payload;
      try   { payload = JSON.parse(rawVal); }
      catch { payload = { raw: rawVal }; }

      await Message.create({ topic, partition, offset: message.offset, key, payload });
      console.log('[consumer] sauvegardé →', { topic, partition, offset: message.offset });
    },
  });
};

run().catch(console.error);