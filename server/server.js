import express from 'express';
import http from 'http';
import { Server } from 'socket.io';
import { Kafka } from 'kafkajs';
import cors from 'cors';

const app = express();
app.use(cors());

const server = http.createServer(app);
const io = new Server(server, {
  cors: {
    origin: '*', // Allow all origins for basic setup
    methods: ['GET', 'POST']
  }
});

const kafka = new Kafka({
  clientId: 'stock-consumer',
  brokers: ['localhost:9092']
});

const consumer = kafka.consumer({ groupId: 'stock-group' });

const run = async () => {
  await consumer.connect();
  console.log('Consumer connected to Kafka');
  
  await consumer.subscribe({ topic: 'stock-prices', fromBeginning: false });

  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      const stockData = JSON.parse(message.value.toString());
      // Broadcast the data to all connected clients
      io.emit('stock-update', stockData);
      console.log('Broadcasted updated stocks to clients');
    },
  });
};

io.on('connection', (socket) => {
  console.log('New client connected: ' + socket.id);
  
  socket.on('disconnect', () => {
    console.log('Client disconnected: ' + socket.id);
  });
});

server.listen(4000, () => {
  console.log('Server is running on port 4000');
  run().catch(console.error);
});
