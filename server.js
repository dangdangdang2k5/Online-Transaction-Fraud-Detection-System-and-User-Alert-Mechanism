const express = require('express');
const path = require('path');
const { Kafka } = require('kafkajs');

const app = express();
const PORT = 5000;

// Middleware to parse JSON bodies
app.use(express.json());
// Serve static files
app.use(express.static(__dirname));

// Kafka Setup
const kafka = new Kafka({
  clientId: 'fraud-detection-api',
  brokers: ['localhost:9092']
});

const admin = kafka.admin();
const producer = kafka.producer();
const consumer = kafka.consumer({ groupId: 'api-server-group' });

// In-memory array to store recent transactions for dashboard
const recentTransactions = [];
const sseClients = new Set();

// Connect Producer and ensure topic exists
const initKafka = async () => {
    try {
        await admin.connect();
        const topics = await admin.listTopics();
        const topicsToCreate = [];
        if (!topics.includes('transaction-events')) {
            topicsToCreate.push({ topic: 'transaction-events', numPartitions: 1 });
        }
        if (!topics.includes('fraud-results')) {
            topicsToCreate.push({ topic: 'fraud-results', numPartitions: 1 });
        }
        if (topicsToCreate.length > 0) {
            await admin.createTopics({ topics: topicsToCreate });
            console.log(`Created topics: ${topicsToCreate.map(t => t.topic).join(', ')}`);
        }
        await admin.disconnect();

        await producer.connect();
        await consumer.connect();
        
        // Listen to results from fraud engine
        await consumer.subscribe({ topic: 'fraud-results', fromBeginning: false });
        consumer.run({
            eachMessage: async ({ message }) => {
                const result = JSON.parse(message.value.toString());
                // Save to history (keep last 50)
                recentTransactions.unshift(result);
                if (recentTransactions.length > 50) recentTransactions.pop();
                
                // Broadcast via SSE
                const ssePayload = `data: ${JSON.stringify(result)}\n\n`;
                for (let client of sseClients) {
                    client.write(ssePayload);
                }
            }
        });
        
        console.log('Kafka Producer & Consumer connected successfully.');
    } catch (error) {
        console.error('Error connecting Kafka Producer:', error);
    }
};
initKafka();

// Root route to serve the frontend interface
app.get('/', (req, res) => {
    res.sendFile(path.join(__dirname, 'index.html'));
});

// Get history API
app.get('/api/v1/history', (req, res) => {
    res.json(recentTransactions);
});

// SSE Stream API
app.get('/api/v1/stream', (req, res) => {
    res.setHeader('Content-Type', 'text/event-stream');
    res.setHeader('Cache-Control', 'no-cache');
    res.setHeader('Connection', 'keep-alive');
    res.flushHeaders();

    sseClients.add(res);

    req.on('close', () => {
        sseClients.delete(res);
    });
});

// REST API for transaction fraud check
app.post('/api/v1/transactions', async (req, res) => {
    const { userId, amount, timestamp, ipAddress, deviceId } = req.body;

    // Validate inputs
    if (!userId || amount === undefined || !timestamp || !ipAddress || !deviceId) {
        return res.status(400).json({ error: 'Missing required fields' });
    }

    const transactionId = `TXN_${Date.now()}`;
    const transactionPayload = {
        transactionId,
        userId,
        amount: parseFloat(amount),
        timestamp,
        ipAddress,
        deviceId
    };

    try {
        // Send to Kafka topic 'transaction-events'
        await producer.send({
            topic: 'transaction-events',
            messages: [
                { key: userId, value: JSON.stringify(transactionPayload) },
            ],
        });

        console.log(`[API] Đã gửi giao dịch ${transactionId} vào Kafka.`);

        // Return immediately to frontend (Asynchronous behavior)
        res.status(202).json({
            transactionId,
            status: "Processing",
            message: "Giao dịch đã được đưa vào hàng đợi Kafka để xử lý bất đồng bộ."
        });
    } catch (error) {
        console.error("Error sending message to Kafka:", error);
        res.status(500).json({ error: 'Internal Server Error while queueing transaction', details: error.toString() });
    }
});

// Handle graceful shutdown
process.on('SIGINT', async () => {
    console.log('Disconnecting Producer & Consumer...');
    await producer.disconnect();
    await consumer.disconnect();
    process.exit(0);
});

app.listen(PORT, () => {
    console.log(`API Server (Producer) is running at http://localhost:${PORT}`);
});
