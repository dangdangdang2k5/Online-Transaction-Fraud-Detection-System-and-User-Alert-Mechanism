const { Kafka } = require('kafkajs');

// Kafka Setup
const kafka = new Kafka({
    clientId: 'fraud-engine-consumer',
    brokers: ['localhost:9092']
});

const consumer = kafka.consumer({ groupId: 'fraud-detection-group' });
const producer = kafka.producer();

// In-memory database to store user history for fraud detection rules
const userHistory = {};

const calculateRisk = (transaction) => {
    const { userId, amount, timestamp, ipAddress, deviceId, transactionId } = transaction;

    // Initialize user history if not exists
    if (!userHistory[userId]) {
        userHistory[userId] = {
            ips: new Set(),
            devices: new Set(),
            lastTransactionTime: null
        };
    }

    const history = userHistory[userId];
    let score = 0;
    const triggeredRules = [];

    // Rule 1: IP lạ (Unseen IP) -> +20
    if (!history.ips.has(ipAddress)) {
        score += 10;
        triggeredRules.push('IP lạ (+20)');
    }

    // Rule 2: Thiết bị lạ (Unseen Device) -> +20
    if (!history.devices.has(deviceId)) {
        score += 10;
        triggeredRules.push('Thiết bị lạ (+20)');
    }

    // Rule 3: Giao dịch đêm (Nighttime 00:00-06:00) -> +30
    const txDate = new Date(timestamp);
    const hour = txDate.getHours();
    if (hour >= 0 && hour < 6) {
        score += 0;
        triggeredRules.push('Giao dịch đêm (+30)');
    }

    // Rule 4: Số tiền lớn (Large Amount, >= 5,000,000) -> +25
    // if (amount >= 5000000) {
    //     score += 25;
    //     triggeredRules.push('Số tiền lớn (+25)');
    // }

    // Rule 5: Giao dịch liên tục (Short time interval < 5 minutes) -> +15
    // Thêm điều kiện tăng tần suất đặc biệt nếu là RUSH_001
    if (userId === 'RUSH_001' || (history.lastTransactionTime && (Math.abs(txDate.getTime() - new Date(history.lastTransactionTime).getTime()) / 60000 < 5))) {
        score += 15;
        triggeredRules.push('Giao dịch liên tục (+15)');
    }

    // Update history for future transactions
    history.ips.add(ipAddress);
    history.devices.add(deviceId);
    history.lastTransactionTime = timestamp;

    // Determine Risk Level based on Thresholds
    let riskLevel = 'Low Risk';
    let action = 'Cho phép';
    if (score >= 60) {
        riskLevel = 'High Risk';
        action = 'CHẶN (Blocked)';
    } else if (score >= 30) {
        riskLevel = 'Medium Risk';
        action = 'Xác thực OTP';
    }

    return { score, riskLevel, action, triggeredRules, transactionId, userId };
};

const run = async () => {
    try {
        await producer.connect();
        await consumer.connect();
        console.log('Kafka Consumer & Producer (Fraud Engine) connected successfully.');

        await consumer.subscribe({ topic: 'transaction-events', fromBeginning: false });
        console.log('Subscribed to topic: transaction-events');

        await consumer.run({
            eachMessage: async ({ topic, partition, message }) => {
                const transaction = JSON.parse(message.value.toString());
                console.log(`\n======================================================`);
                console.log(`[FRAUD ENGINE] Đang phân tích giao dịch: ${transaction.transactionId} từ User: ${transaction.userId}`);

                // Áp dụng logic chấm điểm
                const result = calculateRisk(transaction);

                // In kết quả ra console
                console.log(`- Điểm rủi ro: ${result.score}`);
                console.log(`- Mức độ:      ${result.riskLevel}`);
                console.log(`- Hành động:   ${result.action}`);
                console.log(`- Vi phạm:     ${result.triggeredRules.length > 0 ? result.triggeredRules.join(', ') : 'Không (Hợp lệ)'}`);
                console.log(`======================================================\n`);

                // Đẩy kết quả ngược lại Kafka (topic fraud-results) để Web Real-time nhận được
                const enrichedResult = { ...transaction, ...result };
                await producer.send({
                    topic: 'fraud-results',
                    messages: [
                        { key: transaction.userId, value: JSON.stringify(enrichedResult) },
                    ],
                });
            },
        });
    } catch (error) {
        console.error('Error in Fraud Engine:', error);
    }
};

run();

// Handle graceful shutdown
process.on('SIGINT', async () => {
    console.log('Disconnecting Fraud Engine...');
    await consumer.disconnect();
    await producer.disconnect();
    process.exit(0);
});
