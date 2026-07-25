import { Kafka } from 'kafkajs'; // Destructure named export

const kafkaClient = new Kafka({
    clientId: 'my-app',
    brokers: ['localhost:9092']
});

const consumer = kafkaClient.consumer({ groupId: 'test-group' });

async function runConsumer() {
    try {
        await consumer.connect();
        console.log('Consumer connected successfully.');

        await consumer.subscribe({ topic: 'test-topic', fromBeginning: true });

        await consumer.run({
            eachMessage: async ({ topic, partition, message }) => {
                console.log({
                    partition,
                    offset: message.offset,
                    value: message.value.toString(),
                });
            },
        });
    } catch (error) {
        console.error('Error running consumer:', error);
    }
}

// Graceful shutdown on process termination (Ctrl+C / SIGTERM)
const errorTypes = ['unhandledRejection', 'uncaughtException'];
const signalTraps = ['SIGINT', 'SIGTERM'];

errorTypes.forEach(type => {
    process.on(type, async (e) => {
        try {
            console.log(`process.on ${type}`);
            console.error(e);
            await consumer.disconnect();
            process.exit(0);
        } catch (_) {
            process.exit(1);
        }
    });
});

signalTraps.forEach(type => {
    process.once(type, async () => {
        try {
            await consumer.disconnect();
        } finally {
            process.exit(0);
        }
    });
});

runConsumer();