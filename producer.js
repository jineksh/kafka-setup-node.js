import { Kafka } from 'kafkajs';


const kafkaClient = new Kafka({
    clientId: 'my-app',
    brokers: ['localhost:9092'],
});

const producer = kafkaClient.producer();

async function run() {
    try {

        await producer.connect();

        await producer.send({
            topic: 'test-topic',
            messages: [
                { value: 'Hello KafkaJS user!' },
            ],
        });

        console.log('Message sent successfully!');
    } catch (error) {
        console.error('Failed to send message:', error);
    } finally {

        await producer.disconnect();
    }
}

run();