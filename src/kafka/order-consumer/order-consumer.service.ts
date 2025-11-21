import { Injectable, Logger } from '@nestjs/common';
import { Consumer, Kafka, Producer } from 'kafkajs';
import { DLQ_TOPIC, KAFKA_BROKERS, MAX_RETRIES, RETRY_DELAY_MS } from '../config';
import { decodedOrder, Order } from '../order.avro';

@Injectable()
export class OrderConsumerService {
    private readonly logger = new Logger(OrderConsumerService.name);

    private kafka: Kafka;
    private consumer: Consumer;
    private dlqProducer: Producer;

    private price = 0;
    private count = 0;

    constructor() {
        this.kafka = new Kafka({
            clientId: 'order-consumer',
            brokers: KAFKA_BROKERS
        })

        this.consumer = this.kafka.consumer({ groupId: 'order-consumer-group' })
        this.dlqProducer = this.kafka.producer();
    }

    async onModuleInit() {
        await this.consumer.connect();
        await this.dlqProducer.connect();

        this.logger.log('Order consumer and dlq producer connected to kafka');
        await this.consumer.subscribe({ topic: 'orders', fromBeginning: true });

        await this.consumer.run({
            eachMessage: async ({ topic, partition, message }) => {
                if (!message.value) {
                    this.logger.log('Received message with empty value, skipping');
                    return;
                }
                try {
                    const order = decodedOrder(Buffer.from(message.value));
                    await this.handleMessageWithReqtry(order, { topic, partition, offset: message.offset });
                }
                catch (error) {
                    this.logger.error('Failed to decode or process order message: ' + (error as Error).message);
                }
            }
        })
    }

    async onModuleDestroy() {
        await this.consumer.disconnect();
        await this.dlqProducer.disconnect();
        this.logger.log('Order consumer and dlq producer disconnected from kafka');
    }

    private async procesOrder(order: Order): Promise<void> {
        if (order.product == 'fail') {
            throw new Error('Simulated processing failure for order id ' + order.orderId);
        }

        this.price += order.price;
        this.count += 1;

        const avg = this.price / this.count;
        this.logger.log(`Processed order id ${order.orderId}. New Price: ${order.price} New average price: ${avg.toFixed(2)}`);

    }

    private async handleMessageWithReqtry(
        order: Order,
        meta: { topic: string, partition: number, offset: string }
    ) {
        let attempts = 0;
        let lastError: Error | null = null;

        while (attempts < MAX_RETRIES) {
            attempts++;
            try {
                await this.procesOrder(order);
                return;
            } catch (error) {
                lastError = error as Error;
                this.logger.warn(`Error processing order id ${order.orderId} on attempt ${attempts}/${MAX_RETRIES}: ${lastError.message}`);
                if (attempts < MAX_RETRIES) {
                    await this.sleep(RETRY_DELAY_MS * attempts);
                }
            }
        }
        this.logger.error(`Failed to process order id ${order.orderId} after ${MAX_RETRIES} attempts. Sending to DLQ.`);

        const dlqPayload = {
            order,
            error: lastError ? lastError.message : 'Unknown error',
            retries: MAX_RETRIES,
            originalTopic: meta.topic,
            originalPartition: meta.partition,
            originalOffset: meta.offset,
            timestamp: new Date().toISOString()
        }

        await this.dlqProducer.send({
            topic: DLQ_TOPIC,
            messages: [
                {
                    key: order.orderId.toString(),
                    value: Buffer.from(JSON.stringify(dlqPayload), 'utf-8')
                }
            ]
        })
    }


    private sleep(ms: number): Promise<void> {
        return new Promise((resolve) => setTimeout(resolve, ms));
    }


}
