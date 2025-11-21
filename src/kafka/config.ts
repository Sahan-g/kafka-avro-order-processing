export const KAFKA_BROKERS=  (process.env.KAFKA_BROKERS || 'localhost:19092').split(',');

export const ORDERS_TOPIC= 'orders';
export const DLQ_TOPIC= 'orders-dlq';

export const CONSUMER_GROUP_ID= process.env.CONSUMER_GROUP_ID || 'orders-consumer-group';

export const ORDER_PRODUCER_INTERVAL_MS= parseInt(process.env.ORDER_PRODUCER_INTERVAL_MS || "1000", 10);

export const MAX_RETRIES= 3;
export const RETRY_DELAY_MS= 2000;