import { Injectable, Logger } from '@nestjs/common';
import { Kafka, Producer } from 'kafkajs';
import { KAFKA_BROKERS, ORDER_PRODUCER_INTERVAL_MS, ORDERS_TOPIC } from '../config';
import { encodedOrder, Order } from '../order.avro';

@Injectable()
export class OrderProducerService {
    private readonly logger = new Logger(OrderProducerService.name);

    private kafka: Kafka;
    private producer : Producer;
    private intervalId: NodeJS.Timeout;
    private counter = 1;

    constructor(){
        this.kafka= new Kafka({
            clientId: 'order-producer',
            brokers: KAFKA_BROKERS
        })
        this.producer= this.kafka.producer();
    }

    async onModuleInit(){
        await this.producer.connect();
        this.startProducing();
        this.logger.log("order-producer connected to kafka broker")
    }

    async onModuleDestroy(){
        if(this.intervalId){
            clearInterval(this.intervalId);
        }
        await this.producer.disconnect();
        this.logger.log("Order-producer disconnected from kafka broker");
    }

    private startProducing(){
        const products = ['Laptop', 'Mobile', 'Tablet', 'Monitor', 'Keyboard','fail'];

        this.intervalId= setInterval(async()=>{
            const order: Order= {
                orderId: this.counter.toString(),
                product: products[Math.floor(Math.random()* products.length)],
                price: parseFloat((Math.random()*1000).toFixed(2))
            }

            const payload= encodedOrder(order);
            try{
                await  this.producer.send({
                    topic: ORDERS_TOPIC,
                    messages:[
                        {
                            key: order.orderId.toString(),
                            value: payload,
                        },
                    ]
                })
                this.logger.log(`produced order: ${JSON.stringify(order)}`);
                this.counter++;
            }catch (error){
                this.logger.error(`Failed to produce order: ${error.message}`, error.stack);
            }
        }, ORDER_PRODUCER_INTERVAL_MS)
    }


}
