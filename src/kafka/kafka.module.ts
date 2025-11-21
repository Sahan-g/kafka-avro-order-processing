import { Module } from '@nestjs/common';
import { OrderConsumerService } from './order-consumer/order-consumer.service';
import { OrderProducerService } from './order-producer/order-producer.service';

@Module({
  providers: [OrderConsumerService, OrderProducerService],
  exports: [OrderProducerService],
})
export class KafkaModule {}
