import { Test, TestingModule } from '@nestjs/testing';
import { OrderProducerService } from './order-producer.service';

describe('OrderProducerService', () => {
  let service: OrderProducerService;

  beforeEach(async () => {
    const module: TestingModule = await Test.createTestingModule({
      providers: [OrderProducerService],
    }).compile();

    service = module.get<OrderProducerService>(OrderProducerService);
  });

  it('should be defined', () => {
    expect(service).toBeDefined();
  });
});
