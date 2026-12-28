package com.hmdp.mq;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.hmdp.config.KafkaConfig;
import com.hmdp.entity.VoucherOrder;
import com.hmdp.service.IVoucherOrderService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

/**
 * 秒杀订单消费者：消费 Kafka 消息并异步落库。
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class KafkaOrderConsumer {

    private final ObjectMapper objectMapper;
    private final IVoucherOrderService voucherOrderService;

    @KafkaListener(topics = KafkaConfig.ORDER_TOPIC, groupId = KafkaConfig.ORDER_GROUP)
    public void onMessage(ConsumerRecord<String, String> record, Acknowledgment ack) {
        SeckillOrderMessage message;
        try {
            message = objectMapper.readValue(record.value(), SeckillOrderMessage.class);
        } catch (Exception e) {
            // 无法解析的脏消息直接确认，避免一直阻塞消费。
            log.error("Kafka 订单消息解析失败，topic={}, offset={}, payload={}",
                    record.topic(), record.offset(), record.value(), e);
            ack.acknowledge();
            return;
        }

        VoucherOrder order = new VoucherOrder()
                .setId(message.getOrderId())
                .setUserId(message.getUserId())
                .setVoucherId(message.getVoucherId());

        // createVoucherOrder 内部有 Redisson 锁、数据库幂等校验和事务，
        // 因此 Kafka 至少一次投递导致的重复消息不会产生重复订单。
        boolean saved = voucherOrderService.createVoucherOrder(order);
        log.info("Kafka 订单消费完成，orderId={}, saved={}", message.getOrderId(), saved);
        ack.acknowledge();
    }
}
