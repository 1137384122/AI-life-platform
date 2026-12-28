package com.hmdp.mq;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.hmdp.config.KafkaConfig;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.util.concurrent.TimeUnit;

/**
 * 秒杀成功后，把创建订单的任务异步投递到 Kafka。
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class KafkaOrderProducer {

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;

    public void send(SeckillOrderMessage message) throws Exception {
        String payload = objectMapper.writeValueAsString(message);
        // 等待 broker 确认写入成功，最多等待 3 秒；失败由上层补偿 Redis 预扣结果。
        kafkaTemplate.send(KafkaConfig.ORDER_TOPIC, String.valueOf(message.getVoucherId()), payload)
                .get(3, TimeUnit.SECONDS);
        log.info("秒杀订单消息已投递 Kafka，orderId={}", message.getOrderId());
    }
}
