package com.hmdp.mq;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;
import lombok.experimental.Accessors;

/**
 * 秒杀订单 Kafka 消息。
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
@Accessors(chain = true)
public class SeckillOrderMessage {

    private Long orderId;

    private Long userId;

    private Long voucherId;
}
