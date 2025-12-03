package com.aramirezm.rabbitconsumer;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.stereotype.Service;

@Service
@Slf4j
public class ConsumerListeners {
    @RabbitListener(queues = RabbitMQConfig.QUEUE_COLOR)
    public void consumeColorMessage(Models.Color color){
        log.info("Consuming color message: {}", color);
    }

    @RabbitListener(queues = RabbitMQConfig.QUEUE_SHAPE)
    public void consumeShapeMessage(Models.Shape shape){
        log.info("Consuming shape message: {}", shape);
    }
}
