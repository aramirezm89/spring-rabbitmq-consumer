package com.aramirezm.rabbitconsumer;

import org.springframework.amqp.core.*;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.amqp.support.converter.JacksonJsonMessageConverter;
import org.springframework.amqp.support.converter.MessageConverter;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class RabbitMQConfig {
    // Nombre del exchange de tipo Topic donde se publicarán los mensajes
    public static final String EXCHANGE_NAME = "exchange";

    // Routing key para enrutar mensajes relacionados con colores a su cola específica
    public static final String ROUTING_KEY_Color = "color_routing_key";

    // Routing key para enrutar mensajes relacionados con formas a su cola específica
    public static final String ROUTING_KEY_Shape = "shape_routing_key";
    
    // Nombre de la cola donde se almacenarán los mensajes de colores
    public static final String QUEUE_COLOR = "queue_color";
    
    // Nombre de la cola donde se almacenarán los mensajes de formas
    public static final String QUEUE_SHAPE = "queue_shape";

    /**
     * Crea un TopicExchange que permite enrutar mensajes a diferentes colas
     * basándose en patrones de routing keys (permite wildcards como * y #)
     */
    @Bean
    public TopicExchange topicExchange(){
        return new TopicExchange(EXCHANGE_NAME);
    }


    /**
     * Define la cola que recibirá los mensajes de tipo Color
     * Esta cola es duradera por defecto (sobrevive a reinicios del broker)
     */
    @Bean
    public Queue queueColor(){
        return new Queue(QUEUE_COLOR);
    }
    /**
     * Define la cola que recibirá los mensajes de tipo Shape
     * Esta cola es duradera por defecto (sobrevive a reinicios del broker)
     */
    @Bean
    public Queue queueShape(){
        return new Queue(QUEUE_SHAPE);
    }
    /**
     * Configura el convertidor de mensajes para serializar/deserializar objetos Java a JSON
     * Permite enviar y recibir objetos complejos en lugar de solo String o byte[]
     */
    @Bean
    public MessageConverter jsonMessageConverter(){
        return new JacksonJsonMessageConverter();
    }

    /**
     * Crea el binding (enlace) entre el exchange y la cola de colores
     * Los mensajes enviados al exchange con ROUTING_KEY_Color serán enrutados a queue_color
     */
    @Bean
    public Binding bindingColor(Queue queueColor, TopicExchange topicExchange){
        return BindingBuilder.bind(queueColor()).to(topicExchange()).with(ROUTING_KEY_Color);
    }
    /**
     * Crea el binding (enlace) entre el exchange y la cola de shapes
     * Los mensajes enviados al exchange con ROUTING_KEY_Shape serán enrutados a queue_shape
     */
    @Bean
    public Binding bindingShape(){
        return BindingBuilder.bind(queueShape()).to(topicExchange()).with(ROUTING_KEY_Shape);
    }
    /**
     * Configura el RabbitTemplate que se usa para enviar mensajes a RabbitMQ
     * @param connectionFactory: inyectado automáticamente por Spring desde application.properties
     * El template usa el convertidor JSON para transformar objetos Java a mensajes JSON
     */
    @Bean
    public AmqpTemplate amqpTemplate(ConnectionFactory connectionFactory){
        final var template = new RabbitTemplate(connectionFactory);
        // Asigna el convertidor JSON para serializar automáticamente los objetos
        template.setMessageConverter(jsonMessageConverter());
        return template;
    }

}
