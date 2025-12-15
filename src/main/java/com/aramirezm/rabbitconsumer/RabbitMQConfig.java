package com.aramirezm.rabbitconsumer;

import org.springframework.amqp.core.*;
import org.springframework.amqp.rabbit.config.SimpleRabbitListenerContainerFactory;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.amqp.support.converter.JacksonJsonMessageConverter;
import org.springframework.amqp.support.converter.MessageConverter;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.HashMap;
import java.util.Map;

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
    
    // Dead Letter Queues - Colas para mensajes que fallaron después de todos los reintentos
    public static final String DLQ_COLOR = "queue_color.dlq";
    public static final String DLQ_SHAPE = "queue_shape.dlq";
    
    // Dead Letter Exchange - Exchange donde se envían los mensajes fallidos
    public static final String DLX_EXCHANGE = "dlx.exchange";
    
    // Routing keys para DLQ
    public static final String DLQ_ROUTING_KEY_COLOR = "color_routing_key.dlq";
    public static final String DLQ_ROUTING_KEY_SHAPE = "shape_routing_key.dlq";

    /**
     * Crea un TopicExchange que permite enrutar mensajes a diferentes colas
     * basándose en patrones de routing keys (permite wildcards como * y #)
     * 
     * CONFIGURACIÓN PARA PRODUCCIÓN:
     * - durable=true: El exchange sobrevive a reinicios del broker RabbitMQ
     * - autoDelete=false: El exchange no se elimina automáticamente
     */
    @Bean
    public TopicExchange topicExchange(){
        return new TopicExchange(EXCHANGE_NAME, true, false);
    }
    
    /**
     * Dead Letter Exchange (DLX) - Exchange especial para mensajes fallidos
     * Cuando un mensaje falla después de todos los reintentos, se envía aquí
     * desde donde se enruta a las Dead Letter Queues correspondientes
     */
    @Bean
    public DirectExchange deadLetterExchange(){
        return new DirectExchange(DLX_EXCHANGE, true, false);
    }


    /**
     * Define la cola que recibirá los mensajes de tipo Color
     * 
     * CONFIGURACIONES PARA RESILIENCIA Y ALTO VOLUMEN:
     * - durable=true: La cola sobrevive a reinicios del broker
     * - x-dead-letter-exchange: Cuando un mensaje es rechazado/expira, va a este exchange
     * - x-dead-letter-routing-key: Routing key usado al enviar el mensaje al DLX
     * - x-message-ttl: Time-To-Live opcional - tiempo máximo que un mensaje puede estar en la cola
     * 
     * El DLX permite capturar mensajes que fallaron para análisis posterior o reprocesamiento manual
     */
    @Bean
    public Queue queueColor(){
        Map<String, Object> args = new HashMap<>();
        // Configurar Dead Letter Exchange - mensajes rechazados irán aquí
        args.put("x-dead-letter-exchange", DLX_EXCHANGE);
        args.put("x-dead-letter-routing-key", DLQ_ROUTING_KEY_COLOR);
        // TTL opcional: descomentar si quieres que mensajes no procesados expiren después de cierto tiempo
        // args.put("x-message-ttl", 86400000); // 24 horas en milisegundos
        return new Queue(QUEUE_COLOR, true, false, false, args);
    }
    
    /**
     * Define la cola que recibirá los mensajes de tipo Shape
     * Mismas configuraciones de resiliencia que queueColor
     */
    @Bean
    public Queue queueShape(){
        Map<String, Object> args = new HashMap<>();
        args.put("x-dead-letter-exchange", DLX_EXCHANGE);
        args.put("x-dead-letter-routing-key", DLQ_ROUTING_KEY_SHAPE);
        // args.put("x-message-ttl", 86400000);
        return new Queue(QUEUE_SHAPE, true, false, false, args);
    }
    
    /**
     * Dead Letter Queue para mensajes de Color que fallaron
     * Esta cola almacena mensajes que no pudieron ser procesados exitosamente
     * después de todos los reintentos. Permite análisis manual o reprocesamiento
     */
    @Bean
    public Queue deadLetterQueueColor(){
        return new Queue(DLQ_COLOR, true);
    }
    
    /**
     * Dead Letter Queue para mensajes de Shape que fallaron
     */
    @Bean
    public Queue deadLetterQueueShape(){
        return new Queue(DLQ_SHAPE, true);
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
     * Binding entre el Dead Letter Exchange y la DLQ de colores
     * Mensajes fallidos de queue_color terminarán en esta DLQ
     */
    @Bean
    public Binding deadLetterBindingColor(){
        return BindingBuilder.bind(deadLetterQueueColor()).to(deadLetterExchange()).with(DLQ_ROUTING_KEY_COLOR);
    }
    
    /**
     * Binding entre el Dead Letter Exchange y la DLQ de shapes
     * Mensajes fallidos de queue_shape terminarán en esta DLQ
     */
    @Bean
    public Binding deadLetterBindingShape(){
        return BindingBuilder.bind(deadLetterQueueShape()).to(deadLetterExchange()).with(DLQ_ROUTING_KEY_SHAPE);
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
    
    /**
     * Configuración personalizada del Listener Container Factory
     * 
     * CONFIGURACIONES PARA MÚLTIPLES WORKERS Y ALTO VOLUMEN:
     * Este factory crea los contenedores que manejan los listeners (@RabbitListener)
     * Las configuraciones aquí complementan las de application.properties
     * 
     * - AcknowledgeMode.MANUAL: Los mensajes deben ser confirmados manualmente (crítico para idempotencia)
     * - Concurrency: Número de threads/workers consumiendo mensajes simultáneamente
     * - Prefetch: Número de mensajes no confirmados que cada worker puede tener
     * 
     * NOTA: La concurrencia y prefetch ya están configurados en application.properties,
     * pero este factory permite personalización adicional si es necesario
     */
    @Bean
    public SimpleRabbitListenerContainerFactory rabbitListenerContainerFactory(
            ConnectionFactory connectionFactory) {
        SimpleRabbitListenerContainerFactory factory = new SimpleRabbitListenerContainerFactory();
        factory.setConnectionFactory(connectionFactory);
        factory.setMessageConverter(jsonMessageConverter());
        
        factory.setAcknowledgeMode(org.springframework.amqp.core.AcknowledgeMode.MANUAL);
        
        return factory;
    }

}
