package com.aramirezm.rabbitconsumer;

import com.rabbitmq.client.Channel;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.stereotype.Service;

import java.io.IOException;

/**
 * Service que contiene los listeners (consumidores) de RabbitMQ.
 * 
 * CONFIGURACIONES IMPLEMENTADAS:
 * 1. ACK MANUAL: Cada mensaje debe ser confirmado explícitamente con channel.basicAck()
 * 2. IDEMPOTENCIA: Verificación de duplicados antes de procesar
 * 3. MANEJO DE ERRORES: Try-catch con lógica de NACK y requeue
 * 4. LOGGING: Registro detallado de cada paso del procesamiento
 * 5. MÚLTIPLES WORKERS: Configurados en application.properties (5-20 workers concurrentes)
 * 
 * FLUJO DE PROCESAMIENTO:
 * 1. Mensaje llega al listener
 * 2. Verificar si es duplicado (idempotencia)
 * 3. Si es duplicado → ACK y descartar
 * 4. Si es nuevo → Procesar lógica de negocio
 * 5. Si procesamiento exitoso → ACK y marcar como procesado
 * 6. Si procesamiento falla → NACK (sin requeue, va a DLQ después de reintentos)
 */
@Service
@Slf4j
@RequiredArgsConstructor
public class ConsumerListeners {
    
    private final IdempotencyService idempotencyService;
    
    /**
     * Consumer para mensajes de Color.
     * 
     * @param color Objeto Color deserializado del mensaje JSON
     * @param message Mensaje completo de RabbitMQ con metadata (headers, properties, etc.)
     * @param channel Canal de comunicación con RabbitMQ para enviar ACK/NACK
     * 
     * PARÁMETROS IMPORTANTES:
     * - Message message: Contiene deliveryTag (ID del mensaje en RabbitMQ)
     * - Channel channel: Usado para confirmar (ACK) o rechazar (NACK) el mensaje
     * 
     * ACK MANUAL:
     * channel.basicAck(deliveryTag, false) - Confirma que el mensaje fue procesado exitosamente
     * channel.basicNack(deliveryTag, false, false) - Rechaza el mensaje sin requeue (va a DLQ)
     */
    @RabbitListener(queues = RabbitMQConfig.QUEUE_COLOR, containerFactory = "rabbitListenerContainerFactory")
    public void consumeColorMessage(Models.Color color, Message message, Channel channel) {
        long deliveryTag = message.getMessageProperties().getDeliveryTag();
        
        try {
            log.info("[COLOR] Mensaje recibido - DeliveryTag: {}, MessageId: {}, Color: {}", 
                    deliveryTag, color.getMessageId(), color.getName(), color.getHexValue());
            
            // PASO 1: VERIFICAR IDEMPOTENCIA
            // Si el mensaje ya fue procesado, lo confirmamos y salimos
            if (idempotencyService.isDuplicate(color.getMessageId())) {
                log.warn("[COLOR] Mensaje duplicado detectado - MessageId: {}. Descartando.", 
                        color.getMessageId());
                // Confirma a RabbitMQ para eliminarlo de la cola sin reprocesar
                channel.basicAck(deliveryTag, false);
                return;
            }
            
            // PASO 2: PROCESAR LÓGICA DE NEGOCIO
            // Aquí va tu lógica de negocio real
            processColorBusinessLogic(color);
            
            // PASO 3: MARCAR COMO PROCESADO (IDEMPOTENCIA)
            idempotencyService.markAsProcessed(color.getMessageId());
            
            // PASO 4: CONFIRMAR MENSAJE (ACK)
            // El mensaje fue procesado exitosamente, confirmamos a RabbitMQ
            channel.basicAck(deliveryTag, false);
            log.info("[COLOR] Mensaje procesado exitosamente - MessageId: {}", color.getMessageId());
            
        } catch (Exception e) {
            // MANEJO DE ERRORES
            log.error("[COLOR] Error al procesar mensaje - DeliveryTag: {}, MessageId: {}, Error: {}",
                    deliveryTag, color.getMessageId(), e.getMessage(), e);
            
            try {
                // NACK: Rechazar el mensaje
                // Parámetros: deliveryTag, multiple=false (solo este mensaje), requeue=false (no volver a la cola)
                // Con requeue=false y la configuración de reintentos, el mensaje irá a DLQ después de los intentos
                channel.basicNack(deliveryTag, false, false);
                log.warn("[COLOR] Mensaje rechazado (NACK) - MessageId: {}. Será reenviado o enviado a DLQ",
                        color.getMessageId());
            } catch (IOException ioException) {
                log.error("[COLOR] Error crítico al enviar NACK - DeliveryTag: {}", deliveryTag, ioException);
                // En este caso crítico, RabbitMQ eventualmente reenviará el mensaje
            }
        }
    }
    
    /**
     * Consumer para mensajes de Shape.
     * Misma lógica que consumeColorMessage pero para objetos Shape.
     */
    @RabbitListener(queues = RabbitMQConfig.QUEUE_SHAPE, containerFactory = "rabbitListenerContainerFactory")
    public void consumeShapeMessage(Models.Shape shape, Message message, Channel channel) {
        long deliveryTag = message.getMessageProperties().getDeliveryTag();
        
        try {
            log.info("[SHAPE] Mensaje recibido - DeliveryTag: {}, MessageId: {}, Shape: {}", 
                    deliveryTag, shape.getMessageId(), shape.getName(), shape.getNumberOfSides());
            
            // PASO 1: VERIFICAR IDEMPOTENCIA
            if (idempotencyService.isDuplicate(shape.getMessageId())) {
                log.warn("[SHAPE] Mensaje duplicado detectado - MessageId: {}. Descartando.", 
                        shape.getMessageId());
                // Confirma a RabbitMQ para eliminarlo de la cola sin reprocesar
                channel.basicAck(deliveryTag, false);
                return;
            }
            
            // PASO 2: PROCESAR LÓGICA DE NEGOCIO
            processShapeBusinessLogic(shape);
            
            // PASO 3: MARCAR COMO PROCESADO (IDEMPOTENCIA)
            idempotencyService.markAsProcessed(shape.getMessageId());
            
            // PASO 4: CONFIRMAR MENSAJE (ACK)
            channel.basicAck(deliveryTag, false);
            log.info("[SHAPE] Mensaje procesado exitosamente - MessageId: {}", shape.getMessageId());
            
        } catch (Exception e) {
            log.error("[SHAPE] Error al procesar mensaje - DeliveryTag: {}, MessageId: {}, Error: {}",
                    deliveryTag, shape.getMessageId(), e.getMessage(), e);
            
            try {
                channel.basicNack(deliveryTag, false, false);
                log.warn("[SHAPE] Mensaje rechazado (NACK) - MessageId: {}. Será reenviado o enviado a DLQ",
                        shape.getMessageId());
            } catch (IOException ioException) {
                log.error("[SHAPE] Error crítico al enviar NACK - DeliveryTag: {}", deliveryTag, ioException);
            }
        }
    }
    
    /**
     * Lógica de negocio para procesar un mensaje de Color.
     * 
     * IMPORTANTE: Aquí implementa tu lógica real de negocio:
     * - Guardar en base de datos
     * - Llamar a APIs externas
     * - Transformar y enviar a otro sistema
     * - Etc.
     * 
     * Si esta lógica lanza una excepción, el mensaje será rechazado (NACK)
     * y después de los reintentos configurados, irá a la Dead Letter Queue.
     */
    private void processColorBusinessLogic(Models.Color color) {
        // Simulación de procesamiento
        log.debug("[COLOR] Procesando lógica de negocio - Color: {}, Hex: {}", 
                color.getName(), color.getHexValue());
        
        // TODO: Implementar tu lógica de negocio aquí
        // Ejemplo: colorRepository.save(color);
        // Ejemplo: externalApiClient.sendColor(color);
        
        // Simulación de tiempo de procesamiento (remover en producción)
        try {
            Thread.sleep(100); // Simula procesamiento de 100ms
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
    
    /**
     * Lógica de negocio para procesar un mensaje de Shape.
     */
    private void processShapeBusinessLogic(Models.Shape shape) {
        log.debug("[SHAPE] Procesando lógica de negocio - Shape: {}, Sides: {}", 
                shape.getName(), shape.getNumberOfSides());
        
        // TODO: Implementar tu lógica de negocio aquí
        
        // Simulación de tiempo de procesamiento (remover en producción)
        try {
            Thread.sleep(100);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
