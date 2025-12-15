package com.aramirezm.rabbitconsumer;

import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

/**
 * Servicio de Idempotencia para garantizar que los mensajes no se procesen dos veces.
 * 
 * IMPLEMENTACIÓN EN MEMORIA (PARA DESARROLLO/TESTING):
 * Esta implementación usa un ConcurrentHashMap en memoria para rastrear mensajes procesados.
 * 
 * PARA PRODUCCIÓN:
 * En producción con múltiples instancias del consumer, debes usar una solución distribuida:
 * - Redis con TTL automático (recomendado para alto volumen)
 * - Base de datos con índice único en messageId
 * - Caché distribuida como Hazelcast o Memcached
 * 
 * CÓMO FUNCIONA:
 * 1. Antes de procesar un mensaje, verificamos si su ID ya fue procesado
 * 2. Si ya existe, rechazamos el mensaje (es un duplicado)
 * 3. Si no existe, lo registramos y procesamos
 * 4. Los IDs se mantienen por cierto tiempo (TTL) para evitar memory leaks
 * 
 * MESSAGEID: 
 * El messageId debe ser un identificador único del mensaje de negocio, NO el deliveryTag de RabbitMQ.
 * Ejemplo: un ID de transacción, UUID generado por el publisher, etc.
 */
@Service
@Slf4j
public class IdempotencyService {
    
    // Almacenamiento en memoria de IDs procesados
    // En producción: reemplazar con Redis o base de datos
    private final ConcurrentHashMap<String, Long> processedMessages = new ConcurrentHashMap<>();
    
    // TTL: Tiempo que un messageId permanece en caché (en milisegundos)
    // Después de este tiempo, el ID se puede eliminar para liberar memoria
    // Ajustar según tus necesidades: 24 horas = 86400000ms
    private static final long TTL_MS = 3600000; // 1 hora por defecto
    
    /**
     * Verifica si un mensaje ya fue procesado anteriormente.
     * 
     * @param messageId Identificador único del mensaje de negocio
     * @return true si el mensaje ya fue procesado (es duplicado), false si es nuevo
     */
    public boolean isDuplicate(String messageId) {
        if (messageId == null || messageId.isEmpty()) {
            log.warn("MessageId es null o vacío, no se puede verificar idempotencia");
            return false;
        }
        
        // Limpieza periódica de mensajes expirados
        cleanupExpiredMessages();
        
        Long timestamp = processedMessages.get(messageId);
        if (timestamp != null) {
            log.info("Mensaje duplicado detectado: {}", messageId);
            return true;
        }
        return false;
    }
    
    /**
     * Registra un mensaje como procesado exitosamente.
     * 
     * @param messageId Identificador único del mensaje de negocio
     */
    public void markAsProcessed(String messageId) {
        if (messageId == null || messageId.isEmpty()) {
            log.warn("MessageId es null o vacío, no se puede marcar como procesado");
            return;
        }
        
        long currentTime = System.currentTimeMillis();
        processedMessages.put(messageId, currentTime);
        log.debug("Mensaje marcado como procesado: {}", messageId);
    }
    
    /**
     * Limpia mensajes expirados del caché para evitar memory leaks.
     * Se ejecuta cada vez que se verifica un duplicado.
     * 
     * En producción con Redis, esto no es necesario ya que Redis maneja TTL automáticamente.
     */
    private void cleanupExpiredMessages() {
        long currentTime = System.currentTimeMillis();
        processedMessages.entrySet().removeIf(entry -> 
            currentTime - entry.getValue() > TTL_MS
        );
    }
    
    /**
     * Método de utilidad para obtener el número de mensajes en caché.
     * Útil para monitoreo y debugging.
     */
    public int getCacheSize() {
        return processedMessages.size();
    }
    
    /**
     * Limpia completamente el caché.
     * Útil para testing o mantenimiento.
     */
    public void clearCache() {
        processedMessages.clear();
        log.info("Caché de idempotencia limpiado");
    }
}
