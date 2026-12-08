package cl.duoc.barriodigital.notify.amqp;

import com.rabbitmq.client.Channel;
import cl.duoc.barriodigital.notify.registro.Registro;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.io.IOException;

/**
 * Decision de ACK de los tres listeners, en un solo lugar para que sea auditable:
 * <ul>
 *   <li>exito o evento duplicado -> basicAck (un duplicado ya esta procesado, no fallido)</li>
 *   <li>{@link ComandoNoRecuperableException} -> basicNack(requeue=false): DLQ directa</li>
 *   <li>cualquier otra excepcion (recuperable) -> basicNack(requeue=true) hasta {@code max-intentos}
 *       entregas; agotadas, basicNack(requeue=false): DLQ</li>
 * </ul>
 * Cada NACK deja un log.error con eventId, cola y motivo. Las entregas se cuentan con el
 * header x-delivery-count que RabbitMQ pone en las colas quorum.
 *
 * <p>El caso que no pasa por aqui: un mensaje que ni siquiera se puede convertir a
 * {@link CommandEnvelope} (JSON roto, sin content_type) falla antes de llegar al listener.
 * El ConditionalRejectingErrorHandler de Spring lo trata como fatal y lo rechaza sin requeue
 * (tambien en modo manual), asi que termina igual en la DLQ, con un WARN del contenedor.
 */
@Component
public class AckManual {

    private static final Logger log = LoggerFactory.getLogger(AckManual.class);

    private final ProcessedEventsGuard guard;
    private final int maxIntentos;

    private final Registro registro;

    @Autowired
    public AckManual(ProcessedEventsGuard guard,
                     @Value("${barriodigital.rabbitmq.max-intentos:3}") int maxIntentos,
                     Registro registro) {
        this.registro = registro;
        this.guard = guard;
        this.maxIntentos = maxIntentos;
    }

    public AckManual(ProcessedEventsGuard guard, int maxIntentos) {
        this(guard, maxIntentos, new Registro());
    }

    /** Falla como no recuperable si falta algun campo obligatorio del payload. */
    public static void exigir(CommandEnvelope cmd, String... campos) {
        for (String campo : campos) {
            if (cmd.data() == null || cmd.data().get(campo) == null) {
                throw new ComandoNoRecuperableException("payload sin '" + campo + "'");
            }
        }
    }

    /**
     * ponytail: inyeccion de falla para demostrar en vivo la ruta de reintentos. Los listeners
     * solo escriben un log, asi que nunca fallan solos; con {@code "simularFalla": true} en el
     * payload se comportan como un proveedor caido (error recuperable).
     */
    private static void simularFallaSiSePide(CommandEnvelope cmd) {
        if (cmd.data() != null && Boolean.TRUE.equals(cmd.data().get("simularFalla"))) {
            throw new IllegalStateException("falla simulada del proveedor (simularFalla=true)");
        }
    }

    public void procesar(CommandEnvelope cmd, Channel channel, long tag, Number entregas,
                         String cola, Runnable accion) throws IOException {
        String eventId = cmd.eventId();
        if (eventId == null) {
            log.error("NACK->DLQ cola={} eventId=null motivo=comando sin eventId", cola);
            registro.anotar(cmd, cola, "DLQ", "comando sin eventId", 1);
            channel.basicNack(tag, false, false);
            return;
        }
        if (!guard.esNuevo(eventId)) {
            log.info("{} duplicado, se ignora (eventId={})", cmd.type(), eventId);
            registro.anotar(cmd, cola, "DUPLICADO", "ya se habia procesado", 1);
            channel.basicAck(tag, false);
            return;
        }
        int intento = (entregas == null ? 0 : entregas.intValue()) + 1;
        try {
            simularFallaSiSePide(cmd);
            accion.run();
        } catch (ComandoNoRecuperableException e) {
            log.error("NACK->DLQ cola={} eventId={} motivo={}", cola, eventId, e.getMessage());
            guard.liberar(eventId); // si se reenvia desde la DLQ tiene que procesarse, no darse por duplicado
            registro.anotar(cmd, cola, "DLQ", e.getMessage(), intento);
            channel.basicNack(tag, false, false);
            return;
        } catch (RuntimeException e) {
            guard.liberar(eventId); // ni el reintento ni un reenvio desde la DLQ son duplicados
            registro.anotar(cmd, cola, intento >= maxIntentos ? "DLQ" : "REINTENTO", e.getMessage(), intento);
            if (intento >= maxIntentos) {
                log.error("NACK->DLQ cola={} eventId={} motivo=reintentos agotados ({}/{}): {}",
                        cola, eventId, intento, maxIntentos, e.toString());
                channel.basicNack(tag, false, false);
            } else {
                log.error("NACK->requeue cola={} eventId={} motivo=error recuperable, intento {}/{}: {}",
                        cola, eventId, intento, maxIntentos, e.toString());
                channel.basicNack(tag, false, true);
            }
            return;
        }
        registro.anotar(cmd, cola, "PROCESADO", null, intento);
        channel.basicAck(tag, false);
    }
}
