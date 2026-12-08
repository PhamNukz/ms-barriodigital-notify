package cl.duoc.barriodigital.notify.registro;

import cl.duoc.barriodigital.notify.amqp.CommandEnvelope;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.Map;

/**
 * Registro de lo que paso con cada comando consumido: de donde vino, por donde llego y como termino.
 * Una entrada por entrega (un reintento es otra). No guarda correos del vecino ni el codigo de visita.
 * ponytail: en memoria y con tope; se vacia al reiniciar notify. Si hace falta historia, a la BD.
 */
@Component
public class Registro {

    static final int TOPE = 500;

    public record Paso(Instant cuando, String eventId, String origen, String tramiteId, String detalleComando,
                       String exchange, String routingKey, String cola, String resultado, String motivo, int intento) {}

    private final Deque<Paso> pasos = new ArrayDeque<>();
    /** Exchange y routing key de la entrega que este hilo consumidor esta procesando. */
    private final ThreadLocal<MessageProperties> actual = new ThreadLocal<>();

    public Message llego(Message mensaje) {
        actual.set(mensaje.getMessageProperties());
        return mensaje;
    }

    /** @param resultado PROCESADO, DUPLICADO, REINTENTO o DLQ. */
    public void anotar(CommandEnvelope cmd, String cola, String resultado, String motivo, int intento) {
        MessageProperties p = actual.get();
        Map<String, Object> data = cmd.data() == null ? Map.of() : cmd.data();
        Object detalle = data.get("tipoNotificacion") != null ? data.get("tipoNotificacion") : data.get("motivo");
        Paso paso = new Paso(Instant.now(), cmd.eventId(), texto(data.get("origen")), texto(data.get("tramiteId")),
                texto(detalle), p == null ? null : p.getReceivedExchange(), p == null ? null : p.getReceivedRoutingKey(),
                cola, resultado, motivo, intento);
        synchronized (pasos) {
            pasos.addFirst(paso);
            if (pasos.size() > TOPE) pasos.removeLast();
        }
    }

    /** Del mas nuevo al mas viejo. */
    public List<Paso> listar() {
        synchronized (pasos) {
            return new ArrayList<>(pasos);
        }
    }

    private static String texto(Object o) {
        return o == null ? null : o.toString();
    }
}
