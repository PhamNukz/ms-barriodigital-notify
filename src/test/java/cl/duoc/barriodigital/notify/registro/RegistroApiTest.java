package cl.duoc.barriodigital.notify.registro;

import cl.duoc.barriodigital.notify.amqp.AckManual;
import cl.duoc.barriodigital.notify.amqp.CommandEnvelope;
import com.rabbitmq.client.Channel;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.rabbit.listener.RabbitListenerEndpointRegistry;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.security.oauth2.jwt.JwtDecoder;
import org.springframework.security.core.authority.SimpleGrantedAuthority;
import org.springframework.test.web.servlet.MockMvc;

import java.time.Instant;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.jwt;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/** Los listeners no arrancan: no hay broker en la prueba. */
@SpringBootTest(properties = "spring.rabbitmq.listener.simple.auto-startup=false")
@AutoConfigureMockMvc
class RegistroApiTest {

    /** Sin esto el arranque iria a buscar las llaves a Microsoft. */
    @MockBean JwtDecoder decoder;
    @Autowired MockMvc mvc;
    @Autowired AckManual ack;
    @Autowired Registro registro;
    @Autowired RabbitListenerEndpointRegistry listeners;

    /** Sin esto el registro saldria sin exchange ni routing key en produccion. */
    @Test
    void losTresConsumidoresAnotanLaRuta() {
        assertThat(listeners.getListenerContainers()).hasSize(3).allSatisfy(c ->
                assertThat(ReflectionTestUtils.getField(c, "afterReceivePostProcessors")).isNotNull());
    }

    @Test
    void soloElAdminVeElRecorridoYSinDatosDelVecino() throws Exception {
        MessageProperties p = new MessageProperties();
        p.setReceivedExchange("cmd.topic");
        p.setReceivedRoutingKey("email.resuelto");
        registro.llego(new Message(new byte[0], p));
        var cmd = new CommandEnvelope("email.send", "e1", Instant.now(), "t", "7",
                Map.of("tramiteId", 7, "tipoNotificacion", "RESUELTO", "origen", "funcionaria@x.cl",
                        "destinatario", "vecino@x.cl"));
        ack.procesar(cmd, mock(Channel.class), 1L, null, "q.cmd.email", () -> {});

        mvc.perform(get("/admin/registro")).andExpect(status().isUnauthorized());
        mvc.perform(get("/admin/registro").with(jwt().authorities(new SimpleGrantedAuthority("ROLE_Vecino"))))
                .andExpect(status().isForbidden());
        mvc.perform(get("/admin/registro").with(jwt().authorities(new SimpleGrantedAuthority("ROLE_Admin"))))
                .andExpect(jsonPath("$[0].resultado").value("PROCESADO"))
                .andExpect(jsonPath("$[0].exchange").value("cmd.topic"))
                .andExpect(jsonPath("$[0].tramiteId").value("7"))
                .andExpect(jsonPath("$[0].destinatario").doesNotExist());
    }
}
