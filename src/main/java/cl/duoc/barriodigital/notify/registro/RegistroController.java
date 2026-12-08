package cl.duoc.barriodigital.notify.registro;

import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

@RestController
public class RegistroController {

    private final Registro registro;

    public RegistroController(Registro registro) {
        this.registro = registro;
    }

    @GetMapping("/admin/registro")
    public List<Registro.Paso> registro() {
        return registro.listar();
    }
}
