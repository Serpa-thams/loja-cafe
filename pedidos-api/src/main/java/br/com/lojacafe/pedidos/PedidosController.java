package br.com.lojacafe.pedidos;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;

import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

import jakarta.validation.Valid;

@RestController
public class PedidosController {

    private final PedidoRepository repositorio;

    private final KafkaPedidos kafka;

    public PedidosController(PedidoRepository repositorio, KafkaPedidos kafka) {
        this.repositorio = repositorio;
        this.kafka = kafka;
    }

    // @Valid aplica as regras do Pedido; se falharem, o Spring responde 400 sozinho.
    @PostMapping("/pedidos")
    @ResponseStatus(HttpStatus.CREATED)
    public Pedido criar(@Valid @RequestBody Pedido pedido) throws Exception {
        pedido.setValor(pedido.getPrecoUnitario().multiply(BigDecimal.valueOf(pedido.getQuantidade())));
        pedido.setStatus(Pedido.Status.AGUARDANDO_PAGAMENTO);
        pedido.setCriadoEm(Instant.now());
        repositorio.save(pedido);

        // Ato 3: avisa o Pagamentos por evento e responde já. O resultado chega depois, pelo listener.
        kafka.publicarPedidoCriado(pedido);
        return pedido;
    }

    @GetMapping("/pedidos")
    public List<Pedido> listar() {
        return repositorio.findAllByOrderByCriadoEmDescIdDesc();
    }
}
