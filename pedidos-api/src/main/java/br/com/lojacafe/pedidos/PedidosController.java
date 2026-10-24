package br.com.lojacafe.pedidos;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;

import org.springframework.http.HttpStatus;
import org.springframework.transaction.annotation.Transactional;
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
    @Transactional  // pedido e evento (outbox) são gravados juntos: ou os dois, ou nenhum
    public Pedido criar(@Valid @RequestBody Pedido pedido) {
        pedido.setValor(pedido.getPrecoUnitario().multiply(BigDecimal.valueOf(pedido.getQuantidade())));
        pedido.setStatus(Pedido.Status.AGUARDANDO_PAGAMENTO);
        pedido.setCriadoEm(Instant.now());
        repositorio.save(pedido);

        // Registra o evento na outbox e responde já. Quem publica no Kafka é o agendador;
        // o resultado do pagamento chega depois, pelo listener.
        kafka.registrarPedidoCriado(pedido);
        return pedido;
    }

    @GetMapping("/pedidos")
    public List<Pedido> listar() {
        return repositorio.findAllByOrderByCriadoEmDescIdDesc();
    }
}
