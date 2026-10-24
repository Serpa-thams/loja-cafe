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

    private final PagamentosClient pagamentos;

    public PedidosController(PedidoRepository repositorio, PagamentosClient pagamentos) {
        this.repositorio = repositorio;
        this.pagamentos = pagamentos;
    }

    // @Valid aplica as regras do Pedido; se falharem, o Spring responde 400 sozinho.
    @PostMapping("/pedidos")
    @ResponseStatus(HttpStatus.CREATED)
    public Pedido criar(@Valid @RequestBody Pedido pedido) {
        pedido.setValor(pedido.getPrecoUnitario().multiply(BigDecimal.valueOf(pedido.getQuantidade())));
        pedido.setStatus(Pedido.Status.AGUARDANDO_PAGAMENTO);
        pedido.setCriadoEm(Instant.now());
        repositorio.save(pedido);

        // Ato 2: chama o Pagamentos por HTTP e espera a resposta (~3 s) antes de responder ao front.
        var pagamento = pagamentos.cobrar(pedido.getId(), pedido.getValor());
        pedido.setStatus("APROVADO".equals(pagamento.status()) ? Pedido.Status.PAGO : Pedido.Status.RECUSADO);
        pedido.setMotivo(pagamento.motivo());
        pedido.setProcessadoPor(pagamento.instancia());
        return repositorio.save(pedido);
    }

    @GetMapping("/pedidos")
    public List<Pedido> listar() {
        return repositorio.findAllByOrderByCriadoEmDescIdDesc();
    }
}
