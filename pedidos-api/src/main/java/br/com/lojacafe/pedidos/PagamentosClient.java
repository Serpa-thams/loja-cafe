package br.com.lojacafe.pedidos;

import java.math.BigDecimal;

import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;

// Integração com o serviço de Pagamentos (specs/pagamentos.md). Chamada síncrona:
// quem chama fica esperando ~3 s. Sem try/catch, retry ou timeout, de propósito.
@Component
public class PagamentosClient {

    public record Pagamento(Long pedidoId, String status, String motivo, String instancia) {}

    private record Cobranca(Long pedidoId, BigDecimal valor) {}

    private final RestClient http = RestClient.create("http://localhost:5001");

    public Pagamento cobrar(Long pedidoId, BigDecimal valor) {
        return http.post()
                .uri("/pagamentos")
                .body(new Cobranca(pedidoId, valor))
                .retrieve()
                .body(Pagamento.class);
    }
}
