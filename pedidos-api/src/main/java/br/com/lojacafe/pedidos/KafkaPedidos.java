package br.com.lojacafe.pedidos;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import tools.jackson.databind.json.JsonMapper;

// Integração com o Kafka (contrato em specs/eventos.md): publica pedidos-criados e
// escuta pagamentos-resultados. Chave e valor são String; o JSON é feito aqui, à mão.
@Component
public class KafkaPedidos {

    static final String PEDIDOS_CRIADOS = "pedidos-criados";
    static final String PAGAMENTOS_RESULTADOS = "pagamentos-resultados";

    // Evento publicado em pedidos-criados.
    record PedidoCriado(int versao, Long pedidoId, String cliente, String item,
                        int quantidade, BigDecimal valor, Instant criadoEm) {}

    // Evento lido de pagamentos-resultados (campos extras do JSON são ignorados).
    record PagamentoResultado(int versao, Long pedidoId, String status, String motivo,
                              String instancia, Instant processadoEm) {}

    private final KafkaTemplate<String, String> kafka;
    private final JsonMapper json;
    private final PedidoRepository repositorio;

    public KafkaPedidos(KafkaTemplate<String, String> kafka, JsonMapper json, PedidoRepository repositorio) {
        this.kafka = kafka;
        this.json = json;
        this.repositorio = repositorio;
    }

    // O KafkaAdmin cria os tópicos ao subir a aplicação (3 partições, 1 réplica).
    @Bean
    NewTopic topicoPedidosCriados() {
        return TopicBuilder.name(PEDIDOS_CRIADOS).partitions(3).replicas(1).build();
    }

    @Bean
    NewTopic topicoPagamentosResultados() {
        return TopicBuilder.name(PAGAMENTOS_RESULTADOS).partitions(3).replicas(1).build();
    }

    // Publica e espera a confirmação do broker (até 5 s). Chave = pedidoId, valor = JSON em texto.
    public void publicarPedidoCriado(Pedido p) throws Exception {
        var evento = new PedidoCriado(1, p.getId(), p.getCliente(), p.getItem(),
                p.getQuantidade(), p.getValor(), p.getCriadoEm());
        kafka.send(PEDIDOS_CRIADOS, String.valueOf(p.getId()), json.writeValueAsString(evento))
                .get(5, TimeUnit.SECONDS);
    }

    // @Transactional: o pedido lido fica gerenciado e as mudanças abaixo são gravadas no commit.
    @Transactional
    @KafkaListener(topics = PAGAMENTOS_RESULTADOS, groupId = "pedidos-api")
    public void aoReceberResultado(String mensagem) {
        var r = json.readValue(mensagem, PagamentoResultado.class);
        var pedido = repositorio.findById(r.pedidoId()).orElse(null);

        // Resultado repetido (ou pedido desconhecido): só atualiza quem ainda está aguardando.
        if (pedido == null || pedido.getStatus() != Pedido.Status.AGUARDANDO_PAGAMENTO) return;

        // precoUnitario é @Transient (não vem do banco) mas tem @NotNull: sem isto o update é barrado.
        pedido.setPrecoUnitario(pedido.getValor().divide(BigDecimal.valueOf(pedido.getQuantidade())));
        pedido.setStatus("APROVADO".equals(r.status()) ? Pedido.Status.PAGO : Pedido.Status.RECUSADO);
        pedido.setMotivo(r.motivo());
        pedido.setProcessadoPor(r.instancia());
        repositorio.save(pedido);
    }
}
