package br.com.lojacafe.pedidos;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.clients.admin.NewTopic;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import tools.jackson.databind.json.JsonMapper;

// Integração com o Kafka (contrato em specs/eventos.md): publica pedidos-criados (via outbox) e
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
    private final OutboxRepository outbox;

    private static final Logger log = LoggerFactory.getLogger(KafkaPedidos.class);

    public KafkaPedidos(KafkaTemplate<String, String> kafka, JsonMapper json,
                        PedidoRepository repositorio, OutboxRepository outbox) {
        this.kafka = kafka;
        this.json = json;
        this.repositorio = repositorio;
        this.outbox = outbox;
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

    // Chamado dentro da transação do POST: grava o evento na outbox, junto com o pedido.
    // Não fala com o Kafka; quem publica é o publicarPendentes().
    public void registrarPedidoCriado(Pedido p) {
        var evento = new PedidoCriado(1, p.getId(), p.getCliente(), p.getItem(),
                p.getQuantidade(), p.getValor(), p.getCriadoEm());
        outbox.save(new Outbox(p.getId(), json.writeValueAsString(evento)));
    }

    // A cada 1 s publica o que está pendente (chave = pedidoId, valor = JSON em texto).
    // Se o Kafka estiver fora do ar, a linha continua pendente e é tentada de novo na rodada seguinte.
    // Se a API cair entre o envio e a marcação, o evento sai duas vezes: a pedidos-api já tolera isso.
    @Scheduled(fixedDelay = 1000)
    public void publicarPendentes() {
        for (var linha : outbox.findByPublicadoEmIsNullOrderByIdAsc()) {
            try {
                kafka.send(PEDIDOS_CRIADOS, String.valueOf(linha.getPedidoId()), linha.getPayload())
                        .get(5, TimeUnit.SECONDS);
            } catch (Exception e) {
                log.warn("Kafka indisponível; pedido {} segue pendente na outbox ({})",
                        linha.getPedidoId(), e.toString());
                return;
            }
            linha.marcarPublicado();
            outbox.save(linha);
        }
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
