package br.com.lojacafe.pedidos;

import java.time.Instant;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

// Caixa de saída: eventos gravados na mesma transação do pedido, publicados no Kafka depois.
// publicadoEm == null significa "ainda pendente".
@Entity
@Table(name = "outbox")
public class Outbox {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    private Long pedidoId;

    @Column(length = 2000)
    private String payload;

    private Instant criadoEm;
    private Instant publicadoEm;

    protected Outbox() {}

    public Outbox(Long pedidoId, String payload) {
        this.pedidoId = pedidoId;
        this.payload = payload;
        this.criadoEm = Instant.now();
    }

    public Long getPedidoId() { return pedidoId; }
    public String getPayload() { return payload; }
    public void marcarPublicado() { this.publicadoEm = Instant.now(); }
}
