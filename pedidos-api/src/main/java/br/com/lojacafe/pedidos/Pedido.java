package br.com.lojacafe.pedidos;

import java.math.BigDecimal;
import java.time.Instant;

import com.fasterxml.jackson.annotation.JsonProperty;

import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import jakarta.persistence.Transient;
import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;

// Pedido da loja: é ao mesmo tempo a tabela do banco e o JSON da API (sem DTO, de propósito).
@Entity
@Table(name = "pedidos")
public class Pedido {

    public enum Status { AGUARDANDO_PAGAMENTO, PAGO, RECUSADO }

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @NotBlank
    private String cliente;

    @NotBlank
    private String item;

    @Min(1)
    @Max(50)
    private int quantidade;

    // O cliente NÃO envia o valor: o servidor calcula quantidade * precoUnitario.
    private BigDecimal valor;

    // Só entra no POST. Não vai para o banco (@Transient) e não aparece na resposta (WRITE_ONLY).
    @Transient
    @NotNull
    @DecimalMin(value = "0", inclusive = false)
    @JsonProperty(access = JsonProperty.Access.WRITE_ONLY)
    private BigDecimal precoUnitario;

    @Enumerated(EnumType.STRING)
    private Status status;

    // Preenchidos depois pelo serviço de pagamentos; por enquanto ficam null.
    private String motivo;
    private String processadoPor;

    private Instant criadoEm;

    public Long getId() { return id; }
    public String getCliente() { return cliente; }
    public void setCliente(String cliente) { this.cliente = cliente; }
    public String getItem() { return item; }
    public void setItem(String item) { this.item = item; }
    public int getQuantidade() { return quantidade; }
    public void setQuantidade(int quantidade) { this.quantidade = quantidade; }
    public BigDecimal getValor() { return valor; }
    public void setValor(BigDecimal valor) { this.valor = valor; }
    public BigDecimal getPrecoUnitario() { return precoUnitario; }
    public void setPrecoUnitario(BigDecimal precoUnitario) { this.precoUnitario = precoUnitario; }
    public Status getStatus() { return status; }
    public void setStatus(Status status) { this.status = status; }
    public String getMotivo() { return motivo; }
    public void setMotivo(String motivo) { this.motivo = motivo; }
    public String getProcessadoPor() { return processadoPor; }
    public void setProcessadoPor(String processadoPor) { this.processadoPor = processadoPor; }
    public Instant getCriadoEm() { return criadoEm; }
    public void setCriadoEm(Instant criadoEm) { this.criadoEm = criadoEm; }
}
