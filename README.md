# ☕ Loja Café — pedidos e pagamentos orientados a eventos

Sistema de pedidos de uma cafeteria em que **pedidos, pagamentos e analytics conversam por eventos no Apache Kafka**, com **outbox pattern** para não perder nenhum evento.

O projeto evolui em "atos": começa com uma chamada HTTP síncrona entre os serviços e termina orientado a eventos. A comparação entre os dois é o objetivo do projeto.

![Java 21](https://img.shields.io/badge/Java-21-orange) ![Spring Boot](https://img.shields.io/badge/Spring%20Boot-Kafka%20·%20JPA-6DB33F) ![Kafka](https://img.shields.io/badge/Apache%20Kafka-3.9%20KRaft-231F20) ![Python](https://img.shields.io/badge/Python-Flask%20·%20confluent--kafka-3776AB) ![React](https://img.shields.io/badge/React-Vite-61DAFB) ![Docker](https://img.shields.io/badge/Docker-compose-2496ED)

---

## O problema

O serviço de pagamentos demora **~3 segundos** para "falar com o banco".

- **Ato 2 (HTTP síncrono):** o `POST /pedidos` esperava esse tempo todo. Se o serviço de pagamentos caísse, o pedido falhava junto.
- **Ato 3 em diante (eventos):** o pedido é gravado e a API **responde na hora** (`201`, status `AGUARDANDO_PAGAMENTO`). O pagamento é processado de forma assíncrona e o status muda para `PAGO` ou `RECUSADO` quando o resultado chega. Se o pagamento estiver fora do ar, os pedidos ficam esperando no Kafka e são processados quando ele voltar.

## Arquitetura

```mermaid
flowchart LR
    U([Cliente]) --> F[front<br/>React + Vite]
    F -- "POST /pedidos<br/>GET /pedidos" --> P

    subgraph P[pedidos-api · Spring Boot]
        C[Controller] -- "mesma transação" --> DB[(H2<br/>pedidos + outbox)]
        O[Publicador da outbox<br/>@Scheduled 1s] -- lê pendentes --> DB
        L[Listener] -- atualiza status --> DB
    end

    O -- "pedidos-criados" --> K{{Apache Kafka<br/>3 partições}}
    K -- "pedidos-criados<br/>grupo: pagamentos" --> PG[pagamentos-py<br/>Flask · caixa-1, caixa-2…]
    PG -- "pagamentos-resultados" --> K
    K -- "pagamentos-resultados<br/>grupo: pedidos-api" --> L
    K -- "os dois tópicos<br/>grupo: analytics" --> A[analytics-py<br/>painel de faturamento]
```

| Serviço | Stack | Papel |
|---|---|---|
| `pedidos-api` | Java 21, Spring Boot 4, Spring Data JPA, Spring Kafka, Bean Validation, H2 | API REST de pedidos; publica `pedidos-criados` via outbox; consome `pagamentos-resultados` |
| `pagamentos-py` | Python, Flask, confluent-kafka | Aprova até R$ 100 e recusa acima disso; pode rodar em várias instâncias no mesmo grupo |
| `analytics-py` | Python, confluent-kafka | Lê o histórico dos dois tópicos e mostra pedidos, pagos, faturamento e o item mais vendido |
| `front` | React, Vite | Faz pedidos e acompanha o status |
| `infra` | Docker Compose, Kafka 3.9 (KRaft, sem Zookeeper), Kafka UI | Broker e painel |

## Decisões técnicas

**Outbox pattern.** Gravar o pedido no banco e publicar no Kafka são duas operações separadas. Se a API cair entre uma e outra, o evento se perde. Por isso, o `POST /pedidos` grava **o pedido e o evento (tabela `outbox`) na mesma transação**. Um agendador publica os eventos pendentes a cada 1 s. Se o Kafka estiver fora do ar, o evento continua pendente e é reenviado na rodada seguinte.
→ [`KafkaPedidos.java`](pedidos-api/src/main/java/br/com/lojacafe/pedidos/KafkaPedidos.java), [`PedidosController.java`](pedidos-api/src/main/java/br/com/lojacafe/pedidos/PedidosController.java)

**Idempotência.** A outbox garante entrega *at-least-once*, então um evento pode chegar duas vezes. O listener só atualiza pedidos que ainda estão em `AGUARDANDO_PAGAMENTO`, e um resultado repetido é ignorado. O analytics segue a mesma regra: vale o primeiro status recebido.

**Chave = `pedidoId`.** Todos os eventos de um mesmo pedido caem na mesma partição, o que mantém a ordem. O produtor Python usa o particionador `murmur2_random`, o mesmo cálculo do cliente Java.

**Escala por grupo de consumidores.** Duas instâncias de pagamentos (`caixa-1`, `caixa-2`) no grupo `pagamentos` dividem as partições entre si. O campo `processadoPor` mostra qual instância decidiu cada pedido.

**Replay.** O analytics roda em um grupo próprio, com `auto.offset.reset=earliest`. Mesmo subindo depois, ele lê todo o histórico. Também dá para zerar o offset e reprocessar tudo (comando abaixo).

**Contratos primeiro.** API, eventos e regras de pagamento foram escritos como spec antes do código, em [`specs/`](specs). O desenvolvimento seguiu *Spec-Driven Development* com agente de IA (Claude Code): eu escrevo a spec, o agente gera o código e eu reviso. As instruções do agente estão em [`CLAUDE.md`](CLAUDE.md) e [`AGENTS.md`](AGENTS.md).

## Como rodar

Pré-requisitos: Docker, Java 21, Node.js e Python 3. Use um terminal para cada serviço, todos a partir da pasta `loja-cafe/`.

```bash
# 1. Kafka + painel (http://localhost:8090)
cd infra && docker compose up -d --wait

# 2. API de pedidos (porta 8080)
cd pedidos-api && ./mvnw spring-boot:run          # Windows: mvnw.cmd spring-boot:run

# 3. Pagamentos (porta 5001)
cd pagamentos-py && python -m venv .venv && source .venv/bin/activate   # Windows: .venv\Scripts\activate
pip install -r requirements.txt && python app.py

# 4. Front (http://localhost:5173)
cd front && npm install && npm run dev

# 5. Analytics (opcional)
cd analytics-py && python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt && python analytics.py
```

Guia completo, com segunda instância de pagamentos e replay: [`COMO-RODAR.md`](COMO-RODAR.md).

### Testando pela linha de comando
```bash
curl -X POST http://localhost:8080/pedidos -H "Content-Type: application/json" \
  -d '{"cliente":"Ana","item":"Café coado","quantidade":2,"precoUnitario":8.50}'
# → 201, status AGUARDANDO_PAGAMENTO ... ~3 s depois, GET /pedidos mostra PAGO

curl http://localhost:8080/pedidos
```

## O que testar
- Faça um pedido de até R$ 100 (é aprovado) e outro acima de R$ 100 (é recusado com motivo).
- **Derrube o `pagamentos-py`** e faça pedidos: a API continua respondendo na hora. Suba de novo e os pedidos são processados.
- **Derrube o Kafka** e faça pedidos: eles ficam pendentes na outbox e são publicados quando o broker volta.
- Suba uma segunda instância de pagamentos (`INSTANCIA=caixa-2 PORTA=5002 python app.py`) e veja as partições serem divididas.
- Reprocesse todo o histórico no analytics:
  ```bash
  docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:19092 \
    --group analytics --all-topics --reset-offsets --to-earliest --execute
  ```

## Próximos passos
- [ ] Trocar H2 por PostgreSQL e versionar o schema com Flyway
- [ ] Testes de integração com Testcontainers (Kafka + banco)
- [ ] Dead letter topic para mensagens que falham repetidamente
- [ ] Documentação da API com OpenAPI/Swagger
- [ ] CI com GitHub Actions (build + testes)

---

Projeto desenvolvido na formação **Backend Moderno, Agentes de IA e Cloud** (programa AI · João Pessoa).
Autora: **Thamiris Serpa** · [LinkedIn](https://www.linkedin.com/in/thamiris-serpa) · [GitHub](https://github.com/Serpa-thams)
