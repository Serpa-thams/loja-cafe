# Analytics (Ato 4): lê os DOIS tópicos e mantém um painel só na memória.
# Sem banco, sem arquivo, de propósito: ao reiniciar, o painel recomeça do zero.
import json
import os
from collections import Counter

from confluent_kafka import Consumer

GRUPO = os.environ.get("GRUPO", "analytics")
TOPICOS = ["pedidos-criados", "pagamentos-resultados"]

# pedidoId -> {item, quantidade, valor, status}
pedidos = {}


def guardar(topico, dados):
    p = pedidos.setdefault(dados["pedidoId"], {})  # a decisão pode chegar antes do pedido
    if topico == "pedidos-criados":
        p.update(item=dados["item"], quantidade=dados["quantidade"], valor=dados["valor"])
    else:
        p.setdefault("status", dados["status"])  # vale o primeiro status recebido


def painel():
    pagos = [p for p in pedidos.values() if p.get("status") == "APROVADO"]
    faturamento = sum(p["valor"] for p in pagos if "valor" in p)
    vendidos = Counter()
    for p in pedidos.values():
        if "item" in p:
            vendidos[p["item"]] += p["quantidade"]
    campeao = vendidos.most_common(1)[0] if vendidos else None
    print("┌─ PAINEL ─────────────────────────────")
    print(f"│ Pedidos vistos : {len(pedidos)}")
    print(f"│ Pagos          : {len(pagos)}")
    print(f"│ Faturamento    : R$ {faturamento:.2f}")
    print(f"│ Mais vendido   : {f'{campeao[0]} ({campeao[1]} un.)' if campeao else '-'}")
    print("└──────────────────────────────────────", flush=True)


consumidor = Consumer({
    "bootstrap.servers": "localhost:9092",
    "group.id": GRUPO,
    "auto.offset.reset": "earliest",
    "broker.address.family": "v4",
})
consumidor.subscribe(TOPICOS)
print(f"[analytics] grupo '{GRUPO}' lendo {', '.join(TOPICOS)} (Ctrl+C para sair)", flush=True)

try:
    while True:
        lote = consumidor.consume(100, timeout=1.0)
        for msg in lote:
            if msg.error():
                print(f"[analytics] erro do Kafka: {msg.error()}", flush=True)
                continue
            dados = json.loads(msg.value().decode("utf-8"))
            guardar(msg.topic(), dados)
            print(f"{msg.topic()} · partição {msg.partition()} · offset {msg.offset()} · "
                  f"pedido {dados['pedidoId']}", flush=True)
        if lote:
            painel()
except KeyboardInterrupt:
    pass
finally:
    consumidor.close()
    print("[analytics] consumidor fechado")
