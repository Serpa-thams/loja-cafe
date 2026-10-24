# Pagamentos simulado (Ato 3: lê pedidos-criados do Kafka e publica em pagamentos-resultados).
# Contratos em specs/pagamentos.md e specs/eventos.md.
import json
import os
import threading
import time
from datetime import datetime, timezone

from confluent_kafka import Consumer, Producer
from flask import Flask, jsonify

INSTANCIA = os.environ.get("INSTANCIA", "caixa-1")
PORTA = int(os.environ.get("PORTA", "5001"))
LIMITE = 100.00
BROKER = "localhost:9092"
TOPICO_PEDIDOS = "pedidos-criados"
TOPICO_RESULTADOS = "pagamentos-resultados"

app = Flask(__name__)
parar = threading.Event()   # o Ctrl+C acende isto e o consumidor sai do laço
processados = []            # o que ESTA instância decidiu (para GET /pagamentos)
trava = threading.Lock()


def decidir(valor):
    if valor <= LIMITE:
        return "APROVADO", None
    return "RECUSADO", "limite do cartão de teste"


def consumir():
    consumidor = Consumer({
        "bootstrap.servers": BROKER,
        "group.id": "pagamentos",
        "auto.offset.reset": "earliest",
        "broker.address.family": "v4",
    })
    # murmur2_random: mesma chave -> mesma partição, igual ao cliente Java.
    produtor = Producer({
        "bootstrap.servers": BROKER,
        "partitioner": "murmur2_random",
        "broker.address.family": "v4",
    })
    consumidor.subscribe([TOPICO_PEDIDOS])
    print(f"[{INSTANCIA}] ouvindo {TOPICO_PEDIDOS} no grupo 'pagamentos'", flush=True)
    try:
        while not parar.is_set():
            msg = consumidor.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                print(f"[{INSTANCIA}] erro do Kafka: {msg.error()}", flush=True)
                continue

            pedido = json.loads(msg.value().decode("utf-8"))
            time.sleep(3)  # "falando com o banco"
            status, motivo = decidir(pedido["valor"])

            resultado = {
                "versao": 1,
                "pedidoId": pedido["pedidoId"],
                "status": status,
                "motivo": motivo,
                "instancia": INSTANCIA,
                "processadoEm": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            }
            produtor.produce(TOPICO_RESULTADOS, key=msg.key(),
                             value=json.dumps(resultado, ensure_ascii=False).encode("utf-8"))
            produtor.flush()

            with trava:
                processados.append({**resultado, "particao": msg.partition(), "offset": msg.offset()})
            print(f"[{INSTANCIA}] partição {msg.partition()} · offset {msg.offset()} · "
                  f"pedido {pedido['pedidoId']} -> {status}", flush=True)
    finally:
        consumidor.close()  # sai do grupo na hora, sem esperar a sessão expirar


@app.get("/pagamentos")
def listar():
    with trava:
        return jsonify(instancia=INSTANCIA, processados=list(processados))


@app.get("/saude")
def saude():
    return jsonify(ok=True, instancia=INSTANCIA)


if __name__ == "__main__":
    thread = threading.Thread(target=consumir)
    thread.start()
    try:
        app.run(port=PORTA, use_reloader=False)
    finally:
        parar.set()
        thread.join()
