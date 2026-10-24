# Pagamentos simulado (Ato 2: chamado por HTTP, síncrono). Contrato em specs/pagamentos.md.
import os
import time

from flask import Flask, jsonify, request

INSTANCIA = os.environ.get("INSTANCIA", "caixa-1")
PORTA = int(os.environ.get("PORTA", "5001"))
LIMITE = 100.00

app = Flask(__name__)


@app.post("/pagamentos")
def pagar():
    dados = request.get_json()
    pedido_id = dados["pedidoId"]
    valor = dados["valor"]

    time.sleep(3)  # "falando com o banco"

    if valor <= LIMITE:
        status, motivo = "APROVADO", None
    else:
        status, motivo = "RECUSADO", "limite do cartão de teste"

    print(f"[{INSTANCIA}] pedido {pedido_id} valor {valor:.2f} -> {status}", flush=True)
    return jsonify(pedidoId=pedido_id, status=status, motivo=motivo, instancia=INSTANCIA)


@app.get("/saude")
def saude():
    return jsonify(ok=True, instancia=INSTANCIA)


if __name__ == "__main__":
    app.run(port=PORTA)
