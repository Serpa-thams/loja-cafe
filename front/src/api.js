// Todas as chamadas à pedidos-api (contrato em specs/api.md).
const URL_API = 'http://localhost:8080'

// Cria um pedido. Lança Error com o status HTTP se a API não responder 2xx.
export async function criarPedido(pedido) {
  const resposta = await fetch(`${URL_API}/pedidos`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(pedido),
  })
  if (!resposta.ok) throw new Error(`Erro ${resposta.status} ao criar o pedido`)
  return resposta.json()
}

// Lista os pedidos, mais novo primeiro.
export async function listarPedidos() {
  const resposta = await fetch(`${URL_API}/pedidos`)
  if (!resposta.ok) throw new Error(`Erro ${resposta.status} ao listar os pedidos`)
  return resposta.json()
}
