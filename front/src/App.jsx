import { useEffect, useState } from 'react'
import { criarPedido, listarPedidos } from './api.js'

// Cardápio fixo da vitrine.
const CARDAPIO = [
  { nome: 'Café coado', preco: 8.5 },
  { nome: 'Cappuccino', preco: 12.0 },
  { nome: 'Pão de queijo', preco: 6.0 },
  { nome: 'Bolo de cenoura', preco: 9.5 },
]

const STATUS = {
  AGUARDANDO_PAGAMENTO: { texto: 'Aguardando pagamento', classe: 'aguardando' },
  PAGO: { texto: 'Pago', classe: 'pago' },
  RECUSADO: { texto: 'Recusado', classe: 'recusado' },
}

const moeda = (v) => v.toLocaleString('pt-BR', { style: 'currency', currency: 'BRL' })

export default function App() {
  const [cliente, setCliente] = useState('')
  const [item, setItem] = useState(CARDAPIO[0].nome)
  const [quantidade, setQuantidade] = useState(1)
  const [enviando, setEnviando] = useState(false)
  const [tempoMs, setTempoMs] = useState(null)
  const [erro, setErro] = useState(null)
  const [pedidos, setPedidos] = useState([])

  const preco = CARDAPIO.find((c) => c.nome === item).preco
  const total = preco * quantidade

  // Atualiza a lista a cada 2 segundos.
  useEffect(() => {
    async function atualizar() {
      try {
        setPedidos(await listarPedidos())
      } catch (e) {
        setErro(e.message)
      }
    }
    atualizar()
    const timer = setInterval(atualizar, 2000)
    return () => clearInterval(timer)
  }, [])

  async function enviar(e) {
    e.preventDefault()
    setEnviando(true)
    setErro(null)
    const inicio = performance.now()
    try {
      await criarPedido({ cliente: cliente.trim(), item, quantidade, precoUnitario: preco })
      setTempoMs(Math.round(performance.now() - inicio))
      setPedidos(await listarPedidos())
    } catch (e) {
      setTempoMs(Math.round(performance.now() - inicio))
      setErro(e.message)
    } finally {
      setEnviando(false)
    }
  }

  return (
    <main>
      <h1>☕ Loja Café</h1>

      {erro && <div className="erro">{erro}</div>}

      <form onSubmit={enviar}>
        <label>
          Nome do cliente
          <input value={cliente} onChange={(e) => setCliente(e.target.value)} required />
        </label>

        <label>
          Item
          <select value={item} onChange={(e) => setItem(e.target.value)}>
            {CARDAPIO.map((c) => (
              <option key={c.nome} value={c.nome}>
                {c.nome} — {moeda(c.preco)}
              </option>
            ))}
          </select>
        </label>

        <label>
          Quantidade (1 a 50)
          <input
            type="number"
            min="1"
            max="50"
            value={quantidade}
            onChange={(e) => setQuantidade(Math.min(50, Math.max(1, Number(e.target.value) || 1)))}
          />
        </label>

        <p className="total">Total: <strong>{moeda(total)}</strong></p>

        <button type="submit" disabled={enviando}>
          {enviando ? 'Enviando…' : 'Fazer pedido'}
        </button>

        {tempoMs !== null && <p className="tempo">A API respondeu em {tempoMs} ms</p>}
      </form>

      <h2>Pedidos</h2>
      <table>
        <thead>
          <tr>
            <th>Id</th><th>Cliente</th><th>Item</th><th>Valor</th>
            <th>Status</th><th>Motivo</th><th>Processado por</th>
          </tr>
        </thead>
        <tbody>
          {pedidos.map((p) => {
            const s = STATUS[p.status] ?? { texto: p.status, classe: '' }
            return (
              <tr key={p.id}>
                <td>{p.id}</td>
                <td>{p.cliente}</td>
                <td>{p.quantidade}× {p.item}</td>
                <td>{moeda(p.valor)}</td>
                <td><span className={`status ${s.classe}`}>{s.texto}</span></td>
                <td>{p.motivo ?? '—'}</td>
                <td>{p.processadoPor ?? '—'}</td>
              </tr>
            )
          })}
        </tbody>
      </table>
    </main>
  )
}
