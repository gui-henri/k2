import { event, onInsert, preview } from '../postgres.mts'
import type { postgres } from '../postgres.mts'

export const created = onInsert('orders', event('order.created', 'sales', {
  id: 'number',
  paid: 'boolean'
}))

export const installSQL = () => preview(created)

// A aplicação decide o efeito. Este exemplo exibe apenas a posição pública.
export async function listen(app:ReturnType<typeof postgres>, signal:AbortSignal) {
  await app.listen(created, 'audit', async (order, id) => {
    const paid: boolean = order.paid
    if (paid) console.log('Pedido pago recebido no evento', id)
    else console.log('Pedido pendente recebido no evento', id)
  }, {signal})
}
