import { OrderCreated } from './teams/sales-events/dist/index.mjs'
import { onInsert, preview } from '../postgres.mts'
import type { postgres } from '../postgres.mts'

export const created = onInsert('orders', OrderCreated)

export const installSQL = () => preview(created)

// A aplicação decide o efeito. Este exemplo exibe apenas a posição pública.
export async function listen(app:ReturnType<typeof postgres>, signal:AbortSignal) {
  await app.listen(OrderCreated, 'audit', async (order, id) => {
    const paid: boolean = order.paid
    if (paid) console.log('Pedido pago recebido no evento', id)
    else console.log('Pedido pendente recebido no evento', id)
  }, {signal})
}
