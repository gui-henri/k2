import {OrderCreated} from '@demo/sales-events'
import type {postgres} from './postgres.mts'

export function start(app:ReturnType<typeof postgres>,signal:AbortSignal){
  return app.listen(OrderCreated,'inventory',async (order,eventId)=>{
    if(order.paid)console.log('Evento recebido',eventId,order.id.toFixed(0))
  },{signal})
}
export const status=(app:ReturnType<typeof postgres>)=>app.status(OrderCreated,'inventory')
