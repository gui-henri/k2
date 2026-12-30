import {OrderCreated,OrderSettled} from '@demo/sales-events'
import type {postgres} from './postgres.mts'

export function start(app:ReturnType<typeof postgres>,signal:AbortSignal){
  return app.listen(OrderCreated,'inventory',async (order,eventId)=>{
    if(order.paid)console.log('Evento recebido',eventId,order.id.toFixed(0))
  },{signal})
}
export const status=(app:ReturnType<typeof postgres>)=>app.status(OrderCreated,'inventory')
export function consumeSettled(
  app:ReturnType<typeof postgres>,
  onEvent:(data:{order_id:string,amount:string,paid:boolean},eventId:string)=>void|Promise<void>
){
  return app.consume(OrderSettled,'inventory',onEvent)
}
export const statusSettled=(app:ReturnType<typeof postgres>)=>app.status(OrderSettled,'inventory')
