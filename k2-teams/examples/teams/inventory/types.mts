import {OrderCreated} from '@demo/sales-events'
import type {postgres} from './postgres.mts'
declare const app:ReturnType<typeof postgres>
// @ts-expect-error A public event cannot install a trigger.
await app.apply(OrderCreated)
// @ts-expect-error Physical binding is private to the producer.
OrderCreated.table
await app.consume(OrderCreated,'inventory',async order=>{
  const paid:boolean=order.paid
  const id:number=order.id
  // @ts-expect-error No internal fields in the public event.
  order.secret
  // @ts-expect-error id is numeric.
  order.id.toUpperCase()
})
