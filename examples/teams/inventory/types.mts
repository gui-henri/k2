import {OrderCreated,OrderSettled} from '@demo/sales-events'
import {previewEvolve,previewGrant,previewPrune,previewRevoke,type postgres} from './postgres.mts'
declare const app:ReturnType<typeof postgres>
// @ts-expect-error A public event cannot install a trigger.
await app.apply(OrderCreated)
// @ts-expect-error A public event cannot evolve a trigger.
await app.evolve(OrderCreated)
// @ts-expect-error A public event cannot preview evolution SQL.
previewEvolve(OrderCreated)
// @ts-expect-error A public event cannot prune events.
await app.prune(OrderCreated)
// @ts-expect-error A public event cannot preview prune SQL.
previewPrune(OrderCreated)
const globalRet=await app.retention(OrderCreated)
const groupRet=await app.retention(OrderCreated,'inventory')
void globalRet.floor;void groupRet.expired
// @ts-expect-error A public event cannot grant consumer permissions.
await app.grant(OrderCreated,'inventory','svc_inventory')
// @ts-expect-error A public event cannot revoke consumer permissions.
await app.revoke(OrderCreated,'inventory','svc_inventory')
// @ts-expect-error A public event cannot preview permission SQL.
previewGrant(OrderCreated,'inventory','svc_inventory')
// @ts-expect-error A public event cannot preview revoke SQL.
previewRevoke(OrderCreated,'inventory','svc_inventory')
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
// @ts-expect-error A public event cannot install a trigger.
await app.apply(OrderSettled)
await app.consume(OrderSettled,'inventory',async settled=>{
  const orderId:string=settled.order_id
  const amount:string=settled.amount
  const paid:boolean=settled.paid
  void orderId;void amount;void paid
  // @ts-expect-error bigint is delivered as a decimal string.
  settled.order_id.toFixed()
  // @ts-expect-error numeric is delivered as a decimal string.
  settled.amount.toFixed()
})
