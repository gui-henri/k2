import {event,onInsert,postgres} from './postgres.mts'
const order=onInsert('orders',event('order.created','sales',{id:'number',paid:'boolean'}))
declare const app:ReturnType<typeof postgres>
await app.consume(order,'billing',async(data,id)=>{
  data.id.toFixed()
  id.toUpperCase()
  const paid:boolean=data.paid
  // @ts-expect-error The private column is never exposed.
  data.secret
  // @ts-expect-error Positions are decimal strings.
  id.toFixed()
})
await app.listen(order,'audit',async data=>{
  // @ts-expect-error ID has been inferred as a number.
  data.id.toUpperCase()
})
