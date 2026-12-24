import { event,openEvents } from './sdk.mts';
const paid = event('paid','billing',{order:'string',amount:'number',sent:'boolean'});
const app = openEvents(':memory:');
app.transaction(tx=>{
  tx.emit(paid,{order:'p1',amount:42,sent:false});
  // @ts-expect-error required order
  tx.emit(paid,{amount:42,sent:false});
  // @ts-expect-error not a numeric amount
  tx.emit(paid,{order:'p1',amount:'42',sent:false});
});
// @ts-expect-error asynchronous transactions are not supported
app.transaction(async tx=>{ tx.insert('orders',{id:1}); });
await app.consume(paid,'shipping',async (data,id)=>{
  data.amount.toFixed();
  data.order.toUpperCase();
  id.toFixed();
  // @ts-expect-error no address on this event
  data.address;
});
