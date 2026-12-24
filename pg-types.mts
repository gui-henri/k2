import {checkEvolution,event,onInsert,postgres,previewEvolve,previewGrant,previewPrune,previewRevoke} from './postgres.mts'
const order=onInsert('orders',event('order.created','sales',{id:'number',paid:'boolean'}))
const orderV2=onInsert('orders',event('order.created','sales',{id:'number',paid:'boolean',currency:'string'}))
declare const app:ReturnType<typeof postgres>
const evolveSql:string=previewEvolve(orderV2)
const pruneSql:string=previewPrune(order,{keep:10})
const grantSql:string=previewGrant(order,'billing','svc_billing')
const revokeSql:string=previewRevoke(order,'billing','svc_billing')
const report=checkEvolution(order,orderV2,[{team:'billing',contract:order}])
const ok:boolean=report.compatible
void evolveSql;void pruneSql;void grantSql;void revokeSql;void ok
await app.evolve(orderV2)
const pruned=await app.prune(order,{keep:10})
const deletedCount:string=pruned.deleted
const globalRet=await app.retention(order)
const groupRet=await app.retention(order,'billing')
const exp:string=groupRet.expired
void deletedCount;void globalRet.retained;void exp
await app.grant(order,'billing','svc_billing')
await app.revoke(order,'billing','svc_billing')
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
