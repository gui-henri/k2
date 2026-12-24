import {checkEvolution,event,onInsert,postgres,previewEvolve,previewGrant,previewPrune,previewResetToFloor,previewRevoke,type ResetResult} from './postgres.mts'
const publicOrder=event('order.created','sales',{id:'number',paid:'boolean'})
const order=onInsert('orders',publicOrder)
const orderV2=onInsert('orders',event('order.created','sales',{id:'number',paid:'boolean',currency:'string'}))
declare const app:ReturnType<typeof postgres>
const evolveSql:string=previewEvolve(orderV2)
const pruneSql:string=previewPrune(order,{keep:10})
const resetSql:string=previewResetToFloor(order,'billing')
// @ts-expect-error Public contract cannot preview resetToFloor.
previewResetToFloor(publicOrder,'billing')
const grantSql:string=previewGrant(order,'billing','svc_billing')
const revokeSql:string=previewRevoke(order,'billing','svc_billing')
const report=checkEvolution(order,orderV2,[{team:'billing',contract:order}])
const ok:boolean=report.compatible
void evolveSql;void pruneSql;void resetSql;void grantSql;void revokeSql;void ok
await app.evolve(orderV2)
const pruned=await app.prune(order,{keep:10})
const deletedCount:string=pruned.deleted
const resetResult:ResetResult=await app.resetToFloor(order,'billing')
const resetGroup:string=resetResult.group
const resetFrom:string=resetResult.fromPos
const resetTo:string=resetResult.toPos
const resetSkipped:string=resetResult.skipped
const resetDone:boolean=resetResult.reset
// @ts-expect-error Public contract cannot call resetToFloor.
await app.resetToFloor(publicOrder,'billing')
const globalRet=await app.retention(order)
const groupRet=await app.retention(order,'billing')
const exp:string=groupRet.expired
void deletedCount;void resetGroup;void resetFrom;void resetTo;void resetSkipped;void resetDone;void globalRet.retained;void exp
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
