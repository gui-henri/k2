import {checkEvolution,event,onDelete,onInsert,onUpdate,postgres,preview,previewEvolve,previewGrant,previewPrune,previewResetToFloor,previewRevoke,type CaptureOperation,type ListenOptions,type ReconnectClient,type ReconnectInfo,type ReconnectOptions,type ResetResult} from './postgres.mts'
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
declare const reconnectClient:ReconnectClient
const reconnectInfoCheck=(info:ReconnectInfo)=>{
  info.topic.toUpperCase()
  info.group.toUpperCase()
  info.attempt.toFixed()
  info.delayMs.toFixed()
  info.reason.toUpperCase()
}
const reconnectOpts:ReconnectOptions={
  connect:async()=>reconnectClient,
  maxAttempts:3,
  initialDelayMs:50,
  maxDelayMs:500,
  onReconnect:reconnectInfoCheck
}
const listenOpts:ListenOptions={signal:new AbortController().signal,reconnect:reconnectOpts}
await app.listen(order,'audit',async data=>{
  data.id.toFixed()
},listenOpts)
await app.listen(order,'audit',async()=>{},{
  reconnect:{
    connect:()=>reconnectClient,
    maxAttempts:3,
    initialDelayMs:50,
    maxDelayMs:500,
    onReconnect:info=>{info.attempt.toFixed();info.reason.toUpperCase()}
  }
})
// @ts-expect-error consume does not accept reconnect options.
await app.consume(order,'billing',async()=>{},{reconnect:reconnectOpts})

const publicSettled=Object.freeze({
  topic:'order.settled',
  owner:'sales',
  fields:Object.freeze({order_id:'bigint',amount:'numeric',paid:'boolean'} as const)
})
const settled=onInsert('settlements',event('order.settled','sales',{order_id:'bigint',amount:'numeric',paid:'boolean'}))
const settledV2=onInsert('settlements',event('order.settled','sales',{order_id:'bigint',amount:'numeric',paid:'boolean',fee:'numeric'}))
const settledReport=checkEvolution(settled,settledV2,
  [{team:'billing',contract:publicSettled,expected:{order_id:'9007199254740993',amount:'42.50',paid:true}}],
  {currentSample:{order_id:'9007199254740993',amount:'42.50',paid:true},nextSample:{order_id:'9007199254740993',amount:'42.50',paid:true,fee:'1.00'}}
)
const settledOk:boolean=settledReport.compatible
void settledOk
// @ts-expect-error Invalid field type decimal is rejected.
event('bad.type','sales',{id:'decimal'})
// @ts-expect-error Public frozen contract cannot preview install SQL.
preview(publicSettled)
// @ts-expect-error Public frozen contract cannot preview evolve SQL.
previewEvolve(publicSettled)
// @ts-expect-error Public frozen contract cannot preview resetToFloor SQL.
previewResetToFloor(publicSettled,'billing')
// @ts-expect-error Public frozen contract cannot call apply.
await app.apply(publicSettled)
// @ts-expect-error Public frozen contract cannot call evolve.
await app.evolve(publicSettled)
// @ts-expect-error Public frozen contract cannot call resetToFloor.
await app.resetToFloor(publicSettled,'billing')
await app.consume(settled,'billing',async data=>{
  data.order_id.toUpperCase()
  data.amount.toUpperCase()
  const paid:boolean=data.paid
  void paid
  // @ts-expect-error bigint is inferred as a string.
  data.order_id.toFixed()
  // @ts-expect-error numeric is inferred as a string.
  data.amount.toFixed()
})
await app.listen(publicSettled,'audit',async data=>{
  data.order_id.toUpperCase()
  data.amount.toUpperCase()
  const paid:boolean=data.paid
  void paid
  // @ts-expect-error bigint is inferred as a string.
  data.order_id.toFixed()
  // @ts-expect-error numeric is inferred as a string.
  data.amount.toFixed()
})

const updatedOrderDef=event('order.updated','sales',{id:'number',total:'numeric',paid:'boolean'})
const deletedOrderDef=event('order.deleted','sales',{id:'number',total:'numeric',paid:'boolean'})
const updatedOrder=onUpdate('orders',updatedOrderDef)
const deletedOrder=onDelete('orders',deletedOrderDef)
const updatedOrderV2=onUpdate('orders',event('order.updated','sales',{id:'number',total:'numeric',paid:'boolean',currency:'string'}))
const deletedOrderV2=onDelete('orders',event('order.deleted','sales',{id:'number',total:'numeric',paid:'boolean',reason:'string'}))
const mutOp1:CaptureOperation=updatedOrder.operation
const mutOp2:CaptureOperation=deletedOrder.operation
const mutOp3:CaptureOperation=order.operation
// @ts-expect-error CaptureOperation only allows insert, update or delete.
const badMutOp:CaptureOperation='truncate'
const mutPreviewUpd:string=preview(updatedOrder)
const mutPreviewDel:string=preview(deletedOrder)
const mutEvolveUpd:string=previewEvolve(updatedOrderV2)
const mutEvolveDel:string=previewEvolve(deletedOrderV2)
const mutGrantUpd:string=previewGrant(updatedOrder,'updater','svc_updater')
const mutGrantDel:string=previewGrant(deletedOrder,'auditor','svc_auditor')
const mutRevokeUpd:string=previewRevoke(updatedOrder,'updater','svc_updater')
const mutRevokeDel:string=previewRevoke(deletedOrder,'auditor','svc_auditor')
const mutPruneUpd:string=previewPrune(updatedOrder,{keep:5})
const mutPruneDel:string=previewPrune(deletedOrder,{keep:5})
const mutResetUpd:string=previewResetToFloor(updatedOrder,'updater')
const mutResetDel:string=previewResetToFloor(deletedOrder,'auditor')
const mutReport=checkEvolution(updatedOrder,updatedOrderV2,[{team:'updater',contract:updatedOrderDef}])
const mutOk:boolean=mutReport.compatible
void mutOp1;void mutOp2;void mutOp3;void badMutOp
void mutPreviewUpd;void mutPreviewDel;void mutEvolveUpd;void mutEvolveDel
void mutGrantUpd;void mutGrantDel;void mutRevokeUpd;void mutRevokeDel
void mutPruneUpd;void mutPruneDel;void mutResetUpd;void mutResetDel;void mutOk
// @ts-expect-error Public contract cannot preview update/delete source SQL.
preview(updatedOrderDef)
// @ts-expect-error Public contract cannot preview delete source SQL.
previewEvolve(deletedOrderDef)
await app.consume(updatedOrder,'updater',async(data,id)=>{
  data.id.toFixed()
  data.total.toUpperCase()
  id.toUpperCase()
  const paid:boolean=data.paid
  void paid
  // @ts-expect-error numeric is inferred as a string.
  data.total.toFixed()
  // @ts-expect-error The private column is never exposed.
  data.secret
})
await app.listen(deletedOrder,'auditor',async(data,id)=>{
  data.id.toFixed()
  data.total.toUpperCase()
  id.toUpperCase()
  const paid:boolean=data.paid
  void paid
  // @ts-expect-error numeric is inferred as a string.
  data.total.toFixed()
  // @ts-expect-error The private column is never exposed.
  data.secret
})
