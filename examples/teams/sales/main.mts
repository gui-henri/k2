import {OrderCreated} from '@demo/sales-events'
import {onInsert,preview} from './postgres.mts'
import type {postgres} from './postgres.mts'

const source=onInsert('orders',OrderCreated)
export const install=(app:ReturnType<typeof postgres>)=>app.apply(source)
export const sql=preview(source)
