import { Log } from './engine.mjs';
import { event } from './kit.mts';
const log = new Log(':memory:');
const paid = event('paid.v1','billing',{amount:'number'});
paid.emit(log,{amount:1});
paid.next(log,'shipping', data => { data.amount.toFixed(); });
// @ts-expect-error numerical amount required
paid.emit(log,{amount:'1'});
// @ts-expect-error synchronous handlers only
paid.next(log,'shipping',async () => {});
declare const kind: 'string' | 'number';
const mixed = event('mixed','billing',{value:kind});
mixed.next(log,'shipping', data => {
  const check: string | number = data.value;
});
