import { Log } from './engine.mjs';
import { event } from './kit.mts';

const log = new Log(':memory:');
const paid = event('pedido.pago.v1','pagamentos',{pedido:'string',centavos:'number'});
const report = data => console.log(JSON.stringify(data));
try {
  const id = paid.emit(log,{pedido:'p1',centavos:4200});
  paid.next(log,'estoque', () => {});
  try {
    paid.next(log,'entrega', () => { throw new Error('CEP ausente'); });
  } catch (error) {
    if (error.message !== 'CEP ausente') throw error;
    report({code:'HANDLER_FAILED', topic:paid.topic, owner:paid.owner, id,
      group:'entrega', reason:error.message, entrega:paid.status(log,'entrega'),
      estoque:paid.status(log,'estoque')});
  }
  paid.next(log,'entrega', (_,retryId) => { report({code:'RETRY',retryId}); });
  report({code:'DONE',entrega:paid.status(log,'entrega')});
} finally { log.close(); }
