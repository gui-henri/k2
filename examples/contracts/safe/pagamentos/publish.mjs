import { event } from '../../../../kit.mts';

// Boundary exercised by CI. The input amount is always in cents.
const paid = event('pedido.pago','pagamentos',{
  pedido:'string', amount:'number', amountReais:'number'
});

export function publish(log, pedido, cents) {
  if (!Number.isSafeInteger(cents)) throw TypeError('EXPECTED_CENTS');
  return paid.emit(log,{pedido,amount:cents,amountReais:cents/100});
}
