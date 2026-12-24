import { types } from 'node:util';
import { Log } from './engine.mjs';

const sample = {
  version: 1, topic: 'pedido.pago.v1', group: 'financeiro',
  pedido: 'p1', centavos: 4200
};

// Somente dados JSON planos. Nunca invoque getters ou plugins da fixture.
export function validate(input) {
  const invalid = new TypeError('INVALID_FIXTURE');
  if (!input || typeof input !== 'object' || types.isProxy(input) ||
      Object.getPrototypeOf(input) !== Object.prototype ||
      Reflect.ownKeys(input).length !== Object.keys(sample).length + 2) throw invalid;
  function read(key) {
    const field = Object.getOwnPropertyDescriptor(input, key);
    if (!field?.enumerable || !Object.hasOwn(field, 'value')) throw invalid;
    return field.value;
  }
  for (const [key, value] of Object.entries(sample)) {
    if (read(key) !== value) throw invalid;
  }
  const eventId = read('eventId');
  const cursor = read('cursor');
  if (!Number.isSafeInteger(eventId) || !Number.isSafeInteger(cursor) ||
      cursor < 0 || cursor >= eventId) throw invalid;
  return { ...sample, eventId, cursor };
}

// O destino sobrevive ao rollback do log, mas só existe durante este replay.
function fakeDestination(mode) {
  const ledger = [];
  function charge({ eventId, pedido, centavos }) {
    const key = 'charge:' + eventId;
    if (mode === 'fixed' && ledger.some(entry => entry.key === key)) return;
    ledger.push({ key, pedido, centavos });
  }
  return { charge, count: () => ledger.length };
}

export function replay(fixture, mode) {
  if (mode !== 'control' && mode !== 'fixed') throw new TypeError('INVALID_MODE');
  const { topic, group, eventId, cursor, pedido, centavos } = validate(fixture);
  const destination = fakeDestination(mode);
  const log = new Log(':memory:');
  const failure = new Error('AFTER_CHARGE');
  let attempts = 0;
  function handle({ payload }) {
    attempts++;
    destination.charge(payload);
    if (attempts === 1) throw failure;
  }
  try {
    const localId = log.append(topic, { eventId, pedido, centavos });
    try {
      log.consume(topic, group, handle);
      throw new Error('EXPECTED_FAILURE');
    } catch (error) {
      if (error !== failure) throw error;
    }
    if (log.status(topic, group).cursor !== 0 || !log.consume(topic, group, handle) ||
        attempts !== 2 || log.status(topic, group).cursor !== localId) {
      throw new Error('INVALID_REDELIVERY');
    }
    const effects = destination.count();
    if (effects < 1) throw new Error('MISSING_EFFECT');
    const code = effects === 1 ? 'REPLAY_OK' : 'DUPLICATE_EFFECT';
    return { code, attempts, effects, eventId, topic, group, cursor };
  } finally {
    log.close();
  }
}
