import { types } from 'node:util';

const accepts = new Map([
  ['string', value => typeof value === 'string'],
  ['boolean', value => typeof value === 'boolean'],
  ['number', Number.isFinite],
  ['BRL.cent', Number.isSafeInteger],
  ['BRL.real', Number.isFinite]
]);

const migrations = {
  UNKNOWN_CONSUMER: 'Solicite à equipe a projeção de cada versão ativa antes de publicar.',
  UNREGISTERED_CONSUMER: 'Confirme a assinatura com a equipe e atualize o inventário.',
  FIELD_MISSING: 'Publique o campo em todos os produtores antes de exigi-lo nos consumidores.',
  UNIT_MISMATCH: 'Preserve a unidade antiga. Publique a nova em outro campo e migre os leitores gradualmente.',
  TYPE_MISMATCH: 'Mantenha o campo atual e publique o novo tipo em outro campo até migrar todos os leitores.',
  EXAMPLE_MISMATCH: 'Confira a conversão do valor para o mesmo pedido sintético e corrija o produtor ou a expectativa.'
};

function requireValid(condition) {
  if (!condition) throw new TypeError('INVALID_CONTRACT');
}

function identifier(name) {
  requireValid(typeof name === 'string' && /^[A-Za-z][A-Za-z0-9_-]*(?:\.[A-Za-z0-9_-]+)*$/.test(name) &&
    !['constructor','prototype','__proto__'].includes(name));
}

// Só registros JSON planos, sem propriedades ocultas ou computadas.
function record(value, required) {
  requireValid(value && typeof value === 'object' && !types.isProxy(value) &&
    Object.getPrototypeOf(value) === Object.prototype);
  const names = Reflect.ownKeys(value);
  requireValid(names.length && (!required || names.length === required.length));
  for (const name of names) {
    identifier(name);
    const descriptor = Object.getOwnPropertyDescriptor(value, name);
    requireValid(descriptor.enumerable && Object.hasOwn(descriptor,'value') &&
      (!required || required.includes(name)));
  }
  return names;
}

function list(value, allowEmpty = false) {
  requireValid(!types.isProxy(value) && Array.isArray(value) && (allowEmpty || value.length) &&
    Object.getPrototypeOf(value) === Array.prototype && Reflect.ownKeys(value).length === value.length + 1);
  for (let i = 0; i < value.length; i++) {
    const descriptor = Object.getOwnPropertyDescriptor(value, i);
    requireValid(descriptor?.enumerable && Object.hasOwn(descriptor,'value'));
  }
}

function validateVersions(entries, consumer) {
  const seen = new Set();
  for (const entry of entries) {
    record(entry, consumer ? ['team','version','fields','expected'] : ['version','fields','sample']);
    if (consumer) identifier(entry.team);
    requireValid(Number.isSafeInteger(entry.version) && entry.version > 0);
    const id = (consumer ? entry.team : '') + ':' + entry.version;
    requireValid(!seen.has(id));
    seen.add(id);
    const fields = record(entry.fields);
    const example = consumer ? entry.expected : entry.sample;
    record(example, fields);
    for (const field of fields) {
      const check = accepts.get(entry.fields[field]);
      requireValid(check && check(example[field]));
    }
  }
}

function compare(producer, consumer, field) {
  if (!Object.hasOwn(producer.fields, field)) return 'FIELD_MISSING';
  const actual = producer.fields[field];
  const expected = consumer.fields[field];
  if (actual !== expected) {
    if (actual.startsWith('BRL.') && expected.startsWith('BRL.')) return 'UNIT_MISMATCH';
    return 'TYPE_MISMATCH';
  }
  if (producer.sample[field] !== consumer.expected[field]) return 'EXAMPLE_MISMATCH';
}

export function analyze(input) {
  record(input, ['topic','owner','subscribers','producers','consumers']);
  const {topic,owner,subscribers,producers,consumers} = input;
  identifier(topic);
  identifier(owner);
  list(subscribers);
  list(producers);
  list(consumers, true);
  subscribers.forEach(identifier);
  const registered = new Set(subscribers);
  requireValid(registered.size === subscribers.length);
  validateVersions(producers, false);
  validateVersions(consumers, true);

  const issues = [];
  function report(code, team, detail = {}) {
    issues.push({code,team,...detail,migration:migrations[code]});
  }
  const known = new Set(consumers.map(c => c.team));
  for (const team of registered) {
    if (!known.has(team)) report('UNKNOWN_CONSUMER',team);
  }
  for (const team of known) {
    if (!registered.has(team)) report('UNREGISTERED_CONSUMER',team);
  }
  // Durante a implantação gradual, qualquer par de versões ativas pode se encontrar.
  for (const producer of producers) {
    for (const consumer of consumers) {
      for (const field of Object.keys(consumer.fields)) {
        const code = compare(producer,consumer,field);
        if (code) report(code,consumer.team,{
          field, producerVersion:producer.version, consumerVersion:consumer.version
        });
      }
    }
  }
  return {topic,owner,issues};
}
