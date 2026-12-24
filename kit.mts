import type { Log } from './engine.mjs';

type Fields = Record<string, 'string' | 'number' | 'boolean'>;
type Primitives = { string: string, number: number, boolean: boolean };
type Data<F extends Fields> = { [K in keyof F]: Primitives[F[K]] };

// Flat records only. Consumers may read old records with extra fields.
export function event<const F extends Fields>(topic: string, owner: string, fields: F) {
  if (!owner?.trim() || !Object.keys(fields).length ||
      Object.values(fields).some(v => !['number','string','boolean'].includes(v))) {
    throw new TypeError('Contrato inválido');
  }
  const schema = Object.freeze({...fields});
  function validate(data: unknown, strict: boolean): asserts data is Data<F> {
    if (!data || typeof data !== 'object' || Array.isArray(data)) throw new TypeError(topic);
    for (const [key, kind] of Object.entries(schema)) {
      if (!Object.hasOwn(data, key) || typeof (data as Record<string,unknown>)[key] !== kind) {
        throw new TypeError([topic, owner, key, kind].join(' / '));
      }
    }
    if (strict && Object.keys(data).some(k => !Object.hasOwn(schema,k))) throw new TypeError('Campo inesperado');
  }
  return Object.freeze({
    topic, owner, fields: schema,
    check(data: unknown, strict = true): Data<F> {
      validate(data, strict);
      return data;
    },
    emit(log: Log, input: Data<F>) {
      if (!input || typeof input !== 'object' || Array.isArray(input)) throw new TypeError(topic);
      const data = {...input};
      validate(data, true);
      return log.append(topic, data);
    },
    next(log: Log, group: string, handle: (data: Data<F>, id: number) => undefined) {
      return log.consume(topic, group, ({payload,id}) => {
        validate(payload, false);
        return handle(payload,id);
      });
    },
    status(log: Log, group: string) { return log.status(topic, group); }
  });
}
