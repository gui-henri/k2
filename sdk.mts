import { Journal, type Row } from './journal.mjs';
import { event as define } from './kit.mts';

type Fields = Record<string,'number'|'string'|'boolean'>;
export function event<const F extends Fields>(topic:string,owner:string,fields:F) {
  const schema = define(topic,owner,fields);
  return Object.freeze({topic,owner,fields:schema.fields,check:schema.check});
}

type Contract = ReturnType<typeof event>;
type Payload<E extends Contract> = ReturnType<E['check']>;
type Transaction = {
  insert(table:string,row:Row):void;
  emit<E extends Contract>(definition:E,data:NoInfer<Payload<E>>):number;
};
type Retry = { attempts?:number, delayMs?:number };

export function openEvents(path:string) {
  const journal = new Journal(path);
  const active = new Set<string>();
  let writing = false;
  return Object.freeze({
    transaction(fn:(tx:Transaction)=>undefined) {
      if (writing) throw Error('NESTED_TRANSACTION');
      writing = true;
      try {
        journal.transaction(ops => {
          let invalid = false;
          function guard<T>(run:()=>T) {
            try { return run(); }
            catch (error) { invalid = true; throw error; }
          }
          const result: unknown = fn({
            insert: (table,row) => guard(()=>ops.insert(table,row)),
            emit: (definition,data) => guard(()=>{
              if (!data || typeof data !== 'object' || Array.isArray(data)) throw TypeError('INVALID_PAYLOAD');
              const snapshot = definition.check({...data});
              return ops.append(definition.topic,snapshot);
            })
          });
          // Journal precisa observar a rejeição mesmo se a operação falhou.
          if (result instanceof Promise) return result;
          if (invalid) throw Error('TRANSACTION_ABORTED');
          return result;
        });
      } finally { writing = false; }
    },

    status(definition:Contract,group:string) {
      return journal.status(definition.topic,group);
    },

    async consume<E extends Contract>(definition:E,group:string,
      handler:(data:Payload<E>,id:number)=>void|Promise<void>,
      {attempts=3,delayMs=25}:Retry={}) {
      if (!Number.isSafeInteger(attempts) || attempts<1 || attempts>10 ||
          !Number.isSafeInteger(delayMs) || delayMs<0 || delayMs>60000 ||
          typeof handler !== 'function') throw TypeError('INVALID_CONSUMER');
      const topic = definition.topic;
      const key = JSON.stringify([topic,group]);
      if (writing || active.has(key)) throw Error('CONSUMER_BUSY');
      active.add(key);
      try {
        const head = journal.peek(topic,group);
        if (!head) return false;
        const payload = definition.check(head.payload,false);
        const data = Object.fromEntries(Object.keys(definition.fields).map(k=>[k,payload[k]]));
        for (let attempt=1;attempt<=attempts;attempt++) {
          try {
            const result:unknown = await handler({...data} as Payload<E>,head.id);
            if (typeof (result as {next?:unknown}|null)?.next === 'function') throw Error('ITERATOR');
          } catch {
            if (attempt === attempts) throw Object.assign(Error('HANDLER_FAILED'),
              {code:'HANDLER_FAILED',topic,group,eventId:head.id,attempts});
            if (delayMs) await new Promise(resolve=>setTimeout(resolve,delayMs));
            continue;
          }
          journal.ack(topic,group,head.id);
          return true;
        }
        throw Error('INVALID_RETRY');
      } finally { active.delete(key); }
    },

    close() {
      if (active.size || writing) throw Error('BUSY');
      journal.close();
    }
  });
}
