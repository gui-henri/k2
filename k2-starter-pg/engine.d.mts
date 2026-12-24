export declare class Log {
  constructor(path: string);
  append(topic: string, payload: unknown): number;
  status(topic: string, group: string): {cursor: number, pending: number};
  consume(topic: string, group: string, handler: (event: {id:number, topic:string, payload:unknown}) => unknown): boolean;
  close(): void;
}
