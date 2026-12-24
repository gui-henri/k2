export type Position = {cursor:number,pending:number,nextId:number|null};
export type Row = Record<string,string|number|null>;
export declare class Journal {
  constructor(path:string);
  transaction(fn:(ops:{insert(table:string,row:Row):void,append(topic:string,data:unknown):number})=>unknown):void;
  peek(topic:string,group:string):{id:number,payload:unknown}|null;
  ack(topic:string,group:string,id:number):void;
  status(topic:string,group:string):Position;
  close():void;
}
export declare function inspect(path:string):(Position & {topic:string,group:string})[];
