export declare const OrderCreated: Readonly<{
    topic: "order.created";
    owner: "sales";
    fields: Readonly<{
        readonly id: "number";
        readonly paid: "boolean";
    }>;
}>;
export declare const OrderSettled: Readonly<{
    topic: "order.settled";
    owner: "sales";
    fields: Readonly<{
        readonly order_id: "bigint";
        readonly amount: "numeric";
        readonly paid: "boolean";
    }>;
}>;
