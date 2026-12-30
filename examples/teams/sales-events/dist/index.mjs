export const OrderCreated = Object.freeze({
    topic: 'order.created',
    owner: 'sales',
    fields: Object.freeze({ id: 'number', paid: 'boolean' })
});
export const OrderSettled = Object.freeze({
    topic: 'order.settled',
    owner: 'sales',
    fields: Object.freeze({ order_id: 'bigint', amount: 'numeric', paid: 'boolean' })
});
