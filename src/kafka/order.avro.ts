import * as avro from 'avsc';
export interface Order {
    orderId:String,
    product: String,
    price : number
}

const OrderSchema ={ 
    type: 'record',
    name: 'order', 
    namespace: 'com.kafka_orders.orders',
    fields:[
        {name:'orderId', type:'string'},
        {name: 'product', type:'string'}, 
        {name: 'price', type: 'float'}
    ]
}

export const OrderType = avro.Type.forSchema(OrderSchema as any)

export function encodedOrder (order:Order):Buffer{
    return OrderType.toBuffer(order);
}

export function decodedOrder (buf:Buffer){
    return OrderType.fromBuffer(buf)
}