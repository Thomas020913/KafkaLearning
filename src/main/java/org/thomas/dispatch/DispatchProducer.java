package org.thomas.dispatch;

import org.apache.kafka.clients.producer.*;
import java.util.Properties;

// 生产者：发1条订单消息
public class DispatchProducer {
    private static final String BROKER = "localhost:9092";
    private static final String TOPIC = "order_topic"; // 订单主题

    public static void main(String[] args) {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, BROKER);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringSerializer");
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringSerializer");

        KafkaProducer<String, String> producer = new KafkaProducer<>(props);

        // 只发 1 条消息！
        String msg = "订单ID:1001，用户购买商品";
        producer.send(new ProducerRecord<>(TOPIC, msg));

        System.out.println("【生产者】订单消息已发送：" + msg);
        producer.flush();
        producer.close();
    }
}